package fetcher

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"proxy_pool/db"
)

type Client interface {
	Do(req *http.Request) (*http.Response, error)
}

func Fetch(ctx context.Context, c Client, src string, timeout time.Duration) ([]byte, string, error) {
	if src == "" {
		return nil, "", errors.New("fetch url is empty")
	}
	if data, ok, err := readLocalSource(src); err != nil {
		return nil, "", err
	} else if ok {
		sum := sha256.Sum256(data)
		return data, hex.EncodeToString(sum[:]), nil
	}

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, src, nil)
	if err != nil {
		return nil, "", err
	}
	resp, err := c.Do(req)
	if err != nil {
		return nil, "", err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", fmt.Errorf("fetch failed: status=%s", resp.Status)
	}
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", err
	}
	sum := sha256.Sum256(b)
	return b, hex.EncodeToString(sum[:]), nil
}

func readLocalSource(src string) ([]byte, bool, error) {
	if strings.HasPrefix(src, "file://") {
		path := strings.TrimPrefix(src, "file://")
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, true, err
		}
		return b, true, nil
	}
	if strings.Contains(src, "://") {
		return nil, false, nil
	}
	path := filepath.Clean(src)
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, false, nil
	}
	return b, true, nil
}

func NormalizeJSON(data []byte) ([]db.ProxySeed, error) {
	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		return nil, err
	}
	var out []db.ProxySeed
	extractSeeds(v, &out)

	uniq := make(map[string]db.ProxySeed, len(out))
	for _, s := range out {
		key := fmt.Sprintf("%s:%d:%s", s.IP, s.Port, s.Type)
		uniq[key] = s
	}
	out = out[:0]
	for _, s := range uniq {
		out = append(out, s)
	}
	return out, nil
}

func extractSeeds(v any, out *[]db.ProxySeed) {
	switch t := v.(type) {
	case []any:
		for _, item := range t {
			extractSeeds(item, out)
		}
	case map[string]any:
		if seed, ok := mapToSeed(t); ok {
			*out = append(*out, seed)
		}
		for _, item := range t {
			extractSeeds(item, out)
		}
	}
}

func mapToSeed(m map[string]any) (db.ProxySeed, bool) {
	ip := firstString(m, "ip", "host", "address")
	if ip == "" {
		return db.ProxySeed{}, false
	}
	ip = strings.TrimSpace(ip)
	parsedIP := net.ParseIP(ip)
	if parsedIP == nil {
		return db.ProxySeed{}, false
	}

	port, ok := firstInt(m, "port")
	if !ok || port <= 0 || port > 65535 {
		return db.ProxySeed{}, false
	}

	ptype := strings.ToLower(strings.TrimSpace(firstString(m, "type", "protocol", "proxy_type", "proxyType")))
	switch ptype {
	case "socks5", "socks":
		ptype = "socks5"
	case "http", "https":
		ptype = "http"
	default:
		if ptype == "" {
			return db.ProxySeed{}, false
		}
		return db.ProxySeed{}, false
	}

	country := extractCountry(m)
	return db.ProxySeed{IP: ip, Port: port, Type: ptype, Country: country}, true
}

func extractCountry(m map[string]any) string {
	if s := firstString(m, "country_code", "countryCode", "country", "country_name", "countryName", "cc"); s != "" {
		return normalizeCountry(s)
	}

	// Common nested structures:
	// - country: { code: "US", name: "United States" }
	// - geo/location: { country: "US" } / { countryCode: "US" }
	for _, k := range []string{"country", "geo", "geolocation", "location", "country_info", "countryInfo"} {
		if v, ok := m[k]; ok {
			if s := extractCountryFromValue(v); s != "" {
				return normalizeCountry(s)
			}
		}
	}
	return ""
}

func extractCountryFromValue(v any) string {
	switch t := v.(type) {
	case string:
		return t
	case map[string]any:
		// Prefer ISO-like codes when available.
		if s := firstString(t, "country_code", "countryCode", "iso2", "iso", "cc", "code"); s != "" && looksLikeCountryCode(s) {
			return s
		}
		if s := firstString(t, "country", "country_name", "countryName"); s != "" {
			return s
		}
		if s := firstString(t, "name"); s != "" {
			return s
		}
		if v2, ok := t["country"]; ok {
			return extractCountryFromValue(v2)
		}
	case []any:
		for _, item := range t {
			if s := extractCountryFromValue(item); s != "" {
				return s
			}
		}
	}
	return ""
}

func normalizeCountry(s string) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	if looksLikeCountryCode(s) {
		return strings.ToUpper(s)
	}
	return s
}

func looksLikeCountryCode(s string) bool {
	s = strings.TrimSpace(s)
	if len(s) != 2 && len(s) != 3 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			continue
		}
		if c >= 'a' && c <= 'z' {
			continue
		}
		return false
	}
	return true
}

func firstString(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k]; ok {
			switch t := v.(type) {
			case string:
				return t
			case fmt.Stringer:
				return t.String()
			}
		}
	}
	return ""
}

func firstInt(m map[string]any, keys ...string) (int, bool) {
	for _, k := range keys {
		v, ok := m[k]
		if !ok {
			continue
		}
		switch t := v.(type) {
		case float64:
			return int(t), true
		case int:
			return t, true
		case int64:
			return int(t), true
		case string:
			i, err := strconv.Atoi(strings.TrimSpace(t))
			if err != nil {
				continue
			}
			return i, true
		}
	}
	return 0, false
}
