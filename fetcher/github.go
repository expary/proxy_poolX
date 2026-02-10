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
	"net/url"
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

// CanonicalSource normalizes common URL forms (e.g. GitHub blob URLs) into a
// canonical fetchable URL.
func CanonicalSource(src string) string {
	src = strings.TrimSpace(src)
	if src == "" {
		return ""
	}

	u, err := url.Parse(src)
	if err != nil || !strings.EqualFold(u.Host, "github.com") {
		return src
	}
	parts := strings.Split(strings.TrimPrefix(u.Path, "/"), "/")
	if len(parts) < 5 || parts[2] != "blob" {
		return src
	}
	owner := parts[0]
	repo := parts[1]
	ref := parts[3]
	filePath := strings.Join(parts[4:], "/")
	if owner == "" || repo == "" || ref == "" || filePath == "" {
		return src
	}

	u.Scheme = "https"
	u.Host = "raw.githubusercontent.com"
	u.Path = "/" + owner + "/" + repo + "/" + ref + "/" + filePath
	u.RawQuery = ""
	u.Fragment = ""
	return u.String()
}

func Fetch(ctx context.Context, c Client, src string, timeout time.Duration) ([]byte, string, error) {
	src = CanonicalSource(src)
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
	req.Header.Set("User-Agent", "proxy_pool/1.0")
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
	extractSeeds(v, &out, "")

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

func extractSeeds(v any, out *[]db.ProxySeed, typeHint string) {
	switch t := v.(type) {
	case []any:
		for _, item := range t {
			extractSeeds(item, out, typeHint)
		}
	case map[string]any:
		if seed, ok := mapToSeed(t, typeHint); ok {
			*out = append(*out, seed)
		}
		for k, item := range t {
			nextHint := typeHint
			if h := hintProxyTypeFromKey(k); h != "" {
				nextHint = h
			}
			extractSeeds(item, out, nextHint)
		}
	case string:
		if seed, ok := stringToSeed(t, typeHint); ok {
			*out = append(*out, seed)
		}
	}
}

func mapToSeed(m map[string]any, typeHint string) (db.ProxySeed, bool) {
	addr := firstString(m, "ip", "host", "address", "addr", "proxy", "proxy_addr", "proxyAddress", "server")
	if addr == "" {
		return db.ProxySeed{}, false
	}
	addr = strings.TrimSpace(addr)

	parsedAddr, parsedOK := parseProxyString(addr)
	ip := addr
	if parsedOK && parsedAddr.IP != "" {
		ip = parsedAddr.IP
	}
	if net.ParseIP(ip) == nil {
		return db.ProxySeed{}, false
	}

	port, ok := firstInt(m, "port", "proxy_port", "proxyPort")
	if (!ok || port <= 0 || port > 65535) && parsedOK {
		port = parsedAddr.Port
		ok = port > 0 && port <= 65535
	}
	if !ok {
		return db.ProxySeed{}, false
	}

	rawType := strings.TrimSpace(firstString(m, "type", "protocol", "proxy_type", "proxyType", "scheme"))
	ptype := normalizeProxyType(rawType)
	if rawType != "" && ptype == "" {
		return db.ProxySeed{}, false
	}
	if ptype == "" && parsedOK && strings.TrimSpace(parsedAddr.Type) != "" {
		ptype = normalizeProxyType(parsedAddr.Type)
		if ptype == "" {
			return db.ProxySeed{}, false
		}
	}
	if ptype == "" {
		ptype = normalizeProxyType(typeHint)
		if ptype == "" {
			ptype = "http"
		}
	}
	if ptype != "http" && ptype != "socks5" {
		return db.ProxySeed{}, false
	}

	country := extractCountry(m)
	return db.ProxySeed{IP: ip, Port: port, Type: ptype, Country: country}, true
}

func stringToSeed(s, typeHint string) (db.ProxySeed, bool) {
	p, ok := parseProxyString(s)
	if !ok {
		return db.ProxySeed{}, false
	}
	ptype := normalizeProxyType(p.Type)
	if strings.TrimSpace(p.Type) != "" && ptype == "" {
		return db.ProxySeed{}, false
	}
	if ptype == "" {
		ptype = normalizeProxyType(typeHint)
		if ptype == "" {
			ptype = "http"
		}
	}
	if ptype != "http" && ptype != "socks5" {
		return db.ProxySeed{}, false
	}
	return db.ProxySeed{IP: p.IP, Port: p.Port, Type: ptype, Country: ""}, true
}

type parsedProxyString struct {
	IP   string
	Port int
	Type string
}

func parseProxyString(s string) (parsedProxyString, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return parsedProxyString{}, false
	}

	if strings.Contains(s, "://") {
		u, err := url.Parse(s)
		if err == nil {
			if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" {
				return parsedProxyString{}, false
			}
			host := strings.TrimSpace(u.Hostname())
			portStr := strings.TrimSpace(u.Port())
			if host != "" && portStr != "" {
				port, err := strconv.Atoi(portStr)
				if err == nil && port > 0 && port <= 65535 && net.ParseIP(host) != nil {
					return parsedProxyString{IP: host, Port: port, Type: u.Scheme}, true
				}
			}
		}
	}

	// Some lists use "user:pass@ip:port" without a scheme.
	if at := strings.LastIndex(s, "@"); at >= 0 {
		s = strings.TrimSpace(s[at+1:])
	}

	host, port, ok := splitIPPort(s)
	if !ok {
		return parsedProxyString{}, false
	}
	return parsedProxyString{IP: host, Port: port}, true
}

func splitIPPort(s string) (string, int, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", 0, false
	}

	var host, portStr string
	if strings.HasPrefix(s, "[") {
		h, p, err := net.SplitHostPort(s)
		if err != nil {
			return "", 0, false
		}
		host, portStr = h, p
	} else if strings.Count(s, ":") == 1 {
		h, p, err := net.SplitHostPort(s)
		if err != nil {
			return "", 0, false
		}
		host, portStr = h, p
	} else {
		// Likely IPv6 without brackets; split by the last ':'.
		idx := strings.LastIndex(s, ":")
		if idx <= 0 || idx == len(s)-1 {
			return "", 0, false
		}
		host, portStr = s[:idx], s[idx+1:]
	}

	host = strings.TrimSpace(strings.Trim(host, "[]"))
	portStr = strings.TrimSpace(portStr)
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return "", 0, false
	}
	if net.ParseIP(host) == nil {
		return "", 0, false
	}
	return host, port, true
}

func normalizeProxyType(s string) string {
	s = strings.ToLower(strings.TrimSpace(s))
	switch s {
	case "socks5", "socks":
		return "socks5"
	case "socks4", "socks4a":
		return "socks4"
	case "http", "https":
		return "http"
	default:
		return ""
	}
}

func hintProxyTypeFromKey(k string) string {
	k = strings.ToLower(strings.TrimSpace(k))
	if k == "" {
		return ""
	}
	if strings.Contains(k, "socks5") || k == "socks" {
		return "socks5"
	}
	if strings.Contains(k, "socks4") {
		return "socks4"
	}
	if strings.HasPrefix(k, "http") || strings.HasPrefix(k, "https") {
		return "http"
	}
	return ""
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
