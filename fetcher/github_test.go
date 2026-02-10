package fetcher

import (
	"strconv"
	"testing"
)

func TestCanonicalSource_RewritesGitHubBlobToRaw(t *testing.T) {
	in := "https://github.com/CharlesPikachu/freeproxy/blob/master/proxies.json"
	want := "https://raw.githubusercontent.com/CharlesPikachu/freeproxy/master/proxies.json"
	if got := CanonicalSource(in); got != want {
		t.Fatalf("CanonicalSource: expected %q, got %q", want, got)
	}
}

func TestNormalizeJSON_ParsesCountryVariants(t *testing.T) {
	data := []byte(`[
		{"ip":"1.1.1.1","port":80,"type":"http","country":"us"},
		{"ip":"2.2.2.2","port":81,"type":"http","country_code":"jp"},
		{"ip":"3.3.3.3","port":82,"type":"http","country":{"code":"de","name":"Germany"}},
		{"ip":"4.4.4.4","port":83,"type":"http","geo":{"country":{"iso2":"fr"}}},
		{"ip":"5.5.5.5","port":84,"type":"http","location":{"countryCode":"GB"}}
	]`)

	seeds, err := NormalizeJSON(data)
	if err != nil {
		t.Fatalf("NormalizeJSON: %v", err)
	}
	if len(seeds) != 5 {
		t.Fatalf("expected 5 seeds, got %d", len(seeds))
	}

	got := make(map[string]string, len(seeds))
	for _, s := range seeds {
		key := s.IP + ":" + strconv.Itoa(s.Port) + ":" + s.Type
		got[key] = s.Country
	}

	want := map[string]string{
		"1.1.1.1:80:http": "US",
		"2.2.2.2:81:http": "JP",
		"3.3.3.3:82:http": "DE",
		"4.4.4.4:83:http": "FR",
		"5.5.5.5:84:http": "GB",
	}
	for k, w := range want {
		if got[k] != w {
			t.Fatalf("key %q: expected country %q, got %q", k, w, got[k])
		}
	}
}

func TestNormalizeJSON_ParsesStringProxiesWithTypeHints(t *testing.T) {
	data := []byte(`{
		"http": ["1.1.1.1:80", "https://2.2.2.2:443", "http://9.9.9.9:80/path", "ssh://6.6.6.6:22", {"ip":"5.5.5.5","port":8080}, {"ip":"8.8.8.8","port":22,"type":"ssh"}],
		"socks5": ["3.3.3.3:1080", "socks://4.4.4.4:1080"],
		"weird": ["ftp://7.7.7.7:21"]
	}`)

	seeds, err := NormalizeJSON(data)
	if err != nil {
		t.Fatalf("NormalizeJSON: %v", err)
	}
	got := make(map[string]struct{}, len(seeds))
	for _, s := range seeds {
		got[s.IP+":"+strconv.Itoa(s.Port)+":"+s.Type] = struct{}{}
	}

	for _, w := range []string{
		"1.1.1.1:80:http",
		"2.2.2.2:443:http",
		"3.3.3.3:1080:socks5",
		"4.4.4.4:1080:socks5",
		"5.5.5.5:8080:http",
	} {
		if _, ok := got[w]; !ok {
			t.Fatalf("missing seed %q; got=%v", w, got)
		}
	}

	for _, w := range []string{
		"6.6.6.6:22:http",
		"7.7.7.7:21:http",
		"8.8.8.8:22:http",
		"9.9.9.9:80:http",
	} {
		if _, ok := got[w]; ok {
			t.Fatalf("unexpected seed %q; got=%v", w, got)
		}
	}
}
