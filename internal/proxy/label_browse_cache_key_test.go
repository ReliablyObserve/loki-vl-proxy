package proxy

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// browseKeyStub answers every VictoriaLogs listing with the same two entries.
func browseKeyStub(t *testing.T) *flightStub {
	t.Helper()
	return newFlightStub(t, func(_ int64, w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"values":[{"value":"alpha","hits":1},{"value":"beta","hits":1}]}`))
	})
}

const browseKeyWindow = "start=1700000000000000000&end=1700003600000000000"

// browseKeyTargets are, per label endpoint, the plain request, requests that
// differ from it only in parameters Loki ignores, and the plain one again.
var browseKeyTargets = map[string][]string{
	"labels": {
		"/loki/api/v1/labels?" + browseKeyWindow,
		"/loki/api/v1/labels?" + browseKeyWindow + "&search=alp",
		"/loki/api/v1/labels?" + browseKeyWindow + "&q=bet&limit=1&offset=1",
		"/loki/api/v1/labels?" + browseKeyWindow,
	},
	"label_values": {
		"/loki/api/v1/label/app/values?" + browseKeyWindow,
		"/loki/api/v1/label/app/values?" + browseKeyWindow + "&limit=1&offset=1",
		"/loki/api/v1/label/app/values?" + browseKeyWindow + "&search=alp",
		"/loki/api/v1/label/app/values?" + browseKeyWindow + "&q=bet",
		"/loki/api/v1/label/app/values?" + browseKeyWindow,
	},
}

// lokiBrowseProfile is the shipped label profile, where
// -label-browse-extensions=auto is off.
func lokiBrowseProfile(cfg *Config) {
	cfg.LabelStyle, cfg.MetadataFieldMode = LabelStyleUnderscores, MetadataFieldModeTranslated
}

// With the browse parameters ignored (the Loki-compatible profile), a request
// carrying them is the plain request: the same answer from the same cache
// entry, with no further VictoriaLogs call.
//
// conformance: profiles/label-browse-params-ignored, loki_api_v1_labels, loki_api_v1_label_name_values
func TestLabelBrowseParamsShareOneAnswer(t *testing.T) {
	for endpoint, targets := range browseKeyTargets {
		t.Run(endpoint, func(t *testing.T) {
			stub := browseKeyStub(t)
			_, h := newFlightProxy(t, stub.srv.URL, lokiBrowseProfile)
			first := flightGet(h, context.Background(), targets[0], "team-a")
			if first.Code != http.StatusOK || !strings.Contains(first.Body.String(), "success") {
				t.Fatalf("first answer %d %q", first.Code, first.Body.String())
			}
			calls := stub.calls.Load()
			if calls == 0 {
				t.Fatal("the first request read nothing from VictoriaLogs")
			}
			for _, target := range targets[1:] {
				got := flightGet(h, context.Background(), target, "team-a")
				if got.Code != first.Code || got.Body.String() != first.Body.String() {
					t.Fatalf("%s: %d %q, plain answered %q", target, got.Code, got.Body.String(), first.Body.String())
				}
				if now := stub.calls.Load(); now != calls {
					t.Fatalf("%s sent %d more VictoriaLogs calls", target, now-calls)
				}
			}
		})
	}
}

// The ignored parameters leave the key, behind their own version segment; with
// -label-browse-extensions on, keys are byte for byte what they were.
//
// conformance: profiles/label-browse-params-ignored, loki_api_v1_labels, loki_api_v1_label_name_values
func TestLabelBrowseCacheKeys(t *testing.T) {
	stub := browseKeyStub(t)
	off, _ := newFlightProxy(t, stub.srv.URL, func(cfg *Config) {
		lokiBrowseProfile(cfg)
		cfg.DrilldownMaxStaleness = time.Minute
	})
	on, _ := newFlightProxy(t, stub.srv.URL, func(cfg *Config) {
		lokiBrowseProfile(cfg)
		cfg.LabelBrowseExtensions = CompatOn
	})
	get := func(target string) *http.Request { return httptest.NewRequest(http.MethodGet, target, nil) }
	post := func(body string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/loki/api/v1/labels", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return r
	}
	plain := "/loki/api/v1/labels?" + browseKeyWindow
	browse := plain + "&q=bet&limit=1&offset=1"
	for _, endpoint := range []string{"labels", "label_values"} {
		offPlain := off.canonicalReadCacheKey(endpoint, "team-a", get(plain), "app")
		if got := off.canonicalReadCacheKey(endpoint, "team-a", get(browse), "app"); got != offPlain {
			t.Fatalf("off %s: browse key %q, plain %q", endpoint, got, offPlain)
		}
		if !strings.Contains(offPlain, labelMetadataCacheKeyVersion+":"+labelParamsIgnoredCacheKeyVersion+":") {
			t.Fatalf("off %s key lacks its version: %q", endpoint, offPlain)
		}
		onPlain := on.canonicalReadCacheKey(endpoint, "team-a", get(plain), "app")
		onBrowse := on.canonicalReadCacheKey(endpoint, "team-a", get(browse), "app")
		if strings.Contains(onPlain+onBrowse, labelParamsIgnoredCacheKeyVersion) || onPlain == onBrowse {
			t.Fatalf("on %s: plain %q, browse %q", endpoint, onPlain, onBrowse)
		}
		if want := "&limit=1&offset=1&query=%2A&search=bet&start="; !strings.Contains(onBrowse, want) {
			t.Fatalf("on %s: browse key %q lacks %q", endpoint, onBrowse, want)
		}
	}
	if got, want := off.canonicalReadCacheKey("labels", "team-a", post(browseKeyWindow+"&search=alp&limit=3")),
		off.canonicalReadCacheKey("labels", "team-a", post(browseKeyWindow)); got != want {
		t.Fatalf("off POST: browse key %q, plain %q", got, want)
	}
	// The Logs Drilldown last-answer key of the label endpoints follows.
	drilldown := func(extra string) string {
		now := time.Now()
		r := get("/loki/api/v1/labels?start=" + strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10) +
			"&end=" + strconv.FormatInt(now.UnixNano(), 10) + extra)
		r.Header.Set("X-Query-Tags", "Source=grafana-lokiexplore-app")
		ref := off.drilldownLastAnswerFor(r, "labels", "team-a")
		if !ref.ok {
			t.Fatal("no last-answer key for a Logs Drilldown request")
		}
		return ref.key
	}
	if plainKey, browseKey := drilldown(""), drilldown("&search=bet&limit=1"); plainKey != browseKey {
		t.Fatalf("last-answer keys differ: %q, %q", plainKey, browseKey)
	}
	// Other endpoints read limit, so their keys keep it.
	if key := off.canonicalReadCacheKey("volume", "team-a", get(browse)); !strings.Contains(key, "limit=1") ||
		strings.Contains(key, labelParamsIgnoredCacheKeyVersion) {
		t.Fatalf("volume key %q", key)
	}
}

// In a fleet, the answer the owning replica stored for a request with ignored
// parameters serves the plain request on every replica from the peer tier.
//
// conformance: profiles/label-browse-params-ignored, loki_api_v1_labels, loki_api_v1_label_name_values
func TestLabelBrowseParams_FleetSharesOneAnswer(t *testing.T) {
	const n = 3
	listeners, addrs := make([]net.Listener, n), make([]string, n)
	for i := range listeners {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i], addrs[i] = l, l.Addr().String()
	}
	stub := browseKeyStub(t)
	handlers := make([]http.Handler, n)
	peers := make([]*cache.PeerCache, n)
	proxies := make([]*Proxy, n)
	for i := range handlers {
		pc := cache.NewPeerCache(cache.PeerConfig{SelfAddr: addrs[i], DiscoveryType: "static",
			StaticPeers: strings.Join(addrs, ","), Timeout: 2 * time.Second, AuthToken: "fleet-token"})
		t.Cleanup(pc.Close)
		peers[i] = pc
		p, h := newFlightProxy(t, stub.srv.URL, func(cfg *Config) {
			lokiBrowseProfile(cfg)
			cfg.PeerCache, cfg.PeerAuthToken = pc, "fleet-token"
			cfg.Cache.SetL3(pc)
		})
		srv := &http.Server{Handler: h, ReadHeaderTimeout: 5 * time.Second}
		go func(l net.Listener) { _ = srv.Serve(l) }(listeners[i])
		t.Cleanup(func() { _ = srv.Close() })
		handlers[i], proxies[i] = h, p
	}
	for endpoint, targets := range browseKeyTargets {
		t.Run(endpoint, func(t *testing.T) {
			plain := httptest.NewRequest(http.MethodGet, targets[0], nil)
			plain.Header.Set("X-Scope-OrgID", "team-a")
			key := proxies[0].canonicalReadCacheKey(endpoint, "team-a", plain, map[string]string{"label_values": "app"}[endpoint])
			owner := -1
			for i, pc := range peers {
				if pc.IsOwner(key) {
					owner = i
				}
			}
			if owner < 0 {
				t.Fatalf("no replica owns %q", key)
			}
			// A browse request first: what it stores must answer the plain one.
			first := flightGet(handlers[owner], context.Background(), targets[1], "team-a")
			if first.Code != http.StatusOK {
				t.Fatalf("first answer %d %q", first.Code, first.Body.String())
			}
			calls := stub.calls.Load()
			for i := range handlers {
				got := flightGet(handlers[i], context.Background(), targets[0], "team-a")
				if got.Code != first.Code || got.Body.String() != first.Body.String() {
					t.Fatalf("replica %d: %d %q, owner answered %q", i, got.Code, got.Body.String(), first.Body.String())
				}
			}
			if now := stub.calls.Load(); now != calls {
				t.Fatalf("peers sent %d more VictoriaLogs calls", now-calls)
			}
		})
	}
}

// BenchmarkLabelReadCacheKey measures the label values cache key, from the memo
// and computed, for a plain request and one with browse parameters.
func BenchmarkLabelReadCacheKey(b *testing.B) {
	for _, bc := range []struct{ name, extra string }{{"plain", ""}, {"browse", "&search=bet&limit=1&offset=1"}} {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/label/app/values?"+browseKeyWindow+bc.extra, nil)
		p := &Proxy{}
		for _, mode := range []string{"memo", "computed"} {
			b.Run(bc.name+"/"+mode, func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if mode == "computed" {
						clear(p.readCacheKeyMemo)
					}
					_ = p.canonicalReadCacheKey("label_values", "team-a", r, "app")
				}
			})
		}
	}
}

// conformance: profiles/label-browse-params-ignored, loki_api_v1_label_name_values
func TestLabelBrowseIndexedCacheVersion(t *testing.T) {
	stub := browseKeyStub(t)
	indexed, _ := newFlightProxy(t, stub.srv.URL, func(c *Config) { c.LabelValuesIndexedCache = true })
	plain, _ := newFlightProxy(t, stub.srv.URL, func(c *Config) { c.LabelBrowseExtensions = CompatOn })
	for _, target := range browseKeyTargets["label_values"] {
		r := httptest.NewRequest(http.MethodGet, target, nil)
		for _, p := range []*Proxy{plain, indexed} {
			for _, key := range []string{p.canonicalReadCacheKey("label_values", "team-a", r, "app"), p.responseKey("label_values", r, r.URL.RawQuery)} {
				if strings.Contains(key, "+indexed-case-v2") != (p == indexed) {
					t.Errorf("indexed=%v key=%s", p == indexed, key)
				}
			}
		}
	}
}
