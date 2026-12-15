package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// conformance: semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestRegexpCompactionPrecedesTranslationAndExtentIdentities(t *testing.T) {
	sent := make(chan string, 16)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == statsQueryRangePath {
			_ = r.ParseForm()
			sent <- r.Form.Get("query")
		}
		w.Header().Set("Content-Type", "application/x-ndjson")
	}))
	defer backend.Close()
	q := `{app="a"}` + strings.Repeat(` |~ "`+strings.Repeat(".", 900)+`"`, 10)
	for _, legacy := range []bool{false, true} {
		for _, lowering := range []bool{false, true} {
			p := newCompatTestProxy(t, backend.URL)
			p.setReleaseForTest("v1.56.0")
			p.queryPlanLowering = lowering
			if legacy {
				p.setReleaseForTest("v1.54.0")
			}
			text, err := p.translateQuery(q)
			if err != nil {
				t.Fatal(err)
			}
			if len(text) > 16<<10 || strings.Contains(text, " OR ") {
				t.Fatal("translation cached the expanded form")
			}
			params := url.Values{"query": {text}, "start": {"1700000000000000000"}, "end": {"1700003600000000000"}, "step": {"1m"}}
			if got := guardOutboundQuery(params, legacy); got.Get("query") != text {
				t.Fatal("sender changed the translation-cache identity")
			}
			again, err := p.translateQuery(q)
			if err != nil || again != text {
				t.Fatal("cached translation changed")
			}
			near := `{app="a"}` + strings.Repeat(` |~ "`+strings.Repeat(".", 600)+`"`, 6)
			filter, err := p.translateQuery(near)
			if err != nil {
				t.Fatal(err)
			}
			assembled := filter + " | stats by (" + strings.Repeat("p", 1000) + ") count() as c"
			params.Set("query", assembled)
			before := params.Encode()
			guarded := guardOutboundQuery(params, legacy)
			if guarded.Get("query") == assembled || strings.Contains(guarded.Get("query"), " OR ") {
				t.Fatal("appended stats failed to select the compact form")
			}
			original, ok := p.statsExtentRequestFor(context.Background(), params)
			if !ok {
				t.Fatal("assembled stats have no extent identity")
			}
			normalized, ok := p.statsExtentRequestFor(context.Background(), guarded)
			if !ok || original.key != normalized.key || original.params.Get("query") != guarded.Get("query") || params.Encode() != before {
				t.Fatal("extent identity differs from emitted query or mutated caller parameters")
			}
			folded, err := SeriesFoldQueryParams(guarded)
			if err != nil || folded.Get("query") != guarded.Get("query") {
				t.Fatalf("folded bounds changed the query identity: %v", err)
			}
			response, err := p.vlPostHTTP(context.Background(), statsQueryRangePath, params)
			if err != nil {
				t.Fatal(err)
			}
			_, _ = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
			if got := <-sent; got != original.params.Get("query") {
				t.Fatal("backend received another query than the extent identity")
			}
			key, shared := p.guardCoalescedQuery("original", params)
			if key == "original" || shared.Get("query") != guarded.Get("query") || params.Encode() != before {
				t.Fatal("coalescer joined the pre-guard identity or changed the caller")
			}
			if again, _ := p.guardCoalescedQuery(key, shared); again != key {
				t.Fatal("normalized coalescer identity is not stable")
			}
			plain := url.Values{"query": {`app:="a"`}}
			if unchanged, _ := p.guardCoalescedQuery("ordinary", plain); unchanged != "ordinary" {
				t.Fatal("ordinary coalescer identity changed")
			}
			for _, post := range []bool{false, true} {
				var status int
				if post {
					status, _, err = p.vlPostCoalesced(context.Background(), "post", statsQueryRangePath, params)
				} else {
					status, _, err = p.vlGetCoalescedWithStatus(context.Background(), "get", statsQueryRangePath, params)
				}
				if err != nil || status != http.StatusOK {
					t.Fatalf("coalesced sender: status=%d error=%v", status, err)
				}
				if got := <-sent; got != guarded.Get("query") {
					t.Fatal("coalesced sender used another query than its normalized parameters")
				}
			}
		}
	}
}

// conformance: semantics/regexp-cold-tier-inexact-below-vl-1-56, vl-regexp-re2-exact
func TestColdRegexpProfilePrecedesTheTranslationCache(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
	}))
	defer backend.Close()
	for _, cold := range []bool{false, true} {
		t.Run(map[bool]string{false: "hot only", true: "unknown cold engine"}[cold], func(t *testing.T) {
			p := newCompatTestProxy(t, backend.URL)
			p.setReleaseForTest("v1.56.0")
			if cold {
				p.coldRouter = &ColdRouter{}
				t.Cleanup(func() { p.coldRouter = nil })
			}
			if got := p.logsqlCapabilities().ExactRegexps; got != cold {
				t.Fatalf("lowering profile exact=%v, want %v", got, cold)
			}
			q := `{app="a"} |~ "error\\b"`
			text, err := p.translateQuery(q)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Contains(text, `.*(?:error\\b)`); got != cold {
				t.Fatalf("translation is not in the recipient profile: cold=%v text=%s", cold, text)
			}
			again, err := p.translateQuery(q)
			if err != nil || again != text {
				t.Fatalf("translation repeat changed: %q, %v", again, err)
			}
			plain := `{app="a"} |= "error"`
			if got := exactTranslationKey(cold, plain, false); got != "" {
				t.Fatalf("unaffected translation key changed: %q", got)
			}
			// The router was not started; this test only uses its unknown capability profile.
			p.coldRouter = nil
		})
	}
}

// conformance: semantics/regexp-line-filter-exact-below-vl-1-56, semantics/regexp-cold-tier-inexact-below-vl-1-56
func TestMappedReservedRegexpProfilesKeepTheirCacheIdentity(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/x-ndjson")
	}))
	defer backend.Close()
	for _, q := range []string{`{event_time=~"error\\b"}`, `{app="a"} | event_time!~"error\\b"`, `{event_time=~"x."}`, `{event_time=~"(?s)x."}`} {
		var texts [2]string
		for i, cold := range []bool{false, true} {
			p := newMappingProxy(t, backend.URL, nil, Config{FieldMappings: []FieldMapping{{VLField: "_time", LokiLabel: "event_time"}}})
			p.setReleaseForTest("v1.56.0")
			if cold {
				p.coldRouter = &ColdRouter{}
				t.Cleanup(func() { p.coldRouter = nil })
			}
			text, err := p.translateQuery(q)
			if err != nil {
				t.Fatal(err)
			}
			texts[i] = text
			if strings.Contains(text, "event_time") || !strings.Contains(text, "_time") {
				t.Fatalf("field mapping was not lowered: %s", text)
			}
			guard := logsql.GuardRegexpNewlines
			if cold {
				guard = logsql.GuardRegexpExact
			}
			if sent := guard(text); sent != text {
				t.Fatalf("cold=%v: sender would change the cache identity: %s -> %s", cold, text, sent)
			}
		}
		legacyShape := strings.Contains(q, `error\\b`)
		if legacyShape && texts[0] == texts[1] {
			t.Fatalf("the affected stream regexp did not discriminate backend modes: %s", texts[0])
		}
		modern, legacy := exactTranslationKey(false, q, true), exactTranslationKey(true, q, true)
		if modern == "" || legacy == "" || modern == legacy {
			t.Fatalf("mapped reserved regexp shares translation identity across modes: %q, %q", modern, legacy)
		}
		if got := regexpExactResponseKeyVersion(q); legacyShape && got != regexpExactResponseVersion {
			t.Fatalf("mapped reserved regexp has no response fence: %q", got)
		}
	}
}

// Every persisted response identity of a configuration with a reserved alias changes, including queries whose
// raw spelling cannot reveal that alias. Ordinary field configurations keep their scoped keys byte for byte.
// conformance: semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestMappedReservedRegexpNamespaceFencesScopedKeys(t *testing.T) {
	for _, field := range []string{"_time", "_time ", "`_time`", `"_time"`, "event.time"} {
		t.Run(field, func(t *testing.T) {
			p := credentialTestProxy(t, func(c *Config) {
				c.LabelStyle = LabelStylePassthrough
				c.FieldMappings = []FieldMapping{{VLField: field, LokiLabel: "event_time"}}
			})
			request := func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=%7Bevent_time%3D~%22x.%22%7D&start=1700000000&end=1700003600&step=60", nil)
				r.Header.Set("X-Scope-OrgID", "team-a")
				return r
			}
			current := credentialScopedKeys(t, p, request())
			asLegacyBuild(p)
			old := credentialScopedKeys(t, p, request())
			if len(current) != len(old) || len(current) < 12 {
				t.Fatalf("key families: %d current, %d before", len(current), len(old))
			}
			for name, key := range current {
				if changed := key != old[name]; changed != (field != "event.time") {
					t.Errorf("%s: namespace changed=%v for %s", name, changed, field)
				}
			}
		})
	}
}
