package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// settledTTLClassOf maps the read routes of tenantLeakRoutes to their answer
// class ("" for patterns, which is no class).
var settledTTLClassOf = map[string]string{
	"query_range logs": "query_range", "query_range metric": "query_range", "query metric": "query",
	"series": "series", "labels": "labels", "label values": "label_values", "label values with query": "label_values",
	"index stats": "index_stats", "volume": "volume", "volume_range": "volume_range",
	"detected_fields": "detected_fields", "detected_field values": "detected_field_values", "detected_labels": "detected_labels",
}

// settledTTLProxy is one replica over the tenant-scoped VictoriaLogs emulator:
// the Loki answer cache, a memory cache (on a disk tier when disk is set),
// two tenants, the binary's freshness defaults and the per-request
// VictoriaLogs call header.
func settledTTLProxy(t *testing.T, backend string, settled map[string]time.Duration, disk *cache.DiskCache, opts ...testProxyOption) *Proxy {
	t.Helper()
	c := cache.New(5*time.Minute, 10000)
	if disk != nil {
		c.SetL2(disk)
	}
	t.Cleanup(c.Close)
	compat := cache.New(5*time.Minute, 10000)
	t.Cleanup(compat.Close)
	cfg := Config{
		BackendURL: backend, Cache: c, CompatCache: compat, LogLevel: "error", DebugVLCallsHeader: true, AuthEnabled: true,
		TenantMap:              map[string]TenantMapping{"team-a": {AccountID: "1", ProjectID: "0"}, "team-b": {AccountID: "2", ProjectID: "0"}},
		AnswerCacheSettledTTLs: settled,
		// The binary's defaults of the freshness rules.
		MetadataCacheFreshness: 24 * time.Hour, MaxStatsCacheFreshness: 10 * time.Minute, QueryRangeFreshness: 10 * time.Minute,
		RecentTailRefreshEnabled: true, RecentTailRefreshWindow: 2 * time.Minute, RecentTailRefreshMaxStaleness: 2 * time.Second,
	}
	for _, o := range opts {
		o(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

func settledTTLBackend(t *testing.T) (*vlemu.Tenants, string) {
	t.Helper()
	emu := &vlemu.Tenants{Rows: tenantLeakRows()}
	srv := httptest.NewServer(emu.Handler())
	t.Cleanup(srv.Close)
	return emu, srv.URL
}

// settledStep is what one request did: its status, VictoriaLogs calls, cache
// result and body.
type settledStep struct {
	code   int
	calls  int
	result string
	body   string
}

func settledGet(t *testing.T, p *Proxy, target, org string) settledStep {
	t.Helper()
	rec := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": org})
	calls, result := vlCallsOf(t, rec)
	return settledStep{rec.Code, calls, result, rec.Body.String()}
}

// nearNowTarget moves a tenantLeakRoutes target onto a window that ends 30s
// before now.
func nearNowTarget(target string, now time.Time) string {
	end := now.Add(-30 * time.Second).Unix()
	r := strings.NewReplacer(
		"start=1762000000", "start="+strconv.FormatInt(end-7200, 10),
		"end=1762007200", "end="+strconv.FormatInt(end, 10),
		"time=1762007200", "time="+strconv.FormatInt(end, 10))
	return r.Replace(target)
}

// Per class, through the real handlers and the VictoriaLogs emulator: a
// settled request repeated after its near-now TTL (20 minutes later: past
// every near-now TTL and the label handler cache's window-scaled 15m) is a
// Loki answer cache hit that asks VictoriaLogs nothing and answers the same
// bytes, where a proxy without the setting misses. A near-now request takes
// the same steps (status, calls, cache result) as without the setting.
//
// conformance: cache-answer-settled-ttl, quality/answer-cache-settled-ttl
func TestAnswerCacheSettledTTLServesSettledWindowsPerClass(t *testing.T) {
	_, backend := settledTTLBackend(t)
	for _, route := range tenantLeakRoutes() {
		class := settledTTLClassOf[route.name]
		if class == "" {
			continue
		}
		t.Run(route.name, func(t *testing.T) {
			settledSet := map[string]time.Duration{class: time.Hour}
			// Settled window.
			var withSteps, withoutSteps []settledStep
			for _, settings := range []map[string]time.Duration{settledSet, nil} {
				p := settledTTLProxy(t, backend, settings, nil)
				cold := settledGet(t, p, route.target, "team-a")
				if cold.code != http.StatusOK || cold.calls == 0 || cold.result != "miss" {
					t.Fatalf("cold %+v", cold)
				}
				repeat := settledGet(t, p, route.target, "team-a")
				restore := cache.AdvanceClockForTesting(20 * time.Minute)
				later := settledGet(t, p, route.target, "team-a")
				restore()
				if repeat.calls != 0 || repeat.result != "hit" || repeat.body != cold.body {
					t.Fatalf("settings %v: repeat %+v", settings, repeat)
				}
				steps := []settledStep{cold, repeat, later}
				if settings != nil {
					withSteps = steps
				} else {
					withoutSteps = steps
				}
			}
			if later := withSteps[2]; later.calls != 0 || later.result != "hit" || later.body != withSteps[0].body {
				t.Fatalf("settled TTL 1h, 20m later: %d VictoriaLogs calls, cache %q (want a hit with no call and the cold bytes)", later.calls, later.result)
			}
			if later := withoutSteps[2]; later.result != "miss" {
				t.Fatalf("no setting, 20m later: cache %q, want a miss (the near-now TTL expired)", later.result)
			}
			// Near-now window: the same steps with and without the setting.
			target := nearNowTarget(route.target, time.Now())
			var got [2][]settledStep
			for i, settings := range []map[string]time.Duration{settledSet, nil} {
				p := settledTTLProxy(t, backend, settings, nil)
				first := settledGet(t, p, target, "team-a")
				second := settledGet(t, p, target, "team-a")
				restore := cache.AdvanceClockForTesting(3 * time.Minute)
				third := settledGet(t, p, target, "team-a")
				restore()
				for _, s := range []settledStep{first, second, third} {
					got[i] = append(got[i], settledStep{code: s.code, calls: s.calls, result: s.result})
				}
			}
			for i := range got[0] {
				if got[0][i] != got[1][i] {
					t.Fatalf("near-now step %d: with the setting %+v, without %+v", i, got[0][i], got[1][i])
				}
			}
		})
	}
}

// A settled hit never starts a background refresh: its window no longer
// changes. The emulator sees no call after the hit.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLHitStartsNoBackgroundRefresh(t *testing.T) {
	emu, backend := settledTTLBackend(t)
	for _, route := range tenantLeakRoutes() {
		class := settledTTLClassOf[route.name]
		switch class {
		case "detected_fields", "detected_field_values", "detected_labels", "volume", "volume_range":
		default:
			continue
		}
		p := settledTTLProxy(t, backend, map[string]time.Duration{class: time.Hour}, nil)
		settledGet(t, p, route.target, "team-a")
		restore := cache.AdvanceClockForTesting(30 * time.Minute)
		before := emu.Calls("1:0")
		hit := settledGet(t, p, route.target, "team-a")
		time.Sleep(300 * time.Millisecond)
		after := emu.Calls("1:0")
		restore()
		if hit.result != "hit" || after != before {
			t.Fatalf("%s: settled hit %+v made %d background VictoriaLogs calls", route.name, hit, after-before)
		}
	}
}

// The read cache of the detected, index stats and volume classes keeps a
// settled answer for the longer of the settled TTL and its window-scaled TTL,
// under a fenced key; a near-now request keeps both.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLReadCacheKeyAndTTL(t *testing.T) {
	p := newAnswerTTLProxy(t, nil, func(c *Config) {
		c.AnswerCacheSettledTTLs = map[string]time.Duration{"detected_fields": 2 * time.Minute, "volume": time.Hour}
	})
	old := time.Now().Add(-72 * time.Hour)
	ns := func(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }
	req := func(path string, start, end time.Time) *http.Request {
		r := httptest.NewRequest(http.MethodGet, path+"?"+url.Values{"query": {`{app="api"}`}, "start": {ns(start)}, "end": {ns(end)}}.Encode(), nil)
		r.Header.Set("X-Scope-OrgID", "team-a")
		return r
	}
	for _, tc := range []struct {
		name, endpoint string
		r              *http.Request
		base, want     time.Duration
		settled        bool
	}{
		{"1h window: the settled 2m", "detected_fields", req("/loki/api/v1/detected_fields", old.Add(-time.Hour), old), 90 * time.Second, 2 * time.Minute, true},
		{"7d window: the scaled 30m", "detected_fields", req("/loki/api/v1/detected_fields", old.Add(-7*24*time.Hour), old), 30 * time.Minute, 30 * time.Minute, true},
		{"near now: unchanged", "detected_fields", req("/loki/api/v1/detected_fields", time.Now().Add(-time.Hour), time.Now()), 90 * time.Second, 90 * time.Second, false},
		{"9m ago: inside the 10m floor", "volume", req("/loki/api/v1/index/volume", time.Now().Add(-time.Hour), time.Now().Add(-9*time.Minute)), 10 * time.Second, 10 * time.Second, false},
		{"11m ago: settled", "volume", req("/loki/api/v1/index/volume", time.Now().Add(-time.Hour), time.Now().Add(-11*time.Minute)), 10 * time.Second, time.Hour, true},
		{"no setting for the class", "index_stats", req("/loki/api/v1/index/stats", old.Add(-time.Hour), old), 10 * time.Second, 10 * time.Second, false},
	} {
		key, ttl, settled := p.settledReadCache(tc.endpoint, tc.r, "k", tc.base)
		if ttl != tc.want || settled != tc.settled || (key != "k") == !tc.settled || (settled && !strings.HasPrefix(key, "k@settled=")) {
			t.Fatalf("%s: key %q ttl %s settled %v, want ttl %s settled %v", tc.name, key, ttl, settled, tc.want, tc.settled)
		}
	}
}

// Validation: per class, 0 and every value from the near-now TTL up to the
// ceiling is accepted; a negative value, one shorter than the near-now TTL
// (after a shortening setting) and one above the ceiling are refused, by the
// validator and by New, with an error that names the bound.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLValidation(t *testing.T) {
	for _, class := range AnswerCacheTTLClasses {
		builtin := answerTTLBuiltins[class]
		for _, tc := range []struct {
			settled, shortened time.Duration
			wantErr            string
		}{
			{0, 0, ""}, {builtin, 0, ""}, {builtin + time.Nanosecond, 0, ""}, {AnswerCacheSettledTTLCeiling, 0, ""},
			{builtin / 2, builtin / 4, ""}, {builtin / 4, builtin / 4, ""},
			{-time.Second, 0, "must be >= 0"},
			{builtin - time.Nanosecond, 0, "shorter than its near-now TTL " + builtin.String()},
			{builtin / 8, builtin / 4, "shorter than its near-now TTL " + (builtin / 4).String()},
			{AnswerCacheSettledTTLCeiling + time.Nanosecond, 0, "longer than the ceiling 168h0m0s"},
		} {
			err := ValidateAnswerCacheSettledTTL(class, tc.settled, tc.shortened)
			if (err == nil) != (tc.wantErr == "") || (err != nil && !strings.Contains(err.Error(), tc.wantErr)) {
				t.Fatalf("%s settled=%s shortened=%s: %v, want %q", class, tc.settled, tc.shortened, err, tc.wantErr)
			}
			_, newErr := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 10), LogLevel: "error",
				AnswerCacheTTLs: map[string]time.Duration{class: tc.shortened}, AnswerCacheSettledTTLs: map[string]time.Duration{class: tc.settled}})
			if (newErr == nil) != (tc.wantErr == "") {
				t.Fatalf("New %s settled=%s shortened=%s: %v", class, tc.settled, tc.shortened, newErr)
			}
		}
	}
	for _, other := range []string{"patterns", "labels_handler", ""} {
		if err := ValidateAnswerCacheSettledTTL(other, time.Hour, 0); err == nil {
			t.Fatalf("%q accepted as an answer class", other)
		}
	}
}

// FuzzValidateAnswerCacheSettledTTL holds the validator to its rule on any
// durations, as the flags parse them: accepted exactly when the value is 0 or
// lies between the near-now TTL and the ceiling, and kept by New exactly when
// it lengthens the near-now TTL.
func FuzzValidateAnswerCacheSettledTTL(f *testing.F) {
	for _, seed := range []struct {
		class              uint8
		settled, shortened string
	}{{0, "1h", "0"}, {4, "5m", "0"}, {5, "15m", "0"}, {8, "1s", "0"}, {2, "168h0m0.000000001s", "0"}, {3, "-1s", "1m"}, {6, "30s", "45s"}, {9, "2562047h", "0"}} {
		f.Add(seed.class, seed.settled, seed.shortened)
	}
	f.Fuzz(func(t *testing.T, classIndex uint8, settledText, shortenedText string) {
		class := AnswerCacheTTLClasses[int(classIndex)%len(AnswerCacheTTLClasses)]
		settled, err1 := time.ParseDuration(settledText)
		shortened, err2 := time.ParseDuration(shortenedText)
		if err1 != nil || err2 != nil || ValidateAnswerCacheTTL(class, shortened) != nil {
			return
		}
		nearNow := answerNearNowTTL(class, shortened)
		want := settled == 0 || (settled >= nearNow && settled <= AnswerCacheSettledTTLCeiling)
		if got := ValidateAnswerCacheSettledTTL(class, settled, shortened) == nil; got != want {
			t.Fatalf("%s settled=%s shortened=%s: accepted %v, want %v", class, settled, shortened, got, want)
		}
		kept, err := newAnswerSettledTTLs(map[string]time.Duration{class: settled}, map[string]time.Duration{class: shortened})
		if (err == nil) != want {
			t.Fatalf("newAnswerSettledTTLs: %v", err)
		}
		if _, ok := kept[class]; ok != (want && settled > nearNow) {
			t.Fatalf("%s settled=%s near-now %s: kept %v", class, settled, nearNow, kept)
		}
	})
}

// Unset, 0, or equal to the near-now TTL (the built-in one or a shortened
// one), no class keeps a settled TTL: no request is settled, and the TTL
// gauge has no settled row.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLUnsetKeepsTTLsAndKeys(t *testing.T) {
	zero, equal := map[string]time.Duration{}, map[string]time.Duration{}
	for class, ttl := range answerTTLBuiltins {
		zero[class], equal[class] = 0, ttl
	}
	for name, cfg := range map[string]Config{
		"unset": {}, "zero": {AnswerCacheSettledTTLs: zero}, "built-in": {AnswerCacheSettledTTLs: equal},
		"shortened": {AnswerCacheTTLs: map[string]time.Duration{"series": 5 * time.Second}, AnswerCacheSettledTTLs: map[string]time.Duration{"series": 5 * time.Second}},
	} {
		p := newAnswerTTLProxy(t, cfg.AnswerCacheTTLs, func(c *Config) { c.AnswerCacheSettledTTLs = cfg.AnswerCacheSettledTTLs })
		if len(p.answerSettledTTLs) != 0 {
			t.Fatalf("%s: kept %v", name, p.answerSettledTTLs)
		}
		for class, r := range answerTTLKeyRequests() {
			r.Header.Set("X-Scope-OrgID", "team-a")
			if _, ok := p.settledAnswerFor(class, r); ok {
				t.Fatalf("%s %s: settled", name, class)
			}
		}
		for _, entry := range p.cacheTTLs() {
			if strings.HasSuffix(entry.Class, "_settled") {
				t.Fatalf("%s: gauge row %s", name, entry.Class)
			}
		}
	}
	p := newAnswerTTLProxy(t, nil, func(c *Config) { c.AnswerCacheSettledTTLs = map[string]time.Duration{"series": 2 * time.Hour} })
	var rows []string
	for _, entry := range p.cacheTTLs() {
		if strings.HasSuffix(entry.Class, "_settled") {
			rows = append(rows, entry.Class+"="+entry.TTL.String())
		}
	}
	if strings.Join(rows, ",") != "series_settled=2h0m0s" {
		t.Fatalf("gauge rows %v", rows)
	}
}

// The fence carries the settled TTL, the boundary, each tenant's epoch and the
// routing scope: replicas with another TTL or boundary, another tenant, a
// tenant map change and a delete all change it.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLFenceCarriesWhatDecidesTheTTL(t *testing.T) {
	r := answerTTLKeyRequests()["series"]
	fence := func(p *Proxy, org string) string {
		r := r.Clone(r.Context())
		r.Header.Set("X-Scope-OrgID", org)
		s, ok := p.settledAnswerFor("series", r)
		if !ok {
			t.Fatalf("not settled")
		}
		return s.fence
	}
	hour := map[string]time.Duration{"series": time.Hour}
	day := func(c *Config) { c.MetadataCacheFreshness = 24 * time.Hour }
	base := newAnswerTTLProxy(t, nil, day, func(c *Config) { c.AnswerCacheSettledTTLs = hour })
	want := fence(base, "team-a")
	if !regexp.MustCompile(`^@settled=1h0m0s,24h0m0s,q1h0m0s,e[0-9a-z]+,s[0-9a-f]{16}$`).MatchString(want) {
		t.Fatalf("fence %q", want)
	}
	if fence(base, "team-a") != want {
		t.Fatal("the fence of one request changed")
	}
	for name, got := range map[string]string{
		"another TTL":      fence(newAnswerTTLProxy(t, nil, day, func(c *Config) { c.AnswerCacheSettledTTLs = map[string]time.Duration{"series": 2 * time.Hour} }), "team-a"),
		"another boundary": fence(newAnswerTTLProxy(t, nil, func(c *Config) { c.AnswerCacheSettledTTLs = hour; c.MetadataCacheFreshness = time.Hour }), "team-a"),
		"another quiet period": fence(newAnswerTTLProxy(t, nil, day, func(c *Config) {
			c.AnswerCacheSettledTTLs = hour
			c.AnswerCacheSettledDeleteQuiet = 2 * time.Hour
		}), "team-a"),
		"another tenant": fence(base, "team-b"),
		"another mapping": fence(newAnswerTTLProxy(t, nil, day, func(c *Config) {
			c.AnswerCacheSettledTTLs = hour
			c.TenantMap = map[string]TenantMapping{"team-a": {AccountID: "9"}}
		}), "team-a"),
	} {
		if got == want {
			t.Fatalf("%s: the fence did not change: %q", name, got)
		}
	}
	// A tenant map reload changes the scope of the fence on a running proxy.
	base.ReloadTenantMap(map[string]TenantMapping{"team-a": {AccountID: "7"}})
	if fence(base, "team-a") == want {
		t.Fatal("a tenant map reload kept the fence")
	}
	// A multi-tenant request carries each member's key generation.
	if got := fence(base, "team-a|team-b"); !regexp.MustCompile(`,e[0-9a-z]+\.[0-9a-z]+,s`).MatchString(got) {
		t.Fatalf("multi-tenant fence %q", got)
	}
}

// A delete request through the proxy: the tenant's settled answers are not
// read again (a miss that asks VictoriaLogs), its answers are cached as
// near-now answers for the delete quiet period (VictoriaLogs runs the delete
// task in the background), and settled again after it, under the new epoch.
// The other tenant keeps its settled answers. A multi-tenant request that
// names the tenant misses too. Run with the default period (1h) and a
// configured 10m one.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLDeleteInvalidates(t *testing.T) {
	for _, tc := range []struct {
		name    string
		setting time.Duration
		quiet   time.Duration
	}{{"default 1h", 0, time.Hour}, {"configured 10m", 10 * time.Minute, 10 * time.Minute}} {
		t.Run(tc.name, func(t *testing.T) {
			_, backend := settledTTLBackend(t)
			const token = "settled-delete-token"
			p := settledTTLProxy(t, backend, map[string]time.Duration{"series": time.Hour, "query_range": time.Hour}, nil, func(c *Config) {
				c.DeleteAPIEnabled, c.DeleteAPIAuthToken = true, token
				c.AnswerCacheSettledDeleteQuiet = tc.setting
			})
			if p.answerSettledDeleteQuiet != tc.quiet {
				t.Fatalf("quiet period %s, want %s", p.answerSettledDeleteQuiet, tc.quiet)
			}
			target := "/loki/api/v1/series?match%5B%5D=" + url.QueryEscape(`{app=~".+"}`) + "&start=1762000000&end=1762007200"
			for _, org := range []string{"team-a", "team-b", "team-a|team-b"} {
				if s := settledGet(t, p, target, org); s.code != http.StatusOK || s.result != "miss" {
					t.Fatalf("%s cold %+v", org, s)
				}
				if s := settledGet(t, p, target, org); s.result != "hit" {
					t.Fatalf("%s repeat %+v", org, s)
				}
			}
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			del := httptest.NewRequest(http.MethodPost, "/loki/api/v1/delete?"+url.Values{"query": {`{app="team-a-secret-app"}`}, "start": {"1762000000"}, "end": {"1762007200"}}.Encode(), nil)
			del.Header.Set("X-Scope-OrgID", "team-a")
			del.Header.Set("X-Delete-Token", token)
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, del)
			if rec.Code != http.StatusNoContent {
				t.Fatalf("delete: %d %s", rec.Code, rec.Body)
			}
			if s := settledGet(t, p, target, "team-a"); s.result != "miss" || s.calls == 0 {
				t.Fatalf("team-a after the delete: %+v, want a miss that asks VictoriaLogs", s)
			}
			if s := settledGet(t, p, target, "team-a|team-b"); s.result != "miss" {
				t.Fatalf("team-a|team-b after the delete: %+v, want a miss", s)
			}
			if s := settledGet(t, p, target, "team-b"); s.result != "hit" || s.calls != 0 {
				t.Fatalf("team-b after team-a's delete: %+v, want its settled hit", s)
			}
			// A minute before the period ends, team-a's answer is still a
			// near-now one (series: 30s), so each ask 40s apart misses.
			restore := cache.AdvanceClockForTesting(tc.quiet - time.Minute)
			settledGet(t, p, target, "team-a")
			restore2 := cache.AdvanceClockForTesting(40 * time.Second)
			if s := settledGet(t, p, target, "team-a"); s.result != "miss" {
				restore2()
				restore()
				t.Fatalf("team-a inside the quiet period: %+v, want a miss (cached as near-now)", s)
			}
			restore2()
			restore()
			restore = cache.AdvanceClockForTesting(tc.quiet + time.Minute)
			defer restore()
			if s := settledGet(t, p, target, "team-a"); s.result != "miss" {
				t.Fatalf("team-a after the quiet period, first: %+v", s)
			}
			restore3 := cache.AdvanceClockForTesting(20 * time.Minute)
			defer restore3()
			if s := settledGet(t, p, target, "team-a"); s.result != "hit" || s.calls != 0 {
				t.Fatalf("team-a settled again under the new epoch: %+v", s)
			}
		})
	}
}

// The delete quiet period: accepted from 1m to 168h, refused outside by the
// validator and by New (0 in the Config is the 1h default). It is part of the
// settled key fence.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledDeleteQuietValidation(t *testing.T) {
	for _, ok := range []time.Duration{time.Minute, time.Hour, 168 * time.Hour} {
		if err := ValidateAnswerCacheSettledDeleteQuiet(ok); err != nil {
			t.Fatalf("%s refused: %v", ok, err)
		}
		p := newAnswerTTLProxy(t, nil, func(c *Config) { c.AnswerCacheSettledDeleteQuiet = ok })
		if p.answerSettledDeleteQuiet != ok {
			t.Fatalf("%s kept as %s", ok, p.answerSettledDeleteQuiet)
		}
	}
	for _, bad := range []time.Duration{0, time.Minute - time.Nanosecond, -time.Hour, 168*time.Hour + time.Nanosecond} {
		err := ValidateAnswerCacheSettledDeleteQuiet(bad)
		if err == nil || !strings.Contains(err.Error(), "must be from 1m0s to 168h0m0s") || !strings.Contains(err.Error(), "delete task") {
			t.Fatalf("%s: %v", bad, err)
		}
		if bad == 0 {
			continue // the Config's zero value is the default
		}
		if _, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 10), LogLevel: "error", AnswerCacheSettledDeleteQuiet: bad}); err == nil {
			t.Fatalf("New accepted %s", bad)
		}
	}
	if p := newAnswerTTLProxy(t, nil); p.answerSettledDeleteQuiet != DefaultAnswerSettledDeleteQuiet || DefaultAnswerSettledDeleteQuiet != time.Hour {
		t.Fatalf("default quiet period %s", p.answerSettledDeleteQuiet)
	}
}

// The epoch never goes back on a replica, and a lost entry never brings an
// old key generation back:
//   - replicas that share the disk tier share the generation of a tenant's
//     first settled request, a replica keeps its epoch until its recheck,
//     and a replica that restarts on the disk reads a delete made on another;
//   - a lost entry (a purge) gets a new generation, never the replica's own
//     (that one may be from before a delete made elsewhere), and keeps the
//     delete time the replica knows of;
//   - of two epochs the later delete wins, so a replica whose generation came
//     from a fast clock still takes a later delete;
//   - the memo stays bounded and keeps the tenants with a delete.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLEpochNeverGoesBack(t *testing.T) {
	disk, err := cache.NewDiskCache(cache.DiskCacheConfig{Path: filepath.Join(t.TempDir(), "l2.db"), MinTTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()
	shared := func() *cache.Cache {
		c := cache.New(time.Minute, 100)
		c.SetL2(disk)
		t.Cleanup(c.Close)
		return c
	}
	a, b := newAnswerEpochs(shared()), newAnswerEpochs(shared())
	first := a.epoch("team-a")
	if first.gen == 0 || first.deleted != 0 {
		t.Fatalf("first epoch %+v, want a generation and no delete", first)
	}
	disk.Flush()
	if got := b.epoch("team-a"); got.gen != first.gen || got.deleted != 0 {
		t.Fatalf("the other replica's first epoch %+v, want the shared generation %d", got, first.gen)
	}
	a.bump("team-a")
	disk.Flush()
	bumped := a.epoch("team-a")
	if bumped.gen <= first.gen || bumped.deleted == 0 {
		t.Fatalf("the delete gave %+v after %+v", bumped, first)
	}
	if got := b.epoch("team-a"); got.gen != first.gen {
		t.Fatalf("the other replica read the epoch before its recheck: %+v", got)
	}
	// A replica that restarts on the disk reads the delete.
	if got := newAnswerEpochs(shared()).epoch("team-a"); got.gen != bumped.gen || got.deleted != bumped.deleted {
		t.Fatalf("a restarted replica: %+v, want %+v", got, bumped)
	}
	restore := cache.AdvanceClockForTesting(answerSettledEpochRecheck + time.Second)
	defer restore()
	// The cache loses the entry (a purge): a new generation, the delete time
	// kept, and written back.
	a.c.PurgeAll()
	restore2 := cache.AdvanceClockForTesting(answerSettledEpochRecheck + time.Second)
	defer restore2()
	lost := a.epoch("team-a")
	if lost.gen == bumped.gen || lost.gen == first.gen || lost.deleted != bumped.deleted {
		t.Fatalf("after a purge: %+v, want a new generation and the delete time of %+v", lost, bumped)
	}
	if raw, ok := a.c.Get(answerEpochKey("team-a")); !ok || string(raw) != string(lost.encode()) {
		t.Fatalf("the epoch was not written back: %q %v", raw, ok)
	}
	// A second delete moves it forward again, never back.
	a.bump("team-a")
	second := a.epoch("team-a")
	if !second.newerThan(lost) || second.deleted <= bumped.deleted {
		t.Fatalf("a second delete gave %+v after %+v", second, lost)
	}
	// A replica whose generation is larger than any other (a fast clock)
	// still takes a delete made on another replica.
	c := newAnswerEpochs(shared())
	c.m["team-z"] = answerEpoch{gen: 1 << 62}
	a.bump("team-z")
	disk.Flush()
	if got, want := c.epoch("team-z"), a.epoch("team-z"); got.gen != want.gen || got.deleted != want.deleted {
		t.Fatalf("the replica with a large generation kept %+v, want the delete %+v", got, want)
	}
	// A stored entry that is no epoch is a lost one.
	for _, raw := range []string{"", "0", "0,0", "x,1", "1,-1", "12"} {
		if _, ok := decodeAnswerEpoch([]byte(raw)); ok {
			t.Fatalf("%q read as an epoch", raw)
		}
	}
	// The memo stays bounded: tenants with no delete are dropped past the bound.
	for i := 0; i < answerSettledEpochMemoMax+10; i++ {
		a.epoch("t" + strconv.Itoa(i))
	}
	a.mu.Lock()
	n, kept := len(a.m), a.m["team-a"]
	a.mu.Unlock()
	if n > answerSettledEpochMemoMax+2 || kept.deleted != second.deleted {
		t.Fatalf("memo holds %d tenants, team-a %+v", n, kept)
	}
}

// Replicas, or a restart, with different settings on one disk tier: a
// settled entry written under a settled TTL is never served by a process
// without it (it could be older than that process's TTL), processes with the
// same setting share it, and a process with another settled TTL or another
// delete quiet period reads neither. Covered for the read cache (index stats) and for the Loki answer
// cache's shared reply (query_range).
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLKeysFenceTheSharedTiers(t *testing.T) {
	q := url.QueryEscape(`{app=~".+"}`)
	for _, tc := range []struct{ class, target string }{
		{"index_stats", "/loki/api/v1/index/stats?query=" + q + "&start=1762000000&end=1762007200"},
		{"query_range", "/loki/api/v1/query_range?query=" + url.QueryEscape(`sum by (app) (count_over_time({app=~".+"}[5m]))`) + "&start=1762000000&end=1762007200&step=300"},
	} {
		t.Run(tc.class, func(t *testing.T) {
			_, backend := settledTTLBackend(t)
			disk, err := cache.NewDiskCache(cache.DiskCacheConfig{Path: filepath.Join(t.TempDir(), "l2.db"), MinTTL: time.Second})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = disk.Close() }()
			hour := map[string]time.Duration{tc.class: time.Hour}
			quiet := func(c *Config) { c.AnswerCacheSettledDeleteQuiet = 10 * time.Minute }
			for i, step := range []struct {
				name     string
				settings map[string]time.Duration
				opts     []testProxyOption
				wantMiss bool
			}{
				{"settled TTL writes", hour, nil, true},
				{"no setting does not read the settled entry", nil, nil, true},
				{"same settled TTL reads it from disk", hour, nil, false},
				{"another settled TTL reads neither", map[string]time.Duration{tc.class: 2 * time.Hour}, nil, true},
				{"another delete quiet period reads neither", hour, []testProxyOption{quiet}, true},
				{"the same quiet period reads its own", hour, []testProxyOption{quiet}, false},
			} {
				p := settledTTLProxy(t, backend, step.settings, disk, step.opts...)
				s := settledGet(t, p, tc.target, "team-a")
				disk.Flush()
				if s.code != http.StatusOK || (s.calls > 0) != step.wantMiss {
					t.Fatalf("step %d (%s): %+v", i, step.name, s)
				}
			}
		})
	}
}

// Tenant isolation: the settled answer of one tenant is never served to the
// other, on one replica or through a shared disk tier: each tenant reads its
// own rows from VictoriaLogs and gets its own values.
//
// conformance: cache-answer-settled-ttl
func TestAnswerCacheSettledTTLTenantIsolation(t *testing.T) {
	emu, backend := settledTTLBackend(t)
	settled := map[string]time.Duration{}
	for _, class := range AnswerCacheTTLClasses {
		settled[class] = time.Hour
	}
	disk, err := cache.NewDiskCache(cache.DiskCacheConfig{Path: filepath.Join(t.TempDir(), "l2.db"), MinTTL: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = disk.Close() }()
	first := settledTTLProxy(t, backend, settled, disk)
	for _, route := range tenantLeakRoutes() {
		if settledTTLClassOf[route.name] == "" {
			continue
		}
		if s := settledGet(t, first, route.target, "team-a"); s.code != http.StatusOK || strings.Contains(s.body, "team-b") {
			t.Fatalf("%s team-a: %+v", route.name, s)
		}
	}
	disk.Flush()
	second := settledTTLProxy(t, backend, settled, disk)
	for i, p := range []*Proxy{first, second} {
		for _, route := range tenantLeakRoutes() {
			if settledTTLClassOf[route.name] == "" {
				continue
			}
			before := emu.Calls("2:0")
			s := settledGet(t, p, route.target, "team-b")
			if s.code != http.StatusOK || strings.Contains(s.body, "team-a") {
				t.Fatalf("replica %d %s: team-b got team-a's data: %.200s", i, route.name, s.body)
			}
			if i == 0 && emu.Calls("2:0") == before {
				t.Fatalf("%s: team-b's first ask did not read its own rows", route.name)
			}
		}
	}
}

// settledAnswerCounts reads loki_vl_proxy_cache_settled_answers_total from
// the proxy's scrape, by `endpoint/result`.
func settledAnswerCounts(t *testing.T, p *Proxy) map[string]string {
	t.Helper()
	rec := httptest.NewRecorder()
	p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	out := map[string]string{}
	for _, line := range strings.Split(rec.Body.String(), "\n") {
		rest, ok := strings.CutPrefix(line, "loki_vl_proxy_cache_settled_answers_total{")
		if !ok {
			continue
		}
		labels, value, _ := strings.Cut(rest, "} ")
		var endpoint, result string
		for _, kv := range strings.Split(labels, ",") {
			k, v, _ := strings.Cut(kv, "=")
			v = strings.Trim(v, `"`)
			switch k {
			case "endpoint":
				endpoint = v
			case "result":
				result = v
			}
		}
		out[endpoint+"/"+result] = value
	}
	return out
}

// Through the real handlers and the VictoriaLogs emulator: a settled request
// counts miss_settled, its repeat hit, a near-now request not_settled, for
// each class with a settled TTL. A class without one is not counted, and a
// proxy without any setting exports nothing.
//
// conformance: cache-answer-settled-ttl, quality/answer-cache-settled-ttl
func TestAnswerCacheSettledAnswersCounterThroughHandlers(t *testing.T) {
	_, backend := settledTTLBackend(t)
	classes := map[string]bool{"query_range": true, "series": true, "volume": true, "detected_fields": true}
	settled := map[string]time.Duration{}
	for class := range classes {
		settled[class] = time.Hour
	}
	p := settledTTLProxy(t, backend, settled, nil)
	unset := settledTTLProxy(t, backend, nil, nil)
	want := map[string]string{}
	seen := map[string]bool{}
	for _, route := range tenantLeakRoutes() {
		class := settledTTLClassOf[route.name]
		if class == "" {
			continue
		}
		for _, proxy := range []*Proxy{p, unset} {
			settledGet(t, proxy, route.target, "team-a")
			settledGet(t, proxy, route.target, "team-a")
			settledGet(t, proxy, nearNowTarget(route.target, time.Now()), "team-a")
		}
		if !classes[class] || seen[class] {
			continue // index stats, labels...: no settled TTL, not counted
		}
		seen[class] = true
		want[class+"/miss_settled"], want[class+"/hit"], want[class+"/not_settled"] = "1", "1", "1"
	}
	got := settledAnswerCounts(t, p)
	// query_range has two routes (logs and metric): two of each.
	want["query_range/miss_settled"], want["query_range/hit"], want["query_range/not_settled"] = "2", "2", "2"
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("counts %v\nwant %v", got, want)
	}
	if got := settledAnswerCounts(t, unset); len(got) != 0 {
		t.Fatalf("a proxy without settled TTLs exported %v", got)
	}
}

// A Drilldown chart looks the response cache up before the chart layer's own
// read (drilldown_chart_partial.go). That lookup takes the key and TTL of
// compatCacheMiddleware, the settled fence included: a settled chart is
// looked up once (the middleware does not look again after the layer's
// miss), the repeat is a hit that asks VictoriaLogs nothing, and both are
// counted.
//
// conformance: cache-answer-settled-ttl, quality/answer-cache-settled-ttl
func TestAnswerCacheSettledTTLDrilldownChartLooksUpTheFencedKey(t *testing.T) {
	now := time.Now().Truncate(10 * time.Second)
	rows := extentJSONFixture(now.Add(-6*time.Hour), 6*time.Hour)
	srv, fake := newPushdownFakeVL(t, rows, nil)
	fake.stored = NewLabelTranslator(LabelStyleUnderscores, nil).ToVL
	held := &holdingVL{inner: srv.Config.Handler}
	heldSrv := httptest.NewServer(held)
	t.Cleanup(heldSrv.Close)
	c := cache.New(time.Hour, 100000)
	t.Cleanup(c.Close)
	compat := cache.New(time.Hour, 1000)
	t.Cleanup(compat.Close)
	p, err := New(Config{
		BackendURL: heldSrv.URL, Cache: c, CompatCache: compat, LogLevel: "error", DisableLabelsCacheWarm: true,
		QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour,
		DrilldownMaxStaleness: 2 * time.Hour, DrilldownAnswerBudget: 50 * time.Millisecond, DrilldownMaxBackgroundRefreshes: 16,
		AnswerCacheSettledTTLs: map[string]time.Duration{"query_range": time.Hour}, QueryRangeFreshness: 10 * time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.storeBackendVersion("v1.50.0", "v1.50.0")
	p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	lookups := func() (n int64) {
		for _, layer := range compat.LayerStats() {
			n += layer.L1.Requests
		}
		return n
	}
	query := `sum by (app) (count_over_time({app="api"} [10s]))`
	end := now.Add(-30 * time.Minute) // settled: ended more than the 10m boundary ago
	first := chartRequest(t, mux, query, end.Add(-time.Hour), end, 10*time.Second, true)
	if first.code != http.StatusOK || first.stale || len(first.result) == 0 {
		t.Fatalf("first answer %+v", first)
	}
	if n := lookups(); n != 1 {
		t.Fatalf("a missed settled Drilldown chart looked the response cache up %d times, want once", n)
	}
	before := held.calls.Load()
	again := chartRequest(t, mux, query, end.Add(-time.Hour), end, 10*time.Second, true)
	if again.code != http.StatusOK || again.stale || len(again.warnings) != 0 {
		t.Fatalf("repeat answered %+v", again)
	}
	if calls := held.calls.Load(); calls != before {
		t.Fatalf("the settled repeat made %d VictoriaLogs calls", calls-before)
	}
	got := settledAnswerCounts(t, p)
	if got["query_range/miss_settled"] != "1" || got["query_range/hit"] != "1" || len(got) != 2 {
		t.Fatalf("settled answer counts %v, want one miss_settled and one hit", got)
	}
}

// conformance: cache-answer-settled-ttl, log-order-observation
func TestAnswerCacheOverlappingEpochMiss(t *testing.T) {
	c := cache.New(time.Minute, 100)
	defer c.Close()
	e := newAnswerEpochs(c)
	// Two lookups have already observed the same empty memo and storage.
	now := cache.Now().UnixNano()
	first := e.finishEpochRead("a", now, 0, answerEpoch{}, false)
	if other := e.finishEpochRead("a", now+1, 0, answerEpoch{}, false); other.gen != first.gen {
		t.Fatalf("concurrent misses split the generation: %v vs %v", first, other)
	}
	// A later loss must rotate even if the earlier generation was local.
	lost := e.finishEpochRead("a", now+2, first.gen, answerEpoch{}, false)
	if lost.gen <= first.gen {
		t.Fatal("reused lost epoch")
	}
	// Another reader may have recovered an older replica's entry while
	// this request found storage empty. That entry cannot prove freshness.
	remote := e.finishEpochRead("b", now, 0, answerEpoch{gen: 1}, true)
	if replacement := e.finishEpochRead("b", now+1, 0, answerEpoch{}, false); replacement.gen <= remote.gen {
		t.Fatal("revived a lost stored generation")
	}
	e.bump("a")
	deleted := e.epoch("a")
	after := e.finishEpochRead("a", now, lost.gen, answerEpoch{}, false)
	if deleted.deleted == 0 || after.deleted != deleted.deleted || after.gen < deleted.gen {
		t.Fatalf("miss crossed deletion: %v vs %v", deleted, after)
	}
}
