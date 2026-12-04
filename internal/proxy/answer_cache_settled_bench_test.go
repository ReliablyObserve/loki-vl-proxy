package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// answerCacheHitPathTargets are a settled query_range (the Loki answer cache),
// a settled index stats (the read cache behind it) and a query_range that
// ends 5 minutes before now (neither near-now nor settled).
func answerCacheHitPathTargets() map[string]string {
	q := url.QueryEscape(`{app=~".+"}`)
	metric := url.QueryEscape(`sum by (app) (count_over_time({app=~".+"}[5m]))`)
	end := time.Now().Add(-5 * time.Minute).Unix()
	return map[string]string{
		"query_range_settled": "/loki/api/v1/query_range?query=" + metric + "&start=1762000000&end=1762007200&step=300",
		"index_stats_settled": "/loki/api/v1/index/stats?query=" + q + "&start=1762000000&end=1762007200",
		"query_range_recent":  "/loki/api/v1/query_range?query=" + metric + "&start=" + strconv.FormatInt(end-7200, 10) + "&end=" + strconv.FormatInt(end, 10) + "&step=300",
	}
}

// benchAnswerCacheHitPath measures a cache hit through the routes: the key,
// the TTL choice and the lookup, for each target, with cfg applied.
func benchAnswerCacheHitPath(b *testing.B, name string, cfg func(*Config)) {
	emu := &vlemu.Tenants{Rows: tenantLeakRows()}
	srv := httptest.NewServer(emu.Handler())
	defer srv.Close()
	c := Config{
		BackendURL: srv.URL, Cache: cache.New(time.Hour, 10000), CompatCache: cache.New(time.Hour, 10000), LogLevel: "error", AuthEnabled: true,
		TenantMap:              map[string]TenantMapping{"team-a": {AccountID: "1", ProjectID: "0"}},
		MetadataCacheFreshness: 24 * time.Hour, MaxStatsCacheFreshness: 10 * time.Minute, QueryRangeFreshness: 10 * time.Minute,
		RecentTailRefreshEnabled: true, RecentTailRefreshWindow: 2 * time.Minute, RecentTailRefreshMaxStaleness: time.Hour,
	}
	if cfg != nil {
		cfg(&c)
	}
	p, err := New(c)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	for target, path := range answerCacheHitPathTargets() {
		get := func() int {
			r := httptest.NewRequest(http.MethodGet, path, nil)
			r.Header.Set("X-Scope-OrgID", "team-a")
			w := httptest.NewRecorder()
			mux.ServeHTTP(w, r)
			return w.Code
		}
		if code := get(); code != http.StatusOK {
			b.Fatalf("%s: %d", target, code)
		}
		b.Run(name+"/"+target, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				get()
			}
		})
	}
}

// BenchmarkAnswerCacheHitPath is the hit path without settled TTLs: the
// base of the comparison (it runs on main as it is).
func BenchmarkAnswerCacheHitPath(b *testing.B) {
	benchAnswerCacheHitPath(b, "unset", nil)
}

// BenchmarkAnswerCacheSettledHitPath is the same hit path with a settled TTL
// for query_range and index_stats.
func BenchmarkAnswerCacheSettledHitPath(b *testing.B) {
	benchAnswerCacheHitPath(b, "settled", func(c *Config) {
		c.AnswerCacheSettledTTLs = map[string]time.Duration{"query_range": time.Hour, "index_stats": time.Hour}
	})
}

// BenchmarkSettledAnswerFor measures the settled decision and fence alone:
// no setting, a setting for another class, a near-now window and a settled
// one (the epoch memo warm).
func BenchmarkSettledAnswerFor(b *testing.B) {
	settledReq := httptest.NewRequest(http.MethodGet, answerCacheHitPathTargets()["query_range_settled"], nil)
	recentReq := httptest.NewRequest(http.MethodGet, answerCacheHitPathTargets()["query_range_recent"], nil)
	for _, r := range []*http.Request{settledReq, recentReq} {
		r.Header.Set("X-Scope-OrgID", "team-a")
		_ = r.ParseForm()
	}
	for _, tc := range []struct {
		name    string
		settled map[string]time.Duration
		r       *http.Request
	}{
		{"unset", nil, settledReq},
		{"other_class", map[string]time.Duration{"series": time.Hour}, settledReq},
		{"recent", map[string]time.Duration{"query_range": time.Hour}, recentReq},
		{"settled", map[string]time.Duration{"query_range": time.Hour}, settledReq},
	} {
		p, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 100), LogLevel: "error", AnswerCacheSettledTTLs: tc.settled, QueryRangeFreshness: 10 * time.Minute})
		if err != nil {
			b.Fatal(err)
		}
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = p.settledAnswerFor("query_range", tc.r)
			}
		})
		_ = p.Shutdown(context.Background())
	}
}

// BenchmarkSettledEpochRead is the tenant epoch read of a settled request
// (answerEpochs.epoch): a memo hit, a recheck that reads the stored epoch,
// and a recheck that finds the entry lost and writes a new generation.
func BenchmarkSettledEpochRead(b *testing.B) {
	for _, tc := range []struct {
		name  string
		setup func(e *answerEpochs)
	}{
		{"memo_hit", func(*answerEpochs) {}},
		{"recheck_stored", func(e *answerEpochs) {
			e.mu.Lock()
			e.m = map[string]answerEpoch{}
			e.mu.Unlock()
		}},
		{"recheck_lost", func(e *answerEpochs) {
			e.mu.Lock()
			e.m = map[string]answerEpoch{}
			e.mu.Unlock()
			e.c.Invalidate(answerEpochKey("team-a"))
		}},
	} {
		b.Run(tc.name, func(b *testing.B) {
			c := cache.New(time.Minute, 1000)
			defer c.Close()
			e := newAnswerEpochs(c)
			e.epoch("team-a")
			b.ReportAllocs()
			for b.Loop() {
				tc.setup(e)
				_ = e.epoch("team-a")
			}
		})
	}
}
