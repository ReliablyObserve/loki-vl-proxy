package proxy

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkDrilldownChartLayer times a metric query_range through the shipped
// mux on a response cache hit, with -drilldown-max-staleness on, for the
// clients the Drilldown chart layer passes through (an API client, Explore)
// and for Drilldown charts: a historic window passes through, a near-now one
// is answered by the layer from the response cache (no parse, record lookup
// or detached read).
func BenchmarkDrilldownChartLayer(b *testing.B) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"_time":"2026-11-13T10:30:00Z","app":"nginx","hits":"3"}` + "\n"))
	}))
	defer backend.Close()
	p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(time.Minute, 1000), CompatCache: cache.New(time.Minute, 1000), LogLevel: "error",
		DrilldownMaxStaleness: 5 * time.Minute, DrilldownAnswerBudget: time.Second, DrilldownMaxBackgroundRefreshes: 16,
		DrilldownChartMaxBytes: 256 * 1024})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(b.Context()) }()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	historic := time.Now().Add(-2 * time.Hour).Truncate(time.Minute)
	nearNow := time.Now().Truncate(time.Minute)
	for _, client := range []struct {
		name, tags string
		end        time.Time
	}{
		{"api", "", historic},
		{"explore", "Source=grafana-explore", historic},
		{"explore-near-now", "Source=grafana-explore", nearNow},
		{"drilldown-historic", "Source=grafana-lokiexplore-app", historic},
		{"drilldown-near-now", "Source=grafana-lokiexplore-app", nearNow},
	} {
		b.Run(client.name, func(b *testing.B) {
			target := `/loki/api/v1/query_range?query=sum+by+%28app%29+%28count_over_time%28%7Bapp%3D%22nginx%22%7D%5B1m%5D%29%29&step=60` +
				"&start=" + strconv.FormatInt(client.end.Add(-time.Hour).UnixNano(), 10) + "&end=" + strconv.FormatInt(client.end.UnixNano(), 10)
			req := httptest.NewRequest(http.MethodGet, target, nil)
			req.Header.Set("X-Scope-OrgID", "0")
			if client.tags != "" {
				req.Header.Set("X-Query-Tags", client.tags)
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req) // fill the cache
			if rec.Code != http.StatusOK {
				b.Fatalf("%d %s", rec.Code, rec.Body)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				rec := httptest.NewRecorder()
				mux.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					b.Fatalf("%d %s", rec.Code, rec.Body)
				}
			}
		})
	}
	// A near-now Drilldown chart the response cache does not hold: a new
	// window (and chart length) per request, so each is a first view that
	// reads the backend.
	b.Run("drilldown-near-now-miss", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			start := nearNow.Add(-time.Hour - time.Duration(i+1)*time.Minute)
			req := httptest.NewRequest(http.MethodGet, `/loki/api/v1/query_range?query=sum+by+%28app%29+%28count_over_time%28%7Bapp%3D%22nginx%22%7D%5B1m%5D%29%29&step=60`+
				"&start="+strconv.FormatInt(start.UnixNano(), 10)+"&end="+strconv.FormatInt(nearNow.UnixNano(), 10), nil)
			req.Header.Set("X-Scope-OrgID", "0")
			req.Header.Set("X-Query-Tags", "Source=grafana-lokiexplore-app")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				b.Fatalf("%d %s", rec.Code, rec.Body)
			}
		}
	})
}
