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
)

// BenchmarkDrilldownAnswerMissPath measures a response cache miss of
// /index/stats and /labels (each request moves its window by a second), as an
// Explore client and as Logs Drilldown sends it, against an undelayed stub
// VictoriaLogs.
func BenchmarkDrilldownAnswerMissPath(b *testing.B) {
	stub := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/select/logsql/query" {
			_, _ = w.Write([]byte(`{"entries":"7","streams":"2"}` + "\n"))
			return
		}
		_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1},{"value":"pod","hits":1}]}`))
	})
	srv := httptest.NewServer(stub)
	b.Cleanup(srv.Close)
	for _, path := range []string{"/loki/api/v1/index/stats", "/loki/api/v1/labels"} {
		for _, tags := range []string{"", "Source=grafana-lokiexplore-app"} {
			name := path[len("/loki/api/v1/"):] + "/explore"
			if tags != "" {
				name = path[len("/loki/api/v1/"):] + "/drilldown"
			}
			b.Run(name, func(b *testing.B) {
				c := cache.New(time.Hour, 1000000)
				b.Cleanup(c.Close)
				p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", DisableLabelsCacheWarm: true, MetadataInventoryParallelism: -1, DrilldownMaxStaleness: 5 * time.Minute, DrilldownAnswerBudget: time.Second, DrilldownMaxBackgroundRefreshes: 16})
				if err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
				mux := http.NewServeMux()
				p.RegisterRoutes(mux)
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					e := time.Now().Add(-time.Duration(b.N-i) * time.Second) // a moved near-now window
					q := url.Values{"query": {`{app="a"}`}, "start": {strconv.FormatInt(e.Add(-3*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(e.UnixNano(), 10)}}
					req := httptest.NewRequest(http.MethodGet, path+"?"+q.Encode(), nil)
					req.Header.Set("X-Scope-OrgID", "1")
					if tags != "" {
						req.Header.Set("X-Query-Tags", tags)
					}
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, req)
					if rec.Code != http.StatusOK {
						b.Fatalf("status %d", rec.Code)
					}
				}
			})
		}
	}
}

// BenchmarkDrilldownAnswerNewRange measures the first Logs Drilldown /labels
// of a view and range no replica answered (a new query each request, 3h), the
// path that looks up the last answers of the shorter ranges before reading an
// undelayed stub VictoriaLogs.
func BenchmarkDrilldownAnswerNewRange(b *testing.B) {
	stub := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1},{"value":"pod","hits":1}]}`))
	})
	srv := httptest.NewServer(stub)
	b.Cleanup(srv.Close)
	c := cache.New(time.Hour, 1000000)
	b.Cleanup(c.Close)
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", DisableLabelsCacheWarm: true, MetadataInventoryParallelism: -1, DrilldownMaxStaleness: 5 * time.Minute, DrilldownAnswerBudget: time.Second, DrilldownMaxBackgroundRefreshes: 16})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	e := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		q := url.Values{"query": {`{app="a` + strconv.Itoa(i) + `"}`}, "start": {strconv.FormatInt(e.Add(-3*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(e.UnixNano(), 10)}}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels?"+q.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "1")
		req.Header.Set("X-Query-Tags", "Source=grafana-lokiexplore-app")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			b.Fatalf("status %d", rec.Code)
		}
	}
}
