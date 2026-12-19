package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// conformance: observability-slow-query-log, observability-query-flow
func TestQueryAnalyticsModes(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "backend overloaded", http.StatusBadGateway)
	}))
	defer backend.Close()
	const query = `{app="analytics-test"}`
	var reference string
	for _, mode := range []string{"off", "basic", "detailed"} {
		t.Run(mode, func(t *testing.T) {
			detailed := mode == "detailed"
			c := cache.New(time.Minute, 100)
			defer c.Close()
			p, err := New(Config{BackendURL: backend.URL, Cache: c, LogLevel: "error", BasicQueryAnalytics: mode == "basic", EnableQueryAnalytics: detailed, AdminAuthToken: "private"})
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = p.Shutdown(context.Background()) }()
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			get := func(path string, auth bool) *httptest.ResponseRecorder {
				req := httptest.NewRequest(http.MethodGet, path, nil)
				if auth {
					req.Header.Set("X-Admin-Token", "private")
				}
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, req)
				return w
			}
			answer := get("/loki/api/v1/query_range?query="+url.QueryEscape(query), false)
			if answer.Code != 500 || answer.Body.Len() == 0 {
				t.Fatalf("unexpected error %d %q", answer.Code, answer.Body.String())
			}
			if reference == "" {
				reference = answer.Body.String()
			} else if reference != answer.Body.String() {
				t.Fatalf("error changed: %q vs %q", reference, answer.Body.String())
			}
			stats := p.GetQueryTracker().TopByFrequency(1)
			if detailed {
				if len(stats) != 1 || stats[0].Query != query || stats[0].Errors != 1 {
					t.Fatalf("unexpected tracker data: %+v", stats)
				}
				if get("/debug/queries", false).Code != 401 || get("/debug/queries", true).Code != 200 {
					t.Fatal("expected protected query history")
				}
			} else if len(stats) != 0 || p.GetQueryTracker().TotalQueries.Load() != 0 || get("/debug/queries", true).Code != 404 {
				t.Fatal("history enabled")
			}
			w := httptest.NewRecorder()
			p.metrics.Handler(w, httptest.NewRequest("GET", "/metrics", nil))
			body := w.Body.String()
			if strings.Contains(body, "analytics-test") {
				t.Fatal("query in metrics")
			}
			if mode == "off" {
				if strings.Contains(body, "loki_vl_proxy_query_read_path_total") || strings.Contains(body, "loki_vl_proxy_backend_age_reads_total") {
					t.Fatal("analytics counters enabled")
				}
				return
			}
			for _, name := range []string{"query_read_path_total", "query_backend_attempts_total"} {
				found := false
				for _, line := range strings.Split(body, "\n") {
					if strings.HasPrefix(line, "loki_vl_proxy_"+name+`{read_path="backend_only",family=`) && strings.HasSuffix(line, " 1") {
						found = true
					}
				}
				if !found {
					t.Fatal("missing backend count for " + name)
				}
			}
		})
	}
}
