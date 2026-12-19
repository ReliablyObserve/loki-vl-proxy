package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// BenchmarkQueryVisibility compares off, basic and detailed analytics. Measure the registered handler chain, including a fresh request,
// response capture, and the same in-process VictoriaLogs fixture in each arm.
// The administrative read and JSON decoding run outside the timed region.
// Run with -run '^$' -bench '^BenchmarkQueryVisibility$' -benchmem -count=5.
//
// conformance: observability-slow-query-log, observability-query-flow
func BenchmarkQueryVisibility(b *testing.B) {
	for _, route := range tenantLeakRoutes() {
		switch route.name {
		case "labels", "label values", "query_range logs", "query_range metric":
			want := strings.NewReplacer("{t}", "team-a", "{n}", "2").Replace(route.want)
			benchmarkVisibilityPair(b, strings.ReplaceAll(route.name, " ", "_"), route.target, want, "cache_only", 0)
		}
	}
	benchmarkVisibilityPair(b, "reversed", "/loki/api/v1/query_range?query=%7Bapp%3D%22api%22%7D&start=1762007200&end=1762000000&step=60", lokierr.EndBeforeStart().Text(), "no_observed_read", 0)
	// A moving range of settled minute buckets. Backward shifts add a new
	// first bucket or an entire disjoint hour.
	metric := "/loki/api/v1/query_range?step=60&query=" + url.QueryEscape(`sum(count_over_time({app=~".+"}[1m]))`)
	benchmarkVisibilityPair(b, "count_over_time", metric, `"values":[[`, "backend_only", 2*time.Hour)
	benchmarkVisibilityPair(b, "count_over_time", metric, `"values":[[`, "cache_and_backend", time.Minute)
}

func benchmarkVisibilityPair(b *testing.B, name, target, want, path string, shift time.Duration) {
	b.Helper()
	for _, mode := range []string{"off", "basic", "detailed"} {
		enabled := mode == "detailed"
		b.Run(fmt.Sprintf("%s/%s/analytics=%s", name, path, mode), func(b *testing.B) {
			compat := cache.New(time.Hour, 100)
			b.Cleanup(compat.Close)
			p := benchBackendProxy(b, Config{CompatCache: compat, AuthEnabled: true, EnableQueryAnalytics: enabled, BasicQueryAnalytics: mode == "basic",
				TenantMap:             map[string]TenantMapping{"team-a": {AccountID: "1", ProjectID: "0"}},
				QueryRangeExtentCache: path == "cache_and_backend", QueryRangeExtentCacheTTL: time.Hour,
			})
			p.storeBackendVersion("v1.50.0", "v1.50.0")
			emu := (&vlemu.Tenants{Rows: tenantLeakRows()}).Handler()
			if shift != 0 {
				// Use a full stats grid so each shift has the same response shape.
				// Serve the fixture directly, without timing network I/O.
				stats := statsRangeSynthVL(b, 1)
				b.Cleanup(stats.Close)
				emu = stats.Config.Handler
			}
			var calls atomic.Int64
			p.client.Transport = benchRoundTrip(func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				if r.Body != nil {
					defer r.Body.Close()
				}
				rec := httptest.NewRecorder()
				emu.ServeHTTP(rec, r)
				resp := rec.Result()
				resp.Request = r
				return resp, nil
			})
			// Install the observer after replacing the transport so actual reads
			// remain visible, just as on a network-backed proxy.
			if p.observeQueryCosts() {
				p.observeVLReads()
			}
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			h := shippedChain(mux)
			status := http.StatusOK
			if path == "no_observed_read" {
				status = http.StatusBadRequest
			}
			end := time.Unix(1762007220, 0).UTC()
			ask := func() *httptest.ResponseRecorder {
				u := target
				if shift != 0 {
					u += fmt.Sprintf("&start=%d&end=%d", end.Add(-time.Hour).UnixNano(), end.UnixNano())
					end = end.Add(-shift)
				}
				req := httptest.NewRequest(http.MethodGet, u, nil)
				req.Header.Set("X-Scope-OrgID", "team-a")
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if shift != 0 {
					p.statsExtentStores.wait()
				}
				if rec.Code != status {
					b.Fatalf("HTTP %d, want %d: %.256s", rec.Code, status, rec.Body.Bytes())
				}
				return rec
			}
			checkAnswer := func(rec *httptest.ResponseRecorder) {
				if status == http.StatusBadRequest {
					if got := readErrorBody(b, rec.Header(), rec.Body.Bytes()); got.Error != want {
						b.Fatalf("error %q, want %q", got.Error, want)
					}
				} else if !bytes.Contains(rec.Body.Bytes(), []byte(want)) {
					b.Fatalf("missing fixture marker %q in %.256s", want, rec.Body.Bytes())
				}
			}
			checkPath := func(n int64) {
				var out struct {
					Callers metrics.CallerView `json:"callers"`
				}
				view := httptest.NewRecorder()
				p.queryTracker.Handler(view, httptest.NewRequest(http.MethodGet, "/debug/queries", nil))
				if err := json.Unmarshal(view.Body.Bytes(), &out); err != nil {
					b.Fatal(err)
				}
				recent := out.Callers.RecentRequests
				if !enabled {
					if len(recent) != 0 || p.queryTracker.TotalQueries.Load() != 0 {
						b.Fatalf("unexpected history in %s mode", mode)
					}
					return
				}
				if len(recent) == 0 || recent[0].Visibility == nil {
					b.Fatal("missing query observation")
				}
				v := recent[0].Visibility
				if v.ReadPath != path || int64(v.Primary.Calls) != n || v.Cold.Calls != 0 {
					b.Fatalf("want %s with %d attempts, got %+v", path, n, v)
				}
			}
			checkAnswer(ask())
			before := calls.Load()
			checkAnswer(ask())
			perRequest := calls.Load() - before
			if (perRequest > 0) != (shift != 0) {
				b.Fatalf("unexpected backend attempts for %s: %d", path, perRequest)
			}
			checkPath(perRequest)
			before = calls.Load()
			b.ReportAllocs()
			var last *httptest.ResponseRecorder
			var responseBytes int64
			for b.Loop() {
				last = ask()
				responseBytes += int64(last.Body.Len())
			}
			total := calls.Load() - before
			if total != int64(b.N)*perRequest {
				b.Fatalf("read count drifted: %d attempts for %d requests, want %d per request", total, b.N, perRequest)
			}
			checkAnswer(last)
			checkPath(perRequest)
			b.ReportMetric(float64(total)/float64(b.N), "vl-calls/op")
			b.ReportMetric(float64(responseBytes)/float64(b.N), "response-B/op")
		})
	}
}
