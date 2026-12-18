package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// The time shape reads the window as the client sent it: how near now it ends
// (the endpoint's near-now window, then -query-range-freshness) and the grid
// its start lies on.
//
// conformance: observability-cache-reuse-signals
func TestRequestTimeShape(t *testing.T) {
	p := &Proxy{recentTailRefreshEnabled: true, recentTailRefreshWindow: 2 * time.Minute, queryRangeFreshness: 10 * time.Minute, metadataCacheFreshness: 10 * time.Minute}
	now := time.Unix(1_800_000_000, 0)
	ns := func(d time.Duration) string { return strconv.FormatInt(now.Add(-d).UnixNano(), 10) }
	for _, tc := range []struct {
		name, endpoint string
		form           url.Values
		end            metrics.TimeShapeEnd
		start          metrics.TimeShapeStart
		ok             bool
	}{
		{"no end is now", "query_range", url.Values{}, metrics.TimeShapeEndNearNow, metrics.TimeShapeStartNone, true},
		{"near now, step grid", "query_range", url.Values{"start": {ns(time.Hour)}, "end": {ns(30 * time.Second)}, "step": {"60"}}, metrics.TimeShapeEndNearNow, metrics.TimeShapeStartStep, true},
		{"fresh, minute but not step", "query_range", url.Values{"start": {ns(time.Hour - time.Minute)}, "end": {ns(5 * time.Minute)}, "step": {"7200"}}, metrics.TimeShapeEndFresh, metrics.TimeShapeStartMinute, true},
		{"settled, off grid", "query_range", url.Values{"start": {ns(time.Hour + 1234*time.Millisecond)}, "end": {ns(time.Hour)}, "step": {"60"}}, metrics.TimeShapeEndSettled, metrics.TimeShapeStartNone, true},
		{"rfc3339 bounds", "query_range", url.Values{"start": {now.Add(-2 * time.Hour).UTC().Format(time.RFC3339)}, "end": {now.Add(-time.Hour).UTC().Format(time.RFC3339)}, "step": {"5s"}}, metrics.TimeShapeEndSettled, metrics.TimeShapeStartStep, true},
		{"instant time", "query", url.Values{"time": {ns(0)}}, metrics.TimeShapeEndNearNow, metrics.TimeShapeStartMinute, true},
		{"labels near now by metadata freshness", "labels", url.Values{"start": {ns(time.Hour)}, "end": {ns(5 * time.Minute)}}, metrics.TimeShapeEndNearNow, metrics.TimeShapeStartMinute, true},
		{"future end is now", "query_range", url.Values{"end": {strconv.FormatInt(now.Add(time.Hour).UnixNano(), 10)}}, metrics.TimeShapeEndNearNow, metrics.TimeShapeStartNone, true},
		{"bad end", "query_range", url.Values{"end": {"yesterday"}}, 0, 0, false},
		{"bad start", "query_range", url.Values{"start": {"x"}}, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodGet, "/x?"+tc.form.Encode(), nil)
			end, start, ok := p.requestTimeShape(tc.endpoint, r, now, readClientWindow(tc.endpoint, r))
			if ok != tc.ok || (ok && (end != tc.end || start != tc.start)) {
				t.Fatalf("got %v %v %v, want %v %v %v", end, start, ok, tc.end, tc.start, tc.ok)
			}
		})
	}
	// Grafana's integer bounds are read without allocating.
	r := httptest.NewRequest(http.MethodGet, "/x?"+url.Values{"start": {ns(time.Hour)}, "end": {ns(0)}, "step": {"60"}}.Encode(), nil)
	_ = r.FormValue("start")
	if allocs := testing.AllocsPerRun(100, func() { p.requestTimeShape("query_range", r, now, readClientWindow("query_range", r)) }); allocs != 0 && !raceDetectorEnabled {
		t.Fatalf("%v allocations", allocs)
	}
}

// signalsScrape is the proxy's /metrics text.
func signalsScrape(p *Proxy) string {
	rec := httptest.NewRecorder()
	p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return rec.Body.String()
}

// The Loki answer cache's outcome counts once per client request, by
// endpoint: a miss, then the repeat's hit; a client that went away counts as
// canceled, not bad_request; the requests count in the time shape.
//
// conformance: observability-cache-reuse-signals
func TestAnswerCacheOutcomeAndCancelsPerRequest(t *testing.T) {
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"_time":"2026-01-01T00:00:00Z","_msg":"line","_stream":"{app=\"a\"}","app":"a"}`+"\n")
	}))
	t.Cleanup(vl.Close)
	p, err := New(Config{BackendURL: vl.URL, Cache: cache.New(time.Minute, 1000), CompatCache: cache.New(time.Minute, 1000), LogLevel: "error"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	end := time.Now().Add(-2 * time.Hour).Truncate(time.Minute)
	q := url.Values{"query": {`{app="a"}`}, "start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "limit": {"10"}}
	for i := 0; i < 2; i++ {
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+q.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "0")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d: %s", rec.Code, rec.Body)
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+url.Values{"query": {`{app="b"}`}}.Encode(), nil).WithContext(ctx)
	req.Header.Set("X-Scope-OrgID", "0")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	if rec.Code != 499 {
		t.Fatalf("canceled request answered %d", rec.Code)
	}
	body := signalsScrape(p)
	for series, want := range map[string]int{
		`loki_vl_proxy_cache_hits_by_endpoint{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range"}`:                   1,
		`loki_vl_proxy_cache_misses_by_endpoint{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range"}`:                 2,
		`loki_vl_proxy_client_errors_total{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range",reason="canceled"}`:    1,
		`loki_vl_proxy_client_errors_total{system="loki",direction="downstream",endpoint="query_range",route="/loki/api/v1/query_range",reason="bad_request"}`: 0,
		`loki_vl_proxy_request_time_shape_total{endpoint="query_range",end="settled",start_aligned="minute"}`:                                                  2,
		`loki_vl_proxy_request_time_shape_total{endpoint="query_range",end="near_now",start_aligned="none"}`:                                                   1,
	} {
		if !strings.Contains(body, fmt.Sprintf("%s %d\n", series, want)) {
			t.Errorf("want %s %d\n%s", series, want, grepLines(body, "by_endpoint{system=\"loki\",direction=\"downstream\",endpoint=\"query_range\""))
		}
	}
}

// A near-now request that finds a cached answer older than the max staleness
// fetches it again and counts one freshness bypass.
//
// conformance: observability-cache-reuse-signals
func TestFreshnessBypassIsCounted(t *testing.T) {
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"_time":"2026-01-01T00:00:00Z","_msg":"line","_stream":"{app=\"a\"}","app":"a"}`+"\n")
	}))
	t.Cleanup(vl.Close)
	p, err := New(Config{BackendURL: vl.URL, Cache: cache.New(time.Minute, 1000), CompatCache: cache.New(time.Minute, 1000), LogLevel: "error",
		RecentTailRefreshEnabled: true, RecentTailRefreshWindow: 2 * time.Minute, RecentTailRefreshMaxStaleness: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	q := url.Values{"query": {`{app="a"}`}, "start": {strconv.FormatInt(time.Now().Add(-time.Hour).UnixNano(), 10)}, "limit": {"10"}}
	for i := 0; i < 2; i++ {
		if i == 1 {
			time.Sleep(5 * time.Millisecond) // the answer is older than the max staleness
		}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+q.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "0")
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("status %d: %s", rec.Code, rec.Body)
		}
	}
	if body := signalsScrape(p); !strings.Contains(body, `loki_vl_proxy_cache_freshness_bypass_total{endpoint="query_range"} 1`+"\n") {
		t.Fatalf("no freshness bypass counted\n%s", grepLines(body, "freshness_bypass"))
	}
}

func grepLines(body, substr string) string {
	var out []string
	for _, line := range strings.Split(body, "\n") {
		if strings.Contains(line, substr) {
			out = append(out, line)
		}
	}
	return strings.Join(out, "\n")
}

// A heavy call's wait for a slot is observed by outcome, and the slot gauges
// read the limiter.
//
// conformance: observability-cache-reuse-signals, backend-admission-and-heavy-query-queueing
func TestHeavyQueueWaitAndSlotGauges(t *testing.T) {
	p, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Millisecond, 10), LogLevel: "error",
		BackendMaxConcurrentHeavyQueries: 1, BackendHeavyQueryQueueWait: 20 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	ctx := context.WithValue(context.Background(), requestTelemetryKey, newRequestTelemetry())
	heavy := url.Values{"query": {"* | stats count()"}, "start": {strconv.FormatInt(time.Now().Add(-24*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(time.Now().UnixNano(), 10)}, "step": {"60s"}}
	admitted, err := p.admitBackendRequest(ctx, "/select/logsql/stats_query_range", heavy)
	if err != nil {
		t.Fatal(err)
	}
	body := signalsScrape(p)
	if !strings.Contains(body, "loki_vl_proxy_backend_heavy_slots_in_use 1\n") || !strings.Contains(body, "loki_vl_proxy_backend_heavy_queued 0\n") {
		t.Fatalf("slot gauges\n%s", grepLines(body, "backend_heavy_"))
	}
	other := context.WithValue(context.Background(), requestTelemetryKey, newRequestTelemetry())
	if _, err := p.admitBackendRequest(other, "/select/logsql/stats_query_range", heavy); !isHeavyQueryQueueFull(err) {
		t.Fatalf("second heavy call: %v", err)
	}
	admitted.release()
	body = signalsScrape(p)
	for _, line := range []string{
		`loki_vl_proxy_backend_heavy_queue_wait_seconds_count{outcome="admitted"} 1`,
		`loki_vl_proxy_backend_heavy_queue_wait_seconds_count{outcome="rejected"} 1`,
		`loki_vl_proxy_backend_heavy_queue_wait_seconds_bucket{outcome="rejected",le="0.01"} 0`,
		`loki_vl_proxy_backend_heavy_queue_wait_seconds_bucket{outcome="rejected",le="30"} 1`,
		"loki_vl_proxy_backend_heavy_slots_in_use 0",
	} {
		if !strings.Contains(body, line+"\n") {
			t.Fatalf("want %s\n%s", line, grepLines(body, "backend_heavy_"))
		}
	}
}

// Bytes read from a VictoriaLogs body are in flight until the body closes; the
// high-water mark keeps the peak.
//
// conformance: observability-cache-reuse-signals
func TestInflightBackendBodyBytes(t *testing.T) {
	p := newTestProxy(t, "http://unused")
	body := p.observeBackendBody(context.Background(), io.NopCloser(strings.NewReader(strings.Repeat("x", 1000))), "/select/logsql/query", url.Values{}, 200, time.Now())
	buf := make([]byte, 600)
	if n, _ := body.Read(buf); n != 600 {
		t.Fatalf("read %d", n)
	}
	if got := signalsScrape(p); !strings.Contains(got, "loki_vl_proxy_backend_inflight_body_bytes 600\n") {
		t.Fatalf("in flight\n%s", grepLines(got, "inflight_body"))
	}
	_, _ = io.Copy(io.Discard, body)
	_ = body.Close()
	_ = body.Close() // idempotent
	got := signalsScrape(p)
	if !strings.Contains(got, "loki_vl_proxy_backend_inflight_body_bytes 0\n") || !strings.Contains(got, "loki_vl_proxy_backend_inflight_body_bytes_max 1000\n") {
		t.Fatalf("after close\n%s", grepLines(got, "inflight_body"))
	}
}

// timeoutError is a net.Error that timed out.
type timeoutError struct{}

func (timeoutError) Error() string   { return "i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

// A failed /patterns forward is classified from the error's type.
//
// conformance: observability-cache-reuse-signals
func TestPatternsForwardFailureOf(t *testing.T) {
	live := context.Background()
	gone, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		ctx  context.Context
		err  error
		want metrics.PatternsForwardFailure
	}{
		{gone, errors.New("anything"), metrics.PatternsForwardCanceled},
		{live, &url.Error{Op: "Get", URL: "http://peer", Err: context.DeadlineExceeded}, metrics.PatternsForwardTimeout},
		{live, &url.Error{Op: "Get", URL: "http://peer", Err: timeoutError{}}, metrics.PatternsForwardTimeout},
		{live, patternsPeerStatusError{http.StatusTooManyRequests}, metrics.PatternsForwardStatus},
		{live, fmt.Errorf("read: %w", errBodyTooLarge), metrics.PatternsForwardTooLarge},
		{live, errors.New("connection refused"), metrics.PatternsForwardError},
	} {
		if got := patternsForwardFailureOf(tc.ctx, tc.err); got != tc.want {
			t.Errorf("%v: got %d want %d", tc.err, got, tc.want)
		}
	}
	if got := (patternsPeerStatusError{http.StatusBadGateway}).Error(); got != "patterns counts: peer status Bad Gateway" {
		t.Fatalf("error text %q", got)
	}
}
