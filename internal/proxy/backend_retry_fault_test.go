package proxy

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// faultBackend is a VictoriaLogs stand-in whose log reads fail as fail says
// for the n-th call of a window (1-based); other paths answer 404 (the hits
// prefilter and the version probe are then skipped).
type faultBackend struct {
	fail  func(n int) (status int, delay time.Duration)
	calls atomic.Int64
	mu    sync.Mutex
	per   map[string]int
	// overloaded, when set, answers 503 (VictoriaLogs' queue timeout) to a
	// read that arrives while another read is in flight.
	overloaded bool
	inflight   atomic.Int64
}

func (b *faultBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/select/logsql/query" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	_ = r.ParseForm()
	b.calls.Add(1)
	if b.overloaded {
		n := b.inflight.Add(1)
		defer b.inflight.Add(-1)
		if n > 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = fmt.Fprint(w, "couldn't start executing the request in time")
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	b.mu.Lock()
	key := r.Form.Get("start") + ":" + r.Form.Get("end")
	b.per[key]++
	n := b.per[key]
	b.mu.Unlock()
	status, delay := b.fail(n)
	if delay > 0 {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
	}
	if status != 0 {
		w.WriteHeader(status)
		_, _ = fmt.Fprint(w, "all the 1 backends for the user are unavailable for proxying the request")
		return
	}
	_, _ = fmt.Fprintf(w, "{\"_time\":%q,\"_msg\":\"ok\",\"_stream\":\"{app=\\\"api\\\"}\"}\n",
		time.Unix(0, mustInt64(r.Form.Get("start"))).UTC().Format(time.RFC3339Nano))
}

func mustInt64(s string) int64 {
	var v int64
	_, _ = fmt.Sscan(s, &v)
	return v
}

// faultCase is one injected failure mode of the window reads of a log
// query_range, with what the PR answers and how many VictoriaLogs calls it
// sends per window at most.
type faultCase struct {
	name         string
	overloaded   bool
	fail         func(n int) (int, time.Duration)
	windowTO     time.Duration
	wantStatus   int
	maxPerWindow int
}

var windowFaultCases = []faultCase{
	// A front proxy lost its only backend for the whole request: the shared
	// retry sends each read three times (1 + 2 retries) and the window
	// layer does not read again on top of it. Loki answers a failed backend 500.
	{name: "502_outage", fail: func(int) (int, time.Duration) { return http.StatusBadGateway, 0 }, wantStatus: http.StatusInternalServerError, maxPerWindow: 3},
	// A blip the shared retry rides out: the client gets the data.
	{name: "502_blip", fail: func(n int) (int, time.Duration) {
		if n <= 2 {
			return http.StatusBadGateway, 0
		}
		return 0, 0
	}, wantStatus: http.StatusOK, maxPerWindow: 3},
	// A front proxy's own timeout: the shared retry repeats it within the
	// request's deadline, the window layer does not. Loki answers its
	// deadline with 504.
	{name: "504_gateway", fail: func(int) (int, time.Duration) { return http.StatusGatewayTimeout, 0 }, wantStatus: http.StatusGatewayTimeout, maxPerWindow: 3},
	// VictoriaLogs slower than the window's read timeout: the read is not
	// sent again at the same deadline.
	{name: "slow_past_window_timeout", fail: func(int) (int, time.Duration) { return 0, 400 * time.Millisecond },
		windowTO: 100 * time.Millisecond, wantStatus: http.StatusGatewayTimeout, maxPerWindow: 1},
	// VictoriaLogs failed the read itself once (500): no layer below repeats
	// it, so the window layer may, and the client gets the data.
	{name: "500_once", fail: func(n int) (int, time.Duration) {
		if n == 1 {
			return http.StatusInternalServerError, 0
		}
		return 0, 0
	}, wantStatus: http.StatusOK, maxPerWindow: 2},
	// VictoriaLogs answers 503 to a read that arrives while another runs (its
	// queue is full): fewer windows at once is the load response, and the
	// client gets the data.
	{name: "503_under_load", overloaded: true, fail: func(int) (int, time.Duration) { return 0, 0 }, wantStatus: http.StatusOK, maxPerWindow: 12},
}

// runWindowFault runs one log query_range of four one-hour windows against a
// backend failing as fc says, with the shared retry on (flag defaults),
// and returns the client's status, body and VictoriaLogs calls.
func runWindowFault(t *testing.T, fc faultCase, parallel int) (int, string, int64) {
	t.Helper()
	b := &faultBackend{fail: fc.fail, per: map[string]int{}, overloaded: fc.overloaded}
	srv := httptest.NewServer(b)
	defer srv.Close()
	c := cache.New(time.Minute, 100)
	defer c.Close()
	cfg := retryConfig()
	cfg.BackendURL = srv.URL
	cfg.Cache = c
	cfg.LogLevel = "error"
	cfg.BackendTimeout = 5 * time.Second
	cfg.QueryRangeWindowingEnabled = true
	cfg.QueryRangeSplitInterval = time.Hour
	cfg.QueryRangeMaxParallel = parallel
	cfg.QueryRangeParallelMin = 1
	cfg.QueryRangeParallelMax = parallel
	cfg.QueryRangeFreshness = 10 * time.Minute
	cfg.QueryRangeWindowTimeout = fc.windowTO
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.backendRetry.initial, p.backendRetry.max = time.Millisecond, 4*time.Millisecond
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	end := time.Now().Truncate(time.Hour)
	v := url.Values{"query": {`{app="api"}`}, "start": {fmt.Sprint(end.Add(-4 * time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano() - 1)}, "limit": {"10"}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "0")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, req)
	return w.Code, strings.TrimSpace(w.Body.String()), b.calls.Load()
}

// Fault-injection harness: every failure mode of a window read, with the
// windows read one at a time and four at a time. A read is repeated by one
// retry only (doBackendRead); the window layer adds a repeat only for a
// failure nobody below repeated and that is not a deadline. The client's
// answer is Loki's for the failure, and every repeat is counted with its
// reason.
//
// conformance: semantics/window-read-repeated-once, semantics/transient-backend-failure-is-retried
func TestBackendRetry_WindowFaultInjection(t *testing.T) {
	for _, fc := range windowFaultCases {
		for _, parallel := range []int{1, 4} {
			t.Run(fmt.Sprintf("%s/parallel_%d", fc.name, parallel), func(t *testing.T) {
				status, body, calls := runWindowFault(t, fc, parallel)
				t.Logf("FAULT %s parallel=%d status=%d calls=%d body=%.120s", fc.name, parallel, status, calls, body)
				if status != fc.wantStatus {
					t.Errorf("status %d, want %d (%s)", status, fc.wantStatus, body)
				}
				if max := int64(4 * fc.maxPerWindow); calls > max {
					t.Errorf("%d VictoriaLogs calls for 4 windows, want at most %d", calls, max)
				}
				if strings.Contains(body, "backends for the user") {
					t.Errorf("VictoriaLogs text reached the client: %s", body)
				}
			})
		}
	}
}

// Every repeated read is counted with why it was repeated, at the one retry
// and at the window layer alike.
//
// conformance: semantics/window-read-repeated-once
func TestBackendRetry_ReasonCounted(t *testing.T) {
	p, fb := retryTestProxy(t, retryConfig())
	fb.step = func(n int, req *http.Request) (*http.Response, error) {
		if n == 1 {
			return statusAnswer(req, http.StatusBadGateway, "bad gateway"), nil
		}
		if n == 2 {
			return statusAnswer(req, http.StatusServiceUnavailable, "queue"), nil
		}
		return nil, nil
	}
	resp, err := callBackend(p, context.Background(), http.MethodGet)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	for reason, want := range map[string]float64{"status_502": 1, "status_503": 1, "transport": 0} {
		if got := internalOperationCount(p, backendRetryReasonOp, reason); got != want {
			t.Errorf("%s = %v, want %v", reason, got, want)
		}
	}
}

// The window layer's decision: what the one retry already repeated, and a
// deadline, are never read again; a failure nobody below repeats may be.
//
// conformance: semantics/window-read-repeated-once
func TestBackendRetry_ReadRepeatable(t *testing.T) {
	on, _ := retryTestProxy(t, retryConfig())
	off, _ := retryTestProxy(t, Config{})
	live := context.Background()
	ended, cancel := context.WithCancel(context.Background())
	cancel()
	st := func(code int) error { return &upstreamStatusError{status: code, msg: "x"} }
	refused := &url.Error{Op: "Get", URL: "http://vl", Err: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}}
	for _, tc := range []struct {
		name    string
		p       *Proxy
		ctx     context.Context
		err     error
		want    bool
		reasonW string
	}{
		{"500 nobody repeats", on, live, st(500), true, "status_500"},
		{"502 already repeated", on, live, st(502), false, "status_502"},
		{"503 already repeated", on, live, st(503), false, "status_503"},
		{"429 already repeated", on, live, st(429), false, "status_429"},
		{"refused already repeated", on, live, refused, false, "transport"},
		{"502 with the retry off", off, live, st(502), true, "status_502"},
		{"refused with the retry off", off, live, refused, true, "transport"},
		{"504 is a deadline", off, live, st(504), false, "status_504"},
		{"own deadline", off, live, context.DeadlineExceeded, false, "deadline"},
		{"client timeout", off, live, &url.Error{Op: "Get", URL: "x", Err: timeoutNetErr{}}, false, "deadline"},
		{"cancel", off, live, context.Canceled, false, "transport"},
		{"request ended", off, ended, st(500), false, "status_500"},
		{"no error", off, live, nil, false, "transport"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.p.readRepeatable(tc.ctx, tc.err, shouldRetryQueryRangeWindow); got != tc.want {
				t.Errorf("readRepeatable = %v, want %v", got, tc.want)
			}
			if got := retryReasonOf(tc.err); got != tc.reasonW {
				t.Errorf("reason = %q, want %q", got, tc.reasonW)
			}
		})
	}
	for _, tc := range []struct {
		err  error
		lost bool
	}{{st(502), true}, {refused, true}, {st(503), false}, {st(429), false}, {st(504), false}, {context.DeadlineExceeded, false}, {st(500), false}} {
		if got := backendLost(tc.err); got != tc.lost {
			t.Errorf("backendLost(%v) = %v, want %v", tc.err, got, tc.lost)
		}
	}
	if got := retryReason(&http.Response{StatusCode: 429}, nil); got != "status_429" {
		t.Errorf("answer reason = %q", got)
	}
	if got := retryReason(nil, refused); got != "transport" {
		t.Errorf("transport reason = %q", got)
	}
}
