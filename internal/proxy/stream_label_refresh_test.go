package proxy

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// refreshBackend is a VictoriaLogs stand-in for the stream label names
// refresh: stream_field_names answers after delay (or with status), and every
// call is counted, with the calls whose caller went away before the answer
// (what VictoriaLogs sees as a cancelled request).
type refreshBackend struct {
	names     []string
	delay     atomic.Int64 // ns before each stream_field_names answer
	status    atomic.Int32 // stream_field_names status when not 0
	listed    atomic.Int64
	abandoned atomic.Int64
	other     atomic.Int64
}

func (b *refreshBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !strings.HasSuffix(r.URL.Path, "/stream_field_names") {
		b.other.Add(1)
		w.Header().Set("Content-Type", "application/x-ndjson")
		return
	}
	b.listed.Add(1)
	if d := time.Duration(b.delay.Load()); d > 0 {
		select {
		case <-time.After(d):
		case <-r.Context().Done():
			b.abandoned.Add(1)
			return
		}
	}
	if s := int(b.status.Load()); s != 0 {
		w.WriteHeader(s)
		_, _ = w.Write([]byte("all the 1 backends for the user are unavailable"))
		return
	}
	items := make([]string, 0, len(b.names))
	for _, n := range b.names {
		items = append(items, `{"value":"`+n+`","hits":1}`)
	}
	_, _ = w.Write([]byte(`{"values":[` + strings.Join(items, ",") + `]}`))
}

// upstreamStatusCount sums loki_vl_proxy_requests_total of the upstream calls
// to path that ended with status.
func upstreamStatusCount(p *Proxy, path string, status int) float64 {
	w := httptest.NewRecorder()
	p.metrics.Handler(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	total := 0.0
	for _, line := range strings.Split(w.Body.String(), "\n") {
		if !strings.HasPrefix(line, "loki_vl_proxy_requests_total{") || !strings.Contains(line, `direction="upstream"`) ||
			!strings.Contains(line, `route="`+path+`"`) || !strings.Contains(line, `status="`+strconv.Itoa(status)+`"`) {
			continue
		}
		if i := strings.LastIndexByte(line, ' '); i > 0 {
			v, _ := strconv.ParseFloat(line[i+1:], 64)
			total += v
		}
	}
	return total
}

// waitRefreshDone waits until no refresh of the stream label names runs.
func waitRefreshDone(t *testing.T, p *Proxy) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		p.streamLabelNames.mu.Lock()
		busy := false
		for _, e := range p.streamLabelNames.byKey {
			busy = busy || e.refreshing
		}
		p.streamLabelNames.mu.Unlock()
		if !busy {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("the stream label names refresh never ended")
}

func knownStreamLabelNames(p *Proxy) (names []string, fresh bool) {
	p.streamLabelNames.mu.Lock()
	defer p.streamLabelNames.mu.Unlock()
	for _, e := range p.streamLabelNames.byKey {
		if !e.fresh.IsZero() {
			return e.names, true
		}
	}
	return nil, false
}

// The refresh of the tenant's stream label names belongs to the proxy: it
// lists the last hour within the background timeout of every other detached
// metadata refresh, so a listing whose calls take over a second (several
// calls per refresh) stores the names, and no call of it is abandoned. A 1 s
// deadline failed such refreshes and left each of its in-flight calls as an
// upstream 504
// or 499 (the deadline and the last waiter leaving race).
//
// conformance: semantics/stream-label-names-refresh-background, semantics/plain-name-after-parser-reads-stream-label
func TestStreamLabelRefresh_SlowListingStillStoresNames(t *testing.T) {
	b := &refreshBackend{names: []string{"app", "level"}}
	b.delay.Store(int64(1200 * time.Millisecond))
	srv := httptest.NewServer(b)
	defer srv.Close()
	p := streamLabelsProxy(t, srv.URL, "buffered")
	ctx := scopedRequest(p, "/").Context()

	begin := time.Now()
	p.tenantStreamLabelNames(ctx)
	if d := time.Since(begin); d > 100*time.Millisecond {
		t.Fatalf("a query waited %s for the refresh", d)
	}
	waitRefreshDone(t, p)
	names, fresh := knownStreamLabelNames(p)
	if !fresh || strings.Join(names, ",") != "app,level" {
		t.Errorf("names after a slow listing = %v (stored %v), want app,level", names, fresh)
	}
	if n := b.abandoned.Load(); n != 0 {
		t.Errorf("%d stream_field_names calls abandoned by the proxy", n)
	}
	for _, status := range []int{499, 504} {
		if n := upstreamStatusCount(p, "/select/logsql/stream_field_names", status); n != 0 {
			t.Errorf("upstream stream_field_names %d recorded %v times", status, n)
		}
	}
	if n := internalOperationCount(p, "stream_label_names", "refresh_error"); n != 0 {
		t.Errorf("refresh_error = %v, want 0", n)
	}
	if n := b.listed.Load(); n != 1 {
		t.Errorf("cold refresh: %d stream_field_names calls, want one over the hour", n)
	}
	// The answer: a filter on a stream label after a parser reads the stream
	// label's value, as Loki does (semantics/plain-name-after-parser-reads-stream-label);
	// with the names unknown it read the parsed value.
	got, err := p.translateQueryWithContext(laterRequest(ctx), `{app="col"} | json | level="a"`)
	if err != nil || !strings.Contains(got, "__lxsv_level") {
		t.Errorf("after a slow listing the filter must read the stream label: %s %v", got, err)
	}
}

// Every refresh is one stream_field_names call over the hour, whatever the
// bucket inventory holds: a repeat refresh and a refresh after a /labels
// listing of the same hour each send one call, and the refresh sends no other
// call.
//
// conformance: semantics/stream-label-names-refresh-background
func TestStreamLabelRefresh_OneCallPerRefresh(t *testing.T) {
	b := &refreshBackend{names: []string{"app", "level"}}
	srv := httptest.NewServer(b)
	defer srv.Close()
	p := streamLabelsProxy(t, srv.URL, "buffered")
	now := time.Now()
	q := "/loki/api/v1/labels?start=" + strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10) + "&end=" + strconv.FormatInt(now.UnixNano(), 10)
	w := httptest.NewRecorder()
	p.handleLabels(w, httptest.NewRequest(http.MethodGet, q, nil))
	for i := 0; i < 2; i++ {
		ctx := scopedRequest(p, "/").Context() // a request of its own: one request reads the names once
		listed, other := b.listed.Load(), b.other.Load()
		p.streamLabelNames.mu.Lock()
		for _, e := range p.streamLabelNames.byKey {
			e.fresh, e.tried = time.Time{}, time.Time{}
		}
		p.streamLabelNames.mu.Unlock()
		p.tenantStreamLabelNames(ctx)
		waitRefreshDone(t, p)
		if n := b.listed.Load() - listed; n != 1 {
			t.Errorf("refresh %d: %d stream_field_names calls, want 1", i, n)
		}
		if n := b.other.Load() - other; n != 0 {
			t.Errorf("refresh %d: %d other VictoriaLogs calls, want 0", i, n)
		}
		if names, fresh := knownStreamLabelNames(p); !fresh || strings.Join(names, ",") != "app,level" {
			t.Errorf("refresh %d: names = %v (stored %v), want app,level", i, names, fresh)
		}
	}
}

// A coalesced metadata call that the proxy abandons at its caller's deadline is
// recorded as an upstream 504, never as a 499 (a client cancel that did not
// happen): the waiter's deadline and the call's inherited one fire at the
// same instant, and the waiter leaving used to cancel the call first.
//
// conformance: semantics/shared-call-ends-at-its-deadline
func TestStreamLabelRefresh_DeadlineAbandonIsNot499(t *testing.T) {
	b := &refreshBackend{names: []string{"app"}}
	b.delay.Store(int64(time.Second))
	srv := httptest.NewServer(b)
	defer srv.Close()
	p := streamLabelsProxy(t, srv.URL, "buffered")
	for i := 0; i < 30; i++ {
		ctx, cancel := context.WithTimeout(scopedRequest(p, "/").Context(), 5*time.Millisecond)
		params := url.Values{"query": {"*"}, "start": {strconv.Itoa(i)}, "end": {strconv.Itoa(i + 1)}}
		_, _, err := p.vlGetMetadataCoalesced(ctx, "/select/logsql/stream_field_names", params)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("err = %v, want the deadline", err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for upstreamStatusCount(p, "/select/logsql/stream_field_names", 499)+upstreamStatusCount(p, "/select/logsql/stream_field_names", 504) < 30 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := upstreamStatusCount(p, "/select/logsql/stream_field_names", 499); n != 0 {
		t.Fatalf("%v of 30 deadline-abandoned calls recorded as 499 (504: %v)", n, upstreamStatusCount(p, "/select/logsql/stream_field_names", 504))
	}
}

// The request that started a refresh may end at once: the refresh keeps
// listing on its own and stores the names (run with -race: the refresh
// records its calls into the finished request's telemetry under its lock).
//
// conformance: semantics/stream-label-names-refresh-background
func TestStreamLabelRefresh_OutlivesTheRequestThatStartedIt(t *testing.T) {
	b := &refreshBackend{names: []string{"app", "level"}}
	b.delay.Store(int64(200 * time.Millisecond))
	srv := httptest.NewServer(b)
	defer srv.Close()
	p := streamLabelsProxy(t, srv.URL, "buffered")
	rt := newRequestTelemetry()
	ctx, cancel := context.WithCancel(context.WithValue(scopedRequest(p, "/").Context(), requestTelemetryKey, rt))
	p.tenantStreamLabelNames(ctx)
	cancel()
	waitRefreshDone(t, p)
	if names, fresh := knownStreamLabelNames(p); !fresh || strings.Join(names, ",") != "app,level" {
		t.Fatalf("names = %v (stored %v), want app,level", names, fresh)
	}
	if n := b.abandoned.Load(); n != 0 {
		t.Fatalf("%d calls abandoned when the starting request ended", n)
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	t.Logf("calls recorded into the starting request's telemetry: %d", rt.upstreamCalls)
}

// A VictoriaLogs call that ends 5xx counts by origin: the stream label names refresh is the proxy's own work
// (background) even while the request that started it is still in its context, and a call made for a client
// request is client. An operator tells the refresh's 504s from the clients'.
//
// conformance: semantics/stream-label-names-refresh-background
func TestUpstreamFailuresCountTheirOrigin(t *testing.T) {
	b := &refreshBackend{names: []string{"app"}}
	b.status.Store(http.StatusServiceUnavailable)
	srv := httptest.NewServer(b)
	defer srv.Close()
	p := streamLabelsProxy(t, srv.URL, "buffered")
	ctx := context.WithValue(scopedRequest(p, "/").Context(), requestTelemetryKey, newRequestTelemetry())
	p.tenantStreamLabelNames(ctx)
	waitRefreshDone(t, p)
	params := url.Values{"query": {"*"}, "start": {"1"}, "end": {"2"}}
	if status, _, err := p.vlGetMetadataCoalesced(ctx, "/select/logsql/stream_field_names", params); err != nil || status != http.StatusServiceUnavailable {
		t.Fatalf("client call: %d %v", status, err)
	}
	w := httptest.NewRecorder()
	p.metrics.Handler(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, origin := range []string{"background", "client"} {
		want := `loki_vl_proxy_upstream_failures_by_origin_total{system="vl",endpoint="select_logsql_stream_field_names",status="503",origin="` + origin + `"} 1`
		if !strings.Contains(w.Body.String(), want) {
			t.Errorf("missing %s", want)
		}
	}
}

// A failed refresh of the stream label names says why, in its log line and as the outcome of
// operation="stream_label_names_refresh_error", beside the refresh_error outcome it always counted: an operator tells
// the proxy's own limits (a full admission queue, a wait for a slot, the breaker) from VictoriaLogs (an error
// status, a timeout of the call, a failed connection).
//
// conformance: semantics/stream-label-names-refresh-background
func TestStreamLabelRefresh_FailureNamesItsReason(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		delay   time.Duration
		timeout time.Duration
		reason  string
	}{
		{name: "error status", status: http.StatusServiceUnavailable, reason: "backend_status"},
		{name: "slow call", delay: time.Second, timeout: 150 * time.Millisecond, reason: "timeout"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := &refreshBackend{names: []string{"app"}}
			b.status.Store(int32(tc.status))
			b.delay.Store(int64(tc.delay))
			srv := httptest.NewServer(b)
			defer srv.Close()
			p := streamLabelsProxy(t, srv.URL, "buffered")
			if tc.timeout > 0 {
				p.client.Timeout = tc.timeout
			}
			p.tenantStreamLabelNames(scopedRequest(p, "/").Context())
			waitRefreshDone(t, p)
			if n := internalOperationCount(p, "stream_label_names", "refresh_error"); n != 1 {
				t.Errorf("refresh_error = %v, want 1", n)
			}
			if n := internalOperationCount(p, "stream_label_names_refresh_error", tc.reason); n != 1 {
				t.Errorf("stream_label_names_refresh_error{outcome=%q} = %v, want 1", tc.reason, n)
			}
		})
	}
}

// Each failure of a refresh's listing has one reason, the proxy's limits first: a context that ended while the call
// waited for a slot is a wait, not a timeout of VictoriaLogs.
//
// conformance: semantics/stream-label-names-refresh-background
func TestStreamLabelNamesRefreshReason(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want string
	}{
		{(&heavyQueryLimiter{capacity: 1, queueWait: time.Second}).queueFull(), "admission_queue_full"},
		{&admissionWaitError{err: context.DeadlineExceeded}, "admission_wait"},
		{&admissionWaitError{err: context.Canceled}, "admission_wait"},
		{errBreakerOpen, "breaker_open"},
		{&upstreamStatusError{status: http.StatusGatewayTimeout, msg: "timeout"}, "backend_status"},
		{&upstreamStatusError{status: http.StatusTooManyRequests, msg: "too many requests"}, "backend_status"},
		{lokierr.QueueFull(errors.New("busy")), "other"},
		{&url.Error{Op: "Get", URL: "http://vl", Err: context.DeadlineExceeded}, "timeout"},
		{&url.Error{Op: "Get", URL: "http://vl", Err: timeoutNetError{}}, "timeout"},
		{context.Canceled, "canceled"},
		{&url.Error{Op: "Get", URL: "http://vl", Err: &net.OpError{Op: "dial", Err: errors.New("connection refused")}}, "transport"},
		{errors.New("invalid character"), "other"},
	} {
		if got := streamLabelNamesRefreshReason(tc.err); got != tc.want {
			t.Errorf("%T %v: %q, want %q", tc.err, tc.err, got, tc.want)
		}
	}
}

// The origin of a call: the proxy's own work when marked, a background inventory scan, or a context without a
// request's telemetry; a client request's otherwise.
func TestUpstreamOrigin(t *testing.T) {
	client := context.WithValue(context.Background(), requestTelemetryKey, newRequestTelemetry())
	for _, tc := range []struct {
		ctx  context.Context
		want string
	}{
		{client, "client"},
		{withProxyOwnWork(client), "background"},
		{withBackgroundInventory(client), "background"},
		{context.Background(), "background"},
	} {
		if got := upstreamOrigin(tc.ctx); got != tc.want {
			t.Errorf("%v: %q, want %q", tc.ctx, got, tc.want)
		}
	}
}

// A call whose context ends while it waits for a heavy-query slot answers the context's error, unchanged in text and
// in errors.Is, marked as a wait for the slot; a full queue keeps its own error.
func TestAdmissionWaitKeepsTheContextError(t *testing.T) {
	p := &Proxy{heavyQueryLimiter: newHeavyQueryLimiter(1, time.Hour), backendHeavyQueryMinRange: time.Minute}
	release, err := p.heavyQueryLimiter.acquire(context.Background(), "0")
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	params := url.Values{"query": {"*"}, "start": {"0"}, "end": {strconv.FormatInt(int64(48*time.Hour), 10)}}
	_, err = p.admitBackendRequest(ctx, "/select/logsql/query", params)
	var waited *admissionWaitError
	if !errors.As(err, &waited) || !errors.Is(err, context.DeadlineExceeded) || err.Error() != context.DeadlineExceeded.Error() {
		t.Fatalf("err = %#v, want the deadline marked as a wait", err)
	}
	p.heavyQueryLimiter = newHeavyQueryLimiter(1, 10*time.Millisecond)
	release2, _ := p.heavyQueryLimiter.acquire(context.Background(), "0")
	defer release2()
	if _, err = p.admitBackendRequest(context.Background(), "/select/logsql/query", params); !isHeavyQueryQueueFull(err) || errors.As(err, &waited) {
		t.Fatalf("err = %#v, want the full queue's own error", err)
	}
}
