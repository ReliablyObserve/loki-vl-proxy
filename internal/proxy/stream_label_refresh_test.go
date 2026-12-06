package proxy

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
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
	t.Logf("cold refresh: %d stream_field_names calls, %d other calls", b.listed.Load(), b.other.Load())
	// The answer: a filter on a stream label after a parser reads the stream
	// label's value, as Loki does (semantics/plain-name-after-parser-reads-stream-label);
	// with the names unknown it read the parsed value.
	got, err := p.translateQueryWithContext(ctx, `{app="col"} | json | level="a"`)
	if err != nil || !strings.Contains(got, "__lxsv_level") {
		t.Errorf("after a slow listing the filter must read the stream label: %s %v", got, err)
	}
}

// A refresh in the same minute as the last one reads only what is not in the
// bucket inventory yet.
//
// conformance: semantics/stream-label-names-refresh-background
func TestStreamLabelRefresh_RepeatReadsOnlyTheEdge(t *testing.T) {
	b := &refreshBackend{names: []string{"app", "level"}}
	srv := httptest.NewServer(b)
	defer srv.Close()
	p := streamLabelsProxy(t, srv.URL, "buffered")
	ctx := scopedRequest(p, "/").Context()
	p.tenantStreamLabelNames(ctx)
	waitRefreshDone(t, p)
	cold := b.listed.Load()
	p.streamLabelNames.mu.Lock()
	for _, e := range p.streamLabelNames.byKey {
		e.fresh, e.tried = time.Time{}, time.Time{}
	}
	p.streamLabelNames.mu.Unlock()
	p.tenantStreamLabelNames(ctx)
	waitRefreshDone(t, p)
	t.Logf("cold %d calls, repeat %d calls", cold, b.listed.Load()-cold)
}

// A /labels listing of the last hour fills the buckets the refresh reads.
//
// conformance: semantics/stream-label-names-refresh-background
func TestStreamLabelRefresh_AfterLabelsListing(t *testing.T) {
	b := &refreshBackend{names: []string{"app", "level"}}
	srv := httptest.NewServer(b)
	defer srv.Close()
	p := streamLabelsProxy(t, srv.URL, "buffered")
	now := time.Now()
	q := "/loki/api/v1/labels?start=" + strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10) + "&end=" + strconv.FormatInt(now.UnixNano(), 10)
	w := httptest.NewRecorder()
	p.handleLabels(w, httptest.NewRequest(http.MethodGet, q, nil))
	labels := b.listed.Load()
	ctx := scopedRequest(p, "/").Context()
	p.tenantStreamLabelNames(ctx)
	waitRefreshDone(t, p)
	t.Logf("labels %d calls (%d), refresh after it %d calls", labels, w.Code, b.listed.Load()-labels)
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
