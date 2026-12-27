package proxy

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// patternsCancelResult is what one /patterns request did: its status, how long it took, and the VictoriaLogs calls
// its flow recorded (vlCalls, what the served and per-request metrics count) and started (vlStarted).
type patternsCancelResult struct {
	code               int
	elapsed            time.Duration
	vlCalls, vlStarted int
	body               string
}

// busyPatternsVL is a fake VictoriaLogs with a selector's lines over the 24 hours before stateNow, 60 an hour: over
// an exact cap of 50, so a 24h request is answered from the counts, window by window.
func busyPatternsVL() *fakeStateVL {
	vl := &fakeStateVL{}
	for h := 1; h <= 24; h++ {
		vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-time.Duration(h)*time.Hour), 60)...)
	}
	return vl
}

// patternsWithFlow runs one /patterns request through the handler with ctx, a request flow attached as the route
// handler attaches it, and reports what it did.
func patternsWithFlow(ctx context.Context, p *Proxy, query string, start, end time.Time) patternsCancelResult {
	return patternsWithFlowAs(ctx, p, "", query, start, end)
}

// patternsWithFlowAs is patternsWithFlow for the tenant org (none when empty).
func patternsWithFlowAs(ctx context.Context, p *Proxy, org, query string, start, end time.Time) patternsCancelResult {
	rt := newRequestTelemetry()
	ctx = context.WithValue(ctx, requestTelemetryKey, rt)
	q := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns?"+q.Encode(), nil).WithContext(ctx)
	if org != "" {
		req.Header.Set("X-Scope-OrgID", org)
	}
	w := httptest.NewRecorder()
	started := time.Now()
	p.handlePatterns(w, req)
	elapsed := time.Since(started)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return patternsCancelResult{code: w.Code, elapsed: elapsed, vlCalls: rt.flow.vlCalls, vlStarted: rt.flow.vlStarted, body: w.Body.String()}
}

// A request whose client goes away while it reads VictoriaLogs stops there: it starts no other read, it records no
// VictoriaLogs call it did not send, and it answers Loki's 499. Before, it went on through every tier (the counts of
// each window, the sampled windows, the whole-range read), each call failing at once on the cancelled context and
// each counted as a VictoriaLogs call of the request.
//
// conformance: semantics/patterns-stop-when-the-client-leaves, loki_api_v1_patterns
func TestPatternsStopWhenTheClientCancels(t *testing.T) {
	vl := busyPatternsVL()
	now := stateNow
	p := newStateProxy(t, vl, &now, 1<<30)
	p.countVLCalls()
	p.patternsExactMaxLines = 50 // over the exact cap: a busy selector
	p.patternState.maxBuildLines = 0

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var once sync.Once
	sentAtCancel := int32(0)
	vl.beforeCount = func() {
		once.Do(func() {
			sentAtCancel = vl.received.Load()
			cancel() // the client goes away while the first count is read
		})
	}
	got := patternsWithFlow(ctx, p, `{app="api"}`, now.Add(-24*time.Hour), now)
	sentAfter := vl.received.Load() - sentAtCancel
	t.Logf("cancelled 24h request: status %d, %d calls sent before the cancel, %d after. The flow recorded %d calls and started %d",
		got.code, sentAtCancel, sentAfter, got.vlCalls, got.vlStarted)
	if got.code != 499 {
		t.Fatalf("status %d, want 499: %s", got.code, got.body)
	}
	if sentAfter != 0 {
		t.Fatalf("%d VictoriaLogs calls sent after the client went away", sentAfter)
	}
	if got.vlStarted > int(sentAtCancel) || got.vlCalls > int(sentAtCancel) {
		t.Fatalf("the request started %d and recorded %d VictoriaLogs calls after its client went away at call %d",
			got.vlStarted, got.vlCalls, sentAtCancel)
	}
}

// A request that waits for another request of the same selector to read the pattern state stops waiting when its
// client goes away: it answers 499 at once and reads nothing. Before, it waited until the other request's read
// ended, then answered a client that was gone.
//
// conformance: semantics/patterns-stop-when-the-client-leaves, loki_api_v1_patterns
func TestPatternsWaitForTheStateStopsWhenTheClientCancels(t *testing.T) {
	const held = 2 * time.Second
	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)...)
	now := stateNow
	p := newStateProxy(t, vl, &now, 1<<30)
	p.countVLCalls()

	reading, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	vl.beforeLines = func() {
		once.Do(func() {
			close(reading)
			select {
			case <-release:
			case <-time.After(held):
			}
		})
	}
	first := make(chan patternsCancelResult, 1)
	go func() { first <- patternsWithFlow(context.Background(), p, `{app="api"}`, now.Add(-time.Hour), now) }()
	<-reading // the first request holds the selector's state while it reads its lines

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	time.AfterFunc(50*time.Millisecond, cancel) // the client goes away
	sentBefore := vl.received.Load()
	got := patternsWithFlow(ctx, p, `{app="api"}`, now.Add(-time.Hour), now.Add(-10*time.Second))
	close(release)
	t.Logf("waiting request cancelled after 50ms: status %d after %s, %d calls started", got.code, got.elapsed, got.vlStarted)
	if got.elapsed > held/2 {
		t.Fatalf("the request waited %s for the other request's read after its client went away", got.elapsed)
	}
	if got.code != 499 || got.vlStarted != 0 {
		t.Fatalf("status %d with %d VictoriaLogs calls, want 499 and none", got.code, got.vlStarted)
	}
	if res := <-first; res.code != http.StatusOK || !strings.Contains(res.body, "shipped to berlin") {
		t.Fatalf("the first request answered %d: %s", res.code, res.body)
	}
	if n := vl.received.Load() - sentBefore; n != 0 {
		t.Fatalf("%d VictoriaLogs calls sent while and after the cancelled request waited", n)
	}
}

// While a background build reads a window of a busy selector's lines, a request for the selector is answered at
// once from the counts, as the configuration documents ("answered from the counts until the state is built"), with
// the patterns it answers without a state. Before, it first waited for the build's window read to end.
//
// conformance: semantics/patterns-stop-when-the-client-leaves, loki_api_v1_patterns, patterns-loki-mining
func TestPatternsAreNotHeldByABackgroundBuild(t *testing.T) {
	const held = 2 * time.Second
	vl := &fakeStateVL{}
	for h := 0; h < 3; h++ {
		vl.add(stateLines("api/p"+strconv.Itoa(h), "info", "order %d shipped to berlin", stateNow.Add(-time.Duration(170-50*h)*time.Minute), 200)...)
	}
	now := stateNow
	p := newStateProxy(t, vl, &now, 1<<30)
	p.patternsExactMaxLines = 100 // the retention holds 600 lines: built in the background
	p.patternsFullRange = true    // the background build is that of a range charted whole; with false the cold ask builds in the request
	p.patternState.maxBuildLines = 10_000

	building, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	vl.beforeLines = func() {
		once.Do(func() {
			close(building)
			select {
			case <-release:
			case <-time.After(held):
			}
		})
	}
	// The build reads once the request that started it is answered, when the server ends its context.
	first, answered := context.WithCancel(context.Background())
	started := patternsWithFlow(first, p, `{app="api"}`, now.Add(-lokiPatternRetention), now)
	answered()
	if started.code != http.StatusOK || internalOperationCount(p, "patterns_state", "build_started") != 1 {
		t.Fatalf("the first request answered %d and started %v builds", started.code, internalOperationCount(p, "patterns_state", "build_started"))
	}
	select {
	case <-building: // the build reads its first window, holding the selector's state
	case <-time.After(5 * time.Second):
		t.Fatal("the background build did not start")
	}

	got := patternsWithFlow(context.Background(), p, `{app="api"}`, now.Add(-lokiPatternRetention), now.Add(-10*time.Second))
	close(release)
	p.patternState.wg.Wait()
	t.Logf("request during a background build: status %d after %s", got.code, got.elapsed)
	if got.elapsed > held/2 {
		t.Fatalf("the request waited %s for the background build's read", got.elapsed)
	}
	noState := newPatternCountsProxy(t, vl.server(t).URL, 0)
	noState.patternsExactMaxLines = 100
	want := patternsWithFlow(context.Background(), noState, `{app="api"}`, now.Add(-lokiPatternRetention), now.Add(-10*time.Second))
	if got.code != http.StatusOK || canonicalPatternsBody(t, got.body) != canonicalPatternsBody(t, want.body) {
		t.Fatalf("answered during the build (%d)\n %s\nwithout a state\n %s", got.code, got.body, want.body)
	}
}

// canonicalPatternsBody is a /patterns answer re-encoded, for comparing two answers' patterns and samples.
func canonicalPatternsBody(t *testing.T, body string) string {
	t.Helper()
	var resp patternsResponse
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	encoded, _ := json.Marshal(resp)
	return string(encoded)
}

// benchPatternsTenant numbers the tenants of BenchmarkPatternsCancelledRequest across its runs.
var benchPatternsTenant atomic.Int64

// BenchmarkPatternsCancelledRequest measures a 24h /patterns request of a busy selector (over the exact cap, no
// state) against a fake VictoriaLogs, cold each time (a tenant of its own): complete, and with its client gone
// during its first read. vl_calls/op is what the request's flow records (the served and per-request metrics),
// vl_sent/op the calls VictoriaLogs received.
func BenchmarkPatternsCancelledRequest(b *testing.B) {
	vl := busyPatternsVL()
	now := stateNow
	p := newStateProxy(b, vl, &now, 1<<30)
	p.countVLCalls()
	p.patternsExactMaxLines = 50
	p.patternState.maxBuildLines = 0
	p.log = slog.New(slog.NewTextHandler(io.Discard, nil)) // the cancelled calls are logged
	var current atomic.Pointer[context.CancelFunc]
	vl.beforeCount = func() {
		if cancel := current.Load(); cancel != nil {
			(*cancel)()
		}
	}
	for _, cancelled := range []bool{false, true} {
		name := "complete_24h"
		if cancelled {
			name = "cancelled_24h"
		}
		b.Run(name, func(b *testing.B) {
			var calls, sent int
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				ctx, cancel := context.WithCancel(context.Background())
				if cancelled {
					current.Store(&cancel)
				}
				before := vl.received.Load()
				// A tenant of its own: no answer, window or state of an earlier iteration or run is reused.
				got := patternsWithFlowAs(ctx, p, "bench-"+strconv.FormatInt(benchPatternsTenant.Add(1), 10), `{app="api"}`, now.Add(-24*time.Hour), now)
				current.Store(nil)
				cancel()
				calls += got.vlCalls
				sent += int(vl.received.Load() - before)
				if want := map[bool]int{false: http.StatusOK, true: 499}[cancelled]; got.code != want {
					b.Fatalf("status %d, want %d: %s", got.code, want, got.body)
				}
			}
			b.ReportMetric(float64(calls)/float64(b.N), "vl_calls/op")
			b.ReportMetric(float64(sent)/float64(b.N), "vl_sent/op")
		})
	}
}

// The pattern state's lock works as its zero value, holds out a second holder, lets a waiter stop with its context
// (an ended context never takes it, even when it is free), and refuses an unlock of a lock not held.
//
// conformance: semantics/patterns-stop-when-the-client-leaves
func TestPatternStateLockStopsWaitingWithItsContext(t *testing.T) {
	var l patternStateLock
	if err := l.lockCtx(context.Background()); err != nil {
		t.Fatalf("a free lock: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := l.lockCtx(ctx); err != context.DeadlineExceeded {
		t.Fatalf("a held lock until the deadline: %v, want the deadline", err)
	}
	l.Unlock()
	ended, end := context.WithCancel(context.Background())
	end()
	if err := l.lockCtx(ended); err != context.Canceled {
		t.Fatalf("an ended context took the free lock (%v)", err)
	}
	// A wait that ended must leave the lock free: a bounded take succeeds at once.
	free, release := context.WithTimeout(context.Background(), 5*time.Second)
	defer release()
	if err := l.lockCtx(free); err != nil {
		t.Fatalf("the lock stayed held after a refused wait: %v", err)
	}
	l.Unlock()
	defer func() {
		if recover() == nil {
			t.Fatal("an unlock of a lock not held did not panic")
		}
	}()
	l.Unlock()
}

// A client that leaves while the full-range history is counted gets a request that mined its answer from the
// state's retention only. That answer must not be kept: the next complete request has to count the history.
// conformance: semantics/patterns-stop-when-the-client-leaves, loki_api_v1_patterns
func TestPatternsCancelledMidHistoryAnswerIsNotCached(t *testing.T) {
	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-10*time.Hour), 3000)...)
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-90*time.Minute), 100)...)
	now := stateNow
	p := newStateProxy(t, vl, &now, 1<<30)
	p.patternsFullRange = true
	p.queryRangeHistoryCacheTTL = time.Hour
	ranges := patternHistoryRanges
	patternHistoryRanges = nil
	t.Cleanup(func() { patternHistoryRanges = ranges })

	ctx, cancel := context.WithCancel(context.Background())
	var once sync.Once
	// The hook stays set: the cancelled request's workers can still reach the fake after the request returns, so
	// clearing the field would race with their read. once.Do keeps a second call harmless.
	vl.beforeCollapse = func() { once.Do(cancel) } // the client leaves while the history is counted
	patternsWithFlow(ctx, p, `{app="api"}`, now.Add(-12*time.Hour), now)

	before := vl.received.Load()
	got, _ := statePatterns(t, p, "", `{app="api"}`, now.Add(-12*time.Hour), now)
	if want := "info order <_> shipped to berlin=3100"; got != want {
		t.Fatalf("a complete request after a cancelled one answers %q, want %q: the cancelled request's answer was cached", got, want)
	}
	if vl.received.Load() == before {
		t.Fatal("the complete request made no VictoriaLogs call: it was served from the cache")
	}
}
