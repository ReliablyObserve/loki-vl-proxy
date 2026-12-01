package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// peakVL counts the calls in flight at VictoriaLogs and the most seen at
// once.
type peakVL struct {
	inner          http.Handler
	inflight, peak atomic.Int64
}

func (c *peakVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	n := c.inflight.Add(1)
	for {
		old := c.peak.Load()
		if n <= old || c.peak.CompareAndSwap(old, n) {
			break
		}
	}
	defer c.inflight.Add(-1)
	c.inner.ServeHTTP(w, r)
}

// A Drilldown chart whose read finds no room in the tenant's share of
// -drilldown-max-background-refreshes is answered at once from the caches
// (the cut window plus the previous answer's points, Loki's warning, marked
// stale) instead of waiting for VictoriaLogs in the foreground. Its read waits
// in the queue: it reads nothing while the share is full, and runs as soon as
// the read holding the slot ends, so the next request of that window is the
// exact answer from the response cache, with no VictoriaLogs call. No more
// reads run at once than the share allows.
//
// conformance: quality/drilldown-answer-budget, loki_api_v1_query_range
func TestDrilldownChartQueue_BusyViewAnsweredAtOnceAndReadWhenASlotFrees(t *testing.T) {
	now := time.Now().Truncate(10 * time.Second)
	rows := extentJSONFixture(now.Add(-6*time.Hour), 6*time.Hour)
	srv, fake := newPushdownFakeVL(t, rows, nil)
	fake.stored = NewLabelTranslator(LabelStyleUnderscores, nil).ToVL
	shimSrv, _ := newExtentShim(t, srv.Config.Handler)
	counting := &peakVL{inner: shimSrv.Config.Handler}
	held := &holdingVL{inner: counting}
	heldSrv := httptest.NewServer(held)
	t.Cleanup(heldSrv.Close)
	p, mux := newChartTestProxy(t, heldSrv.URL, 5*time.Minute)
	// One read per tenant at a time: (2+1)/2.
	p.drilldownMaxBackgroundRefreshes = 2
	p.drilldownChartMaxBytes = 256 * 1024

	step := 10 * time.Second
	a := `sum by (app) (count_over_time({app="api"} [10s]))`
	b := `sum by (detected_level) (count_over_time({app="api"} [10s]))`
	for _, q := range []string{a, b} {
		if got := chartRequest(t, mux, q, now.Add(-2*time.Hour), now, step, true); got.code != http.StatusOK || got.stale {
			t.Fatalf("first answer of %s: %+v", q, got)
		}
	}

	held.hold()
	t.Cleanup(held.release)
	moved := now.Add(30 * time.Second)
	// a's read takes the tenant's slot and is held at VictoriaLogs.
	if got := within(t, 5*time.Second, func() chartAnswer { return chartRequest(t, mux, a, moved.Add(-2*time.Hour), moved, step, true) }); !got.stale {
		t.Fatalf("a answered %+v, want partial while its read is held", got)
	}
	await(t, "a's read at VictoriaLogs", func() bool { return held.calls.Load() > 0 })
	callsWithA := held.calls.Load()
	// b finds no room: answered at once, partial, and queued.
	began := time.Now()
	got := within(t, 5*time.Second, func() chartAnswer { return chartRequest(t, mux, b, moved.Add(-2*time.Hour), moved, step, true) })
	if got.code != http.StatusOK || !got.stale || len(got.warnings) != 1 || got.warnings[0] != drilldownPartialWarning || len(got.result) == 0 {
		t.Fatalf("busy b answered %+v, want the partial answer at once", got)
	}
	if took := time.Since(began); took >= time.Second {
		t.Fatalf("busy b answered after %s, want at once (no wait for the budget)", took)
	}
	if n := internalOperationCount(p, "drilldown_chart", "partial_queued"); n != 1 {
		t.Fatalf("drilldown_chart partial_queued = %v, want 1", n)
	}
	if n := internalOperationCount(p, "drilldown_chart_queue", "queued"); n != 1 {
		t.Fatalf("drilldown_chart_queue queued = %v, want 1", n)
	}
	// While a's read holds the slot, b's read does not start.
	time.Sleep(200 * time.Millisecond)
	if n := held.calls.Load(); n != callsWithA {
		t.Fatalf("VictoriaLogs calls %d while the share is full, want %d (a's read only)", n, callsWithA)
	}

	held.release()
	await(t, "b's queued read", func() bool {
		return internalOperationCount(p, "drilldown_chart_queue", "run") == 1 && internalOperationCount(p, "drilldown_chart_refresh", "ok") == 2
	})
	await(t, "the share empty", func() bool {
		p.metadataEdges.mu.Lock()
		defer p.metadataEdges.mu.Unlock()
		return len(p.metadataEdges.ddInflight) == 0 && len(p.metadataEdges.ddQueue) == 0
	})
	// b's new values are read: the same window is the exact answer, from the
	// response cache.
	before := held.calls.Load()
	exact := chartRequest(t, mux, b, moved.Add(-2*time.Hour), moved, step, true)
	if exact.code != http.StatusOK || exact.stale || len(exact.warnings) != 0 {
		t.Fatalf("b after its queued read answered %+v, want exact", exact)
	}
	if n := held.calls.Load(); n != before {
		t.Fatalf("b after its queued read called VictoriaLogs %d times, want 0", n-before)
	}
	if n := internalOperationCount(p, "drilldown_chart_queue", "dropped_aged") + internalOperationCount(p, "drilldown_chart_queue", "dropped_evicted") +
		internalOperationCount(p, "drilldown_chart_queue", "dropped_shutdown"); n != 0 {
		t.Fatalf("dropped %v queued reads, want 0", n)
	}
	t.Logf("peak VictoriaLogs calls in flight: %d", counting.peak.Load())
}

// queueTestProxy is a proxy whose share of detached reads is limit, with one
// read (view "busy", tenant "1") holding a slot.
func queueTestProxy(t *testing.T, limit int) *Proxy {
	t.Helper()
	p, _ := newChartTestProxy(t, "http://127.0.0.1:1", 5*time.Minute)
	p.drilldownMaxBackgroundRefreshes = limit
	s := &p.metadataEdges
	s.mu.Lock()
	s.ddInflight = map[string]drilldownInflight{"busy": {cacheKey: "busy-run", orgID: "1"}}
	s.ddTenantInflight = map[string]int{"1": 1}
	s.mu.Unlock()
	return p
}

// queuedRead is a queued read of view whose run records that it ran and
// blocks until release is closed.
type queuedRun struct {
	mu      sync.Mutex
	ran     []string
	release chan struct{}
}

func (q *queuedRun) read(view, runKey string, queuedAt time.Time, ttl time.Duration) *drilldownQueuedRead {
	return &drilldownQueuedRead{
		view: view, runKey: runKey, orgID: "1", queuedAt: queuedAt, expires: queuedAt.Add(ttl),
		ctx: context.Background(), r: httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil),
		run: func(ctx context.Context) (any, error) {
			q.mu.Lock()
			q.ran = append(q.ran, runKey)
			q.mu.Unlock()
			select {
			case <-q.release:
			case <-ctx.Done():
			}
			return nil, nil
		},
	}
}

func (q *queuedRun) runs() []string {
	q.mu.Lock()
	defer q.mu.Unlock()
	return append([]string(nil), q.ran...)
}

func queueState(p *Proxy) (inflight, queued int) {
	s := &p.metadataEdges
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.ddInflight), len(s.ddQueue)
}

// The queue holds one entry per view (the newest window replaces the older),
// at most -drilldown-max-background-refreshes entries (the oldest is dropped),
// drops a view older than its staleness bound, runs the newest first and
// never more reads than the share allows; Shutdown empties it and nothing
// runs after.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownChartQueue_OneEntryPerViewBoundedNewestFirst(t *testing.T) {
	t.Run("replaced by the newest window", func(t *testing.T) {
		p := queueTestProxy(t, 2) // tenant share 1, held by "busy"
		q := &queuedRun{release: make(chan struct{})}
		defer close(q.release)
		at := time.Now()
		p.queueDrilldownChartRead(q.read("v", "v@1", at, time.Minute))
		p.queueDrilldownChartRead(q.read("v", "v@2", at.Add(time.Second), time.Minute))
		if _, n := queueState(p); n != 1 {
			t.Fatalf("queued %d, want 1 entry for the view", n)
		}
		p.releaseDrilldownRefresh("busy", "1")
		await(t, "the newest window's read", func() bool { return len(q.runs()) == 1 })
		if r := q.runs(); r[0] != "v@2" {
			t.Fatalf("ran %v, want the newest window v@2", r)
		}
	})
	t.Run("bounded, the oldest dropped, newest first", func(t *testing.T) {
		p := queueTestProxy(t, 2) // queue of 2
		q := &queuedRun{release: make(chan struct{})}
		at := time.Now()
		for i, v := range []string{"x", "y", "z"} {
			p.queueDrilldownChartRead(q.read(v, v, at.Add(time.Duration(i)*time.Second), time.Minute))
		}
		if _, n := queueState(p); n != 2 {
			t.Fatalf("queued %d, want 2", n)
		}
		if n := internalOperationCount(p, "drilldown_chart_queue", "dropped_evicted"); n != 1 {
			t.Fatalf("dropped_evicted %v, want 1", n)
		}
		p.releaseDrilldownRefresh("busy", "1")
		await(t, "one read", func() bool { return len(q.runs()) == 1 })
		// The share (one read for the tenant) is full again: z runs, y waits.
		time.Sleep(50 * time.Millisecond)
		if r := q.runs(); len(r) != 1 || r[0] != "z" {
			t.Fatalf("ran %v, want only the newest z", r)
		}
		if inflight, queued := queueState(p); inflight != 1 || queued != 1 {
			t.Fatalf("inflight %d queued %d, want 1 and 1", inflight, queued)
		}
		close(q.release)
		await(t, "y after z", func() bool { return len(q.runs()) == 2 })
		if r := q.runs(); r[1] != "y" {
			t.Fatalf("ran %v, want y after z; x was dropped", r)
		}
		await(t, "the share empty", func() bool { inflight, queued := queueState(p); return inflight == 0 && queued == 0 })
	})
	t.Run("aged out", func(t *testing.T) {
		p := queueTestProxy(t, 2)
		q := &queuedRun{release: make(chan struct{})}
		defer close(q.release)
		p.queueDrilldownChartRead(q.read("old", "old", time.Now().Add(-2*time.Minute), time.Minute))
		p.releaseDrilldownRefresh("busy", "1")
		if r := q.runs(); len(r) != 0 {
			t.Fatalf("ran %v, want nothing for a view older than its bound", r)
		}
		if n := internalOperationCount(p, "drilldown_chart_queue", "dropped_aged"); n != 1 {
			t.Fatalf("dropped_aged %v, want 1", n)
		}
		if _, n := queueState(p); n != 0 {
			t.Fatalf("queued %d, want 0", n)
		}
	})
	t.Run("emptied at shutdown", func(t *testing.T) {
		p := queueTestProxy(t, 2)
		q := &queuedRun{release: make(chan struct{})}
		defer close(q.release)
		p.queueDrilldownChartRead(q.read("v", "v", time.Now(), time.Minute))
		// Shutdown's stop of the detached reads (the test proxy's cleanup shuts it down).
		p.stopMetadataEdgeRefreshes(context.Background())
		if _, n := queueState(p); n != 0 {
			t.Fatalf("queued %d after Shutdown, want 0", n)
		}
		p.releaseDrilldownRefresh("busy", "1")
		p.queueDrilldownChartRead(q.read("w", "w", time.Now(), time.Minute))
		time.Sleep(50 * time.Millisecond)
		if r := q.runs(); len(r) != 0 {
			t.Fatalf("ran %v after Shutdown, want nothing", r)
		}
		if n := internalOperationCount(p, "drilldown_chart_queue", "dropped_shutdown"); n != 2 {
			t.Fatalf("dropped_shutdown %v, want 2", n)
		}
	})
	t.Run("a read joining a running one gives its slot back once", func(t *testing.T) {
		p := queueTestProxy(t, 4) // tenant share 2: one free slot
		hold := make(chan struct{})
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
		first := p.startDetachedRefresh(context.Background(), r, "same-window", "drilldown_chart_refresh", time.Minute, func(ctx context.Context) (any, error) {
			<-hold
			return nil, nil
		})
		q := &queuedRun{release: make(chan struct{})}
		defer close(q.release)
		p.queueDrilldownChartRead(q.read("v", "same-window", time.Now(), time.Minute))
		if inflight, _ := queueState(p); inflight != 2 {
			t.Fatalf("inflight %d, want the queued read's reserved slot beside busy", inflight)
		}
		close(hold)
		<-first
		await(t, "the reserved slot back", func() bool { inflight, _ := queueState(p); return inflight == 1 })
		if r := q.runs(); len(r) != 0 {
			t.Fatalf("ran %v, want the queued read joined to the running one", r)
		}
	})
}

// With nothing queued, giving a slot back allocates nothing more than before
// the queue: the dispatch reads the empty queue under the lock and returns.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownChartQueue_EmptyQueueReleaseAllocatesNothing(t *testing.T) {
	p := queueTestProxy(t, 2)
	if n := testing.AllocsPerRun(1000, p.dispatchDrilldownQueue); n != 0 {
		t.Fatalf("dispatch of an empty queue allocates %v, want 0", n)
	}
}

// BenchmarkDrilldownChartQueue times the queue's own work on a busy chart: the
// queueing of its read (a view queued again replaces its entry) while the
// share is full, and the dispatch a freed slot runs with nothing queued.
func BenchmarkDrilldownChartQueue(b *testing.B) {
	p, _ := newChartTestProxy(b, "http://127.0.0.1:1", 5*time.Minute)
	p.drilldownMaxBackgroundRefreshes = 2
	s := &p.metadataEdges
	s.mu.Lock()
	s.ddInflight = map[string]drilldownInflight{"busy": {cacheKey: "busy-run", orgID: "1"}}
	s.ddTenantInflight = map[string]int{"1": 1}
	s.mu.Unlock()
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
	run := func(context.Context) (any, error) { return nil, nil }
	b.Run("queue-busy-view", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			now := time.Now()
			p.queueDrilldownChartRead(&drilldownQueuedRead{view: "v", runKey: "v@1", orgID: "1", queuedAt: now, expires: now.Add(time.Minute), ctx: context.Background(), r: r, run: run})
		}
	})
	s.mu.Lock()
	clear(s.ddQueue)
	s.mu.Unlock()
	b.Run("dispatch-empty", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			p.dispatchDrilldownQueue()
		}
	})
}
