package proxy

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

// The bucket merge's field listings of its selector, and the stream count that decides a presence scan's split, take
// no metadata-scan slot: with the only slot held and the queue short, a listing of a day waits for the slot and is
// refused, these listings are admitted at once.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/ungrouped-mixed-parser-sum-filter
func TestRootFieldListingTakesNoScanSlot(t *testing.T) {
	p := &Proxy{metadataScanLimiter: newMetadataScanLimiter(1, 1, 50*time.Millisecond, 0, 0, nil), backendHeavyQueryMinRange: 6 * time.Hour}
	day := url.Values{"query": {`app:="a"`}, "start": {"2026-12-01T00:00:00Z"}, "end": {"2026-12-02T00:00:00Z"}}
	held, err := p.admitBackendRequest(context.Background(), "/select/logsql/field_names", day)
	if err != nil {
		t.Fatal(err)
	}
	defer held.Release()
	if _, err := p.admitBackendRequest(context.Background(), "/select/logsql/field_names", day); err == nil {
		t.Fatal("a second listing of a day was admitted beside the held slot")
	}
	// A listing that went through the limiter would wait for the held slot and be refused (an error), or take a slot
	// of its own (an admission other than noAdmission): the shared noAdmission with no error is the listing admitted at
	// once, with no clock to read on a loaded runner.
	a, err := p.admitBackendRequest(context.WithValue(context.Background(), rootFieldListingKey{}, true), "/select/logsql/field_names", day)
	if err != nil || a != noAdmission {
		t.Fatalf("the merge's listing: %v, %v, want no admission at once", a, err)
	}
	a, err = p.admitBackendRequest(withSplitStreamListing(withBackgroundInventory(context.Background())), "/select/logsql/streams", day)
	if err != nil || a != noAdmission {
		t.Fatalf("the split's stream count: %v, %v, want no admission at once", a, err)
	}
	if !isRootFieldListing(context.WithValue(context.Background(), rootFieldListingKey{}, true)) || isRootFieldListing(context.Background()) {
		t.Fatal("isRootFieldListing does not follow its mark")
	}
}

// A select call whose answer was read to its end leaves the replica's count at once; one the proxy stopped stays
// counted for selectStopGrace, while VictoriaLogs still runs it; a call that is no select is not counted.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestTrackSelectCallStopped(t *testing.T) {
	old := selectStopGrace
	selectStopGrace = 100 * time.Millisecond
	t.Cleanup(func() { selectStopGrace = old })
	p := &Proxy{}
	body := func() *http.Response { return &http.Response{Body: io.NopCloser(strings.NewReader("answer"))} }

	release, call := p.trackSelectCall("/select/logsql/query", func() {})
	resp := call.watch(body())
	if _, err := io.ReadAll(resp.Body); err != nil {
		t.Fatal(err)
	}
	release()
	if n := p.selectCallsInFlight.Load(); n != 0 {
		t.Fatalf("a call read to its end still counted: %d", n)
	}

	release, call = p.trackSelectCall("/select/logsql/query", func() {})
	resp = call.watch(body())
	_, _ = resp.Body.Read(make([]byte, 2))
	release()
	if n := p.selectCallsInFlight.Load(); n != 1 {
		t.Fatalf("a stopped call left the count at once: %d", n)
	}
	deadline := time.Now().Add(2 * time.Second)
	for p.selectCallsInFlight.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if n := p.selectCallsInFlight.Load(); n != 0 {
		t.Fatalf("a stopped call still counted after its grace: %d", n)
	}

	release, call = p.trackSelectCall("/internal/force_flush", func() {})
	if call != nil || call.watch(nil) != nil || p.selectCallsInFlight.Load() != 0 {
		t.Fatal("a call that is no select was counted")
	}
	release()
}

// The presence class's field listing (a bounded listing) is admitted at once, with the only slot held, while other
// clients run selects, and before its class has a measured cost; it holds a token of the limiter while it runs, and
// its release leaves the class measured, so the class's next listing (a Drilldown field listing of the same range
// bucket) is admitted as a measured class, without the admission jitter. A bounded listing that is no long-range
// scan takes no admission.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter
func TestBoundedListingMeasuredAtOnce(t *testing.T) {
	var mu sync.Mutex
	sig := backendSignals{inUse: gib, available: 8 * gib, memOK: true, selectCapacity: 8, concOK: true}
	l := newMetadataScanLimiter(1, 1, 50*time.Millisecond, 0.4, 1.5, func(context.Context) backendSignals {
		mu.Lock()
		defer mu.Unlock()
		return sig
	})
	l.decisionAge = 0
	jitters := 0
	l.jitter = func() time.Duration { mu.Lock(); defer mu.Unlock(); jitters++; return 0 }
	p := &Proxy{metadataScanLimiter: l, backendHeavyQueryMinRange: 6 * time.Hour}
	day := url.Values{"query": {`app:="a"`}, "start": {"2026-12-01T00:00:00Z"}, "end": {"2026-12-02T00:00:00Z"}}
	other := url.Values{"query": {`app:="b"`}, "start": {"2026-12-01T00:00:00Z"}, "end": {"2026-12-01T23:00:00Z"}}
	class := classifyScan("/select/logsql/field_names", day, "")
	held, err := l.acquire(context.Background(), "/select/logsql/streams", day, time.Now().Add(time.Second), false)
	if err != nil {
		t.Fatal(err)
	}
	defer l.release(held)
	mu.Lock()
	sig.selectCurrent, jitters = 3, 0 // the held scan and two selects of other clients
	mu.Unlock()

	began := time.Now()
	a, err := p.admitBackendRequest(withBoundedListing(context.Background()), "/select/logsql/field_names", day)
	if err != nil || a == nil || a.scan == nil || time.Since(began) > 20*time.Millisecond {
		t.Fatalf("the bounded listing: %v, %v after %s, want a token at once", a, err, time.Since(began))
	}
	l.mu.Lock()
	inFlight, unknownInFlight := l.inFlight, l.unknownInFlight
	l.mu.Unlock()
	if inFlight != 2 || unknownInFlight != 1 { // the held scan of a class nobody measured, and the listing
		t.Fatalf("in flight %d, unknown in flight %d: want the listing counted as this replica's own scan, not as the one unmeasured scan", inFlight, unknownInFlight)
	}
	mu.Lock()
	if jitters != 0 {
		t.Fatalf("the bounded listing waited for the admission jitter (%d)", jitters)
	}
	mu.Unlock()
	a.Release()
	l.mu.Lock()
	_, known, _ := l.costLocked(class, l.sig)
	_, otherKnown, _ := l.costLocked(classifyScan("/select/logsql/field_names", other, ""), l.sig)
	l.mu.Unlock()
	if !known || !otherKnown {
		t.Fatalf("after the bounded listing the class is measured %v, another selector of the range bucket %v: want both", known, otherKnown)
	}

	// Below the long-range floor the listing is no metadata scan: no admission, as for any short listing.
	hour := url.Values{"query": {`app:="a"`}, "start": {"2026-12-01T00:00:00Z"}, "end": {"2026-12-01T01:00:00Z"}}
	if a, err := p.admitBackendRequest(withBoundedListing(context.Background()), "/select/logsql/field_names", hour); err != nil || a != noAdmission {
		t.Fatalf("a bounded listing of an hour: %v, %v, want no admission", a, err)
	}
	// Without the limiter: no admission.
	if a, err := (&Proxy{backendHeavyQueryMinRange: 6 * time.Hour}).admitBackendRequest(withBoundedListing(context.Background()), "/select/logsql/field_names", day); err != nil || a != noAdmission {
		t.Fatalf("a bounded listing without the limiter: %v, %v, want no admission", a, err)
	}
}

// VictoriaLogs counts its selects at some moment of a /metrics read: a call of this replica that ends while the read
// is in flight may still be in that count. The reading counts it as this replica's own, not as another client's select
// (which would hold a listing of a class nobody measured back until a reading shows VictoriaLogs idle).
//
// conformance: limits/metadata-scan-adaptive-limit
func TestMetadataScanReadingCountsCallsEndedDuringRead(t *testing.T) {
	var mu sync.Mutex
	mine := 2
	l := newMetadataScanLimiter(8, 1, 0, 0.4, 1.5, func(context.Context) backendSignals {
		mu.Lock()
		defer mu.Unlock()
		mine = 0 // the split's two parts end while VictoriaLogs answers the read
		return backendSignals{inUse: gib, available: 8 * gib, memOK: true, selectCurrent: 2, selectCapacity: 8, concOK: true}
	})
	l.localCalls = func() int { mu.Lock(); defer mu.Unlock(); return mine }
	if s := l.signals(context.Background(), 0); s.others != 0 {
		t.Fatalf("others %v: the parts that ended during the read counted as other clients' selects", s.others)
	}
	// A select that was not this replica's when the read went out is another client's.
	if s := l.signals(context.Background(), 0); s.others != 2 {
		t.Fatalf("others %v, want 2", s.others)
	}
}
