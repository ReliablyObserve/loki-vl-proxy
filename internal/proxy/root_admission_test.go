package proxy

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"
)

// The bucket merge's and the presence class's field listings of their selector, and the stream count that decides a
// presence scan's split, take no metadata-scan slot: with the only slot held and the queue short, a listing of a day
// waits for the slot and is refused, these listings are admitted at once.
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
	began := time.Now()
	a, err := p.admitBackendRequest(context.WithValue(context.Background(), rootFieldListingKey{}, true), "/select/logsql/field_names", day)
	if err != nil || a != noAdmission || time.Since(began) > 20*time.Millisecond {
		t.Fatalf("the merge's listing: %v, %v after %s, want no admission at once", a, err, time.Since(began))
	}
	began = time.Now()
	a, err = p.admitBackendRequest(withSplitStreamListing(withBackgroundInventory(context.Background())), "/select/logsql/streams", day)
	if err != nil || a != noAdmission || time.Since(began) > 20*time.Millisecond {
		t.Fatalf("the split's stream count: %v, %v after %s, want no admission at once", a, err, time.Since(began))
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
