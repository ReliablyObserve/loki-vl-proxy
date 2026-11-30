package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// TestInventoryListing_FinePiecesFanOutAfterFirstRead pins that the 5-minute and minute
// buckets of a cold window are read at once after the listing's first
// VictoriaLogs read succeeded, not -metadata-inventory-parallelism at a time:
// a 1h window ending at 12:31 is fifteen such buckets (11:31-11:35 by minute,
// 11:35-12:30 by 5 minutes, 12:30-12:31) and an unaligned edge under a minute
// at each end, and four at a time made the listing four rounds of
// VictoriaLogs calls, four times the call latency of a slow backend; now it is
// two (the first four, then the rest). The calls and the answer stay those of
// the planned pieces; the replica's read bound still holds them
// (TestInventoryReads_BoundedPerReplica), and while VictoriaLogs fails a
// listing still stops after its first four calls
// (TestErrorFlights_StaleAnswerSharedInFlight).
//
// conformance: semantics/label-browser-cold-first-listing, semantics/label-inventory-exact-and-incremental, loki_api_v1_labels
func TestInventoryListing_FinePiecesFanOutAfterFirstRead(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	for _, tc := range []struct {
		name  string
		reads int
		peak  int64 // bucket listings (a minute or longer) in flight at once, at least: the eleven left after the first four
		round int   // rounds of the 100 ms call, at most
	}{
		{"unbounded replica", 0, 11, 2},
		{"default read bound", DefaultMetadataInventoryMaxConcurrentReads, 11, 2},
		{"bound of 8", 8, 8, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &countingVL{inner: vl, delay: 100 * time.Millisecond}
			p := newCountingProxy(t, c, tc.reads)
			p.metadataCacheFreshness = time.Since(now) + 24*time.Hour
			_, _ = vl.reset()
			begin := time.Now()
			got := askLabels(t, p, "1", "", now.Add(-time.Hour), now)
			took := time.Since(begin)
			calls, _ := vl.reset()
			if peak := c.peak.Load(); peak < tc.peak || (tc.reads > 0 && peak > int64(tc.reads)) {
				t.Fatalf("%d listing calls in flight at once, want at least %d within the bound %d (calls %v)", peak, tc.peak, tc.reads, calls)
			}
			if listings := calls["/select/logsql/stream_field_names"]; listings != 17 {
				t.Fatalf("%d listing calls, want the 15 planned buckets and 2 edges (%v)", listings, calls)
			}
			// Two rounds of 100 ms calls (three with a bound of 8), not four.
			if rounds := int(took / (100 * time.Millisecond)); rounds > tc.round {
				t.Fatalf("cold 1h listing took %s (%d rounds of the 100 ms call), want at most %d", took, rounds, tc.round)
			}
			full := newInventoryTestProxy(t, vl, -1)
			if exact := askLabels(t, full, "1", "", now.Add(-time.Hour), now); got != exact {
				t.Fatalf("listing %s, one full-range call %s", got, exact)
			}
			if !strings.Contains(got, "app") {
				t.Fatalf("listing %s holds none of the seeded names", got)
			}
		})
	}
}

// TestInventoryListing_RefreshOneRoundWhileHealthy pins that a listing whose
// 5-minute and minute buckets are due again (a refresh after the labels TTL;
// on a quiet service, its empty buckets after the negative TTL) reads them in
// one round of VictoriaLogs calls when a listing read of the replica
// succeeded within inventoryHealthyFor, and in two (four first, then the
// rest) when none did. The calls and the answer are the same either way.
//
// conformance: semantics/label-browser-cold-first-listing, semantics/label-inventory-exact-and-incremental, loki_api_v1_labels
func TestInventoryListing_RefreshOneRoundWhileHealthy(t *testing.T) {
	const refreshCall = 300 * time.Millisecond
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	var answers []string
	var counts []int
	for _, tc := range []struct {
		name     string
		healthy  bool
		min, max int // rounds of the call
	}{
		{"healthy replica", true, 0, 1},
		{"no listing read within the bound", false, 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A call of 300 ms leaves a loaded or -race run 300 ms of slack
			// before a single round counts as two.
			c := &countingVL{inner: vl, delay: refreshCall}
			p := newCountingProxy(t, c, 0)
			p.metadataCacheFreshness = time.Since(now) + 24*time.Hour
			p.metadataMaxStaleness = 0 // the refresh reads VictoriaLogs, not memory
			_ = askLabels(t, p, "1", "", now.Add(-time.Hour), now)
			settleBackground(t, p)
			restore := cache.AdvanceClockForTesting(61 * time.Minute) // past the revalidation of buckets this old (an hour)
			defer restore()
			if tc.healthy {
				p.inventoryListingOK.Store(cache.Now().UnixNano())
			} else {
				p.inventoryListingOK.Store(0)
			}
			_, _ = vl.reset()
			begin := time.Now()
			got := askLabels(t, p, "1", "", now.Add(-time.Hour), now)
			took := time.Since(begin)
			calls, _ := vl.reset()
			listings := calls["/select/logsql/stream_field_names"]
			if listings < 6 {
				t.Fatalf("the refresh read %d buckets (%v): the gate cannot fail", listings, calls)
			}
			if rounds := int(took / refreshCall); rounds < tc.min || rounds > tc.max {
				t.Fatalf("refresh took %s (%d rounds of the %s call), want %d to %d (%v)", took, rounds, refreshCall, tc.min, tc.max, calls)
			}
			answers, counts = append(answers, got), append(counts, callTotal(calls))
		})
	}
	if len(answers) == 2 && (answers[0] != answers[1] || counts[0] != counts[1]) {
		t.Fatalf("healthy and gated refreshes differ: calls %v, answers %q", counts, answers)
	}
}

// failingVL answers 500 to every select call while failing is set.
type failingVL struct {
	inner   http.Handler
	failing atomic.Bool
	calls   atomic.Int64
}

func (f *failingVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if strings.HasPrefix(r.URL.Path, "/select/") {
		f.calls.Add(1)
		if f.failing.Load() {
			http.Error(w, "unavailable", http.StatusInternalServerError)
			return
		}
	}
	f.inner.ServeHTTP(w, r)
}

// TestInventoryListing_OutageEndsHealthyFanOut pins the bound of the healthy
// fan-out: when VictoriaLogs starts failing right after a successful read, the
// first listing may start all of its pieces, but its first failed read ends the
// replica's healthy state, so every later listing stops after
// -metadata-inventory-parallelism calls again.
//
// conformance: semantics/label-browser-cold-first-listing, semantics/error-coalescing-request-flights
func TestInventoryListing_OutageEndsHealthyFanOut(t *testing.T) {
	now := labelBrowserEnd(12, 31)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now.Add(time.Hour))
	f := &failingVL{inner: vl}
	p := newInventoryTestProxy(t, f, 4)
	p.metadataCacheFreshness = time.Since(now) + 24*time.Hour
	p.inventoryListingOK.Store(cache.Now().UnixNano())
	f.failing.Store(true)
	params := func(end time.Time) url.Values {
		return url.Values{"query": {"*"}, "start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	}
	ctx := context.WithValue(context.Background(), origRequestKey, httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels", nil))
	if _, err := p.fetchVLListing(ctx, "/select/logsql/stream_field_names", params(now)); err == nil {
		t.Fatal("the listing answered during the outage")
	}
	if p.inventoryReadsHealthy() {
		t.Fatal("a failed read left the replica healthy")
	}
	for i := 1; i <= 3; i++ {
		f.calls.Store(0)
		// Another window each time: nothing of it is cached or shared.
		if _, err := p.fetchVLListing(ctx, "/select/logsql/stream_field_names", params(now.Add(-time.Duration(i)*2*time.Hour))); err == nil {
			t.Fatal("the listing answered during the outage")
		}
		if n := f.calls.Load(); n > 4 {
			t.Fatalf("listing %d during the outage made %d VictoriaLogs calls, want at most 4", i+1, n)
		}
	}
}
