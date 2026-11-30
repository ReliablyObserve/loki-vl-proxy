package proxy

import (
	"strings"
	"testing"
	"time"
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
