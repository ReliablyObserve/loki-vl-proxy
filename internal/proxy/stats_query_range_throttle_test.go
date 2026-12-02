package proxy

import (
	"net/http"
	"sort"
	"sync"
	"testing"
	"time"
)

// The built-in -stats-query-range-concurrency is six: a Logs Drilldown Fields
// tab of up to six fields answers every chart at once, as Loki does. Zero and
// a negative value take it; an explicit value (4 restores the earlier default)
// is kept.
//
// conformance: limits/drilldown-breakdown-exact
func TestStatsQueryRangeSlots_DefaultIsSix(t *testing.T) {
	if defaultStatsQueryRangeConcurrency != 6 {
		t.Fatalf("built-in default %d, want 6", defaultStatsQueryRangeConcurrency)
	}
	for _, c := range []struct{ in, want int }{{0, 6}, {-1, 6}, {4, 4}, {16, 16}} {
		if got := cap(makeStatsQueryRangeSem(c.in)); got != c.want {
			t.Errorf("slots for %d: %d, want %d", c.in, got, c.want)
		}
	}
}

// With the default slots, six Drilldown breakdown charts started together are
// all answered before the inter-query pause; a seventh waits for a slot, which
// is free again only after the pause.
//
// conformance: limits/drilldown-breakdown-exact
func TestDrilldownBreakdown_SixChartsAtOnceBySlotsSeventhWaits(t *testing.T) {
	base := time.Unix(1700000400, 0).UTC()
	lines := drilldownBreakdownFixture(base)
	start := base.Add(2 * time.Minute)
	const pause = 1500 * time.Millisecond
	stack := newDrilldownBreakdownStack(t, Config{StatsQueryRangeInterQueryDelayMs: int(pause / time.Millisecond)}, lines)
	shape := drilldownBreakdownShapes[0]
	var wg sync.WaitGroup
	took := make([]time.Duration, 7)
	began := time.Now()
	for i := range took {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// A window of its own per chart: no two share a cache entry or a flight.
			end := start.Add(time.Duration(10+i) * time.Minute)
			if code, body, _ := stack.run(tumblingRangeParams(shape.query, start, end, 5*time.Minute), "tenant-a", true); code != http.StatusOK {
				t.Errorf("chart %d: %d %s", i, code, body)
			}
			took[i] = time.Since(began)
		}()
	}
	wg.Wait()
	sort.Slice(took, func(a, b int) bool { return took[a] < took[b] })
	if took[5] >= time.Second || took[6] < pause-100*time.Millisecond {
		t.Fatalf("answers after %v: want six before the %s pause and the seventh after it", took, pause)
	}
}
