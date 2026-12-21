package proxy

import (
	"context"
	"errors"
	"math/rand"
	"strconv"
	"testing"
	"time"
)

// stepOrderRow is an entry of the step order's test: its time, its series, whether it fails.
type stepOrderRow struct {
	ts     int64
	series string
	fails  bool
}

// stepOrderWant is Loki's evaluation of rows step by step (the steps of grid, each reading (t-window, t]): the first
// step that reads a failing entry fails with it before its series count; the first step whose series read so far pass
// limit fails with the series limit. It returns "fail <step> <series of that step>", "limit" or "ok".
func stepOrderWant(rows []stepOrderRow, grid *orderedJSONSampleGrid, limit int) (string, map[string]bool) {
	seen := map[string]bool{}
	for t := grid.start; t <= grid.end; t += grid.step {
		failing := map[string]bool{}
		var series []string
		for _, r := range rows {
			if r.ts <= t-grid.window || r.ts > t {
				continue
			}
			if r.fails {
				failing[r.series] = true
				continue
			}
			series = append(series, r.series)
		}
		if len(failing) > 0 {
			return "fail " + strconv.FormatInt(t, 10), failing
		}
		for _, s := range series {
			seen[s] = true
		}
		if limit > 0 && len(seen) > limit {
			return "limit", nil
		}
	}
	return "ok", nil
}

// TestOrderedJSONStepOrderMatchesStepEvaluation holds the step order to Loki's step-by-step evaluation over random
// rows handed in random orders and split into parts at random (the rows' arrival order and the parts a read is split
// into never change the answer): the error kind, the failing step, and a series of that step named.
//
// conformance: semantics/logfmt-flags-bare-metric-past-line-bound
func TestOrderedJSONStepOrderMatchesStepEvaluation(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	ctx := context.Background()
	for run := range 3000 {
		step := int64(1+rng.Intn(5)) * 10
		window := int64(1+rng.Intn(8)) * 10
		grid := &orderedJSONSampleGrid{start: 1000, end: 1000 + int64(rng.Intn(12))*step, step: step, window: window}
		limit := rng.Intn(8)
		var rows []stepOrderRow
		for range rng.Intn(60) {
			ts := grid.start - window + 1 + rng.Int63n(grid.end-grid.start+window)
			if !orderedJSONSampleVisible(ts, grid.start, grid.end, grid.step, grid.window) {
				continue
			}
			rows = append(rows, stepOrderRow{ts: ts, series: "s" + strconv.Itoa(rng.Intn(12)), fails: rng.Intn(25) == 0})
		}
		want, failing := stepOrderWant(rows, grid, limit)
		for perm := range 4 {
			rng.Shuffle(len(rows), func(i, j int) { rows[i], rows[j] = rows[j], rows[i] })
			whole := newOrderedJSONStepOrder(grid, limit)
			parts := []*orderedJSONStepOrder{whole}
			if perm > 0 {
				parts = []*orderedJSONStepOrder{whole.fresh(), whole.fresh(), whole.fresh()}
			}
			for i, r := range rows {
				o := parts[i%len(parts)]
				if o.skip(r.ts) {
					continue
				}
				if r.fails {
					o.failure(r.ts, lokiPipelineError(map[string]string{"__error__": "E", "s": r.series}))
					continue
				}
				o.add(r.series, r.ts)
			}
			if perm > 0 {
				for _, part := range parts {
					whole.merge(part)
				}
			}
			err := whole.decide(ctx)
			var pipeline *orderedJSONPipelineError
			got := "ok"
			switch {
			case errors.As(err, &pipeline):
				got = "fail " + strconv.FormatInt(whole.failAt, 10)
				if !failing[pipeline.series["s"]] {
					t.Fatalf("run %d: the error names %v, not a series of the failing step (%v)", run, pipeline.series, failing)
				}
			case err != nil:
				got = "limit"
			}
			if got != want {
				t.Fatalf("run %d perm %d (limit %d, grid %+v): %s, want %s (rows %v)", run, perm, limit, *grid, got, want, rows)
			}
		}
	}
}

// TestOrderedJSONStepOrderKeepsTheLimitBounded holds the order's memory to the limit past it: a series a line, many
// times the limit.
func TestOrderedJSONStepOrderKeepsTheLimitBounded(t *testing.T) {
	grid := newOrderedJSONSampleGrid(time.Unix(0, 1000), time.Unix(0, 100000), 10, 10)
	o := newOrderedJSONStepOrder(grid, 50)
	for i := int64(100000); i > 1000; i-- {
		o.add(strconv.FormatInt(i, 10), i)
	}
	if !o.over || len(o.earliest.entries) != 51 || len(o.earliest.at) != 51 || o.first != nil {
		t.Fatalf("over %v, kept %d (%d indexed), first %v", o.over, len(o.earliest.entries), len(o.earliest.at), o.first != nil)
	}
	// The 51st series by first step is the line at 1051 (first read at 1060).
	if got := o.earliest.entries[0].at; got != 1060 {
		t.Fatalf("the latest of the 51 earliest first steps is %d, want 1060", got)
	}
}
