package proxy

import (
	"container/heap"
	"context"
	"math"
)

// orderedJSONStepOrder decides how a raw-row evaluation on a grid fails as Loki's range evaluation does, whatever
// order VictoriaLogs hands the rows in: the steps are evaluated from the first, and at each one a series that carries
// an error fails the query with the pipeline error before the step's series count against the series limit. So the
// earliest step that reads a failing entry (k) and the earliest step at which the series read so far pass the limit
// (j) decide: the pipeline error when k <= j, the series limit when j < k, the answer when neither is reached. The
// error names a series of step k (Loki names any of them; this names the least by its labels).
//
// Memory stays bounded by the limit: while the reader's series are at most the limit, each one's first step is kept
// beside it; once they pass it the reader drops its samples (the answer is one of the two errors) and only the limit+1
// series with the earliest first steps are kept, whose latest first step is j.
type orderedJSONStepOrder struct {
	start, end, step, window int64
	limit                    int
	failAt                   int64
	fail                     *orderedJSONPipelineError
	failKey                  string
	first                    map[string]int64
	over                     bool
	earliest                 stepOrderHeap
}

// newOrderedJSONStepOrder is the order of a grid's evaluation under limit (0 or less: none).
func newOrderedJSONStepOrder(grid *orderedJSONSampleGrid, limit int) *orderedJSONStepOrder {
	if grid == nil {
		return nil
	}
	return &orderedJSONStepOrder{start: grid.start, end: grid.end, step: grid.step, window: grid.window, limit: limit,
		failAt: math.MaxInt64, first: make(map[string]int64)}
}

// fresh is an empty order on the same grid and limit, for a part of the window read apart.
func (o *orderedJSONStepOrder) fresh() *orderedJSONStepOrder {
	if o == nil {
		return nil
	}
	return &orderedJSONStepOrder{start: o.start, end: o.end, step: o.step, window: o.window, limit: o.limit,
		failAt: math.MaxInt64, first: make(map[string]int64)}
}

// firstStep is the first evaluation that reads an entry at ts (the caller keeps only entries some evaluation reads).
func (o *orderedJSONStepOrder) firstStep(ts int64) int64 {
	at, ok := gridCeil(ts, o.start, o.step)
	if !ok {
		return math.MaxInt64
	}
	return at
}

// skip reports an entry at ts read first after the earliest failing step: it changes neither the error nor the
// series counted before that step.
func (o *orderedJSONStepOrder) skip(ts int64) bool {
	return o.fail != nil && o.firstStep(ts) > o.failAt
}

// failure notes a failing entry at ts.
func (o *orderedJSONStepOrder) failure(ts int64, err *orderedJSONPipelineError) {
	o.failureAt(o.firstStep(ts), err)
}

func (o *orderedJSONStepOrder) failureAt(at int64, err *orderedJSONPipelineError) {
	key := err.message
	if err.series != nil {
		key = canonicalLabelsKey(err.series)
	}
	if o.fail == nil || at < o.failAt || at == o.failAt && key < o.failKey {
		o.fail, o.failAt, o.failKey = err, at, key
	}
}

// add notes an entry at ts of the series key and reports whether its sample is kept (false once the series passed the
// limit: the reader drops every sample then).
func (o *orderedJSONStepOrder) add(key string, ts int64) bool {
	return o.addAt(key, o.firstStep(ts))
}

func (o *orderedJSONStepOrder) addAt(key string, at int64) bool {
	if o.over {
		o.earliest.offer(key, at, o.limit+1)
		return false
	}
	if cur, ok := o.first[key]; ok {
		if at < cur {
			o.first[key] = at
		}
		return true
	}
	o.first[key] = at
	if o.limit <= 0 || len(o.first) <= o.limit {
		return true
	}
	o.over = true
	o.earliest = stepOrderHeap{at: map[string]int{}}
	for k, a := range o.first {
		o.earliest.offer(k, a, o.limit+1)
	}
	o.first = nil
	return false
}

// merge adds a part's failures and series (its samples are the reader's to merge, while the order is not over).
func (o *orderedJSONStepOrder) merge(part *orderedJSONStepOrder) {
	if part.fail != nil {
		o.failureAt(part.failAt, part.fail)
	}
	if part.over {
		for _, e := range part.earliest.entries {
			o.addAt(e.key, e.at)
		}
		return
	}
	for k, a := range part.first {
		o.addAt(k, a)
	}
}

// decide is the evaluation's error, nil when it answers.
func (o *orderedJSONStepOrder) decide(ctx context.Context) error {
	if o == nil {
		return nil
	}
	crossed := int64(math.MaxInt64)
	if o.over && len(o.earliest.entries) > o.limit {
		crossed = o.earliest.entries[0].at
	}
	switch {
	case o.fail != nil && o.failAt <= crossed:
		return o.fail.failingAt(o.failAt)
	case o.over:
		return newSeriesLimitError(ctx, o.limit)
	}
	return nil
}

// stepOrderHeap holds the series of the earliest first steps, the latest of them on top.
type stepOrderHeap struct {
	entries []stepOrderEntry
	at      map[string]int
}

type stepOrderEntry struct {
	key string
	at  int64
}

func (h stepOrderHeap) Len() int           { return len(h.entries) }
func (h stepOrderHeap) Less(i, j int) bool { return h.entries[i].at > h.entries[j].at }
func (h stepOrderHeap) Swap(i, j int) {
	h.entries[i], h.entries[j] = h.entries[j], h.entries[i]
	h.at[h.entries[i].key], h.at[h.entries[j].key] = i, j
}
func (h *stepOrderHeap) Push(x any) {
	e := x.(stepOrderEntry)
	h.at[e.key] = len(h.entries)
	h.entries = append(h.entries, e)
}
func (h *stepOrderHeap) Pop() any {
	last := h.entries[len(h.entries)-1]
	h.entries = h.entries[:len(h.entries)-1]
	delete(h.at, last.key)
	return last
}

// offer keeps the series key at its first step at among the size of the earliest first steps. A series dropped for
// later ones comes back with an earlier step if it has one: the steps kept are the earliest of every series.
func (h *stepOrderHeap) offer(key string, at int64, size int) {
	if i, ok := h.at[key]; ok {
		if at < h.entries[i].at {
			h.entries[i].at = at
			heap.Fix(h, i)
		}
		return
	}
	if len(h.entries) < size {
		heap.Push(h, stepOrderEntry{key, at})
		return
	}
	if at < h.entries[0].at {
		heap.Pop(h)
		heap.Push(h, stepOrderEntry{key, at})
	}
}
