package proxy

import (
	"context"
	"sync"
)

// Time chunks: one request's read of a window in parts, with memory bounded by construction.
//
// A read that passes its per-read bound (a decoded-body limit, a byte or row budget) is no answer, while Loki answers
// the same window: its frontend splits the range and each split fits. timeChunks reads the window in spans instead.
// Each span is read on its own, and its result is handed to add in span order as soon as the spans before it were
// added, then dropped. A span whose read passes its bound is split (split) and its parts are read the same way in its
// turn; a span that cannot be split keeps its read's error. The first error add returns ends the read: the reads still
// running are cancelled, and run waits for them, so none writes into the request afterwards.
//
// Bounds: at most readers span reads run at once, over the whole request (the parts of a split span included), and
// each level of splitting holds at most readers results that add has not taken yet. So the request holds the results
// of readers spans per level of splitting and what add keeps.
//
// Spans are inclusive ranges of int64 units the caller chooses (nanoseconds for raw rows, step indices for stats
// buckets). The caller decides what a span reads, when a read is too large, how a span splits and how results merge;
// the helper owns only the order, the bounds and the cancellation.

// timeSpan is the inclusive span [first, last] of a window.
type timeSpan struct{ first, last int64 }

// timeChunks reads spans of a window (see above).
type timeChunks[T any] struct {
	// readers is how many span reads run at once (at least one).
	readers int
	// read reads one span. over reports a read past its per-read bound: the span is split and read again.
	read func(ctx context.Context, s timeSpan) (v T, over bool, err error)
	// split returns the parts of an over span, in order, covering it exactly, given the span's over read (what it read
	// before it passed its bound sizes the parts); fewer than two keep the read's error.
	split func(ctx context.Context, s timeSpan, over T) []timeSpan
	// add merges a span's result, in span order; an error ends the read.
	add func(s timeSpan, v T) error
}

// timeChunkResult is one span's read.
type timeChunkResult[T any] struct {
	v    T
	over bool
	err  error
	// held: the result holds one of its level's places, given back when add takes it.
	held bool
}

// run reads spans in order (see the type's comment) and returns the first error of a read that could not be split
// or of add, or ctx's error.
func (c timeChunks[T]) run(ctx context.Context, spans []timeSpan) error {
	return c.runLevel(ctx, spans, make(chan struct{}, max(1, c.readers)))
}

// runLevel reads one level of spans: reading holds a slot of reading (shared by every level) while a read runs, and
// a result waits for add in one of this level's readers places.
func (c timeChunks[T]) runLevel(ctx context.Context, spans []timeSpan, reading chan struct{}) error {
	if len(spans) == 0 {
		return ctx.Err()
	}
	ctx, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	defer running.Wait()
	defer cancel()
	held := make(chan struct{}, cap(reading))
	done := make([]chan timeChunkResult[T], len(spans))
	for i := range done {
		done[i] = make(chan timeChunkResult[T], 1)
	}
	running.Go(func() {
		for i, s := range spans {
			select {
			case held <- struct{}{}:
			case <-ctx.Done():
				done[i] <- timeChunkResult[T]{err: ctx.Err()}
				continue
			}
			select {
			case reading <- struct{}{}:
			case <-ctx.Done():
				<-held
				done[i] <- timeChunkResult[T]{err: ctx.Err()}
				continue
			}
			running.Go(func() {
				v, over, err := c.read(ctx, s)
				<-reading
				done[i] <- timeChunkResult[T]{v: v, over: over, err: err, held: true}
			})
		}
	})
	for i, s := range spans {
		res := <-done[i]
		if res.held {
			<-held // the result is taken: the next span may be read
		}
		if res.over && ctx.Err() == nil {
			if parts := c.split(ctx, s, res.v); len(parts) > 1 {
				if err := c.runLevel(ctx, parts, reading); err != nil {
					return err
				}
				continue
			}
		}
		if res.err != nil {
			return res.err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := c.add(s, res.v); err != nil {
			return err
		}
	}
	return nil
}

// splitTimeSpan splits s into n parts of equal length (the last may be shorter), each at least one unit; nil when s
// is a single unit or n < 2.
func splitTimeSpan(s timeSpan, n int64) []timeSpan {
	if n < 2 || s.last <= s.first {
		return nil
	}
	// The units after the first: at most 2^64-1, so the part size never overflows.
	rest := uint64(s.last) - uint64(s.first)
	size := rest/uint64(n) + 1
	parts := make([]timeSpan, 0, n)
	for first := s.first; ; {
		if uint64(s.last)-uint64(first) < size {
			return append(parts, timeSpan{first: first, last: s.last})
		}
		last := int64(uint64(first) + size - 1)
		parts = append(parts, timeSpan{first: first, last: last})
		first = last + 1
	}
}
