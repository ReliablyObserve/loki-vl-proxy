package proxy

import (
	"context"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The first-slice probe of a numeric label filter's conversion errors. Loki stops a metric query at the first line
// it fails to convert; the proxy's counting read reads the whole window before it knows. Beside that read, the probe
// reads the marked rows of the newest slice of the window (numericSliceSpan, at most 3 rows) and replays Loki's
// pipeline on their stored rows. When a replay fails as Loki fails, the request answers Loki's 400 at the probe's
// cost and the counting read is cancelled. Otherwise the probe changes nothing: the counting read decides as
// without it, so a bad line outside the slice is still found and the answer never differs from Loki's.
//
// Only a confirmed replay error is used: a probe that finds no marked row, fails to read, or reads rows Loki
// converts is ignored. The decision waits for the probe, so a request makes the same reads on every run.

const (
	// numericSliceError: the first-slice probe found a line Loki fails to convert; the request answers Loki's 400.
	numericSliceError = "slice_error"
	// numericSliceClean: the first-slice probe found none; the counting read decides.
	numericSliceClean = "slice_clean"
)

// Bounds of the newest slice the probe reads: a sixteenth of the window the query reads, between one and five
// minutes (the whole window when it is shorter), so the probe's VictoriaLogs work on clean data stays a small share
// of the counting read's.
const (
	numericSliceMin = time.Minute
	numericSliceMax = 5 * time.Minute
)

// numericSliceSpan is the probe's slice of a window that spans span.
func numericSliceSpan(span time.Duration) time.Duration {
	s := span / 16
	if s < numericSliceMin {
		s = numericSliceMin
	}
	if s > numericSliceMax {
		s = numericSliceMax
	}
	return s
}

// startNumericFirstSlice starts the first-slice probe of a metric request whose only probe is a numeric filter's,
// beside the request's own reads; ctx is the request's context (check.cancel cancels it).
func (p *Proxy) startNumericFirstSlice(ctx context.Context, check *unwrapCheck, logql string) {
	if check == nil || check.writer == nil || len(check.probes) != 1 || !check.probes[0].numeric {
		return
	}
	probe := check.probes[0]
	text, err := p.translateQueryWithContext(ctx, logql)
	if err != nil {
		return
	}
	clean, _ := translator.SplitPost(text)
	_, base, ok := numericFilterCountingQuery(clean)
	if !ok {
		return // no marked read: nothing for the probe to find
	}
	from, to, last := check.windows(probe)
	span := numericSliceSpan(to.Sub(from))
	if to.Sub(from) <= span {
		return // the slice would be the whole window: the counting read answers as soon
	}
	from = to.Add(-span)
	sctx, cancel := context.WithCancel(ctx)
	fw := &unwrapFirstWindow{done: make(chan struct{})}
	check.mu.Lock()
	check.slice, check.sliceCancel = fw, cancel
	check.mu.Unlock()
	go func() {
		defer cancel()
		started := time.Now()
		fw.err = check.sliceProbe(sctx, p, probe, base, from, to, last)
		if fw.err != nil {
			p.observeInternalOperation(ctx, numericCheckOperation, numericSliceError, time.Since(started))
		} else if sctx.Err() == nil {
			p.observeInternalOperation(ctx, numericCheckOperation, numericSliceClean, time.Since(started))
		}
		close(fw.done)
		if fw.err == nil {
			return
		}
		l := check.writer
		l.mu.Lock()
		open := !l.passed && l.err == nil && l.backendErr == nil
		l.mu.Unlock()
		if open && check.cancel != nil {
			// Loki stops at this line: the counting read is not needed any more.
			check.cancel()
		}
	}()
}

// sliceProbe reads at most 3 marked rows of base between from and to, keeps the lines Loki's evaluation reads, and
// returns Loki's error for the first whose stored row Loki fails on; nil otherwise.
func (c *unwrapCheck) sliceProbe(ctx context.Context, p *Proxy, probe unwrapErrorProbe, base string, from, to, last time.Time) *orderedJSONPipelineError {
	query := base + " " + numericErrorLookupPipe
	if !c.instant && c.step > probe.window {
		query = withWindowPhaseFilter(ctx, query, c.start.Add(-probe.offset), c.step, probe.window)
	}
	rows, err := p.unwrapLookupRows(ctx, query+" "+logsql.PipeLimit{N: 3}.String(), from, to)
	if err != nil {
		return nil
	}
	var visible []map[string]string
	for _, row := range rows {
		ts, err := time.Parse(time.RFC3339Nano, row["_time"])
		if err == nil && c.visible(ts.UnixNano(), probe, last) {
			visible = append(visible, row)
		}
	}
	if len(visible) == 0 {
		return nil
	}
	stored, err := p.unwrapStoredRows(ctx, visible)
	if err != nil {
		return nil
	}
	for _, row := range stored {
		if row == nil {
			continue
		}
		if failure, _ := p.unwrapRowReplay(ctx, probe, row); failure != nil {
			return failure
		}
	}
	return nil
}

// sliceError waits for the first-slice probe and returns its error, nil when there is no probe or it found none.
// The probe reads a small slice beside the counting read, so the wait is the longer of the two; it makes the reads
// of a request the same on every run.
func (c *unwrapCheck) sliceError() *orderedJSONPipelineError {
	c.mu.Lock()
	fw := c.slice
	c.mu.Unlock()
	if fw == nil {
		return nil
	}
	<-fw.done
	return fw.err
}

// stopSlice cancels a first-slice probe that is still running: the answer was decided without it.
func (c *unwrapCheck) stopSlice() {
	if c == nil {
		return
	}
	c.mu.Lock()
	cancel := c.sliceCancel
	c.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}
