package proxy

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The first-slice probe of a numeric label filter's conversion errors. Loki stops a metric query at the first line
// it fails to convert; the proxy's counting read reads the whole window before it knows. Beside that read, the probe
// reads the marked rows of the newest slice of the window (numericSliceSpan, at most 3 rows) and replays Loki's
// pipeline on their stored rows. Loki's error names a series of its first failing step, chosen at random
// (quality/pipeline-error-series-chosen-at-random), and a row of the newest slice usually has no sample there: when
// the replay fails, the probe names the earliest failing row instead (firstStepFailure), a row of the first step's
// window when there is one, else the earliest up to the row found. Those reads run only on that error. When a replay fails as Loki fails, the request answers Loki's 400 at the probe's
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
	// numericSliceSkipped: the same probe found none in the last minute, or runs for another request now; the
	// counting read decides without it.
	numericSliceSkipped = "slice_skipped"
)

// The probe's bounds, each a flag in the limits registry (internal/config/limits.go). By default the newest
// sixty-fourth of the window, between 15 seconds and one minute, for windows of at least four minutes, so the probe's
// VictoriaLogs work on clean data stays a small share of the counting read's (a sixteenth, one to five minutes, cost
// clean reads 5-10% more on the stack); a clean probe is not sent again for a minute, and 4096 are remembered.
const (
	DefaultNumericFilterProbeSlices      = 64
	DefaultNumericFilterProbeMinSlice    = 15 * time.Second
	DefaultNumericFilterProbeMaxSlice    = time.Minute
	DefaultNumericFilterProbeMinWindow   = 4 * time.Minute
	DefaultNumericFilterProbeCleanTTL    = time.Minute
	DefaultNumericFilterProbeMemoEntries = 4096
)

// numericProbeBounds are a proxy's probe bounds.
type numericProbeBounds struct {
	slices                        int
	minSlice, maxSlice, minWindow time.Duration
	cleanTTL                      time.Duration
	memoEntries                   int
}

// numericProbeBoundsOf reads the probe's bounds from cfg, each 0 or less as its default.
func numericProbeBoundsOf(cfg Config) numericProbeBounds {
	or := func(v, d int) int {
		if v > 0 {
			return v
		}
		return d
	}
	orDur := func(v, d time.Duration) time.Duration {
		if v > 0 {
			return v
		}
		return d
	}
	b := numericProbeBounds{
		slices:      or(cfg.NumericFilterProbeSlices, DefaultNumericFilterProbeSlices),
		minSlice:    orDur(cfg.NumericFilterProbeMinSlice, DefaultNumericFilterProbeMinSlice),
		maxSlice:    orDur(cfg.NumericFilterProbeMaxSlice, DefaultNumericFilterProbeMaxSlice),
		minWindow:   orDur(cfg.NumericFilterProbeMinWindow, DefaultNumericFilterProbeMinWindow),
		cleanTTL:    orDur(cfg.NumericFilterProbeCleanTTL, DefaultNumericFilterProbeCleanTTL),
		memoEntries: or(cfg.NumericFilterProbeMemoEntries, DefaultNumericFilterProbeMemoEntries),
	}
	if b.maxSlice < b.minSlice {
		b.maxSlice = b.minSlice
	}
	return b
}

// numericSliceMemo remembers the probes that found no line Loki fails to convert, and the probes running now. A
// probe only answers earlier what the counting read answers too, so not sending it never changes an answer: a
// remembered clean probe, or the same probe running for another request, skips it.
type numericSliceMemo struct {
	mu      sync.Mutex
	clean   map[string]time.Time // key: when the clean verdict expires
	running map[string]struct{}
}

// begin reports whether the probe of key is to be sent, and marks it running when it is.
func (m *numericSliceMemo) begin(key string, now time.Time) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	if until, ok := m.clean[key]; ok && now.Before(until) {
		return false
	}
	if _, ok := m.running[key]; ok {
		return false
	}
	if m.running == nil {
		m.running = map[string]struct{}{}
	}
	m.running[key] = struct{}{}
	return true
}

// end ends the probe of key, remembering it clean until now+ttl when it found nothing; the memo holds at most entries
// clean probes.
func (m *numericSliceMemo) end(key string, clean bool, now time.Time, ttl time.Duration, entries int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.running, key)
	if !clean {
		delete(m.clean, key)
		return
	}
	if m.clean == nil {
		m.clean = map[string]time.Time{}
	}
	if len(m.clean) >= entries {
		for k, until := range m.clean {
			if !now.Before(until) {
				delete(m.clean, k)
			}
		}
		for k := range m.clean {
			if len(m.clean) < entries {
				break
			}
			delete(m.clean, k)
		}
	}
	m.clean[key] = now.Add(ttl)
}

// numericSliceSpan is the probe's slice of a window that spans span.
func (b numericProbeBounds) numericSliceSpan(span time.Duration) time.Duration {
	s := span / time.Duration(b.slices)
	if s < b.minSlice {
		s = b.minSlice
	}
	if s > b.maxSlice {
		s = b.maxSlice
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
	if to.Sub(from) < p.numericProbe.minWindow {
		return // the slice would be a large share of a short window: the counting read answers about as soon
	}
	span := p.numericProbe.numericSliceSpan(to.Sub(from))
	sliceFrom := to.Add(-span)
	key := p.contextScopeFingerprint(ctx) + "\x00" + check.sliceQuery(ctx, probe, base)
	if !p.numericSlices.begin(key, time.Now()) {
		p.observeInternalOperation(ctx, numericCheckOperation, numericSliceSkipped, 0)
		return
	}
	sctx, cancel := context.WithCancel(ctx)
	fw := &unwrapFirstWindow{done: make(chan struct{})}
	check.mu.Lock()
	check.slice, check.sliceCancel = fw, cancel
	check.mu.Unlock()
	go func() {
		defer cancel()
		started := time.Now()
		var found bool
		var at int64
		fw.err, at, found = check.lookupFailure(sctx, p, probe, check.sliceQuery(sctx, probe, base), sliceFrom, to, last)
		if fw.err != nil {
			fw.err = check.firstStepFailure(sctx, p, probe, base, from, at, fw.err)
		}
		// Only a probe that read its slice and found no marked row is remembered clean.
		p.numericSlices.end(key, fw.err == nil && !found && sctx.Err() == nil, time.Now(), p.numericProbe.cleanTTL, p.numericProbe.memoEntries)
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

// numericEarliestRows keeps the 3 earliest rows of a lookup of marked rows.
var numericEarliestRows = logsql.PipeFirst{N: 3, By: []string{"_time"}}.String()

// firstStepFailure returns Loki's error for the earliest failing row of base's window [from, ...], given found, the
// error of a failing row the probe read in the newest slice. It reads the marked rows of the first evaluation's range
// (any 3, `limit 3`: a filter that fails at once fails there), else the 3 earliest marked rows up to found's row
// (`first 3 by (_time)`), and replays Loki's pipeline on them; found when neither names a failing row.
func (c *unwrapCheck) firstStepFailure(ctx context.Context, p *Proxy, probe unwrapErrorProbe, base string, from time.Time, at int64, found *orderedJSONPipelineError) *orderedJSONPipelineError {
	_, to, last := c.windows(probe)
	first := from.Add(probe.window - 1)
	if first.After(to) {
		first = to
	}
	if at > 0 && !time.Unix(0, at).After(first) {
		return found // the row found lies in the first evaluation's range already
	}
	if failure, _ := c.sliceProbe(ctx, p, probe, base, from, first, last); failure != nil {
		return failure
	}
	through := to
	if at > 0 && time.Unix(0, at).Before(to) {
		through = time.Unix(0, at)
	}
	if failure, _, _ := c.lookupFailure(ctx, p, probe, c.sliceQueryWith(ctx, probe, base, numericEarliestRows), from, through, last); failure != nil {
		return failure
	}
	return found
}

// sliceQuery is the text the probe reads.
func (c *unwrapCheck) sliceQuery(ctx context.Context, probe unwrapErrorProbe, base string) string {
	return c.sliceQueryWith(ctx, probe, base, logsql.PipeLimit{N: 3}.String())
}

// sliceQueryWith is the probe's text of base's marked rows, ending with the pipe that keeps 3 of them.
func (c *unwrapCheck) sliceQueryWith(ctx context.Context, probe unwrapErrorProbe, base, keep string) string {
	query := base + " " + numericErrorLookupPipe
	if !c.instant && c.step > probe.window {
		query = withWindowPhaseFilter(ctx, query, c.start.Add(-probe.offset), c.step, probe.window)
	}
	return query + " " + keep
}

// sliceProbe reads at most 3 marked rows of base between from and to, keeps the lines Loki's evaluation reads, and
// returns Loki's error for the first whose stored row Loki fails on; nil otherwise. found is false only when the
// read succeeded and held no marked row.
func (c *unwrapCheck) sliceProbe(ctx context.Context, p *Proxy, probe unwrapErrorProbe, base string, from, to, last time.Time) (failure *orderedJSONPipelineError, found bool) {
	failure, _, found = c.lookupFailure(ctx, p, probe, c.sliceQuery(ctx, probe, base), from, to, last)
	return failure, found
}

// lookupFailure reads the marked rows of query between from and to, keeps the lines Loki's evaluation reads, and
// returns Loki's error for the earliest whose stored row Loki fails on, with that row's time; nil otherwise. found is
// false only when the read succeeded and held no marked row.
func (c *unwrapCheck) lookupFailure(ctx context.Context, p *Proxy, probe unwrapErrorProbe, query string, from, to, last time.Time) (failure *orderedJSONPipelineError, at int64, found bool) {
	rows, err := p.unwrapLookupRows(ctx, query, from, to)
	if err != nil {
		return nil, 0, true
	}
	found = len(rows) > 0
	var visible []map[string]string
	var times []int64
	for _, row := range rows {
		ts, err := time.Parse(time.RFC3339Nano, row["_time"])
		if err == nil && c.visible(ts.UnixNano(), probe, last) {
			visible = append(visible, row)
			times = append(times, ts.UnixNano())
		}
	}
	if len(visible) == 0 {
		return nil, 0, found
	}
	stored, err := p.unwrapStoredRows(ctx, visible)
	if err != nil {
		return nil, 0, found
	}
	// Earliest first: Loki names a series of its first failing step.
	order := make([]int, 0, len(stored))
	for k := range stored {
		if k < len(times) {
			order = append(order, k)
		}
	}
	sort.SliceStable(order, func(a, b int) bool { return times[order[a]] < times[order[b]] })
	for _, k := range order {
		if stored[k] == nil {
			continue
		}
		if failure, _ := p.unwrapRowReplay(ctx, probe, stored[k]); failure != nil {
			return failure, times[k], found
		}
	}
	return nil, 0, found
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
