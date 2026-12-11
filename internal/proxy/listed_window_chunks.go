package proxy

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Time chunks of an extraction list's series windows (listedIdentityWindows).
//
// On a range longer than the step, VictoriaLogs answers one row per series and sub-step bucket that holds the
// series' lines, and the window evaluator holds those partials until the vector aggregation folds them. A listed
// label of high cardinality over a long range (`| logfmt amount, user_id` over a day) has more such rows than one
// read may hold: the read stops at its bound (-manual-range-metric-row-limit series before the fold, the stats body
// bound), where Loki answers.
//
// Each output step t depends only on the buckets in (t-range, t]. So the steps [start, end] are evaluated in chunks,
// as a query frontend splits a range: a chunk of the steps [a, b] reads its buckets from a-range to b (the range
// before the chunk read again), its windows are evaluated and folded into the one fold of the request
// (matrixFoldSink) as they are read, and the chunk's partials are dropped. The answer is the unchunked one: every
// step is evaluated from the same buckets (the chunk's fetch starts a whole number of steps, so of buckets, after the
// request's), and the fold visits a step's series in the same order (sorted keys of the chunk that holds the step,
// which holds every series with a line in the step's window). The fold keeps a cell per group and sample time, so the
// chunks add to it in turn.
//
// The chunk's size:
//   - known up front: no chunk reads more than heavyQueryBucketThreshold buckets (the bound past which the
//     unchunked request is read from raw rows), and a size this replica measured for the same read before;
//   - measured: a chunk whose read passes its bound is cut to a quarter (listedChunkShrink) and read again; after a
//     read, the next chunk is sized from the share of the bound that read used, at most half of it. The bounds are
//     the series before the fold (the larger of -manual-range-metric-row-limit and the tenant's max_query_series,
//     recordFoldBudget) and the stats body (64 MiB, maxStatsBucketResponseBytes, or
//     -backend-max-buffered-response-bytes where the unwrap check reads the body first). A single step whose window
//     passes one of them is the only refusal left besides Loki's own series limit: Loki's limit error naming
//     -manual-range-metric-row-limit for the series, Loki's message-size error for the body.
//
// Chunks are read one after another (one stats_query_range slot each, takeStatsQueryRangeSlot), so the request holds
// one chunk's partials and the fold's groups at a time. A request that fits one chunk reads exactly as before.
//
// An answer that is not folded, of a request with the structured-metadata series identity (a series per line with a
// per-line trace_id), is read in the same time chunks once its read over the whole range passed the stats body bound,
// and its buckets are merged per series (seriesChunkMerge): every bucket comes from the one chunk whose read starts at
// or before it and whose next chunk's read starts after it, a bucket whose whole span lies inside that read, so the
// merged buckets are the whole range's read. The merged series are held to the tenant's series limit (Loki's
// max_query_series on the answer) as they are read, and the answer is then built from them as from the whole read,
// streamed past the buffered bound (answer_stream.go).

// statsReadMeterKey carries a statsReadMeter in a context.
type statsReadMeterKey struct{}

// statsReadMeter records the stats_query_range reads of a chunk: whether one passed its bound (overBytes: the body
// bound, else the series before the fold), and what they held. chunks is set by a caller that reads the steps again
// in smaller time chunks when a read passes the body bound, so the read may stop there (levelWitnessResponse).
type statsReadMeter struct {
	over, overBytes bool
	// overSeries: the read passed the tenant's series limit (a chunk merged per series answers Loki's series limit
	// error then, as its merged answer would).
	overSeries bool
	chunks     bool
	bytes      int
	series     int
	// rowsLoad is a folded read's rows over -structured-metadata-series-max-read-rows (metadata_series.go): the chunk
	// is sized by it, as by its series and bytes.
	rowsLoad float64
}

// noteStatsReadRows records a folded read's rows against their bound.
func noteStatsReadRows(ctx context.Context, rows, limit int64) {
	if m, _ := ctx.Value(statsReadMeterKey{}).(*statsReadMeter); m != nil && limit > 0 {
		m.rowsLoad = max(m.rowsLoad, float64(rows)/float64(limit))
	}
}

// statsReadChunks reports a read whose caller reads its steps again in time chunks when it passes the body bound.
func statsReadChunks(ctx context.Context) bool {
	m, _ := ctx.Value(statsReadMeterKey{}).(*statsReadMeter)
	return m != nil && m.chunks
}

func withStatsReadMeter(ctx context.Context) (context.Context, *statsReadMeter) {
	m := &statsReadMeter{}
	return context.WithValue(ctx, statsReadMeterKey{}, m), m
}

// noteStatsReadOverflow records a read that stopped at its bound: more series than the read may hold, or a body over
// the stats body bound.
func noteStatsReadOverflow(ctx context.Context, err error) {
	if m, _ := ctx.Value(statsReadMeterKey{}).(*statsReadMeter); m != nil {
		switch {
		case errors.Is(err, errBodyTooLarge):
			m.over, m.overBytes = true, true
		case isSeriesLimitError(err):
			m.over, m.overSeries = true, true
		case isMetadataReadRowsError(err):
			m.over = true
		}
	}
}

// noteStatsRead records a read's body and series, and an overflow of its series cap.
func noteStatsRead(ctx context.Context, bytes, series int, err error) {
	if m, _ := ctx.Value(statsReadMeterKey{}).(*statsReadMeter); m != nil {
		m.bytes += bytes
		m.series += series
		noteStatsReadOverflow(ctx, err)
	}
}

// statsBucketRoute reads the stats buckets of a window metric over [from, to]: ok false when the route does not
// apply or VictoriaLogs failed, a non-nil error when it is the request's answer.
type statsBucketRoute func(ctx context.Context, from, to time.Time) (map[string]manualSeriesSamples, bool, error)

// statsBucketRoutes are the bucket reads of spec in the order the window evaluator tries them.
func (p *Proxy) statsBucketRoutes(spec statsCompatSpec, statsAggFunc string, bucket time.Duration, streamBuckets bool) []statsBucketRoute {
	return []statsBucketRoute{
		func(ctx context.Context, from, to time.Time) (map[string]manualSeriesSamples, bool, error) {
			return p.collectStatsFastPathHits(ctx, spec, statsAggFunc, from, to, bucket, streamBuckets, false)
		},
		func(ctx context.Context, from, to time.Time) (map[string]manualSeriesSamples, bool, error) {
			return p.collectParserStageStatsFastPathHits(ctx, spec, statsAggFunc, from, to, bucket)
		},
		func(ctx context.Context, from, to time.Time) (map[string]manualSeriesSamples, bool, error) {
			return p.collectStatsFastPathHits(ctx, spec, statsAggFunc, from, to, bucket, streamBuckets, true)
		},
	}
}

// listedChunkSizeTTL is how long a replica keeps the chunk size a read needed.
const listedChunkSizeTTL = 10 * time.Minute

// listedChunkShrink divides a chunk whose read passed its bound: a read past the bound was computed by VictoriaLogs
// in full and is thrown away, so a quarter (two reads thrown away where halving threw away three, measured over a
// tenfold overflow) rather than a half; the next chunks grow again from what the smaller one held.
const listedChunkShrink = 4

// listedChunkLoad is the share of a read's bound a chunk is sized to use.
const listedChunkLoad = 0.5

// listedRowsLoad is the share of -structured-metadata-series-max-read-rows a folded read's chunk is sized to: its rows
// are counted before it is sent (a read over the bound is never sent), so it can fill most of the bound.
const listedRowsLoad = 0.9

// listedRowsShrinkMargin is the share of listedRowsLoad a folded chunk refused over its row bound is cut to.
const listedRowsShrinkMargin = 0.8

// listedWindowChunksOff reads the windows in one read, as before the chunks (tests measure the two).
var listedWindowChunksOff bool

// listedWindowChunksObserve, when set, sees each chunk a request read (tests).
var listedWindowChunksObserve func(first, last int64, m statsReadMeter)

// listedChunkReads is what the window evaluator decided about a request before the chunks: bucketsOK, a bucket grid
// exists; counter, a rate_counter proof reads the rows; quantile, the quantile's counts are read; rawRows, the level is
// read from raw rows (set here when the bucket reads were sent over the whole request and did not answer, so the
// evaluator goes on to the raw rows without sending them again); overflowed, the read of the whole range passed the
// stats body bound (now, or on this replica within listedChunkSizeTTL: windowReadOverflowed).
type listedChunkReads struct {
	bucketsOK, counter, quantile bool
	rawRows                      *bool
	overflowed                   bool
}

// chunkable reports a request whose windows can be read in time chunks once its read over the whole range passed the
// stats body bound: the request folds them (a matrix fold) and reads them from stats buckets.
func (reads listedChunkReads) chunkable(r *http.Request, statsAggFunc string) bool {
	return matrixFoldFrom(r.Context()) != nil && !listedWindowChunksOff && reads.bucketsOK && statsAggFunc != "" && !*reads.rawRows &&
		!reads.counter && !reads.quantile
}

// mergeable reports a request whose windows are not folded but whose buckets can be read in time chunks and merged
// per series once its read over the whole range passed the stats body bound: it carries the structured-metadata
// series identity and reads them from stats buckets.
func (reads listedChunkReads) mergeable(r *http.Request, statsAggFunc string) bool {
	return matrixFoldFrom(r.Context()) == nil && metadataSeriesOf(r.Context()) != nil && !listedWindowChunksOff && reads.bucketsOK &&
		statsAggFunc != "" && !*reads.rawRows && !reads.counter && !reads.quantile
}

// rereadsInChunks reports a request whose read over the whole range rereadOverflowedInChunks reads again in time
// chunks when it passes the stats body bound.
func (reads listedChunkReads) rereadsInChunks(r *http.Request, statsAggFunc string) bool {
	return !reads.overflowed && (reads.chunkable(r, statsAggFunc) || reads.mergeable(r, statsAggFunc))
}

// rereadOverflowedInChunks follows a whole-range read of a window metric's buckets that passed the stats body bound:
// the replica remembers it, and the steps are read again in time chunks, each folded as it is read, where the answer
// (the folded groups) fits. It reports whether that answered the request; a read within the bound, or one already in
// chunks, is left alone.
func (p *Proxy) rereadOverflowedInChunks(w http.ResponseWriter, r *http.Request, meter *statsReadMeter, reads *listedChunkReads, spec statsCompatSpec, origSpec originalRangeMetricSpec, manualFunc, statsAggFunc string, start, end time.Time, step, bucket, shift time.Duration) bool {
	if !meter.overBytes || reads.overflowed {
		return false
	}
	reads.overflowed = true
	p.noteWindowReadOverflow(r, start, end, step, bucket)
	return p.listedWindowChunksRoute(w, r, *reads, spec, origSpec, manualFunc, statsAggFunc, start, end, step, bucket, shift)
}

// listedWindowChunksRoute answers a window metric in time chunks when the request folds it (a matrix fold), its
// windows are read from stats buckets, and its series identity is an extraction list's or its read over the whole
// range passed the stats body bound (reads.overflowed: the stream's series of a count, min, max or avg over a range
// function over many short-lived streams, which the vector aggregation folds into a few groups), and reports
// whether it did.
func (p *Proxy) listedWindowChunksRoute(w http.ResponseWriter, r *http.Request, reads listedChunkReads, spec statsCompatSpec, origSpec originalRangeMetricSpec, manualFunc, statsAggFunc string, start, end time.Time, step, bucket, shift time.Duration) bool {
	if reads.overflowed && reads.mergeable(r, statsAggFunc) {
		chunked := p.withSlidingWithoutCut(r, spec, origSpec, manualFunc, statsAggFunc, step)
		routes := p.statsBucketRoutes(spec, chunked, bucket, origSpec.Window != step)
		handled, whole := p.writeListedWindowChunks(w, r, routes, manualFunc, start, end, step, origSpec.Window, bucket, shift, nil)
		*reads.rawRows = whole
		return handled
	}
	fold := matrixFoldFrom(r.Context())
	if !reads.chunkable(r, statsAggFunc) || !reads.overflowed && !p.identityWindows(r.Context(), r.FormValue("query")) &&
		(metadataSeriesOf(r.Context()) == nil || !foldsOwnRange(r.FormValue("query"))) {
		return false
	}
	chunked := p.withSlidingWithoutCut(r, spec, origSpec, manualFunc, statsAggFunc, step)
	routes := p.statsBucketRoutes(spec, chunked, bucket, origSpec.Window != step)
	// A parser's series hash folds, in VictoriaLogs, the series that lie in one bucket (series_fold_read.go).
	r = p.withSeriesFold(r, spec, manualFunc, fold, origSpec.Window)
	handled, whole := p.writeListedWindowChunks(w, r, routes, manualFunc, start, end, step, origSpec.Window, bucket, shift, fold)
	*reads.rawRows = whole
	return handled
}

// writeListedWindowChunks answers a window metric over an extraction list's series identity in time chunks (see
// above) and reports handled; otherwise the bucket reads did not answer it (no route applies, or VictoriaLogs failed)
// and the window evaluator goes on as without chunks, past the bucket reads when whole is set (they were tried over
// the whole request already, so they are not sent again). Without a fold, the chunks' buckets are merged per series
// and the answer is built from them (seriesChunkMerge).
func (p *Proxy) writeListedWindowChunks(w http.ResponseWriter, r *http.Request, routes []statsBucketRoute, manualFunc string, start, end time.Time, step, window, bucket, shift time.Duration, fold *matrixFold) (handled, whole bool) {
	ctx := r.Context()
	n := stepCount(start.UnixNano(), end.UnixNano(), step.Nanoseconds())
	bucketSteps := listedChunkBucketSteps(step, window, bucket)
	if n <= 0 || bucketSteps < 1 || fold != nil && len(fold.levels) == 0 && fold.deviation == "" {
		return false, false
	}
	sink, merge := listedChunkSinks(fold)
	budget := p.statsReadSeriesLimit(ctx)
	maxBytes := p.limits().BufferedBackendBodyBytes
	sizeKey := listedChunkSizeKey(ctx, r.FormValue("query"), step, bucket)
	size := min64(n, bucketSteps)
	known, measured := p.listedChunkSize(ctx, sizeKey)
	if measured {
		size = min64(size, known)
	}
	// The tenant's series limit applies to the folded answer (capSeriesToLimit afterwards): a fold of one level
	// whose groups pass it fails as that would, before more chunks are read.
	limit := p.requestQueryLimits(ctx).MaxQuerySeries
	route, halved := -1, false
	for first := int64(0); first < n; {
		last := min64(n-1, first+size-1)
		from, to := start.Add(time.Duration(first)*step), start.Add(time.Duration(last)*step)
		// The window before the chunk's first step, as the unchunked read starts before the request's.
		fetchFrom := from.Add(-window)
		if shift != 0 {
			fetchFrom = from.Add(-step)
		}
		series, answered, meter, err := readListedChunk(ctx, routes, fetchFrom, to, first, last)
		switch {
		case merge != nil && meter.overSeries:
			return p.writeMergedSeriesLimit(w, ctx, err, limit), false
		case meter.over && last > first:
			// Always smaller than the chunk that passed its bound, so the chunks end.
			size, halved = max(1, min64(last-first, (last-first+1)/listedChunkShrinkFor(*meter))), true
			continue
		case meter.over:
			noteReadRoute(ctx, readRouteStepIndependent) // one step's window: no coarser step reads less of it
			p.writeErr(w, ctx, p.listedStepOverflowError(meter.overBytes))
			return true, false
		case err != nil:
			p.writeErr(w, ctx, err)
			return true, false
		case answered < 0 || route >= 0 && answered != route:
			return false, first == 0 && last == n-1
		}
		route = answered
		if merge != nil {
			merge.addChunk(series, fetchFrom, to, step, window, shift, first == 0, last == n-1)
			if limit > 0 && len(merge.series) > limit {
				return p.writeMergedSeriesLimit(w, ctx, nil, limit), false
			}
		} else if _, err := hitsRangeMetricSeries(manualFunc, shiftSeriesSamples(series, shift), from, to, step, window, maxBytes, sink); err != nil {
			p.writeErr(w, ctx, err)
			return true, false
		}
		if fold != nil && len(fold.levels) == 1 && limit > 0 && len(sink.acc.groups) > limit && !requestKeepsPartialSeries(ctx) {
			p.writeErr(w, ctx, seriesLimitReached(tenantSeriesLimitContext(ctx), limit))
			return true, false
		}
		read := last - first + 1
		if halved {
			p.setLocalReadCacheWithTTL(sizeKey, []byte(strconv.FormatInt(read, 10)), listedChunkSizeTTL)
		}
		first = last + 1
		size = nextListedChunkSize(read, bucketSteps, *meter, budget, int(maxStatsBucketResponseBytes))
	}
	markQueryStepsRoute(ctx, "buckets-"+strconv.Itoa(route))
	if merge != nil {
		merge.write(p, w, ctx, manualFunc, start, end, step, window, shift)
		return true, false
	}
	p.writeFoldedChunks(w, ctx, sink, fold, maxBytes)
	return true, false
}

// writeFoldedChunks answers the groups the chunks folded into sink: streamed past the bound where the request lets a
// folded answer stream (answerStreamForFold), else written whole or refused past the bound. The chunks' reads are
// done, so a request no route armed is armed here, as the bucket matrix builder's is (armEvaluatedAnswer).
func (p *Proxy) writeFoldedChunks(w http.ResponseWriter, ctx context.Context, sink *matrixFoldSink, fold *matrixFold, maxBytes int) {
	if finish := p.armEvaluatedAnswer(ctx, w); finish != nil {
		defer finish()
	}
	stream := p.answerStreamForFold(ctx, w)
	body, err := sink.finish(fold, maxBytes, stream)
	if stream != nil && stream.started {
		if err == nil {
			err = stream.finish()
		}
		if err != nil {
			stream.abort(err)
		}
		return
	}
	if err != nil {
		p.writeErr(w, ctx, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; proxy returns pre-built JSON
}

// seriesChunkMerge joins the buckets of a request's time chunks per series: the series of the request and, for each,
// the buckets (labelled by their start) every chunk is the reader of.
type seriesChunkMerge struct {
	series map[string]manualSeriesSamples
	began  time.Time
}

// addChunk merges the series a chunk read from fetchFrom to to (its steps' last): the buckets from its read's start
// to the next chunk's read start (the window before the next chunk's first step), from the first chunk's first and
// to the last chunk's last.
func (m *seriesChunkMerge) addChunk(chunk map[string]manualSeriesSamples, fetchFrom, to time.Time, step, window, shift time.Duration, first, last bool) {
	next := to.Add(step)
	nextFetch := next.Add(-window)
	if shift != 0 {
		nextFetch = next.Add(-step)
	}
	lo, hi := fetchFrom.UnixNano(), nextFetch.UnixNano()
	if first {
		lo = math.MinInt64
	}
	if last {
		hi = math.MaxInt64
	}
	m.add(chunk, lo, hi)
}

// writeMergedSeriesLimit answers merged chunks whose series passed the tenant's series limit: Loki's series limit
// error (the read's own, err, when a chunk's read passed it, as the whole range's read gives), and reports handled;
// a request that keeps a partial answer is left to the window evaluator.
func (p *Proxy) writeMergedSeriesLimit(w http.ResponseWriter, ctx context.Context, err error, limit int) bool {
	if requestKeepsPartialSeries(ctx) {
		return false
	}
	if err == nil { // the merged series passed the limit; otherwise err is the chunk read's own series limit error
		err = seriesLimitReached(tenantSeriesLimitContext(ctx), limit)
	}
	p.writeErr(w, ctx, err)
	return true
}

// write answers the merged series as the whole range's read is answered: the bucket matrix builder, streamed past
// the buffered bound.
func (m *seriesChunkMerge) write(p *Proxy, w http.ResponseWriter, ctx context.Context, manualFunc string, start, end time.Time, step, window, shift time.Duration) {
	p.observeInternalOperation(ctx, "metadata_series_identity", "chunks_merged", time.Since(m.began))
	p.writeHitsRangeMetricMatrixFolded(ctx, w, manualFunc, shiftSeriesSamples(m.series, shift), start, end, step, window, nil)
}

// add merges a chunk's series: the buckets labelled in [lo, hi), the ones this chunk reads whole and no other chunk
// is the reader of.
func (m *seriesChunkMerge) add(chunk map[string]manualSeriesSamples, lo, hi int64) {
	keep := func(ts int64) bool { return ts >= lo && ts < hi }
	for key, entry := range chunk {
		merged, ok := m.series[key]
		if !ok {
			merged = manualSeriesSamples{Metric: entry.Metric, Folded: entry.Folded}
			if entry.PresentBuckets != nil {
				merged.PresentBuckets = []int64{}
			}
		}
		merged.Samples = appendSamplesIn(merged.Samples, entry.Samples, keep)
		merged.Counts = appendSamplesIn(merged.Counts, entry.Counts, keep)
		merged.Deviations = appendSamplesIn(merged.Deviations, entry.Deviations, keep)
		for _, ts := range entry.PresentBuckets {
			if keep(ts) {
				merged.PresentBuckets = append(merged.PresentBuckets, ts)
			}
		}
		if len(merged.Samples) == 0 && len(merged.PresentBuckets) == 0 && len(merged.Counts) == 0 && !ok {
			continue // nothing of this series is this chunk's to give
		}
		m.series[key] = merged
	}
}

func appendSamplesIn(dst, src []rangeMetricSample, keep func(int64) bool) []rangeMetricSample {
	for _, s := range src {
		if keep(s.ts) {
			dst = append(dst, s)
		}
	}
	return dst
}

// listedChunkSinks is where the chunks of a request go: the fold's sink, or without a fold the merge of their series.
func listedChunkSinks(fold *matrixFold) (*matrixFoldSink, *seriesChunkMerge) {
	if fold != nil {
		return newMatrixFoldSink(fold), nil
	}
	return nil, &seriesChunkMerge{series: map[string]manualSeriesSamples{}, began: time.Now()}
}

// readListedChunk reads the buckets of the chunk of steps [first, last] from fetchFrom to to by the first route that
// answers: its series, the route's index (-1: none answered within the bound) and the reads' meter.
func readListedChunk(ctx context.Context, routes []statsBucketRoute, fetchFrom, to time.Time, first, last int64) (map[string]manualSeriesSamples, int, *statsReadMeter, error) {
	readCtx, meter := withStatsReadMeter(ctx)
	meter.chunks = last > first // a read of one step past its bound is the answer's error
	var series map[string]manualSeriesSamples
	var err error
	answered := -1
	for i, collect := range routes {
		var ok bool
		series, ok, err = collect(readCtx, fetchFrom, to)
		if ok && err == nil && !meter.over {
			answered = i
		}
		if ok || err != nil || meter.over {
			break
		}
	}
	if listedWindowChunksObserve != nil {
		listedWindowChunksObserve(first, last, *meter)
	}
	return series, answered, meter, err
}

// listedStepOverflowError is the answer to a single step whose window passes a chunk's bound: Loki's answer to a
// response over its message size for the stats body (overBytes), Loki's limit error naming
// -manual-range-metric-row-limit in the log for the series.
func (p *Proxy) listedStepOverflowError(overBytes bool) error {
	if overBytes {
		return newManualMetricResponseTooLarge(int64(p.limits().BufferedBackendBodyBytes))
	}
	rows, _ := p.manualMetricRowBudget()
	return newRowLimitError(rows, "series in the window of one step", 0)
}

// listedChunkBucketSteps is the number of steps a chunk may hold so that its read, from the range before its first
// step to its last, holds no more than heavyQueryBucketThreshold buckets; 0 when the range alone holds more.
func listedChunkBucketSteps(step, window, bucket time.Duration) int64 {
	if step <= 0 || bucket <= 0 {
		return 0
	}
	room := time.Duration(heavyQueryBucketThreshold)*bucket - window
	if room < 0 {
		return 0
	}
	return int64(room/step) + 1
}

// nextListedChunkSize sizes the chunk after one of read steps whose reads held m: the steps that use
// listedChunkLoad of the tighter of the two bounds (the series before the fold, the body bytes), at least one step
// and at most bucketSteps.
func nextListedChunkSize(read, bucketSteps int64, m statsReadMeter, budget, bodyBound int) int64 {
	// A folded read's rows are known before it is sent and refused over the bound, so its chunks fill most of it.
	load := m.rowsLoad * listedChunkLoad / listedRowsLoad
	if budget > 0 {
		load = max(load, float64(m.series)/float64(budget))
	}
	if bodyBound > 0 {
		load = max(load, float64(m.bytes)/float64(bodyBound))
	}
	if load <= 0 {
		return bucketSteps
	}
	next := float64(read) * listedChunkLoad / load
	if next >= float64(bucketSteps) {
		return bucketSteps
	}
	return max(1, int64(next))
}

// listedChunkSizeKey names the chunk size a read of query at step needed, in the tenant's scope.
func listedChunkSizeKey(ctx context.Context, query string, step, bucket time.Duration) string {
	return "listed-window-chunk:v1:" + getOrgID(ctx) + ":" + strconv.FormatInt(int64(step), 10) + ":" + strconv.FormatInt(int64(bucket), 10) + ":" + strings.TrimSpace(query)
}

// listedChunkSize is the chunk size this replica measured for the key, if any: its memory tier only (a hint,
// written there by setLocalReadCacheWithTTL), so a request pays no disk or peer lookup for it.
func (p *Proxy) listedChunkSize(ctx context.Context, key string) (int64, bool) {
	if p.cache == nil {
		return 0, false
	}
	raw, ok := p.cachePeek(ctx, p.cache, key)
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(string(raw), 10, 64)
	return n, err == nil && n > 0
}

// windowReadOverflowed reports a request whose read over its whole range this replica saw pass the stats body bound
// within listedChunkSizeTTL (noteWindowReadOverflow, or a chunked read that had to shrink): its windows are read in
// time chunks at once, without sending the whole range's read again.
func (p *Proxy) windowReadOverflowed(r *http.Request, step, bucket time.Duration) bool {
	_, measured := p.listedChunkSize(r.Context(), listedChunkSizeKey(r.Context(), r.FormValue("query"), step, bucket))
	return measured
}

// noteWindowReadOverflow records that the read of the steps [start, end] passed the stats body bound: the chunks
// start at a quarter of them (listedChunkShrink), as a chunk whose read passed its bound is cut.
func (p *Proxy) noteWindowReadOverflow(r *http.Request, start, end time.Time, step, bucket time.Duration) {
	n := stepCount(start.UnixNano(), end.UnixNano(), step.Nanoseconds())
	size := max(1, n/listedChunkShrink)
	p.setLocalReadCacheWithTTL(listedChunkSizeKey(r.Context(), r.FormValue("query"), step, bucket), []byte(strconv.FormatInt(size, 10)), listedChunkSizeTTL)
}

// listedChunkShrinkFor divides a chunk whose read passed its bound: by listedChunkShrink, or for a folded read refused
// over its row bound before it was sent, by what makes it fit.
func listedChunkShrinkFor(m statsReadMeter) int64 {
	if m.rowsLoad > 1 && !m.overBytes && !m.overSeries {
		// The chunk's read reaches back a range before its first step: a margin under the share it is sized to.
		return max(1, int64(math.Ceil(m.rowsLoad/(listedRowsLoad*listedRowsShrinkMargin))))
	}
	// Over the body or the series (a read whose rows fit their bound, rowsLoad at most 1, is cut as any read).
	return listedChunkShrink
}
