package proxy

import (
	"context"
	stdjson "encoding/json"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	fj "github.com/valyala/fastjson"
	"net/http"
	"net/url"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The bucket merge of a range function at the root of a query over an unwrapped label after a json or logfmt
// parser (sum, first, last, avg, stddev, stdvar, max and min over time: lower.RootDynamicUnwrapIdentity).
//
// Loki's series of such a query are the stream, its level fields and every key the parser extracts, less the
// unwrapped one, so a line with a key of its own (a request id) is a series of its own. VictoriaLogs' stats group by
// named fields only, so the lowering (lower Profile RootIdentity) writes the canonical value of those fields into
// __lvp_sid (VictoriaLogs' set_stream_fields: the fields sorted by name, the empty ones left out) and the stats group
// by it. The value is not hashed: each series is an answer of its own, and its labels are read back from the value.
//
// A bucket then keeps the function's partial aggregate per series (unwrapBucketAgg: the row first and last pick, the
// sum and count of avg, the mean, count and deviation of stddev and stdvar), and the windows of Loki's evaluation
// (t-range, t] are merged from the buckets as every other unwrap function merges them (buildHitsRangeMetricMatrix).
// The main stats read is bounded by the series. When the canonical value loses the order of keys with the
// same Loki name, the merge also reads the affected lines under the raw evaluator's bounds.
//
// If the bucket grid or the stored fields prevent a merge, or an additional read fails or exceeds its bound,
// the raw evaluator handles the window.

// rootIdentityKey marks a translation that writes the root dynamic identity (lower Profile RootIdentity).
type rootIdentityKey struct{}

// rootIdentityFrom reports a context marked with rootIdentityKey.
func rootIdentityFrom(ctx context.Context) bool {
	marked, _ := ctx.Value(rootIdentityKey{}).(bool)
	return marked
}

// bareRootMergeFunc is the window evaluator's function of a bare range function the bucket merge serves, "" for any
// other.
func bareRootMergeFunc(funcName string) string {
	switch funcName {
	case "sum_over_time":
		return "sum"
	case "first_over_time":
		return "first"
	case "last_over_time":
		return "last"
	case "avg_over_time":
		return "avg"
	case "stddev_over_time":
		return "stddev"
	case "stdvar_over_time":
		return "stdvar"
	case "max_over_time":
		return "max"
	case "min_over_time":
		return "min"
	}
	return ""
}

// rootIdentityBase is the query the bucket stats read, from the lowered text of a root identity: the text up to and
// with its unwrap gate, which the stats pipes of collectRangeMetricHits follow. ok is false for a text that is not the
// lowering's root identity (the string translator's, say).
func rootIdentityBase(text string) (string, bool) {
	op, err := translator.DecodePhysical(text)
	if err != nil {
		return "", false
	}
	// stdvar_over_time is the deviation raised to the power of 2 by the proxy: its text is a binary operation around
	// the query, which the bucket stats do not read.
	if b, ok := op.(physical.Binary); ok {
		op = b.L
	}
	encoded := physical.Encode(op)
	_, base, field, conv, _, ok := unwrapCountingRewrite(encoded, func(string, string) (bool, bool) { return true, true })
	if !ok || !strings.Contains(base, rootSeriesPipe) {
		return "", false
	}
	gated := base + translator.UnwrapGateForBase(base, field, conv)
	if strings.HasPrefix(encoded[len(gated):], translate.UnwrapRejectedOnlyPipe) {
		// A filter after the unwrap that keeps only the rejected samples follows the gate (lower.UnwrapRejectedOnlyFilter):
		// every read of the merge keeps it, so none reads a sample Loki drops.
		gated += translate.UnwrapRejectedOnlyPipe
	}
	return gated, true
}

// rootSeriesPipe is the pipe that names a series by its canonical value, written before the unwrap gate.
var rootSeriesPipe = logsql.PipeRename{Pairs: [][2]string{{"_stream", dynamicSeriesHashLabel}}}.String()

// bareRootQuery is the query text the plan of a bare range metric is read from: the original text, with a Grafana
// template range (`[$__auto]`) written as the duration the request resolved it to.
func bareRootQuery(originalQuery string, spec bareParserMetricCompatSpec) string {
	query := originalQuery
	if expr := strings.TrimSpace(spec.rangeWindowExpr); expr != "" && spec.rangeWindow > 0 {
		if _, err := time.ParseDuration(expr); err != nil {
			query = strings.Replace(query, "["+expr+"]", "["+formatLokiDuration(spec.rangeWindow)+"]", 1)
		}
	}
	return dynamicQuery(query)
}

// tryBareRootBucketMerge answers a bare range function over a parser from the buckets of its series, and reports
// whether it wrote the answer. false, with nothing written, sends the request on to the raw evaluator: rawRead is
// that evaluator's read, and the returned read, when not nil, is the one already started beside the probes, whose
// answer the caller takes instead of reading again (rawBareRead.result).
func (p *Proxy) tryBareRootBucketMerge(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64, rawRead rawBareReadFunc) (bool, *rawBareRead) {
	if rootRowsGapRun(r) {
		p.observeInternalOperation(r.Context(), "query_steps_root_rows", "gap_rows", 0)
		return false, nil
	}
	return p.serveBareRootBucketMerge(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos, false, rawRead)
}

// tryBareRootBucketMergeInstant is tryBareRootBucketMerge for an instant query at evalNanos: the one window
// (evalNanos-range, evalNanos], read as a single bucket, answered as a vector.
func (p *Proxy) tryBareRootBucketMergeInstant(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, evalNanos int64, rawRead rawBareReadFunc) (bool, *rawBareRead) {
	return p.serveBareRootBucketMerge(w, r, start, originalQuery, spec, evalNanos, evalNanos, int64(spec.rangeWindow), true, rawRead)
}

func (p *Proxy) serveBareRootBucketMerge(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64, instant bool, rawRead rawBareReadFunc) (bool, *rawBareRead) {
	served, raw := p.serveBareRootBucketMergeRace(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos, instant, rawRead)
	if served && raw != nil {
		raw.stop() // a read still running when the stats answer was written
	}
	return served, raw
}

func (p *Proxy) serveBareRootBucketMergeRace(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64, instant bool, rawRead rawBareReadFunc) (bool, *rawBareRead) {
	c, query, verdict, merges := p.rootWindowOf(r, start, originalQuery, spec, startNanos, endNanos, stepNanos)
	if !merges {
		if verdict == "" {
			return false, nil
		}
		return p.rootVerdict(verdict), nil
	}
	ctx := context.WithValue(r.Context(), rootIdentityKey{}, true)
	stage := time.Now()
	text, err := p.translateQueryOpts(ctx, logqlpkg.CanonicalizeLogRanges(query), false)
	if err != nil {
		p.rootStage("translate", "failed", stage)
		return p.rootVerdict(rootNotRoot), nil
	}
	base, ok := rootIdentityBase(text)
	if !ok {
		p.rootStage("translate", "failed", stage)
		return p.rootVerdict(rootNotRoot), nil
	}
	p.rootStage("translate", "ok", stage)
	c.base = base
	buckets := readGridBuckets(c.startT, c.endT, c.window, c.bucket)
	// A complete projection proves the exact series count. A failed
	// projection leaves both routing probes and the raw fallback intact.
	if !instant && !requestKeepsPartialSeries(ctx) && (c.manualFunc == "min" || c.manualFunc == "max") {
		if series, ok := p.rootSpelledExtrema(ctx, c); ok {
			noteRootBucketRead(ctx, c, buckets)
			return p.rootWriteAnswer(w, ctx, c, series, false, true), nil
		}
	}
	return p.serveProbedRootWindow(w, r, ctx, c, buckets, instant, rawRead)
}

// serveProbedRootWindow coordinates the series and field probes with the
// speculative reads when a projection cannot answer the window directly.
func (p *Proxy) serveProbedRootWindow(w http.ResponseWriter, r *http.Request, ctx context.Context, c rootChunkRead, buckets int64, instant bool, rawRead rawBareReadFunc) (bool, *rawBareRead) {
	var raw *rawBareRead
	fetchStart, endT := c.startT.Add(-c.window), c.endT
	// A cold window must pass the series count before any other merge read.
	// With a tight buffer and an earlier pass, overlap that count with the
	// existing read-ahead. Its result still takes precedence over every probe.
	overlap := !instant && rootChunksFirst(rootFirstTailRows, int64(p.limits().BufferedBackendBodyBytes))
	var ahead *rootStatsAhead
	gate := rootCountingGateOf(ctx, c.base)
	var over <-chan rootCountResult
	fieldCtx := ctx
	if overlap {
		ahead = p.startRootStatsAhead(ctx, c, buckets, instant)
	}
	if ahead != nil {
		var stopFields context.CancelFunc
		fieldCtx, stopFields = context.WithCancel(ctx)
		defer stopFields()
		over = p.rootLimitAhead(ctx, c, gate, stopFields, ahead.cancel)
	} else if limit, rejected := p.rootCountBesideLookup(ctx, c.base, gate, fetchStart, endT); limit {
		return p.rootVerdict(rootSeriesLimit), nil
	} else if p.rootConversionFirst(ctx, gate, rejected) {
		return true, nil
	}
	// A window whose probes let the stats read through before reads its stats beside them (rootStatsAhead). A request
	// the time chunks cannot answer (an instant query, a Logs Drilldown request that keeps its first series) starts a
	// long window's raw read now, before the merge's own probes (rootSpeculateSpan): a request the merge then gives
	// back has lost no time to them.
	if !overlap {
		ahead = p.startRootStatsAhead(ctx, c, buckets, instant)
	}
	defer ahead.stop()
	chunksServe := !instant && !requestKeepsPartialSeries(ctx)
	if ahead == nil && rawRead != nil && !chunksServe && endT.Sub(fetchStart) >= rootSpeculateSpan {
		raw = p.startRawBareRead(r.Context(), rawRead)
	}
	stage := time.Now()
	verdict, rows := p.rootFieldsProbe(fieldCtx, c.base, fetchStart, endT, c.spec.unwrapField, buckets+1, c.statsAggFunc)
	p.rootStage("fields_probe", rootStageOutcome(verdict), stage)
	if over != nil {
		result := <-over
		if result.over {
			ahead.refused(p, ctx, c, rootSeriesLimit)
			return p.rootVerdict(rootSeriesLimit), nil
		}
		if p.rootConversionFirst(ctx, gate, result.rejected) {
			p.noteRootProceed(ctx, c, false)
			return true, nil
		}
	}
	ahead.refused(p, ctx, c, verdict)
	c.rows = rows
	if verdict == rootTooLarge { // the window's verdict, cached
		// The raw read rootTooLargeChunks started or waited for is the request's: kept, so the raw evaluator takes its
		// answer instead of reading the window again.
		served, handled, out := p.rootTooLargeChunks(w, r, ctx, raw, rawRead, instant, c)
		raw = out
		if handled {
			return served, raw
		}
	}
	if verdict != "" {
		if !instant {
			p.rootRowsLearn(r, c.originalQuery, verdict)
		}
		return p.rootVerdict(verdict), raw
	}
	// With the window's rows known, the small first series count settles most windows alone, before any other read
	// starts (rootFirstTail): a window of few series goes on to the stats read, a window of one series per line to the
	// time chunks or the raw read. A window it leaves open starts its raw read beside the count over its tail when that
	// read may be its answer (rootRawReadUseful), at once for a long window or once it holds rootSpeculateRows rows.
	stage = time.Now()
	verdict, rawDecides, raw := p.rootSeriesVerdict(r, ctx, c, raw, rawRead, ahead == nil, chunksServe, c.spec.unwrapField, fetchStart, endT, buckets)
	if rawDecides {
		p.rootStage("series_probe", "raw_first", stage)
		// The raw read answered first: main's answer, at main's time.
		if !instant {
			p.rootRowsLearn(r, c.originalQuery, rootRawFirst)
		}
		return p.rootVerdict(rootRawFirst), raw
	}
	p.rootStage("series_probe", rootStageOutcome(verdict), stage)
	ahead.refused(p, ctx, c, verdict)
	if verdict == rootTooLarge {
		// The raw read rootTooLargeChunks started or waited for is the request's: kept, so the raw evaluator takes its
		// answer instead of reading the window again.
		served, handled, out := p.rootTooLargeChunks(w, r, ctx, raw, rawRead, instant, c)
		raw = out
		if handled {
			return served, raw
		}
	}
	if verdict != "" {
		if !instant {
			p.rootRowsLearn(r, c.originalQuery, verdict)
		}
		return p.rootVerdict(verdict), raw
	}
	if raw != nil && raw.finished() && raw.rawReadDecides() {
		return p.rootVerdict(rootRawFirst), raw // it ended with its answer just as the probe let the stats read through
	}
	if raw != nil && !raw.finished() {
		// The probes let the stats read through: the raw read stops before it, so the two never load VictoriaLogs together.
		raw.stop()
		p.recordLoweringShadow(shadowSpeculativeCancelled, rootRawRead)
		raw = nil
	}
	if ahead == nil {
		// The detected_level presence probe runs once for the whole window, now that the probes let the stats read
		// through, and every read and time part takes its mask (root_level_mask.go). A stats read already running
		// ahead probed its own window. The read's end is a nanosecond past the window's (setSlidingStatsRangeParams).
		ctx = p.withRootLevelMask(ctx, c.base, fetchStart, endT.Add(time.Nanosecond))
	}
	p.noteRootProceed(ctx, c, true)
	answer := ahead.take(func() rootStatsAnswer { return p.rootStatsRead(ctx, c, buckets, instant) })
	read, done, served := p.rootFinishRead(w, ctx, c, buckets, answer)
	if done {
		return served, raw
	}
	return p.rootWriteAnswer(w, ctx, c, read, instant, false), raw
}

type rootCountResult struct{ over, rejected bool }

// rootLimitAhead stops both speculative reads as soon as the count sends the
// request back to the raw evaluator. Its request context must remain usable.
func (p *Proxy) rootLimitAhead(ctx context.Context, c rootChunkRead, gate rootCountingGate, stopFields, stopStats context.CancelFunc) <-chan rootCountResult {
	done := make(chan rootCountResult, 1)
	go func() {
		over, rejected := p.rootCountBesideLookup(ctx, c.base, gate, c.startT.Add(-c.window), c.endT)
		if over {
			stopFields()
			stopStats()
		}
		done <- rootCountResult{over, rejected}
	}()
	return done
}

// rootSeriesVerdict is the series probe of a window the field probe let through (c.rows known): the small first
// count (rootFirstTail) and, when it leaves the window open, the count over the window's tail raced against the raw
// read, which starts here when that read may be the request's answer (rootRawReadUseful): at once for a long window,
// or once the window holds rootSpeculateRows rows. noAhead is true when no stats read runs ahead of the probes. out is
// the raw read the request holds afterwards.
func (p *Proxy) rootSeriesVerdict(r *http.Request, ctx context.Context, c rootChunkRead, raw *rawBareRead, rawRead rawBareReadFunc, noAhead, chunksServe bool, unwrapField string, fetchStart, endT time.Time, buckets int64) (verdict string, rawDecides bool, out *rawBareRead) {
	rows := c.rows
	most, counts := rootSeriesBound(c.statsAggFunc, rows, buckets+1)
	decided := !counts
	if counts {
		verdict, decided = p.rootFirstTail(ctx, c.base, fetchStart, endT, most, rows)
	}
	if decided {
		return verdict, false, raw
	}
	if raw == nil && noAhead && rawRead != nil && p.rootRawReadUseful(chunksServe, rows) &&
		(endT.Sub(fetchStart) >= rootSpeculateSpan || rootSpeculates(rows)) {
		raw = p.startRawBareRead(r.Context(), rawRead)
	}
	verdict, rawDecides = p.rootProbeRace(ctx, raw, func(ctx context.Context) string {
		return p.rootTailProbe(ctx, c.base, fetchStart, endT, unwrapField, most, rows)
	})
	return verdict, rawDecides, raw
}

// rootWindowOf is the bucket merge's reading of a request before any VictoriaLogs read: the chunk read c of the
// window (its base and rows not yet known) and the query its plan is read from, when merges is true. Otherwise verdict
// is why the raw evaluator answers ("": a request the merge does not count, a function it does not serve or another
// profile).
func (p *Proxy) rootWindowOf(r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64) (c rootChunkRead, query, verdict string, merges bool) {
	manualFunc := bareRootMergeFunc(spec.funcName)
	if manualFunc == "" || spec.unwrapField == "" || !p.queryPlanLowering || !p.lokiCompatibleProfile() {
		// The differential holds the Loki-compatible profile (label style and metadata mode); any other labels the
		// series as its own settings say, which only the raw evaluator reads.
		return c, "", "", false
	}
	step, window := time.Duration(stepNanos), spec.rangeWindow
	if window < step {
		return c, "", rootWindowShort, false // the windows are disjoint: the raw evaluator reads the lines of each window only
	}
	bucket, ok := slidingStatsBucket(step, window)
	if !ok {
		return c, "", rootWindowShort, false
	}
	startT, endT := time.Unix(0, startNanos), time.Unix(0, endNanos)
	if requestBoundsFrom(r.Context()).Check(limitspec.LokiPointsPerSeries, readGridBuckets(startT, endT, window, bucket)) != nil {
		// More buckets than Loki's 11,000 points: the evaluators read raw rows past it (range_metric_compat.go).
		return c, "", rootWindowShort, false
	}
	query = bareRootQuery(originalQuery, spec)
	plan := resolvedPlan(query)
	if plan == nil || !lower.RootDynamicUnwrapIdentity(plan) {
		return c, "", rootNotRoot, false
	}
	exposure := p.bareParserMetricExposure(originalQuery, spec.baseQuery)
	if !plainParserExposure(exposure) {
		// A profile that hides or renames labels by the line reads each row: the canonical value does not carry it.
		return c, "", rootExposure, false
	}
	c = rootChunkRead{start: start, originalQuery: originalQuery, spec: spec, manualFunc: manualFunc,
		statsAggFunc: unwrapBucketAggOf(manualFunc, unwrapConvKeepsText(spec.unwrapConv)), exposure: exposure, startT: startT, endT: endT, step: step,
		window: window, bucket: bucket, exact: manualFunc == "sum" || manualFunc == "avg" && lower.RootListIdentity(plan)}
	return c, query, "", true
}

// rootRawReadUseful reports whether the raw read of a window of rows may be the request's answer when the probes send
// it away from the stats read: always for a request the time chunks do not answer (chunksServe false), else only for a
// window of fewer rows than rootChunksFirst sends to the time chunks at once. A window of rootChunkRows rows or more is
// answered by the merge or the chunks, and its raw read was always stopped unused.
func (p *Proxy) rootRawReadUseful(chunksServe bool, rows int64) bool {
	return !chunksServe || !rootChunksFirst(rows, p.rootChunkBound())
}

// rootStatsAnswer is a stats read of the bucket merge: the series read, or the verdict (with the series-limit error
// of rootChunkedLimit) that ends it.
type rootStatsAnswer struct {
	read     map[string]manualSeriesSamples
	verdict  string
	limitErr error
}

// rootStatsRead is the stats read of a window: in time parts side by side for a long range window (rootPartsRead), in
// one read otherwise. It writes and counts nothing (rootFinishRead does), so it may run ahead of the probes.
func (p *Proxy) rootStatsRead(ctx context.Context, c rootChunkRead, buckets int64, instant bool) rootStatsAnswer {
	stage := time.Now()
	if parts := max(rootPartsFor(buckets, c.rows, p.rootReadPartsFor()), p.exactReadParts(c)); !instant && parts >= 2 {
		// A long window is read in time parts side by side (rootPartsRead).
		read, verdict, limitErr := p.rootPartsRead(ctx, c, parts)
		p.rootStage("stats_read", map[bool]string{true: "parts", false: "failed"}[verdict == ""], stage)
		return rootStatsAnswer{read: read, verdict: verdict, limitErr: limitErr}
	}
	metered, meter := withStatsReadMeter(ctx)
	read, err := p.rootBuckets(metered, c, c.base, []string{dynamicSeriesHashLabel}, c.startT.Add(-c.window), c.endT)
	p.rootStage("stats_read", map[bool]string{true: "ok", false: "failed"}[err == nil], stage)
	if c.exact && !instant && err != nil && meter.overBytes {
		// The listed samples passed the body bound: read the window in parts, each split again where it must.
		parted, verdict, limitErr := p.rootPartsRead(ctx, c, 2)
		return rootStatsAnswer{read: parted, verdict: verdict, limitErr: limitErr}
	}
	if err != nil {
		// A read over the series limit, a body over the ceiling or a failed call all end in the raw evaluator: it
		// answers the request in the ways of its mode (the partial answer of a Drilldown request, Loki's first-met
		// series), so its status and text stay the ones main answers.
		p.log.Debug("root bucket merge: the stats read failed, the raw evaluator answers", "error", err)
		return rootStatsAnswer{verdict: rootReadFailed}
	}
	return rootStatsAnswer{read: read}
}

func noteRootBucketRead(ctx context.Context, c rootChunkRead, buckets int64) {
	noteReadGrid(ctx, "root-buckets", c.step, c.window, c.bucket, buckets)
	markQueryStepsRoute(ctx, "root-buckets")
	noteReadRoute(ctx, "root-buckets")
}

// rootFinishRead takes the stats read the probes let through: done is true when the request ended here, served is
// then the caller's answer (the series-limit error written, or false with the verdict counted for the raw evaluator).
func (p *Proxy) rootFinishRead(w http.ResponseWriter, ctx context.Context, c rootChunkRead, buckets int64, res rootStatsAnswer) (read map[string]manualSeriesSamples, done, served bool) {
	noteRootBucketRead(ctx, c, buckets)
	switch res.verdict {
	case "":
		return res.read, false, false
	case rootChunkedLimit:
		// The merged series, named by their Loki labels, pass the series limit: Loki's error, from the resolver.
		status := p.writeErr(w, ctx, res.limitErr)
		p.recordRootChunksAnswer(ctx, c, status)
		return nil, true, true
	}
	return nil, true, p.rootVerdict(res.verdict)
}

// rootStatsAhead is a window's stats read started beside its probes: a window whose probes let the stats read through
// in an earlier request of the same selector, pipeline and span (noteRootProceed) reads its stats while the probes
// run, and costs the longer of the two instead of their sum. The probes still decide: a window they send elsewhere
// stops the read and drops its answer. Nothing it reads is kept unless the probes let it through.
type rootStatsAhead struct {
	cancel context.CancelFunc
	done   chan struct{}
	res    rootStatsAnswer
	taken  bool
}

// startRootStatsAhead starts the read ahead for a window an earlier request let through, nil otherwise (and for an
// instant query, which reads one bucket).
func (p *Proxy) startRootStatsAhead(ctx context.Context, c rootChunkRead, buckets int64, instant bool) *rootStatsAhead {
	if instant || !p.rootProceedNoted(ctx, c) {
		return nil
	}
	p.rootStage("ahead", "started", time.Now())
	return p.runRootStatsAhead(ctx, c, buckets)
}

// runRootStatsAhead runs the stats read of c on a context of its own under ctx.
func (p *Proxy) runRootStatsAhead(ctx context.Context, c rootChunkRead, buckets int64) *rootStatsAhead {
	actx, cancel := context.WithCancel(ctx)
	a := &rootStatsAhead{cancel: cancel, done: make(chan struct{})}
	go func() {
		defer close(a.done)
		a.res = p.rootStatsRead(actx, c, buckets, false)
	}()
	return a
}

// take is the read ahead's answer, or read's when there is none.
func (a *rootStatsAhead) take(read func() rootStatsAnswer) rootStatsAnswer {
	if a == nil {
		return read()
	}
	<-a.done
	a.taken = true
	return a.res
}

// stop ends a read ahead the request did not take and waits for it, so nothing it records comes after the request.
func (a *rootStatsAhead) stop() {
	if a == nil || a.taken {
		return
	}
	a.cancel()
	<-a.done
}

// refused forgets a selector's earlier pass through the probes when they sent this window elsewhere (verdict not
// empty), so the next window does not read ahead again.
func (a *rootStatsAhead) refused(p *Proxy, ctx context.Context, c rootChunkRead, verdict string) {
	if a != nil && verdict != "" {
		a.stop() // the read the window goes to (the raw read, the time chunks) does not share VictoriaLogs with it
		p.noteRootProceed(ctx, c, false)
	}
}

// rootProceedKey keys a selector's pass through the probes: the tenant and auth scope, the selector and pipeline, the
// unwrapped label and the window's span rounded to rootProbeRound (a refresh or a moved window of one panel meets it).
func (p *Proxy) rootProceedKey(ctx context.Context, c rootChunkRead) string {
	params := url.Values{}
	params.Set("query", c.base)
	params.Set("field", c.spec.unwrapField)
	params.Set("span", c.endT.Sub(c.startT).Round(rootProbeRound).String())
	return p.metadataFieldNamesCacheKey(ctx, "rootp:", params)
}

// rootProceedNoted reports a selector whose window the probes let through in an earlier request, on this replica or,
// for a settled window, on any replica (rootVerdictGet).
func (p *Proxy) rootProceedNoted(ctx context.Context, c rootChunkRead) bool {
	v, ok := p.rootVerdictGet(ctx, p.rootProceedKey(ctx, c), c.endT)
	return ok && len(v) == 1 && v[0] == '1'
}

// noteRootProceed records whether the probes let a selector's window through (ok) or sent it elsewhere: a refusal is
// stored as "0" in the place of a pass, never the other way.
func (p *Proxy) noteRootProceed(ctx context.Context, c rootChunkRead, ok bool) {
	v := []byte{'0'}
	if ok {
		v[0] = '1'
	}
	p.rootVerdictSet(p.rootProceedKey(ctx, c), v, c.endT, CacheTTLs["bare_root_proceed"])
}

// rootVerdictSettled reports a window that ended before the freshness boundary (-query-range-freshness): its rows no
// longer change, so what the probes found in it holds for every replica. With the history TTL off (0), no window is
// kept as settled.
func (p *Proxy) rootVerdictSettled(end time.Time) bool {
	return p.queryRangeHistoryCacheTTL > 0 && !end.After(cache.Now().Add(-p.queryRangeFreshness))
}

// rootVerdictGet reads a verdict of the bucket merge (a probe verdict or a pass): for a settled window from memory,
// disk and the peers, for a window near now from this replica's memory only, where its verdicts are kept.
func (p *Proxy) rootVerdictGet(ctx context.Context, key string, end time.Time) ([]byte, bool) {
	if p.rootVerdictSettled(end) {
		return p.cacheGet(ctx, p.cache, key)
	}
	return p.cachePeek(ctx, p.cache, key)
}

// rootVerdictSet keeps a verdict of the bucket merge. A settled window's verdict goes to memory, disk and its peer
// owner with the history TTL of a settled query_range window (-query-range-history-cache-ttl): its rows do not change.
// A window near now keeps its verdict in this replica's memory for fresh (its class in CacheTTLs), never on disk or at
// a peer: such a verdict changes with the rows still arriving and would only add write-through pushes.
func (p *Proxy) rootVerdictSet(key string, v []byte, end time.Time, fresh time.Duration) {
	if p.rootVerdictSettled(end) {
		p.cache.SetWithTTL(key, v, p.queryRangeHistoryCacheTTL)
		return
	}
	p.cache.SetLocalOnlyWithTTL(key, v, fresh)
}

// writeRootMatrixSteps writes the range answer of the bucket merge (writeRootMatrix) and tells the settled steps run of
// the request, when it has one, that the answer is a function of each step's own window: past the buffered bound the
// answer streams (answer_stream.go), as Loki answers it, and the steps writer decides whether to capture on its first
// Write. A status other than 200, an answer that failed or one that is uncertain keeps the steps out.
func (p *Proxy) writeRootMatrixSteps(ctx context.Context, w http.ResponseWriter, c rootChunkRead, series map[string]manualSeriesSamples) int {
	run, _ := ctx.Value(queryStepsRunKey{}).(*queryStepsRun)
	if run != nil && run.root {
		markQueryStepsEvaluated(ctx)
	}
	status := p.writeRootMatrix(ctx, w, c, series)
	if run != nil && run.root && (status != http.StatusOK || unwrapAnswerFailed(ctx, nil) || unwrapAnswerUncertain(ctx, nil)) {
		run.mu.Lock()
		run.perStep = false
		run.mu.Unlock()
	}
	return status
}

// rootWriteAnswer names the series read by their Loki labels and writes the answer; false (the verdict counted) when
// the labels cannot be proved, which leaves the request to the raw evaluator.
func (p *Proxy) rootWriteAnswer(w http.ResponseWriter, ctx context.Context, c rootChunkRead, series map[string]manualSeriesSamples, instant, named bool) bool {
	stage := time.Now()
	if !named {
		var ok bool
		if series, ok = p.rootSeriesLabels(ctx, series, c); !ok {
			p.rootStage("merge", "labels", stage)
			return p.rootVerdict(rootLabelsUnproven)
		}
	}
	endpoint := "query_range"
	var status int
	if instant {
		endpoint = "query"
		status = p.writeHitsInstantVector(w, c.manualFunc, series, c.endT, c.window)
	} else {
		status = p.writeRootMatrixSteps(ctx, w, c, series)
	}
	p.rootStage("merge", "served", stage)
	elapsed := time.Since(c.start)
	p.recordRangeRequest(ctx, endpoint, unwrapRecordedStatus(ctx, status), elapsed)
	p.queryTracker.Record(endpoint, c.originalQuery, elapsed, status != http.StatusOK)
	p.recordLoweringShadow(shadowFlipped, rootServed)
	return true
}

// rootStage records one stage of the bucket merge (translate, fields_probe, series_probe, stats_read, merge,
// speculative_read) in loki_vl_proxy_internal_operation_total and _duration_seconds, operation "bare_root_<stage>":
// the outcome says what the stage did, and so how many VictoriaLogs reads it sent.
func (p *Proxy) rootStage(stage, outcome string, since time.Time) {
	if p.metrics != nil {
		p.metrics.RecordInternalOperation("bare_root_"+stage, outcome, time.Since(since))
	}
}

// rootStageOutcome is the outcome of a probe stage that answered verdict: proceed, or the verdict that sends the
// request to the raw evaluator.
func rootStageOutcome(verdict string) string {
	switch verdict {
	case "":
		return "proceed"
	case rootTooLarge:
		return "too_large"
	case rootLabelsUnproven:
		return "stored_fields"
	}
	return "other"
}

// The verdicts of the bucket merge, counted in loki_vl_proxy_lowering_shadow_total: rootServed is a request it
// answered, the others why the raw evaluator did (result not_lowered).
const (
	rootServed         = "RangeAgg root identity"
	rootWindowShort    = "RangeAgg root window"
	rootNotRoot        = "RangeAgg root plan"
	rootExposure       = "RangeAgg root exposure"
	rootReadFailed     = "RangeAgg root read"
	rootTooLarge       = "RangeAgg root size"
	rootLabelsUnproven = "RangeAgg root labels"
	// rootRawFirst is a request whose raw read, started beside the probes, answered first (rawReadDecides).
	rootRawFirst = "RangeAgg root raw first"
	// rootSeriesLimit is a request the merge gave to the raw evaluator at its first step: its window holds more series
	// than the series limit (rootOverSeriesLimit).
	rootSeriesLimit = "RangeAgg root series limit"
	// rootRawRead is the construct of the speculative raw read's own counts (shadowSpeculative*).
	rootRawRead = "RangeAgg root raw read"
)

// rootVerdict counts a request the bucket merge leaves to the raw evaluator and answers false for the caller.
func (p *Proxy) rootVerdict(construct string) bool {
	p.recordLoweringShadow(shadowNotLowered, construct)
	return false
}

// rootIdentityPrefix is the prefix the identity's second unpack writes the parsed labels under (lower dynamicPrefix).
const rootIdentityPrefix = "__lvp_p_"

// rootNamingWorkers bounds the goroutines that name the series of a root window side by side, and rootNamingParallelMin
// is the fewest series that is worth them.
const (
	rootNamingWorkers     = 4
	rootNamingParallelMin = 2048
)

// rootStoredFields are the fields of a row the canonical value of a root identity carries by name or that no label is
// made of: the proxy's own and VictoriaLogs' (_time, _msg, _stream, _stream_id), and the level fields the identity
// packs. Any other stored field of the selected rows is a label of the raw evaluator's series that the canonical value
// does not hold.
var rootStoredFields = map[string]bool{"_time": true, "_msg": true, "_stream": true, "_stream_id": true, "level": true, detectedLevelLabel: true}

// rootSeriesLabels turns the series the bucket stats read, named by the canonical value of their labels, into the
// series of the answer, named by their Loki labels exactly as the raw evaluator names them (stream labels, the level
// fields, the parsed labels under addBareParserMetricFields). Two values that name one series (keys Loki names alike
// on different lines, such as k.q on one and k_q on another) are one series in Loki: their buckets are merged
// (mergeAlikeRootSeries), and the buckets of first and last that both hold are picked by their rows' time
// (resolveRootAlike). A value holding two keys Loki names alike on one line is named from its lines
// (bare_root_alike_keys.go). ok is false when the labels cannot be proved: a read of those that failed or passed its
// bound, two values whose buckets cannot be merged, or a stored field of the selected rows the canonical value does
// not hold. read is consumed: each series leaves it as it is named, so its canonical key and value are garbage before
// the next is named (a day of a series per line held both sets of names at once otherwise).
func (p *Proxy) rootSeriesLabels(ctx context.Context, read map[string]manualSeriesSamples, c rootChunkRead) (map[string]manualSeriesSamples, bool) {
	n := p.newRootNamer(ctx, c.exposure, c.spec)
	defer n.close()
	manualFunc := bareRootMergeFunc(c.spec.funcName)
	timed := manualFunc == "first" || manualFunc == "last"
	out := make(map[string]manualSeriesSamples, len(read))
	if result, ok := p.rootCompactRows(ctx, c, n, read); ok {
		return result, true
	}
	var alike rootAlike
	var ok bool
	if alike.lineRows, alike.excludedBase, ok = p.rootSpellingRows(ctx, c, n, read); !ok {
		return nil, false
	}
	// accept places one named series: a value that holds keys Loki names alike on one line waits for its lines, the rest
	// are kept under the metric as the answer writes it, merged when two values name one series. false for two values
	// whose buckets cannot be merged.
	accept := func(value, key string, entry manualSeriesSamples, sameLine bool, remaining int) bool {
		if sameLine {
			alike.sameLine = append(alike.sameLine, value)
			return true
		}
		if timed {
			alike.note(key, value, entry, remaining)
		}
		if alike.isTimed(key) {
			return true
		}
		if prev, dup := out[key]; dup {
			if timed && sharesBucket(prev.Samples, entry.Samples) {
				alike.pickTimed(key)
				return true
			}
			var ok bool
			if entry, ok = mergeAlikeRootSeries(manualFunc, prev, entry); !ok {
				return false
			}
		}
		out[key] = entry
		return true
	}
	// name is the identity of one canonical series: its Loki labels written as the answer writes them (a series keeps no
	// label map: MetricKey).
	name := func(nm *rootNamer, canonical string, entry manualSeriesSamples) (value, key string, named manualSeriesSamples, sameLine bool) {
		value = rootCanonicalValue(canonical, entry)
		fields := parseStreamLabelsUncached(value)
		if nm.rootAlikeGroups(fields) != nil {
			return value, "", entry, true
		}
		key = rawMetricJSON(nm.metricFields(fields))
		entry.Metric, entry.MetricKey = nil, true
		return value, key, entry, false
	}
	if workers := min(runtime.GOMAXPROCS(0), rootNamingWorkers); !timed && workers > 1 && len(read) >= rootNamingParallelMin {
		// Naming a series is independent of every other (each worker has a namer of its own, whose caches are not shared),
		// and the answer is a map: the order the series are named in changes nothing. The profile of a 12-hour window
		// of 54,000 series spent 2.8 s of a request here.
		type job struct {
			canonical string
			entry     manualSeriesSamples
		}
		type done struct {
			value, key string
			entry      manualSeriesSamples
			sameLine   bool
		}
		in := make(chan job, 256)
		results := make(chan done, 256)
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				nm := p.newRootNamer(ctx, c.exposure, c.spec)
				defer nm.close()
				for j := range in {
					v, k, e, same := name(nm, j.canonical, j.entry)
					results <- done{v, k, e, same}
				}
			}()
		}
		go func() {
			for canonical, entry := range read {
				delete(read, canonical)
				in <- job{canonical, entry}
			}
			close(in)
			wg.Wait()
			close(results)
		}()
		failed := false
		for r := range results {
			if !failed && !accept(r.value, r.key, r.entry, r.sameLine, 0) {
				failed = true // the rest is drained, so no worker is left blocked
			}
		}
		if failed {
			return nil, false
		}
	} else {
		for canonical, entry := range read {
			delete(read, canonical)
			value, key, named, sameLine := name(n, canonical, entry)
			if !accept(value, key, named, sameLine, len(read)) {
				return nil, false
			}
		}
	}
	if !alike.empty() && !p.resolveRootAlike(ctx, c, n, out, &alike) {
		return nil, false
	}
	return out, true
}

// mergeAlikeRootSeries is the series of two canonical values that name one Loki series: Loki's window of that series
// holds the samples of both. Every function the merge serves but first and last takes its window from the partials
// of the buckets it holds, whichever value they came from (mergeUnwrapBuckets: the sums, the extremes, avg's sums and
// counts, the means, counts and deviations of stddev and stdvar), so the buckets of both are kept in time order, a
// bucket both hold twice. first and last pick a row by its time, which a bucket does not keep: a bucket both values
// hold cannot be decided, and ok is false. The buckets holding lines (PresentBuckets) are the union of both. A folded
// series is not merged.
func mergeAlikeRootSeries(manualFunc string, a, b manualSeriesSamples) (manualSeriesSamples, bool) {
	if manualFunc == "" || a.Folded || b.Folded || (a.PresentBuckets == nil) != (b.PresentBuckets == nil) {
		return a, false
	}
	if (manualFunc == "first" || manualFunc == "last") && sharesBucket(a.Samples, b.Samples) {
		return a, false
	}
	var ok bool
	if a.Samples, ok = mergeBucketsInTime(a.Samples, b.Samples); !ok {
		return a, false
	}
	if a.Counts, ok = mergeBucketsInTime(a.Counts, b.Counts); !ok {
		return a, false
	}
	if a.Deviations, ok = mergeBucketsInTime(a.Deviations, b.Deviations); !ok {
		return a, false
	}
	if a.PresentBuckets != nil {
		if a.PresentBuckets, ok = unionBuckets(a.PresentBuckets, b.PresentBuckets); !ok {
			return a, false
		}
	}
	return a, true
}

// unionBuckets is the ascending union of two ascending lists of bucket edges, each edge once. ok is false for a list
// out of order.
func unionBuckets(a, b []int64) ([]int64, bool) {
	if !slices.IsSorted(a) || !slices.IsSorted(b) {
		return nil, false
	}
	out := make([]int64, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) || j < len(b) {
		var v int64
		switch {
		case j == len(b) || i < len(a) && a[i] < b[j]:
			v, i = a[i], i+1
		case i == len(a) || b[j] < a[i]:
			v, j = b[j], j+1
		default:
			v, i, j = a[i], i+1, j+1
		}
		if n := len(out); n == 0 || out[n-1] != v {
			out = append(out, v)
		}
	}
	return out, true
}

// mergeBucketsInTime merges two ascending bucket lists into one, a before b at an equal time, so the lists of one
// series (samples, counts, deviations) stay aligned bucket by bucket. ok is false for a list out of order.
func mergeBucketsInTime(a, b []rangeMetricSample) ([]rangeMetricSample, bool) {
	if !bucketsAscending(a) || !bucketsAscending(b) {
		return nil, false
	}
	if len(b) == 0 {
		return a, true
	}
	if len(a) == 0 {
		return b, true
	}
	out := make([]rangeMetricSample, 0, len(a)+len(b))
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		if b[j].ts < a[i].ts {
			out = append(out, b[j])
			j++
		} else {
			out = append(out, a[i])
			i++
		}
	}
	out = append(out, a[i:]...)
	return append(out, b[j:]...), true
}

// bucketsAscending reports a bucket list in time order (equal times allowed).
func bucketsAscending(s []rangeMetricSample) bool {
	for i := 1; i < len(s); i++ {
		if s[i].ts < s[i-1].ts {
			return false
		}
	}
	return true
}

// sharesBucket reports two ascending bucket lists holding a bucket of the same time.
func sharesBucket(a, b []rangeMetricSample) bool {
	for i, j := 0, 0; i < len(a) && j < len(b); {
		switch {
		case a[i].ts == b[j].ts:
			return true
		case a[i].ts < b[j].ts:
			i++
		default:
			j++
		}
	}
	return false
}

// rootIdentitySeriesKey is the series key of a stats result of a root identity read (on): its canonical value, when
// the group holds no other label (the proxy's own __lvp_ fields and the result's name aside), as statsGroupMetric
// would read it. ok is false for any other group, which keeps its label map.
func rootIdentitySeriesKey(on bool, metric *fj.Object) (string, bool) {
	if !on || metric == nil {
		return "", false
	}
	var value []byte
	other := false
	metric.Visit(func(k []byte, v *fj.Value) {
		switch key := string(k); {
		case key == dynamicSeriesHashLabel:
			value = v.GetStringBytes()
		case key == "__name__" || strings.HasPrefix(key, "__lvp_"):
		default:
			other = other || len(v.GetStringBytes()) > 0
		}
	})
	if other || len(value) == 0 {
		return "", false
	}
	return string(value), true
}

// rootCanonicalValue is the canonical value of a merged series: its key when the read kept no label map
// (rootIdentitySeriesKey), else its one label.
func rootCanonicalValue(key string, entry manualSeriesSamples) string {
	if entry.Metric == nil {
		return key
	}
	return entry.Metric[dynamicSeriesHashLabel]
}

// rootNamer names the series of the bucket merge by their Loki labels (rootSeriesLabels), with the caches of one
// request's naming.
type rootNamer struct {
	p             *Proxy
	lt            *LabelTranslator
	spec          bareParserMetricCompatSpec
	exposure      *lineFieldExposure
	captureLabels []string
	// listed are the labels an extraction list names, less the unwrapped one: Loki keeps each in the series of a line
	// without the key, empty (logql.ListedLabels).
	listed                []string
	streamLabelCache      map[string]map[string]string
	streamDescriptorCache map[string]cachedLogQueryStreamDescriptor
	exposureCache         map[string][]metadataFieldExposure
	smBuf, pfBuf          map[string]string
	// lokiNames holds the Loki label of each parsed key met (rootNamer.lokiName).
	lokiNames map[string]string
}

func (p *Proxy) newRootNamer(ctx context.Context, exposure *lineFieldExposure, spec bareParserMetricCompatSpec) *rootNamer {
	listed := logqlpkg.ListedLabels(spec.baseQuery)
	if i := slices.Index(listed, spec.unwrapField); i >= 0 {
		listed = slices.Delete(slices.Clone(listed), i, i+1)
	}
	return &rootNamer{p: p, lt: p.labelsFor(ctx), spec: spec, exposure: exposure, captureLabels: logqlpkg.ParserCaptureLabels(spec.baseQuery), listed: listed,
		streamLabelCache: make(map[string]map[string]string, 16), streamDescriptorCache: make(map[string]cachedLogQueryStreamDescriptor, 16),
		exposureCache: make(map[string][]metadataFieldExposure, 16), lokiNames: make(map[string]string, 16),
		smBuf: metadataMapPool.Get().(map[string]string), pfBuf: metadataMapPool.Get().(map[string]string)}
}

func (n *rootNamer) close() {
	clear(n.smBuf)
	clear(n.pfBuf)
	metadataMapPool.Put(n.smBuf)
	metadataMapPool.Put(n.pfBuf)
}

// metric is the Loki labels of the series of the canonical value. ok is false for a value holding two parsed keys
// Loki names alike (k.q and k_q on one line): Loki keeps the first of them in line order, which the value does not
// keep (rootLineFields names such a value from its lines).
func (n *rootNamer) metric(value string) (map[string]string, bool) {
	fields := parseStreamLabelsUncached(value)
	if n.rootAlikeGroups(fields) != nil {
		return nil, false
	}
	return n.metricFields(fields), true
}

// metricFields is the Loki labels of the series of a canonical value's fields that hold no two keys Loki names alike.
func (n *rootNamer) metricFields(fields map[string]string) map[string]string {
	rawStream := fields["_stream"]
	row := make(map[string]interface{}, len(fields))
	row["_stream"] = rawStream
	if v := fields["level"]; v != "" {
		row["level"] = v
	}
	for name, value := range fields {
		if key, ok := strings.CutPrefix(name, rootIdentityPrefix); ok && value != "" {
			row[key] = value
		}
	}
	desc := n.p.logQueryStreamDescriptor(n.lt, rawStream, fields["level"], n.streamLabelCache, n.streamDescriptorCache)
	metric := cloneStringMap(desc.translatedLabels)
	if metric[detectedLevelLabel] == "" {
		if v := fields[detectedLevelLabel]; v != "" {
			metric[detectedLevelLabel] = v
		}
	}
	if line := n.rootCollisionLine(fields, desc.streamLabels, row); line != "" {
		row["_msg"] = line
	}
	n.p.addBareParserMetricFields(metric, row, desc, n.spec.unwrapField, n.exposure, n.captureLabels, true, n.exposureCache, n.smBuf, n.pfBuf)
	for _, name := range n.listed {
		if _, ok := metric[name]; !ok {
			metric[name] = ""
		}
	}
	return metric
}

// rootStoredFieldsHeld reports whether every field VictoriaLogs stores for the selected rows is one the canonical value
// of the series holds: a stream label, a level field, or one of VictoriaLogs' own. A row's other stored fields (the
// structured metadata of its entry) are labels of the raw evaluator's series; the canonical value does not carry them.
func (p *Proxy) rootStoredFieldsHeld(ctx context.Context, base string, from, to time.Time, unwrapField string) bool {
	held, _, _ := p.rootStoredFields(ctx, base, from, to, unwrapField)
	return held
}

// rootStoredFields is rootStoredFieldsHeld that also returns the rows the selection holds (the most hits of a field,
// which bounds the distinct series), 0 when unknown. The two listings are read at once.
func (p *Proxy) rootStoredFields(ctx context.Context, base string, from, to time.Time, unwrapField string) (held bool, rows int64, known bool) {
	head := base
	if at := translator.FirstTopLevelPipe(base); at >= 0 {
		head = base[:at]
	}
	params := url.Values{}
	params.Set("query", strings.TrimSpace(head))
	params.Set("start", from.UTC().Format(time.RFC3339Nano))
	params.Set("end", to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	ctx = context.WithValue(ctx, rootFieldListingKey{}, true)
	type streamsRead struct {
		names []string
		err   error
	}
	streamsCh := make(chan streamsRead, 1)
	go func() {
		// One listing call of the window, cached like the stream listing of /series (seriesMetadataListing). The
		// bucket inventory of fetchStreamFieldNamesCached reads a window it does not hold in one call per hour and per
		// edge piece: 16 to 50 calls on the probe's path for a selector seen first.
		names, err := p.seriesMetadataListing(ctx, "/select/logsql/stream_field_names", "smsfn:", params)
		if err == nil {
			p.labelsFor(ctx).LearnStreamFieldAliases(names)
		}
		streamsCh <- streamsRead{names, err}
	}()
	body, err := p.rootFieldNames(ctx, params)
	streams := <-streamsCh
	if err != nil || streams.err != nil {
		return false, 0, false // a failed listing proves nothing
	}
	var names vlFieldNamesResponse
	if stdjson.Unmarshal(body, &names) != nil {
		return false, 0, false
	}
	streamNames := make(map[string]bool, len(streams.names))
	for _, name := range streams.names {
		streamNames[name] = true
	}
	toVL := p.labelsFor(ctx).ToVL(unwrapField)
	for _, item := range names.Values {
		name := item.Value
		rows = max(rows, item.Hits)
		if rootStoredFields[name] || streamNames[name] {
			if name == toVL {
				return false, 0, true
			}
			continue
		}
		return false, 0, true
	}
	return true, rows, true
}

// rootFieldListingKey marks the bucket merge's field listings of its selector (rootStoredFields): they read block
// headers only, so they take no metadata-scan slot (admitBackendRequest).
type rootFieldListingKey struct{}

func isRootFieldListing(ctx context.Context) bool { return ctx.Value(rootFieldListingKey{}) != nil }

// rootProbeVerdict is what the probes of a window found when they sent it to the raw evaluator: the stored fields the
// canonical value cannot hold, or the distinct series (at least: a count over the window's tail is a lower bound) and
// the rows that make the stats answer too large or slower than the raw read. Only these are kept: the raw evaluator is
// the exact answer for both, so a stale entry costs a faster answer at most, where a kept "proceed" could hide a stored
// field that appeared since.
type rootProbeVerdict struct {
	Labels bool  `json:"labels,omitempty"`
	Series int64 `json:"series,omitempty"`
	Rows   int64 `json:"rows,omitempty"`
}

// rootProbeRound is the grid the window ends are rounded to, so the refreshes of one panel meet the entry.
const rootProbeRound = 5 * time.Minute

// rootProbeKey is the cache key of a window's verdict: the tenant and auth scope of the metadata listings, the selector
// and pipeline, the unwrapped label, the stats limit and the window rounded to rootProbeRound.
func (p *Proxy) rootProbeKey(ctx context.Context, base string, from, to time.Time, unwrapField string) string {
	params := url.Values{}
	params.Set("query", base)
	params.Set("start", from.Truncate(rootProbeRound).UTC().Format(time.RFC3339))
	params.Set("end", to.Truncate(rootProbeRound).UTC().Format(time.RFC3339))
	params.Set("field", unwrapField)
	params.Set("limit", strconv.FormatInt(maxStatsBucketResponseBytes, 10))
	return p.metadataFieldNamesCacheKey(ctx, "rootv:", params)
}

// rootProbe is the verdict string of the probes ("" = the stats read may go on), one stage after the other:
// rootFieldsProbe, then rootSeriesProbe.
func (p *Proxy) rootProbe(ctx context.Context, base string, from, to time.Time, unwrapField string, buckets int64, statsAggFunc string) string {
	verdict, rows := p.rootFieldsProbe(ctx, base, from, to, unwrapField, buckets, statsAggFunc)
	if verdict != "" {
		return verdict
	}
	return p.rootSeriesProbe(ctx, base, from, to, unwrapField, buckets, statsAggFunc, rows)
}

// rootFieldsProbe is the first stage of the probes: the cached verdict of the window, or the stored fields of the rows
// (field_names and stream_field_names, read at once), and the rows of the window (the most hits of a field, 0 when
// unknown).
func (p *Proxy) rootFieldsProbe(ctx context.Context, base string, from, to time.Time, unwrapField string, buckets int64, statsAggFunc string) (string, int64) {
	key := p.rootProbeKey(ctx, base, from, to, unwrapField)
	if cached, ok := p.rootVerdictGet(ctx, key, to); ok {
		var v rootProbeVerdict
		if stdjson.Unmarshal(cached, &v) == nil {
			if v.Labels {
				return rootLabelsUnproven, 0
			}
			if funcs, ok := statsFunctions(statsAggFunc); ok && v.Series > rootMaxSeries(rootCostRows(v.Rows), buckets, len(funcs)) {
				return rootTooLarge, v.Rows
			}
		}
	}
	held, rows, known := p.rootStoredFields(ctx, base, from, to, unwrapField)
	if !held {
		if known {
			p.storeRootVerdict(key, to, rootProbeVerdict{Labels: true})
		}
		return rootLabelsUnproven, 0
	}
	return "", rows
}

// rootSeriesProbe is the second stage: the series the stats answer holds against the most it may hold
// (rootMaxSeries), first over the window's tail (rootTailShare), which proves a window too large or too slow at a
// fraction of a count over the whole window, then, only when the tail leaves it open, over the whole window.
func (p *Proxy) rootSeriesProbe(ctx context.Context, base string, from, to time.Time, unwrapField string, buckets int64, statsAggFunc string, rows int64) string {
	most, counts := rootSeriesBound(statsAggFunc, rows, buckets)
	if !counts {
		return ""
	}
	if verdict, decided := p.rootFirstTail(ctx, base, from, to, most, rows); decided {
		return verdict
	}
	return p.rootTailProbe(ctx, base, from, to, unwrapField, most, rows)
}

// rootSeriesBound is the most series the stats answer of a window of rows over buckets may hold (rootMaxSeries), and
// whether the window needs a series count at all: not when its stats functions are unknown, nor when even one series
// per row fits (and, over rootRaceRows rows, is cheaper than the raw read).
func rootSeriesBound(statsAggFunc string, rows, buckets int64) (most int64, counts bool) {
	funcs, ok := statsFunctions(statsAggFunc)
	if !ok {
		return 0, false
	}
	most = rootMaxSeries(rootCostRows(rows), buckets, len(funcs))
	return most, rows > most
}

// rootTailProbe is the count of rootSeriesProbe over the window's tail and, when the tail leaves it open, over the
// whole window.
func (p *Proxy) rootTailProbe(ctx context.Context, base string, from, to time.Time, unwrapField string, most, rows int64) string {
	key := p.rootProbeKey(ctx, base, from, to, unwrapField)
	share := rootTailShare(most, rows)
	tailFrom := from
	if share < 1 {
		tailFrom = to.Add(-time.Duration(float64(to.Sub(from)) * share))
	}
	counted := time.Now()
	tail, tailRows, ok := p.rootSeriesCountOf(ctx, base, tailFrom, to)
	p.rootStage("series_count", map[bool]string{true: "tail", false: "whole"}[tailFrom.After(from)], counted)
	if !ok {
		return "" // no verdict: the read goes on and falls back by itself
	}
	if tail > most {
		p.storeRootVerdict(key, to, rootProbeVerdict{Series: tail, Rows: rows})
		return rootTooLarge
	}
	if !tailFrom.After(from) || 4*tail <= most || (tailRows > 0 && tail*rows/tailRows <= most) {
		// The whole window was counted; or the tail holds a quarter of the series the answer may hold at most, so the
		// series do not grow with the rows (a window of few series, the one the merge is for: a whole count would cost
		// the scan the stats read makes, and the read is bounded by its body limit anyway); or the tail's series per row,
		// over every row of the window, still fit.
		return ""
	}
	counted = time.Now()
	series, _, ok := p.rootSeriesCountOf(ctx, base, from, to)
	p.rootStage("series_count", "whole", counted)
	if !ok || series <= most {
		return ""
	}
	p.storeRootVerdict(key, to, rootProbeVerdict{Series: series, Rows: rows})
	return rootTooLarge
}

// rootFirstTailRows is the rows of the first, small series count of rootSeriesProbe (rootFirstTail).
const rootFirstTailRows = 2_000

// rootFirstTail is a series count over the last rootFirstTailRows rows of the window, made before the tail count of
// rootSeriesProbe when that count reads more than twice as many rows: the tail of a stddev window of 66 buckets is the
// whole window (2*most+1 rows or more), a second scan of every row before the stats read. decided is true when the
// small count settles the window:
//   - "" when its series, at the rate the count met them, fit over every row of the window (the window of few series
//     the merge is for);
//   - rootTooLarge when nearly every counted row is a series of its own (a request id on every line) and that rate
//     passes the most the stats answer may hold.
//
// Any other count, or one that cannot be read, leaves the window to the tail count. The count only routes: a window
// it lets through whose stats answer still passes the body bound goes to the raw evaluator as before, and its verdict
// is not kept (a rate is no lower bound of the window's series).
func (p *Proxy) rootFirstTail(ctx context.Context, base string, from, to time.Time, most, rows int64) (verdict string, decided bool) {
	if rows <= 0 || min64(2*most+1, rows) <= 2*rootFirstTailRows {
		return "", false
	}
	tailFrom := to.Add(-time.Duration(float64(to.Sub(from)) * float64(rootFirstTailRows) / float64(rows)))
	counted := time.Now()
	series, tailRows, ok := p.rootSeriesCountOf(ctx, base, tailFrom, to)
	if !ok || tailRows <= 0 {
		p.rootStage("series_count", "first_failed", counted)
		return "", false
	}
	projected := series * rows / tailRows
	switch {
	case projected <= most && 4*series <= tailRows:
		p.rootStage("series_count", "first_few", counted)
		return "", true
	case projected > most && 10*series >= 9*tailRows:
		p.rootStage("series_count", "first_many", counted)
		return rootTooLarge, true
	}
	p.rootStage("series_count", "first_open", counted)
	return "", false
}

// rootRaceRows is the fewest rows of a window whose raw read starts beside the series probe (rootSpeculates) and whose
// stats answer must be cheaper than that read (rootRawRowCells). Below it both reads take a few tens of milliseconds,
// and the merge keeps the stats read whenever its answer fits. Measured: a stddev over 7,500 rows of one series a line
// answered 0.36 s from stats against 0.27 s from the raw read.
const rootRaceRows = 1_000

// rootFirstCountRows bounds the series limit rootOverSeriesLimit counts at the first step: its count reads twice as
// many rows as the limit, which stays a small read under this bound.
const rootFirstCountRows = 10_000

// rootCostRows is the rows the cost bound of rootMaxSeries weighs: the window's rows from rootRaceRows on, 0 (no
// cost bound) below.
func rootCostRows(rows int64) int64 {
	if rows < rootRaceRows {
		return 0
	}
	return rows
}

// rootOverSeriesLimit reports a window that holds more canonical series than the request's series bound
// (QuerySeries, checked by the limit resolver), from one small count: the series of the first rows of the window, twice
// as many rows as the bound (a part of the rows holds no more series than all of them). Such a window goes to the raw
// evaluator at once, without the merge's probes and stats read; the raw evaluator answers it (Loki's series-limit
// error, built by the resolver, at its bound+1st series). The count does not answer the request itself: two canonical
// values can name one Loki series (keys Loki names alike, such as a.b and a_b), so only the raw evaluator's count of
// Loki's series decides the error. It runs only for a bound under rootFirstCountRows (the count reads twice as many
// rows) and not for a Logs Drilldown request, which keeps its first series with a warning on the raw route. A count
// that cannot be read decides nothing.
//
// For a request whose unwrap conversion check counts the label's rejected values (gate.ok), the count reads the rows
// through the counting gate: the first rows that hold the label, the series and rows counted among those with a value,
// and rejected reports a row among them whose value the gate rejects. Without it a window whose values are all rejected
// passed every row to the count's filter, which read the whole window before the merge read it again in its probes and
// stats parts, and only then decided the error.
func (p *Proxy) rootOverSeriesLimit(ctx context.Context, base string, gate rootCountingGate, from, to time.Time) (over, rejected bool) {
	if !p.rootSeriesCountRuns(ctx) {
		return false, false
	}
	bounds := p.requestBounds(ctx)
	limit := bounds.Value(limitspec.QuerySeries)
	started := time.Now()
	head := logsql.PipeLimit{N: int(2*limit + 2)}.String()
	var (
		series int64
		ok     bool
	)
	if gate.ok {
		series, rejected, ok = p.rootSeriesCountRejected(ctx, gate, head, from, to)
	} else {
		series, _, ok = p.rootSeriesCountIn(ctx, base, head, from, to)
	}
	if !ok {
		p.rootStage("series_limit", "failed", started)
		return false, false
	}
	if bounds.Check(limitspec.QuerySeries, series) != nil {
		p.rootStage("series_limit", "over", started)
		return true, rejected
	}
	p.rootStage("series_limit", "proceed", started)
	return false, rejected
}

// rootSeriesCountRuns reports whether rootOverSeriesLimit counts the window's series: a series limit under
// rootFirstCountRows, and not a Logs Drilldown request that keeps its first series.
func (p *Proxy) rootSeriesCountRuns(ctx context.Context) bool {
	limit := p.requestBounds(ctx).Value(limitspec.QuerySeries)
	return limit > 0 && limit < rootFirstCountRows && !requestKeepsPartialSeries(ctx)
}

// rootCountBesideLookup is rootOverSeriesLimit with the unwrap conversion check's lookup of the first evaluation window
// beside it (gate.ok): both start together, and a lookup that finds a row Loki fails on stops the count and reports
// rejected, so Loki's error is decided after the lookup alone (rootConversionFirst). A clean lookup waits for the
// count; the count's answer then decides as rootOverSeriesLimit's. The lookup is the one a heavy read starts
// (unwrapCheck.startFirstWindow), once per request: the check's confirm reuses it. Without a count there is no lookup.
func (p *Proxy) rootCountBesideLookup(ctx context.Context, base string, gate rootCountingGate, from, to time.Time) (over, rejected bool) {
	if !gate.ok || !p.rootSeriesCountRuns(ctx) {
		return p.rootOverSeriesLimit(ctx, base, gate, from, to)
	}
	first := gate.check.startFirstWindow(unwrapHit{rootCount: true, base: gate.base, field: gate.field, conv: gate.conv}, false)
	countCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	type counted struct {
		over, rejected bool
		panicked       any
	}
	done := make(chan counted, 1)
	go func() {
		var c counted
		defer func() {
			// A panic of the count is the request's, as without the lookup beside it: raised again below.
			c.panicked = recover()
			done <- c
		}()
		c.over, c.rejected = p.rootOverSeriesLimit(countCtx, base, gate, from, to)
	}()
	var c counted
	select {
	case c = <-done:
	case <-first.done:
		if first.err != nil {
			cancel()
			if c = <-done; c.panicked == nil { // the count ends with its context; its answer is not needed
				return false, true
			}
		} else {
			c = <-done
		}
	}
	if c.panicked != nil {
		panic(c.panicked)
	}
	return c.over, c.rejected
}

// rootSeriesCountRejected is rootSeriesCountIn through the counting gate (rootSeriesCountRejectedPipe): the series
// among the rows with a value, and whether a row the pipe keeps holds a value the conversion rejects.
func (p *Proxy) rootSeriesCountRejected(ctx context.Context, gate rootCountingGate, pipe string, from, to time.Time) (series int64, rejected, ok bool) {
	row, ok := p.rateCounterStatsRow(ctx, gate.base+unwrapCountedGate(gate.base, gate.field, gate.conv)+" "+pipe+" "+rootSeriesCountRejectedPipe.String(), from, to)
	if !ok {
		return 0, false, false
	}
	series, err := strconv.ParseInt(row["u"], 10, 64)
	if err != nil {
		return 0, false, false
	}
	bad, _ := strconv.ParseInt(row["b"], 10, 64)
	return series, bad > 0, true
}

// rootSeriesCountRejectedPipe is rootSeriesCount over the rows of the counting gate: the series and rows of the rows with
// a value (flag 0), and the rows whose value the conversion rejects (flag 1) as b.
var rootSeriesCountRejectedPipe = logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{
	{Func: logsql.CountUniqHash{Field: dynamicSeriesHashLabel}, Alias: "u", If: rootValueFlag("0")},
	{Func: logsql.Count{}, Alias: "n", If: rootValueFlag("0")},
	{Func: logsql.Count{}, Alias: "b", If: rootValueFlag("1")},
}}

// rootValueFlag matches the rows of the counting gate's flag.
func rootValueFlag(flag string) logsql.FilterExpr {
	return logsql.FieldFilter{Field: unwrapBadField, Op: logsql.FieldOpExact, Value: flag}
}

// rootCountingGate is the request's unwrap conversion check over the merge's base: the base before the unwrap gate,
// and the gate's label (its VictoriaLogs name) and conversion; ok is false when the request's check does not count the
// label's rejected values (no check, an __error__ filter after the unwrap, ...).
type rootCountingGate struct {
	check             *unwrapCheck
	base, field, conv string
	ok                bool
}

// rootCountingGateOf reads the counting gate of base for the request's check.
func rootCountingGateOf(ctx context.Context, base string) rootCountingGate {
	check := unwrapCheckFrom(ctx)
	// The speculative lookup is shared by the request. With multiple probes
	// its first operand cannot supply the selectors of the other operands.
	// Keep the regular series count and confirm each stats hit on its own base.
	if check == nil || check.writer == nil || len(check.probes) != 1 {
		return rootCountingGate{}
	}
	_, hitBase, field, conv, ok := unwrapCountingQuery(base+" "+rootSeriesCount.String(), check.accepts)
	return rootCountingGate{check: check, base: hitBase, field: field, conv: conv, ok: ok}
}

// rootConversionFirst decides the request's unwrap conversion check before the merge's probes and stats read, from the
// lookup of the first evaluation window that rootOverSeriesLimit started beside the series-limit count
// (unwrapCheck.startFirstWindow, the lookup a heavy read starts). A row there that fails Loki's conversion fails Loki's
// first step, and Loki's error is written at once (true), with the series of that row, as the check writes it after
// the read. wait, set when the count met a rejected value, waits for the lookup; otherwise only a lookup that has
// already ended decides, and one still running is waited for by the check's confirm after the merge. Without such a
// row the merge goes on as before, and the check decides on its reads' hits.
func (p *Proxy) rootConversionFirst(ctx context.Context, gate rootCountingGate, wait bool) bool {
	if !gate.ok {
		return false
	}
	gate.check.mu.Lock()
	first := gate.check.first
	gate.check.mu.Unlock()
	if first == nil {
		return false // no count ran (rootOverSeriesLimit), so no lookup either
	}
	started := time.Now()
	if wait {
		<-first.done
	} else {
		select {
		case <-first.done:
		default:
			return false
		}
	}
	if first.err == nil {
		p.rootStage("conversion_first", "none", started)
		return false
	}
	p.rootStage("conversion_first", "error", started)
	return unwrapAnswerFailed(ctx, nil)
}

// rootRawRowCells is how many points of a stats answer (series x buckets x partial values) cost what one raw row
// costs: a measured 0.18 us per point against 30 to 50 us per raw row (VictoriaLogs v1.54.0, proxy and VictoriaLogs
// time together, one service of JSON lines with a key of its own on every line). A stats answer above rows x this many
// points is slower than the raw read, even where it fits the body limit: the raw evaluator answers it.
var rootRawRowCells int64 = 160

// rootMaxSeries is the most series a stats answer of buckets x results points per series may hold: under the stats
// read's body limit (VictoriaLogs answers every series at every bucket, whatever the lines) and, with the rows of the window known (rows > 0), no slower than the raw read.
func rootMaxSeries(rows, buckets int64, results int) int64 {
	perSeries := max(buckets, 1) * int64(max(results, 1))
	most := maxStatsBucketResponseBytes / (perSeries * rootStatsBytesPerPoint)
	if cost := rows * rootRawRowCells / perSeries; rows > 0 && cost < most {
		most = cost
	}
	return most
}

// rootTailShare is the share of the window the first series count reads, at its end: twice the rows the window may
// have series, so that a window of one series per row (a request id on every line) is proved too large by the tail
// alone. A count over a part of the window is a lower bound of the whole window's series.
func rootTailShare(most, rows int64) float64 {
	if rows <= 0 || 2*most+1 >= rows {
		return 1
	}
	return float64(2*most+1) / float64(rows)
}

// storeRootVerdict keeps the verdict of a window that ends at end (rootVerdictSet).
func (p *Proxy) storeRootVerdict(key string, end time.Time, v rootProbeVerdict) {
	if encoded, err := stdjson.Marshal(v); err == nil {
		p.rootVerdictSet(key, encoded, end, CacheTTLs["bare_root_probe"])
	}
}

// lowerRootIdentity is the text of a range function at the root whose series are the dynamic identity of a parser,
// with the canonical series value in the place of the stream and each line (lower Profile RootIdentity); false for any
// other query, which the caller then reads as the string translator does.
func (p *Proxy) lowerRootIdentity(canon string, prof lower.Profile) (text string, ok bool) {
	defer func() {
		if r := recover(); r != nil {
			// The panic value can hold query text, so it is not logged: the raw evaluator answers instead.
			text, ok = "", false
		}
	}()
	plan := resolvedPlan(canon)
	if plan == nil || !lower.RootDynamicUnwrapIdentity(plan) {
		return "", false
	}
	op, err := lower.PlanQuery(canon, plan, prof)
	if err != nil {
		return "", false
	}
	return physical.Encode(op), true
}

// plainParserExposure is whether the profile's reading of the pipeline (nil when the profile reads none) adds nothing
// to the canonical value of a full json or logfmt parser (or of one list of plain keys, plainListExposure): no extraction list, regexp, label_format, label filter
// before the parser (the error filter and a filter after it are the query's own), keep or placeholder line, which each
// hide, rename or add a label by the line.
func plainParserExposure(e *lineFieldExposure) bool {
	if e == nil {
		return true
	}
	if e.unpack || e.placeholderLine || len(e.regexps) > 0 || len(e.labelFormats) > 0 || e.kept != nil {
		return false
	}
	if e.jsonAll || e.logfmtAll {
		return len(e.extractions) == 0 && filtersAfterParser(e.filters)
	}
	return plainListExposure(e)
}

// plainListExposure is whether the profile's reading of the pipeline is one extraction list of plain keys (`| logfmt
// route, amount`: each key read under its own name, at the top level of the line) and no label filter but the
// unwrap's error filter: the labels of a series are the keys the list names, which the canonical value of the
// root identity holds (the identity unpacks those keys alone), and the labels a line lacks are empty
// (rootNamer.listed).
func plainListExposure(e *lineFieldExposure) bool {
	if len(e.extractions) == 0 {
		return false
	}
	for _, x := range e.extractions {
		if len(x.path) != 1 || x.path[0] != x.name {
			return false
		}
	}
	for _, f := range e.filters {
		if f.name != "__error__" {
			return false
		}
	}
	return true
}

// filtersAfterParser is whether every label filter of the pipeline is the error filter of an unwrap or stands after a
// full json or logfmt parser. The lowering writes such a filter into the stats read after the unpack, on the label the
// parser gave the row, so the canonical value of the series is that of the rows the filter keeps. A filter before the
// parser, or behind one that does not expose its key, is evaluated on a label the entry may not have (dropsRow): the
// raw evaluator replays that row by row. A level filter held behind a removal is the plan's own (lineFieldFilter.heldLevel).
func filtersAfterParser(filters []lineFieldFilter) bool {
	for _, f := range filters {
		if f.name == "__error__" {
			continue
		}
		if f.heldLevel || !f.before.jsonAll && !f.before.logfmtAll {
			return false
		}
	}
	return true
}

// writeHitsInstantVector writes the instant answer of the buckets of series: the matrix of the one evaluation at t
// (buildHitsRangeMetricMatrix) as the vector Loki answers an instant query with.
func (p *Proxy) writeHitsInstantVector(w http.ResponseWriter, manualFunc string, series map[string]manualSeriesSamples, t time.Time, window time.Duration) int {
	body, err := buildHitsRangeMetricMatrix(manualFunc, series, t, t, window, window, p.limits().BufferedBackendBodyBytes)
	if err != nil {
		return p.writeErr(w, context.Background(), err)
	}
	var matrix struct {
		Data struct {
			Result []struct {
				Metric stdjson.RawMessage   `json:"metric"`
				Values []stdjson.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := stdjson.Unmarshal(body, &matrix); err != nil {
		return p.writeErr(w, context.Background(), err)
	}
	out := make([]map[string]interface{}, 0, len(matrix.Data.Result))
	for _, item := range matrix.Data.Result {
		if len(item.Values) == 0 {
			continue
		}
		out = append(out, map[string]interface{}{"metric": item.Metric, "value": item.Values[0]})
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(marshalManualMetricResponse("vector", out)) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; proxy returns pre-built JSON
	return http.StatusOK
}

// rootIdentityCacheKey is the cache key of a translation and whether it is the text of a range function at the root
// over a parser, with the canonical series value in place of the stream and each line (bare_root_bucket_merge.go),
// kept apart from every other text of the query. other is whether another series identity was asked for.
func rootIdentityCacheKey(ctx context.Context, other bool, cacheKey string) (string, bool) {
	if other || !rootIdentityFrom(ctx) {
		return cacheKey, false
	}
	return "\x00root-identity\x00" + cacheKey, true
}

// rootSeriesCount counts the distinct series of the canonical value and the rows that hold them.
var rootSeriesCount = logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{
	{Func: logsql.CountUniqHash{Field: dynamicSeriesHashLabel}, Alias: "u"},
	{Func: logsql.Count{}, Alias: "n"},
}}

// rootStatsBytesPerPoint is what one point of a stats_query_range answer takes (a measured 11 bytes on dense answers of
// 54,000 series); the estimate rounds up so that a read it lets through fits: a read over the body limit is paid in
// full (the limit is read, then the raw evaluator starts), which cost the 1h D11 shape most of a second.
const rootStatsBytesPerPoint = 12

// rootSeriesCountOf counts the distinct series of the canonical value in [from, to], and the rows that hold them, with
// one small query: the work a stats read would otherwise pay up to the limit before the raw evaluator answers. A count
// that cannot be read is no verdict: the read goes on and falls back by itself.
func (p *Proxy) rootSeriesCountOf(ctx context.Context, base string, from, to time.Time) (series, rows int64, ok bool) {
	return p.rootSeriesCountIn(ctx, base, "", from, to)
}

// rootSeriesCountIn is rootSeriesCountOf over the rows the pipe between the base and the count keeps ("" every row).
func (p *Proxy) rootSeriesCountIn(ctx context.Context, base, pipe string, from, to time.Time) (series, rows int64, ok bool) {
	query := base + " " + rootSeriesCount.String()
	if pipe != "" {
		query = base + " " + pipe + " " + rootSeriesCount.String()
	}
	row, ok := p.rateCounterStatsRow(ctx, query, from, to)
	if !ok {
		return 0, 0, false
	}
	series, err := strconv.ParseInt(row["u"], 10, 64)
	if err != nil {
		return 0, 0, false
	}
	rows, _ = strconv.ParseInt(row["n"], 10, 64)
	return series, rows, true
}

// rawBareReadFunc is the raw evaluator's read of a bare range function over the request's window
// (fetchBareParserMetricSeries).
type rawBareReadFunc func(ctx context.Context) ([]bareParserMetricSeries, error)

// rootSpeculates reports whether the raw read of a window of rows starts beside the series probe. The probe (a count
// of the window's series, over its tail and at times over all of it) costs time that grows with the rows, and a window
// whose stats answer cannot fit, or would be slower than the raw read, goes to the raw read afterwards: started
// together, such a request costs the raw read's time, as on a build without the merge, and a read that ends at once
// (over the series limit) answers at once. rootSpeculateRows is a variable for the tests that hold the stats route.
func rootSpeculates(rows int64) bool {
	return rows >= rootSpeculateRows
}

// rootSpeculateRows is the fewest rows whose raw read races the series probe (rootRaceRows).
var rootSpeculateRows int64 = rootRaceRows

// rootSpeculateSpan is the shortest read window (the range before the first step included) whose raw read starts
// before the merge's own work (the translation of the series value and the field listings, which grow with the
// window): a window this long, of rows with a key of their own, is above the stats answer's bounds, so the raw read
// is its answer, at the raw read's time.
var rootSpeculateSpan = 3 * time.Hour

// rawBareRead is a raw read started beside the probes. Its answer is the raw evaluator's, unchanged: the request
// takes it when the probes send the window to the raw evaluator or the read answers first (rawReadDecides), and stops
// it when the probes let the stats read through.
type rawBareRead struct {
	cancel   context.CancelFunc
	done     chan struct{}
	series   []bareParserMetricSeries
	err      error
	panicked any
}

// startRawBareRead starts read on a context of its own under the request's, so the request can stop it alone.
func (p *Proxy) startRawBareRead(ctx context.Context, read rawBareReadFunc) *rawBareRead {
	rctx, cancel := context.WithCancel(ctx)
	raw := &rawBareRead{cancel: cancel, done: make(chan struct{})}
	p.recordLoweringShadow(shadowSpeculativeStarted, rootRawRead)
	go func() {
		defer close(raw.done)
		defer func() {
			// A panic of the read is the request's, as it would be without the race: result raises it again on the
			// request's goroutine. A read that is not used drops it.
			if v := recover(); v != nil {
				raw.panicked = v
			}
		}()
		started := time.Now()
		raw.series, raw.err = read(rctx)
		outcome := "answer"
		switch {
		case rctx.Err() != nil:
			outcome = "stopped"
		case raw.err != nil:
			outcome = "error"
		}
		p.rootStage("speculative_read", outcome, started)
	}()
	return raw
}

// finished reports whether the read has ended.
func (r *rawBareRead) finished() bool {
	select {
	case <-r.done:
		return true
	default:
		return false
	}
}

// stop cancels the read and waits for it to end, so nothing it records into the request's checks arrives after the
// request moved on.
func (r *rawBareRead) stop() {
	r.cancel()
	<-r.done
}

// result is the raw evaluator's answer: the speculative read's when r is not nil, a read made now otherwise.
func (p *Proxy) rawBareResult(ctx context.Context, r *rawBareRead, read rawBareReadFunc) ([]bareParserMetricSeries, error) {
	if r == nil {
		return read(ctx)
	}
	<-r.done
	r.cancel()
	p.recordLoweringShadow(shadowSpeculativeUsed, rootRawRead)
	if r.panicked != nil {
		panic(r.panicked)
	}
	return r.series, r.err
}

// rawReadDecides reports whether a finished raw read is the request's answer whatever the probes find: an answer
// (the raw evaluator's, which the merge would only equal), or a panic, raised again where the answer is taken. Any error
// waits for the probes: the stats read may still answer a window the raw read could not hold, and when it cannot, the
// raw read's error is the request's answer, as without the merge. (Telling a series limit apart from a size bound here
// would be a local decision on a limit answer, which the limit resolver owns.)
func (r *rawBareRead) rawReadDecides() bool {
	return r.panicked != nil || r.err == nil
}

// rootProbeRace runs probe beside the raw read (nil: probe alone) and returns the probe's verdict, or rawDecides when
// the raw read answered first with an answer that decides the request; the probe is then stopped.
func (p *Proxy) rootProbeRace(ctx context.Context, raw *rawBareRead, probe func(context.Context) string) (verdict string, rawDecides bool) {
	if raw == nil {
		return probe(ctx), false
	}
	pctx, cancel := context.WithCancel(ctx)
	defer cancel()
	verdicts := make(chan string, 1)
	go func() {
		defer func() {
			if v := recover(); v != nil {
				verdicts <- rootNotRoot // the raw evaluator answers; the panic value can hold query text, so it is not logged
			}
		}()
		verdicts <- probe(pctx)
	}()
	select {
	case v := <-verdicts:
		return v, false
	case <-raw.done:
		if raw.rawReadDecides() {
			cancel()
			<-verdicts
			return "", true
		}
		return <-verdicts, false
	}
}
