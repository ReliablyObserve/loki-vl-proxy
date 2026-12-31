package proxy

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// Settled steps: the answers of the window evaluator (proxyManualRangeMetricRange)
// are kept per evaluation time, and a query_range request whose window moved
// (a dashboard refresh, a re-run moved back) evaluates only the steps it does
// not hold. Loki's results cache does the same with its query_range answers:
// extents of the response per split, the missing part evaluated and merged by
// series labels, nothing newer than max_cache_freshness_per_query (Loki's
// configuration reference, https://grafana.com/docs/loki/latest/configure/;
// registry quality/unwrap-query-range-extent-cache).
//
// It is exact because a step's sample is a function of the lines in its
// window (t-range, t] alone (registry semantics/stddev-stdvar-over-time-range-window), and every
// aggregation the evaluator and handleQueryRange apply after the window works
// per step (topk, the folds, label_replace). A step is kept only once its
// window is older than -query-range-freshness, in the response cache tiers
// (memory, disk, peers) under the tenant's scope, for
// -query-range-extent-cache-ttl counted from its oldest evaluation, the same
// rules as the VictoriaLogs buckets of the stats extent cache. A merged answer
// is written exactly as the evaluator writes the whole window: the envelope
// and the series order of its own answers (checked on every answer that is
// kept), Loki's series limit and the response size limit on the merged
// answer. Anything else (an error, a header, an answer of another route, an
// order the merge cannot reproduce) evaluates the whole window as before.
// A kept step expires with the oldest VictoriaLogs bucket it was evaluated
// from, so a late line is not hidden longer than the buckets' own TTL.

// queryStepsKeyPrefix versions the stored steps.
const queryStepsKeyPrefix = "query-steps:v1:"

// queryStepsRunKey carries the queryStepsRun of a request in its context.
type queryStepsRunKey struct{}

// queryStepsRun follows one evaluation of the window: armed while
// handleQueryRange dispatches it to the stats route, perStep once the window
// evaluator answered it. query, start and end name the request it belongs
// to, so a request it evaluates in turn (an operand) is not taken for it.
type queryStepsRun struct {
	parentSpan        time.Duration // original grid span for advisory projection hints only
	query, start, end string
	root              bool
	rows              bool // root, answered by the row evaluator (queryStepsGrid.rows)
	inner             bool // a missing range evaluated for the steps cache
	// kept is, in a missing range, the route of the window's kept steps ("" for none or several): the range's steps
	// merge with them only when evaluated by that route.
	kept           string
	mu             sync.Mutex
	armed, perStep bool
	// route names the evaluator's route (a window of another length may take
	// another, whose float sums can differ in their last bits): steps of
	// different routes are never merged. oldestRead is the oldest read of the
	// VictoriaLogs buckets the answer was evaluated from, unix ns.
	route      string
	oldestRead int64
	// lazyBody, when set, encodes the answer that was not written (identityLeafFold), for the steps to keep.
	lazyBody func() []byte
}

// foldsLeaf reports whether a without's leaf past the line ceiling is read folded in this run (identityLeafFold.streams):
// outside a missing range of the settled steps, and within one of a nested without whose every evaluator of its route
// writes each step alike (lower.NestedWithoutStepsExact). A moved window's missing range of a busy service may hold more
// inner series than the series limit (a series per line under a sum without): read unfolded, the handlers would answer
// it under their own route, which never merges with the kept steps, and the whole window would be read again.
func (run *queryStepsRun) foldsLeaf() bool {
	return run == nil || !run.inner || lower.NestedWithoutStepsExact(resolvedPlan(run.query))
}

// missingOf reports whether run evaluates a missing range of a window whose kept steps route evaluated.
func (run *queryStepsRun) missingOf(route string) bool {
	return run != nil && run.inner && route != "" && run.kept == route
}

// besideStepsRunKey holds the run askUnflagged gives the handlers' answer asked beside a nested without's line count
// (identityWithoutHandlersRequest).
type besideStepsRunKey struct{}

// besideStepsRequest is r with the run besideStepsRunKey holds as its own, when there is one: the handlers' request
// then answers without the settled steps (no read, no keep) and arms that run instead.
func besideStepsRequest(r *http.Request) *http.Request {
	run, _ := r.Context().Value(besideStepsRunKey{}).(*queryStepsRun)
	if run == nil {
		return r
	}
	run.query, run.start, run.end = r.FormValue("query"), r.FormValue("start"), r.FormValue("end")
	ctx := context.WithValue(context.WithValue(r.Context(), besideStepsRunKey{}, (*queryStepsRun)(nil)), queryStepsRunKey{}, run)
	return r.WithContext(ctx)
}

// armOn arms the steps run of r with run's route when run's answer was evaluated per step: the answer the run's
// request evaluated is written as r's, and kept as r's steps.
func (run *queryStepsRun) armOn(r *http.Request) {
	if run == nil || !run.evaluatedPerStep() {
		return
	}
	run.mu.Lock()
	route, readAt := run.route, run.oldestRead
	run.mu.Unlock()
	armCompleteQuerySteps(r, route, readAt)
}

func (run *queryStepsRun) owns(r *http.Request) bool {
	return run != nil && run.query == r.FormValue("query") && run.start == r.FormValue("start") && run.end == r.FormValue("end")
}

func (run *queryStepsRun) arm() {
	if run != nil {
		run.mu.Lock()
		run.armed = true
		run.mu.Unlock()
	}
}

// markQueryStepsEvaluated records that the window evaluator answers the
// request being dispatched.
func markQueryStepsEvaluated(ctx context.Context) {
	if run, _ := ctx.Value(queryStepsRunKey{}).(*queryStepsRun); run != nil {
		run.mu.Lock()
		if run.armed {
			run.perStep = true
		}
		run.mu.Unlock()
	}
}

// markQueryStepsRoute records the route the window evaluator answers by.
func markQueryStepsRoute(ctx context.Context, route string) {
	if run, _ := ctx.Value(queryStepsRunKey{}).(*queryStepsRun); run != nil {
		run.mu.Lock()
		if run.armed {
			if run.route != "" && run.route != route {
				route = "mixed"
			}
			run.route = route
		}
		run.mu.Unlock()
	}
}

// noteQueryStepsRead records that the request's answer reads VictoriaLogs
// buckets first read at readAt.
func noteQueryStepsRead(ctx context.Context, readAt int64) {
	if run, _ := ctx.Value(queryStepsRunKey{}).(*queryStepsRun); run != nil {
		run.mu.Lock()
		if run.oldestRead == 0 || readAt < run.oldestRead {
			run.oldestRead = readAt
		}
		run.mu.Unlock()
	}
}

func (run *queryStepsRun) evaluatedPerStep() bool {
	run.mu.Lock()
	defer run.mu.Unlock()
	return (!run.root || run.route == "root-buckets" || run.rows && run.route == "bare-rows") && run.perStep && run.route != "" && run.route != "mixed"
}

// stamp names f's route and headers next to its envelope, and dates it by the
// oldest bucket it was evaluated from.
func (run *queryStepsRun) stamp(f *statsExtentFragment, h http.Header) {
	run.mu.Lock()
	defer run.mu.Unlock()
	nosniff := ""
	if h.Get("X-Content-Type-Options") == "nosniff" {
		nosniff = "nosniff"
	}
	f.names = append(f.names, run.route, nosniff)
	if run.oldestRead > 0 && run.oldestRead < f.readAt {
		f.readAt = run.oldestRead
	}
}

// queryStepsSilentKey marks a request whose evaluation is recorded by the
// settled steps cache, not by the handler.
type queryStepsSilentKey struct{}

func withQueryStepsSilent(r *http.Request, run *queryStepsRun) *http.Request {
	if run == nil || !run.inner {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), queryStepsSilentKey{}, true))
}

func queryStepsSilent(ctx context.Context) bool {
	silent, _ := ctx.Value(queryStepsSilentKey{}).(bool)
	return silent
}

// queryStepsRunFor returns the run r is the evaluation of, nil for a request
// the steps cache did not start.
func queryStepsRunFor(r *http.Request) *queryStepsRun {
	run, _ := r.Context().Value(queryStepsRunKey{}).(*queryStepsRun)
	if run.owns(r) {
		return run
	}
	return nil
}

// armCompleteQuerySteps is called before the first write once the evaluator
// knows it can answer each step independently. An operand cannot arm its
// parent, and a window truncated by Drilldown cannot supply complete steps.
func armCompleteQuerySteps(r *http.Request, route string, readAt int64) {
	run := queryStepsRunFor(r)
	if run == nil {
		return
	}
	ctx := r.Context()
	if scope, _ := ctx.Value(seriesLimitScopeKey{}).(*seriesLimitScope); scope != nil && scope.truncated.Load() != 0 {
		return
	}
	run.arm()
	markQueryStepsEvaluated(ctx)
	markQueryStepsRoute(ctx, route)
	noteQueryStepsRead(ctx, readAt)
}

// queryStepsGrid is a request's evaluation grid: t_k = phase + k*step for k in
// [first, last].
type queryStepsGrid struct {
	step, phase int64
	first, last int64
	root        bool
	// rows marks a root sum the bucket merge does not answer (a filter after the parser, a window that is no multiple
	// of the grid): the evaluator reads the window's rows, and a step is the sum of the samples of its own window in
	// time order, the same number whichever request evaluated it.
	rows bool
}

func (g queryStepsGrid) at(k int64) int64 { return g.phase + k*g.step }

// queryStepsFor returns the grid and the key of a request whose settled steps
// can be kept, or false.
func (p *Proxy) queryStepsFor(r *http.Request, logqlQuery string) (queryStepsGrid, string, bool) {
	skip := func(reason string) (queryStepsGrid, string, bool) {
		if p.debugVLCallsHeader {
			p.debugSteps(r.Context(), "eligibility="+reason, "", nil)
		}
		p.observeInternalOperation(r.Context(), "query_steps_eligibility", reason, 0)
		return queryStepsGrid{}, "", false
	}
	if !p.queryRangeExtentCache || p.cache == nil || p.queryRangeExtentCacheTTL <= 0 || p.cache.MaxEntrySizeBytes() <= 0 {
		return skip("disabled")
	}
	// Native field histograms rank/cap over the whole request. Only the exact
	// ordered JSON evaluator can prove a complete per-step answer below.
	ordered, orderedOK := queryStepsOrderedJSON(logqlQuery)
	if isGrafanaDrilldownRequest(r) && (!orderedOK || ordered.isNativeDrilldownHistogram(r)) {
		return skip("drilldown_profile")
	}
	// Mixed pipelines outside the exact per-step evaluator may still probe
	// the request window to choose a parser.
	if (!orderedOK || !ordered.mixedParsers) && hasParserStage(logqlQuery, "json") && hasParserStage(logqlQuery, "logfmt") {
		return skip("mixed_parsers")
	}
	step, ok := parsePositiveStepDuration(r.FormValue("step"))
	if !ok || !queryStepsShape(logqlQuery, step) {
		return skip("shape")
	}
	startNs, okS := parseLokiTimeToUnixNano(r.FormValue("start"))
	endNs, okE := parseLokiTimeToUnixNano(r.FormValue("end"))
	if !okS || !okE || endNs < startNs {
		return skip("bounds")
	}
	g := queryStepsGrid{step: step.Nanoseconds()}
	g.phase = ((startNs % g.step) + g.step) % g.step
	// Points carry the evaluation time in seconds, maybe cut to whole seconds:
	// a step of four seconds or more, or a grid of whole seconds, names its
	// step unambiguously.
	if g.step < 4*int64(time.Second) && (g.step%int64(time.Second) != 0 || g.phase%int64(time.Second) != 0) {
		return skip("phase")
	}
	g.first = (startNs - g.phase) / g.step
	g.last = g.first + (endNs-startNs)/g.step
	sum := sha256.Sum256([]byte(p.queryStepsBaseKey(r, logqlQuery)))
	prefix := queryStepsKeyPrefix
	if !orderedOK {
		var rootSkip string
		if g.root, g.rows, prefix, rootSkip = p.queryStepsRootPrefix(r, logqlQuery, startNs, endNs, g.step, sum); rootSkip != "" {
			return skip(rootSkip)
		}
	}
	if orderedOK {
		// Older binaries do not enforce raw JSON's merged byte/sample bounds.
		// Keep these fragments out of their otherwise identical step keys.
		prefix += "ordered-json:v1:"
		if ordered.mixedParsers {
			// Older fragments learned serialized or length-prefixed label order.
			prefix += "mixed-label-order:v1:"
		}
	}
	return g, prefix + hex.EncodeToString(sum[:]) + ":" + strconv.FormatInt(g.phase, 10), true
}

// queryStepsRootPrefix says whether the request is a root extremum or sum over time whose settled steps are kept as such
// (root) and the key prefix they live under; skip names the eligibility exclusion when the root shape asks for a window
// that cannot be answered per step.
func (p *Proxy) queryStepsRootPrefix(r *http.Request, logqlQuery string, startNs, endNs, step int64, queryKey [sha256.Size]byte) (root, rows bool, prefix, skip string) {
	prefix = queryStepsKeyPrefix
	if !p.queryPlanLowering || (!hasParserStage(logqlQuery, "json") && !hasParserStage(logqlQuery, "logfmt")) {
		return false, false, prefix, ""
	}
	spec, ok := p.bareParserMetricSpec(p.labelsFor(r.Context()), logqlQuery)
	if !ok || !rootStepsAdmitted(spec, hasParserStage(logqlQuery, "json")) {
		return false, false, prefix, ""
	}
	_, _, _, root = p.rootWindowOf(r, time.Time{}, logqlQuery, spec, startNs, endNs, step)
	if !root {
		if rowsPrefix, ok := rootRowsSteps(spec); ok {
			return true, true, rowsPrefix, ""
		}
		return false, false, prefix, "root_window"
	}
	if rowsPrefix, ok := rootRowsSteps(spec); ok && p.rootRowsLearned(queryKey) {
		// The row evaluator answered a window of this query and step (rootRowsLearn): its settled steps are kept under
		// the rows key, whole windows and gaps alike, so a moved window reads only its gap.
		p.observeInternalOperation(r.Context(), "query_steps_root_rows", "used", 0)
		return true, true, rowsPrefix, ""
	}
	// Root extrema are independent of bucket partitioning. Keep them separate from generic steps and from peers
	// without the merged sample check.
	prefix += "root-extrema:v1:"
	if spec.funcName == "sum_over_time" {
		// A sum folds its buckets' partial sums in time order: the same number whichever request folded it, but not
		// independent of the bucket grid as an extremum is, so it is kept apart from the extrema.
		prefix = queryStepsKeyPrefix + "root-sum:v2:"
	}
	return true, false, prefix, ""
}

// rootRowsSteps is the key prefix of the settled steps of a root sum over time the row evaluator answers (the bucket
// merge does not): they are kept under a key of their own, and only when that evaluator answered them
// (evaluatedPerStep); a conversion error in a gap answers the whole window again (root_gap_error).
func rootRowsSteps(spec bareParserMetricCompatSpec) (string, bool) {
	if spec.funcName != "sum_over_time" {
		return "", false
	}
	return queryStepsKeyPrefix + "root-sum-rows:v1:", true
}

// rootStepsAdmitted names the root functions whose settled steps are kept: min and max over time, which are
// independent of the bucket partition, and sum over time, whose per-bucket sums the merge folds in time order from the
// first bucket of each step's window (mergeUnwrapBuckets), the same number whichever request evaluated the step. It
// excludes unit conversions and guarded filters whose error selection has not been verified across independently read
// gaps. After a logfmt parser only the sum is admitted: a logfmt min or max stays with the extremum read of the listed
// stats mechanism. Avg, first, last, stddev and stdvar over time are not admitted: their folds are not proven per step
// here.
func rootStepsAdmitted(spec bareParserMetricCompatSpec, json bool) bool {
	if spec.unwrapConv != "" || spec.guardedSelect != "" {
		return false
	}
	if spec.funcName == "sum_over_time" {
		return true
	}
	return json && (spec.funcName == "min_over_time" || spec.funcName == "max_over_time")
}

// queryStepsShape reports whether the window evaluator can answer query at
// step: a range aggregation, under vector aggregations, whose range is not the
// step (a tumbling window is VictoriaLogs' own bucket) and, for sum, avg, max
// and min over time with unwrap, longer than it; or a quantile or
// rate_counter, which the proxy evaluates at every range. Other queries skip
// the steps cache before any lookup.
func queryStepsShape(query string, step time.Duration) bool {
	if _, ok := queryStepsOrderedJSON(query); ok {
		return true // raw JSON evaluation also handles tumbling windows locally
	}
	if affectedOrderedJSONVectorQuery(query) {
		// Outer vector folds depend on the complete inner answer. Keep their
		// results out of generic fragments produced before ordered evaluation.
		return false
	}
	expr, err := parseLogQLExpr(noFlowCtx, query)
	if err != nil {
		return false
	}
	for {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		expr = agg.Inner
	}
	ra, ok := expr.(*logqlpkg.RangeAggregation)
	if !ok {
		return false
	}
	if ra.Op == logqlpkg.RangeQuantileOverTime || ra.Op == logqlpkg.RangeRateCounter {
		return true
	}
	window := ra.RangeDuration
	if window > 0 && window < step {
		// sum, avg, max and min over time with unwrap and a shorter range are
		// read from VictoriaLogs' step buckets (the phase filter and the
		// relabel, not the window evaluator).
		switch ra.Op {
		case logqlpkg.RangeSumOverTime, logqlpkg.RangeAvgOverTime, logqlpkg.RangeMaxOverTime, logqlpkg.RangeMinOverTime:
			if lq, ok := ra.Inner.(*logqlpkg.LogQuery); ok && hasUnwrapStage(lq) {
				return false
			}
		}
	}
	if window > 0 && window == step {
		// The logfmt series identity route reads its tumbling windows by rows, not as VictoriaLogs' buckets alone (the
		// rows its screen marks), and answers each step from its own window: its answers are kept per step too
		// (armCompleteQuerySteps), and so are the folded answers of a without aggregation over it. Explore's $__auto range is
		// the step.
		plan := resolvedPlan(query)
		return lower.RootLogfmtIdentity(plan) || lower.WithoutOverLogfmtIdentity(plan)
	}
	return window > 0
}

// Keep the first extension to direct count/rate plans. Transforms, native
// reroutes and other evaluators retain their existing admission rules.
func queryStepsOrderedJSON(query string) (*orderedJSONMetricPlan, bool) {
	plan, ok := compileOrderedJSONMetric(query)
	return plan, ok && plan.parser == "json" && plan.withoutJSON == "" &&
		(plan.function == "count_over_time" || plan.function == "rate")
}

// queryStepsBaseKey is the response cache key of a request with its window
// left out: the query, the step and everything else that shapes the answer.
func (p *Proxy) queryStepsBaseKey(r *http.Request, logqlQuery string) string {
	return p.queryStepsBaseKeyNamed(r, logqlQuery, true)
}

// queryStepsBaseKeyNamed is queryStepsBaseKey, without the stream label names when named is false
// (queryRangeCacheKeyNamed).
func (p *Proxy) queryStepsBaseKeyNamed(r *http.Request, logqlQuery string, named bool) string {
	clone := r.Clone(r.Context())
	_ = clone.ParseForm()
	form := url.Values{}
	for k, v := range clone.Form {
		form[k] = v
	}
	form.Del("start")
	form.Del("end")
	clone.Form = form
	return p.queryRangeCacheKeyNamed(clone, logqlQuery, named)
}

// queryStepsExtent is the stats extent request the steps of a grid are stored
// under: one entry per split, as the stats extent cache splits its buckets.
func queryStepsExtent(g queryStepsGrid, key string) *statsExtentRequest {
	return &statsExtentRequest{step: g.step, offset: -g.phase, first: g.first, last: g.last,
		chunk: max(int64(statsExtentSplit)/g.step, statsExtentMinChunkBuckets), key: key}
}

// serveQueryRangeSteps answers a request from settled steps and the
// evaluation of the steps missing, and reports true; or it reports false and
// returns the writer and request the evaluation of the whole window goes
// through, with after to call once it is written: the window's settled steps
// are then kept.
func (p *Proxy) serveQueryRangeSteps(w http.ResponseWriter, r *http.Request, logqlQuery, responseKey string, began time.Time) (served bool, outW http.ResponseWriter, outR *http.Request, after func()) {
	grid, key, ok := p.queryStepsFor(r, logqlQuery)
	if !ok {
		return false, w, r, nil
	}
	req := queryStepsExtent(grid, key)
	horizon := cache.Now().Add(-p.queryRangeFreshness).UnixNano()
	lastStored := statsExtentFloorDiv(horizon-grid.phase, grid.step)
	var chunks map[int64]*statsExtentChunk
	if lastStored >= grid.first {
		chunks = p.loadStatsExtentChunks(r.Context(), req, lastStored)
	}
	var covered [][2]int64
	for _, c := range chunks {
		if from, to := max(c.from, grid.first), statsExtentMin(c.to, grid.last); from <= to {
			covered = append(covered, [2]int64{from, to})
		}
	}
	gaps := statsExtentGaps(grid.first, grid.last, covered)
	if len(gaps) > statsExtentMaxGaps {
		gaps = [][2]int64{{gaps[0][0], gaps[len(gaps)-1][1]}}
	}
	whole := func(outcome, reason string) (bool, http.ResponseWriter, *http.Request, func()) {
		w, r, after := p.queryStepsWhole(w, r, outcome, began, grid, req, lastStored, chunks)
		if p.debugVLCallsHeader {
			events := "cache=" + outcome
			if reason != "" {
				events += ",fallback=" + reason
			}
			p.debugSteps(r.Context(), events, "", queryStepsRunFor(r))
		}
		return false, w, r, after
	}
	if len(gaps) == 1 && gaps[0] == [2]int64{grid.first, grid.last} {
		p.logQueryStepsDecision(r.Context(), "miss", grid, gaps, 0)
		return whole("miss", "")
	}
	if queryStepsChunksRoute(chunks) == logfmtIdentityWithoutLinesStepsRoute {
		// A busy sum without's steps merge only with steps of its own route, which the window of a few missing steps
		// does not take (under the line ceiling it takes the stats route), so they are not evaluated apart: the
		// window's line read reads the same missing minutes past its kept buckets (identity_fold_hours).
		p.logQueryStepsDecision(r.Context(), "route_pinned", grid, gaps, 0)
		return whole("fallback", "route_pinned")
	}
	if grid.root && p.queryStepsGapsOversize(r, chunks, gaps) {
		// The gaps' answers are held whole and would pass the operand bound (-binary-metric-max-operand-samples): each
		// would answer that bound's 400 after its read, and the whole window would be read again below.
		p.logQueryStepsDecision(r.Context(), "gap_oversize", grid, gaps, 0)
		return whole("fallback", "root_gap_oversize")
	}
	// A nested without's missing ranges are evaluated one after another: ranges of one length share the route's
	// verdict of that window length (identityWithoutMemoKey), so the later one reads the verdict the earlier kept
	// instead of counting its lines again beside it, and the reads a refresh sends do not depend on which ends first.
	serial := lower.NestedWithoutStepsExact(resolvedPlan(logqlQuery)) // the plan's choice of that route
	fragments, failed, complete := p.evaluateQueryStepsGaps(r, grid, gaps, w.Header(), serial, queryStepsChunksRoute(chunks))
	if failed != nil && grid.root {
		// A conversion error names a line from the original window.
		return whole("fallback", "root_gap_error")
	}
	if failed != nil {
		// The missing steps fail: their answer is the request's.
		for k, v := range failed.header {
			w.Header()[k] = v
		}
		p.debugSteps(r.Context(), "cache=error", "", nil)
		w.WriteHeader(failed.code)
		_, _ = w.Write(failed.body)
		p.recordQueryStepsRequest(r, logqlQuery, failed.code, began, "error")
		return true, w, r, nil
	}
	if !complete {
		p.logQueryStepsDecision(r.Context(), "gap_not_mergeable", grid, gaps, 0)
		return whole("fallback", "gap_not_mergeable")
	}
	pieces := make([]*statsExtentFragment, 0, len(chunks)+len(fragments))
	for _, c := range chunks {
		for _, rg := range statsExtentGaps(max(c.from, grid.first), statsExtentMin(c.to, grid.last), slices.Clone(gaps)) {
			pieces = append(pieces, c.slice(rg[0], rg[1]))
		}
	}
	pieces = append(pieces, fragments...)
	body, held, ok := p.renderQueryStepsHeld(r.Context(), key, pieces, fragments)
	defer p.queryStepsRelease(held)
	if !ok {
		p.logQueryStepsDecision(r.Context(), "merge_rejected", grid, gaps, 0)
		return whole("fallback", "merge_rejected")
	}
	outcome := "partial"
	if len(fragments) == 0 {
		outcome = "hit"
	}
	if p.debugVLCallsHeader {
		p.debugSteps(r.Context(), "cache="+outcome, pieces[0].names[2], nil)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	_, _ = w.Write(body)
	// An answer above the buffered limit is not copied into the answer cache (the copy would evict its neighbours).
	if _, ranked := parseInstantMetricPostAggQuery(logqlQuery); responseKey != "" && !ranked && held == 0 {
		// As the evaluation of the whole window would (handleQueryRange keeps
		// the answers of its main dispatch, not of the ranked one). The body was written for this request alone and is
		// not changed after this: the entry keeps it as it is.
		p.setLocalReadCacheWithTTL(responseKey, body, 5*time.Minute)
	}
	p.storeOffRequestPath(func() { p.storeQuerySteps(req, key, lastStored, chunks, fragments) })

	p.logQueryStepsDecision(r.Context(), outcome, grid, gaps, len(body))
	p.recordQueryStepsRequest(r, logqlQuery, http.StatusOK, began, outcome)
	return true, w, r, nil
}

// queryStepsWhole returns the writer and request the evaluation of the whole
// window goes through, and the function that keeps its settled steps once it
// is written.
func (p *Proxy) queryStepsWhole(w http.ResponseWriter, r *http.Request, outcome string, began time.Time, grid queryStepsGrid, req *statsExtentRequest, lastStored int64, chunks map[int64]*statsExtentChunk) (http.ResponseWriter, *http.Request, func()) {
	run := &queryStepsRun{root: grid.root, rows: grid.rows, query: r.FormValue("query"), start: r.FormValue("start"), end: r.FormValue("end")}
	tee := &queryStepsTee{ResponseWriter: w, limit: p.limits().BufferedBackendBodyBytes, p: p, before: headerNames(w.Header()), run: run}
	r = r.WithContext(context.WithValue(r.Context(), queryStepsRunKey{}, run))
	return tee, r, func() {
		stored := false
		defer func() {
			if !stored {
				p.queryStepsRelease(tee.held) // nothing keeps the copy: its share of the oversize budget is free again
			}
		}()
		code := tee.code
		if code == 0 {
			code = http.StatusOK
		}
		if r.Context().Err() != nil || code != http.StatusOK || tee.over || !run.evaluatedPerStep() || !tee.onlyJSONHeader() {
			reason := "evaluator"
			switch {
			case r.Context().Err() != nil:
				reason = "canceled"
			case code != http.StatusOK:
				reason = "error"
			case !run.evaluatedPerStep():
				reason = "evaluator"
			case tee.over && tee.budget:
				reason = "budget"
			case tee.over:
				reason = "oversize"
			case !tee.onlyJSONHeader():
				reason = "headers"
			}
			p.observeInternalOperation(r.Context(), "query_steps_admission", reason, 0)
			p.observeInternalOperation(r.Context(), "query_steps_cache", outcome, time.Since(began))
			return
		}
		body, header := tee.buf.Bytes(), tee.sent.Clone()
		stored = true
		lazy := run.lazyBody
		p.storeOffRequestPath(func() {
			defer p.queryStepsRelease(tee.held) // the copy goes with the store
			stored := "unreadable"
			if lazy != nil {
				if body = lazy(); tee.limit > 0 && len(body) > tee.limit {
					body = nil
				}
			}
			if f, ok := parseQueryStepsAnswer(body, grid, grid.first, grid.last); ok {
				run.stamp(f, header)
				p.storeQuerySteps(req, req.key, lastStored, chunks, []*statsExtentFragment{f})
				stored = "stored"
			}
			p.observeInternalOperation(context.Background(), "query_steps_cache", stored, 0)
		})
		p.observeInternalOperation(r.Context(), "query_steps_cache", outcome, time.Since(began))
	}
}

// Numeric work bounds and fixed outcomes are sufficient to correlate a debug
// request with backend reads. Never log query text, labels, auth or cache keys.
func (p *Proxy) logQueryStepsDecision(ctx context.Context, outcome string, grid queryStepsGrid, gaps [][2]int64, bytes int) {
	missing := int64(0)
	for _, gap := range gaps {
		missing += gap[1] - gap[0] + 1
	}
	p.log.DebugContext(ctx, "query_steps_cache", "outcome", outcome, "total_steps", grid.last-grid.first+1, "missing_steps", missing, "missing_ranges", len(gaps), "response_bytes", bytes)
}

// evaluateQueryStepsGaps evaluates the missing ranges (each is a request of
// its own, and together they take no more of the backend than the whole window
// would). A moved window misses two (its old edge and the fresh steps), so
// ranges shorter than -backend-heavy-query-min-range are evaluated at the same
// time; a heavy one goes one after another, so the request never holds more
// than the one heavy slot its whole window would; with serial every range goes
// one after another. It returns their steps, or the first answer that failed,
// or complete false when one cannot be merged.
func (p *Proxy) evaluateQueryStepsGaps(r *http.Request, grid queryStepsGrid, gaps [][2]int64, base http.Header, serial bool, kept string) (fragments []*statsExtentFragment, failed *bufferedResponseWriter, complete bool) {
	fragments = make([]*statsExtentFragment, 0, len(gaps))
	answers := make([]*bufferedResponseWriter, len(gaps))
	runs := make([]*queryStepsRun, len(gaps))
	if len(gaps) > 1 && !serial && p.queryStepsGapsLight(r, grid, gaps) {
		var wg sync.WaitGroup
		for i, gap := range gaps {
			wg.Add(1)
			go func() {
				defer wg.Done()
				answers[i], runs[i] = p.evaluateQuerySteps(r, grid, gap, base, kept)
			}()
		}
		wg.Wait()
	}
	for i, gap := range gaps {
		answer, run := answers[i], runs[i]
		if answer == nil {
			answer, run = p.evaluateQuerySteps(r, grid, gap, base, kept)
		}
		if answer.code != http.StatusOK {
			return nil, answer, false
		}
		if !run.evaluatedPerStep() || !onlyJSONHeader(answer.header, headerNames(base)) {
			return nil, nil, false
		}
		f, ok := parseQueryStepsAnswer(answer.body, grid, gap[0], gap[1])
		if !ok {
			return nil, nil, false
		}
		run.stamp(f, answer.header)
		fragments = append(fragments, f)
	}
	return fragments, nil, true
}

// queryStepsChunksRoute is the route the kept steps were evaluated by ("" for none, or steps of several routes).
func queryStepsChunksRoute(chunks map[int64]*statsExtentChunk) string {
	route := ""
	for _, c := range chunks {
		if len(c.names) < 3 || route != "" && c.names[2] != route {
			return ""
		}
		route = c.names[2]
	}
	return route
}

// queryStepsGapsOversize reports whether the missing steps would answer more samples than an answer held whole may hold
// (-binary-metric-max-operand-samples, limit_resolver.go): the series live at the last stored step of the newest chunk,
// each with a sample per missing step. A gap whose answer cannot be held ends in that bound's 400 and the whole window
// is evaluated again, so the gaps are not asked.
func (p *Proxy) queryStepsGapsOversize(r *http.Request, chunks map[int64]*statsExtentChunk, gaps [][2]int64) bool {
	limit := requestBoundsFrom(r.Context()).Value(limitspec.BinaryOperandSamples)
	if limit <= 0 || len(chunks) == 0 {
		return false
	}
	live := int64(0)
	for _, c := range chunks {
		n := int64(0)
		for _, series := range c.series {
			if len(statsExtentPointsWithin(series.points, c.to, c.to)) > 0 {
				n++
			}
		}
		live = max(live, n)
	}
	steps := int64(0)
	for _, gap := range gaps {
		steps += gap[1] - gap[0] + 1
	}
	return live*steps > limit
}

// queryStepsGapsLight reports whether every missing range reads less than
// -backend-heavy-query-min-range from VictoriaLogs (its steps plus the range
// of the query's window), so none takes a heavy-query slot.
func (p *Proxy) queryStepsGapsLight(r *http.Request, grid queryStepsGrid, gaps [][2]int64) bool {
	if p.heavyQueryLimiter == nil {
		return true
	}
	window, ok := queryStepsWindow(r.FormValue("query"))
	if !ok {
		return false
	}
	for _, gap := range gaps {
		if time.Duration(grid.at(gap[1])-grid.at(gap[0]))+window >= p.backendHeavyQueryMinRange {
			return false
		}
	}
	return true
}

// queryStepsWindow is the range of the range aggregation of a query the
// steps cache keeps (queryStepsShape).
func queryStepsWindow(query string) (time.Duration, bool) {
	expr, err := parseLogQLExpr(noFlowCtx, query)
	if err != nil {
		return 0, false
	}
	for {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		expr = agg.Inner
	}
	ra, ok := expr.(*logqlpkg.RangeAggregation)
	if !ok {
		return 0, false
	}
	window := ra.RangeDuration
	return window, window > 0
}

func (p *Proxy) recordQueryStepsRequest(r *http.Request, logqlQuery string, code int, began time.Time, outcome string) {
	elapsed := time.Since(began)
	p.observeInternalOperation(r.Context(), "query_steps_cache", outcome, elapsed)
	p.recordRangeRequest(r.Context(), "query_range", code, elapsed)
	p.queryTracker.Record("query_range", logqlQuery, elapsed, code >= 400)
}

// evaluateQuerySteps evaluates the steps [gap[0], gap[1]] of r through the
// handler, with the run that followed the evaluation. The answer starts with
// the headers base holds (the real writer's, set by the middleware before the
// handler ran), so a step carries the same headers as a window evaluated whole.
func (p *Proxy) evaluateQuerySteps(r *http.Request, grid queryStepsGrid, gap [2]int64, base http.Header, kept string) (*bufferedResponseWriter, *queryStepsRun) {
	child := r.Clone(r.Context())
	_ = child.ParseForm()
	form := url.Values{}
	for k, v := range child.Form {
		form[k] = slices.Clone(v)
	}
	start, end := strconv.FormatInt(grid.at(gap[0]), 10), strconv.FormatInt(grid.at(gap[1]), 10)
	form.Set("start", start)
	form.Set("end", end)
	child.Form = form
	child.URL.RawQuery = form.Encode()
	run := &queryStepsRun{root: grid.root, rows: grid.rows, parentSpan: time.Duration(grid.at(grid.last) - grid.at(grid.first)), query: form.Get("query"), start: start, end: end, inner: true, kept: kept}
	child = child.WithContext(context.WithValue(child.Context(), queryStepsRunKey{}, run))
	out := &bufferedResponseWriter{header: base.Clone()}
	if out.header == nil {
		out.header = make(http.Header)
	}
	p.handleQueryRange(out, child)
	if out.code == 0 {
		out.code = http.StatusOK
	}
	return out, run
}

// storeOffRequestPath runs store in the background when a store slot is free
// and at once otherwise: a kept answer is never dropped under load.
func (p *Proxy) storeOffRequestPath(store func()) {
	if p.storesHeldUntilWait {
		p.statsExtentStores.hold(store)
		return
	}
	if p.storesOnRequestPath || !p.statsExtentStores.start() {
		store()
		return
	}
	go func() {
		defer p.statsExtentStores.done()
		store()
	}()
}

// storeQuerySteps keeps the steps of fragments up to lastStored, merged with
// the entries they extend.
func (p *Proxy) storeQuerySteps(req *statsExtentRequest, key string, lastStored int64, chunks map[int64]*statsExtentChunk, fragments []*statsExtentFragment) {
	if len(fragments) == 0 {
		return
	}
	if chunks == nil {
		chunks = map[int64]*statsExtentChunk{}
	}
	p.storeStatsExtentChunks(req, lastStored, chunks, fragments)
	for _, f := range fragments {
		p.storeQueryStepsOrder(key, f)
	}
}

// storeQueryStepsOrder keeps the order of the series, learned from an answer that has several. Prometheus' label order
// is kept under a key of its own: a binary that knows only the first two orders reads :order, and finds no order it
// does not know.
func (p *Proxy) storeQueryStepsOrder(key string, f *statsExtentFragment) {
	if len(f.series) < 2 || f.names[2] == mixedRawStepsRoute {
		return
	}
	orders := queryStepsOrders(f)
	p.cache.SetWithTTL(key+":order", []byte(strconv.Itoa(orders&^queryStepsOrderPrometheus)), p.queryRangeExtentCacheTTL)
	p.cache.SetWithTTL(key+":order-labels", []byte(strconv.Itoa(orders&queryStepsOrderPrometheus)), p.queryRangeExtentCacheTTL)
}

// Series orders the evaluator writes: by canonicalLabelsKey (the series map
// key of the window builders), by the key of a typed fold (typedBody.fold),
// and by Prometheus' label order, Loki's (the ordered JSON evaluator's,
// buildOrderedJSONMetric).
const (
	queryStepsOrderLabels = 1 << iota
	queryStepsOrderFold
	queryStepsOrderPrometheus
)

type queryStepsSeriesKeys struct {
	labels, fold string
	prom         [][2]string // the label pairs, sorted by name (compareQueryStepsLabels)
}

func queryStepsKeysOf(metric []byte) (queryStepsSeriesKeys, bool) {
	if keys, ok := queryStepsKeysOfFlat(metric); ok {
		return keys, true
	}
	var m map[string]string
	if err := json.Unmarshal(metric, &m); err != nil {
		return queryStepsSeriesKeys{}, false
	}
	pairs := make([][2]string, 0, len(m))
	for name, value := range m {
		pairs = append(pairs, [2]string{name, value})
	}
	slices.SortFunc(pairs, func(a, b [2]string) int { return strings.Compare(a[0], b[0]) })
	return queryStepsKeysOfSorted(pairs), true
}

// queryStepsKeysOfSorted is the keys of the labels pairs holds, sorted by name, each name once.
func queryStepsKeysOfSorted(pairs [][2]string) queryStepsSeriesKeys {
	var fold strings.Builder
	for _, pair := range pairs {
		fold.WriteString(strconv.Itoa(len(pair[0])))
		fold.WriteByte(':')
		fold.WriteString(pair[0])
		fold.WriteByte('=')
		fold.WriteString(strconv.Itoa(len(pair[1])))
		fold.WriteByte(':')
		fold.WriteString(pair[1])
		fold.WriteByte(';')
	}
	// Prometheus' order compares the labels name by name (compareQueryStepsLabels): its own copy of the sorted pairs,
	// which may stand in the caller's buffer.
	return queryStepsSeriesKeys{labels: canonicalLabelsKeyOfSorted(pairs), fold: fold.String(), prom: slices.Clone(pairs)}
}

// queryStepsKeysOfFlat reads the keys of a metric written as the proxy writes one: valid UTF-8, an object of
// string values with no escape, no control byte, no blank and no name twice. It reports false for any other text,
// which json.Unmarshal reads instead (queryStepsKeysOf), so the keys are the same either way
// (FuzzQueryStepsKeysOfFlat).
func queryStepsKeysOfFlat(metric []byte) (queryStepsSeriesKeys, bool) {
	if len(metric) < 2 || metric[0] != '{' || metric[len(metric)-1] != '}' || !utf8.Valid(metric) {
		return queryStepsSeriesKeys{}, false
	}
	// The names and values are pieces of one copy of the text.
	rest := string(metric[1 : len(metric)-1])
	var buf [16][2]string
	pairs := buf[:0]
	sorted := true
	for rest != "" {
		name, after, ok := queryStepsPlainString(rest)
		if !ok || after == "" || after[0] != ':' {
			return queryStepsSeriesKeys{}, false
		}
		value, after, ok := queryStepsPlainString(after[1:])
		if !ok {
			return queryStepsSeriesKeys{}, false
		}
		if n := len(pairs); n > 0 && pairs[n-1][0] >= name {
			sorted = false
		}
		pairs = append(pairs, [2]string{name, value})
		if after == "" {
			break
		}
		if after[0] != ',' || len(after) == 1 {
			return queryStepsSeriesKeys{}, false
		}
		rest = after[1:]
	}
	if !sorted {
		slices.SortFunc(pairs, func(a, b [2]string) int { return strings.Compare(a[0], b[0]) })
		for i := 1; i < len(pairs); i++ {
			if pairs[i-1][0] == pairs[i][0] {
				return queryStepsSeriesKeys{}, false // a name twice: json.Unmarshal's rule decides
			}
		}
	}
	return queryStepsKeysOfSorted(pairs), true
}

// queryStepsPlainString reads the JSON string s starts with when it holds no escape and no control byte: its text
// and what follows it.
func queryStepsPlainString(s string) (text, rest string, ok bool) {
	if s == "" || s[0] != '"' {
		return "", "", false
	}
	for i := 1; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"':
			return s[1:i], s[i+1:], true
		case c == '\\' || c < 0x20:
			return "", "", false
		}
	}
	return "", "", false
}

// queryStepsOrders returns the orders the series of f are written in.
func queryStepsOrders(f *statsExtentFragment) int {
	rules := queryStepsOrderLabels | queryStepsOrderFold | queryStepsOrderPrometheus
	var prev queryStepsSeriesKeys
	for i, series := range f.series {
		keys, ok := queryStepsKeysOf(series.metric)
		if !ok {
			return 0
		}
		if i > 0 {
			if prev.labels >= keys.labels {
				rules &^= queryStepsOrderLabels
			}
			if prev.fold >= keys.fold {
				rules &^= queryStepsOrderFold
			}
			if compareQueryStepsLabels(prev.prom, keys.prom) >= 0 {
				rules &^= queryStepsOrderPrometheus
			}
		}
		prev = keys
	}
	return rules
}

// listedLogfmtStepsRoute is the route of the listed logfmt reads (listedLogfmtUnwrapPlan). Its evaluator writes one
// envelope whatever the window holds, so pieces that hold no series merge into its empty answer
// (TestListedLogfmtStepsMatchTheWholeWindow).
const listedLogfmtStepsRoute = "listed-logfmt-unwrap"

// mixedRawStepsRoute certifies the ordered evaluator's Prometheus label order.
const mixedRawStepsRoute = "ordered-mixed-raw"

func orderMixedQuerySteps(series []*statsExtentSeries) bool {
	keys := make(map[*statsExtentSeries]orderedLabelSet, len(series))
	for _, s := range series {
		var labels map[string]string
		if json.Unmarshal(s.metric, &labels) != nil {
			return false
		}
		keys[s] = prepareLabelOrder(labels)
	}
	slices.SortFunc(series, func(a, b *statsExtentSeries) int { return keys[a].compare(keys[b]) })
	return true
}

// renderQueryStepsHeld writes the merged answer of pieces in the envelope and the series order of the evaluator's own
// answers, or reports false. The caller keeps the body until it is written: of an answer above
// -backend-max-buffered-response-bytes it holds the bytes beyond it from the oversize budget (queryStepsReserve),
// held of them, and the caller releases them with queryStepsRelease once the body is gone. An answer that does not
// get them is not merged (the whole window is evaluated, as when the steps never held it).
func (p *Proxy) renderQueryStepsHeld(ctx context.Context, key string, pieces, fresh []*statsExtentFragment) (body []byte, held int64, ok bool) {
	names, order, keys, ok := mergeQuerySteps(pieces)
	if !ok || !queryStepsMergeable(names, len(order)) {
		return nil, 0, false
	}
	if limit := p.requestQueryLimits(ctx).MaxQuerySeries; limit > 0 && len(order) > limit {
		return nil, 0, false // Loki's series limit applies to the whole window
	}
	switch names[2] {
	case mixedRawStepsRoute:
		ok = orderMixedQuerySteps(order)
	case logfmtIdentityWithoutNestedStepsRoute:
		// Its evaluators write Loki's matrix whatever window they fold, so the merged series stand in Prometheus'
		// label order, not in an order learned from the answers: a few series may stand alike in the label, fold and
		// key text orders, which then disagree on the merged window (a series of a moved window's fresh steps).
		order = orderQueryStepsPrometheus(order, keys)
	default:
		order, ok = p.orderQuerySteps(ctx, key, order, keys, fresh)
	}
	if !ok {
		return nil, 0, false
	}
	raw := names[2] == "ordered-json-raw" || names[2] == mixedRawStepsRoute
	buffered := p.limits().BufferedBackendBodyBytes
	limit := buffered
	if limit <= 0 {
		limit = int(^uint(0) >> 1)
	} else if oversize := p.limits().QueryStepsOversizeBytes; oversize > 0 && limit <= int(^uint(0)>>1)-oversize {
		limit += oversize // the size check below; the part above buffered is paid from the oversize budget
	}
	if raw && p.orderedJSONMetricMaxBytes() < int64(limit) {
		limit = int(p.orderedJSONMetricMaxBytes())
	}
	size, ok := p.queryStepsMergedSize(ctx, names, order, raw, limit)
	if !ok {
		return nil, 0, false
	}
	if buffered > 0 && size > buffered {
		held = int64(size - buffered)
		if !p.queryStepsReserve(held) {
			return nil, 0, false
		}
	}
	out := make([]byte, 0, size)
	out = append(out, names[0]...)
	for i, s := range order {
		out = appendQueryStepsSeries(out, i, s)
	}
	return append(out, names[1]...), held, true
}

// queryStepsMergedSize is the encoded size of the merged answer of order in the envelope names, or false when it is
// above limit, a piece overlaps, or a bound of the request (raw samples, root series and samples) says no.
func (p *Proxy) queryStepsMergedSize(ctx context.Context, names []string, order []*statsExtentSeries, raw bool, limit int) (int, bool) {
	size, ok := queryStepsAddSize(0, len(names[0]), limit)
	if !ok {
		return 0, false
	}
	size, ok = queryStepsAddSize(size, len(names[1]), limit)
	if !ok {
		return 0, false
	}
	points := 0
	if names[2] == "root-buckets" {
		var samples int64
		for _, s := range order {
			samples += int64(len(s.points))
		}
		if !p.rootAlikeSeriesBound(ctx, len(order)) || requestBoundsFrom(ctx).Check(limitspec.BinaryOutputSamples, samples) != nil {
			return 0, false
		}
	}
	for _, s := range order {
		if raw {
			points += len(s.points)
			if int64(points) > p.maxMetricSamples() {
				return 0, false
			}
		}
		if byBucket := func(a, b statsExtentPoint) int { return cmp.Compare(a.k, b.k) }; !slices.IsSortedFunc(s.points, byBucket) {
			slices.SortStableFunc(s.points, byBucket)
		}
		size, ok = queryStepsAddSize(size, len(s.metric), limit)
		if !ok {
			return 0, false
		}
		size, ok = queryStepsAddSize(size, len(`{"metric":,"values":[]},`), limit)
		if !ok {
			return 0, false
		}
		for i, point := range s.points {
			if i > 0 && s.points[i-1].k == point.k {
				return 0, false // pieces that overlap
			}
			size, ok = queryStepsAddSize(size, len(point.raw), limit)
			if !ok {
				return 0, false
			}
			size, ok = queryStepsAddSize(size, 1, limit)
			if !ok {
				return 0, false
			}
		}
	}
	return size, true
}

// queryStepsReserve takes n bytes of the oversize budget: the answer bytes above -backend-max-buffered-response-bytes
// that the settled steps hold at once on this replica, as a copy being stored or a merged answer being written, at
// most -query-range-steps-oversize-bytes in all. It never waits: false means the budget is spent, and the caller does
// what it did before the budget existed (the steps of that answer are not kept; the answer itself is written as always).
func (p *Proxy) queryStepsReserve(n int64) bool {
	if p == nil || n < 0 {
		return false
	}
	limit := int64(p.limits().QueryStepsOversizeBytes)
	for {
		held := p.queryStepsHeld.Load()
		if n > limit-held {
			return false
		}
		if p.queryStepsHeld.CompareAndSwap(held, held+n) {
			return true
		}
	}
}

// queryStepsRelease gives n bytes back to the oversize budget.
func (p *Proxy) queryStepsRelease(n int64) {
	if p != nil && n > 0 {
		p.queryStepsHeld.Add(-n)
	}
}

// queryStepsMergeable reports whether merged pieces of a route (names) holding series series can be written back:
// pieces of no series only for the listed logfmt route, the evaluator of the others answers an empty window itself.
func queryStepsMergeable(names []string, series int) bool {
	if len(names) != 4 || names[2] == "" {
		return false
	}
	return series > 0 || names[2] == listedLogfmtStepsRoute
}

// queryStepsAddSize bounds every part before adding it, so a large response
// cannot wrap the preallocation size or evade the buffered-body limit.
func queryStepsAddSize(size, part, limit int) (int, bool) {
	if size < 0 || part < 0 || limit < 0 || size > limit || part > limit-size {
		return 0, false
	}
	return size + part, true
}

// mergeQuerySteps joins the series of pieces by their labels, in the order
// they come, with the keys of each merged series, or reports false when the
// pieces are answers of different routes or write a series two ways. A series
// is found again by its metric text, so its labels are read once, not once per
// piece.
func mergeQuerySteps(pieces []*statsExtentFragment) ([]string, []*statsExtentSeries, []queryStepsSeriesKeys, bool) {
	var names []string
	pieces = slices.Clone(pieces)
	slices.SortFunc(pieces, func(a, b *statsExtentFragment) int { return cmp.Compare(a.from, b.from) })
	// Each piece's series is looked up once (its place in order); the merged series' points are counted first and
	// gathered into one allocation each.
	type placed struct {
		at     int
		points []statsExtentPoint
	}
	total, widest := 0, 0
	for _, piece := range pieces {
		total, widest = total+len(piece.series), max(widest, len(piece.series))
	}
	merged := make(map[string]int, widest)
	order := make([]*statsExtentSeries, 0, widest)
	sizes := make([]int, 0, widest)
	all := make([]placed, 0, total)
	for _, piece := range pieces {
		if names == nil {
			names = piece.names
		} else if !slices.Equal(names, piece.names) {
			return nil, nil, nil, false // answers of different routes
		}
		for _, series := range piece.series {
			at, ok := merged[string(series.metric)]
			if !ok {
				at = len(order)
				merged[string(series.metric)] = at
				order = append(order, &statsExtentSeries{name: series.name, metric: series.metric})
				sizes = append(sizes, 0)
			}
			sizes[at] += len(series.points)
			all = append(all, placed{at: at, points: series.points})
		}
	}
	for i, m := range order {
		m.points = make([]statsExtentPoint, 0, sizes[i])
	}
	for _, a := range all {
		order[a.at].points = append(order[a.at].points, a.points...)
	}
	keys := make([]queryStepsSeriesKeys, len(order))
	seen := make(map[string]struct{}, len(order))
	for i, s := range order {
		k, ok := queryStepsKeysOf(s.metric)
		if !ok {
			return nil, nil, nil, false
		}
		if _, dup := seen[k.labels]; dup {
			return nil, nil, nil, false // one series written two ways
		}
		seen[k.labels] = struct{}{}
		keys[i] = k
	}
	return names, order, keys, true
}

// orderQuerySteps puts the merged series in the order the evaluator writes
// them: the orders its own answers with several series were written in (one
// kept per key, those of the fresh answers), all giving the same order here.
func (p *Proxy) orderQuerySteps(ctx context.Context, key string, order []*statsExtentSeries, orderKeys []queryStepsSeriesKeys, fresh []*statsExtentFragment) ([]*statsExtentSeries, bool) {
	if len(order) < 2 {
		return order, true
	}
	rules := queryStepsOrderLabels | queryStepsOrderFold | queryStepsOrderPrometheus
	known := false
	if raw, ok := p.cacheGet(ctx, p.cache, key+":order"); ok {
		if n, err := strconv.Atoi(string(raw)); err == nil {
			// An order learned without :order-labels (a binary that did not know Prometheus' order) allows it not.
			rules, known = n&^queryStepsOrderPrometheus, true
			if raw, ok := p.cacheGet(ctx, p.cache, key+":order-labels"); ok {
				if m, err := strconv.Atoi(string(raw)); err == nil {
					rules |= m & queryStepsOrderPrometheus
				}
			}
		}
	}
	for _, f := range fresh {
		if len(f.series) > 1 {
			rules &= queryStepsOrders(f)
			known = true
		}
	}
	if !known || rules == 0 {
		return nil, false
	}
	keys := make(map[*statsExtentSeries]queryStepsSeriesKeys, len(order))
	for i, s := range order {
		keys[s] = orderKeys[i]
	}
	compare := func(rule int, a, b *statsExtentSeries) int {
		switch rule {
		case queryStepsOrderLabels:
			return strings.Compare(keys[a].labels, keys[b].labels)
		case queryStepsOrderFold:
			return strings.Compare(keys[a].fold, keys[b].fold)
		}
		return compareQueryStepsLabels(keys[a].prom, keys[b].prom)
	}
	var sorted []*statsExtentSeries
	for _, rule := range []int{queryStepsOrderLabels, queryStepsOrderFold, queryStepsOrderPrometheus} {
		if rules&rule == 0 {
			continue
		}
		if sorted != nil && queryStepsStrictlyOrdered(sorted, func(a, b *statsExtentSeries) int { return compare(rule, a, b) }) {
			// The series already stand in this order too, each key once: sorting by it gives the same series again.
			continue
		}
		candidate := slices.Clone(order)
		sort.Slice(candidate, func(i, j int) bool { return compare(rule, candidate[i], candidate[j]) < 0 })
		if sorted != nil && !slices.Equal(sorted, candidate) {
			return nil, false // the orders the answers allow disagree here
		}
		sorted = candidate
	}
	return sorted, true
}

// orderQueryStepsPrometheus puts the merged series in Prometheus' label order (compareQueryStepsLabels), Loki's order of
// a matrix; keys are the series' keys, in the order of order.
func orderQueryStepsPrometheus(order []*statsExtentSeries, keys []queryStepsSeriesKeys) []*statsExtentSeries {
	at := make([]int, len(order))
	for i := range at {
		at[i] = i
	}
	slices.SortStableFunc(at, func(a, b int) int { return compareQueryStepsLabels(keys[a].prom, keys[b].prom) })
	out := make([]*statsExtentSeries, len(order))
	for i, j := range at {
		out[i] = order[j]
	}
	return out
}

// queryStepsStrictlyOrdered reports whether each series of s comes before the next one by compare, no two alike.
func queryStepsStrictlyOrdered(s []*statsExtentSeries, compare func(a, b *statsExtentSeries) int) bool {
	for i := 1; i < len(s); i++ {
		if compare(s[i-1], s[i]) >= 0 {
			return false
		}
	}
	return true
}

// compareQueryStepsLabels is Prometheus' labels.Compare over label pairs sorted by name, each name once: label by
// label, the name first and then the value, a shorter prefix first (orderedLabelSet's compare).
func compareQueryStepsLabels(a, b [][2]string) int {
	for i := 0; i < len(a) && i < len(b); i++ {
		if c := strings.Compare(a[i][0], b[i][0]); c != 0 {
			return c
		}
		if c := strings.Compare(a[i][1], b[i][1]); c != 0 {
			return c
		}
	}
	return len(a) - len(b)
}

func appendQueryStepsSeries(out []byte, i int, s *statsExtentSeries) []byte {
	if i > 0 {
		out = append(out, ',')
	}
	out = append(out, `{"metric":`...)
	out = append(out, s.metric...)
	out = append(out, `,"values":[`...)
	for k, point := range s.points {
		if k > 0 {
			out = append(out, ',')
		}
		out = append(out, point.raw...)
	}
	return append(out, "]}"...)
}

// parseQueryStepsAnswer takes a matrix answer apart into the steps [from, to]
// of grid: its envelope (names: the text before and after the series), its
// series as written and their points by step. It reports false when the
// answer is not exactly one it can write back.
func parseQueryStepsAnswer(body []byte, grid queryStepsGrid, from, to int64) (*statsExtentFragment, bool) {
	const head = `"result":[`
	at := bytes.Index(body, []byte(head))
	if at < 0 || !bytes.Contains(body[:at], []byte(`"status":"success"`)) && !bytes.Contains(body[at:], []byte(`"status":"success"`)) {
		return nil, false
	}
	s := &statsExtentScanner{b: body, i: at + len(head)}
	// Every point but a series' first follows a "],[", and every series starts with one point: the bound on the points.
	s.arena = make([]statsExtentPoint, 0, bytes.Count(body[s.i:], []byte("],["))+bytes.Count(body[s.i:], []byte(`"values":[`)))
	f := &statsExtentFragment{from: from, to: to, readAt: cache.Now().UnixNano()}
	prefix := string(body[:s.i])
	seen := map[string]bool{}
	for !s.at(']') {
		if len(f.series) > 0 && !s.eat(",") {
			return nil, false
		}
		series, ok := scanQueryStepsSeries(s, grid, from, to)
		if !ok || seen[string(series.metric)] {
			return nil, false
		}
		seen[string(series.metric)] = true
		series.name = prefix
		f.series = append(f.series, series)
	}
	f.names = []string{prefix, string(body[s.i:])}
	if !bytes.Contains([]byte(f.names[1]), []byte(`"matrix"`)) && !bytes.Contains([]byte(prefix), []byte(`"matrix"`)) {
		return nil, false
	}
	// The roundtrip must match this already-bounded body exactly. Reserve
	// its known size instead of repeatedly copying a growing answer buffer.
	out := make([]byte, 0, len(body))
	out = append(out, prefix...)
	for i, series := range f.series {
		out = appendQueryStepsSeries(out, i, series)
	}
	return f, bytes.Equal(append(out, f.names[1]...), body)
}

func scanQueryStepsSeries(s *statsExtentScanner, grid queryStepsGrid, from, to int64) (*statsExtentSeries, bool) {
	if !s.eat(`{"metric":`) || !s.at('{') {
		return nil, false
	}
	metricStart := s.i
	s.i++
	for !s.at('}') {
		if s.i > metricStart+1 && !s.eat(",") {
			return nil, false
		}
		if _, ok := s.str(); !ok || !s.eat(":") {
			return nil, false
		}
		if _, ok := s.str(); !ok {
			return nil, false
		}
	}
	s.i++
	series := &statsExtentSeries{metric: s.b[metricStart:s.i]}
	if !s.eat(`,"values":[`) {
		return nil, false
	}
	series.points = s.arenaRest()
	for !s.at(']') {
		if len(series.points) > 0 && !s.eat(",") {
			return nil, false
		}
		pointStart := s.i
		if !s.eat("[") {
			return nil, false
		}
		numStart := s.i
		for s.i < len(s.b) && strings.IndexByte("0123456789.", s.b[s.i]) >= 0 {
			s.i++
		}
		ns, ok := queryStepsSecondsToNanos(s.b[numStart:s.i])
		if !ok || !s.eat(",") {
			return nil, false
		}
		if _, ok := s.str(); !ok || !s.eat("]") {
			return nil, false
		}
		k := statsExtentFloorDiv(ns-grid.phase+grid.step/2, grid.step)
		if d := ns - grid.at(k); d <= -int64(time.Second) || d >= int64(time.Second) || k < from || k > to {
			return nil, false
		}
		if n := len(series.points); n > 0 && series.points[n-1].k >= k {
			return nil, false
		}
		series.points = append(series.points, statsExtentPoint{k: k, raw: s.b[pointStart:s.i]})
	}
	if !s.eat("]}") || len(series.points) == 0 {
		return nil, false
	}
	series.points = s.arenaTake(series.points)
	return series, true
}

// queryStepsSecondsToNanos reads a timestamp written in seconds, with up to
// nine decimals, exactly.
func queryStepsSecondsToNanos(text []byte) (int64, bool) {
	whole, frac, _ := bytes.Cut(text, []byte("."))
	if len(whole) == 0 || len(whole) > 11 || len(frac) > 9 {
		return 0, false
	}
	sec, err := strconv.ParseInt(string(whole), 10, 64)
	if err != nil {
		return 0, false
	}
	var nanos int64
	for i := 0; i < 9; i++ {
		nanos *= 10
		if i < len(frac) {
			if frac[i] < '0' || frac[i] > '9' {
				return 0, false
			}
			nanos += int64(frac[i] - '0')
		}
	}
	return sec*int64(time.Second) + nanos, true
}

// queryStepsTee passes an answer through and keeps a copy of it, up to limit
// bytes, with its status.
type queryStepsTee struct {
	http.ResponseWriter
	limit int
	// p holds the oversize budget (queryStepsReserve): the copy of an answer above limit takes its bytes beyond limit
	// from it, held bytes of them so far; an answer that does not get them is not copied (over, with budget set when
	// it was the budget that said no). A tee without p keeps up to limit bytes only.
	p      *Proxy
	held   int64
	budget bool
	buf    chunkedBody
	over   bool
	code   int
	before map[string]bool
	run    *queryStepsRun // nothing is copied of an answer the evaluator did not give
	// sent is the handler's headers at the moment it sent them: a writer
	// below the tee adds its own when the answer goes out (Content-Encoding,
	// Vary and Content-Length of a gzip client's response), and those are not
	// the evaluator's.
	sent http.Header
}

// recordFailure passes the error behind a failed answer to the writer below the tee, for a nested request's caller
// that decides on its type (failureRecorder).
func (t *queryStepsTee) recordFailure(err error) {
	if rec, ok := t.ResponseWriter.(failureRecorder); ok {
		rec.recordFailure(err)
	}
}

func (t *queryStepsTee) WriteHeader(code int) {
	if code < http.StatusBadRequest {
		t.Header().Set("Content-Type", "application/json")
	} else if t.Header().Get("Content-Type") == "" {
		t.Header().Set("Content-Type", "text/plain; charset=utf-8")
	}
	t.Header().Set("X-Content-Type-Options", "nosniff")
	if t.code == 0 {
		t.code = code
	}
	t.snapshot()
	t.ResponseWriter.WriteHeader(code)
}

func (t *queryStepsTee) snapshot() {
	if t.sent == nil {
		t.sent = t.ResponseWriter.Header().Clone()
	}
}

func (t *queryStepsTee) Write(b []byte) (int, error) {
	if t.code == 0 {
		t.Header().Set("Content-Type", "application/json")
	}
	t.Header().Set("X-Content-Type-Options", "nosniff")
	if t.code == 0 {
		t.code = http.StatusOK
	}
	t.snapshot()
	if t.buf.Len() == 0 && !t.over && (t.code != http.StatusOK || !t.run.evaluatedPerStep()) {
		t.over = true
	}
	if !t.over {
		if t.limit > 0 && t.buf.Len()+len(b) > t.limit+int(t.held) {
			total := int64(t.buf.Len() + len(b) - t.limit)
			if t.p != nil && t.p.queryStepsReserve(total-t.held) {
				t.held = total
				t.buf.add(b)
			} else {
				// Over the buffered limit and not within the oversize budget: no copy, the answer goes out as it is.
				t.over, t.buf = true, chunkedBody{}
				t.budget = t.p != nil && total <= int64(t.p.limits().QueryStepsOversizeBytes)
				t.p.queryStepsRelease(t.held)
				t.held = 0
			}
		} else {
			t.buf.add(b)
		}
	}
	return t.ResponseWriter.Write(b)
}

func (t *queryStepsTee) onlyJSONHeader() bool {
	return onlyJSONHeader(t.sent, t.before)
}

func headerNames(h http.Header) map[string]bool {
	names := make(map[string]bool, len(h))
	for name := range h {
		names[name] = true
	}
	return names
}

// onlyJSONHeader reports whether the handler set no header but the JSON
// Content-Type and nosniff (the ones in before were there already): a warning or a
// partial-answer header is the whole window's.
func onlyJSONHeader(h http.Header, before map[string]bool) bool {
	for name, values := range h {
		if before[name] {
			continue
		}
		switch {
		case name == "Content-Type" && len(values) == 1 && values[0] == "application/json":
		case name == "X-Content-Type-Options" && len(values) == 1 && values[0] == "nosniff":
		default:
			return false
		}
	}
	return true
}

// rootRowsHintTTL is how long a replica remembers that the row evaluator answers the windows of a root sum over time
// (rootRowsLearn). The memory only chooses which key the settled steps of the query live under, never an answer: a
// forgotten or wrong hint costs steps not kept or kept under the other key, and the answer is the evaluator's as
// without the steps.
const rootRowsHintTTL = 10 * time.Minute

func rootRowsHintKey(queryKey [sha256.Size]byte) string {
	return "root-rows-hint:v1:" + hex.EncodeToString(queryKey[:])
}

// rootRowsLearn records that the bucket merge gave a window of the request's query and step to the row evaluator
// because its series pass the stats read (verdict rootTooLarge, or the raw read answered first): the next windows of
// the query keep their settled steps under the rows key, as a root sum the merge never answers does (rootRowsSteps).
// The hint stays on this replica (local only, in the cache budget): it routes keys, it carries no data.
func (p *Proxy) rootRowsLearn(r *http.Request, originalQuery, verdict string, instant bool) {
	if instant || p.cache == nil || !p.queryRangeExtentCache || p.queryRangeExtentCacheTTL <= 0 || (verdict != rootTooLarge && verdict != rootRawFirst) {
		return
	}
	if _, ok := rootRowsSteps(bareParserMetricCompatSpec{funcName: "sum_over_time"}); !ok {
		return
	}
	key := rootRowsHintKey(sha256.Sum256([]byte(p.queryStepsBaseKey(r, originalQuery))))
	if _, known := p.cache.GetLocal(key); known {
		return
	}
	p.cache.SetLocalOnlyWithTTL(key, []byte("1"), rootRowsHintTTL)
	p.observeInternalOperation(r.Context(), "query_steps_root_rows", "learned", 0)
}

func (p *Proxy) rootRowsLearned(queryKey [sha256.Size]byte) bool {
	if p.cache == nil {
		return false
	}
	_, ok := p.cache.GetLocal(rootRowsHintKey(queryKey))
	return ok
}

// rootRowsGapRun reports an evaluation of the settled steps of a root sum kept under the rows key: the merge leaves
// it to the row evaluator, so a gap is answered by the route its kept steps came from (steps of two routes are never
// merged, and a gap the merge answered would keep nothing).
func rootRowsGapRun(r *http.Request) bool {
	run, _ := r.Context().Value(queryStepsRunKey{}).(*queryStepsRun)
	return run != nil && run.rows && run.owns(r)
}
