package proxy

import (
	"bufio"
	"bytes"
	"context"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// The logfmt series identity route: a log range function at the root over one bare `| logfmt`
// (lower.RootLogfmtIdentity) answers Loki's series, the stream, the stored detected_level and every key the parser
// extracts from each line.
//
// One stats read per bucket grid, with VictoriaLogs' detected_level chain ahead, groups the rows by the canonical value
// of their series (lower.LogfmtIdentityKeyPipes) and by the dirty-row screen's mark (lower.LogfmtIdentityDirty). A
// clean group is named from its canonical value (logfmtIdentityMetric). The rows the screen marks, and the rows of a
// group whose value the proxy marks (logfmtIdentityGroupDirty) or that the chain left without a level, are read again
// and named with Loki's logfmt reader (logfmtIdentityRowLabels), one sample each; the read is bounded by
// -manual-range-metric-row-limit. A line whose key names __error__ answers Loki's pipeline error. Clean and read rows
// that name one series are summed, and the series limit is held on the merged series.
//
// A selection whose rows carry other stored fields (structured metadata the canonical value does not hold), or no
// bucket grid, goes on to the routes after it.

// logfmtIdentityReadTextBytes is the most text one exact read writes: VictoriaLogs refuses a query past
// -search.maxQueryLen, 16384 bytes by default. The marked canonical values go into the reads' filters as rendered
// (quoted and escaped) in the room the read's own text leaves; the others go to further reads.
const logfmtIdentityReadTextBytes = 16 << 10

// logfmtIdentityReadTextSlack is the room an exact read keeps beside its filter terms: the parentheses and separators
// of the filter.
const logfmtIdentityReadTextSlack = 64

// logfmtIdentityExactReads is the most exact reads that name marked values: a window of more marked groups (a marked
// key set per line) is read in one read of the whole window instead, so one request sends VictoriaLogs a bounded
// number of reads whatever the groups.
const logfmtIdentityExactReads = 4

// tryLogfmtIdentityBuckets answers a range query the identity route serves and reports whether it wrote the answer.
func (p *Proxy) tryLogfmtIdentityBuckets(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64) bool {
	return p.serveLogfmtIdentity(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos, false)
}

// tryLogfmtIdentityInstant is tryLogfmtIdentityBuckets for an instant query at evalNanos: the one window
// (evalNanos-range, evalNanos], read as a single bucket, answered as a vector.
func (p *Proxy) tryLogfmtIdentityInstant(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, evalNanos int64) bool {
	return p.serveLogfmtIdentity(w, r, start, originalQuery, spec, evalNanos, evalNanos, int64(spec.rangeWindow), true)
}

func (p *Proxy) serveLogfmtIdentity(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64, instant bool) bool {
	// The request's own query too: a query the handler rewrote to one bare `| logfmt` (a working parser chosen for
	// the window, a stage that changes nothing) keeps the checks of the query it was.
	plan := p.logfmtIdentityPlan(originalQuery)
	if plan == nil || p.logfmtIdentityPlan(r.FormValue("query")) == nil {
		return false
	}
	ctx := r.Context()
	stage, ok := logfmtIdentityStageOf(ctx, plan)
	if !ok {
		return false
	}
	endpoint := "query_range"
	if instant {
		endpoint = "query"
	}
	readAt := time.Now().UnixNano()
	series, ok, err := p.fetchLogfmtIdentityBuckets(ctx, plan, stage, spec, startNanos, endNanos, stepNanos)
	if !ok {
		if stage == logfmtIdentityStage {
			return false
		}
		if declined, ok := ctx.Value(identityLeafOnlyKey{}).(*bool); ok {
			// A wrapped query's leaf the route does not take is read by the wrapped query's own entry read
			// (serveWrappedFlagged), never twice: nothing is written, the caller is told.
			p.recordLogfmtIdentityLine("leaf_declined", time.Time{})
			*declined = true
			return true
		}
		return p.serveLogfmtIdentityEntries(w, r, start, originalQuery, stage, instant)
	}
	if !instant && err == nil {
		// Complete answers are kept per step (settled steps, query_range_steps.go), as the unpack split does: a step's
		// sample is the lines of its window (t-range, t] alone, so a window the steps hold is answered with no
		// VictoriaLogs call and a moved window evaluates only the steps it does not hold. readAt dates the answer's
		// reads (the extent cache's buckets note their own, older, reads). A Drilldown result ranked or truncated over
		// the whole window is never kept (armCompleteQuerySteps).
		armCompleteQuerySteps(r, logfmtIdentityStepsRoute, readAt)
	}
	var status int
	switch {
	case err != nil:
		status = p.fail(w, r, err)
	case instant:
		status = p.writeHitsInstantVector(w, spec.funcName, series, time.Unix(0, endNanos), spec.rangeWindow)
	case p.serveFoldedIdentityLeaf(w, r, identityLeafFoldOf(ctx), spec.funcName, series, time.Unix(0, startNanos), time.Unix(0, endNanos), time.Duration(stepNanos), spec.rangeWindow):
		status = http.StatusOK
	default:
		status = p.writeHitsRangeMetricMatrix(w, spec.funcName, series, time.Unix(0, startNanos), time.Unix(0, endNanos), time.Duration(stepNanos), spec.rangeWindow)
	}
	elapsed := time.Since(start)
	p.recordRangeRequest(ctx, endpoint, unwrapRecordedStatus(ctx, status), elapsed)
	p.queryTracker.Record(endpoint, originalQuery, elapsed, status != http.StatusOK)
	return true
}

// serveLogfmtIdentityEntries answers a window of a flagged identity query (--strict, --keep-empty) that the line read
// does not take (more distinct lines than it reads, no series limit, a stored field beside the line, a read that
// failed): the flags change the series of the lines they apply to, which no stats read of VictoriaLogs tells, so the
// query's logfmt stage runs on each entry of the window as Loki runs it (the template pipeline evaluator's metric read,
// template_pipeline.go): the series of every key, --keep-empty's empty values, --strict's first malformed pair with
// Loki's LogfmtParserErr and its pipeline error, and Loki's series limit. ok is false only for a query the evaluator
// does not plan, which the routes after this one answer.
func (p *Proxy) serveLogfmtIdentityEntries(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, stage *logqlpkg.ParserStage, instant bool) bool {
	ctx := r.Context()
	tp := logfmtIdentityEntryPlan(ctx, originalQuery, stage, instant)
	if tp == nil {
		p.recordLogfmtIdentityLine("entries_unplanned", time.Time{})
		return false
	}
	started := time.Now()
	readAt := started.UnixNano()
	var body []byte
	err := p.templatePipelineFirstStep(r, tp, instant)
	if err != nil {
		p.recordLogfmtIdentityLine("entries_first_step", started)
	} else {
		body, err = p.templatePipelineMetric(r, tp, !instant)
		p.recordLogfmtIdentityLine("entries", started)
	}
	if !instant && err == nil {
		// As serveLogfmtIdentity's answers: each step's sample reads the entries of its window alone.
		armCompleteQuerySteps(r, logfmtIdentityStepsRoute, readAt)
	}
	endpoint := "query_range"
	if instant {
		endpoint = "query"
	}
	status := http.StatusOK
	var failure *templatePrefixFailure
	switch {
	case errors.As(err, &failure) && failure.pipeline != nil:
		status = p.fail(w, r, failure.pipeline)
	case errors.As(err, &failure):
		writeTemplatePrefixFailure(w, failure)
		status = failure.code
	case err != nil:
		status = p.fail(w, r, err)
	default:
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; the evaluator's own JSON
	}
	elapsed := time.Since(start)
	p.recordRangeRequest(ctx, endpoint, unwrapRecordedStatus(ctx, status), elapsed)
	p.queryTracker.Record(endpoint, originalQuery, elapsed, status != http.StatusOK)
	return true
}

// templatePipelineFirstStep reads a range request's first evaluation alone (its window's entries: one small read)
// and returns its error when that decides the whole range (firstStepDecides: Loki evaluates the steps from the
// first); nil otherwise, and for an instant request or one that keeps a partial answer at the limit.
func (p *Proxy) templatePipelineFirstStep(r *http.Request, tp *templatePipelinePlan, instant bool) error {
	if instant || requestKeepsPartialSeries(r.Context()) {
		return nil
	}
	start, _, _, err := orderedJSONMetricTimes(r, true)
	if err != nil {
		return nil
	}
	if _, err := p.templatePipelineMetric(foldedRequestEnding(r, start.UnixNano(), false), tp, true); firstStepDecides(http.StatusBadRequest, err) {
		return err
	}
	return nil
}

// serveWrappedFlaggedLogfmt answers a query (the handler text, without its logfmt flags) whose root is one or more of
// the vector aggregations and rankings the evaluator runs (sum, avg, min, max, count, topk, bottomk, sort, sort_desc)
// over a range function of the identity's class whose stage the query as sent flags (--strict, --keep-empty): the
// handlers read the stage without its flags, so Loki's pipeline error and its empty-valued labels were lost under
// them. The stage runs on each entry (the evaluator's metric read), with Loki's step order of the pipeline error and
// the series limit, and the aggregations around it.
// label_replace calls at the root are applied to the evaluator's answer of the expression under them, as the handlers
// apply them (writeLabelReplaced). The flags are read from the leaf of the query as sent that is this query's leaf
// (lower.LogfmtIdentityFlags), so an operand's nested request finds its own, or from the handler text itself when it
// kept them (label_replace's). Any other query is left to the handlers.
func (p *Proxy) serveWrappedFlaggedLogfmt(w http.ResponseWriter, r *http.Request, query string, instant bool) (int, bool) {
	if !strings.Contains(query, "--") && sentParserFlagsText(r.Context()) == "" || !p.lokiCompatibleProfile() {
		return 0, false
	}
	expr, ok := sharedLogQLExpr(query) // read only: the flags are set on a copy of the stage (logfmtFlaggedPlan)
	if !ok {
		return 0, false
	}
	r = r.WithContext(withLineBoundCounts(r.Context()))
	if call, ok := expr.(*logqlpkg.OpaqueMetricExpr); ok && call.Func == "label_replace" {
		inner := call.Inner
		for {
			next, ok := inner.(*logqlpkg.OpaqueMetricExpr)
			if !ok || next.Func != "label_replace" {
				break
			}
			inner = next.Inner
		}
		if inner == nil {
			return 0, false
		}
		tp := logfmtFlaggedPlan(r.Context(), inner, instant, true)
		if tp == nil || len(tp.aggs) > 0 && sumSkipsParser(tp.aggs[0]) {
			return 0, false
		}
		transforms, lerr := labelTransformsOf(query)
		if lerr != nil {
			return p.fail(w, r, lerr), true
		}
		// The flags changing nothing in the window, the operand without them is label_replace's, as for a query
		// written without them.
		neutral, read, decided := p.screenFlagsOrFirstStep(r, inner, tp, instant)
		readCtx := read.Context()
		if decided != nil {
			markQueryStepsRoute(readCtx, "template-pipeline-label-replace")
			transforms.dropsEmpty = templateKeepsEmpty(tp.stages)
			return writeLabelReplaced(w, decided, transforms), true
		}
		if neutral != nil {
			return writeLabelReplaced(w, neutral, transforms), true
		}
		transforms.dropsEmpty = templateKeepsEmpty(tp.stages)
		markQueryStepsRoute(r.Context(), "template-pipeline-label-replace")
		return writeLabelReplaced(w, p.serveWrappedFlagged(read, inner, tp, instant, "wrapped_label_replace"), transforms), true
	}
	tp := logfmtFlaggedPlan(r.Context(), expr, instant, true)
	if tp == nil || len(tp.aggs) == 0 || sumSkipsParser(tp.aggs[0]) {
		return 0, false
	}
	neutral, read, decided := p.screenFlagsOrFirstStep(r, expr, tp, instant)
	if decided != nil {
		return writeLabelReplaced(w, decided, labelTransforms{}), true
	}
	if neutral != nil {
		return writeLabelReplaced(w, neutral, labelTransforms{}), true
	}
	return writeLabelReplaced(w, p.serveWrappedFlagged(read, expr, tp, instant, "wrapped_entries"), labelTransforms{}), true
}

// flagsScreenedKey marks a request whose window serveFlagsNeutral listed and found a line the flags read otherwise:
// the identity's leaf route does not list it again.
type flagsScreenedKey struct{}

// serveFlagsNeutral answers a wrapped flagged query (expr under its label_replace calls, tp its plan) from its range
// function without the logfmt flags when the flags change nothing in its window: every distinct line of the window is
// one --strict does not reject and, under --keep-empty, one with no key without a value (logfmtLinesNeutral). Loki's
// reader gives such a line the same pairs with the flags or without them, so the range function's series, values and
// errors without them are the flagged one's: the identity route answers the range function without the flags as it
// answers that function asked alone (askIdentityLeaf: the line read within its bound, which shares its read and
// extent cache with that function), and tp's aggregations run on that answer, an aggregation that may answer fewer
// series than its operand reading it under the folded operands' ceiling with the series limit held on its own series,
// as the flagged leaf is read (serveWrappedFlagged). The window's distinct lines are counted first, no further than the
// series limit (lower.LogfmtIdentityLineBound, as the identity's line read is bounded), then listed once. nil when
// the window is not read this way (a Drilldown request, an offset, no series limit, more distinct lines than the
// limit, a line the flags read otherwise, a read or a range function answer that failed): the flagged routes answer
// it, with the request returned (marked flagsScreenedKey when the list found a line the flags read otherwise).
func (p *Proxy) serveFlagsNeutral(r *http.Request, expr logqlpkg.Expr, tp *templatePipelinePlan, instant bool) (*bufferedResponseWriter, *http.Request) {
	ctx := r.Context()
	leaf, ok := p.flaggedLeafOf(ctx, expr, tp)
	if !ok {
		return nil, r
	}
	stage, plan, ra, limit := leaf.stage, leaf.plan, leaf.ra, leaf.limit
	if ra.HasOffset {
		return nil, r
	}
	bare := leaf.bare
	start, end, step, err := orderedJSONMetricTimes(r, !instant)
	if err != nil {
		return nil, r
	}
	selector, err := p.logfmtIdentitySelector(ctx, plan)
	if err != nil {
		return nil, r
	}
	started := time.Now()
	from := start.Add(-ra.Range)
	// The count spans a step more before the window: the line read under the screen bounds the span of its extent
	// grid, which can start a bucket (no longer than the step) earlier, and answers its bound from this count when the
	// count is within the limit (lineBoundCounts), instead of counting again. A count past the limit over the wider span
	// sends the window to the flag screen, which reads it as a window past the limit is read.
	// The bound and the list of the window's distinct lines (the flags' neutrality) are independent reads, asked at once
	// and both joined: the list is cut at the limit, so a window past the bound costs a short list, and no read cancels
	// the other (joinReads), so the calls of a request are the same on every run.
	var within, known, neutral bool
	// The range function without the flags, asked as a client sends it: no flags in the query as sent.
	unflagged := r.WithContext(context.WithValue(context.WithValue(ctx, sentParserFlagsKey{}, ""), flagScreenAnswerKey{}, true))
	plain := *tp
	plainStage := *stage
	plainStage.Strict, plainStage.KeepEmpty = false, false
	plain.stages = []logqlpkg.Stage{&plainStage}
	folded := wrappedReducesSeries(&plain)
	leafAnswer := func(endNs int64) *bufferedResponseWriter {
		child := p.askIdentityLeaf(unflagged, bare, instant, endNs, folded)
		if child.code == http.StatusOK {
			child.body = aggregateIdentityLeaf(child.body, &plain, !instant)
		}
		return child
	}
	// A query this proxy found neutral on its last request is read beside the bound and the list: its answer is the one
	// the next step reads when both prove the window neutral, and is dropped otherwise (the leaf only reads, and keeps
	// what it read in the caches a later request shares). The calls of the leaf start with the two reads, not after
	// them, so a repeat of the window costs one round, not three.
	hint := p.flagsNeutralHintKey(ctx, bare, ra.Range)
	speculate := p.flagsNeutralHinted(ctx, hint)
	var early *bufferedResponseWriter
	// The leaf bounds a window inside the bound's, so it starts once the bound is registered and waits for it.
	bound := newCountRegistration()
	reads := []func(context.Context) error{
		func(ctx context.Context) error {
			within, known = p.logfmtIdentityLinesWithinFirst(ctx, bound.done, logfmtIdentityLineText(selector, lower.LogfmtIdentityLineBound(limit)...), logfmtIdentityLineText(selector, lower.LogfmtIdentityLineBoundByHour(limit)...), from.Add(-max(step, 0)), end, limit)
			return nil
		},
		func(ctx context.Context) error {
			neutral = p.logfmtLinesNeutral(ctx, selector, from, end, stage, limit)
			return nil
		},
	}
	if speculate {
		reads = append(reads, func(ctx context.Context) error {
			bound.wait(ctx)
			early = leafAnswer(0)
			return nil
		})
	}
	_ = joinReads(ctx, reads...)
	if known && within {
		p.storeFlagsNeutralHint(ctx, hint, neutral)
	}
	if known && !within && ctx.Value(flagCandidatesReadKey{}) == nil {
		// More distinct lines than the limit: the flag screen reads the lines the flags may read otherwise alone.
		if answer := p.serveFlagsByCandidates(r, expr, tp, instant, selector, stage, ra.Range, limit); answer != nil {
			return answer, r
		}
	}
	if !known || !within {
		p.recordLogfmtIdentityLine("wrapped_unscreened", started)
		return nil, r
	}
	if !neutral {
		return nil, r.WithContext(context.WithValue(ctx, flagsScreenedKey{}, true))
	}
	first := early
	if first == nil {
		first = leafAnswer(0)
	}
	switch {
	case first.code == http.StatusOK:
	case !folded && first.code == http.StatusBadRequest:
		// The range function's own error (its series limit) is the query's: nothing above it reduces its series.
	default:
		p.recordLogfmtIdentityLine("wrapped_neutral_refused", started)
		return nil, r
	}
	p.recordLogfmtIdentityLine("wrapped_neutral", started)
	if !folded {
		return first, r
	}
	return p.holdWrappedSeriesLimit(r, first, leafAnswer, instant), r
}

// flaggedLeaf is the range function under a wrapped flagged query's aggregations: its logfmt stage, its text without
// the flags (bare) and the identity's plan of it, with the request's series limit.
type flaggedLeaf struct {
	stage *logqlpkg.ParserStage
	bare  string
	plan  *queryplan.Plan
	ra    *queryplan.RangeAgg
	limit int
}

// flaggedLeafOf reads expr's range function (tp its plan): false when the identity route does not plan it without the
// flags, the request keeps partial series (Drilldown) or no series limit holds. A range function with an offset is
// returned (callers that read its window turn it away).
func (p *Proxy) flaggedLeafOf(ctx context.Context, expr logqlpkg.Expr, tp *templatePipelinePlan) (flaggedLeaf, bool) {
	stage, ok := tp.stages[0].(*logqlpkg.ParserStage)
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	if !ok || requestKeepsPartialSeries(ctx) || limit <= 0 {
		return flaggedLeaf{}, false
	}
	leaf := expr
	for {
		agg, ok := leaf.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		leaf = agg.Inner
	}
	bare := logqlpkg.StripParserFlags(leaf.String())
	plan := p.logfmtIdentityPlan(bare)
	if plan == nil || strings.Contains(bare, "--") {
		return flaggedLeaf{}, false
	}
	ra, ok := plan.Root.(*queryplan.RangeAgg)
	if !ok {
		return flaggedLeaf{}, false
	}
	return flaggedLeaf{stage: stage, bare: bare, plan: plan, ra: ra, limit: limit}, true
}

// flagCandidatesReadKey marks a request whose window the flag screen (serveFlagsByCandidates) read already and
// did not answer: serveFlagsNeutral does not read it again.
type flagCandidatesReadKey struct{}

// serveFlagsHintedSum answers a sum by labels directly over a flagged range function (Loki's parser hints ask both
// readers for the grouped labels alone, so the query without the flags is answered through the handlers with Loki's
// series: serveFlagsByCandidates) by the flag screen alone, whatever the window's distinct line count: the screen
// reads only the lines the flags may read otherwise, its clean spans kept per settled hour, and the query without
// the flags is asked beside it. No bound, no line read, no first evaluation's window read alone: a clean window costs
// the screen and the query without the flags, a window with a line the flags read otherwise the screen's own reads
// of the step that reads it. nil (the request marked flagCandidatesReadKey) when the screen does not answer it.
func (p *Proxy) serveFlagsHintedSum(r *http.Request, expr logqlpkg.Expr, tp *templatePipelinePlan, instant bool) (*bufferedResponseWriter, *http.Request) {
	if tp.parserHints == nil || len(tp.aggs) != 1 {
		return nil, r
	}
	ctx := r.Context()
	leaf, ok := p.flaggedLeafOf(ctx, expr, tp)
	if !ok || leaf.ra.HasOffset {
		return nil, r
	}
	selector, err := p.logfmtIdentitySelector(ctx, leaf.plan)
	if err != nil {
		return nil, r
	}
	if answer := p.serveFlagsByCandidates(r, expr, tp, instant, selector, leaf.stage, leaf.ra.Range, leaf.limit); answer != nil {
		return answer, r
	}
	return nil, r.WithContext(context.WithValue(ctx, flagCandidatesReadKey{}, true))
}

// serveWrappedFlagged answers tp, the plan of expr (aggregations over a flagged range function of the identity's
// class), into a buffer. A --strict leaf the identity route answers (identityLeafText) is asked alone through it
// (askIdentityLeaf: its stats reads and settled steps instead of every entry of the window) and aggregated here. Loki
// aggregates the series of each step's sample vector and holds its series limit on the query's own series (the
// aggregation's), step by step, a step's pipeline error raised before its series are counted: an aggregation that may
// answer fewer series than its operand reads the leaf under the folded operands' ceiling (foldedGroupsKey,
// wrappedReducesSeries) and holdWrappedSeriesLimit holds the limit on the aggregation's series. Any other query, a
// leaf the identity route turns away (the window over its bounds) or refuses, a Logs Drilldown request (its limit keeps
// the busiest series), and an error under Loki's parser hints (a pair the hinted stage never reads fails nothing, and
// the error's series holds only the hinted labels) are answered by the evaluator from every entry of the window
// (entries names the outcome then). An entry read of a range reads the first evaluation's window alone first (under
// the hints, before the leaf): Loki's pipeline error or series limit at the first step is the answer, and the rest of
// the range is never read.
func (p *Proxy) serveWrappedFlagged(r *http.Request, expr logqlpkg.Expr, tp *templatePipelinePlan, instant bool, entries string) *bufferedResponseWriter {
	ctx := r.Context()
	partial := requestKeepsPartialSeries(ctx)
	reduces, heldEntryAnswer := p.wrappedEntryAnswers(r, tp, instant)
	// opened reads the first evaluation's window alone (one small read), once: Loki evaluates the steps from the
	// first, so a pipeline error or the series limit there is the answer, and the rest of the range is never read.
	// A request whose first evaluation screenFlagsOrFirstStep read already (it decided nothing) does not read it again.
	opened := ctx.Value(firstStepReadKey{}) != nil
	opening := func() *bufferedResponseWriter {
		if opened || instant || partial {
			return nil
		}
		opened = true
		return p.wrappedFirstStep(r, heldEntryAnswer)
	}
	entryRead := func() *bufferedResponseWriter {
		if decided := opening(); decided != nil {
			return decided
		}
		if reduces && !instant && tp.parserHints == nil {
			// An operand naming more series over the range than the folded ceiling, each step's few: read by spans
			// (under the parser hints the operand names the grouped labels' series alone).
			if spanned := p.readWrappedInSpans(r, expr, tp); spanned != nil {
				return spanned
			}
		}
		p.recordLogfmtIdentityLine(entries, time.Time{})
		return heldEntryAnswer(0)
	}
	leaf := ""
	if !partial {
		leaf = p.identityLeafText(ctx, expr, instant)
	}
	if leaf == "" {
		return entryRead()
	}
	folded := wrappedReducesSeries(tp)
	leafAnswer := func(endNs int64) *bufferedResponseWriter {
		child := p.askIdentityLeaf(r, leaf, instant, endNs, folded)
		if child.code == http.StatusOK {
			child.body = aggregateIdentityLeaf(child.body, tp, !instant)
		}
		return child
	}
	if tp.parserHints != nil {
		// Under the hints only the entry read names Loki's failing series: the first evaluation's window is read
		// before the leaf.
		if decided := opening(); decided != nil {
			return decided
		}
	}
	var pipelineErr *orderedJSONPipelineError
	first := leafAnswer(0)
	failed := first.code != http.StatusOK && errors.As(first.failure, &pipelineErr)
	switch {
	case first.code == http.StatusOK, failed && pipelineErr.at != 0 && tp.parserHints == nil:
	case failed && tp.parserHints != nil:
		return entryRead()
	default:
		p.recordLogfmtIdentityLine("wrapped_leaf_refused", time.Time{})
		return entryRead()
	}
	p.recordLogfmtIdentityLine("wrapped_leaf", time.Time{})
	return p.holdWrappedSeriesLimit(r, first, leafAnswer, instant)
}

// wrappedEntryAnswers is the evaluator's answer of tp from every entry of a window (ending at endNs, or the request's
// end at 0) with the series limit held as Loki holds it: an aggregation that may answer fewer series than its operand
// reads the operand under the folded operands' ceiling and holds the limit on its own series
// (holdWrappedSeriesLimit); a Drilldown request keeps its own limit. reduces reports the first.
func (p *Proxy) wrappedEntryAnswers(r *http.Request, tp *templatePipelinePlan, instant bool) (reduces bool, held func(endNs int64) *bufferedResponseWriter) {
	reduces = wrappedReducesSeries(tp) && !requestKeepsPartialSeries(r.Context())
	entryAnswer := func(endNs int64) *bufferedResponseWriter {
		buffered := &bufferedResponseWriter{header: make(http.Header)}
		p.serveTemplatePlan(buffered, foldedRequestEnding(r, endNs, reduces), tp, instant)
		if buffered.code == 0 {
			buffered.code = http.StatusOK
		}
		return buffered
	}
	return reduces, func(endNs int64) *bufferedResponseWriter {
		res := entryAnswer(endNs)
		if !reduces {
			return res
		}
		limited := r
		if endNs != 0 {
			limited = foldedRequestEnding(r, endNs, false)
		}
		return p.holdWrappedSeriesLimit(limited, res, entryAnswer, instant)
	}
}

// wrappedFirstStep reads a range query's first evaluation's window alone (held: wrappedEntryAnswers'): its answer
// when it is the whole range's (firstStepDecides), else nil.
func (p *Proxy) wrappedFirstStep(r *http.Request, held func(endNs int64) *bufferedResponseWriter) *bufferedResponseWriter {
	start, _, _, err := orderedJSONMetricTimes(r, true)
	if err != nil {
		return nil
	}
	if answer := held(start.UnixNano()); firstStepDecides(answer.code, answer.failure) {
		p.recordLogfmtIdentityLine("wrapped_first_step_error", time.Time{})
		return answer
	}
	return nil
}

// firstStepReadKey marks a request whose first evaluation's window was read alone and decided nothing.
type firstStepReadKey struct{}

// screenFlagsOrFirstStep is serveFlagsNeutral, with decided the answer of a range query under Loki's parser hints
// whose first evaluation's window, read alongside the screen, decides the range (wrappedFirstStep): serveWrappedFlagged
// reads that window first under the hints whatever the screen finds, and a neutral window has no pipeline error, so
// the whole-window screen is not waited for then. A first step that decides nothing marks the request returned
// (firstStepReadKey), so it is not read again.
func (p *Proxy) screenFlagsOrFirstStep(r *http.Request, expr logqlpkg.Expr, tp *templatePipelinePlan, instant bool) (neutral *bufferedResponseWriter, next *http.Request, decided *bufferedResponseWriter) {
	answer, r := p.serveFlagsHintedSum(r, expr, tp, instant)
	if answer != nil {
		return answer, r, nil
	}
	if instant || tp.parserHints == nil || requestKeepsPartialSeries(r.Context()) {
		neutral, next = p.serveFlagsNeutral(r, expr, tp, instant)
		return neutral, next, nil
	}
	if p.flagScreenAskAfter {
		// The screen and the first window start together and the screen is canceled when the window decides: its reads
		// reach VictoriaLogs or not by scheduling alone. One after the other, the screen reads only when the window
		// decides nothing, which is the set of requests the concurrent start can only add to.
		_, held := p.wrappedEntryAnswers(r, tp, instant)
		if first := p.wrappedFirstStep(r, held); first != nil {
			return nil, r, first
		}
		neutral, next = p.serveFlagsNeutral(r, expr, tp, instant)
		return neutral, next.WithContext(context.WithValue(next.Context(), firstStepReadKey{}, true)), nil
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	type screened struct {
		neutral *bufferedResponseWriter
		marked  bool
	}
	done := make(chan screened, 1)
	go func() {
		n, after := p.serveFlagsNeutral(r.WithContext(ctx), expr, tp, instant)
		done <- screened{neutral: n, marked: after.Context().Value(flagsScreenedKey{}) != nil}
	}()
	_, held := p.wrappedEntryAnswers(r, tp, instant)
	if first := p.wrappedFirstStep(r, held); first != nil {
		return nil, r, first
	}
	s := <-done
	ctx = context.WithValue(r.Context(), firstStepReadKey{}, true)
	if s.marked {
		ctx = context.WithValue(ctx, flagsScreenedKey{}, true)
	}
	return s.neutral, r.WithContext(ctx), nil
}

// firstStepDecides reports an answer of the first evaluation alone that is the whole range's answer: Loki's pipeline
// error or its series limit there (Loki's own message, lokierr.MsgSeriesLimit; the steps are evaluated from the
// first, and either ends the evaluation).
func firstStepDecides(code int, failure error) bool {
	var pipelineErr *orderedJSONPipelineError
	var prefix *templatePrefixFailure
	if code == http.StatusOK {
		return false
	}
	if seriesLimitFailure(failure) {
		return true
	}
	return errors.As(failure, &pipelineErr) || errors.As(failure, &prefix) && prefix.pipeline != nil
}

// holdWrappedSeriesLimit is res, the answer of a wrapped flagged query read under the folded operands' ceiling, with
// the request's series limit held on its series in Loki's step order (serveWrappedFlagged); answer reads the query
// again with its evaluations ending at the given time (Unix ns).
func (p *Proxy) holdWrappedSeriesLimit(r *http.Request, res *bufferedResponseWriter, answer func(endNs int64) *bufferedResponseWriter, instant bool) *bufferedResponseWriter {
	ctx := r.Context()
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	if limit <= 0 {
		return res
	}
	over := func(body []byte) *bufferedResponseWriter {
		if lokiResultSeriesCount(body) <= limit {
			return nil
		}
		failed := &bufferedResponseWriter{header: make(http.Header)}
		p.fail(failed, r, newSeriesLimitError(ctx, limit))
		return failed
	}
	if res.code == http.StatusOK {
		if failed := over(res.body); failed != nil {
			return failed
		}
		return res
	}
	var pipelineErr *orderedJSONPipelineError
	if instant || !errors.As(res.failure, &pipelineErr) || pipelineErr.at == 0 {
		return res
	}
	start, _, step, err := orderedJSONMetricTimes(r, true)
	if err != nil || pipelineErr.at <= start.UnixNano() {
		return res
	}
	if before := answer(pipelineErr.at - int64(step)); before.code == http.StatusOK {
		if failed := over(before.body); failed != nil {
			return failed
		}
	}
	return res
}

// foldedRequestEnding is r, under the folded operands' series ceiling when folded (foldedGroupsKey: the caller holds
// the limit on the aggregation's series), its evaluations ending at endNs when it is not 0.
func foldedRequestEnding(r *http.Request, endNs int64, folded bool) *http.Request {
	if folded {
		r = r.WithContext(context.WithValue(r.Context(), foldedGroupsKey{}, true))
	}
	if endNs == 0 {
		return r
	}
	r = cloneMetricQueryRequest(r, r.FormValue("query"))
	end := time.Unix(0, endNs).UTC().Format(time.RFC3339Nano)
	r.Form.Set("end", end)
	if r.Method == http.MethodPost {
		r.PostForm.Set("end", end)
	}
	params := r.URL.Query()
	params.Set("end", end)
	r.URL.RawQuery = params.Encode()
	return r
}

// identityLeafText is the text of expr's range function (under its aggregations) when the identity route answers it
// with the flags of the query as sent exactly and its answer is the aggregation's operand: a --strict stage the entry
// read plans too. "" otherwise: without a flag the handlers answer the leaf without the route, and under --keep-empty
// the leaf's series that differ only by an empty label are written as one label set, which the aggregation reads
// apart (semantics/logfmt-keep-empty-empty-label-output-merge), so the entry read answers it.
func (p *Proxy) identityLeafText(ctx context.Context, expr logqlpkg.Expr, instant bool) string {
	leaf := expr
	for {
		agg, ok := leaf.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		leaf = agg.Inner
	}
	text := leaf.String()
	if sentParserFlagsText(ctx) == "" {
		// The handler text kept its flags (label_replace's): the leaf's text asks them itself, and its nested request
		// is the flagged query as a client sends it (askIdentityLeaf).
		ra, ok := leaf.(*logqlpkg.RangeAggregation)
		if !ok {
			return ""
		}
		inner, ok := ra.Inner.(*logqlpkg.LogQuery)
		if !ok || len(inner.Pipeline) != 1 {
			return ""
		}
		stage, ok := inner.Pipeline[0].(*logqlpkg.ParserStage)
		if !ok || !stage.Strict || stage.KeepEmpty || p.logfmtIdentityPlan(logqlpkg.StripParserFlags(text)) == nil {
			return ""
		}
		return text
	}
	plan := p.logfmtIdentityPlan(text)
	if plan == nil {
		return ""
	}
	stage, ok := logfmtIdentityStageOf(ctx, plan)
	if !ok || !stage.Strict || stage.KeepEmpty || logfmtIdentityEntryPlan(ctx, text, stage, instant) == nil {
		return ""
	}
	return text
}

// wrappedReducesSeries reports aggregations that may answer fewer series than their operand (any but sort and
// sort_desc): their operand is read under the folded operands' ceiling, the limit held on their own series.
func wrappedReducesSeries(tp *templatePipelinePlan) bool {
	return slices.ContainsFunc(tp.aggs, func(agg *logqlpkg.VectorAggregation) bool {
		return agg.Op != logqlpkg.VectorSort && agg.Op != logqlpkg.VectorSortDesc
	})
}

// identityLeafOnlyKey marks the nested request of a wrapped query's leaf (askIdentityLeaf), its value a *bool: the
// identity route answers the leaf or sets it (turned away), and never reads the leaf's entries itself.
type identityLeafOnlyKey struct{}

// askIdentityLeaf asks the leaf text of r alone through the handlers (a nested request the identity route answers,
// its keys fenced by the query as sent, sentParserFlagsFence, identityLeafOnlyKey), its evaluations ending at endNs
// when it is not 0 (folded as in foldedRequestEnding). The answer's status is never 0.
func (p *Proxy) askIdentityLeaf(r *http.Request, text string, instant bool, endNs int64, folded bool) *bufferedResponseWriter {
	child := &bufferedResponseWriter{header: make(http.Header)}
	nested := foldedRequestEnding(cloneMetricQueryRequest(r, text), endNs, folded)
	declined := new(bool)
	nested = nested.WithContext(context.WithValue(nested.Context(), identityLeafOnlyKey{}, declined))
	if handlerText, err := p.requestTextUnderBudget(nested, text, p.limits()); err == nil && handlerText != text {
		// A leaf that asks its flags itself is read as a client's query is (lowercaseQueryKeywords): the handler
		// text without them, the query as sent in the context.
		setRequestQuery(nested, handlerText)
		nested = withSentParserFlags(nested, text)
	}
	if instant {
		p.handleQuery(child, nested)
	} else {
		p.handleQueryRange(child, nested)
	}
	switch {
	case *declined:
		// Not an answer: the caller reads the window's entries itself.
		child.code = http.StatusServiceUnavailable
	case child.code == 0:
		child.code = http.StatusOK
	}
	return child
}

// aggregateIdentityLeaf applies tp's aggregations, innermost first, to the answer of its leaf, as the evaluator
// applies them (templatePipelineMetric): under --keep-empty, a first sum without writes each group without its empty
// labels, the groups that end with one label set kept apart.
func aggregateIdentityLeaf(body []byte, tp *templatePipelinePlan, isRange bool) []byte {
	keepsEmpty := templateKeepsEmpty(tp.stages)
	for i, agg := range tp.aggs {
		body = applyTemplateAggregation(body, agg, isRange)
		if i == 0 && keepsEmpty && agg.Op == logqlpkg.VectorSum && agg.Grouping != nil && agg.Grouping.Without {
			body = sortSeriesByLabels(dropEmptySeriesLabels(body), false)
		}
	}
	return body
}

// logfmtFlaggedPlan is the evaluator's plan of expr (the shared parse of the handler text, read only; the handler
// text leaves out the logfmt flags), with the stage's flags read from the query as sent (sentParserFlagsText, lower.LogfmtIdentityFlags), run
// from its logfmt stage on: vector aggregations the evaluator runs over a range function of the identity's class
// (the selector, the one logfmt stage). nil when expr is not of that shape, the flags cannot be told, or flagged is
// asked and the stage has no flag.
func logfmtFlaggedPlan(ctx context.Context, expr logqlpkg.Expr, instant, flagged bool) *templatePipelinePlan {
	leafExpr := expr
	for {
		agg, ok := leafExpr.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		leafExpr = agg.Inner
	}
	leaf, ok := leafExpr.(*logqlpkg.RangeAggregation)
	if !ok {
		return nil
	}
	inner, ok := leaf.Inner.(*logqlpkg.LogQuery)
	if !ok || len(inner.Pipeline) != 1 {
		return nil
	}
	stage, ok := inner.Pipeline[0].(*logqlpkg.ParserStage)
	if !ok || stage.Type != logqlpkg.ParserLogfmt || stage.Param != "" || len(stage.Fields) > 0 {
		return nil
	}
	leafPlan := resolvedPlan(leaf.String())
	if leafPlan == nil {
		return nil
	}
	ra, ok := leafPlan.Root.(*queryplan.RangeAgg)
	if !ok {
		return nil
	}
	sentStrict, keepEmpty := stage.Strict, stage.KeepEmpty // a handler text that kept its flags
	if sent := sentParserFlagsText(ctx); sent != "" {
		if sentStrict, keepEmpty, ok = lower.LogfmtIdentityFlags(resolvedPlan(sent), ra); !ok {
			return nil
		}
	}
	if flagged && !sentStrict && !keepEmpty {
		return nil
	}
	tp := templatePipelinePlanSplit(expr, instant, logfmtStageSplit)
	if tp == nil || tp.rangeOp == "" || tp.unwrap != nil || len(tp.stages) != 1 {
		return nil
	}
	if _, ok := tp.stages[0].(*logqlpkg.ParserStage); !ok {
		return nil
	}
	// expr is the shared parse of the query: the plan runs a copy of its stage, with the flags of the query as sent.
	flaggedStage := *stage
	flaggedStage.Strict, flaggedStage.KeepEmpty = sentStrict, keepEmpty
	tp.stages = []logqlpkg.Stage{&flaggedStage}
	if len(tp.aggs) > 0 {
		// Loki's parser hints: a sum by labels directly over the range function asks the parser for those labels.
		if g := tp.aggs[0].Grouping; tp.aggs[0].Op == logqlpkg.VectorSum && g != nil && !g.Without && len(g.Labels) > 0 {
			tp.parserHints = slices.Clone(g.Labels)
		}
	}
	return tp
}

// sumSkipsParser reports a sum without labels (no grouping, or `by ()`) directly over a range function of the
// identity's class: Loki's parser hints ask the parser for no label there, so it does not parse the lines and
// its flags change nothing: --strict fails no line (recorded Loki answers: TestParserErrorsUnderWrappersMatchLoki), as
// for the JSON parser (orderedJSONMetricPlan.setParserHints), and no label is kept. The handlers answer it: they
// count every line, as Loki does.
func sumSkipsParser(agg *logqlpkg.VectorAggregation) bool {
	return agg.Op == logqlpkg.VectorSum && (agg.Grouping == nil || !agg.Grouping.Without && len(agg.Grouping.Labels) == 0)
}

// logfmtStageSplit splits a pipeline at its logfmt stage, when the evaluator runs every stage from it (-1: none).
func logfmtStageSplit(pipeline []logqlpkg.Stage, _ bool) int {
	at := slices.IndexFunc(pipeline, func(s logqlpkg.Stage) bool {
		ps, ok := s.(*logqlpkg.ParserStage)
		return ok && ps.Type == logqlpkg.ParserLogfmt
	})
	if at < 0 || slices.ContainsFunc(pipeline[at:], func(s logqlpkg.Stage) bool { return !templateStageRuns(s) }) {
		return -1
	}
	return at
}

// logfmtIdentityEntryPlan is the evaluator's plan of query (the identity's handler text) with the flags of stage (the
// ones logfmtIdentityStageOf read from the query as sent), run from its logfmt stage on: the selector is VictoriaLogs'
// read of the raw rows and the stage runs on each entry. nil when the evaluator does not plan the query or the flags
// of the query as sent are not stage's.
func logfmtIdentityEntryPlan(ctx context.Context, query string, stage *logqlpkg.ParserStage, instant bool) *templatePipelinePlan {
	expr, ok := sharedLogQLExpr(query) // read only: the flags are set on a copy of the stage (logfmtFlaggedPlan)
	if !ok {
		return nil
	}
	tp := logfmtFlaggedPlan(ctx, expr, instant, false)
	if tp == nil || len(tp.aggs) > 0 {
		return nil
	}
	if ps, ok := tp.stages[0].(*logqlpkg.ParserStage); !ok || ps.Strict != stage.Strict || ps.KeepEmpty != stage.KeepEmpty {
		return nil
	}
	return tp
}

// logfmtIdentityStageOf is the logfmt stage the identity reads plan's lines with: the flags the query as sent writes
// on it (sentParserFlagsText; the handler text leaves them out), read from the plan of that text
// (lower.LogfmtIdentityFlags); the bare stage when it has none. ok is false when the flags cannot be told.
func logfmtIdentityStageOf(ctx context.Context, plan *queryplan.Plan) (*logqlpkg.ParserStage, bool) {
	sent := sentParserFlagsText(ctx)
	if sent == "" {
		return logfmtIdentityStage, true
	}
	sentPlan := resolvedPlan(sent)
	if sentPlan == nil {
		return nil, false
	}
	strict, keepEmpty, ok := lower.LogfmtIdentityFlags(sentPlan, plan.Root.(*queryplan.RangeAgg))
	switch {
	case !ok:
		return nil, false
	case !strict && !keepEmpty:
		return logfmtIdentityStage, true
	}
	return &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, Strict: strict, KeepEmpty: keepEmpty}, true
}

// logfmtIdentityStepsRoute names the route the identity answers keep their settled steps under.
const logfmtIdentityStepsRoute = "logfmt-identity"

// logfmtIdentityPlan is the plan of a query the identity route answers (lower.RootLogfmtIdentity), with the
// Loki-compatible profile; nil for any other. The plan lowering off (-query-plan-lowering=false) does not turn the
// route away: the string translator reads the stage as one series per stream, without the keys Loki's parser
// extracts, its flags or Loki's series limit, and no other route reads them.
func (p *Proxy) logfmtIdentityPlan(query string) *queryplan.Plan {
	if !p.lokiCompatibleProfile() {
		return nil
	}
	if plan := resolvedPlan(query); lower.RootLogfmtIdentity(plan) {
		return plan
	}
	return nil
}

// logfmtIdentityBase is the text of the identity's read up to the canonical value: the stream selector as the
// lowering writes it (lower.LogfmtIdentitySelector), VictoriaLogs' detected_level chain, which gives a row without a
// stored level the one Loki's ingest gives it (as every route that groups by detected_level reads it), the screen and
// the canonical value, then more. keepStream keeps the row's stream for the exact read.
func (p *Proxy) logfmtIdentityBase(ctx context.Context, plan *queryplan.Plan, keepStream bool, more ...logsql.Pipe) (string, error) {
	selector, err := p.logfmtIdentitySelector(ctx, plan)
	if err != nil {
		return "", err
	}
	return logfmtIdentityText(selector, keepStream, more...), nil
}

// logfmtIdentitySelector is the stream selector of the identity's reads as the lowering writes it
// (lower.LogfmtIdentitySelector).
func (p *Proxy) logfmtIdentitySelector(ctx context.Context, plan *queryplan.Plan) (logsql.FilterExpr, error) {
	lt := p.labelsFor(ctx)
	p.configMu.RLock()
	labelFn := translate.WithStreamLabels(lt.ToVL, nil)
	streamFields := p.streamFieldsMap
	p.configMu.RUnlock()
	prof := lt.withAliases(p.loweringProfile(labelFn, streamFields, p.logsqlCapabilities(), false))
	prof.ServiceNameStreamLabelOnly = p.serviceNameStreamLabelOnly
	return lower.LogfmtIdentitySelector(plan, prof)
}

// logfmtIdentityLineText is the text of a line read (lower.LogfmtIdentityLineStats) or its bound: the selector, then
// more. No level chain and no screen: the proxy names each group from its stream, stored level fields and line.
func logfmtIdentityLineText(selector logsql.FilterExpr, more ...logsql.Pipe) string {
	var b strings.Builder
	b.WriteString(logsql.Query{Filter: selector}.String())
	for _, pipe := range more {
		b.WriteByte(' ')
		b.WriteString(pipe.String())
	}
	return b.String()
}

// logfmtIdentityText is the read's text after selector (logfmtIdentityBase).
func logfmtIdentityText(selector logsql.FilterExpr, keepStream bool, more ...logsql.Pipe) string {
	var b strings.Builder
	b.WriteString(logsql.Query{Filter: selector}.String())
	b.WriteByte(' ')
	b.WriteString(fullLevelChain())
	pipes := lower.LogfmtIdentityScreenPipes()
	if keepStream {
		pipes = append(pipes, logsql.PipeCopy{Pairs: [][2]string{{"_stream", lower.LogfmtIdentityStreamField}}})
	}
	pipes = append(pipes, lower.LogfmtIdentityKeyPipes()...)
	for _, pipe := range append(pipes, more...) {
		b.WriteByte(' ')
		b.WriteString(pipe.String())
	}
	return b.String()
}

// fetchLogfmtIdentityBuckets reads the buckets of every series of the identity: the samples carry their bucket's left
// edge, as fetchBareParserStatsBuckets' do. ok is false for a window the route does not answer.
// addBucketValues adds a stats_query_range group's finite bucket values to entry, at their buckets' times.
func addBucketValues(entry *manualSeriesSamples, values []*fj.Value, start time.Time, bucket time.Duration) {
	for _, pair := range values {
		arr := pair.GetArray()
		if len(arr) < 2 {
			continue
		}
		ts, tsOK := snapSlidingBucketTimestamp(arr[0], start, bucket)
		val, valErr := strconv.ParseFloat(string(arr[1].GetStringBytes()), 64)
		if !tsOK || valErr != nil || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}
		entry.Samples = append(entry.Samples, rangeMetricSample{ts: ts, value: val})
	}
}

func (p *Proxy) fetchLogfmtIdentityBuckets(ctx context.Context, plan *queryplan.Plan, stage *logqlpkg.ParserStage, spec bareParserMetricCompatSpec, evalStart, evalEnd, stepNs int64) (map[string]manualSeriesSamples, bool, error) {
	bucket, ok := slidingStatsBucket(time.Duration(stepNs), spec.rangeWindow)
	if !ok {
		return nil, false, nil
	}
	bytesFunc := spec.funcName == "bytes_over_time" || spec.funcName == "bytes_rate"
	fetchStart := time.Unix(0, evalStart).Add(-spec.rangeWindow)
	fetchEnd := time.Unix(0, evalEnd)
	statsText, err := p.logfmtIdentityBase(ctx, plan, false, lower.LogfmtIdentityStats(bytesFunc)...)
	if err != nil {
		return nil, false, nil
	}
	params := url.Values{}
	params.Set("query", statsText)
	setSlidingStatsRangeParams(params, fetchStart, fetchEnd, bucket)
	// The listings and the probe read only what the stats extent cache does not hold: nothing on a window it holds
	// whole, the new and the fresh buckets of a moved window (logfmtIdentityUncovered).
	from, to, read := p.logfmtIdentityUncovered(ctx, params, fetchStart, fetchEnd)
	screened := logfmtIdentitySpan{from, to, read}
	grid := logfmtIdentityGrid{evalStart: evalStart, evalEnd: evalEnd, step: stepNs, rng: int64(spec.rangeWindow)}
	lines, served, done, held, err := p.fetchLogfmtIdentityLines(ctx, plan, stage, spec, grid, fetchStart, fetchEnd, bucket, bytesFunc, screened)
	if done {
		return lines, served, err
	}
	namer := p.newRootNamer(ctx, nil, spec)
	defer namer.close()
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	if read {
		if !held.covers(from, to) && !p.identityStoredFieldsHeld(ctx, statsText, from, to) {
			return nil, false, nil
		}
		if err := p.logfmtIdentitySeriesProbe(ctx, namer, plan, grid, from, to, limit); err != nil {
			return nil, true, err
		}
	}
	resp, err := p.vlPost(ctx, "/select/logsql/stats_query_range", params)
	if err != nil {
		return nil, true, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, true, p.redactedBackendStatusError("stats_query_range", resp.StatusCode, body)
	}
	body, err := p.readBufferedBackendBody(resp.Body)
	if err != nil {
		return nil, true, err
	}
	v, err := fj.ParseBytes(body)
	if err != nil {
		return nil, true, fmt.Errorf("parse stats_query_range: %w", err)
	}
	if status := string(v.GetStringBytes("status")); status != "success" {
		return nil, true, fmt.Errorf("stats_query_range non-success status: %s", status)
	}
	series := make(map[string]manualSeriesSamples)
	dirtyGroups := map[string]bool{}
	anyDirty := false
	for _, res := range v.GetArray("data", "result") {
		metricObj := res.GetObject("metric")
		sid := string(metricObj.Get(dynamicSeriesHashLabel).GetStringBytes())
		if string(metricObj.Get(lower.LogfmtIdentityDirtyField).GetStringBytes()) == "1" {
			anyDirty = true
			continue
		}
		metric, clean := namer.logfmtIdentityGroupMetric(sid)
		if !clean {
			dirtyGroups[sid], anyDirty = true, true
			continue
		}
		values := res.GetArray("values")
		if !grid.readsAny(values, fetchStart, bucket) {
			continue // every bucket of the group lies between two steps' windows: Loki reads none of its lines
		}
		key := canonicalLabelsKey(metric)
		entry, seen := series[key]
		if !seen {
			if err := seriesLimitCollecting(ctx, len(series), limit); err != nil {
				return nil, true, err
			}
			entry.Metric = metric
		}
		if bytesFunc && string(metricObj.Get("__name__").GetStringBytes()) == "__sample_count" {
			addPresentBuckets(&entry, values, fetchStart, bucket)
			series[key] = entry
			continue
		}
		addBucketValues(&entry, values, fetchStart, bucket)
		series[key] = entry
	}
	if anyDirty {
		if err := p.readLogfmtIdentityRows(ctx, namer, plan, grid, dirtyGroups, fetchStart, fetchEnd, bucket, bytesFunc, series, limit); err != nil {
			return nil, true, err
		}
	}
	for key, entry := range series {
		sort.Slice(entry.Samples, func(i, j int) bool { return entry.Samples[i].ts < entry.Samples[j].ts })
		entry.Samples = mergeEqualBucketSamples(entry.Samples)
		series[key] = entry
	}
	series, err = capBucketSeriesForRequest(ctx, series, limit)
	return series, true, err
}

// logfmtIdentityUncovered is the span (from, to] of the stats read's window (fetchStart, fetchEnd] that the stats extent
// cache does not hold, which the field listings and the series probe read before the stats read; read is false when
// the cache holds every bucket of the window, and then neither runs.
//
// A stored bucket of the stats read was read for a window that passed both. The read's text is the route's alone
// (its __lvp_ fields), the route sends it only after the listings found no other stored field in the window
// (rootStoredFieldsHeld), and the extent cache stores only buckets older than -query-range-freshness, for
// -query-range-extent-cache-ttl, under the tenant's scope: the rows of a stored bucket are rows the listings read, and
// the fresh buckets are always read again. The probe is a cost bound, not the limit check: the series limit is held
// on the series of the assembled answer (seriesLimitCollecting, capBucketSeriesForRequest), stored buckets and read
// ones alike, so a window over the limit answers Loki's error whether or not the probe ran; the uncovered buckets get
// their own probe, so a large uncovered part still meets the limit before its stats read.
//
// The span runs from the first uncovered bucket to the last (the buckets between two gaps are read again by the
// listings and the probe, never left out), whole buckets: VictoriaLogs reads the stats of whole buckets, the ones at
// the window's edges too, and those are the buckets the extent cache keeps.
// logfmtIdentityExtentRequest is the extent cache's request of the window's stats read and the last bucket it keeps,
// ok false when the cache does not answer the read: the same conditions as statsExtentPost.
func (p *Proxy) logfmtIdentityExtentRequest(ctx context.Context, params url.Values) (*statsExtentRequest, int64, bool) {
	if p.cache == nil || p.queryRangeExtentCacheTTL <= 0 || p.cache.MaxEntrySizeBytes() <= 0 {
		return nil, 0, false
	}
	if on, _ := ctx.Value(statsExtentRequestKey{}).(bool); !on {
		return nil, 0, false
	}
	if fetch, _ := ctx.Value(statsExtentFetchKey{}).(bool); fetch {
		return nil, 0, false
	}
	req, ok := p.statsExtentRequestFor(ctx, params)
	if !ok {
		return nil, 0, false
	}
	horizon := cache.Now().Add(-p.queryRangeFreshness).UnixNano()
	return req, statsExtentFloorDiv(horizon+req.offset, req.step) - 1, true
}

// logfmtIdentityWholeSpan is the span (from, to] the line read of the window (fetchStart, fetchEnd] covers on the extent
// cache's grid, held buckets and uncovered ones together; the window itself without the extent cache.
func (p *Proxy) logfmtIdentityWholeSpan(ctx context.Context, params url.Values, fetchStart, fetchEnd time.Time) (from, to time.Time) {
	req, _, ok := p.logfmtIdentityExtentRequest(ctx, params)
	if !ok {
		return fetchStart, fetchEnd
	}
	return logfmtIdentityEdgeSpan(req, req.first, req.last)
}

// logfmtIdentityEdgeSpan is the span (from, to] of whole buckets [first, last] of req's grid: bucket k holds
// VictoriaLogs' [edge(k), edge(k+1)), Loki's (edge(k)-1ns, edge(k+1)-1ns] (setSlidingStatsRangeParams).
func logfmtIdentityEdgeSpan(req *statsExtentRequest, first, last int64) (from, to time.Time) {
	return time.Unix(0, req.edge(first)-1), time.Unix(0, req.edge(last+1)-1)
}

func (p *Proxy) logfmtIdentityUncovered(ctx context.Context, params url.Values, fetchStart, fetchEnd time.Time) (from, to time.Time, read bool) {
	from, to, read, _, _ = p.logfmtIdentityUncoveredGroups(ctx, params, fetchStart, fetchEnd)
	return from, to, read
}

// logfmtIdentityUncoveredGroups is logfmtIdentityUncovered that also counts the distinct groups (stats series) the
// extent cache holds in the window's buckets: the line read bounds them together with the uncovered span's.
// none reports a window of which the extent cache holds no bucket (or that it does not answer): its read is one call
// whose buckets are stored only once its caller has read the answer whole (statsExtentMiss), or one plain call.
func (p *Proxy) logfmtIdentityUncoveredGroups(ctx context.Context, params url.Values, fetchStart, fetchEnd time.Time) (from, to time.Time, read bool, held int, none bool) {
	req, lastStored, ok := p.logfmtIdentityExtentRequest(ctx, params)
	if !ok {
		return fetchStart, fetchEnd, true, 0, true
	}
	if lastStored < req.first {
		from, to = logfmtIdentityEdgeSpan(req, req.first, req.last)
		return from, to, true, 0, true
	}
	// As statsExtentAnswer: a read of these buckets that just finished may still be being stored.
	p.statsExtentPending.wait(ctx, req.key)
	chunks := p.loadStatsExtentChunks(ctx, req, lastStored)
	covered := make([][2]int64, 0, len(chunks))
	groups := map[string]bool{}
	for _, c := range chunks {
		lo, hi := max(c.from, req.first), statsExtentMin(c.to, req.last)
		if lo > hi {
			continue
		}
		covered = append(covered, [2]int64{lo, hi})
		for _, series := range c.series {
			for _, point := range series.points {
				if point.k >= lo && point.k <= hi {
					groups[string(series.labelKey)] = true
					break
				}
			}
		}
	}
	gaps := statsExtentGaps(req.first, req.last, covered)
	if len(gaps) == 0 {
		return fetchStart, fetchEnd, false, len(groups), false
	}
	from, to = logfmtIdentityEdgeSpan(req, gaps[0][0], gaps[len(gaps)-1][1])
	return from, to, true, len(groups), len(covered) == 0
}

// logfmtIdentitySeriesRows is how many rows of the window the series probe reads: twice the rows the window may have
// series, so that a window of a series per line (a timestamp or a request id in every line) is proved over the limit
// by the probe alone, as the bare root's series count does (rootOverSeriesLimit).
func logfmtIdentitySeriesRows(limit int) int { return 2*limit + 2 }

// logfmtIdentitySeriesProbe answers Loki's series limit error for a window whose series are over the limit before the
// stats read, which VictoriaLogs answers with every series at every bucket: the clean canonical values of the
// window's first rows (lower.LogfmtIdentitySeriesProbe) name series the window holds, so more of them than the limit
// is the window's answer. A request that keeps a partial answer at the limit (requestKeepsPartialSeries) reads on, and
// so does a grid whose steps leave lines between their windows (a step above the range): Loki counts only the series
// of lines some step reads, which the window's first rows do not tell.
func (p *Proxy) logfmtIdentitySeriesProbe(ctx context.Context, namer *rootNamer, plan *queryplan.Plan, grid logfmtIdentityGrid, from, to time.Time, limit int) error {
	if limit <= 0 || requestKeepsPartialSeries(ctx) || grid.gapped() {
		return nil
	}
	started := time.Now()
	outcome := "proceed"
	defer func() {
		if p.metrics != nil {
			p.metrics.RecordInternalOperation("logfmt_identity_series_limit", outcome, time.Since(started))
		}
	}()
	text, err := p.logfmtIdentityBase(ctx, plan, false, lower.LogfmtIdentitySeriesProbe(logfmtIdentitySeriesRows(limit))...)
	if err != nil {
		outcome = "failed"
		return nil
	}
	params := url.Values{}
	params.Set("query", text)
	params.Set("start", from.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	params.Set("end", to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		outcome = "failed"
		return nil // the stats read answers the window
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		outcome = "failed"
		return nil
	}
	limited := &io.LimitedReader{R: resp.Body, N: int64(p.limits().BufferedBackendBodyBytes) + 1}
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	names := map[string]bool{}
	for scanner.Scan() {
		var row map[string]string
		if stdjson.Unmarshal(bytes.TrimSpace(scanner.Bytes()), &row) != nil || row[lower.LogfmtIdentityDirtyField] == "1" {
			continue
		}
		metric, clean := namer.logfmtIdentityGroupMetric(row[dynamicSeriesHashLabel])
		if !clean {
			continue
		}
		key := canonicalLabelsKey(metric)
		if names[key] {
			continue
		}
		if err := seriesLimitCollecting(ctx, len(names), limit); err != nil {
			outcome = "over"
			return err
		}
		names[key] = true
	}
	return nil
}

// mergeEqualBucketSamples sums the samples of one bucket (sorted samples): groups that name one series, and read rows.
func mergeEqualBucketSamples(samples []rangeMetricSample) []rangeMetricSample {
	out := samples[:0]
	for _, s := range samples {
		if n := len(out); n > 0 && out[n-1].ts == s.ts {
			out[n-1].value += s.value
			continue
		}
		out = append(out, s)
	}
	return out
}

// logfmtIdentityGroupMetric names a clean group, ok false for a group whose rows are read again: a value the proxy
// marks (logfmtIdentityGroupDirty), or one the detected_level chain left without a level.
func (n *rootNamer) logfmtIdentityGroupMetric(value string) (map[string]string, bool) {
	if logfmtIdentityGroupDirty(value) {
		return nil, false
	}
	if parseStreamLabelsUncached(value)[detectedLevelLabel] == "" {
		return nil, false
	}
	return n.logfmtIdentityMetric(value), true
}

// readLogfmtIdentityRows reads the rows the screen or the group marks and adds each to the series Loki's logfmt reader
// names it with: one sample (its line's bytes for a bytes function) in the bucket that holds it.
func (p *Proxy) readLogfmtIdentityRows(ctx context.Context, namer *rootNamer, plan *queryplan.Plan, grid logfmtIdentityGrid, dirtyGroups map[string]bool, from, to time.Time, bucket time.Duration, bytesFunc bool, series map[string]manualSeriesSamples, limit int) error {
	rowLimit, err := p.manualMetricRowBudget()
	if err != nil {
		return err
	}
	values := make([]string, 0, len(dirtyGroups))
	for v := range dirtyGroups {
		values = append(values, v)
	}
	sort.Strings(values)
	r := &logfmtIdentityRowRead{namer: namer, rowLevels: p.newLogRowLevels(), grid: grid, from: from, to: to, bucket: bucket, bytesFunc: bytesFunc,
		series: series, limit: limit, rowLimit: rowLimit}
	// The rows the screen marks with the first batch of marked groups, then the other groups a batch per read: as many
	// rendered terms as the room the read's own text leaves (logfmtIdentityReadTextBytes). The row bound counts every
	// read's rows.
	marked := logsql.FieldFilter{Field: lower.LogfmtIdentityDirtyField, Op: logsql.FieldOpExact, Value: "1"}
	base, err := p.logfmtIdentityBase(ctx, plan, true, lower.LogfmtIdentityRowPipes(marked, rowLimit+1)...)
	if err != nil {
		return err
	}
	room := logfmtIdentityReadTextBytes - (len(base) - len(marked.String())) - logfmtIdentityReadTextSlack
	type read struct {
		filter logsql.FilterExpr
		first  bool
		want   map[string]bool
	}
	var reads []read
	for first := true; first || len(values) > 0; first = false {
		var any logsql.AnyOf
		used := 0
		rd := read{first: first, want: map[string]bool{}}
		if first {
			any = append(any, marked)
			used = len(marked.String())
		}
		for len(values) > 0 {
			term := logfmtIdentityGroupTerm(values[0], room-len(marked.String())-len(" or "))
			size := len(term.String()) + len(" or ")
			if len(any) > 0 && used+size > room {
				break
			}
			any = append(any, term)
			rd.want[values[0]] = true
			used += size
			values = values[1:]
		}
		rd.filter = any
		if len(any) == 1 {
			rd.filter = any[0]
		}
		reads = append(reads, rd)
	}
	if len(reads) > logfmtIdentityExactReads || room < logfmtIdentityReadTextSlack {
		// One read of the whole window: its rows of the marked values and marks are kept.
		all := read{filter: logsql.Wildcard{}, first: true, want: map[string]bool{}}
		for v := range dirtyGroups {
			all.want[v] = true
		}
		reads = []read{all}
	}
	for _, rd := range reads {
		r.first, r.want = rd.first, rd.want
		if err := p.readLogfmtIdentityBatch(ctx, plan, rd.filter, r); err != nil {
			return err
		}
	}
	r.dedupePresence()
	return nil
}

// logfmtIdentityGroupTerm is the filter of one marked canonical value in an exact read: the value, or, for a value
// whose rendered filter is longer than room (a group of a long line), the longest prefix of it, cut at a character,
// whose filter fits half of room. A prefix also keeps rows of other values; the read keeps only the rows of the
// values it names (logfmtIdentityRowRead.counts). Every row a read returns counts against the row bound, the other
// values' rows too: the read's limit then cannot leave out a row of its own values unseen.
func logfmtIdentityGroupTerm(value string, room int) logsql.FieldFilter {
	exact := logsql.FieldFilter{Field: dynamicSeriesHashLabel, Op: logsql.FieldOpExact, Value: value}
	if len(exact.String()) <= room {
		return exact
	}
	prefix := logsql.FieldFilter{Field: dynamicSeriesHashLabel, Op: logsql.FieldOpExactPrefix}
	n := max(min(len(value), room/2), 0)
	for ; n > 0; n-- {
		if n < len(value) && !utf8.RuneStart(value[n]) {
			continue
		}
		prefix.Value = value[:n]
		if len(prefix.String()) <= room/2 {
			break
		}
	}
	prefix.Value = value[:n]
	return prefix
}

// logfmtIdentityRowRead is the state of the exact read across its batches.
type logfmtIdentityRowRead struct {
	namer           *rootNamer
	rowLevels       logRowLevels
	grid            logfmtIdentityGrid
	from, to        time.Time
	bucket          time.Duration
	bytesFunc       bool
	series          map[string]manualSeriesSamples
	limit, rowLimit int
	rows            int
	// first says the read is the first, which holds the rows the screen marks; want are the marked canonical values
	// the read names.
	first bool
	want  map[string]bool
}

// counts reports whether a row the read returns is one of its own: a row the screen marks, in the first read, or a row
// of a canonical value the read names. A row of another value (a prefix filter's, or a marked row a later read's
// value also holds) is counted by the read that names it.
func (r *logfmtIdentityRowRead) counts(entry map[string]interface{}) bool {
	if asString(entry[lower.LogfmtIdentityDirtyField]) == "1" {
		return r.first
	}
	return r.want[asString(entry[dynamicSeriesHashLabel])]
}

// readLogfmtIdentityBatch reads the rows filter keeps and adds each to its series.
func (p *Proxy) readLogfmtIdentityBatch(ctx context.Context, plan *queryplan.Plan, filter logsql.FilterExpr, r *logfmtIdentityRowRead) error {
	text, err := p.logfmtIdentityBase(ctx, plan, true, lower.LogfmtIdentityRowPipes(filter, r.rowLimit-r.rows+1)...)
	if err != nil {
		return err
	}
	params := url.Values{}
	params.Set("query", text)
	params.Set("start", r.from.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	params.Set("end", r.to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return p.redactedBackendStatusError("", resp.StatusCode, body)
	}
	limited := &io.LimitedReader{R: resp.Body, N: int64(p.limits().BufferedBackendBodyBytes) + 1}
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	namer, rowLevels, series, limit, rowLimit, bytesFunc := r.namer, &r.rowLevels, r.series, r.limit, r.rowLimit, r.bytesFunc
	anchor, size := r.from.UnixNano(), int64(r.bucket)
	for scanner.Scan() {
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		r.rows++
		if r.rows > rowLimit {
			return manualRowLimitError(rowLimit)
		}
		var entry map[string]interface{}
		if err := stdjson.Unmarshal(line, &entry); err != nil || !r.counts(entry) {
			continue
		}
		delete(entry, lower.LogfmtIdentityDirtyField)
		delete(entry, dynamicSeriesHashLabel)
		tsNanos, ok := parseFlexibleUnixNanos(asString(entry["_time"]))
		if !ok {
			continue
		}
		edge := logfmtIdentityRowEdge(tsNanos, anchor, size)
		if _, read := r.grid.stepReading(edge, size); !read {
			continue // between two steps' windows: Loki never reads it
		}
		msg, _ := entry["_msg"].(string)
		labels := namer.logfmtIdentityRowLabels(entry, rowLevels)
		if labels[errorLabel] != "" {
			return lokiPipelineError(labels)
		}
		key := canonicalLabelsKey(labels)
		s, seen := series[key]
		if !seen {
			if err := seriesLimitCollecting(ctx, len(series), limit); err != nil {
				return err
			}
			s.Metric = labels
		}
		value := 1.0
		if bytesFunc {
			value = float64(len(msg))
			s.PresentBuckets = append(s.PresentBuckets, edge)
		}
		s.Samples = append(s.Samples, rangeMetricSample{ts: edge, value: value})
		series[key] = s
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if limited.N <= 0 {
		return statsBodyOverBound(int64(p.limits().BufferedBackendBodyBytes))
	}
	return nil
}

// logfmtIdentityRowEdge is the left edge L of the bucket (L, L+size] of the grid at anchor that holds a row at ts.
func logfmtIdentityRowEdge(ts, anchor, size int64) int64 {
	k := (ts - anchor - 1) / size
	if ts-anchor-1 < 0 && (ts-anchor-1)%size != 0 {
		k--
	}
	return anchor + k*size
}

// dedupePresence leaves each series one present mark per bucket.
func (r *logfmtIdentityRowRead) dedupePresence() {
	for key, s := range r.series {
		if len(s.PresentBuckets) < 2 {
			continue
		}
		sort.Slice(s.PresentBuckets, func(i, j int) bool { return s.PresentBuckets[i] < s.PresentBuckets[j] })
		out := s.PresentBuckets[:1]
		for _, b := range s.PresentBuckets[1:] {
			if b != out[len(out)-1] {
				out = append(out, b)
			}
		}
		s.PresentBuckets = out
		r.series[key] = s
	}
}

// flagsNeutralHintTTL is how long a replica remembers that a wrapped flagged query's window was neutral.
const flagsNeutralHintTTL = 10 * time.Minute

// flagsNeutralHintKey is the key of the hint of the query bare over a range: kept in this replica's memory alone (a
// start-up reads without it), per tenant and auth scope.
func (p *Proxy) flagsNeutralHintKey(ctx context.Context, bare string, rng time.Duration) string {
	return p.metadataFieldNamesCacheKey(ctx, "flags_neutral_hint:v1:", url.Values{"query": {bare}, "range": {rng.String()}})
}

// flagsNeutralHinted reports whether the last request of the query found its window neutral.
func (p *Proxy) flagsNeutralHinted(ctx context.Context, key string) bool {
	if p.cache == nil {
		return false
	}
	v, ok := p.cachePeek(ctx, p.cache, key)
	return ok && len(v) == 1 && v[0] == 1
}

// storeFlagsNeutralHint keeps the verdict of a window the bound and the list both decided.
func (p *Proxy) storeFlagsNeutralHint(ctx context.Context, key string, neutral bool) {
	if p.cache == nil {
		return
	}
	b := byte(0)
	if neutral {
		b = 1
	}
	p.cache.SetLocalOnlyWithTTL(key, []byte{b}, flagsNeutralHintTTL)
}
