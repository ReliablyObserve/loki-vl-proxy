package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"slices"
	"strconv"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// identityWithoutPhase says where in a request's dispatch serveLogfmtIdentityWithout is called. A range request's sum
// by (the unterminated-quote screen) is served before the settled steps are read; its without aggregation after
// them (identityWithoutAfterSteps), inside the steps' evaluation, so the folded answer is kept per settled step and a
// moved or refreshed window folds only the steps it does not hold. An instant query has no steps and takes both at
// once.
type identityWithoutPhase int

const (
	identityWithoutBeforeSteps identityWithoutPhase = iota
	identityWithoutAfterSteps
	identityWithoutInstant
)

// serveLogfmtIdentityWithout answers vector aggregations whose innermost one has a `without` clause over a bare
// `| logfmt` range function of the identity's shape (lower.WithoutOverLogfmtIdentity). Loki groups such a clause by every label of the
// operand's series but the excluded ones, the keys the parser extracts included; the handlers' stats read groups by
// the stream alone, so the extracted keys never reached a series. The range function is asked alone through the
// identity route (askIdentityLeaf: its stats reads, settled steps and caches, as the function asked by a client) under
// the folded operands' ceiling, the aggregations run on its answer here (aggregateIdentityLeaf), and the request's
// series limit is held on the aggregation's own series (holdWrappedSeriesLimit), as Loki counts it. A request that
// keeps partial series (Logs Drilldown), a range function with an offset, and a leaf the identity route turns away or
// refuses are left to the handlers.
//
// A window of more distinct lines than identityWithoutLineCeiling is one the identity route does not read: the window's distinct lines are counted first (lower.LogfmtIdentityLineBound, the count the identity route
// reads again from the request), the handlers' answer asked beside the count, and past the ceiling that answer is the
// query's, at the handlers' time (the open past-bound case keeps the handlers' series). The verdict is kept on this
// replica (memory only) per range function and window length, so a moved or refreshed window asks the handlers or
// the identity route alone.
func (p *Proxy) serveLogfmtIdentityWithout(w http.ResponseWriter, r *http.Request, query string, instant bool, phase identityWithoutPhase) (int, bool) {
	q, ok := p.identityWithoutQueryOf(r, query, instant, phase)
	if !ok {
		return 0, false
	}
	started := time.Now()
	r = r.WithContext(withLineBoundCounts(r.Context()))
	ctx := r.Context()
	if !q.without {
		switch status, outcome := p.serveSumByUnterminatedScreen(w, r, query, instant, q.plan, q.tp, q.from, q.end, started); outcome {
		case sumByScreenServed:
			return status, true
		case sumByScreenDeclined:
			return 0, false
		}
	}
	memo := p.identityWithoutMemoKey(ctx, q.text, q.end.Sub(q.from))
	folded := wrappedReducesSeries(q.tp)
	leafText, perSecond := countingLeaf(q.tp, q.ra, q.text)
	foldable := q.foldable(r, instant, perSecond)
	answerOn := func(rr *http.Request, endNs int64, streams bool) *bufferedResponseWriter {
		typed := identityLeafFoldFor(rr, q.tp, instant, perSecond)
		if typed != nil {
			typed.streams = streams && endNs == 0
			if typed.streams {
				// A busy sum's buckets are kept under it. Its line read is named by its own key (identityFoldHoursFor):
				// the stream label names the query was translated with, known only after a selector's first answer,
				// change no bucket, so a window's first answer is found by the next.
				typed.hoursKey = p.queryStepsBaseKeyNamed(rr, query, false)
			}
		}
		child := p.askIdentityLeaf(withIdentityLeafFold(rr, typed), leafText, instant, endNs, folded)
		switch {
		case child.code != http.StatusOK:
		case typed != nil && typed.pending != nil:
			child.foldPending, child.foldLines = typed.pending, typed.prefolded && typed.hoursRead
		case typed != nil && typed.folded:
			child.body = aggregateFoldedLeaf(typed.body, q.tp, !instant, perSecond)
		default:
			child.body = aggregateCountedLeaf(child.body, q.tp, !instant, perSecond)
		}
		return child
	}
	var res *bufferedResponseWriter
	witnessed := false
	if run, _ := ctx.Value(queryStepsRunKey{}).(*queryStepsRun); foldable && run.missingOf(logfmtIdentityWithoutNestedStepsRoute) {
		// A missing range of a nested without whose kept steps this route evaluated: only this route's steps merge
		// with them, and every evaluator of it writes each step alike, so the range is read folded at once, without
		// the count of its lines and the handlers' answer beside it. Any answer but a 200 is decided as before.
		if held := answerOn(r, 0, true); held.code == http.StatusOK {
			res, witnessed = held, true
			p.recordLogfmtIdentityLine("wrapped_without_kept_route", time.Time{})
		}
	}
	if res == nil {
		status, outcome, decided, lead := p.decideIdentityWithout(w, r, query, instant, q, memo, foldable, started, answerOn)
		switch outcome {
		case sumByScreenServed:
			return status, true
		case sumByScreenDeclined:
			return 0, false
		}
		witnessed = decided
		if lead != nil {
			res = lead.wait()
		}
	}
	if res == nil {
		res = answerOn(r, 0, witnessed)
	}
	if !identityWithoutAnswerStands(res, folded, witnessed) {
		p.rememberIdentityWithoutHere(memo, identityWithoutPast) // no count: a failed read is this replica's alone
		p.recordLogfmtIdentityLine("wrapped_without_refused", started)
		return 0, false
	}
	p.recordLogfmtIdentityLine("wrapped_without", started)
	if res.foldPending != nil {
		if status, done := p.writeIdentityLeafFold(w, r, res); done {
			return status, true
		}
	}
	if folded {
		res = p.holdWrappedSeriesLimit(r, res, func(endNs int64) *bufferedResponseWriter { return answerOn(r, endNs, false) }, instant)
	}
	if !instant && res.code == http.StatusOK {
		// Each step of the folded answer is a function of its own window's lines, so the steps are kept for a moved
		// or refreshed window (query_range_steps.go).
		route := logfmtIdentityWithoutStepsRoute
		switch {
		case lower.NestedWithoutStepsExact(resolvedPlan(query)): // the whole query's levels (q.plan is the leaf's)
			// Levels over the without whose steps every evaluator of this route answers alike: the steps of a busy
			// window's line read and of a short missing range within the ceiling merge (identityWithoutNestedSteps).
			route = logfmtIdentityWithoutNestedStepsRoute
		case res.foldLines:
			route = logfmtIdentityWithoutLinesStepsRoute
		}
		armCompleteQuerySteps(r, route, started.UnixNano())
	}
	return writeLabelReplaced(w, res, labelTransforms{}), true
}

// identityWithoutQuery is a request serveLogfmtIdentityWithout answers: its aggregations, its range function (leaf,
// ra, text) and plan, and its window (from: the first step's window start).
type identityWithoutQuery struct {
	without         bool
	tp              *templatePipelinePlan
	ra              *logqlpkg.RangeAggregation
	text            string
	plan            *queryplan.Plan
	from, end       time.Time
	step            time.Duration
	insideStepsRead bool
}

// identityWithoutQueryOf reads the request (ok false for one the route does not answer: not its shape in phase, a
// range function with an offset, one the identity route does not plan).
func (p *Proxy) identityWithoutQueryOf(r *http.Request, query string, instant bool, phase identityWithoutPhase) (identityWithoutQuery, bool) {
	var q identityWithoutQuery
	var eligible bool
	if q.without, eligible = p.identityWithoutShape(r, query, phase); !eligible {
		return q, false
	}
	expr, ok := sharedLogQLExpr(query) // read only
	if !ok {
		return q, false
	}
	if q.tp = logfmtFlaggedPlan(r.Context(), expr, instant, false); q.tp == nil || len(q.tp.aggs) == 0 {
		return q, false
	}
	leaf, ra := innermostRangeAggregation(expr)
	if ra == nil || ra.Offset != "" {
		return q, false
	}
	q.ra, q.text = ra, leaf.String()
	if q.plan = p.logfmtIdentityPlan(q.text); q.plan == nil {
		return q, false
	}
	start, end, step, err := orderedJSONMetricTimes(r, !instant)
	if err != nil {
		return q, false
	}
	q.from, q.end, q.step = start.Add(-ra.RangeDuration), end, step
	run, _ := r.Context().Value(queryStepsRunKey{}).(*queryStepsRun)
	q.insideStepsRead = !run.foldsLeaf()
	return q, true
}

// foldable reports the shape the identity route answers past the line ceiling, for a window holding a line the parser
// may name a label from (witnessed): a without aggregation (sum, count, min, max, avg) over a count, a rate or their
// byte forms, and any levels of those over it (semantics/logfmt-identity-without-busy-nested-range), whose leaf's line
// read is named as it arrives (a sum's groups folded at once) and folded level by level as the answer is built, the
// series limit held on the answer's series, which streams (identityLeafFold.streams). Any other window past the
// ceiling is the handlers' answer, as before; so is a missing range the settled steps evaluate (queryStepsRun.inner),
// whose leaf is not read folded (fetchLogfmtIdentityLines), unless the query is a nested without whose steps merge
// across the route's evaluators (queryStepsRun.foldsLeaf).
func (q identityWithoutQuery) foldable(r *http.Request, instant bool, perSecond float64) bool {
	fold := identityLeafFoldFor(r, q.tp, instant, perSecond)
	return !q.insideStepsRead && q.without && !templateKeepsEmpty(q.tp.stages) && fold != nil && len(fold.outer) == len(q.tp.aggs)-1 &&
		slices.Contains([]logqlpkg.RangeOp{logqlpkg.RangeRate, logqlpkg.RangeBytesRate, logqlpkg.RangeCountOverTime, logqlpkg.RangeBytesOverTime}, q.ra.Op)
}

// decideIdentityWithout decides from the verdict this replica keeps for the range function over this window length
// (or, unknown, from the count of the window's distinct lines, serveWithoutPastBound) whether the answer was written
// (sumByScreenServed), the request is the handlers' (sumByScreenDeclined), or the identity route answers it: witnessed
// (past the ceiling, its leaf read folded) or not, the leaf's answer perhaps asked already (lead).
func (p *Proxy) decideIdentityWithout(w http.ResponseWriter, r *http.Request, query string, instant bool, q identityWithoutQuery, memo string, foldable bool, started time.Time, answerOn func(*http.Request, int64, bool) *bufferedResponseWriter) (int, sumByScreen, bool, *identityWithoutLead) {
	ctx := r.Context()
	var split func() (int, bool)
	if !q.without {
		split = func() (int, bool) { return p.serveSumByAlikeSplit(w, r, query, instant, q.tp, q.from, q.end) }
	}
	switch p.identityWithoutVerdict(ctx, memo) {
	case identityWithoutPast:
		if split != nil {
			if status, ok := split(); ok {
				return status, sumByScreenServed, false, nil
			}
		}
		if !foldable || !p.identityWithoutWitnessed(ctx, q.plan, q.from, q.end) {
			p.recordLogfmtIdentityLine("wrapped_without_past_memo", started)
			return 0, sumByScreenDeclined, false, nil
		}
		p.recordLogfmtIdentityLine("wrapped_without_past_witnessed", time.Time{})
		return 0, sumByScreenWitnessed, true, nil
	case identityWithoutUnknown:
		status, outcome, lead := p.serveWithoutPastBound(w, r, query, instant, q.plan, memo, q.text, q.from, q.end, q.step, started, split, foldable, func(rr *http.Request) *bufferedResponseWriter { return answerOn(rr, 0, false) })
		return status, outcome, outcome == sumByScreenWitnessed, lead
	}
	return 0, sumByScreenDirty, false, nil
}

// identityWithoutAnswerStands reports whether the leaf's answer res is the query's: a 200, the range function's own
// error where nothing above it reduces its series, or past the ceiling (witnessed) any error but unavailability (the
// leaf held the series limit on the sum's own groups and its samples to their bound; the handlers' answer drops the
// labels the lines name). Otherwise the handlers answer.
func identityWithoutAnswerStands(res *bufferedResponseWriter, folded, witnessed bool) bool {
	switch {
	case res.code == http.StatusOK:
		return true
	case !folded && res.code == http.StatusBadRequest:
		return true
	case witnessed && res.code != http.StatusServiceUnavailable:
		return true
	}
	return false
}

// identityWithoutShape reports whether the request is one this route answers in phase (eligible), and whether it is a
// without aggregation (otherwise a sum by, screened for lines whose quote never closes).
func (p *Proxy) identityWithoutShape(r *http.Request, query string, phase identityWithoutPhase) (without, eligible bool) {
	ctx := r.Context()
	if !p.lokiCompatibleProfile() || requestKeepsPartialSeries(ctx) || sentParserFlagsText(ctx) != "" {
		return false, false
	}
	if asked, _ := ctx.Value(identityWithoutHandlersKey{}).(bool); asked {
		return false, false // the handlers' answer asked beside the count
	}
	root := resolvedPlan(query)
	without = lower.WithoutOverLogfmtIdentity(root)
	if !without && (!lower.SumByOverLogfmtIdentity(root) || ctx.Value(flagScreenAnswerKey{}) != nil) {
		return false, false // not a sum by over the identity's shape, or the flag screen read this window
	}
	if without != (phase != identityWithoutBeforeSteps) && phase != identityWithoutInstant {
		return false, false // the other phase's shape
	}
	return without, true
}

// serveWithoutPastBound counts the distinct lines of the window beside the handlers' answer (the verdict of the range
// function over this window length is not known): past the line ceiling the handlers' answer is the
// query's and is written (sumByScreenServed), the verdict is kept either way; within it the request goes on to the
// identity route (sumByScreenDirty), and sumByScreenDeclined leaves it to the handlers.
func (p *Proxy) serveWithoutPastBound(w http.ResponseWriter, r *http.Request, query string, instant bool, plan *queryplan.Plan, memo, text string, from, end time.Time, step time.Duration, started time.Time, split func() (int, bool), witness bool, ask func(*http.Request) *bufferedResponseWriter) (int, sumByScreen, *identityWithoutLead) {
	ctx := r.Context()
	selector, err := p.logfmtIdentitySelector(ctx, plan)
	if err != nil {
		return 0, sumByScreenDeclined, nil
	}
	lineText := logfmtIdentityLineText(selector, lower.LogfmtIdentityLineBound(identityWithoutLineCeiling)...)
	lineByHour := logfmtIdentityLineText(selector, lower.LogfmtIdentityLineBoundByHour(identityWithoutLineCeiling)...)
	// The window's newest identityWithoutSlice is counted alone first: a slice past the ceiling settles the window, and
	// the handlers then answer it as they would without this route (settled steps read and kept; nothing asked
	// beside, nothing left running on the backend).
	hedge, emptySlice := true, false
	if sliceFrom := end.Add(-identityWithoutSlice); sliceFrom.After(from) {
		w, k := p.logfmtIdentityLinesWithin(ctx, lineText, lineByHour, sliceFrom, end, identityWithoutLineCeiling)
		if k && !w {
			p.rememberIdentityWithout(ctx, memo, identityWithoutPast)
			if witness && p.identityWithoutWitnessed(ctx, plan, from, end) {
				p.recordLogfmtIdentityLine("wrapped_without_past_witnessed", time.Time{})
				return 0, sumByScreenWitnessed, nil
			}
			if split != nil {
				if status, ok := split(); ok {
					return status, sumByScreenServed, nil
				}
			}
			p.recordLogfmtIdentityLine("wrapped_without_past", started)
			return 0, sumByScreenDeclined, nil
		}
		if counts, key := lineBoundCountOf(ctx, lineText, sliceFrom, end, identityWithoutLineCeiling); k {
			// A slice holding some lines but few is a live selection of few distinct lines, which the window holds few
			// more of; an empty slice says nothing of the window.
			if n, ok := counts.exact(key); ok {
				emptySlice = n == 0
				hedge = emptySlice || n >= identityWithoutHedgeLines
			}
		}
	}
	handlers, beside := identityWithoutHandlersRequest(r, query)
	wait, stop, release := p.askUnflaggedBeside(handlers, query, instant, hedge && !p.flagScreenAskAfter)
	// The identity route's answer is asked beside the count too (its own bound waits for this count, lineBoundCounts), so a
	// window within the ceiling does not wait for the count before its listings run. Past the ceiling it is dropped.
	var lead *identityWithoutLead
	bound := newCountRegistration() // the lead starts once this count is registered, so it waits for it
	// After an empty slice the handlers are asked beside the count instead, and the identity route waits for the verdict.
	if !emptySlice && !p.flagScreenAskAfter && !p.identityWithoutLeadOff {
		lead = startIdentityWithoutLead(r, bound, ask)
	}
	// The count spans a step more before the window, as the identity route's own count does, so that count is answered
	// from this one (lineBoundCounts) instead of another read.
	within, known := p.logfmtIdentityLinesWithinFirst(ctx, bound.done, lineText, lineByHour, from.Add(-max(step, 0)), end, identityWithoutLineCeiling)
	if known && !within {
		p.rememberIdentityWithout(ctx, memo, identityWithoutPast)
		if witness && p.identityWithoutWitnessed(ctx, plan, from, end) {
			// The lead read the leaf as a window within the ceiling: the witnessed window's leaf is read again folded.
			lead.drop()
			stop()
			release()
			p.recordLogfmtIdentityLine("wrapped_without_past_witnessed", time.Time{})
			return 0, sumByScreenWitnessed, nil
		}
		lead.drop()
		res := wait()
		release()
		if res == nil {
			return 0, sumByScreenDeclined, nil
		}
		if split != nil {
			// Lines that write a grouping label's key twice are read by the handlers' answer in VictoriaLogs' order of
			// spellings: such a window is answered by the split of its lines instead.
			if status, ok := split(); ok {
				return status, sumByScreenServed, nil
			}
		}
		p.recordLogfmtIdentityLine("wrapped_without_past", started)
		beside.armOn(r) // the handlers' answer is the query's: its steps are kept as this request's
		return writeLabelReplaced(w, res, labelTransforms{}), sumByScreenServed, nil
	}
	stop()
	release()
	if known {
		p.rememberIdentityWithout(ctx, memo, identityWithoutWithin)
	}
	return 0, sumByScreenDirty, lead
}

// writeIdentityLeafFold builds res's pending fold (identityLeafFold.pending) where the query's answer is written: an
// answer past the buffered bound streams to the client once the request's series limit, held on the answer's own
// series as Loki holds it, lets it, and is not kept as settled steps (its route is armed for an answer held whole only). done
// is true when the answer or its error was written; otherwise res holds the answer, within the bound, for the caller
// to write as any other.
func (p *Proxy) writeIdentityLeafFold(w http.ResponseWriter, r *http.Request, res *bufferedResponseWriter) (int, bool) {
	ctx := r.Context()
	build := res.foldPending
	res.foldPending = nil
	if finish := p.armAnswerStreamNow(ctx, w, r.Header.Get("X-Scope-OrgID")); finish != nil {
		defer finish()
	}
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	check := func(series int) error {
		if limit > 0 && series > limit {
			return newSeriesLimitError(ctx, limit)
		}
		return nil
	}
	stream := p.answerStreamForFold(ctx, w)
	body, err := build(stream, check)
	if stream != nil && stream.started {
		if err == nil {
			err = stream.finish()
		}
		if err != nil {
			stream.abort(err)
		}
		p.recordLogfmtIdentityLine("wrapped_without_streamed", time.Time{})
		return http.StatusOK, true
	}
	if err != nil {
		return p.fail(w, r, err), true
	}
	res.body = body
	return 0, false
}

// identityWithoutWitnessed reports a window past the line ceiling that holds a line the parser may name a label from
// (lower.LogfmtKeyWitness), or that cannot be told to hold none: the handlers' answer groups by the stream alone, which is
// the query's only for a window whose parser adds no label, so such a window is the identity route's whatever its
// lines. A window's settled hours found clean are kept and shared as the flag screen keeps its verdicts.
func (p *Proxy) identityWithoutWitnessed(ctx context.Context, plan *queryplan.Plan, from, end time.Time) bool {
	selector, err := p.logfmtIdentitySelector(ctx, plan)
	if err != nil {
		return true
	}
	screen := flagScreen{candidates: lower.LogfmtKeyWitness(), alike: func(map[string]interface{}) bool { return false }}
	found, ok := p.logfmtFlagCandidates(ctx, selector, from, end, screen, 0)
	return !ok || !found.clean
}

// identityWithoutLead is the identity route's answer of the range function asked while the window's distinct lines are
// still being counted: kept when the count is within the ceiling, dropped (cancelled and drained, nothing of it stored
// or answered) when it is past it.
type identityWithoutLead struct {
	stop context.CancelFunc
	done chan *bufferedResponseWriter
	res  *bufferedResponseWriter
	got  bool
}

// startIdentityWithoutLead asks the leaf of r in the background once bound is registered, under a context its drop ends.
func startIdentityWithoutLead(r *http.Request, bound countRegistration, ask func(*http.Request) *bufferedResponseWriter) *identityWithoutLead {
	ctx, stop := context.WithCancel(r.Context())
	l := &identityWithoutLead{stop: stop, done: make(chan *bufferedResponseWriter, 1)}
	go func() {
		defer func() {
			if v := recover(); v != nil {
				l.done <- nil // the panic value can hold query text, so it is not logged: the caller asks again
			}
		}()
		bound.wait(ctx)
		l.done <- ask(r.WithContext(ctx))
	}()
	return l
}

// wait returns the leaf's answer (nil when it ended with the request or panicked: the caller asks it again).
func (l *identityWithoutLead) wait() *bufferedResponseWriter {
	if l == nil {
		return nil
	}
	if !l.got {
		l.got, l.res = true, <-l.done
	}
	return l.res
}

// drop cancels the leaf's read and waits for it to end, so nothing of it runs on after the request's answer.
func (l *identityWithoutLead) drop() {
	if l == nil {
		return
	}
	l.stop()
	l.wait()
}

// identityWithoutSlice is the newest part of a window whose distinct lines are counted first: a part holding more
// lines than the ceiling settles the window (it holds no fewer), and a busy selection fills the ceiling within it in a
// fraction of the whole window's scan (measured on a busy service over 24h: the capped count of the window 640 ms, of
// its last ten minutes a few tens).
const identityWithoutSlice = 10 * time.Minute

// identityWithoutHedgeLines is the distinct lines the newest slice holds from which the handlers' answer is asked
// beside the whole window's count (an empty slice says nothing of the window and asks them too): a slice holding some lines but well under it (a quarter of the ceiling) is a window that almost always
// holds the ceiling's lines or fewer, and asking the handlers beside would only share the backend's time with the
// count and the identity route's two listings (measured on a small selection: those three take 40 ms each alone and
// 75 ms each together with the handlers' read). A window that proves past the ceiling after all asks the
// handlers once the count is back, once per replica and window length (the verdict is kept).
const identityWithoutHedgeLines = identityWithoutLineCeiling / 4

// identityWithoutLineCeiling is the most distinct lines a window holds for the identity route to read it for a without
// aggregation: the route groups the window's lines again in every bucket and folds each one's labels in the proxy,
// so the read of a busy selection costs the handlers' answer many times over (measured: a five-minute front of a
// busy service, 3.6 MB of per-line series, 660 ms of proxy time against 14 ms for the handlers' answer). Past it the
// handlers' answer is the query's, as past the operand ceiling (foldedGroupsSeriesCeiling), at the handlers' time.
const identityWithoutLineCeiling = 2000

// logfmtIdentityWithoutStepsRoute names the route of the settled steps this route's folded answers are kept under: a
// step folded here is never merged with one another route evaluated.
const logfmtIdentityWithoutStepsRoute = "logfmt-identity-without"

// logfmtIdentityWithoutLinesStepsRoute names the steps of a busy sum's answer, folded from its line read past the
// line ceiling: the missing steps of a moved window take another route under the ceiling, so they are never evaluated
// apart to merge with these (serveQueryRangeSteps); the window's kept buckets serve it (identity_fold_hours).
const logfmtIdentityWithoutLinesStepsRoute = "logfmt-identity-without-lines"

// logfmtIdentityWithoutNestedStepsRoute names the steps of a nested without's folded answer whose every step is the same
// number whichever of this route's evaluators folds it (lower.NestedWithoutStepsExact): the line read past the ceiling
// (the prefolded groups, folded again by the levels above) and the read within it. A moved window's missing range,
// within the ceiling or past it (queryStepsRun.foldsLeaf), is then evaluated apart and merged with the kept steps, as
// Loki's results cache merges its splits; a missing range the handlers answer (no key witnessed) keeps their route, so
// it is never merged and the whole window is evaluated. Its answers are keyed apart
// (nestedIdentityWithoutResponseKeyVersion), so no step an earlier build kept from the handlers' answer is read.
const logfmtIdentityWithoutNestedStepsRoute = "logfmt-identity-without-nested"

// screenUnterminatedQuotes screens the window [from, end] of a sum by over a bare logfmt range function for the lines
// whose quoted value never closes (lower.LogfmtUnterminatedQuoteCandidates) and the lines that write a grouping
// label's key twice in any spelling (lower.LogfmtAlikeKeyCandidates, groups), the lines Loki's reader and
// VictoriaLogs' unpack_logfmt read otherwise. The handlers' answer is asked beside the screen; a window without such a
// line is that answer, so clean is true and res is it (nil when the request ended first). The screen is the flag
// screen's (logfmtFlagCandidates): its clean verdicts are kept per settled hour and shared with the other replicas, a
// moved window counts only the hours no verdict covers. A window with such a line, or one the screen does not answer,
// drops the handlers' answer and is left to the identity route.
func (p *Proxy) screenUnterminatedQuotes(r *http.Request, query string, instant bool, selector logsql.FilterExpr, groups []string, from, end time.Time) (res *bufferedResponseWriter, clean bool) {
	ctx := r.Context()
	handlers := r.WithContext(context.WithValue(context.WithValue(ctx, identityWithoutHandlersKey{}, true), queryStepsRunKey{}, (*queryStepsRun)(nil)))
	// A window the screen finds clean is read with the lowering's first-wins pipes: a line of simple logfmt that writes a
	// grouping key twice is read as Loki reads it by the one stats read (logfmt_first_wins.go).
	firstWins := p.firstWinsReads(r, query, groups)
	if firstWins {
		handlers = withLogfmtFirstWins(handlers)
	}
	besides := !p.flagScreenAskAfter && !p.flagScreenSawCandidates(ctx, query)
	wait, stop, release := p.askUnflaggedBeside(handlers, query, instant, besides)
	defer release()
	candidates, named := alikeKeyCandidates(lower.LogfmtUnterminatedQuoteCandidates(), groups, firstWins)
	if !named {
		// A grouping label the alike-key screen does not name: the window is not proven clean.
		p.rememberFlagScreenCandidates(ctx, query)
		stop()
		return nil, false
	}
	screen := flagScreen{
		candidates: candidates,
		alike:      func(map[string]interface{}) bool { return false }, // a line the filter matches is read otherwise
	}
	found, ok := p.logfmtFlagCandidates(ctx, selector, from, end, screen, 0)
	if !ok || !found.clean {
		p.rememberFlagScreenCandidates(ctx, query)
		stop()
		return nil, false
	}
	return wait(), true
}

// identityWithoutHandlersKey marks the handlers' answer of a without aggregation asked beside its line count
// (serveLogfmtIdentityWithout): the handlers answer it, not the identity's operand.
type identityWithoutHandlersKey struct{}

// identityWithoutHandlersRequest is r as the handlers' answer is asked beside the window's line count. Of a nested without
// whose steps merge across the route's evaluators (lower.NestedWithoutStepsExact) it carries a run of its own (beside),
// which askUnflagged gives the handlers' request: the settled steps are neither read nor kept for that answer, which the
// count drops for a window whose lines name labels (the handlers group by the stream alone). Kept under the query's key,
// its steps would answer a later window of those steps, or refuse its merge; the route keeps them only when it writes
// that answer (queryStepsRun.armOn). Any other query's handlers' answer reads and keeps its steps as before.
func identityWithoutHandlersRequest(r *http.Request, query string) (*http.Request, *queryStepsRun) {
	ctx := context.WithValue(context.WithValue(r.Context(), identityWithoutHandlersKey{}, true), queryStepsRunKey{}, (*queryStepsRun)(nil))
	if !lower.NestedWithoutStepsExact(resolvedPlan(query)) {
		return r.WithContext(ctx), nil
	}
	beside := &queryStepsRun{}
	return r.WithContext(context.WithValue(ctx, besideStepsRunKey{}, beside)), beside
}

// identityWithoutMemo is how long a range function's verdict over a window length is kept: past the folded operands'
// ceiling or within it.
const identityWithoutMemo = 10 * time.Minute

const (
	identityWithoutUnknown = iota
	identityWithoutWithin
	identityWithoutPast
)

// identityWithoutMemoKey names text's verdict over a window of span in the request's scope. The key holds the ceiling
// the verdict was counted against: replicas of builds that count against another never read each other's.
func (p *Proxy) identityWithoutMemoKey(ctx context.Context, text string, span time.Duration) string {
	in := appendField(nil, p.caps.Backend().Digest())
	in = appendField(in, p.contextScopeFingerprint(ctx))
	in = appendField(in, text)
	in = appendField(in, strconv.FormatInt(int64(span/time.Minute), 10))
	in = appendField(in, strconv.Itoa(identityWithoutLineCeiling))
	sum := sha256.Sum256(in)
	return "logfmt_identity_without:v2:" + hex.EncodeToString(sum[:])
}

// identityWithoutVerdict is the verdict kept under key, by this replica or by a peer; any other value is none.
func (p *Proxy) identityWithoutVerdict(ctx context.Context, key string) int {
	if p.cache == nil {
		return identityWithoutUnknown
	}
	v, _, hit := p.cacheGetWithTier(ctx, p.cache, key)
	if hit && len(v) == 1 && (v[0] == identityWithoutWithin || v[0] == identityWithoutPast) {
		return int(v[0])
	}
	return identityWithoutUnknown
}

// rememberIdentityWithout keeps a counted verdict for every replica: one byte, pushed to the key's owners. It chooses
// the route alone; each route holds its own bounds on the window it reads.
func (p *Proxy) rememberIdentityWithout(_ context.Context, key string, verdict int) {
	if p.cache != nil {
		p.cache.SetReplicatedWithTTL(key, []byte{byte(verdict)}, identityWithoutMemo)
	}
}

// rememberIdentityWithoutHere keeps a verdict no count gave in this replica's memory alone.
func (p *Proxy) rememberIdentityWithoutHere(key string, verdict int) {
	if p.cache != nil {
		p.cache.SetLocalOnlyWithTTL(key, []byte{byte(verdict)}, identityWithoutMemo)
	}
}

// sumByScreen is what the unterminated-quote screen of a sum by decided.
type sumByScreen int

const (
	sumByScreenDirty     sumByScreen = iota // a line's quote never closes: read each line as Loki does
	sumByScreenServed                       // no such line: the handlers' answer was written
	sumByScreenDeclined                     // the handlers' answer is not there: the request goes on as it was
	sumByScreenWitnessed                    // past the line ceiling, a line names a label: the identity route reads the leaf folded
)

// serveSumByUnterminatedScreen answers a sum by over the range function when no line's quoted value in the window
// never closes: the handlers' stats read groups by the named keys, which is Loki's series unless such a line is
// there (the screen counts them beside the handlers' answer).
func (p *Proxy) serveSumByUnterminatedScreen(w http.ResponseWriter, r *http.Request, query string, instant bool, plan *queryplan.Plan, tp *templatePipelinePlan, from, end, started time.Time) (int, sumByScreen) {
	selector, err := p.logfmtIdentitySelector(r.Context(), plan)
	if err != nil {
		return 0, sumByScreenDeclined
	}
	res, clean := p.screenUnterminatedQuotes(r, query, instant, selector, sumByGroupLabels(tp), from, end)
	switch {
	case !clean:
		p.recordLogfmtIdentityLine("wrapped_by_unterminated", started)
		return 0, sumByScreenDirty
	case res == nil:
		return 0, sumByScreenDeclined
	}
	p.recordLogfmtIdentityLine("wrapped_by_clean", started)
	return writeLabelReplaced(w, res, labelTransforms{}), sumByScreenServed
}

// innermostRangeAggregation is the range function under the vector aggregations of expr (leaf is its expression, ra
// nil when the innermost operand is not one).
func innermostRangeAggregation(expr logqlpkg.Expr) (leaf logqlpkg.Expr, ra *logqlpkg.RangeAggregation) {
	leaf = expr
	for {
		agg, ok := leaf.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		leaf = agg.Inner
	}
	ra, _ = leaf.(*logqlpkg.RangeAggregation)
	return leaf, ra
}

// countingLeaf is the text the leaf is asked as, and the seconds its values are divided by after the first
// aggregation. A sum over a rate or a bytes_rate adds the counts or the bytes of the series first and divides the
// sum by the range once, as Loki does: a sum of the series' own quotients can differ in the last digit (ten series of
// 0.1 add to 0.9999999999999999, where six lines in a minute over ten series are one line a second). Every other
// leaf is asked as it is, with no division.
func countingLeaf(tp *templatePipelinePlan, ra *logqlpkg.RangeAggregation, text string) (string, float64) {
	if len(tp.aggs) == 0 || tp.aggs[0].Op != logqlpkg.VectorSum || ra.RangeDuration <= 0 {
		return text, 0
	}
	counting := *ra
	switch ra.Op {
	case logqlpkg.RangeRate:
		counting.Op = logqlpkg.RangeCountOverTime
	case logqlpkg.RangeBytesRate:
		counting.Op = logqlpkg.RangeBytesOverTime
	default:
		return text, 0
	}
	return counting.String(), ra.RangeDuration.Seconds()
}

// aggregateCountedLeaf is aggregateIdentityLeaf over a leaf asked as countingLeaf says: after the first
// aggregation (the sum of the counts) every value is divided by perSecond, when it is not 0.
func aggregateCountedLeaf(body []byte, tp *templatePipelinePlan, isRange bool, perSecond float64) []byte {
	if perSecond == 0 {
		return aggregateIdentityLeaf(body, tp, isRange)
	}
	first := *tp
	first.aggs = tp.aggs[:1]
	summed := aggregateIdentityLeaf(body, &first, isRange)
	if typed, ok := decodeTypedBody(summed); ok {
		for i := range typed.series {
			for j := range typed.series[i].points {
				typed.series[i].points[j].v /= perSecond
			}
		}
		summed = typed.encode()
	}
	rest := *tp
	rest.aggs = tp.aggs[1:]
	if len(rest.aggs) == 0 {
		return summed
	}
	return aggregateIdentityLeaf(summed, &rest, isRange)
}

// sumByGroupLabels are the grouping labels of the innermost aggregation of tp when it is a sum by labels directly over
// the range function (the shape whose stats read groups by the named keys), nil otherwise.
func sumByGroupLabels(tp *templatePipelinePlan) []string {
	if tp == nil || len(tp.aggs) == 0 {
		return nil
	}
	inner := tp.aggs[0]
	if inner.Op != logqlpkg.VectorSum || inner.Grouping == nil || inner.Grouping.Without {
		return nil
	}
	return inner.Grouping.Labels
}

// alikeKeyCandidates is base or the lines that write a grouping label's key twice (lower.LogfmtAlikeKeyCandidates), or
// with firstWins those of them the first-wins pipes do not read (lower.LogfmtAlikeHardCandidates); ok is false for a
// label the screen does not name. base may be nil.
func alikeKeyCandidates(base logsql.FilterExpr, groups []string, firstWins bool) (logsql.FilterExpr, bool) {
	alike, ok := lower.LogfmtAlikeKeyCandidates(groups)
	if firstWins {
		alike, ok = lower.LogfmtAlikeHardCandidates(groups)
	}
	if !ok {
		return nil, false
	}
	if base == nil {
		return alike, true
	}
	return logsql.AnyOf{base, alike}, true
}

// nestedIdentityWithoutResponseVersion fences the range answers and settled steps kept before the levels over a busy
// logfmt identity without were folded as Loki folds them: past the line ceiling an earlier build answered such a query
// with the handlers' stats read, whose series drop the keys the lines name, and kept its steps under the same key
// (semantics/logfmt-identity-without-busy-nested-range). A build that reads none of them never merges or serves them.
const nestedIdentityWithoutResponseVersion = "@nested-identity-without-v1:"

// nestedIdentityWithoutResponseKeyVersion is the fence of a range query of lower.NestedWithoutOverLogfmtIdentity's
// shape, read from the query's shared plan after a text screen (the logfmt word and a without clause), so no other
// query's key changes. A query its validation rejects is answered with its error, so the fence stays off for it.
func nestedIdentityWithoutResponseKeyVersion(query string, logfmtWord bool) string {
	if !logfmtWord || indexFoldFrom(query, 0, "without") < 0 {
		return ""
	}
	if v := cachedQueryValidation(query); v.msg != "" && !v.tree {
		return ""
	}
	resolved := fenceVariablesResolved(query)
	if resolved != query {
		if v := cachedQueryValidation(resolved); v.msg != "" && !v.tree {
			return ""
		}
	}
	if lower.NestedWithoutOverLogfmtIdentity(resolvedPlan(dynamicQuery(resolved))) {
		return nestedIdentityWithoutResponseVersion
	}
	return ""
}
