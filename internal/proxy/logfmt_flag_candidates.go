package proxy

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"time"

	fj "github.com/valyala/fastjson"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The flag screen of a wrapped flagged query whose window holds more distinct lines than the series limit (the line
// bound serveFlagsNeutral counts first). Most lines are of a plain shape the flags read as the bare reader does
// (lower.LogfmtFlagCandidates); VictoriaLogs counts the window's other lines, the candidates, in one read. A window
// without a candidate, or whose candidates the query's reader reads alike with the flags and without them, is the
// query without the flags: it is asked as a client sends that query, through the handlers (askUnflagged), so its cost
// is the unflagged query's, whatever the window's lines. Under --strict alone a candidate is read otherwise only when
// the strict reader rejects it under the query's parser hints (a hinted read stops at its last hinted key: the pairs
// before are the bare reader's): the evaluation ends at the first step whose window reads such a row, the steps
// before read only rows the flag reads alike (their answer is the unflagged query's over them, with its series limit),
// and that step's window alone is read entry by entry for Loki's pipeline error. A window of more candidate groups
// than the bound is screened by its first candidate rows in time order, a bounded page: the first rejected row among
// them, or none in a page that holds every candidate. Any other window is left to the flagged routes.

// flagScreen is how a query's window is screened: candidates, the filter of the rows the flags may read otherwise
// (lower.LogfmtFlagCandidates), and either rejects (under --strict alone: a row the strict reader rejects under the
// query's parser hints) or alike (any other flag: a row the query reads alike with the flags and without them).
type flagScreen struct {
	candidates logsql.FilterExpr
	rejects    func(entry map[string]interface{}) bool
	alike      func(entry map[string]interface{}) bool
	// dirty, when set, is true for a candidate row that writes a grouping label's key twice
	// (lower.LogfmtAlikeKeyPattern): the query without the flags reads it by VictoriaLogs' order of spellings, not
	// Loki's first, so a window with such a row is not screened whatever the flags read.
	dirty func(entry map[string]interface{}) bool
}

// flagScreenOf is the screen of a wrapped query (tp its plan) of stage's flags. Under --keep-empty alone, a sum by
// labels directly over a range function of the parser alone (no unwrap, no other stage) reads only its grouping
// labels: a row is read alike when each of them, and the error label, has the value (or no value) the bare reader
// gives it (lower.LogfmtKeepEmptyGroupCandidates), whatever other key the row writes without a value.
func (p *Proxy) flagScreenOf(ctx context.Context, expr logqlpkg.Expr, tp *templatePipelinePlan, stage *logqlpkg.ParserStage) (flagScreen, func()) {
	if stage.Strict && !stage.KeepEmpty {
		namer := p.newRootNamer(ctx, nil, bareParserMetricCompatSpec{baseQuery: logqlpkg.StripParserFlags(wrappedLeafLogQuery(expr))})
		rowLevels := p.newLogRowLevels()
		return flagScreen{candidates: lower.LogfmtFlagCandidates(false), rejects: func(entry map[string]interface{}) bool {
			return namer.logfmtIdentityRowLabelsHinted(stage, tp.parserHints, entry, &rowLevels)[errorLabel] != ""
		}}, namer.close
	}
	if stage.KeepEmpty && !stage.Strict && len(tp.stages) == 1 && tp.unwrap == nil && tp.grouping == nil && len(tp.aggs) > 0 && tp.aggs[0].Op == logqlpkg.VectorSum {
		if g := tp.aggs[0].Grouping; g != nil && !g.Without {
			if candidates, ok := lower.LogfmtKeepEmptyGroupCandidates(g.Labels); ok {
				bare := &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt}
				return flagScreen{candidates: candidates, alike: func(entry map[string]interface{}) bool {
					line, _ := entry["_msg"].(string)
					flagged, plain := map[string]string{}, map[string]string{}
					templateExpressionParse(stage, line, flagged, map[string]bool{}, tp.parserHints)
					templateExpressionParse(bare, line, plain, map[string]bool{}, tp.parserHints)
					for _, name := range append([]string{errorLabel}, g.Labels...) {
						f, fok := flagged[name]
						b, bok := plain[name]
						if f != b || fok != bok {
							return false
						}
					}
					return true
				}}, func() {}
			}
		}
	}
	return flagScreen{candidates: lower.LogfmtFlagCandidates(stage.KeepEmpty), alike: func(entry map[string]interface{}) bool {
		line, _ := entry["_msg"].(string)
		return logfmtLineNeutral(line, stage)
	}}, func() {}
}

// withAlikeKeys adds the lines that write a grouping label's key twice (lower.LogfmtAlikeKeyPattern) to the screen's
// candidates, and marks a listed candidate row that does (dirty). With firstWins only the lines the lowering's first-wins
// pipes do not read are added (lower.LogfmtAlikeHardCandidates): a line of simple logfmt is read as Loki reads it by the
// stats read itself. False when a label is not one the pattern names.
func (s *flagScreen) withAlikeKeys(groups []string, firstWins bool) bool {
	pattern, ok := lower.LogfmtAlikeKeyPattern(groups)
	if !ok {
		return false
	}
	re, err := regexp.Compile(pattern)
	if err != nil {
		return false
	}
	var simple *regexp.Regexp
	added, _ := lower.LogfmtAlikeKeyCandidates(groups)
	if firstWins {
		if simple, err = regexp.Compile(lower.LogfmtSimpleLine); err != nil {
			return false
		}
		if added, ok = lower.LogfmtAlikeHardCandidates(groups); !ok {
			return false
		}
	}
	s.candidates = logsql.AnyOf{s.candidates, added}
	s.dirty = func(entry map[string]interface{}) bool {
		line, _ := entry["_msg"].(string)
		return re.MatchString(line) && (simple == nil || !simple.MatchString(line))
	}
	return true
}

// flagCandidates is what the screen found in a window: clean when no row is read otherwise by the flags, else
// failAt, the first row (Unix ns) --strict rejects.
type flagCandidates struct {
	clean  bool
	failAt int64
}

// logfmtFlagCandidates screens the window [from, to] of selector for stage's flags: the distinct candidate groups
// counted no further than budget and listed with their first rows, or past budget under --strict alone the first
// budget candidate rows. rejects reads a row (its line read's fields) as the query's reader does: true when --strict
// rejects it. ok is false when a read failed, a candidate is read otherwise in a way the screen does not answer (a key
// --keep-empty writes, a rejected line under both flags), or the page holds no rejected row.
func (p *Proxy) logfmtFlagCandidates(ctx context.Context, selector logsql.FilterExpr, from, to time.Time, screen flagScreen, budget int) (flagCandidates, bool) {
	filter := logsql.AllOf{selector, screen.candidates}
	strictOnly := screen.rejects != nil
	// The settled hours clean verdicts cover hold no candidate row: the window's candidates are those of the part they
	// do not cover (logfmt_flag_screen_cache.go), read alone.
	filterText := logfmtIdentityLineText(filter)
	// A screen whose candidates send the window to the exact routes whatever they are (no budget, no --strict page) keeps
	// the time of a candidate it found: a later window that holds that row is known to hold a candidate without a read.
	countDirty := budget == 0 && !strictOnly // any candidate sends the window to the exact routes
	dirtyKept := (screen.dirty != nil || countDirty) && p.flagScreenDirtyKept()
	if dirtyKept && p.flagScreenDirtyKnown(ctx, filterText, from, to) {
		return flagCandidates{}, false
	}
	front, from, to, read := p.flagScreenSpan(ctx, filterText, from, to)
	if !read {
		return flagCandidates{clean: true}, true
	}
	listFilter, listFrom := filter, from
	store := func() { p.storeFlagScreenClean(ctx, filterText, from, to) }
	if !front[0].IsZero() {
		// A window with candidates is listed in one read of both parts; they come before the candidates filter, so the
		// rows between them are left before the line checks run.
		lo, hi := from, to
		listFilter = logsql.AllOf{selector, logsql.AnyOf{flagScreenTimeFilter(front[0], front[1]), flagScreenTimeFilter(lo, hi)}, screen.candidates}
		store = func() {
			p.storeFlagScreenClean(ctx, filterText, front[0], front[1])
			p.storeFlagScreenClean(ctx, filterText, lo, hi)
		}
		listFrom = front[0]
	}
	if budget > 0 {
		// One read of the window's candidate rows, at most flagScreenFirstRows+1 of them in time order: a window with no more than
		// that many needs neither the count nor the list of groups (the rows are the whole answer); one with more goes on
		// to the count. A decision a row alone settles (a dirty or an alike-checked row) ends the screen here as well.
		rows, firstRows := 0, min(budget, flagScreenFirstRows)
		found, ok := p.listFlagCandidates(ctx, screen, flagListing{filter: listFilter, filterText: filterText, pipes: lower.LogfmtFlagCandidateRows(firstRows + 1),
			timeField: "_time", from: listFrom, to: to, strictOnly: strictOnly, dirtyKept: dirtyKept, rowsRead: &rows})
		if !ok || rows <= firstRows {
			if ok && rows == 0 {
				store()
			}
			return found, ok
		}
	}
	bound := lower.LogfmtFlagCandidateBound(budget)
	if dirtyKept && countDirty {
		bound = lower.LogfmtFlagCandidateBoundFirst(budget)
	}
	countText := logfmtIdentityLineText(filter, bound...)
	n, first, oldest, ok := p.flagScreenCountParts(ctx, countText, front, from, to)
	if !ok {
		return flagCandidates{}, false
	}
	filter, from = listFilter, listFrom
	switch {
	case n > int64(budget) && !strictOnly:
		if dirtyKept && countDirty {
			p.storeFlagScreenDirty(ctx, filterText, first)
			p.storeFlagScreenDirty(ctx, filterText, oldest)
		}
		return flagCandidates{}, false
	case n == 0:
		store()
		return flagCandidates{clean: true}, true
	}
	paged := n > int64(budget)
	pipes, timeField := lower.LogfmtFlagCandidateLines(), lower.LogfmtFlagCandidateAlias
	if paged {
		pipes, timeField = lower.LogfmtFlagCandidateRows(budget), "_time"
	}
	return p.listFlagCandidates(ctx, screen, flagListing{filter: filter, filterText: filterText, pipes: pipes, timeField: timeField, from: from, to: to, strictOnly: strictOnly, dirtyKept: dirtyKept, paged: paged})
}

// flagScreenFirstRows is the most candidate rows the screen's first read settles: a window with more is counted, as a
// window of many candidates is cheaper to count than to read (the read's rows cost bytes the count does not).
const flagScreenFirstRows = 32

// flagListing is one listing read of a screen's candidates (logfmtFlagCandidates): its filter and pipes, window and
// the modes of the screen.
type flagListing struct {
	filter                       logsql.FilterExpr
	filterText, timeField        string
	pipes                        []logsql.Pipe
	from, to                     time.Time
	strictOnly, dirtyKept, paged bool
	rowsRead                     *int // when set, the number of rows the read returned
}

// listFlagCandidates reads the candidate lines of a listing and applies the screen's verdicts to each.
func (p *Proxy) listFlagCandidates(ctx context.Context, screen flagScreen, l flagListing) (flagCandidates, bool) {
	filter, filterText, pipes, timeField, from, to := l.filter, l.filterText, l.pipes, l.timeField, l.from, l.to
	strictOnly, dirtyKept, paged := l.strictOnly, l.dirtyKept, l.paged
	resp, err := p.rateCounterQuery(ctx, logfmtIdentityLineText(filter, pipes...), from, to)
	if err != nil {
		return flagCandidates{}, false
	}
	defer resp.Body.Close()
	body, err := readBodyLimited(resp.Body, 64<<20)
	if err != nil {
		return flagCandidates{}, false
	}
	found := flagCandidates{clean: true}
	var parser fj.Parser
	for len(body) > 0 {
		line := body
		if i := bytes.IndexByte(body, '\n'); i >= 0 {
			line, body = body[:i], body[i+1:]
		} else {
			body = nil
		}
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		if l.rowsRead != nil {
			*l.rowsRead++
		}
		v, err := parser.ParseBytes(line)
		if err != nil {
			return flagCandidates{}, false
		}
		entry := map[string]interface{}{}
		for _, f := range lower.LogfmtIdentityLineFields {
			entry[f] = string(v.GetStringBytes(f))
		}
		if screen.dirty != nil && screen.dirty(entry) {
			if dirtyKept {
				at := v.GetStringBytes(lower.LogfmtFlagCandidateFirstAlias)
				if len(at) == 0 {
					at = v.GetStringBytes(timeField)
				}
				p.storeFlagScreenDirtyRow(ctx, filterText, string(at))
			}
			return flagCandidates{}, false
		}
		if !strictOnly {
			if screen.alike(entry) {
				continue
			}
			return flagCandidates{}, false
		}
		if !screen.rejects(entry) {
			continue
		}
		first, err := time.Parse(time.RFC3339Nano, string(v.GetStringBytes(timeField)))
		if err != nil {
			return flagCandidates{}, false
		}
		if found.clean || first.UnixNano() < found.failAt {
			found = flagCandidates{failAt: first.UnixNano()}
		}
	}
	if paged && found.clean {
		// A page of candidates none of which is rejected, and more after it (more groups than the page holds rows):
		// the window is not screened.
		return flagCandidates{}, false
	}
	return found, true
}

// logfmtAlikeKeysClean reports whether no line of [from, to] writes a key of one of the grouping labels groups twice
// in a spelling Loki's reader turns into the label (lower.LogfmtAlikeKeyCandidates): the lines the stats read grouped
// by the label's spellings reads otherwise than Loki's first non-empty value. Clean verdicts are kept per settled hour
// as the flag screen's are (logfmtFlagCandidates). False when a window holds such a line, or the screen cannot say
// (no grouping label it names, a failed read).
func (p *Proxy) logfmtAlikeKeysClean(ctx context.Context, selector logsql.FilterExpr, from, to time.Time, groups []string) bool {
	candidates, named := alikeKeyCandidates(nil, groups, false)
	if !named {
		return false
	}
	screen := flagScreen{candidates: candidates, alike: func(map[string]interface{}) bool { return false }}
	found, ok := p.logfmtFlagCandidates(ctx, selector, from, to, screen, 0)
	return ok && found.clean
}

// flagScreenCountParts counts a screen's candidates over [from, to] and, for a window moved back (front, the part before
// the covered hours), over the front too, both in flight at once (a read spans the time range it is asked for, whatever
// its filters). The sum counts a line both parts hold twice: it only ever sends a window to the routes after this one.
// first is the newest candidate row's time of either part.
func (p *Proxy) flagScreenCountParts(ctx context.Context, text string, front [2]time.Time, from, to time.Time) (n, first, oldest int64, ok bool) {
	if front[0].IsZero() {
		return p.flagScreenCount(ctx, text, from, to)
	}
	var nFront, firstFront, oldestFront int64
	var okFront bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		nFront, firstFront, oldestFront, okFront = p.flagScreenCount(ctx, text, front[0], front[1])
	}()
	n, first, oldest, ok = p.flagScreenCount(ctx, text, from, to)
	<-done
	if oldest == 0 || oldestFront != 0 && oldestFront < oldest {
		oldest = oldestFront
	}
	return n + nFront, max(first, firstFront), oldest, ok && okFront // the newest and the oldest row of either part
}

// storeFlagScreenDirtyRow keeps the time (RFC 3339) of a candidate row the listing read, when it parses.
func (p *Proxy) storeFlagScreenDirtyRow(ctx context.Context, filterText, at string) {
	if t, err := time.Parse(time.RFC3339Nano, at); err == nil {
		p.storeFlagScreenDirty(ctx, filterText, t.UnixNano())
	}
}

// flagScreenCount is the count read of a screen (text, lower.LogfmtFlagCandidateBound) over [from, to].
func (p *Proxy) flagScreenCount(ctx context.Context, text string, from, to time.Time) (n, first, oldest int64, ok bool) {
	row, ok := p.rateCounterStatsRow(ctx, text, from, to)
	if !ok {
		return 0, 0, 0, false
	}
	n, err := strconv.ParseInt(row[lower.LogfmtFlagCandidateAlias], 10, 64)
	if at, err := time.Parse(time.RFC3339Nano, row[lower.LogfmtFlagCandidateFirstAlias]); err == nil {
		first = at.UnixNano()
	}
	if at, err := time.Parse(time.RFC3339Nano, row[lower.LogfmtFlagCandidateOldestAlias]); err == nil {
		oldest = at.UnixNano()
	}
	return n, first, oldest, err == nil
}

// serveFlagsByCandidates answers a wrapped flagged query (expr, tp its plan, stage its logfmt stage, rng its range
// function's range) whose window [from, end] holds more distinct lines than the series limit, by the flag screen
// (logfmtFlagCandidates): nil when the screen does not answer it.
func (p *Proxy) serveFlagsByCandidates(r *http.Request, expr logqlpkg.Expr, tp *templatePipelinePlan, instant bool, selector logsql.FilterExpr, stage *logqlpkg.ParserStage, rng time.Duration, limit int) *bufferedResponseWriter {
	ctx := r.Context()
	start, end, step, err := orderedJSONMetricTimes(r, !instant)
	if err != nil {
		return nil
	}
	started := time.Now()
	if tp.parserHints == nil || len(tp.aggs) != 1 {
		// Only a sum by labels directly over the range function is the unflagged query's answer through the handlers:
		// Loki's parser hints ask both readers for its labels alone, so its series are theirs. Under any other
		// aggregation Loki's operand series are the whole parsed label sets, which the handlers do not keep past the
		// series limit (an avg by over a key per line: Loki 1, the handlers the window's line count). An aggregation
		// over the sum is left too: the handlers write a topk's or a sort_desc's series in another order than Loki's.
		p.recordLogfmtIdentityLine("wrapped_candidates_refused", started)
		return nil
	}
	from := start.Add(-rng)
	text := logqlpkg.StripParserFlags(expr.String())
	// The unflagged answer of a window the screen finds clean is read with the lowering's first-wins pipes, so a line of
	// simple logfmt that writes a grouping key twice is read as Loki reads it by the one stats read (logfmt_first_wins.go).
	groups := sumByGroupLabels(tp)
	firstWins := !stage.KeepEmpty && p.firstWinsReads(r, text, groups)
	asked := r
	if firstWins {
		asked = withLogfmtFirstWins(r)
	}
	// The answer of a clean window, the query without the flags over every step, is asked beside the screen and
	// dropped (its read canceled) when the screen finds candidates: a clean window costs the longer of the two reads,
	// not their sum, and the request's calls are the same two. A query whose screen found candidates lately on this
	// replica asks it after the screen, only when the window is clean: no read is started to be dropped.
	flagged := expr.String()
	besides := !p.flagScreenAskAfter && !p.flagScreenSawCandidates(ctx, flagged)
	wait, stopAsk, release := p.askUnflaggedBeside(asked, text, instant, besides)
	defer release()
	screen, done := p.flagScreenOf(ctx, expr, tp, stage)
	defer done()
	if !screen.withAlikeKeys(groups, firstWins) {
		// A grouping label the alike-key screen does not name: the flagged routes read the window.
		p.rememberFlagScreenCandidates(ctx, flagged)
		p.recordLogfmtIdentityLine("wrapped_candidates_refused", started)
		return nil
	}
	found, ok := p.logfmtFlagCandidates(ctx, selector, from, end, screen, limit)
	if !ok || !found.clean {
		p.rememberFlagScreenCandidates(ctx, flagged) // the window is not proven clean: the unflagged answer is dropped
	}
	if !ok {
		p.recordLogfmtIdentityLine("wrapped_candidates_refused", started)
		return nil
	}
	reduces := wrappedReducesSeries(tp)
	// unflagged is the query without the flags over the steps up to endNs (0: all). The series limit it answers for
	// an aggregation that may answer fewer series than its operand is not taken: the handlers may hold it on the
	// operand's series, where Loki holds it on the aggregation's (the flagged routes do).
	unflagged := func(endNs int64) (*bufferedResponseWriter, bool) {
		answer := p.askUnflagged(asked, text, instant, endNs)
		if answer.code != http.StatusOK && (reduces || !seriesLimitFailure(answer.failure)) {
			return nil, false
		}
		return answer, true
	}
	clean := func() *bufferedResponseWriter {
		answer := wait() // unflagged(0), asked beside the screen
		if answer == nil || answer.code != http.StatusOK && (reduces || !seriesLimitFailure(answer.failure)) {
			p.recordLogfmtIdentityLine("wrapped_candidates_refused", started)
			return nil
		}
		p.recordLogfmtIdentityLine("wrapped_candidates_clean", started)
		return answer
	}
	if found.clean {
		return clean()
	}
	// A row --strict rejects: the first step whose window reads it. The screen reads the window from its first
	// row on, and a step reads (s-rng, s]: a grid with gaps between the windows, or a row no window reads, is left
	// to the flagged routes.
	if instant || step <= 0 || step > rng || found.failAt <= from.UnixNano() {
		p.recordLogfmtIdentityLine("wrapped_candidates_refused", started)
		return nil
	}
	at := start.UnixNano()
	if found.failAt > at {
		at += (found.failAt - at + int64(step) - 1) / int64(step) * int64(step)
	}
	if at > end.UnixNano() {
		return clean() // past the last step: no window reads it
	}
	stopAsk() // a step reads a rejected row: the answer is not the unflagged query's over every step
	failed := p.spanAnswer(r, tp, at, at, reduces)
	var pipelineErr *orderedJSONPipelineError
	if failed.code == http.StatusOK || !errors.As(failed.failure, &pipelineErr) {
		p.recordLogfmtIdentityLine("wrapped_candidates_refused", started)
		return nil
	}
	if at > start.UnixNano() {
		// The steps before read only lines the flag reads alike: their series limit is the query's first.
		switch before, ok := unflagged(at - int64(step)); {
		case !ok:
			p.recordLogfmtIdentityLine("wrapped_candidates_refused", started)
			return nil
		case before.code != http.StatusOK:
			p.recordLogfmtIdentityLine("wrapped_candidates_failure", started)
			return before
		}
	}
	p.recordLogfmtIdentityLine("wrapped_candidates_failure", started)
	return failed
}

// flagScreenAnswerKey marks the range function asked without its flags after the flag screen read the window: the
// screen holds the window's lines the flags read otherwise, so a sum by over the answer needs no second screen.
type flagScreenAnswerKey struct{}

// askUnflaggedBeside starts the unflagged answer of a flag screen's window (askUnflagged over every step) beside the
// screen when besides holds, or leaves it to be asked on the first wait. wait returns the answer (nil when the
// request ended first); stop cancels a read in flight; release, deferred, cancels and drains it.
func (p *Proxy) askUnflaggedBeside(r *http.Request, text string, instant, besides bool) (wait func() *bufferedResponseWriter, stop, release func()) {
	ctx := r.Context()
	askCtx, stopAsk := context.WithCancel(ctx)
	asked := make(chan *bufferedResponseWriter, 1)
	if besides {
		p.recordFlagScreen("ask_beside")
		go func() {
			defer func() {
				if v := recover(); v != nil {
					asked <- nil // the panic value can hold query text, so it is not logged: the flagged routes answer
				}
			}()
			asked <- p.askUnflagged(r.WithContext(askCtx), text, instant, 0)
		}()
	} else {
		p.recordFlagScreen("ask_after")
	}
	var whole *bufferedResponseWriter
	waited := false
	wait = func() *bufferedResponseWriter {
		if !waited {
			waited = true
			if besides {
				whole = <-asked
			} else if ctx.Err() == nil {
				whole = p.askUnflagged(r, text, instant, 0)
			}
		}
		return whole
	}
	release = func() {
		stopAsk()
		if besides {
			wait()
		}
	}
	return wait, stopAsk, release
}

// askUnflagged asks text, a query without logfmt flags, through the handlers as a client sends it (the handler text,
// no flags in the query as sent), its evaluations ending at endNs when it is not 0. The answer's status is never 0.
func (p *Proxy) askUnflagged(r *http.Request, text string, instant bool, endNs int64) *bufferedResponseWriter {
	child := &bufferedResponseWriter{header: make(http.Header)}
	nested := foldedRequestEnding(cloneMetricQueryRequest(r, text), endNs, false)
	nested = nested.WithContext(context.WithValue(context.WithValue(nested.Context(), sentParserFlagsKey{}, ""), flagScreenAnswerKey{}, true))
	if handlerText, err := p.requestTextUnderBudget(nested, text, p.limits()); err == nil && handlerText != text {
		setRequestQuery(nested, handlerText) // the text a client's query is read as (lowercaseQueryKeywords)
	}
	nested = besideStepsRequest(nested)
	if instant {
		p.handleQuery(child, nested)
	} else {
		p.handleQueryRange(child, nested)
	}
	if child.code == 0 {
		child.code = http.StatusOK
	}
	return child
}

// seriesLimitFailure reports Loki's series limit error.
func seriesLimitFailure(failure error) bool {
	typed, ok := lokierr.As(failure)
	return ok && typed.Msg() == lokierr.MsgSeriesLimit
}

// wrappedLeafLogQuery is the log query of the range function under expr's vector aggregations, "" when it has none.
func wrappedLeafLogQuery(expr logqlpkg.Expr) string {
	if ra, ok := wrappedLeaf(expr).(*logqlpkg.RangeAggregation); ok && ra.Inner != nil {
		return ra.Inner.String()
	}
	return ""
}
