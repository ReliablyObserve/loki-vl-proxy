package proxy

import (
	"bytes"
	"context"
	"errors"
	"net/http"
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
// without a candidate, or whose few candidates Loki's reader reads alike with the flags and without them
// (logfmtLineNeutral), is the query without the flags: it is asked as a client sends that query, through the handlers
// (askUnflagged), so its cost is the unflagged query's, whatever the window's lines. Under --strict alone, a candidate
// line the strict reader rejects ends the evaluation at the first step whose window reads it: the steps before read
// only lines the flag reads alike (their answer is the unflagged query's over them, with its series limit), and that
// step's window alone is read entry by entry for Loki's pipeline error. Any other window is left to the flagged routes.

// flagCandidates is what the screen found in a window: clean when no line is read otherwise by the flags, else
// failAt, the first row (Unix ns) of a line --strict rejects.
type flagCandidates struct {
	clean  bool
	failAt int64
}

// logfmtFlagCandidates screens the window [from, to] of selector for stage's flags, counting the distinct candidate
// lines no further than budget and listing them when there are any. ok is false when a read failed, the candidates
// are more than budget, or a candidate is read otherwise in a way the screen does not answer (a key --keep-empty
// writes, a rejected line under both flags).
func (p *Proxy) logfmtFlagCandidates(ctx context.Context, selector logsql.FilterExpr, from, to time.Time, stage *logqlpkg.ParserStage, budget int) (flagCandidates, bool) {
	filter := logsql.AllOf{selector, lower.LogfmtFlagCandidates(stage.KeepEmpty)}
	row, ok := p.rateCounterStatsRow(ctx, logfmtIdentityLineText(filter, lower.LogfmtFlagCandidateBound(budget)...), from, to)
	if !ok {
		return flagCandidates{}, false
	}
	switch n, err := strconv.ParseInt(row[lower.LogfmtFlagCandidateAlias], 10, 64); {
	case err != nil || n > int64(budget):
		return flagCandidates{}, false
	case n == 0:
		return flagCandidates{clean: true}, true
	}
	resp, err := p.rateCounterQuery(ctx, logfmtIdentityLineText(filter, lower.LogfmtFlagCandidateLines()...), from, to)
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
		v, err := parser.ParseBytes(line)
		if err != nil {
			return flagCandidates{}, false
		}
		if logfmtLineNeutral(string(v.GetStringBytes("_msg")), stage) {
			continue
		}
		if !stage.Strict || stage.KeepEmpty {
			return flagCandidates{}, false
		}
		first, err := time.Parse(time.RFC3339Nano, string(v.GetStringBytes(lower.LogfmtFlagCandidateAlias)))
		if err != nil {
			return flagCandidates{}, false
		}
		if found.clean || first.UnixNano() < found.failAt {
			found = flagCandidates{failAt: first.UnixNano()}
		}
	}
	return found, true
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
	from := start.Add(-rng)
	found, ok := p.logfmtFlagCandidates(ctx, selector, from, end, stage, limit)
	if !ok {
		p.recordLogfmtIdentityLine("wrapped_candidates_refused", started)
		return nil
	}
	text := logqlpkg.StripParserFlags(expr.String())
	reduces := wrappedReducesSeries(tp)
	// unflagged is the query without the flags over the steps up to endNs (0: all). The series limit it answers for
	// an aggregation that may answer fewer series than its operand is not taken: the handlers may hold it on the
	// operand's series, where Loki holds it on the aggregation's (the flagged routes do).
	unflagged := func(endNs int64) (*bufferedResponseWriter, bool) {
		answer := p.askUnflagged(r, text, instant, endNs)
		if answer.code != http.StatusOK && (reduces || !seriesLimitFailure(answer.failure)) {
			return nil, false
		}
		return answer, true
	}
	clean := func() *bufferedResponseWriter {
		answer, ok := unflagged(0)
		if !ok {
			p.recordLogfmtIdentityLine("wrapped_candidates_refused", started)
			return nil
		}
		p.recordLogfmtIdentityLine("wrapped_candidates_clean", started)
		return answer
	}
	if found.clean {
		return clean()
	}
	// A line --strict rejects: the first step whose window reads it. The screen reads the window from its first
	// row on, and a step reads (s-rng, s]: a grid with gaps between the windows, or a line no window reads, is left
	// to the flagged routes, as is a stage under Loki's parser hints (the hinted reader stops before a later error).
	if instant || tp.parserHints != nil || step <= 0 || step > rng || found.failAt <= from.UnixNano() {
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

// askUnflagged asks text, a query without logfmt flags, through the handlers as a client sends it (the handler text,
// no flags in the query as sent), its evaluations ending at endNs when it is not 0. The answer's status is never 0.
func (p *Proxy) askUnflagged(r *http.Request, text string, instant bool, endNs int64) *bufferedResponseWriter {
	child := &bufferedResponseWriter{header: make(http.Header)}
	nested := foldedRequestEnding(cloneMetricQueryRequest(r, text), endNs, false)
	nested = nested.WithContext(context.WithValue(nested.Context(), sentParserFlagsKey{}, ""))
	if handlerText, err := p.requestTextUnderBudget(nested, text, p.limits()); err == nil && handlerText != text {
		setRequestQuery(nested, handlerText) // the text a client's query is read as (lowercaseQueryKeywords)
	}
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
