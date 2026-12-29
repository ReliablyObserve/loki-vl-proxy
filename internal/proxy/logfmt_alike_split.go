package proxy

import (
	"context"
	"net/http"
	"slices"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The alike-key split of a sum by labels over a bare `| logfmt` range function whose window holds lines that write a
// grouping label's key twice (lower.LogfmtAlikeKeyPattern). Loki reads such a line's label from the first non-empty
// of its keys; VictoriaLogs' unpack, which the handlers' stats read groups by, from its own order of spellings. The
// identity route reads each distinct line with Loki's reader but is bounded by the window's distinct lines
// (identityWithoutLineCeiling); a window past that bound is split by the lines instead:
//
//   - the lines that write no such key twice are the query with a `!~` line filter on the pattern, asked through the
//     handlers as a client sends it (its stats read, settled steps and caches), and
//   - the lines that do are the query with a `|~` line filter, run by the evaluator over those entries alone, each
//     read with Loki's reader under its parser hints (the entries are the window's few such lines, or fewer than the
//     rows bound).
//
// Each line is in exactly one part, a sum adds, and a rate or bytes_rate is asked as its count and divided once after
// the sum (countingLeaf: a sum of quotients can differ from Loki's in the last digit). Any part that does not answer
// 200, or whose answer is not typed, leaves the request to the evaluator over every entry of the window (Loki's
// reader on each line, bounded by the rows bound with Loki's limit answer).

// alikeSplitFilter returns expr with a line filter on pattern (op) in front of the pipeline of its range function, a
// rate or bytes_rate asked as its count (counting). ok is false for a tree that is not vector aggregations over one
// range function of one log query.
func alikeSplitFilter(expr logqlpkg.Expr, op logqlpkg.LineFilterOp, pattern string, counting bool) (logqlpkg.Expr, bool) {
	switch e := expr.(type) {
	case *logqlpkg.VectorAggregation:
		inner, ok := alikeSplitFilter(e.Inner, op, pattern, counting)
		if !ok {
			return nil, false
		}
		c := *e
		c.Inner = inner
		return &c, true
	case *logqlpkg.RangeAggregation:
		q, ok := e.Inner.(*logqlpkg.LogQuery)
		if !ok {
			return nil, false
		}
		c := *e
		if counting {
			switch c.Op {
			case logqlpkg.RangeRate:
				c.Op = logqlpkg.RangeCountOverTime
			case logqlpkg.RangeBytesRate:
				c.Op = logqlpkg.RangeBytesOverTime
			}
		}
		stages := append([]logqlpkg.Stage{&logqlpkg.LineFilterStage{Op: op, Value: pattern, Escaped: true}}, q.Pipeline...)
		c.Inner = &logqlpkg.LogQuery{Selector: q.Selector, Pipeline: stages}
		return &c, true
	}
	return nil, false
}

// serveSumByAlikeSplit answers the sum by of query over [from, end] by the split above. ok is false when the request
// is not one the split serves (no grouping label the pattern names, an aggregation over the sum, an offset, partial
// series, a window with no such line, or a part that did not answer): the caller goes on as it did.
func (p *Proxy) serveSumByAlikeSplit(w http.ResponseWriter, r *http.Request, query string, instant bool, tp *templatePipelinePlan, from, end time.Time) (int, bool) {
	ctx := r.Context()
	groups := sumByGroupLabels(tp)
	pattern, named := lower.LogfmtAlikeKeyPattern(groups)
	expr, shared := sharedLogQLExpr(query)
	if !named || !shared || len(tp.aggs) != 1 || requestKeepsPartialSeries(ctx) || sentParserFlagsText(ctx) != "" {
		return 0, false
	}
	_, ra := innermostRangeAggregation(expr)
	if ra == nil || ra.Offset != "" {
		return 0, false
	}
	plan := p.logfmtIdentityPlan(ra.String())
	if plan == nil {
		return 0, false
	}
	selector, err := p.logfmtIdentitySelector(ctx, plan)
	if err != nil || p.logfmtAlikeKeysClean(ctx, selector, from, end, groups) {
		return 0, false // no line writes the key twice (or the screen cannot say): the handlers' answer is the query's
	}
	clean, ok1 := alikeSplitFilter(expr, logqlpkg.LineFilterExcludeRe, pattern, true)
	dirty, ok2 := alikeSplitFilter(expr, logqlpkg.LineFilterMatchRe, pattern, true)
	if !ok1 || !ok2 {
		return 0, false
	}
	entries := templatePipelinePlanSplit(dirty, instant, logfmtStageSplit)
	if entries == nil || entries.rangeOp == "" || entries.unwrap != nil || len(entries.stages) != 1 {
		return 0, false
	}
	if _, ok := entries.stages[0].(*logqlpkg.ParserStage); !ok {
		return 0, false
	}
	entries.parserHints = slices.Clone(groups)
	entries.stepsRoute = "" // the part's steps are not the query's: nothing of it is kept
	var perSecond float64
	switch ra.Op {
	case logqlpkg.RangeRate, logqlpkg.RangeBytesRate:
		perSecond = ra.RangeDuration.Seconds()
	}
	// The part without such a line, through the handlers; the part with them, by the evaluator beside it.
	type part struct{ res *bufferedResponseWriter }
	dirtyDone := make(chan part, 1)
	dirtyCtx, stop := context.WithCancel(ctx)
	defer stop()
	go func() {
		defer func() {
			if v := recover(); v != nil {
				dirtyDone <- part{} // the panic value can hold query text, so it is not logged: the caller reads the entries
			}
		}()
		buffered := &bufferedResponseWriter{header: make(http.Header)}
		p.serveTemplatePlan(buffered, r.WithContext(dirtyCtx), entries, instant)
		if buffered.code == 0 {
			buffered.code = http.StatusOK
		}
		dirtyDone <- part{buffered}
	}()
	cleanRes := p.askUnflagged(r, clean.String(), instant, 0)
	dirtyRes := (<-dirtyDone).res
	if cleanRes == nil || dirtyRes == nil || cleanRes.code != http.StatusOK || dirtyRes.code != http.StatusOK {
		p.recordLogfmtIdentityLine("alike_split_refused", time.Time{})
		return 0, false
	}
	cleanBody, okClean := decodeTypedBody(cleanRes.body)
	dirtyBody, okDirty := decodeTypedBody(dirtyRes.body)
	if !okClean || !okDirty || cleanBody.vector != dirtyBody.vector {
		p.recordLogfmtIdentityLine("alike_split_refused", time.Time{})
		return 0, false
	}
	cleanBody.series = append(cleanBody.series, dirtyBody.series...)
	merged := aggregateCountedLeaf(cleanBody.encode(), tp, !instant, perSecond)
	out := &bufferedResponseWriter{header: make(http.Header), code: http.StatusOK, body: merged}
	copyBackendHeaders(out.header, cleanRes.header)
	p.recordLogfmtIdentityLine("alike_split", time.Time{})
	return writeLabelReplaced(w, out, labelTransforms{}), true
}
