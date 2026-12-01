package proxy

import (
	"net/http"
	"slices"
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// keepSeriesGrouping returns query with every range aggregation over a
// pipeline that ends in a bare | keep grouped by the labels that keep leaves,
// and whether it changed anything.
//
// Loki's keep stage deletes every label it does not name, stream labels and
// structured metadata included (registry semantics/keep-leaves-labels-loki-drops),
// so the samples of every stream that keeps the same labels fall into one series
// (Loki groups samples by their labels after the pipeline). `rate({app="api"} | json | keep foo [5m])` is one series for the
// whole selector, and `count(...)` over it is 1. The series identity the
// proxy and VictoriaLogs build is the stream, so the query is rewritten to the
// same answer in a form they group by: count_over_time, rate,
// bytes_over_time and bytes_rate sum their samples per series, so
// `f(X | keep a, b [r])` is `sum by (a, b) (f(X | keep a, b [r]))`.
//
// Only a keep after which no stage adds or removes a label (a parser,
// label_format, drop, unwrap or another conditional keep) is rewritten; the
// pipeline itself is left as it is, so the labels a keep removed stay removed
// for every other stage. A keep with matchers is rewritten when it is the
// pipeline's only keep: the plan blanks the values its matchers reject
// (lower.WritesKeepBlank), and a blank label is no label of the series.
//
// A query that names an error label (__error__, __error_details__,
// __preserve_error__) anywhere is left as it is. Keep never removes the error
// labels, so they are part of the series identity, and a query can read them
// after the keep: `sum by (__error__) (rate({...} | json | keep __error__
// [5m]))` is one series per marker in Loki, and a grouping by the kept labels
// alone would fold them into one.
func keepSeriesGrouping(query string) (string, bool) {
	if !strings.Contains(query, "keep") || strings.Contains(query, "__error") || strings.Contains(query, "__preserve_error__") {
		return query, false
	}
	expr, err := parseLogQLExpr(noFlowCtx, query)
	if err != nil {
		return query, false
	}
	out, changed := keepSeriesGroupingExpr(expr)
	if !changed {
		return query, false
	}
	// The tree prints a call with a blank before its parenthesis (`sort (`); the handlers and the translation read the
	// request's canonical spelling (logql.CanonicalSpelling), so the rewrite is handed on in it.
	return logqlpkg.CanonicalSpellingOfValid(out.String()), true
}

func keepSeriesGroupingExpr(expr logqlpkg.Expr) (logqlpkg.Expr, bool) {
	switch e := expr.(type) {
	case *logqlpkg.BinOpExpr:
		left, lc := keepSeriesGroupingExpr(e.Left)
		right, rc := keepSeriesGroupingExpr(e.Right)
		if !lc && !rc {
			return expr, false
		}
		out := *e
		out.Left, out.Right = left, right
		return &out, true
	case *logqlpkg.VectorAggregation:
		if keepGrouped(e) {
			return expr, false // rewritten already (a child request of a rewritten one)
		}
		if totalOfMatcherKeep(e) {
			return expr, false
		}
		if g, ok := unpackSumGroupingOf(e); ok && (g == nil || len(g.Labels) == 0) {
			// A sum with no label of a count or a rate over an unpack adds up every series, whatever a keep leaves, at any
			// depth (isUnpackSumAll at the root): a grouping pushed under it would take it off the stats route.
			return expr, false
		}
		inner, changed := keepSeriesGroupingExpr(e.Inner)
		if !changed {
			return expr, false
		}
		out := *e
		out.Inner = inner
		return &out, true
	case *logqlpkg.RangeAggregation:
		return keepSeriesGroupingRange(e)
	}
	return expr, false
}

func keepSeriesGroupingRange(ra *logqlpkg.RangeAggregation) (logqlpkg.Expr, bool) {
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok || ra.Grouping != nil {
		return ra, false
	}
	switch ra.Op {
	case logqlpkg.RangeCountOverTime, logqlpkg.RangeRate, logqlpkg.RangeBytesOverTime, logqlpkg.RangeBytesRate:
	default:
		return ra, false
	}
	kept, ok := trailingKeepLabels(lq.Pipeline)
	if !ok {
		return ra, false
	}
	// A synthetic sum would allow Loki's parser hints to skip a later
	// parser once the kept labels have been extracted. The ordered metric
	// evaluates the bare request with its original hints and cache identity.
	if mixedMetricRange(nil, true, ra) {
		return ra, false
	}
	if pipeline, cut := withoutBlankKeep(lq.Pipeline); cut {
		// The aggregation and its log query in one allocation, apart from the parsed tree, which may be shared.
		inner := &struct {
			ra logqlpkg.RangeAggregation
			lq logqlpkg.LogQuery
		}{ra: *ra, lq: logqlpkg.LogQuery{Selector: lq.Selector, Pipeline: pipeline}}
		inner.ra.Inner = &inner.lq
		ra = &inner.ra
	}
	return &logqlpkg.VectorAggregation{Op: logqlpkg.VectorSum, Grouping: &logqlpkg.Grouping{Labels: kept}, Inner: ra}, true
}

// withoutBlankKeep returns the pipeline without its keep when it has one keep, which lists only characters Loki
// reads as names no stream has (`| keep\v`, the one spelling of an empty list, see logql.dropKeepList), and only line
// filters and decolorize follow it, and whether it cut one. Such a keep deletes every label but the error labels,
// which a sum by () over the range aggregation folds in the same way, and the stages after it read no label: the
// query means the same without it, in a form the translation reads (it reads a keep of no name as a phrase). With no
// keep left, the rewrite is not rewritten again.
func withoutBlankKeep(pipeline []logqlpkg.Stage) ([]logqlpkg.Stage, bool) {
	last := -1
	for i, stage := range pipeline {
		if _, ok := stage.(*logqlpkg.KeepStage); ok {
			if last >= 0 {
				return pipeline, false
			}
			last = i
		}
	}
	if last < 0 {
		return pipeline, false
	}
	if keep := pipeline[last].(*logqlpkg.KeepStage); len(keep.Labels)+len(keep.Matchers) > 0 {
		return pipeline, false
	}
	for _, stage := range pipeline[last+1:] {
		switch stage.(type) {
		case *logqlpkg.LineFilterStage, *logqlpkg.DecolorizeStage:
		default:
			return pipeline, false
		}
	}
	return append(slices.Clip(pipeline[:last]), pipeline[last+1:]...), true
}

// totalOfMatcherKeep reports a sum with no grouping over a range aggregation behind a matcher keep with no label
// filter after it: the sum folds the series whatever identifies them, and regrouping them first only reorders the
// floating-point additions of a rate.
func totalOfMatcherKeep(v *logqlpkg.VectorAggregation) bool {
	ra, ok := v.Inner.(*logqlpkg.RangeAggregation)
	if !ok || v.Op != logqlpkg.VectorSum || v.Grouping != nil || ra.Grouping != nil {
		return false
	}
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return false
	}
	matched := false
	for _, stage := range lq.Pipeline {
		switch st := stage.(type) {
		case *logqlpkg.KeepStage:
			matched = matched || len(st.Matchers) > 0
		case *logqlpkg.LineFilterStage, *logqlpkg.DecolorizeStage:
		default:
			return false
		}
	}
	return matched
}

// storedStringFilter reports a label filter that only compares stored labels with strings: it neither adds an
// error label (a numeric, duration, bytes or ip comparison does) nor reads a label derived on the read path.
func storedStringFilter(e *logqlpkg.LabelFilterExpr) bool {
	switch {
	case e == nil:
		return false
	case e.IsLeaf():
		return e.Kind == logqlpkg.LabelFilterValueString && e.Name != detectedLevelLabel && e.Name != "service_name"
	}
	return storedStringFilter(e.Left) && storedStringFilter(e.Right)
}

// keepGrouped reports whether v is the sum by (kept labels) keepSeriesGrouping
// wraps a range aggregation in.
func keepGrouped(v *logqlpkg.VectorAggregation) bool {
	ra, ok := v.Inner.(*logqlpkg.RangeAggregation)
	if !ok || v.Op != logqlpkg.VectorSum || v.Grouping == nil || v.Grouping.Without || v.HasParam {
		return false
	}
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok || ra.Grouping != nil {
		return false
	}
	kept, ok := trailingKeepLabels(lq.Pipeline)
	return ok && slices.Equal(kept, v.Grouping.Labels)
}

// trailingKeepLabels returns the labels the last | keep of a pipeline names
// (Loki's special error labels left out: keep never removes them, and a
// metric whose series carries one is an error) and whether that keep decides
// the series labels: the series identity the plan reads from the stages
// (queryplan.SeriesLabels) is the keep's, and no stage after it adds, renames
// or drops a label; or it is the only keep, has matchers, and
// only line filters follow it (matcherKeepLabels). A pipeline
// with an unwrap is left out: its series also drop the unwrapped label, and
// the typed lowering answers it (keepUnwrapIdentity).
func trailingKeepLabels(pipeline []logqlpkg.Stage) (kept []string, ok bool) {
	for _, stage := range pipeline {
		switch st := stage.(type) {
		case *logqlpkg.KeepStage:
			if len(st.Matchers) > 0 {
				return matcherKeepLabels(pipeline)
			}
		case *logqlpkg.UnwrapStage:
			return nil, false
		}
	}
	out := queryplan.SeriesLabels(pipeline)
	if kept, ok = out.KeptIdentity(); !ok || len(out.Dropped) > 0 {
		return nil, false
	}
	return kept, true
}

// matcherKeepLabels are the labels the keeps of a pipeline with a matcher keep
// may leave on a series: the names every keep stage lists, bare or with a
// matcher. ok is false when a stage other than a keep, a line or label filter or
// decolorize follows the first keep (a label filter does only without a parser and when it compares stored labels
// with strings),
// or when a stage other than those or a parser precedes it. A matcher on detected_level or service_name
// counts too: the plan derives both ahead of the pipeline and blanks them.
func matcherKeepLabels(pipeline []logqlpkg.Stage) (kept []string, ok bool) {
	first, parsed := true, false
	for _, stage := range pipeline {
		switch st := stage.(type) {
		case *logqlpkg.KeepStage:
			names := slices.Clone(st.Labels)
			for _, m := range st.Matchers {
				if !slices.Contains(names, m.Name) {
					names = append(names, m.Name)
				}
			}
			if first {
				kept, first = names, false
				continue
			}
			kept = slices.DeleteFunc(kept, func(n string) bool { return !slices.Contains(names, n) })
		case *logqlpkg.LineFilterStage, *logqlpkg.DecolorizeStage:
		case *logqlpkg.LabelFilterStage:
			// Behind a parser, a filter after the keep takes the query to the evaluator of ordered rows.
			if !first && (parsed || !storedStringFilter(st.Expr)) {
				return nil, false
			}
		case *logqlpkg.ParserStage:
			if !first {
				return nil, false
			}
			parsed = true
		default:
			return nil, false
		}
	}
	return kept, !first
}

// applyKeepSeriesGrouping rewrites the query of a metric request with
// keepSeriesGrouping, in every place a handler reads it from. It runs after
// validateQuery: a query reaching it holds concrete range durations (Grafana
// resolves [$__auto] before it sends the query).
//
// On query_range, a JSON metric that the rewrite would put under an outer
// vector aggregation (`count(sum by (foo) (rate({...} | json | keep foo
// [5m])))`) is left as it is: the ordered JSON evaluator answers such a fold
// over the whole window only (affectedOrderedJSONVectorQuery), off the
// settled-steps cache, so every repeat of a moving Grafana range would read
// all its rows again. The query as written keeps the steps cache, and its
// inner stats are grouped by the kept labels in the translation
// (translator.trailingKeepGrouping). An instant query has no steps to keep.
func applyKeepSeriesGrouping(r *http.Request, query string, isRange bool) string {
	// A sum with no clause of a count or a rate over an unpack adds up every series, whatever a keep leaves; a
	// grouping pushed under it would make Loki's reading parse every line (a parser error a sum raises none of).
	if strings.Contains(query, "unpack") && isUnpackSumAll(query) {
		return query
	}
	rewritten, changed := keepSeriesGrouping(query)
	if !changed || isRange && affectedOrderedJSONVectorQuery(rewritten) && !affectedOrderedJSONVectorQuery(query) {
		return query
	}
	setRequestQuery(r, rewritten)
	return rewritten
}
