package proxy

import (
	"net/http"
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// nestedEvaluatedRoute is the route name of serveNestedEvaluated (X-Loki-VL-Route, the slow line's steps).
const nestedEvaluatedRoute = "nested-evaluated"

// nestedEvaluation is what serveNestedEvaluated reads from the plan of a nest of evaluated levels
// (lower.NestedEvaluated): the expression it asks on its own, and what it applies to that answer: the vector
// aggregations and rankings above it, outermost first, or the label_replace calls at the root.
type nestedEvaluation struct {
	sub      string
	levels   []*logqlpkg.VectorAggregation
	specs    []physical.LabelReplace
	relabel  labelTransforms
	top      string
	relabels bool
}

// nestedEvaluationOf reads the plan of query for a nest of evaluated levels (semantics/stddev-stdvar-nested-or-binary)
// and the parsed tree for the text of the expression asked on its own. ok is false for any other query, and for one
// whose tree does not hold the nodes the plan names (no such query parses).
func nestedEvaluationOf(query string) (nestedEvaluation, bool) {
	plan := resolvedPlan(query)
	if plan == nil {
		return nestedEvaluation{}, false
	}
	above, ok := lower.NestedEvaluated(plan.Root)
	if !ok {
		return nestedEvaluation{}, false
	}
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return nestedEvaluation{}, false
	}
	var out nestedEvaluation
	if _, calls := plan.Root.(*queryplan.LabelReplace); calls {
		specs, under := lower.LabelReplaces(plan.Root)
		relabel, err := newLabelTransforms(specs)
		if err != nil {
			// The calls' route answers Loki's error for a regexp that does not compile.
			return nestedEvaluation{}, false
		}
		for range above {
			call, isCall := expr.(*logqlpkg.OpaqueMetricExpr)
			if !isCall || !call.Typed || call.Func != "label_replace" || call.Inner == nil {
				return nestedEvaluation{}, false
			}
			expr = call.Inner
		}
		out.specs, out.relabel, out.relabels = specs, relabel, true
		switch v := under.(type) {
		case *queryplan.Rank:
			out.top = string(v.Op)
		case *queryplan.VectorAgg:
			out.top = string(v.Op)
		}
	} else {
		out.levels = make([]*logqlpkg.VectorAggregation, 0, above)
		for range above {
			agg, isAgg := expr.(*logqlpkg.VectorAggregation)
			if !isAgg || !templateAggregationRuns(agg) {
				return nestedEvaluation{}, false
			}
			out.levels = append(out.levels, agg)
			expr = agg.Inner
		}
	}
	out.sub = logqlpkg.CanonicalSpelling(expr.String())
	return out, out.sub != ""
}

// serveNestedEvaluated answers a nest of levels the proxy evaluates itself (lower.NestedEvaluated) as Loki evaluates
// it, level by level: the expression at the deepest level the evaluated route takes as one evaluation (or the
// expression under the label_replace calls at the root) is asked alone through the handlers, a nested request with the
// parent's context and parameters, and the levels above it are applied to its answer per step, innermost first (the
// fold, stddev, stdvar or ranking of each), or the calls rewrite its labels. VictoriaLogs gets the requests of that
// expression alone, whose caches key them as its own; the nested request's status and error are the answer when it
// fails. Served from the plan under -query-plan-lowering (with the lowering off the string translator's
// text answers, which drops the nested level). Reports whether it answered, with the status.
func (p *Proxy) serveNestedEvaluated(w http.ResponseWriter, r *http.Request, query string, instant bool) (int, bool) {
	// Every nest the route takes holds a stddev or stdvar, keywords the request rewrite writes in lower case.
	if !p.queryPlanLowering || !strings.Contains(query, "stddev") && !strings.Contains(query, "stdvar") {
		return 0, false
	}
	nest, ok := nestedEvaluationOf(query)
	if !ok {
		return 0, false
	}
	markQueryStepsRoute(r.Context(), nestedEvaluatedRoute)
	buffered := &bufferedResponseWriter{header: make(http.Header)}
	child := cloneMetricQueryRequest(r, nest.sub)
	if instant {
		p.handleQuery(buffered, child)
	} else {
		p.handleQueryRange(buffered, child)
	}
	status, body := buffered.code, buffered.body
	if status == 0 {
		status = http.StatusOK
	}
	if status == http.StatusOK {
		body = nest.apply(body, instant)
	}
	copyBackendHeaders(w.Header(), buffered.Header())
	setReplayContentType(w, status)
	if status == http.StatusOK {
		// Said where the body is written too: a static analyzer reads the type of this response here.
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(status)
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the handlers' own JSON or error, Content-Type copied above
	return status, true
}

// apply applies what the nest holds above the expression asked alone to its answer: the levels innermost first, or
// the label_replace calls (relabelEvaluated, which orders the series as the evaluated route does).
func (n nestedEvaluation) apply(body []byte, instant bool) []byte {
	if n.relabels {
		return relabelEvaluated(body, n.relabel, instant, instantMetricPostAgg{name: n.top})
	}
	for i := len(n.levels) - 1; i >= 0; i-- {
		body = applyTemplateAggregation(body, n.levels[i], !instant)
	}
	return body
}

// NestedEvaluatedPhysical is what the proxy runs for a nest of evaluated levels (serveNestedEvaluated), as physical
// operators: the route of the expression it asks alone (PostAggregationPhysical, or this one for a nest under
// label_replace calls) under one SeriesAgg or RankStep for each level above it, innermost first, or under a LabelMap
// of the calls; operandText is the request that route sends. translate stands in for the proxy's translation of a
// query. It changes nothing the proxy does: it is the reference the typed plan's lowering of these roots is held to.
func NestedEvaluatedPhysical(query string, translate func(string) (string, error)) (op physical.Op, operandText string, routed bool, err error) {
	nest, ok := nestedEvaluationOf(query)
	if !ok {
		return nil, "", false, nil
	}
	op, operandText, routed, err = PostAggregationPhysical(nest.sub, translate)
	if !routed {
		op, operandText, routed, err = NestedEvaluatedPhysical(nest.sub, translate)
	}
	if !routed || err != nil {
		return nil, "", routed, err
	}
	if nest.relabels {
		return physical.LabelMap{Replace: nest.specs, In: op}, operandText, true, nil
	}
	for i := len(nest.levels) - 1; i >= 0; i-- {
		level := nest.levels[i]
		var by *physical.Grouping
		if level.Grouping != nil {
			by = &physical.Grouping{Labels: level.Grouping.Labels, Without: level.Grouping.Without}
		}
		switch level.Op {
		case logqlpkg.VectorTopK, logqlpkg.VectorBottomK, logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
			op = physical.RankStep{Op: string(level.Op), K: int(level.Param), By: by, In: op}
		default:
			op = physical.SeriesAgg{Op: string(level.Op), By: by, In: op}
		}
	}
	return op, operandText, true, nil
}
