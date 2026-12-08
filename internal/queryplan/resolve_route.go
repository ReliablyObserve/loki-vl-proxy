package queryplan

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// The route rules: which route evaluates a metric root, and what Loki answers for it, read from the node kinds alone
// (never from the query text or its translation). The handlers read these attributes; the physical planner and the
// evaluators will read the same ones. A plan is shared by the instant and the range endpoint (it is memoised by the
// query text), so no attribute depends on the endpoint: the proxy picks the error of an Answer by endpoint.

// The route rules of Loki 3.7 (decision metric-route-resolver, behaviour architecture-syntax-package-layering).
const (
	// RuleFoldOverLabelReplace: Loki evaluates a sum, avg, min, max or count over a label_replace call per step over
	// the series the call answers, whatever the call holds (a range aggregation, a vector aggregation, vector(n)).
	RuleFoldOverLabelReplace RuleID = "loki-3.7/fold-over-label-replace"
	// RuleDeviationOperand: a stddev or stdvar that is the operand of a ranking, stddev or stdvar is folded per group
	// first, and the outer level ranks or folds its groups.
	RuleDeviationOperand RuleID = "loki-3.7/deviation-operand-of-ranking"
)

// Route is the route that evaluates the root of a plan, for the roots whose route the resolver decides.
type Route uint8

const (
	// RouteText: the resolver decides no route; the handlers' routes decide.
	RouteText Route = iota
	// RouteLogQuery: the root is a log selector with its pipeline (Answer AnswerLogQuery).
	RouteLogQuery
	// RouteConstant: a number or vector(n), alone or under label_replace calls. It is answered from the tree: one
	// series without labels, the number at every step, no backend read.
	RouteConstant
	// RouteFoldOverLabelReplace: a chain of sum, avg, min, max and count over a label_replace call. The call is
	// evaluated as a query of its own and the chain folds its series per step (RuleFoldOverLabelReplace).
	RouteFoldOverLabelReplace
	// RouteRank: a ranking (topk, bottomk, sort, sort_desc) at the root, read from the node whatever its spelling
	// (`sort_desc (x)`, as a binary operand prints it). The ranking route evaluates its operand and ranks it per step.
	RouteRank
	// RouteRankUnderLabelReplace: label_replace calls at the root around a chain of rankings and of the sum, avg,
	// min, max and count above the deepest ranking, whose operand may be a stddev or stdvar (RuleDeviationOperand).
	// The ranking route evaluates the chain, and the calls rewrite its answer.
	RouteRankUnderLabelReplace
)

// Answer is the class of Loki's answer for a plan.
type Answer uint8

const (
	// AnswerData: Loki answers data (200) on both endpoints.
	AnswerData Answer = iota
	// AnswerLogQuery: a log query. Loki answers its lines on query_range and its 400 for a log query on the instant
	// endpoint.
	AnswerLogQuery
)

// resolveRoute fills the route attributes of p.Sem from the root's node kinds.
func resolveRoute(p *Plan) {
	sem := &p.Sem
	root := p.Root
	operand, relabelled := root, false
	for {
		lr, ok := operand.(*LabelReplace)
		if !ok {
			break
		}
		operand, relabelled = lr.In, true
	}
	switch x := operand.(type) {
	case *LogSelect:
		if !relabelled {
			sem.Route, sem.Answer = RouteLogQuery, AnswerLogQuery
		}
	case *Scalar, *VectorLit:
		sem.Route = RouteConstant
	case *Rank:
		if !relabelled {
			sem.Route = RouteRank
		}
	case *VectorAgg:
		if !relabelled && foldOverLabelReplace(x) && !parsedLevelKept(x) {
			sem.Route = RouteFoldOverLabelReplace
			sem.ruleOf(p, RuleFoldOverLabelReplace)
		}
	}
	if relabelled && rankedChain(operand) {
		sem.Route = RouteRankUnderLabelReplace
	}
	sem.DeviationOperand = deviationOperand(operand)
	if sem.DeviationOperand {
		sem.ruleOf(p, RuleDeviationOperand)
	}
	sem.OwnQuery = ownQuery(root)
}

// foldOverLabelReplace reports a chain of sum, avg, min, max and count from n whose operand is a label_replace call,
// typed or kept as text.
func foldOverLabelReplace(n Node) bool {
	for {
		v, ok := n.(*VectorAgg)
		if !ok {
			return labelReplaceCall(n)
		}
		if !folds(v.Op) {
			return false
		}
		n = v.In
	}
}

// parsedLevelKept reports a chain of vector aggregations and label_replace calls from n down to a range aggregation
// whose pipeline has a json, logfmt or unpack parser, and whose answer keeps the detected_level label: every vector
// aggregation on the way keeps it (a without that does not name it, a by that names it) and no keep stage after the
// parser drops it. Behind those parsers the proxy's detected_level is not the one Loki stored
// (semantics/detected-level-labels-after-parser), so a fold over a label_replace call that would answer it is not
// routed: the proxy answers it as main does, not with labels that are not Loki's.
func parsedLevelKept(n Node) bool {
	for {
		switch v := n.(type) {
		case *VectorAgg:
			if !keepsDetectedLevel(v.By) {
				return false
			}
			n = v.In
		case *LabelReplace:
			n = v.In
		case *RangeAgg:
			return v.In != nil && parserKeepsDetectedLevel(v.In.Stages)
		default:
			return false
		}
	}
}

// keepsDetectedLevel reports a grouping whose answer keeps detected_level: a without that does not name it, or a by
// that names it. No grouping folds every series into one without labels.
func keepsDetectedLevel(g *Grouping) bool {
	if g == nil {
		return false
	}
	named := false
	for _, l := range g.Labels {
		named = named || l == "detected_level"
	}
	return g.Without != named
}

// parserKeepsDetectedLevel reports stages with a json, logfmt or unpack parser and no keep stage after it that leaves
// detected_level out.
func parserKeepsDetectedLevel(stages []Stage) bool {
	parsed := false
	for _, s := range stages {
		switch v := s.(type) {
		case *Parse:
			parsed = parsed || v.Type == logql.ParserJSON || v.Type == logql.ParserLogfmt || v.Type == logql.ParserUnpack
		case *Keep:
			kept := len(v.Matchers) > 0
			for _, l := range v.Labels {
				kept = kept || l == "detected_level"
			}
			if parsed && !kept {
				return false
			}
		}
	}
	return parsed
}

// folds reports sum, avg, min, max and count.
func folds(op logql.VectorOp) bool {
	switch op {
	case logql.VectorSum, logql.VectorAvg, logql.VectorMin, logql.VectorMax, logql.VectorCount:
		return true
	}
	return false
}

// deviation reports a stddev or stdvar.
func deviation(n Node) bool {
	v, ok := n.(*VectorAgg)
	return ok && (v.Op == logql.VectorStddev || v.Op == logql.VectorStdvar)
}

// labelReplaceCall reports a label_replace call: typed, or kept as text and named by the tree.
func labelReplaceCall(n Node) bool {
	switch v := n.(type) {
	case *LabelReplace:
		return true
	case *Opaque:
		return v.Func == "label_replace"
	}
	return false
}

// rankedChain reports a chain of rankings and of sum, avg, min, max and count from n that holds a ranking. Below the
// deepest ranking the chain ends; its operand may be a stddev or stdvar (the ranking route evaluates it as a query of
// its own, OwnQuery). A stddev or stdvar above a ranking is no such chain.
func rankedChain(n Node) bool {
	ranked := false
	for {
		switch v := n.(type) {
		case *Rank:
			ranked, n = true, v.In
			continue
		case *VectorAgg:
			if deviation(v) {
				return ranked
			}
			n = v.In
			continue
		}
		return ranked
	}
}

// deviationOperand reports a ranking, stddev or stdvar in the chain of rankings and vector aggregations from n whose
// operand is a stddev or stdvar.
func deviationOperand(n Node) bool {
	for {
		switch v := n.(type) {
		case *Rank:
			if deviation(v.In) {
				return true
			}
			n = v.In
		case *VectorAgg:
			if deviation(v) && deviation(v.In) {
				return true
			}
			n = v.In
		default:
			return false
		}
	}
}

// ownQuery reports a root that, as the operand of a ranking, stddev or stdvar, is evaluated as a query of its own: a
// binary operation under vector aggregations and label_replace calls, a fold over a label_replace call under them, or
// a stddev or stdvar (RuleDeviationOperand).
func ownQuery(n Node) bool {
	if deviation(n) {
		return true
	}
	for {
		switch v := n.(type) {
		case *BinOp:
			return true
		case *VectorAgg:
			if folds(v.Op) && labelReplaceCall(v.In) {
				return true
			}
			n = v.In
		case *Rank:
			n = v.In
		case *LabelReplace:
			n = v.In
		default:
			return false
		}
	}
}

// ruleOf records id in s, taking the plan's room for the first rules.
func (s *PlanSem) ruleOf(p *Plan, id RuleID) {
	if s.Rules == nil {
		s.Rules = p.rule[:0:len(p.rule)]
	}
	s.rule(id)
}
