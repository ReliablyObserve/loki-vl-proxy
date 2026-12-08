package proxy

import (
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// fencePlan is the shared plan of a query's text with its Grafana variables resolved (fenceVariablesResolved), read
// once for the fences of one response key that read it (resolving a variable writes a new text, and its plan is read
// from the memo by that text).
type fencePlan struct {
	query string
	plan  *queryplan.Plan
	read  bool
}

// get is the plan, read at the first call; nil for a text the parser rejects.
func (fp *fencePlan) get() *queryplan.Plan {
	if !fp.read {
		fp.plan, fp.read = resolvedPlan(fenceVariablesResolved(fp.query)), true
	}
	return fp.plan
}

// rankOverBinaryResponseVersion fences the query_range answers cached before a ranking, stddev or stdvar whose operand
// is a binary operation (or one under aggregations and label_replace calls) was evaluated by the binary route
// (semantics/rank-over-binary-operation): the range handler sent the translation of the whole operation, a marker of
// its two operands' queries, to VictoriaLogs as one query, and answered another value, a series too many or too few,
// or a 500. An instant answer of a binary operation was Loki's and keeps its key; one under an aggregation or a
// label_replace answered a 500, which is never cached.
const rankOverBinaryResponseVersion = "@rank-over-binary-v1:"

// rankOverBinaryResponseKeyVersion is the fence of a query whose plan holds a ranking, stddev or stdvar over a binary
// operation at any depth: at the root, under an aggregation, and in an operand of a binary operation or a
// label_replace, which the handlers evaluate as a query of its own, so their answers changed too. A text screen comes
// first, so no other query's key changes and a query without a ranking word reads no plan here: ranked is whether the
// chain's scans read one, in every spelling the parser reads (topk, bottomk, sort and sort_desc are read by the
// per-stream series scan, streamLevelSeriesScan; stddev and stdvar are words of scanFenceWords). The query's shared plan
// decides.
//
// The same plan read fences a label_replace around a ranking (labelReplaceRankingResponseVersion).
func rankOverBinaryResponseKeyVersion(query string, ranked bool) string {
	return rankOverBinaryFenceOf(&fencePlan{query: query}, ranked)
}

// rankOverBinaryFenceOf is rankOverBinaryResponseKeyVersion reading the plan of the key's other fences (fencePlan).
func rankOverBinaryFenceOf(fp *fencePlan, ranked bool) string {
	if !ranked {
		return ""
	}
	plan := fp.get()
	if plan == nil {
		return ""
	}
	// Constants only, so no fence is built at run time.
	binary := rankOverBinary(plan.Root)
	binaryLR := binary && rankOverBinaryLabelReplace(plan.Root)
	switch relabelled := labelReplaceAroundRanking(plan.Root); {
	case binaryLR && relabelled:
		return rankOverBinaryResponseVersion + rankOverBinaryLabelReplaceResponseVersion + labelReplaceRankingResponseVersion
	case binaryLR:
		return rankOverBinaryResponseVersion + rankOverBinaryLabelReplaceResponseVersion
	case binary && relabelled:
		return rankOverBinaryResponseVersion + labelReplaceRankingResponseVersion
	case binary:
		return rankOverBinaryResponseVersion
	case relabelled:
		return labelReplaceRankingResponseVersion
	}
	return ""
}

// labelReplaceRankingResponseVersion fences the query_range answers cached before label_replace calls around a
// ranking were evaluated as the ranking (semantics/label-replace-around-ranking-and-vector): the range handler sent the
// string translator's text for the whole query, a phrase VictoriaLogs finds in no line, and answered an empty streams
// answer. An instant answer was a 400, which is never cached.
const labelReplaceRankingResponseVersion = "@label-replace-ranking-v1:"

// labelReplaceAroundRanking reports label_replace calls at the root of n around a ranking the route evaluates as one
// (parseRankingUnderLabelReplace: a chain of rankings and the aggregations above them, with no stddev or stdvar).
func labelReplaceAroundRanking(n queryplan.Node) bool {
	if _, ok := n.(*queryplan.LabelReplace); !ok {
		return false
	}
	return rankingChain(lower.LabelReplaceOperand(n))
}

// rankOverBinaryLabelReplaceResponseVersion fences the answers cached before a label_replace inside the binary operand
// of a ranking, stddev or stdvar was applied once (semantics/rank-binary-operand-label-replace-once): the operand's own
// request applied it, and the handlers applied it again over the ranking's answer, on query and query_range alike.
const rankOverBinaryLabelReplaceResponseVersion = "@rank-over-binary-label-replace-v1:"

// rankOverBinaryLabelReplaceResponseKeyVersion is that fence of an instant query (the range sites carry it in
// rankOverBinaryResponseKeyVersion), read like it: a text screen first, then the query's shared plan.
func rankOverBinaryLabelReplaceResponseKeyVersion(query string, ranked bool) string {
	return rankOverBinaryLabelReplaceFenceOf(&fencePlan{query: query}, ranked)
}

// rankOverBinaryLabelReplaceFenceOf is rankOverBinaryLabelReplaceResponseKeyVersion reading the plan of the key's other
// fences (fencePlan).
func rankOverBinaryLabelReplaceFenceOf(fp *fencePlan, ranked bool) string {
	if !ranked {
		return ""
	}
	if plan := fp.get(); plan != nil && rankOverBinaryLabelReplace(plan.Root) {
		return rankOverBinaryLabelReplaceResponseVersion
	}
	return ""
}

// rankOverBinaryLabelReplace reports a ranking, stddev or stdvar over a binary operand (binaryOperandNode) that holds a
// label_replace call, anywhere in n.
func rankOverBinaryLabelReplace(n queryplan.Node) bool {
	switch v := n.(type) {
	case *queryplan.Rank:
		return binaryOperandNode(v.In) && holdsLabelReplace(v.In) || rankOverBinaryLabelReplace(v.In)
	case *queryplan.VectorAgg:
		if (v.Op == logqlpkg.VectorStddev || v.Op == logqlpkg.VectorStdvar) && binaryOperandNode(v.In) && holdsLabelReplace(v.In) {
			return true
		}
		return rankOverBinaryLabelReplace(v.In)
	case *queryplan.LabelReplace:
		return rankOverBinaryLabelReplace(v.In)
	case *queryplan.BinOp:
		return rankOverBinaryLabelReplace(v.L) || rankOverBinaryLabelReplace(v.R)
	}
	return false
}

// holdsLabelReplace reports a label_replace call anywhere in the metric operators of n: typed, or one the parser kept
// as text (its arguments are not Loki's or hold text it cannot type) and the plan names (queryplan.Opaque.Func).
func holdsLabelReplace(n queryplan.Node) bool {
	switch v := n.(type) {
	case *queryplan.LabelReplace:
		return true
	case *queryplan.Opaque:
		return v.Func == "label_replace"
	case *queryplan.VectorAgg:
		return holdsLabelReplace(v.In)
	case *queryplan.Rank:
		return holdsLabelReplace(v.In)
	case *queryplan.BinOp:
		return holdsLabelReplace(v.L) || holdsLabelReplace(v.R)
	}
	return false
}

// rankOverBinary reports a ranking, stddev or stdvar whose operand is a binary operation, or one under aggregations and
// label_replace calls (holdsBinaryOperand), anywhere in n.
func rankOverBinary(n queryplan.Node) bool {
	switch v := n.(type) {
	case *queryplan.Rank:
		return binaryOperandNode(v.In) || rankOverBinary(v.In)
	case *queryplan.VectorAgg:
		if (v.Op == logqlpkg.VectorStddev || v.Op == logqlpkg.VectorStdvar) && binaryOperandNode(v.In) {
			return true
		}
		return rankOverBinary(v.In)
	case *queryplan.LabelReplace:
		return rankOverBinary(v.In)
	case *queryplan.BinOp:
		return rankOverBinary(v.L) || rankOverBinary(v.R)
	}
	return false
}

// binaryOperandNode is holdsBinaryOperand of a plan node: a binary operation, under vector aggregations and
// label_replace calls.
func binaryOperandNode(n queryplan.Node) bool {
	for {
		switch v := n.(type) {
		case *queryplan.BinOp:
			return true
		case *queryplan.VectorAgg:
			n = v.In
		case *queryplan.LabelReplace:
			n = v.In
		default:
			return false
		}
	}
}
