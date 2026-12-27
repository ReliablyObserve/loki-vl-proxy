package proxy

import "github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"

// nestedEvaluatedResponseVersion fences the answers cached before a nest of levels the proxy evaluates was served level
// by level (serveNestedEvaluated, semantics/stddev-stdvar-nested-or-binary): the handlers sent the string translator's
// text, which drops the nested level, and answered the group line counts, the total line count or a dropped ranking.
const nestedEvaluatedResponseVersion = "@nested-evaluated-v1:"

// nestedEvaluatedResponseKeyVersion is the fence of a query whose answer the route moves: with the lowering on, a plan
// with a nest lower.NestedEvaluated takes at its root or under a binary operation (lower.HoldsNestedEvaluated), whose
// operands the handlers ask as requests of their own. Every such nest holds a stddev or stdvar, so a query without either word (stddevWord,
// scanFenceWords: any letter case) reads no plan here and no other query's key changes. With the lowering off the
// handlers answer as before, and the key is the one they always had.
func nestedEvaluatedResponseKeyVersion(query string, stddevWord, lowering bool) string {
	if !stddevWord || !lowering {
		return ""
	}
	plan := resolvedPlan(fenceVariablesResolved(query))
	if plan == nil {
		return ""
	}
	if !lower.HoldsNestedEvaluated(plan.Root) {
		return ""
	}
	return nestedEvaluatedResponseVersion
}
