package proxy

import (
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// rootSumIdentityResponseVersion fences the answers of a sum over time of an unwrapped label after a json or logfmt
// parser, at the root or in a binary, ranking or label_replace operand, cached while its series were the stream's
// and level's (the stats fast path), where Loki's are the stream's and every parsed label's
// (semantics/unwrap-bare-root-sum-series). For a plain extraction list this also fences cached successes where
// Loki reports a conversion error. It is on the exact, compatibility and steps caches and their copies on
// cache peers, through the response key. v2 (also an average over an extraction list): answers cached while a
// window's values were added per bucket, or read by VictoriaLogs' decimal parse, are not Loki's digits.
const rootSumIdentityResponseVersion = "@unwrap-root-sum-series-v2:"

// rootSumIdentityAfterParserVersion is the fence of a query that names a parser; no other query is screened for it.
func rootSumIdentityAfterParserVersion(query string, jsonWord, logfmtWord bool) string {
	if !jsonWord && !logfmtWord {
		return ""
	}
	return rootSumIdentityResponseKeyVersion(query)
}

// rootSumIdentityResponseKeyVersion is the fence of a query whose plan holds such a sum (lower.WritesRootSumIdentity),
// read from the query's shared plan after a word screen, so no other query's key changes. It reads the keywords lower
// cased as dynamicUnwrapIdentityResponseKeyVersion does, U+0130 included. It does not read the -query-plan-lowering
// flag, the step or the endpoint. An instant query with unchanged series can cost one more cold miss.
func rootSumIdentityResponseKeyVersion(query string) string {
	query = dynamicQuery(query)
	other := strings.Contains(query, "İ")
	if !containsWord(query, "sum_over_time", other) && !containsWord(query, "avg_over_time", other) || !containsWord(query, "unwrap", other) ||
		!containsWord(query, "json", other) && !containsWord(query, "logfmt", other) {
		return ""
	}
	if plan := resolvedPlan(fenceVariablesResolved(query)); plan != nil && lower.WritesRootSumIdentity(plan) {
		return rootSumIdentityResponseVersion
	}
	return ""
}
