package proxy

import (
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// orderedLogfmtEvaluatorResponseVersion fences the answers of a metric over `| logfmt` grouped by detected_level that
// the ordered raw-row evaluator gave while its logfmt stage misread a quoted value with an escaped quote and the keys
// after it (semantics/ordered-logfmt-escaped-quote). It is on the exact, compatibility and steps caches and their
// copies on cache peers, through the response key.
const orderedLogfmtEvaluatorResponseVersion = "@ordered-logfmt-evaluator-v1:"

// orderedLogfmtEvaluatorResponseKeyVersion is the fence of a query naming logfmt and detected_level whose parsed tree
// holds a sum grouped by detected_level over a range over `| logfmt` without `| json` (the ordered evaluator's logfmt
// plans; a query with both parsers kept the decoder it had). A query without the two words costs two word scans; it
// fires on more than the changed answers (a plan the stats pushdown answers), which costs such a query one cold miss.
func orderedLogfmtEvaluatorResponseKeyVersion(query string, logfmtWord bool) string {
	if !logfmtWord || !strings.Contains(query, detectedLevelLabel) {
		return ""
	}
	if expr, ok := sharedLogQLExpr(fenceVariablesResolved(query)); ok && holdsLevelLogfmtSum(expr) {
		return orderedLogfmtEvaluatorResponseVersion
	}
	return ""
}

// holdsLevelLogfmtSum reports a sum grouped by detected_level (not without) of a range aggregation over a log query
// with a logfmt parser and no json parser, under vector aggregations, binary operations and typed label_replace calls.
func holdsLevelLogfmtSum(expr logqlpkg.Expr) bool {
	switch n := expr.(type) {
	case *logqlpkg.VectorAggregation:
		if ra, ok := n.Inner.(*logqlpkg.RangeAggregation); ok && n.Op == logqlpkg.VectorSum && n.Grouping != nil &&
			!n.Grouping.Without && containsString(n.Grouping.Labels, detectedLevelLabel) {
			lq, ok := ra.Inner.(*logqlpkg.LogQuery)
			return ok && pipelineHasParserStageOf(lq.Pipeline, false, true) && !pipelineHasParserStageOf(lq.Pipeline, true, false)
		}
		return holdsLevelLogfmtSum(n.Inner)
	case *logqlpkg.BinOpExpr:
		return holdsLevelLogfmtSum(n.Left) || holdsLevelLogfmtSum(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Typed && n.Inner != nil && holdsLevelLogfmtSum(n.Inner)
	}
	return false
}
