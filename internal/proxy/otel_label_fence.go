package proxy

import (
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// otelLabelAfterParserResponseVersion fences the answers of a label filter after `| json` or `| logfmt` on a known
// OpenTelemetry name (host_id, k8s_pod_name: knownUnderscoreToDot) cached while the plan read the dotted stored field
// alone (semantics/otel-name-label-filter-after-parser). It is on log and metric keys alike, in the exact,
// compatibility and window caches and their copies on cache peers. A learned alias is not fenced: it is the field
// inventory's, not the query's.
const otelLabelAfterParserResponseVersion = "@otel-label-after-parser-v1:"

// otelLabelAfterParserResponseKeyVersion is the fence of a query naming json or logfmt whose parsed tree holds such a
// filter. It fires whatever the label style (one cold miss where the style does not translate the name).
func otelLabelAfterParserResponseKeyVersion(query string, jsonWord, logfmtWord bool) string {
	if !jsonWord && !logfmtWord {
		return ""
	}
	if expr, ok := sharedLogQLExpr(fenceVariablesResolved(query)); ok && holdsOTelLabelAfterParser(expr) {
		return otelLabelAfterParserResponseVersion
	}
	return ""
}

// holdsOTelLabelAfterParser reports a label filter, after a json or logfmt parser, on a name the OpenTelemetry table
// spells with dots, in any log query of the tree.
func holdsOTelLabelAfterParser(expr logqlpkg.Expr) bool {
	switch n := expr.(type) {
	case *logqlpkg.LogQuery:
		parsed := false
		for _, st := range n.Pipeline {
			switch s := st.(type) {
			case *logqlpkg.ParserStage:
				parsed = parsed || s.Type == logqlpkg.ParserJSON || s.Type == logqlpkg.ParserLogfmt
			case *logqlpkg.LabelFilterStage:
				if parsed && s.Expr != nil && labelFilterNamesOTel(s.Expr) {
					return true
				}
			}
		}
	case *logqlpkg.RangeAggregation:
		return holdsOTelLabelAfterParser(n.Inner)
	case *logqlpkg.VectorAggregation:
		return holdsOTelLabelAfterParser(n.Inner)
	case *logqlpkg.BinOpExpr:
		return holdsOTelLabelAfterParser(n.Left) || holdsOTelLabelAfterParser(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Inner != nil && holdsOTelLabelAfterParser(n.Inner)
	}
	return false
}

func labelFilterNamesOTel(e *logqlpkg.LabelFilterExpr) bool {
	if !e.IsLeaf() {
		return labelFilterNamesOTel(e.Left) || labelFilterNamesOTel(e.Right)
	}
	name := translate.SanitizeFieldIdentifier(e.Name)
	dotted, ok := knownUnderscoreToDot[name]
	return ok && translate.StoredDottedSpelling(name, dotted)
}
