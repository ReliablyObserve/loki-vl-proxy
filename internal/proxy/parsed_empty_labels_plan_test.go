package proxy

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// plansParsedEmptyLabels reports a plan whose text differs from the string translator's by the capture markers of a
// regexp group that can match nothing or of a pattern with a named placeholder (lower.WritesParsedEmptyLabels): the
// plan's text is held to Loki by TestRegexpEmptyGroupLabelsMatchLoki and TestPatternEmptyCaptureLabelsMatchLoki
// (semantics/regexp-empty-group-label, semantics/pattern-empty-capture-label).
func plansParsedEmptyLabels(plan *queryplan.Plan) bool {
	if plan == nil {
		return false
	}
	regexpMarker, patternMarker := lower.WritesParsedEmptyLabels(plan)
	return regexpMarker || patternMarker
}
