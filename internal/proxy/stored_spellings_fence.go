package proxy

import (
	"strings"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// storedSpellingResponseVersion fences the answers of a label filter on an underscore name the proxy read as written,
// cached before it read the field's other stored spellings (semantics/underscore-label-filter-on-stored-dotted-field).
// It is on log and metric keys alike, in the exact, compatibility and window caches and their copies on cache peers.
const storedSpellingResponseVersion = "@stored-spellings-v1:"

// storedSpellingResponseKeyVersion is the fence of a query whose parsed tree holds such a filter. It fires whatever
// the label style (one cold miss where the style reads the name as written).
func storedSpellingResponseKeyVersion(query string) string {
	if !strings.Contains(query, "_") || !strings.Contains(query, "|") {
		return ""
	}
	if expr, ok := sharedLogQLExpr(fenceVariablesResolved(query)); ok && holdsSpelledLabelFilter(expr) {
		return storedSpellingResponseVersion
	}
	return ""
}

// holdsSpelledLabelFilter reports a label filter on a name that has other stored spellings, in any log query of the
// tree. A known OpenTelemetry name is mapped and has none.
func holdsSpelledLabelFilter(expr logqlpkg.Expr) bool {
	switch n := expr.(type) {
	case *logqlpkg.LogQuery:
		for _, st := range n.Pipeline {
			if s, ok := st.(*logqlpkg.LabelFilterStage); ok && s.Expr != nil && labelFilterNamesSpelled(s.Expr) {
				return true
			}
		}
	case *logqlpkg.RangeAggregation:
		return holdsSpelledLabelFilter(n.Inner)
	case *logqlpkg.VectorAggregation:
		return holdsSpelledLabelFilter(n.Inner)
	case *logqlpkg.BinOpExpr:
		return holdsSpelledLabelFilter(n.Left) || holdsSpelledLabelFilter(n.Right)
	case *logqlpkg.OpaqueMetricExpr:
		return n.Inner != nil && holdsSpelledLabelFilter(n.Inner)
	}
	return false
}

func labelFilterNamesSpelled(e *logqlpkg.LabelFilterExpr) bool {
	if !e.IsLeaf() {
		return labelFilterNamesSpelled(e.Left) || labelFilterNamesSpelled(e.Right)
	}
	name := translate.SanitizeFieldIdentifier(e.Name)
	if _, otel := knownUnderscoreToDot[name]; otel {
		return false
	}
	return lower.StoredSpellingKeys(name, name) != nil
}
