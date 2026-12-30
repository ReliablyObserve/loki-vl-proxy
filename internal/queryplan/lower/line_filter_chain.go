package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// Line filter chains. Loki reads an `or` chain of line filters (`|= "a" or "b"`) operand by operand: a positive chain
// (`|=`, `|~`) keeps a line any operand matches, a negative one (`!=`, `!~`) a line no operand matches.
// The proxy's row evaluators (internal/proxy ordered_json_metric.go orderedJSONLineFilter: the ordered JSON metric,
// the template pipeline and the parser error probes that compile its stages) run such a chain that way when this
// declaration holds for its stage, and refuse any other chain, which leaves the query to another route. Before, they
// read the chain as its first operand alone, so an instant count, a `label_format` before the chain and a log query
// kept the lines of one operand (semantics/json-or-filter-error-drop-metric).

// LineFilterChain reports s as such a chain: one or more `or` operands, none of them an IP filter (an ip() operand
// stays with the native pipeline), under a contains or regexp operator. A pattern chain (`|>`, `!>`) is not one: the
// row evaluators read no pattern filter.
func LineFilterChain(s *queryplan.LineFilter) bool {
	if s == nil || len(s.Or) == 0 || s.IP {
		return false
	}
	for _, alt := range s.Or {
		if alt.IP {
			return false
		}
	}
	switch s.Op {
	case logql.LineFilterContains, logql.LineFilterExcludes, logql.LineFilterMatchRe, logql.LineFilterExcludeRe:
		return true
	}
	return false
}
