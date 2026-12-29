package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// queryLowersPattern reports a query text with a `| pattern` stage the lowering writes its own pipes for
// (WritesParsedEmptyLabels).
func queryLowersPattern(q string) bool {
	expr, err := logql.Parse(q)
	if err != nil {
		return false
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		return false
	}
	queryplan.Resolve(p)
	_, pattern := WritesParsedEmptyLabels(p)
	return pattern
}
