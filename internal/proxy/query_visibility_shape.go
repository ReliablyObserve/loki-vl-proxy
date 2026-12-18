package proxy

import (
	"slices"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// queryVisibilityShape describes the parsed request, not the backend's physical
// reads. Functions is shared and read-only, in first occurrence order. Only
// individual names are bounded dimensions, never combinations of names.
type queryVisibilityShape struct {
	Function, RangeFunction             string
	Functions                           []string
	Nodes, Depth                        int
	Window, Offset, OffsetMin, Lookback time.Duration
}

// visibilityShapeOf observes the handler's normalized text after processing.
// A rejected, evicted or unplanned query must not start a parse for telemetry.
func visibilityShapeOf(query string) queryVisibilityShape {
	e, ok := planMemoLoad(query)
	if !ok {
		// The caller records the original LogQL. If the handler rewrote it,
		// consult only the cached spelling, never the canonicalizer itself.
		var cached any
		if len(query) <= validationCacheMaxQueryBytes {
			cached, _ = requestTextCache.Load(query)
		} else if longQuery(query) {
			cached, _ = longQueryMemo.load(longRequestTextKey(query))
		}
		if normalized, found := cached.(string); found && normalized != query {
			e, ok = planMemoLoad(normalized)
		}
	}
	if !ok || e.expr == nil {
		return queryVisibilityShape{Function: "unknown"}
	}
	if shape := e.visibility.Load(); shape != nil {
		return *shape
	}
	shape := visibilityShapeFromExpr(e.expr)
	e.visibility.Store(&shape)
	return shape
}

func visibilityShapeFromExpr(expr logqlpkg.Expr) queryVisibilityShape {
	var s queryVisibilityShape
	s.Nodes, s.Depth = logqlpkg.Complexity(expr)
	var shift queryShift
	s.Function = s.visit(expr, &shift)
	s.Window, s.Offset, s.OffsetMin = shift.rangeMax, shift.offsetMax, shift.offsetMin
	return s
}

// visit only follows typed operands. In particular, names or durations inside
// template strings, matcher values and opaque argument text are not functions.
func (s *queryVisibilityShape) visit(expr logqlpkg.Expr, shift *queryShift) string {
	switch n := expr.(type) {
	case *logqlpkg.RangeAggregation:
		fn := s.recordFunction(string(n.Op))
		if s.RangeFunction == "" {
			s.RangeFunction = fn
		} else if s.RangeFunction != fn {
			s.RangeFunction = "mixed"
		}
		shift.add(n.OffsetDuration, n.RangeDuration)
		// The widest window and the largest offset can belong to different
		// operands. Add them per selector, saturating even for rejected bounds.
		age := time.Duration(shiftNs(int64(n.OffsetDuration), -int64(n.RangeDuration)))
		s.Lookback = max(s.Lookback, age)
		return fn
	case *logqlpkg.VectorAggregation:
		fn := s.recordFunction(string(n.Op))
		s.visit(n.Inner, shift)
		return fn
	case *logqlpkg.OpaqueMetricExpr:
		fn := s.recordFunction(n.Func)
		if n.Typed {
			s.visit(n.Inner, shift)
		}
		return fn
	case *logqlpkg.BinOpExpr:
		s.visit(n.Left, shift)
		s.visit(n.Right, shift)
		return "binary"
	case *logqlpkg.LogQuery, *logqlpkg.StreamSelector:
		return "logs"
	case *logqlpkg.LiteralExpr:
		return "scalar"
	default:
		return "other"
	}
}

// Keep the names explicit even if the grammar later accepts arbitrary calls.
func (s *queryVisibilityShape) recordFunction(fn string) string {
	if !metrics.IsQueryFunction(fn) {
		return "other"
	}
	if !slices.Contains(s.Functions, fn) {
		s.Functions = append(s.Functions, fn)
	}
	return fn
}
