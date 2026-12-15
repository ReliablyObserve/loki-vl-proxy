package proxy

import (
	"context"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// numericJSONUnwrap recognizes a bare JSON parser followed by a numeric
// comparison on the same field that the sum unwraps.
func numericJSONUnwrap(pipeline []logqlpkg.Stage, uw *logqlpkg.UnwrapStage) bool {
	if len(pipeline) != 2 || uw.Converter != "" {
		return false
	}
	parser, ok := pipeline[0].(*logqlpkg.ParserStage)
	if !ok || parser.Type != logqlpkg.ParserJSON || parser.Param != "" || len(parser.Fields) > 0 {
		return false
	}
	filter, ok := pipeline[1].(*logqlpkg.LabelFilterStage)
	return ok && filter.Expr != nil && filter.Expr.IsLeaf() &&
		filter.Expr.Kind == logqlpkg.LabelFilterValueNumber && filter.Expr.Name == uw.Label
}

// A converted value does not clear a JSON parse error on the same line.
// For a bare sum with a numeric filter on its unwrapped value, a truncated
// object or a stored metadata label can supply a value that passes the filter.
// Check only rows before a confirmed conversion failure. Use the existing
// JSON lookup so the step gaps, read limits and label replay are identical.
func (c *unwrapCheck) earlierJSONError(ctx context.Context, p *Proxy, probe unwrapErrorProbe, stamp string) *orderedJSONPipelineError {
	if probe.jsonSum == nil {
		return nil
	}
	ts, ok := parseFlexibleUnixNanos(stamp)
	if !ok {
		return nil
	}
	// Use the count plan only to identify parser failures. Run the numeric
	// filter on the failing line's labels and keep its field in the census.
	ra := *probe.jsonSum
	source, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return nil
	}
	logQuery := *source
	logQuery.Pipeline = probe.pipeline[:1]
	ra.Inner = &logQuery
	ra.Op = logqlpkg.RangeCountOverTime
	parser, ok := jsonErrorProbeFor(&ra, nil)
	if !ok {
		return nil
	}
	parser.tail = probe.pipeline[1:]
	parser.tailFilters = true
	parser.tailReads = []string{probe.label}
	parser.tailText = parser.tail[0].String()
	check := &unwrapCheck{start: c.start, end: c.end, step: c.step, instant: c.instant, json: p.newJSONErrorCheck([]jsonErrorProbe{parser}, boundsOf(p.execLimits))}
	from, _, _ := check.jsonWindows(&parser)
	hit := jsonErrorHit{from: from, to: time.Unix(0, ts)}
	if found, ok := check.json.confirmHits(ctx, p, check, []jsonErrorHit{hit}); ok {
		return found.err
	}
	// A failed or inconclusive secondary lookup cannot disprove the
	// conversion error that the stored row already established.
	return nil
}
