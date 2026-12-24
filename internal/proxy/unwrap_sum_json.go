package proxy

import (
	"context"
	"strings"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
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
	check := &unwrapCheck{start: c.start, end: c.end, step: c.step, instant: c.instant}
	jsonCheck := p.newJSONErrorCheck([]jsonErrorProbe{parser}, boundsOf(p.execLimits))
	check.jsonCheck.Store(jsonCheck)
	from, _, _ := check.jsonWindows(&parser)
	hit := jsonErrorHit{from: from, to: time.Unix(0, ts)}
	if found, ok := jsonCheck.confirmHits(ctx, p, check, []jsonErrorHit{hit}); ok {
		return found.err
	}
	// A failed or inconclusive secondary lookup cannot disprove the
	// conversion error that the stored row already established.
	return nil
}

// The legacy translator filters the numeric field before unwrap. That
// drops invalid numbers, while Loki keeps the failed sample. Move only
// the exact typed filter past the counting gate and retain its flagged
// rows. The lookup replays the original stages on the stored line.
func (c *unwrapCheck) legacyNumericSumGate(rewritten, base, field string) (string, string) {
	raw, expr, ok := c.legacyNumericSumFilter(base, field)
	if !ok {
		return rewritten, base
	}
	gate := unwrapCountedGate(base, field, "")
	rest, ok := strings.CutPrefix(rewritten, base+gate)
	if !ok {
		return rewritten, base
	}
	bad := logsql.FieldFilter{Field: unwrapBadField, Op: logsql.FieldOpExact, Value: "1"}
	keep := logsql.PipeFilter{Expr: logsql.AnyOf{expr, bad}}
	return raw + gate + " " + keep.String() + rest, raw
}

// Raw reads have no counting gate. Keep a nonempty invalid number so the
// existing row evaluator can report it to the same conversion check.
func (c *unwrapCheck) legacyNumericSumRows(base string) string {
	if c == nil || !c.legacyTranslation || len(c.probes) != 1 || c.probes[0].jsonSum == nil {
		return base
	}
	field := c.probes[0].label
	raw, expr, ok := c.legacyNumericSumFilter(base, field)
	if !ok {
		return base
	}
	key := logsql.QuoteFieldName(field)
	bad := logsql.AllOf{
		logsql.FieldFilter{Field: key, Op: logsql.FieldOpAny},
		logsql.Exclude{Expr: logsql.FieldFilter{Field: key, Op: logsql.FieldOpRegexp, Value: unwrapAcceptablePattern("")}},
	}
	return raw + " " + (logsql.PipeFilter{Expr: logsql.AnyOf{expr, bad}}).String()
}

func (c *unwrapCheck) legacyNumericSumFilter(base, field string) (string, logsql.FilterExpr, bool) {
	if !c.legacyTranslation || len(c.probes) != 1 || c.probes[0].jsonSum == nil || field != c.probes[0].label {
		return base, nil, false
	}
	filter, ok := c.probes[0].pipeline[1].(*logqlpkg.LabelFilterStage)
	if !ok {
		return base, nil, false
	}
	e := filter.Expr
	op, ok := translate.LookupLabelFilterOp(e.Cmp)
	if !ok || !op.IsComp {
		return base, nil, false
	}
	keys := translate.ParsedKeyVariants(field)
	leaves := make([]logsql.FilterExpr, 0, len(keys))
	for _, key := range keys {
		leaf, ok := translate.LabelFilterLeaf(logsql.QuoteFieldName(key), e.Cmp, e.Value, false, logsql.Capabilities{})
		if !ok {
			return base, nil, false
		}
		leaves = append(leaves, leaf)
	}
	expr, ok := translate.ParsedKeyFilter(leaves, false)
	if !ok {
		return base, nil, false
	}
	unpack := " " + (logsql.PipeUnpackJSON{}).String()
	prefix, ok := strings.CutSuffix(base, unpack+" "+(logsql.PipeFilter{Expr: expr}).String())
	if !ok {
		return base, nil, false
	}
	return prefix + unpack, expr, true
}
