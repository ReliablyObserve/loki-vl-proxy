package metrics

import (
	"strconv"
	"strings"
)

type analyticsMeasure struct{ name, help, unit string }
type analyticsVisitor func(int, func(string, string, int64))

// The read path and age counters have two labels from closed vocabularies.
// Both exporters walk the same cells, including the initial zero samples.
func writeAnalyticsCounters(sb *strings.Builder, measures []analyticsMeasure, x, y string, visit analyticsVisitor) {
	var scratch [20]byte
	for i, d := range measures {
		started := false
		visit(i, func(a, b string, v int64) {
			if !started {
				sb.WriteString("# HELP " + d.name + " " + d.help + "\n# TYPE " + d.name + " counter\n")
				started = true
			}
			sb.WriteString(d.name)
			// Only compile-time names are allowed. The cardinality test checks
			// that the resulting samples match quoted OTLP values exactly.
			sb.WriteByte('{')
			sb.WriteString(x)
			sb.WriteString(`="`)
			sb.WriteString(a)
			sb.WriteString(`",`)
			sb.WriteString(y)
			sb.WriteString(`="`)
			sb.WriteString(b)
			sb.WriteString(`"} `)
			sb.Write(strconv.AppendInt(scratch[:0], v, 10))
			sb.WriteByte('\n')
		})
	}
}

// Reuse immutable label attributes only within this payload. Never keep
// caller-provided strings or a cross-request map of observed values.
func (p *OTLPPusher) analyticsCounters(now int64, measures []analyticsMeasure, x, y string, visit analyticsVisitor) []map[string]any {
	var out []map[string]any
	attrs := [2]map[string]map[string]any{{}, {}}
	label := func(dim int, key, value string) map[string]any {
		a := attrs[dim][value]
		if a == nil {
			a = attr(key, value)
			attrs[dim][value] = a
		}
		return a
	}
	stamp := strconv.FormatInt(now, 10)
	for i, d := range measures {
		var points []map[string]any
		visit(i, func(a, b string, v int64) {
			points = append(points, counterPoint(v, stamp, label(0, x, a), label(1, y, b)))
		})
		if len(points) > 0 {
			out = append(out, p.sumMetric(d.name, d.help, d.unit, points...))
		}
	}
	return out
}
