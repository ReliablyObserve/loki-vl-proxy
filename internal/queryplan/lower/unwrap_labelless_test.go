package lower

import (
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// With Profile LabellessAvg (the operand of a vector chain), an avg_over_time grouped by labels of its own counts the
// lines without the unwrapped label as samples of 0, as the Loki server answers it (labellessAsZero), and its key
// pipes keep the lines whose resolved label is empty; every other range aggregation, and every query without the
// flag, leaves those lines out as before.
// conformance: semantics/aggregation-over-range-by-not-applied
func TestAvgOverTimeByCountsLabellessLines(t *testing.T) {
	pipe := labellessAsZero("amount")
	if pipe != ` | format "0" as amount keep_original_fields` {
		t.Fatalf("pipe %q", pipe)
	}
	for _, tc := range []struct {
		q    string
		want bool
	}{
		{`avg_over_time({app="a"} | logfmt | unwrap amount [5m]) by (namespace, app)`, true},
		{`avg_over_time({app="a"} | json | unwrap amount [5m]) by (namespace)`, true},
		{`avg_over_time({app="a"} | json | unwrap duration_ms [5m]) by (namespace)`, true},
		{`avg_over_time({app="a"} | logfmt | unwrap duration(amount) [5m]) by (namespace)`, true},
		{`avg_over_time({app="a"} | logfmt | unwrap amount [5m])`, false},
		{`avg_over_time({app="a"} | logfmt | unwrap amount [5m]) by ()`, false},
		{`sum by (namespace) (avg_over_time({app="a"} | logfmt | unwrap amount [5m]))`, false},
		{`max_over_time({app="a"} | logfmt | unwrap amount [5m]) by (namespace)`, false},
		{`sum_over_time({app="a"} | logfmt | unwrap amount [5m]) by (namespace)`, false},
		{`stddev_over_time({app="a"} | logfmt | unwrap amount [5m]) by (namespace)`, false},
	} {
		field := "amount"
		if strings.Contains(tc.q, "duration_ms") {
			field = "duration_ms"
		}
		zero := `format "0" as ` + field + ` keep_original_fields`
		plain, err := PlanQuery(tc.q, rangeAggPlan(tc.q), Profile{})
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		if text := physical.Encode(plain); strings.Contains(text, zero) {
			t.Errorf("%s: without the flag the lines without %s are counted:\n%s", tc.q, field, text)
		}
		op, err := PlanQuery(tc.q, rangeAggPlan(tc.q), Profile{LabellessAvg: true})
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		text := physical.Encode(op)
		if !tc.want {
			if !physical.Equal(op, plain) {
				t.Errorf("%s: the flag changes a query it does not apply to:\n%s\n%s", tc.q, text, physical.Encode(plain))
			}
			continue
		}
		gate := strings.Index(text, `filter "`+field+`":~`)
		if at := strings.Index(text, zero); at < 0 || at > gate {
			t.Errorf("%s: no zero for the lines without %s ahead of the gate:\n%s", tc.q, field, text)
		}
		if strings.Contains(text, ` filter `+field+`:* `) {
			t.Errorf("%s: the key pipes still drop the lines without %s:\n%s", tc.q, field, text)
		}
	}
}
