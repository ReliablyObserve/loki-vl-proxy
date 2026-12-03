package lower

import (
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// A drop of __error__ alone under a sum that adds the series up without __error_details__ (Grafana's log volume,
// `sum by (level, detected_level) (count_over_time({…} | json | method>=1 | drop __error__ [r]))`) is written in the
// guarded form, as the drop of both error labels is: Loki keeps every line it fails to convert, in a series of its own
// __error_details__, and the sum adds those series into its groups. Every other wrapper of that drop keeps the
// unguarded text: the series themselves, and a count, avg, min or max of them, a without clause and a by clause that
// names __error_details__, all of which tell the split series apart.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericDropOfErrorAloneUnderSum(t *testing.T) {
	prof := Profile{Caps: logsql.CapabilitiesFor("v1.54.0")}
	const sel = `{app="a"} | json | method >= 1 | drop __error__`
	for _, tc := range []struct {
		q       string
		guarded bool
	}{
		{`sum by (level, detected_level) (count_over_time(` + sel + ` [1m]))`, true},
		{`sum by (level) (count_over_time(` + sel + ` [1m]))`, true},
		{`sum(count_over_time(` + sel + ` [1m]))`, true},
		{`sum by (level) (rate(` + sel + ` [1m]))`, true},
		{`sum by (level) (bytes_over_time(` + sel + ` [1m]))`, true},
		{`sum by (level) (bytes_rate(` + sel + ` [1m]))`, true},
		{`sum by (level) (count_over_time({app="a"} | json | method >= 1 | drop __error__, __error_details__ [1m]))`, true},
		{`count by (level) (count_over_time(` + sel + ` [1m]))`, false},
		{`max by (level) (count_over_time(` + sel + ` [1m]))`, false},
		{`sum without (app) (count_over_time(` + sel + ` [1m]))`, false},
		{`sum by (level, __error_details__) (count_over_time(` + sel + ` [1m]))`, false},
		{`count_over_time(` + sel + ` [1m])`, false},
		{`sum by (level) (count_over_time({app="a"} | json | method >= 1 | drop __error_details__ [1m]))`, false},
	} {
		p := rangeAggPlan(tc.q)
		if p == nil {
			t.Fatalf("%s: does not parse", tc.q)
		}
		op, err := Plan(p, prof)
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		text := physical.Encode(op)
		if got := strings.Contains(text, "__lvp_nc1"); got != tc.guarded {
			t.Errorf("%s: guarded %v, want %v:\n%s", tc.q, got, tc.guarded, text)
		}
		// The response fence follows the same decision for the ordering (an equality is fenced in either form).
		if got := WritesNumericEquality(p); got != tc.guarded {
			t.Errorf("%s: fenced %v, want %v", tc.q, got, tc.guarded)
		}
	}
}
