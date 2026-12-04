package lower

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// The typed stats read prints the text the lowering writes for the plan, byte for byte, and is refused for the plans
// whose text holds parts written as text.
//
// conformance: semantics/label-filter-numeric-error-label
func TestStatsReadPrintsTheLoweredText(t *testing.T) {
	prof := Profile{StreamIdentity: true}
	for _, q := range []string{
		`sum(count_over_time({app="a"} | json | status > 300 [5m]))`,
		`sum by (method) (count_over_time({app="a"} | json | status >= 400 [5m]))`,
		`sum by (method) (rate({app="a"} | json | status >= 400 [5m]))`,
		`sum by (cluster) (count_over_time({app="a"} | logfmt | b < 1KB [5m]))`,
		`max by (method) (bytes_over_time({app="a"} | json | status == 200 [5m]))`,
	} {
		p := planOf(t, q)
		base, stats, ok := StatsRead(p, prof)
		if !ok {
			t.Fatalf("%s: no stats read", q)
		}
		op, err := Plan(p, prof)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		text := physical.Encode(op)
		got := logsql.Query{Filter: base.Filter, Pipes: append(append([]logsql.Pipe{}, base.Pipes...), stats...)}.String()
		if got != text {
			t.Errorf("%s:\n tree %s\n text %s", q, got, text)
		}
	}
	for _, q := range []string{
		`count_over_time({app="a"} | json | status > 300 [5m])`,                         // no vector aggregation
		`sum by (method) (avg_over_time({app="a"} | json | unwrap status [5m]))`,        // an unwrap
		`sum without (pod) (count_over_time({app="a"} | json | status > 300 [5m]))`,     // a fold the proxy runs
		`sum by (detected_level) (count_over_time({app="a"} | json | status > 3 [5m]))`, // the derived level
		`sum(sum by (method) (count_over_time({app="a"} | json | status > 3 [5m])))`,    // nested
		`topk(1, sum by (method) (count_over_time({app="a"} | json | status > 3 [5m])))`,
		`{app="a"} | json | status > 300`,
	} {
		if _, _, ok := StatsRead(planOf(t, q), prof); ok {
			t.Errorf("%s: a stats read, want none", q)
		}
	}
}

// PlanQueryRead writes PlanQuery's operator and StatsRead's read from one build.
//
// conformance: semantics/label-filter-numeric-error-label
func TestPlanQueryReadMatchesPlanQueryAndStatsRead(t *testing.T) {
	prof := Profile{StreamIdentity: true}
	for _, q := range []string{
		`sum by (method) (count_over_time({app="a"} | json | status >= 400 [5m]))`,
		`sum by (method) (rate({app="a"} | json | status >= 400 [5m]))`,
		`sum without (pod) (count_over_time({app="a"} | json | status > 300 [5m]))`,
		`sum by (detected_level) (count_over_time({app="a"} | json | status > 3 [5m]))`,
		`count_over_time({app="a"} | json | status > 300 [5m])`,
		`sum by (method) (avg_over_time({app="a"} | json | unwrap status [5m]))`,
		`topk(1, sum by (method) (count_over_time({app="a"} | json | status > 3 [5m])))`,
	} {
		p := planOf(t, q)
		op, read, err := PlanQueryRead(q, p, prof)
		want, werr := PlanQuery(q, p, prof)
		if (err != nil) != (werr != nil) || err == nil && physical.Encode(op) != physical.Encode(want) {
			t.Fatalf("%s: %v %v, want %v %v", q, op, err, want, werr)
		}
		base, stats, ok := StatsRead(p, prof)
		if read.OK != ok || ok && (read.Base.String() != base.String() || logsql.Query{Pipes: read.Stats}.String() != logsql.Query{Pipes: stats}.String()) {
			t.Fatalf("%s: read %+v, want %v", q, read, ok)
		}
	}
}
