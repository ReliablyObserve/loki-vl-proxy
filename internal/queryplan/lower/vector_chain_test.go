package lower

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// VectorChainOf claims exactly the chains whose operand answers Loki's series at the root, and the verdict of every
// shape of internal/querycorpus TestVectorChainsMatchLoki is pinned: a chain left out keeps its route.
//
// conformance: architecture-syntax-package-layering
func TestVectorChainOf(t *testing.T) {
	for q, want := range map[string]int{
		// a nest over a range function taken per series
		`max(sum without (pod) (max_over_time({job="vcl"} | logfmt amount | unwrap amount [5m])))`: 1,
		`sum(max by (app) (last_over_time({app="a"} | json | unwrap x [5m])))`:                     1,
		`avg(min(max(first_over_time({app="a"} | logfmt | unwrap x [5m]))))`:                       2,
		// no parser: the series also split by structured metadata
		`avg(min(max(first_over_time({app="a"} | unwrap x [5m]))))`: 0,
		// a rate, a sum or a count of an unwrapped label reads the stream's series at the root on a range, not the
		// parsed ones: left to the routes that answer them now
		`max(sum without (pod) (rate({job="vcl"} | logfmt amount | unwrap amount [5m])))`:                  0,
		`sum without (pod) (sum by (pod, level) (rate({job="vcl"} | logfmt amount | unwrap amount [5m])))`: 0,
		`sum without (pod) (sum by (pod, ns) (rate({job="vcm"} | unwrap amount [5m])))`:                    0,
		`avg by (app) (min by (app, pod) (sum_over_time({job="vcl"} | logfmt | unwrap amount [5m])))`:      0,
		`sum(sum(count_over_time({app="a"} | unwrap x [5m])))`:                                             0,
		`sum(sum(quantile_over_time(0.5, {app="a"} | unwrap x [5m])))`:                                     0,
		`sum(sum(absent_over_time({app="a"} | unwrap x [5m])))`:                                            0,
		`max(sum by (app) (stddev_over_time({app="a"} | unwrap x [5m]) by (app, pod)) > 1)`:                0,
		`sum(sum by (app) (max_over_time({app="a"}[5m])))`:                                                 0,
		`sum(max_over_time({app="a"} | unwrap x [5m]))`:                                                    0,
		`max_over_time({app="a"} | unwrap x [5m]) by (pod)`:                                                0,
		`topk(2, sum(max_over_time({app="a"} | unwrap x [5m]) by (pod)))`:                                  0,
		`sum(topk(2, max_over_time({app="a"} | unwrap x [5m]) by (pod)))`:                                  0,
		`sum(label_replace(max_over_time({app="a"} | unwrap x [5m]) by (pod), "a", "$1", "pod", "(.*)"))`:  0,
		`sum(max_over_time({app="a"} | unwrap x [5m]) without (pod))`:                                      0,
		`stddev(sum(max_over_time({app="a"} | json | unwrap x [5m])))`:                                     0,
		`stddev by (app) (max_over_time({app="a"} | unwrap x [5m]))`:                                       0,
		`stddev(max_over_time({app="a"} | json | unwrap x [5m]))`:                                          0,
		`stddev without (app) (max_over_time({app="a"} | json | unwrap x [5m]))`:                           0,
		// a range aggregation's own by under the levels
		`max(first_over_time({job="vcl"} | logfmt | unwrap amount [5m]) by (pod))`:                    1,
		`max(stdvar_over_time({job="vcj"} | json | unwrap duration_ms [5m]) by (pod))`:                1,
		`sum by (app) (stddev_over_time({job="vcj"} | json | unwrap duration_ms [5m]) by (app, pod))`: 1,
		`min by (ns) (avg_over_time({job="vcl"} | logfmt | unwrap amount [5m]) by (ns, app))`:         1,
		`count(avg_over_time({app="a"} | unwrap n [5m]) by (x))`:                                      0,
		`count(avg_over_time({app="a"} | json | unwrap n [5m]) by (x))`:                               1,
		`sum(sum by (app) (avg_over_time({app="a"} | unwrap n [5m]) by (x)))`:                         0,
		`sum(sum by (app) (avg_over_time({app="a"} | logfmt | unwrap n [5m]) by (x)))`:                2,
		`sum(sum_over_time({app="a"} | unwrap n [5m]) by (x))`:                                        0,
		// only the recorded pipelines: one json or logfmt parser, filters, an unwrap with no conversion
		`max(first_over_time({app="a"} | json |= "x" | status >= 500 | unwrap n | __error__="" [5m]) by (pod))`: 1,
		`max(first_over_time({app="a"} | logfmt | drop pod | unwrap n [5m]) by (pod))`:                          0,
		`max(first_over_time({app="a"} | logfmt | keep pod | unwrap n [5m]) by (pod))`:                          0,
		`max(first_over_time({app="a"} | logfmt | label_format p=pod | unwrap n [5m]) by (pod))`:                0,
		`max(first_over_time({app="a"} | logfmt | line_format "{{.n}}" | unwrap n [5m]) by (pod))`:              0,
		`max(first_over_time({app="a"} | regexp "(?P<n>\\d+)" | unwrap n [5m]) by (pod))`:                       0,
		`max(first_over_time({app="a"} | pattern "<_> <n>" | unwrap n [5m]) by (pod))`:                          0,
		`max(first_over_time({app="a"} | unpack | unwrap n [5m]) by (pod))`:                                     0,
		`max(first_over_time({app="a"} | json | logfmt | unwrap n [5m]) by (pod))`:                              0,
		`max(first_over_time({app="a"} | logfmt --strict | unwrap n [5m]) by (pod))`:                            0,
		`max(first_over_time({app="a"} | logfmt --keep-empty | unwrap n [5m]) by (pod))`:                        0,
		`max(first_over_time({app="a"} | json | unwrap duration(n) [5m]) by (pod))`:                             0,
		`max(first_over_time({app="a"} | decolorize | json | unwrap n [5m]) by (pod))`:                          0,
		// a without () root is the request rewrite's, not a chain
		`sum without () (max_over_time({job="vcl"} | logfmt amount | unwrap amount [5m]))`: 0,
		`max without () (rate({job="vcl"} | logfmt [5m]))`:                                 0,
		// a stddev or stdvar at any level keeps the post-aggregation route: over the range aggregation alone the operand
		// reads every row on some request kinds where that route reads stats
		`stddev by (level) (stddev_over_time({job="vcj"} | json |= "error" | status >= 500 | unwrap duration_ms | __error__="" [5m]))`: 0,
		`stddev by (pod) (last_over_time({job="vcl"} | logfmt | unwrap amount [5m]))`:                                                  0,
		`stdvar by (app) (max_over_time({job="vcl"} | logfmt | unwrap amount [5m]))`:                                                   0,
		`stddev(max_over_time({job="vcl"} | logfmt | unwrap amount [5m]) by (pod))`:                                                    0,
		`sum(stddev by (pod) (max_over_time({job="vcl"} | logfmt | unwrap amount [5m])))`:                                              0,
	} {
		p := rangeAggPlan(q)
		if p == nil {
			t.Fatalf("%s: does not parse", q)
		}
		c, ok := VectorChainOf(p)
		switch {
		case want == 0 && ok:
			t.Errorf("%s: claimed as a chain of %d levels, want none", q, len(c.Levels))
		case want > 0 && (!ok || len(c.Levels) != want):
			t.Errorf("%s: got %v with %d levels, want a chain of %d", q, ok, len(c.Levels), want)
		case ok && c.Operand == nil:
			t.Errorf("%s: a chain with no operand", q)
		}
	}
	if _, ok := VectorChainOf(nil); ok {
		t.Error("a nil plan is no chain")
	}
}

// A chain lowers to its range aggregation's own operators under one SeriesAgg per level, innermost first.
//
// conformance: architecture-syntax-package-layering
func TestPlanLowersVectorChains(t *testing.T) {
	q := `avg by (app) (min by (app, pod) (max(max_over_time({app="a"} | logfmt | unwrap amount [5m]))))`
	p := rangeAggPlan(q)
	op, err := PlanQuery(q, p, Profile{})
	if err != nil {
		t.Fatal(err)
	}
	levels, operand := physical.SplitEval(op)
	if len(levels) != 2 {
		t.Fatalf("got %d evaluated levels, want 2 (the innermost level is the operand's): %#v", len(levels), op)
	}
	if !physical.Evaluated(op) {
		t.Error("a chain is evaluated by the proxy")
	}
	c, ok := VectorChainOf(p)
	if !ok {
		t.Fatalf("%s: no chain", q)
	}
	want, err := vectorAgg(c.Operand.(*queryplan.VectorAgg), Profile{})
	if err != nil {
		t.Fatal(err)
	}
	if !physical.Equal(want, operand) {
		t.Errorf("operand: got %#v, want %#v", operand, want)
	}
	outer, ok := op.(physical.SeriesAgg)
	if !ok || outer.Op != "avg" || outer.By == nil || len(outer.By.Labels) != 1 || outer.By.Labels[0] != "app" {
		t.Errorf("outer level: %#v", op)
	}
	// The operand's own lowering error is named as the operand of a series aggregation.
	q = `max(sum by (app) (max_over_time({app="a"} |= "| stats by (x)" | logfmt | unwrap n [5m])))`
	if _, err := PlanQuery(q, rangeAggPlan(q), Profile{}); err == nil {
		t.Errorf("%s: lowered, want the operand's error", q)
	}
}

// HoldsVectorChain finds a chain at the root and under a binary operation, a ranking, a label_replace or a vector
// aggregation, and nothing in a query without one.
//
// conformance: architecture-syntax-package-layering
func TestHoldsVectorChain(t *testing.T) {
	const chain = `max(first_over_time({app="a"} | logfmt | unwrap n [5m]) by (pod))`
	for q, want := range map[string]bool{
		chain:                    true,
		chain + ` / 2`:           true,
		`2 * ` + chain:           true,
		`topk(2, ` + chain + `)`: true,
		`label_replace(` + chain + `, "a", "$1", "pod", "(.*)")`: true,
		`stddev(` + chain + `)`:                                  true,
		`sum(max_over_time({app="a"} | unwrap n [5m]))`:          false,
		`sum(count_over_time({app="a"}[5m])) / 2`:                false,
	} {
		p := rangeAggPlan(q)
		if p == nil {
			t.Fatalf("%s: does not parse", q)
		}
		if got := HoldsVectorChain(p); got != want {
			t.Errorf("%s: got %v, want %v", q, got, want)
		}
	}
	if HoldsVectorChain(nil) {
		t.Error("a nil plan holds no chain")
	}
}
