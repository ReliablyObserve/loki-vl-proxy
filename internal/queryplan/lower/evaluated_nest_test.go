package lower

import "testing"

// NestedEvaluated takes the nests the evaluated route does not take as one evaluation, and leaves every chain that
// route or another one serves whole.
//
// conformance: semantics/stddev-stdvar-nested-or-binary
func TestNestedEvaluated(t *testing.T) {
	const x = `count_over_time({env="production"}[5m])`
	cases := []struct {
		q     string
		above int
		ok    bool
	}{
		// Levels above a stddev or stdvar by labels: the route reads only the deepest one.
		{`sum(stddev by (app) (` + x + `))`, 1, true},
		{`avg(stdvar by (app) (` + x + `))`, 1, true},
		{`count(stddev by (app) (` + x + `))`, 1, true},
		{`stddev(stddev by (app) (` + x + `))`, 1, true},
		{`max by (app) (stddev without (pod) (` + x + `))`, 1, true},
		{`topk(2, stddev by (app) (` + x + `))`, 1, true},
		{`sort_desc(stddev by (app) (` + x + `))`, 1, true},
		{`sum(topk(2, stddev by (app) (` + x + `)))`, 2, true},
		{`sum by (app) (stddev by (app, pod) (` + x + `))`, 1, true},
		// A ranking under a stddev or stdvar.
		{`stddev(topk(3, ` + x + `))`, 1, true},
		{`stdvar by (app) (topk(4, ` + x + `))`, 1, true},
		// label_replace calls at the root of a chain with a stddev or stdvar.
		{`label_replace(stddev by (app) (` + x + `), "a", "$1", "app", "(.*)")`, 1, true},
		{`label_replace(label_replace(sum(stddev by (app) (` + x + `)), "a", "x", "", ""), "b", "y", "", "")`, 2, true},
		// The evaluated route takes these whole.
		{`stddev by (app) (` + x + `)`, 0, false},
		{`stddev(sum by (app) (` + x + `))`, 0, false},
		{`topk(2, sum by (app) (` + x + `))`, 0, false},
		{`sum(topk(2, ` + x + `))`, 0, false},
		{`topk(1, topk(2, ` + x + `))`, 0, false},
		// No stddev or stdvar: the ranking route serves the label_replace.
		{`label_replace(topk(2, ` + x + `), "a", "$1", "app", "(.*)")`, 0, false},
		{`sum(` + x + `)`, 0, false},
		// A binary operation keeps its operands' routes; the nest under it is served there.
		{`sum(stddev by (app) (` + x + `)) / 2`, 0, false},
		// A stddev by a label over a parser: the route rewrites the operand.
		{`sum(stddev by (level) (count_over_time({env="production"} | json [5m])))`, 0, false},
		{`sum(stddev(count_over_time({env="production"} | logfmt [5m])))`, 0, false},
		{`sum(stddev without (pod) (sum by (app, pod, user) (count_over_time({env="production"} | logfmt [5m]))))`, 0, false},
		{`stddev(topk(3, count_over_time({env="production"} | pattern "<a> <b>" [5m])))`, 0, false},
		{`label_replace(stddev(sum_over_time({env="production"} | logfmt | unwrap n [5m])), "a", "x", "", "")`, 0, false},
	}
	for _, c := range cases {
		above, ok := NestedEvaluated(planOf(t, c.q).Root)
		if ok != c.ok || above != c.above {
			t.Errorf("%s: NestedEvaluated = (%d, %v), want (%d, %v)", c.q, above, ok, c.above, c.ok)
		}
		if c.ok && !HoldsNestedEvaluated(planOf(t, c.q).Root) {
			t.Errorf("%s: a nest at the root, HoldsNestedEvaluated false", c.q)
		}
	}
}

// HoldsNestedEvaluated finds a nest under binary operations and the levels above them, and nothing else.
//
// conformance: semantics/stddev-stdvar-nested-or-binary
func TestHoldsNestedEvaluated(t *testing.T) {
	const x = `count_over_time({env="production"}[5m])`
	for _, c := range []struct {
		q    string
		want bool
	}{
		{`sum(stddev by (app) (` + x + `)) / 2`, true},
		{`2 * topk(2, stddev by (app) (` + x + `))`, true},
		{`sum(` + x + `) / on() group_left sum(stddev by (app) (` + x + `))`, true},
		{`topk(2, sum(stddev by (app) (` + x + `)) / 2)`, true},
		{`label_replace(sum(stddev by (app) (` + x + `)) + 1, "a", "x", "", "")`, true},
		{`stddev by (app) (` + x + `) / 2`, false},
		{`stddev(sum by (app) (` + x + `)) / stddev(sum by (pod) (` + x + `))`, false},
		{`sum(` + x + `) / 2`, false},
		{`sum(stddev by (level) (count_over_time({env="production"} | json [5m]))) / 2`, false},
	} {
		if got := HoldsNestedEvaluated(planOf(t, c.q).Root); got != c.want {
			t.Errorf("%s: HoldsNestedEvaluated = %v, want %v", c.q, got, c.want)
		}
	}
}
