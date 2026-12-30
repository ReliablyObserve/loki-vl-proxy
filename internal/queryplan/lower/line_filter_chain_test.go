package lower

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// TestLineFilterChain pins the line filter stages of a plan whose `or` chain the row evaluators read operand by
// operand (semantics/json-or-filter-error-drop-metric): every operator, in a metric and a log query, after a parser or
// a format stage or before both; never a single filter or a chain with an ip() operand.
//
// conformance: semantics/json-or-filter-error-drop-metric
func TestLineFilterChain(t *testing.T) {
	for _, c := range []struct {
		q    string
		want []bool // LineFilterChain of each line filter stage of the plan, in order
	}{
		{`sum by (method) (count_over_time({app="a"} | json |= "a" or "b" | __error__="" [5m]))`, []bool{true}},
		{`sum by (method) (count_over_time({app="a"} | json != "a" or "b" [5m]))`, []bool{true}},
		{`sum by (method) (count_over_time({app="a"} | json |~ "a" or "b" [5m]))`, []bool{true}},
		{`sum by (method) (count_over_time({app="a"} | json !~ "a" or "b" [5m]))`, []bool{true}},
		{`sum by (m) (count_over_time({app="a"} | json | label_format m="{{ .method }}" |= "a" or "b" [5m]))`, []bool{true}},
		{`{app="a"} | json | label_format m="{{ .method }}" |= "a" or "b"`, []bool{true}},
		{`count_over_time({app="a"} |= "a" or "b" | logfmt [5m])`, []bool{true}},
		{`topk(2, sum by (m) (rate({app="a"} | logfmt |= "a" or "b" or "c" [5m]))) / 2`, []bool{true}},
		{`{app="a"} | json |= "a" |~ "b" or "c"`, []bool{false, true}},
		// Not a chain the evaluators read.
		{`sum by (method) (count_over_time({app="a"} | json |= "a" [5m]))`, []bool{false}},
		{`sum by (method) (count_over_time({app="a"} | json |> "<_>a" or "<_>b" [5m]))`, []bool{false}},
		{`sum by (method) (count_over_time({app="a"} | json !> "<_>a" or "<_>b" [5m]))`, []bool{false}},
		{`sum by (method) (count_over_time({app="a"} | json |= ip("10.0.0.1") or "b" [5m]))`, []bool{false}},
		{`sum by (method) (count_over_time({app="a"} | json |= "a" or ip("10.0.0.1") [5m]))`, []bool{false}},
	} {
		var got []bool
		eachPlanLineFilter(planOf(t, c.q).Root, func(s *queryplan.LineFilter) { got = append(got, LineFilterChain(s)) })
		if len(got) != len(c.want) {
			t.Fatalf("%s: %d line filters in the plan, want %d", c.q, len(got), len(c.want))
		}
		for i := range got {
			if got[i] != c.want[i] {
				t.Errorf("%s: line filter %d: %v, want %v", c.q, i, got[i], c.want[i])
			}
		}
	}
	if LineFilterChain(nil) {
		t.Error("a nil stage is a chain")
	}
}

// eachPlanLineFilter calls f with each line filter stage of the log queries under n, left to right.
func eachPlanLineFilter(n queryplan.Node, f func(*queryplan.LineFilter)) {
	switch v := n.(type) {
	case *queryplan.LogSelect:
		for _, st := range v.Stages {
			if s, ok := st.(*queryplan.LineFilter); ok {
				f(s)
			}
		}
	case *queryplan.RangeAgg:
		if v.In != nil {
			eachPlanLineFilter(v.In, f)
		}
	case *queryplan.VectorAgg:
		eachPlanLineFilter(v.In, f)
	case *queryplan.Rank:
		eachPlanLineFilter(v.In, f)
	case *queryplan.LabelReplace:
		eachPlanLineFilter(v.In, f)
	case *queryplan.BinOp:
		eachPlanLineFilter(v.L, f)
		eachPlanLineFilter(v.R, f)
	}
}
