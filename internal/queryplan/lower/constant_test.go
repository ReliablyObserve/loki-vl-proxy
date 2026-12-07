package lower

import (
	"reflect"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// A constant query lowers to its operators, the same under every profile, and its route sends nothing.
//
// conformance: semantics/constant-query-from-plan
func TestPlanLowersConstantQueries(t *testing.T) {
	num := func(v float64, text string) physical.Op { return physical.ScalarOp{V: v, Text: text} }
	vec := func(v float64, text string) physical.Op { return physical.VectorOp{V: v, Text: text} }
	lr := func(in physical.Op, specs ...physical.LabelReplace) physical.Op {
		return physical.LabelMap{Replace: specs, In: in}
	}
	for _, c := range []struct {
		q    string
		want physical.Op
	}{
		{`1`, num(1, "1")},
		{`-1`, num(-1, "-1")},
		{`(1.5)`, num(1.5, "1.5")},
		{`vector(2)`, vec(2, "vector(2)")},
		{`1 + 2 * 3`, physical.Binary{Op: "+", L: num(1, "1"), R: physical.Binary{Op: "*", L: num(2, "2"), R: num(3, "3")}}},
		{`1 < bool 2`, physical.Binary{Op: "<", Bool: true, L: num(1, "1"), R: num(2, "2")}},
		{`vector(1) or vector(2) > bool vector(3)`, physical.Binary{Op: "or", L: vec(1, "vector(1)"),
			R: physical.Binary{Op: ">", Bool: true, L: vec(2, "vector(2)"), R: vec(3, "vector(3)")}}},
		{`vector(1) + on(app) group_left(zone) vector(2)`, physical.Binary{Op: "+", L: vec(1, "vector(1)"), R: vec(2, "vector(2)"),
			Tail:  "@@@on:app@@@group_left:zone",
			Match: &physical.Matching{MatchOn: true, On: []string{"app"}, GroupSide: "group_left", GroupLeft: []string{"zone"}}}},
		{`label_replace(vector(1), "a", "$1", "b", "(.*)")`, lr(vec(1, "vector(1)"),
			physical.LabelReplace{DstLabel: "a", Replacement: "$1", SrcLabel: "b", Regex: "(.*)"})},
		// The calls apply innermost first.
		{`label_replace(label_replace(vector(1) * 2, "a", "x", "", ""), "b", "$1", "a", "(.*)")`, lr(
			physical.Binary{Op: "*", L: vec(1, "vector(1)"), R: num(2, "2")},
			physical.LabelReplace{DstLabel: "a", Replacement: "x"},
			physical.LabelReplace{DstLabel: "b", Replacement: "$1", SrcLabel: "a", Regex: "(.*)"})},
	} {
		p := rangeAggPlan(c.q)
		if p == nil {
			t.Fatalf("%s: does not parse", c.q)
		}
		if !Constant(p.Root) {
			t.Fatalf("%s: not a constant query", c.q)
		}
		if _, err := Plan(p, Profile{KeepLine: true}); err == nil {
			t.Errorf("%s: lowered under the kept line, an option of log queries only", c.q)
		}
		for _, prof := range []Profile{{}, {StreamFields: map[string]bool{"app": true}}} {
			got, err := Plan(p, prof)
			if err != nil || !reflect.DeepEqual(got, c.want) {
				t.Errorf("%s: Plan = %#v, %v; want %#v", c.q, got, err, c.want)
			}
			route, err := RouteQuery(p, prof, RouteRequest{Instant: true, End: routeTestEnd})
			if err != nil || !route.Constant || route.Binary || len(route.Operands()) != 0 {
				t.Errorf("%s: RouteQuery = %+v, %v; want a constant route", c.q, route, err)
			}
		}
	}
}

// What is not a constant query keeps its own lowering: a query that reads log data anywhere, and a label_replace call
// inside a binary operation (the labels it writes take part in the matching). Any number of label_replace calls at the
// root is a constant query.
//
// conformance: semantics/constant-query-from-plan
func TestPlanConstantQueryBounds(t *testing.T) {
	rate := `rate({app="a"}[5m])`
	for _, q := range []string{
		rate,
		rate + ` > bool vector(1)`,
		`vector(1) + ` + rate,
		`label_replace(vector(1), "a", "x", "", "") + vector(1)`,
		`label_replace(` + rate + ` * 2, "a", "x", "", "")`,
		`sum(vector(1))`,
		// a set operator next to a number is Loki's parse error
		`1 or 0`, `1 or vector(1)`, `vector(1) and 2`, `vector(1) + (1 unless 2)`,
		`label_replace(1.5, "d", "x", "a", "(?P<n>x)")`,
	} {
		p := rangeAggPlan(q)
		if p == nil {
			t.Fatalf("%s: does not parse", q)
		}
		if Constant(p.Root) {
			t.Errorf("%s: read as a constant query", q)
		}
		if _, ok, _ := ConstantPlan(p.Root); ok {
			t.Errorf("%s: lowered as a constant query", q)
		}
	}
	n := maxLabelReplaceNesting + 1
	q := strings.Repeat(`label_replace(`, n) + `vector(1)` + strings.Repeat(`, "a", "b", "c", "d")`, n)
	p := rangeAggPlan(q)
	if p == nil {
		t.Fatalf("%s: does not parse", q)
	}
	if op, err := Plan(p, Profile{}); err != nil || len(op.(physical.LabelMap).Replace) != n {
		t.Errorf("%d label_replace calls: %#v, %v", n, op, err)
	}
}
