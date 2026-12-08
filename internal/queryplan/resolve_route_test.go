package queryplan

import (
	"reflect"
	"testing"
)

// The route rules read the node kinds only: each row is a tree and the route, answer class, deviation operand,
// own-query bit and route rules Resolve records for it (decision metric-route-resolver, behaviour
// architecture-syntax-package-layering).
//
// conformance: semantics/label-replace-aggregation-over-transform, semantics/ranking-over-stddev-stdvar, semantics/operand-printed-sort-spelling-not-routed, semantics/detected-level-labels-after-parser
func TestResolveRoute(t *testing.T) {
	const leaf = `count_over_time({a="b"}[1m])`
	lr := func(q string) string { return `label_replace(` + q + `, "n", "$1", "a", "(.*)")` }
	for _, c := range []struct {
		q       string
		route   Route
		answer  Answer
		ranked  bool
		own     bool
		rules   []RuleID
		comment string
	}{
		{`{a="b"} |= "x"`, RouteLogQuery, AnswerLogQuery, false, false, nil, "a log query"},
		{leaf, RouteText, AnswerData, false, false, nil, "a range aggregation: the handlers' routes"},
		{`vector(1)`, RouteConstant, AnswerData, false, false, nil, "a constant"},
		{`3`, RouteConstant, AnswerData, false, false, nil, "a number"},
		{lr(`vector(1)`), RouteConstant, AnswerData, false, false, nil, "a constant under label_replace"},
		// point 3: an aggregation over a label_replace call of a constant
		{`sum(` + lr(`vector(1)`) + `)`, RouteFoldOverLabelReplace, AnswerData, false, true, []RuleID{RuleFoldOverLabelReplace}, "fold over a constant call"},
		{`sum by (n) (` + lr(leaf) + `)`, RouteFoldOverLabelReplace, AnswerData, false, true, []RuleID{RuleFoldOverLabelReplace}, "fold over a call"},
		{`sum(count by (n) (` + lr(leaf) + `))`, RouteFoldOverLabelReplace, AnswerData, false, true, []RuleID{RuleFoldOverLabelReplace}, "nested folds"},
		// a fold whose answer keeps the detected_level a parser leaves (semantics/detected-level-labels-after-parser)
		{`avg without (n) (` + lr(`count_over_time({a="b"} | unpack [1m])`) + `)`, RouteText, AnswerData, false, true, nil, "detected_level behind unpack: not routed"},
		{`max without (n) (` + lr(`count_over_time({a="b"} | logfmt | drop n [1m])`) + `)`, RouteText, AnswerData, false, true, nil, "detected_level behind logfmt: not routed"},
		{`sum by (detected_level) (` + lr(`rate({a="b"} | json [1m])`) + `)`, RouteText, AnswerData, false, true, nil, "grouped by detected_level behind json: not routed"},
		{`avg without (n) (` + lr(`count_over_time({a="b"} | json | keep a [1m])`) + `)`, RouteFoldOverLabelReplace, AnswerData, false, true, []RuleID{RuleFoldOverLabelReplace}, "a keep drops detected_level"},
		{`avg without (detected_level) (` + lr(`count_over_time({a="b"} | unpack [1m])`) + `)`, RouteFoldOverLabelReplace, AnswerData, false, true, []RuleID{RuleFoldOverLabelReplace}, "without detected_level"},
		{`avg without (n) (` + lr(`sum by (a) (count_over_time({a="b"} | logfmt [1m]))`) + `)`, RouteFoldOverLabelReplace, AnswerData, false, true, []RuleID{RuleFoldOverLabelReplace}, "an inner by drops detected_level"},
		{`avg without (n) (` + lr(leaf) + `)`, RouteFoldOverLabelReplace, AnswerData, false, true, []RuleID{RuleFoldOverLabelReplace}, "no parser"},
		{`stddev(` + lr(leaf) + `)`, RouteText, AnswerData, false, true, nil, "stddev over a call: its own route"},
		{`topk(2, ` + lr(leaf) + `)`, RouteRank, AnswerData, false, false, nil, "a ranking"},
		// point 2: a ranking of a stddev, alone and under label_replace calls
		{`topk(2, stddev by (a) (` + leaf + `))`, RouteRank, AnswerData, true, false, []RuleID{RuleDeviationOperand}, "ranked deviation"},
		{`sort_desc(stdvar by (a) (` + leaf + `))`, RouteRank, AnswerData, true, false, []RuleID{RuleDeviationOperand}, "sorted deviation"},
		{lr(`topk(2, stddev by (a) (` + leaf + `))`), RouteRankUnderLabelReplace, AnswerData, true, false, []RuleID{RuleDeviationOperand}, "ranked deviation under a call"},
		{lr(`sum(topk(2, ` + leaf + `))`), RouteRankUnderLabelReplace, AnswerData, false, false, nil, "fold over a ranking under a call"},
		{lr(`stddev(topk(2, ` + leaf + `))`), RouteText, AnswerData, false, false, nil, "a stddev above the ranking: no ranking route"},
		{lr(`sum by (a) (` + leaf + `)`), RouteText, AnswerData, false, false, nil, "no ranking under the call"},
		{`stddev by (a) (` + leaf + `)`, RouteText, AnswerData, false, true, nil, "a stddev is its own query as an operand"},
		{`sum(stddev by (a) (` + leaf + `))`, RouteText, AnswerData, false, false, nil, "a fold over a stddev: not routed here"},
		{`stddev(stddev by (a) (` + leaf + `))`, RouteText, AnswerData, true, true, []RuleID{RuleDeviationOperand}, "a stddev of a stddev"},
		// point 5: sort and sort_desc from the tree, and a binary operation over them
		{`sort_desc(sum by (a) (` + leaf + `))`, RouteRank, AnswerData, false, false, nil, "a sort"},
		{`sort_desc(sum by (a) (` + leaf + `)) * 2`, RouteText, AnswerData, false, true, nil, "a binary operation: its own route"},
		{`sum by (a) (` + leaf + ` / 2)`, RouteText, AnswerData, false, true, nil, "a binary operation under a fold is its own query"},
	} {
		p := resolved(t, c.q)
		s := p.Sem
		if s.Route != c.route || s.Answer != c.answer || s.DeviationOperand != c.ranked || s.OwnQuery != c.own {
			t.Errorf("%s (%s): route %d answer %d ranked %v own %v, want %d %d %v %v", c.q, c.comment, s.Route, s.Answer, s.DeviationOperand, s.OwnQuery, c.route, c.answer, c.ranked, c.own)
		}
		var routeRules []RuleID
		for _, r := range s.Rules {
			if r != RuleParserErrorLabel && r != RuleDropErrorKeepsLine {
				routeRules = append(routeRules, r)
			}
		}
		if !reflect.DeepEqual(routeRules, c.rules) {
			t.Errorf("%s (%s): rules %v, want %v", c.q, c.comment, routeRules, c.rules)
		}
	}
}
