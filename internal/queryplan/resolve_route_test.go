package queryplan

import (
	"net/http"
	"reflect"
	"testing"
)

// The route rules read the node kinds only: each row is a tree and the route, answer class, deviation operand,
// own-query bit and route rules Resolve records for it (decision metric-route-resolver, behaviour
// architecture-syntax-package-layering).
//
// conformance: semantics/label-replace-aggregation-over-transform, semantics/ranking-over-stddev-stdvar, semantics/operand-printed-sort-spelling-not-routed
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
		{`stddev(` + lr(leaf) + `)`, RouteText, AnswerData, false, true, nil, "stddev over a call: its own route"},
		{`topk(2, ` + lr(leaf) + `)`, RouteRank, AnswerData, false, false, nil, "a ranking"},
		// point 2: a ranking of a stddev, alone and under label_replace calls
		{`topk(2, stddev by (a) (` + leaf + `))`, RouteRank, AnswerData, true, false, []RuleID{RuleDeviationOperand}, "ranked deviation"},
		{`sort_desc(stdvar by (a) (` + leaf + `))`, RouteRank, AnswerData, true, false, []RuleID{RuleSortFromTree, RuleDeviationOperand}, "sorted deviation"},
		{lr(`topk(2, stddev by (a) (` + leaf + `))`), RouteRankUnderLabelReplace, AnswerData, true, false, []RuleID{RuleDeviationOperand}, "ranked deviation under a call"},
		{lr(`sum(topk(2, ` + leaf + `))`), RouteRankUnderLabelReplace, AnswerData, false, false, nil, "fold over a ranking under a call"},
		{lr(`stddev(topk(2, ` + leaf + `))`), RouteText, AnswerData, false, false, nil, "a stddev above the ranking: no ranking route"},
		{lr(`sum by (a) (` + leaf + `)`), RouteText, AnswerData, false, false, nil, "no ranking under the call"},
		{`stddev by (a) (` + leaf + `)`, RouteText, AnswerData, false, true, nil, "a stddev is its own query as an operand"},
		{`sum(stddev by (a) (` + leaf + `))`, RouteText, AnswerData, false, false, nil, "a fold over a stddev: not routed here"},
		{`stddev(stddev by (a) (` + leaf + `))`, RouteText, AnswerData, true, true, []RuleID{RuleDeviationOperand}, "a stddev of a stddev"},
		// point 5: sort and sort_desc from the tree, and a binary operation over them
		{`sort_desc(sum by (a) (` + leaf + `))`, RouteRank, AnswerData, false, false, []RuleID{RuleSortFromTree}, "a sort"},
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

// Loki's error for an answer class depends on the endpoint only for a log query: its 400 on the instant endpoint.
//
// conformance: semantics/label-replace-aggregation-over-transform
func TestAnswerError(t *testing.T) {
	if err := AnswerLogQuery.Error(true); err == nil || err.Status() != http.StatusBadRequest {
		t.Errorf("an instant log query: %v, want Loki's 400", err)
	}
	for _, c := range []struct {
		a       Answer
		instant bool
	}{{AnswerLogQuery, false}, {AnswerData, true}, {AnswerData, false}} {
		if err := c.a.Error(c.instant); err != nil {
			t.Errorf("answer %d instant=%v: %v, want data", c.a, c.instant, err)
		}
	}
}
