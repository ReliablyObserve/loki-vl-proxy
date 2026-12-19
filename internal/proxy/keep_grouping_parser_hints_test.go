package proxy

import "testing"

// A sum with no label over a rate or a count behind a keep reads no label of the range: Loki's parser hints skip
// the parser, so a line that is no JSON object fails nothing. keepSeriesGrouping groups the range by the kept labels
// for the proxy's series; the ordered JSON plan keeps the hints of the query the client sent (foldsKeepGrouping).
// A sum by a label, or a filter after the parser, still needs the parser.
//
// conformance: semantics/keep-grouping-sum-parser-hints
func TestKeepGroupingSumKeepsParserHints(t *testing.T) {
	for q, wantNoLabels := range map[string]bool{
		`sum(rate({app="api"} | json | keep foo, pod [1m]))`:            true,
		`sum(count_over_time({app="api"} | json | keep foo [5m]))`:      true,
		`sum by () (rate({app="api"} | json | keep foo, pod [1m]))`:     true,
		`sum by (foo) (rate({app="api"} | json | keep foo, pod [1m]))`:  false,
		`sum(rate({app="api"} | json | foo!="x" | keep foo, pod [1m]))`: false,
		`max(rate({app="api"} | json | keep foo, pod [1m]))`:            false,
	} {
		rewritten, changed := keepSeriesGrouping(q)
		if !changed {
			t.Fatalf("%s: keepSeriesGrouping left it as it is", q)
		}
		plan, _, ok := orderedJSONVectorPlan(rewritten)
		if !ok {
			t.Fatalf("%s: no ordered JSON plan for %s", q, rewritten)
		}
		if plan.noLabels != wantNoLabels || plan.failsOnUnparsedLine() == wantNoLabels {
			t.Errorf("%s: noLabels %v, fails on an unparsed line %v; want noLabels %v", q, plan.noLabels, plan.failsOnUnparsedLine(), wantNoLabels)
		}
		if plan.grouping == nil || len(plan.grouping.Labels) == 0 {
			t.Errorf("%s: the plan lost the kept labels' grouping", q)
		}
	}
}
