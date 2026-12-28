package querycorpus_test

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/capturemarkers"
)

// The VictoriaLogs oracle holds the plan's text of a query to the string translator's (typedQueryPair): the two must
// mean the same to VictoriaLogs' parser. A `| regexp` stage with a group that can be empty and a `| pattern` stage sent
// as the extract pipe carry capture markers the proxy reads and never answers (the translator writes none, and drops
// the empty labels: semantics/regexp-empty-group-label, semantics/pattern-empty-capture-label), so the oracle's pair
// of such a plan is written apart from the markers (markerPair, capturemarkers.Stages.Compared), as the corpus
// shadows compare it (sameModuloMarkers): the translator's text with the lowering's pipes for each such stage, the
// lowering's text without the markers of its lists. Over the oracle's parser grid the pair of every plan with such a
// stage then prints the same on both sides, as every other pair does; before, every one of them (6,168 grid rows)
// differed and failed the PR quality gate.
//
// conformance: semantics/regexp-empty-group-label, semantics/pattern-empty-capture-label
func TestTypedPairOfAMarkerPlanIsWrittenApartFromTheMarkers(t *testing.T) {
	grid := append(validQueries(extractGrid()),
		`{app="a"} | pattern "<a> <b>"`,
		`sum by (g) (count_over_time({app="a"} | regexp "(?P<g>zzz_never)?" [5m]))`,
		`{app="a"} | regexp "\"owner\":\"(?P<g>[^\"]*)\"" | g=""`,
	)
	seen := map[string]bool{}
	marked, plain := 0, 0
	for _, v := range []string{"v1.49.0", "v1.56.0"} {
		for _, q := range grid {
			if seen[v+q] {
				continue
			}
			seen[v+q] = true
			typed, built, ok := typedQueryPair(q, v)
			if !ok {
				continue
			}
			expr, err := logql.Parse(q)
			if err != nil {
				t.Fatal(err)
			}
			plan, err := queryplan.Build(expr, queryplan.Inputs{})
			if err != nil {
				t.Fatal(err)
			}
			queryplan.Resolve(plan)
			stages := capturemarkers.Of(plan)
			_, typedPrinted := ours(typed)
			_, builtPrinted := ours(built)
			if typedPrinted != builtPrinted {
				t.Errorf("%s %q (markers %v): the pair prints apart\n typed %s\n built %s", v, q, stages.Any(), typedPrinted, builtPrinted)
				continue
			}
			if stages.Any() {
				marked++
			} else {
				plain++
			}
		}
	}
	if marked < 1000 || plain < 100 {
		t.Fatalf("%d marker pairs and %d plain pairs: the grid is too small", marked, plain)
	}
	t.Logf("%d marker pairs and %d plain pairs print the same on both sides", marked, plain)
}
