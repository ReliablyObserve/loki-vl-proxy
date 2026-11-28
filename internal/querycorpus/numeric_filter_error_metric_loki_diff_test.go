package querycorpus_test

import (
	"os"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// numericFilterErrorMetricPath records the Loki engine's and VictoriaLogs' answers to numericFilterErrorQueries.
const numericFilterErrorMetricPath = "testdata/numeric-filter-error-metric-loki.jsonl.gz"

// numericFilterErrorQueries are metric queries with a numeric, duration or size label filter on a label whose value
// is not one: Loki fails them with 400 LabelFilterErr unless a later stage drops the error, whatever stage the label
// comes from (a stream label, a parser's label, behind a keep or a drop) and whatever wraps the range aggregation.
var numericFilterErrorQueries = []string{
	// A stream label, no parser.
	`count_over_time({app="x"} | app > 5 [5m])`,
	`count_over_time({app="x"} | app >= 5 [5m])`,
	`count_over_time({app="x"} | app == 5 [5m])`,
	`count_over_time({app="x"} | app != 5 [5m])`,
	`count_over_time({app="x"} | app > 5s [5m])`,
	`count_over_time({app="x"} | app > 1KB [5m])`,
	`rate({app="x"} | app > 5 [5m])`,
	`sum(count_over_time({app="x"} | app > 5 [5m]))`,
	`sum by (app) (count_over_time({app="x"} | app > 5 [5m]))`,
	`topk(1, count_over_time({app="x"} | app > 5 [5m]))`,
	`count_over_time({app="x"} | app > 5 | __error__="" [5m])`,
	`count_over_time({app="x"} | app > 5 | drop __error__, __error_details__ [5m])`,
	// Behind a keep or a drop (the keep matcher rows join once the keep matcher planning is on main).
	`count_over_time({app="x"} | keep app | app > 5 [5m])`,
	`count_over_time({app="x"} | drop level="error" | app > 5 [5m])`,
	// A parser's label.
	`count_over_time({app="x"} | json | msg > 5 [5m])`,
	`count_over_time({app="x"} | logfmt | msg > 5 [5m])`,
	`sum by (app) (count_over_time({app="x"} | logfmt | msg > 5 [5m]))`,
	`count_over_time({app="x"} | logfmt | keep msg, app | msg > 5 [5m])`,
}

// A metric query with a numeric label filter on a value that is not a number answers Loki's status and error:
// instant and range, on VictoriaLogs v1.49 and v1.54. The Loki engine's answers and VictoriaLogs' are recorded
// (LVP_RUN_ORACLES=1 records them).
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericFilterErrorMetricMatchLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	var queries []metricQuery
	for _, q := range numericFilterErrorQueries {
		expr, err := logql.Parse(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		p, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		queryplan.Resolve(p)
		mq := metricQuery{q: q, id: queryID("logql", q), plan: p, routes: map[string]map[string]*lower.QueryRoute{}}
		mq.reqs = metricRequests(q, firstRangeOf(p.Root))
		mq.fix = buildMetricFixture(p)
		queries = append(queries, mq)
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, numericFilterErrorMetricPath, queries)
	}
	answers := readMetricAnswersFrom(t, numericFilterErrorMetricPath)
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("%s: the recorded answers are stale: record them with LVP_RUN_ORACLES=1", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki := rec.Loki[mr.kind]
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if len(run.missing) > 0 {
					t.Fatalf("%s %s %s: no recorded VictoriaLogs answer for %s", prof.name, mr.kind, mq.q, run.missing[0])
				}
				t.Logf("LOKI %s %s %s: %d %.120s", prof.name, mr.kind, mq.q, loki.Status, loki.Error)
				for class, example := range compareMetric(loki, run).classes {
					t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, class, example)
				}
			}
		}
	}
}
