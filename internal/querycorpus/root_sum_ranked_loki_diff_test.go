package querycorpus_test

import (
	"fmt"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"os"
	"testing"
)

// The Loki differential of a ranking or a label_replace over a sum over time at the root of a parser
// (semantics/unwrap-bare-root-sum-series): the operand is evaluated as a query of its own, so it names Loki's series
// (one per stream and set of parsed labels, less the unwrapped one) and the ranking keeps Loki's. The data, the
// requests and the replay are those of the bare root bucket merge differential (bare_root_bucket_merge_loki_diff_test.go):
// real Loki (the engine oracle) and real VictoriaLogs (v1.49.0 and v1.54.0) over the same lines, through the proxy's
// real handlers. The answers are recorded (LVP_RUN_ORACLES=1 records them again).

const rootSumRankedAnswersPath = "testdata/root-sum-ranked-loki-diff.jsonl.gz"

var rootSumRankedShapes = []string{
	`topk(3, %s)`,
	`bottomk(2, %s)`,
	`sort_desc(%s)`,
	`sort(%s)`,
	`label_replace(%s, "route_copy", "$1", "route", "(.*)")`,
	`topk(2, label_replace(%s, "route_copy", "$1", "route", "(.*)"))`,
}

var rootSumRankedOperands = []string{
	`sum_over_time({job="br"} | json | unwrap duration_ms [5m])`,
	`sum_over_time({job="bl"} | logfmt | unwrap duration_ms [5m])`,
	`sum_over_time({job="bp"} | json | unwrap duration_ms [5m])`,
	`sum_over_time({job="br"} | json | status="500" | unwrap duration_ms [5m])`,
}

func rootSumRankedQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := bareRootFixture()
	var out []metricQuery
	for _, shape := range rootSumRankedShapes {
		for _, operand := range rootSumRankedOperands {
			q := fmt.Sprintf(shape, operand)
			p, err := planOfText(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
		}
	}
	return out
}

// TestRootSumRankedMatchesLoki replays the recorded answers through the handlers and holds every run to Loki's answer:
// the same series (their labels), the same points.
//
// conformance: semantics/unwrap-bare-root-sum-series
func TestRootSumRankedMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := rootSumRankedQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, rootSumRankedAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, rootSumRankedAnswersPath)
	nonEmpty := 0
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki, ok := rec.Loki[mr.kind]
				if !ok {
					t.Fatalf("no Loki answer for %s %s: record them again", mr.kind, mq.q)
				}
				if res, err := decodeMetricBody(loki.Body); loki.Status == 200 && err == nil && len(res.series) > 0 {
					nonEmpty++
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				d := compareMetric(loki, run)
				for c, ex := range d.classes {
					t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
				}
			}
		}
	}
	if nonEmpty < len(queries)*len(metricKinds())*len(diffProfiles())/2 {
		t.Errorf("only %d of the runs have a non-empty Loki answer", nonEmpty)
	}
}
