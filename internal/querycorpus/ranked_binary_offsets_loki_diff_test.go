package querycorpus_test

import (
	"os"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// rankedBinaryOffsetQueries are the plan corpus rows whose range vectors carry an offset on some sides only, or
// different offsets, under a query the proxy evaluates side by side: a sort over a ratio with one offset (the request
// of semantics/sort-offset-ratio-evaluation-failure), two binary operations with different offsets, and the three requests
// of issue #2177 (quality/offset-pair-side-cache). The plan delegates them all (Rank operand BinOp, BinOp route mixed
// offsets): the handlers answer them.
var rankedBinaryOffsetQueries = []string{
	`sort (rate({namespace="prod"}[5m]) / rate({namespace="prod"}[5m] offset 1h))`,
	`rate({app="a"}[5m] offset 1h) + rate({app="b"}[5m] offset 2h)`,
	`count_over_time({app="a"}[5m] offset 1h) + count_over_time({app="b"}[5m] offset 2h)`,
	`sort (sum by (service_name) (rate({namespace="prod"}[5m])) / sum by (service_name) (rate({namespace="prod"}[5m] offset 5m)))`,
	`sort_desc (sum by (service_name) (count_over_time({namespace="prod"}[5m])) - sum by (service_name) (count_over_time({namespace="prod"}[5m] offset 5m)))`,
	`sum by (service_name) (count_over_time({namespace="prod"}[5m] offset 5m)) / sum by (service_name) (count_over_time({namespace="prod"}[5m] offset 10m))`,
}

// TestRankedBinaryOffsetsMatchLoki holds the rows of rankedBinaryOffsetQueries to the recorded answers of Loki's engine
// (the metric differential's recording: plan-loki-vl-metric-diff.jsonl.gz), through the proxy's handlers on every
// request form and every VictoriaLogs profile. Each side is read at its own offset, as Loki reads it: the proxy refused
// these with its 500 (mixed-offsets, distinct-offsets) before. The other shapes that
// take the same route (topk, bottomk, sort_desc, stddev, stdvar and the aggregations over a binary operation) are held
// to it by TestEvaluatesSidesApart; they join no corpus row here, which would grow the plan's delegated counts.
//
// conformance: semantics/sort-offset-ratio-evaluation-failure, semantics/offset-different-per-range-vector, quality/offset-pair-side-cache
func TestRankedBinaryOffsetsMatchLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every row on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	want := map[string]bool{}
	for _, q := range rankedBinaryOffsetQueries {
		want[q] = true
	}
	answers := readMetricAnswers(t)
	for _, mq := range metricDiffQueries(t).queries {
		if !want[mq.q] {
			continue
		}
		delete(want, mq.q)
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1 (TestPlanMatchesLokiOnMetricQueries)", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki := rec.Loki[mr.kind]
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again", prof.name, mr.kind, mq.q, missing[0])
				}
				if loki.Status != 200 {
					t.Errorf("%s %s %s: Loki answers %d (%s): the row no longer holds an answer", prof.name, mr.kind, mq.q, loki.Status, loki.Error)
				}
				d := compareMetric(loki, run)
				if len(d.classes) == 0 {
					continue
				}
				for c, ex := range d.classes {
					t.Errorf("%s %s %s: %s (%s)", prof.name, mr.kind, mq.q, c, ex)
				}
			}
		}
	}
	for q := range want {
		t.Errorf("%s is not a metric row of the plan corpus", q)
	}
}
