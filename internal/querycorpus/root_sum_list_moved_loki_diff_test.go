package querycorpus_test

import (
	"os"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of a sum over time of an extraction list at the root of a parser, answered again for a window
// moved on from one the proxy answered before (a dashboard's refresh, read with the settled steps the first left),
// with the query plan's lowering on and off. Real Loki and real VictoriaLogs over the data of the bare root bucket
// merge differential (bareRootFixture), through the proxy's real handlers; the answers are recorded
// (LVP_RUN_ORACLES=1 records them again). Every run is Loki's answer: the data of a 200, and the status and every byte
// of the body of an error (a value that cannot be converted, a series limit). Late lines inside a block the steps
// hold are not covered: a block older than -query-range-freshness is final, as for every settled-steps route.

const rootSumListMovedAnswersPath = "testdata/root-sum-list-moved-loki-diff.jsonl.gz"

var rootSumListMovedQueries = []string{
	`sum_over_time({job="br"} | json duration_ms,route,status | unwrap duration_ms [5m])`,
	`sum_over_time({job="bl"} | logfmt duration_ms,route,status | unwrap duration_ms [5m])`,
	`sum_over_time({job="br"} | json duration_ms,route | unwrap duration_ms [5m])`,
	`sum_over_time({job="be"} | json duration_ms,route | unwrap duration_ms [5m])`,
	`sum_over_time({job="bp"} | json duration_ms,req | unwrap duration_ms [5m])`,
}

func rootSumListMovedRows(t *testing.T) []metricQuery {
	t.Helper()
	fix := bareRootFixture()
	var out []metricQuery
	for _, q := range rootSumListMovedQueries {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, firstRangeOf(p.Root))
		base := reqs[:len(reqs):len(reqs)]
		for _, r := range base {
			r.kind += " lowering off"
			r.loweringOff = true
			reqs = append(reqs, r)
		}
		for _, r := range base {
			if r.instant {
				continue
			}
			r.kind += " moved"
			r.prior = movedFrom(t, r.form, 5)
			reqs = append(reqs, r)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true, maxSeries: 500})
	}
	return out
}

// TestRootSumListMovedMatchesLoki replays the recorded answers through the handlers.
//
// conformance: semantics/unwrap-bare-root-sum-series
func TestRootSumListMovedMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := rootSumListMovedRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, rootSumListMovedAnswersPath, queries)
	}
	errors, values := checkErrorDifferential(t, rootSumListMovedAnswersPath, queries, nil)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if values == 0 || errors == 0 {
		t.Fatal("the differential must compare both answers with values and errors")
	}
	answers := readMetricAnswersFrom(t, rootSumListMovedAnswersPath)
	for _, mq := range queries {
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again", prof.name, mr.kind, mq.q, missing[0])
				}
				loki := answers[mq.q].Loki[mr.kind]
				if loki.Status != 200 || run.status != 200 {
					continue
				}
				if exact, same, diff := compareResultOrder(loki.Body, []byte(run.body), false); !exact && !same {
					t.Errorf("%s %s %s: %s", prof.name, mr.kind, mq.q, diff)
				}
			}
		}
	}
}
