package querycorpus_test

import (
	"os"
	"runtime"
	"testing"
)

// The metric differential's runs are marked deterministic (proxy.WithDeterministicProbes in runMetricHandler): where
// the handler races its probes (the parse-risk checks beside a stats attempt, the first risky verdict cancelling the
// others), every probe and the stats it discards still reach VictoriaLogs, so a run sends the same requests whichever
// probe answers first. Unmarked, a run on one thread sent the presence probe and the level chain it narrows before
// the risky verdict, where runs on many threads were cancelled first: the record held one set, a replay on one thread
// asked for 84 requests it lacks, and the live check failed now and then on another host. This replays every
// recorded row on one thread, once per request, and holds it to the requests the record holds.
//
// conformance: quality/metric-recording-scheduler-independent
func TestMetricReplayOnOneThreadSendsTheRecordedRequests(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("replays every routed metric row on a fresh proxy; run without -short")
	}
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	answers := readMetricAnswers(t)
	runs := 0
	for _, mq := range metricDiffQueries(t).queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("%s: no record of its inputs; record it with LVP_RUN_ORACLES=1", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Errorf("%s %s %s: on one thread the handler sends %s, which the record lacks", prof.name, mr.kind, mq.q, missing[0])
				}
				runs++
			}
		}
	}
	if runs == 0 {
		t.Fatal("no metric row replayed")
	}
	t.Logf("%d runs on one thread sent only recorded requests", runs)
}
