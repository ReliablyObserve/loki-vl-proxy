package querycorpus_test

import (
	"net/http"
	"os"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of a label filter on a label Loki derives at ingest (detected_level, or service_name, which
// the push derives from the stream) ahead of an unwrap whose conversion fails (semantics/unwrap-error-derived-label-filter-ahead,
// open). Loki keeps the lines the filter matches and fails on the first value that does not convert; the proxy answers
// 200 for these requests (the conversion check does not run, or runs over no line), on main as on this branch.
//
//   - Data: the metric differential's row q-9de25e32cebd (buildMetricFixture of namedSeriesEachQuery), whose
//     first windows hold lines that do not convert at detected_level error and info, all with service_name
//     payment-service.
//   - Queries: the filter after the parser, before it, as a regexp, on service_name, and without a filter after the
//     unwrap.
//   - Requests: the metric differential's four, with the lowering on; VictoriaLogs v1.56 and v1.49.
//
// The runs that differ from Loki are held in derivedAheadKnown: the test fails when one comes to match Loki (remove it
// then, and close the case when the list is empty), and every other run must equal Loki. The answers are recorded
// (derivedAheadAnswersPath; LVP_RUN_ORACLES=1 records them again).

const derivedAheadAnswersPath = "testdata/unwrap-derived-label-filter-ahead-loki-diff.jsonl.gz"

const derivedAheadCase = "semantics/unwrap-error-derived-label-filter-ahead"

var derivedAheadQueries = []string{
	`sum_over_time({service_name="payment-service"} | logfmt | detected_level="error" | unwrap msg | __error__!="" [5m])`,
	`sum_over_time({service_name="payment-service"} | logfmt | detected_level=~".+" | unwrap msg | __error__!="" [5m])`,
	`sum_over_time({service_name="payment-service"} | logfmt | service_name="payment-service" | unwrap msg | __error__!="" [5m])`,
	`sum_over_time({service_name="payment-service"} | detected_level="error" | logfmt | unwrap msg | __error__!="" [5m])`,
	`sum_over_time({service_name="payment-service"} | logfmt | detected_level="error" | unwrap msg [5m])`,
}

var derivedAheadAllKinds = []string{"instant", "step=range", "step<range", "step>range"}

// derivedAheadKnown are the runs (query -> request kinds) that answer 200 where Loki fails with its
// SampleExtractionErr, on both VictoriaLogs versions.
var derivedAheadKnown = map[string][]string{
	derivedAheadQueries[0]: derivedAheadAllKinds,
	derivedAheadQueries[1]: derivedAheadAllKinds,
	derivedAheadQueries[2]: derivedAheadAllKinds,
	derivedAheadQueries[3]: derivedAheadAllKinds,
	derivedAheadQueries[4]: {"instant"},
}

// TestUnwrapErrorDerivedLabelFilterAheadHeld replays the recorded answers through the handlers and holds the open
// difference as it is.
//
// conformance: semantics/unwrap-error-derived-label-filter-ahead
func TestUnwrapErrorDerivedLabelFilterAheadHeld(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every request on a fresh proxy; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	p, err := planOfText(namedSeriesEachQuery)
	if err != nil {
		t.Fatal(err)
	}
	fix := buildMetricFixture(p)
	rng := firstRangeOf(p.Root)
	var rows []metricQuery
	for _, q := range derivedAheadQueries {
		qp, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		rows = append(rows, metricQuery{q: q, id: queryID("logql", q), plan: qp, fix: fix, reqs: metricRequests(q, rng), httpReceipts: true})
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, derivedAheadAnswersPath, rows)
	}
	known := map[string]map[string]string{}
	for q, kinds := range derivedAheadKnown {
		known[q] = map[string]string{}
		for _, k := range kinds {
			known[q][k] = derivedAheadCase
		}
	}
	answers := readMetricAnswersFrom(t, derivedAheadAnswersPath)
	for q, kinds := range known {
		for k := range kinds {
			if a, ok := answers[q].Loki[k]; !ok || !pipelineError(a) {
				t.Errorf("%s %s: Loki's recorded answer is no pipeline error: the known run holds nothing", k, q)
			}
		}
	}
	errs, values := checkErrorDifferential(t, derivedAheadAnswersPath, rows, known)
	// A held run answers as main does: 200, with no series where a filter after the unwrap keeps only the rejected
	// samples. A run that answers otherwise (a 400 naming another series) is a change of this branch, not main's.
	for _, mq := range rows {
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				if known[mq.q][mr.kind] == "" {
					continue
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: answers[mq.q].VL[prof.version]})
				if run.status != http.StatusOK || strings.Contains(mq.q, "__error__") && !answersNoSeries(run) {
					t.Errorf("%s %s %s: answers %d %.300q, where main answers 200%s", prof.name, mr.kind, mq.q, run.status, run.body,
						map[bool]string{true: " with no series", false: ""}[strings.Contains(mq.q, "__error__")])
				}
			}
		}
	}
	t.Logf("%d error answers (to the byte) and %d answers with values compared; the other runs are held open (%s)", errs, values, derivedAheadCase)
}
