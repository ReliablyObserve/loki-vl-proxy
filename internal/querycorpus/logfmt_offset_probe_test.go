package querycorpus_test

import (
	"net/http"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The level presence probes can cover different subranges when the six
// chunks complete out of order. Every first attempt must have its answers.
// Keep the original Loki digits, including on the overlapping steps (#2163).
//
// conformance: semantics/avg-over-time-loki-mean, architecture-syntax-package-layering, parser-logfmt, loki_api_v1_query_range
func TestLogfmtOffsetMeanFirstAttemptMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	want := map[string]bool{
		`avg_over_time({app="uw"} | logfmt | unwrap amount [30s] offset 3m)`: true,
		`avg_over_time({app="uw"} | logfmt | unwrap amount [45s] offset 2m)`: true,
	}
	answers := readMetricAnswers(t)
	for _, mq := range metricDiffQueries(t).queries {
		if !want[mq.q] {
			continue
		}
		delete(want, mq.q)
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("missing or stale inputs for %s", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki := rec.Loki[mr.kind]
				if loki.Status != http.StatusOK {
					t.Fatalf("%s %s lacks a successful Loki reference", mq.q, mr.kind)
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) != 0 {
					t.Errorf("%s %s %s missing %s", prof.version, mr.kind, mq.q, missing[0])
					continue
				}
				if d := compareMetric(loki, run); len(d.classes) != 0 || d.float {
					t.Errorf("%s %s %s differs from Loki: %v", prof.version, mr.kind, mq.q, d)
				}
			}
		}
	}
	for q := range want {
		t.Errorf("missing metric query %s", q)
	}
}
