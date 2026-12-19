package querycorpus_test

import (
	"net/http"
	"slices"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The level presence probes can cover different subranges when the six
// chunks complete out of order. Every first attempt must have its answers.
// Keep the original Loki digits, including on the overlapping steps (#2163).
//
// conformance: semantics/avg-over-time-loki-mean, architecture-syntax-package-layering, parser-logfmt, loki_api_v1_query_range
func TestLogfmtOffsetMeanFirstAttemptMatchesLoki(t *testing.T) {
	checkUnwrapReplay(t, map[string][]string{
		`avg_over_time({app="uw"} | logfmt | unwrap amount [30s] offset 3m)`: nil,
		`avg_over_time({app="uw"} | logfmt | unwrap amount [45s] offset 2m)`: nil,
	})
}

// Some grids include a conversion failure while others skip the same line.
// Their entire HTTP 400 body must match the pinned answer, without trimming.
//
// conformance: semantics/unwrap-over-time-range-windows, semantics/unwrap-conversion-error, architecture-syntax-package-layering, parser-logfmt, parser-json, loki_api_v1_query_range
func TestUnwrapExtremaFirstAttemptMatchesLoki(t *testing.T) {
	checkUnwrapReplay(t, map[string][]string{
		`max_over_time({app="x"} | logfmt | unwrap v | __error__=~".*" | __error__=~".*" [30s])`: {"step<range", "step=range"},
		`min_over_time({app="uw"} | json | unwrap amount | __error__="" [30s] offset 3m)`:        nil,
		`min_over_time({app="uw"} | json | unwrap amount | __error__="" [30s])`:                  nil,
		`min_over_time({app="uw"} | json | unwrap amount | __error__="" [45s] offset 3m)`:        nil,
		`min_over_time({app="uw"} | json | unwrap amount | __error__="" [45s])`:                  nil,
		`min_over_time({app="uw"} | logfmt | unwrap amount [30s] offset 3m)`:                     nil,
		`min_over_time({app="uw"} | logfmt | unwrap amount [30s])`:                               {"step<range", "step=range"},
		`min_over_time({app="uw"} | logfmt | unwrap amount [45s] offset 2m)`:                     nil,
		`min_over_time({app="uw"} | logfmt | unwrap amount [45s])`:                               {"instant", "step<range", "step=range", "step>range"},
		`min_over_time({app=~"bare-.*"} | logfmt | unwrap n [30s])`:                              {"step<range", "step=range"},
	})
}

// Each query lists the request grids where Loki rejects a conversion.
func checkUnwrapReplay(t *testing.T, want map[string][]string) {
	t.Helper()
	t.Cleanup(querycorpus.PauseRecording())
	answers := readMetricAnswers(t)
	for _, mq := range metricDiffQueries(t).queries {
		invalid, found := want[mq.q]
		if !found {
			continue
		}
		delete(want, mq.q)
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() || len(mq.reqs) != len(metricKinds()) {
			t.Fatalf("missing or stale inputs for %s", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki := rec.Loki[mr.kind]
				status := http.StatusOK
				if slices.Contains(invalid, mr.kind) {
					status = http.StatusBadRequest
				}
				if loki.Status != status {
					t.Fatalf("%s %s has Loki status %d, want %d", mq.q, mr.kind, loki.Status, status)
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) != 0 {
					t.Errorf("%s %s %s missing %s", prof.version, mr.kind, mq.q, missing[0])
					continue
				}
				if status == http.StatusBadRequest && run.body != loki.Error {
					t.Errorf("%s %s %s error %q, want %q", prof.version, mr.kind, mq.q, run.body, loki.Error)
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
