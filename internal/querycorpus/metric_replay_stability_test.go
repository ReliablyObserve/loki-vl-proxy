package querycorpus_test

import (
	"os"
	"reflect"
	"runtime"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The two requests whose slow probes originally went unrecorded in #2163.
// Always exercise them under -race, even when no recording changed.
var replayProbeControls = []string{
	`sum by (detected_level) (count_over_time({app="logfmt-filter-guards"} | logfmt | caller="a.go:1" [1m]))`,
	`sum by (detected_level) (count_over_time({app="payment-service",env="production"} | logfmt | method="card" [5m]))`,
}

// TestMetricReplayStability measures the first attempt for each selected request.
// The ordinary differential retries a missing probe, hiding how often it occurs.
// CI also checks every new or changed recording against the base file. Set
// LVP_METRIC_REPLAY_STRESS=1 to audit every query, including unchanged rows.
//
// conformance: architecture-syntax-package-layering
func TestMetricReplayStability(t *testing.T) {
	basePath := os.Getenv("LVP_METRIC_REPLAY_BASE")
	full := os.Getenv("LVP_METRIC_REPLAY_STRESS") == "1"
	if !raceDetectorEnabled {
		if basePath != "" || full {
			t.Fatal("the replay audit requires -race")
		}
		t.Skip("probe timing check runs under -race")
	}
	if os.Getenv("LVP_METRIC_DIFF_LIMIT") != "" {
		t.Fatal("the replay audit requires the complete corpus")
	}
	previous := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(previous)
	t.Cleanup(querycorpus.PauseRecording())
	scope := metricDiffQueries(t)
	answers := readMetricAnswers(t)
	if len(answers) != len(scope.queries) || len(answers) == 0 {
		t.Fatal("metric recording and corpus sizes differ")
	}
	selected := selectMetricReplayRows(t, answers, basePath, full)
	checked, imperfect := 0, 0
	for i, mq := range scope.queries {
		if !selected[mq.q] {
			continue
		}
		if full && i%25 == 0 {
			t.Logf("%d/%d rows, %d requests checked, %d imperfect", i, len(scope.queries), checked, imperfect)
		}
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("missing or stale inputs for %s", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki, ok := rec.Loki[mr.kind]
				if !ok {
					t.Fatalf("missing Loki answer for %s of %s", mr.kind, mq.q)
				}
				if loki.Status == 400 && strings.HasPrefix(loki.Error, "parse error") {
					continue
				}
				checked++
				if !checkMetricReplay(t, prof, mr, rec) {
					imperfect++
				}
			}
		}
	}
	t.Logf("%d rows, %d requests checked, %d imperfect", len(selected), checked, imperfect)
}

func selectMetricReplayRows(t *testing.T, answers map[string]*metricRecord, basePath string, full bool) map[string]bool {
	t.Helper()
	var base map[string]*metricRecord
	if basePath != "" {
		base = readMetricAnswersFrom(t, basePath)
	}
	selected := make(map[string]bool)
	for _, q := range replayProbeControls {
		if answers[q] == nil {
			t.Fatalf("missing probe control %s", q)
		}
		selected[q] = true
	}
	if full || basePath != "" {
		for q, rec := range answers {
			if full || !reflect.DeepEqual(base[q], rec) {
				selected[q] = true
			}
		}
	}
	return selected
}

// checkMetricReplay counts missing answer-bearing requests, ignoring only the
// background label refresh already excluded by the ordinary differential.
func checkMetricReplay(t *testing.T, prof diffProfile, mr metricRequest, rec *metricRecord) bool {
	t.Helper()
	const attempts, minimum = 40, 38
	clean := 0
	var first string
	for range attempts {
		run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
		if missing := answerRequests(run.missing); len(missing) == 0 {
			clean++
		} else if first == "" {
			first = missing[0]
		}
	}
	if clean != attempts {
		t.Logf("%d/%d clean on %s %s of %s, missing %s", clean, attempts, prof.version, mr.kind, rec.Q, first)
		if clean < minimum {
			t.Fail()
		}
	}
	return clean == attempts
}
