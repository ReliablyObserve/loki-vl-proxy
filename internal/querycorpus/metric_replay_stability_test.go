package querycorpus_test

import (
	"fmt"
	"hash/fnv"
	"os"
	"reflect"
	"runtime"
	"strconv"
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
// LVP_METRIC_REPLAY_SHARD=i/n audits only the rows of shard i of n (a hash of
// the row's query picks it, so a re-record of some rows moves no other row);
// the probe controls run in every shard.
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
	shard, err := parseMetricReplayShard(os.Getenv("LVP_METRIC_REPLAY_SHARD"))
	if err != nil {
		t.Fatal(err)
	}
	previous := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(previous)
	t.Cleanup(querycorpus.PauseRecording())
	scope := metricDiffQueries(t)
	answers := readMetricAnswers(t)
	if len(answers) != len(scope.queries) || len(answers) == 0 {
		t.Fatal("metric recording and corpus sizes differ")
	}
	selected := selectMetricReplayRows(t, answers, basePath, full, shard)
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
	t.Logf("%s: %d rows, %d requests checked, %d imperfect", shard, len(selected), checked, imperfect)
}

// metricReplayShard is one shard of the replay audit's rows: index i of n, 1-based. The zero value is the whole audit.
type metricReplayShard struct{ i, n int }

func (s metricReplayShard) String() string {
	if s.n == 0 {
		return "all shards"
	}
	return fmt.Sprintf("shard %d/%d", s.i, s.n)
}

// holds reports whether the row of query q belongs to the shard: a hash of q, not the row's position, so a corpus
// that gains or re-records rows moves no other row to another shard.
func (s metricReplayShard) holds(q string) bool {
	if s.n == 0 {
		return true
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(q))
	return int(h.Sum64()%uint64(s.n)) == s.i-1
}

// parseMetricReplayShard reads LVP_METRIC_REPLAY_SHARD: empty is the whole audit, otherwise "i/n" with 1 <= i <= n.
func parseMetricReplayShard(v string) (metricReplayShard, error) {
	if v == "" {
		return metricReplayShard{}, nil
	}
	is, ns, ok := strings.Cut(v, "/")
	i, errI := strconv.Atoi(is)
	n, errN := strconv.Atoi(ns)
	if !ok || errI != nil || errN != nil || n < 1 || i < 1 || i > n {
		return metricReplayShard{}, fmt.Errorf("LVP_METRIC_REPLAY_SHARD=%q: want i/n with 1 <= i <= n", v)
	}
	return metricReplayShard{i: i, n: n}, nil
}

func selectMetricReplayRows(t *testing.T, answers map[string]*metricRecord, basePath string, full bool, shard metricReplayShard) map[string]bool {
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
			if shard.holds(q) && (full || !reflect.DeepEqual(base[q], rec)) {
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

// TestMetricReplayShardsHoldEveryRowOnce holds the CI split of the replay audit: for every shard count, each recorded
// row is selected by exactly one shard, the probe controls by every shard, and a malformed shard setting is refused.
//
// conformance: architecture-syntax-package-layering
func TestMetricReplayShardsHoldEveryRowOnce(t *testing.T) {
	answers := readMetricAnswers(t)
	controls := make(map[string]bool, len(replayProbeControls))
	for _, q := range replayProbeControls {
		controls[q] = true
	}
	for _, n := range []int{1, 2, 3, 6, 7} {
		count := make(map[string]int, len(answers))
		for i := 1; i <= n; i++ {
			shard, err := parseMetricReplayShard(fmt.Sprintf("%d/%d", i, n))
			if err != nil {
				t.Fatal(err)
			}
			selected := selectMetricReplayRows(t, answers, "", true, shard)
			rows := 0
			for q := range selected {
				if !controls[q] {
					count[q]++
					rows++
				}
			}
			for q := range controls {
				if !selected[q] {
					t.Fatalf("%s leaves out the probe control %s", shard, q)
				}
			}
			if n == 6 && (rows < len(answers)/n*3/4 || rows > len(answers)/n*5/4) {
				t.Errorf("%s holds %d of %d rows: far from an even split", shard, rows, len(answers))
			}
		}
		for q := range answers {
			if !controls[q] && count[q] != 1 {
				t.Fatalf("%d shards select %s %d times, want once", n, q, count[q])
			}
		}
	}
	for _, bad := range []string{"0/6", "7/6", "1/0", "6", "a/6", "1/b", "-1/6"} {
		if _, err := parseMetricReplayShard(bad); err == nil {
			t.Errorf("LVP_METRIC_REPLAY_SHARD=%q accepted", bad)
		}
	}
}
