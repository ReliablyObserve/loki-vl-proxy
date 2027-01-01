//go:build !race

package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// Ported from scripts/ci/tests/test_collect_quality_metrics.py (CollectQualityMetricsTest):
// collect_quality_metrics.sh run for real with go and docker replaced by stubs that answer like the tools do
// (canned `go test -json` events, a canned coverage total, canned compatibility scores) and log every call. The same
// snapshot must come out whether the numbers are computed or read back. Each subtest has the name of the Python test
// it replaces, without "test_".

const qualityGoStub = `#!/bin/bash
echo "go $*" >> "$STUB_LOG"
case "$*" in
  "test ./... "*"-json")
    for a in "$@"; do case "$a" in -coverprofile=*) printf 'mode: set\n' > "${a#-coverprofile=}";; esac; done
    cat "$STUB_EVENTS"
    if [ "${STUB_GO_TEST_FAIL:-0}" = "1" ]; then
      echo "simulated go test failure" >&2
      exit 42
    fi
    ;;
  "tool cover -func="*)
    printf 'p/a/a.go:1:\tf\t100.0%%\ntotal:\t(statements)\t%s\n' "$STUB_COVERAGE"
    ;;
  "test -v -tags=e2e "*)
    cat "$STUB_SCORE"
    ;;
  "test ./internal/querycorpus -run ^TestBuildQueryCorpus$"*)
    echo "recordings: $(ls "$LVP_QUERY_CORPUS_DIR" | tr '\n' ' ')" >> "$STUB_LOG"
    ;;
  *)
    echo "unexpected go call: $*" >&2
    exit 97
    ;;
esac
`

const (
	qualityDockerStub = "#!/bin/bash\necho \"docker $*\" >> \"$STUB_LOG\"\nexit 0\n"
	qualityWaitStub   = "#!/bin/bash\nexit 0\n"
	qualityScoreLog   = "=== RUN   TestScore\nPASS labels: ok\nPASS labels: ok again\nFAIL series: broken\nScore: 3/4 (75.0%)\n"
	qualityProxyPkg   = "x/internal/proxy"
	qualityCorpusPkg  = "x/internal/querycorpus"
)

// goEvent is one `go test -json` line; an empty test is a package-level event.
func goEvent(action, pkg, test string) string {
	line := `{"Action": ` + pyjson.Quote(action) + `, "Package": ` + pyjson.Quote(pkg)
	if test != "" {
		line += `, "Test": ` + pyjson.Quote(test)
	}
	return line + "}\n"
}

// Two packages, five passing tests (one a subtest), a failing one, a skipped one and package-level events: the count
// is the number of pass events that carry a test name.
var qualityEvents = goEvent("run", "p/a", "TestOne") + goEvent("pass", "p/a", "TestOne") +
	goEvent("pass", "p/a", "TestTwo") + goEvent("pass", "p/a", "TestTwo/sub") + goEvent("pass", "p/b", "TestThree") +
	goEvent("pass", "p/b", "TestFour") + goEvent("fail", "p/b", "TestBroken") + goEvent("skip", "p/b", "TestSkipped") +
	goEvent("pass", "p/a", "") + goEvent("fail", "p/b", "")

// qualityHarness is a directory with the stubs on a PATH of their own and the checkout the script measures.
type qualityHarness struct{ dir, root, repo string }

func newQualityHarness(t *testing.T) qualityHarness {
	t.Helper()
	dir := t.TempDir()
	h := qualityHarness{dir: dir, root: filepath.Join(dir, "root"), repo: scriptRepo(t)}
	writeStub(t, filepath.Join(dir, "bin", "go"), qualityGoStub)
	writeStub(t, filepath.Join(dir, "bin", "docker"), qualityDockerStub)
	// The script runs from the checkout it measures: a root with the paths it touches.
	writeStub(t, filepath.Join(h.root, "scripts", "ci", "wait_e2e_stack.sh"), qualityWaitStub)
	if err := os.MkdirAll(filepath.Join(h.root, "test", "e2e-compat"), 0o750); err != nil {
		t.Fatal(err)
	}
	writeText(t, filepath.Join(dir, "events.jsonl"), qualityEvents)
	writeText(t, filepath.Join(dir, "score.txt"), qualityScoreLog)
	return h
}

// qualityRun is one run of the script: what it wrote, what it called and what it logged.
type qualityRun struct {
	raw             string
	result          map[string]any
	calls, testRuns []string
	stderr          string
}

func (r qualityRun) callsWith(part string) []string {
	var found []string
	for _, call := range r.calls {
		if strings.Contains(call, part) {
			found = append(found, call)
		}
	}
	return found
}

// run runs the script over the harness. The script's own QUALITY_* inputs and the corpus directory are only there
// when over sets them: a job that runs this package with its own settings must not steer the script.
func (h qualityHarness) run(t *testing.T, name string, over map[string]string) qualityRun {
	t.Helper()
	out, log := filepath.Join(h.dir, name+".json"), filepath.Join(h.dir, name+".calls")
	writeText(t, log, "")
	env := slices.DeleteFunc(os.Environ(), func(kv string) bool {
		return strings.HasPrefix(kv, "QUALITY_") || strings.HasPrefix(kv, "LVP_QUERY_CORPUS_")
	})
	env = append(env, envList(withVars(map[string]string{
		"PATH":              filepath.Join(h.dir, "bin") + string(os.PathListSeparator) + os.Getenv("PATH"),
		"STUB_LOG":          log,
		"STUB_EVENTS":       filepath.Join(h.dir, "events.jsonl"),
		"STUB_SCORE":        filepath.Join(h.dir, "score.txt"),
		"STUB_COVERAGE":     "83.4%",
		"QUALITY_SKIP_PERF": "1",
	}, over))...)
	done := runBash(t, h.root, env, filepath.Join(h.repo, "scripts", "ci", "collect_quality_metrics.sh"), out)
	wantCode(t, done, 0)
	r := qualityRun{raw: readText(t, out), calls: nonEmptyLines(t, log), stderr: done.stderr}
	if err := json.Unmarshal([]byte(r.raw), &r.result); err != nil {
		t.Fatalf("%s: %v\n%s", name, err, r.raw)
	}
	for _, call := range r.calls {
		if strings.HasPrefix(call, "go test ./...") {
			r.testRuns = append(r.testRuns, call)
		}
	}
	return r
}

// withSnapshot runs the script with a saved test count and coverage of that text.
func (h qualityHarness) withSnapshot(t *testing.T, name, snapshot string) qualityRun {
	t.Helper()
	path := filepath.Join(h.dir, name+".snapshot")
	writeText(t, path, snapshot)
	return h.run(t, name, map[string]string{"QUALITY_TESTS_SNAPSHOT": path})
}

// qualityShards leaves the three shards that hold every test of both split packages once and runs the script over
// them. drop leaves a shard out, exitCodes sets a shard's exit status and lost drops one assigned test's outcome.
func (h qualityHarness) qualityShards(t *testing.T, name, drop, lost string, exitCodes map[string]int) qualityRun {
	t.Helper()
	listed := []string{"internal/proxy:TestA", "internal/proxy:TestB", "internal/querycorpus:TestQ"}
	shard := func(shard, events string, assigned []string) {
		if shard == drop {
			return
		}
		dir := filepath.Join(h.dir, name, "pr-quality-tests-head-"+shard)
		writeText(t, filepath.Join(dir, "test-exit-code"), strconv.Itoa(exitCodes[shard])+"\n")
		writeText(t, filepath.Join(dir, "unit-results.json"), events)
		writeText(t, filepath.Join(dir, "coverage.out"), "mode: set\nf.go:1.1,2.2 1 1\n")
		if shard != "rest" {
			writeText(t, filepath.Join(dir, "assigned.txt"), strings.Join(assigned, "\n")+"\n")
			writeText(t, filepath.Join(dir, "all-tests.txt"), strings.Join(listed, "\n")+"\n")
		}
	}
	for id, tests := range map[string][]string{
		"1": {"internal/proxy:TestA", "internal/querycorpus:TestQ"},
		"2": {"internal/proxy:TestB"},
	} {
		events := ""
		for _, test := range tests {
			if test == lost {
				continue
			}
			pkg, fn, _ := strings.Cut(test, ":")
			events += goEvent("pass", map[string]string{"internal/proxy": qualityProxyPkg, "internal/querycorpus": qualityCorpusPkg}[pkg], fn)
		}
		if id == "1" {
			events += goEvent("pass", qualityProxyPkg, "TestA/sub")
		}
		shard(id, events, tests)
	}
	shard("rest", goEvent("pass", "x/cmd", "TestRest")+goEvent("fail", "x/cmd", ""), nil)
	return h.run(t, name, withVars(h.shardVars(name), map[string]string{"QUALITY_DIAGNOSTICS_DIR": filepath.Join(h.dir, name+"-diag")}))
}

func (h qualityHarness) shardVars(name string) map[string]string {
	return map[string]string{
		"QUALITY_TESTS_FROM":   filepath.Join(h.dir, name),
		"QUALITY_TESTS_PREFIX": "pr-quality-tests-head-",
		"QUALITY_TESTS_SHARDS": "rest 1 2",
	}
}

// orderedResult is the run's result with the keys of every object in the order the script wrote them.
func orderedResult(t *testing.T, r qualityRun) *pyjson.Object {
	t.Helper()
	decoded, err := pyjson.DecodeOrdered([]byte(r.raw))
	if err != nil {
		t.Fatal(err)
	}
	return decoded.(*pyjson.Object)
}

// sharedRun runs build once, for the first subtest that asks; every subtest gets the same run.
func sharedRun(build func(t *testing.T) qualityRun) func(t *testing.T) qualityRun {
	var once sync.Once
	var r qualityRun
	return func(t *testing.T) qualityRun {
		t.Helper()
		once.Do(func() { r = build(t) })
		if r.result == nil {
			t.Fatal("the shared run failed")
		}
		return r
	}
}

// field is the value at the keys of a decoded result; a missing key is nil.
func field(v any, keys ...string) any {
	for _, key := range keys {
		object, _ := v.(map[string]any)
		v = object[key]
	}
	return v
}

func wantField(t *testing.T, r qualityRun, want any, keys ...string) {
	t.Helper()
	if got := field(r.result, keys...); !reflect.DeepEqual(got, want) {
		t.Errorf("%s = %#v, want %#v", strings.Join(keys, "."), got, want)
	}
}

func wantNoCalls(t *testing.T, what string, calls []string) {
	t.Helper()
	if len(calls) != 0 {
		t.Errorf("%s: %q", what, calls)
	}
}

var emptyCollection = map[string]any{"count": 0.0, "coverage_pct": 0.0}

func TestCollectQualityMetricsScript(t *testing.T) {
	t.Parallel()
	shared := newQualityHarness(t)
	computed := sharedRun(func(t *testing.T) qualityRun { return shared.run(t, "computed", nil) })
	// Extra fields in the saved file (as the workflow saves the whole "tests" object) are dropped.
	readBack := sharedRun(func(t *testing.T) qualityRun {
		// The saved file keeps the order of the keys, as the workflow's jq does: the script writes them back so.
		numbers := orderedResult(t, computed(t)).Map["tests"].(*pyjson.Object)
		numbers.Keys = append(numbers.Keys, "saved_by")
		numbers.Map["saved_by"] = "an earlier run"
		return shared.withSnapshot(t, "read-back", string(pyjson.Line(numbers)))
	})
	subtest := func(name string, run func(t *testing.T)) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run(t)
		})
	}

	subtest("without_a_snapshot_the_tests_run_and_are_counted", func(t *testing.T) {
		r := computed(t)
		if len(r.testRuns) != 1 {
			t.Fatalf("test runs: %q", r.testRuns)
		}
		// A package timeout under the collection budget: Go's 10m default cut internal/proxy short.
		if !slices.Contains(strings.Fields(r.testRuns[0]), "-timeout=18m") {
			t.Errorf("no -timeout=18m in %q", r.testRuns[0])
		}
		wantField(t, r, 5.0, "tests", "count")
		wantField(t, r, 83.4, "tests", "coverage_pct")
		wantField(t, r, "pass", "tests", "outcomes", "p/a\tTestTwo/sub")
		wantField(t, r, "skip", "tests", "outcomes", "p/b\tTestSkipped")
		wantField(t, r, "fail", "tests", "outcomes", "p/b\tTestBroken")
		wantField(t, r, map[string]any{}, "tests", "package_coverage")
	})

	subtest("a_snapshot_replaces_the_test_run_and_nothing_else_changes", func(t *testing.T) {
		r := readBack(t)
		wantNoCalls(t, "test runs", r.testRuns)
		// byte for byte, not only equal as data
		if want := computed(t).raw; r.raw != want {
			t.Errorf("read back:\n%s\ncomputed:\n%s", r.raw, want)
		}
	})

	subtest("large_named_case_inventory_does_not_use_shell_argument_space", func(t *testing.T) {
		h := newQualityHarness(t)
		var events strings.Builder
		for i := range 12000 {
			events.WriteString(goEvent("pass", "p/a", "Test"+strings.Repeat("LongCase", 12)+strconv.Itoa(i)))
		}
		path := filepath.Join(h.dir, "large-events.jsonl")
		writeText(t, path, events.String())
		r := h.run(t, "large-cases", map[string]string{"STUB_EVENTS": path})
		wantField(t, r, 12000.0, "tests", "count")
		if outcomes, _ := field(r.result, "tests", "outcomes").(map[string]any); len(outcomes) != 12000 {
			t.Errorf("%d outcomes", len(outcomes))
		}
	})

	subtest("a_perf_only_run_measures_nothing_but_performance", func(t *testing.T) {
		r := newQualityHarness(t).run(t, "perf-only", map[string]string{
			"QUALITY_SKIP_PERF": "0", "QUALITY_SKIP_LOAD": "1", "QUALITY_PERF_ONLY": "1"})
		wantNoCalls(t, "test runs", r.testRuns)
		wantNoCalls(t, "compatibility runs", r.callsWith("go test -v -tags=e2e"))
		// No stack starts; the exit trap's `docker compose down` has nothing to stop.
		for _, call := range r.calls {
			if strings.HasPrefix(call, "docker") && strings.Contains(call+" ", " up ") {
				t.Errorf("a stack starts: %q", call)
			}
		}
		if len(r.callsWith("-bench")) == 0 {
			t.Errorf("no benchmark ran: %q", r.calls)
		}
		wantField(t, r, "full", "performance", "mode")
		wantField(t, r, emptyCollection, "tests")
	})

	subtest("the_compatibility_scores_are_still_measured_with_a_snapshot", func(t *testing.T) {
		r := readBack(t)
		if scored := r.callsWith("go test -v -tags=e2e"); len(scored) != 3 {
			t.Errorf("compatibility runs: %q", scored)
		}
		wantField(t, r, 3.0, "compatibility", "loki", "passed")
		wantField(t, r, 4.0, "compatibility", "loki", "total")
		wantField(t, r, map[string]any{"passed": 2.0, "total": 2.0, "pct": 100.0}, "compatibility", "loki", "components", "labels")
	})

	subtest("an_unusable_snapshot_is_ignored", func(t *testing.T) {
		// all-zero, empty, not JSON, coverage missing or not a number, and a missing file all fail the same jq
		// predicate; the two that matter in practice are run: what a collection that timed out leaves behind, and
		// a file that is not one.
		h := newQualityHarness(t)
		for name, snapshot := range map[string]string{"zeros": `{"count": 0, "coverage_pct": 0}`, "garbage": "oops"} {
			r := h.withSnapshot(t, name, snapshot)
			if len(r.testRuns) != 1 {
				t.Errorf("%s: test runs: %q", name, r.testRuns)
			}
			if want := computed(t).result; !reflect.DeepEqual(r.result, want) {
				t.Errorf("%s:\n%s\ncomputed:\n%s", name, r.raw, computed(t).raw)
			}
		}
	})

	subtest("failed_test_collection_preserves_events_and_reports_real_exit", func(t *testing.T) {
		h := newQualityHarness(t)
		diagnostics := filepath.Join(h.dir, "failed-test-diagnostics")
		r := h.run(t, "failed-tests", map[string]string{"STUB_GO_TEST_FAIL": "1", "QUALITY_DIAGNOSTICS_DIR": diagnostics})
		wantField(t, r, 0.0, "tests", "count")
		wantField(t, r, 0.0, "tests", "coverage_pct")
		wantField(t, r, "failed", "tests", "execution_state")
		wantField(t, r, 42.0, "tests", "test_exit_code")
		wantField(t, r, "fail", "tests", "outcomes", "p/b\tTestBroken")
		wantContains(t, r.stderr, "tests_and_coverage failed (exit=42)")
		if got := readText(t, filepath.Join(diagnostics, "go-test-events.json")); got != qualityEvents {
			t.Errorf("the saved events are:\n%s", got)
		}
		wantContains(t, readText(t, filepath.Join(diagnostics, "tests_and_coverage.stderr")), "simulated go test failure")
	})

	subtest("failed_collection_renders_unavailable_not_regressed_coverage", func(t *testing.T) {
		dir := t.TempDir()
		base, head, output := filepath.Join(dir, "render-base.json"), filepath.Join(dir, "render-head.json"),
			filepath.Join(dir, "render-failed-collection.md")
		writeText(t, base, computed(t).raw)
		failed := orderedResult(t, computed(t))
		failed.Map["tests"] = &pyjson.Object{Keys: []string{"count", "coverage_pct"}, Map: map[string]any{"count": 0, "coverage_pct": 0}}
		writeText(t, head, string(pyjson.Line(failed)))
		wantCode(t, runBash(t, shared.repo, os.Environ(), filepath.Join(shared.repo, "scripts", "ci", "render_pr_report.sh"),
			base, head, output), 0)
		wantContains(t, readText(t, output), "| Test count | 5 | unavailable | n/a |", "| Coverage | 83.4% | unavailable | n/a |",
			"Test count and coverage could not be collected")
	})

	// The tests run by parallel jobs (QUALITY_TESTS_FROM) and the compatibility scores measured by another job.

	subtest("tests_run_by_parallel_jobs_are_merged_and_counted_without_running_go_test", func(t *testing.T) {
		r := newQualityHarness(t).qualityShards(t, "shards-ok", "", "", nil)
		wantNoCalls(t, "test runs", r.testRuns)
		// TestA, TestA/sub, TestB, TestQ, TestRest
		wantField(t, r, 5.0, "tests", "count")
		wantField(t, r, 83.4, "tests", "coverage_pct")
		wantField(t, r, "complete", "tests", "execution_state")
		wantField(t, r, "pass", "tests", "outcomes", "x/internal/proxy\tTestA/sub")
		wantField(t, r, "pass", "tests", "outcomes", "x/cmd\tTestRest")
	})

	subtest("a_failing_test_in_one_shard_is_reported_as_a_failed_collection_with_its_exit_status", func(t *testing.T) {
		r := newQualityHarness(t).qualityShards(t, "shards-fail", "", "", map[string]int{"2": 1})
		wantField(t, r, 0.0, "tests", "count")
		wantField(t, r, 0.0, "tests", "coverage_pct")
		wantField(t, r, "failed", "tests", "execution_state")
		wantField(t, r, 1.0, "tests", "test_exit_code")
		if field(r.result, "tests", "outcomes", "x/internal/proxy\tTestA") == nil {
			t.Errorf("no outcome of TestA:\n%s", r.raw)
		}
		wantContains(t, r.stderr, "tests_and_coverage failed (exit=1)")
	})

	subtest("a_shard_that_left_no_result_or_dropped_a_test_is_a_collection_that_failed_not_a_partial_count", func(t *testing.T) {
		for name, missing := range map[string]struct{ drop, lost string }{
			"shards-missing":   {drop: "2"},
			"shards-lost-test": {lost: "internal/querycorpus:TestQ"},
		} {
			r := newQualityHarness(t).qualityShards(t, name, missing.drop, missing.lost, nil)
			wantField(t, r, emptyCollection, "tests")
			wantNoCalls(t, name+": test runs", r.testRuns)
		}
	})

	subtest("a_shard_run_with_the_corpus_collects_the_recordings_of_every_shard", func(t *testing.T) {
		h := newQualityHarness(t)
		const name = "shards-corpus"
		// The shards of a run without the corpus; add the recordings the corpus run would have left.
		h.qualityShards(t, name, "", "", nil)
		for _, shard := range []string{"1", "2"} {
			writeText(t, filepath.Join(h.dir, name, "pr-quality-tests-head-"+shard, "recordings", "100.jsonl"), "{}\n")
		}
		r := h.run(t, name+"-run", withVars(h.shardVars(name), map[string]string{
			"QUALITY_QUERY_CORPUS_OUT": filepath.Join(h.dir, "corpus.jsonl.gz")}))
		wantNoCalls(t, "test runs", r.testRuns)
		if !slices.Contains(r.calls, "recordings: 1-100.jsonl 2-100.jsonl ") {
			t.Errorf("the recordings were not collected: %q", r.calls)
		}
	})

	subtest("compatibility_scores_measured_by_another_job_are_read_back", func(t *testing.T) {
		h := newQualityHarness(t)
		score := `{"passed": 3, "total": 4, "pct": 75.0, "components": {}}`
		path := filepath.Join(h.dir, "scores.json")
		writeText(t, path, `{"loki": `+score+`, "drilldown": `+score+`, "vl": `+score+`}`)
		r := h.run(t, "compat-from", map[string]string{"QUALITY_COMPAT_FROM": path})
		want := map[string]any{"passed": 3.0, "total": 4.0, "pct": 75.0, "components": map[string]any{}}
		wantField(t, r, map[string]any{"loki": want, "drilldown": want, "vl": want}, "compatibility")
		wantNoCalls(t, "compatibility runs", append(r.callsWith("go test -v -tags=e2e"), r.callsWith(" up ")...))
		writeText(t, path, "oops")
		r = h.run(t, "compat-from-garbage", map[string]string{"QUALITY_COMPAT_FROM": path})
		wantField(t, r, map[string]any{"passed": 0.0, "total": 0.0, "pct": 0.0}, "compatibility", "loki")
	})

	subtest("compat_only_measures_the_scores_and_nothing_else", func(t *testing.T) {
		r := newQualityHarness(t).run(t, "compat-only", map[string]string{"QUALITY_COMPAT_ONLY": "1"})
		wantNoCalls(t, "test runs", r.testRuns)
		if keys := len(r.result); keys != 3 || r.result["loki"] == nil || r.result["drilldown"] == nil || r.result["vl"] == nil {
			t.Errorf("the result holds more or less than the three scores:\n%s", r.raw)
		}
		wantField(t, r, 3.0, "loki", "passed")
		wantField(t, r, 4.0, "loki", "total")
		if scored := r.callsWith("go test -v -tags=e2e"); len(scored) != 3 {
			t.Errorf("compatibility runs: %q", scored)
		}
	})
}
