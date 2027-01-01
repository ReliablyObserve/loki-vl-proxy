package main

import (
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var (
	jobsKeyLine = regexp.MustCompile(`^jobs:\s*$`)
	jobKeyLine  = regexp.MustCompile(`^  ([A-Za-z0-9_-]+):\s*(?:#.*)?$`)
)

// jobBodies is the text of every job of a workflow as written, comments included: the lines under the job's two-space
// key in the jobs: block.
func jobBodies(text string) map[string]string {
	lines := map[string][]string{}
	inJobs, job := false, ""
	for _, line := range strings.Split(strings.TrimSuffix(text, "\n"), "\n") {
		if !inJobs {
			inJobs = jobsKeyLine.MatchString(line)
			continue
		}
		if line != "" && !strings.HasPrefix(line, " ") && !strings.HasPrefix(line, "#") {
			break // the next top-level key
		}
		if key := jobKeyLine.FindStringSubmatch(line); key != nil {
			job = key[1]
			continue
		}
		if job != "" {
			lines[job] = append(lines[job], line)
		}
	}
	bodies := map[string]string{}
	for name, body := range lines {
		bodies[name] = strings.Join(body, "\n")
	}
	return bodies
}

// needsOf is a job's needs as a list, whichever way it is written.
func needsOf(needs any) []string {
	switch v := needs.(type) {
	case []any:
		out := make([]string, len(v))
		for i, n := range v {
			out[i] = fmt.Sprint(n)
		}
		return out
	case nil:
		return nil
	default:
		return []string{fmt.Sprint(v)}
	}
}

// wantBefore holds when both are in text and the first of first comes before the first of then.
func wantBefore(t *testing.T, text, first, then string) {
	t.Helper()
	a, b := strings.Index(text, first), strings.Index(text, then)
	if a < 0 || b < 0 || a >= b {
		t.Errorf("%q (at %d) does not come before %q (at %d)", first, a, then, b)
	}
}

func wantHolds(t *testing.T, where, text string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if !strings.Contains(text, part) {
			t.Errorf("%s does not hold %q", where, part)
		}
	}
}

func wantLacks(t *testing.T, where, text string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if strings.Contains(text, part) {
			t.Errorf("%s holds %q", where, part)
		}
	}
}

// Ported from scripts/ci/tests/test_collect_quality_metrics.py (WorkflowWiringTest): how pr-quality-report.yaml
// wires the jobs that measure the snapshots. Each subtest has the name of the Python test it replaces, without "test_".
func TestPRQualityReportWiring(t *testing.T) {
	t.Parallel()
	jobs, raw := loadJobs(t, "pr-quality-report.yaml")
	text := string(raw)
	bodies := jobBodies(text)
	body := func(t *testing.T, job string) string {
		t.Helper()
		b, ok := bodies[job]
		if !ok {
			t.Fatalf("no job %q", job)
		}
		return b
	}
	// holds: every part is in the body of the job.
	holds := func(t *testing.T, job string, parts ...string) {
		t.Helper()
		wantHolds(t, "the "+job+" job", body(t, job), parts...)
	}
	lacks := func(t *testing.T, job string, parts ...string) {
		t.Helper()
		wantLacks(t, "the "+job+" job", body(t, job), parts...)
	}
	needs := func(t *testing.T, job string, want ...string) {
		t.Helper()
		if got := needsOf(jobs[job].Needs); !slices.Equal(got, want) {
			t.Errorf("%s needs %q, want %q", job, got, want)
		}
	}
	written := func(t *testing.T, part string, times int) {
		t.Helper()
		if got := strings.Count(text, part); got != times {
			t.Errorf("%q is written %d times, want %d", part, got, times)
		}
	}
	for name, check := range map[string]func(t *testing.T){
		"the_snapshots_and_the_performance_run_in_parallel_and_meet_in_report": func(t *testing.T) {
			for _, job := range []string{"snapshot-tests", "snapshot-compat", "perf"} {
				needs(t, job, "scope", "plan")
			}
			// the snapshots wait for the jobs that measure their parts; the report waits for every one of them
			for _, job := range []string{"head", "base"} {
				needs(t, job, "scope", "plan", "snapshot-tests", "snapshot-compat")
			}
			needs(t, "report", "scope", "plan", "snapshot-tests", "snapshot-compat", "head", "base", "perf")
			wantHolds(t, "the perf condition", jobs["perf"].If, "needs.plan.outputs.run_perf == 'true'")
		},
		"report_fails_with_a_measuring_job_whose_snapshot_could_still_be_uploaded": func(t *testing.T) {
			holds(t, "report", "TESTS_RESULT: ${{ needs.snapshot-tests.result }}", "COMPAT_RESULT: ${{ needs.snapshot-compat.result }}",
				`"snapshot-tests=$TESTS_RESULT" "snapshot-compat=$COMPAT_RESULT"`)
		},
		"the_tests_run_in_shards_through_the_runner_of_the_ci_shards_with_the_flags_of_the_single_run": func(t *testing.T) {
			holds(t, "snapshot-tests", "matrix: ${{ fromJSON(needs.plan.outputs.tests_matrix) }}", "scripts/ci/go_test_unit.sh",
				// the flags of `go test ./... -count=1 -timeout=18m` with the coverage, and the race detector off
				`UNIT_RACE: "0"`, `UNIT_COUNT1: "1"`, "UNIT_TIMEOUT: 18m", "UNIT_SHARDS: ${{ needs.plan.outputs.test_shard_count }}",
				// the corpus build tag, and the recordings, only on the PR's tree and when the plan wants the corpus
				"UNIT_TAGS: ${{ matrix.tree == 'head' && needs.plan.outputs.query_corpus == 'true' && 'corpuscapture' || '' }}",
				// the base commit's tests run in its own checkout, with these scripts
				"UNIT_ROOT=/tmp/loki-vl-proxy-base",
				// a failing test is recorded for the report, not a failed job; a missing artifact is
				`echo "$status" > shard-out/test-exit-code`, "if-no-files-found: error")
			lacks(t, "snapshot-tests", "docker")
		},
		"verbose_snapshot_failures_reach_the_report_with_their_exit_code": func(t *testing.T) {
			holds(t, "snapshot-tests", "go run ./test/failingoutput events-full.json", `echo "status=${status}" >> "$GITHUB_OUTPUT"`,
				"if: steps.tests.outputs.status != '0'", "path: events-full.json")
			lacks(t, "snapshot-tests", "head -400")
		},
		"the_compatibility_scores_are_measured_in_jobs_of_their_own_and_only_they_need_the_stack": func(t *testing.T) {
			holds(t, "snapshot-compat", `QUALITY_COMPAT_ONLY: "1"`, "docker/build-push-action", "matrix.tree == 'base'")
			for _, job := range []string{"head", "base"} {
				lacks(t, job, "docker/")
				holds(t, job, "QUALITY_COMPAT_FROM: /tmp/"+job+"-compat/pr-"+job+"-compat.json")
			}
		},
		"only_the_base_collection_reads_the_snapshot": func(t *testing.T) {
			written(t, "QUALITY_TESTS_SNAPSHOT", 1)
			holds(t, "base", "QUALITY_TESTS_SNAPSHOT=/tmp/pr-base-tests.json")
			holds(t, "head", `collect_quality_metrics.sh" /tmp/pr-head-quality.json`)
		},
		"the_cache_key_names_the_base_commit_and_the_script": func(t *testing.T) {
			wantHolds(t, "the workflow", text, "github.event.pull_request.base.sha }}\n")
			holds(t, "base", "hashFiles('scripts/ci/collect_quality_metrics.sh', 'scripts/ci/pr_evidence.py')")
		},
		"a_zero_collection_is_not_saved": func(t *testing.T) {
			holds(t, "base", "jq -e '.tests.count > 0' /tmp/pr-base-quality.json")
		},
		"failure_diagnostics_are_uploaded": func(t *testing.T) {
			holds(t, "head", "QUALITY_DIAGNOSTICS_DIR: /tmp/pr-quality-diagnostics/head", "name: pr-quality-diagnostics-head")
			holds(t, "base", "QUALITY_DIAGNOSTICS_DIR=/tmp/pr-quality-diagnostics/base", "name: pr-quality-diagnostics-base")
		},
		"the_snapshots_skip_the_performance_that_one_runner_measures_for_both_trees": func(t *testing.T) {
			holds(t, "head", `QUALITY_SKIP_PERF: "1"`)
			holds(t, "base", "QUALITY_SKIP_PERF=1")
			written(t, `QUALITY_SKIP_LOAD: "1"`, 1)
			holds(t, "perf", `QUALITY_SKIP_LOAD: "1"`, `QUALITY_PERF_ONLY: "1"`, `--base-dir /tmp/loki-vl-proxy-base --head-dir "$WORKSPACE"`)
			perf := body(t, "perf")
			wantBefore(t, perf, "/tmp/pr-head-perf.json", "scripts/ci/load_abab.py")
			wantBefore(t, perf, "/tmp/pr-base-perf.json", "scripts/ci/load_abab.py")
			for _, job := range []string{"head", "base", "report"} {
				lacks(t, job, "load_abab.py")
			}
		},
		"report_takes_the_performance_from_the_perf_job": func(t *testing.T) {
			holds(t, "report", "name: pr-quality-perf", "if: needs.perf.result == 'success'")
			report := body(t, "report")
			wantBefore(t, report, ".performance = $perf[0].performance", "pr_evidence.py --provenance")
			wantBefore(t, report, "render_pr_report.sh", "check_quality_gate.py")
		},
		"the_report_artifact_keeps_its_name_and_files": func(t *testing.T) {
			// pr_evidence.py reads these three files from the pr-quality-report artifact.
			holds(t, "report", "name: pr-quality-report\n", "/tmp/pr-base-quality.json", "/tmp/pr-head-quality.json", "/tmp/quality-meta.json")
		},
		"the_plan_is_compared_with_lokis_tree_and_report_requires_every_snapshot_job": func(t *testing.T) {
			holds(t, "head", "go test ./internal/queryplan -run '^TestPlanMatchesLokiOracle$'", `LVP_RUN_ORACLES: "1"`)
			wantBefore(t, body(t, "head"), "TestPlanMatchesLokiOracle", "name: pr-quality-diagnostics-head")
			holds(t, "report", "HEAD_RESULT: ${{ needs.head.result }}", "BASE_RESULT: ${{ needs.base.result }}", "success|skipped")
			wantBefore(t, body(t, "report"), "Require the snapshot jobs", "Download the head snapshot")
		},
		// The query-plan resolver is compared with Loki's tree, and the lowered queries and the builders they share
		// with the translator (internal/translate) with both oracles, only in the query-corpus scope.
		"a_query_plan_change_runs_the_oracles": func(t *testing.T) {
			holds(t, "plan", "internal/(logql|logsql|translator|translate|proxy|querycorpus|queryplan|rulesmigrate)/")
		},
		"a_change_to_the_load_measurement_runs_the_perf_smoke": func(t *testing.T) {
			wantHolds(t, "the workflow", text, `check_quality_gate\.py|load_abab\.py`)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			check(t)
		})
	}
}
