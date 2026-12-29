package main

import (
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const releaseSHARef = "${{ needs.prepare-release.outputs.release_sha }}"

// Ported from scripts/ci/tests/test_release_pipeline_wiring.py
// (test_the_release_is_still_validated_tagged_and_published_from_one_commit): the version is computed from the main
// the run re-read, and the commit it names is the one validated (every test shard and the fan-in), tagged and
// published: every checkout of those jobs is of release_sha, and the signing, attestation, tag and scan steps stay.
func TestReleaseIsValidatedTaggedAndPublishedFromOneCommit(t *testing.T) {
	jobs, raw := loadJobs(t, "auto-release.yaml")
	auto := string(raw)
	for _, name := range []string{"release-tests", "validate-release", "publish-release"} {
		job, ok := jobs[name]
		if !ok {
			t.Fatalf("no job %s", name)
		}
		checkouts := 0
		for _, s := range job.Steps {
			if strings.HasPrefix(s.Uses, "actions/checkout@") {
				checkouts++
				if s.With["ref"] != releaseSHARef {
					t.Errorf("%s checks out %v, want the release commit", name, s.With["ref"])
				}
			}
		}
		if checkouts != 1 {
			t.Errorf("%s has %d checkouts, want 1", name, checkouts)
		}
	}
	if n := strings.Count(auto, "ref: "+releaseSHARef); n != 3 {
		t.Errorf("%d checkouts of the release commit, want 3 (the test shards, validate-release, publish-release)", n)
	}
	for _, part := range []string{"git checkout --detach origin/main", "cosign sign", "attest-build-provenance", "Create release tag", "Scan the pushed image with Trivy"} {
		if !strings.Contains(auto, part) {
			t.Errorf("auto-release.yaml lacks %q", part)
		}
	}
}

// Ported from scripts/ci/tests/test_push_release_chart.py (test_auto_release_runs_the_test_suite_once), for the
// sharded validation: one `go test ./...` passed its 30 minute package timeout in internal/proxy (run 52506957325,
// December 29, 2026). The suite runs once, split over parallel jobs by the CI test runner without -race and with
// -count=1 at the same 30 minute package timeout; the fan-in checks that every test ran exactly once before it gives
// the count and coverage, and the release jobs wait for it.
func TestReleaseRunsTheTestSuiteOnceOverShards(t *testing.T) {
	jobs, raw := loadJobs(t, "auto-release.yaml")
	var scripts strings.Builder
	for _, j := range jobs {
		for _, s := range j.Steps {
			scripts.WriteString(s.Run + "\n")
		}
	}
	if n := len(regexp.MustCompile(`go test \./\.\.\.`).FindAllString(scripts.String(), -1)); n != 0 {
		t.Errorf("a step of auto-release.yaml runs `go test ./...` (%d) besides the shards", n)
	}
	if n := strings.Count(scripts.String(), "scripts/ci/go_test_unit.sh"); n != 1 {
		t.Errorf("the steps of auto-release.yaml call the test runner %d times, want 1", n)
	}
	var doc struct {
		Jobs map[string]struct {
			TimeoutMinutes int `yaml:"timeout-minutes"`
			Strategy       struct {
				FailFast *bool `yaml:"fail-fast"`
				Matrix   struct {
					Shard []string `yaml:"shard"`
				} `yaml:"matrix"`
			} `yaml:"strategy"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		t.Fatal(err)
	}
	shardJob := doc.Jobs["release-tests"]
	tests, validate := jobs["release-tests"], jobs["validate-release"]

	at, run := tests.step(t, "Run release validation tests")
	env := tests.Steps[at].Env
	count, err := strconv.Atoi(env["UNIT_SHARDS"])
	if err != nil {
		t.Fatalf("UNIT_SHARDS %q", env["UNIT_SHARDS"])
	}
	want := []string{"rest"}
	for i := range count {
		want = append(want, strconv.Itoa(i+1))
	}
	if !slices.Equal(shardJob.Strategy.Matrix.Shard, want) {
		t.Errorf("the jobs run the shards %v, UNIT_SHARDS=%d needs %v", shardJob.Strategy.Matrix.Shard, count, want)
	}
	if shardJob.Strategy.FailFast == nil || *shardJob.Strategy.FailFast {
		t.Error("a failing shard cancels the others: their failing tests are not named")
	}
	if env["UNIT_SHARD"] != "${{ matrix.shard }}" || env["UNIT_RACE"] != "0" || env["UNIT_COUNT1"] != "1" || env["UNIT_TIMEOUT"] != "30m" ||
		!strings.HasSuffix(env["COVERPROFILE"], "/shard-out/coverage.out") || !strings.HasSuffix(env["UNIT_SHARD_DIR"], "/shard-out") {
		t.Errorf("a shard is not the one run's uncached, race-free run at the 30m package timeout: %v", env)
	}
	if !strings.Contains(run, "scripts/ci/go_test_unit.sh") || !strings.Contains(run, `exit "$status"`) {
		t.Errorf("a shard does not run the shared test runner or does not fail with it:\n%s", run)
	}
	if shardJob.TimeoutMinutes <= 30 {
		t.Errorf("the shard job's limit %d minutes does not leave the 30m package timeout room to report", shardJob.TimeoutMinutes)
	}
	for _, s := range tests.Steps {
		if strings.HasPrefix(s.Uses, "actions/setup-go@") && s.With["cache"] != false {
			t.Errorf("a release test shard reads a Go cache: %v", s.With)
		}
	}

	needs, _ := validate.Needs.([]any)
	if !slices.Contains(needs, any("release-tests")) {
		t.Errorf("validate-release needs %v, want the test shards", validate.Needs)
	}
	if strings.Contains(validate.If, "always()") || strings.Contains(validate.If, "!cancelled()") {
		t.Errorf("validate-release runs although a shard failed: %q", validate.If)
	}
	at, collect := validate.step(t, "Collect the release metrics")
	if got := strings.Fields(validate.Steps[at].Env["SHARDS"]); !slices.Equal(got, want) {
		t.Errorf("the fan-in reads the shards %v, want %v", got, want)
	}
	for _, part := range []string{"merge_unit_shards.py", "--require-complete", "--dir-prefix release-tests-", "tests=", "coverage_pct=", "code_lines="} {
		if !strings.Contains(collect, part) {
			t.Errorf("the fan-in lacks %q:\n%s", part, collect)
		}
	}
	if validate.Steps[at].Name != "Collect the release metrics" || !strings.Contains(string(raw), "id: metrics") {
		t.Error("the metrics step lost its id")
	}
	for _, name := range []string{"check-release-commit", "publish-release"} {
		needs, _ := jobs[name].Needs.([]any)
		if !slices.Contains(needs, any("validate-release")) {
			t.Errorf("%s does not wait for the validation: %v", name, jobs[name].Needs)
		}
	}
}
