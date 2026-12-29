package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/ciworkflows/stepscript"
	"gopkg.in/yaml.v3"
)

const releaseSHARef = "${{ needs.prepare-release.outputs.release_sha }}"

// Ported from scripts/ci/tests/test_release_pipeline_wiring.py
// (test_the_release_is_still_validated_tagged_and_published_from_one_commit): the version is computed from the main
// the run re-read, and the commit it names is the one validated (every test shard and the fan-in), tagged and
// published. publish-release checks the commit out; the validation jobs check out main, their harness, and add the
// commit's tree once it is shown to be in main's history, and everything they test or measure is read from that tree.
// The signing, attestation, tag and scan steps stay.
func TestReleaseIsValidatedTaggedAndPublishedFromOneCommit(t *testing.T) {
	jobs, raw := loadJobs(t, "auto-release.yaml")
	auto := string(raw)
	checkoutRefs := func(name string) []any {
		var refs []any
		for _, s := range jobs[name].Steps {
			if strings.HasPrefix(s.Uses, "actions/checkout@") {
				refs = append(refs, s.With["ref"])
			}
		}
		return refs
	}
	if refs := checkoutRefs("publish-release"); !slices.Equal(refs, []any{releaseSHARef}) {
		t.Errorf("publish-release checks out %v, want the release commit", refs)
	}
	if n := strings.Count(auto, "ref: "+releaseSHARef); n != 1 {
		t.Errorf("%d checkouts of the release commit by ref, want 1 (publish-release)", n)
	}
	const tree = "${{ runner.temp }}/release"
	for _, name := range []string{"release-tests", "validate-release"} {
		job, ok := jobs[name]
		if !ok {
			t.Fatalf("no job %s", name)
		}
		if refs := checkoutRefs(name); !slices.Equal(refs, []any{"main"}) {
			t.Errorf("%s checks out %v, want main (the harness)", name, refs)
		}
		at, add := job.step(t, "Add the release commit's tree")
		env := job.Steps[at].Env
		if env["RELEASE_SHA"] != releaseSHARef || env["TREE"] != tree {
			t.Errorf("%s adds the tree of %v at %v", name, env["RELEASE_SHA"], env["TREE"])
		}
		for _, part := range []string{`git merge-base --is-ancestor "$RELEASE_SHA" origin/main`, `git worktree add --detach "$TREE" "$RELEASE_SHA"`,
			`test "$(git -C "$TREE" rev-parse HEAD)" = "$RELEASE_SHA"`} {
			if !strings.Contains(add, part) {
				t.Errorf("%s: the tree step lacks %q", name, part)
			}
		}
		for i, s := range job.Steps {
			if s.Run != "" && i < at {
				t.Errorf("%s runs %q before the release tree is checked", name, s.Name)
			}
		}
	}
	tests, validate := jobs["release-tests"], jobs["validate-release"]
	if at, _ := tests.step(t, "Run release validation tests"); tests.Steps[at].Env["UNIT_ROOT"] != tree {
		t.Errorf("the shards test %q, want the release tree", tests.Steps[at].Env["UNIT_ROOT"])
	}
	at, collect := validate.step(t, "Collect the release metrics")
	if validate.Steps[at].Env["TREE"] != tree || !strings.Contains(collect, `cd "$TREE" && go tool cover`) || !strings.Contains(collect, `cd "$TREE" && git ls-files`) {
		t.Errorf("the coverage or the lines are not read in the release tree:\n%s", collect)
	}
	if at, lint := validate.step(t, "Helm lint"); validate.Steps[at].Env["TREE"] != tree || !strings.Contains(lint, `"$TREE/charts/loki-vl-proxy/"`) {
		t.Errorf("Helm lint does not lint the release tree's chart: %s", lint)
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

// The tree step on a real repository: a commit of main's history is added and checked out exactly; a commit off main,
// an unknown commit and something that is no commit id stop the job before any test runs.
func TestReleaseTreeIsMainsCommit(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	jobs, _ := loadJobs(t, "auto-release.yaml")
	for _, name := range []string{"release-tests", "validate-release"} {
		_, script := jobs[name].step(t, "Add the release commit's tree")
		repo := t.TempDir()
		gitEnv := []string{"GIT_AUTHOR_NAME=a", "GIT_AUTHOR_EMAIL=a@example.invalid", "GIT_COMMITTER_NAME=a",
			"GIT_COMMITTER_EMAIL=a@example.invalid", "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1"}
		// main: one, two; the release commit is one; a commit off main follows one on its own.
		setup := `git init -q -b main
git commit -q --allow-empty --no-gpg-sign -m one
git rev-parse HEAD > released.txt
git commit -q --allow-empty --no-gpg-sign -m two
git update-ref refs/remotes/origin/main HEAD
git checkout -q --detach "$(cat released.txt)"
git commit -q --allow-empty --no-gpg-sign -m "off main"
git rev-parse HEAD > off.txt
git checkout -q main
`
		if out, err := stepscript.Run(repo, setup, gitEnv...); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		read := func(name string) string {
			b, err := os.ReadFile(filepath.Join(repo, name))
			if err != nil {
				t.Fatal(err)
			}
			return strings.TrimSpace(string(b))
		}
		released, off := read("released.txt"), read("off.txt")

		for _, c := range []struct {
			sha string
			ok  bool
		}{{released, true}, {off, false}, {strings.Repeat("0", 40), false}, {"main", false}, {released + "; true", false}} {
			tree := filepath.Join(t.TempDir(), "release")
			out, err := stepscript.Run(repo, script, append([]string{"RELEASE_SHA=" + c.sha, "TREE=" + tree}, gitEnv...)...)
			if (err == nil) != c.ok {
				t.Errorf("%s: release commit %q: err %v, want ok=%v\n%s", name, c.sha, err, c.ok, out)
				continue
			}
			if c.ok {
				head, err := stepscript.Run(tree, "git rev-parse HEAD > ../head.txt", gitEnv...)
				if err == nil {
					head, err = os.ReadFile(filepath.Join(filepath.Dir(tree), "head.txt"))
				}
				if err != nil || strings.TrimSpace(string(head)) != released {
					t.Errorf("%s: the tree is at %q (%v), want %s", name, head, err, released)
				}
			} else if _, err := os.Stat(tree); !os.IsNotExist(err) {
				t.Errorf("%s: a tree was added for %q", name, c.sha)
			}
		}
	}
}
