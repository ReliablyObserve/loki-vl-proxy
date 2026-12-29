package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/ciworkflows/stepscript"
)

const baseTestsKey = "pr-quality-base-tests-${{ hashFiles('scripts/ci/collect_quality_metrics.sh', 'scripts/ci/pr_evidence.py') }}-${{ github.event.pull_request.base.sha }}"

// Ported from scripts/ci/tests/test_collect_quality_metrics.py
// (test_the_plan_runs_the_base_tests_only_without_a_saved_count_and_keeps_the_shard_names_in_one_place), now that the
// plan restores the saved count instead of looking it up: the base tree's tests run in shards only without a usable
// saved count, and the shard names are written in one place.
func TestPlanRunsTheBaseTestsOnlyWithoutASavedCount(t *testing.T) {
	jobs, raw := loadJobs(t, "pr-quality-report.yaml")
	plan := jobs["plan"]
	at, _ := plan.step(t, "Restore the base commit's saved test count and coverage")
	restore := plan.Steps[at]
	if !strings.HasPrefix(restore.Uses, "actions/cache/restore@") || restore.With["key"] != baseTestsKey || restore.With["lookup-only"] != nil {
		t.Errorf("the plan restores %s with %v", restore.Uses, restore.With)
	}
	_, script := plan.step(t, "Plan the test shards")
	if !strings.Contains(script, `trees='["head"]'`) {
		t.Error("a saved count leaves the base tree out of the shards")
	}
	if n := strings.Count(string(raw), "count=6"); n != 1 {
		t.Errorf("the shard count is written %d times", n)
	}
	for name, step := range map[string]string{"head": "Collect the PR quality snapshot", "base": "Collect the base quality snapshot"} {
		at, _ := jobs[name].step(t, step)
		env := jobs[name].Steps[at].Env
		if env["QUALITY_TESTS_SHARDS"] != "${{ needs.plan.outputs.test_shards }}" || env["QUALITY_TESTS_PREFIX"] != "pr-quality-tests-"+name+"-" {
			t.Errorf("%s reads the shards %q with the prefix %q", name, env["QUALITY_TESTS_SHARDS"], env["QUALITY_TESTS_PREFIX"])
		}
	}

	// The step itself: a usable saved count leaves the base out; none, or one the collection would ignore, shards it.
	for _, c := range []struct {
		name, cached, saved, want string
	}{
		{"usable", "true", `{"count": 5, "coverage_pct": 83.4}`, "base_sharded=false"},
		{"all zeros", "true", `{"count": 0, "coverage_pct": 0}`, "base_sharded=true"},
		{"unreadable", "true", `oops`, "base_sharded=true"},
		{"not cached", "", ``, "base_sharded=true"},
	} {
		dir := t.TempDir()
		saved := filepath.Join(dir, "saved.json")
		if c.saved != "" {
			if err := os.WriteFile(saved, []byte(c.saved), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		output, summary := filepath.Join(dir, "output"), filepath.Join(dir, "summary")
		out, err := stepscript.Run(dir, strings.ReplaceAll(script, "/tmp/pr-base-tests.json", saved),
			"BASE_TESTS_CACHED="+c.cached, "GITHUB_OUTPUT="+output, "GITHUB_STEP_SUMMARY="+summary)
		if err != nil {
			t.Fatalf("%s: %v: %s", c.name, err, out)
		}
		got, err := os.ReadFile(output)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(got), c.want+"\n") {
			t.Errorf("%s: %s", c.name, got)
		}
		if base := strings.Contains(string(got), `"tree":"base"`); base != (c.want == "base_sharded=true") {
			t.Errorf("%s: base shards in the matrix: %v", c.name, base)
		}
	}
}

// The base job reads the saved count the plan restored, from an artifact of this run, not from the cache again: the
// cache can evict the entry between the two jobs (run 52537731710: a hit at 14:08, a miss at 14:23). It never runs the
// suite itself (one job cannot run it within the package timeout); it saves the count of the shards for the next run.
func TestBaseReadsThePlansSavedCountAndNeverRunsTheSuite(t *testing.T) {
	jobs, _ := loadJobs(t, "pr-quality-report.yaml")
	plan, base := jobs["plan"], jobs["base"]
	at, _ := plan.step(t, "Hand the base commit's saved test count to the base job")
	hand := plan.Steps[at]
	if !strings.HasPrefix(hand.Uses, "actions/upload-artifact@") || hand.If != "steps.tests-plan.outputs.base_sharded == 'false'" ||
		hand.With["name"] != "pr-quality-base-tests" || hand.With["path"] != "/tmp/pr-base-tests.json" {
		t.Errorf("the plan hands over %+v", hand)
	}
	for _, s := range base.Steps {
		if strings.HasPrefix(s.Uses, "actions/cache@") || strings.HasPrefix(s.Uses, "actions/cache/restore@") {
			t.Errorf("the base job restores from the cache itself: %s", s.Name)
		}
	}
	at, _ = base.step(t, "Download the base commit's saved test count and coverage")
	get := base.Steps[at]
	if !strings.HasPrefix(get.Uses, "actions/download-artifact@") || get.If != "needs.plan.outputs.base_sharded != 'true'" ||
		get.With["name"] != "pr-quality-base-tests" || get.With["path"] != "/tmp" {
		t.Errorf("the base job reads %+v", get)
	}
	at, collect := base.step(t, "Collect the base quality snapshot")
	if from := base.Steps[at].Env["QUALITY_TESTS_FROM"]; from != "/tmp/base-tests" {
		t.Errorf("QUALITY_TESTS_FROM is %q: without shards or a saved count the collection would run the whole suite", from)
	}
	if !strings.Contains(collect, "QUALITY_TESTS_SNAPSHOT=/tmp/pr-base-tests.json") || !strings.Contains(collect, `echo "save=true" >> "$GITHUB_OUTPUT"`) {
		t.Error("the collection reads the saved count and says when there is a count to save")
	}
	saveAt, _ := base.step(t, "Save the base commit's test count and coverage")
	save := base.Steps[saveAt]
	if !strings.HasPrefix(save.Uses, "actions/cache/save@") || save.If != "steps.collect.outputs.save == 'true'" ||
		save.With["key"] != baseTestsKey || save.With["path"] != "/tmp/pr-base-tests.json" || saveAt < at {
		t.Errorf("the base job saves %+v", save)
	}
}
