//go:build !race

package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The release and regenerate steps that build and run test/releasebot. No job runs them before a merge, so their
// shell is run here against stand-ins for go, python3 and the command. The stand-ins note whether the token was in
// their environment.

const botGo = `#!/bin/sh
echo "go $* GH_TOKEN=${GH_TOKEN-unset} GOPROXY=${GOPROXY-unset} GOTOOLCHAIN=${GOTOOLCHAIN-unset}" >> "$CALLS"
if [ -n "${BUILD_FAILS-}" ]; then exit 1; fi
if [ "$1" = run ]; then exit ${BOT_EXIT:-0}; fi
out=""
while [ $# -gt 0 ]; do if [ "$1" = -o ]; then out="$2"; fi; shift; done
printf '#!/bin/sh\necho "releasebot $* GH_TOKEN=${GH_TOKEN-unset}" >> "$CALLS"\nexit ${BOT_EXIT:-0}\n' > "$out"
chmod +x "$out"
`

const botPython = `#!/bin/sh
echo "python3 $* GH_TOKEN=${GH_TOKEN-unset}" >> "$CALLS"
exit ${BOT_EXIT:-0}
`

// botStep is the script of the one step of workflow with that name, and the names of the variables its env sets.
func botStep(t *testing.T, workflow, name string) (string, map[string]string) {
	t.Helper()
	jobs, _ := loadJobs(t, workflow)
	var run string
	var env map[string]string
	found := 0
	for _, job := range jobs {
		for _, s := range job.Steps {
			if s.Name == name {
				run, env, found = s.Run, s.Env, found+1
			}
		}
	}
	if found != 1 {
		t.Fatalf("%s: %d steps named %q", workflow, found, name)
	}
	return run, env
}

type botRun struct {
	scriptRun
	calls  []string // with the step's directory written as DIR
	output string   // $GITHUB_OUTPUT
}

// runBotStep runs script as GitHub does (bash -e) in a directory that holds the trees named.
func runBotStep(t *testing.T, script string, vars map[string]string, trees ...string) botRun {
	t.Helper()
	dir := t.TempDir()
	writeStub(t, filepath.Join(dir, "bin", "go"), botGo)
	writeStub(t, filepath.Join(dir, "bin", "python3"), botPython)
	writeText(t, filepath.Join(dir, "script.sh"), script)
	// A command built by an earlier step of the job.
	writeStub(t, filepath.Join(dir, "tmp", "releasebot"), "#!/bin/sh\necho \"earlier-releasebot $* GH_TOKEN=${GH_TOKEN-unset}\" >> \"$CALLS\"\n")
	for _, tree := range trees {
		writeText(t, filepath.Join(dir, tree, "main.go"), "package main\n")
	}
	env := withVars(map[string]string{
		"PATH": filepath.Join(dir, "bin") + string(os.PathListSeparator) + os.Getenv("PATH"), "HOME": dir,
		"RUNNER_TEMP": filepath.Join(dir, "tmp"), "GITHUB_OUTPUT": filepath.Join(dir, "output"),
		"GITHUB_SHA": "abc123", "CALLS": filepath.Join(dir, "calls"),
	}, vars)
	r := botRun{scriptRun: runBash(t, dir, envList(env), "-e", "script.sh")}
	read := func(name string) string {
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil && !os.IsNotExist(err) {
			t.Fatal(err)
		}
		return strings.ReplaceAll(string(raw), dir, "DIR")
	}
	if calls := strings.TrimSuffix(read("calls"), "\n"); calls != "" {
		r.calls = strings.Split(calls, "\n")
	}
	r.output = read("output")
	return r
}

func wantCalls(t *testing.T, r botRun, calls ...string) {
	t.Helper()
	if strings.Join(r.calls, "\n") != strings.Join(calls, "\n") {
		t.Errorf("calls:\n%s\nwant:\n%s\noutput of the step:\n%s", strings.Join(r.calls, "\n"), strings.Join(calls, "\n"), r.both())
	}
}

const (
	botBuild    = "go build -o DIR/tmp/releasebot ./test/releasebot GH_TOKEN=unset GOPROXY=off GOTOOLCHAIN=local"
	botPrepared = "releasebot prepare --version 1.2.3 --tests 10 --coverage 80 --lines 100 --github-output DIR/output" +
		" --body-file DIR/tmp/metadata-body.md GH_TOKEN=tok"
)

var botRelease = map[string]string{"GH_TOKEN": "tok", "VERSION": "1.2.3", "TEST_COUNT": "10", "COVERAGE_PCT": "80",
	"CODE_LINES": "100", "HAS_RELEASE_PR_TOKEN": "true"}

func TestTheReleaseStepBuildsTheCommandWithoutTheToken(t *testing.T) {
	script, _ := botStep(t, "auto-release.yaml", "Prepare release metadata branch")
	t.Run("build then prepare", func(t *testing.T) {
		r := runBotStep(t, script, botRelease)
		wantCode(t, r.scriptRun, 0)
		wantCalls(t, r, botBuild, botPrepared)
		if r.output != "" {
			t.Errorf("output %q, want what the command writes only", r.output)
		}
	})
	// The release is already published: either failure warns, and no pull request is opened.
	for name, failure := range map[string]string{"a failed build": "BUILD_FAILS", "a failed command": "BOT_EXIT"} {
		t.Run(name, func(t *testing.T) {
			r := runBotStep(t, script, withVars(botRelease, map[string]string{failure: "1"}))
			wantCode(t, r.scriptRun, 0)
			wantContains(t, r.stdout, "::warning::Unable to push the release metadata branch")
			if r.output != "has_changes=false\n" {
				t.Errorf("output %q", r.output)
			}
			if failure == "BUILD_FAILS" {
				wantCalls(t, r, botBuild) // the binary of an earlier step is not run instead
			}
		})
	}
}

func TestTheStepThatClosesSupersededPullRequestsRebuildsTheCommand(t *testing.T) {
	script, _ := botStep(t, "auto-release.yaml", "Close superseded release metadata pull requests")
	r := runBotStep(t, script, botRelease)
	wantCode(t, r.scriptRun, 0)
	wantCalls(t, r, botBuild, "releasebot refresh GH_TOKEN=tok")
	for _, failure := range []string{"BUILD_FAILS", "BOT_EXIT"} {
		r = runBotStep(t, script, withVars(botRelease, map[string]string{failure: "1"}))
		wantCode(t, r.scriptRun, 0)
		wantContains(t, r.stdout, "::warning::could not refresh the release metadata pull requests")
		if failure == "BUILD_FAILS" {
			wantCalls(t, r, botBuild)
		}
	}
}

func TestTheRefreshJobBuildsTheCommandWithoutTheToken(t *testing.T) {
	script, _ := botStep(t, "auto-release.yaml", "Bring the open release metadata pull request up to date with main")
	r := runBotStep(t, script, map[string]string{"GH_TOKEN": ""})
	wantCode(t, r.scriptRun, 0)
	wantCalls(t, r) // without the bot token nothing is built or run
	r = runBotStep(t, script, botRelease)
	wantCode(t, r.scriptRun, 0)
	wantCalls(t, r, botBuild, "releasebot refresh GH_TOKEN=tok")
	r = runBotStep(t, script, withVars(botRelease, map[string]string{"BUILD_FAILS": "1"}))
	wantFailure(t, r.scriptRun)
	wantCalls(t, r, botBuild)
	wantFailure(t, runBotStep(t, script, withVars(botRelease, map[string]string{"BOT_EXIT": "1"})).scriptRun)

	// The job holds the bot token: Go is set up for it with no restored cache.
	jobs, _ := loadJobs(t, "auto-release.yaml")
	job := jobs["refresh-metadata-pr"]
	goSteps := 0
	for _, s := range job.Steps {
		if strings.HasPrefix(s.Uses, "actions/setup-go@") {
			goSteps++
			if s.With["cache"] != false {
				t.Errorf("setup-go restores a cache: %v", s.With["cache"])
			}
		}
	}
	if goSteps != 1 {
		t.Errorf("%d setup-go steps, want 1", goSteps)
	}
}

// release.yaml checks out the tag it republishes: a tag from before the command holds the Python script.
func TestTheManualReleaseRunsWhatTheTagHolds(t *testing.T) {
	script, _ := botStep(t, "release.yaml", "Prepare release metadata branch")
	args := "--version 1.2.3 --github-output DIR/output --body-file DIR/tmp/metadata-body.md GH_TOKEN=tok"
	r := runBotStep(t, script, botRelease, "test/releasebot")
	wantCode(t, r.scriptRun, 0)
	wantCalls(t, r, botBuild, "releasebot prepare "+args)
	r = runBotStep(t, script, botRelease)
	wantCode(t, r.scriptRun, 0)
	wantCalls(t, r, "python3 scripts/ci/release_metadata.py prepare "+args)
	// A tag with the command whose build fails warns; it does not look for the script.
	r = runBotStep(t, script, withVars(botRelease, map[string]string{"BUILD_FAILS": "1"}), "test/releasebot")
	wantCode(t, r.scriptRun, 0)
	wantCalls(t, r, botBuild)
	if r.output != "has_changes=false\n" {
		t.Errorf("output %q", r.output)
	}
	for _, trees := range [][]string{{"test/releasebot"}, nil} {
		r = runBotStep(t, script, withVars(botRelease, map[string]string{"BOT_EXIT": "1"}), trees...)
		wantCode(t, r.scriptRun, 0)
		wantContains(t, r.stdout, "::warning::Unable to push the release metadata branch")
		if r.output != "has_changes=false\n" {
			t.Errorf("output %q", r.output)
		}
	}
}

func TestTheRegenerateStepsRunTheCommand(t *testing.T) {
	build, env := botStep(t, "regenerate-generated.yaml", "Build the command that keeps the bot pull request")
	if env["GOPROXY"] != "off" || env["GOTOOLCHAIN"] != "local" || len(env) != 2 {
		t.Errorf("the build step's environment is %v, want no token and no download", env)
	}
	r := runBotStep(t, build, map[string]string{"GOPROXY": "off", "GOTOOLCHAIN": "local"})
	wantCalls(t, r, botBuild)
	// The binary is there before the steps that can fail, so the pending check runs after them.
	wantBefore := []string{"Build the command that keeps the bot pull request", "Regenerate (twice, the same bytes both times)",
		"Publish the bot pull request", "Regeneration pending for more than a day"}
	names := stepNames(t, "regenerate-generated.yaml")
	at := -1
	for _, name := range wantBefore {
		i := stepIndex(t, names, name)
		if i <= at {
			t.Errorf("%q is out of order in %q", name, names)
		}
		at = i
	}
	for step, want := range map[string]string{
		"Publish the bot pull request":             "earlier-releasebot publish-generated --base abc123 --changed-from DIR/tmp/changed.txt --run-url https://example.invalid/1 GH_TOKEN=tok",
		"Dry run (not main)":                       "earlier-releasebot publish-generated --dry-run --base abc123 --changed-from DIR/tmp/changed.txt GH_TOKEN=tok",
		"Regeneration pending for more than a day": "earlier-releasebot pending-generated --max-age-hours 24 GH_TOKEN=tok",
	} {
		script, _ := botStep(t, "regenerate-generated.yaml", step)
		r := runBotStep(t, script, map[string]string{"GH_TOKEN": "tok", "RUN_URL": "https://example.invalid/1"})
		wantCode(t, r.scriptRun, 0)
		wantCalls(t, r, want)
	}
}

func TestTheConformanceJobAsksForPendingRegeneration(t *testing.T) {
	script, _ := botStep(t, "ci.yaml", "Generated files on main (regeneration pending or stale)")
	r := runBotStep(t, script, map[string]string{"GH_TOKEN": "tok"})
	wantCode(t, r.scriptRun, 0)
	wantCalls(t, r, "go run ./test/releasebot pending-generated --max-age-hours 24 --pending-files DIR/tmp/generated-pending.txt"+
		" GH_TOKEN=tok GOPROXY=unset GOTOOLCHAIN=unset")
	wantFailure(t, runBotStep(t, script, map[string]string{"GH_TOKEN": "tok", "BOT_EXIT": "1"}).scriptRun)
}
