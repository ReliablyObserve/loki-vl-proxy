package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/ciworkflows/stepscript"
)

// GitHub refuses the release bot's tag when main changed a workflow file after the run chose its commit (v2.500.0 was
// refused that way on December 28, 2026, with the image already built). The run then stops without a release, and
// nothing after the tag step may run: a step without the condition would publish a version that has no tag.
func TestReleaseStopsWithoutATag(t *testing.T) {
	jobs, _ := loadJobs(t, "auto-release.yaml")
	validate, publish := jobs["validate-release"], jobs["publish-release"]

	tests, _ := validate.step(t, "Run release validation tests and collect metrics")
	check, run := validate.step(t, "Check that the validated commit can still be tagged")
	if check < tests || !strings.Contains(run, "go run ./test/releasecommit") {
		t.Errorf("the commit is checked after the tests with test/releasecommit, got step %d: %s", check, run)
	}
	if want := "needs.validate-release.outputs.taggable == 'true'"; !strings.Contains(publish.If, want) {
		t.Errorf("publish-release runs on %q, want %s", publish.If, want)
	}

	tag, _ := publish.step(t, "Create release tag")
	if tag == len(publish.Steps)-1 {
		t.Fatal("no step follows the tag")
	}
	for _, s := range publish.Steps[tag+1:] {
		if s.If != "steps.tag.outputs.created == 'true'" && !strings.HasPrefix(s.If, "steps.tag.outputs.created == 'true' && ") {
			t.Errorf("step %q runs on %q, want steps.tag.outputs.created == 'true' first", s.Name, s.If)
		}
		if strings.Contains(s.If, "||") {
			t.Errorf("step %q: %q can be true without a tag", s.Name, s.If)
		}
	}
}

// releaseTagStubs are the git and go the tag step calls. git refuses the pushes $STUB_REFUSE names by their token and
// logs each call with its token; go stands for test/releasecommit and answers $STUB_COMMIT.
var releaseTagStubs = map[string]string{
	"git": `#!/usr/bin/env bash
while [ "$1" = -c ]; do shift 2; done
echo "git $* (${GIT_AUTH_TOKEN:-no token})" >> "$STUB_LOG"
case "$1" in
  rev-parse) [ -n "$STUB_TAGGED" ] ;;
  rev-list) echo "$STUB_TAGGED" ;;
  push) [[ ",$STUB_REFUSE," != *",$GIT_AUTH_TOKEN,"* ]] ;;
esac
`,
	"go": `#!/usr/bin/env bash
echo "go $* (${RELEASE_PR_TOKEN:-no bot token}, ${WORKFLOW_TOKEN:-no job token})" >> "$STUB_LOG"
[ -n "$STUB_COMMIT" ] || exit 1
echo "$STUB_COMMIT"
`,
}

func TestReleaseTagStep(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash is not installed")
	}
	jobs, _ := loadJobs(t, "auto-release.yaml")
	_, script := jobs["publish-release"].step(t, "Create release tag")
	const push = "git push origin refs/tags/v1.2.3"
	for _, tc := range []struct {
		name, refuse, commit, tagged string
		output                       string // $GITHUB_OUTPUT
		fails                        bool
		want, never                  []string
	}{
		{name: "the bot may tag", output: "created=true\n",
			want: []string{"git tag v1.2.3 abc", push + " (bot)"}, never: []string{"go run", "(job)"}},
		{name: "refused, main changed a workflow file", refuse: "bot,job", commit: "taggable=false", output: "created=false\n",
			want: []string{"go run ./test/releasecommit (no bot token, no job token)"}, never: []string{"(job)"}},
		{name: "refused for another reason", refuse: "bot,job", commit: "taggable=true", fails: true,
			want: []string{push + " (bot)", push + " (job)"}},
		{name: "refused, the check fails", refuse: "bot", fails: true, never: []string{"(job)"}},
		{name: "refused for the bot only", refuse: "bot", commit: "taggable=true", output: "created=true\n",
			want: []string{push + " (job)"}},
		{name: "a second try finds its own tag", tagged: "abc", output: "created=true\n", never: []string{"git push"}},
		{name: "the tag is on another commit", tagged: "def", fails: true, never: []string{"git push"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			for name, body := range releaseTagStubs {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			log, output := filepath.Join(dir, "log"), filepath.Join(dir, "output")
			said, err := stepscript.Run(dir, script,
				"PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "STUB_LOG="+log, "GITHUB_OUTPUT="+output,
				"STUB_REFUSE="+tc.refuse, "STUB_COMMIT="+tc.commit, "STUB_TAGGED="+tc.tagged,
				"RELEASE_PR_TOKEN=bot", "WORKFLOW_TOKEN=job", "TAG=v1.2.3", "RELEASE_SHA=abc")
			if (err != nil) != tc.fails {
				t.Fatalf("error %v, want one: %t\n%s", err, tc.fails, said)
			}
			got, err := os.ReadFile(output)
			if err != nil && !os.IsNotExist(err) {
				t.Fatal(err)
			}
			if string(got) != tc.output {
				t.Errorf("wrote %q, want %q", got, tc.output)
			}
			calls, err := os.ReadFile(log)
			if err != nil {
				t.Fatal(err)
			}
			for _, w := range tc.want {
				if !strings.Contains(string(calls), w) {
					t.Errorf("no call %q in\n%s", w, calls)
				}
			}
			for _, n := range tc.never {
				if strings.Contains(string(calls), n) {
					t.Errorf("unwanted call %q in\n%s", n, calls)
				}
			}
		})
	}
}
