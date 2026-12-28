package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/ciworkflows/stepscript"
)

// remote builds a bare origin whose main has one workflow file, and a clone with that commit as
// the release commit. later runs in a second
// clone and is what main receives while the release runs.
func remote(t *testing.T, later string) string {
	t.Helper()
	dir := t.TempDir()
	out, err := stepscript.Run(dir, `
export GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_SYSTEM=/dev/null
export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@example.com GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@example.com
git init -q --bare -b main origin.git
git clone -q origin.git dev 2>/dev/null
cd dev
git checkout -q -b main 2>/dev/null || true
mkdir -p .github/workflows
echo one > .github/workflows/daily.yaml
echo code > code.go
git add . && git commit -q -m first && git push -q origin main
cd .. && git clone -q origin.git release
cd release && git update-ref refs/release/commit origin/main
cd ../dev
`+later+`
git push -q origin main
`)
	if err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	return dir + "/release"
}

func TestReleaseCommitAgainstMain(t *testing.T) {
	for _, tc := range []struct {
		name, later string
		want        string // stdout
		message     string // part of stderr, or of the error
		fails       bool
	}{
		{name: "main did not move", want: "taggable=true\n"},
		{name: "main moved, no workflow file changed", want: "taggable=true\n",
			later: "echo more >> code.go; git commit -qam code"},
		{name: "main only added a workflow file", want: "taggable=true\n",
			later: "echo x > .github/workflows/new.yaml; git add .; git commit -qm new"},
		{name: "changed and changed back", want: "taggable=true\n",
			later: "echo two > .github/workflows/daily.yaml; git commit -qam two; echo one > .github/workflows/daily.yaml; git commit -qam one"},
		{name: "a workflow file changed", want: "taggable=false\n", message: ".github/workflows/daily.yaml",
			later: "echo two > .github/workflows/daily.yaml; git commit -qam two"},
		{name: "a workflow file was removed", want: "taggable=false\n", message: ".github/workflows/daily.yaml",
			later: "git rm -q .github/workflows/daily.yaml; git commit -qm gone"},
		{name: "a workflow file was renamed", want: "taggable=false\n", message: "changed .github/workflows/daily.yaml after",
			later: "git mv .github/workflows/daily.yaml .github/workflows/nightly.yaml; git commit -qm renamed"},
		{name: "the change skips the workflows, a later push does not", want: "taggable=false\n",
			later: "echo two > .github/workflows/daily.yaml; git commit -qam 'two [skip ci]'; echo more >> code.go; git commit -qam code"},
		{name: "every newer commit skips the workflows", fails: true, message: "by hand",
			later: "echo two > .github/workflows/daily.yaml; git commit -qam 'two [skip ci]'"},
		{name: "the release commit is not on main", fails: true, message: "not on main",
			later: "git checkout -q --orphan other; git commit -qm other; git branch -M main; git push -q -f origin main"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			err := run(remote(t, tc.later), &stdout, &stderr)
			if (err != nil) != tc.fails {
				t.Fatalf("error %v, want one: %t", err, tc.fails)
			}
			said := stderr.String()
			if err != nil {
				said = err.Error()
			}
			if stdout.String() != tc.want || !strings.Contains(said, tc.message) {
				t.Errorf("printed %q and %q, want %q and %q", stdout.String(), said, tc.want, tc.message)
			}
		})
	}
}

func TestReleaseCommitNamesAFailedGitCommand(t *testing.T) {
	err := run(t.TempDir(), &bytes.Buffer{}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "git fetch") {
		t.Errorf("got %v, want the failed git command", err)
	}
}

func TestSkipMarkers(t *testing.T) {
	for message, want := range map[string]bool{
		"docs: x [skip ci]":                true,
		"docs: x\n\n[actions skip]":        true,
		"docs: x\n\n\nskip-checks: true\n": true,
		"docs: explain skip ci (#1)":       false,
		"ci: skip-checks: true in a line":  false,
	} {
		if got := skipsWorkflows.MatchString(message); got != want {
			t.Errorf("%q: %t, want %t", message, got, want)
		}
	}
}
