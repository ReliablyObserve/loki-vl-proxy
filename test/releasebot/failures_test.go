//go:build !race

package main

import (
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// failing makes one git, bash or gh call of the next run fail.
func (f *fixture) failing(call, nth string) {
	f.env = append(f.env, "COUNT_FILE="+filepath.Join(f.dir, "calls"), "FAIL_NAMED="+call, "FAIL_NTH="+nth)
}

// wasRefused holds that the call was reached and made to fail.
func (f *fixture) wasRefused(call string) {
	f.t.Helper()
	equal(f.t, f.read(filepath.Join(f.dir, "calls.refused")), call+"\n")
}

// Only git, gh and bash start, each by its bare name; anything else is refused before it runs.
func TestOnlyGitGhAndBashStart(t *testing.T) {
	b := &bot{env: os.Environ(), stdout: io.Discard, stderr: io.Discard}
	for _, program := range []string{"sh", "python3", "/usr/bin/git", "Git", ""} {
		_, _, _, err := b.command(".", nil, program, "--version")
		if err == nil || !strings.Contains(err.Error(), "releasebot does not start") {
			t.Errorf("%q: %v, want a refusal", program, err)
		}
	}
	for _, program := range []string{"git", "bash"} {
		if _, _, exit, err := b.command(".", nil, program, "--version"); err != nil || exit != 0 {
			t.Errorf("%q: exit %d, %v", program, exit, err)
		}
	}
}

// A failed call stops the run where it stopped the Python scripts, and a failure they ignored (a branch that cannot be
// deleted, a pull request that cannot be closed) is still ignored.
func TestFailedCalls(t *testing.T) {
	stale := func(t *testing.T) *fixture {
		t.Helper()
		f := preparedFixture(t, "2.62.0", "2.62.1")
		f.aNewEntryOnMain()
		return f
	}
	for _, c := range []struct {
		name, call, nth string
		code            int
		env             []string
	}{
		{"the list of pull requests stops the run", "gh pr list", "1", 1, nil},
		{"the fetch of main stops the run", "git fetch", "1", 1, nil},
		{"a branch that cannot be deleted is left", "gh api DELETE", "1", 0, nil},
		{"the state of the pull request that cannot be read stops the run", "gh pr view", "1", 1, nil},
		{"an older pull request that cannot be closed is left", "gh pr close", "1", 0, nil},
		{"a branch that cannot be created again after a refused move stops the run", "gh api POST", "1", 1, []string{"FAIL_PATCH=1"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			f := stale(t)
			f.env = c.env
			f.failing(c.call, c.nth)
			exits(t, f.releasebot("refresh"), c.code)
			f.wasRefused(c.call)
			f.check()
		})
	}
	t.Run("a failure while main is read again keeps the pushed branch", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.failing("git fetch", "2")
		r := f.prepare()
		exits(t, r, 0)
		contains(t, r.stdout, "keeping the branch as pushed")
		f.wasRefused("git fetch")
		f.check()
	})
	t.Run("a pull request that cannot be opened stops the publication", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.failing("gh pr create", "1")
		p.regenerated("census 2\n")
		exits(t, p.publish([]string{census}), 1)
		equal(t, p.git(p.work, "status", "--porcelain", "--", ".regenerate-body.md"), "")
		p.wasRefused("gh pr create")
		p.check()
	})
	t.Run("a pull request that cannot be edited stops the publication", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.regenerated("census 2\n")
		exits(t, p.publish([]string{census}), 0)
		p.failing("gh pr edit", "1")
		p.regenerated("census 3\n")
		exits(t, p.publish([]string{census}), 1)
		p.wasRefused("gh pr edit")
		p.check()
	})
	t.Run("the pull requests that cannot be listed fail the pending check", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.failing("gh pr list", "1")
		exits(t, f.releasebot("pending-generated"), 1)
		f.wasRefused("gh pr list")
		f.check()
	})
	t.Run("the bot branch that cannot be deleted is left by the closing run", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.failing("gh api DELETE", "1")
		exits(t, p.publish(nil), 0)
		p.wasRefused("gh api DELETE")
		p.check()
	})
}

// What the command cannot write stops the run.
func TestFilesThatCannotBeWrittenStopTheRun(t *testing.T) {
	if os.Getenv("RELEASEBOT_PYTHON_BASE") != "" {
		t.Skip("the command's own error messages")
	}
	t.Parallel()
	missing := func(f *fixture, name string) string { return filepath.Join(f.root, "missing", name) }
	t.Run("the temporary directory", func(t *testing.T) {
		f := newFixture(t)
		f.env = []string{"TMPDIR=" + missing(f, "")}
		exits(t, f.prepare(), 1)
		equal(t, len(f.commits()), 0)
	})
	t.Run("the outputs of the step", func(t *testing.T) {
		f := newFixture(t)
		exits(t, f.prepare("--github-output", missing(f, "out")), 1)
	})
	t.Run("the body of the pull request", func(t *testing.T) {
		f := newFixture(t)
		r := f.prepare("--body-file", missing(f, "body.md"))
		exits(t, r, 1)
		contains(t, r.stderr, "body.md")
	})
	t.Run("the step summary", func(t *testing.T) {
		f, _ := built(t)
		f.mainMovesOn("docs/other.md", "")
		f.env = []string{"FAIL_UPDATE=1", "GITHUB_STEP_SUMMARY=" + missing(f, "summary")}
		r := f.releasebot("refresh")
		exits(t, r, 1)
		contains(t, r.stderr, "summary")
		equal(t, strings.Contains(r.stdout, "::error::"), true)
	})
}
