//go:build !race

package main

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

const branch = "release/metadata-v2.62.1"

func contains(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if !strings.Contains(text, part) {
			t.Errorf("missing %q in:\n%s", part, text)
		}
	}
}

func equal[T comparable](t *testing.T, got, want T) {
	t.Helper()
	if got != want {
		t.Errorf("got %v, want %v", got, want)
	}
}

func list[T comparable](t *testing.T, got []T, want ...T) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("got %v, want %v", got, want)
		return
	}
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("got %v, want %v", got, want)
			return
		}
	}
}

// exits fails the test unless the run ended with status code.
func exits(t *testing.T, r result, code int) {
	t.Helper()
	if r.code != code {
		t.Fatalf("exit %d, want %d\nstdout:\n%s\nstderr:\n%s", r.code, code, r.stdout, r.stderr)
	}
}

// put writes a file of a test, making its directory.
func put(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

// prepare runs `prepare` for v2.62.1.
func (f *fixture) prepare(extra ...string) result {
	f.t.Helper()
	return f.releasebot(append([]string{"prepare", "--version", "2.62.1"}, extra...)...)
}

// built is a fixture whose metadata branch and pull requests exist.
func built(t *testing.T, older ...string) (*fixture, string) {
	t.Helper()
	f := preparedFixture(t, append(older, "2.62.1")...)
	if err := os.Remove(filepath.Join(f.dir, "gh.jsonl")); err != nil {
		t.Fatal(err)
	}
	return f, f.rev(branch)
}

// writes are the calls that change a branch or reopen or open a pull request.
func (f *fixture) writes() (writes []string) {
	f.t.Helper()
	for _, op := range f.opNames() {
		switch op {
		case "update", "patch", "delete", "post", "reopen", "create":
			writes = append(writes, op)
		}
	}
	return writes
}

func (f *fixture) mainMovesOn(path, entry string) {
	f.t.Helper()
	f.commit("fix: c (#3)", path, entry)
	f.push()
}

func (f *fixture) aNewEntryOnMain() { f.t.Helper(); f.mainMovesOn("internal/proxy/c.go", "- C.") }

// under is the part of the CHANGELOG above and below the heading of version.
func under(t *testing.T, changelog, version string) (before, after string) {
	t.Helper()
	before, after, ok := strings.Cut(changelog, "## ["+version+"]")
	if !ok {
		t.Fatalf("no [%s] section in:\n%s", version, changelog)
	}
	return before, after
}

// ---- prepare ----------------------------------------------------------------

func TestPrepare(t *testing.T) {
	t.Run("entries merged after the tag stay in unreleased", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		r := f.prepare("--tests", "321", "--coverage", "81.5", "--lines", "12345",
			"--github-output", filepath.Join(f.root, "github-output"), "--body-file", filepath.Join(f.root, "body.md"))
		exits(t, r, 0)
		changelog := f.show(branch, "CHANGELOG.md")
		contains(t, changelog, "## [2.62.1] - 2026-11-03\n\n### Fixed\n\n- A.\n")
		before, after := under(t, changelog, "2.62.1")
		equal(t, strings.Count(before, "- B."), 1) // B is still under [Unreleased]
		equal(t, strings.Count(after, "- B."), 0)
		contains(t, f.show(branch, chartFile), "version: 2.62.1")
		contains(t, f.show(branch, "README.md"), "321%20passed")
		contains(t, f.read(filepath.Join(f.root, "github-output")),
			"has_changes=true\nbranch="+branch+"\nbody_file="+filepath.Join(f.root, "body.md")+"\n")
		f.check()
	})
	t.Run("the branch is made on the current main not the tagged commit", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		exits(t, f.prepare(), 0)
		commits := f.commits()
		equal(t, len(commits), 1)
		equal(t, commits[0].Base, f.rev("main"))
		if commits[0].Base == f.git(f.work, "rev-parse", "v2.62.1") {
			t.Error("the branch is on the tagged commit")
		}
		f.check()
	})
	t.Run("main moving while the job runs makes it generate again", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.env = []string{"MOVE_ONCE=" + f.mover()}
		r := f.prepare()
		exits(t, r, 0)
		commits := f.commits()
		equal(t, len(commits), 2)
		if commits[0].Base == commits[1].Base {
			t.Error("the second attempt is on the old main")
		}
		equal(t, commits[1].Base, f.rev("main"))
		// the branch tip is the second one, one commit on top of the new main
		equal(t, f.rev(branch), commits[1].Commit)
		equal(t, f.rev(branch+"^"), commits[1].Base)
		contains(t, r.stdout, "main moved while the branch was built; regenerating from the new main")
		f.check()
	})
	t.Run("main that never stops moving ends on the third branch", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.env = []string{"MOVE_ALWAYS=" + f.mover()}
		r := f.prepare()
		exits(t, r, 0)
		equal(t, len(f.commits()), 3)
		contains(t, r.stdout, "::warning::main kept moving; the refresh job will bring the branch up to date")
		f.check()
	})
	t.Run("a failure after a branch was pushed keeps the branch and its pull request", func(t *testing.T) {
		t.Parallel()
		// Main moves, the second attempt cannot commit: the first branch stays, and the step opens its pull
		// request (the refresh job fixes the rest).
		f := newFixture(t)
		f.env = []string{"MOVE_ONCE=" + f.mover(), "FAIL_AFTER=1"}
		r := f.prepare("--github-output", filepath.Join(f.root, "github-output"))
		exits(t, r, 0)
		equal(t, len(f.commits()), 1)
		equal(t, f.rev(branch), f.commits()[0].Commit)
		contains(t, r.stdout, "::warning::regenerating the release metadata failed (", "commit refused); keeping the branch as pushed")
		contains(t, f.read(filepath.Join(f.root, "github-output")), "has_changes=true\n")
		f.check()
	})
	t.Run("a failure before any branch was pushed is an error", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.env = []string{"FAIL_AFTER=0"}
		r := f.prepare("--github-output", filepath.Join(f.root, "github-output"))
		exits(t, r, 1)
		contains(t, r.stderr, "failed: commit refused")
		equal(t, f.read(filepath.Join(f.root, "github-output")), "")
		f.check()
	})
	t.Run("an entry edited after the tag moves once and the pull request says so", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.write("CHANGELOG.md", strings.Replace(f.read(filepath.Join(f.main, "CHANGELOG.md")), "- A.",
			"- A.\n  - a detail added after the tag", 1))
		f.commit("docs(changelog): detail", "", "")
		f.push()
		body := filepath.Join(f.root, "body.md")
		r := f.prepare("--body-file", body)
		exits(t, r, 0)
		changelog := f.show(branch, "CHANGELOG.md")
		equal(t, strings.Count(changelog, "- A.\n"), 1)
		before, after := under(t, changelog, "2.62.1")
		section, _ := under(t, after, "2.62.0")
		contains(t, section, "a detail added after the tag")
		equal(t, strings.Count(before, "a detail added after the tag"), 0)
		contains(t, f.read(body), "reworded or extended")
		contains(t, r.stdout, "::warning::v2.62.1:")
		f.check()
	})
	t.Run("nothing to do when main already has the release", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.mergeMetadata("2.62.1")
		f.push()
		r := f.prepare("--github-output", filepath.Join(f.root, "github-output"))
		exits(t, r, 0)
		equal(t, len(f.commits()), 0)
		contains(t, f.read(filepath.Join(f.root, "github-output")), "has_changes=false\n")
		f.check()
	})
	t.Run("a version that is not MAJOR.MINOR.PATCH is refused before anything runs", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		for _, version := range []string{"2.62", "v2.62.1", "2.62.1-rc1", "2.62.1; id", "", "release/metadata-v2.62.1"} {
			r := f.releasebot("prepare", "--version", version)
			exits(t, r, 1)
			contains(t, r.stderr, "::error::release version '"+version+"' is not MAJOR.MINOR.PATCH")
		}
		equal(t, len(f.commits()), 0)
		f.check()
	})
	t.Run("without a token nothing runs", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		var out, errOut strings.Builder
		code := f.invoke([]string{"prepare", "--version", "2.62.1"}, append(cleanEnv(), "GITHUB_REPOSITORY=o/r"), &out, &errOut)
		equal(t, code, 1)
		contains(t, errOut.String(), "GH_TOKEN")
		equal(t, len(f.commits()), 0)
	})
}

// ---- refresh ----------------------------------------------------------------

func TestRefresh(t *testing.T) {
	t.Run("a branch behind main is regenerated and older pull requests close", func(t *testing.T) {
		t.Parallel()
		f, _ := built(t, "2.62.0")
		f.aNewEntryOnMain() // a new [Unreleased] entry: the CHANGELOG the branch holds is stale
		exits(t, f.releasebot("refresh"), 0)
		list(t, f.closed(), "100")
		equal(t, len(f.commits()), 2)
		before, after := under(t, f.show(branch, "CHANGELOG.md"), "2.62.1")
		equal(t, strings.Count(before, "- C."), 1)
		equal(t, strings.Count(after, "- C."), 0)
		// the badge numbers from the release run survive the regeneration
		contains(t, f.show(branch, "README.md"), "7%20passed")
		equal(t, f.state(101), "OPEN")
		f.check()
	})
	t.Run("the pull request branch never goes through the tip of main", func(t *testing.T) {
		t.Parallel()
		f := preparedFixture(t, "2.62.1")
		f.aNewEntryOnMain()
		exits(t, f.releasebot("refresh"), 0)
		tips := map[string]bool{f.rev("main"): true}
		for _, c := range f.commits() {
			tips[c.Base] = true
		}
		moves := 0
		for _, op := range f.ops() {
			if b, _ := op["branch"].(string); strings.HasPrefix(b, "release/metadata-v") {
				moves++
				if sha, _ := op["sha"].(string); tips[sha] {
					t.Errorf("%v sets the branch to a tip of main", op)
				}
			}
		}
		if moves == 0 {
			t.Error("the branch never moved")
		}
		// the commit was built on a temporary branch, which is gone
		equal(t, f.git(f.bare, "branch", "--list", "release/metadata-tmp-*"), "")
		f.check()
	})
	t.Run("a refused move recreates the branch and the pull request stays open", func(t *testing.T) {
		t.Parallel()
		f := preparedFixture(t, "2.62.1")
		f.aNewEntryOnMain()
		f.env = []string{"FAIL_PATCH=1"}
		r := f.releasebot("refresh")
		exits(t, r, 0)
		equal(t, f.state(100), "OPEN")
		ops := strings.Join(f.opNames(), " ")
		contains(t, ops, "reopen", "merge") // auto-merge armed again
		contains(t, r.stdout, "could not be moved; deleting it and creating it again", "::warning::#100 is CLOSED; reopening it")
		commits := f.commits()
		equal(t, f.rev(branch), commits[len(commits)-1].Commit)
		f.check()
	})
	t.Run("a pull request that cannot be brought back fails loudly", func(t *testing.T) {
		t.Parallel()
		f := preparedFixture(t, "2.62.1")
		f.aNewEntryOnMain()
		f.env = []string{"FAIL_PATCH=1", "STUCK_CLOSED=1"}
		r := f.releasebot("refresh")
		exits(t, r, 1)
		contains(t, r.stderr, "gh pr create")
		f.check()
	})
	t.Run("a pull request that does not reopen is opened again", func(t *testing.T) {
		t.Parallel()
		f := preparedFixture(t, "2.62.1")
		f.aNewEntryOnMain()
		f.env = []string{"FAIL_PATCH=1", "FAIL_REOPEN=1"}
		r := f.releasebot("refresh")
		exits(t, r, 0)
		open := f.openNumbers()
		if len(open) != 1 || open[0] == 100 {
			t.Fatalf("open pull requests %v, want one new one", open)
		}
		contains(t, strings.Join(f.opNames(), " "), "create", "merge")
		contains(t, r.stdout, "#"+strconv.Itoa(open[0])+": regenerated "+branch)
		f.check()
	})
	t.Run("a pull request that is opened but does not show up fails loudly", func(t *testing.T) {
		t.Parallel()
		f := preparedFixture(t, "2.62.0", "2.62.1")
		f.aNewEntryOnMain()
		f.env = []string{"FAIL_PATCH=1", "FAIL_REOPEN=1", "FAIL_CREATE_LOST=1"}
		r := f.releasebot("refresh")
		exits(t, r, 1)
		contains(t, r.stderr, "the pull request for "+branch+" could not be reopened or opened again")
		list(t, f.openNumbers(), 100) // the older one stays open
		f.check()
	})
	t.Run("a regenerated pull request that stays gets the new notes", func(t *testing.T) {
		t.Parallel()
		f := preparedFixture(t, "2.62.1")
		f.write("CHANGELOG.md", strings.Replace(f.read(filepath.Join(f.main, "CHANGELOG.md")), "- A.",
			"- A.\n  - a detail added after the tag", 1))
		f.commit("docs(changelog): detail", "", "")
		f.push()
		r := f.releasebot("refresh")
		exits(t, r, 0)
		contains(t, strings.Join(f.opNames(), " "), "edit")
		f.check()
	})
	t.Run("of two pull requests of one version the later number is the newest", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.openPR("szibis", false, branch)
		f.openPR("reliablyobserve-bot", false, branch)
		f.git(f.bare, "branch", branch, "main")
		r := f.releasebot("refresh")
		exits(t, r, 0)
		contains(t, r.stdout, "#101: regenerated "+branch)
		list(t, f.closed(), "100")
		f.check()
	})
	t.Run("a branch that holds what main needs but is behind gets main merged in", func(t *testing.T) {
		t.Parallel()
		// The owner re-signed the commit; main moved on in files the metadata does not touch.
		f, head := built(t)
		f.mainMovesOn("docs/other.md", "")
		main := f.rev("main")
		exits(t, f.releasebot("refresh"), 0)
		ops := f.ops()
		equal(t, len(ops), 1)
		equal(t, ops[0]["op"], any("update"))
		equal(t, ops[0]["number"], any("100"))
		equal(t, ops[0]["expected"], any(head))
		// a merge on top of the existing commit, not a rewrite
		equal(t, f.git(f.bare, "log", "-1", "--format=%P", branch), head+" "+main)
		equal(t, len(f.commits()), 1)
		equal(t, len(f.closed()), 0)
		// up to date now: the next run touches nothing
		exits(t, f.releasebot("refresh"), 0)
		list(t, f.writes(), "update")
		f.check()
	})
	t.Run("a branch that is up to date is left alone", func(t *testing.T) {
		t.Parallel()
		f, head := built(t)
		exits(t, f.releasebot("refresh"), 0)
		equal(t, len(f.ops()), 0)
		equal(t, f.rev(branch), head)
		f.check()
	})
	t.Run("a branch whose merge with main would conflict is regenerated", func(t *testing.T) {
		t.Parallel()
		// main edits a badge line: the branch's files are still the ones to have (it keeps its own badges), but
		// merging main into it conflicts.
		f, _ := built(t)
		f.write("README.md", strings.Replace(f.read(filepath.Join(f.main, "README.md")), "tests-1%20passed", "tests-2%20passed", 1))
		f.mainMovesOn("docs/other.md", "")
		r := f.releasebot("refresh")
		exits(t, r, 0)
		for _, op := range f.writes() {
			if op == "update" {
				t.Error("main was merged into the branch")
			}
		}
		commits := f.commits()
		equal(t, len(commits), 2)
		equal(t, commits[1].Base, f.rev("main"))
		contains(t, f.show(branch, "README.md"), "7%20passed")
		contains(t, r.stdout, "would not keep it")
		f.check()
	})
	t.Run("a refused update fails loudly without rewriting the branch", func(t *testing.T) {
		t.Parallel()
		f, head := built(t, "2.62.0")
		f.mainMovesOn("docs/other.md", "")
		summary := filepath.Join(f.root, "summary.md")
		f.env = []string{"FAIL_UPDATE=1", "GITHUB_STEP_SUMMARY=" + summary}
		r := f.releasebot("refresh")
		exits(t, r, 1)
		contains(t, r.stderr, "could not be updated")
		contains(t, r.stdout, "::error::#101 ("+branch+") is behind main", "HTTP 422")
		contains(t, f.read(summary), "Release metadata: #101", "could not be updated", "(second line)\n")
		list(t, f.closed(), "100") // the superseded one is closed all the same
		equal(t, f.rev(branch), head)
		equal(t, len(f.commits()), 1)
		f.check()
	})
	t.Run("a pull request whose content main already has is closed", func(t *testing.T) {
		t.Parallel()
		f := preparedFixture(t, "2.62.1")
		// the pull request merged: its files are on main
		f.write("README.md", f.show(branch, "README.md")+"\n")
		f.mergeMetadata("2.62.1")
		f.push()
		exits(t, f.releasebot("refresh"), 0)
		list(t, f.closed(), "100")
		equal(t, len(f.commits()), 1)
		f.check()
	})
	t.Run("only pull requests of the bot or the owner from this repository count", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		for _, login := range []string{"someone-else", "reliablyobserve-bot[bot]", "szİbis", "github-actions[bot]"} {
			f.openPR(login, false, branch)
		}
		f.openPR("szibis", true, branch)
		for _, other := range []string{"release/metadata-v2.62.1-rc1", "release/metadata-v2.62", "x/release/metadata-v2.62.1",
			"release/metadata-tmp-2.62.1"} {
			f.openPR("szibis", false, other)
		}
		r := f.releasebot("refresh")
		exits(t, r, 0)
		equal(t, r.stdout, "no open release metadata pull request\n")
		equal(t, len(f.commits()), 0)
		equal(t, len(f.closed()), 0)
		f.check()
		// The bot's login counts in any case.
		f.openPR("ReliablyObserve-Bot", false, branch)
		f.git(f.bare, "branch", branch, "main")
		last := readPRs(f.dir)
		exits(t, f.releasebot("refresh"), 0)
		equal(t, f.commits()[0].Branch, "release/metadata-tmp-2.62.1")
		equal(t, f.state(last[len(last)-1].Number), "OPEN")
	})
	t.Run("the newest is chosen by version numbers and leading zeros do not count", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.openPR("szibis", false, "release/metadata-v2.9.0", "release/metadata-v02.062.001", "release/metadata-v2.62.0")
		f.git(f.bare, "branch", "release/metadata-v02.062.001", "main")
		r := f.releasebot("refresh")
		exits(t, r, 0)
		contains(t, r.stdout, "#101: regenerated release/metadata-v02.062.001")
		equal(t, f.commits()[0].Branch, "release/metadata-tmp-2.62.1")
		list(t, f.closed(), "100", "102")
		f.check()
	})
	t.Run("older pull requests stay open when the newest cannot be regenerated", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		f.prs("2.62.1", "2.99.0")
		// The newest pull request's branch is gone, then present: v2.99.0 has no tag, so the CHANGELOG move
		// cannot be made.
		r := f.releasebot("refresh")
		exits(t, r, 1)
		contains(t, r.stderr, "couldn't find remote ref release/metadata-v2.99.0")
		f.git(f.bare, "branch", "release/metadata-v2.99.0", "main")
		r = f.releasebot("refresh")
		exits(t, r, 1)
		contains(t, r.stderr, "tag v2.99.0 not found")
		equal(t, len(f.closed()), 0)
		f.check()
	})
	t.Run("no open pull request is a no-op", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		exits(t, f.releasebot("refresh"), 0)
		equal(t, len(f.commits()), 0)
		f.check()
	})
	t.Run("an answer of gh that cannot be read stops the run", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		for _, answer := range []string{`not json`, `{"number": 1}`, `[{"number": 1}]`, `[{"headRefName": "release/metadata-v2.62.1", "author": {"login": "szibis"}}]`} {
			f.env = []string{"PR_LIST_ANSWER=" + answer}
			exits(t, f.releasebot("refresh"), 1)
		}
		for _, answer := range []string{`null`, `[]`, ``, `[{"number": 1, "headRefName": "x", "author": null}]`} {
			f.env = []string{"PR_LIST_ANSWER=" + answer}
			exits(t, f.releasebot("refresh"), 0)
		}
		equal(t, len(f.commits()), 0)
		f.check()
	})
	t.Run("a branch README with other line ends gives its badges", func(t *testing.T) {
		t.Parallel()
		f, _ := built(t)
		// The branch's README is rewritten with CRLF ends, as an editor on the owner's machine may leave it.
		f.git(f.work, "fetch", "-q", "origin", branch)
		f.git(f.work, "checkout", "-qf", "--detach", "FETCH_HEAD")
		readme := filepath.Join(f.work, "README.md")
		put(t, readme, strings.ReplaceAll(f.read(readme), "\n", "\r\n"))
		f.git(f.work, "commit", "-q", "-am", "docs: line ends")
		f.git(f.work, "push", "-q", "origin", "HEAD:"+branch)
		f.aNewEntryOnMain()
		exits(t, f.releasebot("refresh"), 0)
		contains(t, f.show(branch, "README.md"), "7%20passed")
		equal(t, strings.Contains(f.show(branch, "README.md"), "\r"), false)
		f.check()
	})
	t.Run("a README that is not text stops the run", func(t *testing.T) {
		t.Parallel()
		f, head := built(t)
		f.write("README.md", f.read(filepath.Join(f.main, "README.md"))+"\xff\n")
		f.mainMovesOn("docs/other.md", "")
		r := f.releasebot("refresh")
		exits(t, r, 1)
		equal(t, f.rev(branch), head)
		equal(t, len(f.closed()), 0)
		f.check()
	})
}

// The Python regex also read other decimal digits (release/metadata-v٢.62.1); the bot writes ASCII, and only
// that is read now.
func TestABranchNameWithOtherDigitsIsNotAMetadataBranch(t *testing.T) {
	if os.Getenv("RELEASEBOT_PYTHON_BASE") != "" {
		t.Skip("a deliberate difference from the Python script")
	}
	f := newFixture(t)
	f.openPR("szibis", false, "release/metadata-v٢.62.1")
	r := f.releasebot("refresh")
	exits(t, r, 0)
	equal(t, r.stdout, "no open release metadata pull request\n")
}

func TestOnlyTheBadgeLinesAreCopied(t *testing.T) {
	src := "[![Tests](a)](#t)\n[![Coverage](b)](#t)\n[![Lines of Code](c)](u)\nother\n"
	dst := "x\n[![Tests](old)](#t)\ny\n[![Lines of Code](older)](u)\n"
	equal(t, copyBadges(src, dst), "x\n[![Tests](a)](#t)\ny\n[![Lines of Code](c)](u)\n")
}
