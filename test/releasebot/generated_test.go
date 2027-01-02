//go:build !race

package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

const census = "conformance/reports/census.md"

// ---- pending ----------------------------------------------------------------

func pr(number int, createdAt string) pullRequest {
	return pullRequest{Number: &number, CreatedAt: createdAt}
}

func TestPendingState(t *testing.T) {
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	state := func(t *testing.T, stale []string, prs ...pullRequest) (bool, string) {
		t.Helper()
		ok, message, err := pendingState(stale, prs, now, 24)
		if err != nil {
			t.Fatal(err)
		}
		return ok, message
	}
	t.Run("a pull request older than a day is overdue", func(t *testing.T) {
		late, err := overdue([]pullRequest{pr(1, "2026-12-11T11:59:00Z"), pr(2, "2026-12-11T12:01:00Z"),
			pr(3, "2026-12-11T12:00:00Z"), pr(4, "")}, now, 24)
		if err != nil || len(late) != 1 || *late[0].Number != 1 {
			t.Errorf("got %v %v, want #1", late, err)
		}
		if _, err := overdue([]pullRequest{pr(1, "yesterday")}, now, 24); err == nil {
			t.Error("a time that cannot be read is not an error")
		}
	})
	t.Run("no pull request is never overdue", func(t *testing.T) {
		late, err := overdue(nil, now, 24)
		if err != nil || len(late) != 0 {
			t.Errorf("got %v %v", late, err)
		}
	})
	t.Run("main in step passes without a pull request", func(t *testing.T) {
		ok, _ := state(t, nil)
		equal(t, ok, true)
	})
	t.Run("stale files held by a young bot pull request are pending", func(t *testing.T) {
		ok, message := state(t, []string{census}, pr(7, "2026-12-12T08:00:00Z"))
		equal(t, ok, true)
		equal(t, message, "regeneration pending: #7 holds 1 generated file(s) ("+census+")")
	})
	t.Run("stale files without a bot pull request fail", func(t *testing.T) {
		ok, message := state(t, []string{census, "README.md"})
		equal(t, ok, false)
		contains(t, message, "2 generated file(s) are stale on main and no bot/regenerate-generated pull request is open",
			"("+census+", README.md)")
	})
	t.Run("stale files held for more than a day fail", func(t *testing.T) {
		ok, message := state(t, []string{census}, pr(7, "2026-12-11T08:00:00Z"))
		equal(t, ok, false)
		contains(t, message, "#7 has held the regenerated files since 2026-12-11T08:00:00Z, more than 24 hours")
	})
}

func TestPendingCommand(t *testing.T) {
	botPRs := `[{"number": 7, "headRefName": "bot/regenerate-generated", "createdAt": "2026-12-11T08:00:00Z",` +
		` "author": {"login": "ReliablyObserve-Bot"}}]`
	t.Run("the cli asks nothing when main is in step", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		listing := filepath.Join(f.root, "pending.txt")
		put(t, listing, "")
		// No gh call at all: an empty list never asks GitHub.
		r := f.releasebot("pending-generated", "--pending-files", listing)
		exits(t, r, 0)
		equal(t, f.read(filepath.Join(f.dir, "trace.jsonl")), "")
		f.check()
	})
	t.Run("stale files and an old pull request fail the run", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		listing := filepath.Join(f.root, "pending.txt")
		put(t, listing, " "+census+" \r\n\nREADME.md\n")
		f.env = []string{"PR_LIST_ANSWER=" + botPRs}
		for _, args := range [][]string{
			{"pending-generated", "--now", "2026-12-12T12:00:00Z", "--pending-files", listing},
			{"pending-generated", "--now", "2026-12-12T12:00:00Z"},
			{"pending-generated", "--now", "2026-12-12T12:00:00Z", "--max-age-hours", "48"},
			{"pending-generated", "--now", "2026-12-12T12:00:00Z", "--max-age-hours", "1.5"},
		} {
			f.releasebot(args...)
		}
		f.env = []string{"PR_LIST_ANSWER=[]"}
		f.releasebot("pending-generated", "--now", "2026-12-12T12:00:00Z", "--pending-files", listing)
		f.releasebot("pending-generated", "--now", "2026-12-12T12:00:00Z")
		f.check()
		contains(t, f.transcript.String(), "exit 1", "::error::#7 has held the regenerated files since",
			"no regenerate pull request older than 48 hours", "more than 1.5 hours", "2 generated file(s) are stale on main")
	})
	t.Run("only an open pull request of the bot branch by a bot login counts", func(t *testing.T) {
		t.Parallel()
		f := newFixture(t)
		var prs []string
		for i, login := range []string{"someone", "szibis", "reliablyobserve-bot", "app/github-actions", "github-actions[bot]"} {
			for j, ref := range []string{"bot/regenerate-generated", "bot/regenerate-generated-next"} {
				for k, cross := range []string{"false", "true"} {
					prs = append(prs, fmt.Sprintf(`{"number": %d, "headRefName": %q, "isCrossRepository": %s,`+
						` "createdAt": "2026-12-11T08:00:00Z", "author": {"login": %q}}`, 1000+100*i+10*j+k, ref, cross, login))
				}
			}
		}
		f.env = []string{"PR_LIST_ANSWER=[" + strings.Join(prs, ",") + "]"}
		r := f.releasebot("pending-generated", "--now", "2026-12-12T12:00:00Z")
		exits(t, r, 1)
		equal(t, strings.Count(r.stdout, "::error::#"), 4) // the four bot and owner logins, this branch, this repository
		f.check()
	})
}

// ---- publish ----------------------------------------------------------------

type publisher struct {
	*fixture
	base string
}

func newPublisher(t *testing.T) publisher {
	t.Helper()
	f := newFixture(t)
	return publisher{f, f.git(f.work, "rev-parse", "HEAD")}
}

func (p publisher) regenerated(text string) {
	p.t.Helper()
	put(p.t, filepath.Join(p.work, census), text)
}

func (p publisher) publish(files []string, extra ...string) result {
	p.t.Helper()
	listing := filepath.Join(p.root, "changed.txt")
	put(p.t, listing, strings.Join(files, "\n"))
	return p.releasebot(append([]string{"publish-generated", "--root", p.work, "--base", p.base, "--changed-from", listing,
		"--run-url", "https://example.invalid/run/1"}, extra...)...)
}

func (p publisher) count(op string) (n int) {
	p.t.Helper()
	for _, name := range p.opNames() {
		if name == op {
			n++
		}
	}
	return n
}

func TestPublishGenerated(t *testing.T) {
	t.Run("a change opens one pull request with auto merge", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.regenerated("census 2\n")
		exits(t, p.publish([]string{census}), 0)
		commits := p.commits()
		equal(t, len(commits), 1)
		equal(t, commits[0].Branch, "bot/regenerate-generated-next")
		equal(t, commits[0].Base, p.base)
		list(t, commits[0].Files, census)
		equal(t, p.show("bot/regenerate-generated", census), "census 2")
		equal(t, p.count("create"), 1)
		names := p.opNames()
		equal(t, names[len(names)-1], "merge")
		equal(t, len(p.openNumbers()), 1)
		equal(t, p.git(p.work, "status", "--porcelain", "--", ".regenerate-body.md"), "")
		p.check()
	})
	t.Run("a second change moves the branch and keeps the pull request", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.regenerated("census 2\n")
		exits(t, p.publish([]string{census}), 0)
		first := p.openNumbers()
		p.regenerated("census 3\n")
		exits(t, p.publish([]string{census}), 0)
		list(t, p.openNumbers(), first...)
		equal(t, p.count("create"), 1)
		equal(t, p.count("edit"), 1)
		equal(t, p.count("patch"), 1) // the branch moved in one step
		equal(t, p.show("bot/regenerate-generated", census), "census 3")
		p.check()
	})
	t.Run("main in step closes the open pull request", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.regenerated("census 2\n")
		exits(t, p.publish([]string{census}), 0)
		number := p.openNumbers()
		equal(t, len(number), 1)
		exits(t, p.publish(nil), 0)
		equal(t, len(p.closed()), 1)
		equal(t, len(p.openNumbers()), 0)
		exits(t, p.publish(nil), 0) // nothing open: the branch is deleted
		p.check()
	})
	t.Run("a refused move recreates the branch and opens a new pull request", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.regenerated("census 2\n")
		exits(t, p.publish([]string{census}), 0)
		first := p.openNumbers()
		p.env = []string{"FAIL_PATCH=1", "FAIL_AUTO_MERGE=1"}
		p.regenerated("census 3\n")
		r := p.publish([]string{census})
		exits(t, r, 0)
		second := p.openNumbers()
		equal(t, len(second), 1)
		if len(first) != 1 || len(second) != 1 || first[0] == second[0] {
			t.Errorf("open before %v, after %v", first, second)
		}
		contains(t, r.stdout, "could not be moved", "::warning::could not arm auto-merge on #")
		p.check()
	})
	t.Run("a pull request closed since it was listed is replaced", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.regenerated("census 2\n")
		exits(t, p.publish([]string{census}), 0)
		p.env = []string{"FAIL_VIEW_STATE=MERGED"}
		p.regenerated("census 3\n")
		exits(t, p.publish([]string{census}), 0)
		equal(t, p.count("create"), 2)
		equal(t, p.count("edit"), 0)
		p.check()
	})
	t.Run("a pull request that does not show up fails the run", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.env = []string{"FAIL_CREATE_LOST=1"}
		p.regenerated("census 2\n")
		r := p.publish([]string{census})
		exits(t, r, 1)
		contains(t, r.stderr, "no open pull request for bot/regenerate-generated after it was created")
		equal(t, p.count("merge"), 0)
		equal(t, p.git(p.work, "status", "--porcelain", "--", ".regenerate-body.md"), "")
		p.check()
	})
	t.Run("a dry run calls nothing", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.regenerated("census 2\n")
		exits(t, p.publish([]string{census}, "--dry-run"), 0)
		exits(t, p.publish(nil, "--dry-run"), 0)
		equal(t, p.read(filepath.Join(p.dir, "trace.jsonl")), "")
		equal(t, len(p.commits()), 0)
		p.check()
	})
	t.Run("the cli refuses a file the bot does not own", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		for _, files := range [][]string{
			{"internal/proxy/a.go"}, {census, ".github/workflows/ci.yaml"}, {"../" + census}, {"./" + census},
			{census + "\u2028go.mod"},
		} {
			r := p.publish(files)
			exits(t, r, 1)
			contains(t, r.stdout, "::error::not generated files the bot owns: ")
		}
		equal(t, len(p.commits()), 0)
		equal(t, p.read(filepath.Join(p.dir, "trace.jsonl")), "")
		p.check()
	})
	t.Run("without the bot token nothing is published", func(t *testing.T) {
		t.Parallel()
		p := newPublisher(t)
		p.env = []string{"GH_TOKEN="}
		exits(t, p.publish([]string{census}), 1)
		exits(t, p.publish(nil), 0)
		equal(t, p.read(filepath.Join(p.dir, "trace.jsonl")), "")
		p.check()
	})
}

// The owned files and the bot's names are also in scripts/ci/generated_files.py, which the regeneration, the
// conformance gate and the pull request check read. The two must not differ.
func TestTheBotConstantsAreTheOnesOfGeneratedFiles(t *testing.T) {
	raw := (&fixture{t: t}).run(scriptDir, "", "python3", "-B", "-c", "import json, generated_files as g\n"+
		"print(json.dumps({'branch': g.BOT_BRANCH, 'authors': sorted(g.BOT_AUTHORS), 'owned': g.owned_paths()}))")
	var python struct {
		Branch  string   `json:"branch"`
		Authors []string `json:"authors"`
		Owned   []string `json:"owned"`
	}
	if err := json.Unmarshal([]byte(raw), &python); err != nil {
		t.Fatal(err)
	}
	keys := func(m map[string]bool) (out []string) {
		for k := range m {
			out = append(out, k)
		}
		sort.Strings(out)
		return out
	}
	equal(t, generatedBranch, python.Branch)
	list(t, keys(generatedAuthors), python.Authors...)
	list(t, keys(ownedFiles), python.Owned...)
}

func TestCommandLine(t *testing.T) {
	for _, args := range [][]string{
		nil, {"nothing"}, {"prepare"}, {"--repo"}, {"prepare", "--version", "1.2.3", "extra"}, {"refresh", "--version", "1.2.3"},
		{"publish-generated", "--base", "x"}, {"publish-generated", "--changed-from", "x"}, {"pending-generated", "--max-age-hours", "day"},
		{"prepare", "--repo", ".", "--version", "1.2.3"},
	} {
		var out, errOut strings.Builder
		if code := cli(args, os.Environ(), &out, &errOut); code != 2 || out.Len() != 0 {
			t.Errorf("%q: exit %d, stdout %q, want 2 and nothing", args, code, out.String())
		}
	}
	for _, args := range [][]string{{"pending-generated", "--now", "yesterday"}, {"pending-generated", "--max-age-hours", "Inf"},
		{"publish-generated", "--base", "x", "--changed-from", filepath.Join(t.TempDir(), "missing")}} {
		var out, errOut strings.Builder
		if code := cli(args, os.Environ(), &out, &errOut); code != 1 {
			t.Errorf("%q: exit %d, want 1", args, code)
		}
	}
}
