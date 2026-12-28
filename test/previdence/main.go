// Command previdence writes the "PR Quality Report" comment of a pull request from the artifacts and job logs its
// workflows left.
//
//	previdence [-out report.md] [-pr N] [-dry-run]
//
// pr-evidence-summary.yaml runs it from the default branch, with the right to write comments. It never runs or unpacks
// anything of the pull request: artifacts are untrusted data, read in memory within the bounds of artifact.go. Without
// -pr it takes the pull requests of the workflow run in GITHUB_EVENT_PATH.
//
// Evidence that exists but cannot be read is named in the comment and in the log with the numbers that are missing, and
// the command then fails, after the comment is written. For a pull request from a fork it does not fail: there
// artifacts may rightly be absent or different.
package main

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
)

func main() { os.Exit(command()) }

// command is the whole program; its result is the exit code.
func command() int {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	out := flag.String("out", "pr-quality-report.md", "the report; its evidence is written beside it as .json")
	number := flag.Int("pr", 0, "the pull request (default: those of the workflow run in GITHUB_EVENT_PATH)")
	dry := flag.Bool("dry-run", false, "write the files, not the comment")
	flag.Parse()
	api, err := newREST(os.Getenv("GITHUB_REPOSITORY"), os.Getenv("GITHUB_TOKEN"))
	if err == nil {
		err = run(ctx, options{api, *out, os.Getenv("GITHUB_EVENT_PATH"), *number, *dry, os.Stdout})
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "::error::previdence:", asFailure(err))
		return 1
	}
	return 0
}

type options struct {
	api        github
	out, event string
	number     int
	dry        bool
	log        io.Writer
}

func run(ctx context.Context, o options) error {
	numbers := []int{o.number}
	if o.number == 0 {
		var err error
		if numbers, err = triggered(ctx, o.api, o.event); err != nil {
			return err
		}
	}
	incomplete := 0
	for _, n := range numbers {
		pr := &pullRequest{}
		if err := call(ctx, o.api, fmt.Sprintf("pulls/%d", n), pr); err != nil {
			return err
		}
		if pr.State != "open" {
			continue
		}
		e, published, err := publish(ctx, o, pr)
		if err != nil {
			return err
		}
		for _, u := range e.Unread {
			_, _ = fmt.Fprintf(o.log, "::%s::PR #%d: %s\n", u.level(), n, u)
		}
		fault := slices.ContainsFunc(e.Unread, func(u unread) bool { return u.Kind != expired })
		// A newer revision has its own report, and a fork's artifacts are not ours to demand.
		if published && fault && !pr.fork(o.api.repository()) {
			incomplete++
		}
	}
	if incomplete > 0 {
		return fail("missing", "evidence could not be read; the comment names the missing numbers")
	}
	return nil
}

const maxPulls = 10

// triggered is the pull requests of the workflow run that started this one.
func triggered(ctx context.Context, api github, path string) ([]int, error) {
	dir, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return nil, fail("missing", "no event file")
	}
	defer func() { _ = dir.Close() }()
	data, err := dir.ReadFile(filepath.Base(path))
	if err != nil {
		return nil, fail("missing", "no event file")
	}
	var event struct {
		Run struct {
			Event   string `json:"event"`
			HeadSHA string `json:"head_sha"`
			Pulls   []struct {
				Number int `json:"number"`
			} `json:"pull_requests"`
		} `json:"workflow_run"`
	}
	if json.Unmarshal(data, &event) != nil {
		return nil, fail("format", "the event file is malformed")
	}
	if event.Run.Event != "pull_request" {
		return nil, nil
	}
	var out []int
	for _, p := range event.Run.Pulls {
		out = append(out, p.Number)
	}
	if len(out) == 0 { // a run for a fork names none
		open, err := pages(ctx, api, "pulls?state=open", 10, func(p []pullRequest) []pullRequest { return p })
		if err != nil {
			return nil, err
		}
		for _, p := range open {
			if p.Head.SHA == event.Run.HeadSHA {
				out = append(out, p.Number)
			}
		}
	}
	return first(out, maxPulls), nil
}

// publish writes the report and its evidence to files, and the comment unless the pull request moved on meanwhile.
func publish(ctx context.Context, o options, pr *pullRequest) (e *evidence, published bool, err error) {
	e = collect(ctx, o.api, pr)
	dropMalformed(e)
	body := render(e)
	record, err := json.Marshal(e)
	if err != nil {
		return nil, false, err
	}
	if err := errors.Join(os.WriteFile(o.out, []byte(body), 0o600), os.WriteFile(o.out+".json", record, 0o600)); err != nil {
		return nil, false, fail("internal", "the report cannot be written")
	}
	pull := fmt.Sprintf("pulls/%d", pr.Number)
	var now pullRequest
	if err := call(ctx, o.api, pull, &now); err != nil {
		return nil, false, err
	}
	if !pr.same(&now) {
		return e, false, nil
	}
	if o.dry {
		return e, true, nil
	}
	comments, err := pages(ctx, o.api, fmt.Sprintf("issues/%d/comments", pr.Number), 10, func(p []issueComment) []issueComment { return p })
	if err != nil {
		return nil, false, err
	}
	answer := map[string]string{"body": shorten(body, "in the `pr-evidence-summary` artifact and the job summary of the run that wrote this comment")}
	for _, c := range comments {
		if c.User.Login == "github-actions[bot]" && strings.Contains(c.Body, marker) {
			return e, true, o.api.send(ctx, "PATCH", fmt.Sprintf("issues/comments/%d", c.ID), answer)
		}
	}
	return e, true, o.api.send(ctx, "POST", fmt.Sprintf("issues/%d/comments", pr.Number), answer)
}

// dropMalformed renders each source alone. One that holds values of the wrong kind loses its measurements; the others
// and the checks stay in the report.
func dropMalformed(e *evidence) {
	for i, s := range e.Sources {
		if s.State != "completed" {
			continue
		}
		alone := *e
		alone.Sources = []*source{s}
		if err := rendersAlone(&alone); err != nil {
			numbers := "all measurements of this source"
			for _, w := range workflows {
				if w.name == s.Name {
					numbers = w.numbers
				}
			}
			e.Sources[i] = &source{Name: s.Name, State: "error", Conclusion: s.Conclusion, URL: s.URL, objects: contentsByID{},
				Note: cmp.Or(s.Note, "Malformed evidence omitted; inspect the original CI run.")}
			e.Unread = append(e.Unread, newUnread(s.Name, "", numbers, err))
		}
	}
}

func rendersAlone(e *evidence) (err error) {
	defer func() {
		if r := recover(); r != nil {
			m, ok := r.(malformed)
			if !ok {
				panic(r)
			}
			err = m
		}
	}()
	render(e)
	return nil
}
