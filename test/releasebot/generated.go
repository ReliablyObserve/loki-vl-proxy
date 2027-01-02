package main

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The regenerate bot's pull request. The files are written by `scripts/ci/regenerate_generated.py regenerate`; this
// part commits them, keeps one pull request for them and says when it has been open too long.

const (
	generatedBranch    = "bot/regenerate-generated"
	generatedTmpBranch = generatedBranch + "-next"
	generatedTitle     = "docs: regenerate the generated reports on main"
)

// generatedAuthors are, beside the metadata authors, the workflow token's logins.
var generatedAuthors = map[string]bool{"reliablyobserve-bot": true, "github-actions[bot]": true, "app/github-actions": true}

// ownedFiles are the paths of OWNED in scripts/ci/generated_files.py, the only files this bot commits.
// TestTheBotConstantsAreTheOnesOfGeneratedFiles holds the two together.
var ownedFiles = map[string]bool{
	"README.md": true,
	"conformance/registry/generated/census.json":      true,
	"conformance/registry/generated/matrix-link.json": true,
	"conformance/registry/generated/wiring.json":      true,
	"conformance/reports/census.md":                   true,
	"conformance/reports/compatibility-matrix.md":     true,
	"conformance/reports/coverage-map.md":             true,
	"conformance/reports/gaps.md":                     true,
	"conformance/reports/parity-gaps.md":              true,
	"conformance/reports/performance.md":              true,
	"conformance/reports/roadmap.md":                  true,
	"conformance/reports/translation-map.md":          true,
	"docs/KNOWN_ISSUES.md":                            true,
	"docs/api-reference.md":                           true,
	"docs/benchmarks.md":                              true,
	"docs/compatibility-coverage.md":                  true,
	"docs/compatibility-loki.md":                      true,
	"docs/real-window-compatibility-gaps.md":          true,
	"docs/roadmap.md":                                 true,
	"website/src/data/quality-vs-loki.json":           true,
}

// openBotPRs are the open pull requests of the bot branch, from this repository, by a bot login, oldest number first.
func (b *bot) openBotPRs() ([]pullRequest, error) {
	prs, err := b.pullRequests("pr", "list", "--repo", b.slug, "--base", "main", "--head", generatedBranch, "--state",
		"open", "--json", "number,headRefName,author,isCrossRepository,createdAt")
	if err != nil {
		return nil, err
	}
	var found []pullRequest
	for _, p := range prs {
		login := p.login()
		if *p.HeadRefName == generatedBranch && !p.IsCrossRepository && (metadataAuthors[login] || generatedAuthors[login]) {
			found = append(found, p)
		}
	}
	sort.SliceStable(found, func(i, j int) bool { return *found[i].Number < *found[j].Number })
	return found, nil
}

func generatedBody(files []string, base, runURL string) string {
	listed := make([]string, len(files))
	for i, f := range files {
		listed[i] = "- `" + f + "`"
	}
	return fmt.Sprintf("The generated files below differ on main %s from what their generators write now. Pull "+
		"requests do not commit them (scripts/ci/generated_files.py); this pull request brings main back in "+
		"step, and is regenerated after every push to main until it merges.\n\n"+
		"%s\n\nGenerated twice by `scripts/ci/regenerate_generated.py regenerate` (both runs wrote the same "+
		"bytes). Run: %s\n\nInfra only: no product, release or proof checks apply.\n",
		short(base, 10), strings.Join(listed, "\n"), runURL)
}

// publishGenerated commits files on top of base on the bot branch and keeps its one pull request. Without files it
// closes an open one.
func (b *bot) publishGenerated(base string, files []string, runURL string, dryRun bool) (err error) {
	if dryRun {
		if len(files) == 0 {
			b.say("dry run: nothing to commit; close an open pull request of %s", generatedBranch)
			return nil
		}
		b.say("dry run: commit %d file(s) on %s to %s through %s, open or update the pull request, arm auto-merge",
			len(files), short(base, 10), generatedBranch, generatedTmpBranch)
		for _, f := range files {
			b.say("  %s", f)
		}
		return nil
	}
	prs, err := b.openBotPRs()
	if err != nil {
		return err
	}
	if len(files) == 0 {
		for _, p := range prs {
			b.say("main is in step: closing #%d", *p.Number)
			if err := b.closePR(*p.Number, "Main is in step with its generators; nothing left to regenerate."); err != nil {
				return err
			}
		}
		if len(prs) == 0 {
			return b.deleteBranch(generatedBranch)
		}
		return nil
	}
	sha, recreated, err := b.publishBranch(generatedBranch, base, generatedTitle, generatedTmpBranch, files)
	if err != nil {
		return err
	}
	b.say("regenerated files committed as %s on %s (main %s)", sha, generatedBranch, short(base, 10))
	number := 0
	if len(prs) > 0 && !recreated {
		number = *prs[0].Number
	}
	if number, err = b.openOrUpdate(number, filepath.Join(b.repo, ".regenerate-body.md"), generatedBody(files, base, runURL)); err != nil {
		return err
	}
	// Auto-merge merges it after the maintainer's approval and the required checks; nothing merges before that.
	armed, err := b.ghOK("pr", "merge", fmt.Sprint(number), "--repo", b.slug, "--auto", "--squash")
	if err != nil {
		return err
	}
	if !armed {
		b.say("::warning::could not arm auto-merge on #%d; enable it by hand", number)
	}
	return nil
}

// openOrUpdate gives the pull request number the body, or opens one when number is 0 or no longer open.
func (b *bot) openOrUpdate(number int, bodyFile, body string) (_ int, err error) {
	if err := os.WriteFile(bodyFile, []byte(body), 0o666); err != nil { //nolint:gosec // removed below
		return 0, err
	}
	defer func() {
		if rerr := os.Remove(bodyFile); err == nil && rerr != nil && !os.IsNotExist(rerr) {
			err = rerr
		}
	}()
	if number != 0 {
		state, err := b.prState(number)
		if err != nil {
			return 0, err
		}
		if state != "OPEN" {
			number = 0
		}
	}
	if number != 0 {
		_, err := b.gh("pr", "edit", fmt.Sprint(number), "--repo", b.slug, "--title", generatedTitle, "--body-file", bodyFile)
		return number, err
	}
	if _, err := b.gh("pr", "create", "--repo", b.slug, "--base", "main", "--head", generatedBranch, "--title",
		generatedTitle, "--body-file", bodyFile); err != nil {
		return 0, err
	}
	fresh, err := b.openBotPRs()
	if err != nil {
		return 0, err
	}
	if len(fresh) == 0 {
		return 0, commandError("no open pull request for " + generatedBranch + " after it was created")
	}
	return *fresh[len(fresh)-1].Number, nil
}

// overdue are the pull requests older than maxAgeHours at now.
func overdue(prs []pullRequest, now time.Time, maxAgeHours float64) ([]pullRequest, error) {
	var late []pullRequest
	for _, p := range prs {
		if p.CreatedAt == "" {
			continue
		}
		created, err := time.Parse(time.RFC3339, p.CreatedAt)
		if err != nil {
			return nil, err
		}
		if float64(now.Sub(created)) > maxAgeHours*float64(time.Hour) {
			late = append(late, p)
		}
	}
	return late, nil
}

func hours(h float64) string { return strconv.FormatFloat(h, 'g', 6, 64) }

func heldTooLong(p pullRequest, maxAgeHours float64) string {
	return fmt.Sprintf("#%d has held the regenerated files since %s, more than %s hours: approve and merge it "+
		"(main's generated files are stale until then)", *p.Number, p.CreatedAt, hours(maxAgeHours))
}

// pendingState says whether main's generated files are in step, waiting for the bot's pull request, or stale.
func pendingState(stale []string, prs []pullRequest, now time.Time, maxAgeHours float64) (bool, string, error) {
	if len(stale) == 0 {
		return true, "the generated files the regenerate bot owns are in step with their generators", nil
	}
	late, err := overdue(prs, now, maxAgeHours)
	if err != nil {
		return false, "", err
	}
	if len(late) > 0 {
		return false, heldTooLong(late[0], maxAgeHours), nil
	}
	if len(prs) == 0 {
		return false, fmt.Sprintf("%d generated file(s) are stale on main and no %s pull request is open: "+
			"see the last run of .github/workflows/regenerate-generated.yaml (%s)",
			len(stale), generatedBranch, strings.Join(stale, ", ")), nil
	}
	return true, fmt.Sprintf("regeneration pending: #%d holds %d generated file(s) (%s)",
		*prs[0].Number, len(stale), strings.Join(stale, ", ")), nil
}

// pending fails when the bot's pull request has been open too long, or, with the stale files of main's gate, when
// no pull request holds them.
func (b *bot) pending(pendingFiles string, now time.Time, maxAgeHours float64) (ok bool, err error) {
	if math.IsNaN(maxAgeHours) || math.IsInf(maxAgeHours, 0) {
		return false, fmt.Errorf("--max-age-hours %v is not a number of hours", maxAgeHours)
	}
	if pendingFiles != "" {
		text, err := readText(pendingFiles)
		if err != nil {
			return false, err
		}
		stale := listedLines(text)
		var prs []pullRequest
		if len(stale) > 0 {
			if prs, err = b.openBotPRs(); err != nil {
				return false, err
			}
		}
		ok, message, err := pendingState(stale, prs, now, maxAgeHours)
		if err != nil {
			return false, err
		}
		if !ok {
			message = "::error::" + message
		}
		b.say("%s", message)
		return ok, nil
	}
	prs, err := b.openBotPRs()
	if err != nil {
		return false, err
	}
	late, err := overdue(prs, now, maxAgeHours)
	if err != nil {
		return false, err
	}
	for _, p := range late {
		b.say("::error::%s", heldTooLong(p, maxAgeHours))
	}
	if len(late) == 0 {
		b.say("no regenerate pull request older than %s hours", hours(maxAgeHours))
	}
	return len(late) == 0, nil
}
