package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

// metadataFiles are the files a release metadata update rewrites.
var metadataFiles = []string{"CHANGELOG.md", "README.md", "docs/observability.md", "charts/loki-vl-proxy/Chart.yaml"}

var (
	metadataBranchRE = regexp.MustCompile(`^release/metadata-v([0-9]+)\.([0-9]+)\.([0-9]+)$`)
	versionRE        = regexp.MustCompile(`^[0-9]+\.[0-9]+\.[0-9]+$`)
)

var badgePrefixes = []string{"[![Tests](", "[![Coverage](", "[![Lines of Code](", "[![Lines]("}

// metadataAuthors are the logins release-pr-validation accepts as the author of these pull requests.
var metadataAuthors = map[string]bool{"reliablyobserve-bot": true, "szibis": true}

// prepareAttempts bounds how often prepare generates again while main keeps moving.
const prepareAttempts = 3

func metadataBranch(version string) string { return "release/metadata-v" + version }

func metadataTitle(version string) string { return "docs: sync release metadata for v" + version }

// copyBadges puts the Tests/Coverage/Lines badge lines of source into target.
func copyBadges(source, target string) string {
	wanted := map[string]string{}
	for _, line := range strings.Split(source, "\n") {
		for _, prefix := range badgePrefixes {
			if _, seen := wanted[prefix]; !seen && strings.HasPrefix(line, prefix) {
				wanted[prefix] = line
			}
		}
	}
	lines := strings.Split(target, "\n")
	for i, line := range lines {
		for _, prefix := range badgePrefixes { // no line starts with two of them
			if replacement, ok := wanted[prefix]; ok && strings.HasPrefix(line, prefix) {
				lines[i] = replacement
				break
			}
		}
	}
	return strings.Join(lines, "\n")
}

func metadataBody(version string, warnings []string) string {
	lines := []string{
		"Sync release metadata files for v" + version + " after the automated release:",
		"",
		"- CHANGELOG: the entries the tags shipped move into their sections; entries added since stay in Unreleased",
		"- Helm chart version and appVersion",
		"- README release badges",
	}
	if len(warnings) > 0 {
		lines = append(lines, "", "Entries that needed a decision (check the CHANGELOG sections before merging):", "")
		for _, w := range warnings {
			lines = append(lines, "- "+w)
		}
	}
	return strings.Join(lines, "\n") + "\n"
}

// changedFiles are the metadata files that differ in the working tree.
func (b *bot) changedFiles() ([]string, error) {
	out, err := b.git(append([]string{"diff", "--name-only", "--"}, metadataFiles...)...)
	return nonEmptyLines(out), err
}

// generate rewrites the metadata files in the working tree with the script of the checked out commit and returns
// the changed files and the entries that needed a decision.
func (b *bot) generate(version, tests, coverage, codeLines string) (files, warnings []string, err error) {
	warn, err := os.CreateTemp(b.getenv("TMPDIR"), "*.warnings")
	if err != nil {
		return nil, nil, err
	}
	name := warn.Name()
	defer func() { _ = os.Remove(name) }()
	if err := warn.Close(); err != nil {
		return nil, nil, err
	}
	if _, err := b.output(b.repo, []string{"RELEASE_WARNINGS_FILE=" + name}, "bash",
		filepath.Join(b.scripts, "sync_release_metadata.sh"), version, "", tests, coverage, codeLines, ".", b.slug); err != nil {
		return nil, nil, err
	}
	text, err := readText(name)
	if err != nil {
		return nil, nil, err
	}
	files, err = b.changedFiles()
	return files, nonEmptyLines(text), err
}

func (b *bot) fetchMain() (string, error) {
	if _, err := b.gitAsBot("fetch", "--force", "--tags", "origin", "main"); err != nil {
		return "", err
	}
	return b.git("rev-parse", "origin/main")
}

// ---- prepare ---------------------------------------------------------------

// prepare generates the metadata of version against main, publishes it as its branch, and generates again while
// main moves under it. changes is true when the branch was pushed.
func (b *bot) prepare(version, tests, coverage, codeLines, bodyOut string) (changes bool, branch string, err error) {
	branch = metadataBranch(version)
	pushed := false
	// failed keeps a branch an earlier attempt pushed, so its pull request is opened and the refresh job brings
	// it up to date.
	failed := func(err error) (bool, string, error) {
		var refused commandError
		if pushed && errors.As(err, &refused) {
			b.say("::warning::regenerating the release metadata failed (%s); keeping the branch as pushed", refused)
			return true, branch, nil
		}
		return false, branch, err
	}
	for attempt := 1; attempt <= prepareAttempts; attempt++ {
		base, err := b.fetchMain()
		if err != nil {
			return failed(err)
		}
		if _, err := b.git("reset", "--hard", "-q", base); err != nil {
			return failed(err)
		}
		files, warnings, err := b.generate(version, tests, coverage, codeLines)
		if err != nil {
			return failed(err)
		}
		if len(files) == 0 {
			b.say("release metadata for v%s is already on main %s", version, short(base, 8))
			return pushed, branch, nil
		}
		for _, w := range warnings {
			b.say("::warning::%s", w)
		}
		sha, _, err := b.publishBranch(branch, base, metadataTitle(version), "release/metadata-tmp-"+version, files)
		if err != nil {
			return failed(err)
		}
		pushed = true
		b.say("release metadata commit %s on %s, on main %s (attempt %d)", sha, branch, short(base, 8), attempt)
		if bodyOut != "" {
			if err := os.WriteFile(bodyOut, []byte(metadataBody(version, warnings)), 0o666); err != nil { //nolint:gosec
				return failed(err)
			}
		}
		now, err := b.fetchMain()
		if err != nil {
			return failed(err)
		}
		if now == base {
			return true, branch, nil
		}
		b.say("main moved while the branch was built; regenerating from the new main")
	}
	b.say("::warning::main kept moving; the refresh job will bring the branch up to date")
	return true, branch, nil
}

// ---- refresh ---------------------------------------------------------------

type metadataPR struct {
	version [3]string // MAJOR, MINOR, PATCH without leading zeros
	number  int
	branch  string
}

// before orders by version, then number, then branch.
func (p metadataPR) before(q metadataPR) bool {
	for i := range p.version {
		if a, c := p.version[i], q.version[i]; a != c {
			if len(a) != len(c) {
				return len(a) < len(c)
			}
			return a < c
		}
	}
	if p.number != q.number {
		return p.number < q.number
	}
	return p.branch < q.branch
}

// openMetadataPRs are the open metadata pull requests of the bot or the owner, from this repository, oldest first.
func (b *bot) openMetadataPRs() ([]metadataPR, error) {
	prs, err := b.pullRequests("pr", "list", "--repo", b.slug, "--base", "main", "--state", "open", "--limit", "100",
		"--json", "number,headRefName,author,isCrossRepository")
	if err != nil {
		return nil, err
	}
	var found []metadataPR
	for _, p := range prs {
		match := metadataBranchRE.FindStringSubmatch(*p.HeadRefName)
		if match == nil || p.IsCrossRepository || !metadataAuthors[p.login()] {
			continue
		}
		pr := metadataPR{number: *p.Number, branch: *p.HeadRefName}
		for i, part := range match[1:] {
			if pr.version[i] = strings.TrimLeft(part, "0"); pr.version[i] == "" {
				pr.version[i] = "0"
			}
		}
		found = append(found, pr)
	}
	sort.SliceStable(found, func(i, j int) bool { return found[i].before(found[j]) })
	return found, nil
}

func (b *bot) closePR(number int, why string) error {
	return b.ghTry("pr", "close", fmt.Sprint(number), "--repo", b.slug, "--delete-branch", "--comment", why)
}

// ensureOpen leaves the pull request open after its branch moved: it brings it back or fails.
func (b *bot) ensureOpen(number int, branch, version, bodyFile string) (int, error) {
	state, err := b.prState(number)
	if err != nil || state == "OPEN" {
		return number, err
	}
	if state, err = b.prState(number); err != nil {
		return 0, err
	}
	if state == "" {
		state = "gone"
	}
	b.say("::warning::#%d is %s; reopening it", number, state)
	if err := b.ghTry("pr", "reopen", fmt.Sprint(number), "--repo", b.slug); err != nil {
		return 0, err
	}
	if state, err = b.prState(number); err != nil {
		return 0, err
	}
	if state != "OPEN" {
		if _, err := b.gh("pr", "create", "--repo", b.slug, "--base", "main", "--head", branch,
			"--title", metadataTitle(version), "--body-file", bodyFile); err != nil {
			return 0, err
		}
		prs, err := b.openMetadataPRs()
		if err != nil {
			return 0, err
		}
		number = 0
		for _, p := range prs {
			if p.branch == branch {
				number = p.number
				break
			}
		}
		if number == 0 {
			return 0, commandError("the pull request for " + branch + " could not be reopened or opened again")
		}
	}
	// Merging stays with the owner's approval and the checks; auto-merge only arms it.
	return number, b.ghTry("pr", "merge", fmt.Sprint(number), "--repo", b.slug, "--auto", "--squash")
}

// isBehind is true when head does not contain base.
func (b *bot) isBehind(base, head string) (bool, error) {
	_, stderr, exit, err := b.command(b.repo, nil, "git", "merge-base", "--is-ancestor", base, head)
	if err != nil {
		return false, err
	}
	if exit != 0 && exit != 1 {
		return false, commandError(fmt.Sprintf("git merge-base --is-ancestor %s %s: %s", base, head, strip(stderr)))
	}
	return exit == 1, nil
}

// mergeTree is the tree of the merge of head into base and the conflicted paths, as
// scripts/ci/check_release_metadata_merge.py reads it.
func (b *bot) mergeTree(base, head string) (tree string, conflicts []string, err error) {
	stdout, stderr, exit, err := b.command(b.repo, nil, "git", "-c", "core.quotepath=false", "merge-tree", "--write-tree",
		"--name-only", "--no-messages", base, head)
	if err != nil {
		return "", nil, err
	}
	// Exit 0 is a clean merge, 1 a merge with conflicts; anything else is an error.
	lines := nonEmptyLines(stdout)
	if (exit != 0 && exit != 1) || len(lines) == 0 {
		return "", nil, commandError(fmt.Sprintf("git merge-tree %s %s: %s", base, head, strip(stderr)))
	}
	return lines[0], lines[1:], nil
}

// mergeKeepsFiles is true when merging base into head is clean and leaves the metadata files as head holds them.
func (b *bot) mergeKeepsFiles(base, head string) (bool, error) {
	tree, conflicts, err := b.mergeTree(base, head)
	if err != nil || len(conflicts) > 0 {
		return false, err
	}
	exit, err := b.passStatus(append([]string{"git", "diff", "--quiet", tree, head, "--"}, metadataFiles...)...)
	return err == nil && exit == 0, err
}

// updateBranch merges main into the pull request branch, keeping its commits; GitHub signs the merge commit. The
// branch is not regenerated when this fails: that would rewrite its commits.
func (b *bot) updateBranch(number int, branch, head, base string) error {
	_, err := b.gh("api", "-X", "PUT", fmt.Sprintf("repos/%s/pulls/%d/update-branch", b.slug, number),
		"-f", "expected_head_sha="+head)
	var refused commandError
	if errors.As(err, &refused) {
		message := fmt.Sprintf("#%d (%s) is behind main %s and could not be updated from head %s; "+
			"use the pull request's Update branch button (a refusal over workflow-file changes repeats on every run). %s",
			number, branch, short(base, 8), short(head, 8), words(string(refused)))
		b.say("::error::%s", message)
		if summary := b.getenv("GITHUB_STEP_SUMMARY"); summary != "" {
			if err := appendText(summary, "Release metadata: "+message+"\n"); err != nil {
				return err
			}
		}
		return commandError(message)
	}
	if err != nil {
		return err
	}
	b.say("#%d: asked GitHub to merge main %s into %s (head %s)", number, short(base, 8), branch, short(head, 8))
	return nil
}

// keepBadges puts the badge lines of the branch's README into the generated one: their numbers come from the release
// run's tests. It returns the files that then differ from main.
func (b *bot) keepBadges(branch string, files []string) ([]string, error) {
	stdout, _, _, err := b.command(b.repo, nil, "git", "show", "origin/"+branch+":README.md")
	if err != nil {
		return nil, err
	}
	branchReadme := strip(stdout)
	if branchReadme == "" {
		return files, nil
	}
	readme := filepath.Join(b.repo, "README.md")
	text, err := readText(readme)
	if err != nil {
		return nil, err
	}
	if updated := copyBadges(branchReadme, text); updated != text {
		if err := os.WriteFile(readme, []byte(updated), 0o666); err != nil { //nolint:gosec // keeps the file's mode
			return nil, err
		}
	}
	return b.changedFiles()
}

// keepBranch keeps the commits of a branch that holds what main needs: there is nothing to do, or main is merged into
// it. done is false when merging main would not keep its files, and the branch is then generated again. Rewriting the
// commits would replace one the owner re-signed; a branch that is only behind cannot merge (branch protection requires
// an up to date branch).
func (b *bot) keepBranch(number int, branch, base string, closeOlder func() error) (done bool, err error) {
	head, err := b.git("rev-parse", "origin/"+branch)
	if err != nil {
		return false, err
	}
	behind, err := b.isBehind(base, head)
	if err != nil {
		return false, err
	}
	keeps := !behind
	if behind {
		if keeps, err = b.mergeKeepsFiles(base, head); err != nil {
			return false, err
		}
	}
	if !keeps {
		b.say("#%d (%s) holds what main needs, but merging main %s into it would not keep it", number, branch, short(base, 8))
		return false, nil
	}
	b.say("#%d (%s) holds what main needs", number, branch)
	// First, so that a refused update does not leave them open.
	if err := closeOlder(); err != nil {
		return false, err
	}
	if behind {
		return true, b.updateBranch(number, branch, head, base)
	}
	return true, nil
}

// regenerate publishes the generated files on the branch, brings its pull request back and returns its number.
func (b *bot) regenerate(number int, branch, version, base string, files, warnings []string) (int, error) {
	sha, recreated, err := b.publishBranch(branch, base, metadataTitle(version), "release/metadata-tmp-"+version, files)
	if err != nil {
		return 0, err
	}
	body, err := os.CreateTemp(b.getenv("TMPDIR"), "*.md")
	if err != nil {
		return 0, err
	}
	if _, err := body.WriteString(metadataBody(version, warnings)); err != nil {
		_ = body.Close()
		return 0, err
	}
	if err := body.Close(); err != nil {
		return 0, err
	}
	if number, err = b.ensureOpen(number, branch, version, body.Name()); err != nil {
		return 0, err
	}
	if len(warnings) > 0 && !recreated {
		if err := b.ghTry("pr", "edit", fmt.Sprint(number), "--repo", b.slug, "--body-file", body.Name()); err != nil {
			return 0, err
		}
	}
	b.say("#%d: regenerated %s on main %s as %s", number, branch, short(base, 8), sha)
	return number, nil
}

// refresh brings the newest open metadata pull request up to date with main.
func (b *bot) refresh() error {
	prs, err := b.openMetadataPRs()
	if err != nil {
		return err
	}
	if len(prs) == 0 {
		b.say("no open release metadata pull request")
		return nil
	}
	newest := prs[len(prs)-1]
	version, number, branch := strings.Join(newest.version[:], "."), newest.number, newest.branch

	base, err := b.fetchMain()
	if err != nil {
		return err
	}
	if _, err := b.gitAsBot("fetch", "--force", "origin", branch+":refs/remotes/origin/"+branch); err != nil {
		return err
	}
	if _, err := b.git("reset", "--hard", "-q", base); err != nil {
		return err
	}
	files, warnings, err := b.generate(version, "", "", "")
	if err != nil {
		return err
	}
	if files, err = b.keepBadges(branch, files); err != nil {
		return err
	}

	// Only after the newest one is known to be right.
	closeOlder := func() error {
		for _, p := range prs[:len(prs)-1] {
			if err := b.closePR(p.number, fmt.Sprintf("Superseded by #%d, which files every release section main lacks.", number)); err != nil {
				return err
			}
		}
		return nil
	}

	if len(files) == 0 {
		if err := b.closePR(number, "main already carries the v"+version+" release metadata."); err != nil {
			return err
		}
		return closeOlder()
	}
	differs, err := b.passStatus(append([]string{"git", "diff", "--quiet", "origin/" + branch, "--"}, metadataFiles...)...)
	if err != nil {
		return err
	}
	if differs == 0 {
		if done, err := b.keepBranch(number, branch, base, closeOlder); done || err != nil {
			return err
		}
	}
	if number, err = b.regenerate(number, branch, version, base, files, warnings); err != nil {
		return err
	}
	return closeOlder()
}
