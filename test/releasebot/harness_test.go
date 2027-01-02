// The tests start git, bash and the release scripts: they run in the builds without the race detector, as the
// command itself starts no goroutine.
//go:build !race

package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
)

// The command under test runs in process. The test binary is also its stand-ins, picked by the name it is started
// under.
const commitName = "commit-stand-in"

var (
	binDir    string // gh, commit-stand-in and the commit script that starts it
	shimDir   string // git and bash that record their arguments
	realGit   string
	realBash  string
	scriptDir string // scripts/ci of this checkout
)

func TestMain(m *testing.M) {
	switch filepath.Base(os.Args[0]) {
	case "gh":
		os.Exit(fakeGH(os.Args[1:]))
	case commitName:
		os.Exit(fakeCommit(os.Args[1:]))
	case "git":
		os.Exit(recordAndRun("git", "REAL_GIT"))
	case "bash":
		os.Exit(recordAndRun("bash", "REAL_BASH"))
	}
	os.Exit(runTests(m))
}

func runTests(m *testing.M) int {
	root, err := os.MkdirTemp("", "releasebot-test-")
	if err != nil {
		return fail("%v", err)
	}
	defer func() { _ = os.RemoveAll(root) }()
	binDir, shimDir = filepath.Join(root, "bin"), filepath.Join(root, "shim")
	self, err := os.Executable()
	if err != nil {
		return fail("%v", err)
	}
	for _, link := range []string{
		filepath.Join(binDir, "gh"), filepath.Join(binDir, commitName),
		filepath.Join(shimDir, "git"), filepath.Join(shimDir, "bash"),
	} {
		if err := os.MkdirAll(filepath.Dir(link), 0o755); err != nil {
			return fail("%v", err)
		}
		if err := os.Symlink(self, link); err != nil {
			return fail("%v", err)
		}
	}
	// commit_via_api.sh is started as `bash <script> args...`.
	wrapper := "exec '" + filepath.Join(binDir, commitName) + "' \"$@\"\n"
	if err := os.WriteFile(filepath.Join(binDir, "commit_via_api.sh"), []byte(wrapper), 0o755); err != nil {
		return fail("%v", err)
	}
	// The release scripts need all three; their absence fails the tests instead of skipping them.
	if realGit, err = exec.LookPath("git"); err != nil {
		return fail("%v", err)
	}
	if realBash, err = exec.LookPath("bash"); err != nil {
		return fail("%v", err)
	}
	if _, err := exec.LookPath("python3"); err != nil {
		return fail("sync_release_metadata.sh needs python3: %v", err)
	}
	if scriptDir, err = filepath.Abs(filepath.Join("..", "..", "scripts", "ci")); err != nil {
		return fail("%v", err)
	}
	// The command looks git, bash and gh up on the process's PATH.
	for name, value := range map[string]string{
		"PATH":     shimDir + string(os.PathListSeparator) + binDir + string(os.PathListSeparator) + os.Getenv("PATH"),
		"REAL_GIT": realGit, "REAL_BASH": realBash,
	} {
		if err := os.Setenv(name, value); err != nil {
			return fail("%v", err)
		}
	}
	return m.Run()
}

func fail(format string, args ...any) int {
	fmt.Fprintf(os.Stderr, format+"\n", args...)
	return 1
}

// refused notes the call in $COUNT_FILE and is true when it is the $FAIL_NTH (first) one named $FAIL_NAMED, such as
// "git fetch", "gh pr create" or "gh api DELETE".
func refused(name string, args []string) bool {
	path := os.Getenv("COUNT_FILE")
	if path == "" {
		return false
	}
	// The sub-command of git and gh, the script of bash: enough to say which call it was.
	word := ""
	for i := 0; i < len(args); i++ {
		if args[i] == "-c" {
			i++
			continue
		}
		word = filepath.Base(args[i])
		switch {
		case word == "pr" && i+1 < len(args):
			word += " " + args[i+1]
		case word == "api":
			method := "GET"
			if i+2 < len(args) && args[i+1] == "-X" {
				method = args[i+2]
			}
			word += " " + method
		}
		break
	}
	call := name + " " + word
	_ = appendText(path, call+"\n")
	if call != os.Getenv("FAIL_NAMED") {
		return false
	}
	made, _ := os.ReadFile(path)
	nth := os.Getenv("FAIL_NTH")
	if nth == "" {
		nth = "1"
	}
	count := 0
	for _, line := range strings.Split(string(made), "\n") {
		if line == call {
			count++
		}
	}
	if fmt.Sprint(count) != nth {
		return false
	}
	_ = appendText(path+".refused", call+"\n")
	return true
}

// recordAndRun appends the call to the trace and then becomes the real program.
func recordAndRun(name, real string) int {
	trace(name, os.Args[1:])
	if refused(name, os.Args[1:]) {
		_, _ = fmt.Fprintln(os.Stderr, "fatal: refused by the test")
		return 128
	}
	program := os.Getenv(real)
	err := syscall.Exec(program, append([]string{program}, os.Args[1:]...), os.Environ())
	return fail("%s: %v", name, err)
}

// trace notes a call and which tokens its environment holds, never their values.
func trace(name string, args []string) {
	path := os.Getenv("TRACE_FILE")
	if path == "" {
		return
	}
	var tokens []string
	for _, key := range []string{"GH_TOKEN", "GIT_AUTH_TOKEN"} {
		if os.Getenv(key) != "" {
			tokens = append(tokens, key)
		}
	}
	line, _ := json.Marshal(append([]string{name + " [" + strings.Join(tokens, ",") + "]"}, args...))
	_ = appendText(path, string(line)+"\n")
}

// ---- the gh stand-in --------------------------------------------------------

// fakePR is a pull request of the stand-in, kept in $FAKE_DIR/prs.json.
type fakePR struct {
	Number      int            `json:"number"`
	HeadRefName string         `json:"headRefName"`
	State       string         `json:"state"`
	Author      map[string]any `json:"author"`
	Cross       bool           `json:"isCrossRepository"`
	CreatedAt   string         `json:"createdAt,omitempty"`
}

func readPRs(dir string) (prs []*fakePR) {
	if raw, err := os.ReadFile(filepath.Join(dir, "prs.json")); err == nil {
		_ = json.Unmarshal(raw, &prs)
	}
	return prs
}

func writePRs(dir string, prs []*fakePR) {
	raw, _ := json.Marshal(prs)
	_ = os.WriteFile(filepath.Join(dir, "prs.json"), raw, 0o644)
}

func logOp(dir string, fields map[string]any) {
	line, _ := json.Marshal(fields)
	_ = appendText(filepath.Join(dir, "gh.jsonl"), string(line)+"\n")
}

// stand runs the real git for a stand-in and returns its trimmed stdout and whether it succeeded.
func stand(env []string, dir string, args ...string) (string, bool) {
	cmd := exec.Command(os.Getenv("REAL_GIT"), args...)
	cmd.Dir, cmd.Env = dir, append(os.Environ(), env...)
	var out bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, io.Discard
	err := cmd.Run()
	return strings.TrimSpace(out.String()), err == nil
}

func after(args []string, name string) string {
	for i, a := range args {
		if a == name && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

func assigned(args []string, name string) string {
	for _, a := range args {
		if value, ok := strings.CutPrefix(a, name+"="); ok {
			return value
		}
	}
	return ""
}

// fakeGH keeps git refs in the bare origin ($BARE) and pull requests in $FAKE_DIR/prs.json. Deleting a branch
// closes its pull request, as GitHub does.
func fakeGH(a []string) int {
	trace("gh", a)
	if refused("gh", a) {
		return fail("HTTP 502: refused by the test")
	}
	dir, bare := os.Getenv("FAKE_DIR"), os.Getenv("BARE")
	git := func(args ...string) (string, bool) { return stand(nil, bare, args...) }
	prs := readPRs(dir)
	find := func(number string) *fakePR {
		for _, p := range prs {
			if fmt.Sprint(p.Number) == number {
				return p
			}
		}
		return &fakePR{}
	}
	switch {
	case a[0] == "api":
		var route string
		for _, x := range a {
			if strings.HasPrefix(x, "repos/") {
				route = x
				break
			}
		}
		method := after(a, "-X")
		if method == "" {
			method = "GET"
		}
		_, branch, _ := strings.Cut(route, "/heads/")
		switch {
		case method == "PUT" && strings.HasSuffix(route, "/update-branch"):
			_, rest, _ := strings.Cut(route, "/pulls/")
			number, _, _ := strings.Cut(rest, "/")
			pr := find(number)
			head, _ := git("rev-parse", "refs/heads/"+pr.HeadRefName)
			logOp(dir, map[string]any{"op": "update", "number": number, "expected": assigned(a, "expected_head_sha")})
			if os.Getenv("FAIL_UPDATE") != "" {
				return fail("HTTP 422: refusing to allow an update of a workflow\n  (second line)")
			}
			if assigned(a, "expected_head_sha") != head {
				return fail("HTTP 422: expected head sha did not match")
			}
			tree, _ := git("merge-tree", "--write-tree", head, "main")
			tree, _, _ = strings.Cut(tree, "\n")
			merge, _ := git("commit-tree", tree, "-p", head, "-p", "main", "-m", "Merge branch 'main'")
			git("update-ref", "refs/heads/"+pr.HeadRefName, merge)
		case method == "GET":
			if _, ok := git("rev-parse", "-q", "--verify", "refs/heads/"+branch); !ok {
				return 1
			}
		case method == "PATCH":
			logOp(dir, map[string]any{"op": "patch", "branch": branch, "sha": assigned(a, "sha")})
			if os.Getenv("FAIL_PATCH") != "" {
				return fail("HTTP 422: refusing to update workflow")
			}
			git("update-ref", "refs/heads/"+branch, assigned(a, "sha"))
		case method == "POST":
			ref := assigned(a, "ref")
			logOp(dir, map[string]any{"op": "post", "branch": strings.TrimPrefix(ref, "refs/heads/"), "sha": assigned(a, "sha")})
			git("update-ref", ref, assigned(a, "sha"))
		case method == "DELETE":
			logOp(dir, map[string]any{"op": "delete", "branch": branch})
			git("update-ref", "-d", "refs/heads/"+branch)
			for _, p := range prs {
				if p.HeadRefName == branch && p.State == "OPEN" {
					p.State = "CLOSED"
				}
			}
			writePRs(dir, prs)
		}
	case a[0] == "pr" && a[1] == "list":
		if answer, ok := os.LookupEnv("PR_LIST_ANSWER"); ok {
			fmt.Println(answer)
			return 0
		}
		open := []*fakePR{}
		for _, p := range prs {
			if p.State == "OPEN" {
				open = append(open, p)
			}
		}
		raw, _ := json.Marshal(open)
		fmt.Println(string(raw))
	case a[0] == "pr" && a[1] == "view":
		state := find(a[2]).State
		if answer := os.Getenv("FAIL_VIEW_STATE"); answer != "" {
			state = answer
		}
		fmt.Printf("{\"state\": %q}\n", state)
	case a[0] == "pr" && a[1] == "close":
		_ = appendText(filepath.Join(dir, "closed.txt"), a[2]+"\n")
		find(a[2]).State = "CLOSED"
		writePRs(dir, prs)
	case a[0] == "pr" && a[1] == "reopen":
		pr := find(a[2])
		if _, ok := git("rev-parse", "-q", "--verify", "refs/heads/"+pr.HeadRefName); !ok {
			return 1
		}
		if os.Getenv("STUCK_CLOSED") == "" && os.Getenv("FAIL_REOPEN") == "" {
			pr.State = "OPEN"
		}
		logOp(dir, map[string]any{"op": "reopen", "number": a[2]})
		writePRs(dir, prs)
	case a[0] == "pr" && a[1] == "create":
		if os.Getenv("STUCK_CLOSED") != "" {
			return 1
		}
		if os.Getenv("FAIL_CREATE_LOST") != "" {
			return 0 // answered, but no pull request shows up
		}
		prs = append(prs, &fakePR{Number: 200 + len(prs), HeadRefName: after(a, "--head"), State: "OPEN",
			Author: map[string]any{"login": "szibis"}, CreatedAt: "2026-11-03T12:00:00Z"})
		logOp(dir, map[string]any{"op": "create", "branch": after(a, "--head")})
		writePRs(dir, prs)
	case a[0] == "pr" && (a[1] == "merge" || a[1] == "edit"):
		logOp(dir, map[string]any{"op": a[1], "number": a[2]})
		if a[1] == "merge" && os.Getenv("FAIL_AUTO_MERGE") != "" {
			return 1
		}
	default:
		return 1
	}
	return 0
}

// ---- the commit_via_api.sh stand-in -----------------------------------------

// commitCall is one line of $FAKE_DIR/commits.jsonl.
type commitCall struct {
	Branch string   `json:"branch"`
	Base   string   `json:"base"`
	Files  []string `json:"files"`
	Commit string   `json:"commit"`
}

// fakeCommit keeps the contract of commit_via_api.sh (REPO BRANCH BASE MESSAGE FILE...) without GitHub: it commits
// the working-tree FILEs on top of BASE and force-pushes that commit to BRANCH of the local origin. When $MOVE_ONCE
// names a clone, the first call first lands a commit on main from it, as a merge would while the job was running;
// $MOVE_ALWAYS does so on every call.
func fakeCommit(args []string) int {
	dir := os.Getenv("FAKE_DIR")
	branch, base, message, files := args[1], args[2], args[3], args[4:]
	cwd, _ := os.Getwd()
	raw, _ := os.ReadFile(filepath.Join(dir, "commits.jsonl"))
	made := strings.Count(string(raw), "\n")
	limit := 1000
	if v := os.Getenv("FAIL_AFTER"); v != "" {
		_, _ = fmt.Sscan(v, &limit)
	}
	if made >= limit {
		return fail("commit refused")
	}
	mover := os.Getenv("MOVE_ALWAYS")
	if once := os.Getenv("MOVE_ONCE"); once != "" && made == 0 {
		mover = once
	}
	if mover != "" {
		stand(nil, mover, "commit", "-q", "--allow-empty", "-m", "fix: landed meanwhile")
		stand(nil, mover, "push", "-q", "origin", "HEAD:main")
	}
	index := filepath.Join(dir, "index")
	_ = os.Remove(index)
	env := []string{"GIT_INDEX_FILE=" + index}
	stand(env, cwd, "read-tree", base)
	for _, f := range files {
		blob, ok := stand(nil, cwd, "hash-object", "-w", f)
		if !ok {
			return fail("hash-object %s", f)
		}
		stand(env, cwd, "update-index", "--add", "--cacheinfo", "100644,"+blob+","+f)
	}
	tree, _ := stand(env, cwd, "write-tree")
	commit, ok := stand(env, cwd, "commit-tree", tree, "-p", base, "-m", message)
	if !ok {
		return fail("commit-tree")
	}
	if _, ok := stand(nil, cwd, "push", "-q", "--force", "origin", commit+":refs/heads/"+branch); !ok {
		return fail("push %s", branch)
	}
	line, _ := json.Marshal(commitCall{branch, base, files, commit})
	_ = appendText(filepath.Join(dir, "commits.jsonl"), string(line)+"\n")
	fmt.Println(commit)
	return 0
}

// ---- a throwaway main -------------------------------------------------------

const (
	seedReadme = "# Proxy\n\n" +
		"[![Tests](https://img.shields.io/badge/tests-1%20passed-brightgreen)](#tests)\n" +
		"[![Coverage](https://img.shields.io/badge/coverage-80%25-green)](#tests)\n" +
		"[![Lines of Code](https://img.shields.io/badge/go%20loc-1.0k-blue)](https://github.com/x/y)\n"
	seedChangelog = "# Changelog\n\n## [Unreleased]\n\n## [2.62.0] - 2026-11-03\n\n### Fixed\n\n- Old entry.\n\n"
	chartFile     = "charts/loki-vl-proxy/Chart.yaml"
)

func chart(v string) string {
	return "apiVersion: v2\nname: x\nversion: " + v + "\nappVersion: \"" + v + "\"\n"
}

var sectionRE = regexp.MustCompile(`^## \[([^\]]+)\]`)

// addEntry appends a bullet under `### category` of [Unreleased], making the heading if it is not there.
func addEntry(text, category, entry string) string {
	lines := strings.Split(text, "\n")
	head, end := -1, len(lines)
	for i, line := range lines {
		m := sectionRE.FindStringSubmatch(line)
		if m == nil {
			continue
		}
		if head >= 0 {
			end = i
			break
		}
		if m[1] == "Unreleased" {
			head = i
		}
	}
	trim := func(b []string) []string {
		for len(b) > 0 && strings.TrimSpace(b[len(b)-1]) == "" {
			b = b[:len(b)-1]
		}
		return b
	}
	body := trim(append([]string{}, lines[head+1:end]...))
	for len(body) > 0 && strings.TrimSpace(body[0]) == "" {
		body = body[1:]
	}
	marker, start := "### "+category, -1
	for i, line := range body {
		if line == marker {
			start = i
			break
		}
	}
	if start < 0 {
		if len(body) > 0 {
			body = append(body, "")
		}
		body = append(body, marker, "", entry)
	} else {
		stop := start + 1
		for stop < len(body) && !strings.HasPrefix(body[stop], "### ") {
			stop++
		}
		next := append(append([]string{}, body[:start]...), trim(append([]string{}, body[start:stop]...))...)
		next = append(next, "", entry)
		if stop < len(body) {
			next = append(next, "")
		}
		body = append(next, body[stop:]...)
	}
	out := append(append([]string{}, lines[:head+1]...), "")
	out = append(append(out, body...), "")
	return strings.Join(append(out, lines[end:]...), "\n")
}

// fixture is main as the release job meets it: a repository with two released-or-pending fixes, its bare origin,
// the job's checkout of the tagged commit, and the stand-ins' state.
type fixture struct {
	t                     *testing.T
	root                  string
	main, bare, work, dir string // repositories and $FAKE_DIR
	clock                 int
	env                   []string // added to every run of the command
	seen                  int      // trace lines already reported
	transcript            strings.Builder
}

// cleanEnv is the environment without what a developer's git configuration or a CI job would add.
func cleanEnv() []string {
	var env []string
	for _, kv := range os.Environ() {
		name, _, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(name, "GIT_") || strings.HasPrefix(name, "GITHUB_") || strings.HasPrefix(name, "GH_") ||
			strings.HasPrefix(name, "FAIL_") || name == "COMMIT_VIA_API" || name == "MOVE_ONCE" || name == "MOVE_ALWAYS" ||
			name == "STUCK_CLOSED" || name == "COUNT_FILE" || name == "PR_LIST_ANSWER" || name == "RELEASE_WARNINGS_FILE" || name == "TRACE_FILE" {
			continue
		}
		env = append(env, kv)
	}
	// Fixed identities and dates make every commit id the same from run to run.
	return append(env, "GIT_CONFIG_GLOBAL=/dev/null", "GIT_CONFIG_NOSYSTEM=1", "TZ=UTC",
		"GIT_AUTHOR_NAME=t", "GIT_AUTHOR_EMAIL=t@example.com",
		"GIT_COMMITTER_NAME=t", "GIT_COMMITTER_EMAIL=t@example.com")
}

// run runs a program in dir and returns its stdout; the test fails when it does.
func (f *fixture) run(dir, date string, args ...string) string {
	f.t.Helper()
	program := args[0]
	if program == "git" {
		program = realGit
	}
	cmd := exec.Command(program, args[1:]...)
	cmd.Dir, cmd.Env = dir, cleanEnv()
	if date != "" {
		cmd.Env = append(cmd.Env, "GIT_AUTHOR_DATE="+date, "GIT_COMMITTER_DATE="+date)
	}
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		f.t.Fatalf("%s: %v\n%s%s", strings.Join(args, " "), err, errOut.String(), out.String())
	}
	return strings.TrimSpace(out.String())
}

func (f *fixture) git(dir string, args ...string) string {
	f.t.Helper()
	return f.run(dir, "", append([]string{"git"}, args...)...)
}

// write writes a file of main.
func (f *fixture) write(name, content string) {
	f.t.Helper()
	put(f.t, filepath.Join(f.main, name), content)
}

func (f *fixture) read(path string) string {
	f.t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		f.t.Fatal(err)
	}
	return string(raw)
}

// commit commits files and, unless entry is empty, a CHANGELOG entry on main.
func (f *fixture) commit(subject, path, entry string) {
	f.t.Helper()
	if path != "" {
		f.write(path, strings.TrimSuffix(filepath.Base(path), filepath.Ext(path)))
	}
	if entry != "" {
		f.write("CHANGELOG.md", addEntry(f.read(filepath.Join(f.main, "CHANGELOG.md")), "Fixed", entry))
	}
	f.clock++
	f.commitAll(fmt.Sprintf("2026-11-03T10:%02d:00Z", f.clock), subject)
}

func (f *fixture) commitAll(date, subject string) {
	f.t.Helper()
	f.git(f.main, "add", "-A")
	f.run(f.main, date, "git", "commit", "-q", "--allow-empty", "-m", subject)
}

func (f *fixture) push() { f.t.Helper(); f.git(f.main, "push", "-q", "origin", "main") }

// mergeMetadata leaves on main what the merged metadata pull request leaves there.
func (f *fixture) mergeMetadata(version string) {
	f.t.Helper()
	f.run(f.main, "", "python3", filepath.Join(scriptDir, "changelog_release.py"), "apply", "--repo", ".", "--version", version)
	f.write(chartFile, chart(version))
	f.clock++
	f.commitAll(fmt.Sprintf("2026-11-03T10:%02d:00Z", f.clock), "docs: sync release metadata for v"+version+" (#9)")
}

// seeded is the fixture every scenario starts from, built once and then copied.
var seeded struct {
	once sync.Once
	f    *fixture
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	seeded.once.Do(func() { seeded.f = seed(t) })
	if seeded.f == nil {
		t.Fatal("the seed repository could not be built")
	}
	return seeded.f.copy(t)
}

var releases sync.Map // the pull requests' versions to their *once

type once struct {
	sync.Once
	f *fixture
}

// preparedFixture is a copy of the fixture after the release step ran for 2.62.1 with pull requests of these versions
// open, and recorded it. The step costs about a second, so each list is prepared once and the tests share it.
func preparedFixture(t *testing.T, versions ...string) *fixture {
	t.Helper()
	key := strings.Join(versions, "-")
	stored, _ := releases.LoadOrStore(key, &once{})
	made := stored.(*once)
	made.Do(func() {
		f := newFixture(t).copyTo(t, filepath.Join(filepath.Dir(binDir), "prepared-"+key))
		f.prs(versions...)
		exits(t, f.prepare("--tests", "7", "--coverage", "80", "--lines", "1000"), 0)
		made.f = f
	})
	if made.f == nil {
		t.Fatal("the release step could not be prepared")
	}
	return made.f.copy(t)
}

func (f *fixture) copy(t *testing.T) *fixture {
	t.Helper()
	return f.copyTo(t, t.TempDir())
}

// copyTo is the fixture's files in the directory root, with the repositories, the variables and the runs recorded so
// far that name the old directory pointed at the new one.
func (f *fixture) copyTo(t *testing.T, root string) *fixture {
	t.Helper()
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if resolved, err := filepath.EvalSymlinks(root); err == nil {
		root = resolved
	}
	move := func(s string) string { return strings.ReplaceAll(s, f.root, root) }
	err := filepath.WalkDir(f.root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		to := move(path)
		if entry.IsDir() {
			return os.MkdirAll(to, 0o755)
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if entry.Name() == "config" {
			raw = []byte(move(string(raw)))
		}
		return os.WriteFile(to, raw, info.Mode().Perm())
	})
	if err != nil {
		t.Fatal(err)
	}
	c := &fixture{t: t, root: root, main: move(f.main), bare: move(f.bare), work: move(f.work), dir: move(f.dir),
		clock: f.clock, seen: f.seen}
	c.transcript.WriteString(move(f.transcript.String()))
	for _, v := range f.env {
		c.env = append(c.env, move(v))
	}
	return c
}

// seed builds the repositories of the scenarios; they outlive the test that asks first.
func seed(t *testing.T) *fixture {
	t.Helper()
	root := filepath.Join(filepath.Dir(binDir), "seed")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	if resolved, err := filepath.EvalSymlinks(root); err == nil {
		root = resolved
	}
	f := &fixture{t: t, root: root, main: filepath.Join(root, "main"), bare: filepath.Join(root, "origin.git"),
		work: filepath.Join(root, "work"), dir: filepath.Join(root, "fake")}
	for _, dir := range []string{f.main, f.dir, filepath.Join(root, "tmp")} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	f.git(f.main, "init", "-q", "-b", "main")
	f.write("CHANGELOG.md", seedChangelog)
	f.write("README.md", seedReadme)
	f.write(chartFile, chart("2.62.0"))
	f.write("internal/proxy/seed.go", "package proxy\n")
	f.commitAll("2026-11-03T08:00:00Z", "seed")
	f.git(f.main, "tag", "v2.62.0")
	f.commit("fix: a (#1)", "internal/proxy/a.go", "- A.")
	f.git(f.main, "tag", "v2.62.1")
	f.commit("fix: b (#2)", "internal/proxy/b.go", "- B.")
	f.git(root, "clone", "-q", "--bare", f.main, f.bare)
	f.git(f.main, "remote", "add", "origin", f.bare)
	f.git(f.main, "push", "-q", "origin", "main", "--tags")
	// The job's checkout: the tagged commit, with every tag.
	f.git(root, "clone", "-q", f.bare, f.work)
	f.git(f.work, "checkout", "-q", "--detach", "v2.62.1")
	return f
}

// mover is a second clone, to land a commit on main while the command runs.
func (f *fixture) mover() string {
	f.t.Helper()
	dir := filepath.Join(f.root, "mover")
	f.git(f.root, "clone", "-q", f.bare, dir)
	return dir
}

// ---- running the command ----------------------------------------------------

type result struct {
	code           int
	stdout, stderr string
}

// invoke runs `args` in the job's checkout with env and returns the exit status. RELEASEBOT_PYTHON_BASE names a
// scripts/ci directory from before the port; the scenarios then run the Python scripts there, so that their
// transcripts can be compared with (or recorded into) the ones this command is held to.
func (f *fixture) invoke(args, env []string, stdout, stderr io.Writer) int {
	f.t.Helper()
	base := os.Getenv("RELEASEBOT_PYTHON_BASE")
	if base == "" {
		if args[0] == "prepare" || args[0] == "refresh" {
			args = append([]string{"--repo", f.work, "--scripts", scriptDir}, args...)
		}
		return cli(args, env, stdout, stderr)
	}
	script := map[string][]string{
		"prepare":           {"release_metadata.py", "prepare"},
		"refresh":           {"release_metadata.py", "refresh"},
		"publish-generated": {"regenerate_generated.py", "publish"},
		"pending-generated": {"regenerate_generated.py", "pending"},
	}[args[0]]
	line := append([]string{filepath.Join(base, script[0]), script[1]}, args[1:]...)
	cmd := exec.Command("python3", line...)
	cmd.Dir, cmd.Env, cmd.Stdout, cmd.Stderr = f.work, env, stdout, stderr
	code, err := exitStatus(cmd.Run())
	if err != nil {
		f.t.Fatal(err)
	}
	return code
}

// releasebot runs the command in the job's checkout and adds what it did to the transcript.
func (f *fixture) releasebot(args ...string) result {
	f.t.Helper()
	env := append(cleanEnv(), "TRACE_FILE="+filepath.Join(f.dir, "trace.jsonl"),
		"FAKE_DIR="+f.dir, "BARE="+f.bare, "TMPDIR="+filepath.Join(f.root, "tmp"), "PYTHONDONTWRITEBYTECODE=1",
		"COMMIT_VIA_API="+filepath.Join(binDir, "commit_via_api.sh"),
		"GITHUB_REPOSITORY=o/r", "GH_TOKEN=tok",
		"GIT_AUTHOR_DATE=2026-11-03T12:00:00Z", "GIT_COMMITTER_DATE=2026-11-03T12:00:00Z")
	var out, errOut bytes.Buffer
	code := f.invoke(args, append(env, f.env...), &out, &errOut)
	f.record(args, code, out.String())
	return result{code, out.String(), errOut.String()}
}

var tempName = regexp.MustCompile(`\$ROOT/tmp/[^"\s]*\.md`)

// mask replaces what differs between two runs of the same scenario: the temporary directories and file names.
func (f *fixture) mask(s string) string {
	for _, pair := range [][2]string{{os.Getenv("RELEASEBOT_PYTHON_BASE"), "$SCRIPTS"}, {scriptDir, "$SCRIPTS"},
		{binDir, "$BIN"}, {f.root, "$ROOT"}} {
		if pair[0] != "" {
			s = strings.ReplaceAll(s, pair[0], pair[1])
		}
	}
	return tempName.ReplaceAllString(s, "$$ROOT/tmp/BODY.md")
}

// record adds one run: its command line and status, what it printed, every git, bash and gh call it made, and what
// it left behind.
func (f *fixture) record(args []string, code int, stdout string) {
	f.t.Helper()
	w := &f.transcript
	fmt.Fprintf(w, "$ releasebot %s\nexit %d\n", strings.Join(args, " "), code)
	section := func(title, body string) {
		if body != "" {
			fmt.Fprintf(w, "-- %s\n%s\n", title, strings.TrimSuffix(body, "\n"))
		}
	}
	section("stdout", stdout)
	calls := strings.SplitAfter(f.read(filepath.Join(f.dir, "trace.jsonl")), "\n")
	section("calls", strings.Join(calls[f.seen:], ""))
	f.seen = len(calls) - 1
	refs := strings.Split(f.git(f.bare, "for-each-ref", "--format=%(refname) %(objectname)"), "\n")
	sort.Strings(refs)
	section("origin refs", strings.Join(refs, "\n"))
	section("pull requests", f.read(filepath.Join(f.dir, "prs.json")))
	section("closed", f.read(filepath.Join(f.dir, "closed.txt")))
	section("working tree", f.git(f.work, "status", "--porcelain", "--untracked-files=no"))
	for _, name := range []string{"github-output", "summary.md", "body.md"} {
		section(name, f.read(filepath.Join(f.root, name)))
	}
}

// check holds the run to its transcript in testdata, recorded from the Python scripts this command replaces.
// RELEASEBOT_RECORD=1 writes it instead.
func (f *fixture) check() {
	f.t.Helper()
	path := filepath.Join("testdata", "transcripts", strings.NewReplacer("/", "_").Replace(f.t.Name())+".txt")
	got := f.mask(f.transcript.String())
	if os.Getenv("RELEASEBOT_RECORD") != "" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			f.t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			f.t.Fatal(err)
		}
		return
	}
	want := f.read(path)
	if got == want {
		return
	}
	g, w := strings.Split(got, "\n"), strings.Split(want, "\n")
	for i := 0; i < len(g) || i < len(w); i++ {
		a, b := "", ""
		if i < len(g) {
			a = g[i]
		}
		if i < len(w) {
			b = w[i]
		}
		if a != b {
			f.t.Errorf("the run differs from %s at line %d\n got: %s\nwant: %s", path, i+1, a, b)
			return
		}
	}
}

// ---- reading what happened --------------------------------------------------

func (f *fixture) commits() (calls []commitCall) {
	f.t.Helper()
	for _, line := range nonEmptyLines(f.read(filepath.Join(f.dir, "commits.jsonl"))) {
		var c commitCall
		if err := json.Unmarshal([]byte(line), &c); err != nil {
			f.t.Fatal(err)
		}
		calls = append(calls, c)
	}
	return calls
}

func (f *fixture) ops() (ops []map[string]any) {
	f.t.Helper()
	for _, line := range nonEmptyLines(f.read(filepath.Join(f.dir, "gh.jsonl"))) {
		var op map[string]any
		if err := json.Unmarshal([]byte(line), &op); err != nil {
			f.t.Fatal(err)
		}
		ops = append(ops, op)
	}
	return ops
}

func (f *fixture) opNames() (names []string) {
	f.t.Helper()
	for _, op := range f.ops() {
		names = append(names, op["op"].(string))
	}
	return names
}

// show is a file of a branch of origin, as the command's checkout fetches it.
func (f *fixture) show(branch, path string) string {
	f.t.Helper()
	return f.git(f.bare, "show", branch+":"+path)
}

func (f *fixture) rev(name string) string { f.t.Helper(); return f.git(f.bare, "rev-parse", name) }

// openPR adds metadata pull requests, numbered from 100.
func (f *fixture) openPR(author string, cross bool, branches ...string) {
	prs := readPRs(f.dir)
	for _, b := range branches {
		prs = append(prs, &fakePR{Number: 100 + len(prs), HeadRefName: b, State: "OPEN",
			Author: map[string]any{"login": author}, Cross: cross})
	}
	writePRs(f.dir, prs)
}

func (f *fixture) prs(versions ...string) {
	for _, v := range versions {
		f.openPR("szibis", false, metadataBranch(v))
	}
}

func (f *fixture) state(number int) string {
	for _, p := range readPRs(f.dir) {
		if p.Number == number {
			return p.State
		}
	}
	return ""
}

func (f *fixture) openNumbers() (numbers []int) {
	for _, p := range readPRs(f.dir) {
		if p.State == "OPEN" {
			numbers = append(numbers, p.Number)
		}
	}
	return numbers
}

func (f *fixture) closed() []string {
	return nonEmptyLines(f.read(filepath.Join(f.dir, "closed.txt")))
}
