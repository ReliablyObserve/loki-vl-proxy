package main

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

// What scripts/ci/tests/test_fuzz_smoke.py held, written for the Go command: the target list covers the tree,
// the shards partition it, the CI wiring is what the skip decision needs, and the key follows what a target
// reads.

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func row(name string, mods ...func(*Target)) Target {
	t := Target{"smoke", "internal/proxy", name, "12s", "-", name}
	for _, m := range mods {
		m(&t)
	}
	return t
}

func unscheduled(t *Target) { t.Status, t.Fuzztime = "unscheduled", "-" }
func inPackage(p string) func(*Target) {
	return func(t *Target) { t.Package = p }
}

func ciWorkflow(t *testing.T) string {
	t.Helper()
	text, err := readStrict(filepath.Join(repoRoot(t), ".github", "workflows", "ci.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	return text
}

// conformance: quality/fuzz-smoke-go
func TestEveryFuzzFunctionInTheTreeIsAccountedForAndShardedOnce(t *testing.T) {
	root := repoRoot(t)
	targets, err := loadRegistry(filepath.Join(root, registryDir, registryName))
	if err != nil {
		t.Fatal(err)
	}
	tree, err := discover(root)
	if err != nil {
		t.Fatal(err)
	}
	shards, err := shardCount(ciWorkflow(t), "ci.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if problems := check(targets, tree, shards); len(problems) > 0 {
		t.Fatal(strings.Join(problems, "\n"))
	}
	fuzztime := regexp.MustCompile(`^\d+s$`)
	for _, tg := range smokeTargets(targets) {
		if !fuzztime.MatchString(tg.Fuzztime) {
			t.Errorf("%s: fuzztime %q", tg.Name, tg.Fuzztime)
		}
		if !strings.Contains(strings.Join(tg.Command(), " "), "-fuzz=^"+tg.Name+"$") {
			t.Errorf("%s: command %v", tg.Name, tg.Command())
		}
	}
}

// conformance: quality/fuzz-smoke-go
func TestCheckNamesEachKindOfViolation(t *testing.T) {
	tree := map[[2]string]bool{{"p", "FuzzA"}: true, {"p", "FuzzB"}: true, {"q", "FuzzC"}: true}
	rows := []Target{row("FuzzA", inPackage("p")), row("FuzzGone", inPackage("p")), row("FuzzA", inPackage("p")), row("FuzzC", inPackage("q"), unscheduled)}
	problems := strings.Join(check(rows, tree, 2), "\n")
	for _, want := range []string{"p FuzzGone: dead row", "p FuzzA: listed twice", "p FuzzB: in the tree but not in"} {
		if !strings.Contains(problems, want) {
			t.Errorf("missing %q in\n%s", want, problems)
		}
	}
	if strings.Contains(problems, "q FuzzC") {
		t.Errorf("an unscheduled row with a reason is fine:\n%s", problems)
	}
}

// conformance: quality/fuzz-smoke-go
func TestTheUnscheduledListMayOnlyShrinkAndEachRowSaysWhy(t *testing.T) {
	var rows []Target
	tree := map[[2]string]bool{}
	for i := 0; i <= maxUnscheduled; i++ {
		r := row(fmt.Sprintf("Fuzz%d", i), inPackage("p"), unscheduled)
		rows = append(rows, r)
		tree[r.Ident()] = true
	}
	if !strings.Contains(strings.Join(check(rows, tree, 1), "\n"), "may only shrink") {
		t.Error("the list grew without a complaint")
	}
	bare := Target{"unscheduled", "p", "FuzzA", "-", "-", "-"}
	if !strings.Contains(strings.Join(check([]Target{bare}, map[[2]string]bool{{"p", "FuzzA"}: true}, 1), "\n"), "needs the reason") {
		t.Error("an unscheduled row without a reason passed")
	}
}

// conformance: quality/fuzz-smoke-go
func TestShardsPartitionTheSmokeTargetsAndDifferByAtMostOne(t *testing.T) {
	var rows []Target
	for i := 0; i < 42; i++ {
		rows = append(rows, row(fmt.Sprintf("Fuzz%d", i)))
	}
	rows = append(rows, row("FuzzU", unscheduled))
	for shards := 1; shards <= 8; shards++ {
		seen := map[[2]string]int{}
		lo, hi := 1<<30, 0
		for k := 1; k <= shards; k++ {
			part := shardTargets(rows, k, shards)
			lo, hi = min(lo, len(part)), max(hi, len(part))
			for _, tg := range part {
				seen[tg.Ident()]++
			}
		}
		if len(seen) != 42 || hi-lo > 1 {
			t.Errorf("%d shards: %d targets placed, sizes %d..%d", shards, len(seen), lo, hi)
		}
		for id, n := range seen {
			if n != 1 {
				t.Errorf("%v placed %d times", id, n)
			}
		}
	}
}

// conformance: quality/fuzz-smoke-go
func TestTheWorkflowRunsTheGoCommandWithTheSkipRulesTheDecisionNeeds(t *testing.T) {
	ci := ciWorkflow(t)
	shards, err := shardCount(ci, "ci.yaml")
	if err != nil || shards < 3 || shards > 8 {
		t.Fatalf("shards %d %v", shards, err)
	}
	for _, want := range []string{fmt.Sprintf("--of %d ", shards), fmt.Sprintf("}}of%d-go", shards)} {
		if !strings.Contains(ci, want) {
			t.Errorf("ci.yaml lacks %q", want)
		}
	}
	expr := regexp.MustCompile(`ALLOW_SKIP: (\$\{\{.*?\}\})`).FindStringSubmatch(ci)
	if expr == nil || !strings.Contains(expr[1], "github.event_name == 'pull_request'") ||
		!strings.Contains(expr[1], "!contains(github.event.pull_request.labels.*.name, 'ci-full')") {
		t.Fatalf("the skip permission is %v", expr)
	}
	if n := strings.Count(ci, "--allow-skip"); n != 1 {
		t.Errorf("--allow-skip appears %d times", n)
	}
	save := strings.Index(ci, "name: Save the green-run ledger")
	if save < 0 || !strings.Contains(strings.SplitN(ci[save:], "\n\n", 2)[0], "if: success()") {
		t.Error("the ledger is not saved only after a green shard")
	}
	if run := strings.Index(ci, "go run ./test/fuzzsmoke run"); run < 0 || run > save {
		t.Error("the shard step does not run the Go command before the ledger is saved")
	}
	block := ci[strings.Index(ci, "\n  fuzz-smoke:\n"):]
	block = block[:strings.Index(block, "\n  race-stress-shard:")]
	for _, want := range []string{"if: always()", "needs: [scope, fuzz-smoke-shard]", "needs.fuzz-smoke-shard.result"} {
		if !strings.Contains(block, want) {
			t.Errorf("the aggregate check lacks %q", want)
		}
	}
}

// conformance: quality/fuzz-smoke-go
func TestTheSkipDecisionAndTheLedger(t *testing.T) {
	ledger := map[string]bool{"k1": true}
	cases := []struct {
		key   string
		ok    bool
		led   map[string]bool
		allow bool
		want  bool
		why   string
	}{
		{"k1", true, ledger, true, true, "recorded"},
		{"k1", true, ledger, false, false, "main, ci-full and dispatch never skip"},
		{"k2", true, ledger, true, false, "changed inputs run"},
		{"", false, ledger, true, false, "a key that cannot be computed runs"},
		{"k1", true, map[string]bool{}, true, false, "no ledger runs everything"},
	}
	for _, c := range cases {
		if got := shouldSkip(c.key, c.ok, c.led, c.allow); got != c.want {
			t.Errorf("%s: got %v", c.why, got)
		}
	}
	type result struct {
		code   int
		ran    []string
		ledger []string
	}
	run := func(rows []Target, ledgerText *string, allow bool, fail map[string]bool, keyFor func(Target) (string, bool)) result {
		dir := t.TempDir()
		led := filepath.Join(dir, "ledger.txt")
		if ledgerText != nil {
			_ = os.WriteFile(led, []byte(*ledgerText), 0o644)
		}
		var ran []string
		runner := func(cmd []string, _ string) int {
			n := strings.TrimSuffix(strings.TrimPrefix(cmd[5], "-fuzz=^"), "$")
			ran = append(ran, n)
			if fail[n] {
				return 1
			}
			return 0
		}
		if keyFor == nil {
			keyFor = func(tg Target) (string, bool) { return "key-" + tg.Name, true }
		}
		var sink strings.Builder
		code := RunShard(&sink, rows, 1, 1, allow, led, led, dir, runner, keyFor, time.Now)
		var got []string
		if b, err := os.ReadFile(led); err == nil {
			got = strings.Fields(string(b))
		}
		return result{code, ran, got}
	}
	str := func(s string) *string { return &s }
	eq := func(name string, got result, code int, ran, led []string) {
		t.Helper()
		if got.code != code || strings.Join(got.ran, ",") != strings.Join(ran, ",") || strings.Join(got.ledger, ",") != strings.Join(led, ",") {
			t.Errorf("%s: got %+v want code %d ran %v ledger %v", name, got, code, ran, led)
		}
	}
	abc := []Target{row("FuzzA"), row("FuzzB"), row("FuzzC")}
	eq("a pull request skips the recorded targets only", run(abc, str("key-FuzzA\nkey-FuzzC\nkey-Old\n"), true, nil, nil),
		0, []string{"FuzzB"}, []string{"key-FuzzA", "key-FuzzB", "key-FuzzC"})
	eq("main runs everything and records the ledger", run(abc[:2], str("key-FuzzA\nkey-FuzzB\n"), false, nil, nil),
		0, []string{"FuzzA", "FuzzB"}, []string{"key-FuzzA", "key-FuzzB"})
	eq("a failed target leaves the ledger alone", run(abc, str("key-Old\n"), false, map[string]bool{"FuzzB": true}, nil),
		1, []string{"FuzzA", "FuzzB", "FuzzC"}, []string{"key-Old"})
	eq("a target without a key runs and is not recorded", run(abc[:2], str("key-FuzzA\n"), true, nil, func(tg Target) (string, bool) {
		if tg.Name == "FuzzA" {
			return "", false
		}
		return "kb", true
	}), 0, []string{"FuzzA", "FuzzB"}, []string{"kb"})
	eq("an unreadable ledger skips nothing", run(abc[:1], nil, true, nil, nil), 0, []string{"FuzzA"}, []string{"key-FuzzA"})
}

// throwaway module: a imports b, c is independent, e reads outside its directory, p can start a process.
var moduleFiles = map[string]string{
	"go.mod":                     "module example.test\n\ngo 1.21\n",
	"go.sum":                     "",
	"b/b.go":                     "package b\n\nfunc B() int { return 1 }\n",
	"a/a.go":                     "package a\n\nimport \"example.test/b\"\n\nfunc A() int { return b.B() }\n",
	"a/a_test.go":                "package a\n\nimport \"testing\"\n\nfunc FuzzA(f *testing.F) { f.Fuzz(func(t *testing.T, s string) { _ = A() }) }\n",
	"a/testdata/fuzz/FuzzA/seed": "go test fuzz v1\nstring(\"x\")\n",
	"c/c.go":                     "package c\n",
	"c/c_test.go":                "package c\n\nimport \"testing\"\n\nfunc FuzzC(f *testing.F) { f.Fuzz(func(t *testing.T, s string) {}) }\n",
	"e/e.go":                     "package e\n",
	"e/e_test.go":                "package e\n\nimport (\n\t\"os\"\n\t\"testing\"\n)\n\nfunc FuzzE(f *testing.F) {\n\t_, _ = os.ReadFile(\"../docs/x.txt\")\n\tf.Fuzz(func(t *testing.T, s string) {})\n}\n",
	"docs/x.txt":                 "one\n",
	"other/readme.txt":           "one\n",
	"CHANGELOG.md":               "one\n",
	"p/p.go":                     "package p\n\nimport \"os/exec\"\n\nfunc Start() error { return exec.Command(\"go\", \"version\").Run() }\n",
	"p/p_test.go":                "package p\n\nimport \"testing\"\n\nfunc FuzzP(f *testing.F) { f.Fuzz(func(t *testing.T, s string) {}) }\n",
}

const listedInputs = "package\te\tdocs/x.txt\nsites\te/e_test.go\t1\n"

type module struct {
	t    *testing.T
	root string
}

func newModule(t *testing.T) *module {
	t.Helper()
	for _, tool := range []string{"go", "git"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skip("needs go and git")
		}
	}
	root, _ := filepath.EvalSymlinks(t.TempDir())
	m := &module{t, root}
	for name, text := range moduleFiles {
		m.write(name, text)
	}
	for _, args := range [][]string{{"init", "-q"}, {"add", "."}} {
		cmd := exec.Command("git", args...)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v\n%s", args, err, out)
		}
	}
	return m
}

func (m *module) write(name, text string) {
	m.t.Helper()
	p := filepath.Join(m.root, name)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		m.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
		m.t.Fatal(err)
	}
}

func (m *module) listed(text string) string {
	m.write("inputs.tsv", text)
	return filepath.Join(m.root, "inputs.tsv")
}

// key is a fresh Keyer's key: nothing is carried between calls, as nothing was between the script's calls.
func (m *module) key(pkg, name string, inputs string, mods ...func(*Target)) (string, bool) {
	if inputs == "" {
		inputs = filepath.Join(m.root, "absent.tsv")
	}
	tg := Target{"smoke", pkg, name, "12s", "-", name}
	for _, f := range mods {
		f(&tg)
	}
	return NewKeyer(DefaultEnv(m.root, []byte("self")), inputs).Key(tg)
}

func (m *module) mustKey(pkg, name, inputs string, mods ...func(*Target)) string {
	m.t.Helper()
	k, ok := m.key(pkg, name, inputs, mods...)
	if !ok {
		m.t.Fatalf("no key for %s %s", pkg, name)
	}
	return k
}

// conformance: quality/fuzz-smoke-go
func TestTheKeyFollowsThePackageItsImportsItsCorpusAndTheModuleFiles(t *testing.T) {
	m := newModule(t)
	a, c := m.mustKey("a", "FuzzA", ""), m.mustKey("c", "FuzzC", "")
	if a != m.mustKey("a", "FuzzA", "") {
		t.Error("the key is not stable")
	}
	m.write("b/b.go", "package b\n\nfunc B() int { return 2 }\n")
	if m.mustKey("a", "FuzzA", "") == a {
		t.Error("a dependency of the package did not change the key")
	}
	if m.mustKey("c", "FuzzC", "") != c {
		t.Error("a package that does not import it changed")
	}
	a = m.mustKey("a", "FuzzA", "")
	m.write("other/readme.txt", "two\n")
	if m.mustKey("a", "FuzzA", "") != a {
		t.Error("a file outside the package closure changed the key")
	}
	if m.mustKey("a", "FuzzA", "", func(t *Target) { t.Fuzztime = "20s" }) == a || m.mustKey("a", "FuzzA", "", func(t *Target) { t.Timeout = "60s" }) == a {
		t.Error("the fuzz time and the timeout are inputs")
	}
	m.write("a/testdata/fuzz/FuzzA/seed", "go test fuzz v1\nstring(\"y\")\n")
	changed := m.mustKey("a", "FuzzA", "")
	if changed == a {
		t.Error("the fuzz corpus is an input")
	}
	c = m.mustKey("c", "FuzzC", "")
	m.write("go.sum", "example.org/m v1.0.0 h1:abc=\n")
	if m.mustKey("a", "FuzzA", "") == changed || m.mustKey("c", "FuzzC", "") == c {
		t.Error("go.sum reaches every package")
	}
	for _, bad := range []string{"a/a.go"} {
		m.write(bad, "package a\n\nimport \"example.test/missing\"\n")
	}
	if _, ok := m.key("a", "FuzzA", ""); ok {
		t.Error("a package that does not build is doubt")
	}
}

// conformance: quality/fuzz-smoke-go
func TestCodeThatReadsOutsideItsDirectoryIsKeyedOnTheWholeTreeUnlessListed(t *testing.T) {
	m := newModule(t)
	e := m.mustKey("e", "FuzzE", "")
	m.write("docs/x.txt", "two\n")
	if m.mustKey("e", "FuzzE", "") == e {
		t.Error("a file the test may read did not change an unlisted key")
	}
	a := m.mustKey("a", "FuzzA", "")
	m.write("other/readme.txt", "three\n")
	if m.mustKey("a", "FuzzA", "") != a {
		t.Error("a package without the escape stays narrow")
	}
	inputs := m.listed(listedInputs)
	e = m.mustKey("e", "FuzzE", inputs)
	m.write("CHANGELOG.md", "two\n")
	m.write("other/readme.txt", "four\n")
	if m.mustKey("e", "FuzzE", inputs) != e {
		t.Error("a docs or CHANGELOG edit changed a listed key")
	}
	if m.mustKey("e", "FuzzE", "") == m.mustKey("e", "FuzzE", inputs) {
		t.Error("unlisted, the same package is keyed on the whole tree")
	}
	for name, text := range map[string]string{"docs/x.txt": "three\n", "e/e.go": "package e\n\nconst X = 1\n", "e/testdata/fuzz/FuzzE/seed": "go test fuzz v1\nstring(\"y\")\n"} {
		before := m.mustKey("e", "FuzzE", inputs)
		m.write(name, text)
		if m.mustKey("e", "FuzzE", inputs) == before {
			t.Errorf("a listed package ignored %s", name)
		}
	}
	before := m.mustKey("e", "FuzzE", inputs)
	m.listed(listedInputs + "package\ta\t-\n")
	if m.mustKey("e", "FuzzE", inputs) == before {
		t.Error("the list itself is an input")
	}
	a = m.mustKey("a", "FuzzA", inputs)
	m.write("b/b.go", "package b\n\nfunc B() int { return 2 }\n")
	if m.mustKey("a", "FuzzA", inputs) == a {
		t.Error("a source the package imports")
	}
}

// conformance: quality/fuzz-smoke-go
func TestADeclaredDirectoryAnUnrecordedSiteAndAProcessStartKeyTheTreeAgain(t *testing.T) {
	m := newModule(t)
	inputs := m.listed("package\te\tdocs\nsites\te/e_test.go\t1\n")
	e := m.mustKey("e", "FuzzE", inputs)
	m.write("docs/new-case.yaml", "id: x\n")
	if m.mustKey("e", "FuzzE", inputs) == e {
		t.Error("a declared directory covers a file added below it")
	}
	inputs = m.listed(listedInputs)
	m.write("e/e_test.go", moduleFiles["e/e_test.go"]+"\nvar other = \"../other/readme.txt\"\n")
	e = m.mustKey("e", "FuzzE", inputs)
	m.write("other/readme.txt", "two\n")
	if m.mustKey("e", "FuzzE", inputs) == e {
		t.Error("an escape site the list did not record keys the whole tree again")
	}
	inputs = m.listed("package\te\tdocs/x.txt\nsites\te/e_test.go\t9\n")
	m.write("e/e_test.go", strings.Replace(moduleFiles["e/e_test.go"], "\"os\"\n", "\"os\"\n\t\"os/exec\"\n", 1)+"\nvar _ = exec.Command\n")
	e = m.mustKey("e", "FuzzE", inputs)
	m.write("other/readme.txt", "three\n")
	if m.mustKey("e", "FuzzE", inputs) == e {
		t.Error("a test file that starts a process keys the whole tree")
	}
	for _, text := range []string{"package\te\n", "package\te\t../outside\n"} {
		if _, ok := m.key("e", "FuzzE", m.listed(text)); ok {
			t.Errorf("%q is doubt", text)
		}
	}
}

// conformance: quality/fuzz-smoke-go
func TestTheGoVersionAndADependencyOutsideTheModuleAreInputsOrDoubt(t *testing.T) {
	m := newModule(t)
	env := DefaultEnv(m.root, []byte("self"))
	tg := Target{"smoke", "a", "FuzzA", "12s", "-", "a"}
	a, _ := NewKeyer(env, filepath.Join(m.root, "absent.tsv")).Key(tg)
	real := env.Go
	env.Go = func(root string, args ...string) (string, error) {
		if args[0] == "env" && args[1] == "GOVERSION" {
			return "go9.99.9\nlinux\namd64\n1\n", nil
		}
		return real(root, args...)
	}
	if other, _ := NewKeyer(env, filepath.Join(m.root, "absent.tsv")).Key(tg); other == a {
		t.Error("the Go version is an input")
	}
	env.Go = func(root string, args ...string) (string, error) {
		if args[0] == "list" {
			return filepath.Join(m.root, "a") + "\n/somewhere/else\n", nil
		}
		return real(root, args...)
	}
	if _, ok := NewKeyer(env, filepath.Join(m.root, "absent.tsv")).Key(tg); ok {
		t.Error("a dependency outside the module and the module cache is doubt")
	}
}

// conformance: quality/fuzz-smoke-go
func TestVerifyHoldsForAListThatMatchesTheSeedRunAndFailsOtherwise(t *testing.T) {
	m := newModule(t)
	tgE := []Target{row("FuzzE", inPackage("e"))}
	verify := func(pkg string, targets []Target, inputs string) string {
		k := NewKeyer(DefaultEnv(m.root, nil), inputs)
		problems, err := k.verifyPackage(pkg, targets, true)
		if err != nil {
			t.Fatal(err)
		}
		return strings.Join(problems, "\n")
	}
	if got := verify("e", tgE, m.listed(listedInputs)); got != "" {
		t.Errorf("a list that matches the seed run: %s", got)
	}
	if got := verify("e", tgE, m.listed("package\te\t-\nsites\te/e_test.go\t1\n")); !strings.Contains(got, "open docs/x.txt: outside the package's directories and its declared inputs") {
		t.Errorf("a removed declared input: %s", got)
	}
	got := verify("e", tgE, m.listed("package\te\tdocs/x.txt other/readme.txt\n"))
	if !strings.Contains(got, "declared input other/readme.txt is not read") || !strings.Contains(got, "e/e_test.go: 1 escape sites, 0 recorded") {
		t.Errorf("an unread input and an unrecorded site: %s", got)
	}
	tgP := []Target{row("FuzzP", inPackage("p"))}
	listP := m.listed("package\tp\t-\nsites\tp/p.go\t1\n")
	if got := verify("p", tgP, listP); got != "" {
		t.Errorf("a start the seed run never reaches: %s", got)
	}
	m.write("p/p_test.go", "package p\n\nimport \"testing\"\n\nfunc FuzzP(f *testing.F) {\n\t_ = Start()\n\tf.Fuzz(func(t *testing.T, s string) {})\n}\n")
	if got := verify("p", tgP, listP); !strings.Contains(got, "p/p.go:5: ran in the seed run") {
		t.Errorf("a recorded process start that runs: %s", got)
	}
}

// conformance: quality/fuzz-smoke-go
func TestWriteSitesRecordsTheCountsOnceTheRunHolds(t *testing.T) {
	m := newModule(t)
	inputs := m.listed("package\te\tdocs/x.txt\n")
	k := NewKeyer(DefaultEnv(m.root, nil), inputs)
	problems, err := k.verify([]Target{row("FuzzE", inPackage("e"))}, true)
	if err != nil || len(problems) > 0 {
		t.Fatalf("%v %v", problems, err)
	}
	packages, sites, err := loadInputs(inputs)
	if err != nil || len(packages["e"]) != 1 || packages["e"][0] != "docs/x.txt" || len(sites) != 1 || sites["e/e_test.go"].Int64() != 1 {
		t.Errorf("%v %v %v", packages, sites, err)
	}
}

// conformance: quality/fuzz-smoke-go
func TestEveryListedPackageReadsOnlyWhatItsKeyCovers(t *testing.T) {
	if os.Getenv("LVP_FUZZSMOKE_VERIFY") == "" {
		t.Skip("the lint job runs `go run ./test/fuzzsmoke verify`; set LVP_FUZZSMOKE_VERIFY=1 to run it here")
	}
	root := repoRoot(t)
	targets, err := loadRegistry(filepath.Join(root, registryDir, registryName))
	if err != nil {
		t.Fatal(err)
	}
	k := NewKeyer(DefaultEnv(root, nil), filepath.Join(root, registryDir, inputsName))
	problems, err := k.verify(targets, false)
	if err != nil || len(problems) > 0 {
		t.Fatalf("%v %v", problems, err)
	}
}

// conformance: quality/fuzz-smoke-go
func TestAQueryPlanKeyFollowsTheCaseCorpusAndIgnoresTheRestOfTheTree(t *testing.T) {
	root := repoRoot(t)
	inputs := filepath.Join(root, registryDir, inputsName)
	packages, _, err := loadInputs(inputs)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, in := range packages["internal/queryplan"] {
		found = found || in == "conformance/registry/cases"
	}
	if !found {
		t.Fatal("internal/queryplan does not declare the case corpus")
	}
	targets, _ := loadRegistry(filepath.Join(root, registryDir, registryName))
	var plan Target
	for _, tg := range smokeTargets(targets) {
		if tg.Package == "internal/queryplan" {
			plan = tg
			break
		}
	}
	tracked := 0
	env := DefaultEnv(root, []byte("self"))
	env.Tracked = func(string) ([]byte, error) { tracked++; return []byte("docs-only\x00"), nil }
	k := NewKeyer(env, inputs)
	key, ok := k.Key(plan)
	if !ok || tracked != 0 {
		t.Fatalf("key %q ok=%v, the whole tree was read %d times", key, ok, tracked)
	}
	cases := resolve(filepath.Join(root, "conformance", "registry", "cases"))
	k2 := NewKeyer(env, inputs)
	k2.trees[cases] = &memo[string]{done: true, val: "a case file edit"}
	if other, _ := k2.Key(plan); other == key {
		t.Error("the case corpus is not an input of the query plan key")
	}
}
