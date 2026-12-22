package census

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/replay"
)

// To record again: LVP_CENSUS_REFERENCE=<directory holding the old census.py and registry_io.py>
// go test ./test/registry/census (a sample of the repository's own inputs is the frozen base).
const referenceFile = "testdata/reference.json.gz"

var recording = os.Getenv("LVP_CENSUS_REFERENCE")

func read(root, p string) string {
	b, err := os.ReadFile(filepath.Join(root, p))
	if err != nil {
		panic(err)
	}
	return strings.ReplaceAll(string(b), "\r\n", "\n")
}

// baseTree is a sample of the inputs: every sixth registry case (and the ones with each block the census reads), all
// the other sources whole except the CI workflow, cut to its e2e-ui job and what follows.
func baseTree(root string) replay.Tree {
	t := replay.Tree{}
	var files []string
	_ = filepath.WalkDir(filepath.Join(root, "conformance/registry/cases"), func(p string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(p, ".yaml") {
			rel, _ := filepath.Rel(root, p)
			files = append(files, filepath.ToSlash(rel))
		}
		return nil
	})
	sort.Strings(files)
	for i, f := range files {
		text := read(root, f)
		if i%6 == 0 || strings.Contains(text, "locked: true") || strings.Contains(text, "\napplies_to:") && i%2 == 0 {
			t[f] = text
		}
	}
	for _, p := range []string{"conformance/registry/schema/case.schema.json", "bench/ab/shapes.json", "bench/visual/spec.json",
		"test/e2e-compat/query-semantics-matrix.json", "conformance/registry/generated/wiring.json", "scripts/ci/check_conformance.py"} {
		t[p] = read(root, p)
	}
	ci := read(root, ".github/workflows/ci.yaml")
	t[".github/workflows/ci.yaml"] = "name: ci\njobs:\n" + ci[strings.Index(ci, "  e2e-ui:"):]
	entries, err := os.ReadDir(filepath.Join(root, "test/e2e-ui/tests"))
	if err != nil {
		panic(err)
	}
	for _, e := range entries {
		t["test/e2e-ui/tests/"+e.Name()] = read(root, "test/e2e-ui/tests/"+e.Name())
	}
	t["conformance/reports/census.md"] = ""
	t["conformance/registry/generated/census.json"] = "{}\n"
	return t
}

func pickCases(t replay.Tree, has string) []string {
	var out []string
	for p, text := range t {
		if strings.HasPrefix(p, "conformance/registry/cases/") && strings.Contains(text, has) {
			out = append(out, p)
		}
	}
	sort.Strings(out)
	return out
}

func edit(t replay.Tree, paths []string, n int, fn func(text string) string) {
	if len(paths) < n {
		panic(fmt.Sprintf("only %d cases to edit, wanted %d", len(paths), n))
	}
	for _, p := range paths[:n] {
		t[p] = fn(t[p])
	}
}

var specFile = "test/e2e-ui/tests/zz_extra.spec.ts"

const ciHeader = "name: ci\njobs:\n  e2e-ui:\n    strategy:\n      matrix:\n        shard:\n"

func ciWith(shards string) func(t replay.Tree) {
	return func(t replay.Tree) {
		t[".github/workflows/ci.yaml"] = ciHeader + shards
		t[specFile] = "test('one @tag-a', () => {});\ntest('two @tag-b', () => {});\n"
		t["test/e2e-ui/tests/zz_third.spec.ts"] = "test('three @tag-c', () => {});\n"
	}
}

func shardBlock(name string, lines ...string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "          - name: %s\n            commands: |\n", name)
	for _, l := range lines {
		fmt.Fprintf(&b, "              %s\n", l)
	}
	return b.String()
}

func diffTree(old, new string) func(t replay.Tree) {
	return func(t replay.Tree) { t["old.json"], t["new.json"] = old, new }
}

func defs() []replay.Def {
	var out []replay.Def
	add := func(name string, args []string, mut func(t replay.Tree)) {
		out = append(out, replay.Def{Name: name, Args: args, Mut: mut})
	}
	none := func(replay.Tree) {}
	add("the sampled inputs", nil, none)
	add("a case whose perf block is locked", nil, func(t replay.Tree) {
		edit(t, pickCases(t, "locked: false"), 3, func(s string) string { return strings.Replace(s, "locked: false", "locked: true", 1) })
	})
	add("gap statuses of every kind", nil, func(t replay.Tree) {
		edit(t, pickCases(t, "gap:\n  status: open"), 2, func(s string) string { return strings.Replace(s, "status: open", "status: documented", 1) })
		edit(t, pickCases(t, "gap:\n  status: documented"), 2, func(s string) string { return strings.Replace(s, "status: documented", "status: owner-kept", 1) })
	})
	add("cases without a query parameter or without params", nil, func(t replay.Tree) {
		edit(t, pickCases(t, "    query: "), 4, func(s string) string {
			return regexp.MustCompile(`(?m)^    query: .*\n`).ReplaceAllString(s, "")
		})
	})
	add("an empty registry", nil, func(t replay.Tree) {
		for p := range t {
			if strings.HasPrefix(p, "conformance/registry/cases/") {
				delete(t, p)
			}
		}
		t["conformance/registry/cases/README.md"] = "no cases\n"
	})
	add("shapes: no covers, empty covers, duplicates, no query", nil, func(t replay.Tree) {
		t.JSONEdit("bench/ab/shapes.json", func(m map[string]any) {
			sets := m["sets"].(map[string]any)
			names := make([]string, 0, len(sets))
			for n := range sets {
				names = append(names, n)
			}
			sort.Slice(names, func(i, j int) bool {
				return len(sets[names[i]].(map[string]any)["shapes"].([]any)) > len(sets[names[j]].(map[string]any)["shapes"].([]any))
			})
			sh := sets[names[0]].(map[string]any)["shapes"].([]any)
			sh[0].(map[string]any)["covers"] = []any{"dup", "dup", "other"}
			sh[1].(map[string]any)["covers"] = []any{}
			delete(sh[2].(map[string]any), "covers")
			sh[3].(map[string]any)["query"] = ""
			delete(sh[4].(map[string]any), "query")
			sets["zz-empty"] = map[string]any{"shapes": []any{}}
		})
	})
	add("pages without a kind", nil, func(t replay.Tree) {
		t.JSONEdit("bench/visual/spec.json", func(m map[string]any) {
			pages := m["pages"].([]any)
			delete(pages[0].(map[string]any), "kind")
			pages[1].(map[string]any)["kind"] = "zz-new-kind"
		})
	})
	add("query semantics cases with and without a compare mode", nil, func(t replay.Tree) {
		t.JSONEdit("test/e2e-compat/query-semantics-matrix.json", func(m map[string]any) {
			cs := m["cases"].([]any)
			cs[0].(map[string]any)["compare"] = nil
			cs[0].(map[string]any)["expectation"] = "zz-expect"
			cs[1].(map[string]any)["compare"] = ""
			delete(cs[1].(map[string]any), "expectation")
			cs[2].(map[string]any)["compare"] = "zz-mode"
		})
	})
	add("wiring with non-Go test files", nil, func(t replay.Tree) {
		t.JSONEdit("conformance/registry/generated/wiring.json", func(m map[string]any) {
			tti := m["test_to_items"].(map[string]any)
			tti["test/e2e-ui/tests/zz.spec.ts"] = []any{"item-a", "item-b"}
			tti["zz/empty_test.go"] = []any{}
			tti["Makefile"] = []any{"item-c"}
			m["wired_items"] = 7
			m["unwired_items"] = []any{}
		})
	})
	add("wired items that are not a number", nil, func(t replay.Tree) {
		t.JSONEdit("conformance/registry/generated/wiring.json", func(m map[string]any) { m["wired_items"] = "many" })
	})
	add("gate messages", nil, func(t replay.Tree) {
		t["scripts/ci/check_conformance.py"] = "failures.append(\"first gate\")\nfailures.append(f\"second {x} gate\")\nfailures.append(f\"third gate\")\n" +
			"failures.append(\"first gate\")\nfailures.append( \"spaced\")\nfailures.append(\"é gate ✓\")\nfailures.append(\"multi\nline\")\nfailures.append('single')\n"
	})
	add("no gate at all", nil, func(t replay.Tree) { t["scripts/ci/check_conformance.py"] = "pass\n" })
	add("spec files: every test form", nil, func(t replay.Tree) {
		t[specFile] = "import {test} from '@playwright/test';\n" +
			"test('single quoted @tag-a', async () => {});\n" +
			"test(\"double quoted @tag-b\", async () => {});\n" +
			"test(`backtick @cov @playwright`, async () => {});\n" +
			"  test.only('only', async () => {});\n\ttest.skip(\"skipped\", async () => {});\ntest.fixme('fixme' , async () => {});\n" +
			"test.describe('not a test', () => {});\ntest.step('not either', () => {});\n" +
			"test('with a comma, inside', async () => {});\n" +
			"test('it\\'s escaped', async () => {});\n" +
			"test(\"it's mixed\", async () => {});\n" +
			"test('closing quote then no comma' + x, async () => {});\n" +
			"test('multi\nline title', async () => {});\n" +
			"test(\n  'on its own line',\n  async () => {});\n" +
			"test ('space before paren', async () => {});\n" +
			"mytest('prefixed', async () => {});\n" +
			"// test('commented out', async () => {});\n" +
			"test('duplicate', () => {});\ntest('duplicate', () => {});\n" +
			"test('ünïcode ✓', () => {});\ntest('', () => {});\ntest('a' , () => {}); test('same line', () => {});\n"
	})
	add("spec files with CRLF and CR", nil, func(t replay.Tree) {
		src := "test('first @crlf', () => {});\r\ntest('second', () => {});\r\n"
		t[specFile] = src
		t["test/e2e-ui/tests/zz_cr.spec.ts"] = strings.ReplaceAll(src, "\r\n", "\r")
	})
	add("a spec with no tests and a file that is not a spec", nil, func(t replay.Tree) {
		t[specFile] = "// nothing\n"
		t["test/e2e-ui/tests/notes.txt"] = "test('x', () => {});\n"
		t["test/e2e-ui/tests/zz.spec.ts.bak"] = "test('x', () => {});\n"
	})
	add("shards: grep tags, file names, paths and mixes", nil, ciWith(
		shardBlock("alpha", "--grep @tag-a")+
			shardBlock("beta", "--grep @tag-b|@tag-c", "tests/zz_extra.spec.ts")+
			shardBlock("gamma", "--grep   @tag-a   @tag-b")+
			shardBlock("delta", "--grep", "zz_extra.spec.ts")+
			shardBlock("epsilon", "tests/other.spec.ts", "--grepfoo @tag-a")+
			shardBlock("zeta", "--grep\t@tag-a")+shardBlock("eta", "--grep @tag-z")+
			shardBlock("theta", "--gre @tag-c")+shardBlock("iota", "--grep=@tag-c")+shardBlock("kappa", "tests/zz_third.spec.ts")+
			shardBlock("lambda", "other/zz_third.spec.ts")+shardBlock("mu", "xzz_third.spec.ts")))
	add("shard blocks the pattern does not take", nil, ciWith(
		shardBlock("short")+
			"          - name: shallow\n            commands: |\n            --grep @x\n"+
			"          - name: other\n            run: |\n              --grep @y\n"+
			shardBlock("last", "--grep @tag-a", "", "   ", "--grep @tag-b")))
	add("a shard indented deeper and with CRLF", nil, func(t replay.Tree) {
		t[".github/workflows/ci.yaml"] = strings.ReplaceAll(ciHeader+shardBlock("one", "--grep @tag-a")+"            - name: two\n                commands: |\n                  --grep @tag-b\n", "\n", "\r\n")
	})
	add("e2e-ui named earlier in the workflow", nil, func(t replay.Tree) {
		t[".github/workflows/ci.yaml"] = "# the e2e-ui: shards\nname: ci\n" + shardBlock("early", "--grep @tag-a") + ciHeader[len("name: ci\n"):] + shardBlock("late", "--grep @tag-b")
		t[specFile] = "test('one @tag-a', () => {});\ntest('two @tag-b', () => {});\n"
	})
	add("a workflow without the e2e-ui job", nil, func(t replay.Tree) { t[".github/workflows/ci.yaml"] = "name: ci\njobs:\n  other:\n" })
	add("spec names that are suffixes of each other", nil, func(t replay.Tree) {
		t["test/e2e-ui/tests/a.spec.ts"] = "test('a', () => {});\n"
		t["test/e2e-ui/tests/aa.spec.ts"] = "test('aa', () => {});\n"
		t[".github/workflows/ci.yaml"] = ciHeader + shardBlock("s", "tests/aa.spec.ts", "--grep @none")
	})
	add("a spec with only the dropped tags", nil, func(t replay.Tree) {
		t[specFile] = "// @cov @playwright\ntest('t', () => {});\n"
	})

	d := []string{"--diff", "old.json", "new.json"}
	dAbs := []string{"--diff", "{{dir}}/old.json", "{{dir}}/new.json"}
	base := `{"cases": ["a | x", "b | x"], "shapes": ["s1"], "counts": {"n": 1, "d": {"k": 1}, "l": [1, 2]}}`
	add("diff: nothing changed", d, diffTree(base, base))
	add("diff: a cell removed", d, diffTree(base, `{"cases": ["a | x"], "shapes": ["s1"], "counts": {"n": 1, "d": {"k": 1}, "l": [1, 2]}}`))
	add("diff: a cell added", d, diffTree(base, `{"cases": ["a | x", "b | x", "c | x"], "shapes": ["s1"], "counts": {"n": 1, "d": {"k": 1}, "l": [1, 2]}}`))
	add("diff: absolute paths", dAbs, diffTree(base, `{"cases": ["a | x"]}`))
	add("diff: counts changed in every kind", d, diffTree(base,
		`{"cases": ["a | x", "b | x"], "shapes": ["s1"], "counts": {"n": 2, "d": {"k": 1, "j": 2}, "l": [1, 3], "new": "str", "t": true}}`))
	add("diff: counts with floats, equal numbers and odd strings", d, diffTree(
		`{"counts": {"a": 1, "b": 1.5, "c": "it's", "d": "say \"hi\"", "e": null, "f": false, "g": "é\n", "h": 1e20, "i": [1, "x", null], "j": {"z": 1, "y": {"x": 1}}}}`,
		`{"counts": {"a": 1.0, "b": 1.5, "c": "it'\"s", "d": "say \"hi\"", "e": null, "f": 0, "g": "é\n\t", "h": 1e21, "i": [1, "x", true], "j": {"y": {"x": 2}, "z": 1}}}`))
	add("diff: a key only in one document", d, diffTree(`{"cases": ["a"], "old_only": ["x"], "o": {"p": 1}}`, `{"cases": ["a"], "new_only": ["y"], "n": {"p": 1}}`))
	add("diff: a list in one and a string in the other", d, diffTree(`{"cases": ["a"], "x": ["a"]}`, `{"cases": ["a"], "x": "a"}`))
	add("diff: a dict in one and a list in the other", d, diffTree(`{"counts": {"a": 1}}`, `{"counts": [1]}`))
	add("diff: several keys and several removals", d, diffTree(
		`{"zz": ["1", "2"], "aa": ["3", "4", "5"], "mm": ["6"]}`, `{"zz": ["2"], "aa": ["3"], "mm": ["6", "7"]}`))
	add("diff: a moved cell fails and is listed", d, diffTree(`{"shapes": ["s/A"]}`, `{"shapes": ["s/B"]}`))
	add("diff: duplicates inside a list", d, diffTree(`{"cases": ["a", "a", "b"]}`, `{"cases": ["a", "b", "b", "b"]}`))
	add("diff: unicode cell names", d, diffTree(`{"cases": ["é | x", "𝄞 | y", "z"]}`, `{"cases": ["z"]}`))
	add("diff: empty documents", d, diffTree(`{}`, `{}`))
	add("diff: non-ASCII dict repr", d, diffTree(`{"counts": {"é": {"ü": "ß"}}}`, `{"counts": {"é": {"ü": "ß", "𝄞": 1}}}`))
	add("diff: a number written with a fraction", d, diffTree(`{"counts": {"a": 0.1, "b": 100.0, "c": -0.0}}`, `{"counts": {"a": 0.2, "b": 100, "c": 0}}`))

	add("help", []string{"-h"}, none)
	add("long help", []string{"--help"}, none)
	add("diff with one argument", []string{"--diff", "old.json"}, none)
	add("diff with no argument", []string{"--diff"}, none)
	add("diff with three arguments", []string{"--diff", "a", "b", "c"}, none)
	add("an unknown argument", []string{"--nope"}, none)
	add("a stray positional argument", []string{"stray"}, none)
	add("diff abbreviated", []string{"--di", "old.json", "new.json"}, diffTree(base, base))
	add("diff written with an equals sign", []string{"--diff=old.json", "new.json"}, diffTree(base, base))
	for _, a := range [][]string{{"--"}, {"--", "x"}, {"--", "--diff", "a", "b"}, {"-"}, {"-5"}, {"-.5"}, {"a b"}, {"--diff old.json new.json"}, {"-h", "--bad"},
		{"--bad", "-h"}, {"--he"}, {"--h"}, {"--d", "old.json", "new.json"}, {"--diff", "old.json", "-x"}, {"--diff", "-", "-"}, {"--diff", "-5", "-6"},
		{"--help=x"}, {"-hx"}, {"--diff", "old.json", "new.json", "--diff", "new.json", "old.json"}} {
		add("arguments "+fmt.Sprintf("%q", a), a, diffTree(base, base))
	}
	add("diff and an unknown argument", []string{"--diff", "old.json", "new.json", "--x"}, diffTree(base, base))
	add("a missing old file", d, func(t replay.Tree) { t["new.json"] = "{}\n" })
	return out
}

func runGo(dir string, args []string, stdout, stderr io.Writer) int {
	return Run(dir, args, stdout, stderr)
}

func TestEquivalence(t *testing.T) {
	if recording != "" {
		ref := replay.Record(t, baseTree("../../.."), defs(), pythonCommand(buildScript(t)))
		replay.WriteReference(t, referenceFile, ref)
	}
	replay.Verify(t, replay.ReadReference(t, referenceFile), 40, runGo)
}

// buildScript copies the old script and its helper, with the registry loader pointing at a built binary (the
// recording runs in a temporary tree without the Go module).
func buildScript(t *testing.T) string {
	dir := t.TempDir()
	bin := filepath.Join(dir, "regload")
	build := exec.Command("go", "build", "-o", bin, "./test/registry/cmd/regload")
	build.Dir = "../../.."
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v\n%s", err, out)
	}
	for _, n := range []string{"census.py", "registry_io.py"} {
		b, err := os.ReadFile(filepath.Join(recording, n))
		if err != nil {
			t.Fatal(err)
		}
		text := string(b)
		if n == "registry_io.py" {
			old := `["go", "run", "./test/registry/cmd/regload", "dump", root]`
			if !strings.Contains(text, old) {
				t.Fatal("the loader call moved")
			}
			text = strings.Replace(text, old, fmt.Sprintf("[%q, \"dump\", root]", bin), 1)
		}
		if err := os.WriteFile(filepath.Join(dir, n), []byte(text), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, "census.py")
}

func pythonCommand(script string) replay.Command {
	return func(_ string, args []string) *exec.Cmd {
		return exec.Command("python3", append([]string{"-B", script}, args...)...)
	}
}
