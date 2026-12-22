package vlsurface

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func mustAbs(t *testing.T, p string) string {
	a, err := filepath.Abs(p)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

const repoRoot = "../../.."

func write(t *testing.T, root, rel, text string) {
	t.Helper()
	p := filepath.Join(root, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
}

const astSample = `package logsql

func (p PipeUnion) String() string { return "| union (" + p.Inner + ")" }

func (c *CountUniq) String() string { return "count_uniq(" + c.Field + ")" }

func (Count) String() string { return "count()" }

func (x Other) Helper() string { return "| sort" }
`

// conformance: quality/vl-surface-scan-go, vl-surface-scan
func TestUsesFollowsTheScriptsRules(t *testing.T) {
	root := t.TempDir()
	write(t, root, ASTFile, astSample)
	write(t, root, "internal/proxy/a.go", "package proxy\nvar s = \"| stats count()\"\nvar r = \"\\\\bsort\\\\b\"\nvar q = \"| sort by (x)\"\n")
	write(t, root, "internal/proxy/a_test.go", "package proxy\nvar s = \"| facets\"\n")
	write(t, root, "internal/translator/t.go", "package translator\nvar p = logsql.PipeUnion{Inner: q}\nvar m = map[string]string{\"avg_over_time\": \"avg\"}\nfunc f() string { row := \"x\"; row = \"row_min\"; return \"stddev\" }\nfunc g(x string) bool { return x == \"median\" || x != \"max\" }\n")
	write(t, root, "internal/translate/u.go", "package translate\nvar a = \"rate({job=\\\"x\\\"}[5m])\"\nvar b = \"sum (x)\"\nvar c = \"quantile(\" + \"0.5\" + \")\"\nvar d = \"min(\" \n")
	s, err := NewScanner(root)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		kind, name string
		want       []string
	}{
		{"pipe", "union", []string{"internal/translator/t.go"}},
		{"pipe", "sort", []string{"internal/proxy/a.go"}},
		{"pipe", "facets", nil},
		{"stats", "count_uniq", nil},
		{"stats", "count", []string{"internal/proxy/a.go"}},
		{"stats", "avg", []string{"internal/translator/t.go"}},
		{"stats", "row_min", []string{"internal/translator/t.go"}},
		{"stats", "stddev", []string{"internal/translator/t.go"}},
		{"stats", "median", nil},
		{"stats", "max", nil},
		{"stats", "rate", nil},
		{"stats", "sum", []string{"internal/translate/u.go"}},
		{"stats", "quantile", []string{"internal/translate/u.go"}},
		{"stats", "min", nil},
	}
	for _, c := range cases {
		if got := s.Uses(c.kind, c.name); !reflect.DeepEqual(got, c.want) && !(len(got) == 0 && len(c.want) == 0) {
			t.Errorf("%s:%s = %v, want %v", c.kind, c.name, got, c.want)
		}
	}
}

func TestGoLiteralsSkipCommentsAndRunes(t *testing.T) {
	got := goLiterals("x := '\"' // a \"quoted\" comment\ny := \"| sort by (v)\" + `raw \"q\"` /* \"c\" */ + \"z\"\n")
	if want := []string{"| sort by (v)", `raw "q"`, "z"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("%q", got)
	}
	if got := goLiterals(`a := "say \"hi\" | union"`); !reflect.DeepEqual(got, []string{`say \"hi\" | union`}) {
		t.Fatalf("%q", got)
	}
}

func TestRefreshRejectsABrokenInventory(t *testing.T) {
	dir := t.TempDir()
	for name, body := range map[string]string{"a.json": "{", "b.json": `{"tags":[]}`, "c.json": `{"constructs":[1]}`, "d.json": `{"constructs":[{"kind":"pipe"}]}`} {
		write(t, dir, name, body)
		if _, _, err := Refresh(dir, filepath.Join(dir, name)); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
	if _, _, err := Refresh(dir, filepath.Join(dir, "missing.json")); err == nil {
		t.Error("a missing inventory was accepted")
	}
}

func TestSummaryAndEncoding(t *testing.T) {
	if got := Summary("p.json", 3, 9); got != "p.json: 3 of 9 constructs emitted by the proxy" {
		t.Fatal(got)
	}
	var b bytes.Buffer
	encode(&b, map[string]any{"z": []any{}, "a": map[string]any{}, "s": "é\u2028\U0001F600\x00\x7f\"\\", "n": nil, "t": true, "f": 1.5}, 0)
	want := "{\n  \"a\": {},\n  \"f\": 1.5,\n  \"n\": null,\n  \"s\": \"\\u00e9\\u2028\\ud83d\\ude00\\u0000\\u007f\\\"\\\\\",\n  \"t\": true,\n  \"z\": []\n}"
	if b.String() != want {
		t.Fatalf("%q\n%q", b.String(), want)
	}
}

// The expected inventories of the random and edge trees below are the answers of the Python script this
// scan replaced, recorded once (testdata/reference.json.gz: label to the bytes it wrote and the line it
// printed). To record again: LVP_SURFACE_REFERENCE=<directory holding the old sync_vl_surface.py and
// registry_io.py> go test ./test/registry/vlsurface.
type reference struct {
	Inventory string `json:"inventory"`
	Line      string `json:"line"`
}

var (
	recorded  = map[string]reference{}
	recording = os.Getenv("LVP_SURFACE_REFERENCE")
)

const referenceFile = "testdata/reference.json.gz"

func TestMain(m *testing.M) {
	if recording == "" {
		f, err := os.Open(referenceFile)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		zr, err := gzip.NewReader(f)
		if err == nil {
			err = json.NewDecoder(zr).Decode(&recorded)
		}
		if err != nil {
			fmt.Fprintln(os.Stderr, referenceFile, err)
			os.Exit(1)
		}
		f.Close()
	}
	code := m.Run()
	if recording != "" && code == 0 {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		var buf bytes.Buffer
		zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
		enc := json.NewEncoder(zw)
		enc.SetIndent("", " ")
		_ = enc.Encode(recorded)
		_ = zw.Close()
		if err := os.WriteFile(referenceFile, buf.Bytes(), 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	os.Exit(code)
}

// script runs the recorded-from script on a copy of the inventory in the tree.
func script(t *testing.T, root, inventory string) reference {
	t.Helper()
	inv := filepath.Join(root, "py.json")
	if err := os.WriteFile(inv, []byte(inventory), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", "-B", mustAbs(t, filepath.Join(recording, "sync_vl_surface.py")), "--offline", "py.json")
	cmd.Dir = root
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("python: %v\n%s", err, out)
	}
	data, err := os.ReadFile(inv)
	if err != nil {
		t.Fatal(err)
	}
	return reference{Inventory: string(data), Line: strings.TrimSpace(string(out))}
}

// compare runs the Go scan on the tree and holds it to the recorded answer of the script.
func compare(t *testing.T, root, inventory, label string) {
	t.Helper()
	if recording != "" {
		recorded[label] = script(t, root, inventory)
	}
	want, ok := recorded[label]
	if !ok {
		t.Fatalf("%s: no recorded answer", label)
	}
	goInv := filepath.Join(root, "go.json")
	if err := os.WriteFile(goInv, []byte(inventory), 0o644); err != nil {
		t.Fatal(err)
	}
	total, used, err := Refresh(root, goInv)
	if err != nil {
		t.Fatalf("%s: %v", label, err)
	}
	got, _ := os.ReadFile(goInv)
	if string(got) != want.Inventory {
		t.Fatalf("%s: inventories differ\nscript:\n%s\ngo:\n%s", label, want.Inventory, got)
	}
	if line := Summary("py.json", used, total); line != strings.Replace(want.Line, "py.json", "py.json", 1) {
		t.Fatalf("%s: script printed %q, go prints %q", label, want.Line, line)
	}
}

func inventory(names ...string) string {
	var parts []string
	for _, n := range names {
		kind, name, _ := strings.Cut(n, ":")
		parts = append(parts, fmt.Sprintf(`{"kind":%q,"name":%q,"since":"v1.40.0","present_in_latest":true,"used_by_proxy":true,"used_in":["stale.go"]}`, kind, name))
	}
	return `{"tags":["v1.40.0"],"constructs":[` + strings.Join(parts, ",") + `]}`
}

// The proxy's own tree against the committed inventory, as the conformance gate runs the step.
// conformance: quality/vl-surface-scan-go, vl-surface-scan
func TestRepoTreeMatchesTheCommittedInventory(t *testing.T) {
	root := mustAbs(t, repoRoot)
	committed, err := os.ReadFile(filepath.Join(root, "conformance/registry/generated/vl/logsql-surface.json"))
	if err != nil {
		t.Fatal(err)
	}
	inv := filepath.Join(t.TempDir(), "surface.json")
	if err := os.WriteFile(inv, committed, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Refresh(root, inv); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(inv)
	if !bytes.Equal(got, committed) {
		t.Fatal("the committed inventory is stale; run the surface step of the conformance gate")
	}
}

// Hostile and edge sources, built from fragments that exercise every rule of the script.
var fragments = []string{
	`"| sort by (x)"`, `"| sort"`, `"|sort"`, `"|  sort_x"`, `"|\tsort\u00e9"`, "\"| sort\u00e9\"", "\"| sort\u0663\"", "\"|\u3000sort\"", "\"|\u001csort\"", "\"|\u200bsort\"",
	`"count("`, `"count(" + x`, `"count("  +x`, `"count(" /* c */ + x`, `"count()"`, `"sum (x)"`, "\"x.count(\"", "\"_count(\"", "\"é count(\"", "\"\u00e9count(\"", "\"\u0663count(\"", "\"count(\u007b\"", "\"count({\"", "\"count\u00a0(\"",
	`"\\bsort\\b"`, `"(?:| sort)"`, `"(?i)| sort"`, `"\\| sort"`, `"\\s count("`,
	"`| sort raw`", "`count(`", "`unterminated", `"unterminated`, `'"'`, `'\''`, `'x`, `// "| sort"`, `/* "count(" */`, `/* open`,
	`x = "avg"`, `x := "avg"`, `x == "avg"`, `x != "avg"`, `x <= "avg"`, `x >= "avg"`, `"k": "avg"`, `return "avg"`, `return"avg"`, `xreturn "avg"`, `_return "avg"`, "return\n\t\"avg\"", "=\"avg\"", "\u00e9=\"avg\"", `m["a"] = "avg"`,
	`logsql.PipeUnion{}`, `logsql.PipeUnion (x)`, `xlogsql.PipeUnion{}`, `logsql.PipeUnionX{}`, `logsql.CountUniq{`, `logsql.Count{`, `logsql.Count`, "logsql.PipeUnion\n\t{", "\u00e9logsql.PipeUnion{",
	"\r", "\r\n", "\n", "\x00", "\xff\xfe", "\xc3", "\ufeff", `\`, `"`, "`",
}

func randomSource(r *rand.Rand) string {
	var b strings.Builder
	b.WriteString("package p\n")
	for i, n := 0, 1+r.Intn(12); i < n; i++ {
		for j, m := 0, 1+r.Intn(4); j < m; j++ {
			b.WriteString(fragments[r.Intn(len(fragments))])
			b.WriteString([]string{" ", "", "\n", "\t", " + ", "\r\n"}[r.Intn(6)])
		}
		b.WriteByte('\n')
	}
	return b.String()
}

var randomAST = []string{
	"package logsql\n",
	"func (p PipeUnion) String() string { return \"| union (\" + p.Inner + \")\" }\n",
	"func (c *CountUniq) String() string { return \"count_uniq(\" + c.Field + \")\" }\n",
	"func (Count) String() string { return \"count()\" }\n",
	"func (x   Spaced) String() string { return \"| sort\" }\n",
	"func (é Uni) String() string { return \"| sort\" }\n",
	"func (p *PipeSort) String() string { return \"x\" }\nfunc (p PipeSort) Other() string { return \"| sort\" }\n",
	"func (p PipeSortB) String() string {\n\treturn \"| sort by (\" + `|` + \"avg(\" +\n}\n",
	"  func (p Indented) String() string { return \"| union\" }\n",
	"func (p, q Two) String() string { return \"| union\" }\n",
	"func (p PipeUnion) String() string  { return \"| union\" }\n",
	"var late = \"count(\"\n",
}

// conformance: quality/vl-surface-scan-go, vl-surface-scan
func TestRandomTreesMatchTheRecordedScript(t *testing.T) {
	names := []string{"pipe:sort", "pipe:union", "pipe:sort_x", "pipe:facets", "stats:count", "stats:count_uniq", "stats:avg", "stats:sum", "stats:min", "stats:rate", "stats:row_min"}
	const trees = 40 // fixed: every tree has a recorded answer
	hits := 0
	r := rand.New(rand.NewSource(7))
	for n := 0; n < trees; n++ {
		root := t.TempDir()
		var ast strings.Builder
		for _, part := range randomAST {
			if r.Intn(2) == 0 {
				ast.WriteString(part)
			}
		}
		write(t, root, ASTFile, ast.String())
		for _, dir := range Emitters {
			for f, count := 0, r.Intn(3); f < count; f++ {
				write(t, root, fmt.Sprintf("%s/sub%d/f%d.go", dir, f%2, f), randomSource(r))
			}
		}
		write(t, root, "internal/proxy/skip_test.go", "var x = \"| sort\" // a test file never counts\n")
		write(t, root, "internal/proxy/notgo.txt", "\"| sort\"\n")
		compare(t, root, inventory(names...), fmt.Sprintf("random tree %d", n))
		if data, _ := os.ReadFile(filepath.Join(root, "go.json")); bytes.Contains(data, []byte(`"internal/`)) {
			hits++
		}
	}
	if hits < trees/2 {
		t.Fatalf("only %d of %d random trees made a construct count: the generator lost its power", hits, trees)
	}
}

// conformance: quality/vl-surface-scan-go, vl-surface-scan
func TestMissingDirectoriesAndEmptyInventoryMatchTheRecordedScript(t *testing.T) {
	root := t.TempDir()
	compare(t, root, inventory("pipe:sort"), "empty tree")
	compare(t, root, `{"constructs":[]}`, "no constructs")
	compare(t, root, `{"tags":["é","\ud83d\ude00"],"extra":{"b":[1,2,{"z":null}],"a":"\u2028\u007f\u0001"},"constructs":[{"kind":"pipe","name":"sort","note":"é","since":"v1"}]}`, "unicode and extra keys")
}

// Single-source edge cases: each is one file in the translator directory, so the table-value rule runs too.
// conformance: quality/vl-surface-scan-go, vl-surface-scan
func TestEdgeSourcesMatchTheRecordedScript(t *testing.T) {
	sources := []string{
		"var x = \"a\r| sort\"\n",                         // a bare CR ends the literal once read as text
		"var x = \"a\r\n| sort\"\n",                       // so does CRLF
		"var x = \"| sort\xff\"\n",                        // invalid UTF-8 is dropped
		"var x = \"|\xc3\xa9sort\"\n",                     // a letter after the bar is not a space
		"var x = \"| sort\xcc\x81\"\n",                    // a combining mark after the name is not a word character
		"var x = \"| sort\xe2\x80\x8b\"\n",                // zero-width space is not a word character
		"var x = \"\xe0\xa5\xa6count(\"\n",                // a Devanagari digit before the name is a word character
		"var x = \"\xe2\x85\xa0count(\"\n",                // a Roman numeral (Nl) before the name
		"var x = \"\xc2\xb2count(\"\n",                    // superscript two (No)
		"var x = \"\xc2\xaacount(\"\n",                    // feminine ordinal (Lo)
		"var x = \"\xc2\x85|\xc2\x85sort\"\n",             // NEL is a space
		"var x = \"|\x1fsort\"\n",                         // a unit separator is a Python space
		"var x = \"|\xe1\x9a\x80sort\"\n",                 // ogham space mark
		"var x = \"|\xe2\x80\xa8sort\"\n",                 // line separator
		"var x = \"|\xe2\x81\x9fsort\"\n",                 // medium mathematical space
		"var x = \"count\xc2\xa0(\"\n",                    // non-breaking space before the bracket
		"var x = \"count(\xe2\x80\xa8{\"\n",               // the lookahead sees the next character only
		"var y = \"count(\" + \"\"; var z = \"count(\"\n", // a plus after one use of the literal is enough
		"func f() string {\n\treturn\n\t\"avg\"\n}\n",
		"var m = map[string]string{\n\t\"k\":\n\t\t\"avg\",\n}\n",
		"var a = \"avg\"\n",         // no assignment: no hit
		"x=\"avg\"\n",               // one-character prefix before =
		"=\"avg\"\n",                // nothing before =
		"var a = x ==\"avg\"\n",     // comparison
		"var a = x <=\"avg\"\n",     // comparison
		"var a = \"x\" + \"avg\"\n", // concatenation is not a table
		"// \"avg\"\nvar a = 1\n",   // comment only, but the script reads raw text
		"var s = `\n| sort\n`\n",
		"var s = \"\\\"| sort\"\n",
		"var s = '\\\\' + \"| sort\"\n",
		"var s = \"| sort\\\n",
		"var s = \"| sort",
		"var s = `| sort",
		"var s = '",
		"/* \"| sort\" ",
		"",
	}
	names := []string{"pipe:sort", "pipe:union", "stats:count", "stats:avg", "stats:sum"}
	for i, src := range sources {
		root := t.TempDir()
		write(t, root, ASTFile, astSample)
		write(t, root, "internal/translator/t.go", src)
		compare(t, root, inventory(names...), fmt.Sprintf("edge source %d %q", i, src))
	}
}
