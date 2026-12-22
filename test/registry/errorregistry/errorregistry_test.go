package errorregistry

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// The answers of the Python script this package replaced are committed as test data (testdata/reference.json.gz):
// a frozen copy of the inputs, and for each case the edits made to them, the arguments, the exit status, what the
// script printed and the hash of every file it wrote or changed. The Go package must give the same, byte for byte.
// To record again: LVP_ERRREG_REFERENCE=<directory holding the old error_registry.py, sync_errors.py and
// registry_io.py> go test ./test/registry/errorregistry (the repository's own inputs are the frozen base).

const referenceFile = "testdata/reference.json.gz"

var recording = os.Getenv("LVP_ERRREG_REFERENCE")

type recordedCase struct {
	Name   string             `json:"name"`
	Args   []string           `json:"args"`
	Patch  map[string]*string `json:"patch"`
	Code   int                `json:"code"`
	Stdout string             `json:"stdout"`
	Stderr string             `json:"stderr"`
	Files  map[string]string  `json:"files"`
}

type reference struct {
	Base  map[string]string `json:"base"`
	Cases []recordedCase    `json:"cases"`
}

type tree map[string]string

func (t tree) clone() tree {
	c := tree{}
	for k, v := range t {
		c[k] = v
	}
	return c
}

func (t tree) replace(path, old, repl string) {
	text, ok := t[path]
	if !ok || !strings.Contains(text, old) {
		panic(fmt.Sprintf("%s has no %q", path, old))
	}
	t[path] = strings.Replace(text, old, repl, 1)
}

// jsonEdit changes a JSON file through its decoded form (keys come out sorted).
func (t tree) jsonEdit(path string, fn func(m map[string]any)) {
	dec := json.NewDecoder(strings.NewReader(t[path]))
	dec.UseNumber()
	var m map[string]any
	if err := dec.Decode(&m); err != nil {
		panic(err)
	}
	fn(m)
	out, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		panic(err)
	}
	t[path] = string(out) + "\n"
}

// rowEdit changes the recorded rows of a JSONL file; fn may drop a row by returning false.
func (t tree) rowEdit(path string, fn func(i int, row map[string]any) bool) {
	lines := strings.Split(strings.TrimRight(t[path], "\n"), "\n")
	out := []string{lines[0]}
	for i, line := range lines[1:] {
		dec := json.NewDecoder(strings.NewReader(line))
		dec.UseNumber()
		var row map[string]any
		if err := dec.Decode(&row); err != nil {
			panic(err)
		}
		if !fn(i, row) {
			continue
		}
		b, err := json.Marshal(row)
		if err != nil {
			panic(err)
		}
		out = append(out, string(b))
	}
	t[path] = strings.Join(out, "\n") + "\n"
}

const (
	answers  = answersPath
	orderRow = orderPath
	messages = messagesGo
	spec     = specPath
	gate     = gateTest
	known    = knownDiffs
	leaks    = knownLeaks
	errs     = errorsJSON
	e2eFile  = "test/e2e-compat/error_layer_like_loki_test.go"
	itemDir  = itemsDir
)

// baseTree is the frozen inputs: the repository's own files, with the Go tests that the script only searches for
// function names replaced by stubs holding the names the spec lists.
func baseTree(root string) tree {
	read := func(p string) string {
		b, err := os.ReadFile(filepath.Join(root, p))
		if err != nil {
			panic(err)
		}
		return strings.ReplaceAll(string(b), "\r\n", "\n")
	}
	t := tree{}
	for _, p := range []string{messagesGo, kindsGo, answersPath, orderPath, specPath, knownDiffs, knownLeaks, gateTest, errorsJSON, outJSON, outDoc} {
		t[p] = read(p)
	}
	ents, err := os.ReadDir(filepath.Join(root, itemsDir))
	if err != nil {
		panic(err)
	}
	for _, e := range ents {
		t[itemsDir+"/"+e.Name()] = read(itemsDir + "/" + e.Name())
	}
	var sp map[string]any
	if err := json.Unmarshal([]byte(t[specPath]), &sp); err != nil {
		panic(err)
	}
	names := map[string]bool{}
	for _, v := range sp["no_recorded_answer"].(map[string]any) {
		for _, n := range v.(map[string]any)["tests"].([]any) {
			names[n.(string)] = true
		}
	}
	var stub strings.Builder
	stub.WriteString("package proxy\n\n")
	for _, n := range sortedKeys(names) {
		stub.WriteString("func " + n + "(t *testing.T) {}\n")
	}
	t["internal/proxy/stub_test.go"] = stub.String()
	t["internal/proxy/loki_error_answers_replay_test.go"] = "package proxy\n\nfunc TestLokiErrorAnswersReplay(t *testing.T) {}\n"
	t["internal/lokierr/lokierr_test.go"] = "package lokierr\n\nfunc TestNothing(t *testing.T) {}\n"
	var e2e strings.Builder
	e2e.WriteString("package e2e\n\nfunc TestCompat_ErrorLayerLikeLoki(t *testing.T) {\n")
	for _, m := range sp["e2e_backend"].(map[string]any)["markers"].([]any) {
		e2e.WriteString("\tt.Run(\"" + m.(string) + "\", nil)\n")
	}
	e2e.WriteString("}\n")
	t[e2eFile] = e2e.String()
	t["test/e2e-compat/error_answers_like_loki_test.go"] = "package e2e\n\nfunc TestCompat_ErrorAnswersLikeLoki(t *testing.T) {}\n"
	return t
}

func strPtr(s string) *string { return &s }

func writeTree(dir string, t tree) {
	for p, text := range t {
		full := filepath.Join(dir, p)
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			panic(err)
		}
		if err := os.WriteFile(full, []byte(text), 0o644); err != nil {
			panic(err)
		}
	}
}

func hashes(dir string) map[string]string {
	out := map[string]string{}
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		b, _ := os.ReadFile(p)
		rel, _ := filepath.Rel(dir, p)
		sum := sha256.Sum256(b)
		out[filepath.ToSlash(rel)] = hex.EncodeToString(sum[:])
		return nil
	})
	return out
}

// changed is the files whose hash differs between two snapshots; a removed file has the empty hash.
func changed(before, after map[string]string) map[string]string {
	out := map[string]string{}
	for p, h := range after {
		if before[p] != h {
			out[p] = h
		}
	}
	for p := range before {
		if _, ok := after[p]; !ok {
			out[p] = ""
		}
	}
	return out
}

// goRun runs the package on a tree and returns the same facts the Python run recorded.
func goRun(t *testing.T, tr tree, args []string) recordedCase {
	t.Helper()
	dir := t.TempDir()
	writeTree(dir, tr)
	before := hashes(dir)
	check, baseText := false, ""
	for i := 0; i < len(args); i++ {
		switch args[i] {
		case "--check":
			check = true
		case "--base-text":
			i++
			baseText = args[i]
		}
	}
	if strings.HasPrefix(baseText, "{{dir}}") {
		baseText = dir + strings.TrimPrefix(baseText, "{{dir}}")
	}
	var out, errb bytes.Buffer
	code := Run(dir, check, baseText, &out, &errb)
	return recordedCase{Code: code, Stdout: out.String(), Stderr: errb.String(), Files: changed(before, hashes(dir))}
}

func pythonRun(t *testing.T, tr tree, args []string) recordedCase {
	t.Helper()
	dir := t.TempDir()
	writeTree(dir, tr)
	before := hashes(dir)
	args = append([]string(nil), args...)
	for i := range args {
		args[i] = strings.ReplaceAll(args[i], "{{dir}}", dir)
	}
	cmd := exec.Command("python3", append([]string{"-B", filepath.Join(recording, "error_registry.py")}, args...)...)
	cmd.Dir = dir
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	code := 0
	if err := cmd.Run(); err != nil {
		ee, ok := err.(*exec.ExitError)
		if !ok {
			t.Fatal(err)
		}
		code = ee.ExitCode()
	}
	return recordedCase{Code: code, Stdout: out.String(), Stderr: errb.String(), Files: changed(before, hashes(dir))}
}

// diffPatch is the edits that turn base into t.
func diffPatch(base, t tree) map[string]*string {
	patch := map[string]*string{}
	for p, text := range t {
		if base[p] != text {
			patch[p] = strPtr(text)
		}
	}
	for p := range base {
		if _, ok := t[p]; !ok {
			patch[p] = nil
		}
	}
	return patch
}

func applyPatch(base tree, patch map[string]*string) tree {
	t := base.clone()
	for p, text := range patch {
		if text == nil {
			delete(t, p)
		} else {
			t[p] = *text
		}
	}
	return t
}

type caseDef struct {
	name string
	args []string
	mut  func(t tree)
}

var checkArgs = []string{"--check"}

func writeCase(name string, mut func(t tree)) caseDef { return caseDef{name, nil, mut} }
func checkCase(name string, mut func(t tree)) caseDef { return caseDef{name, checkArgs, mut} }

func noop(tree) {}

func setRow(t tree, id string, fn func(row map[string]any)) {
	found := false
	t.rowEdit(answers, func(_ int, row map[string]any) bool {
		if row["id"] == id {
			fn(row)
			found = true
		}
		return true
	})
	if !found {
		panic("no row " + id)
	}
}

func loki(row map[string]any) map[string]any { return row["loki"].(map[string]any) }

func caseDefs() []caseDef {
	var defs []caseDef
	add := func(d ...caseDef) { defs = append(defs, d...) }
	add(checkCase("check on the repository's inputs", noop), writeCase("write on the repository's inputs", noop))
	add(checkCase("check, a generated item edited", func(t tree) { t[itemDir+"/msg-parse.yaml"] += "# edit\n" }),
		checkCase("check, an item missing", func(t tree) { delete(t, itemDir+"/msg-parse.yaml") }),
		checkCase("check, stray items", func(t tree) {
			t[itemDir+"/msg-no-such.yaml"] = "x\n"
			t[itemDir+"/unmapped-no-such.yaml"] = "x\n"
			t[itemDir+"/other.yaml"] = "x\n"
		}),
		checkCase("check, the matrix JSON and page stale", func(t tree) {
			t[outJSON] += " "
			delete(t, outDoc)
		}),
		checkCase("check, a status item holds TODO", func(t tree) { t[itemDir+"/status-400.yaml"] += "TODO: write this\n" }),
		writeCase("write, a status item holds TODO", func(t tree) { t[itemDir+"/status-400.yaml"] += "TODO: write this\n" }),
		writeCase("write, items and page absent", func(t tree) {
			for p := range t {
				if strings.HasPrefix(p, itemDir+"/msg-") || p == outDoc || p == outJSON {
					delete(t, p)
				}
			}
		}),
		writeCase("write, a status item without its behaviour part", func(t tree) {
			t[itemDir+"/status-400.yaml"] = "id: status-400\nstatus: 400\n"
		}),
		writeCase("write, a status item that is no status", func(t tree) {
			t[itemDir+"/status-weird.yaml"] = "id: x\nloki_behaviour: |\n  kept é text\n"
			t[itemDir+"/status-.yaml"] = "x\n"
			t[itemDir+"/status-0.yaml"] = "x\nloki_behaviour: kept\n"
			t[itemDir+"/status-301.yaml"] = "x\nloki_behaviour: kept\n"
			t[itemDir+"/status-499.yaml"] = "x\nloki_behaviour: kept\n"
		}),
	)

	// The previous coverage file, for the regression check.
	baseArgs := []string{"--check", "--base-text", "base.json"}
	add(caseDef{"base text by absolute path, with a lowered score", []string{"--check", "--base-text", "{{dir}}/base.json"}, func(t tree) {
		t["base.json"] = t[outJSON]
		t.jsonEdit("base.json", func(m map[string]any) { m["summary"].(map[string]any)["match_ratio"] = json.Number("1.0") })
	}},
		caseDef{"base text equal", baseArgs, func(t tree) { t["base.json"] = t[outJSON] }},
		caseDef{"base text with a better score", baseArgs, func(t tree) {
			t["base.json"] = t[outJSON]
			t.jsonEdit("base.json", func(m map[string]any) {
				s := m["summary"].(map[string]any)
				s["match_ratio"], s["coverage_ratio"] = json.Number("1.0"), json.Number("0.99999")
			})
		}},
		caseDef{"base text with a cell that is gone and one that lost checks", baseArgs, func(t tree) {
			t["base.json"] = t[outJSON]
			t.jsonEdit("base.json", func(m map[string]any) {
				cells := m["cells"].([]any)
				cells = append(cells, map[string]any{"route": "gone", "kind": "parameters"})
				c := cells[0].(map[string]any)
				for _, f := range []string{"recorded", "proxy_matches", "unit_gate", "e2e", "covered"} {
					c[f] = true
				}
				cells[0] = c
				m["cells"] = cells
			})
		}},
		caseDef{"base text a hair above the score", baseArgs, func(t tree) {
			t["base.json"] = t[outJSON]
			t.jsonEdit("base.json", func(m map[string]any) {
				s := m["summary"].(map[string]any)
				s["match_ratio"], s["coverage_ratio"] = json.Number("0.9763"), json.Number("0.5892")
			})
		}},
		caseDef{"base text lowered scores", baseArgs, func(t tree) {
			t["base.json"] = t[outJSON]
			t.jsonEdit("base.json", func(m map[string]any) {
				s := m["summary"].(map[string]any)
				s["match_ratio"], s["coverage_ratio"] = json.Number("0.1"), json.Number("0.2")
			})
		}}, caseDef{"base text, edge of the tolerance", baseArgs, func(t tree) {
			t["base.json"] = t[outJSON]
			t.jsonEdit("base.json", func(m map[string]any) {
				s := m["summary"].(map[string]any)
				s["match_ratio"], s["coverage_ratio"] = json.Number("0.9758"), json.Number("0.5887")
			})
		}})

	// Messages and the Go source they are read from.
	add(writeCase("messages: CRLF line endings", func(t tree) { t[messages] = strings.ReplaceAll(t[messages], "\n", "\r\n") }),
		writeCase("messages: lone CR line endings", func(t tree) { t[messages] = strings.ReplaceAll(t[messages], "\n", "\r") }),
		checkCase("messages: a message with no recorded answer and none documented", func(t tree) {
			t.replace(messages, `MsgParse:             {"parse", KindParse`, `MsgParse:             {"parse", KindParse`)
			t[messages] += "\nvar extra = map[Msg]spec{\n\tMsgExtra: {\"extra-one\", KindParse, http.StatusBadRequest, ShapeRoute},\n}\n"
		}),
		checkCase("messages: a documented message loses its test", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) {
				for _, v := range m["no_recorded_answer"].(map[string]any) {
					v.(map[string]any)["tests"] = []any{"TestNoSuchTestAnywhere"}
					break
				}
			})
		}),
		checkCase("messages: a documented message that has rows", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) {
				m["no_recorded_answer"].(map[string]any)["parse"] = map[string]any{"reason": "r", "tests": []any{}}
			})
		}),
		checkCase("messages: no stage", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) { delete(m["message_stage"].(map[string]any), "parse") })
		}),
		writeCase("messages: a text constant and a summary with Unicode", func(t tree) {
			t.replace(messages, "textCanceled      = \"the request was cancelled by the client\"", "textCanceled      = \"the request was cancelled by the client é\\u2028\\\"x\\\"\"")
			t.replace(messages, "// MsgParse: \"parse error at line L, col C: <detail>\"", "// MsgParse:\u00a0\u3000\"parse error é at line L, col C: <detail>\"")
		}),
		writeCase("messages: a changed template and summary", func(t tree) {
			t.replace(messages, `"parse error : "+detail`, `"parse error : "+detail+" more"`)
			t.replace(messages, "// MsgInputTooLong:", "//   MsgInputTooLong:")
		}),
		writeCase("messages: expression forms in a constructor", func(t tree) {
			t[messages] += "\nfunc forms() {\n\t_ = newError(MsgParse, strconv.Quote(a)+FormatDuration(b)+c.String()+d.Error()+strconv.Itoa(e)+textCanceled+\"lit\"+f, nil)\n\t_ = newError(MsgNumber, g(h)+\"x\", nil)\n\t_ = newError(MsgNumber, b.WriteString(\"a, b\"), nil)\n\t_ = newError(MsgNumber)\n\t_ = newError(MsgNotThere, \"x\", nil)\n}\n"
		}),
		writeCase("messages: a constructor spread over lines with quotes and nesting", func(t tree) {
			t[messages] += "\nfunc spread() {\n\treturn newError(MsgParse,\n\t\t\"a (b\" +\n\t\t\t`raw ' \" text` + x[1],\n\t\tfmt.Sprintf(\"%d, %s\", a, b))\n}\n"
		}),
		writeCase("messages: the none message and a duplicate id", func(t tree) {
			t.replace(messages, `MsgParse:             {"parse", KindParse`, `MsgParse:             {"none", KindParse`)
		}),
		writeCase("messages: two constants share an id", func(t tree) {
			t.replace(messages, `{"parse-input-size", KindParse`, `{"parse", KindParse`)
		}),
		writeCase("messages: a custom status", func(t tree) {
			t.replace(messages, `{"parse", KindParse, http.StatusBadRequest, ShapeRoute}`, `{"parse", KindParse, StatusClientClosedRequest, ShapeFrontend}`)
		}),
		writeCase("messages: Unicode identifiers", func(t tree) {
			t[messages] += "\nvar u = map[Msg]spec{\n\tMsgÉcole: {\"ecole\", KindParse, http.StatusBadRequest, ShapeRoute},\n}\nfunc ünï() { _ = newError(MsgÉcole, \"é \"+tÉxt, nil) }\n"
			t[messages] += "\n\u00a0\u00a0// MsgÉcole: summary\u2003é\n\u00a0\u00a0MsgÉcole\n"
		}),
	)

	// Recorded answers.
	add(writeCase("rows: a limit message sets the kind", func(t tree) {
		setRow(t, "r0001", func(r map[string]any) { r["msg"] = "limit-line-count" })
	}),
		checkCase("rows: an unknown message", func(t tree) { setRow(t, "r0001", func(r map[string]any) { r["msg"] = "no-such" }) }),
		writeCase("rows: a trigger no rule matches", func(t tree) {
			setRow(t, "r0001", func(r map[string]any) { r["trigger"] = "weird:thing" })
		}),
		writeCase("rows: a success and a status 101", func(t tree) {
			setRow(t, "r0001", func(r map[string]any) { delete(r, "msg"); loki(r)["status"] = json.Number("200"); loki(r)["body"] = "" })
			setRow(t, "r0002", func(r map[string]any) { loki(r)["status"] = json.Number("101") })
		}),
		writeCase("rows: an unmapped answer with no rule", func(t tree) {
			setRow(t, "r0001", func(r map[string]any) { delete(r, "msg"); loki(r)["body"] = "something new" })
		}),
		checkCase("rows: an unmapped answer with no rule, check", func(t tree) {
			setRow(t, "r0001", func(r map[string]any) {
				delete(r, "msg")
				loki(r)["body"] = "é\x00\u2028 something new that is longer than sixty characters in a row, yes it is"
			})
		}),
		writeCase("rows: body and header shapes", func(t tree) {
			setRow(t, "r0001", func(r map[string]any) {
				loki(r)["body"] = "a\n"
				loki(r)["content_type"] = nil
				loki(r)["nosniff"] = ""
			})
			setRow(t, "r0002", func(r map[string]any) {
				loki(r)["body"] = "é"
				loki(r)["content_type"] = "text/é"
				loki(r)["nosniff"] = "x"
			})
			setRow(t, "r0003", func(r map[string]any) { loki(r)["body"] = ""; loki(r)["nosniff"] = true })
		}),
		writeCase("rows: ids sort with Unicode and digits", func(t tree) {
			setRow(t, "r0001", func(r map[string]any) { r["id"] = "é1" })
			setRow(t, "r0002", func(r map[string]any) { r["id"] = "R2" })
			setRow(t, "r0003", func(r map[string]any) { r["id"] = "r10" })
		}),
		writeCase("rows: a route with a slash, and an unknown path", func(t tree) {
			setRow(t, "r0001", func(r map[string]any) { r["route"] = "/x/y" })
			setRow(t, "r0002", func(r map[string]any) { r["route"] = "/x/z"; r["trigger"] = "shape:unknown-path-1" })
		}),
		writeCase("rows: only the header", func(t tree) { t.rowEdit(answers, func(int, map[string]any) bool { return false }) }),
		writeCase("rows: blank lines and a header without the versions", func(t tree) {
			lines := strings.SplitN(t[answers], "\n", 2)
			t[answers] = `{"_source":"nothing here"}` + "\n\n \u2003\n" + lines[1]
		}),
		writeCase("rows: another Loki version header", func(t tree) {
			t.replace(answers, "Loki 3.7.10 answers recorded", "Loki 10.20.30 answers recorded")
			t.replace(answers, "recorded over HTTP on 2026-11-18", "recorded over HTTP on 2027-01-02")
		}),
		writeCase("rows: every row comparable", func(t tree) {
			t.rowEdit(answers, func(_ int, r map[string]any) bool { delete(r, "not_comparable"); return true })
		}),
		writeCase("rows: no row comparable", func(t tree) {
			t.rowEdit(answers, func(_ int, r map[string]any) bool { r["not_comparable"] = "x"; return true })
		}),
	)

	add(writeCase("rows: recorded in reverse order", func(t tree) {
		lines := strings.Split(strings.TrimRight(t[answers], "\n"), "\n")
		out := []string{lines[0]}
		for i := len(lines) - 1; i > 0; i-- {
			out = append(out, lines[i])
		}
		t[answers] = strings.Join(out, "\n") + "\n"
	}),
		writeCase("lists wrap at their column limit, every row one message", func(t tree) {
			t.jsonEdit(known, func(m map[string]any) { m["rows"] = map[string]any{} })
			t.rowEdit(answers, func(i int, r map[string]any) bool {
				r["msg"] = "parse"
				r["id"] = fmt.Sprintf("z%s%d", strings.Repeat("y", i%5), i)
				return true
			})
		}),
		writeCase("lists wrap at their column limit, an id longer than a line", func(t tree) {
			setRow(t, "r0001", func(r map[string]any) { r["id"] = "!" + strings.Repeat("l", 140) })
			t.replace(known, `"rows": {`, `"rows": {"!`+strings.Repeat("l", 140)+`": 1, `)
		}),
		writeCase("lists wrap at their column limit, with the ids of many lengths", func(t tree) {
			t.jsonEdit(known, func(m map[string]any) { m["rows"] = map[string]any{} })
			t.rowEdit(answers, func(i int, r map[string]any) bool {
				if r["msg"] == "parse" {
					r["id"] = fmt.Sprintf("p%s%03d", strings.Repeat("x", i%29), i)
				}
				return true
			})
		}),
		writeCase("lists wrap at their column limit, with other lengths", func(t tree) {
			t.jsonEdit(known, func(m map[string]any) { m["rows"] = map[string]any{} })
			t.rowEdit(answers, func(i int, r map[string]any) bool {
				if r["msg"] == "parse" {
					r["id"] = fmt.Sprintf("q%s%d", strings.Repeat("é", i%13), i)
				}
				return true
			})
		}),
		writeCase("messages: a row line with Unicode white space around the pieces", func(t tree) {
			t.replace(messages, `MsgParse:             {"parse", KindParse`, "\u3000\u2003MsgParse:\u3000\u00a0{\"parse\", KindParse")
		}),
		checkCase("rows: a trigger with a single quote in its text", func(t tree) {
			setRow(t, "r0001", func(r map[string]any) { r["trigger"] = "it's weird" })
		}),
		checkCase("rows: a trigger with both kinds of quote", func(t tree) {
			setRow(t, "r0001", func(r map[string]any) {
				r["trigger"] = "it's \"weird\"\u2028\x01é\U0001F600\uffff\U000E0001\u00ad\x7f\x85¡ÿ"
			})
		}),
		checkCase("order: two issues of one stage", func(t tree) {
			t.rowEdit(orderRow, func(i int, r map[string]any) bool {
				if i == 0 {
					r["trigger"] = "combo:bad-query+bad-selector"
					r["issues"] = []any{"parse", "parse-input-size"}
					r["wins"] = "parse-input-size"
					r["route"] = "query"
				}
				return true
			})
		}),
		checkCase("order: an instant-bad token", func(t tree) {
			t.rowEdit(orderRow, func(i int, r map[string]any) bool {
				if i == 0 {
					r["trigger"] = "combo:instant-bad-query+instant-metric-bad-query"
					r["issues"] = []any{"parse", "parse-input-size"}
					r["wins"] = "parse-input-size"
				}
				return true
			})
		}),
	)

	// Known differences and leaks.
	add(checkCase("known: a row that is not recorded and a row that is not comparable", func(t tree) {
		t.jsonEdit(known, func(m map[string]any) {
			rows := m["rows"].(map[string]any)
			rows["r9999"] = "x"
			rows["r0233"] = "x"
		})
	}),
		writeCase("known: every row differs", func(t tree) {
			t.jsonEdit(known, func(m map[string]any) {
				rows := map[string]any{}
				for i := 1; i < 40; i++ {
					rows[fmt.Sprintf("r%04d", i)] = "x"
				}
				m["rows"] = rows
			})
		}),
		writeCase("known: no ceiling and no rows", func(t tree) {
			t.jsonEdit(known, func(m map[string]any) { delete(m, "ceiling"); m["rows"] = map[string]any{} })
		}),
		writeCase("known: a ceiling that is a list", func(t tree) {
			t.jsonEdit(known, func(m map[string]any) { m["ceiling"] = []any{json.Number("1"), json.Number("2.50"), nil, "é"} })
		}),
		checkCase("known: duplicate order of rows reported", func(t tree) {
			t[known] = `{"ceiling": 3, "rows": {"r9998": 1, "r0233": 2, "r9997": 3, "r9998": 4}}` + "\n"
		}),
		writeCase("leaks: a leaking cell", func(t tree) {
			t.jsonEdit(leaks, func(m map[string]any) {
				m["leaks"] = map[string]any{"query_range_log conn_reset": []any{"case-b", "case-a", "case-a"}, "query_range_rate timeout": []any{"case-c"}, "labels timeout": []any{"z"}, "query_instant conn_reset": []any{"i"}, "index_stats oversize": []any{"leak-1"}, "detected_fields oversize": []any{"leak-2", "leak-1"}}
			})
		}),
		checkCase("leaks: a leak of a route the gate does not have", func(t tree) {
			t.jsonEdit(leaks, func(m map[string]any) { m["leaks"] = map[string]any{"nothing x": []any{"q"}} })
		}),
	)

	// Check order.
	add(checkCase("order: the answer is none of the errors", func(t tree) {
		t.rowEdit(orderRow, func(i int, r map[string]any) bool {
			if i == 0 {
				r["wins"] = "no-such"
			}
			return true
		})
	}),
		checkCase("order: the answer contradicts the stage ranks", func(t tree) {
			t.rowEdit(orderRow, func(i int, r map[string]any) bool {
				if i < 6 {
					is := r["issues"].([]any)
					if len(is) == 2 {
						r["wins"] = is[1]
					}
				}
				return true
			})
		}),
		writeCase("order: a message with no stage is skipped", func(t tree) {
			t.rowEdit(orderRow, func(i int, r map[string]any) bool {
				if i == 0 {
					r["issues"] = []any{"no-such-one", "no-such-two"}
					r["wins"] = "no-such-one"
					r["trigger"] = "combo:zzz+yyy"
				}
				return true
			})
		}),
		writeCase("order: no rows and one", func(t tree) { t.rowEdit(orderRow, func(i int, r map[string]any) bool { return i == 0 }) }),
		writeCase("order: a different route and token shorter than the issues", func(t tree) {
			t.rowEdit(orderRow, func(i int, r map[string]any) bool {
				if i == 0 {
					r["route"] = "tail"
					r["trigger"] = "combo:tail-up-bad-query"
				}
				return true
			})
		}),
	)

	// The spec.
	add(checkCase("spec: stage ranks tie, in file order", func(t tree) {
		t.replace(spec, `"routing": 0,`, `"routing": 1,`)
	}),
		writeCase("spec: stage ranks tie, written", func(t tree) { t.replace(spec, `"routing": 0,`, `"routing": 1,`) }),
		writeCase("spec: float and exponent ranks", func(t tree) {
			t.replace(spec, `"routing": 0,`, `"routing": 0.5,`)
			t.replace(spec, `"request_decoding": 1,`, `"request_decoding": 1.0,`)
			t.replace(spec, `"parameters": 2,`, `"parameters": 2.5e0,`)
			t.replace(spec, `"execution": 6`, `"execution": 1e6`)
		}),
		writeCase("spec: a route label and the cells", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) {
				m["route_labels"].(map[string]any)["query"] = "Query é"
				rk := m["route_kinds"].(map[string]any)
				rk["extra_route"] = []any{"parameters", "limits"}
				rk["other"] = "all"
			})
		}),
		checkCase("spec: a gate route no prefix maps", func(t tree) {
			t.replace(gate, `{name: "labels", path:`, `{name: "nothing_maps", path:`)
		}),
		checkCase("spec: a gate mode the spec does not know", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) {
				for k := range m["gate_mode_kinds"].(map[string]any) {
					delete(m["gate_mode_kinds"].(map[string]any), k)
					break
				}
			})
		}),
		checkCase("spec: a mode line the script cannot read", func(t tree) {
			t.replace(gate, "var errLayerModes = []string{\n", "var errLayerModes = []string{\n\t\"a\", \"b\",\n")
		}),
		checkCase("spec: the e2e test is missing", func(t tree) { t[e2eFile] = "package e2e\n" }),
		checkCase("spec: an e2e marker is missing", func(t tree) { t[e2eFile] = strings.Replace(t[e2eFile], `"vl_stopped"`, `"vl_x"`, 1) }),
		checkCase("spec: the unit gate and e2e tests are missing", func(t tree) {
			delete(t, "internal/proxy/loki_error_answers_replay_test.go")
			t["test/e2e-compat/error_answers_like_loki_test.go"] = "package e2e\n"
		}),
		writeCase("spec: an unmapped rule that matches nothing", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) {
				u := m["unmapped_messages"].([]any)
				u = append(u, map[string]any{"id": "extra-é", "status": json.Number("418"), "body": "^teapot", "template": "T é", "about": "About \"it\""})
				m["unmapped_messages"] = u
			})
		}),
		writeCase("spec: an unmapped rule with a Unicode class and a flag-less anchor", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) {
				u := m["unmapped_messages"].([]any)
				u[1].(map[string]any)["body"] = `^Upgrade\s+Required$`
				u[2].(map[string]any)["body"] = `^\w+BytesPer\w+`
			})
		}),
		writeCase("spec: a trigger rule by exact text", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) {
				m["trigger_kinds"] = append([]any{map[string]any{"exact": []any{"logql:empty"}, "kind": "limits"}}, m["trigger_kinds"].([]any)...)
			})
		}),
		writeCase("spec: the route stage rank overrides", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) {
				m["route_stage_rank"] = map[string]any{"query_range": map[string]any{"logql_syntax": json.Number("9")}, "query": map[string]any{}}
			})
		}),
		checkCase("spec: the backend reason and tenant reason", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) {
				m["backend_cells_reason"] = "backend é"
				m["tenant_cells_reason"] = "tenant é"
			})
		}),
	)

	add(checkCase("spec: a message loses its documented reason", func(t tree) {
		t.jsonEdit(spec, func(m map[string]any) { delete(m["no_recorded_answer"].(map[string]any), "canceled") })
	}),
		checkCase("spec: a message the spec does not stage", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) { delete(m["message_stage"].(map[string]any), "direction") })
		}),
		checkCase("spec: a documented test that does not exist", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) {
				m["no_recorded_answer"].(map[string]any)["canceled"].(map[string]any)["tests"] = []any{"TestNoSuchGate"}
			})
		}),
		checkCase("spec: the gate mode conn_reset is not classified", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) { delete(m["gate_mode_kinds"].(map[string]any), "conn_reset") })
		}),
		checkCase("spec: the gate route index_stats is not mapped", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) { delete(m["gate_route_map"].(map[string]any), "index_stats") })
		}),
		checkCase("spec: the first unmapped rule is gone", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) { m["unmapped_messages"] = m["unmapped_messages"].([]any)[1:] })
		}),
		checkCase("spec: the first trigger rule is gone", func(t tree) {
			t.jsonEdit(spec, func(m map[string]any) { m["trigger_kinds"] = m["trigger_kinds"].([]any)[1:] })
		}),
	)

	// The proxy's error call sites.
	add(writeCase("errors: many messages, Unicode, a missing status", func(t tree) {
		t.jsonEdit(errs, func(m map[string]any) {
			by := m["summary"].(map[string]any)["by_status"].(map[string]any)
			var msgs []any
			for i := 0; i < 45; i++ {
				msgs = append(msgs, fmt.Sprintf("message %d é\u2028\x7f\"q\"", i))
			}
			by["400"] = map[string]any{"count": json.Number("12"), "dynamic_sites": json.Number("3"), "messages": msgs}
			delete(by, "500")
			by["301"] = map[string]any{"count": json.Number("1.5")}
		})
	}),
		writeCase("errors: no summary entry for any status", func(t tree) {
			t.jsonEdit(errs, func(m map[string]any) { m["summary"].(map[string]any)["by_status"] = map[string]any{} })
		}),
		checkCase("errors: the source file is missing", func(t tree) { delete(t, errs) }),
		checkCase("errors: a Go source that is not UTF-8", func(t tree) { t[messages] += "\xff\xfe" }),
	)
	return defs
}

func buildReference(t *testing.T) reference {
	root := "../../.."
	base := baseTree(root)
	ref := reference{Base: base}
	for _, d := range caseDefs() {
		tr := base.clone()
		d.mut(tr)
		rec := pythonRun(t, tr, d.args)
		if strings.Contains(rec.Stderr, "Traceback") {
			t.Logf("skipped %q: the script crashed on it (outside its contract): %s", d.name, lastLine(rec.Stderr))
			continue
		}
		rec.Name, rec.Args, rec.Patch = d.name, d.args, diffPatch(base, tr)
		ref.Cases = append(ref.Cases, rec)
	}
	return ref
}

func writeReference(t *testing.T, ref reference) {
	var raw bytes.Buffer
	enc := json.NewEncoder(&raw)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(ref); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&out, gzip.BestCompression)
	_, _ = zw.Write(raw.Bytes())
	_ = zw.Close()
	if err := os.WriteFile(referenceFile, out.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readReference(t *testing.T) reference {
	f, err := os.Open(referenceFile)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var ref reference
	if err := json.NewDecoder(zr).Decode(&ref); err != nil {
		t.Fatal(err)
	}
	return ref
}

func TestMain(m *testing.M) {
	os.Exit(m.Run())
}

// conformance: quality/error-registry-go, error-registry-report
func TestEquivalence(t *testing.T) {
	if recording != "" {
		writeReference(t, buildReference(t))
	}
	ref := readReference(t)
	if len(ref.Cases) < 60 {
		t.Fatalf("the reference holds %d cases", len(ref.Cases))
	}
	for _, c := range ref.Cases {
		c := c
		t.Run(c.Name, func(t *testing.T) {
			got := goRun(t, applyPatch(ref.Base, c.Patch), c.Args)
			if got.Code != c.Code {
				t.Errorf("exit status %d, the script's %d\nstdout: %s\nstderr: %s", got.Code, c.Code, got.Stdout, got.Stderr)
			}
			if got.Stdout != c.Stdout {
				t.Errorf("stdout differs\n got: %q\nwant: %q", got.Stdout, c.Stdout)
			}
			if got.Stderr != c.Stderr {
				t.Errorf("stderr differs\n got: %q\nwant: %q", got.Stderr, c.Stderr)
			}
			for _, p := range sortedKeys(mergeKeys(got.Files, c.Files)) {
				if got.Files[p] != c.Files[p] {
					t.Errorf("file %s: hash %q, the script's %q", p, got.Files[p], c.Files[p])
				}
			}
		})
	}
}

func mergeKeys(a, b map[string]string) map[string]string {
	out := map[string]string{}
	for k := range a {
		out[k] = ""
	}
	for k := range b {
		out[k] = ""
	}
	return out
}

// conformance: quality/error-registry-go, error-registry-report
func TestJSONNumbersKeepTheirKind(t *testing.T) {
	if got := string(pyjson.Marshal(map[string]any{"a": json.Number("1.0")})); !strings.Contains(got, "1.0") {
		t.Fatalf("got %s", got)
	}
}

func lastLine(s string) string {
	lines := strings.Split(strings.TrimSpace(s), "\n")
	return lines[len(lines)-1]
}
