package syncerrors

import (
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/replay"
)

// To record again: LVP_SYNCERR_REFERENCE=<directory holding the old sync_errors.py and registry_io.py>
// go test ./test/registry/syncerrors (the repository's own proxy sources, in part, are the frozen base).
const referenceFile = "testdata/reference.json.gz"

var recording = os.Getenv("LVP_SYNCERR_REFERENCE")

// the real sources frozen into the base: the files with the most kinds of writers, kept small.
var realFiles = []string{
	"alerting.go", "cold_dispatch.go", "delete_api.go", "error_refusals.go", "binary_aggregation.go",
	"binary_aggregation_range.go", "scalar_binary_stats.go", "empty_without_metric.go", "metric_answer_samples.go",
	"backend_capabilities.go", "label_handlers.go", "http_utils.go",
}

func baseTree(root string) replay.Tree {
	t := replay.Tree{}
	for _, n := range realFiles {
		b, err := os.ReadFile(filepath.Join(root, "internal/proxy", n))
		if err != nil {
			panic(err)
		}
		t["internal/proxy/"+n] = strings.ReplaceAll(string(b), "\r\n", "\n")
	}
	return t
}

const hostile = "internal/proxy/zz_hostile.go"

var longLines = "\tp.writeError(w, http.StatusBadRequest, \"" + strings.Repeat("a long message ", 14) + "\")\n" +
	"\tp.writeError(w, http.StatusBadRequest, \"" + strings.Repeat("é", 100) + "z" + strings.Repeat("é", 70) + "\")\n"

var hostileSource = `package proxy

const (
	msgOne   = "constant message one"
	msgShort = "abc"
)

var msgTwo string = "variable message two"

func (p *Proxy) handle(w http.ResponseWriter, r *http.Request) {
	p.writeError(w, http.StatusBadRequest, "plain literal message")
	p.writeError(w, 400, msgOne)
	p.writeError(w, http.StatusNotFound, msgOne+" and "+msgTwo)
	p.writeError(w, http.StatusBadGateway, "x "+fmt.Sprintf("%d", n))
	p.writeError(w, status, err.Error())
	p.writeError(w, http.StatusTeapot, "no such name")
	p.writeError(w, 0, "zero status literal")
	p.writeError(w, 499, "client closed request")
	p.writeError(w, 418, "status teapot in digits")
	p.writeErrorCtx(r.Context(), w, http.StatusUnprocessableEntity, "ctx literal",
		extra)
	p.writeErrorShapedCtx(ctx, w, http.StatusServiceUnavailable, "shaped, with a comma", shape)
	p.writeErrorCause(w, http.StatusInternalServerError, "cause (with) [brackets] {braces}", cause)
	p.writeErrorShaped(w, http.StatusGatewayTimeout, "it's a \"quoted\" message", shape)
	p.writeDeleteError(w, http.StatusBadRequest, "delete message")
	p.writeLokiTextError(w, http.StatusRequestTimeout, "loki text")
	p.writeErr(w, http.StatusBadRequest, err)
	p.writeErrShaped(w, r, err, shape)
	p.writeBackendError(w, r, err, "back"+"end")
	p.writeGrafanaStatsFailure(w, err)
	p.writeVLStatsErrorBody(w, body)
	p.fail(w, r, lokierr.New(msgOne))
	p.writeError(w, http.StatusBadRequest)
	http.Error(w, "plain http error", http.StatusInternalServerError)
	http.Error(w, err.Error(), http.StatusBadRequest)
	http.Error(w, msgOne, 429)
	http.Error(w, "short")
	writeBodylessError(w, http.StatusNotAcceptable)
	writeBodylessError(w)
	p.writeError(w, http.StatusBadRequest, "` + "`raw`" + ` string with ` + "`backtick, comma`" + `")
	p.writeError(w, http.StatusBadRequest, "ünïcode message ✓ and 𝄞 astral")
	p.writeError(w, http.StatusBadRequest, "tab	inside "+"and quote \" end")
` + longLines + `	xp.writeError(w, http.StatusBadRequest, "not a writer call: no word boundary")
	ép.writeError(w, http.StatusBadRequest, "unicode letter before p")
	_p.writeError(w, http.StatusBadRequest, "underscore before p")
	other.p.writeError(w, http.StatusBadRequest, "dotted before p")
	nothttp.Error(w, "no boundary", 400)
}

var packageLevel = func() { p.writeError(nil, http.StatusBadRequest, "package level literal") }

func writeError(w http.ResponseWriter, status int, msg string) {
	p.writeError(w, status, msg)
	http.Error(w, msg, status)
}

func (p *Proxy) writeErr(w http.ResponseWriter, status int, err error) {
	p.writeErr(w, status, err)
}

func writeBodylessError(w http.ResponseWriter, status int) {
	writeBodylessError(w, status)
}

func ünïcodeName() {
	p.writeError(w, http.StatusBadRequest, "inside a function with a unicode name")
}
`

func manyMessages(n int) string {
	var b strings.Builder
	b.WriteString("package proxy\n\nfunc many() {\n")
	for i := 0; i < n; i++ {
		fmt.Fprintf(&b, "\tp.writeError(w, http.StatusBadRequest, \"message number %03d\")\n", n-i)
	}
	b.WriteString("}\n")
	return b.String()
}

func defs() []replay.Def {
	add := func(path, text string) func(t replay.Tree) {
		return func(t replay.Tree) { t[path] = text }
	}
	var out []replay.Def
	out = append(out, replay.Def{Name: "the frozen real sources", Mut: func(replay.Tree) {}})
	out = append(out, replay.Def{Name: "the hostile source added", Mut: add(hostile, hostileSource)})
	out = append(out, replay.Def{Name: "hostile source with CRLF", Mut: add(hostile, strings.ReplaceAll(hostileSource, "\n", "\r\n"))})
	out = append(out, replay.Def{Name: "hostile source with lone CR", Mut: add(hostile, strings.ReplaceAll(hostileSource, "\n", "\r"))})
	out = append(out, replay.Def{Name: "forty-five distinct messages under one status", Mut: add(hostile, manyMessages(45))})
	out = append(out, replay.Def{Name: "exactly forty messages", Mut: add(hostile, manyMessages(40))})
	out = append(out, replay.Def{Name: "forty-one messages", Mut: add(hostile, manyMessages(41))})
	out = append(out, replay.Def{Name: "no Go source at all", Mut: func(t replay.Tree) {
		for p := range t {
			delete(t, p)
		}
		t["internal/proxy/readme.txt"] = "nothing here\n"
	}})
	out = append(out, replay.Def{Name: "a test file and a text file are ignored", Mut: func(t replay.Tree) {
		t["internal/proxy/zz_test.go"] = hostileSource
		t["internal/proxy/zz.txt"] = hostileSource
		t["internal/proxy/zz.go.bak"] = hostileSource
	}})
	out = append(out, replay.Def{Name: "registry items already present are kept", Mut: func(t replay.Tree) {
		t[hostile] = hostileSource
		t["conformance/registry/loki/errors/status-400.yaml"] = "id: status-400\nkept: by hand\n"
		t["conformance/registry/loki/errors/status-derived.yaml"] = "kept\n"
	}})
	out = append(out, replay.Def{Name: "an existing generated file is replaced", Mut: func(t replay.Tree) {
		t[hostile] = hostileSource
		t["conformance/registry/generated/proxy/errors.json"] = "{}\n"
	}})
	out = append(out, replay.Def{Name: "constants in several files", Mut: func(t replay.Tree) {
		t["internal/proxy/aa_consts.go"] = "package proxy\n\nconst msgOne = \"first definition wins\"\nvar msgTwo = \"second\"\n"
		t["internal/proxy/zz_consts.go"] = "package proxy\n\nconst msgOne = \"later definition ignored\"\n"
		t[hostile] = "package proxy\nfunc f() {\n\tp.writeError(w, 400, msgOne)\n\tp.writeError(w, 400, msgTwo+\" tail\")\n}\n"
	}})
	out = append(out, replay.Def{Name: "constant forms", Mut: add(hostile, "package proxy\n"+
		"const a = \"one\" // comment\n"+
		"\tconst b string = \"constant with type and indent\"\n"+
		"var c = \"var constant value\"\n"+
		"var d, e = \"x\", \"y\"\n"+
		"x := \"short declaration is not a constant\"\n"+
		"const f = \"two\" + \"parts\"\n"+
		"func g() {\n\tp.writeError(w, 400, a)\n\tp.writeError(w, 400, b)\n\tp.writeError(w, 400, c)\n\tp.writeError(w, 400, x)\n\tp.writeError(w, 400, f)\n}\n")})
	out = append(out, replay.Def{Name: "calls cut by the end of the file", Mut: add(hostile, "package proxy\nfunc f() {\n\tp.writeError(w, 400, \"one\", (\n")})
	out = append(out, replay.Def{Name: "an unterminated string argument", Mut: add(hostile, "package proxy\nfunc f() {\n\tp.writeError(w, 400, \"open string)\n}\n")})
	out = append(out, replay.Def{Name: "nested calls and escapes in arguments", Mut: add(hostile, "package proxy\nfunc f() {\n"+
		"\tp.writeError(w, http.StatusBadRequest, fmt.Sprintf(\"a, b (%s) \\\" , \", g(h(1, 2), []int{3, 4})))\n"+
		"\tp.writeError(w, http.StatusBadRequest, 'x', \"after rune\")\n"+
		"\tp.writeError(w, http.StatusBadRequest,\n\t\t\"split\"+\n\t\t\"over lines\",\n\t)\n"+
		"\tp.writeError(w,\thttp.StatusBadRequest,\t\"tabs   and    spaces\")\n}\n")})
	out = append(out, replay.Def{Name: "the second function name wins for a site", Mut: add(hostile, "package proxy\n"+
		"func first() {\n}\n\nfunc (r *Recv) second(a int) {\n\tp.writeError(w, 400, \"in second\")\n}\n\nfunc Third_é9(x int) {\n\tp.writeError(w, 401, \"in third\")\n}\n  func indented() {\n\tp.writeError(w, 402, \"after an indented func\")\n}\nfunc (p *Proxy)broken(\n\tp.writeError(w, 403, \"signature without a space\")\n")})
	out = append(out, replay.Def{Name: "Unicode digits and spaces in a status token", Mut: add(hostile, "package proxy\nfunc f() {\n"+
		"\tp.writeError(w, 400\u00a0, \"nbsp after status\")\n\tp.writeError(w,\u3000500, \"ideographic space\")\n}\n")})
	out = append(out, replay.Def{Name: "text with an error's own text", Mut: add(hostile, "package proxy\nfunc f() {\n"+
		"\tp.writeError(w, 400, \"bad: \"+err.Error())\n\tp.writeError(w, 400, fmt.Sprintf(\"x %v\", e.Error()))\n\tp.writeError(w, 400, other)\n}\n")})
	out = append(out, replay.Def{Name: "message of three and four characters", Mut: add(hostile, "package proxy\nfunc f() {\n"+
		"\tp.writeError(w, 400, \"abc\")\n\tp.writeError(w, 401, \"abcd\")\n\tp.writeError(w, 402, \"ééé\")\n\tp.writeError(w, 403, \"éééé\")\n\tp.writeError(w, 404, \"a\"+\"bcde\")\n}\n")})
	out = append(out, replay.Def{Name: "spaced concatenations, signed statuses, a call named like an error", Mut: add(hostile, "package proxy\n"+
		"const aaa = \"constant text\"\nconst bbb = \"other text\"\nfunc f() {\n"+
		"\tp.writeError(w, 400, aaa + bbb)\n\tp.writeError(w, 400, aaa + \" tail\")\n\tp.writeError(w, 400, \"head \" + bbb)\n"+
		"\tp.writeError(w, -5, \"negative status\")\n\tp.writeError(w, +7, \"signed status\")\n\tp.writeError(w, 4e2, \"exponent\")\n"+
		"\tp.writeError(w, 400, fmt.Sprintf(\"%v\", MyError()))\n\tp.writeError(w, 400, \"x\"+Error())\n}\n")})
	out = append(out, replay.Def{Name: "layer helpers with several arguments", Mut: add(hostile, "package proxy\nfunc f() {\n"+
		"\tp.writeErr()\n\tp.writeErr(w)\n\tp.writeErr(w, status,  err,\n\t\tmore)\n\tp.fail(w, r, err)\n\tp.fail(w)\n}\n")})
	return out
}

func runGo(dir string, args []string, stdout, stderr io.Writer) int {
	if len(args) != 0 {
		_, _ = fmt.Fprintln(stderr, "usage: sync_errors.py")
		return 2
	}
	return Run(dir, stdout, stderr)
}

func TestEquivalence(t *testing.T) {
	if recording != "" {
		ref := replay.Record(t, baseTree("../../.."), defs(), pythonCommand(buildScript(t)))
		replay.WriteReference(t, referenceFile, ref)
	}
	replay.Verify(t, replay.ReadReference(t, referenceFile), 20, runGo)
}

// buildScript copies the old script next to its helper, and returns its path.
func buildScript(t *testing.T) string {
	dir := t.TempDir()
	for _, n := range []string{"sync_errors.py", "registry_io.py"} {
		b, err := os.ReadFile(filepath.Join(recording, n))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, n), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, "sync_errors.py")
}

func pythonCommand(script string) replay.Command {
	return func(_ string, args []string) *exec.Cmd {
		return exec.Command("python3", append([]string{"-B", script}, args...)...)
	}
}
