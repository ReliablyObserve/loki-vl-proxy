package settlepatterns

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// The script's answers are committed (testdata/reference.json.gz): for every case, the bytes the script's
// settle_pattern_history produced. Python runs only when recording:
//
//	LVP_SETTLE_REFERENCE=<directory holding the old bench/ab> go test ./test/registry/settlepatterns -run TestRecord
//
// The directory must hold the script as it was before it became a thin adapter (the commit before this package).
var recording = os.Getenv("LVP_SETTLE_REFERENCE")

const driver = `
import json, sys, io, contextlib
from unittest import mock
sys.path.insert(0, sys.argv[1])
import perf_matrix
reuse = perf_matrix.reuse
cases = json.load(open(sys.argv[2]))
out = []
for c in cases:
    clock = {"t": 1000.0}
    def mono():
        v = clock["t"]; clock["t"] += c["tick"]; return v
    sleeps = []
    def sleep(s):
        sleeps.append(s); clock["t"] += s
    calls = {}
    seqs = {u: list(v) for u, v in (c["scrapes"] or {}).items()}
    def scrape(url, **kw):
        calls[url] = calls.get(url, 0) + 1
        seq = seqs[url]
        item = seq.pop(0) if len(seq) > 1 else seq[0]
        return None if item is None else reuse.parse(item)
    initial = {}
    for name, text in (c["initial"] or {}).items():
        initial[name] = None if text is None else reuse.parse(text)
    buf = io.StringIO()
    res = {}
    with mock.patch.object(perf_matrix.reuse, "scrape", scrape), mock.patch.object(perf_matrix.time, "monotonic", mono), \
            mock.patch.object(perf_matrix.time, "sleep", sleep), contextlib.redirect_stdout(buf):
        try:
            res["receipt"] = perf_matrix.settle_pattern_history([(n, u) for n, u in c["targets"]], initial, c["stage"], c["timeout"])
        except RuntimeError as e:
            res["error"] = str(e)
    res["printed"] = buf.getvalue()
    res["scrapes"] = calls
    res["sleeps"] = len(sleeps)
    out.append(json.dumps(res, indent=2, sort_keys=True) + "\n")
json.dump(out, sys.stdout)
`

func allCases() []Case { return append(handCases(), randomCases(300)...) }

// goResult is the answer the driver writes for a case, from the Go form.
func goResult(c Case) string {
	clock := 1000.0
	calls := map[string]any{}
	sleeps := 0
	seqs := map[string][]*string{}
	for u, v := range c.Scrapes {
		seqs[u] = append([]*string(nil), v...)
	}
	env := Env{
		Now: func() float64 { v := clock; clock += c.Tick; return v },
		Sleep: func(s float64) {
			sleeps++
			clock += s
		},
		Scrape: func(url string) Snapshot {
			n, _ := calls[url].(int)
			calls[url] = n + 1
			seq := seqs[url]
			item := seq[0]
			if len(seq) > 1 {
				item, seqs[url] = seq[0], seq[1:]
			}
			if item == nil {
				return nil
			}
			return Parse(*item)
		},
	}
	initial := map[string]Snapshot{}
	for name, text := range c.Initial {
		if text != nil {
			initial[name] = Parse(*text)
		}
	}
	var targets []Target
	for _, t := range c.Targets {
		targets = append(targets, Target{Name: t[0], URL: t[1], FullRange: true})
	}
	res := map[string]any{}
	r, err := Settle(targets, initial, c.Stage, c.Timeout, env)
	if err != nil {
		res["error"] = err.(*Error).Msg
		res["printed"] = ""
	} else {
		res["receipt"] = r.Value()
		res["printed"] = r.Line + "\n"
	}
	res["scrapes"] = calls
	res["sleeps"] = sleeps
	return string(pyjson.Marshal(res))
}

const referencePath = "testdata/reference.json.gz"

type reference struct {
	Cases   []Case   `json:"cases"`
	Answers []string `json:"answers"`
}

func TestRecord(t *testing.T) {
	if recording == "" {
		t.Skip("records the script's answers; set LVP_SETTLE_REFERENCE to the directory holding the old bench/ab")
	}
	cases := allCases()
	dir := t.TempDir()
	in := filepath.Join(dir, "cases.json")
	raw, _ := json.Marshal(cases)
	if err := os.WriteFile(in, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(dir, "driver.py")
	if err := os.WriteFile(script, []byte(driver), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", "-I", script, recording, in)
	var out, errb bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errb
	if err := cmd.Run(); err != nil {
		t.Fatalf("%v\n%s", err, errb.String())
	}
	var answers []string
	if err := json.Unmarshal(out.Bytes(), &answers); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	zw, _ := gzip.NewWriterLevel(&buf, gzip.BestCompression)
	enc := json.NewEncoder(zw)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(reference{Cases: cases, Answers: answers})
	_ = zw.Close()
	if err := os.WriteFile(referencePath, buf.Bytes(), 0o644); err != nil {
		t.Fatal(err)
	}
}

func readReference(t *testing.T) reference {
	f, err := os.Open(referencePath)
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

// The recorded cases give the script's bytes through the Go form: receipt, printed line, error text, how often each
// proxy was read and how often the wait slept.
// conformance: quality/settle-patterns-go, settle-patterns-history, semantics/patterns-history-window-reads
func TestMatchesTheScriptsRecordedAnswers(t *testing.T) {
	ref := readReference(t)
	if len(ref.Cases) < 300 || len(ref.Cases) != len(ref.Answers) {
		t.Fatalf("reference holds %d cases and %d answers", len(ref.Cases), len(ref.Answers))
	}
	outcomes := map[string]int{}
	for i, c := range ref.Cases {
		got := goResult(c)
		if got != ref.Answers[i] {
			t.Errorf("%s:\n got: %s\nwant: %s", c.Name, got, ref.Answers[i])
		}
		switch {
		case strings.Contains(ref.Answers[i], `"error"`):
			outcomes["error"]++
		default:
			outcomes["receipt"]++
		}
	}
	// the recording must hold both kinds, or it proves little
	if outcomes["error"] < 20 || outcomes["receipt"] < 60 {
		t.Fatalf("recorded outcomes %v", outcomes)
	}
	t.Logf("%d cases: %v", len(ref.Cases), outcomes)
}

func TestRecordedCasesAreTheGeneratedCases(t *testing.T) {
	ref := readReference(t)
	want, _ := json.Marshal(allCases())
	got, _ := json.Marshal(ref.Cases)
	if !bytes.Equal(want, got) {
		t.Fatal("the committed cases differ from the generated ones; record again (LVP_SETTLE_REFERENCE)")
	}
}

// The intended difference: a proxy run with -patterns-full-range=false counts no history ahead, so the history
// stage does not wait for it (the script waited the full timeout and failed); the build stage still does.
// conformance: quality/settle-patterns-go, settle-patterns-history, semantics/patterns-history-window-reads
func TestSkipsTheHistoryWaitWithoutFullRange(t *testing.T) {
	scrapes := 0
	env := Env{
		Scrape: func(string) Snapshot { scrapes++; return Snapshot{} },
		Now:    func() float64 { return 0 },
		Sleep:  func(float64) { t.Fatal("slept") },
	}
	off := []Target{{"base", "http://a", false}, {"pr", "http://b", false}, {"loki", "http://l", true}}
	initial := map[string]Snapshot{"base": {}, "pr": {}}
	r, err := Settle(off, initial, "history", 120, env)
	if err != nil {
		t.Fatal(err)
	}
	if scrapes != 0 || r.Line != "patterns history after 1h: {'base': 'skipped', 'pr': 'skipped'}, waited 0.0s" {
		t.Fatalf("scrapes %d, line %q", scrapes, r.Line)
	}
	// with the flag on, the same inputs time out as before
	on := []Target{{"base", "http://a", true}, {"pr", "http://b", true}}
	clock := 0.0
	env.Now = func() float64 { clock += 100; return clock }
	env.Sleep = func(float64) {}
	if _, err := Settle(on, initial, "history", 120, env); err == nil || err.Error() != "base timed out waiting for patterns history" {
		t.Fatalf("got %v", err)
	}
	// the build stage still waits, flag or not
	scrapes = 0
	clock = 0
	env.Scrape = func(string) Snapshot {
		scrapes++
		return Parse(op("patterns_state", "built", "1"))
	}
	r, err = Settle(off, initial, "build", 120, env)
	if err != nil || scrapes != 2 || r.States[0].State != "built" {
		t.Fatalf("build: %v %d %v", err, scrapes, r.States)
	}
	// a flag set on one proxy only is an unmatched state, as a built/over_cap mix is
	mixed := []Target{{"base", "http://a", false}, {"pr", "http://b", true}}
	env.Scrape = func(string) Snapshot { return Parse(op("patterns_history", "prewarmed", "1")) }
	if _, err := Settle(mixed, initial, "history", 120, env); err == nil || !strings.HasPrefix(err.Error(), "unmatched patterns history: ") {
		t.Fatalf("mixed: %v", err)
	}
}

// The command reads a request on stdin, polls the real /metrics over HTTP and answers in JSON.
// conformance: quality/settle-patterns-go, settle-patterns-history
func TestCommandAnswersOverHTTP(t *testing.T) {
	var mu sync.Mutex
	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		hits++
		n := hits
		mu.Unlock()
		if r.URL.Path != "/metrics" {
			http.NotFound(w, r)
			return
		}
		if n >= 3 {
			_, _ = io.WriteString(w, op("patterns_history", "prewarmed", "2")+"loki_vl_proxy_backend_duration_seconds_count{endpoint=\"query\"} 4\n")
			return
		}
		_, _ = io.WriteString(w, op("patterns_history", "prewarmed", "1"))
	}))
	defer srv.Close()
	req := `{"stage":"history","timeout":30,"targets":[{"name":"base","url":"` + srv.URL + `/"},{"name":"loki","url":"http://127.0.0.1:1"}],` +
		`"initial":{"base":{"patterns_history:prewarmed":1.0}}}`
	var out bytes.Buffer
	if code := Run(strings.NewReader(req), &out, RealEnv()); code != 0 {
		t.Fatalf("exit %d: %s", code, out.String())
	}
	var ans struct {
		OK      bool           `json:"ok"`
		Line    string         `json:"line"`
		Receipt map[string]any `json:"receipt"`
	}
	if err := json.Unmarshal(out.Bytes(), &ans); err != nil || !ans.OK {
		t.Fatalf("%v: %s", err, out.String())
	}
	since := ans.Receipt["since_start"].(map[string]any)["base"].(map[string]any)
	if since["patterns_history:prewarmed"] != 1.0 || since["vl_calls"] != 4.0 || !strings.HasPrefix(ans.Line, "patterns history after 1h: {'base': 'prewarmed'}, waited ") {
		t.Fatalf("%s", out.String())
	}
	// an unreadable metrics endpoint is the script's error text; a bad request exits 2
	out.Reset()
	bad := `{"stage":"build","targets":[{"name":"base","url":"http://127.0.0.1:1"}],"initial":{"base":{}}}`
	if code := Run(strings.NewReader(bad), &out, RealEnv()); code != 0 || !strings.Contains(out.String(), "base missing patterns counters during build") {
		t.Fatalf("exit %d: %s", code, out.String())
	}
	out.Reset()
	if code := Run(strings.NewReader("{"), &out, RealEnv()); code != 2 {
		t.Fatalf("exit %d", code)
	}
}

func TestSplitLinesAndNumbersReadAsPythonDoes(t *testing.T) {
	got := SplitLines("a\r\nb\rc\nd\x0be\x0cf\x1cg\x1dh\x1ei\u0085j\u2028k\u2029l\n\n")
	want := []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", ""}
	if strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("%q", got)
	}
	for in, want := range map[string]bool{"1_0": true, "1__0": false, "_1": false, "1_": false, "0x10": false, "1e5": true, "1e": false,
		".": false, "\u0661\u0662": true, "+.5e-3": true, "1_0.5_5e1_0": true, "1e_5": false, "": false, "5.": true} {
		if _, ok := pyFloatValue(in); ok != want {
			t.Errorf("%q: ok=%v", in, ok)
		}
	}
	if v, _ := pyFloatValue("\u0661\u0662"); v != 12 {
		t.Fatalf("%v", v)
	}
}

// BenchmarkSettleRealisticMetrics is one poll over a /metrics body of about 3000 lines (the script took about 10 ms).
func BenchmarkSettleRealisticMetrics(b *testing.B) {
	var sb strings.Builder
	for i := 0; i < 3000; i++ {
		sb.WriteString(`loki_vl_proxy_other_total{route="/r` + strings.Repeat("x", i%7) + `",code="200"} 5` + "\n")
	}
	sb.WriteString(`loki_vl_proxy_backend_duration_seconds_count{endpoint="query"} 11` + "\nprocess_cpu_seconds_total 12.5\nprocess_resident_memory_bytes 1.5e8\n")
	body := sb.String()
	initial := map[string]Snapshot{"base": Parse(body), "pr": Parse(body)}
	env := Env{Scrape: func(string) Snapshot { return Parse(body + op("patterns_history", "prewarmed", "2")) },
		Now: func() float64 { return 0 }, Sleep: func(float64) {}}
	targets := []Target{{"base", "a", true}, {"pr", "b", true}}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := Settle(targets, initial, "history", 120, env); err != nil {
			b.Fatal(err)
		}
	}
}
