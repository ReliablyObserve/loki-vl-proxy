package history

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// The replay holds this package to bench/ab/history.py on the whole history: for every run of it, the files as they were
// after that run, with the ratchet and the list of rows above 2× Loki that the run before left. testdata/replay.tar.gz is
// the history, the shape sets, the registry's perf: blocks, today's ratchet and list, and a few run summaries;
// testdata/replay.json the SHA-256 of every file the script wrote for them. To record them again, with python3 and from
// this repository's files:
//
//	LVP_RECORD_PERF_HISTORY=1 go test -count=1 -run TestReplay ./test/perf/history
const (
	repoRoot   = "../../.."
	archive    = "testdata/replay.tar.gz"
	recorded   = "testdata/replay.json"
	recordEnv  = "LVP_RECORD_PERF_HISTORY"
	emptyList  = `{"rows": []}`
	historyDir = "history"
)

// scripts are the Python files the recording was made with.
var scripts = []string{"bench/ab/history.py", "bench/ab/over2x.py"}

type recording struct {
	Scripts map[string]string            `json:"scripts"`
	Steps   map[string]map[string]string `json:"steps"` // step -> file -> SHA-256
}

// asScript takes out what this package adds to the script's files: the note that a slowdown could not be judged by its
// calls and CPU, which no line of the archive holds, and in a line the columns for them.
func asScript(t *testing.T, name string, b []byte) []byte {
	t.Helper()
	if filepath.Ext(name) != ".jsonl" {
		return bytes.ReplaceAll(b, []byte(noWork), nil)
	}
	v, err := pyjson.DecodeOrdered(bytes.TrimSpace(b))
	if err != nil {
		t.Fatal(err)
	}
	line := v.(*pyjson.Object)
	const added = 3
	cut := func(l any) []any { row := l.([]any); return row[:len(row)-added] }
	if got := fmt.Sprint(line.Map["cols"].([]any)[len(Columns)-added:]); got != "[vl_calls vl_bytes cpu_seconds]" {
		t.Fatalf("the added columns are %s", got)
	}
	line.Map["cols"] = cut(line.Map["cols"])
	rows := line.Map["rows"].([]any)
	for i := range rows {
		rows[i] = cut(rows[i])
	}
	return append(pyjson.Line(line), '\n')
}

func sum(b []byte) string {
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:])
}

func mustRead(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func mustWrite(t *testing.T, path string, b []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

// unpack is the archive by name.
func unpack(t *testing.T) map[string][]byte {
	t.Helper()
	z, err := gzip.NewReader(bytes.NewReader(mustRead(t, archive)))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]byte{}
	for r := tar.NewReader(z); ; {
		h, err := r.Next()
		if errors.Is(err, io.EOF) {
			return out
		}
		if err != nil {
			t.Fatal(err)
		}
		if out[h.Name], err = io.ReadAll(r); err != nil {
			t.Fatal(err)
		}
	}
}

// step is one state of the history directory and the commands that run on it.
type step struct {
	name  string
	files map[string][]byte
	sets  string
}

// outputs is what the commands leave: the files they write, and what last-commit prints.
type outputs map[string][]byte

const (
	outTrend      = "trend.md"
	outJSON       = "alerts.json"
	outMarkdown   = "alerts.md"
	outBody       = "body.md"
	outLastCommit = "last-commit"
)

func runGo(t *testing.T, s step, spec *judge.Spec, bounds *judge.Bounds) outputs {
	t.Helper()
	dir, out := t.TempDir(), t.TempDir()
	for name, b := range s.files {
		mustWrite(t, filepath.Join(dir, name), b)
	}
	h, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	in := Inputs{Spec: spec, Bounds: bounds, Warn: io.Discard}
	if s.sets != "" {
		in.Sets = strings.Split(s.sets, ",")
	}
	a, err := h.Compare(in)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Write(dir, Outputs{JSON: filepath.Join(out, outJSON), Markdown: filepath.Join(out, outMarkdown), Body: filepath.Join(out, outBody)}); err != nil {
		t.Fatal(err)
	}
	if _, err := h.WriteAcceptance(spec); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(out, outTrend), []byte(h.Trend()))
	mustWrite(t, filepath.Join(out, outLastCommit), []byte(h.LastCommit(spec)+"\n"))
	return collect(t, dir, out)
}

func collect(t *testing.T, dir, out string) outputs {
	t.Helper()
	got := outputs{}
	for _, name := range []string{RatchetName, judge.ListName, acceptanceName} {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err == nil {
			got[name] = b
		} else if !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
	}
	for _, name := range []string{outTrend, outJSON, outMarkdown, outBody, outLastCommit} {
		got[name] = asScript(t, name, mustRead(t, filepath.Join(out, name)))
	}
	return got
}

// driver runs the script's commands on each directory it is given, reading the registry once.
const driver = `
import contextlib, io, json, os, sys
root = sys.argv[1]
sys.path.insert(0, os.path.join(root, "bench/ab"))
import history, over2x
bounds = over2x.read_bounds(spec=history.load_spec())
over2x.read_bounds = lambda root=None, spec=None: bounds
def run(*args):
    sys.argv = ["history.py", *args]
    text = io.StringIO()
    with contextlib.redirect_stdout(text):
        history.main()
    return text.getvalue()
for line in sys.stdin:
    s = json.loads(line)
    if s.get("blocks"):
        with open(s["blocks"], "w") as f:
            json.dump({k: {"MaxRatio": b["max_ratio"], "TargetRatio": b["target_ratio"], "Modes": b["modes"], "Locked": b["locked"],
                           "LockedSince": b["locked_since"] or "", "Exception": bool(b["effort_exception"])}
                       for k, b in bounds["blocks"].items()}, f)
    elif s.get("append"):
        run("append", "--dir", s["dir"], "--commit", s["commit"], *s["append"])
    else:
        at = lambda name: os.path.join(s["out"], name)
        run("alerts", "--dir", s["dir"], "--sets", s["sets"], "--json", at("alerts.json"), "--markdown", at("alerts.md"), "--body", at("body.md"))
        run("acceptance", "--dir", s["dir"])
        run("trend", "--dir", s["dir"], "--out", at("trend.md"))
        with open(at("last-commit"), "w") as f:
            f.write(run("last-commit", "--dir", s["dir"]))
    print("done", flush=True)
`

// script is a running driver.
type script struct {
	t   *testing.T
	in  io.Writer
	raw io.Reader
}

func startScript(t *testing.T) *script {
	t.Helper()
	root, err := filepath.Abs(repoRoot)
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", "-c", driver, root)
	cmd.Dir, cmd.Stderr = root, os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = in.Close()
		if err := cmd.Wait(); err != nil {
			t.Error(err)
		}
	})
	return &script{t: t, in: in, raw: out}
}

func (s *script) ask(request map[string]any) {
	s.t.Helper()
	b, err := json.Marshal(request)
	if err != nil {
		s.t.Fatal(err)
	}
	if _, err := s.in.Write(append(b, '\n')); err != nil {
		s.t.Fatal(err)
	}
	if _, err := io.ReadFull(s.raw, make([]byte, len("done\n"))); err != nil {
		s.t.Fatal("the script stopped: ", err)
	}
}

func (s *script) run(st step) outputs {
	s.t.Helper()
	dir, out := s.t.TempDir(), s.t.TempDir()
	for name, b := range st.files {
		mustWrite(s.t, filepath.Join(dir, name), b)
	}
	s.ask(map[string]any{"dir": dir, "out": out, "sets": st.sets})
	return collect(s.t, dir, out)
}

// firstDifference shows the first line two texts differ in.
func firstDifference(got, want []byte) string {
	g, w := strings.Split(string(got), "\n"), strings.Split(string(want), "\n")
	for i := range g {
		if i >= len(w) || g[i] != w[i] {
			return fmt.Sprintf("line %d:\n  go     %.600s\n  python %.600s", i+1, g[i], strings.Join(w[min(i, len(w)):min(i+1, len(w))], ""))
		}
	}
	return fmt.Sprintf("go has %d lines, python %d", len(g), len(w))
}

func recordingNow() bool { return os.Getenv(recordEnv) != "" }

func TestReplay(t *testing.T) {
	want := recording{Scripts: map[string]string{}, Steps: map[string]map[string]string{}}
	var py *script
	if recordingNow() {
		pack(t)
		py = startScript(t)
		for _, s := range scripts {
			want.Scripts[s] = sum(mustRead(t, filepath.Join(repoRoot, s)))
		}
	} else {
		if err := json.Unmarshal(mustRead(t, recorded), &want); err != nil {
			t.Fatal(err)
		}
		// While the scripts are in use, a change of one is a change of both.
		for name, hash := range want.Scripts {
			b, err := os.ReadFile(filepath.Join(repoRoot, name))
			if err == nil && sum(b) != hash {
				t.Errorf("%s changed since the recording: make the same change here, then run %s=1 go test -count=1 -run TestReplay ./test/perf/history", name, recordEnv)
			} else if err != nil && !errors.Is(err, os.ErrNotExist) {
				t.Fatal(err)
			}
		}
	}
	files := unpack(t)
	specPath := filepath.Join(t.TempDir(), "shapes.json")
	mustWrite(t, specPath, files["shapes.json"])
	spec, err := judge.ReadSpec(specPath)
	if err != nil {
		t.Fatal(err)
	}
	bounds, err := judge.ReadBounds(t.TempDir(), spec) // the covers; the blocks are the archived ones
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(files["perf.json"], &bounds.Blocks); err != nil {
		t.Fatal(err)
	}
	if py != nil {
		path := filepath.Join(t.TempDir(), "blocks.json")
		py.ask(map[string]any{"blocks": path})
		var theirs map[string]registry.Perf
		if err := json.Unmarshal(mustRead(t, path), &theirs); err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(theirs, bounds.Blocks) {
			t.Errorf("the registry's perf: blocks differ: %d here, %d in the script", len(bounds.Blocks), len(theirs))
		}
	}
	check := func(s step) outputs {
		t.Helper()
		got := runGo(t, s, spec, bounds)
		if py != nil {
			hashes := map[string]string{}
			for name, b := range py.run(s) {
				hashes[name] = sum(b)
				if !bytes.Equal(got[name], b) {
					t.Errorf("%s: %s differs, %s", s.name, name, firstDifference(got[name], b))
				}
			}
			want.Steps[s.name] = hashes
		}
		if len(got) != len(want.Steps[s.name]) {
			t.Errorf("%s: %d files, recorded %d", s.name, len(got), len(want.Steps[s.name]))
		}
		for name, b := range got {
			if sum(b) != want.Steps[s.name][name] {
				t.Errorf("%s: %s is not the script's", s.name, name)
			}
		}
		return got
	}

	stamps := stampsOf(t, files)
	state := map[string][]byte{judge.ListName: []byte(emptyList)}
	for _, at := range stamps {
		s := step{name: at, files: until(t, files, at)}
		for name, b := range state {
			s.files[name] = b
		}
		got := check(s)
		state = map[string][]byte{RatchetName: got[RatchetName], judge.ListName: got[judge.ListName]}
	}
	last := stamps[len(stamps)-1]
	for _, s := range variants(t, files, last) {
		check(s)
	}
	for name, summary := range summaries(t) {
		dir := t.TempDir()
		mustWrite(t, filepath.Join(dir, "in.json"), summary)
		path, added, err := Append(filepath.Join(dir, "go"), summary, "0123456789abcdef")
		if err != nil || !added {
			t.Fatalf("%s: %v (added %v)", name, err, added)
		}
		if _, again, err := Append(filepath.Join(dir, "go"), summary, "0123456789abcdef"); err != nil || again {
			t.Errorf("%s: added twice (%v)", name, err)
		}
		step, file := "append "+name, filepath.Base(path)
		got := asScript(t, file, mustRead(t, path))
		if py != nil {
			for range 2 {
				py.ask(map[string]any{"append": []string{filepath.Join(dir, "in.json")}, "dir": filepath.Join(dir, "py"), "commit": "0123456789abcdef"})
			}
			b := mustRead(t, filepath.Join(dir, "py", file))
			if !bytes.Equal(got, b) {
				t.Errorf("%s differs, %s", step, firstDifference(got, b))
			}
			if !strings.HasPrefix(name, "/") { // a file of LVP_PERF_SUMMARIES is compared, not recorded
				want.Steps[step] = map[string]string{file: sum(b)}
			}
		}
		if !strings.HasPrefix(name, "/") && sum(got) != want.Steps[step][file] {
			t.Errorf("%s: the line is not the script's", step)
		}
	}
	if py != nil && !t.Failed() {
		b, err := json.MarshalIndent(want, "", " ")
		if err != nil {
			t.Fatal(err)
		}
		mustWrite(t, recorded, append(b, '\n'))
	}
}

// stampsOf is every run of the archived history, oldest first.
func stampsOf(t *testing.T, files map[string][]byte) []string {
	t.Helper()
	seen := map[string]bool{}
	for name, b := range files {
		if filepath.Dir(name) != historyDir || filepath.Ext(name) != ".jsonl" {
			continue
		}
		for _, raw := range bytes.Split(bytes.TrimSpace(b), []byte("\n")) {
			l, err := parseLine(raw)
			if err != nil {
				t.Fatal(err)
			}
			seen[l.Stamp()] = true
		}
	}
	out := make([]string, 0, len(seen))
	for s := range seen {
		out = append(out, s)
	}
	sort.Strings(out)
	if len(out) < 20 {
		t.Fatalf("the archive holds %d runs", len(out))
	}
	return out
}

// until is the history files with the lines measured up to a stamp, as they were written.
func until(t *testing.T, files map[string][]byte, at string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	for name, b := range files {
		if filepath.Dir(name) != historyDir || filepath.Ext(name) != ".jsonl" {
			continue
		}
		var kept []byte
		for _, raw := range bytes.SplitAfter(b, []byte("\n")) {
			if len(bytes.TrimSpace(raw)) == 0 {
				continue
			}
			l, err := parseLine(bytes.TrimSpace(raw))
			if err != nil {
				t.Fatal(err)
			}
			if l.Stamp() <= at {
				kept = append(kept, raw...)
			}
		}
		out[filepath.Base(name)] = kept // an empty file is a set that had no line yet
	}
	return out
}

// variants are states the runs of the history did not go through.
func variants(t *testing.T, files map[string][]byte, last string) []step {
	t.Helper()
	with := func(name, sets string, more map[string][]byte) step {
		s := step{name: name, sets: sets, files: until(t, files, last)}
		for k, v := range more {
			s.files[k] = v
		}
		return s
	}
	today := map[string][]byte{RatchetName: files["state/"+RatchetName], judge.ListName: files["state/"+judge.ListName]}
	out := []step{
		with("today's ratchet and list", "", today),
		with("two sets", "control,level-filter", today),
		with("no ratchet and no list", "", nil),
		with("a ratchet with an unknown set and a broken entry", "", map[string][]byte{RatchetName: []byte(
			`[{"set": "gone", "shape": "x", "range": "1h"}, {"set": "control"}, 3, {"set": "control", "shape": "gone", "range": "1h", "note": "é", "n": 1.50}]`)}),
		{name: "no history", files: map[string][]byte{}},
	}
	return append(out, changed(t, files, last, today)...)
}

// summaries are run summaries as bench/ab/report.py writes them, and while recording the real ones that
// LVP_PERF_SUMMARIES (a glob) names.
func summaries(t *testing.T) map[string][]byte {
	t.Helper()
	const row = `{"shape":"A | \u00e9 \"q\"","range":"1h","p50":{"release":0.0010,"main":1e-05,"loki":0.25},"cold":{"release":0.5,"main":12.0,"loki":0.3},` +
		`"status":{"release":"200","main":"200","loki":"200"},"verdict":"slower"`
	const head = `{"date":"2026-11-14","set":"control","baseline":"release","candidate":"main","reference":"loki","runs":7`
	out := map[string][]byte{
		"plain": []byte(head + `,"rows":[` + row + `}]}`),
		"full": []byte(head + `,"profile":"loki-defaults","measured_at":"2026-11-14T04:00:00Z","run":"7","label":"é","valid":false,"loki_restarted":true,` +
			`"restart_before":"0","restart_after":"1","not_like_for_like":["main"],"rows":[` +
			row + `,"parity_vs_reference":"differs","cache":{"loki":{"cold":{"x":1}}}},` + row + `,"cold_cache_served":["loki"]},` +
			row + `,"stale":["loki"],"parity_vs_reference":"n/a"},` + row + `,"cache":{"loki":{"cold":{}},"main":{}}}]}`),
		"no sides": []byte(head + `,"measured_at":"","run":"","loki_restarted":false,"not_like_for_like":["release"],"rows":[` +
			`{"shape":"B","range":"24h","p50":{},"cold":{"main":null},"status":{"main":"504"},"verdict":"n/a","cache":{}}]}`),
		"no rows": []byte(head + `,"rows":[]}`),
	}
	if recordingNow() {
		real, err := filepath.Glob(os.Getenv("LVP_PERF_SUMMARIES"))
		if err != nil {
			t.Fatal(err)
		}
		for _, path := range real {
			out[path] = mustRead(t, path)
		}
	}
	return out
}

// changed gives the newest line of every set other values, one kind of change per step, so the comparisons meet what the
// recorded runs did not have.
func changed(t *testing.T, files map[string][]byte, last string, state map[string][]byte) []step {
	t.Helper()
	type edit struct {
		name string
		line func(doc map[string]any)
		row  func(row []any, col map[string]int, n int)
	}
	set := func(row []any, col map[string]int, name string, v any) {
		if i, ok := col[name]; ok {
			row[i] = v
		}
	}
	scale := func(row []any, col map[string]int, name string, by float64) {
		if i, ok := col[name]; ok {
			if v, ok := row[i].(float64); ok {
				row[i] = v * by
			}
		}
	}
	edits := []edit{
		{"an invalid run", func(d map[string]any) { d["valid"] = false }, nil},
		{"a restarted Loki", func(d map[string]any) { d["loki_restarted"] = true }, nil},
		{"a cut-down run", func(d map[string]any) { d["runs"] = 1.0 }, nil},
		{"no commit", func(d map[string]any) { delete(d, "commit"); delete(d, "run") }, nil},
		{"failures", nil, func(r []any, c map[string]int, n int) {
			switch n % 5 {
			case 0:
				set(r, c, "status", "500")
			case 1:
				set(r, c, "loki_status", "500")
			case 2:
				set(r, c, "status", "400")
				set(r, c, "loki_status", "400")
				set(r, c, "parity", "same (error)")
			case 3:
				set(r, c, "status", nil)
				set(r, c, "p50", nil)
			}
		}},
		{"other results", nil, func(r []any, c map[string]int, n int) { set(r, c, "parity", []string{"same", "differs", "n/a"}[n%3]) }},
		{"a slow proxy", nil, func(r []any, c map[string]int, n int) {
			scale(r, c, "p50", 1+float64(n%7))
			scale(r, c, "cold", 1+float64(n%5))
			set(r, c, "verdict", []string{"slower", "same"}[n%2])
		}},
		{"a fast proxy", nil, func(r []any, c map[string]int, n int) { scale(r, c, "p50", 0.1); scale(r, c, "cold", 0.1) }},
		{"a slow runner", nil, func(r []any, c map[string]int, n int) {
			for _, f := range []string{"p50", "cold", "loki_p50", "loki_cold"} {
				scale(r, c, f, 1.7)
			}
		}},
		{"a build without the setting", nil, func(r []any, c map[string]int, n int) { set(r, c, "like_for_like", n%2 == 0) }},
		{"no build with the setting", nil, func(r []any, c map[string]int, _ int) { set(r, c, "like_for_like", false) }},
		{"zero and missing times", nil, func(r []any, c map[string]int, n int) {
			switch n % 4 {
			case 0:
				set(r, c, "loki_p50", 0.0)
				set(r, c, "loki_cold", 0.0)
			case 1:
				set(r, c, "cold", nil)
			case 2:
				set(r, c, "loki_cold", nil)
				set(r, c, "loki_p50", nil)
			}
		}},
	}
	var out []step
	for _, e := range edits {
		s := step{name: e.name, files: until(t, files, last)}
		for name, b := range s.files {
			lines := strings.Split(strings.TrimSpace(string(b)), "\n")
			if lines[0] == "" {
				continue
			}
			var doc map[string]any
			if err := json.Unmarshal([]byte(lines[len(lines)-1]), &doc); err != nil {
				t.Fatal(err)
			}
			if e.line != nil {
				e.line(doc)
			}
			if e.row != nil {
				col := map[string]int{}
				for i, c := range doc["cols"].([]any) {
					col[c.(string)] = i
				}
				for n, r := range doc["rows"].([]any) {
					e.row(r.([]any), col, n)
				}
			}
			b, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			lines[len(lines)-1] = string(b)
			s.files[name] = []byte(strings.Join(lines, "\n") + "\n")
		}
		for name, b := range state {
			s.files[name] = b
		}
		out = append(out, s)
	}
	return out
}

// pack writes the archive from the repository's files.
func pack(t *testing.T) {
	t.Helper()
	files := map[string][]byte{"shapes.json": mustRead(t, filepath.Join(repoRoot, "bench/ab/shapes.json"))}
	for _, name := range []string{RatchetName, judge.ListName} {
		files["state/"+name] = mustRead(t, filepath.Join(repoRoot, "bench/ab/history", name))
	}
	lines, err := filepath.Glob(filepath.Join(repoRoot, "bench/ab/history/*.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range lines {
		files[historyDir+"/"+filepath.Base(path)] = mustRead(t, path)
	}
	blocks, err := registry.LoadPerf(filepath.Join(repoRoot, "conformance/registry"))
	if err != nil {
		t.Fatal(err)
	}
	if files["perf.json"], err = json.Marshal(blocks); err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(files))
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	var b bytes.Buffer
	z, _ := gzip.NewWriterLevel(&b, gzip.BestCompression)
	w := tar.NewWriter(z)
	for _, name := range names {
		if err := w.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(files[name]))}); err != nil {
			t.Fatal(err)
		}
		if _, err := w.Write(files[name]); err != nil {
			t.Fatal(err)
		}
	}
	if err := errors.Join(w.Close(), z.Close()); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, archive, b.Bytes())
}
