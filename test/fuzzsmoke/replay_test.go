package main

import (
	"bytes"
	"compress/gzip"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"
)

// The answers of scripts/ci/fuzz_smoke.py (the Python this command replaced), recorded as scenarios: the inputs
// (a frozen repository tree, the go and git output, the registry, the inputs list, the ledger, the workflow, the
// read log and the coverage profile) and what the script gave. The command must give the same, byte for byte,
// including the keys, the printed lines and the ledger it writes. Recording is the only time Python ran; the
// recorder is not part of the repository.

type scenario struct {
	Kind    string             `json:"kind"`
	Name    string             `json:"name"`
	Files   map[string]fileRec `json:"files"`
	Inputs  *fileRec           `json:"inputs"`
	Targets [][]string         `json:"targets"`
	Go      struct {
		Env   string             `json:"env"`
		List  map[string]*string `json:"list"`
		Error []string           `json:"error"`
	} `json:"go"`
	Tracked    *string                `json:"tracked"`
	Self       string                 `json:"self"`
	Expect     json.RawMessage        `json:"expect"`
	Text       string                 `json:"text"`
	B          string                 `json:"b"`
	Tree       [][]string             `json:"tree"`
	Shards     int                    `json:"shards"`
	Shard      int                    `json:"shard"`
	Cwd        string                 `json:"cwd"`
	Access     [][]string             `json:"access"`
	Allowed    []string               `json:"allowed"`
	Declared   []string               `json:"declared"`
	Module     string                 `json:"module"`
	Sites      [][]any                `json:"sites"`
	Ledger     *string                `json:"ledger"`
	Allow      bool                   `json:"allow"`
	Keys       map[string]*string     `json:"keys"`
	Fails      []string               `json:"fails"`
	Out        bool                   `json:"out"`
	Packages   []string               `json:"packages"`
	Op         string                 `json:"op"`
	Package    string                 `json:"package"`
	Write      bool                   `json:"write"`
	InputsText string                 `json:"inputs_text"`
	Extra      map[string]interface{} `json:"-"`
}

type fileRec struct {
	T *string `json:"t"`
	B *string `json:"b"`
	L *string `json:"l"`
	D *int    `json:"d"`
}

func loadScenarios(t *testing.T) []scenario {
	t.Helper()
	f, err := os.Open("testdata/replay.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	var out []scenario
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

func (r fileRec) bytes() []byte {
	if r.B != nil {
		b, _ := base64.StdEncoding.DecodeString(*r.B)
		return b
	}
	if r.T != nil {
		return []byte(*r.T)
	}
	return nil
}

func materialize(t *testing.T, root string, files map[string]fileRec) {
	t.Helper()
	for name, rec := range files {
		p := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		switch {
		case rec.L != nil:
			if err := os.Symlink(*rec.L, p); err != nil {
				t.Fatal(err)
			}
		case rec.D != nil:
			if err := os.MkdirAll(p, 0o755); err != nil {
				t.Fatal(err)
			}
		default:
			if err := os.WriteFile(p, rec.bytes(), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func targetsOf(rows [][]string) []Target {
	var out []Target
	for _, c := range rows {
		out = append(out, Target{c[0], c[1], c[2], c[3], c[4], c[5%len(c)]})
	}
	return out
}

type answer struct {
	OK    json.RawMessage `json:"ok"`
	Error string          `json:"error"`
	Msg   string          `json:"msg"`
}

func parseAnswer(t *testing.T, raw json.RawMessage) answer {
	t.Helper()
	var a answer
	if err := json.Unmarshal(raw, &a); err != nil {
		t.Fatal(err)
	}
	return a
}

// sameJSON compares a Go value with a recorded JSON value.
func sameJSON(t *testing.T, name string, got any, want json.RawMessage) {
	t.Helper()
	g, _ := json.Marshal(got)
	var a, b any
	_ = json.Unmarshal(g, &a)
	_ = json.Unmarshal(want, &b)
	if !reflect.DeepEqual(a, b) {
		t.Errorf("%s:\n got  %s\n want %s", name, g, want)
	}
}

var pathTail = regexp.MustCompile(`^.*?(t\.tsv|i\.tsv):`)

func sameError(t *testing.T, name string, err error, a answer) {
	t.Helper()
	if a.Error == "" {
		t.Errorf("%s: want a result, got error %v", name, err)
		return
	}
	if a.Error == "ValueError" && strings.Contains(a.Msg, ".tsv:") {
		want := pathTail.ReplaceAllString(a.Msg, "{P}:")
		got := pathTail.ReplaceAllString(err.Error(), "{P}:")
		if got != want {
			t.Errorf("%s: error text\n got  %q\n want %q", name, got, want)
		}
	}
}

// conformance: quality/fuzz-smoke-go
func TestReplayAgainstTheRecordedPython(t *testing.T) {
	scenarios := loadScenarios(t)
	counts := map[string]int{}
	keys := 0
	for i, s := range scenarios {
		name := fmt.Sprintf("%s#%d %s", s.Kind, i, s.Name)
		counts[s.Kind]++
		switch s.Kind {
		case "key":
			keys += replayKey(t, name, s)
		case "registry", "registry-bytes":
			replayRegistry(t, name, s)
		case "check":
			replayCheck(t, name, s)
		case "shardcount", "shardcount-bytes":
			replayShardCount(t, name, s)
		case "inputs", "inputs-missing":
			replayInputs(t, name, s)
		case "run", "run-preexisting", "run-split":
			replayRun(t, name, s)
		case "readlog", "readlog-bytes":
			replayReadLog(t, name, s)
		case "checkreads":
			replayCheckReads(t, name, s)
		case "coverage":
			replayCoverage(t, name, s)
		case "discover":
			replayDiscover(t, name, s)
		case "targets":
			replayTargets(t, name, s)
		case "verify":
			// Each builds a test binary with the go tool: a few at a time.
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				replayVerify(t, name, s)
			})
		default:
			t.Fatalf("unknown scenario kind %q", s.Kind)
		}
	}
	if len(scenarios) < 1500 || counts["key"] < 150 || keys < 600 {
		t.Fatalf("the recording shrank: %d scenarios, %d key scenarios, %d keys", len(scenarios), counts["key"], keys)
	}
	t.Logf("replayed %d scenarios (%d keys): %v", len(scenarios), keys, counts)
}

func replayKey(t *testing.T, name string, s scenario) int {
	tmp, _ := filepath.EvalSymlinks(t.TempDir())
	root := filepath.Join(tmp, "repo")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	materialize(t, root, s.Files)
	inputs := filepath.Join(root, "absent.tsv")
	if s.Inputs != nil {
		inputs = filepath.Join(root, "inputs.tsv")
		if err := os.WriteFile(inputs, s.Inputs.bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	modroot := filepath.Join(tmp, "mod")
	failed := func(w string) bool {
		for _, e := range s.Go.Error {
			if e == w {
				return true
			}
		}
		return false
	}
	env := Env{
		Root: root, KeyVersion: "fuzz-smoke-key-v2", Self: []byte(s.Self),
		Go: func(_ string, args ...string) (string, error) {
			switch {
			case args[0] == "env" && args[1] == "GOMODCACHE":
				if failed("env") {
					return "", errors.New("go env failed")
				}
				return modroot + "\n", nil
			case args[0] == "env":
				if failed("goenv") {
					return "", errors.New("go env failed")
				}
				return s.Go.Env, nil
			case args[0] == "list":
				out := s.Go.List[strings.TrimPrefix(args[len(args)-1], "./")]
				if out == nil {
					return "", errors.New("go list failed")
				}
				return strings.NewReplacer("{ROOT}", root, "{MODCACHE}", modroot).Replace(*out), nil
			}
			return "", fmt.Errorf("unexpected go %v", args)
		},
		Tracked: func(string) ([]byte, error) {
			if s.Tracked == nil {
				return nil, errors.New("git failed")
			}
			return base64.StdEncoding.DecodeString(*s.Tracked)
		},
	}
	var want []*string
	_ = json.Unmarshal(s.Expect, &want)
	k := NewKeyer(env, inputs)
	for i, row := range s.Targets {
		tg := Target{row[0], row[1], row[2], row[3], row[4], "d"}
		got, ok := k.Key(tg)
		switch {
		case want[i] == nil && ok:
			t.Errorf("%s target %d: want no key, got %s", name, i, got)
		case want[i] != nil && (!ok || got != *want[i]):
			t.Errorf("%s target %d (%s): got %q ok=%v, want %s", name, i, tg.Name, got, ok, *want[i])
		}
	}
	return len(s.Targets)
}

func replayRegistry(t *testing.T, name string, s scenario) {
	a := parseAnswer(t, s.Expect)
	var got []Target
	var err error
	if s.Kind == "registry-bytes" {
		raw, _ := base64.StdEncoding.DecodeString(s.B)
		p := filepath.Join(t.TempDir(), "t.tsv")
		_ = os.WriteFile(p, raw, 0o644)
		got, err = loadRegistry(p)
	} else {
		p := filepath.Join(t.TempDir(), "t.tsv")
		_ = os.WriteFile(p, []byte(s.Text), 0o644)
		got, err = loadRegistry(p)
	}
	if err != nil {
		sameError(t, name, err, a)
		return
	}
	rows := [][]string{}
	for _, g := range got {
		rows = append(rows, []string{g.Status, g.Package, g.Name, g.Fuzztime, g.Timeout, g.Description})
	}
	if a.Error != "" {
		t.Errorf("%s: want error %s %s, got rows", name, a.Error, a.Msg)
		return
	}
	sameJSON(t, name, rows, a.OK)
}

func replayCheck(t *testing.T, name string, s scenario) {
	var want struct {
		Problems []string              `json:"problems"`
		Shard    map[string][][]string `json:"shard"`
	}
	_ = json.Unmarshal(s.Expect, &want)
	targets := targetsOf(s.Targets)
	tree := map[[2]string]bool{}
	for _, x := range s.Tree {
		tree[[2]string{x[0], x[1]}] = true
	}
	got := check(targets, tree, s.Shards)
	if strings.Join(got, "\n") != strings.Join(want.Problems, "\n") {
		t.Errorf("%s: problems\n got  %q\n want %q", name, got, want.Problems)
	}
	for sh, rows := range want.Shard {
		var n int
		fmt.Sscan(sh, &n)
		var g [][]string
		for _, tg := range shardTargets(targets, n, s.Shards) {
			g = append(g, []string{tg.Package, tg.Name})
		}
		if g == nil {
			g = [][]string{}
		}
		if !reflect.DeepEqual(g, rows) && !(len(g) == 0 && len(rows) == 0) {
			t.Errorf("%s: shard %s got %v want %v", name, sh, g, rows)
		}
	}
}

var wfPath = regexp.MustCompile(`in \S*w\.yaml`)

func replayShardCount(t *testing.T, name string, s scenario) {
	a := parseAnswer(t, s.Expect)
	text := s.Text
	if s.Kind == "shardcount-bytes" {
		raw, _ := base64.StdEncoding.DecodeString(s.B)
		p := filepath.Join(t.TempDir(), "w.yaml")
		_ = os.WriteFile(p, raw, 0o644)
		_, err := readStrict(p)
		if err == nil || a.Error == "" {
			t.Errorf("%s: invalid UTF-8 must be an error (%v)", name, err)
		}
		return
	}
	n, err := shardCount(text, "/x/w.yaml")
	if err != nil {
		if a.Error == "" {
			t.Errorf("%s: want %s, got error %v", name, a.OK, err)
		} else if a.Error == "ValueError" {
			if g, w := wfPath.ReplaceAllString(err.Error(), "in {W}"), wfPath.ReplaceAllString(a.Msg, "in {W}"); g != w {
				t.Errorf("%s: error\n got  %q\n want %q", name, g, w)
			}
		}
		return
	}
	if a.Error != "" {
		t.Errorf("%s: want error %s %s, got %d", name, a.Error, a.Msg, n)
		return
	}
	sameJSON(t, name, n, a.OK)
}

func replayInputs(t *testing.T, name string, s scenario) {
	a := parseAnswer(t, s.Expect)
	p := filepath.Join(t.TempDir(), "i.tsv")
	if s.Kind == "inputs" {
		raw, _ := base64.StdEncoding.DecodeString(s.B)
		_ = os.WriteFile(p, raw, 0o644)
	}
	pk, st, err := loadInputs(p)
	if err != nil {
		sameError(t, name, err, a)
		return
	}
	if a.Error != "" {
		t.Errorf("%s: want error %s %s, got a list", name, a.Error, a.Msg)
		return
	}
	sameJSON(t, name, []any{pk, st}, a.OK)
}

var seconds = regexp.MustCompile(`(shard \d+/\d+: .*, )\d+s\n`)

func replayRun(t *testing.T, name string, s scenario) {
	var want struct {
		Code   int        `json:"code"`
		Stdout string     `json:"stdout"`
		Calls  [][]string `json:"calls"`
		Ledger *string    `json:"ledger"`
	}
	_ = json.Unmarshal(s.Expect, &want)
	dir := t.TempDir()
	targets := targetsOf(s.Targets)
	var ledgerIn, ledgerOut string
	if s.Ledger != nil {
		ledgerIn = filepath.Join(dir, "in.txt")
		raw, _ := base64.StdEncoding.DecodeString(*s.Ledger)
		_ = os.WriteFile(ledgerIn, raw, 0o644)
	}
	switch {
	case s.Kind == "run-preexisting":
		ledgerOut = filepath.Join(dir, "o.txt")
		_ = os.WriteFile(ledgerOut, []byte("old\n"), 0o644)
	case s.Out:
		ledgerOut = filepath.Join(dir, "sub", "out.txt")
	}
	fails := map[string]bool{}
	for _, f := range s.Fails {
		fails[f] = true
	}
	var calls [][]string
	run := func(cmd []string, dir string) int {
		calls = append(calls, cmd)
		if s.Kind == "run-preexisting" {
			return 1
		}
		for _, c := range cmd {
			if strings.HasPrefix(c, "-fuzz=^") && fails[strings.TrimSuffix(strings.TrimPrefix(c, "-fuzz=^"), "$")] {
				return 1
			}
		}
		return 0
	}
	keyFor := func(tg Target) (string, bool) {
		if s.Kind == "run-preexisting" {
			return "k", true
		}
		if s.Kind == "run-split" {
			return "", false
		}
		if v := s.Keys[tg.Package+"\x00"+tg.Name]; v != nil {
			return *v, true
		}
		return "", false
	}
	shard, shards := 1, 1
	if s.Kind == "run-split" {
		shard, shards = s.Shard, s.Shards
	}
	var out bytes.Buffer
	code := RunShard(&out, targets, shard, shards, s.Allow, ledgerIn, ledgerOut, "/work", run, keyFor, func() time.Time { return time.Unix(0, 0) })
	if code != want.Code {
		t.Errorf("%s: exit %d want %d", name, code, want.Code)
	}
	if want.Stdout != "" || s.Kind != "run-preexisting" {
		if got := seconds.ReplaceAllString(out.String(), "${1}Ns\n"); got != want.Stdout {
			t.Errorf("%s: output\n got  %q\n want %q", name, got, want.Stdout)
		}
	}
	if s.Kind != "run-preexisting" {
		if len(calls) != len(want.Calls) || (len(calls) > 0 && !reflect.DeepEqual(calls, want.Calls)) {
			t.Errorf("%s: commands\n got  %v\n want %v", name, calls, want.Calls)
		}
	}
	if ledgerOut != "" {
		raw, err := os.ReadFile(ledgerOut)
		switch {
		case err != nil && want.Ledger != nil:
			t.Errorf("%s: ledger not written: %v", name, err)
		case err == nil && want.Ledger == nil:
			t.Errorf("%s: ledger written: %q", name, raw)
		case err == nil && base64.StdEncoding.EncodeToString(raw) != *want.Ledger:
			wantRaw, _ := base64.StdEncoding.DecodeString(*want.Ledger)
			t.Errorf("%s: ledger\n got  %q\n want %q", name, raw, wantRaw)
		}
	}
}

func replayReadLog(t *testing.T, name string, s scenario) {
	a := parseAnswer(t, s.Expect)
	p := filepath.Join(t.TempDir(), "log")
	if s.Kind == "readlog-bytes" {
		raw, _ := base64.StdEncoding.DecodeString(s.B)
		_ = os.WriteFile(p, raw, 0o644)
	} else {
		_ = os.WriteFile(p, []byte(s.Text), 0o644)
	}
	got, err := readLog(p, s.Cwd)
	if err != nil || a.Error != "" {
		t.Errorf("%s: err=%v want %s", name, err, a.Error)
		return
	}
	rows := [][]string{}
	for _, x := range got {
		rows = append(rows, []string{x.op, x.path})
	}
	sameJSON(t, name, rows, a.OK)
}

func replayCheckReads(t *testing.T, name string, s scenario) {
	a := parseAnswer(t, s.Expect)
	var acc []access
	for _, x := range s.Access {
		acc = append(acc, access{x[0], x[1]})
	}
	problems, unused := checkReads(acc, "/r", s.Allowed, s.Declared)
	if problems == nil {
		problems = []string{}
	}
	if unused == nil {
		unused = []string{}
	}
	if a.Error != "" {
		t.Errorf("%s: the script failed with %s %s", name, a.Error, a.Msg)
		return
	}
	sameJSON(t, name, []any{problems, unused}, a.OK)
}

func replayCoverage(t *testing.T, name string, s scenario) {
	a := parseAnswer(t, s.Expect)
	p := filepath.Join(t.TempDir(), "cover.out")
	_ = os.WriteFile(p, []byte(s.Text), 0o644)
	var sites []site
	for _, x := range s.Sites {
		sites = append(sites, site{x[0].(string), int(x[1].(float64))})
	}
	got, err := checkCoverage(p, s.Module, sites)
	if err != nil || a.Error != "" {
		if (err != nil) != (a.Error != "") {
			t.Errorf("%s: err=%v want %s", name, err, a.Error)
		}
		return
	}
	if got == nil {
		got = []string{}
	}
	sameJSON(t, name, got, a.OK)
}

func replayDiscover(t *testing.T, name string, s scenario) {
	a := parseAnswer(t, s.Expect)
	tmp, _ := filepath.EvalSymlinks(t.TempDir())
	root := filepath.Join(tmp, "r")
	_ = os.MkdirAll(root, 0o755)
	materialize(t, root, s.Files)
	found, err := discover(root)
	if err != nil || a.Error != "" {
		if (err != nil) != (a.Error != "") {
			t.Errorf("%s: err=%v want %s", name, err, a.Error)
		}
		return
	}
	rows := [][]string{}
	for id := range found {
		rows = append(rows, []string{id[0], id[1]})
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i][0] != rows[j][0] {
			return rows[i][0] < rows[j][0]
		}
		return rows[i][1] < rows[j][1]
	})
	sameJSON(t, name, rows, a.OK)
}

// TestLiveKeysEqualThePythonKeys compares the keys of every smoke target of this repository with the ones the
// Python script computed for the same tree. It needs LVP_FUZZSMOKE_LIVE=<file of `package<TAB>name<TAB>key` lines>
// and LVP_FUZZSMOKE_PY=<the Python script>; it is a one-off proof, skipped otherwise.
func TestLiveKeysEqualThePythonKeys(t *testing.T) {
	list, py := os.Getenv("LVP_FUZZSMOKE_LIVE"), os.Getenv("LVP_FUZZSMOKE_PY")
	if list == "" || py == "" {
		t.Skip("set LVP_FUZZSMOKE_LIVE and LVP_FUZZSMOKE_PY")
	}
	self, err := os.ReadFile(py)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(list)
	if err != nil {
		t.Fatal(err)
	}
	root, _ := filepath.Abs("../..")
	env := DefaultEnv(root, self)
	env.KeyVersion = "fuzz-smoke-key-v2"
	targets, err := loadRegistry(filepath.Join(root, registryDir, registryName))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{}
	for _, line := range strings.Split(strings.TrimSpace(string(raw)), "\n") {
		c := strings.Split(line, "\t")
		want[c[0]+" "+c[1]] = c[2]
	}
	k := NewKeyer(env, filepath.Join(root, registryDir, inputsName))
	start := time.Now()
	n := 0
	for _, tg := range smokeTargets(targets) {
		got, ok := k.Key(tg)
		w := want[tg.Package+" "+tg.Name]
		if (w == "None") == ok || (ok && got != w) {
			t.Errorf("%s %s: got %q ok=%v, python %q", tg.Package, tg.Name, got, ok, w)
		}
		n++
	}
	t.Logf("%d keys in %v", n, time.Since(start))
}

func replayTargets(t *testing.T, name string, s scenario) {
	a := parseAnswer(t, s.Expect)
	p := filepath.Join(t.TempDir(), "r.tsv")
	_ = os.WriteFile(p, []byte(s.Text), 0o644)
	targets, err := loadRegistry(p)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	var want string
	_ = json.Unmarshal(a.OK, &want)
	if got := targetLines(targets, s.Packages); got != want {
		t.Errorf("%s: got %q want %q", name, got, want)
	}
}

var (
	pythonHint = "`python3 scripts/ci/fuzz_smoke.py verify --write-sites`"
	goTimes    = regexp.MustCompile(`\(\d+\.\d+s\)`)
)

// replayVerify runs the inputs-list check on a recorded throwaway module with the real go tool and holds its
// problems, and the inputs file it rewrites, to the script's.
func replayVerify(t *testing.T, name string, s scenario) {
	var want struct {
		Problems    []string `json:"problems"`
		InputsAfter string   `json:"inputs_after"`
	}
	_ = json.Unmarshal(s.Expect, &want)
	root, _ := filepath.EvalSymlinks(t.TempDir())
	root = filepath.Join(root, "repo")
	_ = os.MkdirAll(root, 0o755)
	materialize(t, root, s.Files)
	inputs := filepath.Join(root, "inputs.tsv")
	if err := os.WriteFile(inputs, []byte(s.InputsText), 0o644); err != nil {
		t.Fatal(err)
	}
	targets := targetsOf(s.Targets)
	k := NewKeyer(DefaultEnv(root, nil), inputs)
	var got []string
	var err error
	if s.Op == "package" {
		got, err = k.verifyPackage(s.Package, targets, !s.Write)
	} else {
		got, err = k.verify(targets, s.Write)
	}
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	norm := func(in []string) string {
		out := make([]string, len(in))
		for i, p := range in {
			out[i] = goTimes.ReplaceAllString(strings.ReplaceAll(p, pythonHint, "`"+writeSitesCommand+"`"), "(Ns)")
		}
		return strings.Join(out, "\n")
	}
	if norm(got) != norm(want.Problems) {
		t.Errorf("%s: problems\n got  %q\n want %q", name, norm(got), norm(want.Problems))
	}
	after, _ := os.ReadFile(inputs)
	if base64.StdEncoding.EncodeToString(after) != want.InputsAfter {
		wantRaw, _ := base64.StdEncoding.DecodeString(want.InputsAfter)
		t.Errorf("%s: inputs file\n got  %q\n want %q", name, after, wantRaw)
	}
}
