package main

import (
	"bufio"
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

const testdata = "../../report/testdata"

var fixedNow = func() time.Time { return time.Date(2026, 12, 29, 12, 0, 0, 0, time.Local) }

// summarizeCase is a line of testdata/cases.txt: a name and the summarize arguments, raw files relative to testdata.
type summarizeCase struct {
	name string
	args []string
}

func cases(t *testing.T) []summarizeCase {
	t.Helper()
	f, err := os.Open(filepath.Join(testdata, "cases.txt"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	var out []summarizeCase
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "#") || strings.TrimSpace(line) == "" {
			continue
		}
		name, rest, _ := strings.Cut(line, "|")
		c := summarizeCase{name: strings.TrimSpace(name)}
		for _, a := range strings.Fields(rest) {
			if strings.HasPrefix(a, "raw-") {
				a = filepath.Join(testdata, a)
			}
			c.args = append(c.args, a)
		}
		out = append(out, c)
	}
	if len(out) < 8 {
		t.Fatalf("%d cases", len(out))
	}
	return out
}

func read(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// sameBytes fails with the first difference of two outputs.
func sameBytes(t *testing.T, what string, got, want []byte) {
	t.Helper()
	if bytes.Equal(got, want) {
		return
	}
	i := 0
	for i < len(got) && i < len(want) && got[i] == want[i] {
		i++
	}
	lo := max(0, i-120)
	t.Errorf("%s differs at byte %d (%d against %d bytes):\n got: %q\nwant: %q", what, i, len(got), len(want),
		got[lo:min(len(got), i+80)], want[lo:min(len(want), i+80)])
}

func summarizeGo(t *testing.T, args []string, date string) (md, saved []byte, stderr string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "summary.json")
	var out, errs bytes.Buffer
	full := append([]string{"summarize"}, args...)
	full = append(full, "--save", path)
	if date != "" {
		full = append(full, "--date", date)
	}
	if code := run(full, &out, &errs, fixedNow); code != 0 {
		t.Fatalf("perfreport %v: %d %s", full, code, errs.String())
	}
	return out.Bytes(), read(t, path), strings.ReplaceAll(errs.String(), path, "PATH")
}

// The recorded answers of bench/ab/report.py (testdata/want, recorded at a fixed date): every summary and table, and
// every compare, byte for byte.
func TestSummarizeReplaysThePythonByteForByte(t *testing.T) {
	for _, c := range cases(t) {
		md, saved, stderr := summarizeGo(t, c.args, "")
		sameBytes(t, c.name+".md", md, read(t, filepath.Join(testdata, "want", c.name+".md")))
		sameBytes(t, c.name+".json", saved, read(t, filepath.Join(testdata, "want", c.name+".json")))
		if stderr != "\nsaved PATH\n" {
			t.Errorf("%s: stderr %q", c.name, stderr)
		}
	}
	for name, args := range compareCases() {
		var out, errs bytes.Buffer
		if code := run(append([]string{"compare"}, args...), &out, &errs, fixedNow); code != 0 {
			t.Fatalf("compare %s: %d %s", name, code, errs.String())
		}
		sameBytes(t, name, out.Bytes(), read(t, filepath.Join(testdata, "want", name+".md")))
	}
}

func compareCases() map[string][]string {
	w := func(n string) string { return filepath.Join(testdata, "want", n+".json") }
	return map[string][]string{
		"compare-changed":        {w("matrix"), w("matrix-cold"), "--target", "pr"},
		"compare-same":           {w("matrix"), w("matrix"), "--target", "pr"},
		"compare-base":           {w("matrix"), w("matrix-swapped"), "--target", "base", "--noise", "0.1", "--min-delta", "0.0"},
		"compare-default-target": {w("matrix"), w("matrix-refresh")},
	}
}

// Until the timing loop is ported, bench/ab/report.py stays (its tests and pr_smoke.py's in-process helpers read it):
// the same inputs through the Python and the Go give the same bytes, so the two cannot drift apart.
func TestPythonSummarizeGivesTheSameBytes(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal("python3 is needed to hold bench/ab/report.py to the Go port:", err)
	}
	script := filepath.Join("..", "..", "..", "..", "bench", "ab", "report.py")
	for _, c := range cases(t) {
		dir := t.TempDir()
		path := filepath.Join(dir, "py.json")
		cmd := exec.Command(python, append(append([]string{"-I", script, "summarize"}, c.args...), "--save", path)...)
		var out, errs bytes.Buffer
		cmd.Stdout, cmd.Stderr = &out, &errs
		if err := cmd.Run(); err != nil {
			t.Fatalf("%s: report.py: %v %s", c.name, err, errs.String())
		}
		saved := read(t, path)
		v, err := pyjson.DecodeOrdered(saved)
		if err != nil {
			t.Fatal(err)
		}
		date, _ := v.(*pyjson.Object).Map["date"].(string)
		md, goSaved, _ := summarizeGo(t, c.args, date)
		sameBytes(t, c.name+".md (Python live)", md, out.Bytes())
		sameBytes(t, c.name+".json (Python live)", goSaved, saved)
	}
	for name, args := range compareCases() {
		cmd := exec.Command(python, append([]string{"-I", script, "compare"}, args...)...)
		want, err := cmd.Output()
		if err != nil {
			t.Fatalf("%s: report.py compare: %v", name, err)
		}
		var out, errs bytes.Buffer
		run(append([]string{"compare"}, args...), &out, &errs, fixedNow)
		sameBytes(t, name+" (Python live)", out.Bytes(), want)
	}
}

func TestSaveToADirectoryAndErrors(t *testing.T) {
	dir := t.TempDir()
	var out, errs bytes.Buffer
	args := []string{"summarize", "--baseline", "base", filepath.Join(testdata, "raw-unlike.json"), "--candidate=pr", "--label", "x", "--save", dir}
	if code := run(args, &out, &errs, fixedNow); code != 0 {
		t.Fatalf("%d %s", code, errs.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "2026-12-29-x.json")); err != nil {
		t.Errorf("a directory gets <date>-<label>.json: %v", err)
	}
	out.Reset()
	if code := run([]string{"summarize", "--baseline", "base", "--candidate", "pr", "--label", "x", filepath.Join(testdata, "raw-unlike.json")}, &out, &errs, fixedNow); code != 0 || !strings.HasPrefix(out.String(), "**from-row** — x (2026-12-29,") {
		t.Errorf("without --save: %d %q", code, out.String())
	}
	for _, bad := range [][]string{
		nil,
		{"nope"},
		{"summarize", "--baseline", "b"},
		{"summarize", "x.json", "--baseline", "b", "--candidate", "c"},
		{"summarize", "--bogus"},
		{"summarize", filepath.Join(dir, "missing.json"), "--baseline", "b", "--candidate", "c", "--label", "l"},
		{"summarize", filepath.Join(testdata, "raw-unlike.json"), "--baseline", "b", "--candidate", "c", "--label", "l", "--refresh", filepath.Join(dir, "missing.json")},
		{"summarize", filepath.Join(testdata, "raw-unlike.json"), "--baseline", "b", "--candidate", "c", "--label", "l", "--save", filepath.Join(dir, "no", "such", "dir", "f.json")},
		{"compare", "one.json"},
		{"compare", filepath.Join(dir, "missing.json"), filepath.Join(dir, "missing.json")},
		{"compare", filepath.Join(testdata, "cases.txt"), filepath.Join(testdata, "cases.txt")},
		{"compare", "--bogus"},
	} {
		errs.Reset()
		if code := run(bad, &out, &errs, fixedNow); code != 2 || errs.Len() == 0 {
			t.Errorf("%v: %d %q", bad, code, errs.String())
		}
	}
	notSummary := filepath.Join(dir, "list.json")
	if err := os.WriteFile(notSummary, []byte("[1]"), 0o600); err != nil {
		t.Fatal(err)
	}
	if code := run([]string{"compare", notSummary, notSummary}, &out, &errs, fixedNow); code != 2 || !strings.Contains(errs.String(), "not a summary") {
		t.Errorf("a list is no summary: %d %q", code, errs.String())
	}
}
