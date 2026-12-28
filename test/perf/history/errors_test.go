package history

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
)

const goodCols = `"cols":["shape","range","status","p50","cold","loki_p50","loki_cold","loki_status","parity","verdict"]`

// A line that is no measurement is an error that names the file and the line; none is left out in silence.
func TestReadRefusesABrokenLine(t *testing.T) {
	const good = `{"date":"2026-11-14","set":"control","runs":7,` + goodCols + `,"rows":[["A","1h","200",0.1,0.2,0.3,0.4,"200","same","same"]]}`
	for name, c := range map[string]struct{ line, want string }{
		"no JSON":           {`{`, "unexpected EOF"},
		"two objects":       {good + good, "more than one object"},
		"no set":            {strings.Replace(good, `"set":"control",`, "", 1), "needs a set and a date"},
		"no date":           {strings.Replace(good, "2026-11-14", "14.11.2026", 1), "needs a set and a date"},
		"no column":         {strings.Replace(good, `"p50",`, "", 1), `no column "p50"`},
		"a time as text":    {strings.Replace(good, "0.1", `"fast"`, 1), "row 1: p50 is no number"},
		"a time too big":    {strings.Replace(good, "0.1", "1e999", 1), "row 1: p50 is no number"},
		"a status as digit": {strings.Replace(good, `"200"`, "200", 1), "row 1: status is no text"},
		"no shape":          {strings.Replace(good, `"A"`, `""`, 1), "row 1: no shape or range"},
	} {
		dir := t.TempDir()
		path := filepath.Join(dir, "control.jsonl")
		mustWrite(t, path, []byte(good+"\n\n"+c.line+"\n"))
		if _, err := Load(dir); err == nil || !strings.Contains(err.Error(), path+":3: ") || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want %s:3 and %q", name, err, path, c.want)
		}
		if _, _, err := Append(dir, []byte(replaySummary), "c"); err == nil {
			t.Errorf("%s: a line was added behind a broken one", name)
		}
	}
	file := filepath.Join(t.TempDir(), "file")
	mustWrite(t, file, nil)
	if _, err := Load(file); err == nil {
		t.Error("a file read as a history directory")
	}
	if _, _, err := Append(filepath.Join(file, "sub"), []byte(replaySummary), "c"); err == nil {
		t.Error("added below a file")
	}
}

const replaySummary = `{"date":"2026-11-14","set":"control","baseline":"release","candidate":"main","reference":"loki","runs":7,"rows":[` +
	`{"shape":"A","range":"1h","p50":{"main":1},"cold":{"main":1},"status":{"main":"200"},"verdict":"same"}]}`

func TestAppendRefusesABrokenSummary(t *testing.T) {
	for name, summary := range map[string]string{
		"no JSON":      `{`,
		"no object":    `[]`,
		"no set":       strings.Replace(replaySummary, `"set":"control",`, "", 1),
		"no candidate": strings.Replace(replaySummary, `"candidate":"main",`, "", 1),
		"no rows":      `{"date":"2026-11-14","set":"control","baseline":"release","candidate":"main","reference":"loki","runs":7}`,
		"a text row":   strings.Replace(replaySummary, `"rows":[`, `"rows":["x",`, 1),
		"no times":     strings.Replace(replaySummary, `"p50":{"main":1},`, "", 1),
		"no verdict":   strings.Replace(replaySummary, `,"verdict":"same"`, "", 1),
		"no date":      strings.Replace(replaySummary, "2026-11-14", "today", 1),
	} {
		dir := t.TempDir()
		if _, added, err := Append(dir, []byte(summary), "c"); err == nil || added {
			t.Errorf("%s: added %v, %v", name, added, err)
		}
		if left, _ := os.ReadDir(dir); len(left) != 0 {
			t.Errorf("%s: left %v", name, left)
		}
	}
}

// A ratchet that cannot be read holds nothing for this run, says so in the report, and stays as it is.
func TestABrokenRatchetIsLeftAlone(t *testing.T) {
	spec := &judge.Spec{Ranges: map[string][]float64{"1h": {3600}, "24h": {86400}}}
	for _, broken := range []string{`{`, `{"set": "control"}`} {
		dir := t.TempDir()
		mustWrite(t, filepath.Join(dir, RatchetName), []byte(broken))
		if _, _, err := Append(dir, []byte(replaySummary), "c"); err != nil {
			t.Fatal(err)
		}
		h, err := Load(dir)
		if err != nil {
			t.Fatal(err)
		}
		a, err := h.Compare(Inputs{Spec: spec, Bounds: &judge.Bounds{}, Warn: &bytes.Buffer{}})
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Write(dir, Outputs{}); err != nil {
			t.Fatal(err)
		}
		if got := string(mustRead(t, filepath.Join(dir, RatchetName))); got != broken {
			t.Errorf("the ratchet became %q", got)
		}
		if !strings.Contains(a.Markdown(false), "the ratchet is left alone this run") {
			t.Errorf("the report does not say it:\n%s", a.Markdown(false))
		}
	}
}
