package history

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

type repeat struct {
	calls, bytes, ratio float64
	exact               string // the exact_repeat member and what follows it
}

func reuseRun(date, set, shape string, r repeat) []byte {
	name, _ := json.Marshal(shape)
	return fmt.Appendf(nil, `{"date":%q,"set":%q,"candidate":"main","profile":"loki-defaults","rows":[{"shape":%s,"range":"1h","reuse":{"main":{`+
		`"cold":{"vl_calls":2.0,"vl_bytes":10},"refresh":{"vl_calls":1},"repeat":{"vl_calls":%g,"vl_bytes":%g,"loki:l1_memory:requests":100,"loki:l1_memory:hits":%g}%s}}}]}`,
		date, set, name, r.calls, r.bytes, 100*r.ratio, r.exact)
}

func judged(t *testing.T, dir string, runs ...[]byte) *Reuse {
	t.Helper()
	got, err := JudgeReuse(dir, runs)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

// record writes a run's rows as a line of the history, as the smoke does.
func record(t *testing.T, dir, date string, r *Reuse) {
	t.Helper()
	line, err := json.Marshal(map[string]any{"date": date, "commit": "c", "rows": r.Rows})
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(dir, ReuseName), os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := f.Write(append(line, '\n')); err != nil {
		t.Fatal(err)
	}
}

// A shape's name may hold any separator: the lost row and the called row name exactly the shape that was measured.
func TestReuseNamesWithSeparators(t *testing.T) {
	for _, shape := range []string{"logs | json", "a|b|c|d", "|", "a/b, c\td · e", `x "y" \ z`, "żółć ≥ 1h"} {
		dir := t.TempDir()
		clean := repeat{1, 100, 1, `,"exact_fill":{"vl_calls":2},"exact_repeat":{"vl_calls":0,"vl_bytes":0}`}
		record(t, dir, "2026-11-13", judged(t, dir, reuseRun("2026-11-13", "control", shape, clean)))
		got := judged(t, dir, reuseRun("2026-11-14", "control", shape, repeat{1, 100, 1, `,"exact_repeat":{"vl_calls":3,"vl_bytes":21}`}))
		want := ReuseRow{"control", shape, "1h", "loki-defaults"}
		if len(got.Lost) != 1 || got.Lost[0] != (ReuseLost{want, "exact repeat VictoriaLogs calls 0 -> 3"}) {
			t.Errorf("%q: lost %+v", shape, got.Lost)
		}
		if len(got.Called) != 1 || got.Called[0] != (ReuseCalled{want, "3", "21"}) {
			t.Errorf("%q: called %+v", shape, got.Called)
		}
	}
	// Two rows that would share a key are refused instead of one hiding the other.
	r := repeat{calls: 1}
	if _, err := JudgeReuse(t.TempDir(), [][]byte{reuseRun("2026-11-14", "a|b", "c", r), reuseRun("2026-11-14", "a", "b|c", r)}); err == nil ||
		!strings.Contains(err.Error(), "would share the key") {
		t.Errorf("a shared key: %v", err)
	}
}

func TestReuseLost(t *testing.T) {
	const ratio = "loki:l1_memory hit ratio 1.00 -> 0.50 (moved-window repeat VictoriaLogs calls 2 -> %s, bytes 10000 -> %s)"
	for name, c := range map[string]struct {
		now  repeat
		want string
	}{
		"equal":                                {repeat{2, 10000, 1, ""}, ""},
		"a lower ratio for the same calls":     {repeat{2, 10000, .5, ""}, ""},
		"a lower ratio for fewer calls":        {repeat{1, 2000, .5, ""}, ""},
		"no hit left, no more bytes":           {repeat{2, 10000, 0, ""}, ""},
		"no hit left, a byte more":             {repeat{2, 10001, 0, ""}, "loki:l1_memory hit ratio 1.00 -> 0.00 (moved-window repeat VictoriaLogs calls 2 -> 2, bytes 10000 -> 10001)"},
		"a lower ratio, a byte more":           {repeat{2, 10001, .5, ""}, ""},
		"a lower ratio and more calls":         {repeat{2.5, 10000, .5, ""}, fmt.Sprintf(ratio, "2.5", "10000")},
		"a ratio within the noise, more calls": {repeat{3, 10000, .95, ""}, ""},
		"more calls alone":                     {repeat{3, 10000, 1, ""}, ""},
		"bytes within the noise":               {repeat{2, 14000, 1, ""}, ""},
		"more bytes":                           {repeat{2, 1727390, 1, ""}, "moved-window repeat VictoriaLogs bytes 10000 -> 1.72739e+06"},
		"more bytes and a lower ratio":         {repeat{2, 40000, .5, ""}, "moved-window repeat VictoriaLogs bytes 10000 -> 40000; " + fmt.Sprintf(ratio, "2", "40000")},
	} {
		dir := t.TempDir()
		record(t, dir, "2026-11-13", judged(t, dir, reuseRun("2026-11-13", "s", "x", repeat{2, 10000, 1, ""})))
		var detail string
		if lost := judged(t, dir, reuseRun("2026-11-14", "s", "x", c.now)).Lost; len(lost) > 0 {
			detail = lost[0].Detail
		}
		if detail != c.want {
			t.Errorf("%s: %q, want %q", name, detail, c.want)
		}
		// The same day is not the day before.
		if lost := judged(t, dir, reuseRun("2026-11-13", "s", "x", c.now)).Lost; len(lost) > 0 {
			t.Errorf("%s: compared with its own day: %+v", name, lost)
		}
	}
}

// A small repeat that grows a lot stays under the floor: its bytes are judged only when they grew by more than it.
func TestReuseBytesFloor(t *testing.T) {
	for _, c := range []struct {
		now  float64
		want string
	}{{900, ""}, {4196, ""}, {4197, "moved-window repeat VictoriaLogs bytes 100 -> 4197"}} {
		dir := t.TempDir()
		record(t, dir, "2026-11-13", judged(t, dir, reuseRun("2026-11-13", "s", "x", repeat{1, 100, 1, ""})))
		var detail string
		if lost := judged(t, dir, reuseRun("2026-11-14", "s", "x", repeat{1, c.now, 1, ""})).Lost; len(lost) > 0 {
			detail = lost[0].Detail
		}
		if detail != c.want {
			t.Errorf("%g bytes after 100: %q, want %q", c.now, detail, c.want)
		}
	}
}

// The exact repeat is judged by its calls alone, against the day before: more calls are a loss, the same or fewer are
// not, and a day without a measurement of it on either side judges nothing.
func TestReuseExactRepeatCalls(t *testing.T) {
	exact := func(calls string) repeat {
		return repeat{1, 100, 1, `,"exact_repeat":{"vl_calls":` + calls + `,"vl_bytes":5}`}
	}
	for name, c := range map[string]struct {
		before, now repeat
		want        string
	}{
		"the same calls":         {exact("2"), exact("2"), ""},
		"fewer calls":            {exact("2"), exact("1"), ""},
		"none left":              {exact("2"), exact("0"), ""},
		"more calls":             {exact("1"), exact("1.5"), "exact repeat VictoriaLogs calls 1 -> 1.5"},
		"a first call":           {exact("0"), exact("1"), "exact repeat VictoriaLogs calls 0 -> 1"},
		"not measured before":    {repeat{1, 100, 1, ""}, exact("4"), ""},
		"not measured any more":  {exact("0"), repeat{1, 100, 1, ""}, ""},
		"a measurement that was": {exact("0"), repeat{1, 100, 1, `,"exact_repeat_problem":"moved"`}, ""},
	} {
		dir := t.TempDir()
		record(t, dir, "2026-11-13", judged(t, dir, reuseRun("2026-11-13", "s", "x", c.before)))
		var detail string
		if lost := judged(t, dir, reuseRun("2026-11-14", "s", "x", c.now)).Lost; len(lost) > 0 {
			detail = lost[0].Detail
		}
		if detail != c.want {
			t.Errorf("%s: %q, want %q", name, detail, c.want)
		}
	}
}

func TestReuseMeasured(t *testing.T) {
	dir := t.TempDir()
	bare := []byte(`{"date":"2026-11-14","set":"b","candidate":"main","rows":[{"shape":"x","range":"1h"},{"shape":"y","range":"1h","reuse":{"main":{}}},{"shape":"z","range":"1h","reuse":{"release":{"cold":{}}}}]}`)
	got := judged(t, dir, bare,
		reuseRun("2026-11-14", "s", "x", repeat{0, 0, .333, `,"exact_repeat_problem":"moved"`}),
		reuseRun("2026-11-14", "s", "y", repeat{1.5, 7, 0, `,"exact_repeat":{}`}))
	want := ReuseTotals{Rows: 2, ColdCalls: "4.0", ColdBytes: "20.0", RepeatCalls: "1.5", RepeatBytes: "7.0", RepeatWithoutCalls: 1,
		ExactRows: 1, ExactCalls: "0.0", ExactWithoutCalls: 1, ExactProblems: 1}
	if got.Totals != want {
		t.Errorf("totals %+v, want %+v", got.Totals, want)
	}
	x := got.Rows["s|x|1h|loki-defaults"]
	if x.ExactCalls != nil || x.ExactProblem != "moved" || !reflect.DeepEqual(x.Hits, map[string]json.Number{"loki:l1_memory": "0.333"}) {
		t.Errorf("a row without an exact repeat: %+v", x)
	}
	for name, run := range map[string]string{"no JSON": "{", "no candidate": `{"date":"d","set":"s"}`} {
		if _, err := JudgeReuse(dir, [][]byte{[]byte(run)}); err == nil {
			t.Error(name, "was accepted")
		}
	}
	if err := os.WriteFile(filepath.Join(dir, ReuseName), []byte("{\"date\":\"2026-11-13\"}\n{"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := JudgeReuse(dir, [][]byte{bare}); err == nil {
		t.Error("a broken history was accepted")
	}
}
