package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const summary = `{"date":"2026-11-14","set":"control","baseline":"release","candidate":"main","reference":"loki","runs":7,"rows":[` +
	`{"shape":"A","range":"1h","p50":{"main":0.1,"loki":0.2},"cold":{"main":0.3,"loki":0.4},"status":{"main":"200","loki":"200"},` +
	`"verdict":"same","parity_vs_reference":"same","cache":{"loki":{"cold":{"x":1}}}}]}`

const shapes = `{"ranges":{"1h":[3600],"24h":[86400]},"sets":{"control":{"ranges":["1h"],"shapes":[{"name":"A"}]}}}`

func file(t *testing.T, dir, name, text string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func call(t *testing.T, code int, args ...string) string {
	t.Helper()
	var out, errs bytes.Buffer
	if got := run(args, &out, &errs); got != code {
		t.Fatalf("%v: exit %d, want %d: %s", args, got, code, errs.String())
	}
	return out.String() + errs.String()
}

func TestCommands(t *testing.T) {
	dir := t.TempDir()
	hist, sum, spec := filepath.Join(dir, "h"), file(t, dir, "s.json", summary), file(t, dir, "shapes.json", shapes)
	registry := t.TempDir()
	line := filepath.Join(hist, "control.jsonl")
	if got := call(t, 0, "append", "-dir", hist, "-commit", "0123456789ab", sum); got != "appended to "+line+"\n" {
		t.Error(got)
	}
	if got := call(t, 0, "append", "-dir", hist, "-commit", "0123456789ab", sum); got != "already recorded in "+line+"\n" {
		t.Error(got)
	}
	if got := call(t, 0, "last-commit", "-dir", hist, "-shapes", spec); got != "0123456789ab\n" {
		t.Error(got)
	}
	trend := filepath.Join(dir, "trend.md")
	if got := call(t, 0, "trend", "-dir", hist, "-out", trend); got != "wrote "+trend+"\n" {
		t.Error(got)
	}
	if got := call(t, 0, "acceptance", "-dir", hist, "-shapes", spec); got != "wrote "+filepath.Join(hist, "acceptance.json")+"\n" {
		t.Error(got)
	}
	if got := call(t, 0, "alerts", "-dir", hist, "-shapes", spec, "-registry", registry, "-sets", "control"); !strings.Contains(got, "Held: 1 rows (1 added by this run)") {
		t.Error(got)
	}
	// A list of sets that is empty looks at none of them: nothing is held, and nothing is added to the ratchet.
	other := filepath.Join(dir, "other")
	alerts := func(extra ...string) string {
		return call(t, 0, append([]string{"alerts", "-dir", other, "-shapes", spec, "-registry", registry}, extra...)...)
	}
	call(t, 0, "append", "-dir", other, "-commit", "0123456789ab", sum)
	if got := alerts("-sets", ""); !strings.Contains(got, "Held: 0 rows (0 added by this run)") {
		t.Error(got)
	}
	if got := alerts(); !strings.Contains(got, "Held: 1 rows (1 added by this run)") {
		t.Error(got)
	}
	md := filepath.Join(dir, "alerts.md")
	if got := call(t, 0, "alerts", "-dir", hist, "-shapes", spec, "-registry", filepath.Join(dir, "none"), "-markdown", md); got != "" {
		t.Errorf("a report on stdout with -markdown: %q", got)
	}
	if text, err := os.ReadFile(md); err != nil || !strings.Contains(string(text), "Held: 1 rows (0 added by this run)") {
		t.Errorf("%s %v", text, err)
	}
}

func TestUsageAndErrors(t *testing.T) {
	dir := t.TempDir()
	bad := file(t, dir, "bad.jsonl", "{\n")
	spec := file(t, dir, "shapes.json", shapes)
	empty := filepath.Join(dir, "none")
	for _, args := range [][]string{{}, {"over-2x-reseed"}, {"trend", "x"}, {"alerts", "-nope"}} {
		if got := call(t, 2, args...); !strings.Contains(got, "usage: perfhistory") {
			t.Errorf("%v: %s", args, got)
		}
	}
	for _, args := range [][]string{
		{"append", "-dir", empty, filepath.Join(dir, "gone.json")}, {"append", "-dir", empty, bad}, {"trend", "-dir", dir},
		{"trend", "-dir", empty, "-out", dir}, {"last-commit", "-dir", empty, "-shapes", empty},
		{"acceptance", "-dir", empty, "-shapes", spec},
		{"alerts", "-dir", empty, "-shapes", spec, "-registry", empty, "-json", dir},
	} {
		if got := call(t, 1, args...); !strings.HasPrefix(got, "perfhistory: ") {
			t.Errorf("%v: %s", args, got)
		}
	}
}

func TestReuseCommand(t *testing.T) {
	dir := t.TempDir()
	run := `{"date":"2026-11-14","set":"control","candidate":"main","rows":[{"shape":"logs | json","range":"1h","reuse":{"main":{"cold":{"vl_calls":2.0},"repeat":{"vl_calls":1.0,"vl_bytes":50000}}}}]}`
	file(t, dir, "reuse.jsonl", `{"date":"2026-11-13","rows":{"control|logs | json|1h|aligned":{"repeat_vl_calls":1.0,"repeat_vl_bytes":100.0}}}`+"\n")
	got := call(t, 0, "reuse", "-dir", dir, file(t, dir, "s.json", run))
	for _, want := range []string{`"shape": "logs | json"`, `"detail": "moved-window repeat VictoriaLogs bytes 100 -> 50000"`, `"cold_vl_calls": 2.0`, `"exact_repeat_called": []`} {
		if !strings.Contains(got, want) {
			t.Errorf("no %s in %s", want, got)
		}
	}
	// SmokeJudge (test/perf/history) reads these keys of the answer.
	var answer map[string]json.RawMessage
	if err := json.Unmarshal([]byte(call(t, 0, "reuse", "-dir", dir)), &answer); err != nil {
		t.Fatal(err)
	}
	var totals map[string]json.RawMessage
	if err := json.Unmarshal(answer["reuse"], &totals); err != nil {
		t.Fatal(err)
	}
	keys := func(m map[string]json.RawMessage) []string { return slices.Sorted(maps.Keys(m)) }
	if got := keys(answer); !slices.Equal(got, []string{"exact_repeat_called", "reuse", "reuse_lost", "reuse_rows"}) {
		t.Errorf("keys %v", got)
	}
	if got := keys(totals); !slices.Equal(got, []string{"cold_vl_bytes", "cold_vl_calls", "exact_problems", "exact_repeat_vl_calls", "exact_rows",
		"exact_without_vl_calls", "repeat_vl_bytes", "repeat_vl_calls", "repeat_without_vl_calls", "rows"}) {
		t.Errorf("totals %v", got)
	}
	if got := call(t, 0, "reuse", "-dir", dir); !strings.Contains(got, `"reuse_lost": []`) || !strings.Contains(got, `"rows": 0`) {
		t.Errorf("no summaries: %s", got)
	}
	if got := call(t, 0, "append", "-dir", dir); got != "" {
		t.Errorf("no summaries to append: %q", got)
	}
	call(t, 1, "reuse", "-dir", dir, filepath.Join(dir, "none.json"))
	call(t, 1, "reuse", "-dir", dir, file(t, dir, "bad.json", "{"))
}

// day is a run summary of the set control on a date with the candidate's cold time.
func day(date string, cold float64) string {
	return strings.NewReplacer(`"2026-11-14"`, `"`+date+`"`, `"cold":{"main":0.3`, fmt.Sprintf(`"cold":{"main":%v`, cold)).Replace(summary)
}

// weekly-write is daily.py's history after a weekly run: lines, trend, acceptance and the alerts of the sets that gained a
// line. An alerts failure is logged, and the day is still delivered.
func TestWeeklyWrite(t *testing.T) {
	for _, failing := range []bool{false, true} {
		dir := t.TempDir()
		hist, spec, registry := filepath.Join(dir, "h"), file(t, dir, "shapes.json", shapes), t.TempDir()
		out := t.TempDir()
		if failing {
			out = file(t, dir, "not-a-directory", "")
		}
		write := func(commit string, days ...string) string {
			list := file(t, dir, "summaries.json", "["+strings.Join(days, ",")+"]")
			return call(t, 0, "weekly-write", "-dir", hist, "-shapes", spec, "-registry", registry, "-out", out, "-commit", commit, list)
		}
		if got := write("c1", day("2026-11-14", 0.3)); !strings.HasPrefix(got, "control\n") {
			t.Errorf("the set that gained a line: %q", got)
		}
		// The same run again adds no line, and its alerts look at no set.
		if got := write("c1", day("2026-11-14", 0.3)); strings.HasPrefix(got, "control") {
			t.Errorf("a repeated run: %q", got)
		}
		got := write("c2", day("2026-11-15", 0.3), day("2026-11-15", 0.3))
		if strings.Count(got, "control\n") != 1 {
			t.Errorf("a set is named once: %q", got)
		}
		if failing != strings.Contains(got, "[stack] alerts failed, the day is delivered without them: ") ||
			failing == strings.Contains(got, "[stack] alerts: 0 regressions, 0 improvements, 0 ratchet losses, 0 Loki failures, ratchet 1 rows") {
			t.Errorf("failing %v: %s", failing, got)
		}
		// The history is written either way; the ratchet is kept before the alerts' own files are written.
		for _, f := range []string{"control.jsonl", "trend.md", "acceptance.json", "ratchet.json"} {
			if _, err := os.Stat(filepath.Join(hist, f)); err != nil {
				t.Errorf("failing %v: %v", failing, err)
			}
		}
		if !failing {
			for _, f := range []string{"alerts.json", "alerts.md", "alerts-body.md"} {
				if _, err := os.Stat(filepath.Join(out, f)); err != nil {
					t.Error(err)
				}
			}
		}
	}
}

func TestSmokeCommands(t *testing.T) {
	dir := t.TempDir()
	spec := file(t, dir, "shapes.json", shapes)
	if got := call(t, 0, "smoke-plan", "-shapes", spec); got != `{"max_range":"6h","runs":3,"sets":{"control":[["A"],["1h"]]}}`+"\n" {
		t.Errorf("%q", got)
	}
	// The weekly run's judge of saved summaries: no history, the ratchet of -ratchet-dir.
	slow := file(t, dir, "slow.json", day("2026-11-16", 3.0))
	file(t, dir, "ratchet.json", `[{"set":"control","shape":"A","range":"1h"},{"set":"control"}]`)
	verdict := filepath.Join(dir, "verdict.json")
	if got := call(t, 0, "smoke-judge", "-out", verdict, "-ratchet-dir", dir, "-shapes", spec, slow); got !=
		"1 rows, 1 above 2x Loki, 0 ratchet rows lost\nwarning: 1 entries of ratchet.json lack set, shape or range; skipped (and dropped when the file is next written)\n" {
		t.Errorf("%q", got)
	}
	var v struct {
		Rows    int
		Red     bool
		Problem *string `json:"ratchet_problem"`
		Over    []any   `json:"over_2x"`
	}
	data, err := os.ReadFile(verdict)
	if err := errors.Join(err, json.Unmarshal(data, &v)); err != nil || v.Rows != 1 || !v.Red || v.Problem == nil || *v.Problem != "" || len(v.Over) != 1 {
		t.Errorf("%v %s", err, data)
	}
	// A ratchet that cannot be read is named, not fatal.
	file(t, dir, "ratchet.json", `{`)
	call(t, 0, "smoke-judge", "-out", verdict, "-ratchet-dir", dir, "-shapes", spec, slow)
	if data, err := os.ReadFile(verdict); err != nil || !strings.Contains(string(data), `"ratchet_problem": "ratchet.json cannot be read (`) {
		t.Errorf("%v %s", err, data)
	}
	// The daily smoke: judged against its history, which it then extends, and its report.
	smokeDir, out := filepath.Join(dir, "smoke"), t.TempDir()
	write := func(date, path string) string {
		return call(t, 0, "smoke-write", "-dir", smokeDir, "-ratchet-dir", t.TempDir(), "-shapes", spec, "-out", out, "-date", date,
			"-commit", "0123456789abcdef", path)
	}
	if got := write("2026-11-16", slow); got != "[stack] smoke: 1 rows, 1 above 2x Loki, 0 ratchet rows lost; history in "+smokeDir+"\n" {
		t.Errorf("%q", got)
	}
	for _, f := range []string{filepath.Join(smokeDir, "control.jsonl"), filepath.Join(out, "smoke.json"), filepath.Join(out, "smoke.md")} {
		if _, err := os.Stat(f); err != nil {
			t.Error(err)
		}
	}
}

// The weekly plan is what bench/ab/daily.py calls one full weekly measurement: the sets with a range up to 24h, sorted,
// at 7 runs (the defaults of bench/ab/history.py, which held them before this command).
func TestWeeklyPlan(t *testing.T) {
	spec := file(t, t.TempDir(), "shapes.json", `{"ranges":{"1h":[3600],"24h":[86400],"7d":[604800]},"sets":{`+
		`"z":{"ranges":["1h","7d"]},"a":{"ranges":["24h"]},"long":{"ranges":["7d"]},"none":{"ranges":[]}}}`)
	if got := call(t, 0, "weekly-plan", "-shapes", spec); got != `{"max_range":"24h","runs":7,"sets":["a","z"]}`+"\n" {
		t.Errorf("%q", got)
	}
}

func TestWriteCommandsUsageAndErrors(t *testing.T) {
	dir := t.TempDir()
	spec := file(t, dir, "shapes.json", shapes)
	for _, args := range [][]string{{"weekly-write"}, {"smoke-judge"}, {"smoke-write", "-out", dir}, {"smoke-write", "-date", "2026-11-16"},
		{"smoke-plan", "x"}, {"weekly-plan", "x"}} {
		if got := call(t, 2, args...); !strings.Contains(got, "usage: perfhistory") {
			t.Errorf("%v: %s", args, got)
		}
	}
	bad := file(t, dir, "bad.json", "{")
	// A ratchet file that is a directory cannot be read at all: that is an error, not a problem to name.
	ratchetDir := t.TempDir()
	if err := os.Mkdir(filepath.Join(ratchetDir, "ratchet.json"), 0o750); err != nil {
		t.Fatal(err)
	}
	for _, args := range [][]string{
		{"smoke-plan", "-shapes", filepath.Join(dir, "none")},
		{"weekly-plan", "-shapes", filepath.Join(dir, "none")},
		{"smoke-judge", "-out", filepath.Join(dir, "v.json"), "-shapes", spec, bad},
		{"smoke-judge", "-out", filepath.Join(dir, "v.json"), "-shapes", filepath.Join(dir, "none")},
		{"smoke-write", "-out", dir, "-date", "2026-11-16", "-shapes", spec, filepath.Join(dir, "gone.json")},
		{"weekly-write", "-dir", filepath.Join(dir, "h"), "-out", dir, "-shapes", spec, bad},
		{"weekly-write", "-dir", filepath.Join(spec, "h"), "-out", dir, "-shapes", spec, file(t, dir, "one.json", summary)},
		{"smoke-judge", "-out", filepath.Join(dir, "v.json"), "-shapes", spec, filepath.Join(dir, "gone.json")},
		{"smoke-judge", "-out", filepath.Join(dir, "v.json"), "-ratchet-dir", ratchetDir, "-shapes", spec, file(t, dir, "two.json", summary)},
		{"smoke-judge", "-out", filepath.Join(spec, "v.json"), "-shapes", spec, file(t, dir, "three.json", summary)},
		{"smoke-write", "-out", dir, "-date", "2026-11-16", "-shapes", spec, "-ratchet-dir", ratchetDir, file(t, dir, "four.json", summary)},
		{"smoke-write", "-out", dir, "-date", "2026-11-16", "-shapes", spec, "-dir", filepath.Join(dir, "smoke"), "-ratchet-dir", dir,
			file(t, dir, "five.json", `{"set":"control"}`)},
		{"weekly-write", "-dir", filepath.Join(dir, "h"), "-out", dir, "-shapes", filepath.Join(dir, "none"), file(t, dir, "s.json", summary)},
	} {
		if got := call(t, 1, args...); !strings.HasPrefix(got, "perfhistory: ") {
			t.Errorf("%v: %s", args, got)
		}
	}
}
