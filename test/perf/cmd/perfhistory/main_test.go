package main

import (
	"bytes"
	"encoding/json"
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
	// bench/ab/smoke.py reads these keys of the answer (and bench/ab/tests/gostub.py stands in for them).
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
