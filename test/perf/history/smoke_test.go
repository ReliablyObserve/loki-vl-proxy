package history

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
)

// smokeRow is a report.py row of the candidate "main" against "loki".
type smokeRow struct {
	shape, rng         string
	mainCold, lokiCold float64
	mainP50, lokiP50   float64
	status, lokiStatus string
	parity             string
	served             bool
}

func row(shape, rng string, mainCold, lokiCold float64) smokeRow {
	return smokeRow{shape: shape, rng: rng, mainCold: mainCold, lokiCold: lokiCold, mainP50: 0.2, lokiP50: 0.2, status: "200",
		lokiStatus: "200", parity: "same"}
}

func (r smokeRow) json() string {
	served := ""
	if r.served {
		served = `,"cold_cache_served":["loki"]`
	}
	// Loki's own counters: its cold run was computed, or (served) its results cache answered it.
	return fmt.Sprintf(`{"shape":%q,"range":%q,"verdict":"same","p50":{"release":0.2,"main":%v,"loki":%v},`+
		`"cold":{"release":1.0,"main":%v,"loki":%v},"status":{"release":"200","main":%q,"loki":%q},`+
		`"parity_vs_reference":%q,"cache":{"loki":{"cold":{"hits":0}}}%s}`,
		r.shape, r.rng, r.mainP50, r.lokiP50, r.mainCold, r.lokiCold, r.status, r.lokiStatus, r.parity, served)
}

func smokeSummary(date, set, profile string, rows ...smokeRow) []byte {
	parts := make([]string, len(rows))
	for i, r := range rows {
		parts[i] = r.json()
	}
	return []byte(fmt.Sprintf(`{"set":%q,"label":"daily-smoke-%s","date":%q,"baseline":"release","candidate":"main","reference":"loki",`+
		`"runs":3,"valid":true,"profile":%q,"rows":[%s]}`, set, set, date, profile, strings.Join(parts, ",")))
}

func control(date string, rows ...smokeRow) []byte {
	return smokeSummary(date, "control", judge.LokiDefaults, rows...)
}

const dp2 = "DP2 patterns of an environment"

var firstAsk = map[[2]string]json.Number{{dp2, "1h"}: "0.35"}

func smokeJudge(t *testing.T, dir string, ratchet []judge.Item, summaries ...[]byte) map[string]any {
	t.Helper()
	v, err := SmokeJudge(summaries, SmokeInputs{Ratchet: ratchet, Dir: dir, FirstAsk: firstAsk})
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func pick(v map[string]any, key string, fields ...string) [][]any {
	var out [][]any
	for _, i := range items(v[key]) {
		var row []any
		for _, f := range fields {
			row = append(row, i[f])
		}
		out = append(out, row)
	}
	return out
}

func counts(v map[string]any, mode string) map[string]any {
	d, _ := v["distribution"].(map[string]any)
	c, _ := d[mode].(map[string]any)
	return c
}

func TestSmokePlanTakesTheMainShapesAtOneAndSixHours(t *testing.T) {
	spec := &judge.Spec{Sets: map[string]judge.Set{
		"a": {Ranges: []string{"1h", "3h", "6h", "24h"}, Shapes: []judge.Shape{{Name: "a1"}, {Name: "a2"}, {Name: "a3"}}},
		"b": {Ranges: []string{"1h", "24h"}, Shapes: []judge.Shape{{Name: "b1"}}},
		"c": {Ranges: []string{"5m-200ms"}, Shapes: []judge.Shape{{Name: "c1"}}},
	}}
	want := map[string][2][]string{"a": {{"a1", "a2"}, {"1h", "6h"}}, "b": {{"b1"}, {"1h"}}}
	if got := SmokePlan(spec); !reflect.DeepEqual(got, want) {
		t.Errorf("%v", got)
	}
}

func TestSmokePlanOfTheRepositoryShapes(t *testing.T) {
	spec, err := judge.ReadSpec("../../../bench/ab/shapes.json")
	if err != nil {
		t.Fatal(err)
	}
	plan := SmokePlan(spec)
	if len(plan) == 0 {
		t.Fatal("no set in the plan")
	}
	for name, p := range plan {
		if len(p[0]) > SmokeShapesPerSet || len(p[1]) == 0 {
			t.Errorf("%s: %v", name, p)
		}
		for _, r := range p[1] {
			if r != SmokeRanges[0] && r != SmokeRanges[1] {
				t.Errorf("%s: range %s", name, r)
			}
		}
	}
	// The smoke history is a directory of its own below the weekly history.
	if filepath.Dir(SmokeDir) != "bench/ab/history" {
		t.Error(SmokeDir)
	}
	bounds, err := FirstAskBounds("../../../bench/ab/shapes.json")
	if err != nil || bounds[[2]string{dp2, "1h"}] == "" {
		t.Errorf("%v %v", err, bounds)
	}
}

func TestSmokeRowAboveTwiceLokiIsRed(t *testing.T) {
	v := smokeJudge(t, t.TempDir(), nil, control("2026-11-14", row("logs plain", "1h", 3.0, 1.0)))
	if v["red"] != true || !reflect.DeepEqual(pick(v, "over_2x", "mode", "shape"), [][]any{{"cold", "logs plain"}}) {
		t.Errorf("%v", v)
	}
	if counts(v, "cold")["above"] != 1 || counts(v, "warm")["close"] != 1 {
		t.Errorf("%v", v["distribution"])
	}
}

func TestSmokeWithinTwiceLokiAndCacheAnswersAreNotRed(t *testing.T) {
	served := row("b", "1h", 9.0, 1.0)
	served.served = true
	c := row("c", "6h", 0.5, 1.0)
	c.mainP50, c.lokiP50 = 0.1, 0.5
	v := smokeJudge(t, t.TempDir(), nil, control("2026-11-14", row("a", "1h", 1.5, 1.0), served, c))
	if v["red"] != false || v["rows"] != 3 {
		t.Errorf("%v", v)
	}
	// b's cold is not comparable: Loki's cache answered it.
	if cold := counts(v, "cold"); cold["between"] != 1 || cold["below"] != 1 || cold["rows"] != 2 {
		t.Errorf("%v", cold)
	}
	if counts(v, "warm")["below"] != 1 {
		t.Errorf("%v", v["distribution"])
	}
}

func TestSmokeFirstAskIsHeldToItsBoundNotToLoki(t *testing.T) {
	const bound = 0.35
	// 8x Loki on the first ask, inside the bound: not above 2x, not red; its warm run keeps the ratio.
	v := smokeJudge(t, t.TempDir(), nil, smokeSummary("2026-11-14", "drilldown-patterns", judge.LokiDefaults, row(dp2, "1h", bound/2, bound/16)))
	if v["red"] != false || count(v["over_2x"]) != 0 || !reflect.DeepEqual(pick(v, "first_ask", "shape", "state"), [][]any{{dp2, "within"}}) {
		t.Errorf("%v", v)
	}
	if counts(v, "cold") != nil || counts(v, "warm")["rows"] != 1 {
		t.Errorf("%v", v["distribution"])
	}
	// Above the bound it is red, whatever Loki's time.
	v = smokeJudge(t, t.TempDir(), nil, smokeSummary("2026-11-14", "drilldown-patterns", judge.LokiDefaults, row(dp2, "1h", bound+0.5, bound+1.0)))
	if v["red"] != true || !reflect.DeepEqual(pick(v, "first_ask_over", "state"), [][]any{{"above_bound"}}) {
		t.Errorf("%v", v)
	}
	if md := SmokeMarkdown(v, "2026-11-14", "abcdef0123"); !strings.Contains(md, "above the bound") ||
		!strings.Contains(md, "drilldown-patterns / "+dp2+" / 1h / loki-defaults: 0.850s, bound 0.35s (Loki 1.350s from its ingester's state) **above the bound**") {
		t.Error(md)
	}
	// The same shape at a range that is no first ask keeps the Loki ratio on cold.
	v = smokeJudge(t, t.TempDir(), nil, smokeSummary("2026-11-14", "drilldown-patterns", judge.LokiDefaults, row(dp2, "7d", 3.0, 1.0)))
	if !reflect.DeepEqual(pick(v, "over_2x", "mode", "range"), [][]any{{"cold", "7d"}}) || count(v["first_ask"]) != 0 {
		t.Errorf("%v", v)
	}
}

func TestSmokeLokiFailuresAndProxyErrorsAreCountedNotJudged(t *testing.T) {
	a, b := row("a", "1h", 9.0, 1.0), row("b", "1h", 9.0, 1.0)
	a.lokiStatus, b.status = "500", "502"
	v := smokeJudge(t, t.TempDir(), nil, control("2026-11-14", a, b))
	if v["red"] != false || v["loki_failed"] != 2 || v["comparable"] != 0 {
		t.Errorf("%v", v)
	}
}

var heldA = []judge.Item{{"set": "control", "shape": "a", "range": "1h"}}

func TestSmokeRatchetRowWithAnotherResultIsLostAtOnce(t *testing.T) {
	a, z := row("a", "1h", 0.5, 1.0), row("z", "1h", 0.5, 1.0)
	a.parity, z.parity = "differs", "differs"
	v := smokeJudge(t, t.TempDir(), heldA, control("2026-11-14", a, z))
	if v["red"] != true || !reflect.DeepEqual(pick(v, "ratchet_lost", "shape", "detail"), [][]any{{"a", "result differs from Loki"}}) {
		t.Errorf("%v", v)
	}
}

func TestSmokeSlowerColdLosesTheRatchetOnlyOnTwoSmokeDays(t *testing.T) {
	dir := t.TempDir()
	slow := row("a", "1h", 1.8, 1.0)
	if first := smokeJudge(t, dir, heldA, control("2026-11-13", slow)); count(first["ratchet_lost"]) != 0 {
		t.Errorf("%v", first)
	}
	if _, _, err := Append(dir, control("2026-11-13", slow), "c1"); err != nil {
		t.Fatal(err)
	}
	second := smokeJudge(t, dir, heldA, control("2026-11-14", slow))
	if lost := items(second["ratchet_lost"]); len(lost) != 1 || !strings.Contains(text(lost[0], "detail"), "held for two runs") {
		t.Errorf("%v", second)
	}
	// Another profile's line is not this profile's previous day.
	other := smokeJudge(t, dir, heldA, smokeSummary("2026-11-14", "control", judge.Aligned, slow))
	if count(other["ratchet_lost"]) != 0 {
		t.Errorf("%v", other)
	}
}

func TestSmokeWriteAppendsTheHistoryAndTheReport(t *testing.T) {
	dir, out := t.TempDir(), t.TempDir()
	v, err := SmokeWrite([][]byte{control("2026-11-14", row("a", "1h", 3.0, 1.0))}, SmokeInputs{Ratchet: heldA, Dir: dir},
		"", out, "2026-11-14", "0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	if v["red"] != true || v["ratchet_problem"] != "" {
		t.Errorf("%v", v)
	}
	data, err := os.ReadFile(filepath.Join(out, "smoke.json"))
	if err != nil {
		t.Fatal(err)
	}
	var written struct{ Commit string }
	if err := json.Unmarshal(data, &written); err != nil || written.Commit != "0123456789abcdef" {
		t.Errorf("%v %s", err, data)
	}
	md, err := os.ReadFile(filepath.Join(out, "smoke.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"main `0123456789`", "#### Rows above 2x Loki: 1", "control / a / 1h / loki-defaults / cold: 3.000s against Loki 1.000s",
		"No exact repeat was measured in this run."} {
		if !bytes.Contains(md, []byte(want)) {
			t.Errorf("no %q in %s", want, md)
		}
	}
	lines, err := Read(filepath.Join(dir, FileName("control", judge.LokiDefaults)))
	if err != nil || len(lines) != 1 || lines[0].Commit != "0123456789abcdef" {
		t.Errorf("%v %v", err, lines)
	}
	// No reuse measured: no line of reuse.
	if _, err := os.Stat(filepath.Join(dir, ReuseName)); !os.IsNotExist(err) {
		t.Errorf("reuse.jsonl: %v", err)
	}
}

// smokeReuseSummary is a smoke run whose candidate's exact repeat called VictoriaLogs `exact` times, with a shape name that
// holds the separator of reuse.jsonl's keys and a text outside ASCII.
func smokeReuseSummary(date string, exact int) []byte {
	s := string(control(date, row("logs | json → x", "1h", 0.4, 0.4)))
	return []byte(strings.Replace(s, `"cache":`, fmt.Sprintf(`"reuse":{"main":{"cold":{"vl_calls":2.0,"vl_bytes":10.0},`+
		`"repeat":{"vl_calls":0.0,"vl_bytes":0.0},"refresh":{"vl_calls":1.0},"exact_fill":{"vl_calls":2.0,"vl_bytes":10.0},`+
		`"exact_repeat":{"vl_calls":%d.0,"vl_bytes":%d.0}}},"cache":`, exact, 7*exact), 1))
}

func TestSmokeWriteJudgesReuseAndKeepsItsHistory(t *testing.T) {
	const shape = "logs | json → x"
	dir, out := t.TempDir(), t.TempDir()
	for _, day := range []struct {
		date  string
		exact int
	}{{"2026-11-14", 0}, {"2026-11-15", 3}} {
		if _, err := SmokeWrite([][]byte{smokeReuseSummary(day.date, day.exact)}, SmokeInputs{Dir: dir}, "", out, day.date, "c"+day.date[9:]); err != nil {
			t.Fatal(err)
		}
	}
	data, err := os.ReadFile(filepath.Join(out, "smoke.json"))
	if err != nil {
		t.Fatal(err)
	}
	// smoke.json is written as Python's json.dump(indent=1, sort_keys=True) writes it: ASCII only.
	if !bytes.Contains(data, []byte(`"shape": "logs | json \u2192 x"`)) || bytes.ContainsRune(data, '→') {
		t.Errorf("%s", data)
	}
	var v struct {
		Red    bool
		Lost   []map[string]any `json:"reuse_lost"`
		Called []map[string]any `json:"exact_repeat_called"`
	}
	if err := json.Unmarshal(data, &v); err != nil {
		t.Fatal(err)
	}
	if !v.Red || len(v.Lost) != 1 || v.Lost[0]["shape"] != shape || v.Lost[0]["detail"] != "exact repeat VictoriaLogs calls 0 -> 3" ||
		len(v.Called) != 1 {
		t.Errorf("%s", data)
	}
	md, err := os.ReadFile(filepath.Join(out, "smoke.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"control / " + shape + " / 1h / loki-defaults: exact repeat VictoriaLogs calls 0 -> 3",
		"control / " + shape + " / 1h / loki-defaults: 3 call(s), 21 bytes",
		"An exact repeat (the same request asked again at a settled window) is the cache's to answer: 1 rows measured, 0 without a VictoriaLogs call, 3 calls in all."} {
		if !bytes.Contains(md, []byte(want)) {
			t.Errorf("no %q in %s", want, md)
		}
	}
	reuse, err := os.ReadFile(filepath.Join(dir, ReuseName))
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(reuse)), "\n")
	if len(lines) != 2 || !strings.HasPrefix(lines[1], `{"commit":"c5","date":"2026-11-15","rows":{"control|logs | json \u2192 x|1h|loki-defaults":{`) ||
		!strings.Contains(lines[1], `"exact_repeat_vl_calls":3.0`) {
		t.Errorf("%q", lines)
	}
}

func TestSmokeJudgeRefusesABrokenSummary(t *testing.T) {
	for _, s := range []string{`{`, `[]`, `{"set":"control"}`} {
		if _, err := SmokeJudge([][]byte{[]byte(s)}, SmokeInputs{Dir: t.TempDir()}); err == nil {
			t.Errorf("%s accepted", s)
		}
	}
}

// The refresh pass is a mode of its own; a summary of first runs (timing "cold") has no warm mode; a candidate that did
// not run the profile's setting is compared with nothing, and its first ask is not judged either.
func TestSmokeModesAndLikeForLike(t *testing.T) {
	refresh := strings.Replace(string(control("2026-11-14", row("a", "1h", 0.2, 0.2))), `"cache":`,
		`"refresh":{"main":0.9,"loki":0.1},"refresh_status":{"main":"200","loki":"200"},"cache":`, 1)
	cold := strings.Replace(refresh, `"runs":3`, `"runs":3,"timing":"cold"`, 1)
	v := smokeJudge(t, t.TempDir(), nil, []byte(cold))
	if !reflect.DeepEqual(pick(v, "over_2x", "mode"), [][]any{{"refresh"}}) || counts(v, "warm") != nil || counts(v, "cold")["rows"] != 1 {
		t.Errorf("%v", v)
	}
	unlike := strings.Replace(string(smokeSummary("2026-11-14", "drilldown-patterns", judge.LokiDefaults, row(dp2, "1h", 3.0, 0.1),
		row("b", "1h", 9.0, 1.0))), `"runs":3`, `"runs":3,"not_like_for_like":["main"]`, 1)
	v = smokeJudge(t, t.TempDir(), nil, []byte(unlike))
	if v["comparable"] != 0 || count(v["first_ask"]) != 0 || v["red"] != false {
		t.Errorf("%v", v)
	}
}

// testdata/smoke holds two days of the daily smoke of the drilldown-patterns set (a recorded weekly summary; the second
// day with slower cold runs, more exact-repeat calls, a result that differs and a warm row above 2x Loki) and what
// bench/ab/smoke.py, the Python this replaces, wrote for them on 2026-12-29: smoke.json and smoke.md per day, and the
// smoke history with its reuse lines. The Go writes the same bytes.
func TestSmokeWriteReplaysThePythonByteForByte(t *testing.T) {
	const data = "testdata/smoke"
	ratchet, problem, err := ReadRatchet(data, os.Stderr)
	if err != nil || problem != "" {
		t.Fatal(err, problem)
	}
	bounds, err := FirstAskBounds("../../../bench/ab/shapes.json")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	for n, date := range []string{"2026-12-30", "2026-12-31"} {
		day := fmt.Sprintf("day%d", n+1)
		summary, err := os.ReadFile(filepath.Join(data, day+".json"))
		if err != nil {
			t.Fatal(err)
		}
		out := t.TempDir()
		in := SmokeInputs{Ratchet: ratchet, Dir: filepath.Join(dir, "daily-smoke"), FirstAsk: bounds}
		if _, err := SmokeWrite([][]byte{summary}, in, "", out, date, fmt.Sprintf("c%d", n+1)); err != nil {
			t.Fatal(err)
		}
		for _, f := range []string{"smoke.json", "smoke.md"} {
			sameBytes(t, filepath.Join(data, "want", day, f), filepath.Join(out, f))
		}
	}
	for _, f := range []string{"drilldown-patterns.loki-defaults.jsonl", ReuseName} {
		sameBytes(t, filepath.Join(data, "want", "daily-smoke", f), filepath.Join(dir, "daily-smoke", f))
	}
}

func sameBytes(t *testing.T, want, got string) {
	t.Helper()
	w, err := os.ReadFile(want)
	if err != nil {
		t.Fatal(err)
	}
	g, err := os.ReadFile(got)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(w, g) {
		t.Errorf("%s differs from what the Python wrote:\n%s", filepath.Base(want), g)
	}
}
