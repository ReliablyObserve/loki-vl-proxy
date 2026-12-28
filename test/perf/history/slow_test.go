package history

import (
	"fmt"
	"io"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
)

// week is one run of the test's set: the slow row, and the factors the other rows and Loki's cold times ran at.
type week struct {
	p50, runner float64
	loki        float64 // Loki's cold times
	calls, cpu  string
	verdict     string
}

func writeWeeks(t *testing.T, dir string, weeks []week, others int) {
	t.Helper()
	var b strings.Builder
	for n, w := range weeks {
		verdict := w.verdict
		if verdict == "" {
			verdict = "same"
		}
		rows := []string{fmt.Sprintf(`["S","1h","200",%g,1,1,%g,"200","same","%s",true,true,%s,1000,%s]`, w.p50, w.loki, verdict, w.calls, w.cpu),
			`["A","24h","200",0.001,0.001,1,1,"200","same","same",true,true,0,0,0.001]`}
		for i := range others {
			rows = append(rows, fmt.Sprintf(`["O%d","1h","200",%g,1,1,%g,"200","same","same",true,true,1,1000,%g]`, i, 0.1*w.runner, w.loki, 0.05*w.runner))
		}
		fmt.Fprintf(&b, `{"date":"%s","commit":"c%d","set":"control","runs":7,`+
			`"cols":["shape","range","status","p50","cold","loki_p50","loki_cold","loki_status","parity","verdict","loki_cold_computed","like_for_like","vl_calls","vl_bytes","cpu_seconds"],"rows":[%s]}`+"\n",
			time.Date(2026, 11, 1+7*n, 0, 0, 0, 0, time.UTC).Format(time.DateOnly), n, strings.Join(rows, ","))
	}
	mustWrite(t, filepath.Join(dir, "control.jsonl"), []byte(b.String()))
}

func compareWeeks(t *testing.T, weeks []week, others int) *Alerts {
	t.Helper()
	dir := t.TempDir()
	writeWeeks(t, dir, weeks, others)
	h, err := Load(dir)
	if err != nil {
		t.Fatal(err)
	}
	spec := &judge.Spec{Ranges: map[string][]float64{"1h": {3600}, "24h": {86400}}}
	spec.Sets = map[string]judge.Set{"control": {Ranges: []string{"1h", "24h"}}}
	a, err := h.Compare(Inputs{Spec: spec, Bounds: &judge.Bounds{}, Warn: io.Discard})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// The other rows keep their times here, so nothing about these slowdowns looks like the runner.
func TestASlowdownNeedsASign(t *testing.T) {
	const c, u = "2", "0.1"
	flat := func(p ...float64) []week {
		var out []week
		for _, v := range p {
			out = append(out, week{p50: v, runner: 1, loki: 1, calls: c, cpu: u})
		}
		return out
	}
	with := func(w []week, change func(last *week)) []week { change(&w[len(w)-1]); return w }
	for name, x := range map[string]struct {
		weeks     []week
		others    int
		red, note string
	}{
		"one slow run":                        {flat(.2, .4), 30, "", ""},
		"two, the other rows as before":       {flat(.2, .4, .4), 30, likeBackend, ""},
		"two, more calls":                     {with(flat(.2, .4, .4), func(w *week) { w.calls = "3" }), 30, "calls 2 → 3", ""},
		"two, more CPU":                       {with(flat(.2, .4, .4), func(w *week) { w.cpu = "0.3" }), 30, ": more CPU", ""},
		"two, no calls recorded":              {with(flat(.2, .4, .4), func(w *week) { w.calls = "null" }), 30, noWork, ""},
		"two, no CPU recorded":                {with(flat(.2, .4, .4), func(w *week) { w.cpu = "null" }), 30, noWork, ""},
		"two, too few rows to compare with":   {flat(.2, .4, .4), 5, "rows to compare the CPU with", ""},
		"slower than the release at once":     {with(flat(.2, .4), func(w *week) { w.verdict = "slower" }), 30, "slower than the release", ""},
		"a third run, reported at the second": {flat(.2, .4, .4, .4), 30, "", ""},
	} {
		check(t, name, compareWeeks(t, x.weeks, x.others), x.red, x.note)
	}
}

func check(t *testing.T, name string, a *Alerts, red, note string) {
	t.Helper()
	got := func(l []judge.Item) string {
		var out []string
		for _, i := range l {
			if judge.Text(i, "kind") == "slower" && judge.Text(i, "shape") == "S" {
				out = append(out, judge.Text(i, "detail"))
			}
		}
		return strings.Join(out, "\n")
	}
	for _, x := range []struct{ list, got, want string }{{"regressions", got(a.Regressions), red}, {"notes", got(a.SlowerNotes), note}} {
		if (x.want == "") != (x.got == "") || !strings.Contains(x.got, x.want) || strings.Contains(x.got, "\n") {
			t.Errorf("%s: %s %q, want %q", name, x.list, x.got, x.want)
		}
	}
}

// profileLines is the lines for a whole profile.
func profileLines(a *Alerts) (out []string) {
	for _, i := range a.Regressions {
		if judge.Text(i, "kind") == "slower-profile" {
			out = append(out, judge.Text(i, "detail"))
		}
	}
	return out
}

// The runner of 12-28: the proxy's times doubled and Loki's cold times moved by less. The row is noted at its second slow
// run; at the third the profile is reported in one line, once, and the row is not named.
func TestASlowdownOfTheRunnerIsNotedThenHeld(t *testing.T) {
	slow := week{p50: .4, runner: 2, loki: 1.3, calls: "2", cpu: "0.2"}
	first := week{p50: .2, runner: 1, loki: 1, calls: "2", cpu: "0.1"}
	weeks := []week{first, slow, slow, slow, slow, slow}
	for n := 2; n <= len(weeks); n++ {
		note, lines := "", 0
		if n == 3 {
			note = likeRunner
		}
		if n == 4 {
			lines = 1
		}
		a := compareWeeks(t, weeks[:n], 30)
		check(t, fmt.Sprintf("%d weeks", n), a, "", note)
		got := profileLines(a)
		if len(got) != lines {
			t.Fatalf("%d weeks: the profile's lines %q, want %d", n, got, lines)
		}
		if lines == 1 && (!strings.Contains(got[0], "profile aligned is 2.00× slower for three runs: the median of 31 rows, 31 of them slow") || len(a.Regressions) != 1) {
			t.Errorf("%d weeks: %q, regressions %v", n, got, a.Regressions)
		}
	}
	// Rows that become slow a run later do not repeat the line: O rows from week 2, S from week 3.
	late := slow
	late.p50 = .2
	if a := compareWeeks(t, []week{first, late, slow, slow}, 30); len(profileLines(a)) != 1 {
		t.Errorf("the first line: %v", a.Regressions)
	}
	if a := compareWeeks(t, []week{first, late, slow, slow, slow}, 30); len(profileLines(a)) != 0 {
		t.Errorf("repeated: %v", a.Regressions)
	}
	// Slow beyond its profile on the third run: the row is named. The other rows still make the profile's line.
	beyond := slow
	beyond.p50 = .7
	a := compareWeeks(t, []week{first, slow, slow, beyond}, 30)
	check(t, "beyond its profile", a, "held for three runs", "")
	if got := profileLines(a); len(got) != 1 || !strings.Contains(got[0], "30 of them slow") {
		t.Errorf("beyond its profile: %q", got)
	}
	// Faster than the run before, and still slower than the run it started from: both are said.
	bad, better := slow, slow
	bad.p50, better.p50 = .5, .34
	a = compareWeeks(t, []week{first, bad, bad, better}, 30)
	if len(a.Improvements) != 1 || len(profileLines(a)) != 1 {
		t.Errorf("improvements %v, regressions %v", a.Improvements, a.Regressions)
	}
	a = compareWeeks(t, []week{first, slow, slow, first}, 30)
	check(t, "recovered", a, "", "")
	if got := profileLines(a); len(got) != 0 {
		t.Errorf("recovered: %q", got)
	}
}

func TestNotesHaveTheirOwnSection(t *testing.T) {
	slow := week{p50: .4, runner: 2, loki: 1.3, calls: "2", cpu: "0.2"}
	a := compareWeeks(t, []week{{p50: .2, runner: 1, loki: 1, calls: "2", cpu: "0.1"}, slow, slow}, 30)
	n := len(a.SlowerNotes)
	if n == 0 || strings.Contains(a.Markdown(false), "\n## Regressions\n\n- ") {
		t.Fatalf("%d notes:\n%s", n, a.Markdown(false))
	}
	head := fmt.Sprintf("## Slower as the runner is\n\n%d rows ", n)
	if whole := a.Markdown(false); !strings.Contains(whole, head) || strings.Count(whole, likeRunner) != n {
		t.Errorf("the report:\n%s", whole)
	}
	if short := a.Markdown(true); !strings.Contains(short, head) || strings.Contains(short, likeRunner) {
		t.Errorf("the pull request text:\n%s", short)
	}
	if !strings.Contains(string(a.JSON()), `"slower_notes": [`) || strings.Contains(string(compareWeeks(t, []week{slow}, 1).JSON()), "slower_notes") {
		t.Error("alerts.json has the notes only when there are some")
	}
}
