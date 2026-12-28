package ab

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The Python call sites of the Go program that keeps the history (daily.write_history, smoke.write) run against the
// real program, built once. The logic they call is tested in test/perf/history; this holds the wiring: the files written,
// the sets that gained a line, an alerts failure that still delivers the day, and a shape name with a |.

// perfhistory builds test/perf/cmd/perfhistory into dir; failing, a wrapper that makes the alerts call fail.
func perfhistory(t *testing.T, dir string, failAlerts bool) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	bin := filepath.Join(dir, "perfhistory")
	build := exec.Command("go", "build", "-o", bin, "./test/perf/cmd/perfhistory")
	build.Dir = root
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	if !failAlerts {
		return bin
	}
	wrapper := filepath.Join(dir, "failing")
	script := "#!/bin/sh\nif [ \"$1\" = alerts ]; then echo 'alerts: no' >&2; exit 1; fi\nexec " + bin + " \"$@\"\n"
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return wrapper
}

// python runs a script of the harness from bench/ab with the program named by $PERFHISTORY_BIN, and reads its answer.

func mustRead(t *testing.T, parts ...string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(parts...))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func lines(t *testing.T, parts ...string) []string {
	t.Helper()
	return strings.Split(strings.TrimSpace(mustRead(t, parts...)), "\n")
}

// summary is a run of one set with one shape at one range, as report.py writes it.
func summary(date, shape string, p50, cold float64) string {
	return fmt.Sprintf(`{"set":"control","label":"daily","date":%q,"measured_at":%q,"baseline":"release","candidate":"main","reference":"loki",`+
		`"runs":3,"valid":true,"profile":"loki-defaults","rows":[{"shape":%q,"range":"1h","verdict":"same","parity_vs_reference":"same",`+
		`"p50":{"release":0.2,"main":%g,"loki":0.2},"cold":{"release":0.4,"main":%g,"loki":0.4},"status":{"release":"200","main":"200","loki":"200"},`+
		`"cache":{"loki":{"cold":{"hits":0}}}}]}`, date, date+"T03:00:00Z", shape, p50, cold)
}

const writeHistory = `
import json, sys
import daily, history
history.HISTORY, out = sys.argv[1], sys.argv[2]
logs = []
daily.stack.log = logs.append
written = [daily.write_history(run["summaries"], out, run["commit"]) for run in json.load(sys.stdin)]
print(json.dumps({"written": written, "logs": logs}))
`

func TestDailyWriteHistory(t *testing.T) {
	for _, failing := range []bool{false, true} {
		hist, out := t.TempDir(), t.TempDir()
		bin := perfhistory(t, t.TempDir(), failing)
		runs := fmt.Sprintf(`[{"commit":"c1","summaries":[%s]},{"commit":"c2","summaries":[%s]},{"commit":"c2","summaries":[%s]}]`,
			summary("2026-11-14", "logs | json", 0.2, 0.4), summary("2026-11-15", "logs | json", 0.2, 0.4), summary("2026-11-15", "logs | json", 0.2, 0.4))
		cmd := exec.Command("python3", "-c", writeHistory, hist, out)
		cmd.Env = append(os.Environ(), "PERFHISTORY_BIN="+bin)
		cmd.Stdin = strings.NewReader(runs)
		answer, err := cmd.Output()
		if err != nil {
			t.Fatalf("failing=%v: %v: %s", failing, err, answer)
		}
		var got struct {
			Written [][]string
			Logs    []string
		}
		if err := json.Unmarshal(answer, &got); err != nil {
			t.Fatal(err)
		}
		// A day's line is appended once; the same run again is already recorded and writes no set.
		if fmt.Sprint(got.Written) != "[[control] [control] []]" {
			t.Errorf("failing=%v: written %v", failing, got.Written)
		}
		if l := lines(t, hist, "control.loki-defaults.jsonl"); len(l) != 2 || !strings.Contains(l[0], `"commit":"c1"`) || !strings.Contains(l[1], `"commit":"c2"`) {
			t.Errorf("failing=%v: the appended lines %q", failing, l)
		}
		if !strings.Contains(mustRead(t, hist, "trend.md"), "control") {
			t.Errorf("failing=%v: no trend", failing)
		}
		var acceptance any
		if err := json.Unmarshal([]byte(mustRead(t, hist, "acceptance.json")), &acceptance); err != nil {
			t.Errorf("failing=%v: acceptance.json: %v", failing, err)
		}
		if failing {
			// The day is delivered without the alerts: logged, nothing of them written.
			if len(got.Logs) != 3 || !strings.HasPrefix(got.Logs[0], "alerts failed, the day is delivered without them: ") {
				t.Errorf("logs %q", got.Logs)
			}
			if _, err := os.Stat(filepath.Join(out, "alerts.json")); err == nil {
				t.Error("alerts.json written by a failing alerts call")
			}
			continue
		}
		for _, l := range got.Logs {
			if !strings.HasPrefix(l, "alerts: ") {
				t.Errorf("log %q", l)
			}
		}
		var found map[string]any
		if err := json.Unmarshal([]byte(mustRead(t, out, "alerts.json")), &found); err != nil {
			t.Fatal(err)
		}
		for _, key := range []string{"regressions", "improvements", "ratchet_lost", "loki_failed", "ratchet", "ratchet_added",
			"ratchet_unmeasured", "over_2x", "over_2x_added", "over_2x_removed", "over_2x_new"} {
			if _, ok := found[key]; !ok {
				t.Errorf("alerts.json has no %s", key)
			}
		}
		for _, name := range []string{"alerts.md", "alerts-body.md"} {
			if mustRead(t, out, name) == "" {
				t.Errorf("%s is empty", name)
			}
		}
		if _, err := os.Stat(filepath.Join(hist, "ratchet.json")); err != nil {
			t.Error(err)
		}
	}
}

// reuseSummary is a smoke run whose candidate's exact repeat called VictoriaLogs `exact` times.
func reuseSummary(date, shape string, exact int) string {
	s := summary(date, shape, 0.2, 0.4)
	return strings.Replace(s, `"cache":`, fmt.Sprintf(`"reuse":{"main":{"cold":{"vl_calls":2.0,"vl_bytes":10.0},"repeat":{"vl_calls":0.0,"vl_bytes":0.0},`+
		`"refresh":{"vl_calls":1.0},"exact_fill":{"vl_calls":2.0,"vl_bytes":10.0},"exact_repeat":{"vl_calls":%d.0,"vl_bytes":%d.0}}},"cache":`, exact, 7*exact), 1)
}

const smokeDays = `
import json, os, sys
import smoke
smoke_dir, ratchet, out = sys.argv[1:4]
result = []
for date, run in (("2026-11-14", sys.stdin.readline()), ("2026-11-15", sys.stdin.readline())):
    v = smoke.write([json.loads(run)], out, date, "c" + date[-1], directory=smoke_dir, ratchet_dir=ratchet)
    result.append({"red": v["red"], "lost": v["reuse_lost"], "called": v["exact_repeat_called"], "reuse": v["reuse"]})
print(json.dumps(result))
`

func TestSmokeWriteJudgesReuseAndKeepsHistory(t *testing.T) {
	const shape = "logs | json"
	smokeDir, ratchet, out := t.TempDir(), t.TempDir(), t.TempDir()
	bin := perfhistory(t, t.TempDir(), false)
	cmd := exec.Command("python3", "-c", smokeDays, smokeDir, ratchet, out)
	cmd.Env = append(os.Environ(), "PERFHISTORY_BIN="+bin)
	cmd.Stdin = strings.NewReader(reuseSummary("2026-11-14", shape, 0) + "\n" + reuseSummary("2026-11-15", shape, 3) + "\n")
	answer, err := cmd.Output()
	if err != nil {
		t.Fatalf("%v: %s", err, answer)
	}
	var days []struct {
		Red  bool
		Lost []map[string]any
		Call []map[string]any `json:"called"`
	}
	if err := json.Unmarshal(answer, &days); err != nil {
		t.Fatal(err)
	}
	if len(days) != 2 || len(days[0].Lost) != 0 || len(days[0].Call) != 0 {
		t.Fatalf("the first day judges nothing: %s", answer)
	}
	// The exact repeat that called VictoriaLogs is a lost reuse, and the shape is named whole.
	if !days[1].Red || len(days[1].Lost) != 1 || days[1].Lost[0]["shape"] != shape ||
		days[1].Lost[0]["detail"] != "exact repeat VictoriaLogs calls 0 -> 3" || len(days[1].Call) != 1 || days[1].Call[0]["shape"] != shape {
		t.Errorf("second day: %s", answer)
	}
	var verdict struct {
		Red  bool
		Date string
		Lost []map[string]any `json:"reuse_lost"`
	}
	if err := json.Unmarshal([]byte(mustRead(t, out, "smoke.json")), &verdict); err != nil || !verdict.Red || verdict.Date != "2026-11-15" {
		t.Errorf("smoke.json: %v %+v", err, verdict)
	}
	if md := mustRead(t, out, "smoke.md"); !strings.Contains(md, "control / "+shape+" / 1h / loki-defaults: exact repeat VictoriaLogs calls 0 -> 3") ||
		!strings.Contains(md, "control / "+shape+" / 1h / loki-defaults: 3 call(s), 21 bytes") {
		t.Errorf("smoke.md: %s", md)
	}
	// The history of the smoke: the appended lines, and one line of reuse a day, kept by the harness.
	if l := lines(t, smokeDir, "control.loki-defaults.jsonl"); len(l) != 2 || !strings.Contains(l[0], `"commit":"c4"`) || !strings.Contains(l[1], `"commit":"c5"`) {
		t.Errorf("the appended lines %q", l)
	}
	reuse := lines(t, smokeDir, "reuse.jsonl")
	if len(reuse) != 2 {
		t.Fatalf("reuse.jsonl: %q", reuse)
	}
	var line struct {
		Date, Commit string
		Rows         map[string]map[string]any
	}
	if err := json.Unmarshal([]byte(reuse[1]), &line); err != nil || line.Date != "2026-11-15" || line.Commit != "c5" ||
		line.Rows["control|"+shape+"|1h|loki-defaults"]["exact_repeat_vl_calls"] != 3.0 {
		t.Errorf("reuse.jsonl line: %v %+v", err, line)
	}
}

// smoke.py judge, the weekly run's use of it, has no history to compare with and writes its verdict.
func TestSmokeJudgeCommand(t *testing.T) {
	dir := t.TempDir()
	bin := perfhistory(t, t.TempDir(), false)
	path := filepath.Join(dir, "summary.json")
	if err := os.WriteFile(path, []byte(reuseSummary("2026-11-15", "logs | json", 3)), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", "smoke.py", "judge", "--out", filepath.Join(dir, "verdict.json"), "--ratchet-dir", dir, path)
	cmd.Env = append(os.Environ(), "PERFHISTORY_BIN="+bin)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	var verdict struct {
		Rows  int
		Reuse struct {
			ExactRows int `json:"exact_rows"`
		}
	}
	if err := json.Unmarshal([]byte(mustRead(t, dir, "verdict.json")), &verdict); err != nil || verdict.Rows != 1 || verdict.Reuse.ExactRows != 1 {
		t.Errorf("verdict.json: %v %+v", err, verdict)
	}
}
