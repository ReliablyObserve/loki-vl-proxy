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

// daily.write_history, the Python call site of the Go program that keeps the weekly history (perfhistory weekly-write),
// runs against the real program. The logic it calls is tested in test/perf/history and test/perf/cmd/perfhistory, the
// smoke's as well; this holds the wiring: the files written, the sets that gained a line, and a shape name with a |.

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
print(json.dumps([daily.write_history(run["summaries"], out, run["commit"]) for run in json.load(sys.stdin)]))
`

func TestDailyWriteHistory(t *testing.T) {
	hist, out := t.TempDir(), t.TempDir()
	runs := fmt.Sprintf(`[{"commit":"c1","summaries":[%s]},{"commit":"c2","summaries":[%s]},{"commit":"c2","summaries":[%s]}]`,
		summary("2026-11-14", "logs | json", 0.2, 0.4), summary("2026-11-15", "logs | json", 0.2, 0.4), summary("2026-11-15", "logs | json", 0.2, 0.4))
	cmd := exec.Command("python3", "-c", writeHistory, hist, out)
	cmd.Stdin = strings.NewReader(runs)
	var logs strings.Builder
	cmd.Stderr = &logs
	answer, err := cmd.Output()
	if err != nil {
		t.Fatalf("%v: %s %s", err, answer, logs.String())
	}
	var written [][]string
	if err := json.Unmarshal(answer, &written); err != nil {
		t.Fatal(err)
	}
	// A day's line is appended once; the same run again is already recorded and writes no set.
	if fmt.Sprint(written) != "[[control] [control] []]" {
		t.Errorf("written %v", written)
	}
	if l := lines(t, hist, "control.loki-defaults.jsonl"); len(l) != 2 || !strings.Contains(l[0], `"commit":"c1"`) || !strings.Contains(l[1], `"commit":"c2"`) {
		t.Errorf("the appended lines %q", l)
	}
	if !strings.Contains(mustRead(t, hist, "trend.md"), "control") {
		t.Error("no trend")
	}
	var acceptance any
	if err := json.Unmarshal([]byte(mustRead(t, hist, "acceptance.json")), &acceptance); err != nil {
		t.Errorf("acceptance.json: %v", err)
	}
	if n := strings.Count(logs.String(), "[stack] alerts: "); n != 3 {
		t.Errorf("%d alerts lines in %s", n, logs.String())
	}
	for _, name := range []string{"alerts.json", "alerts.md", "alerts-body.md"} {
		if mustRead(t, out, name) == "" {
			t.Errorf("%s is empty", name)
		}
	}
	if _, err := os.Stat(filepath.Join(hist, "ratchet.json")); err != nil {
		t.Error(err)
	}
}
