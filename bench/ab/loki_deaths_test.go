package ab

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The harness with a docker that replays a real Loki's events: the state after the restart says exit 0, not killed for
// memory, and the evidence of the pass, the run's error and loki-deaths.json say how the process ended.
// conformance: quality/ab-loki-process-deaths-recorded
func TestHarnessRecordsLokiDeaths(t *testing.T) {
	stream, err := filepath.Abs("../../test/registry/containerdeaths/testdata/loki-events.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	bin, out := t.TempDir(), t.TempDir()
	docker := `#!/bin/sh
case "$1" in
events) echo $$ > "$OUT/pid"; echo "$@" > "$OUT/args"; cat "$STREAM"; : > "$OUT/replayed"; exec sleep 60 ;;
inspect) case "$*" in *json*) echo '{"status":"running","oom_killed":false,"exit_code":0,"restart_count":1}' ;; *) echo 1 ;; esac ;;
esac
`
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(docker), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", "-c", `
import os, sys, time, stack, pr_smoke
st = stack.Stack("proof")
out = st.artifact_dir = sys.argv[1]
st.watch_loki()
until = time.time() + 30
while not os.path.exists(out + "/replayed") and time.time() < until:
    time.sleep(0.05)
try:
    pr_smoke.check_loki_survived(st, "aligned", "unwrap-gate", 0)
except RuntimeError as error:
    print("ERROR", error)
st.compose = lambda *a, **k: None
events = st.death_events
stack.teardown([], [], st)
print("LEFT", os.path.exists(events), st.death_watch)
`, out)
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "STREAM="+stream, "OUT="+out)
	answer, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, answer)
	}
	for _, want := range []string{"RestartCount 0 to 1; exit 137, killed for memory at ", "LEFT False None"} {
		if !strings.Contains(string(answer), want) {
			t.Errorf("missing %q in %s", want, answer)
		}
	}
	left := t.TempDir()
	// A caller that ends without a teardown (stack.py up) leaves no recording process behind.
	cmd = exec.Command("python3", "-c", `
import os, stack, sys, time
stack.Stack("proof").watch_loki()
while not os.path.exists(sys.argv[1] + "/again"):
    time.sleep(0.05)
`, left)
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(strings.ReplaceAll(docker, "replayed", "again")), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "STREAM="+stream, "OUT="+left)
	if answer, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("%v: %s", err, answer)
	}
	pid, err := os.ReadFile(filepath.Join(left, "pid"))
	if err != nil {
		t.Fatal(err)
	}
	if exec.Command("kill", "-0", strings.TrimSpace(string(pid))).Run() == nil {
		t.Errorf("the recording process %s outlives the harness", pid)
	}
	type deaths struct {
		Recorded bool
		Deaths   []struct {
			ExitCode int  `json:"exit_code"`
			Memory   bool `json:"killed_for_memory"`
		}
	}
	read := func(name string, into any) {
		t.Helper()
		body, err := os.ReadFile(filepath.Join(out, name))
		if err == nil {
			err = json.Unmarshal(body, into)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	var whole deaths
	read("loki-deaths.json", &whole)
	var pass struct {
		Backends struct {
			Loki struct {
				State struct {
					ExitCode int `json:"exit_code"`
				}
				Deaths deaths `json:"process_deaths"`
			}
			VictoriaLogs map[string]any `json:"victorialogs"`
		}
	}
	read("measure-aligned-backends.json", &pass)
	if pass.Backends.Loki.State.ExitCode != 0 || pass.Backends.VictoriaLogs["process_deaths"] != nil {
		t.Errorf("the state after the restart changed: %+v", pass)
	}
	for name, d := range map[string]deaths{"run": whole, "pass": pass.Backends.Loki.Deaths} {
		if !d.Recorded || len(d.Deaths) == 0 || d.Deaths[0].ExitCode != 137 || !d.Deaths[0].Memory {
			t.Errorf("%s: %+v, want a recorded first death of exit 137, killed for memory", name, d)
		}
	}
	args, _ := os.ReadFile(filepath.Join(out, "args"))
	for _, want := range []string{"container=proof-loki", "event=start", "event=die", "event=oom", "event=kill"} {
		if !strings.Contains(string(args), want) {
			t.Errorf("docker %s does not ask for %s", args, want)
		}
	}
}
