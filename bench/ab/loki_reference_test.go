package ab

import (
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The harness against a stand-in docker and Loki: the seed's process is replaced only once it holds nothing, the new
// one is counted against VictoriaLogs again, and a Loki that reads lines twice stops the run with the reason.
// conformance: quality/ab-loki-reads-each-line-once
func TestHarnessMeasuresANewLokiThatReadsEachLineOnce(t *testing.T) {
	twice, err := os.ReadFile("../../test/registry/lokireads/testdata/seed-process.json")
	if err != nil {
		t.Fatal(err)
	}
	bin, log := t.TempDir(), filepath.Join(t.TempDir(), "log")
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte("#!/bin/sh\necho \"docker $*\" >> \"$LOG\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	asked := 0
	loki := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metrics":
			chunks := "3"
			if asked++; asked > 1 {
				chunks = "0"
				note, err := os.OpenFile(log, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
				if err == nil {
					_, _ = io.WriteString(note, "empty\n")
					_ = note.Close()
				}
			}
			_, _ = io.WriteString(w, "loki_ingester_memory_chunks "+chunks+"\nloki_ingester_flush_queue_length 0\n")
		case "/loki/api/v1/query_range":
			_, _ = w.Write(twice)
		}
	}))
	t.Cleanup(loki.Close)
	cmd := exec.Command("python3", "-c", `
import os, sys, stack
st = stack.Stack("proof")
st.loki = sys.argv[1]
st.wait_equal_counts = lambda *a: open(os.environ["LOG"], "a").write("counted %s %s %s\n" % a)
st.fresh_loki(1000, 5000, 60)
try:
    st.loki_reads("check", st.loki, stack.count_query(600), 4000, 5000)
except RuntimeError as error:
    print("ERROR", error)
`, loki.URL)
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"), "LOG="+log)
	answer, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, answer)
	}
	if want := "ERROR the reference Loki holds 15867 of the 1101181 seeded lines twice"; !strings.Contains(string(answer), want) {
		t.Errorf("missing %q in %s", want, answer)
	}
	steps, _ := os.ReadFile(log)
	lines := strings.Split(strings.TrimSpace(string(steps)), "\n")
	if len(lines) != 3 || lines[0] != "empty" || !strings.HasSuffix(lines[1], "up -d --no-deps --force-recreate loki") ||
		lines[2] != "counted 4000 5000 60" {
		t.Errorf("steps %q", lines)
	}
	for _, harness := range []string{"pr_smoke.py", "daily.py"} {
		source, err := os.ReadFile(harness)
		if err != nil {
			t.Fatal(err)
		}
		_, after, seeded := strings.Cut(string(source), "stack.build_and_seed(")
		fresh := strings.Index(after, "st.fresh_loki(seed_s, end, ")
		_, after, moved := strings.Cut(after, "st.set_profile(profile, ")
		check, start := strings.Index(after, `st.loki_reads("check", `), strings.Index(after, "stack.start_proxies(")
		if !seeded || fresh < 0 || !moved || check < 0 || check > start {
			t.Errorf("%s does not measure every profile on a new Loki it asked for the lines it reads", harness)
		}
	}
}

// A line of the weekly history is compared with earlier lines of the same Loki reference only: the first line after the
// reference changed reports no transition, the second one does.
// conformance: quality/ab-loki-reads-each-line-once
func TestHistoryComparesOneLokiReference(t *testing.T) {
	answer, err := exec.Command("python3", "-c", `
import json, tempfile, os, history
spec = {"ranges": {"1h": [3600, 15], "24h": [86400, 300]}, "sets": {"proof": {"ranges": ["1h"], "shapes": []}}}
def line(day, parity, **mark):
    row = ["S", "1h", "200", 0.01, 0.01, 0.01, 0.01, "200", parity, 0.01, "same", True, True]
    return {"date": day, "commit": day, "set": "proof", "profile": "aligned", "runs": history.FULL_RUNS, "valid": True,
            "cols": history.COLS, "rows": [row], **mark}
mark = {"loki_reference": history.LOKI_REFERENCE}
for name, first in (("OTHER", {}), ("SAME", mark)):
    with tempfile.TemporaryDirectory() as d:
        with open(os.path.join(d, "proof.jsonl"), "w") as f:
            f.write(json.dumps(line("2026-12-21", "same", **first)) + "\n" + json.dumps(line("2026-12-28", "differs", **mark)) + "\n")
        a = history.alerts(d, None, spec, bounds=history.NO_BOUNDS)
        print(name, [r["kind"] for r in a["regressions"]],
              [x.get("loki_reference") for x in history.acceptance_history(d, spec)["days"]])
`).CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, answer)
	}
	for _, want := range []string{"OTHER [] [None, 'stored-once']", "SAME ['result'] ['stored-once', 'stored-once']"} {
		if !strings.Contains(string(answer), want) {
			t.Errorf("missing %q in %s", want, answer)
		}
	}
}
