package registry

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func perfRoot(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for name, text := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func TestLoadPerf(t *testing.T) {
	got, err := LoadPerf(perfRoot(t, map[string]string{
		"cases/a.yaml": "id: a\nperf:\n  max_ratio: 1.5\n  target_ratio: 1\n  modes: [warm]\n  locked: true\n  locked_since: '2026-11-14'\n" +
			"  effort_exception:\n    reason: x\n",
		"loki/logql/b.yaml":     "id: b\ntext: prose: no valid YAML\nperf: {locked_since: null, effort_exception: null}\n# end\nnotes: a: b\n",
		"cases/none.yaml":       "id: none\n",
		"generated/broken.yaml": "perf: 3\n", "cases/notes.txt": "perf: 3\n",
	}))
	if err != nil || len(got) != 2 {
		t.Fatalf("%v %v", got, err)
	}
	if a := got["a"]; a.MaxRatio != 1.5 || a.TargetRatio != 1 || len(a.Modes) != 1 || !a.Locked || a.LockedSince != "2026-11-14" || !a.Exception {
		t.Errorf("a: %+v", a)
	}
	if b := got["b"]; b.MaxRatio != PerfMaxRatio || b.TargetRatio != PerfTargetRatio || len(b.Modes) != len(PerfModes) || b.Locked || b.Exception {
		t.Errorf("b: %+v", b)
	}
}

func TestLoadPerfRefusesABoundItCannotTrust(t *testing.T) {
	if _, err := LoadPerf(filepath.Join(t.TempDir(), "none")); err == nil {
		t.Error("a missing registry is an error")
	}
	for text, want := range map[string]string{
		"perf: {}\n": "without an id", "id: a\nperf: 3\n": "not a block", "id: a\nperf: {x: 1}\n": "unknown key",
		"id: a\nperf: {max_ratio: 3}\n": "max_ratio", "id: a\nperf: {max_ratio: x}\n": "max_ratio", "id: a\nperf: {target_ratio: 0}\n": "target_ratio",
		"id: a\nperf: {max_ratio: 1, target_ratio: 1.5}\n": "is above", "id: a\nperf: {modes: []}\n": "modes", "id: a\nperf: {modes: [hot]}\n": "modes",
		"id: a\nperf: {locked: 1}\n": "locked", "id: a\nperf: {locked: true}\n": "go together", "id: a\nperf: {effort_exception: x}\n": "effort_exception",
		"id: a\nperf: [\n": "a.yaml",
	} {
		if _, err := LoadPerf(perfRoot(t, map[string]string{"cases/a.yaml": text})); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want %q", text, err, want)
		}
	}
	if _, err := LoadPerf(perfRoot(t, map[string]string{"cases/a.yaml": "id: a\nperf: {}\n", "behaviours/a.yaml": "id: a\nperf: {}\n"})); err == nil {
		t.Error("two blocks for one id are an error")
	}
}
