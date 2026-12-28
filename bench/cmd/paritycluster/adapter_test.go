package main

import (
	"bytes"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/bench/parity/cluster"
)

// The Python adapter (bench/parity/cluster.py) talks to paritycluster -serve in bytes: a request with non-ASCII text
// reaches the Go code unchanged, and the answer comes back as the Go function gives it, whatever the locale.
func TestPythonAdapterCarriesNonASCIIText(t *testing.T) {
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("no python3")
	}
	bin := filepath.Join(t.TempDir(), "paritycluster")
	if out, err := exec.Command("go", "build", "-o", bin, ".").CombinedOutput(); err != nil {
		t.Fatalf("build: %v: %s", err, out)
	}
	adapter, err := filepath.Abs(filepath.Join("..", "..", "parity"))
	if err != nil {
		t.Fatal(err)
	}
	texts := []string{
		`parse error at line 1, col 12: syntax error: unexpected IDENTIFIER żółw`,
		`unknown field "zażółć" in stage ` + "\u2028" + ` and 3 more`,
		`plain ascii 42`,
	}
	queries := []string{`sum by (gęś) (count_over_time({app="ünï"} | logfmt [5m]))`, `{app="a"} |= "é"`}
	script := `
import json, sys
sys.path.insert(0, sys.argv[1])
import cluster
req = json.loads(sys.stdin.read())
print(json.dumps({"templates": [cluster.error_template(t) for t in req["texts"]],
                  "shapes": [cluster.shape(q) for q in req["queries"]]}))
`
	cmd := exec.Command("python3", "-I", "-c", script, adapter)
	cmd.Env = append(os.Environ(), "PARITY_CLUSTER_BIN="+bin, "LC_ALL=C", "LANG=C", "PYTHONIOENCODING=utf-8")
	in, err := json.Marshal(map[string][]string{"texts": texts, "queries": queries})
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdin = bytes.NewReader(in)
	out, err := cmd.Output()
	if err != nil {
		var stderr []byte
		if ee, ok := err.(*exec.ExitError); ok {
			stderr = ee.Stderr
		}
		t.Fatalf("adapter: %v: %s", err, stderr)
	}
	var got struct{ Templates, Shapes []string }
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	for i, text := range texts {
		if want := cluster.ErrorTemplate(text); i >= len(got.Templates) || got.Templates[i] != want {
			t.Errorf("error_template(%q) through the adapter = %q, want %q", text, got.Templates, want)
		}
	}
	for i, q := range queries {
		if want := cluster.Shape(q); i >= len(got.Shapes) || got.Shapes[i] != want {
			t.Errorf("shape(%q) through the adapter = %q, want %q", q, got.Shapes, want)
		}
	}
}
