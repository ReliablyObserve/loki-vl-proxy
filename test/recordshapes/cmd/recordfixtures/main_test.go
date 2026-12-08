package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The generator writes both shapes; an import is copied only after the
// anonymization check, with the named fields anonymized first.
//
// conformance: semantics/record-shapes-match-loki
func TestRun(t *testing.T) {
	dir := t.TempDir()
	if err := run(dir, "", "", "s"); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"shape_text.ndjson", "shape_json.ndjson"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Fatal(err)
		}
	}
	src := filepath.Join(t.TempDir(), "real.ndjson")
	key := strings.Repeat("ab", 32)
	if err := os.WriteFile(src, []byte(`{"_msg":"m","_time":"2026-01-01T00:00:00Z","node.key":"`+key+`"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(dir, src, "", "s"); err == nil {
		t.Fatal("a file with a real-looking key was copied")
	}
	if err := run(dir, src, "node.key", "s"); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "imported_real.ndjson"))
	if err != nil || strings.Contains(string(data), key) {
		t.Fatalf("imported %s %v", data, err)
	}
	if err := run(dir, filepath.Join(dir, "missing.ndjson"), "", "s"); err == nil {
		t.Fatal("a missing file was accepted")
	}
}
