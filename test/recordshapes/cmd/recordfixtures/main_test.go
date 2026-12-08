package main

import (
	"os"
	"path/filepath"
	"testing"
)

// The generator writes every shape, and a directory it cannot create is an
// error.
//
// conformance: semantics/record-shapes-match-loki
func TestRun(t *testing.T) {
	dir := t.TempDir()
	if err := run(dir); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"shape_text.ndjson", "shape_json.ndjson", "shape_podjson.ndjson"} {
		if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
			t.Fatal(err)
		}
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(filepath.Join(file, "sub")); err == nil {
		t.Fatal("a directory under a file was accepted")
	}
}
