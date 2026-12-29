package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const golden = "../../parity/cluster/testdata/run-2026-12-26"

func copyRun(t *testing.T, withHealth bool) string {
	t.Helper()
	dir := t.TempDir()
	names := []string{"results.jsonl"}
	if withHealth {
		names = append(names, "health.json")
	}
	for _, name := range names {
		b, err := os.ReadFile(filepath.Join(golden, name)) // #nosec G304 -- test data
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func same(t *testing.T, a, b string) {
	t.Helper()
	x, err := os.ReadFile(a) // #nosec G304 -- test data
	if err != nil {
		t.Fatal(err)
	}
	y, err := os.ReadFile(b) // #nosec G304 -- test data
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(x, y) {
		t.Errorf("%s differs from %s", a, b)
	}
}

func TestRunWritesTheRunFiles(t *testing.T) {
	dir := copyRun(t, true)
	var out, errs bytes.Buffer
	// cluster.py passes its arguments through: the flag may follow the run directory.
	if code := run([]string{dir, "--top", "40"}, nil, &out, &errs); code != 0 {
		t.Fatalf("exit %d: %s", code, errs.String())
	}
	same(t, filepath.Join(dir, "clusters.json"), filepath.Join(golden, "clusters.json"))
	same(t, filepath.Join(dir, "report.md"), filepath.Join(golden, "report.md"))
	if want := "369 requests, 209 gap signatures, 1 documented; "; !strings.HasPrefix(out.String(), want) {
		t.Errorf("stdout %q, want prefix %q", out.String(), want)
	}
}

func TestRunWithoutHealth(t *testing.T) {
	dir := copyRun(t, false)
	var out, errs bytes.Buffer
	if code := run([]string{"-top", "1", dir}, nil, &out, &errs); code != 0 {
		t.Fatalf("exit %d: %s", code, errs.String())
	}
	report, err := os.ReadFile(filepath.Join(dir, "report.md")) // #nosec G304 -- test output
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(report), "Both sides healthy") {
		t.Error("a run without health.json reports its health")
	}
}

func TestIDs(t *testing.T) {
	rows, err := os.Open(filepath.Join(golden, "results.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var out, errs bytes.Buffer
	if code := run([]string{"-ids"}, rows, &out, &errs); code != 0 {
		t.Fatalf("exit %d: %s", code, errs.String())
	}
	want, err := os.ReadFile(filepath.Join(golden, "ids.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if out.String() != string(want) {
		t.Error("-ids differs from ids.txt")
	}
}

func TestUsageAndFailures(t *testing.T) {
	for _, args := range [][]string{{}, {"a", "b"}, {"-ids", "dir"}, {"-serve", "-ids"}, {"-nope"}} {
		var out, errs bytes.Buffer
		if code := run(args, strings.NewReader(""), &out, &errs); code != 2 {
			t.Errorf("%q: exit %d, want 2", args, code)
		}
	}
	var out, errs bytes.Buffer
	if code := run([]string{t.TempDir()}, nil, &out, &errs); code != 1 || !strings.Contains(errs.String(), "results.jsonl") {
		t.Errorf("a run directory without results: exit %d, %q", code, errs.String())
	}
	if code := run([]string{"-ids"}, strings.NewReader("[]\n"), &out, &errs); code != 1 {
		t.Errorf("-ids of a row that is no object: exit %d", code)
	}
	if code := run([]string{"-serve"}, strings.NewReader(`{"op": "shape", "query": "{a=\"1\"} | json"}`), &out, &errs); code != 0 ||
		!strings.Contains(out.String(), `{"result": "logs[json]"}`) {
		t.Errorf("-serve: exit %d, %q", code, out.String())
	}
}
