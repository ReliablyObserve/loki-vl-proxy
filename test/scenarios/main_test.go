package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const root = "../.."

func TestPagesMatchRecords(t *testing.T) {
	if err := run(root, true); err != nil {
		t.Fatal(err)
	}
}

// A changed figure on a page fails the check, and a rewrite restores it.
func TestCheckFindsAHandEditedFigure(t *testing.T) {
	tmp := t.TempDir()
	files := []string{readme, docsPage}
	for _, name := range recordNames {
		files = append(files, resultsDir+"/"+name+".json")
	}
	for _, f := range files {
		raw, err := os.ReadFile(filepath.Join(root, f))
		if err != nil {
			t.Fatal(err)
		}
		if f == readme {
			raw = []byte(strings.Replace(string(raw), " ms (median)", "0 ms (median)", 1))
		}
		if err := os.MkdirAll(filepath.Dir(filepath.Join(tmp, f)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(tmp, f), raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if err := run(tmp, true); err == nil || !strings.Contains(err.Error(), readme) {
		t.Fatalf("check of an edited README: %v", err)
	}
	if err := run(tmp, false); err != nil {
		t.Fatal(err)
	}
	if err := run(tmp, true); err != nil {
		t.Fatal(err)
	}
}

// The committed records hold no local path, user name or credential.
func TestRecordsAreSanitised(t *testing.T) {
	private := regexp.MustCompile(`(?i)/Users/|/home/|/private/|/var/folders|scratchpad|bearer|token|password|authorization`)
	paths, err := filepath.Glob(filepath.Join(root, resultsDir, "*"))
	if err != nil || len(paths) != len(recordNames) {
		t.Fatalf("every file in %s is a listed record: %d files, %v", resultsDir, len(paths), err)
	}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if found := private.Find(raw); found != nil {
			t.Errorf("%s holds %q", filepath.Base(p), found)
		}
	}
}

func TestStatistics(t *testing.T) {
	v := []float64{4, 1, 3, 2}
	if got := median(v); got != 2.5 {
		t.Errorf("median = %v", got)
	}
	if got := percentile(v, 0.95); got != 3 {
		t.Errorf("percentile = %v", got)
	}
	if got := count(1234567); got != "1,234,567" {
		t.Errorf("count = %q", got)
	}
	if got := phaseOf(row{Phase: "restart-coldpc-r8"}); got != "restart-coldpc" {
		t.Errorf("phase = %q", got)
	}
}

func TestReplaceNeedsBothMarkers(t *testing.T) {
	if _, err := replace([]byte("[//]: # (scenario:x:start)\n"), "x", "body"); err == nil {
		t.Fatal("a block without its end marker was accepted")
	}
}
