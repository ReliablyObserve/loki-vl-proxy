package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Every job that runs the unit tests prints the failing tests' own reports with test/failingoutput (#2164), not the
// head of their output.
func TestFailedTestsAreReportedByEveryTestJob(t *testing.T) {
	for file, call := range map[string]string{
		"ci.yaml":                "go run ./test/failingoutput unit-results-full.json\n",
		"auto-release.yaml":      "go run ./test/failingoutput test-results.json || true\n",
		"pr-quality-report.yaml": "go run ./test/failingoutput events-full.json --total 400\n",
		"query-corpus.yaml":      "go run ./test/failingoutput events-full.json\n",
	} {
		b, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", file))
		if err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(string(b), call) || strings.Contains(string(b), "head -400") {
			t.Errorf("%s does not report its failed tests with %q", file, call)
		}
	}
}
