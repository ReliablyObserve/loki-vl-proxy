package main

import (
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// The weekly performance report commits only what the scope check of its pull request (release-pr-validation.yaml)
// accepts. A file the workflow commits and the check does not know turns every weekly report red.
func TestWeeklyReportStaysInItsScope(t *testing.T) {
	jobs, _ := loadJobs(t, "perf-daily.yaml")
	raw, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", "release-pr-validation.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	_, perf, ok := strings.Cut(string(raw), `if [ "${kind}" = perf ]; then`)
	perf, _, end := strings.Cut(perf, "*) fail ")
	if !ok || !end {
		t.Fatal("no scope list for the performance report")
	}
	var allowed []string
	for _, m := range regexp.MustCompile(`(?m)^\s+([^\s#()]+)\) ;;$`).FindAllStringSubmatch(perf, -1) {
		allowed = append(allowed, strings.Split(m[1], "|")...)
	}
	if len(allowed) < 5 {
		t.Fatalf("scope list read as %v", allowed)
	}
	for job, name := range map[string]string{
		"daily":          "Open or update the daily report PR",
		"weekly-summary": "Add the weekly trend to the weekly report PR",
	} {
		_, step := jobs[job].step(t, name)
		files := regexp.MustCompile(`FILES=\(([^)]*)\)`).FindStringSubmatch(step)
		if files == nil {
			t.Fatalf("%s: no FILES list", job)
		}
		for _, f := range strings.Fields(files[1]) {
			// A folder is in scope through a pattern for everything below it.
			if !slices.ContainsFunc(allowed, func(p string) bool { return p == f || p == path.Join(f, "*") }) {
				t.Errorf("%s commits %s, which the scope check of its pull request refuses", job, f)
			}
		}
	}

	// The website's figures are not on the report branch: the summary renders them before it reads them.
	_, trend := jobs["weekly-summary"].step(t, "Write the weekly trend")
	render := strings.Index(trend, "perf_evidence.py --site-data website/src/data/quality-vs-loki.json")
	if read := strings.Index(trend, "/tmp/dailyreport -weekly"); render < 0 || read < render {
		t.Error("the weekly trend reads the website's figures before this run's are rendered")
	}
}
