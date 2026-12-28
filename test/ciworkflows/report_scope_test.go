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

// Dependabot compiles the semgrep lock without the --override flag, so uv has to find the same overrides in the
// project file beside the lock, and Dependabot has to use uv there.
func TestSemgrepOverridesReachDependabot(t *testing.T) {
	read := func(name string) string {
		t.Helper()
		raw, err := os.ReadFile(filepath.Join("..", "..", filepath.FromSlash(name)))
		if err != nil {
			t.Fatal(err)
		}
		return string(raw)
	}
	var want []string
	for line := range strings.Lines(read("security/requirements-semgrep.overrides")) {
		if line = strings.TrimSpace(line); line != "" && !strings.HasPrefix(line, "#") {
			want = append(want, line)
		}
	}
	list := regexp.MustCompile(`(?s)\n\[tool\.uv\]\n.*?override-dependencies = \[(.*?)\n\]`).FindStringSubmatch(read("security/pyproject.toml"))
	if list == nil || len(want) == 0 {
		t.Fatalf("no overrides: %d in the overrides file, pyproject.toml %q", len(want), list)
	}
	var got []string
	for _, m := range regexp.MustCompile(`"([^"]+)"`).FindAllStringSubmatch(list[1], -1) {
		got = append(got, m[1])
	}
	slices.Sort(want)
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("security/pyproject.toml overrides %v, requirements-semgrep.overrides %v", got, want)
	}
	if !regexp.MustCompile(`package-ecosystem: uv\n\s+directory: /security\n`).MatchString(read(".github/dependabot.yml")) {
		t.Error("Dependabot does not use uv for /security")
	}
}
