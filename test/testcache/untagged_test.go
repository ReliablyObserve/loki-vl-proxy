package testcache

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// untaggedModule is a module with one split package whose files differ with a build tag, as internal/querycorpus's do.
func untaggedModule(t *testing.T, taggedTest string) string {
	t.Helper()
	root := t.TempDir()
	for name, body := range map[string]string{
		"go.mod":                 "module example.test/m\n\ngo 1.27\n",
		"internal/a/a.go":        "package a\n\nfunc Both() int { return 1 }\n",
		"internal/a/off.go":      "//go:build !capture\n\npackage a\n\nfunc Record() {}\n",
		"internal/a/on.go":       "//go:build capture\n\npackage a\n\nimport \"os\"\n\nfunc Record() {\n\tif f := os.Getenv(\"RECORDED\"); f != \"\" {\n\t\t_ = os.WriteFile(f, []byte(\"x\"), 0o600)\n\t}\n}\n",
		"internal/a/a_test.go":   "package a\n\nimport \"testing\"\n\nfunc TestBoth(t *testing.T) { Both(); Record() }\n",
		"internal/a/off_test.go": "//go:build !capture\n\npackage a\n\nimport \"testing\"\n\nfunc TestWithoutCapture(t *testing.T) { Record() }\n",
		"internal/a/on_test.go":  "//go:build capture\n\npackage a\n\nimport \"testing\"\n\nfunc TestCapture(t *testing.T) { " + taggedTest + " }\n",
	} {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

// runShard runs the only shard of the module's split package with the tag and returns the events and the results
// directory.
func runShard(t *testing.T, root, untagged string) (events, dir string, failed bool) {
	t.Helper()
	dir = t.TempDir()
	script, err := filepath.Abs(filepath.Join(repoRoot, "scripts/ci/go_test_unit.sh"))
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("bash", script)
	cmd.Env = append(os.Environ(), "GOWORK=off", "GOFLAGS=", "UNIT_ROOT="+root, "UNIT_SHARD=1", "UNIT_SHARDS=1", "UNIT_SHARD_PACKAGES=internal/a",
		"UNIT_SHARD_DIR="+dir, "COVERPROFILE="+filepath.Join(dir, "coverage.out"), "UNIT_RACE=0", "UNIT_COUNT1=1", "UNIT_FRESH=",
		"UNIT_TIMEOUT=", "UNIT_TAGS=capture", "UNIT_UNTAGGED="+untagged, "RECORDED="+filepath.Join(dir, "recorded"))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	if _, isExit := err.(*exec.ExitError); err != nil && !isExit {
		t.Fatal(err)
	}
	if _, statErr := os.Stat(filepath.Join(dir, "coverage.out")); statErr != nil {
		t.Fatalf("no coverage: %v\n%s", err, stderr.String())
	}
	return string(out), dir, err != nil
}

// The quality report compares the head, whose tests run with the corpus's build tag, with a base that runs without it.
// A package whose files differ with the tag is listed and covered without it, or its untagged tests read as removed and
// the tagged files' statements as lost coverage; what the tagged build records is still written.
func TestTheUntaggedPackageIsListedAndCoveredWithoutTheTag(t *testing.T) {
	events, dir, failed := runShard(t, untaggedModule(t, ""), "internal/other internal/a")
	if failed {
		t.Fatalf("the run failed:\n%s", events)
	}
	if got := strings.Join(readLines(t, filepath.Join(dir, "all-tests.txt")), " "); got != "internal/a:TestBoth internal/a:TestWithoutCapture" {
		t.Errorf("listed %q", got)
	}
	profile := strings.Join(readLines(t, filepath.Join(dir, "coverage.out")), "\n")
	if strings.Contains(profile, "/on.go:") || !strings.Contains(profile, "/a.go:") {
		t.Errorf("coverage is not the untagged build's:\n%s", profile)
	}
	if strings.Contains(events, "TestCapture") || strings.Count(events, `"Action":"pass","Package":"example.test/m/internal/a","Test":"TestBoth"`) != 1 {
		t.Errorf("the events are not one untagged run's:\n%s", events)
	}
	if _, err := os.Stat(filepath.Join(dir, "recorded")); err != nil {
		t.Errorf("the tagged build recorded nothing: %v", err)
	}
	// A package not named keeps the tag for everything.
	_, dir, _ = runShard(t, untaggedModule(t, ""), "internal/other")
	if got := strings.Join(readLines(t, filepath.Join(dir, "all-tests.txt")), " "); got != "internal/a:TestBoth internal/a:TestCapture" {
		t.Errorf("listed %q without the setting", got)
	}
}

func TestAFailureOfTheTaggedRunIsReported(t *testing.T) {
	events, _, failed := runShard(t, untaggedModule(t, `t.Fatal("broken recorder")`), "internal/a")
	if !failed || !strings.Contains(events, "broken recorder") || !strings.Contains(events, `"Test":"TestWithoutCapture"`) {
		t.Errorf("failed=%v events:\n%s", failed, events)
	}
}

// The report's head shards name every split package that has a file for one build only.
func TestTheQualityReportNamesThePackagesThatDifferWithTheTag(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join(repoRoot, ".github/workflows/pr-quality-report.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	m := regexp.MustCompile(`(?m)^ +UNIT_UNTAGGED: (.+)$`).FindStringSubmatch(string(raw))
	if m == nil {
		t.Fatal("the quality report names no package to measure without the tag")
	}
	named := " " + m[1] + " "
	for _, dir := range []string{"internal/proxy", "internal/querycorpus"} {
		files, err := filepath.Glob(filepath.Join(repoRoot, dir, "*.go"))
		if err != nil || len(files) == 0 {
			t.Fatalf("%s: %v", dir, err)
		}
		for _, f := range files {
			src, err := os.ReadFile(f)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.Contains(src, []byte("//go:build !corpuscapture")) && !strings.Contains(named, " "+dir+" ") {
				t.Errorf("%s is left out of the tagged build, and %s is not in UNIT_UNTAGGED", f, dir)
			}
		}
	}
}
