//go:build !race

package main

import (
	"encoding/json"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"testing"
)

// race_sensitive_tests.sh: every test of a file that reads the race detector's state is run once without it.

var (
	raceTestFunc = regexp.MustCompile(`(?m)^func (Test[A-Za-z0-9_]+)`)
	raceGoCall   = regexp.MustCompile(`^go test \./(\S+) -count=1 -json -run \^\((.*)\)\$$`)
)

const fakeGoTest = `#!/bin/bash
echo "go $*" >> "$STUB_LOG"
pkg="$2"
echo "{\"Action\":\"pass\",\"Package\":\"p/${pkg#./}\",\"Test\":\"TestStub\",\"Elapsed\":0.01}"
if [ -n "${STUB_FAIL_PKG:-}" ] && [ "$pkg" = "$STUB_FAIL_PKG" ]; then
  echo "{\"Action\":\"fail\",\"Package\":\"p/${pkg#./}\",\"Test\":\"TestBroken\"}"
  exit 1
fi
`

func sortedSet(names []string) []string {
	slices.Sort(names)
	return slices.Compact(names)
}

var raceNames = []string{"raceDetectorEnabled", "skipSimulationUnderRace", "requireBoundedAlloc"}

// findRaceSensitiveTests maps a directory to the tests of its files that use the names, found independently of the
// script. The sources are read once for all the tests that ask.
var findRaceSensitiveTests = sync.OnceValues(func() (map[string][]string, error) {
	found := map[string][]string{}
	err := filepath.WalkDir("../../internal", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return err
		}
		raw, err := os.ReadFile(path) // #nosec G304 -- the repository's own test sources
		if err != nil {
			return err
		}
		text := string(raw)
		if !slices.ContainsFunc(raceNames, func(name string) bool { return strings.Contains(text, name) }) {
			return nil
		}
		dir := filepath.ToSlash(strings.TrimPrefix(filepath.Dir(path), filepath.FromSlash("../../")))
		for _, m := range raceTestFunc.FindAllStringSubmatch(text, -1) {
			found[dir] = append(found[dir], m[1])
		}
		return nil
	})
	for dir := range found {
		found[dir] = sortedSet(found[dir])
	}
	return found, err
})

func raceSensitiveTests(t *testing.T) map[string][]string {
	t.Helper()
	found, err := findRaceSensitiveTests()
	if err != nil {
		t.Fatal(err)
	}
	return found
}

type raceRun struct {
	dir, log, out string
}

func newRaceRun(t *testing.T) *raceRun {
	t.Helper()
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is not installed")
	}
	dir := t.TempDir()
	writeStub(t, filepath.Join(dir, "bin", "go"), fakeGoTest)
	return &raceRun{dir: dir, log: filepath.Join(dir, "calls.log"), out: filepath.Join(dir, "out.json")}
}

func (r *raceRun) run(t *testing.T, env ...string) scriptRun {
	t.Helper()
	writeText(t, r.log, "")
	full := append(os.Environ(),
		"PATH="+filepath.Join(r.dir, "bin")+string(os.PathListSeparator)+os.Getenv("PATH"), "STUB_LOG="+r.log)
	return runBash(t, r.dir, append(full, env...), filepath.Join(scriptRepo(t), "scripts/ci/race_sensitive_tests.sh"), r.out)
}

// calls maps a directory to the tests the script asked go to run there.
func (r *raceRun) calls(t *testing.T) map[string][]string {
	t.Helper()
	calls := map[string][]string{}
	for _, line := range nonEmptyLines(t, r.log) {
		m := raceGoCall.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("go call %q", line)
		}
		calls[m[1]] = sortedSet(strings.Split(m[2], "|"))
	}
	return calls
}

func wantSameTests(t *testing.T, got, want map[string][]string) {
	t.Helper()
	for dir, tests := range want {
		if !slices.Equal(got[dir], tests) {
			t.Errorf("%s: runs %v, want %v", dir, got[dir], tests)
		}
	}
	for dir := range got {
		if _, ok := want[dir]; !ok {
			t.Errorf("%s: run, but no test there uses the names", dir)
		}
	}
}

func TestRaceSensitiveTestsRunOncePerDirectoryWithEveryTestOfTheFiles(t *testing.T) {
	t.Parallel()
	r := newRaceRun(t)
	wantCode(t, r.run(t), 0)
	want := raceSensitiveTests(t)
	wantSameTests(t, r.calls(t), want)
	// the ones this exists for
	for dir, name := range map[string]string{
		"internal/proxy": "TestMetadataScanSim_LimitConverges",
		"internal/cache": "TestDecodePeerResponseBodyRejectsOversizedZstdWindow",
	} {
		if !slices.Contains(want[dir], name) {
			t.Errorf("%s is not found in %s", name, dir)
		}
	}
	if !slices.Contains(want["internal/proxy"], "TestBufferedBackendReads_ErrorBodiesAreBounded") {
		t.Error("TestBufferedBackendReads_ErrorBodiesAreBounded is not found")
	}
}

func TestRaceSensitiveTestsWriteTheEventsOfEveryPackage(t *testing.T) {
	t.Parallel()
	r := newRaceRun(t)
	r.run(t)
	events := nonEmptyLines(t, r.out)
	wantCount(t, "events", events, len(raceSensitiveTests(t)))
	for _, line := range events {
		var event struct{ Action string }
		if err := json.Unmarshal([]byte(line), &event); err != nil || event.Action != "pass" {
			t.Errorf("event %q: %v", line, err)
		}
	}
}

func TestRaceSensitiveTestsFailAfterTheOtherPackagesRan(t *testing.T) {
	t.Parallel()
	r := newRaceRun(t)
	done := r.run(t, "STUB_FAIL_PKG=./internal/cache")
	wantCode(t, done, 1)
	calls, want := r.calls(t), raceSensitiveTests(t)
	for dir := range want {
		if _, ok := calls[dir]; !ok {
			t.Errorf("%s was not run", dir)
		}
	}
	if len(calls) != len(want) {
		t.Errorf("%d directories run, want %d", len(calls), len(want))
	}
	wantContains(t, done.stderr, "TestBroken")
}
