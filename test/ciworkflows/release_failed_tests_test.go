package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/ciworkflows/stepscript"
)

// The go of a failing release validation: a passing test that logs more lines than the step used to print, and then
// the failing test's own message.
const failingValidationGo = `#!/usr/bin/env bash
for i in $(seq 80); do
  echo '{"Action":"output","Package":"p","Test":"TestTalks","Output":"    talks_test.go:1: noise\n"}'
done
echo '{"Action":"pass","Package":"p","Test":"TestTalks"}'
echo '{"Action":"output","Package":"p","Test":"TestBroken","Output":"    broken_test.go:7: got 1, want 2\n"}'
echo '{"Action":"output","Package":"p","Test":"TestBroken","Output":"--- FAIL: TestBroken (0.00s)\n"}'
echo '{"Action":"fail","Package":"p","Test":"TestBroken"}'
echo '{"Action":"fail","Package":"p"}'
echo "exit status 1" >&2
exit 1
`

// Eleven release runs of December 2026 failed in their tests, and their logs showed only what passing tests had logged.
func TestReleaseValidationShowsTheFailedTests(t *testing.T) {
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skip("bash is not installed")
	}
	jobs, _ := loadJobs(t, "auto-release.yaml")
	_, script := jobs["validate-release"].step(t, "Run release validation tests and collect metrics")
	dir := t.TempDir()
	// python3 stands for the printer, which has its own tests (scripts/ci/tests/test_failing_test_output.py).
	for name, body := range map[string]string{
		"go":      failingValidationGo,
		"python3": "#!/usr/bin/env bash\necho \"called: $*\"\ngrep -c TestBroken \"$2\"\n",
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	output := filepath.Join(dir, "output")
	out, err := stepscript.Run(dir, script, "PATH="+dir+string(os.PathListSeparator)+os.Getenv("PATH"), "GITHUB_OUTPUT="+output)
	if err == nil {
		t.Error("the step passed although a test failed")
	}
	if _, err := os.Stat(output); !os.IsNotExist(err) {
		t.Errorf("a failed validation wrote release metrics (%v)", err)
	}
	log := string(out)
	for _, want := range []string{"called: scripts/ci/failing_test_output.py test-results.json\n3\n", "exit status 1"} {
		if !strings.Contains(log, want) {
			t.Errorf("the log lacks %q", want)
		}
	}
	if strings.Contains(log, "noise") {
		t.Error("the log shows what a passing test wrote")
	}
	if t.Failed() {
		t.Log(log)
	}
}
