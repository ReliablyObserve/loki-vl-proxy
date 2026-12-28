package ab

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The harness's Python unit tests start no docker command: one that did created a container on a developer's machine.
// The docker they find here refuses and records the call, so a test that swallows the error is caught too.
func TestPythonTestsStartNoDocker(t *testing.T) {
	bin := t.TempDir()
	calls := filepath.Join(bin, "calls")
	refuse := "#!/bin/sh\necho \"$*\" >> '" + calls + "'\nexit 1\n"
	if err := os.WriteFile(filepath.Join(bin, "docker"), []byte(refuse), 0o755); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command("python3", "-m", "unittest", "discover", "-s", "tests")
	cmd.Env = append(os.Environ(), "PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	out, err := cmd.CombinedOutput()
	if called, readErr := os.ReadFile(calls); readErr == nil {
		t.Errorf("the tests started docker:\n%s", called)
	} else if !os.IsNotExist(readErr) {
		t.Error(readErr)
	}
	if err != nil {
		t.Errorf("%v: %s", err, out[max(0, len(out)-4096):])
	}
	if !strings.Contains(string(out), "\nRan ") {
		t.Errorf("no test ran: %s", out)
	}
}
