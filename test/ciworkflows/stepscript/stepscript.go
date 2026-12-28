// Package stepscript runs a workflow step's shell script for the tests of test/ciworkflows. It is no test file, so
// `go run ./test/fuzzsmoke verify` measures that the fuzz seed runs of that package start no process.
package stepscript

import (
	"os"
	"os/exec"
	"path/filepath"
)

// Run runs script in dir as a workflow runs a step (bash -e), with env added to the environment, and returns what it
// wrote.
func Run(dir, script string, env ...string) ([]byte, error) {
	path := filepath.Join(dir, "script.sh")
	if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
		return nil, err
	}
	cmd := exec.Command("bash", "-e", path) // #nosec G204 -- test support: the script of a committed workflow step
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), env...)
	return cmd.CombinedOutput()
}
