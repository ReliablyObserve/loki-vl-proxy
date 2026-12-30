// Package stepscript runs a workflow step's shell script, and the scripts the steps call, for the tests of
// test/ciworkflows. It is no test file, so `go run ./test/fuzzsmoke verify` measures that the fuzz seed runs of that
// package start no process.
package stepscript

import (
	"bytes"
	"errors"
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

// Bash runs bash with args in dir with exactly env, and returns the exit status and the two streams. A script that
// fails is no error; bash that could not be run is.
func Bash(dir string, env []string, args ...string) (code int, stdout, stderr string, err error) {
	cmd := exec.Command("bash", args...) // #nosec G204 -- test support: a committed script
	cmd.Dir, cmd.Env = dir, env
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	var exit *exec.ExitError
	if err := cmd.Run(); err != nil && !errors.As(err, &exit) {
		return 0, "", "", err
	}
	return cmd.ProcessState.ExitCode(), out.String(), errOut.String(), nil
}

// Tar writes the files of dir into a new tar archive.
func Tar(archive, dir string) ([]byte, error) {
	return exec.Command("tar", "-cf", archive, "-C", dir, ".").CombinedOutput() // #nosec G204 -- test paths
}
