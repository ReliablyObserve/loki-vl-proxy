//go:build !race

package main

import (
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"syscall"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/ciworkflows/stepscript"
)

// The tests of the scripts of scripts/ci run the real script with stand-ins for the tools it calls first on PATH.
// They start processes and read no memory of the proxy, so the race detector builds leave them out; the lint job
// runs them.

// scriptRepo is the repository root the scripts under test are read from.
func scriptRepo(t *testing.T) string {
	t.Helper()
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func readText(t *testing.T, path string) string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func writeText(t *testing.T, path, text string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
		t.Fatal(err)
	}
}

// writeStub writes an executable stand-in. No process is started while the file is open for writing: a child of a
// parallel test would otherwise hold that descriptor and running the stub would fail with "text file busy".
func writeStub(t *testing.T, path, body string) {
	t.Helper()
	syscall.ForkLock.RLock()
	defer syscall.ForkLock.RUnlock()
	writeText(t, path, body)
	if err := os.Chmod(path, 0o700); err != nil { // #nosec G302 -- the stand-in must be executable
		t.Fatal(err)
	}
}

type scriptRun struct {
	code           int
	stdout, stderr string
}

func (r scriptRun) both() string { return r.stdout + r.stderr }

// runBash runs bash with args in dir with exactly env.
func runBash(t *testing.T, dir string, env []string, args ...string) scriptRun {
	t.Helper()
	code, stdout, stderr, err := stepscript.Bash(dir, env, args...)
	if err != nil {
		t.Fatal(err)
	}
	return scriptRun{code, stdout, stderr}
}

// envList turns a variable map into the form exec takes.
func envList(vars map[string]string) []string {
	env := make([]string, 0, len(vars))
	for k, v := range vars {
		env = append(env, k+"="+v)
	}
	return env
}

// withVars is base with over applied; a name in unset is not passed at all.
func withVars(base, over map[string]string, unset ...string) map[string]string {
	vars := map[string]string{}
	for k, v := range base {
		vars[k] = v
	}
	for k, v := range over {
		vars[k] = v
	}
	for _, k := range unset {
		delete(vars, k)
	}
	return vars
}

// nonEmptyLines is the lines of the file at path without the empty ones; a file that does not exist has none.
func nonEmptyLines(t *testing.T, path string) []string {
	t.Helper()
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		t.Fatal(err)
	}
	var lines []string
	for _, line := range strings.Split(string(raw), "\n") {
		if line != "" {
			lines = append(lines, line)
		}
	}
	return lines
}

var stepStart = regexp.MustCompile(`(?m)^      - `)

// namedStep is the text of the one step of workflow with that name.
func namedStep(t *testing.T, workflow, name string) string {
	t.Helper()
	var found []string
	for _, block := range stepStart.Split(readText(t, "../../.github/workflows/"+workflow), -1) {
		if strings.HasPrefix(block, "name: "+name+"\n") {
			found = append(found, block)
		}
	}
	if len(found) != 1 {
		t.Fatalf("%s: %d steps named %q", workflow, len(found), name)
	}
	return found[0]
}

var namedOrUsesStep = regexp.MustCompile(`(?m)^      - (?:name: |uses: )`)

// stepNames lists the steps of workflow in order, by name or by the action they use.
func stepNames(t *testing.T, workflow string) []string {
	t.Helper()
	var names []string
	for _, block := range namedOrUsesStep.Split(readText(t, "../../.github/workflows/"+workflow), -1)[1:] {
		first, _, _ := strings.Cut(block, "\n")
		names = append(names, first)
	}
	return names
}

func wantContains(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if !strings.Contains(text, part) {
			t.Errorf("%q is not in:\n%s", part, text)
		}
	}
}

func wantCode(t *testing.T, r scriptRun, want int) {
	t.Helper()
	if r.code != want {
		t.Fatalf("exit %d, want %d\n%s", r.code, want, r.both())
	}
}

func wantFailure(t *testing.T, r scriptRun) {
	t.Helper()
	if r.code == 0 {
		t.Fatalf("the script succeeded\n%s", r.both())
	}
}
