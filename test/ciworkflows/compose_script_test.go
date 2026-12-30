//go:build !race

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

const composeRegistryCase = "conformance/registry/cases/semantics/composed-parser-count-rate-bytes-vector-fold-values.yaml"

var (
	composeStacks    = regexp.MustCompile(`(?ms)^STACKS=\(\n(.*?)^\)`)
	composeStackLine = regexp.MustCompile(`^\s*"([^"]*)"`)
)

// composeValidation runs a copy of validate_compose.sh over a tree of placeholder stacks, with stand-ins for git
// (the tracked files) and docker.
type composeValidation struct {
	root, script, tracked, calls string
	stacks                       []string
}

func newComposeValidation(t *testing.T) *composeValidation {
	t.Helper()
	root := t.TempDir()
	v := &composeValidation{
		root:    root,
		script:  filepath.Join(root, "scripts", "ci", "validate_compose.sh"),
		tracked: filepath.Join(root, "tracked.txt"),
		calls:   filepath.Join(root, "docker-calls.txt"),
	}
	source := readText(t, "../../scripts/ci/validate_compose.sh")
	writeText(t, v.script, source)
	block := composeStacks.FindStringSubmatch(source)
	if block == nil {
		t.Fatal("no STACKS list")
	}
	for _, line := range strings.Split(block[1], "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		m := composeStackLine.FindStringSubmatch(line)
		if m == nil {
			t.Fatalf("stack line %q is not one quoted string", line)
		}
		v.stacks = append(v.stacks, m[1])
	}
	for _, stack := range v.stacks {
		for _, name := range strings.Fields(stack) {
			writeText(t, filepath.Join(root, name), "services: {}\n")
		}
	}
	writeStub(t, filepath.Join(root, "bin", "git"), "#!/bin/sh\ncat \"$TRACKED_FIXTURE\"\n")
	writeStub(t, filepath.Join(root, "bin", "docker"), "#!/bin/sh\nprintf \"%s\\n\" \"$*\" >> \"$DOCKER_CALLS\"\nexit \"${DOCKER_EXIT:-0}\"\n")
	return v
}

func (v *composeValidation) run(t *testing.T, tracked []string, env ...string) scriptRun {
	t.Helper()
	writeText(t, v.tracked, strings.Join(tracked, "\n")+"\n")
	if err := os.Remove(v.calls); err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
	full := append(os.Environ(),
		"PATH="+filepath.Join(v.root, "bin")+string(os.PathListSeparator)+os.Getenv("PATH"),
		"TRACKED_FIXTURE="+v.tracked, "DOCKER_CALLS="+v.calls)
	return runBash(t, v.root, append(full, env...), v.script)
}

func TestValidateComposeTakesARegistryCaseForNoComposeFile(t *testing.T) {
	t.Parallel()
	v := newComposeValidation(t)
	if info, err := os.Stat("../../" + composeRegistryCase); err != nil || !info.Mode().IsRegular() {
		t.Fatalf("%s: %v", composeRegistryCase, err)
	}
	wantCode(t, v.run(t, []string{"docker-compose.yml", composeRegistryCase}), 0)
	calls := nonEmptyLines(t, v.calls)
	wantCount(t, "docker calls", calls, len(v.stacks))
	for _, call := range calls {
		if !strings.HasPrefix(call, "compose -f ") || !strings.HasSuffix(call, " config -q") {
			t.Errorf("docker %q", call)
		}
	}
}

func TestValidateComposeTakesSimilarNamesForNoComposeFile(t *testing.T) {
	t.Parallel()
	wantCode(t, newComposeValidation(t).run(t, []string{
		"docs/composed.yaml", "docs/composeguide.yml", "docs/docker-composed-parser.yaml",
		"compose-fixtures/ordinary.yaml", "nested/compose/.yaml",
	}), 0)
}

func TestValidateComposeFailsOnAnUnlistedComposeNameBeforeDocker(t *testing.T) {
	t.Parallel()
	v := newComposeValidation(t)
	for _, name := range []string{
		"new/compose.yml", "new/compose.yaml", "new/docker-compose.yml",
		"new/docker-compose.yaml", "new/compose.review.yml", "new/compose-review.yaml",
		"new/docker-compose.review.yml", "new/docker-compose-review.yaml",
	} {
		r := v.run(t, []string{name})
		wantFailure(t, r)
		wantContains(t, r.stdout, "file="+name+"::tracked compose file is not listed")
		if _, err := os.Stat(v.calls); !os.IsNotExist(err) {
			t.Errorf("%s: an unlisted compose file must fail before docker runs: %v", name, err)
		}
	}
}

func TestValidateComposeFailsOnAnInvalidListedStack(t *testing.T) {
	t.Parallel()
	v := newComposeValidation(t)
	r := v.run(t, []string{"docker-compose.yml"}, "DOCKER_EXIT=1")
	wantFailure(t, r)
	wantContains(t, r.stdout, "docker compose config failed")
	wantCount(t, "docker calls", nonEmptyLines(t, v.calls), len(v.stacks))
}
