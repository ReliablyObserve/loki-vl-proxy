//go:build !race

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The command lines the workflows write, read from their files: each call, its first word and the words of its
// arguments up to the end of the shell command.
var (
	workflowCall = regexp.MustCompile(`(?m)(?:releasebot"|\./test/releasebot|if ! prepare)[ \t]+((?:prepare|refresh|publish-generated|pending-generated|--version)\b.*)$`)
	shellWord    = regexp.MustCompile(`"[^"]*"|[^\s";|&]+|[;|&]`)
)

func workflowCalls(t *testing.T, name string) (calls [][]string) {
	t.Helper()
	text, err := os.ReadFile(filepath.Join("..", "..", ".github", "workflows", name))
	if err != nil {
		t.Fatal(err)
	}
	for _, found := range workflowCall.FindAllStringSubmatch(regexp.MustCompile(`\\\n\s*`).ReplaceAllString(string(text), " "), -1) {
		var words []string
		// release.yaml calls its shell function, which hands these arguments to prepare.
		if strings.HasPrefix(found[1], "--") {
			words = []string{"prepare"}
		}
		for _, word := range shellWord.FindAllString(found[1], -1) {
			if word == ";" || word == "|" || word == "&" {
				break
			}
			words = append(words, strings.Trim(word, `"`))
		}
		if !strings.Contains(strings.Join(words, " "), "$@") {
			calls = append(calls, words)
		}
	}
	return calls
}

// Go's flags are not argparse: every argument list a workflow writes is read here, and the command then stops at the
// first thing the test leaves out (a token, a file, a readable time), which is not a usage error.
func TestTheWorkflowsCommandLinesAreRead(t *testing.T) {
	if os.Getenv("RELEASEBOT_PYTHON_BASE") != "" {
		t.Skip("the command's own flags")
	}
	missing := filepath.Join(t.TempDir(), "missing")
	values := map[string]string{"VERSION": "1.2.3", "TEST_COUNT": "7", "COVERAGE_PCT": "80.5", "CODE_LINES": "1000",
		"GITHUB_SHA": "abc", "RUN_URL": "https://example.test/run"}
	var seen []string
	for _, workflow := range []string{"auto-release.yaml", "ci.yaml", "regenerate-generated.yaml", "release.yaml"} {
		for _, words := range workflowCalls(t, workflow) {
			command, args := words[0], []string{}
			for _, word := range words[1:] {
				args = append(args, os.Expand(word, func(name string) string {
					if value, ok := values[name]; ok {
						return value
					}
					return filepath.Join(missing, name)
				}))
			}
			seen = append(seen, workflow+" "+command)
			line, says := append([]string{command}, args...), ""
			switch command {
			case "prepare", "refresh":
				line, says = append([]string{"--repo", missing}, line...), "is not set"
			case "publish-generated":
				says = "missing"
			case "pending-generated":
				line, says = append(line, "--now", "yesterday"), "yesterday"
			}
			var out, errOut strings.Builder
			if code := cli(line, nil, &out, &errOut); code != 1 || !strings.Contains(errOut.String(), says) {
				t.Errorf("%s %q: exit %d, stderr %q, want 1 and %q", workflow, words, code, errOut.String(), says)
			}
		}
	}
	equal(t, strings.Join(seen, "\n"), strings.Join([]string{
		"auto-release.yaml prepare", "auto-release.yaml refresh", "auto-release.yaml refresh",
		"ci.yaml pending-generated",
		"regenerate-generated.yaml publish-generated", "regenerate-generated.yaml publish-generated",
		"regenerate-generated.yaml pending-generated",
		"release.yaml prepare",
	}, "\n"))
}
