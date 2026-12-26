package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// The parity refresh opens its report pull request as a draft while the conformance gate does not pass against the
// run (a cluster no registry case claims), so it cannot be merged before the cases exist: #1859, #2186 and #2480
// were merged with unclaimed clusters and turned main red. The step's own script runs here against stub gh and git
// commands that record what they were asked.

// parityRefreshStubs are the gh and git the step script calls. gh answers the pull request lookups from
// $STUB_STATE (the open pull request's number, empty for none) and $STUB_IS_DRAFT; a create opens number 7. Each
// call is logged on one line, with the newlines of an argument (the pull request body) as spaces.
var parityRefreshStubs = map[string]string{
	"gh": `#!/usr/bin/env bash
{ printf gh; for a in "$@"; do printf ' %s' "${a//$'\n'/ }"; done; echo; } >> "$STUB_LOG"
case "$1 $2" in
  "pr list") cat "$STUB_STATE" ;;
  "pr view") echo "$STUB_IS_DRAFT" ;;
  "pr create") echo 7 > "$STUB_STATE" ;;
esac
exit 0
`,
	"git": `#!/usr/bin/env bash
{ printf git; for a in "$@"; do printf ' %s' "${a//$'\n'/ }"; done; echo; } >> "$STUB_LOG"
case "$1" in
  status) echo " M conformance/registry/generated/parity-discovery.json" ;;
  rev-parse) echo 0123456789abcdef ;;
esac
exit 0
`,
}

func TestParityRefreshDraftsAPullRequestTheGateDoesNotPass(t *testing.T) {
	for _, tool := range []string{"bash", "jq"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is not installed", tool)
		}
	}
	jobs, _ := loadJobs(t, "parity-refresh.yaml")
	var script string
	for _, s := range jobs["refresh"].Steps {
		if s.Name == "Open or update the parity report PR" {
			script = s.Run
		}
	}
	if script == "" {
		t.Fatal(`parity-refresh.yaml: job refresh has no step "Open or update the parity report PR"`)
	}
	for _, tc := range []struct {
		name    string
		result  string // result.json; empty writes none
		open    string // the open pull request's number, empty for none
		isDraft string
		want    []string // gh calls that must be made
		never   []string // gh calls that must not be made
	}{
		{name: "new, the gate fails", result: `{"conformance_ok": false}`,
			want: []string{"gh pr create", "--draft"}, never: []string{"gh pr ready"}},
		{name: "new, the gate passes", result: `{"conformance_ok": true}`,
			want: []string{"gh pr create"}, never: []string{"--draft", "gh pr ready"}},
		{name: "new, no result", result: "",
			want: []string{"gh pr create", "--draft"}},
		{name: "open and ready, the gate fails", result: `{"conformance_ok": false}`, open: "12", isDraft: "false",
			want: []string{"gh pr edit 12", "gh pr ready 12 --repo owner/repo --undo"}, never: []string{"gh pr create"}},
		{name: "open draft, the gate passes", result: `{"conformance_ok": true}`, open: "12", isDraft: "true",
			want: []string{"gh pr ready 12 --repo owner/repo\n"}, never: []string{"--undo", "gh pr create"}},
		{name: "open draft, the gate fails", result: `{"conformance_ok": false}`, open: "12", isDraft: "true",
			never: []string{"gh pr ready", "gh pr create"}},
		{name: "open and ready, the gate passes", result: `{"conformance_ok": true}`, open: "12", isDraft: "false",
			never: []string{"gh pr ready", "gh pr create"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			bin := filepath.Join(dir, "bin")
			out := filepath.Join(dir, "out")
			for _, d := range []string{bin, out} {
				if err := os.MkdirAll(d, 0o750); err != nil {
					t.Fatal(err)
				}
			}
			for name, body := range parityRefreshStubs {
				if err := os.WriteFile(filepath.Join(bin, name), []byte(body), 0o700); err != nil { // #nosec G306 -- a stub the test runs
					t.Fatal(err)
				}
			}
			files := map[string]string{
				filepath.Join(out, "summary.md"):    "## run\n",
				filepath.Join(dir, "state"):         tc.open + "\n",
				filepath.Join(dir, "script.sh"):     script,
				filepath.Join(dir, "github-output"): "",
			}
			if tc.result != "" {
				files[filepath.Join(out, "result.json")] = tc.result
			}
			for p, body := range files {
				if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cmd := exec.Command("bash", "-e", filepath.Join(dir, "script.sh")) // #nosec G204 -- the workflow step under test
			cmd.Dir = dir
			cmd.Env = append(os.Environ(),
				"PATH="+bin+string(os.PathListSeparator)+os.Getenv("PATH"),
				"OUT="+out, "BRANCH=bench/parity-refresh", "GITHUB_REPOSITORY=owner/repo",
				"GITHUB_OUTPUT="+filepath.Join(dir, "github-output"), "GITHUB_SERVER_URL=https://github.example",
				"GITHUB_RUN_ID=1", "GH_TOKEN=x", "PUSH_TOKEN=x",
				"STUB_LOG="+filepath.Join(dir, "log"), "STUB_STATE="+filepath.Join(dir, "state"), "STUB_IS_DRAFT="+tc.isDraft)
			if b, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("the step failed: %v\n%s", err, b)
			}
			logged, err := os.ReadFile(filepath.Join(dir, "log"))
			if err != nil {
				t.Fatal(err)
			}
			var gh strings.Builder
			for _, line := range strings.SplitAfter(string(logged), "\n") {
				if strings.HasPrefix(line, "gh pr ") {
					gh.WriteString(line)
				}
			}
			calls := gh.String()
			for _, w := range tc.want {
				if !strings.Contains(calls, w) {
					t.Errorf("no gh call with %q; gh pr calls:\n%s", w, calls)
				}
			}
			for _, n := range tc.never {
				if strings.Contains(calls, n) {
					t.Errorf("a gh call with %q; gh pr calls:\n%s", n, calls)
				}
			}
			output, _ := os.ReadFile(filepath.Join(dir, "github-output"))
			wantNumber := "number=7\n"
			if tc.open != "" {
				wantNumber = "number=" + tc.open + "\n"
			}
			if string(output) != wantNumber {
				t.Errorf("step output %q, want %q", output, wantNumber)
			}
		})
	}
}
