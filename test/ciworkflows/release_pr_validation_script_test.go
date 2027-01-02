//go:build !race

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// Ported from scripts/ci/tests/test_release_pr_validation.py: the scope check of release-pr-validation.yaml, the
// step's own text run by bash with a stand-in for the gh CLI that answers from files. Each subtest has the name of
// the Python test it replaces, without "test_".

const releaseValidationWorkflow = "../../.github/workflows/release-pr-validation.yaml"

// fakeScopeGh serves recorded GitHub API answers from FAKE_DIR: pr.json, files.json, commits.json, tags.json and
// contents/<path>. A --jq filter is applied with jq, as the real gh does.
const fakeScopeGh = `#!/bin/sh
route=
for a in "$@"; do
  case "$a" in repos/*) route=$a; break ;; esac
done
[ -n "$route" ] || { echo "gh: no route" >&2; exit 1; }
case "$route" in
  */files) path=files.json ;;
  */commits) path=commits.json ;;
  */git/matching-refs/*) path=tags.json ;;
  */contents/*) path=${route#*/contents/}; path=contents/${path%%\?*} ;;
  *) path=pr.json ;;
esac
full=$FAKE_DIR/$path
[ -e "$full" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
filter=
for a in "$@"; do
  if [ -n "$filter" ]; then exec jq -r "$a" "$full"; fi
  if [ "$a" = --jq ]; then filter=1; fi
done
exec cat "$full"
`

const (
	scopeChart         = "apiVersion: v2\nversion: 1.2.3\nappVersion: \"1.2.3\"\n"
	scopeChangelog     = "# Changelog\n\n## [Unreleased]\n\n## [1.2.3] - 2026-10-21\n\n- thing\n"
	scopeObservability = "example: {\"service.version\": \"1.2.3\"}\n"
	scopeBot           = "reliablyobserve-bot"
)

var (
	scopeMetaFiles  = []string{"CHANGELOG.md", "README.md", "docs/observability.md", "charts/loki-vl-proxy/Chart.yaml"}
	scopeDailyFiles = []string{
		"conformance/registry/generated/verification/summary.json",
		"conformance/registry/generated/verification/cases.json",
		"conformance/registry/generated/verification/workflow-runs.json",
		"bench/ab/history/daily-smoke/control.jsonl",
		"docs/ci-workflows.md",
		"README.md",
		"docs/KNOWN_ISSUES.md",
		"conformance/reports/verification.md",
		"website/src/data/verification.json",
	}
	scopePerfFiles = []string{
		"bench/ab/results/daily-2026-10-21.json",
		"bench/ab/history/trend.md",
		"conformance/registry/generated/perf-evidence.json",
		"conformance/reports/performance.md",
		"conformance/reports/gaps.md",
	}
)

// scopeCheckScript is the run: text of the scope-check step, read as text: bash gets the step's own bytes.
func scopeCheckScript(t *testing.T) string {
	t.Helper()
	lines := strings.Split(strings.TrimSuffix(readText(t, releaseValidationWorkflow), "\n"), "\n")
	start := slices.Index(lines, "      - name: Check the pull request scope")
	if start < 0 {
		t.Fatal("no scope-check step")
	}
	run := slices.Index(lines[start:], "        run: |")
	if run < 0 {
		t.Fatal("the scope-check step runs no script")
	}
	var body []string
	for _, line := range lines[start+run+1:] {
		if strings.TrimSpace(line) != "" && !strings.HasPrefix(line, strings.Repeat(" ", 10)) {
			break
		}
		body = append(body, line[min(10, len(line)):])
	}
	return strings.Join(body, "\n")
}

// scopePR is the pull request the gh stand-in answers with; an empty headRepo is a deleted fork.
type scopePR struct{ headRef, author, headRepo, baseRef string }

func botPR(headRef string) scopePR { return scopePR{headRef, scopeBot, "acme/repo", "main"} }

func (p scopePR) by(author string) scopePR { p.author = author; return p }

func (p scopePR) json() string {
	repo := "null"
	if p.headRepo != "" {
		repo = `{"full_name": ` + pyjson.Quote(p.headRepo) + `}`
	}
	return `{"head": {"ref": ` + pyjson.Quote(p.headRef) + `, "sha": "headsha", "repo": ` + repo +
		`}, "base": {"ref": ` + pyjson.Quote(p.baseRef) + `}, "user": {"login": ` + pyjson.Quote(p.author) + `}}`
}

// scopeFiles is the changed-file list; renamed, when given, is the new and the old name of one more file.
func scopeFiles(names []string, renamed ...string) string {
	var out []string
	for _, n := range names {
		out = append(out, `{"filename": `+pyjson.Quote(n)+`}`)
	}
	if len(renamed) == 2 {
		out = append(out, `{"filename": `+pyjson.Quote(renamed[0])+`, "previous_filename": `+pyjson.Quote(renamed[1])+`}`)
	}
	return "[" + strings.Join(out, ", ") + "]"
}

func scopeCommits(verified ...bool) string {
	var out []string
	for i, v := range verified {
		out = append(out, `{"sha": "c`+strconv.Itoa(i)+`", "commit": {"verification": {"verified": `+strconv.FormatBool(v)+`}}}`)
	}
	return "[" + strings.Join(out, ", ") + "]"
}

// scopeCall is one run of the check. files and commits that are empty are not written, so a read of them fails.
type scopeCall struct {
	pr             scopePR
	files, commits string
	contents       map[string]string
	number         string
	tags           []string
}

// metadataContents is the three files read at the head, with path set to text.
func metadataContents(over ...string) map[string]string {
	contents := map[string]string{
		"charts/loki-vl-proxy/Chart.yaml": scopeChart,
		"CHANGELOG.md":                    scopeChangelog,
		"docs/observability.md":           scopeObservability,
	}
	for i := 0; i+1 < len(over); i += 2 {
		contents[over[i]] = over[i+1]
	}
	return contents
}

// metadataCall is a good release metadata pull request.
func metadataCall() scopeCall {
	return scopeCall{pr: botPR("release/metadata-v1.2.3"), files: scopeFiles(scopeMetaFiles),
		commits: scopeCommits(true), contents: metadataContents()}
}

func (c scopeCall) with(edit func(*scopeCall)) scopeCall {
	edit(&c)
	return c
}

// run runs the step's script as one call of the workflow would.
func (c scopeCall) run(t *testing.T, script string) scriptRun {
	t.Helper()
	dir := t.TempDir()
	writeStub(t, filepath.Join(dir, "bin", "gh"), fakeScopeGh)
	writeText(t, filepath.Join(dir, "pr.json"), c.pr.json())
	tags := c.tags
	if tags == nil {
		tags = []string{"1.2.3"}
	}
	refs := make([]string, len(tags))
	for i, tag := range tags {
		refs[i] = `{"ref": ` + pyjson.Quote("refs/tags/v"+tag) + `}`
	}
	writeText(t, filepath.Join(dir, "tags.json"), "["+strings.Join(refs, ", ")+"]")
	if c.files != "" {
		writeText(t, filepath.Join(dir, "files.json"), c.files)
	}
	if c.commits != "" {
		writeText(t, filepath.Join(dir, "commits.json"), c.commits)
	}
	for path, text := range c.contents {
		writeText(t, filepath.Join(dir, "contents", path), text)
	}
	number := c.number
	if number == "" {
		number = "7"
	}
	env := append(os.Environ(),
		"PATH="+filepath.Join(dir, "bin")+":"+os.Getenv("PATH"),
		"FAKE_DIR="+dir,
		"REPO=acme/repo",
		"PR_NUMBER="+number,
		"ALLOWED_AUTHORS="+scopeBot+" szibis",
		"GH_TOKEN=unused",
	)
	return runBash(t, scriptRepo(t), env, "-c", script)
}

func TestReleasePRScopeCheck(t *testing.T) {
	t.Parallel()
	script := scopeCheckScript(t)
	chart := func(version, appVersion string) string {
		return "version: " + version + "\nappVersion: \"" + appVersion + "\"\n"
	}
	withChart := func(c *scopeCall, version, appVersion string) {
		c.contents = metadataContents("charts/loki-vl-proxy/Chart.yaml", chart(version, appVersion))
	}
	observability := func(text string) func(*scopeCall) {
		return func(c *scopeCall) { c.contents = metadataContents("docs/observability.md", text) }
	}
	perf := func(extra ...string) scopeCall {
		return scopeCall{pr: botPR("bench/daily-perf"), files: scopeFiles(slices.Concat(scopePerfFiles, extra)),
			commits: scopeCommits(false)}
	}
	report := func(extra ...string) scopeCall {
		return scopeCall{pr: botPR("bench/daily-report"), files: scopeFiles(slices.Concat(scopeDailyFiles, extra)),
			commits: scopeCommits(false)}
	}
	const registryCase = "conformance/registry/cases/semantics/x.yaml"

	// pass: the check succeeds and says every one of says. fail: it fails and says every one of says.
	type want struct {
		call scopeCall
		pass bool
		says []string
	}
	pass := func(c scopeCall, says ...string) want { return want{c, true, says} }
	fail := func(c scopeCall, says ...string) want { return want{c, false, says} }

	for name, runs := range map[string][]want{
		"good_metadata_pull_request_passes":        {pass(metadataCall(), "in scope")},
		"owner_may_open_the_metadata_pull_request": {pass(metadataCall().with(func(c *scopeCall) { c.pr = c.pr.by("szibis") }))},
		"metadata_pull_request_touching_internal_fails": {fail(metadataCall().with(func(c *scopeCall) {
			c.files = scopeFiles(slices.Concat(scopeMetaFiles, []string{"internal/proxy/handler.go"}))
		}), "internal/proxy/handler.go")},
		"metadata_rename_out_of_another_directory_fails": {fail(metadataCall().with(func(c *scopeCall) {
			c.files = scopeFiles(scopeMetaFiles, "CHANGELOG.md", "internal/secret.go")
		}), "internal/secret.go")},
		"unsigned_metadata_commit_fails": {fail(metadataCall().with(func(c *scopeCall) { c.commits = scopeCommits(true, false) }), "verified signature")},
		"wrong_chart_version_fails":      {fail(metadataCall().with(func(c *scopeCall) { withChart(c, "1.2.2", "1.2.2") }), "Chart.yaml version")},
		// The metadata for an older tag, merged after a newer one, keeps the chart on the newest release.
		"chart_on_the_newest_release_passes_for_an_older_branch_version": {pass(metadataCall().with(func(c *scopeCall) {
			c.tags = []string{"1.2.3", "1.2.4"}
			withChart(c, "1.2.4", "1.2.4")
		}))},
		"chart_ahead_of_every_release_fails": {fail(metadataCall().with(func(c *scopeCall) { withChart(c, "9.9.9", "9.9.9") }), "newest release")},
		"chart_between_the_branch_version_and_the_newest_release_fails": {fail(metadataCall().with(func(c *scopeCall) {
			c.tags = []string{"1.2.3", "1.2.5"}
			withChart(c, "1.2.4", "1.2.4")
		}))},
		"chart_app_version_must_match_the_chart_version": {fail(metadataCall().with(func(c *scopeCall) {
			c.tags = []string{"1.2.3", "1.2.4"}
			withChart(c, "1.2.4", "1.2.3")
		}), "Chart.yaml appVersion")},
		"missing_changelog_section_fails": {fail(metadataCall().with(func(c *scopeCall) {
			c.contents = metadataContents("CHANGELOG.md", "## [Unreleased]\n## [1.2.30] - x\n")
		}), "CHANGELOG.md has no")},
		"dots_in_the_version_are_literal":                        {fail(metadataCall().with(func(c *scopeCall) { withChart(c, "1x2x3", "1x2x3") }))},
		"wrong_observability_version_fails":                      {fail(metadataCall().with(observability("{\"service.version\": \"9.9.9\"}\n")), "service.version")},
		"observability_without_a_service_version_example_passes": {pass(metadataCall().with(observability("# Observability\n\nNo version example here.\n")))},
		"observability_example_with_a_stale_version_fails":       {fail(metadataCall().with(observability("example: {\"service.version\":\"1.2.2\"}\n")), "'1.2.2', not 1.2.3")},
		"observability_key_without_a_string_value_fails":         {fail(metadataCall().with(observability("the \"service.version\" attribute\n")))},
		// The shape of the release bot's real pull request: no README or observability change, one verified commit,
		// observability has no example.
		"metadata_pull_request_that_changes_only_changelog_and_chart_passes": {pass(metadataCall().with(func(c *scopeCall) {
			c.files = scopeFiles([]string{"CHANGELOG.md", "charts/loki-vl-proxy/Chart.yaml"})
			c.contents = metadataContents("docs/observability.md", "# Observability\n")
		}))},
		"other_author_fails":                                        {fail(metadataCall().with(func(c *scopeCall) { c.pr = c.pr.by("someone-else") }), "someone-else")},
		"branch_with_a_bad_version_fails":                           {fail(metadataCall().with(func(c *scopeCall) { c.pr = botPR("release/metadata-v1.2") }))},
		"good_daily_pull_request_passes_even_with_unsigned_commits": {pass(perf())},
		"weekly_pull_request_with_the_weekly_trend_passes": {
			pass(perf("conformance/registry/generated/verification/weekly-history.jsonl",
				"conformance/registry/generated/verification/weekly-trend.md")),
			fail(perf("conformance/registry/generated/verification/summary.json")),
		},
		"daily_pull_request_touching_cmd_fails":                            {fail(perf("cmd/proxy/main.go"), "cmd/proxy/main.go")},
		"daily_pull_request_from_another_author_fails":                     {fail(perf().with(func(c *scopeCall) { c.pr = c.pr.by("mallory") }))},
		"good_daily_report_pull_request_passes_even_with_unsigned_commits": {pass(report(), "daily report pull request is in scope")},
		"daily_report_pull_request_touching_a_registry_case_fails":         {fail(report(registryCase), registryCase)},
		"daily_report_pull_request_touching_the_weekly_history_fails":      {fail(report("bench/ab/history/control.jsonl"))},
		// No files.json or commits.json exist: any further API read would fail.
		"unrelated_pull_request_passes_without_reading_anything_else": {pass(scopeCall{pr: botPR("feature/x").by("anyone")}, "nothing to check")},
		"fork_pull_request_with_a_bot_branch_name_passes_at_once": {pass(scopeCall{
			pr: scopePR{"release/metadata-v1.2.3", scopeBot, "fork/repo", "main"}})},
		"deleted_fork_passes_at_once":                 {pass(scopeCall{pr: scopePR{"bench/daily-perf", scopeBot, "", "main"}})},
		"pull_request_to_another_base_passes_at_once": {pass(scopeCall{pr: scopePR{"bench/daily-perf", scopeBot, "acme/repo", "dev"}})},
		"non_numeric_pull_request_number_is_refused":  {fail(scopeCall{pr: botPR("feature/x"), number: "7; rm -rf /"})},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for _, w := range runs {
				r := w.call.run(t, script)
				if w.pass {
					wantCode(t, r, 0)
				} else {
					wantFailure(t, r)
				}
				wantContains(t, r.stdout, w.says...)
			}
		})
	}
}

// The guard runs from main with a token that can read the repository: keep it from ever checking out, running or
// exposing pull request content.
func TestReleasePRValidationWorkflowShape(t *testing.T) {
	t.Parallel()
	text := readText(t, releaseValidationWorkflow)
	matches := func(t *testing.T, pattern string) {
		t.Helper()
		if !regexp.MustCompile(pattern).MatchString(text) {
			t.Errorf("the workflow does not match %q", pattern)
		}
	}
	lacks := func(t *testing.T, where string, parts ...string) {
		t.Helper()
		for _, part := range parts {
			if strings.Contains(where, part) {
				t.Errorf("%q must not be there", part)
			}
		}
	}
	t.Run("triggers", func(t *testing.T) {
		matches(t, `(?m)^  pull_request_target:\n    branches: \[main\]\n`)
		matches(t, `(?m)^  workflow_dispatch:`)
	})
	t.Run("permissions_are_minimal", func(t *testing.T) {
		matches(t, `(?m)^permissions: \{\}$`)
		matches(t, `(?m)^    permissions:\n      contents: read\n      pull-requests: read\n`)
	})
	t.Run("nothing_is_checked_out_or_run_from_the_pull_request", func(t *testing.T) {
		if regexp.MustCompile(`(?m)^\s*(-\s+)?uses:`).MatchString(text) {
			t.Error("the workflow uses an action: no action, so no checkout")
		}
		lacks(t, text, "github.event.pull_request.head", "github.head_ref")
	})
	t.Run("no_secrets_and_no_expression_in_the_script", func(t *testing.T) {
		lacks(t, text, "secrets.")
		lacks(t, scopeCheckScript(t), "${{")
	})
}
