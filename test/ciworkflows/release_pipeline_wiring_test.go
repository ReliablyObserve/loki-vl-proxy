//go:build !race

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// The release and report workflows: what they run, when, and what a dry run may not do.

func pipelineText(t *testing.T, name string) string {
	t.Helper()
	return readText(t, "../../.github/workflows/"+name)
}

func pipelineHolds(t *testing.T, where, text string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if !strings.Contains(text, part) {
			t.Errorf("%s: %q is missing", where, part)
		}
	}
}

func pipelineLacks(t *testing.T, where, text string, parts ...string) {
	t.Helper()
	for _, part := range parts {
		if strings.Contains(text, part) {
			t.Errorf("%s: %q is there", where, part)
		}
	}
}

// pipelineFrom is text from the first marker on; the marker must be there.
func pipelineFrom(t *testing.T, text, marker string) string {
	t.Helper()
	i := strings.Index(text, marker)
	if i < 0 {
		t.Fatalf("%q is missing", marker)
	}
	return text[i:]
}

// pipelineTo is text up to the first marker; the marker must be there.
func pipelineTo(t *testing.T, text, marker string) string {
	t.Helper()
	i := strings.Index(text, marker)
	if i < 0 {
		t.Fatalf("%q is missing", marker)
	}
	return text[:i]
}

func pipelineOrder(t *testing.T, text, first, then string) {
	t.Helper()
	a, b := strings.Index(text, first), strings.Index(text, then)
	if a < 0 || b < 0 || a >= b {
		t.Errorf("%q (at %d) does not come before %q (at %d)", first, a, then, b)
	}
}

func TestAutoReleaseWiring(t *testing.T) {
	auto := pipelineText(t, "auto-release.yaml")
	t.Run("every push to main runs the release check", func(t *testing.T) {
		// A docs-only or CHANGELOG-only push must still release earlier shipped changes whose own run was cancelled.
		pipelineLacks(t, "auto-release.yaml", auto, "paths-ignore")
	})
	t.Run("the trigger commit message no longer decides anything", func(t *testing.T) {
		pipelineLacks(t, "auto-release.yaml", auto, "HEAD_COMMIT_MSG", "sync release metadata for v[0-9]")
	})
	t.Run("the decision notes and metadata come from the code with tests", func(t *testing.T) {
		pipelineHolds(t, "auto-release.yaml", auto, "scripts/ci/release_plan.py plan",
			`"${RUNNER_TEMP}/releasebot" prepare`, `"${RUNNER_TEMP}/releasebot" refresh`)
		if n := strings.Count(auto, "scripts/ci/changelog_release.py notes"); n != 2 { // prepare and publish
			t.Errorf("%d calls of changelog_release.py notes, want 2", n)
		}
		pipelineLacks(t, "auto-release.yaml", auto, "materialize_unreleased", "sync_release_metadata.sh", "release_metadata.py")
	})
	t.Run("the metadata branch is refreshed on every push", func(t *testing.T) {
		job := pipelineFrom(t, auto, "  refresh-metadata-pr:")
		pipelineHolds(t, "refresh-metadata-pr", job, `releasebot" refresh`, "contents: read")
	})
	t.Run("the metadata refresh waits for the release job of its run", func(t *testing.T) {
		job := pipelineFrom(t, auto, "  refresh-metadata-pr:")
		pipelineHolds(t, "refresh-metadata-pr", job, "needs: [prepare-release, publish-release]", "!cancelled()")
	})
	t.Run("the manual release uses the same metadata command", func(t *testing.T) {
		release := pipelineText(t, "release.yaml")
		pipelineHolds(t, "release.yaml", release, `"${RUNNER_TEMP}/releasebot" prepare`)
		pipelineLacks(t, "release.yaml", release, "sync_release_metadata.sh")
	})
	t.Run("the scripts and commands the workflows call exist", func(t *testing.T) {
		// A tag from before the command was written in Go is released with the script it holds: the one call of a
		// file this tree does not have, and only when the tag's tree has no command.
		const fallback = "            else\n              python3 scripts/ci/release_metadata.py prepare \"$@\"\n            fi\n"
		release := pipelineText(t, "release.yaml")
		pipelineHolds(t, "release.yaml", release, "            if [ -d test/releasebot ]; then\n", fallback)
		if n := strings.Count(release, "release_metadata.py"); n != 1 {
			t.Errorf("release.yaml names release_metadata.py %d times, want the fallback only", n)
		}
		called := regexp.MustCompile(`scripts/ci/[\w.]+|\./test/[\w-]+`)
		for name, text := range map[string]string{"auto-release.yaml": auto, "release.yaml": strings.Replace(release, fallback, "", 1),
			"regenerate-generated.yaml": pipelineText(t, "regenerate-generated.yaml")} {
			for _, path := range called.FindAllString(text, -1) {
				if _, err := os.Stat("../../" + strings.TrimRight(path, ".")); err != nil {
					t.Errorf("%s calls %s: %v", name, path, err)
				}
			}
		}
	})
}

func TestBotBranchWiring(t *testing.T) {
	t.Run("the daily report branch is only ever moved through the api", func(t *testing.T) {
		// git compares a push over an old tip with that tip: when main edited a workflow file in between, a token
		// without the workflow scope is refused. The commit goes to a new temporary ref by push, and the report
		// branch is then moved once through the API, never pushed and never set to main's tip.
		step := pipelineFrom(t, pipelineText(t, "perf-daily.yaml"), "name: Open or update the daily report PR")
		step = pipelineTo(t, step, "name: Arm auto-merge")
		pipelineHolds(t, "the report step", step, `push origin "${TMP_BRANCH}"`, "-X PATCH",
			"-X DELETE") // a branch that cannot be moved is created again
		pipelineLacks(t, "the report step", step, `push origin "$BRANCH"`, "BASE=")
		if regexp.MustCompile(`push [^\n]*(--force|-f )`).MatchString(step) {
			t.Error("the report step force pushes")
		}
		pipelineOrder(t, step, `push origin "${TMP_BRANCH}"`, "-X PATCH")
	})
	t.Run("release workflows never force push", func(t *testing.T) {
		force := regexp.MustCompile(`git[^\n]* push [^\n]*--force`)
		for _, name := range []string{"auto-release.yaml", "release.yaml", "perf-daily.yaml", "parity-refresh.yaml"} {
			if line := force.FindString(pipelineText(t, name)); line != "" {
				t.Errorf("%s: %s", name, line)
			}
		}
	})
	t.Run("the release tests run in ci", func(t *testing.T) {
		pipelineHolds(t, "ci.yaml", pipelineText(t, "ci.yaml"), "scripts.ci.tests.test_changelog_release",
			"scripts.ci.tests.test_release_plan", "scripts.ci.tests.test_release_replay",
			"go test ./test/releasebot -count=1", "go test ./test/ciworkflows -count=1")
	})
}

// GitHub answers GET git/refs/heads/<name> with every ref that starts with <name> when none matches exactly
// (bench/daily-perf "existed" while only bench/daily-perf-next did, and moving it failed with HTTP 422). An
// existence check reads git/ref/heads/<name>, which is exact.
func TestNoWorkflowChecksABranchWithThePrefixMatchingEndpoint(t *testing.T) {
	paths, err := filepath.Glob("../../.github/workflows/*.y*ml")
	if err != nil || len(paths) == 0 {
		t.Fatalf("no workflows: %v", err)
	}
	sort.Strings(paths)
	prefix := regexp.MustCompile(`git/refs/heads/|\$\{REF\}/heads/`)
	for _, path := range paths {
		for number, line := range strings.Split(readText(t, path), "\n") {
			if !strings.Contains(line, "gh api") || strings.Contains(line, " -X ") {
				continue
			}
			if prefix.MatchString(line) {
				t.Errorf("%s:%d: read one branch with git/ref/heads/, not git/refs/heads/: %s",
					filepath.Base(path), number+1, strings.TrimSpace(line))
			}
		}
	}
}

// The weekly differential run (bench/parity) is delivered the way perf-daily's report is: a bot branch moved through
// the API, a pull request, never main. Its schedule keeps off perf-daily's runner window.
func TestParityRefreshWiring(t *testing.T) {
	parity := pipelineText(t, "parity-refresh.yaml")
	job := func(t *testing.T, name string) string {
		t.Helper()
		body := pipelineFrom(t, parity, "\n  "+name+":\n")
		end := len(body)
		for _, other := range []string{"validate", "refresh"} {
			if i := strings.Index(body[1:], "\n  "+other+":\n"); i >= 0 && i+1 < end {
				end = i + 1
			}
		}
		return body[:end]
	}
	t.Run("the schedule is weekly and clear of the perf window", func(t *testing.T) {
		perf := pipelineText(t, "perf-daily.yaml")
		cron := regexp.MustCompile(`cron: "(\d+) (\d+) \* \* (\d)"`)
		start := func(text string) int {
			m := cron.FindStringSubmatch(text)
			if m == nil {
				t.Fatal("the run is not weekly (one weekday)")
			}
			return atoi(t, m[3])*24*60 + atoi(t, m[2])*60 + atoi(t, m[1])
		}
		minutes := func(pattern, text string) int {
			m := regexp.MustCompile(pattern).FindStringSubmatch(text)
			if m == nil {
				t.Fatalf("no %s", pattern)
			}
			return atoi(t, m[1])
		}
		perfMinutes := minutes(`timeout-minutes: (\d+)\n    permissions:\n      contents: write`, perf)
		parityMinutes := minutes(`timeout-minutes: (\d+)`, job(t, "refresh"))
		const week = 7 * 24 * 60
		// On a weekly clock the two runs must not overlap: each starts after the other's longest run ended.
		p, q := start(perf), start(parity)
		if (q-p+week)%week < perfMinutes {
			t.Error("parity-refresh starts before the perf run's longest run ended")
		}
		if (p-q+week)%week < parityMinutes {
			t.Error("the perf run starts before parity-refresh's longest run ended")
		}
	})
	t.Run("the entrypoint is the one the tests and the docs describe", func(t *testing.T) {
		pipelineHolds(t, "refresh", job(t, "refresh"), `python3 bench/parity/refresh.py --out "$OUT" --mode full`)
		pipelineHolds(t, "validate", job(t, "validate"), `python3 bench/parity/refresh.py --out "$OUT" --mode validate`)
		if _, err := os.Stat("../../bench/parity/refresh.py"); err != nil {
			t.Error(err)
		}
	})
	t.Run("a pull request only validates with a read only token", func(t *testing.T) {
		validate := job(t, "validate")
		pipelineHolds(t, "validate", validate, "if: github.event_name == 'pull_request'")
		pipelineHolds(t, "refresh", job(t, "refresh"), "if: github.event_name != 'pull_request'")
		pipelineLacks(t, "validate", validate, "contents: write", "RELEASE_PR_TOKEN", "gh pr create")
		pipelineHolds(t, "parity-refresh.yaml", parity, "pull_request:")
	})
	t.Run("the job holding the bot token restores no cache and checks out main", func(t *testing.T) {
		refresh := job(t, "refresh")
		pipelineHolds(t, "refresh", refresh, "ref: main", "cache: false", "persist-credentials: false", "timeout-minutes: 240")
		pipelineLacks(t, "refresh", refresh, "cache: npm", "actions/cache")
	})
	t.Run("the report branch is only ever moved through the api", func(t *testing.T) {
		refresh := job(t, "refresh")
		step := pipelineTo(t, pipelineFrom(t, refresh, "name: Open or update the parity report PR"), "name: Arm auto-merge")
		pipelineHolds(t, "the report step", step, `push origin "${TMP_BRANCH}"`, "-X PATCH", "-X DELETE",
			"git/ref/heads/${BRANCH}") // the exact ref, not git/refs/heads/<prefix>
		pipelineLacks(t, "the report step", step, `push origin "$BRANCH"`)
		if regexp.MustCompile(`push [^\n]*(--force|-f |main)`).MatchString(step) {
			t.Error("the report step force pushes or pushes main")
		}
		pipelineOrder(t, step, `push origin "${TMP_BRANCH}"`, "-X PATCH")
		pipelineHolds(t, "refresh", refresh, "BRANCH: bench/parity-refresh")
	})
	t.Run("what a refresh commits is a list of the files it may change", func(t *testing.T) {
		refresh := job(t, "refresh")
		pipelineHolds(t, "refresh", refresh, "conformance/registry/cases", "conformance/registry/generated")
		if regexp.MustCompile(`git add (-A|\.|--all)`).MatchString(refresh) {
			t.Error("the refresh adds every file")
		}
	})
	t.Run("the pull request is opened even when the gate needs a case and the job then ends red", func(t *testing.T) {
		refresh := job(t, "refresh")
		pipelineOrder(t, refresh, "name: Open or update the parity report PR", "name: Fail when the registry needs a case")
		pipelineHolds(t, "refresh", refresh, "conformance_ok")
	})
}

// ---- the dry run ------------------------------------------------------------

// Steps that publish something a user or the world can see: a registry login or push, a tag, an attestation, a
// release, the chart's visibility, the metadata branch and its pull request.
var (
	pipelinePublishingUses     = []string{"actions/attest", "softprops/action-gh-release", "docker/login-action"}
	pipelinePublishingCommands = []string{"helm push", "push_release_chart.sh", "helm registry login", "imagetools create",
		"gh api -X PATCH", `releasebot" prepare`, "release_metadata.py prepare", "gh pr create", "gh pr merge", "git push"}
)

const pipelineNotDry = "!inputs.dry_run"

type pipelineStep struct{ name, cond, uses, text string }

// pipelineSteps reads a workflow's steps from the block layout: a step starts at `      - ` and its keys sit at eight
// spaces.
func pipelineSteps(workflow string) (steps []pipelineStep) {
	name := regexp.MustCompile(`(?m)^\s*name: (.+)$`)
	cond := regexp.MustCompile(`(?m)^\s{0,8}if: (.+)$`)
	uses := regexp.MustCompile(`(?m)^\s*(?:- )?uses: (\S+)`)
	for _, block := range regexp.MustCompile(`(?m)^      - `).Split(workflow, -1)[1:] {
		lines := strings.Split("  "+block, "\n")
		step := pipelineStep{name: strings.TrimSpace(lines[0]), text: block}
		if m := name.FindStringSubmatch(strings.Join(lines[:min(3, len(lines))], "\n")); m != nil {
			step.name = strings.TrimSpace(m[1])
		}
		if m := cond.FindStringSubmatch(block); m != nil {
			step.cond = strings.TrimSpace(m[1])
		}
		if m := uses.FindStringSubmatch(strings.TrimSpace(lines[0]) + "\n" + block); m != nil {
			step.uses = m[1]
		}
		steps = append(steps, step)
	}
	return steps
}

func (s pipelineStep) publishes() bool {
	for _, prefix := range pipelinePublishingUses {
		if strings.HasPrefix(s.uses, prefix) {
			return true
		}
	}
	if strings.HasPrefix(s.uses, "docker/build-push-action") && strings.Contains(s.text, "push=true") {
		return true
	}
	_, run, _ := strings.Cut(s.text, "run: |")
	for _, command := range pipelinePublishingCommands {
		if strings.Contains(run, command) {
			return true
		}
	}
	return false
}

func pipelineUnguarded(workflow string) (names []string) {
	for _, s := range pipelineSteps(workflow) {
		if s.publishes() && !strings.Contains(s.cond, pipelineNotDry) {
			names = append(names, s.name)
		}
	}
	return names
}

// pipelineKeyless names the steps that run in a dry run and could sign keylessly (a Rekor upload is a publication):
// every cosign sign of such a step must sit after a dry-run branch that signs with the throwaway key and exits.
func pipelineKeyless(workflow string) (bad []string) {
	signs := regexp.MustCompile(`cosign sign(?:-blob)? `)
	for _, s := range pipelineSteps(workflow) {
		if !signs.MatchString(s.text) || strings.Contains(s.cond, pipelineNotDry) {
			continue
		}
		branch := strings.Index(s.text, `if [ "${DRY_RUN}" = "true" ]; then`)
		dry := ""
		if branch >= 0 {
			if end := strings.Index(s.text[branch:], "\n          fi"); end > 0 {
				dry = s.text[branch : branch+end]
			}
		}
		keylessBefore := branch < 0 || signs.MatchString(s.text[:branch])
		if keylessBefore || !strings.Contains(dry, "--key") || !strings.Contains(dry, "--tlog-upload=false") ||
			!strings.Contains(dry, "exit 0") {
			bad = append(bad, s.name)
		}
	}
	return bad
}

// release.yaml's dry_run runs every step and publishes nothing. A new publishing step without the guard fails here,
// whatever it is called.
func TestReleaseDryRunWiring(t *testing.T) {
	release := pipelineText(t, "release.yaml")
	t.Run("the input is a boolean that defaults to off", func(t *testing.T) {
		block := pipelineTo(t, pipelineFrom(t, release, "      dry_run:"), "permissions:")
		pipelineHolds(t, "dry_run", block, "type: boolean", "default: false")
		pipelineHolds(t, "release.yaml", release, "DRY_RUN: ${{ inputs.dry_run }}")
	})
	t.Run("every publishing step is skipped in a dry run", func(t *testing.T) {
		if names := pipelineUnguarded(release); len(names) != 0 {
			t.Errorf("publishing steps that run in a dry run: %q", names)
		}
		var found []string
		for _, s := range pipelineSteps(release) {
			if s.publishes() {
				found = append(found, s.name)
			}
		}
		// The registry logins, the push, the tags, the chart pushes and visibility, every attestation, the
		// release and the metadata branch and pull request.
		if len(found) < 19 {
			t.Errorf("%d publishing steps found, want at least 19: %q", len(found), found)
		}
	})
	t.Run("no step of a dry run signs keylessly", func(t *testing.T) {
		if names := pipelineKeyless(release); len(names) != 0 {
			t.Errorf("steps that could sign keylessly in a dry run: %q", names)
		}
	})
	t.Run("the dry run builds scans and collects locally", func(t *testing.T) {
		steps := map[string]pipelineStep{}
		for _, s := range pipelineSteps(release) {
			steps[s.name] = s
		}
		step := func(name string) pipelineStep {
			s, ok := steps[name]
			if !ok {
				t.Fatalf("no step %q", name)
			}
			return s
		}
		build := step("Build the Docker image (dry run)")
		if build.cond != "${{ inputs.dry_run }}" {
			t.Errorf("the dry build runs on %q", build.cond)
		}
		pipelineHolds(t, build.name, build.text, "type=oci,dest=", "sbom: true", "provenance: mode=max")
		pipelineLacks(t, build.name, build.text, "push=true")
		pipelineHolds(t, "the scan", step("Scan the pushed image with Trivy").text, "IMAGE_ARCHIVE")
		pipelineHolds(t, "the collection", step("Collect provenance bundles, image SBOMs and digests").text, "oci-archive:")
		check := step("Check the release assets (dry run)")
		if check.cond != "${{ inputs.dry_run }}" {
			t.Errorf("the dry asset check runs on %q", check.cond)
		}
		pipelineHolds(t, check.name, check.text, "cosign verify-blob --key", `rm -f "${DRY_RUN_DIR}/throwaway.key"`)
		keep := step("Keep the dry run's outputs")
		pipelineHolds(t, keep.name, keep.cond, "inputs.dry_run")
		pipelineHolds(t, keep.name, keep.text, "!/tmp/release-dry-run/*.key")
		pipelineHolds(t, "the immutable release", step("Refuse to republish an immutable release").text,
			"a dry run replaces nothing and goes on")
		// A release still refuses every other ref; only a dry run, which publishes nothing, goes on from a branch.
		refs := step("Refuse to publish from other refs").text
		pipelineHolds(t, "the ref check", refs, "releases are published only from main or a v* tag")
		pipelineOrder(t, refs, `if [ "${DRY_RUN}" = "true" ]`, "exit 1")
	})
	t.Run("the detection catches a new publishing step", func(t *testing.T) {
		sample := strings.Join([]string{
			"    steps:",
			"      - name: Push somewhere new",
			"        run: |",
			"          helm push dist/x.tgz oci://example",
			"      - name: Guarded push",
			"        if: ${{ !inputs.dry_run }}",
			"        run: |",
			"          git push origin x",
			"      - name: A new attestation",
			"        uses: actions/attest-sbom@0123456789abcdef0123456789abcdef01234567 # v1",
			"      - name: Keyless in a dry run",
			"        run: |",
			"          cosign sign --yes ghcr.io/x@sha256:y",
			"      - name: Key in a dry run",
			"        run: |",
			`          if [ "${DRY_RUN}" = "true" ]; then`,
			"            cosign sign-blob --key k --tlog-upload=false f",
			"            exit 0",
			"          fi",
			"          cosign sign-blob --yes f",
			"",
		}, "\n")
		if got := strings.Join(pipelineUnguarded(sample), "; "); got != "Push somewhere new; A new attestation" {
			t.Errorf("unguarded: %s", got)
		}
		if got := strings.Join(pipelineKeyless(sample), "; "); got != "Keyless in a dry run" {
			t.Errorf("keyless: %s", got)
		}
	})
}
