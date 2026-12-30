//go:build !race

package main

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const chartRef = "ghcr.io/acme/charts/loki-vl-proxy"

var (
	chartDigest      = "sha256:" + strings.Repeat("7", 64)
	chartOtherDigest = "sha256:" + strings.Repeat("b", 64)
	chartTagNotFound = `Error: failed to perform "Tag" on destination: ` + chartDigest + `: not found`
)

// A stand-in for helm. Each push or pull call takes the next code of FAKE_PUSH or
// FAKE_PULL. push: 0 pushed, T the GHCR read-after-write 404 of run 47105405213.
// pull: 0 the pushed chart, M another digest, X other bytes, F not found.
// Helm 4 prints its result lines to stderr.
const fakeHelm = `#!/bin/sh
echo "$@" >> "$FAKE_LOG"
cmd="$1"
n=$(grep -c "^$cmd " "$FAKE_LOG")
case "$cmd" in
  push)
    case "$(echo "$FAKE_PUSH" | cut -d, -f"$n")" in
      0) echo "Pushed: $FAKE_REF:1.2.3" >&2; echo "Digest: $FAKE_DIGEST" >&2; exit 0 ;;
      *) echo "$FAKE_TAG_ERROR" >&2; exit 1 ;;
    esac ;;
  pull)
    dest="$6"
    case "$(echo "$FAKE_PULL" | cut -d, -f"$n")" in
      0) cp "$FAKE_CHART" "$dest/"; echo "Pulled: $FAKE_REF:1.2.3" >&2; echo "Digest: $FAKE_DIGEST" >&2; exit 0 ;;
      M) cp "$FAKE_CHART" "$dest/"; echo "Pulled: $FAKE_REF:1.2.3" >&2; echo "Digest: $FAKE_OTHER_DIGEST" >&2; exit 0 ;;
      X) echo other > "$dest/$(basename "$FAKE_CHART")"; echo "Digest: $FAKE_DIGEST" >&2; exit 0 ;;
      *) echo "Error: $FAKE_REF:1.2.3: not found" >&2; exit 1 ;;
    esac ;;
esac
exit 2
`

type chartPush struct {
	root, chart, log, waits, output string
	vars                            map[string]string
}

func newChartPush(t *testing.T) *chartPush {
	t.Helper()
	root := t.TempDir()
	p := &chartPush{
		root:   root,
		chart:  filepath.Join(root, "dist", "loki-vl-proxy-1.2.3.tgz"),
		log:    filepath.Join(root, "helm.log"),
		waits:  filepath.Join(root, "sleep.log"),
		output: filepath.Join(root, "github_output"),
	}
	writeStub(t, filepath.Join(root, "bin", "helm"), fakeHelm)
	writeStub(t, filepath.Join(root, "bin", "sleep"), "#!/bin/sh\necho \"$1\" >> \""+p.waits+"\"\n")
	writeText(t, p.chart, "chart archive bytes")
	p.vars = map[string]string{
		"PATH":              filepath.Join(root, "bin") + ":" + os.Getenv("PATH"),
		"FAKE_LOG":          p.log,
		"FAKE_CHART":        p.chart,
		"FAKE_REF":          chartRef,
		"FAKE_DIGEST":       chartDigest,
		"FAKE_OTHER_DIGEST": chartOtherDigest,
		"FAKE_TAG_ERROR":    chartTagNotFound,
		"CHART":             p.chart,
		"REMOTE":            "oci://ghcr.io/acme/charts",
		"GITHUB_OUTPUT":     p.output,
	}
	return p
}

// run runs the script; push and pull are the codes of the helm stand-in.
func (p *chartPush) run(t *testing.T, push, pull string, over map[string]string, unset ...string) scriptRun {
	t.Helper()
	vars := withVars(withVars(p.vars, map[string]string{"FAKE_PUSH": push, "FAKE_PULL": pull}), over, unset...)
	for _, f := range []string{p.log, p.waits, p.output} {
		writeText(t, f, "")
	}
	repo := scriptRepo(t)
	return runBash(t, repo, envList(vars), filepath.Join(repo, "scripts/ci/push_release_chart.sh"))
}

func (p *chartPush) calls(t *testing.T, cmd string) []string {
	t.Helper()
	var calls []string
	for _, line := range nonEmptyLines(t, p.log) {
		if strings.HasPrefix(line, cmd+" ") {
			calls = append(calls, line)
		}
	}
	return calls
}

func (p *chartPush) waited(t *testing.T, want ...string) {
	t.Helper()
	if got := strings.Fields(readText(t, p.waits)); !slices.Equal(got, want) {
		t.Errorf("waits %v, want %v", got, want)
	}
}

func (p *chartPush) wantOutputs(t *testing.T) {
	t.Helper()
	got := nonEmptyLines(t, p.output)
	slices.Sort(got)
	if want := []string{"digest=" + chartDigest, "ref=" + chartRef}; !slices.Equal(got, want) {
		t.Errorf("outputs %v, want %v", got, want)
	}
}

func wantCount(t *testing.T, what string, got []string, want int) {
	t.Helper()
	if len(got) != want {
		t.Errorf("%d %s, want %d: %q", len(got), what, want, got)
	}
}

func TestPushReleaseChartPushesOnceAndReadsTheTagBack(t *testing.T) {
	t.Parallel()
	p := newChartPush(t)
	wantCode(t, p.run(t, "0", "0", nil), 0)
	if push := p.calls(t, "push"); !slices.Equal(push, []string{"push " + p.chart + " oci://ghcr.io/acme/charts"}) {
		t.Errorf("push calls %q", push)
	}
	pull := p.calls(t, "pull")
	if len(pull) == 0 {
		t.Fatal("no pull")
	}
	if got := strings.Fields(pull[0]); len(got) < 4 || !slices.Equal(got[:4], []string{"pull", "oci://" + chartRef, "--version", "1.2.3"}) {
		t.Errorf("pull %q", pull[0])
	}
	p.wantOutputs(t)
	p.waited(t)
}

// The failure of v2.423.0: the manifest was accepted but read back as 404 when tagging.
func TestPushReleaseChartRetriesTheTagNotFoundWithAGrowingWait(t *testing.T) {
	t.Parallel()
	p := newChartPush(t)
	r := p.run(t, "T,T,0", "0", nil)
	wantCode(t, r, 0)
	wantCount(t, "push calls", p.calls(t, "push"), 3)
	p.waited(t, "10", "20")
	wantContains(t, r.stdout, "attempt 1 of 5", chartTagNotFound)
	p.wantOutputs(t)
}

func TestPushReleaseChartFailsAfterTheLastAttempt(t *testing.T) {
	t.Parallel()
	p := newChartPush(t)
	r := p.run(t, "T,T,T", "0", map[string]string{"PUSH_ATTEMPTS": "3", "RETRY_DELAY": "1"})
	wantCode(t, r, 1)
	wantCount(t, "push calls", p.calls(t, "push"), 3)
	p.waited(t, "1", "2")
	wantContains(t, r.stdout, "::error::chart push: helm push failed (attempt 3 of 3)")
	wantCount(t, "pull calls", p.calls(t, "pull"), 0)
	if out := readText(t, p.output); out != "" {
		t.Errorf("outputs %q", out)
	}
}

func TestPushReleaseChartReadsATagNotYetReadableAgain(t *testing.T) {
	t.Parallel()
	p := newChartPush(t)
	wantCode(t, p.run(t, "0", "F,0", nil), 0)
	wantCount(t, "push calls", p.calls(t, "push"), 1)
	wantCount(t, "pull calls", p.calls(t, "pull"), 2)
	p.waited(t, "10")
}

func TestPushReleaseChartRefusesATagServingAnotherDigest(t *testing.T) {
	t.Parallel()
	p := newChartPush(t)
	r := p.run(t, "0", "M,M", map[string]string{"PUSH_ATTEMPTS": "2"})
	wantCode(t, r, 1)
	wantContains(t, r.stdout, "serves "+chartOtherDigest+", expected "+chartDigest)
	if out := readText(t, p.output); out != "" {
		t.Errorf("outputs %q", out)
	}
}

func TestPushReleaseChartRefusesATagServingOtherBytes(t *testing.T) {
	t.Parallel()
	p := newChartPush(t)
	r := p.run(t, "0", "X,X", map[string]string{"PUSH_ATTEMPTS": "2"})
	wantCode(t, r, 1)
	wantContains(t, r.stdout, "serves an archive that differs from")
}

func TestPushReleaseChartRefusesHelmOutputWithoutADigest(t *testing.T) {
	t.Parallel()
	p := newChartPush(t)
	r := p.run(t, "0", "0", map[string]string{"FAKE_DIGEST": "sha256:short"})
	wantCode(t, r, 1)
	wantContains(t, r.stdout, "could not read the pushed chart reference and digest")
}

func TestPushReleaseChartRefusesBadInputsBeforeCallingHelm(t *testing.T) {
	t.Parallel()
	p := newChartPush(t)
	for name, r := range map[string]func() scriptRun{
		"no chart": func() scriptRun { return p.run(t, "0", "0", nil, "CHART") },
		"missing chart": func() scriptRun {
			return p.run(t, "0", "0", map[string]string{"CHART": filepath.Join(p.root, "missing.tgz")})
		},
		"not oci":     func() scriptRun { return p.run(t, "0", "0", map[string]string{"REMOTE": "ghcr.io/acme/charts"}) },
		"no attempts": func() scriptRun { return p.run(t, "0", "0", map[string]string{"PUSH_ATTEMPTS": "0"}) },
		"bad delay":   func() scriptRun { return p.run(t, "0", "0", map[string]string{"RETRY_DELAY": "x"}) },
	} {
		got := r()
		if got.code != 1 || readText(t, p.log) != "" {
			t.Errorf("%s: exit %d, helm calls %q\n%s", name, got.code, readText(t, p.log), got.both())
		}
	}
}

// release.yaml runs the scripts of the tag it republishes, and tags cut before this script have
// none, so only auto-release.yaml (which runs main's scripts) calls it.
func TestAutoReleasePushesTheChartThroughTheScript(t *testing.T) {
	t.Parallel()
	body := namedStep(t, "auto-release.yaml", "Publish Helm chart to GHCR")
	wantContains(t, body, "bash scripts/ci/push_release_chart.sh", `CHART="dist/loki-vl-proxy-${VERSION}.tgz"`, "id: chart_ghcr")
	// The chart is pushed only by the script, which retries and reads the tag back.
	if strings.Contains(readText(t, "../../.github/workflows/auto-release.yaml"), "helm push") {
		t.Error("auto-release.yaml calls helm push")
	}
}
