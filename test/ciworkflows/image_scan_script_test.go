//go:build !race

package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/ciworkflows/stepscript"
)

var (
	scanImageRef = "ghcr.io/acme/loki-vl-proxy@sha256:" + strings.Repeat("a", 64)
	trivyPin     = regexp.MustCompile(`aquasec/trivy:[\w.]+@sha256:[0-9a-f]{64}`)
	imageMount   = regexp.MustCompile(`-v (\S+):/image:ro`)
)

// A stand-in for docker that records its arguments and answers from a script of
// exit codes, one per call; "F" prints a Trivy fatal error line before failing.
const fakeDocker = `#!/bin/sh
echo "$@" >> "$FAKE_LOG"
n=$(wc -l < "$FAKE_LOG" | tr -d ' ')
code=$(echo "$FAKE_EXITS" | cut -d, -f"$n")
case "$code" in
  F) echo "FATAL	Fatal error	init error: db download failed"; exit 1 ;;
  *) [ "$code" = 0 ] || echo "Total: 1 (HIGH: 1, CRITICAL: 0)"; exit "$code" ;;
esac
`

type imageScan struct {
	root, log string
	vars      map[string]string
}

func newImageScan(t *testing.T) *imageScan {
	t.Helper()
	root := t.TempDir()
	s := &imageScan{root: root, log: filepath.Join(root, "docker.log")}
	writeStub(t, filepath.Join(root, "bin", "docker"), fakeDocker)
	writeStub(t, filepath.Join(root, "bin", "sleep"), "#!/bin/sh\nexit 0\n")
	ignore := filepath.Join(root, ".trivyignore.yaml")
	writeText(t, ignore, "misconfigurations: []\n")
	s.vars = map[string]string{
		"PATH":            filepath.Join(root, "bin") + ":" + os.Getenv("PATH"),
		"FAKE_LOG":        s.log,
		"IMAGE_REF":       scanImageRef,
		"IGNORE_FILE":     ignore,
		"TRIVY_CACHE_DIR": filepath.Join(root, "cache"),
	}
	return s
}

// run runs the script; exits are the codes of the docker stand-in.
func (s *imageScan) run(t *testing.T, exits string, over map[string]string, unset ...string) scriptRun {
	t.Helper()
	vars := withVars(withVars(s.vars, map[string]string{"FAKE_EXITS": exits}), over, unset...)
	writeText(t, s.log, "")
	repo := scriptRepo(t)
	return runBash(t, repo, envList(vars), filepath.Join(repo, "scripts/ci/scan_release_image.sh"))
}

func (s *imageScan) calls(t *testing.T) []string {
	t.Helper()
	return nonEmptyLines(t, s.log)
}

func TestScanReleaseImageScansBothPlatformsWithThePullRequestSettings(t *testing.T) {
	t.Parallel()
	s := newImageScan(t)
	wantCode(t, s.run(t, "0,0", nil), 0)
	calls := s.calls(t)
	if len(calls) != 2 {
		t.Fatalf("calls %q", calls)
	}
	wantContains(t, calls[0], "--platform linux/amd64")
	wantContains(t, calls[1], "--platform linux/arm64")
	for _, call := range calls {
		wantContains(t, call, scanImageRef, "--severity HIGH,CRITICAL", "--ignore-unfixed", "--exit-code 1",
			"--ignorefile /config/.trivyignore.yaml", "--scanners vuln,misconfig,secret")
	}
}

func (s *imageScan) ociArchive(t *testing.T, withIndex bool) string {
	t.Helper()
	layout := filepath.Join(s.root, "layout")
	writeText(t, filepath.Join(layout, "oci-layout"), `{"imageLayoutVersion": "1.0.0"}`)
	if withIndex {
		writeText(t, filepath.Join(layout, "index.json"), `{"schemaVersion": 2, "manifests": []}`)
	}
	archive := filepath.Join(s.root, "out", "image.oci.tar")
	if err := os.Mkdir(filepath.Dir(archive), 0o750); err != nil {
		t.Fatal(err)
	}
	if out, err := stepscript.Tar(archive, layout); err != nil {
		t.Fatalf("tar: %v\n%s", err, out)
	}
	return archive
}

// Trivy's --input cannot open an OCI tar ("manifest.json not found in tar",
// "index.json: not a directory"): the scan reads the unpacked layout.
func TestScanReleaseImageDryRunScansTheArchiveAsALayoutDirectory(t *testing.T) {
	t.Parallel()
	s := newImageScan(t)
	archive := s.ociArchive(t, true)
	wantCode(t, s.run(t, "0,0", map[string]string{"IMAGE_ARCHIVE": archive}, "IMAGE_REF"), 0)
	calls := s.calls(t)
	if len(calls) != 2 {
		t.Fatalf("calls %q", calls)
	}
	var layout string
	for _, call := range calls {
		mount := imageMount.FindStringSubmatch(call)
		if mount == nil {
			t.Fatalf("no layout mount in %q", call)
		}
		layout = mount[1]
		if layout == filepath.Dir(archive) {
			t.Errorf("the archive's directory is mounted: %q", call)
		}
		_, input, ok := strings.Cut(call, "image --input")
		if !ok || !strings.HasPrefix(input, " /image ") || strings.Contains(input, "image.oci.tar") {
			t.Errorf("input of %q", call)
		}
	}
	if _, err := os.Stat(layout); !os.IsNotExist(err) {
		t.Errorf("the unpacked layout is not removed after the scan: %v", err)
	}
}

func TestScanReleaseImageDryRunRejectsAnArchiveThatIsNotAnOCILayout(t *testing.T) {
	t.Parallel()
	s := newImageScan(t)
	missing := s.run(t, "0,0", map[string]string{"IMAGE_ARCHIVE": filepath.Join(s.root, "none.tar")}, "IMAGE_REF")
	wantFailure(t, missing)
	wantContains(t, missing.stdout, "not found")
	r := s.run(t, "0,0", map[string]string{"IMAGE_ARCHIVE": s.ociArchive(t, false)}, "IMAGE_REF")
	wantFailure(t, r)
	wantContains(t, r.stdout, "no index.json")
	wantCount(t, "docker calls", s.calls(t), 0)
}

func TestScanReleaseImageUsesTheTrivyImageOfThePullRequestScan(t *testing.T) {
	t.Parallel()
	s := newImageScan(t)
	pin := trivyPin.FindString(readText(t, "../../.github/workflows/security-pr.yaml"))
	if pin == "" {
		t.Fatal("security-pr.yaml pins no Trivy image")
	}
	if got := trivyPin.FindString(readText(t, "../../scripts/ci/scan_release_image.sh")); got != pin {
		t.Errorf("the script pins %q, the pull request scan %q", got, pin)
	}
	s.run(t, "0,0", nil)
	for _, call := range s.calls(t) {
		wantContains(t, call, pin)
	}
}

func TestScanReleaseImageFindingFailsWithoutRetry(t *testing.T) {
	t.Parallel()
	s := newImageScan(t)
	r := s.run(t, "1,0", nil)
	wantCode(t, r, 1)
	// amd64 failed once, arm64 was still scanned; neither was retried.
	wantCount(t, "docker calls", s.calls(t), 2)
	wantContains(t, r.stdout, "Trivy gate failed")
}

func TestScanReleaseImageFailedArm64ScanFailsTheGate(t *testing.T) {
	t.Parallel()
	wantCode(t, newImageScan(t).run(t, "0,1", nil), 1)
}

func TestScanReleaseImageRetriesAFatalError(t *testing.T) {
	t.Parallel()
	s := newImageScan(t)
	wantCode(t, s.run(t, "F,F,0,0", nil), 0)
	wantCount(t, "docker calls", s.calls(t), 4)
}

func TestScanReleaseImagePersistentFatalErrorFailsAfterThreeAttempts(t *testing.T) {
	t.Parallel()
	s := newImageScan(t)
	wantCode(t, s.run(t, "F,F,F,0", nil), 1)
	wantCount(t, "docker calls", s.calls(t), 4) // 3 amd64 attempts + 1 arm64
}

func TestScanReleaseImageRequiresADigestReference(t *testing.T) {
	t.Parallel()
	s := newImageScan(t)
	for _, ref := range []string{"", "ghcr.io/acme/loki-vl-proxy:1.2.3", "ghcr.io/acme/loki-vl-proxy@sha256:abc"} {
		if r := s.run(t, "0,0", map[string]string{"IMAGE_REF": ref}); r.code != 1 || len(s.calls(t)) != 0 {
			t.Errorf("IMAGE_REF %q: exit %d, calls %q", ref, r.code, s.calls(t))
		}
	}
}

func TestScanReleaseImageRequiresTheIgnoreFile(t *testing.T) {
	t.Parallel()
	s := newImageScan(t)
	wantCode(t, s.run(t, "0,0", map[string]string{"IGNORE_FILE": filepath.Join(s.root, "missing.yaml")}), 1)
	wantCount(t, "docker calls", s.calls(t), 0)
}

var releaseWorkflows = []string{"auto-release.yaml", "release.yaml"}

func stepIndex(t *testing.T, order []string, prefix string) int {
	t.Helper()
	var matches []int
	for i, name := range order {
		if strings.HasPrefix(name, prefix) {
			matches = append(matches, i)
		}
	}
	if len(matches) != 1 {
		t.Fatalf("%q in steps %v", prefix, matches)
	}
	return matches[0]
}

func TestReleaseImageGateRunsAfterThePushAndBeforeAnythingIsPublished(t *testing.T) {
	t.Parallel()
	for _, name := range releaseWorkflows {
		order := stepNames(t, name)
		gate := stepIndex(t, order, "Scan the pushed image with Trivy")
		if push := stepIndex(t, order, "Build and push Docker image"); gate != push+1 {
			t.Errorf("%s: the gate is step %d, the push step %d", name, gate, push)
		}
		for _, later := range []string{
			"Sign the container image",
			"Attest container image provenance (GHCR)",
			"Publish the image tags",
			"Publish Helm chart to GHCR",
			"Create GitHub Release",
		} {
			if at := stepIndex(t, order, later); gate >= at {
				t.Errorf("%s: %s is step %d, before the gate %d", name, later, at, gate)
			}
		}
	}
}

func TestReleaseTagIsCreatedOnlyAfterTheImageGate(t *testing.T) {
	t.Parallel()
	order := stepNames(t, "auto-release.yaml")
	tag := stepIndex(t, order, "Create release tag")
	if gate := stepIndex(t, order, "Scan the pushed image with Trivy"); tag != gate+1 {
		t.Errorf("the tag is step %d, the gate step %d", tag, gate)
	}
	if sign := stepIndex(t, order, "Sign the container image"); tag >= sign {
		t.Errorf("the tag is step %d, signing step %d", tag, sign)
	}
}

func TestReleaseImageScanTargetIsThePushedDigest(t *testing.T) {
	t.Parallel()
	for _, name := range releaseWorkflows {
		// release.yaml's dry run has no pushed digest and scans its OCI archive (IMAGE_ARCHIVE) instead.
		target := "IMAGE_REF: ${{ steps.image-tags.outputs.ghcr_image }}@${{ steps.build.outputs.digest }}"
		if name == "release.yaml" {
			target = "IMAGE_REF: ${{ steps.image-tags.outputs.ghcr_image }}@${{ steps.build.outputs.digest || steps.build_dry.outputs.digest }}"
		}
		wantContains(t, readText(t, "../../.github/workflows/"+name), target)
	}
}
