//go:build !race

package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strings"
	"testing"
)

var (
	assetImageDigest   = "sha256:" + strings.Repeat("a", 64)
	assetChartDigest   = "sha256:" + strings.Repeat("b", 64)
	assetDHChartDigest = "sha256:" + strings.Repeat("c", 64)
	assetBundles       = []string{
		"BUNDLE_BINARIES",
		"BUNDLE_CHART",
		"BUNDLE_IMAGE_GHCR",
		"BUNDLE_IMAGE_DH",
		"BUNDLE_SBOM_LINUX_AMD64",
		"BUNDLE_SBOM_LINUX_ARM64",
		"BUNDLE_SBOM_DARWIN_AMD64",
		"BUNDLE_SBOM_DARWIN_ARM64",
	}
)

func attestationBundle(label string) string {
	return `{"mediaType": "application/vnd.dev.sigstore.bundle.v0.3+json", "dsseEnvelope": {"payload": "` + label + `"}}`
}

type releaseAssets struct {
	root, dist string
	vars       map[string]string
}

func newReleaseAssets(t *testing.T) *releaseAssets {
	t.Helper()
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq is required")
	}
	root := t.TempDir()
	a := &releaseAssets{root: root, dist: filepath.Join(root, "dist")}
	if err := os.Mkdir(a.dist, 0o750); err != nil {
		t.Fatal(err)
	}
	a.vars = map[string]string{
		"PATH":              os.Getenv("PATH"),
		"DIST_DIR":          a.dist,
		"VERSION":           "1.2.3",
		"GHCR_IMAGE":        "ghcr.io/acme/loki-vl-proxy",
		"IMAGE_DIGEST":      assetImageDigest,
		"CHART_GHCR_REF":    "ghcr.io/acme/charts/loki-vl-proxy",
		"CHART_GHCR_DIGEST": assetChartDigest,
		"HAS_DOCKERHUB":     "true",
		"IMAGE_SBOM_JSON":   a.sbom(t, "linux/amd64", "linux/arm64"),
	}
	for _, name := range assetBundles {
		// The attest actions end the file with a newline.
		path := filepath.Join(root, name+".json")
		writeText(t, path, attestationBundle(name)+"\n")
		a.vars[name] = path
	}
	return a
}

func (a *releaseAssets) sbom(t *testing.T, platforms ...string) string {
	t.Helper()
	doc := map[string]any{}
	for _, p := range platforms {
		doc[p] = map[string]any{"SPDX": map[string]any{"spdxVersion": "SPDX-2.3", "name": p}}
	}
	raw, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(a.root, "image-sbom.json")
	writeText(t, path, string(raw))
	return path
}

func (a *releaseAssets) run(t *testing.T, over map[string]string, unset ...string) scriptRun {
	t.Helper()
	repo := scriptRepo(t)
	return runBash(t, repo, envList(withVars(a.vars, over, unset...)), filepath.Join(repo, "scripts/ci/collect_release_assets.sh"))
}

// lines is the lines of a file the script wrote to DIST_DIR.
func (a *releaseAssets) lines(t *testing.T, name string) []string {
	t.Helper()
	text := strings.TrimSuffix(readText(t, filepath.Join(a.dist, name)), "\n")
	if text == "" {
		return nil
	}
	return strings.Split(text, "\n")
}

const assetProvenance = "loki-vl-proxy-1.2.3.intoto.jsonl"

func TestCollectReleaseAssetsMakesBundlesOneJSONObjectPerLine(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	wantCode(t, a.run(t, nil), 0)
	var payloads []string
	for _, line := range a.lines(t, assetProvenance) {
		var doc struct {
			Envelope struct {
				Payload string `json:"payload"`
			} `json:"dsseEnvelope"`
		}
		if err := json.Unmarshal([]byte(line), &doc); err != nil {
			t.Fatal(err)
		}
		payloads = append(payloads, doc.Envelope.Payload)
	}
	if !slices.Equal(payloads, assetBundles) {
		t.Errorf("payloads %v", payloads)
	}
}

func TestCollectReleaseAssetsGivesABundleWithoutATrailingNewlineItsOwnLine(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	writeText(t, a.vars["BUNDLE_CHART"], attestationBundle("BUNDLE_CHART"))
	wantCode(t, a.run(t, nil), 0)
	wantCount(t, "lines", a.lines(t, assetProvenance), 8)
}

func TestCollectReleaseAssetsSkipsTheDockerHubBundleWhenDockerHubIsNotPushed(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	wantCode(t, a.run(t, map[string]string{"HAS_DOCKERHUB": "false", "BUNDLE_IMAGE_DH": ""}), 0)
	wantCount(t, "lines", a.lines(t, assetProvenance), 7)
	if digests := readText(t, filepath.Join(a.dist, "image-digests.txt")); strings.Contains(digests, "docker.io") {
		t.Errorf("digests name Docker Hub: %q", digests)
	}
}

func TestCollectReleaseAssetsFailsOnMissingOrMalformedBundles(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	for _, name := range assetBundles {
		r := a.run(t, map[string]string{name: filepath.Join(a.root, "absent.json")})
		wantFailure(t, r)
		wantContains(t, r.stdout, name)
	}
	other := filepath.Join(a.root, "notabundle.json")
	writeText(t, other, `{"hello": "world"}`)
	r := a.run(t, map[string]string{"BUNDLE_CHART": other})
	wantFailure(t, r)
	wantContains(t, r.stdout, "BUNDLE_CHART")
}

// release.yaml's dry run creates no attestation: the bundle variables are empty.
func TestCollectReleaseAssetsDryRunSkipsTheAttestationsItDidNotCreate(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	over := map[string]string{"DRY_RUN": "true"}
	for _, name := range assetBundles {
		over[name] = ""
	}
	r := a.run(t, over)
	wantCode(t, r, 0)
	for _, name := range assetBundles {
		wantContains(t, r.stdout, "dry run: no "+name)
	}
	if got := readText(t, filepath.Join(a.dist, assetProvenance)); got != "" {
		t.Errorf("provenance %q", got)
	}
	// The image SBOMs and the digests are still collected and checked.
	if _, err := os.Stat(filepath.Join(a.dist, "loki-vl-proxy-image-1.2.3-linux-arm64.spdx.json")); err != nil {
		t.Error(err)
	}
	wantContains(t, readText(t, filepath.Join(a.dist, "image-digests.txt")), assetImageDigest)
}

func TestCollectReleaseAssetsDryRunStillChecksABundleItWasGiven(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	other := filepath.Join(a.root, "notabundle.json")
	writeText(t, other, `{"hello": "world"}`)
	r := a.run(t, map[string]string{"DRY_RUN": "true", "BUNDLE_CHART": other})
	wantFailure(t, r)
	wantContains(t, r.stdout, "BUNDLE_CHART")
	wantFailure(t, a.run(t, map[string]string{"DRY_RUN": "true", "IMAGE_DIGEST": "sha256:short"}))
}

func TestCollectReleaseAssetsMissingBundlesFailARunThatIsNotADryRun(t *testing.T) {
	t.Parallel()
	r := newReleaseAssets(t).run(t, map[string]string{"DRY_RUN": "false", "BUNDLE_CHART": ""})
	wantFailure(t, r)
	wantContains(t, r.stdout, "BUNDLE_CHART")
}

func TestCollectReleaseAssetsRequiresTheDockerHubBundleWhenDockerHubIsPushed(t *testing.T) {
	t.Parallel()
	r := newReleaseAssets(t).run(t, map[string]string{"BUNDLE_IMAGE_DH": ""})
	wantFailure(t, r)
	wantContains(t, r.stdout, "BUNDLE_IMAGE_DH")
}

func TestCollectReleaseAssetsWritesTheImageSBOMPerPlatform(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	wantCode(t, a.run(t, nil), 0)
	for _, arch := range []string{"amd64", "arm64"} {
		var doc map[string]any
		if err := json.Unmarshal([]byte(readText(t, filepath.Join(a.dist, "loki-vl-proxy-image-1.2.3-linux-"+arch+".spdx.json"))), &doc); err != nil {
			t.Fatal(err)
		}
		if want := map[string]any{"spdxVersion": "SPDX-2.3", "name": "linux/" + arch}; !reflect.DeepEqual(doc, want) {
			t.Errorf("%s: %v", arch, doc)
		}
	}
}

func TestCollectReleaseAssetsFailsOnAnImageWithoutAnSBOMForAPlatform(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	r := a.run(t, map[string]string{"IMAGE_SBOM_JSON": a.sbom(t, "linux/amd64")})
	wantFailure(t, r)
	wantContains(t, r.stdout, "linux/arm64")
	empty := filepath.Join(a.root, "empty.json")
	writeText(t, empty, "null")
	wantFailure(t, a.run(t, map[string]string{"IMAGE_SBOM_JSON": empty}))
}

func TestCollectReleaseAssetsDigestsListImageAndChartReferences(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	wantCode(t, a.run(t, map[string]string{"CHART_DH_REF": "docker.io/acme/charts/loki-vl-proxy", "CHART_DH_DIGEST": assetDHChartDigest}), 0)
	want := []string{
		"ghcr.io/acme/loki-vl-proxy@" + assetImageDigest,
		"docker.io/reliablyobserve/loki-vl-proxy@" + assetImageDigest,
		"ghcr.io/acme/charts/loki-vl-proxy@" + assetChartDigest,
		"docker.io/acme/charts/loki-vl-proxy@" + assetDHChartDigest,
	}
	if got := a.lines(t, "image-digests.txt"); !slices.Equal(got, want) {
		t.Errorf("digests %q", got)
	}
}

var documentedDigestCommand = regexp.MustCompile(`(?m)^DIGEST="\$\((grep .+ image-digests\.txt \| cut .+)\)"$`)

func TestCollectReleaseAssetsDocumentedCommandReadsTheImageDigest(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	found := documentedDigestCommand.FindStringSubmatch(readText(t, "../../SECURITY.md"))
	if found == nil {
		t.Fatal("SECURITY.md no longer reads the digest from image-digests.txt")
	}
	for _, hasDockerHub := range []string{"true", "false"} {
		wantCode(t, a.run(t, map[string]string{"GHCR_IMAGE": "ghcr.io/reliablyobserve/loki-vl-proxy", "HAS_DOCKERHUB": hasDockerHub}), 0)
		if read := runBash(t, a.dist, os.Environ(), "-c", found[1]); read.stdout != assetImageDigest+"\n" {
			t.Errorf("HAS_DOCKERHUB=%s: the command prints %q %s", hasDockerHub, read.stdout, read.stderr)
		}
	}
}

func TestCollectReleaseAssetsDigestsWithoutDockerHub(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	wantCode(t, a.run(t, map[string]string{"HAS_DOCKERHUB": "false", "BUNDLE_IMAGE_DH": ""}), 0)
	want := []string{"ghcr.io/acme/loki-vl-proxy@" + assetImageDigest, "ghcr.io/acme/charts/loki-vl-proxy@" + assetChartDigest}
	if got := a.lines(t, "image-digests.txt"); !slices.Equal(got, want) {
		t.Errorf("digests %q", got)
	}
}

func TestCollectReleaseAssetsRejectsAFileHoldingTwoBundles(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	writeText(t, a.vars["BUNDLE_CHART"], attestationBundle("a")+"\n"+attestationBundle("b")+"\n")
	r := a.run(t, nil)
	wantFailure(t, r)
	wantContains(t, r.stdout, "BUNDLE_CHART")
}

func TestCollectReleaseAssetsFailsOnBadDigestsAndVersions(t *testing.T) {
	t.Parallel()
	a := newReleaseAssets(t)
	for _, over := range []map[string]string{
		{"IMAGE_DIGEST": "latest"},
		{"CHART_GHCR_DIGEST": ""},
		{"CHART_DH_REF": "docker.io/acme/charts/loki-vl-proxy", "CHART_DH_DIGEST": "sha256:xyz"},
		{"VERSION": "dev"},
	} {
		if r := a.run(t, over); r.code == 0 {
			t.Errorf("%v: the script succeeded\n%s", over, r.both())
		}
	}
}

// Both release workflows must attach the same assets, built by the same script.
func TestBothReleaseWorkflowsAttachTheCollectedAssets(t *testing.T) {
	t.Parallel()
	for _, name := range releaseWorkflows {
		text := readText(t, "../../.github/workflows/"+name)
		_, after, ok := strings.Cut(text, "          files: |\n")
		if !ok {
			t.Fatalf("%s: no files list", name)
		}
		block, _, _ := strings.Cut(after, "\n\n")
		files := strings.Fields(block)
		for _, glob := range []string{
			"dist/loki-vl-proxy-*.tgz.sigstore.json",
			"dist/loki-vl-proxy-*.intoto.jsonl",
			"dist/loki-vl-proxy-image-*.spdx.json",
			"dist/image-digests.txt",
		} {
			if !slices.Contains(files, glob) {
				t.Errorf("%s: %s is not attached", name, glob)
			}
		}
		// Collecting happens before the release is created.
		release := strings.Index(text, "- name: Create GitHub Release")
		for _, before := range []string{
			"scripts/ci/collect_release_assets.sh",
			`cosign sign-blob --yes --bundle "dist/loki-vl-proxy-${VERSION}.tgz.sigstore.json"`,
		} {
			if at := strings.Index(text, before); at < 0 || at >= release {
				t.Errorf("%s: %q at %d, the release at %d", name, before, at, release)
			}
		}
	}
}

var attestOutput = regexp.MustCompile(`steps\.(attest-[\w-]+)\.outputs\.bundle-path`)

func TestEveryBundleVariableNamesAnAttestStepWithAnID(t *testing.T) {
	t.Parallel()
	for _, name := range releaseWorkflows {
		text := readText(t, "../../.github/workflows/"+name)
		referenced := map[string]bool{}
		for _, m := range attestOutput.FindAllStringSubmatch(text, -1) {
			referenced[m[1]] = true
		}
		if len(referenced) != 8 {
			t.Errorf("%s: %d attest steps referenced", name, len(referenced))
		}
		for id := range referenced {
			if !regexp.MustCompile(`(?m)^        id: ` + regexp.QuoteMeta(id) + `$`).MatchString(text) {
				t.Errorf("%s: no step has id %s", name, id)
			}
		}
	}
}

func TestReleaseRunsTheCollectorFromTheWorkflowCommit(t *testing.T) {
	t.Parallel()
	text := readText(t, "../../.github/workflows/release.yaml")
	if strings.Contains(text, "bash scripts/ci/collect_release_assets.sh") {
		t.Error("release.yaml runs the tag's copy of the collector")
	}
	wantContains(t, text, `git show "${WORKFLOW_SHA}:scripts/ci/collect_release_assets.sh"`, "WORKFLOW_SHA: ${{ github.sha }}")
}

func TestReleaseImageSBOMReadIsRetried(t *testing.T) {
	t.Parallel()
	for _, name := range releaseWorkflows {
		wantContains(t, readText(t, "../../.github/workflows/"+name), "for ATTEMPT in 1 2 3; do")
	}
}

func TestReleaseCollectionScriptsHoldNoExpression(t *testing.T) {
	t.Parallel()
	for _, name := range releaseWorkflows {
		text := readText(t, "../../.github/workflows/"+name)
		start := strings.Index(text, "- name: Collect provenance bundles, image SBOMs and digests")
		end := strings.Index(text, "- name: Append verification details to the release notes")
		if start < 0 || end < start {
			t.Fatalf("%s: the collection steps are not found", name)
		}
		_, run, ok := strings.Cut(text[start:end], "        run: |\n")
		if !ok {
			t.Fatalf("%s: no run block", name)
		}
		if strings.Contains(run, "${{") {
			t.Errorf("%s: an expression is pasted into the script", name)
		}
	}
}
