import os
import re
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
SCRIPT = REPO / "scripts" / "ci" / "push_release_chart.sh"
WORKFLOWS_DIR = REPO / ".github" / "workflows"

DIGEST = "sha256:" + "7" * 64
OTHER_DIGEST = "sha256:" + "b" * 64
REF = "ghcr.io/acme/charts/loki-vl-proxy"
TAG_NOT_FOUND = f'Error: failed to perform "Tag" on destination: {DIGEST}: not found'

# A stand-in for helm. Each push or pull call takes the next code of FAKE_PUSH or
# FAKE_PULL. push: 0 pushed, T the GHCR read-after-write 404 of run 47105405213.
# pull: 0 the pushed chart, M another digest, X other bytes, F not found.
# Helm 4 prints its result lines to stderr.
FAKE_HELM = """#!/bin/sh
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
"""


class PushReleaseChartTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        bindir = self.root / "bin"
        bindir.mkdir()
        self.waits = self.root / "sleep.log"
        for name, body in (("helm", FAKE_HELM), ("sleep", f'#!/bin/sh\necho "$1" >> "{self.waits}"\n')):
            path = bindir / name
            path.write_text(body)
            path.chmod(path.stat().st_mode | stat.S_IEXEC)
        self.chart = self.root / "dist" / "loki-vl-proxy-1.2.3.tgz"
        self.chart.parent.mkdir()
        self.chart.write_bytes(b"chart archive bytes")
        self.log = self.root / "helm.log"
        self.output = self.root / "github_output"
        self.env = {
            "PATH": f"{bindir}:{os.environ['PATH']}",
            "FAKE_LOG": str(self.log),
            "FAKE_CHART": str(self.chart),
            "FAKE_REF": REF,
            "FAKE_DIGEST": DIGEST,
            "FAKE_OTHER_DIGEST": OTHER_DIGEST,
            "FAKE_TAG_ERROR": TAG_NOT_FOUND,
            "CHART": str(self.chart),
            "REMOTE": "oci://ghcr.io/acme/charts",
            "GITHUB_OUTPUT": str(self.output),
        }

    def run_script(self, push="0", pull="0", **overrides):
        env = {**self.env, "FAKE_PUSH": push, "FAKE_PULL": pull, **overrides}
        env = {k: v for k, v in env.items() if v is not None}
        for f in (self.log, self.waits, self.output):
            f.write_text("")
        return subprocess.run(["bash", str(SCRIPT)], env=env, capture_output=True, text=True)

    def calls(self, cmd):
        return [line for line in self.log.read_text().splitlines() if line.startswith(cmd + " ")]

    def waits_seen(self):
        return [int(w) for w in self.waits.read_text().split()]

    def outputs(self):
        return dict(line.split("=", 1) for line in self.output.read_text().splitlines() if line)

    def test_pushes_once_reads_the_tag_back_and_writes_the_outputs(self):
        result = self.run_script()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(self.calls("push"), [f"push {self.chart} oci://ghcr.io/acme/charts"])
        self.assertEqual(self.calls("pull")[0].split()[:4], ["pull", f"oci://{REF}", "--version", "1.2.3"])
        self.assertEqual(self.outputs(), {"digest": DIGEST, "ref": REF})
        self.assertEqual(self.waits_seen(), [])

    def test_the_ghcr_tag_not_found_after_a_push_is_retried_with_a_growing_wait(self):
        # The failure of v2.423.0: the manifest was accepted but read back as 404 when tagging.
        result = self.run_script(push="T,T,0")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(len(self.calls("push")), 3)
        self.assertEqual(self.waits_seen(), [10, 20])
        self.assertIn("attempt 1 of 5", result.stdout)
        self.assertIn(TAG_NOT_FOUND, result.stdout)
        self.assertEqual(self.outputs(), {"digest": DIGEST, "ref": REF})

    def test_a_push_that_keeps_failing_fails_after_the_last_attempt(self):
        result = self.run_script(push="T,T,T", PUSH_ATTEMPTS="3", RETRY_DELAY="1")
        self.assertEqual(result.returncode, 1)
        self.assertEqual(len(self.calls("push")), 3)
        self.assertEqual(self.waits_seen(), [1, 2])
        self.assertIn("::error::chart push: helm push failed (attempt 3 of 3)", result.stdout)
        self.assertEqual(self.calls("pull"), [])
        self.assertEqual(self.output.read_text(), "")

    def test_a_tag_not_yet_readable_is_read_again(self):
        result = self.run_script(pull="F,0")
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
        self.assertEqual(len(self.calls("push")), 1)
        self.assertEqual(len(self.calls("pull")), 2)
        self.assertEqual(self.waits_seen(), [10])

    def test_a_tag_serving_another_digest_fails(self):
        result = self.run_script(pull="M,M", PUSH_ATTEMPTS="2")
        self.assertEqual(result.returncode, 1)
        self.assertIn(f"serves {OTHER_DIGEST}, expected {DIGEST}", result.stdout)
        self.assertEqual(self.output.read_text(), "")

    def test_a_tag_serving_other_bytes_fails(self):
        result = self.run_script(pull="X,X", PUSH_ATTEMPTS="2")
        self.assertEqual(result.returncode, 1)
        self.assertIn("serves an archive that differs from", result.stdout)

    def test_helm_output_without_a_digest_fails(self):
        result = self.run_script(FAKE_DIGEST="sha256:short")
        self.assertEqual(result.returncode, 1)
        self.assertIn("could not read the pushed chart reference and digest", result.stdout)

    def test_refuses_bad_inputs_before_calling_helm(self):
        for overrides in ({"CHART": None}, {"CHART": str(self.root / "missing.tgz")},
                          {"REMOTE": "ghcr.io/acme/charts"}, {"PUSH_ATTEMPTS": "0"}, {"RETRY_DELAY": "x"}):
            result = self.run_script(**overrides)
            self.assertEqual(result.returncode, 1, overrides)
            self.assertEqual(self.log.read_text(), "", overrides)


def step(workflow, name):
    text = (WORKFLOWS_DIR / workflow).read_text()
    blocks = re.split(r"(?m)^      - ", text)
    matches = [b for b in blocks if b.startswith(f"name: {name}\n")]
    if len(matches) != 1:
        raise AssertionError(f"{workflow}: {len(matches)} steps named {name!r}")
    return matches[0]


class ReleaseWorkflowChartPushTests(unittest.TestCase):
    def test_auto_release_pushes_the_chart_through_the_script(self):
        # release.yaml runs the scripts of the tag it republishes, and tags cut before this script have
        # none, so only auto-release.yaml (which runs main's scripts) calls it.
        body = step("auto-release.yaml", "Publish Helm chart to GHCR")
        self.assertIn("bash scripts/ci/push_release_chart.sh", body)
        self.assertIn('CHART="dist/loki-vl-proxy-${VERSION}.tgz"', body)
        self.assertIn("id: chart_ghcr", body)
        # The chart is pushed only by the script, which retries and reads the tag back.
        self.assertNotIn("helm push", (WORKFLOWS_DIR / "auto-release.yaml").read_text())

    def test_auto_release_runs_the_test_suite_once(self):
        text = (WORKFLOWS_DIR / "auto-release.yaml").read_text()
        job = text[text.index("  validate-release:"):text.index("  publish-release:")]
        self.assertEqual(len(re.findall(r"go test \./\.\.\.", job)), 1)
        body = step("auto-release.yaml", "Run release validation tests and collect metrics")
        for part in ("id: metrics", "-timeout=30m", "-coverprofile=coverage.out", "exit 1"):
            self.assertIn(part, body)


if __name__ == "__main__":
    unittest.main()
