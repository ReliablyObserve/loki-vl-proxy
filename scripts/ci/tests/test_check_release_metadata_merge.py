"""The gate on release metadata pull requests: the CHANGELOG their merge with the
current main would produce files under a release only entries its tag contains.

The synthetic cases build main and the metadata branch with the release logic
itself (release_repo.Repo). The replay rebuilds the head of #1884 from real
commits of this repository and merges it with the main it was merged into.
The workflow tests run the two steps of release-metadata-merge.yaml with a
stand-in gh against a local origin.
"""

import json
import os
import shutil
import stat
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.ci import changelog_release as cr
from scripts.ci import check_release_metadata_merge as gate
from scripts.ci.tests.release_repo import CHART, Repo, sh

REPO = Path(__file__).resolve().parents[3]
WORKFLOW = REPO / ".github" / "workflows" / "release-metadata-merge.yaml"
SHIP = "internal/proxy/{}.go"


class Branches:
    """A Repo with a metadata branch built the way release_metadata.py builds it."""

    def __init__(self):
        self.repo = Repo()
        self.path = self.repo.path

    def ship(self, number, entry):
        return self.repo.commit(f"fix: change (#{number})", files={SHIP.format(f"pr{number}"): "x"}, entry=entry)

    def metadata(self, version, on):
        """The metadata commit for `version` generated on `on`; main is left as it was."""
        sh(self.path, "git", "checkout", "-q", "--detach", on)
        sha = self.repo.merge_metadata(version)
        sh(self.path, "git", "checkout", "-q", "main")
        return sha

    def check(self, base, head):
        return gate.check(self.path, base, head)


class GateTests(unittest.TestCase):
    def setUp(self):
        self.b = Branches()
        self.addCleanup(self.b.repo.close)
        sh(self.b.path, "git", "checkout", "-q", "-B", "main")
        self.b.ship(1, "- E1.")
        self.b.repo.tag("v2.63.0")
        self.base = self.b.repo.head()
        self.head = self.b.metadata("2.63.0", self.base)

    def test_a_branch_on_the_current_main_passes(self):
        ok, msgs, summary = self.b.check(self.base, self.head)
        self.assertTrue(ok, msgs)
        self.assertEqual(summary, "every filed entry is in its tag")

    def test_a_shipping_push_after_the_branch_was_built_fails_and_names_the_entry(self):
        main = self.b.ship(2, "- E2 added after the tag.")
        text, _ = gate.merged_changelog(self.b.path, main, self.head)
        self.assertIn("- E2 added after the tag.", "\n".join(e.lines[0] for e in cr.section_entries(text, "2.63.0")))
        ok, msgs, summary = self.b.check(main, self.head)
        self.assertFalse(ok)
        report = "\n".join(msgs)
        self.assertIn("[2.63.0] (tag v2.63.0 does not contain it): - E2 added after the tag.", report)
        self.assertNotIn("- E1.", report)
        self.assertIn("refresh-metadata-pr", report)
        self.assertIn("back to [Unreleased]", report)
        self.assertEqual(summary, "files 1 untagged entry under [2.63.0]")

    def test_the_branch_regenerated_on_the_new_main_passes(self):
        main = self.b.ship(2, "- E2.")
        refreshed = self.b.metadata("2.63.0", main)
        ok, msgs, _ = self.b.check(main, refreshed)
        self.assertTrue(ok, msgs)

    def test_a_push_that_adds_no_changelog_entry_keeps_the_branch_green(self):
        main = self.b.repo.commit("docs: wording", files={"docs/x.md": "x"})
        ok, msgs, _ = self.b.check(main, self.head)
        self.assertTrue(ok, msgs)

    def test_an_update_branch_merge_on_the_pull_request_is_caught_too(self):
        main = self.b.ship(2, "- E2.")
        sh(self.b.path, "git", "checkout", "-q", "--detach", self.head)
        sh(self.b.path, "git", "merge", "-q", "--no-edit", main)
        updated = self.b.repo.head()
        sh(self.b.path, "git", "checkout", "-q", "main")
        ok, msgs, _ = self.b.check(main, updated)
        self.assertFalse(ok)
        self.assertIn("- E2.", "\n".join(msgs))

    def test_a_newer_entry_that_reads_like_a_shipped_one_is_still_reported(self):
        main = self.b.ship(2, "- E2.")  # "- E1." and "- E2." are 80% alike
        ok, msgs, _ = self.b.check(main, self.head)
        self.assertFalse(ok)
        self.assertEqual(msgs[1], "[2.63.0] (tag v2.63.0 does not contain it): - E2.")

    def test_a_merge_with_conflicts_fails(self):
        main = self.b.repo.commit("chore: chart", files={"charts/loki-vl-proxy/Chart.yaml": CHART.format(v="9.9.9")})
        ok, msgs, summary = self.b.check(main, self.head)
        self.assertFalse(ok)
        self.assertIn("conflicts in: charts/loki-vl-proxy/Chart.yaml", msgs[0])
        self.assertIn("conflicts", summary)

    def test_every_section_the_merge_adds_is_checked(self):
        # Two tags without a merged metadata pull request: the branch files both.
        self.b.ship(2, "- E2.")
        self.b.repo.tag("v2.63.1")
        base = self.b.repo.head()
        head = self.b.metadata("2.63.1", base)
        text, _ = gate.merged_changelog(self.b.path, base, head)
        self.assertEqual([e.lines[0] for e in cr.section_entries(text, "2.63.0")], ["- E1."])
        self.assertEqual([e.lines[0] for e in cr.section_entries(text, "2.63.1")], ["- E2."])
        ok, msgs, _ = self.b.check(base, head)
        self.assertTrue(ok, msgs)
        # The older of the two sections holding an entry its tag lacks is reported as well.
        sh(self.b.path, "git", "checkout", "-q", "--detach", head)
        doctored = self.b.repo.read("CHANGELOG.md").replace("- E1.", "- E1.\n\n- E2.")
        head = self.b.repo.commit("docs: sync release metadata for v2.63.1", files={"CHANGELOG.md": doctored})
        sh(self.b.path, "git", "checkout", "-q", "main")
        ok, msgs, summary = self.b.check(base, head)
        self.assertFalse(ok)
        self.assertEqual(msgs[1], "[2.63.0] (tag v2.63.0 does not contain it): - E2.")
        self.assertEqual(summary, "files 1 untagged entry under [2.63.0]")

    def test_a_push_that_conflicts_with_two_filed_sections_fails(self):
        self.b.ship(2, "- E2.")
        self.b.repo.tag("v2.63.1")
        head = self.b.metadata("2.63.1", self.b.repo.head())
        main = self.b.ship(3, "- E3.")
        ok, msgs, _ = self.b.check(main, head)
        self.assertFalse(ok)
        self.assertIn("conflicts in: CHANGELOG.md", msgs[0])

    def test_a_tagged_entry_reworded_on_main_since_still_counts(self):
        text = self.b.repo.read("CHANGELOG.md").replace("- E1.", "- E1.\n  With the measured numbers added.")
        main = self.b.repo.commit("docs(changelog): reword", files={"CHANGELOG.md": text})
        head = self.b.metadata("2.63.0", main)
        self.assertEqual([e.lines[0] for e in cr.section_entries(gate.merged_changelog(self.b.path, main, head)[0],
                                                                  "2.63.0")],
                         ["- E1."])
        self.assertIn("  With the measured numbers added.", gate.merged_changelog(self.b.path, main, head)[0])
        ok, msgs, _ = self.b.check(main, head)
        self.assertTrue(ok, msgs)

    def test_a_section_without_a_tag_fails(self):
        text = self.b.repo.read("CHANGELOG.md").replace("## [Unreleased]\n", "## [Unreleased]\n\n## [2.64.0] - 2026-11-03\n\n- E9.\n")
        sh(self.b.path, "git", "checkout", "-q", "--detach", self.head)
        head = self.b.repo.commit("docs: sync release metadata for v2.64.0", files={"CHANGELOG.md": text})
        sh(self.b.path, "git", "checkout", "-q", "main")
        ok, msgs, _ = self.b.check(self.base, head)
        self.assertFalse(ok)
        self.assertIn("[2.64.0] (there is no tag v2.64.0): - E9.", "\n".join(msgs))

    def test_the_cli_exits_1_and_writes_the_status_description(self):
        main = self.b.ship(2, "- E2.")
        with tempfile.NamedTemporaryFile("r", suffix=".txt") as summary:
            out = subprocess.run(["python3", str(REPO / "scripts/ci/check_release_metadata_merge.py"), "--repo",
                                  self.b.path, "--base", main, "--head", self.head, "--summary-file", summary.name],
                                 capture_output=True, text=True)
            self.assertEqual(out.returncode, 1, out.stderr)
            self.assertIn("::error::", out.stdout)
            self.assertEqual(Path(summary.name).read_text().strip(), "files 1 untagged entry under [2.63.0]")


# The real #1884: tag v2.395.0 was cut at b6ab19be7 and its metadata branch
# (9dd696089) was built on it; #1885 merged 9e53785c2 first, and the squash
# merge 9c73e4d28 filed #1885's entry under [2.395.0] (moved back by #1886).
REAL = {"tag_base": "b6ab19be716952831a007b17994311756437849b",
        "moved_main": "9e53785c2", "squash": "9c73e4d28", "head": "9dd696089"}


def have(*revs):
    return all(subprocess.run(["git", "cat-file", "-e", f"{r}^{{commit}}"], cwd=REPO,
                              capture_output=True).returncode == 0 for r in revs)


class Replay1884(unittest.TestCase):
    """Needs the full history and the tags v2.394.0 and v2.395.0. The changelog
    workflow checks out everything and sets LVP_REQUIRE_REAL_HISTORY=1, so the
    replay never skips there."""

    def setUp(self):
        needed = (REAL["tag_base"], REAL["moved_main"], REAL["squash"], "v2.394.0", "v2.395.0")
        if not have(*needed):
            if os.environ.get("LVP_REQUIRE_REAL_HISTORY") == "1":
                self.fail(f"the replay needs the full history and tags: {needed}")
            self.skipTest("needs the full history and the release tags")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        # A shared clone: the real objects, refs and tags, and no write to this checkout.
        self.path = os.path.join(self.tmp.name, "repo")
        sh(self.tmp.name, "git", "clone", "-q", "--shared", "--no-checkout", str(REPO), self.path)
        sh(self.path, "git", "config", "user.email", "t@example.com")
        sh(self.path, "git", "config", "user.name", "t")
        sh(self.path, "git", "config", "commit.gpgsign", "false")
        self.head = self.rebuild_head()

    def rebuild_head(self):
        """The metadata commit of v2.395.0 on b6ab19be7, as release_metadata.py generates its CHANGELOG."""
        text = cr.apply_missing(cr.changelog_at(self.path, REAL["tag_base"]), self.path, "2.395.0")
        if have(REAL["head"]):  # the real branch head, where the pull request refs were fetched
            self.assertEqual(text, cr.changelog_at(REPO, REAL["head"]))
        blob = subprocess.run(["git", "hash-object", "-w", "--stdin"], cwd=self.path, input=text,
                              capture_output=True, text=True, check=True).stdout.strip()
        env = {**os.environ, "GIT_INDEX_FILE": os.path.join(self.tmp.name, "index")}
        subprocess.run(["git", "read-tree", REAL["tag_base"]], cwd=self.path, env=env, check=True)
        subprocess.run(["git", "update-index", "--cacheinfo", f"100644,{blob},CHANGELOG.md"], cwd=self.path,
                       env=env, check=True)
        tree = subprocess.run(["git", "write-tree"], cwd=self.path, env=env, capture_output=True, text=True,
                              check=True).stdout.strip()
        return subprocess.run(["git", "commit-tree", tree, "-p", REAL["tag_base"], "-m",
                               "docs: sync release metadata for v2.395.0"], cwd=self.path, capture_output=True,
                              text=True, check=True).stdout.strip()

    def test_the_merge_is_the_squash_that_landed(self):
        text, conflicts = gate.merged_changelog(self.path, REAL["moved_main"], self.head)
        self.assertEqual(conflicts, [])
        self.assertEqual(text, cr.changelog_at(self.path, REAL["squash"]))

    def test_green_on_the_main_it_was_built_on(self):
        ok, msgs, _ = gate.check(self.path, REAL["tag_base"], self.head)
        self.assertTrue(ok, msgs)

    def test_red_after_1885_merged_naming_its_entry(self):
        ok, msgs, summary = gate.check(self.path, REAL["moved_main"], self.head)
        self.assertFalse(ok)
        self.assertEqual(len(msgs), 3, msgs)
        self.assertTrue(msgs[1].startswith("[2.395.0] (tag v2.395.0 does not contain it): - A `/label/{name}/values` "
                                           "answer for a high-cardinality label"), msgs[1])
        self.assertEqual(summary, "files 1 untagged entry under [2.395.0]")


# ---- the workflow ----------------------------------------------------------

FAKE_GH = r"""#!/usr/bin/env python3
import json, os, subprocess, sys
d = os.environ["FAKE_DIR"]
args = sys.argv[1:]
route = next(a for a in args if a.startswith("repos/"))
if "/statuses/" in route:
    fields = dict(args[i + 1].split("=", 1) for i, a in enumerate(args) if a == "-f")
    fields["sha"] = route.rsplit("/", 1)[1]
    with open(os.path.join(d, "statuses.jsonl"), "a") as fh:
        fh.write(json.dumps(fields) + "\n")
    sys.exit(0)
path = os.path.join(d, "open.json" if "/pulls?" in route else "pr.json")
if "--jq" in args:
    sys.exit(subprocess.run(["jq", "-r", args[args.index("--jq") + 1], path]).returncode)
sys.stdout.write(open(path).read())
"""


def step_script(name):
    """The run: text of a step, read without a YAML parser."""
    lines = WORKFLOW.read_text().splitlines()
    start = lines.index(f"      - name: {name}")
    run = next(i for i in range(start, len(lines)) if lines[i] == "        run: |")
    body = []
    for line in lines[run + 1:]:
        if line.strip() and not line.startswith(" " * 10):
            break
        body.append(line[10:])
    return "\n".join(body)


FIND = "Find the release metadata pull requests and mark them pending"
CHECK = "Check what each merge files under a release"


@unittest.skipUnless(shutil.which("jq") and shutil.which("bash"), "needs jq and bash")
class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.b = Branches()
        self.addCleanup(self.b.repo.close)
        sh(self.b.path, "git", "checkout", "-q", "-B", "main")
        self.b.ship(1, "- E1.")
        self.b.repo.tag("v2.63.0")
        self.built_on = self.b.repo.head()
        self.head = self.b.metadata("2.63.0", self.built_on)
        sh(self.b.path, "git", "update-ref", "refs/pull/7/head", self.head)
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        (self.tmp / "bin").mkdir()
        gh = self.tmp / "bin" / "gh"
        gh.write_text(FAKE_GH)
        gh.chmod(gh.stat().st_mode | stat.S_IEXEC)
        # The job's checkout of main: a clone of the origin with the scripts main runs.
        self.checkout = self.tmp / "checkout"
        sh(str(self.tmp), "git", "clone", "-q", self.b.path, str(self.checkout))
        (self.checkout / "scripts").symlink_to(REPO / "scripts")

    def open_prs(self, *prs):
        (self.tmp / "open.json").write_text(json.dumps([
            {"number": n, "head": {"ref": ref, "sha": sha, "repo": {"full_name": repo}},
             "base": {"repo": {"full_name": "acme/repo"}}} for n, ref, sha, repo in prs]))

    def run_steps(self, event, number=""):
        out = self.tmp / "output"
        out.write_text("")
        env = {**os.environ, "PATH": f"{self.tmp / 'bin'}:{os.environ['PATH']}", "FAKE_DIR": str(self.tmp),
               "GH_TOKEN": "unused", "REPO": "acme/repo", "CONTEXT": "release-metadata-merge",
               "RUN_URL": "https://example.invalid/run", "EVENT": event, "PR_NUMBER": number,
               "RUNNER_TEMP": str(self.tmp), "GITHUB_OUTPUT": str(out)}
        find = subprocess.run(["bash", "-c", step_script(FIND)], env=env, capture_output=True, text=True)
        self.assertEqual(find.returncode, 0, find.stderr + find.stdout)
        count = dict(l.split("=", 1) for l in out.read_text().split()).get("count")
        check = None
        if count != "0":
            check = subprocess.run(["bash", "-c", step_script(CHECK)], cwd=self.checkout, env=env,
                                   capture_output=True, text=True)
        log = self.tmp / "statuses.jsonl"
        statuses = [json.loads(l) for l in log.read_text().splitlines()] if log.exists() else []
        return statuses, check

    def test_a_push_to_main_turns_a_green_branch_red(self):
        # The branch was green on the main it was built on.
        self.open_prs((7, "release/metadata-v2.63.0", self.head, "acme/repo"))
        statuses, check = self.run_steps("push")
        self.assertEqual([(s["sha"], s["state"]) for s in statuses], [(self.head, "pending"), (self.head, "success")])
        # Another pull request ships an entry to main: the same head goes pending at once, then red.
        self.b.ship(2, "- E2.")
        (self.tmp / "statuses.jsonl").unlink()
        statuses, check = self.run_steps("push")
        self.assertEqual([(s["sha"], s["state"], s["context"]) for s in statuses],
                         [(self.head, "pending", "release-metadata-merge"),
                          (self.head, "failure", "release-metadata-merge")])
        self.assertEqual(statuses[1]["description"], "files 1 untagged entry under [2.63.0]")
        self.assertIn("::error::", check.stdout)
        self.assertIn("- E2.", check.stdout)
        # The push run itself stays green: the status carries the result.
        self.assertEqual(check.returncode, 0, check.stderr)

    def test_a_pull_request_run_fails_with_its_status(self):
        self.b.ship(2, "- E2.")
        (self.tmp / "pr.json").write_text(json.dumps(
            {"head": {"ref": "release/metadata-v2.63.0", "sha": self.head, "repo": {"full_name": "acme/repo"}}}))
        statuses, check = self.run_steps("pull_request_target", "7")
        self.assertEqual([s["state"] for s in statuses], ["pending", "failure"])
        self.assertEqual(check.returncode, 1)

    def test_other_pull_requests_get_a_success_status_without_a_checkout(self):
        for ref, repo in (("feature/x", "acme/repo"), ("release/metadata-v2.63.0", "someone/fork")):
            (self.tmp / "pr.json").write_text(json.dumps(
                {"head": {"ref": ref, "sha": "a" * 40, "repo": {"full_name": repo}}}))
            log = self.tmp / "statuses.jsonl"
            if log.exists():
                log.unlink()
            statuses, check = self.run_steps("pull_request_target", "8")
            self.assertIsNone(check)
            self.assertEqual([(s["sha"], s["state"], s["description"]) for s in statuses],
                             [("a" * 40, "success", "not a release metadata pull request")])

    def test_a_push_checks_only_open_metadata_branches_of_this_repository(self):
        self.open_prs((7, "release/metadata-v2.63.0", self.head, "acme/repo"),
                      (8, "feature/x", "b" * 40, "acme/repo"),
                      (9, "release/metadata-v2.63.0", "c" * 40, "someone/fork"))
        statuses, _ = self.run_steps("push")
        self.assertEqual({s["sha"] for s in statuses}, {self.head})

    def test_no_open_metadata_pull_request_posts_nothing(self):
        self.open_prs()
        statuses, check = self.run_steps("push")
        self.assertEqual(statuses, [])
        self.assertIsNone(check)


class WorkflowShape(unittest.TestCase):
    def test_least_privilege_and_no_secrets(self):
        text = WORKFLOW.read_text()
        self.assertIn("permissions: {}", text)
        job = text.split("    permissions:\n", 1)[1].split("    env:", 1)[0]
        self.assertEqual(sorted(l.strip() for l in job.splitlines() if l.strip()),
                         ["contents: read", "pull-requests: read", "statuses: write"])
        self.assertNotIn("secrets.", text)
        self.assertIn("ref: main", text)
        self.assertIn("persist-credentials: false", text)

    def test_it_runs_on_every_push_to_main_and_on_the_pull_request(self):
        text = WORKFLOW.read_text()
        self.assertIn("  push:\n    branches: [main]\n", text)
        self.assertIn("  pull_request_target:\n    branches: [main]\n    types: [opened, synchronize, reopened]\n",
                      text)
        self.assertNotIn("paths", text.split("permissions: {}", 1)[0])


if __name__ == "__main__":
    unittest.main()
