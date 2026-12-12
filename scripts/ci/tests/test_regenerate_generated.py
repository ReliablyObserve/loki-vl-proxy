"""scripts/ci/regenerate_generated.py: the two-pass regeneration, the rolling bot pull request (against the fake gh
and commit_via_api.sh of the release metadata tests) and the 24-hour pending check."""

import contextlib
import datetime as dt
import io
import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.ci import generated_files as gf
from scripts.ci import regenerate_generated as rg
from scripts.ci.tests.release_repo import sh
from scripts.ci.tests.test_release_metadata import MetadataCase

CENSUS = "conformance/reports/census.md"
GAPS = "conformance/reports/parity-gaps.md"


def quiet(fn, *args, **kwargs):
    with contextlib.redirect_stdout(io.StringIO()):
        return fn(*args, **kwargs)


class RegenerateTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        for args in (("init", "-q", "-b", "main"), ("config", "user.email", "t@example.com"),
                     ("config", "user.name", "t"), ("config", "commit.gpgsign", "false")):
            subprocess.run(["git", *args], cwd=self.root, check=True, capture_output=True)
        for path in (CENSUS, GAPS):
            (self.root / path).parent.mkdir(parents=True, exist_ok=True)
            (self.root / path).write_text("old\n")
        subprocess.run(["git", "add", "-A"], cwd=self.root, check=True)
        subprocess.run(["git", "commit", "-qm", "base"], cwd=self.root, check=True)

    def test_the_owned_files_that_differ_from_the_commit(self):
        def run(root, steps):
            (Path(root) / CENSUS).write_text("new\n")
        self.assertEqual(rg.regenerate(str(self.root), steps=[], run=run), [CENSUS])

    def test_nothing_differs_when_main_is_in_step(self):
        self.assertEqual(rg.regenerate(str(self.root), steps=[], run=lambda root, steps: None), [])

    def test_a_generator_that_is_not_deterministic_fails(self):
        calls = []

        def run(root, steps):
            calls.append(1)
            (Path(root) / GAPS).write_text(f"run {len(calls)}\n")
        with self.assertRaisesRegex(RuntimeError, "not deterministic"):
            rg.regenerate(str(self.root), steps=[], run=run)

    def test_the_generators_run_in_the_gate_order_after_the_wiring(self):
        steps = rg.generators()
        self.assertEqual(steps[0], ("wire.py", ()))
        self.assertIn(("census.py", ()), steps)
        self.assertIn(("perf_evidence.py", ("--quality-summary", "README.md")), steps)
        self.assertLess(steps.index(("parity_gaps.py", ())), steps.index(("perf_evidence.py", ("--quality-summary", "README.md"))))


class PendingTest(unittest.TestCase):
    NOW = dt.datetime(2026, 12, 12, 12, 0, tzinfo=dt.timezone.utc)

    def test_a_pull_request_older_than_a_day_is_overdue(self):
        prs = [{"number": 1, "createdAt": "2026-12-11T11:59:00Z"}, {"number": 2, "createdAt": "2026-12-11T12:01:00Z"}]
        self.assertEqual([p["number"] for p in rg.overdue(prs, self.NOW, 24)], [1])

    def test_no_pull_request_is_never_overdue(self):
        self.assertEqual(rg.overdue([], self.NOW, 24), [])

    def test_main_in_step_passes_without_a_pull_request(self):
        self.assertTrue(rg.pending_state([], [], self.NOW, 24)[0])

    def test_stale_files_held_by_a_young_bot_pull_request_are_pending(self):
        ok, message = rg.pending_state([CENSUS], [{"number": 7, "createdAt": "2026-12-12T08:00:00Z"}], self.NOW, 24)
        self.assertTrue(ok)
        self.assertIn("regeneration pending: #7", message)

    def test_stale_files_without_a_bot_pull_request_fail(self):
        ok, message = rg.pending_state([CENSUS], [], self.NOW, 24)
        self.assertFalse(ok)
        self.assertIn("no bot/regenerate-generated pull request is open", message)

    def test_stale_files_held_for_more_than_a_day_fail(self):
        ok, message = rg.pending_state([CENSUS], [{"number": 7, "createdAt": "2026-12-11T08:00:00Z"}], self.NOW, 24)
        self.assertFalse(ok)
        self.assertIn("more than 24 hours", message)

    def test_the_cli_asks_nothing_when_main_is_in_step(self):
        with tempfile.TemporaryDirectory() as directory:
            listing = Path(directory) / "pending.txt"
            listing.write_text("")
            # No GH_TOKEN and no gh: an empty list never calls GitHub.
            self.assertEqual(quiet(rg.main, ["pending", "--pending-files", str(listing)]), 0)


class PublishTest(MetadataCase):
    SLUG = "owner/repo"

    def setUp(self):
        super().setUp()
        self.base = sh(str(self.work), "git", "rev-parse", "HEAD")

    def regenerated(self, text):
        path = Path(self.work) / CENSUS
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)

    def gh_log(self):
        path = self.dir / "fake" / "gh.jsonl"
        return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []

    def prs(self):
        path = self.dir / "fake" / "prs.json"
        return json.loads(path.read_text()) if path.exists() else []

    def publish(self, files, dry_run=False):
        return quiet(rg.publish, str(self.work), self.SLUG, "token", self.base, files, dry_run=dry_run)

    def test_a_change_opens_one_pull_request_with_auto_merge(self):
        self.regenerated("census 2\n")
        number = self.publish([CENSUS])
        self.assertIsNotNone(number)
        commits = self.commits()
        self.assertEqual(len(commits), 1)
        self.assertEqual((commits[0]["branch"], commits[0]["base"], commits[0]["files"]),
                         (rg.TMP_BRANCH, self.base, [CENSUS]))
        self.fetch_branch(gf.BOT_BRANCH)
        self.assertEqual(self.show(gf.BOT_BRANCH, CENSUS), "census 2")
        ops = [entry["op"] for entry in self.gh_log()]
        self.assertEqual(ops.count("create"), 1)
        self.assertEqual(ops[-1], "merge")
        self.assertEqual([p["headRefName"] for p in self.prs() if p["state"] == "OPEN"], [gf.BOT_BRANCH])

    def test_a_second_change_moves_the_branch_and_keeps_the_pull_request(self):
        self.regenerated("census 2\n")
        first = self.publish([CENSUS])
        self.regenerated("census 3\n")
        second = self.publish([CENSUS])
        self.assertEqual(first, second)
        ops = [entry["op"] for entry in self.gh_log()]
        self.assertEqual(ops.count("create"), 1)
        self.assertIn("edit", ops)
        self.assertIn("patch", ops)  # the branch moved in one step
        self.fetch_branch(gf.BOT_BRANCH)
        self.assertEqual(self.show(gf.BOT_BRANCH, CENSUS), "census 3")

    def test_main_in_step_closes_the_open_pull_request(self):
        self.regenerated("census 2\n")
        number = self.publish([CENSUS])
        self.assertIsNone(self.publish([]))
        closed = (self.dir / "fake" / "closed.txt").read_text().split()
        self.assertEqual(closed, [str(number)])
        self.assertEqual([p for p in self.prs() if p["state"] == "OPEN"], [])

    def test_a_refused_move_recreates_the_branch_and_opens_a_new_pull_request(self):
        self.regenerated("census 2\n")
        first = self.publish([CENSUS])
        import os
        os.environ["FAIL_PATCH"] = "1"
        self.addCleanup(lambda: os.environ.pop("FAIL_PATCH", None))
        self.regenerated("census 3\n")
        second = self.publish([CENSUS])
        self.assertNotEqual(first, second)
        self.assertEqual([p["number"] for p in self.prs() if p["state"] == "OPEN"], [second])

    def test_a_dry_run_calls_nothing(self):
        self.regenerated("census 2\n")
        self.assertIsNone(self.publish([CENSUS], dry_run=True))
        self.assertEqual(self.commits(), [])
        self.assertEqual(self.gh_log(), [])

    def test_the_cli_refuses_a_file_the_bot_does_not_own(self):
        listing = self.dir / "changed.txt"
        listing.write_text("internal/proxy/a.go\n")
        code = quiet(rg.main, ["publish", "--root", str(self.work), "--base", self.base, "--changed-from", str(listing)])
        self.assertEqual(code, 1)
        self.assertEqual(self.commits(), [])


if __name__ == "__main__":
    unittest.main()
