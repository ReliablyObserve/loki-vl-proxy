"""The changelog-merge gate: a pull request's CHANGELOG entries stay under
[Unreleased] in its merge with the current main.

The synthetic cases build main, its releases and pull request branches with the
release logic itself (release_repo.Repo). The replays rebuild #1901, whose
entry the squash merge filed under [2.397.0], from real commits of this
repository. The workflow tests run the two steps of changelog-merge.yaml with a
stand-in gh against a local origin. The PR-time gate (check_changelog_pr.py)
is run on the same branches, since it judges the merge result too.
"""

import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from scripts.ci import changelog_release as cr
from scripts.ci import check_changelog_merge as gate
from scripts.ci.tests.release_repo import Repo, sh

REPO = Path(__file__).resolve().parents[3]
WORKFLOW = REPO / ".github" / "workflows" / "changelog-merge.yaml"
SHIP = "internal/proxy/{}.go"


class Branches:
    """A Repo with main, its releases and pull request branches cut from it."""

    def __init__(self):
        self.repo = Repo()
        self.path = self.repo.path
        sh(self.path, "git", "checkout", "-q", "-B", "main")

    def ship(self, number, entry):
        return self.repo.commit(f"fix: change (#{number})", files={SHIP.format(f"pr{number}"): "x"}, entry=entry)

    def branch(self, on, subject, files=None, entry=None, text=None):
        """A pull request commit on `on`; main is left as it was."""
        sh(self.path, "git", "checkout", "-q", "--detach", on)
        if text is not None:
            files = {**(files or {}), "CHANGELOG.md": text}
        sha = self.repo.commit(subject, files=files, entry=entry)
        sh(self.path, "git", "checkout", "-q", "main")
        return sha

    def update_branch(self, head, main):
        """GitHub's "Update branch": main merged into the pull request head."""
        sh(self.path, "git", "checkout", "-q", "--detach", head)
        sh(self.path, "git", "merge", "-q", "--no-edit", main)
        sha = self.repo.head()
        sh(self.path, "git", "checkout", "-q", "main")
        return sha

    def release(self, version):
        """Tag main and merge its release metadata, as the release bot does."""
        self.repo.tag(f"v{version}")
        return self.repo.merge_metadata(version)

    def check(self, base, head):
        return gate.check(self.path, base, head)

    def pr_gate(self, base, head):
        """check_changelog_pr.py on this repository: (exit code, output)."""
        out = subprocess.run([sys.executable, str(REPO / "scripts/ci/check_changelog_pr.py"), "--repo", self.path,
                              "--base", base, "--head", head], capture_output=True, text=True)
        return out.returncode, out.stdout + out.stderr


class GateTests(unittest.TestCase):
    def setUp(self):
        self.b = Branches()
        self.addCleanup(self.b.repo.close)
        self.cut = self.b.ship(1, "- E1.")
        self.head = self.b.branch(self.cut, "fix: a change (#5)", files={SHIP.format("p5"): "x"}, entry="- P5.")

    def test_a_branch_on_the_current_main_passes(self):
        ok, msgs, summary = self.b.check(self.cut, self.head)
        self.assertTrue(ok, msgs)
        self.assertEqual(summary, "entries stay under [Unreleased]")
        self.assertEqual(self.b.pr_gate(self.cut, self.head)[0], 0)

    def test_a_pull_request_that_leaves_changelog_alone_passes_whatever_main_did(self):
        head = self.b.branch(self.cut, "test: more cases", files={"internal/proxy/x_test.go": "x"})
        main = self.b.release("2.63.0")
        ok, msgs, summary = self.b.check(main, head)
        self.assertTrue(ok, msgs)
        self.assertEqual(summary, "does not change CHANGELOG.md")

    def test_a_release_cut_while_open_turns_it_red_and_names_the_entry(self):
        main = self.b.release("2.63.0")
        # The merge files the pull request's entry under the new release, without a conflict.
        text, conflicts = gate.merged_changelog(self.b.path, main, self.head)
        self.assertEqual(conflicts, [])
        self.assertEqual([e.lines[0] for e in cr.section_entries(text, "2.63.0")], ["- E1.", "- P5."])
        ok, msgs, summary = self.b.check(main, self.head)
        self.assertFalse(ok)
        report = "\n".join(msgs)
        # "- P5." reads 80% like the shipped "- E1.", which main's section already lists.
        self.assertIn("[2.63.0] (tag v2.63.0 does not contain it): - P5.", report)
        self.assertNotIn("- E1.", report)
        self.assertIn("stale across a release", report)
        self.assertIn("back to [Unreleased]", report)
        self.assertEqual(summary, "files 1 untagged entry under [2.63.0]")
        # The PR-time gate judges the same merge.
        code, out = self.b.pr_gate(main, self.head)
        self.assertEqual(code, 1, out)
        self.assertIn("changes a released version section", out)

    def test_the_branch_rebased_onto_the_release_passes(self):
        main = self.b.release("2.63.0")
        rebased = self.b.branch(main, "fix: a change (#5)", files={SHIP.format("p5"): "x"}, entry="- P5.")
        ok, msgs, _ = self.b.check(main, rebased)
        self.assertTrue(ok, msgs)
        self.assertEqual(self.b.pr_gate(main, rebased)[0], 0)

    def test_an_update_branch_merge_that_moved_the_entry_is_red(self):
        main = self.b.release("2.63.0")
        updated = self.b.update_branch(self.head, main)
        self.assertIn("- P5.", [e.lines[0] for e in cr.section_entries(cr.changelog_at(self.b.path, updated),
                                                                         "2.63.0")])
        ok, msgs, summary = self.b.check(main, updated)
        self.assertFalse(ok)
        self.assertNotIn("stale", "\n".join(msgs))  # up to date; the entry itself is misfiled
        self.assertEqual(summary, "files 1 untagged entry under [2.63.0]")
        self.assertEqual(self.b.pr_gate(main, updated)[0], 1)

    def test_a_stale_branch_whose_merge_files_nothing_wrong_is_still_red(self):
        # The branch edits CHANGELOG.md away from [Unreleased], so its merge files
        # no entry under the release; it is still stale across the release and
        # must be updated before it merges.
        text = cr.changelog_at(self.b.path, self.cut).replace("# Changelog\n", "# Changelog\n\nAll changes.\n", 1)
        head = self.b.branch(self.cut, "docs: changelog preamble", text=text)
        main = self.b.release("2.63.0")
        self.assertEqual(gate.merged_changelog(self.b.path, main, head)[1], [])
        ok, msgs, summary = self.b.check(main, head)
        self.assertFalse(ok)
        self.assertEqual(len(msgs), 2, msgs)
        self.assertTrue(msgs[0].startswith("main ") and "has released [2.63.0] since this branch was cut" in msgs[0],
                        msgs)
        self.assertEqual(summary, "branch predates [2.63.0]; update it and keep entries under [Unreleased]")
        # Updated, it is green.
        ok, msgs, _ = self.b.check(main, self.b.update_branch(head, main))
        self.assertTrue(ok, msgs)

    def test_a_conflict_in_changelog_is_red(self):
        main = self.b.ship(2, "- E2.")  # the same spot of [Unreleased] as the branch's entry
        ok, msgs, summary = self.b.check(main, self.head)
        self.assertFalse(ok)
        self.assertIn("conflicts in CHANGELOG.md", msgs[0])
        self.assertEqual(summary, "CHANGELOG.md conflicts with main; update the branch")
        code, out = self.b.pr_gate(main, self.head)
        self.assertEqual(code, 1)
        self.assertIn("CHANGELOG.md conflicts with the base", out)

    def test_a_conflict_elsewhere_still_reads_the_merged_changelog(self):
        head = self.b.branch(self.cut, "fix: b (#8)", files={SHIP.format("pr1"): "branch"}, entry="- P8.")
        main = self.b.repo.commit("refactor: a", files={SHIP.format("pr1"): "main"})
        text, conflicts = gate.merged_changelog(self.b.path, main, head)
        self.assertEqual(conflicts, [SHIP.format("pr1")])
        self.assertIn("- P8.", text)
        ok, msgs, _ = self.b.check(main, head)
        self.assertTrue(ok, msgs)

    def test_a_history_fix_moving_an_entry_back_passes_both_gates(self):
        main = self.b.release("2.63.0")
        text = cr.changelog_at(self.b.path, main)
        broken = text.replace("- E1.\n", "- E1.\n\n- P5.\n")
        main = self.b.repo.commit("fix: a change (#5)", files={SHIP.format("p5"): "x", "CHANGELOG.md": broken})
        fixed = broken.replace("\n- P5.\n", "\n").replace("## [Unreleased]\n", "## [Unreleased]\n\n### Fixed\n\n- P5.\n")
        head = self.b.branch(main, "docs(changelog): move the P5 entry back to Unreleased", text=fixed)
        ok, msgs, _ = self.b.check(main, head)
        self.assertTrue(ok, msgs)
        code, out = self.b.pr_gate(main, head)
        self.assertEqual(code, 0, out)

    def test_a_changelog_only_history_fix_that_leaves_unreleased_is_not_a_metadata_sync(self):
        # #1935: an entry listed under two releases is dropped from the one whose tag lacks it.
        self.b.release("2.63.0")
        main = self.b.ship(2, "- E2.")
        self.b.release("2.63.1")
        text = cr.changelog_at(self.b.path, "HEAD")
        doubled = text.replace("### Fixed\n\n- E1.", "### Fixed\n\n- E2.\n\n- E1.")
        main = self.b.repo.commit("docs: sync release metadata for v2.63.1 (#9)", files={"CHANGELOG.md": doubled})
        head = self.b.branch(main, "docs(changelog): list E2 only under 2.63.1", text=text)
        code, out = self.b.pr_gate(main, head)
        self.assertEqual(code, 0, out)
        self.assertTrue(self.b.check(main, head)[0])
        # The same change under another subject is still held by the metadata sync rule.
        other = self.b.branch(main, "docs: drop a line", text=text)
        code, out = self.b.pr_gate(main, other)
        self.assertEqual(code, 1, out)
        self.assertIn("release metadata sync must materialize", out)

    def test_a_history_fix_filing_an_untagged_entry_is_red(self):
        text = cr.changelog_at(self.b.path, self.cut).replace("- Old entry.", "- Old entry.\n\n- Never shipped.")
        head = self.b.branch(self.cut, "docs(changelog): file an entry", text=text)
        ok, msgs, summary = self.b.check(self.cut, head)
        self.assertFalse(ok)
        self.assertIn("[2.62.0] (tag v2.62.0 does not contain it): - Never shipped.", "\n".join(msgs))
        code, out = self.b.pr_gate(self.cut, head)
        self.assertEqual(code, 1, out)
        self.assertIn("tag v2.62.0 does not contain it", out)

    def test_a_history_fix_dropping_a_shipped_entry_is_red(self):
        main = self.b.release("2.63.0")
        text = cr.changelog_at(self.b.path, main)
        head = self.b.branch(main, "docs(changelog): drop an entry", text=text.replace("- E1.\n", "", 1))
        ok, msgs, summary = self.b.check(main, head)
        self.assertFalse(ok)
        self.assertIn("[2.63.0] (tag v2.63.0 contains it): - E1.", "\n".join(msgs))
        self.assertEqual(summary, "drops 1 tagged entry from [2.63.0]")
        code, out = self.b.pr_gate(main, head)
        self.assertEqual(code, 1, out)
        self.assertIn("drops entries from a version whose tag contains them", out)
        # Dropping the whole section is red as well.
        gone = text.replace("## [2.63.0] - 2026-11-03\n\n### Fixed\n\n- E1.\n\n", "", 1)
        self.assertNotIn("2.63.0", gone)
        head = self.b.branch(main, "docs(changelog): drop a release", text=gone)
        self.assertEqual(self.b.check(main, head)[2], "drops 1 tagged entry from [2.63.0]")
        self.assertEqual(self.b.pr_gate(main, head)[0], 1)

    def test_a_history_fix_rewording_a_shipped_entry_passes(self):
        main = self.b.release("2.63.0")
        text = cr.changelog_at(self.b.path, main).replace("- E1.\n", "- E1.\n  With the measured numbers.\n", 1)
        head = self.b.branch(main, "docs(changelog): reword an entry", text=text)
        ok, msgs, _ = self.b.check(main, head)
        self.assertTrue(ok, msgs)
        self.assertEqual(self.b.pr_gate(main, head)[0], 0)

    def test_metadata_mode_is_the_release_metadata_rule(self):
        self.b.repo.tag("v2.63.0")
        branch = self.b.branch(self.cut, "docs: sync release metadata for v2.63.0 (#9)",
                               text=cr.apply_missing(cr.changelog_at(self.b.path, self.cut), self.b.path, "2.63.0"))
        main = self.b.ship(2, "- E2 after the tag.")
        with tempfile.NamedTemporaryFile("r", suffix=".txt") as summary:
            out = subprocess.run([sys.executable, str(REPO / "scripts/ci/check_changelog_merge.py"), "--repo",
                                  self.b.path, "--base", main, "--head", branch, "--metadata", "--summary-file",
                                  summary.name], capture_output=True, text=True)
            self.assertEqual(out.returncode, 1, out.stderr)
            self.assertIn("refresh-metadata-pr", out.stdout)
            self.assertEqual(Path(summary.name).read_text().strip(), "files 1 untagged entry under [2.63.0]")

    def test_the_cli_exits_1_and_writes_the_status_description(self):
        main = self.b.release("2.63.0")
        with tempfile.NamedTemporaryFile("r", suffix=".txt") as summary:
            out = subprocess.run([sys.executable, str(REPO / "scripts/ci/check_changelog_merge.py"), "--repo",
                                  self.b.path, "--base", main, "--head", self.head, "--summary-file", summary.name],
                                 capture_output=True, text=True)
            self.assertEqual(out.returncode, 1, out.stderr)
            self.assertIn("::error::", out.stdout)
            self.assertEqual(Path(summary.name).read_text().strip(), "files 1 untagged entry under [2.63.0]")


# The real #1901: its branch was cut at 8d618275d. v2.397.0 was tagged there and
# its metadata merged as 9f97ffc0c; the squash 22573c581 then filed #1901's
# Security entry under [2.397.0] (moved back by #1904).
REAL = {"cut": "8d618275d57e97d9bb98235fdd8d6a8d94994423", "released": "9f97ffc0c",
        "squash": "22573c581", "history_fix": "d38b09507"}


def have(*revs):
    return all(subprocess.run(["git", "cat-file", "-e", f"{r}^{{commit}}"], cwd=REPO,
                              capture_output=True).returncode == 0 for r in revs)


class Replay1901(unittest.TestCase):
    """Needs the full history and the tags v2.396.0, v2.397.0, v2.401.0 and
    v2.402.0. The changelog workflow checks out everything and sets
    LVP_REQUIRE_REAL_HISTORY=1, so the replay never skips there."""

    def setUp(self):
        needed = (*REAL.values(), "v2.396.0", "v2.397.0", "v2.401.0", "v2.402.0")
        if not have(*needed):
            if os.environ.get("LVP_REQUIRE_REAL_HISTORY") == "1":
                self.fail(f"the replay needs the full history and tags: {needed}")
            self.skipTest("needs the full history and the release tags")
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        # A shared clone: the real objects, refs and tags, and no write to this checkout.
        self.path = os.path.join(self.tmp.name, "repo")
        sh(self.tmp.name, "git", "clone", "-q", "--shared", "--no-checkout", str(REPO), self.path)
        self.head = self.commit(REAL["cut"], self.branch_changelog(), "fix(security): resolve the open Semgrep "
                                "code-scanning alerts", files_of=REAL["squash"])

    def branch_changelog(self):
        """#1901's CHANGELOG: the lines its squash added, at the end of [Unreleased] on the cut."""
        diff = sh(self.path, "git", "diff", "-U0", f"{REAL['squash']}^", REAL["squash"], "--", "CHANGELOG.md")
        added = [l[1:] for l in diff.split("\n") if l.startswith("+") and not l.startswith("+++")]
        text = cr.changelog_at(self.path, REAL["cut"])
        anchor = "## [2.396.0] - 2026-11-29\n"
        self.assertIn(anchor, text)
        return text.replace(anchor, "\n".join(added) + "\n" + anchor, 1)

    def commit(self, parent, changelog, subject, files_of=None):
        """A commit on `parent` with this CHANGELOG and the other files `files_of` changed, as it has them."""
        blob = subprocess.run(["git", "hash-object", "-w", "--stdin"], cwd=self.path, input=changelog,
                              capture_output=True, text=True, check=True).stdout.strip()
        env = {**os.environ, "GIT_INDEX_FILE": os.path.join(self.tmp.name, "index"),
               "GIT_AUTHOR_NAME": "t", "GIT_AUTHOR_EMAIL": "t@example.com",
               "GIT_COMMITTER_NAME": "t", "GIT_COMMITTER_EMAIL": "t@example.com"}
        subprocess.run(["git", "read-tree", parent], cwd=self.path, env=env, check=True)
        subprocess.run(["git", "update-index", "--cacheinfo", f"100644,{blob},CHANGELOG.md"], cwd=self.path,
                       env=env, check=True)
        if files_of:
            for name in sh(self.path, "git", "diff", "--name-only", f"{files_of}^", files_of).split("\n"):
                if name and name != "CHANGELOG.md":
                    mode, _, sha = sh(self.path, "git", "ls-tree", files_of, "--", name).split("\t")[0].split()
                    subprocess.run(["git", "update-index", "--add", "--cacheinfo", f"{mode},{sha},{name}"],
                                   cwd=self.path, env=env, check=True)
        tree = subprocess.run(["git", "write-tree"], cwd=self.path, env=env, capture_output=True, text=True,
                              check=True).stdout.strip()
        return subprocess.run(["git", "commit-tree", tree, "-p", parent, "-m", subject], cwd=self.path, env=env,
                              capture_output=True, text=True, check=True).stdout.strip()

    def pr_gate(self, base, head):
        out = subprocess.run([sys.executable, str(REPO / "scripts/ci/check_changelog_pr.py"), "--repo", self.path,
                              "--base", base, "--head", head], capture_output=True, text=True)
        return out.returncode, out.stdout + out.stderr

    def test_the_merge_is_the_squash_that_landed(self):
        text, conflicts = gate.merged_changelog(self.path, REAL["released"], self.head)
        self.assertEqual(conflicts, [])
        self.assertEqual(text, cr.changelog_at(self.path, REAL["squash"]))

    def test_green_before_the_release(self):
        ok, msgs, _ = gate.check(self.path, REAL["cut"], self.head)
        self.assertTrue(ok, msgs)
        self.assertEqual(self.pr_gate(REAL["cut"], self.head)[0], 0)

    def test_red_after_the_release_naming_the_entry(self):
        ok, msgs, summary = gate.check(self.path, REAL["released"], self.head)
        self.assertFalse(ok)
        self.assertTrue(msgs[1].startswith("[2.397.0] (tag v2.397.0 does not contain it): - The open Semgrep "
                                           "code-scanning alerts"), msgs)
        self.assertIn("stale across a release", msgs[2])
        self.assertEqual(summary, "files 1 untagged entry under [2.397.0]")
        code, out = self.pr_gate(REAL["released"], self.head)
        self.assertEqual(code, 1, out)
        self.assertIn("changes a released version section", out)

    def test_1935_history_fix_passes(self):
        # The squash of #1935 on its parent: CHANGELOG.md only, docs(changelog), [Unreleased] unchanged.
        fix = REAL["history_fix"]
        self.assertEqual(self.pr_gate(f"{fix}^", fix)[0], 0)
        self.assertTrue(gate.check(self.path, f"{fix}^", fix)[0])


# ---- the workflow ----------------------------------------------------------

FAKE_GH = r"""#!/usr/bin/env python3
import json, os, subprocess, sys
d = os.environ["FAKE_DIR"]
args = sys.argv[1:]
route = next(a for a in args if a.startswith("repos/"))
history = os.path.join(d, "history.jsonl")
if "/statuses/" in route:
    if os.environ.get("FAKE_FAIL_POSTS"):
        sys.exit(1)
    fields = dict(args[i + 1].split("=", 1) for i, a in enumerate(args) if a == "-f")
    fields["sha"] = route.rsplit("/", 1)[1]
    for name in ("statuses.jsonl", "history.jsonl"):
        with open(os.path.join(d, name), "a") as fh:
            fh.write(json.dumps(fields) + "\n")
    sys.exit(0)
if route.endswith("/status"):  # the combined status of a commit: the latest per context
    sha = route.split("/")[-2]
    latest = {}
    if os.path.exists(history):
        for line in open(history):
            s = json.loads(line)
            if s["sha"] == sha:
                latest[s["context"]] = s
    path = os.path.join(d, "combined.json")
    json.dump({"statuses": list(latest.values())}, open(path, "w"))
else:
    path = os.path.join(d, "open.json" if "/pulls?" in route else "pr.json")
if "--jq" in args:
    sys.exit(subprocess.run(["jq", "-r", args[args.index("--jq") + 1], path]).returncode)
sys.stdout.write(open(path).read())
"""

# Runners have coreutils timeout; a local macOS may not.
FAKE_TIMEOUT = "#!/bin/sh\nshift\nexec \"$@\"\n"
# The post retries wait between attempts; the tests do not.
FAKE_SLEEP = "#!/bin/sh\nexit 0\n"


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


FIND = "Find the open pull requests and mark them pending"
CHECK = "Check what each merge files in CHANGELOG.md"


def pr(number, ref, sha, repo="acme/repo"):
    return {"number": number, "head": {"ref": ref, "sha": sha, "repo": {"full_name": repo} if repo else None},
            "base": {"repo": {"full_name": "acme/repo"}}}


@unittest.skipUnless(shutil.which("jq") and shutil.which("bash"), "needs jq and bash")
class WorkflowTests(unittest.TestCase):
    def setUp(self):
        self.b = Branches()
        self.addCleanup(self.b.repo.close)
        self.cut = self.b.ship(1, "- E1.")
        self.change = self.b.branch(self.cut, "fix: a change (#5)", files={SHIP.format("p5"): "x"}, entry="- P5.")
        self.quiet = self.b.branch(self.cut, "test: more (#6)", files={"internal/proxy/x_test.go": "x"})
        sh(self.b.path, "git", "update-ref", "refs/pull/5/head", self.change)
        sh(self.b.path, "git", "update-ref", "refs/pull/6/head", self.quiet)
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        (self.tmp / "bin").mkdir()
        tools = {"gh": FAKE_GH, "sleep": FAKE_SLEEP}
        if not shutil.which("timeout"):
            tools["timeout"] = FAKE_TIMEOUT
        for name, body in tools.items():
            tool = self.tmp / "bin" / name
            tool.write_text(body)
            tool.chmod(tool.stat().st_mode | stat.S_IEXEC)
        # The job's checkout of main: a clone of the origin with the scripts main runs.
        self.checkout = self.tmp / "checkout"
        sh(str(self.tmp), "git", "clone", "-q", self.b.path, str(self.checkout))
        (self.checkout / "scripts").symlink_to(REPO / "scripts")

    def open_prs(self, *prs):
        (self.tmp / "open.json").write_text(json.dumps(list(prs)))

    def run_steps(self, event, number="", fail_posts=False):
        out = self.tmp / "output"
        out.write_text("")
        log = self.tmp / "statuses.jsonl"
        if log.exists():
            log.unlink()
        env = {**os.environ, "PATH": f"{self.tmp / 'bin'}:{os.environ['PATH']}", "FAKE_DIR": str(self.tmp),
               "GH_TOKEN": "unused", "REPO": "acme/repo", "CONTEXT": "changelog-merge",
               "RUN_URL": "https://example.invalid/run", "EVENT": event, "PR_NUMBER": number,
               "RUNNER_TEMP": str(self.tmp), "GITHUB_OUTPUT": str(out)}
        if fail_posts:
            env["FAKE_FAIL_POSTS"] = "1"
        find = subprocess.run(["bash", "-c", step_script(FIND)], env=env, capture_output=True, text=True)
        self.assertEqual(find.returncode, 0, find.stderr + find.stdout)
        outputs = dict(l.split("=", 1) for l in out.read_text().split())
        self.outputs = outputs
        count = outputs.get("count")
        check = None
        if count != "0":
            check = subprocess.run(["bash", "-c", step_script(CHECK)], cwd=self.checkout, env=env,
                                   capture_output=True, text=True)
        statuses = [json.loads(l) for l in log.read_text().splitlines()] if log.exists() else []
        return statuses, check

    def test_a_release_on_main_turns_every_open_changelog_pull_request_red(self):
        self.open_prs(pr(5, "feature/x", self.change), pr(6, "feature/y", self.quiet))
        statuses, check = self.run_steps("push")
        self.assertEqual([(s["sha"], s["state"]) for s in statuses],
                         [(self.change, "pending"), (self.quiet, "pending"),
                          (self.change, "success"), (self.quiet, "success")])
        # A release is cut and its metadata merged: the open pull requests go pending at once, then
        # the one whose entry the merge files under the release turns red.
        self.assertEqual(statuses[3]["description"], "does not change CHANGELOG.md")
        self.b.release("2.63.0")
        statuses, check = self.run_steps("push")
        # The pull request that does not change CHANGELOG.md is settled: its verdict does not depend on main.
        self.assertEqual([(s["sha"], s["state"], s["context"]) for s in statuses],
                         [(self.change, "pending", "changelog-merge"), (self.change, "failure", "changelog-merge")])
        self.assertEqual(statuses[1]["description"], "files 1 untagged entry under [2.63.0]")
        self.assertIn("::error::", check.stdout)
        # The push run itself stays green: the statuses carry the result.
        self.assertEqual(check.returncode, 0, check.stderr)

    def test_a_pull_request_run_fails_with_its_status(self):
        self.b.release("2.63.0")
        (self.tmp / "pr.json").write_text(json.dumps(pr(5, "feature/x", self.change)))
        statuses, check = self.run_steps("pull_request_target", "5")
        self.assertEqual([s["state"] for s in statuses], ["pending", "failure"])
        self.assertEqual(check.returncode, 1)

    def test_a_fork_pull_request_is_checked_like_any_other(self):
        self.b.release("2.63.0")
        for repo in ("someone/fork", None):  # a deleted fork has no head repository
            (self.tmp / "pr.json").write_text(json.dumps(pr(5, "release/metadata-v2.63.0", self.change, repo)))
            statuses, check = self.run_steps("pull_request_target", "5")
            self.assertEqual([s["state"] for s in statuses], ["pending", "failure"])
            self.assertIn("(change)", check.stdout)
            self.assertNotIn("refresh-metadata-pr", check.stdout)

    def test_a_release_metadata_pull_request_is_judged_by_the_metadata_rule(self):
        self.b.repo.tag("v2.63.0")
        branch = self.b.branch(self.cut, "docs: sync release metadata for v2.63.0 (#9)",
                               text=cr.apply_missing(cr.changelog_at(self.b.path, self.cut), self.b.path, "2.63.0"))
        sh(self.b.path, "git", "update-ref", "refs/pull/9/head", branch)
        self.open_prs(pr(9, "release/metadata-v2.63.0", branch))
        statuses, check = self.run_steps("push")
        self.assertEqual([s["state"] for s in statuses], ["pending", "success"])
        self.b.ship(2, "- E2.")
        statuses, check = self.run_steps("push")
        self.assertEqual([s["state"] for s in statuses], ["pending", "failure"])
        self.assertIn("(metadata)", check.stdout)
        self.assertIn("refresh-metadata-pr", check.stdout)

    def test_a_manual_run_takes_the_push_path(self):
        self.open_prs(pr(5, "feature/x", self.change))
        self.b.release("2.63.0")
        statuses, check = self.run_steps("workflow_dispatch")
        self.assertEqual([s["state"] for s in statuses], ["pending", "failure"])
        self.assertEqual(check.returncode, 0, check.stderr)

    def test_a_status_that_cannot_be_posted_fails_the_run_after_the_others(self):
        self.open_prs(pr(5, "feature/x", self.change), pr(6, "feature/y", self.quiet))
        statuses, check = self.run_steps("push", fail_posts=True)
        self.assertEqual(statuses, [])
        self.assertEqual(self.outputs.get("failed_posts"), "1")
        # Both pull requests were still checked; the run fails at the end.
        self.assertIn("#5 at", check.stdout)
        self.assertIn("#6 at", check.stdout)
        self.assertEqual(check.returncode, 1)
        self.assertIn("could not be posted", check.stdout)

    def test_no_open_pull_request_posts_nothing(self):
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
        # Nothing from a pull request is checked out or run: its head is only fetched as objects.
        self.assertNotIn("github.event.pull_request.head", text)
        self.assertEqual(text.count("actions/checkout@"), 1)

    def test_it_runs_on_every_push_to_main_and_on_the_pull_request(self):
        text = WORKFLOW.read_text()
        self.assertIn("  push:\n    branches: [main]\n", text)
        self.assertIn("  pull_request_target:\n    branches: [main]\n    types: [opened, synchronize, reopened]\n",
                      text)
        self.assertNotIn("paths", text.split("permissions: {}", 1)[0])


if __name__ == "__main__":
    unittest.main()
