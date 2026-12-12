import io
import json
import os
import random
import re
import subprocess
import sys
import unittest
import unittest.mock
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts" / "ci"))
import fork_report_comment as frc  # noqa: E402

REPO = "Owner/proj"
SHA = "a" * 40
EVIL = "EVILTOKEN"


def archive(files):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for name, value in files.items():
            z.writestr(name, value if isinstance(value, (str, bytes)) else json.dumps(value))
    return out.getvalue()


VERDICT = {"state": "failed", "exit": 1, "counts": {"same": 10, "slower": 2}, "new_differences": 1, "preexisting_differences": 3, "rows": 12,
           "profiles": {"aligned": {"ran": True}, "loki-defaults": {"ran": True}},
           "over_2x": {"mode": "fail", "new": 0, "worsened": 1, "known": 4, "cleared": 0, "locked": 0, "lost_below": 0},
           "runtime_proof": {"required": True, "complete": False, "problems": 2}}
META = {"runs": 4, "ranges": ["1h", "6h"]}
PERF_FILES = {"verdict.json": VERDICT, "meta.json": META}
VISUAL_VERDICT = {"exit": 0, "failures": [], "missing": [], "captures": 9, "warnings": 1, "improved": 2, "expected": 0,
                  "runtime_proof": {"measured_pairs": 8, "regressions": 0, "unproven": 0, "not_reproduced_cold": 1, "expected_client_error_scenes": 0}}
VISUAL_FILES = {"verdict.json": VISUAL_VERDICT}

# What a hostile artifact can put in a value, by family: links, references, markup, entities, escapes.
HOSTILE = [
    "https://evil.example/a", "_https://evil.example/a", "www.evil.example", "//evil.example/x", "javascript:alert(1)", "foo@evil.example",
    "@octocat", "@org/team", "#1", "GH-1", "owner/repo#1", "https://github.com/Owner/proj/issues/1", "https://github.com/Owner/proj/pull/1",
    "https://github.com/Owner/proj/commit/" + "b" * 40, "[x](https://evil.example)", "[x][1]\n\n[1]: https://evil.example", "![i](https://evil.example/i.png)",
    "<script>alert(1)</script>", "<img src=x onerror=alert(1)>", "<details open ontoggle=x>", "</details>", "<!-- hidden -->", "&#64;octocat", "&commat;x",
    "&#x3a;", "$\\href{https://evil.example}{x}$", "```mermaid\ngraph TD; A-->B\n```", "**bold**", "\\[", "| a | b |", "- [ ] t", "> quote",
    "\u202eevil", "\u200b", "\x00", "a" * 5000, "\n\n# heading", ":smile:", "0123456789abcdef" * 3,
]


def hostile_value(rnd, depth=0):
    kind = rnd.random()
    if kind < 0.45 or depth > 2:
        return EVIL + rnd.choice(HOSTILE) + rnd.choice(["", EVIL])
    if kind < 0.6:
        return rnd.choice([-1, 2 ** 70, True, False, None, 1.5, float("1e308"), 7, 0])
    if kind < 0.8:
        return [hostile_value(rnd, depth + 1) for _ in range(rnd.randint(0, 4))]
    return {EVIL + rnd.choice(HOSTILE): hostile_value(rnd, depth + 1) for _ in range(rnd.randint(0, 4))}


def hostile_verdict(rnd, base):
    out = {}
    for key, value in base.items():
        if isinstance(value, dict):
            out[key] = hostile_verdict(rnd, value) if rnd.random() < 0.7 else hostile_value(rnd)
        else:
            out[key] = value if rnd.random() < 0.3 else hostile_value(rnd)
    for _ in range(3):
        out[EVIL + rnd.choice(HOSTILE)] = hostile_value(rnd)
    return out


class FakeAPI:
    def __init__(self, prs, comments=None, artifacts=None, zips=None):
        self.prs, self.comments, self.artifacts, self.zips = prs, comments or [], artifacts or [], zips or {}
        self.writes = []
        self.lookups = []

    def pages(self, path, field=None, max_pages=10):
        self.lookups.append(path)
        if path.startswith("pulls?"):
            return list(self.prs.values())
        if path.endswith("/artifacts"):
            return self.artifacts
        if "/comments" in path:
            return self.comments
        raise AssertionError(path)

    def request(self, path, body=None, method=None, binary=False):
        if body is not None:
            self.writes.append((method, path, body))
            return {}
        if path.startswith("pulls/"):
            return self.prs[int(path.split("/")[1])]
        if path.startswith("actions/artifacts/"):
            return self.zips[int(path.split("/")[2])]
        raise AssertionError(path)


def pr(number=7, sha=SHA, head_repo="fork/proj", state="open", labels=()):
    return {"number": number, "state": state, "head": {"sha": sha, "repo": {"full_name": head_repo}},
            "base": {"repo": {"full_name": REPO}}, "labels": [{"name": n} for n in labels]}


def run(name="Perf A/B", path=".github/workflows/perf-ab.yaml", conclusion="success", **extra):
    return {"id": 99, "name": name, "path": path, "event": "pull_request", "conclusion": conclusion, "head_sha": SHA,
            "head_branch": "feat/x y&z", "head_repository": {"full_name": "fork/proj"}, "repository": {"full_name": REPO},
            "pull_requests": [], "run_started_at": "2026-01-01T00:00:00Z", **extra}




class Values(unittest.TestCase):
    def comp(self, kind, files, conclusion="failure"):
        return frc.compose(kind, archive(files), conclusion, REPO, 99, SHA)

    def test_perf_comment_shows_the_validated_numbers_and_our_own_link(self):
        out = self.comp("perf", PERF_FILES)
        self.assertTrue(out.startswith("<!-- perf-ab-smoke -->\n> This pull request comes from a fork."))
        for text in ("Rows compared (shape and range): 12", "same as the base 10, slower 2", "new 1, already on the base 3", "Above 2x Loki (fail mode)",
                     "incomplete, 2 problems", "aligned, loki-defaults", "Ranges: 1h, 6h", "Runs per measurement: 4", "the run reported failure"):
            self.assertIn(text, out)
        self.assertEqual(re.findall(r"\]\(([^)]*)\)", out), [f"https://github.com/{REPO}/actions/runs/99#artifacts"])

    def test_visual_comment_and_the_runs_own_conclusion(self):
        out = self.comp("visual", VISUAL_FILES, "success")
        self.assertIn("the run reported success", out)
        self.assertIn("compared 9, improved 2, warnings 1, expected 0", out)
        # The verdict of the run is the event's, never the artifact's claim.
        self.assertIn("the run reported failure", self.comp("visual", VISUAL_FILES, "failure"))

    def test_a_value_that_does_not_validate_is_left_out_and_said_so(self):
        bad = dict(VERDICT, rows="12", new_differences=-1, counts={"same": True, "slower": 2.5, "faster": 3})
        out = self.comp("perf", {"verdict.json": bad, "meta.json": {"runs": 5000, "ranges": ["1h", "x; rm"]}})
        self.assertNotIn("Rows compared", out)
        self.assertNotIn("same as the base", out)
        self.assertIn("faster 3", out)
        self.assertNotIn("Runs per measurement", out)
        self.assertNotIn("Ranges", out)
        self.assertIn("Some values were missing or did not validate", out)

    def test_a_valid_run_without_optional_keys_has_no_left_out_note(self):
        out = self.comp("perf", {"verdict.json": {"rows": 3, "counts": {"same": 3}}})
        self.assertNotIn("left out", out)
        out = self.comp("perf", {"verdict.json": {"rows": 3, "profiles": {"aligned": {"ran": "yes"}}, "runtime_proof": {"required": True, "complete": "x"}}})
        self.assertIn("left out", out)

    def test_the_banner_does_not_claim_verification(self):
        out = self.comp("perf", PERF_FILES)
        for claim in ("decides the gate", "checked here and", "verified by"):
            self.assertNotIn(claim, out)
        self.assertIn("not verified", out)
        self.assertIn("the run reported failure", out)

    def test_nothing_valid_or_nothing_there_is_refused(self):
        for files in ({"verdict.json": {}}, {"verdict.json": {"rows": "x"}}, {"meta.json": META}, {"verdict.json": []}, {"verdict.json": "not json"}):
            with self.assertRaises(frc.Refused, msg=files):
                self.comp("perf", files)
        with self.assertRaises(frc.Refused):
            frc.compose("visual", archive({"verdict.json": b"\xff"}), "failure", REPO, 1, SHA)

    def test_free_text_lists_are_counted_never_read(self):
        out = self.comp("visual", {"verdict.json": dict(VISUAL_VERDICT, failures=[EVIL + "a", EVIL + "b"], missing=["c"])})
        self.assertIn("failures 2, missing captures 1", out)
        self.assertNotIn(EVIL, out)

    def test_hostile_artifact_values_never_reach_the_comment(self):
        rnd = random.Random(20261211)
        for kind, base in (("perf", PERF_FILES), ("visual", VISUAL_FILES)):
            for _ in range(400):
                files = {name: hostile_verdict(rnd, value) for name, value in base.items()}
                try:
                    out = self.comp(kind, files, rnd.choice(["success", "failure"]))
                except frc.Refused:
                    continue
                self.assertNotIn(EVIL, out)
                self.assertEqual(re.findall(r"https?://[^\s)]*", out), [f"https://github.com/{REPO}/actions/runs/99#artifacts"])
                ours = re.sub(r"`[^`\n]*`", "", out.split("\n", 1)[1])  # without our marker and the two code spans of the banner
                self.assertNotRegex(ours, r"[@<&$`\\|!]|\u200b|\u202e|\x00")
                self.assertEqual(out.count("["), 1)
                self.assertEqual(len(re.findall(r"^#", out, re.M)), 1)
                self.assertLessEqual(len(out), 4000)
        out = frc.fixed(frc.KINDS["perf"], 99, SHA, REPO)
        self.assertEqual(re.findall(r"https?://[^\s)]*", out), [f"https://github.com/{REPO}/actions/runs/99"])

    def test_a_hostile_archive_is_one_refusal(self):
        with self.assertRaises(frc.Refused):
            frc.compose("perf", archive({"verdict.json": "{" * 100000}), "failure", REPO, 1, SHA)
        with self.assertRaises(frc.Refused):
            frc.compose("perf", archive({"verdict.json": "x" * (frc.MAX_JSON + 1)}), "failure", REPO, 1, SHA)

    def test_rendered_comment_has_only_our_link_and_no_reference_class(self):
        """Opt-in (LVP_RENDER_CORPUS=1): GitHub's own markdown renderer, a stateless read-only API call, real repository context."""
        if os.environ.get("LVP_RENDER_CORPUS") != "1":
            self.skipTest("set LVP_RENDER_CORPUS=1 to render the comments with the GitHub markdown API")
        repo = "ReliablyObserve/loki-vl-proxy"
        rnd = random.Random(7)
        safe = re.compile(rf"https://github\.com/{re.escape(repo)}/actions/runs/[0-9]+#artifacts")
        bodies = [frc.fixed(frc.KINDS["perf"], 48536215912, SHA, repo), frc.fixed(frc.KINDS["visual"], 48536215673, SHA, repo),
                  frc.compose("perf", archive(PERF_FILES), "failure", repo, 48536215912, SHA),
                  frc.compose("visual", archive(VISUAL_FILES), "success", repo, 48536215673, SHA)]
        for kind, base in (("perf", PERF_FILES), ("visual", VISUAL_FILES)):
            for _ in range(15):
                try:
                    bodies.append(frc.compose(kind, archive({n: hostile_verdict(rnd, v) for n, v in base.items()}), "failure", repo, rnd.randint(1, 10 ** 11), SHA))
                except frc.Refused:
                    # A hostile value may make the whole report refuse; that is the expected outcome, nothing to render.
                    continue
        for body in bodies:
            html = subprocess.run(["gh", "api", "markdown", "-f", "text=" + body, "-f", "mode=gfm", "-f", "context=" + repo],
                                  capture_output=True, text=True, check=True, env={k: v for k, v in os.environ.items() if k != "GITHUB_TOKEN"}).stdout
            hrefs = re.findall(r'href="([^"]*)"', html)
            self.assertEqual(len(hrefs), 1, body)
            self.assertRegex(hrefs[0], re.compile(safe.pattern.replace("#artifacts", "(?:#artifacts)?")))
            self.assertNotIn("..", hrefs[0])
            for cls in ("issue-link", "commit-link", "user-mention", "team-mention", "hovercard", "<img", "math", "mermaid", "<script", "<iframe"):
                self.assertNotIn(cls, html, cls)


class Archive(unittest.TestCase):
    def test_reads_only_the_exact_root_member(self):
        raw = archive({"comment.md": "x", "sub/comment.md": "y", "../comment.md": "z"})
        self.assertEqual(frc.read_member(raw, "comment.md", 10), b"x")
        self.assertIsNone(frc.read_member(raw, "other.md", 10))

    def test_size_cap_holds_whatever_the_header_says(self):
        with self.assertRaises(frc.Refused):
            frc.read_member(archive({"comment.md": "x" * 11}), "comment.md", 10)

    def test_duplicates_and_non_zip_are_refused(self):
        out = io.BytesIO()
        with zipfile.ZipFile(out, "w") as z:
            z.writestr("comment.md", "a")
            with self.assertWarns(UserWarning):
                z.writestr("comment.md", "b")
        with self.assertRaises(frc.Refused):
            frc.read_member(out.getvalue(), "comment.md", 10)
        with self.assertRaises(frc.Refused):
            frc.read_member(b"not a zip", "comment.md", 10)



class Resolve(unittest.TestCase):
    def test_lookup_by_head_commit_in_the_runs_head_repository(self):
        api = FakeAPI({7: pr(7)})
        self.assertEqual(frc.resolve_pr(api, run(), REPO)["number"], 7)
        self.assertIn("head=fork%3Afeat%2Fx%20y%26z", api.lookups[0])  # the branch name is only ever a quoted query value

    def test_refusals(self):
        with self.assertRaises(frc.Refused):  # none
            frc.resolve_pr(FakeAPI({}), run(), REPO)
        with self.assertRaises(frc.Refused):  # more than one
            frc.resolve_pr(FakeAPI({7: pr(7), 8: pr(8)}), run(), REPO)
        with self.assertRaises(frc.Refused):  # another commit
            frc.resolve_pr(FakeAPI({7: pr(7, sha="b" * 40)}), run(), REPO)
        with self.assertRaises(frc.Refused):  # head in another repository
            frc.resolve_pr(FakeAPI({7: pr(7, head_repo="other/proj")}), run(), REPO)
        with self.assertRaises(frc.Refused):  # same-repository run
            frc.resolve_pr(FakeAPI({7: pr(7)}), run(head_repository={"full_name": "owner/PROJ"}), REPO)
        with self.assertRaises(frc.Refused):  # deleted fork
            frc.resolve_pr(FakeAPI({7: pr(7)}), run(head_repository=None), REPO)
        with self.assertRaises(frc.Refused):  # bad commit text
            frc.resolve_pr(FakeAPI({7: pr(7)}), run(head_sha="x; rm -rf /"), REPO)

    def test_payload_number_is_verified_against_the_repository(self):
        api = FakeAPI({7: pr(7, sha="b" * 40)})
        with self.assertRaises(frc.Refused):
            frc.resolve_pr(api, run(pull_requests=[{"number": 7}]), REPO)
        self.assertEqual(api.lookups, [])



class Publish(unittest.TestCase):
    def api(self, files=None, comments=None, name="perf-ab-smoke", **kw):
        return FakeAPI({7: pr(7, **kw)}, comments, [{"id": 5, "name": name, "created_at": "2026-01-01T00:01:00Z"}],
                       {5: archive(PERF_FILES if files is None else files)})

    def visual_run(self, **kw):
        return run(name="Visual smoke", path=".github/workflows/visual-smoke.yaml", **kw)

    def test_creates_one_comment_composed_from_values(self):
        api = self.api()
        frc.publish(api, run(conclusion="failure"), REPO)
        (method, path, body), = api.writes
        self.assertEqual((method, path), ("POST", "issues/7/comments"))
        self.assertTrue(body["body"].startswith("<!-- perf-ab-smoke -->\n> This pull request comes from a fork."))
        self.assertIn("the run reported failure", body["body"])

    def test_visual_uses_its_own_artifact_and_marker(self):
        api = self.api(VISUAL_FILES, name="visual-quality-evidence")
        frc.publish(api, self.visual_run(), REPO)
        self.assertTrue(api.writes[0][2]["body"].startswith("<!-- visual-smoke -->\n> This pull request comes from a fork."))

    def test_updates_only_the_bots_own_comment(self):
        api = self.api(comments=[{"id": 1, "user": {"login": "someone"}, "body": "<!-- perf-ab-smoke -->"},
                                 {"id": 2, "user": {"login": "github-actions[bot]"}, "body": "<!-- perf-ab-smoke -->old"}])
        frc.publish(api, run(), REPO)
        self.assertEqual([(m, p) for m, p, _ in api.writes], [("PATCH", "issues/comments/2")])

    def test_marker_must_start_the_comment_and_path_is_exact(self):
        api = self.api(comments=[{"id": 1, "user": {"login": "github-actions[bot]"}, "body": "quoted <!-- perf-ab-smoke -->"}])
        frc.publish(api, run(), REPO)
        self.assertEqual(api.writes[0][0], "POST")
        for path in (".github/workflows/perf-ab.yaml.evil", ".github/workflows/perf-ab.yaml/x"):
            with self.assertRaises(frc.Refused):
                frc.publish(self.api(), run(path=path), REPO)
        frc.publish(self.api(), run(path=".github/workflows/perf-ab.yaml@refs/pull/7/merge"), REPO)

    def test_invalid_report_on_a_failed_run_posts_a_fixed_text_without_artifact_content(self):
        api = self.api({"verdict.json": {"rows": EVIL + "@octocat"}})
        frc.publish(api, run(conclusion="failure"), REPO)
        body = api.writes[0][2]["body"]
        self.assertIn("no report to show", body)
        self.assertNotIn(EVIL, body)

    def test_successful_run_without_a_usable_report_replaces_an_old_comment_but_never_starts_one(self):
        stale = [{"id": 2, "user": {"login": "github-actions[bot]"}, "body": "<!-- perf-ab-smoke -->old failing table"}]
        for case in ("none", "invalid", "oversize"):
            for comments, writes in ((stale, [("PATCH", "issues/comments/2")]), ([], [])):
                api = self.api(comments=comments)
                if case == "none":
                    api.artifacts = []
                elif case == "invalid":
                    api.zips[5] = archive({"verdict.json": {"rows": EVIL}})
                else:
                    api.artifacts[0]["size_in_bytes"] = frc.MAX_ZIP + 1
                frc.publish(api, run(), REPO)
                self.assertEqual([(m, p) for m, p, _ in api.writes], writes, case)
                for _, _, body in api.writes:
                    self.assertIn("no report to show", body["body"])
                    self.assertNotIn(EVIL, body["body"])
                    self.assertNotIn("old failing table", body["body"])

    def test_every_way_the_artifact_can_fail_is_one_outcome(self):
        enc = io.BytesIO()
        with zipfile.ZipFile(enc, "w") as z:
            z.writestr("verdict.json", "{}")
        raw = bytearray(enc.getvalue())
        raw[raw.find(b"PK\x01\x02") + 8] |= 1  # encrypted member: reading it raises RuntimeError
        deflated = archive({"verdict.json": json.dumps(VERDICT) * 50})
        broken = deflated[:60] + b"\xff" * 20 + deflated[80:]  # corrupt stream
        for name, data in (("encrypted", bytes(raw)), ("truncated", deflated[:-30]), ("corrupt", broken), ("not a zip", b"zzzz")):
            with self.assertRaises(frc.Refused, msg=name):
                frc.read_member(data, "verdict.json", 10_000_000)
        for exc in (RuntimeError("x"), NotImplementedError("x"), EOFError("x"), __import__("zlib").error("x"), OSError("expired")):
            api = self.api()

            def boom(path, body=None, method=None, binary=False, _orig=api.request, _exc=exc):
                if binary:
                    raise _exc
                return _orig(path, body, method, binary)
            api.request = boom
            frc.publish(api, run(conclusion="failure"), REPO)
            self.assertIn("no report to show", api.writes[0][2]["body"], repr(exc))

    def test_nothing_is_written_when_the_head_moved_or_no_artifact_on_success(self):
        api = self.api()
        original = api.request

        def moving(path, body=None, method=None, binary=False):
            if path == "pulls/7" and getattr(api, "seen", 0):
                return pr(7, sha="b" * 40)
            if path == "pulls/7":
                api.seen = 1
            return original(path, body, method, binary)
        api.request = moving
        frc.publish(api, run(), REPO)
        self.assertEqual(api.writes, [])
        empty = FakeAPI({7: pr(7)}, [], [], {})
        frc.publish(empty, run(), REPO)
        self.assertEqual(empty.writes, [])
        frc.publish(empty, run(conclusion="failure"), REPO)
        self.assertEqual(len(empty.writes), 1)

    def test_old_attempt_artifact_is_not_used(self):
        api = self.api()
        api.artifacts[0]["created_at"] = "2025-12-31T00:00:00Z"
        frc.publish(api, run(), REPO)
        self.assertEqual(api.writes, [])

    def test_refuses_what_is_not_its_job(self):
        for r in (run(event="push"), run(conclusion="cancelled"), run(name="CI"), run(path=".github/workflows/other.yaml"),
                  run(repository={"full_name": "x/y"})):
            with self.assertRaises(frc.Refused):
                frc.publish(self.api(), r, REPO)


class Main(unittest.TestCase):
    def go(self, event, api):
        import tempfile
        with tempfile.TemporaryDirectory() as d:
            path = Path(d, "event.json")
            path.write_text(json.dumps({"workflow_run": event}))
            env = {"GITHUB_EVENT_PATH": str(path), "GITHUB_REPOSITORY": REPO, "GITHUB_TOKEN": "t"}
            with unittest.mock.patch.dict(os.environ, env), unittest.mock.patch.object(frc, "GitHub", lambda repo, token: api), unittest.mock.patch.object(sys, "argv", ["x"]):
                return frc.main()

    def test_publishes_from_the_event_file(self):
        api = FakeAPI({7: pr(7)}, [], [{"id": 5, "name": "perf-ab-smoke", "created_at": "2026-01-01T00:01:00Z"}], {5: archive(PERF_FILES)})
        self.assertEqual(self.go(run(), api), 0)
        self.assertEqual(len(api.writes), 1)

    def test_ambiguity_is_a_failure_and_other_refusals_are_quiet(self):
        self.assertEqual(self.go(run(), FakeAPI({7: pr(7), 8: pr(8)})), 1)
        self.assertEqual(self.go(run(), FakeAPI({})), 0)
        self.assertEqual(self.go(run(event="push"), FakeAPI({7: pr(7)})), 0)

    def test_dry_run_rejects_a_bad_head_commit(self):
        done = subprocess.run([sys.executable, "-I", str(ROOT / "scripts/ci/fork_report_comment.py"), "--dry-run", "--kind", "perf",
                               "--artifact-zip", "/nonexistent", "--repo", REPO, "--head-sha", "x; rm -rf /", "--out", "/nonexistent"],
                              capture_output=True, text=True)
        self.assertNotEqual(done.returncode, 0)
        self.assertIn("not a commit", done.stderr)


class WorkflowFiles(unittest.TestCase):
    def text(self, name):
        return (ROOT / ".github" / "workflows" / name).read_text()

    EXPRESSION = re.compile(r"\$\{\{\s*(.*?)\s*\}\}")
    ALLOWED = {"github.sha", "github.token", "github.workflow_run.name"}

    def test_publisher_never_runs_or_checks_out_pull_request_code(self):
        text = self.text("fork-pr-report-comments.yaml")
        self.assertRegex(text, r"ref: \$\{\{ github\.sha \}\}")
        body = text.split("jobs:", 1)[1]
        for forbidden in ("pull_request_target", "GITHUB_ENV", "GITHUB_OUTPUT", "download-artifact", "npm ", "docker ", "make ", "head_branch", "head_ref"):
            self.assertNotIn(forbidden, text.split("on:", 1)[1].split("\n", 1)[1] if forbidden == "head_branch" else body, forbidden)
        self.assertEqual(re.findall(r"(?m)^\s*run: (.+)", text), ["python3 -I scripts/ci/fork_report_comment.py"])

    def test_every_expression_is_a_known_one_and_none_is_in_a_run_line(self):
        text = self.text("fork-pr-report-comments.yaml")
        known = {"github.sha", "github.token", "github.event.workflow_run.name", "github.event.workflow_run.head_repository.id",
                 "github.event.workflow_run.head_sha"}
        found = set(self.EXPRESSION.findall(text))
        self.assertTrue(found <= known, found - known)
        for line in text.splitlines():
            if re.match(r"\s*(?:-\s+)?run:", line):
                self.assertNotIn("${{", line)
        self.assertIn("head_sha }}\n", text.split("concurrency:", 1)[1])

    def test_permissions_are_the_minimum(self):
        text = self.text("fork-pr-report-comments.yaml")
        self.assertIn("    permissions:\n      contents: read\n      actions: read\n      pull-requests: write\n", text)
        self.assertEqual(len(re.findall(r"(?m)^\s+(?:contents|actions|pull-requests): write", text)), 1)
        self.assertNotRegex(text, r"contents: write")

    def test_fork_and_same_repository_paths_are_exclusive(self):
        publisher = self.text("fork-pr-report-comments.yaml")
        self.assertIn("github.event.workflow_run.head_repository.full_name != github.repository", publisher)
        self.assertIn("github.event.pull_request.head.repo.full_name == github.repository", self.text("perf-ab.yaml").split("Publish sticky PR comment", 1)[1][:400])
        visual = self.text("visual-smoke.yaml")
        self.assertEqual(visual.count("github.event.pull_request.head.repo.full_name == github.repository"), 2)

    def test_workflow_names_match_the_ones_it_watches(self):
        self.assertTrue(self.text("perf-ab.yaml").startswith("name: Perf A/B\n"))
        self.assertTrue(self.text("visual-smoke.yaml").startswith("name: Visual smoke\n"))
        self.assertIn("workflows: [Perf A/B, Visual smoke]", self.text("fork-pr-report-comments.yaml"))


if __name__ == "__main__":
    unittest.main()