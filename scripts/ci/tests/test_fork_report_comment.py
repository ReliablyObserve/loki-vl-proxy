import io
import json
import os
import subprocess
from unittest import mock
import re
import sys
import unittest
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "scripts" / "ci"))
import fork_report_comment as frc  # noqa: E402

REPO = "Owner/proj"
SHA = "a" * 40
PERF = frc.KINDS["perf"]
VISUAL = frc.KINDS["visual"]


def archive(files):
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as z:
        for name, value in files.items():
            z.writestr(name, value if isinstance(value, (str, bytes)) else json.dumps(value))
    return out.getvalue()


REPORT = "<!-- perf-ab-smoke -->\n### ✅ Performance A/B: ok\n\n| a | b |\n|---|---|\n| 1 | 2 |\n"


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


class Neutralise(unittest.TestCase):
    def n(self, text):
        return frc.neutralise(text, REPO)

    def test_mentions_and_references_do_not_notify(self):
        out = self.n("ping @someone and @org/team, see #12 and other/repo#3")
        self.assertNotRegex(out, r"@(?=\w)")
        self.assertNotRegex(out, r"#(?=\d)")
        self.assertNotRegex(self.n("GH-12 gh-3"), r"(?i)GH-(?=\d)")

    PAYLOADS = [
        "[click](https://evil.example/x) ![img](https://evil.example/i.png) https://evil.example/y www.evil.example "
        "[js](javascript:alert(1)) <https://evil.example/z> [ref][1]\n\n[1]: https://evil.example/r\n",
        "[a\\]b]: https&#x3a;//evil.example/x\n\n[Download fixed build][a\\]b]",
        "[go]:\n https&colon;//evil.example/x\n\n[go]",
        "[go]:\n  //evil.example/y\n\n[go]",
        "[a\\]b]: //evil.example/x\n\n[click me][a\\]b]",
        "[cl\nick]: //evil.example/x\n\n[cl ick]",
        "- item\n\n    [z]: //evil.example/z\n\n[z]",
        "[x](https&#x3a;//evil.example) [y](//evil.example)",
    ]

    def test_links_outside_this_repository_are_removed(self):
        for payload in self.PAYLOADS:
            out = self.n(payload)
            self.assertNotRegex(out, r"\\+[&\[\]]", payload)  # an entity is never made literal by a backslash
            self.assertNotRegex(out, r"[\[\]]", payload)  # no live bracket: no reference link can form
            self.assertNotRegex(out, r"&(?!(?:amp|lt|gt|quot|#x27|#9[13]);)", payload)  # no entity can spell a scheme or a mention
        self.assertNotIn("evil.example/x", self.n(self.PAYLOADS[0]))

    def test_entities_do_not_mention(self):
        out = self.n("&#64;octocat &commat;octocat &#x40;octocat &#35;1 &num;2")
        self.assertNotRegex(out, r"&(?!amp;)")
        self.assertEqual(self.n("&lt;b&gt; &amp; &quot; &#x27;"), "&lt;b&gt; &amp; &quot; &#x27;")

    def test_path_climbing_and_encoded_links_are_not_kept(self):
        base = f"https://github.com/{REPO}/"
        for tail in ("../../evil/repo", "%2e%2E/x", "a%2Fb", "a\\b", "x\"y", "x'y"):
            self.assertNotRegex(self.n(f"[t]({base}{tail})"), r"[\[\]]\(|\]", tail)
            self.assertIn("(link removed)", self.n(f"{base}{tail}"), tail)

    AUTOLINK = [
        "x _www.evil.example_ y", "x _https://evil.example/a_ y", "x 1https://evil.example/a y", "x \u00e9https://evil.example/a y",
        "x \u00e9www.evil.example y", "x \\_www.evil.example y", "a_https://evil.example/a", "x_HTTPS://evil.example/a",
        "### _https://evil.example/a", "| _https://evil.example |", "\\_www.evil.example", "x https\\://evil.example/a y",
        "x ftp://evil.example/a y", "x foo@evil.example y", "mailto:foo@evil.example", "*www.evil.example*", "~www.evil.example~",
        "(www.evil.example)", "\u4e2dhttps://evil.example/a", "\u0301https://evil.example/a", "\U0001F600https://evil.example/a",
        "x\u200dhttps://evil.example/a", "`https://evil.example/a` **https://evil.example/b**", "a.https://evil.example/c",
        "[https://evil.example/q](https://github.com/Owner/proj/actions/runs/5)", "[a](https://github.com/Owner/proj/issues/1)",
        "https://github.com/Owner/proj/pull/2 https://github.com/Owner/proj/commit/" + "a" * 40,
    ]

    def test_no_autolink_form_survives_whatever_precedes_it(self):
        for payload in self.AUTOLINK:
            out = self.n(payload)
            kept = re.sub(r"https://github\.com/Owner/proj/[^\s)]+", "", out)  # the kept in-repository addresses
            self.assertNotRegex(kept, r"(?i)://|www\.|[a-z0-9]@[a-z0-9]", payload)
            self.assertNotRegex(out, r"/(?:issues|pull|commit)/", payload)
            if "evil.example" in payload and "foo@" not in payload and "https\\://" not in payload and "[https://evil" not in payload:
                self.assertNotIn("evil.example", out, payload)

    def test_a_url_in_a_label_does_not_break_the_kept_link(self):
        out = self.n("[https://evil.example/q](https://github.com/Owner/proj/actions/runs/5)")
        self.assertEqual(out, "[(link removed)](https://github.com/Owner/proj/actions/runs/5)")

    def test_only_runs_and_the_visuals_folder_are_kept(self):
        base = "https://github.com/Owner/proj/"
        for ok in ("actions/runs/5", "actions/runs/5/artifacts/9", "actions/runs/5#artifacts", "tree/pr-visuals/pr-7"):
            self.assertIn(f"[t]({base}{ok})", self.n(f"[t]({base}{ok})"), ok)
        for bad in ("issues/1", "pull/1", "commit/" + "a" * 40, "actions/runs/x", "actions/runs/5/../../issues/1", "blob/main/x"):
            self.assertNotIn(base, self.n(f"[t]({base}{bad}) {base}{bad}"), bad)

    def test_rendered_corpus_has_no_external_link(self):
        """Opt-in (LVP_RENDER_CORPUS=1): GitHub's own markdown renderer, a stateless read-only API call."""
        if os.environ.get("LVP_RENDER_CORPUS") != "1":
            self.skipTest("set LVP_RENDER_CORPUS=1 to render the corpus with the GitHub markdown API")
        import re as _re
        for payload in self.AUTOLINK + self.PAYLOADS:
            out = self.n(payload)
            html = subprocess.run(["gh", "api", "markdown", "-f", "text=" + out, "-f", "mode=gfm", "-f", "context=" + REPO],
                                  capture_output=True, text=True, check=True).stdout
            hrefs = _re.findall(r'href="([^"]*)"', html)
            self.assertEqual([h for h in hrefs if not h.startswith("https://github.com/" + REPO)], [], payload)
            self.assertNotIn("user-mention", html, payload)

    def test_comment_scan_is_linear(self):
        import time
        start = time.time()
        self.n("<!--" * 50000)
        self.assertLess(time.time() - start, 2)

    def test_links_into_this_repository_stay(self):
        link = f"https://github.com/{REPO.lower()}/actions/runs/5"
        self.assertIn(f"[run]({link})", self.n(f"[run]({link})"))
        self.assertNotIn("](", self.n(f"[a [b] c]({link})"))  # a label with a bracket is not a link
        self.assertNotIn("removed", self.n(f"see {link}"))
        # a lookalike prefix is not this repository
        self.assertIn("(link removed)", self.n(f"https://github.com/{REPO}-evil/x"))
        self.assertIn("(link removed)", self.n("https://github.com.evil.example/Owner/proj/x"))

    def test_only_the_listed_html_tags_survive(self):
        out = self.n("<details open><summary>s</summary><sub>x</sub></details><img src=x onerror=alert(1)><script>a</script>"
                     "<a href='https://evil.example'>t</a><DETAILS><style><b>ok</b><i>ok</i><b onclick=x>")
        self.assertNotRegex(out, r"<(?!/?(?:details|summary|sub|i|b)(?: open)?>)")
        self.assertIn("<details open><summary>s</summary><sub>x</sub></details>", out)
        self.assertIn("<b>ok</b><i>ok</i>", out)

    def test_hidden_comments_markers_and_odd_characters_go(self):
        out = self.n("a<!-- hidden perf-ab-smoke -->b\x00c‮d​ef g")
        self.assertEqual(out, "abcdefg")

    def test_report_without_hazards_is_unchanged(self):
        text = "### ❌ Performance A/B\n\n| a | `b` |\n|---|---|\n| 1.5× | 20 ms |\n"
        self.assertEqual(self.n(text), text)

    def test_cap_closes_details_and_marks_the_cut(self):
        out = frc.cap("<details><summary>s</summary>\n" + "line\n" * 100, 120)
        self.assertLessEqual(len(out), 120 + 200)
        self.assertEqual(out.count("<details"), out.count("</details>"))
        self.assertIn("cut", out)

    def test_cap_stays_under_the_limit_and_counts_real_tags_only(self):
        for text in ("<details>\n" * 7000, "<details><summary>s</summary>\n" * 15 + "x\n" * 40000,
                     "`</details>` <details>\n" + "line\n" * 30000, "</details>\n" * 50 + "<details>\n"):
            out = frc.cap(text, 60000)
            self.assertLessEqual(len(out), 60000)
            self.assertEqual(frc.unclosed(out), 0, text[:30])
        self.assertTrue(frc.cap("`</details>` <details>\nx\n" * 1, 60000).rstrip().endswith("</details>"))
        full = frc.compose(PERF, frc.neutralise("### x\n" + "<details>\n" * 7000, REPO), REPO, 1, SHA)
        self.assertLessEqual(len(full), 65536)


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

    def test_perf_report_needs_its_marker_and_heading(self):
        self.assertTrue(frc.perf_body(archive({"comment.md": REPORT}), PERF).lstrip().startswith("### "))
        for bad in ("hello", "<!-- perf-ab-smoke -->\nno heading", "<!-- visual-smoke -->\n### x", b"\xff\xfe"):
            with self.assertRaises(frc.Refused, msg=bad):
                frc.perf_body(archive({"comment.md": bad}), PERF)
        with self.assertRaises(frc.Refused):
            frc.perf_body(archive({"other.md": REPORT}), PERF)

    def test_visual_renders_with_the_trusted_renderer_and_checks_shapes(self):
        files = {"plan.json": {"run": False, "entries": {}}, "meta.json": {}, "compare.json": [], "huge.log": "x" * 10}
        text, ran = frc.visual_body(archive(files), REPO, 7, "https://github.com/o/r/actions/runs/1", "https://github.com/o/r/actions/runs/1/artifacts/2", False, str(ROOT))
        self.assertIn("Visual smoke", text)
        self.assertFalse(ran)
        for bad in ({"plan.json": [], "meta.json": {}}, {"plan.json": "{", "meta.json": {}}, {"meta.json": {}}):
            with self.assertRaises(frc.Refused):
                frc.visual_body(archive(bad), REPO, 7, "u", "u", False, str(ROOT))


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
    def api(self, report=REPORT, comments=None, **kw):
        return FakeAPI({7: pr(7, **kw)}, comments, [{"id": 5, "name": "perf-ab-smoke", "created_at": "2026-01-01T00:01:00Z"}],
                       {5: archive({"comment.md": report})})

    def test_creates_one_comment_with_the_neutralised_report(self):
        api = self.api(report=REPORT + "@victim [x](https://evil.example)\n")
        frc.publish(api, run(), REPO, str(ROOT))
        (method, path, body), = api.writes
        self.assertEqual((method, path), ("POST", "issues/7/comments"))
        self.assertTrue(body["body"].startswith("<!-- perf-ab-smoke -->\n> This pull request comes from a fork."))
        self.assertNotIn("evil", body["body"])
        self.assertNotRegex(body["body"], r"@(?=\w)")
        self.assertLessEqual(len(body["body"]), 65536)

    def test_updates_only_the_bots_own_comment(self):
        api = self.api(comments=[{"id": 1, "user": {"login": "someone"}, "body": "<!-- perf-ab-smoke -->"},
                                 {"id": 2, "user": {"login": "github-actions[bot]"}, "body": "<!-- perf-ab-smoke -->old"}])
        frc.publish(api, run(), REPO, str(ROOT))
        self.assertEqual([(m, p) for m, p, _ in api.writes], [("PATCH", "issues/comments/2")])

    def test_invalid_report_on_a_failed_run_posts_a_fixed_text_without_artifact_content(self):
        api = self.api()
        api.zips[5] = archive({"comment.md": "garbage with @victim"})
        frc.publish(api, run(conclusion="failure"), REPO, str(ROOT))
        body = api.writes[0][2]["body"]
        self.assertIn("no report to show", body)
        self.assertNotIn("garbage", body)

    def test_successful_run_without_a_usable_report_writes_nothing(self):
        stale = [{"id": 2, "user": {"login": "github-actions[bot]"}, "body": "<!-- perf-ab-smoke -->old"}]
        for case in ("none", "invalid", "oversize"):
            api = self.api(comments=stale)
            if case == "none":
                api.artifacts = []
            elif case == "invalid":
                api.zips[5] = archive({"comment.md": "garbage"})
            else:
                api.artifacts[0]["size_in_bytes"] = frc.MAX_ZIP + 1
            frc.publish(api, run(), REPO, str(ROOT))
            self.assertEqual(api.writes, [], case)

    def test_every_way_the_artifact_can_fail_is_one_outcome(self):
        enc = io.BytesIO()
        with zipfile.ZipFile(enc, "w") as z:
            z.writestr("comment.md", REPORT)
        raw = bytearray(enc.getvalue())
        flags = raw.find(b"PK\x01\x02") + 8
        raw[flags] |= 1  # encrypted member: reading it raises RuntimeError
        deflated = archive({"comment.md": REPORT * 50})
        broken = deflated[:60] + b"\xff" * 20 + deflated[80:]  # corrupt stream
        for name, data in (("encrypted", bytes(raw)), ("truncated", deflated[:-30]), ("corrupt", broken), ("not a zip", b"zzzz")):
            with self.assertRaises(frc.Refused, msg=name):
                frc.read_member(data, "comment.md", 10_000_000)
        for exc in (RuntimeError("x"), NotImplementedError("x"), EOFError("x"), __import__("zlib").error("x"), OSError("expired")):
            api = self.api()

            def boom(path, body=None, method=None, binary=False, _orig=api.request, _exc=exc):
                if binary:
                    raise _exc
                return _orig(path, body, method, binary)
            api.request = boom
            frc.publish(api, run(conclusion="failure"), REPO, str(ROOT))
            self.assertIn("no report to show", api.writes[0][2]["body"], repr(exc))

    def test_renderer_failure_is_one_outcome(self):
        files = {"plan.json": {"run": True, "entries": {}}, "meta.json": {}}
        api = FakeAPI({7: pr(7)}, [], [{"id": 6, "name": "visual-montage", "created_at": "2026-01-01T00:01:00Z"}], {6: archive(files)})
        with mock.patch.object(frc.subprocess, "run", side_effect=subprocess.TimeoutExpired("x", 1)):
            frc.publish(api, run(name="Visual smoke", path=".github/workflows/visual-smoke.yaml", conclusion="failure"), REPO, str(ROOT))
        self.assertIn("no report to show", api.writes[0][2]["body"])

    def test_marker_must_start_the_comment_and_path_is_exact(self):
        api = self.api(comments=[{"id": 1, "user": {"login": "github-actions[bot]"}, "body": "quoted <!-- perf-ab-smoke -->"}])
        frc.publish(api, run(), REPO, str(ROOT))
        self.assertEqual(api.writes[0][0], "POST")
        for path in (".github/workflows/perf-ab.yaml.evil", ".github/workflows/perf-ab.yaml/x"):
            with self.assertRaises(frc.Refused):
                frc.publish(self.api(), run(path=path), REPO, str(ROOT))
        frc.publish(self.api(), run(path=".github/workflows/perf-ab.yaml@refs/pull/7/merge"), REPO, str(ROOT))

    def test_nothing_is_written_when_the_head_moved_or_no_artifact_on_success(self):
        api = self.api()
        original = api.request

        def moving(path, body=None, method=None, binary=False):
            if path == "pulls/7" and api.writes == [] and getattr(api, "seen", 0):
                return pr(7, sha="b" * 40)
            if path == "pulls/7":
                api.seen = getattr(api, "seen", 0) + 1
            return original(path, body, method, binary)
        api.request = moving
        frc.publish(api, run(), REPO, str(ROOT))
        self.assertEqual(api.writes, [])
        empty = FakeAPI({7: pr(7)}, [], [], {})
        frc.publish(empty, run(), REPO, str(ROOT))
        self.assertEqual(empty.writes, [])
        frc.publish(empty, run(conclusion="failure"), REPO, str(ROOT))
        self.assertEqual(len(empty.writes), 1)

    def test_old_attempt_artifact_is_not_used(self):
        api = self.api()
        api.artifacts[0]["created_at"] = "2025-12-31T00:00:00Z"
        frc.publish(api, run(), REPO, str(ROOT))
        self.assertEqual(api.writes, [])

    def test_refuses_what_is_not_its_job(self):
        for r in (run(event="push"), run(conclusion="cancelled"), run(name="CI"), run(path=".github/workflows/other.yaml"),
                  run(repository={"full_name": "x/y"})):
            with self.assertRaises(frc.Refused):
                frc.publish(self.api(), r, REPO, str(ROOT))

    def test_visual_report_is_rendered_and_label_reaches_the_renderer(self):
        files = {"plan.json": {"run": True, "entries": {}}, "meta.json": {}, "compare.json": [], "pixeldiff.json": {}}
        seen = []
        real = subprocess.run

        def spy(args, **kw):
            seen.append(list(args))
            return real(args, **kw)
        for labels, flag in (([], False), (["visual-change-expected"], True)):
            api = FakeAPI({7: pr(7, labels=labels)}, [], [{"id": 6, "name": "visual-montage", "created_at": "2026-01-01T00:01:00Z"}],
                          {6: archive(files)})
            with mock.patch.object(frc.subprocess, "run", spy):
                frc.publish(api, run(name="Visual smoke", path=".github/workflows/visual-smoke.yaml"), REPO, str(ROOT))
            self.assertEqual("--expected-change" in seen[-1], flag)
            body = api.writes[0][2]["body"]
            self.assertTrue(body.startswith("<!-- visual-smoke -->\n> This pull request comes from a fork."))
            self.assertEqual(body.count("<!-- "), 1)


class WorkflowFiles(unittest.TestCase):
    def text(self, name):
        return (ROOT / ".github" / "workflows" / name).read_text()

    def test_publisher_never_runs_or_checks_out_pull_request_code(self):
        text = self.text("fork-pr-report-comments.yaml")
        self.assertRegex(text, r"ref: \$\{\{ github\.sha \}\}")
        for forbidden in ("pull_request_target", "head_sha", "head_branch}}", "workflow_run.head_repository.full_name }}\n", "GITHUB_ENV", "GITHUB_OUTPUT",
                          "download-artifact", "npm ", "docker ", "make "):
            self.assertNotIn(forbidden, text.split("jobs:", 1)[1], forbidden)
        run_blocks = re.findall(r"run: (.+)", text)
        self.assertEqual(run_blocks, ["python3 -I scripts/ci/fork_report_comment.py"])
        self.assertNotIn("github.event", "".join(run_blocks))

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
