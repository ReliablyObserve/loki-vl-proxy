import contextlib
import io
import os
import re
import unittest
from unittest import mock

from scripts.ci import check_local_proof_pr as gate

TEMPLATE = gate.TEMPLATE.read_text(encoding="utf-8")


def body(proof: str) -> str:
    return f"## Summary\n\n- a change\n\n## Local proof (Required)\n\n{proof}\n\n## Docs (Required)\n\n- none needed\n"


class ProblemTest(unittest.TestCase):
    def test_template_has_the_section(self):
        self.assertTrue(gate.content_lines(gate.section(TEMPLATE) or ""))

    def test_untouched_template_fails(self):
        self.assertIn("template text", gate.problem(TEMPLATE, TEMPLATE))

    def test_untouched_template_with_windows_line_ends_fails(self):
        self.assertIsNotNone(gate.problem(TEMPLATE.replace("\n", "\r\n"), TEMPLATE))

    def test_missing_section_fails(self):
        self.assertIn("no", gate.problem("## Summary\n\n- a change\n", TEMPLATE))
        self.assertIsNotNone(gate.problem("", TEMPLATE))

    def test_empty_values_fail(self):
        for proof in ("", "- ", "TODO", "- n/a", "- [ ] TBD", "@@VISUAL@@", "<!-- later -->",
                      "<!-- never closed", "### Metrics", "```\n```"):
            with self.subTest(proof=proof):
                self.assertIsNotNone(gate.problem(body(proof), TEMPLATE))

    def test_other_sections_do_not_count(self):
        text = "## Local proof\n\n## Validation\n\n- 12 tests pass\n"
        self.assertIsNotNone(gate.problem(text, TEMPLATE))

    def test_heading_inside_a_fence_is_not_the_section(self):
        text = "## Summary\n\n```\n## Local proof\nrows\n```\n"
        self.assertIsNotNone(gate.problem(text, TEMPLATE))

    def test_written_evidence_passes(self):
        for proof in (
            "- 2026-11-27, head abc1234: 85 cells, main = PR in 85",
            "| cell | main | PR |\n|---|---|---|\n| 1h | 200 | 200 |",
            "![panel](https://example.invalid/panel.png)",
            "```\n## output heading\nok\n```",
            "### Metrics\n\n1 series before, 2 after",
        ):
            with self.subTest(proof=proof):
                self.assertIsNone(gate.problem(body(proof), TEMPLATE))

    def test_evidence_added_under_the_template_text_passes(self):
        filled = gate.section(TEMPLATE) + "\n- head abc1234: gate ok\n"
        self.assertIsNone(gate.problem(body(filled), TEMPLATE))

    def test_plain_heading_and_subsections_pass(self):
        text = "## Local proof\n\n### Load\n\n240 x 200\n"
        self.assertIsNone(gate.problem(text, TEMPLATE))


class GrowthCaseTest(unittest.TestCase):
    CASE = "semantics/delegated-metric-rows-differ-from-loki"

    def test_no_line_is_no_growth(self):
        for text in ("", "## Summary\n\n- a change\n", "Plan coverage growth", "plan coverage growth: a/b"):
            with self.subTest(text=text):
                self.assertEqual("", gate.growth_case(text))

    def test_none_is_no_growth(self):
        for value in ("none", "None", "none (the section only moves toward the plan)", "NONE.", "none: x"):
            with self.subTest(value=value):
                self.assertEqual("", gate.growth_case(f"Plan coverage growth: {value}\n"))

    def test_a_case_id_is_returned(self):
        for text in (
            f"Plan coverage growth: {self.CASE}",
            f"Plan coverage growth:{self.CASE}  ",
            f"- Plan coverage growth: {self.CASE}",
            f"## Summary\n\nPlan coverage growth: {self.CASE}\r\n\r\n## Local proof\n",
            "Plan coverage growth: a/b",
            "Plan coverage growth: a1/b_2-c/d3",
        ):
            with self.subTest(text=text):
                self.assertEqual(text.split("growth:")[1].strip().splitlines()[0].strip(), gate.growth_case(text))

    def test_anything_else_is_rejected(self):
        for value in (
            "x; rm -rf /", "$(id)", "`id`", "${{ secrets.X }}", "a/b c", "a/b\tc", "a/b;c", "a/b&&c", "a/b|c",
            "a", "/a/b", "a/b/", "a//b", "A/b", "a/B", "-a/b", "a/-b", "a/b.yaml", "../a/b", "a/../b", "a/b\\c",
            "'a/b'", '"a/b"', "`a/b`", "a/b, c/d", "a/b c/d", "a/\u0430b", "a/b\u200b", "a/b\x00", "a/b\rc",
            "owner/x -run .", "n", "(none)", "",
        ):
            with self.subTest(value=value):
                with self.assertRaises(gate.GrowthError):
                    gate.growth_case(f"Plan coverage growth: {value}\n")

    def test_a_case_that_starts_with_none_is_a_case(self):
        self.assertEqual("nonesuch/x", gate.growth_case("Plan coverage growth: nonesuch/x"))

    def test_two_lines_are_rejected(self):
        for text in (
            f"Plan coverage growth: {self.CASE}\nPlan coverage growth: {self.CASE}",
            f"Plan coverage growth: none\nPlan coverage growth: {self.CASE}",
            "Plan coverage growth: none\n\n- Plan coverage growth: none",
        ):
            with self.subTest(text=text):
                with self.assertRaises(gate.GrowthError):
                    gate.growth_case(text)

    def test_comments_and_fences_do_not_count(self):
        self.assertEqual("", gate.growth_case("<!-- Plan coverage growth: x; id -->\n"))
        self.assertEqual("", gate.growth_case("<!-- never closed\nPlan coverage growth: $(id)\n"))
        self.assertEqual("", gate.growth_case("```\nPlan coverage growth: $(id)\n```\n"))
        self.assertEqual("a/b", gate.growth_case("```\nPlan coverage growth: x y\n```\nPlan coverage growth: a/b\n"))

    def test_a_marker_in_the_middle_of_a_line_does_not_count(self):
        self.assertEqual("", gate.growth_case("see the Plan coverage growth: $(id) line\n"))

    def test_random_bodies_never_return_an_unsafe_value(self):
        # The id reaches a command line: whatever the body, the result is empty or one plain case id.
        import random
        rng = random.Random(7)
        alphabet = "Plan coverage growth:\n\r `$();|&<>'\"\\/-_ab01#*-!\t\u0430\u200b"
        safe = re.compile(r"[a-z0-9][a-z0-9_-]*(?:/[a-z0-9][a-z0-9_-]*)+")
        for _ in range(3000):
            text = "".join(rng.choice(alphabet) for _ in range(rng.randint(0, 80)))
            if rng.random() < 0.5:
                text = "Plan coverage growth: " + text
            try:
                got = gate.growth_case(text)
            except gate.GrowthError:
                continue
            self.assertTrue(got == "" or safe.fullmatch(got), repr(text))


class GrowthMainTest(unittest.TestCase):
    def run_main(self, argv, **env):
        out, err = io.StringIO(), io.StringIO()
        with mock.patch.dict(os.environ, env, clear=True), mock.patch("sys.argv", ["x", *argv]), \
                contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = gate.main()
        return code, out.getvalue(), err.getvalue()

    def test_print_mode(self):
        self.assertEqual((0, "\n", ""), self.run_main(["--print-growth-case"], PR_BODY="Plan coverage growth: none (x)"))
        self.assertEqual((0, "\n", ""), self.run_main(["--print-growth-case"]))
        self.assertEqual((0, "a/b\n", ""), self.run_main(["--print-growth-case"], PR_BODY="Plan coverage growth: a/b"))

    def test_print_mode_rejects_a_bad_line_with_exit_2(self):
        code, out, err = self.run_main(["--print-growth-case"], PR_BODY="Plan coverage growth: $(id)")
        self.assertEqual((2, ""), (code, out))
        self.assertIn("must be", err)

    def test_print_mode_runs_for_a_draft_and_an_automation_author(self):
        env = {"PR_BODY": "Plan coverage growth: a/b", "PR_AUTHOR": "dependabot[bot]", "PR_DRAFT": "true"}
        self.assertEqual((0, "a/b\n", ""), self.run_main(["--print-growth-case"], **env))

    def test_default_mode_fails_a_bad_growth_line(self):
        env = {"PR_AUTHOR": "someone", "PR_DRAFT": "false"}
        bad = body("- gate ok") + "\nPlan coverage growth: x; rm -rf /\n"
        self.assertEqual(1, self.run_main([], PR_BODY=bad, **env)[0])
        good = body("- gate ok") + "\nPlan coverage growth: none (nothing grows)\n"
        self.assertEqual(0, self.run_main([], PR_BODY=good, **env)[0])
        named = body("- gate ok") + "\nPlan coverage growth: a/b\n"
        self.assertEqual(0, self.run_main([], PR_BODY=named, **env)[0])


class MainTest(unittest.TestCase):
    def run_gate(self, **env):
        with mock.patch.dict(os.environ, env, clear=True), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            return gate.main()

    def test_ready_pull_request_without_proof_fails(self):
        self.assertEqual(1, self.run_gate(PR_BODY="## Summary\n", PR_AUTHOR="someone", PR_DRAFT="false"))
        self.assertEqual(1, self.run_gate())

    def test_filled_pull_request_passes(self):
        self.assertEqual(0, self.run_gate(PR_BODY=body("- gate ok"), PR_AUTHOR="someone", PR_DRAFT="false"))

    def test_draft_passes(self):
        self.assertEqual(0, self.run_gate(PR_BODY="", PR_AUTHOR="someone", PR_DRAFT="true"))

    def test_automation_passes(self):
        for author in sorted(gate.AUTOMATION_AUTHORS):
            with self.subTest(author=author):
                self.assertEqual(0, self.run_gate(PR_BODY="", PR_AUTHOR=author, PR_DRAFT="false"))


if __name__ == "__main__":
    unittest.main()
