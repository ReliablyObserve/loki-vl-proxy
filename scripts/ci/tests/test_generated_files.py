"""The generated files the regenerate bot owns: the list, the edit guard of pull requests, the scope short-circuit of
the bot's own pull request and the conformance gate's pending mode."""

import contextlib
import importlib.util
import io
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.ci import change_scope, check_generated_edits, generated_files as gf

REPO = Path(__file__).resolve().parents[3]


def load_gate():
    cwd = os.getcwd()
    os.chdir(REPO)
    try:
        spec = importlib.util.spec_from_file_location("check_conformance_generated", REPO / "scripts/ci/check_conformance.py")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    finally:
        os.chdir(cwd)


def git(cwd, *args):
    return subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, text=True).stdout.strip()


README = "# Proxy\n\nIntro.\n\n<!-- quality-summary:start -->\n12 of 20 match\n<!-- quality-summary:end -->\n\n" \
         "<!-- translation-overhead:start -->\nfast\n<!-- translation-overhead:end -->\n\n" \
         "<!-- resource-comparison:start -->\nsmall\n<!-- resource-comparison:end -->\n\nOutro.\n"


class OwnedListTest(unittest.TestCase):
    def test_every_owned_file_is_written_by_a_generator_of_the_gate(self):
        gate = load_gate()
        written = {target for _, target, _ in gate.REPORTS} | {gate.WIRING}
        for path in gf.owned_paths():
            self.assertIn(path, written)
        for path, section in gf.OWNED:
            if section is not None:
                self.assertTrue(any(gf.report_owned(s, t, f) for s, t, f in gate.REPORTS if t == path),
                                f"no generator writes the {section} section of {path}")

    def test_every_generator_target_is_owned_or_strict(self):
        for script, target, flag in load_gate().REPORTS:
            with self.subTest(target=target, flag=flag):
                self.assertTrue(gf.report_owned(script, target, flag) or target in gf.STRICT,
                                f"{script} {flag or ''} {target}: neither owned by the bot nor strict")

    def test_strict_files_are_not_owned(self):
        # The proxy's error sites, the VictoriaLogs surface, the AST links and the matrix link are read by a pull
        # request's own tests (TestErrorLayerSitesMatchTheCensus and others): a pull request keeps committing them.
        for path in gf.STRICT:
            self.assertFalse(gf.is_owned(path), path)
        self.assertFalse(gf.is_owned("conformance/registry/query-plan.json"))

    def test_every_owned_section_has_one_pair_of_markers_in_the_repository(self):
        for path, section in gf.OWNED:
            if section is not None:
                with self.subTest(path=path, section=section):
                    text = (REPO / path).read_text(encoding="utf-8")
                    self.assertIsNotNone(gf.section_text(text, section))


class OwnedEditsTest(unittest.TestCase):
    def edits(self, path, base, head):
        return gf.owned_edits([path], lambda _: (base, head))

    def test_a_whole_file_counts_on_any_change(self):
        path = "conformance/registry/generated/census.json"
        self.assertEqual(self.edits(path, "{}\n", '{"a": 1}\n'), [(path, None)])
        self.assertEqual(self.edits(path, "{}\n", "{}\n"), [])
        self.assertEqual(self.edits(path, "{}\n", None), [(path, None)])

    def test_a_mixed_file_counts_only_inside_its_owned_sections(self):
        outside = README.replace("Intro.", "Intro, longer.")
        self.assertEqual(self.edits("README.md", README, outside), [])
        inside = README.replace("12 of 20", "13 of 20")
        self.assertEqual(self.edits("README.md", README, inside), [("README.md", "quality-summary")])

    def test_a_removed_marker_counts(self):
        broken = README.replace("<!-- resource-comparison:end -->\n", "")
        self.assertEqual(self.edits("README.md", README, broken), [("README.md", "resource-comparison")])

    def test_files_nobody_owns_never_count(self):
        self.assertEqual(gf.owned_edits(["internal/proxy/a.go", "docs/operations.md"], lambda _: ("a", "b")), [])

    def test_owned_view_reads_the_sections_only(self):
        self.assertEqual(gf.owned_view("README.md", README), gf.owned_view("README.md", README.replace("Outro.", "x")))
        self.assertNotEqual(gf.owned_view("README.md", README), gf.owned_view("README.md", README.replace("fast", "slow")))
        self.assertIsNone(gf.owned_view("docs/operations.md", README))


class CommittedCopyTest(unittest.TestCase):
    """committed_copy_problems: the rule the tests holding a committed copy to its generator follow."""

    def test_an_owned_section_may_lag_its_generator(self):
        regenerated = README.replace("12 of 20", "13 of 20")
        self.assertEqual(gf.committed_copy_problems("README.md", "quality-summary", README, regenerated), [])

    def test_regenerating_an_owned_section_must_not_move_text_outside_it(self):
        regenerated = README.replace("12 of 20", "13 of 20").replace("Outro.", "Moved.")
        self.assertTrue(gf.committed_copy_problems("README.md", "quality-summary", README, regenerated))

    def test_an_owned_section_keeps_one_pair_of_markers(self):
        regenerated = README.replace("<!-- quality-summary:end -->\n", "")
        self.assertTrue(gf.committed_copy_problems("README.md", "quality-summary", README, regenerated))

    def test_an_owned_whole_file_may_lag(self):
        self.assertEqual(gf.committed_copy_problems("conformance/reports/census.md", None, "a\n", "b\n"), [])

    def test_a_file_pull_requests_still_commit_must_be_current(self):
        path = "conformance/registry/generated/proxy/errors.json"
        self.assertEqual(gf.committed_copy_problems(path, None, "a\n", "a\n"), [])
        self.assertEqual(gf.committed_copy_problems(path, None, "a\n", "b\n"), [f"{path} is stale"])
        # The vl-support table of README.md is not owned: it stays strict.
        self.assertTrue(gf.committed_copy_problems("README.md", "vl-support", "a", "b"))


class EditGuardTest(unittest.TestCase):
    """check_generated_edits.py on a real git history: a base commit and a pull request's head."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = self.tmp.name
        git(self.root, "init", "-q", "-b", "main")
        git(self.root, "config", "user.email", "t@example.com")
        git(self.root, "config", "user.name", "t")
        git(self.root, "config", "commit.gpgsign", "false")
        self.write("README.md", README)
        self.write("conformance/reports/census.md", "census 1\n")
        self.write("internal/proxy/a.go", "package proxy\n")
        git(self.root, "add", "-A")
        git(self.root, "commit", "-qm", "base")

    def write(self, path, text):
        file = Path(self.root) / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text, encoding="utf-8")

    def head(self, **files):
        for path, text in files.items():
            self.write(path, text)
        git(self.root, "add", "-A")
        git(self.root, "commit", "-qm", "head")

    def guard(self, author="someone", head_repo="owner/repo"):
        env = {"PR_AUTHOR": author, "PR_HEAD_REPO": head_repo, "GITHUB_REPOSITORY": "owner/repo"}
        out = io.StringIO()
        old = {k: os.environ.get(k) for k in env}
        os.environ.update(env)
        cwd = os.getcwd()
        os.chdir(self.root)
        try:
            with contextlib.redirect_stdout(out):
                code = check_generated_edits.main([])
        finally:
            os.chdir(cwd)
            for k, v in old.items():
                if v is None:
                    os.environ.pop(k, None)
                else:
                    os.environ[k] = v
        return code, out.getvalue()

    def test_a_product_change_passes(self):
        self.head(**{"internal/proxy/a.go": "package proxy\n\nvar x = 1\n"})
        self.assertEqual(self.guard()[0], 0)

    def test_a_committed_census_fails_and_names_the_restore_command(self):
        self.head(**{"conformance/reports/census.md": "census 2\n"})
        code, out = self.guard()
        self.assertEqual(code, 1)
        self.assertIn("git checkout origin/main -- conformance/reports/census.md", out)

    def test_an_edit_inside_a_readme_section_fails(self):
        self.head(**{"README.md": README.replace("12 of 20", "13 of 20")})
        code, out = self.guard()
        self.assertEqual(code, 1)
        self.assertIn("quality-summary", out)

    def test_an_edit_outside_the_readme_sections_passes(self):
        self.head(**{"README.md": README.replace("Intro.", "A new introduction.")})
        self.assertEqual(self.guard()[0], 0)

    def test_the_bot_of_this_repository_is_exempt(self):
        self.head(**{"conformance/reports/census.md": "census 2\n"})
        for login in ("reliablyobserve-bot", "github-actions[bot]"):
            with self.subTest(login=login):
                self.assertEqual(self.guard(author=login)[0], 0)

    def test_the_bot_login_from_a_fork_is_not_exempt(self):
        self.head(**{"conformance/reports/census.md": "census 2\n"})
        self.assertEqual(self.guard(author="reliablyobserve-bot", head_repo="fork/repo")[0], 1)

    def test_the_owner_is_not_exempt(self):
        self.head(**{"conformance/reports/census.md": "census 2\n"})
        self.assertEqual(self.guard(author="szibis")[0], 1)


class GeneratedOnlyScopeTest(unittest.TestCase):
    def test_only_owned_files_count_as_infra(self):
        self.assertTrue(change_scope.generated_only(["conformance/registry/generated/census.json",
                                                     "conformance/reports/parity-gaps.md", "README.md"]))

    def test_any_other_path_keeps_the_path_tables(self):
        self.assertFalse(change_scope.generated_only(["conformance/registry/generated/census.json",
                                                      "internal/proxy/a.go"]))
        self.assertFalse(change_scope.generated_only(["conformance/registry/generated/proxy/errors.json"]))
        self.assertFalse(change_scope.generated_only([]))

    def test_the_cli_reports_no_lane_for_the_bot_pull_request(self):
        paths = ["conformance/registry/generated/census.json", "conformance/registry/generated/wiring.json",
                 "conformance/reports/census.md", "docs/compatibility-coverage.md"]
        self.assertEqual(change_scope.scope_lane(paths), change_scope.PRODUCT)
        with tempfile.TemporaryDirectory() as directory:
            listing = Path(directory) / "files.txt"
            listing.write_text("\n".join(paths) + "\n")
            output = Path(directory) / "out.txt"
            with contextlib.redirect_stdout(io.StringIO()):
                change_scope.main(["--files-from", str(listing), "--github-output", str(output)])
            text = output.read_text()
        for flag in ("product=false", "stack=false", "perf=false", "evidence=false"):
            self.assertIn(flag, text)

    def test_the_isolated_cli_of_the_workflow_reports_no_product_lane(self):
        import sys
        done = subprocess.run([sys.executable, "-I", str(REPO / "scripts/ci/change_scope.py"), "--files-from", "-"],
                              input="conformance/reports/parity-gaps.md\nconformance/registry/generated/census.json\n",
                              capture_output=True, text=True, cwd=REPO)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertIn("product=false", done.stdout)
        self.assertNotIn("classifier failed", done.stderr)

    def test_no_owned_file_ships(self):
        # No changelog entry is ever required for the bot pull request.
        for path in gf.owned_paths():
            self.assertFalse(change_scope.ships(path), path)


class GatePendingModeTest(unittest.TestCase):
    def test_a_stale_owned_file_is_pending_unless_strict(self):
        gate = load_gate()
        failures, pending = [], []
        with contextlib.redirect_stdout(io.StringIO()):
            gate.stale_report(True, "pending", "conformance/reports/census.md", "x", failures, pending)
        self.assertEqual((failures, pending), ([], ["conformance/reports/census.md"]))
        failures, pending = [], []
        with contextlib.redirect_stdout(io.StringIO()):
            gate.stale_report(True, "strict", "conformance/reports/census.md", "x", failures, pending)
        self.assertEqual((failures, pending), (["conformance/reports/census.md stale"], []))

    def test_a_stale_strict_file_fails_in_both_modes(self):
        gate = load_gate()
        for mode in ("pending", "strict"):
            failures, pending = [], []
            with contextlib.redirect_stdout(io.StringIO()):
                gate.stale_report(False, mode, "conformance/registry/generated/proxy/errors.json", "x", failures, pending)
            self.assertEqual(len(failures), 1, mode)

    def test_the_matrix_outputs_its_check_rewrites_are_compared(self):
        # matrix_link.py --check rewrites both before the REPORTS loop takes its backups.
        gate = load_gate()
        self.assertEqual(set(gate.MATRIX_OUTPUTS), {"conformance/reports/compatibility-matrix.md",
                                                    "conformance/registry/generated/matrix-link.json"})
        # They count the registry's cases (the live proof line), so the regenerate bot owns them.
        for path in gate.MATRIX_OUTPUTS:
            self.assertTrue(gf.is_owned(path), path)

    def test_the_pending_run_puts_the_committed_copies_back(self):
        gate = load_gate()
        with tempfile.TemporaryDirectory() as directory:
            kept, gone = Path(directory) / "kept.md", Path(directory) / "new.md"
            kept.write_text("committed\n")
            saved = gate.snapshot([str(kept), str(gone)])
            kept.write_text("regenerated\n")
            gone.write_text("written by a generator\n")
            gate.restore(saved)
            self.assertEqual(kept.read_text(), "committed\n")
            self.assertFalse(gone.exists())


if __name__ == "__main__":
    unittest.main()
