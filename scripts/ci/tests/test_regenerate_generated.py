"""scripts/ci/regenerate_generated.py: the two-pass regeneration."""

import subprocess
import tempfile
import unittest
from pathlib import Path

from scripts.ci import regenerate_generated as rg

CENSUS = "conformance/reports/census.md"
GAPS = "conformance/reports/parity-gaps.md"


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


if __name__ == "__main__":
    unittest.main()
