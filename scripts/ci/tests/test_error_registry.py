"""conformance/scripts/error_registry.py starts the Go command; the registry's rules are held by the replay and
repository tests of test/registry/errorregistry."""
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO / "conformance" / "scripts"))
import error_registry  # noqa: E402


class WrapperTest(unittest.TestCase):
    def test_the_wrapper_passes_its_arguments_and_returns_the_exit_code(self):
        done = subprocess.CompletedProcess([], 1)
        with mock.patch.object(error_registry.subprocess, "run", return_value=done) as run:
            self.assertEqual(1, error_registry.main(["--check", "--base-text", "base.json"]))
        self.assertEqual(run.call_args.args[0],
                         ["go", "run", "./test/registry/cmd/errorregistry", "--check", "--base-text", "base.json"])


if __name__ == "__main__":
    unittest.main()
