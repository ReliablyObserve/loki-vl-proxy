"""conformance/scripts/sync_errors.py starts the Go command; the scan's own behaviour is tested in
test/registry/syncerrors (the recorded answers of the script it replaced, and the repository checks)."""
import sys
import unittest
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO / "conformance" / "scripts"))
import sync_errors  # noqa: E402


class SyncErrorsWrapperTest(unittest.TestCase):
    def test_the_script_starts_the_go_command_with_its_arguments(self):
        done = mock.Mock(returncode=3)
        with mock.patch.object(sync_errors.subprocess, "run", return_value=done) as run:
            self.assertEqual(3, sync_errors.main(["x"]))
        self.assertEqual(run.call_args.args[0], ["go", "run", "./test/registry/cmd/syncerrors", "x"])


if __name__ == "__main__":
    unittest.main()
