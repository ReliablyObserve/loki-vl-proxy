"""Unit tests for conformance/scripts/sync_vl_surface.py (its hand-off to the Go scan) and link_ast.py (the map)."""
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

REPO = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(REPO / "conformance" / "scripts"))
import link_ast  # noqa: E402
import sync_vl_surface as surface  # noqa: E402

class OfflineRefreshTest(unittest.TestCase):
    """The scan of the proxy's sources is the Go command's (its rules are held by the test of test/registry/vlsurface);
    this script only starts it from the repository root and keeps its summary line."""

    def test_offline_runs_the_go_command_and_returns_the_inventory(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory, "surface.json")
            path.write_text('{"constructs": [{"kind": "pipe", "name": "sort", "used_by_proxy": true}]}')
            done = subprocess.CompletedProcess([], 0, stdout=f"{path}: 1 of 1 constructs emitted by the proxy\n", stderr="")
            with mock.patch.object(surface.subprocess, "run", return_value=done) as run:
                doc = surface.refresh_usage(str(path))
            self.assertEqual(run.call_args.args[0], ["go", "run", "./test/registry/cmd/vlsurface", "--offline", str(path)])
            self.assertEqual(doc["constructs"][0]["name"], "sort")

    def test_a_failing_scan_stops_with_its_message(self):
        done = subprocess.CompletedProcess([], 1, stdout="", stderr="vlsurface: no constructs list\n")
        with mock.patch.object(surface.subprocess, "run", return_value=done):
            with self.assertRaises(SystemExit) as raised:
                surface.refresh_usage("missing.json")
        self.assertEqual(str(raised.exception), "vlsurface: no constructs list")


class MapTest(unittest.TestCase):
    def test_series_count_and_ranking_map_to_real_constructs(self):
        self.assertEqual(link_ast.MAP["count"], ["stats-count"])
        self.assertEqual(link_ast.MAP["topk"], ["pipe-sort"])
        self.assertEqual(link_ast.MAP["bottomk"], ["pipe-sort"])
        self.assertEqual(link_ast.MAP["unpack"], ["pipe-unpack-json"])
        # Implementation files of VictoriaLogs, not LogsQL constructs.
        self.assertFalse({"pipe-sort-topk", "pipe-unpack", "pipe-top"} & {c for v in link_ast.MAP.values() for c in v})

    def test_partial_building_blocks_say_what_they_cover_and_syntax_is_not_a_gap(self):
        for op in ("+", "/", "==", ">", "or", "and"):
            self.assertIn(op, link_ast.MAP)
            self.assertTrue(link_ast.PARTIAL[op])
        self.assertEqual(set(link_ast.NOT_APPLICABLE), {"|", "offset"})
        self.assertEqual(link_ast.version_key("v1.49.0") > link_ast.version_key("v1.40.0"), True)


if __name__ == "__main__":
    unittest.main()
