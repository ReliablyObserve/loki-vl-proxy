"""The Python call sites of test/perf/cmd/perfhistory: daily.py's history write and perfhistory.py itself.

The program is replaced by a stub (gostub.py): its logic is tested in Go (test/perf/history, test/perf/cmd/perfhistory)."""
import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import daily
import history
import perfhistory
from gostub import Go

FOUND = {"regressions": [1], "improvements": [], "ratchet_lost": [], "loki_failed": [], "ratchet": [1, 2],
         "ratchet_added": [1], "ratchet_unmeasured": 3, "over_2x": [], "over_2x_added": [], "over_2x_removed": [],
         "over_2x_new": []}


def summaries(*names):
    return [{"set": n, "date": "2026-11-14", "rows": []} for n in names]


class WriteHistoryTest(unittest.TestCase):
    def setUp(self):
        self.out = tempfile.mkdtemp()
        self.logs = []
        patch = mock.patch.object(daily.stack, "log", self.logs.append)
        patch.start()
        self.addCleanup(patch.stop)

    def alerts(self, args):
        with open(args[args.index("-json") + 1], "w") as f:
            json.dump(FOUND, f)
        return ""

    def test_the_files_are_written_by_perfhistory_in_order(self):
        go = Go(alerts=self.alerts)
        with go.patch():
            written = daily.write_history(summaries("a", "b", "a"), self.out, "abc")
        self.assertEqual([c[0] for c in go.calls], ["append", "trend", "acceptance", "alerts"])
        self.assertEqual(go.calls[0][:5], ("append", "-dir", history.HISTORY, "-commit", "abc"))
        self.assertEqual(len(go.calls[0]) - 5, 3)
        self.assertEqual(go.calls[1], ("trend", "-dir", history.HISTORY, "-out", os.path.join(history.HISTORY, "trend.md")))
        self.assertEqual(go.calls[2], ("acceptance", "-dir", history.HISTORY))
        self.assertEqual(go.calls[3], ("alerts", "-dir", history.HISTORY, "-sets", "a,b", "-json", os.path.join(self.out, "alerts.json"),
                                       "-markdown", os.path.join(self.out, "alerts.md"), "-body", os.path.join(self.out, "alerts-body.md")))
        self.assertEqual(written, ["a", "b"])
        self.assertEqual(self.logs, ["alerts: 1 regressions, 0 improvements, 0 ratchet losses, 0 Loki failures, ratchet 2 rows "
                                     "(+1, 3 not measured), above 2x Loki 0 rows (+0, -0, 0 pending add)"])

    def test_only_the_sets_that_gained_a_line_are_judged(self):
        go = Go(alerts=self.alerts, append="already recorded in x\nappended to y\n")
        with go.patch():
            self.assertEqual(daily.write_history(summaries("a", "b"), self.out, "abc"), ["b"])
        self.assertEqual(go.named("alerts")[0][3:5], ("-sets", "b"))

    def test_a_failing_alerts_report_is_logged_and_the_day_is_delivered(self):
        def fail(args):
            raise subprocess.CalledProcessError(1, args)
        go = Go(alerts=fail)
        with go.patch():
            self.assertEqual(daily.write_history(summaries("a"), self.out, "abc"), ["a"])
        self.assertEqual([c[0] for c in go.calls], ["append", "trend", "acceptance", "alerts"])
        self.assertTrue(self.logs[0].startswith("alerts failed, the day is delivered without them: CalledProcessError("))

    def test_a_failing_history_write_is_not_swallowed(self):
        def fail(args):
            raise subprocess.CalledProcessError(1, args)
        with Go(trend=fail).patch(), self.assertRaises(subprocess.CalledProcessError):
            daily.write_history(summaries("a"), self.out, "abc")


class CommandTest(unittest.TestCase):
    def test_it_runs_the_go_program_from_the_repository_root(self):
        done = subprocess.CompletedProcess([], 0, stdout="out\n")
        with mock.patch.object(subprocess, "run", return_value=done) as run:
            self.assertEqual(perfhistory.run("trend", "-dir", "d"), "out\n")
        args, kwargs = run.call_args
        self.assertEqual(args[0], ["go", "run", "./test/perf/cmd/perfhistory", "trend", "-dir", "d"])
        self.assertEqual((kwargs["cwd"], kwargs["check"]), (perfhistory.ROOT, True))
        self.assertTrue(os.path.isfile(os.path.join(perfhistory.ROOT, "test/perf/cmd/perfhistory/main.go")))

    def test_summaries_are_files_in_their_order(self):
        with perfhistory.summary_files([{"set": "x", "n": 1.0}, {"set": "y"}]) as paths:
            self.assertEqual([os.path.basename(p) for p in paths], ["summary-0.json", "summary-1.json"])
            with open(paths[0]) as f:
                self.assertEqual(json.load(f), {"set": "x", "n": 1.0})
        self.assertFalse(os.path.exists(paths[0]))


if __name__ == "__main__":
    unittest.main()
