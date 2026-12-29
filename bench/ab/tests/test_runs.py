"""The README section states one run (conformance/scripts/perf_evidence.py): one commit and one stamp, whatever else the
results directory holds. How the history keys and judges runs is test/perf/history's (Go)."""
import json
import os
import sys
import tempfile
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", "..", ".."))
sys.path.insert(0, os.path.join(REPO, "conformance", "scripts"))
import perf_evidence as pe  # noqa: E402

DAY = "2026-11-03"
EARLY, LATE = "2026-11-03T03:20:00Z", "2026-11-03T14:05:00Z"
COUNTERS = {"cold": {"result": {"entriesFound": 0, "bytesReceived": 0}, "statsResult": {"entriesFound": 2}}}


def row(shape="logs | json"):
    """A row of a run summary, as bench/ab/report.py writes it."""
    return {"shape": shape, "range": "1h", "verdict": "same",
            "p50": {"release": 0.5, "main": 0.5, "loki": 0.4}, "cold": {"release": 1.0, "main": 0.4, "loki": 0.9},
            "status": {"release": "200", "main": "200", "loki": "200"}, "parity_vs_reference": "same",
            "cache": {"loki": dict(COUNTERS)}}


def summary(date, *rows, name="control", **extra):
    return {"set": name, "label": "daily", "date": date, "baseline": "release", "candidate": "main",
            "reference": "loki", "runs": 7, "valid": True, "restart_before": "0", "restart_after": "0",
            "rows": list(rows or [row()]), **extra}


class ShownRunTest(unittest.TestCase):
    """The README section states one run: one commit, one stamp, whatever else the results directory holds."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.patch = pe.RESULTS
        pe.RESULTS = self.dir
        self.spec = {"control": {"shapes": [{"name": "logs | json"}, {"name": "other"}]}}

    def tearDown(self):
        pe.RESULTS = self.patch

    def save(self, name, at, commit, profile="loki-defaults", shape="logs | json", date=DAY, **extra):
        s = summary(date, row(shape=shape), profile=profile, commit=commit, **({"measured_at": at} if at else {}), **extra)
        with open(os.path.join(self.dir, f"daily-{name}.json"), "w") as f:
            json.dump(s, f)

    def test_summaries_of_another_run_of_the_same_date_are_left_out(self):
        self.save("a", EARLY, "aaa", shape="other")
        self.save("b", LATE, "bbb")
        latest, date, profile = pe.daily_runs(self.spec, [])
        self.assertEqual([(k, s["commit"]) for k, (_, s, _) in latest.items()], [(("control", "logs | json", "1h"), "bbb")])
        self.assertEqual((date, profile), (DAY, "loki-defaults"))

    def test_a_profile_of_the_run_is_chosen_from_that_run_only(self):
        self.save("a", EARLY, "aaa", profile="loki-defaults", shape="other")
        self.save("a.aligned", LATE, "bbb", profile="aligned")
        latest, _, profile = pe.daily_runs(self.spec, [])
        self.assertEqual(profile, "aligned")
        self.assertEqual({s["commit"] for _, s, _ in latest.values()}, {"bbb"})

    def test_results_saved_before_runs_were_stamped_are_chosen_by_their_date(self):
        self.save("a", None, "aaa", date="2026-11-02")
        self.save("b", None, "bbb", date="2026-11-03")
        latest, date, _ = pe.daily_runs(self.spec, [])
        self.assertEqual((date, {s["commit"] for _, s, _ in latest.values()}), (DAY, {"bbb"}))

    def test_a_stamped_run_is_newer_than_an_unstamped_summary_of_its_date(self):
        self.save("a", None, "aaa")
        self.save("b", EARLY, "bbb", shape="other")
        latest, _, _ = pe.daily_runs(self.spec, [])
        self.assertEqual({s["commit"] for _, s, _ in latest.values()}, {"bbb"})

    def test_the_other_profile_rows_are_those_of_the_run_shown_not_of_the_date(self):
        self.save("a", EARLY, "aaa", profile="aligned", shape="other")
        self.save("b", LATE, "bbb", profile="loki-defaults")
        latest, date, profile = pe.daily_runs(self.spec, [])
        runs = pe.profile_runs(self.spec, [], date, pe.run_key(next(iter(latest.values()))[1]))
        self.assertEqual(list(runs), ["loki-defaults"])   # the aligned summary is another run's
        self.assertEqual(list(pe.profile_runs(self.spec, [], date)), ["aligned", "loki-defaults"])   # the date alone mixes

    def test_a_profile_only_an_earlier_run_of_the_date_ran_is_not_reported_as_run_today(self):
        days = [{"date": DAY, "commits": ["aaa"], "profiles": {"aligned": {}, "loki-defaults": {}}},
                {"date": DAY, "commits": ["bbb"], "profiles": {"loki-defaults": {}}}]
        last = pe.profile_last(days, {"loki-defaults"}, DAY)
        self.assertEqual(last["loki-defaults"], DAY)
        self.assertNotEqual(last["aligned"], DAY)
        self.assertIn("earlier run", last["aligned"])
        text = pe.other_profile_sentence({"profile_last": last, "date": DAY}, {"aligned": "n", "loki-defaults": "n"}, ["aligned"])
        self.assertIn("did not run on 2026-11-03", text)
        # A run that did run it, or a date it ran on alone, reads as before.
        self.assertEqual(pe.profile_last(days, {"aligned", "loki-defaults"}, DAY)["aligned"], DAY)


if __name__ == "__main__":
    unittest.main()
