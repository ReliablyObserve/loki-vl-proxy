"""Unit tests for bench/ab/over2x.py: the above-2× Loki definition, the PR gate, the daily list and the replays."""
import contextlib
import glob
import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
sys.path.insert(0, os.path.join(HERE, "..", "..", "..", "conformance", "scripts"))
import comment  # noqa: E402
import history  # noqa: E402
import over2x  # noqa: E402
import perf_evidence  # noqa: E402
import pr_smoke  # noqa: E402

_DEFAULT_VARIANT = over2x.OVER_BASE_VARIANT

RESULTS = os.path.join(HERE, "..", "results")
NO_BOUNDS = {"blocks": {}, "covers": {}}
NOISE, MIN_DELTA = 0.30, 0.10  # pr_smoke's defaults


def setUpModule():
    # These tests pin the definitions of the legacy gate; the over-base rule is tested in Go (bench/ab/gate).
    over2x.OVER_BASE_VARIANT = ""


def tearDownModule():
    over2x.OVER_BASE_VARIANT = _DEFAULT_VARIANT


def row(shape="s", rng="1h", pr=0.5, base=0.5, loki=0.1, pr_cold=None, base_cold=None, loki_cold=None,
        status=("200", "200", "200"), verdict="same", **extra):
    r = {"shape": shape, "range": rng, "verdict": verdict, "parity_vs_reference": "same",
         "baseline_parity_vs_reference": "same",
         "p50": {"base": base, "pr": pr, "loki": loki},
         "cold": {"base": base if base_cold is None else base_cold, "pr": pr if pr_cold is None else pr_cold,
                  "loki": loki if loki_cold is None else loki_cold},
         "status": dict(zip(("base", "pr", "loki"), status))}
    r.update(extra)
    return r


def summary(*rows, set_name="control", **extra):
    return {"set": set_name, "baseline": "base", "candidate": "pr", "reference": "loki", "runs": 4, "valid": True,
            "restart_before": "0", "restart_after": "0", "rows": list(rows), **extra}


def listed(shape="s", rng="1h", mode="warm", ratio=5.0, set_name="control", profile="aligned"):
    return {(profile, set_name, shape, rng, mode): {"profile": profile, "set": set_name, "shape": shape, "range": rng,
                                                    "mode": mode, "ratio": ratio}}


def kinds(s, baseline, mode="warm"):
    return [(f["kind"], f.get("note", "")) for f in over2x.gate(s, baseline, NOISE, MIN_DELTA) if f["mode"] == mode]


class DefinitionTest(unittest.TestCase):
    def test_ratio_and_absolute_floor(self):
        self.assertTrue(over2x.above(0.3, 0.1))
        self.assertFalse(over2x.above(0.2, 0.1))        # exactly 2×
        self.assertFalse(over2x.above(0.010, 0.003))    # 3.3× but 7 ms: noise
        self.assertFalse(over2x.above(0.149, 0.1))      # 1.49×
        self.assertFalse(over2x.above(0.09, 0.04))      # 2.25× but 50 ms: inside the floor
        self.assertTrue(over2x.above(0.0901, 0.04))
        self.assertTrue(over2x.above(0.2, 0.0))         # Loki answered in no time
        self.assertFalse(over2x.above(None, 0.1))

    def test_comparability(self):
        self.assertEqual(over2x.judge(0.5, 0.1, "200", "200", False), "above")
        self.assertEqual(over2x.judge(0.15, 0.1, "200", "200", False), "within")
        # A Loki error or timeout is not a proxy defect: recorded apart, never counted.
        self.assertEqual(over2x.judge(0.5, 30.0, "200", "504", False), "loki_failed")
        self.assertEqual(over2x.judge(0.5, 0.1, "200", "200/504", False), "loki_failed")
        self.assertEqual(over2x.judge(0.5, 0.1, "500", "200", False), "not_comparable")
        self.assertEqual(over2x.judge(0.5, 0.1, "200", "200", True), "not_comparable")  # Loki's cache answered

    def test_cache_answered_cold_drops_cold_only(self):
        r = row(pr=0.5, loki=0.1, cold_cache_served=["loki"])
        states = {m["mode"]: m["state"] for m in over2x.measure(summary(r))}
        self.assertEqual(states, {"cold": "not_comparable", "warm": "above"})
        stale = row(pr=0.5, loki=0.1, stale=["loki"])
        self.assertEqual({m["mode"]: m["state"] for m in over2x.measure(summary(stale))},
                         {"cold": "not_comparable", "warm": "above"})

    def test_modes_of_a_summary(self):
        cold_only = summary(row(pr=0.5, loki=0.1), timing="cold")
        self.assertEqual([m["mode"] for m in over2x.measure(cold_only)], ["cold"])
        refresh = row(pr=0.2, loki=0.1, refresh={"pr": 0.6, "loki": 0.1, "base": 0.6},
                      refresh_status={"pr": "200", "loki": "200", "base": "200"})
        got = {m["mode"]: (m["state"], m["ratio"]) for m in over2x.measure(summary(refresh))}
        self.assertEqual(got, {"cold": ("within", 2.0), "warm": ("within", 2.0), "refresh": ("above", 6.0)})

    def test_history_rows_judge_like_summaries(self):
        # The daily list is kept from history lines; they must give what the summary gives, on real data.
        n = 0
        for path in sorted(glob.glob(os.path.join(RESULTS, "daily-*.json"))):
            with open(path) as f:
                s = json.load(f)
            from_summary = {(m["shape"], m["range"], m["mode"]): m["state"] for m in over2x.measure(s)}
            for hrow in history.rows_of(history.entry(s)).values():
                for mode, pair in over2x.history_pairs(hrow).items():
                    self.assertEqual(over2x.judge(*pair), from_summary[(hrow["shape"], hrow["range"], mode)])
                    n += 1
        self.assertGreater(n, 0)


class GateTest(unittest.TestCase):
    def test_new_row(self):
        # base 0.15 s within 2× of Loki's 0.1 s; the PR takes 0.5 s, not listed.
        self.assertEqual(kinds(summary(row(pr=0.5, base=0.15)), {}), [("new", "")])

    def test_known_row_within_noise_passes(self):
        s = summary(row(pr=0.52, base=0.5))
        self.assertEqual(kinds(s, listed(ratio=5.0)), [("known", "as slow on base")])
        self.assertEqual(kinds(s, {}), [("known", "as slow on base")])  # listed or not

    def test_worsened_listed_row(self):
        # listed at 5×; the base is at 5× in this run, the PR at 9×: worse than both beyond noise.
        self.assertEqual(kinds(summary(row(pr=0.9, base=0.5)), listed(ratio=5.0)), [("worsened", "listed")])

    def test_listed_row_slower_than_base_but_within_its_listed_ratio_is_known(self):
        # The base is fine in this run (1.5×), the PR at 4×: slower than base, but not beyond the listed 5×.
        self.assertEqual(kinds(summary(row(pr=0.4, base=0.15)), listed(ratio=5.0)), [("known", "listed")])

    def test_listed_row_worse_than_its_ratio_but_not_than_base_is_known(self):
        # Both builds at 9× in this run (the PR smoke's data is not the daily's): the PR did not do it.
        self.assertEqual(kinds(summary(row(pr=0.92, base=0.9)), listed(ratio=5.0)), [("known", "as slow on base")])

    def test_improved_row_passes(self):
        s = summary(row(pr=0.3, base=0.9))
        self.assertEqual(kinds(s, listed(ratio=9.0)), [("known", "as slow on base")])
        fixed = summary(row(pr=0.15, base=0.9))
        self.assertEqual(kinds(fixed, listed(ratio=9.0)), [("cleared", "")])

    def test_base_also_above_in_the_same_run(self):
        # Not listed (the weekly run never measured it above), but the base build is as slow here.
        self.assertEqual(kinds(summary(row(pr=0.55, base=0.5)), {}), [("known", "as slow on base")])
        # ... and a PR that makes it worse than the base beyond noise is flagged even though it is not listed.
        self.assertEqual(kinds(summary(row(pr=0.9, base=0.5)), {}), [("worsened", "above 2× on base too")])

    def test_base_just_under_the_floor_and_pr_within_noise_is_known(self):
        # Replayed 2026-10-14 (#760) D volume 1h warm: base 2.72× but 49.9 ms over Loki, PR 98 ms: not moved.
        self.assertEqual(kinds(summary(row(pr=0.098, base=0.0789, loki=0.029)), {}),
                         [("known", "within noise of base")])

    def test_base_not_comparable_makes_a_new_row(self):
        s = summary(row(pr=0.5, base=0.5, status=("502", "200", "200"), verdict="fixed"))
        self.assertEqual(kinds(s, {}), [("new", "")])

    def test_loki_failure_is_recorded_apart(self):
        s = summary(row(pr=0.5, base=0.15, loki=90.0, status=("200", "200", "504")))
        self.assertEqual(kinds(s, {}), [("loki_failed", "")])
        self.assertEqual(over2x.failing(over2x.gate(s, {}, NOISE, MIN_DELTA)), [])

    def test_cold_mode_uses_cold_runs(self):
        s = summary(row(pr=0.12, base=0.12, loki=0.1, pr_cold=1.0, base_cold=0.2, loki_cold=0.2))
        self.assertEqual(kinds(s, {}, "cold"), [("new", "")])
        self.assertEqual(kinds(s, {}, "warm"), [])

    def test_remeasure_lists_failing_cold_and_warm_shapes_only(self):
        r = row(shape="ref", pr=0.12, base=0.12, refresh={"pr": 0.9, "base": 0.1, "loki": 0.1},
                refresh_status={"pr": "200", "base": "200", "loki": "200"})
        s = summary(row(shape="a", pr=0.5, base=0.15), row(shape="b", pr=0.52, base=0.5), r)
        self.assertEqual(over2x.remeasure(s, {}, NOISE, MIN_DELTA), ["a"])

    def test_annotations(self):
        found = over2x.gate(summary(row(shape="50% | json", pr=0.5, base=0.15)), {}, NOISE, MIN_DELTA)
        lines = over2x.annotations(over2x.merge_failing(found, [summary(row(shape="50% | json", pr=0.5, base=0.15))]))
        self.assertEqual(len(lines), 2)  # cold and warm
        self.assertIn("PR ÷ Loki aligned 5.00× · loki-defaults not run", lines[0])
        self.assertTrue(all(line.startswith("::warning title=above 2x Loki::new: control / 50%25 | json") for line in lines))
        merged = over2x.merge_failing(found, [summary(row(shape="50% | json", pr=0.5, base=0.15))])
        self.assertTrue(over2x.annotations(merged, "fail")[0].startswith("::error "))
        many = [dict(merged[0], shape=str(i)) for i in range(12)]
        self.assertEqual(over2x.annotations(many)[-1], "2 more above-2× Loki row(s) in the PR comment")


SELECTION = {"run": True, "changed": 1, "why": {}}
META = {"base": "a" * 40, "head": "b" * 40, "runs": 4, "ranges": ["1h"], "noise": 0.3, "min_delta": 0.1,
        "confirm_runs": 7}


class CommentTest(unittest.TestCase):
    rows = [row(shape="new one", pr=0.5, base=0.15), row(shape="known one", pr=0.52, base=0.5),
            row(shape="fine", pr=0.1, base=0.1)]

    def test_warn_mode_changes_nothing_but_the_text(self):
        plain_text, plain = comment.render([summary(*self.rows)], SELECTION, META)
        text, verdict = comment.render([summary(*self.rows)], SELECTION, dict(META, over_2x_loki="warn"), {})
        self.assertEqual({k: v for k, v in verdict.items() if k != "over_2x"}, plain)
        self.assertEqual((verdict["state"], verdict["exit"], verdict["failed"]), ("passed", 0, False))
        self.assertEqual({k: verdict["over_2x"][k] for k in ("mode", "new", "worsened", "known")},
                         {"mode": "warn", "new": 2, "worsened": 0, "known": 2})
        lines = text.splitlines()
        self.assertEqual(lines[0], comment.MARKER)
        self.assertEqual(lines[3], "#### ⚠️ Above 2× Loki: 2 new, 0 worsened")  # right under the title
        self.assertIn("Warning only", text)
        self.assertIn("| new | warm | new one | 1h | **5.00×** | not run | 500 ms | 100 ms | 1.50× | — |", text)
        self.assertIn("2 shape×range above 2× Loki already", text)
        self.assertNotIn("Above 2× Loki", plain_text)

    def test_fail_mode_fails_the_check(self):
        text, verdict = comment.render([summary(*self.rows)], SELECTION, dict(META, over_2x_loki="fail"), {})
        self.assertEqual((verdict["state"], verdict["exit"], verdict["failed"]), ("failed", 1, True))
        self.assertIn("### 🔴 Performance A/B: above 2× Loki", text)
        self.assertIn("#### 🔴 Above 2× Loki: 2 new, 0 worsened", text)
        self.assertIn("This fails `perf-smoke`.", text)

    def test_fail_mode_passes_without_new_or_worsened_rows(self):
        text, verdict = comment.render([summary(*self.rows[1:])], SELECTION, dict(META, over_2x_loki="fail"), {})
        self.assertEqual((verdict["state"], verdict["exit"]), ("passed", 0))
        self.assertNotIn("####", text)

    def test_known_rows_are_capped(self):
        rows = [row(shape=f"k{i:02d}", pr=0.52, base=0.5) for i in range(30)]  # 60 known: cold and warm
        text, verdict = comment.render([summary(*rows)], SELECTION, META, {})
        self.assertEqual(verdict["over_2x"]["known"], 60)
        self.assertIn(f"… and {60 - comment.KNOWN_CAP} more", text)

    def test_other_failures_keep_their_title(self):
        slow = row(shape="slow", pr=0.5, base=0.15, verdict="slower")
        _, verdict = comment.render([summary(slow)], SELECTION, dict(META, over_2x_loki="warn"), {})
        self.assertEqual((verdict["state"], verdict["exit"]), ("failed", 1))


class ConfirmTest(unittest.TestCase):
    def test_a_new_above_2x_row_is_remeasured_and_replaced(self):
        first = summary(row(shape="s", pr=0.5, base=0.15), row(shape="t", pr=0.1, base=0.1))
        redo = summary(row(shape="s", pr=0.16, base=0.15))
        args = type("Args", (), dict(noise=NOISE, min_delta=MIN_DELTA, confirm_runs=7))()
        with mock.patch.object(pr_smoke, "run_matrix", return_value=redo) as run, mock.patch.object(pr_smoke.stack, "log"):
            out = pr_smoke.confirm(first, args, {"confirm_end": 1}, None, "/out", [("base", "u")], {})
        self.assertEqual(run.call_args.args[1], ["s"])
        self.assertTrue(out["rows"][0]["confirmed"])
        self.assertEqual(over2x.failing(over2x.gate(out, {}, NOISE, MIN_DELTA)), [])  # the re-run settles it

    def test_a_cold_finding_survives_a_rerun_whose_loki_cold_the_cache_answered(self):
        # 5 of the 5 confirmed rows of 2026-10-22-json-error-split-1h.json had a cache-served Loki cold.
        first = summary(row(shape="s", pr=0.12, base=0.12, pr_cold=1.0, base_cold=0.2, loki_cold=0.2))
        redo = summary(row(shape="s", pr=0.12, base=0.12, pr_cold=1.0, base_cold=0.2, loki_cold=0.01,
                           cold_cache_served=["loki"]))
        args = type("Args", (), dict(noise=NOISE, min_delta=MIN_DELTA, confirm_runs=7))()
        with mock.patch.object(pr_smoke, "run_matrix", return_value=redo), mock.patch.object(pr_smoke.stack, "log"):
            out = pr_smoke.confirm(first, args, {"confirm_end": 1}, None, "/out", [("base", "u")], {})
        r = out["rows"][0]
        self.assertEqual((r["cold"]["loki"], r.get("cold_cache_served"), r["cold_from_first_pass"]), (0.2, None, True))
        self.assertEqual([(f["kind"], f["mode"], f["confirmed"]) for f in over2x.failing(over2x.gate(out, {}, NOISE, MIN_DELTA))],
                         [("new", "cold", True)])

    def test_a_row_the_other_profile_s_base_clears_is_not_remeasured(self):
        sums = pr989()
        aligned = [sm for sm in sums if sm["profile"] == "aligned" and sm["set"] == "extracted-pushdown"][0]
        args = type("Args", (), dict(noise=NOISE, min_delta=MIN_DELTA, confirm_runs=7))()
        with mock.patch.object(pr_smoke, "run_matrix") as run:
            pr_smoke.confirm(aligned, args, {"confirm_end": 1}, None, "/out", [("base", "u")], {}, None, sums)
        run.assert_not_called()

    def test_without_a_baseline_nothing_extra_is_remeasured(self):
        first = summary(row(shape="s", pr=0.5, base=0.15))
        args = type("Args", (), dict(noise=NOISE, min_delta=MIN_DELTA, confirm_runs=7))()
        with mock.patch.object(pr_smoke, "run_matrix") as run:
            pr_smoke.confirm(first, args, {"confirm_end": 1}, None, "/out", [("base", "u")])
        run.assert_not_called()


class MainTest(unittest.TestCase):
    """pr_smoke.main: the list comes from the base commit, reaches the comment, and the mode decides the exit."""

    def run_main(self, mode):
        out = tempfile.mkdtemp()
        sel = os.path.join(out, "sel.json")
        with open(sel, "w") as f:
            json.dump({"run": True, "sets": {"control": ["s"]}, "why": {}}, f)
        result = summary(row(shape="s", pr=0.5, base=0.15))
        argv = ["pr_smoke.py", "--base", "HEAD", "--selection", sel, "--out", out, "--over-2x-loki", mode]
        stdout = io.StringIO()
        with mock.patch.object(sys, "argv", argv), mock.patch.object(pr_smoke, "measure", return_value=[result]) as m, \
                mock.patch.object(pr_smoke.over2x, "baseline_at", return_value={}) as at, \
                mock.patch.object(pr_smoke.over2x, "bounds_at", return_value=NO_BOUNDS) as bounds_at, \
                contextlib.redirect_stdout(stdout):
            code = pr_smoke.main()
        base = pr_smoke.git("rev-parse", "HEAD")
        at.assert_called_once_with(base)
        bounds_at.assert_called_once_with(base)  # the locks of the base: a PR cannot unlock its own rows
        # The list and the locks reach measure (and so the re-measure).
        self.assertEqual(m.call_args.args[-2:], ({}, NO_BOUNDS))
        with open(os.path.join(out, "verdict.json")) as f:
            return code, stdout.getvalue(), json.load(f)

    def test_warn_prints_annotations_and_keeps_the_exit(self):
        code, text, verdict = self.run_main("warn")
        self.assertEqual((code, verdict["state"]), (0, "passed"))
        self.assertIn("::warning title=above 2x Loki::new: control / s / 1h / warm", text)
        self.assertIn("#### ⚠️ Above 2× Loki: 2 new, 0 worsened", text)

    def test_fail_fails(self):
        code, text, verdict = self.run_main("fail")
        self.assertEqual((code, verdict["state"]), (1, "failed"))
        self.assertIn("::error title=above 2x Loki::new: control / s / 1h / cold", text)

    def test_default_mode_is_warn(self):
        self.assertEqual(over2x.DEFAULT_GATE, "warn")


class BaselineFileTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.path = os.path.join(self.dir, over2x.BASELINE_NAME)

    def test_missing_is_empty_and_garbage_is_a_problem(self):
        self.assertEqual(over2x.read_baseline(self.path), ({}, ""))
        with open(self.path, "w") as f:
            f.write("[1, 2]")
        rows, problem = over2x.read_baseline(self.path)
        self.assertEqual(rows, {})
        self.assertIn("cannot be read", problem)

    def test_seed_writes_sorted_rows(self):
        s = summary(row(shape="b", pr=0.5, base=0.5), row(shape="a", pr=0.5, base=0.5, cold_cache_served=["loki"]),
                    row(shape="c", pr=0.1, base=0.1), date="2026-10-24", commit="c" * 40)
        over2x.write_baseline(over2x.seed([s]), self.path)
        rows, _ = over2x.read_baseline(self.path)
        self.assertEqual(list(rows), [("aligned", "control", "a", "1h", "warm"), ("aligned", "control", "b", "1h", "cold"),
                                      ("aligned", "control", "b", "1h", "warm")])
        self.assertEqual(rows[("aligned", "control", "b", "1h", "warm")]["since"], "2026-10-24")
        self.assertEqual(over2x.count_line(list(rows.values())),
                         "above-2× baseline: 3 rows (cold 1, warm 2, refresh 0; aligned 3, loki-defaults 0); "
                         "a new or worsened row fails a pull request")

    def test_the_committed_list_reads(self):
        # pr_smoke reads it from the base of every pull request: a list that cannot be read would stop them all.
        rows, problem = over2x.read_baseline(over2x.BASELINE)
        self.assertEqual(problem, "")
        self.assertTrue(all(r["mode"] in over2x.MODES and r["ratio"] > over2x.RATIO for r in rows.values()))

    def test_baseline_at_reads_the_committed_file(self):
        repo = self.dir
        git = ["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        subprocess.run(git[:3] + ["init", "-q"], check=True)
        os.makedirs(os.path.join(repo, "bench/ab/history"))
        over2x.write_baseline([dict(listed()[("aligned", "control", "s", "1h", "warm")])],
                              os.path.join(repo, over2x.BASELINE_REL))
        subprocess.run(git + ["add", "."], check=True)
        subprocess.run(git + ["commit", "-q", "-m", "x"], check=True)
        self.assertEqual(list(over2x.baseline_at("HEAD", repo)), [("aligned", "control", "s", "1h", "warm")])
        self.assertEqual(over2x.baseline_at("HEAD~5", repo), {})  # no such ref or file: empty


SPEC = {"ranges": {"1h": [3600, 5], "24h": [86400, 60]}, "sets": {"control": {"ranges": ["1h"]}}}


def daily_row(p50=0.5, loki=0.1, cold=0.5, loki_cold=0.1, loki_status="200", shape="s"):
    return {"shape": shape, "range": "1h", "verdict": "same", "parity_vs_reference": "same",
            "p50": {"release": p50, "main": p50, "loki": loki}, "cold": {"release": cold, "main": cold, "loki": loki_cold},
            "status": {"release": "200", "main": "200", "loki": loki_status},
            "cache": {"loki": {"cold": {"result": {"entriesFound": 0}}}}}


class DailyListTest(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp()
        self.n = 0
        self.path = os.path.join(self.dir, over2x.BASELINE_NAME)
        over2x.write_baseline([{"profile": "aligned", "set": "control", "shape": "s", "range": "1h", "mode": "warm", "ratio": 5.0,
                                "proxy_s": 0.5, "loki_s": 0.1, "since": "2026-10-01", "commit": "c"}], self.path)

    def day(self, *rows, runs=7):
        self.n += 1
        s = {"set": "control", "label": "daily", "date": f"2026-10-{self.n:02d}", "baseline": "release",
             "candidate": "main", "reference": "loki", "runs": runs, "valid": True, "rows": list(rows)}
        history.append(s, self.dir, f"c{self.n}" * 12, SPEC)
        return history.write_alerts(self.dir, spec=SPEC)

    def held(self):
        return [over2x.key(r) for r in over2x.read_baseline(self.path)[0].values()]

    def test_removal_needs_two_consecutive_runs_within_2x(self):
        a = self.day(daily_row(p50=0.15, cold=0.15))
        self.assertEqual([r["shape"] for r in a["over_2x_pending"]], ["s"])
        self.assertEqual(self.held(), [("aligned", "control", "s", "1h", "warm")])
        a = self.day(daily_row(p50=0.5, cold=0.15))   # above again: starts over
        self.assertEqual((a["over_2x_pending"], a["over_2x_removed"]), ([], []))
        self.day(daily_row(p50=0.15, cold=0.15))
        a = self.day(daily_row(p50=0.15, cold=0.15))
        self.assertEqual([r["mode"] for r in a["over_2x_removed"]], ["warm"])
        self.assertIn("150 ms against Loki's 100 ms, 1.50×, and within 2× on the previous run too",
                      history.render_alerts(a))
        self.assertEqual(self.held(), [])

    def test_no_automatic_additions(self):
        a = self.day(daily_row(), daily_row(shape="t"))
        self.assertEqual([(r["shape"], r["mode"]) for r in a["over_2x_new"]],
                         [("s", "cold"), ("t", "cold"), ("t", "warm")])
        self.assertEqual(self.held(), [("aligned", "control", "s", "1h", "warm")])
        body = history.render_alerts(a, limit=history.PR_LIMIT)
        self.assertTrue(body.startswith("## ⚠️ Above 2× Loki\n\n**above-2× baseline: 1 rows (cold 0, warm 1, refresh 0; "
                                        "aligned 1, loki-defaults 0); a new or worsened row fails a pull request.**"))
        self.assertIn("- `control` (aligned) t · 1h · warm: 500 ms against Loki's 100 ms, 5.00×", body)
        self.assertEqual((a["regressions"], a["ratchet_lost"]), ([], []))  # warnings, never a red run

    def test_lower_ratio_tightens_and_higher_does_not(self):
        self.day(daily_row(p50=0.3))
        self.assertEqual(over2x.read_baseline(self.path)[0][("aligned", "control", "s", "1h", "warm")]["ratio"], 3.0)
        self.day(daily_row(p50=0.9))
        self.assertEqual(over2x.read_baseline(self.path)[0][("aligned", "control", "s", "1h", "warm")]["ratio"], 3.0)

    def test_loki_failure_and_cut_down_runs_do_not_count_as_within(self):
        self.day(daily_row(p50=0.15, loki_status="504"))
        a = self.day(daily_row(p50=0.15))
        self.assertEqual((len(a["over_2x_pending"]), a["over_2x_removed"]), (1, []))  # the 504 run did not count
        self.day(daily_row(p50=0.15), runs=3)  # a cut-down manual run is not compared
        self.assertEqual(self.held(), [("aligned", "control", "s", "1h", "warm")])

    def test_inside_the_floor_counts_as_within(self):
        self.day(daily_row(p50=0.04, loki=0.006))
        a = self.day(daily_row(p50=0.04, loki=0.006))
        self.assertEqual(a["over_2x_removed"][0]["detail"],
                         "40 ms against Loki's 6 ms, 6.67× (inside the 50 ms floor), and within 2× on the previous run too")

    def test_no_list_no_section(self):
        os.remove(self.path)
        a = self.day(daily_row())
        self.assertEqual(a["over_2x_new"], [])
        self.assertNotIn("Above 2×", history.render_alerts(a))
        self.assertFalse(os.path.exists(self.path))


class PerfEvidenceTest(unittest.TestCase):
    def test_section(self):
        over = {"rule": over2x.RULE, "rows": [{"set": "control", "shape": "a | b", "range": "1h", "mode": "cold",
                                               "proxy_s": 0.5, "loki_s": 0.1, "ratio": 5.0, "since": "2026-10-24"}]}
        text = "\n".join(perf_evidence.over_2x(over))
        self.assertIn("## Above 2× Loki (must fix)", text)
        self.assertIn("1 rows: cold 1, warm 0, refresh 0; aligned 1, loki-defaults 0.", text)
        self.assertIn("| aligned | control | a \\| b | 1h | cold | 0.50s | 0.10s | 5.00× | 2026-10-24 |", text)
        self.assertEqual(perf_evidence.over_2x(None), [])


class ReplayTest(unittest.TestCase):
    """Saved pr_smoke summaries (bench/ab/results) through the gate."""

    def gate(self, name, swap=False):
        with open(os.path.join(RESULTS, name)) as f:
            s = json.load(f)
        if swap:  # what reverting the change would have shown
            s["baseline"], s["candidate"] = s["candidate"], s["baseline"]
        return over2x.gate(s, {}, NOISE, MIN_DELTA)

    def test_merged_prs_add_nothing_above_2x(self):
        for name in ("2026-10-22-json-error-split-1h.json", "2026-10-22-json-error-split-control-1h.json",
                     "2026-10-17-unwrapwithout-control-1h.json", "2026-10-14-detlevel-d-capped-1h.json",
                     "2026-10-11-unwrapsum-1h.json"):
            self.assertEqual(over2x.failing(self.gate(name)), [], name)

    def test_reverting_758_would_be_flagged(self):
        # #758 took | json | __error__="" metrics to VictoriaLogs stats: J1..J5 warm went from ~30-50× Loki to within 2×.
        bad = over2x.failing(self.gate("2026-10-22-json-error-split-1h.json", swap=True))
        self.assertEqual(sorted({f["shape"].split()[0] for f in bad}), ["J1", "J2", "J3", "J4", "J5"])
        self.assertTrue(all(f["kind"] == "new" and f["mode"] == "warm" for f in bad))

    def test_reverting_758_trips_the_committed_locks(self):
        # The J shapes cover semantics/json-error-filter-metric-split-pushdown, locked from the 2026-10-27 weekly run.
        b = seed_bounds()
        with open(os.path.join(RESULTS, "2026-10-22-json-error-split-1h.json")) as f:
            s = json.load(f)
        self.assertEqual(over2x.locked_failing(over2x.gate(s, {}, NOISE, MIN_DELTA, b)), [])
        s["baseline"], s["candidate"] = s["candidate"], s["baseline"]
        locked = over2x.locked_failing(over2x.gate(s, {}, NOISE, MIN_DELTA, b))
        self.assertEqual(sorted({f["shape"].split()[0] for f in locked}), ["J1", "J2", "J3", "J4", "J5"])
        self.assertTrue(all("semantics/json-error-filter-metric-split-pushdown" in f["locked_by"] for f in locked))

    def test_merged_prs_trip_no_committed_lock(self):
        b = seed_bounds()
        for name in ("2026-10-22-json-error-split-1h.json", "2026-10-22-json-error-split-control-1h.json",
                     "2026-10-17-unwrapwithout-control-1h.json", "2026-10-14-detlevel-d-capped-1h.json",
                     "2026-10-11-unwrapsum-1h.json"):
            with open(os.path.join(RESULTS, name)) as f:
                self.assertEqual(over2x.locked_failing(over2x.gate(json.load(f), {}, NOISE, MIN_DELTA, b)), [], name)

    def test_long_runs_where_loki_failed_are_not_counted(self):
        found = self.gate("2026-10-22-json-error-split-long.json")
        self.assertTrue(found)
        self.assertEqual({f["kind"] for f in found}, {"loki_failed"})


LOCK = {**over2x.registry_io.PERF_DEFAULTS, "locked": True, "locked_since": "2026-10-27"}
SEED = "2026-10-27"  # the weekly run the locks were seeded from


def seed_bounds():
    """The committed bounds with only the locks of the seed: later locks (from later daily data) are left out,
    so these replays keep their meaning as the registry grows."""
    b = over2x.read_bounds()
    b["blocks"] = {i: blk if blk["locked"] is not True or blk["locked_since"] <= SEED
                   else {**blk, "locked": False, "locked_since": None} for i, blk in b["blocks"].items()}
    return b


def seed_lines():
    """(set, row) of every history line of the seed day: append-only, so fixed."""
    out = []
    for path in sorted(glob.glob(os.path.join(history.HISTORY, "*.jsonl"))):
        for e in history.read(path):
            if e["date"] == SEED:
                out += [(e["set"], r) for r in history.rows_of(e).values()]
    return out
OPEN = dict(over2x.registry_io.PERF_DEFAULTS)
EXCEPTION = {"reason": "a VictoriaLogs scan Loki does not need", "follow_up": "a native pipe"}


def bounds(blocks, covers=None):
    return {"blocks": blocks, "covers": covers or {("control", "s"): list(blocks)}}


class AcceptanceTest(unittest.TestCase):
    """The tiers (owner 2026-10-28): below Loki, close, 1–2×, above 2×; the registry locks and their gate."""

    def test_bands_and_their_noise(self):
        self.assertEqual(over2x.band(0.1, 0.5), "below")
        self.assertEqual(over2x.band(0.48, 0.5), "close")       # within 25%
        self.assertEqual(over2x.band(0.01, 0.05), "close")      # 5× faster, inside the 50 ms floor
        self.assertEqual(over2x.band(0.8, 0.5), "between")
        self.assertEqual(over2x.band(1.0, 0.5), "between")      # exactly 2× is not above it
        self.assertEqual(over2x.band(1.2, 0.5), "above")
        self.assertEqual(over2x.band(0.04, 0.006), "close")     # 6.7× inside the floor is not above

    def test_distribution(self):
        d = over2x.distribution([("cold", "below"), ("cold", "below"), ("cold", "close"), ("cold", "above"),
                                 ("warm", "between")])
        self.assertEqual(d["cold"], {"rows": 4, "below": 2, "close": 1, "between": 0, "above": 1, "share_below": 50.0,
                                     "green": 3, "share_green": 75.0})
        self.assertEqual(list(d), ["cold", "warm"])
        self.assertEqual(over2x.distribution([]), {})

    def test_green_is_below_or_close_to_loki(self):
        # Owner 2026-11-07: below Loki or close to it (within the noise) is green; 1–2× and above 2× are not.
        d = over2x.distribution([("cold", "below"), ("cold", "close"), ("cold", "between"), ("cold", "above")])
        self.assertEqual((d["cold"]["green"], d["cold"]["share_green"]), (2, 50.0))
        self.assertEqual(over2x.band(1.2, 1.0), "close")    # within 25%: green
        self.assertEqual(over2x.band(1.3, 1.0), "between")  # beyond it: not green

    def test_ratchet_moves_need_both_margins(self):
        def dist(below, above, rows=100):
            return {"cold": {"rows": rows, "below": below, "close": rows - below - above, "between": 0,
                             "above": above, "share_below": 100.0 * below / rows}}
        self.assertEqual(over2x.ratchet_moves(dist(50, 5), dist(47, 5)), [])        # 3 rows: noise
        self.assertEqual(over2x.ratchet_moves(dist(50, 5), dist(46, 5)), [])        # 4 points, 4 rows: noise
        self.assertEqual([k for _, k, _ in over2x.ratchet_moves(dist(50, 5), dist(44, 5))], ["share_below"])
        self.assertEqual([k for _, k, _ in over2x.ratchet_moves(dist(50, 5), dist(50, 11))], ["over_2x"])
        self.assertEqual(over2x.ratchet_moves(dist(50, 5), dist(50, 10)), [])       # 5 rows: noise
        # 6 rows of 1000 is 0.6 points: noise on a large population.
        self.assertEqual(over2x.ratchet_moves(dist(500, 50, 1000), dist(494, 56, 1000)), [])
        self.assertEqual(over2x.ratchet_moves(dist(50, 5), dist(10, 50, rows=90)), [])  # not the same rows

    def test_bound_for(self):
        b = bounds({"a": LOCK, "b": {**OPEN, "effort_exception": EXCEPTION}, "c": {**LOCK, "max_ratio": 1.5,
                                                                                   "modes": ["cold"]}})
        self.assertEqual(over2x.bound_for(b, "control", "s", "cold"),
                         {"locked": True, "max_ratio": 1.5, "locked_by": ["a", "c"], "exception": ["b"]})
        self.assertEqual(over2x.bound_for(b, "control", "s", "warm"),
                         {"locked": True, "max_ratio": 2.0, "locked_by": ["a"], "exception": ["b"]})
        self.assertFalse(over2x.bound_for(bounds({"b": OPEN}), "control", "s", "warm")["locked"])
        self.assertFalse(over2x.bound_for(b, "control", "other shape", "warm")["locked"])
        self.assertFalse(over2x.bound_for(None, "control", "s", "warm")["locked"])

    def test_lock_state(self):
        b = bounds({"clean": OPEN, "slow": OPEN, "unmeasured": OPEN},
                   {("control", "s"): ["clean", "slow"], ("control", "t"): ["slow"], ("control", "u"): ["unmeasured"]})
        s = summary(row(shape="s", pr=0.15, loki=0.1), row(shape="t", pr=0.5, loki=0.1, pr_cold=0.15),
                    # Loki did not answer: neither within nor above.
                    row(shape="u", pr=0.5, loki=0.1, status=("200", "200", "504")))
        state = over2x.lock_state([s], b)
        self.assertEqual((state["clean"]["within"], state["clean"]["lockable"]), (2, True))
        self.assertEqual([(r["shape"], r["mode"]) for r in state["slow"]["above"]], [("t", "warm")])
        self.assertFalse(state["slow"]["lockable"])
        self.assertFalse(state["unmeasured"]["lockable"])  # no comparable row: no evidence
        # Loki's cache answering the cold run leaves only warm to count.
        served = summary(row(shape="s", pr=0.15, loki=0.1, pr_cold=0.5, loki_cold=0.1, cold_cache_served=["loki"]))
        self.assertEqual(over2x.lock_state([served], b)["clean"]["within"], 1)

    def gate(self, rows, b, baseline=None):
        return over2x.gate(summary(*rows), baseline or {}, NOISE, MIN_DELTA, b)

    def test_locked_row_above_its_bound_is_a_locked_regression(self):
        slow = row(pr=0.5, base=0.15, loki=0.1)
        locked = self.gate([slow], bounds({"a": LOCK}))
        self.assertEqual([(f["kind"], f["mode"], f["locked"], f["bound"]) for f in over2x.locked_failing(locked)],
                         [("new", "cold", True, 2.0), ("new", "warm", True, 2.0)])
        self.assertEqual(over2x.locked_failing(locked)[0]["locked_by"], ["a"])
        # Unlocked: the same row is an ordinary above-2× finding, not a locked one.
        unlocked = self.gate([slow], bounds({"a": OPEN}))
        self.assertEqual([f["kind"] for f in over2x.failing(unlocked)], ["new", "new"])
        self.assertEqual(over2x.locked_failing(unlocked), [])

    # Loki profiles: the registry's bound is one per item; a locked row is judged against it in each profile.
    def test_a_locked_row_is_judged_at_its_bound_in_each_profile(self):
        slow, fine = row(pr=0.5, base=0.15, loki=0.1), row(pr=0.12, base=0.12, loki=0.1)
        b = bounds({"a": LOCK})
        found = {}
        for profile, r in (("aligned", slow), ("loki-defaults", fine)):
            found[profile] = over2x.gate(summary(r, profile=profile), {}, NOISE, MIN_DELTA, b)
        self.assertEqual({(f["profile"], f["mode"]) for f in over2x.locked_failing(found["aligned"])},
                         {("aligned", "cold"), ("aligned", "warm")})
        self.assertEqual(over2x.locked_failing(found["loki-defaults"]), [])
        # one record per row in the comment, locked because it is locked and above in one profile, ratios of both
        sums = [summary(slow, profile="aligned"), summary(fine, profile="loki-defaults")]
        merged = over2x.merge_failing(found["aligned"] + found["loki-defaults"], sums)
        locked = over2x.locked_failing(merged)
        self.assertEqual([(m["mode"], m["bound"], m["locked_by"]) for m in locked], [("cold", 2.0, ["a"]), ("warm", 2.0, ["a"])])
        self.assertEqual(locked[1]["ratios"], {"aligned": 5.0, "loki-defaults": 1.2})
        self.assertIn("locked at 2.00× by a", over2x.annotations(merged)[0])

    def test_a_row_between_the_bound_and_2x_fails_only_in_the_profile_where_it_is_above_the_bound(self):
        mid = row(pr=0.68, base=0.4, loki=0.4)   # 1.7× Loki, slower than the base build
        b = bounds({"a": {**LOCK, "max_ratio": 1.5}})
        a = over2x.gate(summary(mid, profile="aligned"), {}, NOISE, MIN_DELTA, b)
        d = over2x.gate(summary(row(pr=0.4, base=0.4, loki=0.4), profile="loki-defaults"), {}, NOISE, MIN_DELTA, b)
        self.assertEqual({f["profile"] for f in over2x.locked_failing(a + d)}, {"aligned"})

    def test_lock_state_counts_a_row_above_its_bound_in_either_profile(self):
        b = bounds({"a": OPEN}, {("control", "s"): ["a"]})
        within = summary(row(pr=0.15, loki=0.1), profile="aligned")
        above = summary(row(pr=0.5, loki=0.1), profile="loki-defaults")
        self.assertTrue(over2x.lock_state([within], b)["a"]["lockable"])
        state = over2x.lock_state([within, above], b)["a"]
        self.assertFalse(state["lockable"])
        self.assertEqual({r["profile"] for r in state["above"]}, {"loki-defaults"})

    def test_a_build_that_is_not_like_for_like_is_no_evidence_for_a_lock(self):
        b = bounds({"a": OPEN}, {("control", "s"): ["a"]})
        s = summary(row(pr=0.15, loki=0.1), profile="aligned", not_like_for_like=["pr"])
        state = over2x.lock_state([s], b)["a"]
        self.assertEqual((state["within"], state["lockable"]), (0, False))

    def test_lost_below_names_its_profile(self):
        lost = row(pr=0.6, base=0.2, loki=0.4)
        found = over2x.gate(summary(lost, profile="loki-defaults"), {}, NOISE, MIN_DELTA, bounds({"a": LOCK}))
        self.assertTrue([f for f in found if f["kind"] == "lost_below"])
        self.assertEqual({f["profile"] for f in found}, {"loki-defaults"})

    def test_a_tighter_bound_is_used(self):
        mid = row(pr=0.9, base=0.5, loki=0.5)  # 1.8×: within 2×, above a 1.5× lock, and slower than base
        self.assertEqual(over2x.failing(self.gate([mid], bounds({"a": OPEN}))), [])
        found = over2x.locked_failing(self.gate([mid], bounds({"a": {**LOCK, "max_ratio": 1.5}})))
        self.assertEqual([(f["mode"], f["bound"]) for f in found], [("cold", 1.5), ("warm", 1.5)])

    def test_lock_keeps_the_noise_floor_and_comparability(self):
        b = bounds({"a": LOCK})
        self.assertEqual(over2x.failing(self.gate([row(pr=0.04, base=0.01, loki=0.006)], b)), [])  # inside 50 ms
        self.assertEqual(over2x.failing(self.gate([row(pr=0.5, base=0.15, loki=0.1, status=("200", "200", "504"))], b)),
                         [])  # Loki failed: not a proxy defect
        served = row(pr=0.15, base=0.15, loki=0.1, pr_cold=0.5, base_cold=0.15, loki_cold=0.1, cold_cache_served=["loki"])
        self.assertEqual(over2x.failing(self.gate([served], b)), [])  # Loki's cache answered the cold run
        # As slow on the base build in the same run: not the PR's doing.
        self.assertEqual(over2x.failing(self.gate([row(pr=0.5, base=0.5, loki=0.1)], b)), [])

    def test_lost_below_is_flagged_not_failing(self):
        lost = row(pr=0.6, base=0.2, loki=0.4, verdict="slower")  # base 0.5× Loki, PR 1.5×
        found = self.gate([lost], bounds({"a": LOCK}))
        self.assertEqual([(f["kind"], f["mode"]) for f in found], [("lost_below", "cold"), ("lost_below", "warm")])
        self.assertEqual(over2x.failing(found), [])
        # Faster than base but still above Loki: was not below Loki, nothing to lose.
        self.assertEqual(self.gate([row(pr=0.6, base=0.7, loki=0.4)], bounds({"a": LOCK})), [])

    def test_comment_sections(self):
        rows = [row(shape="s", pr=0.5, base=0.15), row(shape="t", pr=0.5, base=0.15),
                row(shape="u", pr=0.6, base=0.2, loki=0.4)]
        b = bounds({"a": LOCK}, {("control", "s"): ["a"]})
        text, verdict = comment.render([summary(*rows)], SELECTION, dict(META, over_2x_loki="warn"), {}, b)
        self.assertIn("#### ⚠️ 🔒 Locked rows above their bound: 2", text)
        self.assertIn("#### ⚠️ Above 2× Loki: 2 new, 0 worsened", text)  # t, outside the lock
        self.assertLess(text.index("Locked rows above"), text.index("Above 2× Loki: 2 new"))
        self.assertIn("lost below-Loki", text)
        self.assertEqual((verdict["exit"], verdict["over_2x"]["locked"], verdict["over_2x"]["lost_below"]), (0, 2, 2))
        text, verdict = comment.render([summary(*rows)], SELECTION, dict(META, over_2x_loki="fail"), {}, b)
        self.assertIn("🔴 Performance A/B: locked row above its bound", text)
        self.assertEqual(verdict["exit"], 1)
        lines = over2x.annotations(verdict["over_2x"]["rows"], "fail")
        self.assertTrue(lines[0].startswith("::error title=locked row above its bound::new: control / s / 1h"))

    def test_bounds_at_reads_the_committed_registry(self):
        repo = tempfile.mkdtemp()
        git = ["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@example.com", "-c", "commit.gpgsign=false"]
        subprocess.run(git[:3] + ["init", "-q"], check=True)
        os.makedirs(os.path.join(repo, "bench/ab"))
        os.makedirs(os.path.join(repo, "conformance/registry/cases/semantics"))
        os.makedirs(os.path.join(repo, "conformance/registry/state/behaviours"))
        with open(os.path.join(repo, "bench/ab/shapes.json"), "w") as f:
            json.dump({"sets": {"control": {"shapes": [{"name": "s", "covers": ["semantics/a"]}]}}}, f)
        with open(os.path.join(repo, "conformance/registry/cases/semantics/a.yaml"), "w") as f:
            f.write("id: semantics/a\n" + over2x.registry_io.render_perf(LOCK))
        with open(os.path.join(repo, "conformance/registry/state/behaviours/a.yaml"), "w") as f:
            f.write("id: semantics/a\n" + over2x.registry_io.render_perf(OPEN))  # a state file: not read
        subprocess.run(git + ["add", "."], check=True)
        subprocess.run(git + ["commit", "-q", "-m", "x"], check=True)
        # The working tree unlocking the row does not change what the base says.
        with open(os.path.join(repo, "conformance/registry/cases/semantics/a.yaml"), "w") as f:
            f.write("id: semantics/a\n" + over2x.registry_io.render_perf(OPEN))
        b = over2x.bounds_at("HEAD", repo)
        self.assertEqual(b["blocks"], {"semantics/a": LOCK})
        self.assertTrue(over2x.bound_for(b, "control", "s", "warm")["locked"])
        with open(os.path.join(repo, "bench/ab/shapes.json")) as f:
            shapes = json.load(f)
        self.assertFalse(over2x.read_bounds(repo, shapes)["blocks"]["semantics/a"]["locked"])
        self.assertIsNone(over2x.bounds_at("no-such-ref", repo))


class LocksCommandTest(unittest.TestCase):
    """over2x.py locks: seeding from the daily results, locking by hand, and refusing what the data does not support."""

    def setUp(self):
        self.root = tempfile.mkdtemp()
        self.results = os.path.join(self.root, "results")
        os.makedirs(self.results)
        for path, ident in (("cases/semantics/clean.yaml", "semantics/clean"), ("behaviours/slow.yaml", "slow")):
            full = os.path.join(self.root, "conformance/registry", path)
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "w") as f:
                f.write(f"id: {ident}\ntitle: t\n")
        self.spec = {"sets": {"control": {"shapes": [{"name": "s", "covers": ["semantics/clean", "slow"]},
                                                     {"name": "t", "covers": ["slow"]}]}}}
        self.daily([row(shape="s", pr=0.15, loki=0.1), row(shape="t", pr=0.5, loki=0.1)])

    def daily(self, rows):
        with open(os.path.join(self.results, "daily-control.json"), "w") as f:
            json.dump(dict(summary(*rows), date="2026-10-27"), f)

    def run_locks(self, *args):
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()) as err:
            code = over2x.locks(args[0], list(args[1:]), self.results, self.root, self.spec)
        return code, err.getvalue()

    def blocks(self):
        return over2x.read_bounds(self.root, self.spec)["blocks"]

    def test_seed_locks_only_what_measured_within_and_is_idempotent(self):
        self.assertEqual(self.run_locks("seed")[0], 0)
        b = self.blocks()
        self.assertEqual((b["semantics/clean"]["locked"], b["semantics/clean"]["locked_since"]), (True, "2026-10-27"))
        self.assertEqual((b["slow"]["locked"], b["slow"]["locked_since"]), (False, None))
        slow = os.path.join(self.root, "conformance/registry/behaviours/slow.yaml")
        with open(slow) as f:
            before = f.read()
        self.run_locks("seed")
        with open(slow) as f:
            self.assertEqual(f.read(), before)

    def test_lock_refuses_a_row_above_and_locks_once_it_is_within(self):
        self.run_locks("seed")
        code, err = self.run_locks("lock", "slow")
        self.assertEqual(code, 1)
        self.assertIn("slow: not locked: 2 row(s) above its bound, 2 within", err)  # t cold and warm
        self.assertFalse(self.blocks()["slow"]["locked"])
        self.daily([row(shape="s", pr=0.15, loki=0.1), row(shape="t", pr=0.15, loki=0.1)])
        self.assertEqual(self.run_locks("lock", "slow")[0], 0)
        self.assertEqual(self.blocks()["slow"]["locked_since"], "2026-10-27")


class AcceptanceReplayTest(unittest.TestCase):
    """The seed's locks against seed-day history; later-added locks are judged by their own day."""

    def test_seed_day_against_the_seed_locks(self):
        b = seed_bounds()
        locked = {i for i, blk in b["blocks"].items() if blk["locked"] is True}
        later_locked = {i for i, blk in over2x.read_bounds()["blocks"].items()
                        if blk["locked"] is True and blk["locked_since"] > SEED}
        # 29 locked at the seed; two are unlocked since the 2026-11-03 daily report (semantics/json-filter-pushdown-
        # translated-label, explore-logs-volume-json: the aligned A explore volume 1h cold row is above 2×).
        # quality/logfmt-parse-risk-candidates covers the control logfmt volume, whose aligned 24h warm row is above
        # 2× since the 2026-11-04 daily report; it is locked once a weekly run measures it within.
        # quality/unwrap-logfmt-narrowed-unpack covers G1, G7, G8 and G10 of the unwrap-gate set, whose 24h cold
        # G8 row is above 2× in the 2026-11-04 daily report; it is locked once a weekly run measures it within.
        self.assertEqual(len(locked), 27)
        # semantics/label-browser-cold-first-listing is an open cold target (modes [cold]): the label browser's cold
        # rows are never comparable with Loki (its cold answers are cache-served or stale; on the seed day 0.58 s at
        # 24h against Loki's 0.05 s, not computed), so the seed day measures only its shapes' warm rows within.
        unlocked_since = {"semantics/json-filter-pushdown-translated-label", "explore-logs-volume-json",
                          "quality/logfmt-parse-risk-candidates", "quality/unwrap-logfmt-narrowed-unpack",
                          "semantics/label-browser-cold-first-listing"}
        state = {i: {"within": 0, "above": 0} for i in b["blocks"]}
        for set_name, r in seed_lines():
            for mode, pair in over2x.history_pairs(r).items():
                for item in b["covers"].get((set_name, r["shape"]), []):
                    st = over2x.judge(*pair, bound=b["blocks"][item]["max_ratio"])
                    if st in state[item]:
                        state[item][st] += 1
        self.assertEqual({i: v["above"] for i, v in state.items() if i in locked and v["above"]}, {})
        self.assertEqual([i for i, v in state.items()
                          if i not in locked and i not in later_locked and i not in unlocked_since
                           and v["within"] and not v["above"]], [])


class ProfileGateTest(unittest.TestCase):
    """Rows belong to a Loki profile: the baseline keys on it, a build that is not like-for-like is never compared,
    and a row is above 2× when it is in either profile."""

    def test_a_summary_without_a_profile_is_the_aligned_one(self):
        self.assertEqual(over2x.profile_of(summary(row())), "aligned")
        self.assertEqual(over2x.profile_of(summary(row(), profile="loki-defaults")), "loki-defaults")

    def test_the_baseline_is_looked_up_in_the_summary_s_profile(self):
        s_aligned = summary(row(pr=0.9, base=0.5), profile="aligned")
        s_defaults = summary(row(pr=0.9, base=0.5), profile="loki-defaults")
        base = listed(ratio=5.0, profile="aligned")
        # listed in aligned only: the defaults profile has no entry for the row
        self.assertEqual([f["baseline_ratio"] for f in over2x.gate(s_aligned, base, NOISE, MIN_DELTA) if f["mode"] == "warm"],
                         [5.0])
        self.assertEqual([f["baseline_ratio"] for f in over2x.gate(s_defaults, base, NOISE, MIN_DELTA) if f["mode"] == "warm"],
                         [None])
        self.assertTrue(all(f["profile"] == "loki-defaults" for f in over2x.gate(s_defaults, base, NOISE, MIN_DELTA)))

    def test_a_listed_row_is_cleared_only_in_its_own_profile(self):
        fixed = row(pr=0.12, base=0.12, loki=0.1)
        base = listed(ratio=9.0, profile="loki-defaults")
        self.assertEqual(kinds(summary(fixed, profile="loki-defaults"), base), [("cleared", "")])
        self.assertEqual(kinds(summary(fixed, profile="aligned"), base), [])

    def test_a_build_that_is_not_like_for_like_is_never_compared(self):
        r = row(pr=0.9, base=0.5, loki=0.1)
        s = summary(r, profile="aligned", not_like_for_like=["pr"])
        self.assertEqual({m["state"] for m in over2x.measure(s)}, {"not_comparable"})
        self.assertEqual(over2x.gate(s, {}, NOISE, MIN_DELTA), [])
        # the base build not like-for-like: the PR is compared with Loki, the base cannot excuse it
        # the base build not like-for-like: the PR is compared with Loki, the base cannot excuse it, but with no
        # comparable base in the other profile either nothing shows the PR added the row (see Pr989GateTest)
        s = summary(r, profile="aligned", not_like_for_like=["base"])
        found = over2x.gate(s, {}, NOISE, MIN_DELTA)
        self.assertEqual({(f["kind"], f["mode"], f["base_ratio"]) for f in found},
                         {("first_measurement", "cold", None), ("first_measurement", "warm", None)})
        self.assertEqual(over2x.failing(found), [])

    def test_pairs_of_a_target_that_is_not_like_for_like_have_no_time_and_no_status_but_keep_loki(self):
        s = summary(row(pr=0.9, loki=0.1), not_like_for_like=["pr"])
        pairs = over2x.summary_pairs(s, s["rows"][0], "pr")
        self.assertEqual(pairs["warm"], (None, 0.1, None, "200", False))
        self.assertEqual(pairs["cold"][:4], (None, 0.1, None, "200"))

    def test_cold_helpers(self):
        r = row(loki=0.003, cold_cache_served=["loki"])
        self.assertTrue(over2x.cold_served(r, "loki"))
        self.assertIsNone(over2x.loki_cold(r, "loki"))
        self.assertTrue(over2x.cold_served(row(stale=["loki"]), "loki"))
        self.assertEqual(over2x.loki_cold(row(loki=0.2), "loki"), 0.2)
        self.assertFalse(over2x.cold_served(row(cold_cache_served=["base"]), "loki"))  # another target's mark

    def test_either_profile_makes_the_row_above_2x_and_both_ratios_are_reported(self):
        aligned = summary(row(pr=0.5, base=0.15, loki=0.1), profile="aligned")
        defaults = summary(row(pr=0.15, base=0.15, loki=0.1), profile="loki-defaults")
        found = over2x.gate(aligned, {}, NOISE, MIN_DELTA) + over2x.gate(defaults, {}, NOISE, MIN_DELTA)
        merged = over2x.merge_failing(found, [aligned, defaults])
        self.assertEqual([(m["mode"], m["kind"], sorted(m["profiles"])) for m in merged],
                         [("cold", "new", ["aligned"]), ("warm", "new", ["aligned"])])
        self.assertEqual(merged[1]["ratios"], {"aligned": 5.0, "loki-defaults": 1.5})
        line = over2x.annotations(merged)[1]
        self.assertIn("PR ÷ Loki aligned 5.00× · loki-defaults 1.50×", line)

    def test_a_profile_that_did_not_run_is_not_run_not_one_times(self):
        aligned = summary(row(pr=0.5, base=0.15, loki=0.1), profile="aligned")
        merged = over2x.merge_failing(over2x.gate(aligned, {}, NOISE, MIN_DELTA), [aligned])
        self.assertEqual(over2x.both(merged[0]["ratios"]), "aligned 5.00× · loki-defaults not run")
        self.assertNotIn("loki-defaults", merged[0]["ratios"])

    def test_both_profiles_above_2x_make_one_record_with_the_worse_kind(self):
        a = summary(row(pr=0.5, base=0.15, loki=0.1), profile="aligned")
        d = summary(row(pr=0.9, base=0.5, loki=0.1), profile="loki-defaults")
        base = listed(profile="loki-defaults", ratio=5.0)
        merged = over2x.merge_failing(over2x.gate(a, base, NOISE, MIN_DELTA) + over2x.gate(d, base, NOISE, MIN_DELTA), [a, d])
        warm = [m for m in merged if m["mode"] == "warm"]
        self.assertEqual(len(warm), 1)
        self.assertEqual((warm[0]["kind"], sorted(warm[0]["profiles"])), ("worsened", ["aligned", "loki-defaults"]))
        self.assertEqual(warm[0]["ratios"], {"aligned": 5.0, "loki-defaults": 9.0})

    def test_history_rows_of_a_build_that_was_not_like_for_like_have_no_proxy_side(self):
        line = {"cold": 0.9, "loki_cold": 0.1, "status": "200", "loki_status": "200", "p50": 0.9, "loki_p50": 0.1,
                "loki_cold_computed": True}
        self.assertEqual({over2x.judge(*p) for p in over2x.history_pairs(line).values()}, {"above"})
        self.assertEqual({over2x.judge(*p) for p in over2x.history_pairs({**line, "like_for_like": False}).values()},
                         {"not_comparable"})
        # a cold Loki's cache answered is a cache answer; a cold with no counters (None) is compared, as before
        self.assertEqual(over2x.judge(*over2x.history_pairs({**line, "loki_cold_computed": False})["cold"]), "not_comparable")
        self.assertEqual(over2x.judge(*over2x.history_pairs({**line, "loki_cold_computed": None})["cold"]), "above")

    def test_a_first_ask_is_left_out_of_every_ratio_and_held_to_its_bound(self):
        dp1 = "DP1 patterns of a plain-text service"
        bound = over2x.first_ask_bound(dp1, "1h")
        self.assertIsNotNone(bound)
        self.assertIsNone(over2x.first_ask_bound(dp1, "7d"))  # a range outside the train horizon keeps the 2x bound
        self.assertIsNone(over2x.first_ask_bound("logs plain", "1h"))
        line = {"shape": dp1, "range": "1h", "cold": 0.3, "loki_cold": 0.02, "status": "200", "loki_status": "200",
                "p50": 0.05, "loki_p50": 0.02, "loki_cold_computed": True}
        self.assertEqual(set(over2x.history_pairs(line)), {"warm"})
        self.assertEqual(set(over2x.history_pairs({**line, "range": "7d"})), {"cold", "warm"})
        summary = {"reference": "loki", "candidate": "main", "set": "drilldown-patterns", "rows": []}
        row = {"shape": dp1, "range": "1h", "cold": {"main": 0.3, "loki": 0.02}, "p50": {"main": 0.05, "loki": 0.02},
               "status": {"main": "200", "loki": "200"}}
        self.assertEqual(set(over2x.summary_pairs(summary, row, "main")), {"warm"})
        self.assertEqual(over2x.judge(*over2x.summary_pairs(summary, row, "main")["warm"]), "within")
        self.assertEqual(over2x.first_ask_judge(bound + 0.01, "200", bound), "above_bound")
        self.assertEqual(over2x.first_ask_judge(bound, "200", bound), "within")
        self.assertEqual(over2x.first_ask_judge(None, "200", bound), "not_comparable")
        self.assertEqual(over2x.first_ask_judge(9.0, "500", bound), "not_comparable")
        spec = {"sets": {"s": {"shapes": [{"name": "a", "first_ask_max_s": {"1h": 0.5}}, {"name": "b"}]}}}
        self.assertEqual(over2x.first_ask_bounds(spec), {"a": {"1h": 0.5}})

    def test_the_weekly_run_takes_a_listed_first_ask_off_the_list(self):
        dp2 = "DP2 patterns of an environment"
        k = ("loki-defaults", "drilldown-patterns", dp2, "1h", "cold")
        listed = {k: {"profile": k[0], "set": k[1], "shape": dp2, "range": "1h", "mode": "cold", "ratio": 7.2,
                      "proxy_s": 1.9, "loki_s": 0.26}}
        out = {key: [] for key in ("over_2x_new", "over_2x_added", "over_2x_removed", "over_2x_pending")}
        row = {"shape": dp2, "range": "1h", "cold": 1.9, "loki_cold": 0.26, "status": "200", "loki_status": "200",
               "p50": 0.09, "loki_p50": 0.2, "loki_cold_computed": True}
        history.over_2x(out, listed, k[0], k[1], (dp2, "1h"), row, None, {"date": "2026-11-16"}, {"date": "2026-11-09"})
        self.assertEqual([r["shape"] for r in out["over_2x_removed"]], [dp2])
        self.assertIn("absolute bound", out["over_2x_removed"][0]["detail"])
        self.assertEqual(out["over_2x_new"] + out["over_2x_added"] + out["over_2x_pending"], [])

    def test_a_baseline_row_without_a_profile_reads_as_aligned_and_a_bad_profile_is_refused(self):
        legacy = {"rows": [{"set": "control", "shape": "s", "range": "1h", "mode": "warm", "ratio": 3.0}]}
        self.assertEqual(list(over2x.parse_baseline(json.dumps(legacy))), [("aligned", "control", "s", "1h", "warm")])
        legacy["rows"][0]["profile"] = "nope"
        with self.assertRaises(ValueError):
            over2x.parse_baseline(json.dumps(legacy))

    def test_the_committed_list_holds_only_rows_of_a_profile_that_ran(self):
        # Every listed row is judged by the history of its own profile. The rows listed before the profiles
        # existed (proxy_side unaligned) moved to loki-defaults, the profile the weekly run measures with that
        # proxy side; the aligned profile (no build supports its flag) holds none and judges none.
        rows, _ = over2x.read_baseline(over2x.BASELINE)
        self.assertEqual({r.get("proxy_side") for r in rows.values()}, {None})
        spec = history.load_spec()
        state = history.profile_state(history.HISTORY, spec)
        stale = {k: v for k, v in state.items() if v["stale"] and any(r[0] == k[1] and r[1] == k[0] for r in rows)}
        self.assertEqual(stale, {})
        self.assertIn("loki-defaults", over2x.count_line(list(rows.values())))

    def test_the_comment_shows_both_profiles_and_marks_the_unaligned_build(self):
        r = row(pr=0.5, base=0.15, loki=0.1)
        sums = [summary(r, profile="aligned", not_like_for_like=["base"]), summary(r, profile="loki-defaults")]
        meta = dict(META, profiles={"aligned": {"ran": True}, "loki-defaults": {"ran": True}})
        text, verdict = comment.render(sums, SELECTION, dict(meta, over_2x_loki="fail"), {})
        self.assertIn("PR ÷ Loki aligned | PR ÷ Loki defaults", text)
        self.assertIn("**5.00×** | **5.00×**", text)
        self.assertEqual(verdict["over_2x"]["new"], 2)  # one record per cold / warm, not per profile
        self.assertEqual(verdict["profiles"]["aligned"]["not_like_for_like"], ["base"])
        self.assertIn("‡", text)

    def test_the_comment_says_which_profile_the_list_it_read_holds_even_when_nothing_is_flagged(self):
        r = row(pr=0.12, base=0.12, loki=0.1)
        listed = {("loki-defaults", "control", "s", "1h", "warm"): {"profile": "loki-defaults", "set": "control",
                                                                    "shape": "s", "range": "1h", "mode": "warm",
                                                                    "ratio": 3.0}}
        meta = dict(META, profiles={"aligned": {"ran": False, "why_not": "x"}, "loki-defaults": {"ran": True}})
        text, _ = comment.render([summary(r, profile="loki-defaults")], SELECTION, meta, listed)
        self.assertNotIn("Above 2× Loki:", text)
        self.assertIn("Compared with the above-2× baseline: 1 rows (cold 0, warm 1, refresh 0; aligned 0, loki-defaults 1)", text)


FIXTURE = os.path.join(HERE, "fixtures", "pr989-profiles.json")


def pr989():
    with open(FIXTURE) as f:
        return json.load(f)["summaries"]


def pr989_with(changes):
    """The fixture with (set, profile, key) -> value patches on the row's cold / p50 maps: {"pr": 9.0} etc."""
    out = pr989()
    for (set_name, profile, key), patch in changes.items():
        for sm in out:
            if sm["set"] == set_name and sm["profile"] == profile:
                for r in sm["rows"]:
                    r[key].update(patch)
    return out


def gate_all(summaries, baseline=None, **kw):
    return [f for sm in summaries for f in over2x.gate(sm, baseline or {}, NOISE, MIN_DELTA, others=summaries, **kw)]


def by_row(findings):
    return {(f["profile"], f["shape"].split()[0], f["mode"]): (f["kind"], f.get("note", "")) for f in findings
            if f["kind"] in ("new", "worsened", "known", "first_measurement")}


class Pr989GateTest(unittest.TestCase):
    """PR 989 is the first PR whose head knows -align-queries-with-step, so in the aligned profile its base build is not
    like-for-like and has no ratio. The real summaries of its perf-smoke run (X1, LS8 and D1, all measured
    the same on the base and the PR in loki-defaults) must not fail the gate. The rule stays: a PR fails only
    for a row it adds above 2× or makes worse."""

    def test_the_real_run_fails_nothing(self):
        found = gate_all(pr989())
        self.assertEqual(over2x.failing(found), [])
        got = by_row(found)
        # loki-defaults: the base ratio exists and the PR is within noise of it
        for k in (("loki-defaults", "X1", "cold"), ("loki-defaults", "LS8", "cold"), ("loki-defaults", "LS8", "warm")):
            self.assertEqual(got[k], ("known", "as slow on base"), k)
        # aligned: no base ratio of its own, classified by the loki-defaults base-versus-PR comparison
        for k in (("aligned", "X1", "cold"), ("aligned", "LS8", "cold"), ("aligned", "LS8", "warm")):
            self.assertEqual(got[k], ("known", "as slow on base in loki-defaults (base not like-for-like here)"), k)
        # D1 cold is above 2× only against the aligned Loki; the proxy is not slower than the base build (80 ms base, 71 ms PR)
        self.assertEqual(got[("aligned", "D1", "cold")],
                         ("known", "proxy time within noise of base in loki-defaults (base not like-for-like here)"))
        self.assertNotIn(("loki-defaults", "D1", "cold"), got)  # 1.18×: not above 2× there
        self.assertNotIn("first_measurement", {k for k, _ in got.values()})

    def test_the_old_verdict_is_what_the_comment_reported(self):
        # Without the other profile the aligned rows have no comparable base anywhere: first measurement, no failure.
        aligned = [sm for sm in pr989() if sm["profile"] == "aligned"]
        found = [f for sm in aligned for f in over2x.gate(sm, {}, NOISE, MIN_DELTA)]
        self.assertEqual(over2x.failing(found), [])
        self.assertEqual({f["kind"] for f in found if f["kind"] != "cleared"}, {"first_measurement"})
        self.assertEqual(len([f for f in found if f["kind"] == "first_measurement"]), 4)

    def test_the_findings_carry_the_base_they_were_judged_by(self):
        d1 = [f for f in gate_all(pr989()) if f["profile"] == "aligned" and f["shape"].startswith("D1")][0]
        self.assertIsNone(d1["base_ratio"])
        self.assertEqual(d1["base_via"], {"profile": "loki-defaults", "base_s": 0.08, "pr_s": 0.071, "ratio": 1.33})
        x1 = [f for f in gate_all(pr989()) if f["profile"] == "aligned" and f["shape"].startswith("X1")][0]
        self.assertEqual((x1["base_via"]["ratio"], x1["base_via"]["profile"]), (5.21, "loki-defaults"))

    def test_a_row_the_pr_really_worsens_still_fails(self):
        # X1 cold: the PR takes 9 s where the base took 3.48 s (both above 2×): worsened, in both profiles.
        sums = pr989_with({("extracted-pushdown", "loki-defaults", "cold"): {"pr": 9.0},
                             ("extracted-pushdown", "aligned", "cold"): {"pr": 9.0}})
        got = by_row(gate_all(sums))
        self.assertEqual(got[("loki-defaults", "X1", "cold")][0], "worsened")
        self.assertEqual(got[("aligned", "X1", "cold")], ("worsened", "slower than the base build in loki-defaults "
                                                                     "(base not like-for-like here)"))
        merged = over2x.merge_failing(gate_all(sums), sums)
        self.assertEqual([(m["shape"].split()[0], m["mode"], m["kind"], sorted(m["profiles"])) for m in merged],
                         [("X1", "cold", "worsened", ["aligned", "loki-defaults"])])

    def test_a_row_the_base_had_within_2x_and_the_pr_takes_above_fails_as_new(self):
        # D1 cold: base 80 ms, Loki 60 ms (fine); the PR takes 400 ms: new in loki-defaults, and in aligned.
        sums = pr989_with({("unwrap-duration-seconds", "loki-defaults", "cold"): {"pr": 0.4},
                             ("unwrap-duration-seconds", "aligned", "cold"): {"pr": 0.4}})
        got = by_row(gate_all(sums))
        self.assertEqual(got[("loki-defaults", "D1", "cold")][0], "new")
        self.assertEqual(got[("aligned", "D1", "cold")][0], "new")

    def test_a_pr_that_is_slower_only_in_the_aligned_profile_is_not_judged_by_the_other(self):
        # The base comes from the other profile and only that profile's base-versus-PR comparison decides: the PR
        # ran the same setting in both, so a slower aligned run alone is noise, not a change the PR made.
        sums = pr989_with({("unwrap-duration-seconds", "aligned", "cold"): {"pr": 0.4}})
        self.assertEqual(over2x.failing(gate_all(sums)), [])

    def test_a_first_measurement_warns_and_does_not_fail(self):
        aligned = [sm for sm in pr989() if sm["profile"] == "aligned"]
        base = {}
        text, verdict = comment.render(aligned, SELECTION, dict(META, over_2x_loki="fail"), base)
        self.assertEqual((verdict["state"], verdict["exit"], verdict["failed"]), ("passed", 0, False))
        self.assertEqual({k: verdict["over_2x"][k] for k in ("new", "worsened", "known", "first_measurement")},
                         {"new": 0, "worsened": 0, "known": 0, "first_measurement": 4})
        self.assertIn("#### 🟡 First measurement above 2× Loki: 4 (warning, does not fail)", text)
        self.assertNotIn("This fails `perf-smoke`", text)
        self.assertIn(r"| first measurement | aligned | cold | X1 json filter level\_extracted, by level | 1h |", text)

    def test_no_comparable_base_in_the_other_profile_either(self):
        # the other profile's base build is not like-for-like too; or it answered 500; or the PR ran another setting
        for change in (lambda sm: sm.update(not_like_for_like=["base"]),
                       lambda sm: [r["status"].update(base="500") for r in sm["rows"]],
                       lambda sm: sm.update(proxy_align={"base": "off", "pr": "off"})):
            sums = pr989()
            for sm in sums:
                if sm["profile"] == "loki-defaults":
                    change(sm)
            found = [f for sm in sums if sm["profile"] == "aligned" for f in over2x.gate(sm, {}, NOISE, MIN_DELTA, others=sums)]
            self.assertEqual(over2x.failing(found), [])
            self.assertEqual({f["kind"] for f in found}, {"first_measurement"})

    def test_a_listed_row_without_a_comparable_base_is_known_as_listed(self):
        aligned = [sm for sm in pr989() if sm["profile"] == "aligned" and sm["set"] == "level-filter-stored"][0]
        base = {("aligned", "level-filter-stored", aligned["rows"][0]["shape"], "1h", "warm"):
                {"profile": "aligned", "set": "level-filter-stored", "shape": aligned["rows"][0]["shape"],
                 "range": "1h", "mode": "warm", "ratio": 5.0}}
        got = {f["mode"]: (f["kind"], f["note"]) for f in over2x.gate(aligned, base, NOISE, MIN_DELTA)}
        self.assertEqual(got["warm"], ("known", "listed"))
        self.assertEqual(got["cold"][0], "first_measurement")

    def test_a_listed_row_is_never_new_through_the_other_profile(self):
        # D1 cold slower than the other profile's base (within 2× there), listed in aligned at 5×: as in the
        # like-for-like path it is worsened only beyond its listed ratio too.
        sums = pr989_with({("unwrap-duration-seconds", "loki-defaults", "cold"): {"pr": 0.4},
                           ("unwrap-duration-seconds", "aligned", "cold"): {"pr": 0.4}})
        aligned = [sm for sm in sums if sm["profile"] == "aligned" and sm["set"] == "unwrap-duration-seconds"][0]
        shape = aligned["rows"][0]["shape"]

        def kind(ratio):
            base = {("aligned", "unwrap-duration-seconds", shape, "1h", "cold"):
                    {"profile": "aligned", "set": "unwrap-duration-seconds", "shape": shape, "range": "1h",
                     "mode": "cold", "ratio": ratio}}
            return [(f["kind"], f["note"]) for f in over2x.gate(aligned, base, NOISE, MIN_DELTA, others=sums)
                    if f["mode"] == "cold"]

        self.assertEqual(kind(10.0), [("known", "listed")])   # 0.4 s / 40 ms = 10×: not beyond the listed 10×
        self.assertEqual(kind(5.0)[0][0], "worsened")          # beyond the listed 5× and slower than the base

    def test_a_profile_with_a_comparable_base_ignores_the_other(self):
        # base like-for-like in both: each profile is judged by its own base, as before
        sums = pr989()
        for sm in sums:
            sm["not_like_for_like"] = []
        for sm in sums:
            if sm["profile"] == "aligned":
                for r in sm["rows"]:
                    r["cold"]["base"], r["p50"]["base"] = 0.05, 0.05
        got = by_row(gate_all(sums))
        self.assertEqual(got[("aligned", "X1", "cold")][0], "new")
        self.assertEqual(got[("loki-defaults", "X1", "cold")][0], "known")

    def test_remeasure_follows_the_other_profile_s_base(self):
        sums = pr989_with({("unwrap-duration-seconds", "loki-defaults", "cold"): {"pr": 0.4},
                             ("unwrap-duration-seconds", "aligned", "cold"): {"pr": 0.4}})
        aligned = [sm for sm in sums if sm["profile"] == "aligned" and sm["set"] == "unwrap-duration-seconds"][0]
        self.assertEqual(over2x.remeasure(aligned, {}, NOISE, MIN_DELTA, others=sums), [aligned["rows"][0]["shape"]])
        self.assertEqual(over2x.remeasure(aligned, {}, NOISE, MIN_DELTA), [])  # alone: first measurement, nothing to confirm
        calm = [sm for sm in pr989() if sm["profile"] == "aligned"]
        self.assertEqual([over2x.remeasure(sm, {}, NOISE, MIN_DELTA, others=pr989()) for sm in calm], [[], [], []])

    def test_the_comment_of_the_real_run_passes_and_names_its_reasons(self):
        meta = dict(META, over_2x_loki="fail", profiles={"aligned": {"ran": True}, "loki-defaults": {"ran": True}})
        text, verdict = comment.render(pr989(), SELECTION, meta, {})
        self.assertEqual((verdict["state"], verdict["exit"], verdict["failed"]), ("passed", 0, False))
        self.assertEqual({k: verdict["over_2x"][k] for k in ("new", "worsened", "known", "first_measurement")},
                         {"new": 0, "worsened": 0, "known": 8, "first_measurement": 0})
        self.assertNotIn("This fails `perf-smoke`", text)
        # the rows stay listed, with the reason and the base they were judged by
        self.assertIn("8 shape×range above 2× Loki already", text)
        self.assertIn(r"as slow on base in loki-defaults \(base not like-for-like here\)", text)
        self.assertIn(r"proxy time within noise of base in loki-defaults \(base not like-for-like here\)", text)
        self.assertIn("| 5.21× (defaults) |", text)

    def test_the_comment_of_a_worsened_run_fails(self):
        sums = pr989_with({("extracted-pushdown", "loki-defaults", "cold"): {"pr": 9.0},
                             ("extracted-pushdown", "aligned", "cold"): {"pr": 9.0}})
        meta = dict(META, over_2x_loki="fail", profiles={"aligned": {"ran": True}, "loki-defaults": {"ran": True}})
        text, verdict = comment.render(sums, SELECTION, meta, {})
        self.assertEqual((verdict["state"], verdict["exit"], verdict["failed"]), ("failed", 1, True))
        self.assertEqual((verdict["over_2x"]["new"], verdict["over_2x"]["worsened"]), (0, 1))

    def test_replay_cli_passes_every_summary_as_the_other_profiles(self):
        with tempfile.TemporaryDirectory() as d:
            paths = []
            for i, sm in enumerate(pr989()):
                paths.append(os.path.join(d, f"{i}.json"))
                with open(paths[-1], "w") as f:
                    json.dump(sm, f)
            empty = os.path.join(d, "baseline.json")
            with open(empty, "w") as f:
                json.dump({"rows": []}, f)
            out = io.StringIO()
            with mock.patch.object(sys, "argv", ["over2x.py", "replay", *paths, "--baseline", empty]), contextlib.redirect_stdout(out):
                self.assertEqual(over2x.main(), 0)
        self.assertNotIn("first_measurement", out.getvalue())
        self.assertNotIn("  new ", out.getvalue())


class ColdVsBaseTest(unittest.TestCase):
    """A shape with "cold_vs_base" fails when its PR cold is slower than the base's beyond noise."""

    SPEC = {"sets": {"control": {"shapes": [{"name": "held", "cold_vs_base": True}, {"name": "free"}]}}}

    def found(self, *rows, **extra):
        return [(f["shape"], f["kind"]) for f in over2x.cold_vs_base(summary(*rows, **extra), NOISE, MIN_DELTA, self.SPEC)]

    def test_slower_beyond_both_floors_fails_only_on_a_held_shape(self):
        rows = [row("held", base_cold=0.8, pr_cold=1.2), row("free", base_cold=0.8, pr_cold=1.2)]
        self.assertEqual(self.found(*rows), [("held", "cold_slower_than_base")])

    def test_within_the_relative_or_the_absolute_noise_passes(self):
        self.assertEqual(self.found(row("held", base_cold=0.8, pr_cold=1.0)), [])  # +25%
        self.assertEqual(self.found(row("held", base_cold=0.07, pr_cold=0.16)), [])  # 2.3x, 90 ms
        self.assertEqual(self.found(row("held", base_cold=0.07, pr_cold=0.18)), [("held", "cold_slower_than_base")])

    def test_faster_errors_and_unlike_builds_are_not_findings(self):
        self.assertEqual(self.found(row("held", base_cold=1.2, pr_cold=0.8)), [])
        self.assertEqual(self.found(row("held", base_cold=0.8, pr_cold=2.0, status=("200", "500", "200"))), [])
        self.assertEqual(self.found(row("held", base_cold=0.8, pr_cold=2.0), not_like_for_like=["base"]), [])

    def test_it_ignores_loki_and_stale_marks(self):
        # The label browser's cold is stale (never compared with Loki); the base comparison still applies.
        r = row("held", base_cold=0.8, pr_cold=1.5, loki_cold=0.004, stale=["base", "pr", "loki"])
        self.assertEqual(self.found(r), [("held", "cold_slower_than_base")])

    def test_the_held_shapes_come_from_the_base_bounds(self):
        r = row("held", base_cold=0.8, pr_cold=1.5)
        base = over2x.make_bounds({}, self.SPEC)
        self.assertEqual(base["cold_vs_base"], {("control", "held")})
        found = over2x.cold_vs_base(summary(r), NOISE, MIN_DELTA, bounds=base)
        self.assertEqual([f["shape"] for f in found], ["held"])
        # A pull request that drops the key from its own shapes.json is still judged by the base's.
        head = {"sets": {"control": {"shapes": [{"name": "held"}]}}}
        self.assertEqual(len(over2x.cold_vs_base(summary(r), NOISE, MIN_DELTA, spec=head, bounds=base)), 1)
        self.assertEqual(over2x.cold_vs_base(summary(r), NOISE, MIN_DELTA, bounds=over2x.make_bounds({}, head)), [])

    def test_the_repository_holds_the_label_browser_shapes(self):
        self.assertEqual(over2x.cold_vs_base_shapes(), {
            ("metadata-inventory", "explore labels (label browser)"),
            ("metadata-inventory", "refresh labels (label browser)"),
            ("metadata-inventory", "explore labels with selector"),
            ("metadata-inventory", "refresh labels with selector"),
            ("metadata-inventory", "explore label values env with exact selector"),
            ("short-label-inventory", "explore labels short window"),
            ("short-label-inventory", "refresh labels short window"),
        })


if __name__ == "__main__":
    unittest.main()
