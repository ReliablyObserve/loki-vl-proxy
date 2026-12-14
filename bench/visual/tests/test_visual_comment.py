"""Unit tests for the comparison gate and the PR comment (bench/visual/visual_comment.py)."""
import argparse
import json
import os
import re
import shutil
import subprocess
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import visual_comment as comment  # noqa: E402
import publish  # noqa: E402

ARGS = argparse.Namespace(mode="branch", repo="o/r", pr="7", run_url="https://example.test/run/1", artifact_url="")
META = {"base": "b" * 40, "head": "a" * 40}


def row(page="explore-a", rng="1h", **kw):
    base = dict(page=page, range=rng, requests=3, series=2, main_vs_pr="3/3", pr_vs_loki="3/3 identical", settled=True,
                main_pr_diffs=[], loki_diffs=[], loki_new=[], loki_compared=True, loki_main_n=0, points_loki=10,
                settled_pr=True, errors_pr=[], errors_main=[], loki_missing=False, points_main=10, points_pr=10,
                ui_main={"noData": 0, "banners": [], "panelErrors": 0}, ui_pr={"noData": 0, "banners": [], "panelErrors": 0})
    base.update(kw)
    return base


def plan(*pairs, core=()):
    entries = {}
    for page, rng in pairs:
        e = entries.setdefault(page, {"ranges": [], "core": page in core,
                                      "why": ["core set"] if page in core else ["internal/x.go"], "kind": "explore"})
        e["ranges"].append(rng)
    return {"run": True, "core_range": "1h", "entries": entries, "captures": len(pairs), "trimmed": [], "dropped": []}


def fix_plan(rows, cases):
    p = plan(*[(r["page"], r["range"]) for r in rows])
    for page, e in p["entries"].items():
        e["why"] = ["fix proof: " + c for c, ents in cases.items() if page in ents]
    p["fix_cases"] = {c: {"entries": ents, "exempt": ""} for c, ents in cases.items()}
    return p


class FixProofTest(unittest.TestCase):
    def test_trusted_visual_only_checkout_renders_comment_and_montage_list(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            visual = root / "bench/visual"
            shutil.copytree(Path(__file__).resolve().parents[1], visual, ignore=shutil.ignore_patterns("__pycache__"))
            renderer = [sys.executable, "-E", str(visual / "visual_comment.py")]
            help_output = subprocess.run([*renderer, "--help"], cwd=root, capture_output=True, text=True)
            self.assertEqual(help_output.returncode, 0, help_output.stderr)
            self.assertIn("--images", help_output.stdout)
            out = root / "artifact"
            out.mkdir()
            for name, data in (("plan", plan(("explore-a", "1h"), core=["explore-a"])),
                               ("meta", META), ("compare", [row()])):
                (out / f"{name}.json").write_text(json.dumps(data))
            proc = subprocess.run([*renderer, "--out", str(out), "--mode", "branch", "--repo", ARGS.repo,
                                   "--pr", ARGS.pr, "--images", str(out / "images.json")],
                                  cwd=root, capture_output=True, text=True)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(json.loads((out / "verdict.json").read_text())["exit"], 0)
            self.assertEqual(json.loads((out / "images.json").read_text()), ["explore-a-1h.png"])
            self.assertIn("explore-a-1h.png", (out / "comment.md").read_text())

    def test_runtime_evidence_is_collapsed_and_keeps_the_measured_scope(self):
        runtime = {"browser_thread_seconds": 0.4, "browser_task_seconds": 0.7,
                   "js_heap_max_sampled_bytes": 32 * 1024 * 1024, "metric_samples": 8,
                   "api_requests": 3, "api_encoded_bytes": 1024, "page_encoded_bytes": 4096,
                   "first_api_data_ms": 120}
        r = row(runtime_main=runtime, runtime_pr=runtime, runtime_loki=None,
                settle_s={"main": 1.2, "pr": 1.1}, runtime_problems=[])
        text, verdict = comment.render([r], {}, plan(("explore-a", "1h")), META,
                                       argparse.Namespace(**vars(ARGS)))
        self.assertIn("<details><summary>Runtime API and Grafana measurements", text)
        self.assertIn("sampled JS heap", text)
        self.assertIn("0.400", text)
        self.assertIn("not chart paint", text)
        self.assertIn("unavailable", text)
        self.assertEqual(verdict["runtime_proof"]["measured_pairs"], 1)
        self.assertEqual(verdict["runtime_proof"]["regressions"], 0)

    def test_large_plan_bounded_publication_prioritizes_failed_and_targeted_pairs(self):
        rows = [row(page=f"explore-{n:04d}", runtime_pr={"api_requests": 1}, runtime_main={"api_requests": 2})
                for n in range(400)]
        rows[-1]["runtime_problems"] = ["runtime proof: incomplete"]
        p = plan(*[(r["page"], r["range"]) for r in rows])
        p["entries"][rows[-2]["page"]]["runtime_required"] = True
        text, verdict = comment.render(rows, {}, p, META, argparse.Namespace(**vars(ARGS)))
        self.assertLess(len(text), 65536)
        section = text.split("<details><summary>Runtime API and Grafana measurements")[1].split("</details>")[0]
        self.assertIn("explore-0399", section)
        self.assertIn("explore-0398", section)
        self.assertNotIn("explore-0200", section)
        self.assertEqual(verdict["runtime_proof"]["measured_pairs"], 400)
        self.assertIn("artifact", text)

    def test_expected_upstream_client_errors_remain_visible_and_cannot_waive_regressions(self):
        r = row(runtime_main={'api_requests': 3}, runtime_pr={'api_requests': 3},
                runtime_problems=['runtime regression: Grafana settlement 1000 -> 3000 ms'],
                expected_client_errors=[dict(registry_case='profiles/grafana-uppercase-metric-log-volume',
                    state='upstream_matches_loki', primary_points=dict(main=12, pr=12, loki=12))])
        text, verdict = comment.render([r], {}, plan(('explore-a', '1h')), META, argparse.Namespace(**vars(ARGS)))
        self.assertEqual(verdict['exit'], 1)
        self.assertEqual(verdict['runtime_proof']['regressions'], 1)
        self.assertEqual(verdict['runtime_proof']['expected_client_error_scenes'], 1)
        self.assertIn('upstream gaps remain open', text)
        self.assertIn('expected-client-error-captures.json', text)
        self.assertIn('not a client fix', text)

    def test_warning_overflow_keeps_every_fix_and_core_montage_published(self):
        fixes = [f"fix-{n}" for n in range(8)]
        cores = [f"core-{n}" for n in range(9)]
        details = [f"warning-{n:03d}" for n in range(85)]
        rows = ([row(page=p, main_pr_diffs=["query: differs"], loki_main_n=1) for p in fixes]
                + [row(page=p) for p in cores]
                + [row(page=p, main_pr_config=["configuration differs"]) for p in details])
        p = plan(*[(r["page"], r["range"]) for r in rows], core=cores)
        p["fix_cases"] = {"semantics/case-a": {"entries": fixes, "exempt": ""}}
        a = argparse.Namespace(**{**vars(ARGS), "image_names": []})
        text, verdict = comment.render(rows, {}, p, META, a)
        required = {name + "-1h.png" for name in fixes + cores}
        urls = set(re.findall(r"https://raw\.githubusercontent\.com/o/r/pr-visuals/pr-7/([^/?]+\.png)\?v=[0-9a-f]+", text))
        self.assertEqual(verdict["exit"], 0)
        self.assertEqual(len(a.image_names), publish.MAX_FILES)
        self.assertTrue(required.issubset(a.image_names))
        self.assertEqual(urls, set(a.image_names))
        with tempfile.TemporaryDirectory() as src:
            for name in a.image_names:
                with open(os.path.join(src, name), "wb") as f:
                    f.write(b"\x89PNG\r\n\x1a\n")
            self.assertEqual(publish.montages(src, a.image_names), a.image_names)

    def test_required_fix_and_core_images_over_budget_fail_explicitly(self):
        fixes = [f"fix-{n:02d}" for n in range(publish.MAX_FILES)]
        rows = [row(page=p, main_pr_diffs=["query: differs"], loki_main_n=1) for p in fixes]
        rows.append(row(page="core"))
        p = plan(*[(r["page"], r["range"]) for r in rows], core=("core",))
        p["fix_cases"] = {"semantics/case-a": {"entries": fixes, "exempt": ""}}
        for mode in ("branch", "artifact"):
            with self.subTest(mode=mode):
                a = argparse.Namespace(**{**vars(ARGS), "mode": mode})
                text, verdict = comment.render(rows, {}, p, META, a)
                self.assertEqual(verdict["exit"], 3)
                self.assertIn("required fix and core montages", text)

    def test_clean_core_montages_are_open_in_the_bot_comment(self):
        base = plan(("core-logs", "1h"), ("core-rate", "1h"), core=("core-logs", "core-rate"))
        text, verdict = comment.render([row(page="core-logs"), row(page="core-rate")], {}, base, META,
                                       argparse.Namespace(**vars(ARGS)))
        self.assertEqual(verdict["exit"], 0)
        self.assertIn("<details open><summary>Core set montages (2)", text)
        self.assertIn("core-logs-1h.png", text)
        self.assertIn("core-rate-1h.png", text)

    def test_pr748_all_eight_fix_montages_reach_the_comment_and_publish_list(self):
        pages = ["explore-748-reject-group", "explore-748-reject-label-join",
                 "explore-748-uppercase-sum", "explore-748-uppercase-topk-rate",
                 "explore-748-uppercase-json-unwrap", "explore-748-uppercase-on",
                 "explore-748-uppercase-bool", "explore-748-uppercase-offset"]
        rows = [row(page=page, main_pr_diffs=["query: differs"], loki_main_n=1) for page in pages]
        a = argparse.Namespace(**{**vars(ARGS), "image_names": []})
        text, verdict = comment.render(rows, {}, fix_plan(rows, {"semantics/proxy-accepts-operators-not-in-loki": pages}), META, a)
        proof = text[text.index("#### Fix proof"):text.index("#### Regression check")]
        self.assertEqual(verdict["fix_proof"]["semantics/proxy-accepts-operators-not-in-loki"], "fixed")
        self.assertEqual(set(a.image_names), {page + "-1h.png" for page in pages})
        for page in pages:
            self.assertIn(f"{page}-1h.png", proof)

    def test_baseline_comment_bounds_inline_images_to_publish_limit(self):
        a = argparse.Namespace(**vars(ARGS))
        images = [comment.image(a, f"page-{i}-1h", META) for i in range(85)]
        self.assertEqual(sum(image.startswith("![") for image in images), 80)
        self.assertEqual(len(a.image_names), 80)
        self.assertIn("artifact", images[-1])

    def render(self, rows, cases, mode="branch"):
        a = argparse.Namespace(**{**vars(ARGS), "mode": mode})
        return comment.render(rows, {}, fix_plan(rows, cases), META, a)

    def test_section_comes_before_the_regression_table_with_montage_and_verdict(self):
        fixed = row(page="p1", main_pr_diffs=["query A: value differs"], loki_main_n=2, loki_diffs=[])
        text, v = self.render([fixed, row(page="p2")], {"semantics/case-a": ["p1"]})
        self.assertLess(text.index("#### Fix proof"), text.index("#### Regression check"))
        self.assertLess(text.index("#### Fix proof"), text.index("| page | range | set |"))
        self.assertIn("✅ fixed", text)
        self.assertIn("p1-1h.png", text[text.index("#### Fix proof"):text.index("#### Regression check")])
        self.assertNotIn("<details", text[text.index("#### Fix proof"):text.index("#### Regression check")])
        self.assertEqual(v["fix_proof"], {"semantics/case-a": "fixed"})

    def test_verdicts(self):
        self.assertEqual(comment.fix_verdict(row()), "not reproduced on base")
        self.assertEqual(comment.fix_verdict(row(loki_main_n=3)), "fixed")
        self.assertEqual(comment.fix_verdict(row(loki_main_n=3, loki_diffs=["a", "b"], loki_new=[])), "improved")
        self.assertEqual(comment.fix_verdict(row(loki_main_n=1, loki_diffs=["a"], loki_new=[])), "still differs")
        self.assertEqual(comment.fix_verdict(row(loki_diffs=["a"], loki_new=["a"])), "regressed")
        self.assertEqual(comment.fix_verdict(row(loki_compared=False, points_loki=0)), "undecided")

    def test_a_query_loki_rejects_answered_with_its_error_is_fixed(self):
        error_ui = {"noData": 0, "banners": ["Query error: pipeline error"], "panelErrors": 1}
        rejected = row(page="p1", main_pr_diffs=["query A: series sets differ"], loki_main_n=1, loki_diffs=[], points_loki=0,
                       points_pr=0, points_main=40, errors_loki=["pipeline error: 'SampleExtractionErr' for series: '{...}'."],
                       ui_pr=error_ui, ui_loki=error_ui)
        self.assertEqual(comment.fix_verdict(rejected), "fixed")
        fails, _, status = comment.assess(rejected, None)
        self.assertEqual((fails, status), ([], "improved"))
        text, v = self.render([rejected], {"semantics/case-a": ["p1"]})
        self.assertEqual(v["fix_proof"], {"semantics/case-a": "fixed"})
        # The base already answered Loki's error: nothing reproduced.
        self.assertEqual(comment.fix_verdict(row(**{**rejected, "loki_main_n": 0, "main_pr_diffs": []})), "not reproduced on base")
        # An error Loki does not answer is a PR failure, and an empty PR where Loki has data still fails.
        fails, _, _ = comment.assess(row(**{**rejected, "errors_pr": ["502"]}), None)
        self.assertTrue(fails)
        fails, _, _ = comment.assess(row(**{**rejected, "errors_loki": [], "points_loki": 10}), None)
        self.assertIn("empty on the PR, data on the base", fails)

    def test_a_panel_error_loki_shows_beyond_its_history_is_no_regression(self):
        error_ui = {"noData": 0, "banners": [], "panelErrors": 1}
        beyond = row(rng="6h", loki_compared=False, points_loki=15, main_pr_diffs=["query A: series sets differ"],
                     ui_pr=error_ui, ui_loki=error_ui)
        fails, _, _ = comment.assess(beyond, None)
        self.assertFalse(any("panel error" in f for f in fails), fails)
        # Without Loki's panel error it is a regression.
        fails, _, _ = comment.assess(row(**{**beyond, "ui_loki": {"noData": 0, "banners": [], "panelErrors": 0}}), None)
        self.assertTrue(any("panel error" in f for f in fails), fails)
        # Loki's "No data" beyond its history is no excuse: it may only mean missing data there.
        empty = row(rng="6h", loki_compared=False, points_loki=0, ui_pr={"noData": 1, "banners": [], "panelErrors": 0},
                    ui_loki={"noData": 1, "banners": [], "panelErrors": 0})
        fails, _, _ = comment.assess(empty, None)
        self.assertTrue(any("new empty panel" in f for f in fails), fails)

    def test_base_failure_beyond_the_loki_window(self):
        beyond = dict(loki_compared=False, points_loki=800, errors_main=["400"], points_main=15, points_pr=3000,
                      ui_main={"noData": 0, "banners": [], "panelErrors": 1}, ui_loki={"noData": 0, "panelErrors": 0})
        self.assertEqual(comment.fix_verdict(row(**beyond)), "base failed")
        # A panel error alone on the base counts; an error on the PR, no PR data or no Loki answer decides nothing.
        self.assertEqual(comment.fix_verdict(row(**{**beyond, "errors_main": []})), "base failed")
        for bad in ({"errors_pr": ["502"]}, {"ui_pr": {"noData": 0, "panelErrors": 1}}, {"ui_pr": {"noData": 1, "panelErrors": 0}},
                    {"points_pr": 0}, {"loki_missing": True}, {"points_loki": 0},
                    {"ui_loki": {"noData": 0, "panelErrors": 1}},
                    {"errors_main": [], "ui_main": {"noData": 0, "banners": [], "panelErrors": 0}}):
            self.assertEqual(comment.fix_verdict(row(**{**beyond, **bad})), "undecided", bad)
        # Inside the Loki window the data comparison decides, never this rule.
        self.assertEqual(comment.fix_verdict(row(**{**beyond, "loki_compared": True})), "not reproduced on base")

    def test_base_failure_passes_the_gate_and_a_regression_still_fails_it(self):
        beyond = row(page="p1", rng="6h", loki_compared=False, points_loki=800, errors_main=["400"], points_pr=3000,
                     main_pr_diffs=["query A: series sets differ"],
                     ui_main={"noData": 0, "banners": [], "panelErrors": 1}, ui_loki={"noData": 0, "panelErrors": 0})
        _, v = self.render([row(page="p1"), beyond], {"semantics/case-a": ["p1"]})
        self.assertEqual(v["fix_proof"], {"semantics/case-a": "base failed"})
        self.assertFalse(any("fix proof" in f for f in v["failures"]), v)
        _, v = self.render([row(page="p1", loki_diffs=["a"], loki_new=["a"]), beyond], {"semantics/case-a": ["p1"]})
        self.assertEqual(v["fix_proof"], {"semantics/case-a": "regressed"})

    def test_base_failure_beyond_the_loki_window_is_no_regression(self):
        beyond = row(page="p1", rng="6h", loki_compared=False, points_loki=800, errors_main=["400"], points_pr=3000,
                     main_pr_diffs=["query A: series sets differ: 1 only left [('status', '400')]"],
                     ui_main={"noData": 0, "banners": [], "panelErrors": 1}, ui_loki={"noData": 0, "panelErrors": 0})
        fails, warns, status = comment.assess(beyond, None)
        self.assertEqual((fails, status), ([], "improved"))
        self.assertTrue(any("base failed" in w for w in warns))
        # Without the base failure the same difference beyond the Loki window still fails.
        fails, _, _ = comment.assess(row(**{**beyond, "errors_main": [], "ui_main": {"noData": 0, "panelErrors": 0}}), None)
        self.assertTrue(any("no Loki data for this range" in f for f in fails))

    def test_gate_needs_a_fixed_or_improved_capture_and_the_label_does_not_excuse_it(self):
        case = {"semantics/case-a": ["p1"]}
        for rows in ([row(page="p1", loki_main_n=1, loki_diffs=["x"], loki_new=[])],  # still differs
                     [row(page="p1")],                                                  # base never reproduced it
                     [row(page="p1", loki_compared=False, points_loki=0)]):             # no Loki data
            _, v = self.render(rows, case)
            self.assertEqual(v["exit"], 1, v)
            self.assertTrue(any("fix proof semantics/case-a" in f for f in v["failures"]))
        a = argparse.Namespace(**{**vars(ARGS), "expected_change": True})
        _, v = comment.render([row(page="p1")], {}, fix_plan([row(page="p1")], case), META, a)
        self.assertEqual(v["exit"], 1)

    def test_gate_passes_with_one_fixed_capture_and_exempt_cases_are_not_gated(self):
        rows = [row(page="p1", rng="15m", loki_main_n=2), row(page="p1", rng="1h", loki_compared=False, points_loki=0)]
        _, v = self.render(rows, {"semantics/case-a": ["p1"]})
        self.assertEqual(v["exit"], 0)
        p = fix_plan([row()], {})
        p["fix_cases"] = {"semantics/case-c": {"entries": [], "exempt": "api-only"}}
        self.assertEqual(comment.render([row()], {}, p, META, ARGS)[1]["exit"], 0)

    def test_all_not_reproduced_is_unproven_and_malformed_fix_cases_are_ignored(self):
        _, v = self.render([row(page="p1")], {"semantics/case-a": ["p1"]})
        self.assertEqual(v["fix_proof"]["semantics/case-a"], "unproven")
        _, v = self.render([row(page="p1", rng="1h"), row(page="p1", rng="6h", loki_compared=False, points_loki=0)],
                           {"semantics/case-a": ["p1"]})
        self.assertEqual(v["fix_proof"]["semantics/case-a"], "unproven")  # the range without Loki data is neutral
        p = plan(("explore-a", "1h"))
        for bad in ("x", ["a"], {"Bad Id": {"entries": ["explore-a"]}, "ok/id": "x", "ok/two": {"entries": "explore-a"}}):
            p["fix_cases"] = bad
            text, v = comment.render([row()], {}, p, META, ARGS)
            self.assertEqual(v["exit"], 0)
            self.assertNotIn("Bad Id", text)

    def test_worst_capture_decides_the_case(self):
        rows = [row(page="p1", rng="15m", loki_main_n=2), row(page="p1", rng="1h", loki_main_n=1, loki_diffs=["x"], loki_new=[])]
        rows[1]["loki_diffs"] = ["x", "y"]; rows[1]["loki_main_n"] = 1  # not an improvement: more differences than the base
        text, v = self.render(rows, {"semantics/case-a": ["p1"]})
        self.assertEqual(v["fix_proof"]["semantics/case-a"], "still differs")
        self.assertEqual(v["exit"], 1)

    def test_one_fixed_scene_cannot_hide_another_unfinished_fix_scene(self):
        rows = [row(page="fixed", main_pr_diffs=["query A: value differs"], loki_main_n=1),
                row(page="unfinished", loki_main_n=1, loki_diffs=["query B: value differs"], loki_new=[])]
        p = fix_plan(rows, {"semantics/case-a": ["fixed", "unfinished"]})
        for expected in (False, True):
            with self.subTest(expected_change=expected):
                a = argparse.Namespace(**{**vars(ARGS), "expected_change": expected})
                _, verdict = comment.render(rows, {}, p, META, a)
                self.assertEqual(verdict["fix_proof"]["semantics/case-a"], "still differs")
                self.assertEqual(verdict["exit"], 1)
                self.assertTrue(any("semantics/case-a" in f and "still differs" in f
                                    for f in verdict["failures"]))

    def test_exempt_and_unlisted_cases_are_listed(self):
        p = fix_plan([row()], {"semantics/case-a": ["explore-a"]})
        p["fix_cases"]["semantics/case-c"] = {"entries": [], "exempt": "api-only"}
        p["fix_cases"]["semantics/case-d"] = {"entries": [], "exempt": ""}
        text, _ = comment.render([row()], {}, p, META, ARGS)
        self.assertIn("exempt: api-only", text)
        self.assertIn("no `fixes` entry", text)

    def test_fork_mode_has_no_images_and_old_plan_has_no_section(self):
        text, _ = self.render([row(page="p1", loki_main_n=2)], {"semantics/case-a": ["p1"]}, mode="artifact")
        self.assertIn("#### Fix proof", text)
        self.assertNotIn("![", text)
        old = plan(("explore-a", "1h"))
        text, v = comment.render([row()], {}, old, META, ARGS)
        self.assertNotIn("Fix proof", text)
        self.assertNotIn("fix_proof", v)


Q = "sum by (service_name) (sum_over_time({service_name=\"api-gateway\"} | json | unwrap duration_ms | __error__=\"\" [5m]))|range"
OTHER = "sum(rate({service_name=\"api-gateway\"} [5m]))|range"
INDEX_STATS = "resource /api/datasources/uid/*/resources/index/stats?query=%7Bservice_name%3D%22api-gateway%22%7D&: body: content differs (rows 0 vs 0)"


def qdiff(q, why):
    """A base-vs-PR difference as compare.py writes it (the expression cut at 90 characters), with its query id."""
    expr = q.rsplit("|", 1)[0]
    return f"query ({expr!r}, 'range', '1793167260000', '1793170860000', 'abc')"[:90] + f": {why}"


def at(rng, diffs=(), loki=(), main_n=0, **kw):
    """A row with compare.py's query ids for its difference lists: diffs [(query, why)], loki [(query, why)]."""
    held = rng in ("15m", "1h")
    return row(rng=rng, main_pr_diffs=[qdiff(q, w) for q, w in diffs], main_pr_qids=[q for q, _ in diffs],
               loki_diffs=[qdiff(q, w) if q else INDEX_STATS for q, w in loki], loki_qids=[q for q, _ in loki],
               loki_new=[], loki_main_n=main_n, loki_compared=held, points_loki=10 if held else 0, **kw)


# The six captures of the two multivalue-regexp pages of the selector-fix run (compare.json, the fields the gate reads):
# the logs page proves its two queries at 15m and 1h; the volume page loses one series (1 only left) at every range; both
# differ from Loki only on Explore's index/stats at 15m and 1h (on the base too) and differ base vs PR on it at 6h.
V909_ROWS = [{'page': 'explore-logs-multivalue-regexp',
  'range': '15m',
  'main_pr_diffs': ['query (\'{app=~"api-gateway|auth"}\', \'range\', \'1793194800000\', \'1793195700000\', \'926dc9e162f7\'): ' +
                    "('A', '', '{}'): content differs (rows 1000 vs 1000)",
                    'query (\'sum by (level, detected_level) (count_over_time({app=~"api-gateway|auth"} | drop __error: ' +
                    '{"detected_level": "info", "level": "info"}: value at 1793194801000: 114 vs 76',
                    'resource /api/datasources/uid/*/resources/index/stats?query=%7Bapp%3D~%22api-gateway%7Cauth%22%7D&s: body: ' +
                    'content differs (rows 0 vs 0)'],
  'main_pr_qids': ['{app=~"api-gateway|auth"}|range',
                   'sum by (level, detected_level) (count_over_time({app=~"api-gateway|auth"} | drop __error__[$__auto]))|range',
                   None],
  'loki_diffs': ['resource /api/datasources/uid/*/resources/index/stats?query=%7Bapp%3D~%22api-gateway%7Cauth%22%7D&s: body: ' +
                 'content differs (rows 0 vs 0)'],
  'loki_qids': [None],
  'loki_new': [],
  'loki_main_n': 3,
  'loki_compared': True,
  'points_main': 1284,
  'points_pr': 1284,
  'points_loki': 1284},
 {'page': 'explore-logs-multivalue-regexp',
  'range': '1h',
  'main_pr_diffs': ['query (\'{app=~"api-gateway|auth"}\', \'range\', \'1793192100000\', \'1793195700000\', \'a69ad794c319\'): ' +
                    "('A', '', '{}'): content differs (rows 1000 vs 1000)",
                    'query (\'sum by (level, detected_level) (count_over_time({app=~"api-gateway|auth"} | drop __error: ' +
                    '{"detected_level": "info", "level": "info"}: value at 1793192100000: 1068 vs 697',
                    'resource /api/datasources/uid/*/resources/index/stats?query=%7Bapp%3D~%22api-gateway%7Cauth%22%7D&s: body: ' +
                    'content differs (rows 0 vs 0)'],
  'main_pr_qids': ['{app=~"api-gateway|auth"}|range',
                   'sum by (level, detected_level) (count_over_time({app=~"api-gateway|auth"} | drop __error__[$__auto]))|range',
                   None],
  'loki_diffs': ['resource /api/datasources/uid/*/resources/index/stats?query=%7Bapp%3D~%22api-gateway%7Cauth%22%7D&s: body: ' +
                 'content differs (rows 0 vs 0)'],
  'loki_qids': [None],
  'loki_new': [],
  'loki_main_n': 3,
  'loki_compared': True,
  'points_main': 1198,
  'points_pr': 1198,
  'points_loki': 1198},
 {'page': 'explore-logs-multivalue-regexp',
  'range': '6h',
  'main_pr_diffs': ['query (\'{app=~"api-gateway|auth"}\', \'range\', \'1793174100000\', \'1793195700000\', \'0d9b80ebcbc8\'): ' +
                    "('A', '', '{}'): content differs (rows 1000 vs 1000)",
                    'query (\'sum by (level, detected_level) (count_over_time({app=~"api-gateway|auth"} | drop __error: ' +
                    '{"detected_level": "info", "level": "info"}: value at 1793174100000: 928 vs 609',
                    'resource /api/datasources/uid/*/resources/index/stats?query=%7Bapp%3D~%22api-gateway%7Cauth%22%7D&s: body: ' +
                    'content differs (rows 0 vs 0)'],
  'main_pr_qids': ['{app=~"api-gateway|auth"}|range',
                   'sum by (level, detected_level) (count_over_time({app=~"api-gateway|auth"} | drop __error__[$__auto]))|range',
                   None],
  'loki_diffs': [],
  'loki_qids': [],
  'loki_new': [],
  'loki_main_n': 0,
  'loki_compared': False,
  'points_main': 2098,
  'points_pr': 2098,
  'points_loki': 1270},
 {'page': 'explore-volume-multivalue-regexp',
  'range': '15m',
  'main_pr_diffs': ['query (\'sum by (app) (count_over_time({app=~"api-gateway|auth"} [$__auto]))\', \'range\', \'17931948: ' +
                    'series sets differ: 1 only left [\'(\\\'A\\\', \\\'\\\', \\\'{"app": "auth-service"}\\\')\'], 0 only right ' +
                    '[]',
                    'resource /api/datasources/uid/*/resources/index/stats?query=%7Bapp%3D~%22api-gateway%7Cauth%22%7D&s: body: ' +
                    'content differs (rows 0 vs 0)'],
  'main_pr_qids': ['sum by (app) (count_over_time({app=~"api-gateway|auth"} [$__auto]))|range', None],
  'loki_diffs': ['resource /api/datasources/uid/*/resources/index/stats?query=%7Bapp%3D~%22api-gateway%7Cauth%22%7D&s: body: ' +
                 'content differs (rows 0 vs 0)'],
  'loki_qids': [None],
  'loki_new': [],
  'loki_main_n': 2,
  'loki_compared': True,
  'points_main': 195,
  'points_pr': 105,
  'points_loki': 105},
 {'page': 'explore-volume-multivalue-regexp',
  'range': '1h',
  'main_pr_diffs': ['query (\'sum by (app) (count_over_time({app=~"api-gateway|auth"} [$__auto]))\', \'range\', \'17931921: ' +
                    'series sets differ: 1 only left [\'(\\\'A\\\', \\\'\\\', \\\'{"app": "auth-service"}\\\')\'], 0 only right ' +
                    '[]',
                    'resource /api/datasources/uid/*/resources/index/stats?query=%7Bapp%3D~%22api-gateway%7Cauth%22%7D&s: body: ' +
                    'content differs (rows 0 vs 0)'],
  'main_pr_qids': ['sum by (app) (count_over_time({app=~"api-gateway|auth"} [$__auto]))|range', None],
  'loki_diffs': ['resource /api/datasources/uid/*/resources/index/stats?query=%7Bapp%3D~%22api-gateway%7Cauth%22%7D&s: body: ' +
                 'content differs (rows 0 vs 0)'],
  'loki_qids': [None],
  'loki_new': [],
  'loki_main_n': 2,
  'loki_compared': True,
  'points_main': 735,
  'points_pr': 375,
  'points_loki': 375},
 {'page': 'explore-volume-multivalue-regexp',
  'range': '6h',
  'main_pr_diffs': ['query (\'sum by (app) (count_over_time({app=~"api-gateway|auth"} [$__auto]))\', \'range\', \'17931741: ' +
                    'series sets differ: 1 only left [\'(\\\'A\\\', \\\'\\\', \\\'{"app": "auth-service"}\\\')\'], 0 only right ' +
                    '[]',
                    'resource /api/datasources/uid/*/resources/index/stats?query=%7Bapp%3D~%22api-gateway%7Cauth%22%7D&s: body: ' +
                    'content differs (rows 0 vs 0)'],
  'main_pr_qids': ['sum by (app) (count_over_time({app=~"api-gateway|auth"} [$__auto]))|range', None],
  'loki_diffs': [],
  'loki_qids': [],
  'loki_new': [],
  'loki_main_n': 0,
  'loki_compared': False,
  'points_main': 2177,
  'points_pr': 1096,
  'points_loki': 270}]


class RecordedSelectorFixRunTest(unittest.TestCase):
    def verdict(self, rows):
        base = {k: v for k, v in row().items() if k not in V909_ROWS[0]}
        rows = [{**base, **r} for r in rows]
        return comment.render(rows, {}, plan(*[(r["page"], r["range"]) for r in rows]), META, ARGS)

    def test_the_6h_captures_pass_with_the_index_stats_difference_carried(self):
        text, v = self.verdict(V909_ROWS)
        self.assertEqual((v["exit"], v["failures"], v["captures"], v["improved"]), (0, [], 6, 6))
        self.assertEqual(text.count("resource differences add nothing new against Loki"), 2)

    def test_the_same_run_fails_when_index_stats_is_new_against_loki_at_1h(self):
        rows = [dict(r) for r in V909_ROWS]
        for r in rows:
            if r["range"] == "1h":
                r["loki_new"] = list(r["loki_diffs"])
        _, v = self.verdict(rows)
        self.assertEqual({f.split(":")[0] for f in v["failures"] if " 6h" in f[:40]},
                         {"explore-logs-multivalue-regexp 6h", "explore-volume-multivalue-regexp 6h"})


class QueryProofTest(unittest.TestCase):
    """A query proven against Loki at a shorter range of the page carries to the range Loki does not hold."""

    def verdict(self, rows):
        return comment.render(rows, {}, plan(*[(r["page"], r["range"]) for r in rows]), META, ARGS)

    def ranges(self, with_ids=True):
        # The shape of #885: at 15m and 1h the PR answers the query like Loki (base 90 vs 901 points, 360 vs 721); the
        # one remaining difference from Loki is Explore's index/stats; at 6h Loki holds nothing and the diff reads "value at".
        rows = [at("15m", [(Q, "timestamps differ (90 vs 901 points)")], [(None, "")], main_n=2),
                at("1h", [(Q, "timestamps differ (360 vs 721 points)")], [(None, "")], main_n=2),
                at("6h", [(Q, "value at 1793149260000: 49033 vs 939017")])]
        if not with_ids:
            for r in rows:
                del r["main_pr_qids"], r["loki_qids"]
        return rows

    def test_the_885_shape_passes_with_ids_and_from_an_older_compare_json(self):
        for with_ids in (True, False):
            text, v = self.verdict(self.ranges(with_ids))
            self.assertEqual((v["exit"], v["failures"]), (0, []), with_ids)
            self.assertIn("shorter range", text)

    def test_the_pr_diverging_from_loki_at_1h_fails_the_6h_difference(self):
        rows = self.ranges()
        rows[1] = at("1h", [(Q, "timestamps differ (360 vs 721 points)")], [(Q, "timestamps differ (721 vs 700 points)")], main_n=2)
        _, v = self.verdict(rows)
        self.assertEqual(v["exit"], 1)
        self.assertEqual([f.split(":")[0] for f in v["failures"]], ["explore-a 6h"])
        self.assertIn("no Loki data for this range", v["failures"][0])

    def test_diverging_at_any_range_loki_holds_disqualifies_even_if_matching_at_another(self):
        rows = self.ranges()
        rows[0] = at("15m", [(Q, "timestamps differ (90 vs 901 points)")], [(Q, "value at 1: 1 vs 2")], main_n=2)
        _, v = self.verdict(rows)
        self.assertEqual([f.split(":")[0] for f in v["failures"]], ["explore-a 6h"])

    def test_a_6h_difference_on_a_query_never_proven_at_a_shorter_range_fails(self):
        rows = self.ranges()
        rows[2] = at("6h", [(OTHER, "value at 1793149260000: 1 vs 2")])
        _, v = self.verdict(rows)
        self.assertEqual(v["exit"], 1)
        self.assertIn("label the pull request `visual-change-expected`", v["failures"][0])

    def test_one_unproven_query_among_proven_ones_fails(self):
        rows = self.ranges()
        rows[2] = at("6h", [(Q, "value at 1: 1 vs 2"), (OTHER, "value at 1: 1 vs 2")])
        self.assertEqual(self.verdict(rows)[1]["exit"], 1)

    def test_a_resource_with_a_new_difference_from_loki_is_never_carried(self):
        # The same resource differs from Loki on the PR at 1h in a way the base did not (loki_new): nothing proves 6h.
        rows = self.ranges()
        rows[2] = at("6h")
        rows[2].update(main_pr_diffs=[INDEX_STATS], main_pr_qids=[None])
        rows[1]["loki_new"] = [INDEX_STATS]
        _, v = self.verdict(rows)
        self.assertEqual(v["exit"], 1)
        six = [f for f in v["failures"] if f.startswith("explore-a 6h")]
        self.assertTrue(six and "no Loki data for this range" in six[0], v["failures"])

    def test_a_resource_difference_with_nothing_new_against_loki_is_carried(self):
        # The page proves its queries (rows 1000 vs 1000 and the volume series), Explore's index/stats
        # differs from Loki on the base and the PR alike at 15m and 1h, and differs base vs PR at 6h.
        rows = self.ranges()
        rows[2] = at("6h", [(Q, "value at 1793149260000: 49033 vs 939017")])
        rows[2]["main_pr_diffs"].append(INDEX_STATS.replace("&:", "&start=1793174100&end=1793195700:"))
        rows[2]["main_pr_qids"].append(None)
        text, v = self.verdict(rows)
        self.assertEqual((v["exit"], v["failures"]), (0, []))
        self.assertIn("shorter range", text)

    def test_a_carried_resource_does_not_carry_a_new_one_next_to_it(self):
        rows = self.ranges()
        other = "resource /api/datasources/uid/*/resources/labels?end=2026-10-01T18%3A00%3A00Z: body: content differs (rows 3 vs 4)"
        rows[2] = at("6h", [(Q, "value at 1: 1 vs 2")])
        rows[2]["main_pr_diffs"] += [INDEX_STATS, other]
        rows[2]["main_pr_qids"] += [None, None]
        self.assertEqual(self.verdict(rows)[1]["exit"], 1)

    def test_a_fix_page_whose_selector_is_unchanged_is_improved_and_carries_to_6h(self):
        # A label-filter fix changes the query's series (the base keeps 1, the PR and Loki 3) and nothing else the page
        # requests: Explore's index/stats for the unchanged selector is identical on base and PR. At 15m and 1h the open
        # index/stats gap against Loki is on both builds (2 differences on the base, 1 on the PR), so the case is
        # improved; at 6h the one difference is the proven query, so it carries.
        gained = "series sets differ: 0 only left [], 2 only right ['a']"
        rows = [at("15m", [(Q, gained)], [(None, "")], main_n=2), at("1h", [(Q, gained)], [(None, "")], main_n=2),
                at("6h", [(Q, gained)])]
        p = plan(*[(r["page"], r["range"]) for r in rows])
        p["fix_cases"] = {"profiles/case-a": {"entries": ["explore-a"], "exempt": ""}}
        _, v = comment.render(rows, {}, p, META, ARGS)
        self.assertEqual((v["exit"], v["failures"]), (0, []))
        self.assertEqual(v["fix_proof"], {"profiles/case-a": "improved"})

    def test_an_index_stats_difference_beside_a_proven_query_carries_to_6h(self):
        # A selector fix changes the row count index/stats reports for the selector, so a page that shows it differs on
        # that resource base vs PR at every range. Where the PR adds nothing new against Loki on it at the shorter
        # ranges, the resource is carried to 6h with the proven query.
        rows = self.ranges()
        rows[2] = at("6h", [(Q, "value at 1793149260000: 49033 vs 939017")])
        rows[2]["main_pr_diffs"].append(INDEX_STATS)
        rows[2]["main_pr_qids"].append(None)
        _, v = self.verdict(rows)
        self.assertEqual((v["exit"], v["failures"]), (0, []))

    def test_a_resource_absent_at_the_shorter_ranges_is_not_carried(self):
        other = "resource /api/datasources/uid/*/resources/labels?end=2026-10-01T18%3A00%3A00Z: body: content differs (rows 3 vs 4)"
        for shown in ([], [1]):  # nowhere at a shorter range, or at 1h only (15m is Loki-held too)
            rows = self.ranges()
            for i in shown:
                rows[i]["main_pr_diffs"].append(other)
                rows[i]["main_pr_qids"].append(None)
            rows[2] = at("6h")
            rows[2].update(main_pr_diffs=[other], main_pr_qids=[None])
            self.assertEqual(self.verdict(rows)[1]["exit"], 1, shown)

    def test_a_resource_the_pr_brought_to_loki_is_carried(self):
        # base and PR differ on index/stats at 15m and 1h, and the PR no longer differs from Loki on it.
        rows = self.ranges()
        for r in rows[:2]:
            r["loki_diffs"], r["loki_qids"] = [], []
            r["main_pr_diffs"].append(INDEX_STATS)
            r["main_pr_qids"].append(None)
        rows[2] = at("6h")
        rows[2].update(main_pr_diffs=[INDEX_STATS], main_pr_qids=[None])
        self.assertEqual((self.verdict(rows)[1]["exit"], self.verdict(rows)[1]["failures"]), (0, []))

    def test_a_page_with_no_proven_query_never_carries_a_resource(self):
        rows = [at("15m", [], [(None, "")], main_n=1), at("1h", [], [(None, "")], main_n=1), at("6h")]
        rows[2].update(main_pr_diffs=[INDEX_STATS], main_pr_qids=[None])
        self.assertEqual(self.verdict(rows)[1]["exit"], 1)

    def test_a_row_without_loki_new_counts_every_difference_from_loki_as_new(self):
        rows = self.ranges()
        del rows[1]["loki_new"]
        (_, _, new), = [t for t in comment.proven_resources(rows)["explore-a"] if t[0] == comment.ORDER["1h"]]
        self.assertEqual(new, comment.resource_ids([INDEX_STATS]))

    def test_a_resource_is_identified_without_its_time_parameters(self):
        rid = comment.resource_id
        a = "resource /api/datasources/uid/*/resources/index/stats?query=%7Ba%3D%22b%22%7D&start=1&end=2: body: x"
        b = "resource /api/datasources/uid/*/resources/index/stats?end=9&query=%7Ba%3D%22b%22%7D&start=8: body: y (rows 1 vs 2)"
        cut = "resource /api/datasources/uid/*/resources/index/stats?query=%7Ba%3D%22b%22%7D&s: body: z"
        self.assertEqual(rid(a), rid(b))
        self.assertEqual(rid(a), rid(cut))
        self.assertNotEqual(rid(a), rid(a.replace("%22b%22", "%22c%22")))
        self.assertNotEqual(rid(a), rid(a.replace("index/stats", "index/volume")))
        self.assertIsNone(rid("query ('{a=\"b\"}', 'range', '1', '2', 'x'): content differs"))

    def test_the_proof_belongs_to_the_page(self):
        rows = self.ranges()
        rows[2]["page"] = "explore-b"
        p = plan(*[(r["page"], r["range"]) for r in rows])
        _, v = comment.render(rows, {}, p, META, ARGS)
        self.assertEqual(v["exit"], 1)

    def test_a_range_where_the_pr_did_not_change_the_query_proves_nothing(self):
        # base = PR = Loki at 15m and 1h: nothing shows the change moves 6h towards Loki
        rows = [at("15m"), at("1h"), at("6h", [(Q, "value at 1: 1 vs 2")])]
        self.assertEqual(self.verdict(rows)[1]["exit"], 1)

    def test_a_range_with_no_loki_points_proves_nothing(self):
        rows = self.ranges()
        for r in rows[:2]:
            r["points_loki"] = 0
        self.assertEqual(self.verdict(rows)[1]["exit"], 1)

    def test_a_series_set_difference_must_lose_or_gain_series_like_the_proven_one(self):
        gained = "series sets differ: 779 only left ['a'], 1 only right ['b']"
        lost = "series sets differ: 1 only left ['a'], 0 only right []"
        rows = [at("1h", [(Q, gained)], main_n=1), at("6h", [(Q, lost)])]
        self.assertEqual(self.verdict(rows)[1]["exit"], 1)
        rows[1] = at("6h", [(Q, "series sets differ: 4371 only left ['c'], 1 only right ['d']")])
        self.assertEqual(self.verdict(rows)[1]["exit"], 0)

    def test_malformed_ids_in_the_artifact_prove_nothing_and_do_not_crash(self):
        rows = self.ranges()
        rows[0]["main_pr_qids"] = 7
        rows[1]["main_pr_qids"] = [["unhashable"]]
        self.assertEqual(self.verdict(rows)[1]["exit"], 1)

    def test_other_failures_of_the_row_still_fail(self):
        rows = self.ranges()
        rows[2]["errors_pr"] = ["boom"]
        _, v = self.verdict(rows)
        self.assertEqual(v["exit"], 1)
        self.assertIn("error answer", v["failures"][0])
        rows = self.ranges()
        rows[2].update(points_main=10, points_pr=0)
        self.assertIn("empty on the PR", self.verdict(rows)[1]["failures"][0])


class GateTest(unittest.TestCase):
    def test_runtime_proof_failure_cannot_be_waived_as_expected_visual_change(self):
        a = argparse.Namespace(**dict(vars(ARGS), expected_change=True))
        r = row(runtime_problems=["runtime proof: PR missing browser heap"], loki_main_n=2)
        text, verdict = comment.render([r], {}, plan(("explore-a", "1h")), META, a)
        self.assertEqual(verdict["exit"], 1)
        self.assertIn("runtime proof", text)

    def verdict(self, rows, px=None, p=None):
        p = p or plan(*[(r["page"], r["range"]) for r in rows])
        return comment.render(rows, px or {}, p, META, ARGS)

    def test_history_dependent_patterns_difference_warns_not_fails(self):
        nondet = ["resource /api/datasources/uid/*/resources/patterns?end=x: body: content differs (rows 6 vs 2)"]
        text, v = self.verdict([row(main_pr_nondet=nondet)])
        self.assertEqual(v["exit"], 0)
        self.assertIn("history-dependent", text)

    def test_real_difference_next_to_patterns_still_fails(self):
        nondet = ["resource /api/datasources/uid/*/resources/patterns?end=x: body: content differs (rows 6 vs 2)"]
        _, v = self.verdict([row(main_pr_nondet=nondet, main_pr_diffs=["query A: value differs"], points_loki=0)])
        self.assertEqual(v["exit"], 1)

    def test_no_loki_range_passes_when_the_same_differences_were_proven_at_a_shorter_range(self):
        d1 = "query ('sum by (x) (count_over_time({a=\"b\"} [1m]))', 'range', '1790864400000', '1790868000000', 'abc123def4567890'): value differs"
        d6 = "query ('sum by (x) (count_over_time({a=\"b\"} [1m]))', 'range', '1790846400000', '1790868000000', '0123456789abcdef'): value differs"
        rows = [row(rng="1h", main_pr_diffs=[d1], loki_main_n=1, loki_diffs=[]),
                row(rng="6h", main_pr_diffs=[d6], loki_compared=False, points_loki=0)]
        text, v = self.verdict(rows)
        self.assertEqual(v["exit"], 0)
        self.assertIn("shorter range", text)

    def test_no_loki_range_passes_when_a_series_set_difference_names_other_streams(self):
        # compare.same() lists the first two series of each side; they name the streams of the window.
        q = "query ('sum(rate({a=\"b\"} | logfmt | unwrap v [5m]))', 'range', "
        d1 = q + "'17: series sets differ: 779 only left [\\'{\"pod\": \"p-02226-d4f9\"}\\'], 1 only right [\"{}\"]')"
        d6 = q + "'17: series sets differ: 4371 only left [\\'{\"pod\": \"p-000d4-baa2\"}\\'], 1 only right [\"{}\"]')"
        rows = [row(rng="1h", main_pr_diffs=[d1], loki_main_n=1, loki_diffs=[]),
                row(rng="6h", main_pr_diffs=[d6], loki_compared=False, points_loki=0)]
        text, v = self.verdict(rows)
        self.assertEqual(v["exit"], 0)
        self.assertIn("shorter range", text)

    def test_no_loki_range_series_set_difference_in_the_other_direction_still_fails(self):
        q = "query ('sum(rate({a=\"b\"} | logfmt | unwrap v [5m]))', 'range', "
        d1 = q + "'17: series sets differ: 779 only left [\\'{\"pod\": \"p-1\"}\\'], 1 only right [\"{}\"]')"
        d6 = q + "'17: series sets differ: 1 only left [\"{}\"], 0 only right []')"
        rows = [row(rng="1h", main_pr_diffs=[d1], loki_main_n=1, loki_diffs=[]),
                row(rng="6h", main_pr_diffs=[d6], loki_compared=False, points_loki=0)]
        _, v = self.verdict(rows)
        self.assertEqual(v["exit"], 1)

    def test_no_loki_range_with_an_unproven_difference_still_fails(self):
        d1 = "query ('sum by (x) (count_over_time({a=\"b\"} [1m]))', 'range', '1790864400000', '1790868000000', 'aa'): value differs"
        other = "resource /api/datasources/uid/*/resources/labels?end=2026-10-01T18%3A00%3A00Z: body: content differs (rows 3 vs 4)"
        rows = [row(rng="1h", main_pr_diffs=[d1], loki_main_n=1, loki_diffs=[]),
                row(rng="6h", main_pr_diffs=[d1, other], loki_compared=False, points_loki=0)]
        _, v = self.verdict(rows)
        self.assertEqual(v["exit"], 1)

    def test_a_regression_at_a_shorter_range_proves_nothing(self):
        d = "query ('{a=\"b\"}', 'range', '1790864400000', '1790868000000', 'aa'): content differs"
        rows = [row(rng="1h", main_pr_diffs=[d], loki_main_n=0, loki_diffs=[d]),
                row(rng="6h", main_pr_diffs=[d], loki_compared=False, points_loki=0)]
        _, v = self.verdict(rows)
        self.assertEqual(v["exit"], 1)

    def test_configuration_difference_warns_not_fails(self):
        cfg = ["resource /api/datasources/uid/*/resources/drilldown-limits: body: content differs (rows 0 vs 0)"]
        text, v = self.verdict([row(main_pr_config=cfg)])
        self.assertEqual(v["exit"], 0)
        self.assertIn("deployment configuration", text)

    def test_clean_run_passes(self):
        text, v = self.verdict([row()])
        self.assertEqual(v["exit"], 0)
        self.assertIn("Visual smoke: passed", text)
        self.assertTrue(text.startswith(comment.MARKER))

    def test_difference_with_no_loki_data_fails_unless_labelled(self):
        d = row(main_pr_diffs=["query x: value at 1: 1 vs 2"], loki_compared=False)
        text, v = self.verdict([d])
        self.assertEqual(v["exit"], 1)
        self.assertIn("no Loki data for this range", v["failures"][0])
        self.assertIn("![explore-a-1h](https://raw.githubusercontent.com/o/r/pr-visuals/pr-7/explore-a-1h.png?v=aaaaaaaa)", text)
        a = argparse.Namespace(**{**vars(ARGS), "expected_change": True})
        text, v = comment.render([d], {}, plan(("explore-a", "1h")), META, a)
        self.assertEqual(v["exit"], 0)
        self.assertEqual(v["expected"], 1)
        self.assertIn("expected change", text)
        self.assertIn("passed with warnings", text)

    def test_pr_closer_to_loki_is_an_improvement(self):
        d = row(main_pr_diffs=["q: base wrong"], loki_main_n=2, loki_diffs=[], points_loki=5)
        text, v = self.verdict([d])
        self.assertEqual(v["exit"], 0)
        self.assertEqual(v["improved"], 1)
        self.assertIn("improved (closer to Loki)", text)

    def test_base_query_error_the_pr_fixes_is_an_improvement(self):
        # The base rejects the query (400, the query row shows the parse error), the PR answers like Loki.
        d = row(main_pr_diffs=["q: base 400"], loki_main_n=1, errors_main=["400"],
                ui_main={"noData": 0, "banners": [], "panelErrors": 1})
        text, v = self.verdict([d])
        self.assertEqual(v["exit"], 0)
        self.assertEqual(v["improved"], 1)
        self.assertNotIn("panel error (", text)

    def test_pr_removing_a_base_difference_and_adding_none_is_an_improvement(self):
        # Base differs from Loki on the query and index/stats; the PR fixes the query, index/stats stays as on base.
        same = INDEX_STATS
        query = 'avg(sum by(cluster, app)(count_over_time({env="production"}|json|__error__=""[$__auto])))|range'
        d = row(page="explore-nested-json-filtered-count", main_pr_diffs=["q: base wrong"], main_pr_qids=[query],
                loki_main_n=2, loki_diffs=[same], loki_qids=[None], loki_new=[], points_loki=5)
        text, v = self.verdict([d])
        self.assertEqual(v["exit"], 0)
        self.assertEqual(v["improved"], 1)
        self.assertIn("improved (closer to Loki)", text)
        # A changed query does not excuse a new or worsened auxiliary response,
        # even when the total number of differences is lower than on the base.
        for resource in (same.replace("rows 0 vs 0", "rows 0 vs 1"),
                         same.replace("index/stats", "index/volume")):
            with self.subTest(resource=resource):
                changed = row(main_pr_diffs=["q: base wrong"], main_pr_qids=[query], loki_main_n=3,
                              loki_diffs=[resource], loki_qids=[None], loki_new=[resource], points_loki=5)
                self.assertEqual(self.verdict([changed])[1]["exit"], 1)
        # a new difference from Loki keeps it failing, even with fewer in total
        d = row(main_pr_diffs=["q: changed"], loki_main_n=3, loki_diffs=["q: new"], loki_new=["q: new"], points_loki=5)
        _, v = self.verdict([d])
        self.assertEqual(v["exit"], 1)
        # as many differences as the base is not an improvement
        d = row(main_pr_diffs=["q: changed"], loki_main_n=1, loki_diffs=[same], loki_new=[], points_loki=5)
        _, v = self.verdict([d])
        self.assertEqual(v["exit"], 1)

    def test_no_data_that_loki_shows_too_is_not_a_new_empty_panel(self):
        # The base showed a parse error with data around it; the PR and Loki both answer "No data".
        ui = {"noData": 1, "banners": [], "panelErrors": 0}
        d = row(main_pr_diffs=["q: base 400"], loki_main_n=1, loki_diffs=[], points_loki=5, points_pr=5,
                ui_pr=ui, ui_loki=ui)
        text, v = self.verdict([d])
        self.assertEqual(v["exit"], 0)
        self.assertNotIn("new empty panel", text)
        # Loki has data where the PR is empty: still a new empty panel
        d = row(main_pr_diffs=["q: changed"], loki_main_n=1, loki_diffs=[], points_loki=5, points_pr=5,
                ui_pr=ui, ui_loki={"noData": 0, "banners": [], "panelErrors": 0})
        text, v = self.verdict([d])
        self.assertEqual(v["exit"], 1)
        self.assertIn("new empty panel", text)

    def test_pr_diverging_from_loki_where_base_matched_fails_even_when_labelled(self):
        d = row(main_pr_diffs=["q: pr wrong"], loki_main_n=0, loki_diffs=["q: differs"], loki_new=["q: differs"], points_loki=5)
        a = argparse.Namespace(**{**vars(ARGS), "expected_change": True})
        _, v = comment.render([d], {}, plan(("explore-a", "1h")), META, a)
        self.assertEqual(v["exit"], 1)
        self.assertIn("regressed vs Loki", v["failures"][0])

    def test_neither_matching_loki_fails_unless_labelled(self):
        d = row(main_pr_diffs=["q: d"], loki_main_n=1, loki_diffs=["q: e"], loki_new=[], points_loki=5)
        _, v = self.verdict([d])
        self.assertEqual(v["exit"], 1)
        self.assertIn("neither build matches Loki", v["failures"][0])
        a = argparse.Namespace(**{**vars(ARGS), "expected_change": True})
        self.assertEqual(comment.render([d], {}, plan(("explore-a", "1h")), META, a)[1]["exit"], 0)

    def test_classify_requires_loki_points(self):
        self.assertEqual(comment.classify(row(points_loki=0)), "no-loki")
        self.assertEqual(comment.classify(row(loki_compared=False, points_loki=3)), "no-loki")

    def test_error_answers_on_the_pr_side_fail_even_when_the_base_has_them(self):
        d = row(errors_pr=["plugin unavailable"], errors_main=["plugin unavailable"])
        _, v = self.verdict([d])
        self.assertEqual(v["exit"], 1)
        self.assertIn("error answer", v["failures"][0])

    def test_pr_side_that_never_settled_fails(self):
        self.assertEqual(self.verdict([row(settled=False, settled_pr=False)])[1]["exit"], 1)
        text, v = self.verdict([row(settled=False, settled_pr=True)])  # only the base or Loki side: a warning
        self.assertEqual(v["exit"], 0)
        self.assertIn("a side did not settle", text)

    def dd_fields_6h(self, **kw):
        """The dd-fields 6h row of runs 41658646164 and 41696033829 as compare.py now writes it: 18 requests, two of them
        6h high-cardinality answers the browser could not read, identical points, 9.6 s settle on both sides."""
        base = dict(page="dd-fields", rng="6h", requests=18, series=12474, main_vs_pr="16/18", pr_vs_loki="n/a (Loki holds 1.5h)",
                    settled=False, settled_pr=True, settled_main=False, loki_compared=False, points_main=172131, points_pr=172131,
                    points_loki=70875, unreadable_main=2, unreadable_pr=2, unreadable_both=2,
                    unreadable_why=["No resource with given identifier found"],
                    main_pr_nondet=["query ('sum by (span_id) (count_over_time({service_name=\"otel-collector\"} | span_id!=\"\"): "
                                    "capture body unreadable"])
        base.update(kw)
        return row(**base)

    def test_unreadable_on_both_sides_is_a_warning_row_the_gate_passes(self):
        text, v = comment.render([self.dd_fields_6h()], {}, plan(("dd-fields", "6h")), META, ARGS)
        self.assertEqual(v["exit"], 0)
        self.assertEqual(v["failures"], [])
        self.assertEqual(v["warnings"], 1)
        self.assertIn("unavailable to the capture on both sides", text)
        self.assertIn("No resource with given identifier found", text)

    def test_the_old_row_of_those_runs_failed_and_a_pr_only_loss_still_fails(self):
        # compare.json before this change: the row carries no per-side evidence, the PR side is unsettled -> fail
        _, v = comment.render([self.dd_fields_6h(settled_pr=False, settled_main=None, unreadable_both=0)], {},
                              plan(("dd-fields", "6h")), META, ARGS)
        self.assertEqual(v["exit"], 1)
        self.assertEqual(v["failures"], ["dd-fields 6h: the PR side never settled"])
        # a body the base read and the PR did not: compare.py leaves settled_pr false and unreadable_both below the PR's count
        _, v = comment.render([self.dd_fields_6h(settled_pr=False, settled_main=True, unreadable_main=1, unreadable_both=1)], {},
                              plan(("dd-fields", "6h")), META, ARGS)
        self.assertEqual(v["exit"], 1)

    def test_neither_side_settling_with_the_same_data_warns_and_one_side_alone_fails(self):
        both = self.dd_fields_6h(settled_pr=False, settled_main=False, unreadable_both=0, unreadable_main=0, unreadable_pr=0)
        text, v = comment.render([both], {}, plan(("dd-fields", "6h")), META, ARGS)
        self.assertEqual(v["exit"], 0)
        self.assertIn("neither side settled, with the same data on both", text)
        # the base settled, the PR did not
        _, v = comment.render([self.dd_fields_6h(settled_pr=False, settled_main=True, unreadable_both=0)], {},
                              plan(("dd-fields", "6h")), META, ARGS)
        self.assertEqual(v["exit"], 1)
        # neither settled, but the data differs (points or a gated difference)
        for kw in ({"points_pr": 5}, {"main_pr_diffs": ["query x: value differs"]}):
            _, v = comment.render([self.dd_fields_6h(settled_pr=False, settled_main=False, unreadable_both=0, **kw)], {},
                                  plan(("dd-fields", "6h")), META, ARGS)
            self.assertEqual(v["exit"], 1, kw)

    def test_difference_that_flipped_on_recapture_fails(self):
        meta = {**META, "flipped": ["explore-a 1h"]}
        text, v = comment.render([row()], {}, plan(("explore-a", "1h")), meta, ARGS)
        self.assertEqual(v["exit"], 1)
        self.assertIn("non-deterministic", text)

    def test_delayed_first_pass_request_that_matches_on_recapture_warns(self):
        meta = {**META, "late_requests": ["explore-a 1h"]}
        text, v = comment.render([row()], {}, plan(("explore-a", "1h")), meta, ARGS)
        self.assertEqual(v["exit"], 0)
        self.assertIn("delayed request", text)

    def test_missing_loki_capture_warns_explicitly(self):
        text, v = self.verdict([row(loki_compared=False, loki_missing=True)])
        self.assertEqual(v["exit"], 0)
        self.assertIn("Loki was not captured", text)
        self.assertIn("not captured", text.split("| explore-a")[1])

    def test_pr_derived_text_cannot_inject_markup(self):
        evil = "x [click](http://evil.test) <img src=x onerror=1> @team |\n# h `c` *b* ![i](u)"
        d = row(page="explore-a", main_pr_diffs=[evil], loki_compared=False,
                ui_pr={"noData": 0, "banners": [evil], "panelErrors": 0})
        text, _ = self.verdict([d])
        for bad in ("](http://evil.test)", "<img", "@team", "![i]"):
            self.assertNotIn(bad, text.replace("\\" + bad, ""), bad)
        self.assertEqual(re.findall(r"(?<!\\)[<\[@]", text.split("| explore-a")[1].split("Gate:")[0]), [])  # table: every one escaped
        self.assertEqual(comment.esc("a|b\nc"), "a\\|b c")
        self.assertEqual(comment.esc_html('<a href="x">&'), "&lt;a href=&quot;x&quot;&gt;&amp;")

    def test_unsafe_names_get_no_image(self):
        self.assertEqual(comment.image(ARGS, "../x", META), "")

    def test_panel_empty_on_pr_only_fails_but_empty_on_both_does_not(self):
        self.assertEqual(self.verdict([row(points_pr=0)])[1]["exit"], 1)
        text, v = self.verdict([row(points_main=0, points_pr=0)])
        self.assertEqual(v["exit"], 0)
        self.assertIn("no data on either side", text)

    def test_ui_problems_only_count_when_the_base_lacks_them(self):
        err = {"noData": 0, "banners": ["Plugin unavailable"], "panelErrors": 1}
        self.assertEqual(self.verdict([row(ui_pr=err)])[1]["exit"], 1)
        self.assertEqual(self.verdict([row(ui_pr=err, ui_main=err)])[1]["exit"], 0)  # pre-existing on both
        self.assertEqual(self.verdict([row(ui_pr={"noData": 2, "banners": [], "panelErrors": 0})])[1]["exit"], 1)

    def test_loki_differences_the_base_has_too_only_inform(self):
        text, v = self.verdict([row(loki_diffs=["query a: x"], loki_main_n=1, loki_new=[])])
        self.assertEqual(v["exit"], 0)
        self.assertIn("1 difference(s), 1 on base too", text)

    def test_explained_and_history_dependent_loki_differences_are_noted_not_counted(self):
        text, v = self.verdict([row(loki_explained=["resource x: by design -- explained: y"], loki_nondet=["resource patterns: z"])])
        self.assertEqual(v["exit"], 0)
        self.assertIn("identical (1 explained, 1 history-dependent)", text)

    def test_pixel_diff_only_warns(self):
        text, v = self.verdict([row()], {"explore-a-1h": 0.2})
        self.assertEqual(v["exit"], 0)
        self.assertEqual(v["warnings"], 1)
        self.assertIn("passed with warnings", text)
        self.assertIn("<details open>", text)  # not clean: its montage is embedded

    def test_missing_capture_is_incomplete(self):
        text, v = comment.render([row()], {}, plan(("explore-a", "1h"), ("explore-b", "1h")), META, ARGS)
        self.assertEqual(v["exit"], 3)
        self.assertIn("did not complete", text)

    def test_images_only_for_unclean_rows_and_core_block(self):
        rows = [row("core-a", "1h"), row("det-b", "15m"), row("det-b", "1h", main_pr_diffs=["d"])]
        p = plan(("core-a", "1h"), ("det-b", "15m"), ("det-b", "1h"), core=("core-a",))
        text, _ = comment.render(rows, {}, p, META, ARGS)
        self.assertEqual(text.count("![core-a-1h]"), 1)  # the collapsed core block
        self.assertEqual(text.count("![det-b-1h]"), 1)   # the failing row
        self.assertNotIn("![det-b-15m]", text)           # clean detailed row: linked, not embedded
        self.assertIn("pr-visuals/pr-7", text)

    def test_branch_comment_links_full_artifact_for_unpublished_clean_rows(self):
        a = argparse.Namespace(**{**vars(ARGS), "artifact_url": "https://example.test/artifact/9"})
        text, _ = comment.render([row("det-a", "1h")], {}, plan(("det-a", "1h")), META, a)
        self.assertNotIn("![det-a-1h]", text)
        self.assertIn("Full montage set: [artifact](https://example.test/artifact/9)", text)

    def test_core_entry_at_other_ranges_is_detailed_and_live_pixels_do_not_warn(self):
        rows = [row("core-a", "1h"), row("core-a", "6h"), row("tail", "live")]
        p = plan(("core-a", "1h"), ("core-a", "6h"), ("tail", "live"), core=("core-a",))
        text, v = comment.render(rows, {"tail-live": 0.5}, p, META, ARGS)
        self.assertEqual(v["warnings"], 0)
        self.assertIn("| core-a | 1h | core |", text)
        self.assertIn("| core-a | 6h | detailed |", text)

    def test_fork_mode_is_text_only(self):
        a = argparse.Namespace(**{**vars(ARGS), "mode": "artifact", "artifact_url": "https://example.test/artifact/9"})
        text, v = comment.render([row(main_pr_diffs=["d"])], {}, plan(("explore-a", "1h")), META, a)
        self.assertNotIn("![", text)
        self.assertIn("[artifact](https://example.test/artifact/9)", text)
        self.assertEqual(v["exit"], 1)

    def test_skipped_and_errored(self):
        text, v = comment.skipped(ARGS, META)
        self.assertIn("skipped", text)
        self.assertEqual(v["exit"], 0)
        text, v = comment.errored(ARGS, META, "RuntimeError: boom")
        self.assertEqual(v["exit"], 3)
        self.assertIn("boom", text)

    def test_ui_problems(self):
        self.assertEqual(comment.ui_problems({}, {}), [])
        found = comment.ui_problems({"noData": 1}, {"noData": 3, "banners": ["Failed to load x"], "panelErrors": 1})
        self.assertEqual(len(found), 3)

    def test_ui_problems_name_the_error_behind_a_banner(self):
        details = "Details\nTypeError: Cannot read properties of undefined (reading 'defaults')\n    at a (x.js:2:1)"
        found = comment.ui_problems({}, {"banners": ["Plugin failed to load"], "details": details})
        self.assertEqual(found, ["error banner only on the PR: Plugin failed to load " +
                                 "(TypeError: Cannot read properties of undefined (reading 'defaults'))"])
        self.assertEqual(comment.ui_problems({}, {"banners": ["Plugin failed to load"]}),
                         ["error banner only on the PR: Plugin failed to load"])


if __name__ == "__main__":
    unittest.main()


class RangeOrderTest(unittest.TestCase):
    def test_header_names_actual_long_ranges_and_reused_stack(self):
        selected = plan(("explore-a", "12h"), ("explore-a", "18h"), ("explore-a", "24h"), ("explore-a", "48h"))
        text = "\n".join(comment.header("", "passed", ARGS, {**META, "stack_reused": True}, selected))
        self.assertIn("existing stack with retained data", text)
        self.assertIn("12h, 18h, 24h, 48h", text)
        self.assertNotIn("stay out of PR runs", text)

    def test_every_spec_range_has_an_order(self):
        # A scene captured at a range the spec defines (5m for a short Explore panel) must sort and render.
        with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "spec.json"), encoding="utf-8") as f:
            spec = json.load(f)
        self.assertEqual(sorted(set(spec["ranges"]) - set(comment.ORDER)), [])
        self.assertEqual(sorted(comment.ORDER, key=comment.ORDER.get), ["5m", "15m", "1h", "6h", "12h", "18h", "24h", "48h", "7d", "live"])

    def test_a_5m_row_renders(self):
        rows = [row(page="explore-a", rng="5m"), row(page="explore-a", rng="1h")]
        items, verdict = comment.evaluate(rows, {}, plan(("explore-a", "5m"), ("explore-a", "1h")))
        self.assertEqual([i["row"]["range"] for i in items], ["5m", "1h"])

    def test_base_renderer_orders_long_ranges_from_the_capture_plan(self):
        # The publisher renders a PR's captures with the base branch's code and spec.
        ranges = ["6h", "12h", "18h", "24h", "48h", "7d"]
        rows = [row(rng=r) for r in reversed(ranges)]
        selected = plan(*[(r["page"], r["range"]) for r in rows])
        text, verdict = comment.render(rows, {}, selected, META, argparse.Namespace(**vars(ARGS)))
        self.assertEqual(verdict["exit"], 0)
        self.assertIn("6 capture(s) at 6h, 12h, 18h, 24h, 48h, 7d.", text)
        self.assertEqual([line.split("|")[2].strip() for line in text.splitlines() if "| detailed |" in line], ranges)
