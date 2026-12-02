"""Unit tests for bench/visual/plan.py (python3 -m unittest discover -s bench/visual/tests)."""
import json
import os
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import plan  # noqa: E402

SPEC = {
    "ranges": {"15m": 900, "1h": 3600, "6h": 21600, "live": 300},
    "ci_ranges": ["15m", "1h", "6h"],
    "core_range": "1h",
    "pages": [
        {"id": "core-logs", "kind": "explore", "core": True, "covers": ["loki_api_v1_query_range"]},
        {"id": "json-volume", "kind": "explore", "covers": ["parser-json", "loki_api_v1_query_range"]},
        {"id": "fix-page", "kind": "explore", "covers": ["case-only"], "fixes": ["semantics/case-a"]},
        {"id": "fix-page-2", "kind": "explore", "covers": ["case-only"], "fixes": ["semantics/case-a", "semantics/case-b"]},
        {"id": "labels", "kind": "label-browser", "covers": ["loki_api_v1_labels"]},
        {"id": "tail", "kind": "tail", "covers": ["loki_api_v1_tail"]},
    ],
}
ITEMS = {
    "loki_api_v1_query_range": ({"internal/proxy/proxy.go"}, set()),
    "loki_api_v1_labels": ({"internal/proxy/label_handlers.go"}, set()),
    "loki_api_v1_tail": ({"internal/proxy/tail.go"}, set()),
    "parser-json": ({"internal/proxy/ordered_json_metric.go"}, set()),
    "case-only": ({"internal/proxy/case_only.go"}, set()),
}


GAPS = {
    "semantics/case-a": {"status": "fixed", "impact": "explore-visible"},
    "semantics/case-b": {"status": "fixed", "impact": "drilldown-visible"},
    "semantics/case-c": {"status": "fixed", "impact": "explore-visible", "visual": "none", "visual_reason": "api-only"},
}


def run(files, **kw):
    return plan.plan(files, spec=SPEC, items=ITEMS, **kw)


class PlanTest(unittest.TestCase):
    def test_historical_scene_reads_its_matrix_at_the_same_revision(self):
        from unittest import mock
        catalog = {"pages": [{"id": "mixed", "kind": "explore", "case_id": "one"}]}
        def at(ref, path):
            if path == plan.SPEC:
                return json.dumps(catalog)
            return json.dumps({"cases": [{"id": "one", "query": ref, "endpoint": "query_range",
                                          "expectation": "success"}]})
        with mock.patch.object(plan.ab, "read_at", side_effect=at):
            old, new = plan.spec_at("old"), plan.spec_at("new")
            self.assertEqual(old["pages"][0]["query"], "old")
            self.assertEqual(new["pages"][0]["query"], "new")
            self.assertEqual(plan.changed_entries(new, "new"), [])
            self.assertEqual(plan.changed_entries(new, "old"), ["mixed"])
        with mock.patch.object(plan.ab, "read_at", side_effect=lambda ref, path:
                               json.dumps(catalog) if path == plan.SPEC else '{"cases": []}'):
            with self.assertRaises(ValueError):
                plan.spec_at("missing-case")

    def test_mixed_parser_scene_uses_quality_matrix_and_proves_typed_admission(self):
        spec = plan.load_spec()
        with open(os.path.join(plan.ab.ROOT, plan.SPEC)) as handle:
            raw = json.load(handle)
        for page in raw["pages"]:
            if page.get("case_id", "").startswith("mixed_parser_"):
                self.assertNotIn("query", page)
                resolved = next(p for p in spec["pages"] if p["id"] == page["id"])
                self.assertIn("| json", resolved["query"])
                self.assertIn("| logfmt", resolved["query"])
        out = plan.plan(["internal/queryplan/resolve.go"])
        self.assertEqual(plan.runtime_proof_problems(out), [])
        self.assertIn("explore-mixed-parser-explicit-count", out["entries"])
        self.assertIn("explore-mixed-parser-reverse-count", out["entries"])

    def test_ast_targeted_proof_survives_capture_budget(self):
        items = dict(ITEMS, **{"parser-json": ({"internal/queryplan/lower/json.go"}, set())})
        out = plan.plan(["internal/queryplan/lower/json.go"], spec=SPEC, items=items, max_captures=1)
        self.assertIn("runtime_proof", out)
        self.assertTrue(out["runtime_proof"]["required"])
        self.assertEqual(out["entries"]["json-volume"]["ranges"], ["15m", "1h", "6h"])
        self.assertTrue(out["entries"]["json-volume"]["runtime_required"])
        self.assertNotIn("json-volume", out["trimmed"] + out["dropped"])
        self.assertEqual(plan.runtime_proof_problems(out), [])
        baseline = plan.plan_all(spec=SPEC, files=["internal/queryplan/lower/json.go"], items=items)
        self.assertEqual(baseline["runtime_proof"], out["runtime_proof"])
        self.assertTrue(baseline["entries"]["json-volume"]["runtime_required"])

    def test_ast_change_cannot_use_only_general_graphs(self):
        out = run(["internal/logql/unmapped.go"])
        self.assertIn("runtime_proof", out)
        self.assertIn("internal/logql/unmapped.go", out["runtime_proof"]["unmapped"])
        self.assertTrue(plan.runtime_proof_problems(out))

    def test_docs_ci_tests_skip_captures(self):
        out = run(["docs/testing.md", ".github/workflows/ci.yaml", "internal/proxy/x_test.go", "CHANGELOG.md"])
        self.assertFalse(out["run"])
        self.assertEqual(out["entries"], {})
        self.assertEqual(out["captures"], 0)

    def test_empty_change_set_still_runs_core(self):
        out = run([])
        self.assertTrue(out["run"])
        self.assertEqual(list(out["entries"]), ["core-logs"])

    def test_tooling_change_skips_captures(self):
        out = run(["bench/visual/compare.py"])
        self.assertFalse(out["run"])
        self.assertEqual(out["captures"], 0)

    def test_release_metadata_skips_captures(self):
        out = run(["CHANGELOG.md", "README.md", "charts/loki-vl-proxy/Chart.yaml"])
        self.assertFalse(out["run"])
        self.assertEqual(out["entries"], {})

    def test_mixed_product_and_ci_keeps_core_controls(self):
        out = run(["internal/cache/cache.go", ".github/workflows/ci.yaml"])
        self.assertTrue(out["run"])
        self.assertIn("core-logs", out["entries"])

    def test_registry_only_skips_fix_captures(self):
        out = run(["conformance/registry/cases/semantics/case-a.yaml"], cases=["semantics/case-a"], case_gaps=GAPS)
        self.assertFalse(out["run"])
        self.assertEqual(out["entries"], {})

    def test_code_selects_the_entries_that_cover_it(self):
        out = run(["internal/proxy/ordered_json_metric.go"])
        self.assertEqual(out["entries"]["json-volume"]["ranges"], ["15m", "1h", "6h"])
        self.assertEqual(out["entries"]["core-logs"]["ranges"], ["1h"])  # core stays at one range
        self.assertNotIn("labels", out["entries"])
        self.assertEqual(out["entries"]["json-volume"]["why"], ["internal/proxy/ordered_json_metric.go"])

    def test_endpoint_handler_selects_its_entries_but_query_range_does_not_select_all(self):
        self.assertIn("labels", run(["internal/proxy/label_handlers.go"])["entries"])
        out = run(["internal/proxy/proxy.go"])  # the query_range handler: every page reads it
        self.assertEqual(list(out["entries"]), ["core-logs"])

    def test_patterns_code_selects_the_patterns_page(self):
        # The real spec and registry: any change to the code that mines, joins or keeps patterns captures the
        # Drilldown patterns page (the miner and tokenizer live in postprocess.go, named in loki_api_v1_patterns).
        for f in ("internal/proxy/patterns.go", "internal/proxy/postprocess.go", "internal/proxy/patterns_persistence.go"):
            self.assertIn("dd-patterns", plan.plan([f])["entries"], f)

    def test_tail_entry_is_one_live_capture(self):
        out = run(["internal/proxy/tail.go"])
        self.assertEqual(out["entries"]["tail"]["ranges"], ["live"])
        self.assertEqual(out["captures"], 2)  # core 1h + the live pass

    def test_core_set_is_never_trimmed_and_budget_narrows_then_drops(self):
        out = run(["internal/proxy/ordered_json_metric.go", "internal/proxy/label_handlers.go"], max_captures=4)
        self.assertEqual(out["entries"]["core-logs"]["ranges"], ["1h"])
        self.assertEqual(set(out["trimmed"]), {"json-volume", "labels"})
        self.assertEqual(out["dropped"], [])
        out = run(["internal/proxy/ordered_json_metric.go", "internal/proxy/label_handlers.go"], max_captures=2)
        self.assertEqual(out["dropped"], ["labels"])
        self.assertIn("core-logs", out["entries"])

    def test_fix_proof_is_selected_first_at_all_ranges_when_a_case_changes(self):
        out = run(["internal/cache/cache.go", "conformance/registry/cases/semantics/case-a.yaml"], cases=["semantics/case-a"], case_gaps=GAPS)
        self.assertTrue(out["run"])
        self.assertEqual(list(out["entries"])[:2], ["fix-page", "fix-page-2"])
        self.assertEqual(out["entries"]["fix-page"]["ranges"], ["15m", "1h"])  # fix proof: ranges Loki holds
        self.assertEqual(out["entries"]["fix-page"]["why"], ["fix proof: semantics/case-a"])
        self.assertEqual(out["entries"]["fix-page"]["fixes"], ["semantics/case-a"])
        self.assertEqual(out["fix_cases"]["semantics/case-a"]["entries"], ["fix-page", "fix-page-2"])

    def test_partial_open_case_proof_survives_capture_budget(self):
        gaps = {"semantics/case-a": {"status": "open", "impact": "explore-visible"}}
        out = run(["internal/proxy/case_only.go", "conformance/registry/cases/semantics/case-a.yaml"],
                  cases=["semantics/case-a"], case_gaps=gaps, max_captures=1)
        self.assertEqual(out["fix_cases"]["semantics/case-a"]["status"], "open")
        self.assertIn("fix-page", out["entries"])
        self.assertNotIn("fix-page", out["dropped"])
        self.assertEqual(out["entries"]["fix-page"]["why"][-1], "fix proof: semantics/case-a")

    def test_untouched_cases_are_not_selected(self):
        out = run(["internal/cache/cache.go", "conformance/registry/cases/semantics/case-b.yaml"], cases=["semantics/case-b"], case_gaps=GAPS)
        self.assertEqual(list(out["entries"]), ["fix-page-2", "core-logs"])  # fix proof first, then the core set
        self.assertNotIn("fix-page", out["entries"])
        out = run(["internal/proxy/ordered_json_metric.go"])  # code change, no case: pages are selected by code only
        self.assertEqual(out["fix_cases"], {})
        self.assertNotIn("fix-proof", " ".join(w for e in out["entries"].values() for w in e["why"]))

    def test_fix_proof_is_never_trimmed_or_dropped(self):
        files = ["internal/proxy/ordered_json_metric.go", "internal/proxy/label_handlers.go"]
        out = run(files, cases=["semantics/case-a"], case_gaps=GAPS, max_captures=4)
        self.assertEqual(out["entries"]["fix-page"]["ranges"], ["15m", "1h"])  # fix proof: ranges Loki holds
        self.assertNotIn("fix-page", out["trimmed"])
        out = run(files, cases=["semantics/case-a"], case_gaps=GAPS, max_captures=1)
        self.assertIn("fix-page-2", out["entries"])
        self.assertNotIn("fix-page", out["dropped"])
        self.assertEqual(out["entries"]["core-logs"]["ranges"], ["1h"])

    def test_new_open_case_without_an_entry_is_not_reported(self):
        gaps = {"semantics/case-z": {"status": "open", "impact": "explore-visible"}}
        out = run(["internal/cache/cache.go", "conformance/registry/cases/semantics/case-z.yaml"], cases=["semantics/case-z"], case_gaps=gaps)
        self.assertEqual(out["fix_cases"], {})
        self.assertTrue(out["run"])
        self.assertEqual(list(out["entries"]), ["core-logs"])

    def test_exempt_or_unlisted_case_is_reported_without_entries(self):
        out = run(["internal/cache/cache.go", "conformance/registry/cases/semantics/case-c.yaml"], cases=["semantics/case-c"], case_gaps=GAPS)
        self.assertTrue(out["run"])
        self.assertEqual(list(out["entries"]), ["core-logs"])
        self.assertEqual(out["fix_cases"]["semantics/case-c"]["exempt"], "api-only")

    def test_check_resolves_covers(self):
        self.assertEqual(plan.check(SPEC, ITEMS, GAPS), [])
        bad = {**SPEC, "pages": SPEC["pages"] + [{"id": "x", "kind": "explore", "covers": ["nope"]},
                                                   {"id": "y", "kind": "explore", "covers": ["loki_api_v1_query_range"]},
                                                   {"id": "z", "kind": "explore"}]}
        problems = "\n".join(plan.check(bad, ITEMS, {}))
        self.assertIn("x covers unknown registry id nope", problems)
        self.assertIn("y covers no registry item that names code", problems)
        self.assertIn("z has no covers", problems)

    def test_check_requires_a_fix_proof_or_an_exemption(self):
        gaps = {**GAPS, "semantics/case-d": {"status": "fixed", "impact": "explore-visible"},
                "semantics/case-e": {"status": "fixed", "impact": "api-only"},
                "semantics/case-f": {"status": "open", "impact": "explore-visible"},
                "semantics/case-g": {"status": "fixed", "impact": "explore-visible", "visual": "none"}}
        problems = "\n".join(plan.check(SPEC, ITEMS, gaps))
        self.assertIn("semantics/case-d is fixed with impact explore-visible but no", problems)
        self.assertIn("semantics/case-g has `visual: none` without", problems)
        self.assertNotIn("case-a is fixed", problems)  # listed in fixes
        self.assertNotIn("case-c", problems)           # exempt with a reason
        self.assertNotIn("case-e", problems)           # api-only: nothing to see
        self.assertNotIn("case-f", problems)           # not fixed yet
        bad = {**SPEC, "pages": SPEC["pages"] + [{"id": "q", "kind": "explore", "covers": ["case-only"], "fixes": ["nope"]}]}
        self.assertIn("q fixes unknown registry case nope", "\n".join(plan.check(bad, ITEMS, GAPS)))

    def test_case_gap_reads_the_gap_block(self):
        text = ("id: x/y\ntitle: t\ngap:\n  status: fixed\n  impact: explore-visible\n  visual: none\n"
                "  visual_reason: 'it''s no panel'\n  area: a\n")
        self.assertEqual(plan.case_gap(text), {"status": "fixed", "impact": "explore-visible", "visual": "none",
                                               "visual_reason": "it's no panel"})
        self.assertEqual(plan.case_gap("id: x\n"), {})

    def test_grafana_datasource_impact_needs_a_proof_or_an_exemption(self):
        gaps = {"semantics/case-h": {"status": "fixed", "impact": "grafana-datasource"}}
        self.assertIn("case-h is fixed", "\n".join(plan.check(SPEC, ITEMS, gaps)))

    def test_fix_captures_beyond_the_budget_narrow_to_the_core_range_and_are_never_dropped(self):
        spec = {**SPEC, "pages": SPEC["pages"] + [
            {"id": f"extra-{n}", "kind": "explore", "covers": ["case-only"], "fixes": ["semantics/case-a"]} for n in range(10)]}
        out = plan.plan(["internal/cache/cache.go", "conformance/registry/cases/semantics/case-a.yaml"], spec=spec, items=ITEMS,
                        cases=["semantics/case-a"], case_gaps=GAPS, max_captures=1)
        self.assertEqual(len(out["entries"]) - 1, 12)  # every fix entry still there, plus the core set
        # a fix-only entry is captured at the ranges Loki holds (15m, 1h): 9 entries fill the 18-capture budget
        full = [p for p, e in out["entries"].items() if e.get("fixes") and e["ranges"] == ["15m", "1h"]]
        self.assertEqual(len(full), 9)
        self.assertEqual(len(out["fix_trimmed"]), 3)
        self.assertEqual(out["dropped"], [])


def git(repo, *a):
    return subprocess.run(["git", "-C", repo, *a], check=True, capture_output=True, text=True).stdout.strip()


class BaselinePlanTest(unittest.TestCase):
    def test_real_core_covers_product_changes(self):
        expected = {"explore-logs-plain", "explore-metric-plain", "dd-landing",
                    "dd-service-logs", "dd-fields", "lvl-explore-rate-errors-by-service",
                    "explore-unwrap-sum", "explore-topk-by-per-step", "explore-sum-by-over-binary"}
        for files in ([], ["internal/cache/cache.go"], ["internal/proxy/proxy.go"], ["go.mod"]):
            result = plan.plan(files, max_captures=1)
            self.assertTrue(result["run"])
            core = {page for page, entry in result["entries"].items() if entry["core"]}
            self.assertEqual(core, expected)
            self.assertTrue(all(result["entries"][page]["ranges"] == ["1h"] for page in core))
            self.assertTrue(core.isdisjoint(result["dropped"]))

    def test_pr748_fix_scenes_survive_full_and_bounded_plans(self):
        case = "semantics/proxy-accepts-operators-not-in-loki"
        expected = {"explore-748-reject-group", "explore-748-reject-label-join",
                    "explore-748-uppercase-sum", "explore-748-uppercase-topk-rate",
                    "explore-748-uppercase-json-unwrap", "explore-748-uppercase-on",
                    "explore-748-uppercase-bool", "explore-748-uppercase-offset"}
        spec = plan.load_spec()
        actual = {p["id"] for p in spec["pages"] if case in p.get("fixes", [])}
        self.assertEqual(actual, expected)
        gaps = {case: {"status": "fixed", "impact": "explore-visible"}}
        for result in (plan.plan_all(spec, cases=[case], case_gaps=gaps),
                       plan.plan(["internal/cache/cache.go", "conformance/registry/cases/semantics/proxy-accepts-operators-not-in-loki.yaml"],
                                 spec=spec, cases=[case], case_gaps=gaps, max_captures=1)):
            self.assertEqual(set(result["fix_cases"][case]["entries"]), expected)
            self.assertTrue(all(result["entries"][page]["ranges"] == ["1h"] for page in expected))
            self.assertTrue(expected.isdisjoint(result["dropped"]))

    def test_baseline_keeps_changed_case_fix_proof(self):
        got = plan.plan_all(SPEC, cases=["semantics/case-a"], case_gaps=GAPS)
        self.assertEqual(got["fix_cases"]["semantics/case-a"]["entries"], ["fix-page", "fix-page-2"])
        self.assertEqual(got["entries"]["fix-page"]["fixes"], ["semantics/case-a"])
        self.assertEqual(got["captures"], plan.plan_all(SPEC)["captures"])

    def test_mixed_rate_fix_facets_reuse_catalog_and_keep_count_runtime_controls(self):
        root = plan.ab.ROOT
        with open(os.path.join(root, "test/e2e-compat/query-semantics-matrix.json")) as handle:
            matrix = json.load(handle)
        with open(os.path.join(root, "test/e2e-compat/query-semantics-operations.json")) as handle:
            inventory = json.load(handle)
        cases = {case["id"]: case for case in matrix["cases"]}
        performance = {case["case_id"] for case in matrix["performance_cases"]}
        operations = {cid for operation in inventory["operations"] for cid in operation["cases"]}
        paths = {path["id"]: path for path in inventory["depth_paths"]}
        spec = plan.load_spec()
        pages = {page["id"]: page for page in spec["pages"]}
        registry_case = "semantics/two-parsers-keep-one"
        for direction, parser in (("explicit", "json"), ("reverse", "logfmt")):
            count_id = f"mixed_parser_{direction}_group"
            rate_id = f"mixed_parser_{direction}_rate_group"
            self.assertIn(rate_id, cases)
            rate = cases[rate_id]
            self.assertEqual(rate["query"], cases[count_id]["query"].replace("count_over_time(", "rate(", 1))
            self.assertEqual(rate["compare"], "metric_points")
            self.assertTrue(rate["require_non_empty"])
            self.assertEqual(rate["endpoint"], "query_range")
            self.assertEqual(rate["expectation"], "success")
            self.assertIn(rate_id, performance)
            self.assertIn(rate_id, operations)
            self.assertIn(rate_id, paths[f"{parser}_parser_range_function_aggregation"]["matrix_cases"])
            rate_page = pages[f"explore-mixed-parser-{direction}-rate"]
            self.assertEqual(rate_page["case_id"], rate_id)
            self.assertEqual(rate_page["query"], rate["query"])
            self.assertEqual(rate_page["fixes"], [registry_case])
            self.assertNotIn("fixes", pages[f"explore-mixed-parser-{direction}-count"])
        result = plan.plan(["internal/queryplan/resolve.go"], spec=spec,
                           cases=[registry_case], max_captures=1)
        self.assertEqual(set(result["fix_cases"][registry_case]["entries"]),
                         {"explore-mixed-parser-explicit-rate", "explore-mixed-parser-reverse-rate"})
        for direction in ("explicit", "reverse"):
            for function in ("count", "rate"):
                pid = f"explore-mixed-parser-{direction}-{function}"
                self.assertIn(pid, result["entries"])
                self.assertTrue(result["entries"][pid]["runtime_required"])
                self.assertNotIn(pid, result["dropped"])

    def test_every_page_at_its_own_ranges(self):
        got = plan.plan_all(SPEC)
        self.assertTrue(got["run"])
        self.assertTrue(got["baseline"])
        self.assertEqual(list(got["entries"]), [p["id"] for p in SPEC["pages"]])
        self.assertEqual(got["entries"]["json-volume"]["ranges"], ["15m", "1h", "6h"])
        self.assertEqual(got["entries"]["tail"]["ranges"], [plan.LIVE])

    def test_no_budget_applies(self):
        spec = {**SPEC, "pages": [{"id": f"p{i}", "kind": "explore", "covers": ["x"]} for i in range(40)]}
        got = plan.plan_all(spec)
        self.assertEqual(got["captures"], 120)  # 40 pages x 3 ranges, far above MAX_CAPTURES
        self.assertGreater(got["captures"], plan.MAX_CAPTURES)
        self.assertEqual((got["trimmed"], got["dropped"]), ([], []))

    def test_the_tail_is_one_capture(self):
        self.assertEqual(plan.plan_all(SPEC)["captures"], 5 * 3 + 1)

    def test_it_has_the_shape_the_runner_reads(self):
        normal = plan.plan(["internal/proxy/proxy.go"], spec=SPEC, items=ITEMS)
        self.assertEqual(set(normal) - set(plan.plan_all(SPEC)), set())

    def test_the_real_spec_is_planned_whole(self):
        spec = plan.load_spec()
        got = plan.plan_all()
        self.assertEqual(set(got["entries"]), {p["id"] for p in spec["pages"]})
        self.assertGreater(got["captures"], plan.MAX_CAPTURES)


class ChangedCasesTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.repo = self.tmp.name
        git(self.repo, "init", "-q", "-b", "main")
        git(self.repo, "config", "user.email", "t@example.test")
        git(self.repo, "config", "user.name", "t")
        git(self.repo, "config", "commit.gpgsign", "false")
        self.write("a/open-one", "open")
        self.write("a/fixed-one", "fixed", extra="  area: 'x'\n")
        self.write("a/rename-me", "open")
        self.write("a/delete-me", "open")
        self.commit("base")
        git(self.repo, "checkout", "-q", "-b", "pr")

    def tearDown(self):
        self.tmp.cleanup()

    def path(self, cid):
        return os.path.join(self.repo, "conformance/registry/cases", cid + ".yaml")

    def write(self, cid, status, extra=""):
        os.makedirs(os.path.dirname(self.path(cid)), exist_ok=True)
        with open(self.path(cid), "w") as f:
            f.write(f"id: {cid}\ngap:\n  status: {status}\n  impact: explore-visible\n{extra}")

    def commit(self, msg):
        git(self.repo, "add", "-A")
        git(self.repo, "commit", "-q", "-m", msg)

    def changed(self):
        return sorted(plan.changed_cases("main", "HEAD", root=self.repo))

    def scene(self, query='{app="a"}', fixes=None):
        path = os.path.join(self.repo, "bench/visual/spec.json")
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w") as handle:
            json.dump({"pages": [{"id": "proof", "kind": "explore", "query": query,
                                 "fixes": fixes if fixes is not None else ["a/open-one"]}]}, handle)

    def inherit_scene(self):
        self.scene()
        self.commit("existing scene")
        git(self.repo, "branch", "-f", "main", "HEAD")

    def test_inherited_fix_claim_ignores_only_why_and_cluster_ownership(self):
        self.inherit_scene()
        self.write("a/open-one", "open", extra="  clusters:\n    - abcdef01\n")
        with open(self.path("a/open-one")) as handle:
            text = handle.read()
        with open(self.path("a/open-one"), "w") as handle:
            handle.write("why: |\n  Historical ownership evidence only.\n" + text)
        self.commit("ownership metadata")
        self.assertEqual(self.changed(), [])

    def test_inherited_fix_claim_ignores_the_perf_bound(self):
        self.inherit_scene()
        self.write("a/open-one", "open")
        with open(self.path("a/open-one"), "a") as handle:
            handle.write("perf:\n  max_ratio: 2.0\n  target_ratio: 1.0\n  modes: [cold, warm, refresh]\n"
                         "  locked: false\n  locked_since: null\n  effort_exception: null\n")
        self.commit("perf bound")
        self.assertEqual(self.changed(), [])

    def test_perf_bound_does_not_hide_other_contract_edits(self):
        self.inherit_scene()
        perf = ("perf:\n  max_ratio: 2.0\n  target_ratio: 1.0\n  modes: [cold, warm, refresh]\n"
                "  locked: false\n  locked_since: null\n  effort_exception: null\n")
        # Another field edited in the same change, and an indented perf key (not the top-level block) edited.
        for name, extra in (("request", "request: changed\n"), ("nested", "compare:\n  perf: changed\n")):
            with self.subTest(edit=name):
                self.write("a/open-one", "open")
                with open(self.path("a/open-one"), "a") as handle:
                    handle.write(extra + perf)
                self.commit(name)
                self.assertEqual(self.changed(), ["a/open-one"])

    def test_existing_fix_claim_still_requires_changed_contract_proof(self):
        self.inherit_scene()
        for field in ("request", "compare", "pending", "corpus"):
            with self.subTest(field=field):
                self.write("a/open-one", "open")
                with open(self.path("a/open-one"), "a") as handle:
                    handle.write(f"{field}: changed\n")
                self.commit(field)
                self.assertEqual(self.changed(), ["a/open-one"])

    def test_new_fix_edge_requires_proof_without_case_yaml_change(self):
        self.scene(fixes=[])
        self.commit("unclaimed scene")
        git(self.repo, "branch", "-f", "main", "HEAD")
        self.scene()
        self.commit("claim partial fix")
        self.assertEqual(self.changed(), ["a/open-one"])

    def test_changed_existing_fix_scene_requires_proof_without_case_yaml_change(self):
        self.inherit_scene()
        self.scene(query='{app="b"}')
        self.commit("different captured query")
        self.assertEqual(self.changed(), ["a/open-one"])

    def test_covers_only_scene_edit_does_not_claim_new_fix(self):
        self.inherit_scene()
        path = os.path.join(self.repo, "bench/visual/spec.json")
        with open(path) as handle:
            spec = json.load(handle)
        spec["pages"][0]["covers"] = ["another-item"]
        with open(path, "w") as handle:
            json.dump(spec, handle)
        self.commit("link another control")
        self.assertEqual(self.changed(), [])

    def test_metadata_only_case_remains_a_source_selected_regression_control(self):
        self.inherit_scene()
        self.write("a/open-one", "open", extra="  clusters: [abcdef01]\n")
        self.commit("historical ownership")
        self.assertEqual(self.changed(), [])
        result = plan.plan(["internal/proxy/case_only.go"], spec=SPEC, items=ITEMS,
                           cases=self.changed(), case_gaps=GAPS)
        self.assertIn("fix-page", result["entries"])
        self.assertNotIn("fixes", result["entries"]["fix-page"])
        self.assertEqual(result["entries"]["fix-page"]["why"], ["internal/proxy/case_only.go"])

    def test_inherited_fix_scene_resolves_typed_queries_at_each_ref(self):
        self.inherit_scene()
        scene = os.path.join(self.repo, "bench/visual/spec.json")
        matrix = os.path.join(self.repo, "test/e2e-compat/query-semantics-matrix.json")
        os.makedirs(os.path.dirname(matrix), exist_ok=True)
        with open(scene, "w") as handle:
            json.dump({"pages": [{"id": "proof", "kind": "explore", "case_id": "typed",
                                 "fixes": ["a/open-one"]}]}, handle)
        case = {"id": "typed", "endpoint": "query_range", "expectation": "success", "query": '{app="a"}'}
        with open(matrix, "w") as handle:
            json.dump({"cases": [case]}, handle)
        self.commit("typed proof")
        git(self.repo, "branch", "-f", "main", "HEAD")
        case["query"] = '{app="b"}'
        with open(matrix, "w") as handle:
            json.dump({"cases": [case]}, handle)
        self.commit("typed query changed")
        self.assertEqual(self.changed(), ["a/open-one"])
        with open(matrix, "w") as handle:
            json.dump({"cases": []}, handle)
        self.commit("invalid reference")
        with self.assertRaises(ValueError):
            self.changed()

    def test_new_case_and_open_to_fixed_trigger(self):
        self.write("a/new-one", "open")
        self.write("a/open-one", "fixed")
        self.commit("pr")
        self.assertEqual(self.changed(), ["a/new-one", "a/open-one"])

    def test_modified_open_case_with_explicit_visual_proof_triggers(self):
        self.write("a/open-one", "open", extra="  proxy: 'partially fixed'\n")
        self.commit("partial fix")
        self.assertEqual(self.changed(), [])
        self.assertEqual(plan.changed_cases("main", "HEAD", root=self.repo,
                                            proof_cases={"a/open-one"}), ["a/open-one"])

    def test_edit_of_a_fixed_case_in_another_field_and_a_delete_trigger_nothing(self):
        self.write("a/fixed-one", "fixed", extra="  area: 'changed'\n")
        os.remove(self.path("a/delete-me"))
        self.commit("pr")
        self.assertEqual(self.changed(), [])

    def test_rename_follows_the_old_path(self):
        os.rename(self.path("a/rename-me"), self.path("a/renamed"))
        self.commit("rename only")
        self.assertEqual(self.changed(), [])
        self.write("a/renamed", "fixed")
        self.commit("and fixed")
        self.assertEqual(self.changed(), ["a/renamed"])

    def test_reads_head_from_git_not_the_working_tree_and_uses_the_merge_base(self):
        git(self.repo, "checkout", "-q", "main")
        self.write("a/main-only", "open")  # main moved on after the branch point
        self.commit("main moved")
        git(self.repo, "checkout", "-q", "pr")
        self.write("a/open-one", "fixed")
        self.commit("pr")
        self.write("a/open-one", "open")  # uncommitted edit must not count
        self.assertEqual(self.changed(), ["a/open-one"])  # "main" is a branch tip, not the merge base

    def test_repository_spec_is_consistent(self):
        self.assertEqual(plan.check(), [])

    def test_repository_level_code_selects_the_level_pages_first(self):
        # The level pages (Drilldown level pill, Explore detected_level filters and volumes, keep/drop) come first among
        # the detailed entries, so the capture budget keeps the Drilldown pill pages and the main Explore forms.
        for path in ("internal/proxy/detected_level.go", "internal/proxy/detected_level_presence.go",
                     "internal/translator/detected_level_logsql.go", "internal/proxy/stream_processing.go"):
            entries = plan.plan([path])["entries"]
            for pid in ("lvl-dd-logs-pill-json", "lvl-dd-fields-pill", "lvl-dd-field-method-pill",
                        "lvl-explore-volume-dl-prefilter-json", "lvl-explore-logs-dl-eq"):
                self.assertIn(pid, entries, f"{path} does not capture {pid}")
                self.assertEqual(entries[pid]["ranges"], ["1h"])
        spec = plan.load_spec()
        pills = [p for p in spec["pages"] if p.get("levels")]
        self.assertTrue(pills and all(p["kind"] == "drilldown" and p["levels"].startswith("detected_level|=") for p in pills))


if __name__ == "__main__":
    unittest.main()


class ChangedEntriesTest(unittest.TestCase):
    """An edit that only links an entry to the registry (covers, fixes) does not re-select it at every range."""

    def test_link_only_edits_are_not_capture_changes(self):
        base = {"pages": [
            {"id": "a", "kind": "explore", "query": "{a=\"1\"}", "covers": ["x"]},
            {"id": "b", "kind": "explore", "query": "{b=\"1\"}", "covers": ["x"]},
        ]}
        head = {"pages": [
            {"id": "a", "kind": "explore", "query": "{a=\"1\"}", "covers": ["x", "y"], "fixes": ["semantics/z"]},
            {"id": "b", "kind": "explore", "query": "{b=\"2\"}", "covers": ["x"]},
            {"id": "c", "kind": "explore", "query": "{c=\"1\"}", "covers": ["x"]},
        ]}
        saved = plan.spec_at
        plan.spec_at = lambda ref: base
        try:
            self.assertEqual(plan.changed_entries(head, "base"), ["b", "c"])
        finally:
            plan.spec_at = saved
