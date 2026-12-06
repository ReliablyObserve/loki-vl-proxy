"""Unit tests for bench/ab/selection.py (python3 -m unittest discover -s bench/ab/tests)."""
import os
import sys
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import selection  # noqa: E402

SPEC = {
    "ranges": {"1h": [3600, 5]},
    "sets": {
        "control": {"ranges": ["1h"], "shapes": [
            {"name": "logs plain", "query": "{a=\"b\"}", "covers": ["loki_api_v1_query_range"], "smoke": True},
            {"name": "json volume", "query": "x", "covers": ["parser-json", "loki_api_v1_query_range"]},
            {"name": "rate", "query": "y", "covers": ["range_function-rate"]},
        ]},
        "feature": {"ranges": ["1h"], "shapes": [
            {"name": "A, with comma", "query": "z", "covers": ["semantics/case-a", "loki_api_v1_query_range"]},
        ]},
    },
}
ITEMS = {
    "loki_api_v1_query_range": ({"internal/proxy/proxy.go"}, set()),
    "parser-json": ({"internal/proxy/ordered_json_metric.go", "internal/translator/translator.go"}, set()),
    "range_function-rate": ({"internal/proxy/metric_agg.go"}, set()),
    # A case names no code; it proves a behaviour that does.
    "semantics/case-a": (set(), {"behaviour-b", "loki_api_v1_query_range"}),
    "behaviour-b": ({"internal/proxy/ordered_json_metric.go"}, set()),
}

LEVEL_SETS = ("level-filter", "level-filter-stored")


def pick(files):
    return selection.select(files, spec=SPEC, items=ITEMS)


class SelectTest(unittest.TestCase):
    def test_ast_change_requires_targeted_multi_range_runtime_proof(self):
        import copy
        spec = copy.deepcopy(SPEC)
        spec["ranges"]["6h"] = [21600, 30]
        spec["sets"]["control"]["ranges"].append("6h")
        items = dict(ITEMS, **{"parser-json": ({"internal/queryplan/lower/json.go"}, set())})
        result = selection.select(["internal/queryplan/lower/json.go"], spec=spec, items=items)
        proof = result["runtime_proof"]
        self.assertTrue(proof["required"])
        self.assertEqual(proof["ranges"], ["1h", "6h"])
        self.assertEqual(proof["targeted"]["internal/queryplan/lower/json.go"], ["control/json volume"])
        self.assertEqual(selection.runtime_proof_problems(result), [])
        all_shapes = selection.select_all(spec=spec, files=["internal/queryplan/lower/json.go"], items=items)
        self.assertEqual(all_shapes["runtime_proof"]["targeted"], proof["targeted"])
        self.assertEqual(proof["cells"]["control/json volume"], ["1h", "6h"])

    def test_real_proxy_and_ast_builder_paths_require_runtime_proof(self):
        for path in ("internal/proxy/query_lowering.go", "internal/proxy/query_plan.go",
                     "internal/translator/ast_translate.go"):
            self.assertTrue(selection.runtime_proof_path(path), path)

    def test_unmapped_ast_change_cannot_pass_with_controls_alone(self):
        result = pick(["internal/logql/new_stage.go"])
        self.assertTrue(result["run"])
        self.assertIn("internal/logql/new_stage.go", result["runtime_proof"]["unmapped"])
        self.assertTrue(selection.runtime_proof_problems(result))

    def test_test_only_ast_change_does_not_require_heavy_runtime_proof(self):
        result = pick(["internal/logql/parser_test.go", ".github/workflows/ci.yaml"])
        self.assertFalse(result["run"])
        self.assertFalse(result.get("runtime_proof", {}).get("required", False))

    def test_docs_ci_tests_chart_select_nothing(self):
        result = pick(["docs/a.md", ".github/workflows/ci.yaml", "internal/proxy/x_test.go",
                       "charts/loki-vl-proxy/values.yaml", "conformance/registry/cases/x.yaml", "CHANGELOG.md",
                       "Dockerfile", "bench/ab/results/2026-09-24-x.json"])
        self.assertFalse(result["run"])
        self.assertEqual(result["sets"], {})
        self.assertEqual(len(result["ignored"]), 8)

    def test_code_file_selects_shapes_through_registry_and_one_hop(self):
        result = pick(["internal/proxy/ordered_json_metric.go"])
        self.assertTrue(result["run"])
        self.assertEqual(result["sets"]["feature"], ["A, with comma"])  # via case -> behaviour
        self.assertIn("json volume", result["sets"]["control"])
        self.assertIn("logs plain", result["sets"]["control"])  # smoke always rides along
        self.assertNotIn("rate", result["sets"]["control"])
        self.assertIn("internal/proxy/ordered_json_metric.go", result["why"]["feature/A, with comma"])

    def test_endpoint_handler_selects_only_smoke(self):
        result = pick(["internal/proxy/proxy.go"])
        self.assertEqual(result["sets"], {"control": ["logs plain"]})
        self.assertIn("internal/proxy/proxy.go (endpoint handler)", result["why"]["control/logs plain"])

    def test_unmapped_code_file_runs_smoke(self):
        result = pick(["internal/cache/cache.go"])
        self.assertEqual(result["sets"], {"control": ["logs plain"]})

    def test_runtime_files_select_whole_control_set(self):
        for path in ("cmd/proxy/main.go", "go.mod", "go.sum"):
            result = pick([path])
            self.assertEqual(result["sets"], {"control": ["logs plain", "json volume", "rate"]}, path)

    def test_harness_change_skips_smoke(self):
        for path in ("bench/ab/perf_matrix.py", "test/e2e-compat/log-generator.py", ".github/workflows/perf-ab.yaml"):
            self.assertFalse(pick([path])["run"], path)

    def test_bench_tests_are_not_harness(self):
        self.assertFalse(pick(["bench/ab/tests/test_selection.py"])["run"])

    def test_link_tokens_inline_and_block(self):
        text = "id: x\nproves:\n  - a-b\n  - c/d  # note\ntitle: t\ncovers:\n  endpoints: [e1, e2]\n  logql: []\nwhy: |\n  - not-a-link\n"
        self.assertEqual(selection.link_tokens(text), {"a-b", "c/d", "e1", "e2"})


class CheckTest(unittest.TestCase):
    def test_mixed_parser_runtime_queries_are_owned_by_quality_matrix(self):
        matrix = json.loads(selection.read("test/e2e-compat/query-semantics-matrix.json"))
        cases = {c["id"]: c for c in matrix["cases"]}
        raw = json.loads(selection.read(selection.SHAPES))
        loaded = selection.load_shapes()
        for raw_shape, resolved in zip(raw["sets"]["mixed-parser-metrics"]["shapes"],
                                       loaded["sets"]["mixed-parser-metrics"]["shapes"]):
            self.assertNotIn("query", raw_shape)
            self.assertEqual(resolved["query"], cases[raw_shape["case_id"]]["query"])
        result = selection.select(["internal/queryplan/resolve.go"])
        self.assertEqual(selection.runtime_proof_problems(result), [])
        self.assertIn("mixed-parser-metrics", result["sets"])

    def test_matrix_reference_rejects_unknown_or_duplicate_query(self):
        for entry in ({"case_id": "does-not-exist"},
                      {"case_id": "mixed_parser_explicit_group", "query": "other"}):
            with self.assertRaises(ValueError):
                selection.resolve_case_queries([entry])


    def test_unreachable_non_control_shape_fails(self):
        spec = {"ranges": SPEC["ranges"], "sets": {
            "control": SPEC["sets"]["control"],
            "feature": {"ranges": ["1h"], "shapes": [{"name": "orphan", "query": "q", "covers": ["loki_api_v1_query_range"]}]},
        }}
        problems = selection.check(spec, ITEMS)
        self.assertEqual(len(problems), 1)
        self.assertIn("feature/orphan", problems[0])

    def test_smoke_required_and_only_in_control(self):
        spec = {"ranges": SPEC["ranges"], "sets": {
            "control": {"ranges": ["1h"], "shapes": [{"name": "c", "query": "q", "covers": ["parser-json"]}]},
            "feature": {"ranges": ["1h"], "shapes": [{"name": "f", "query": "q", "covers": ["parser-json"], "smoke": True}]},
        }}
        problems = selection.check(spec, ITEMS)
        self.assertEqual(len(problems), 2)

    def test_repository_shapes_are_reachable(self):
        self.assertEqual(selection.check(), [])

    def test_repository_json_metric_change_selects_json_sets(self):
        result = selection.select(["internal/proxy/ordered_json_metric.go"])
        self.assertIn("json-filter-pushdown", result["sets"])
        self.assertTrue(any(s.get("smoke") for s in selection.load_shapes()["sets"]["control"]["shapes"]))

    def test_repository_level_code_selects_level_filter_sets(self):
        # Every non-test file that derives, filters or exposes the level must run the level-filter sets, so a PR
        # touching it is measured on the level filters Explore and Drilldown send (bench/ab/shapes.json).
        for path in ("internal/proxy/detected_level.go", "internal/proxy/detected_level_presence.go",
                     "internal/translator/detected_level_logsql.go", "internal/proxy/stream_processing.go"):
            sets = selection.select([path])["sets"]
            for name in LEVEL_SETS:
                self.assertIn(name, sets, f"{path} does not select {name}")
        self.assertIn("level-filter", selection.select(["internal/proxy/ordered_json_metric.go"])["sets"])

    def test_level_filter_sets_are_seed_specific(self):
        # The default seed stores a level label on every stream; --no-level-label leaves the level in the line only.
        # The per-PR smoke and the weekly run seed only the default stack, and an empty answer on both sides compares
        # as "same", so every set selected automatically must answer with data there. level-filter must also answer
        # on the line-only seed, so it carries neither the stream label forms nor detected_level="unknown" alone.
        sets = selection.load_shapes()["sets"]
        for name in LEVEL_SETS:
            names = [s["name"] for s in sets[name]["shapes"]]
            self.assertEqual(len(names), len(set(names)), name)
        for shape in sets["level-filter"]["shapes"]:
            self.assertNotRegex(shape["query"], r"\} \| level(=|=~|!=)", shape["name"])  # stream label: empty on the line-only seed
            self.assertNotIn('detected_level="unknown"', shape["query"], shape["name"])  # empty on the stored seed
            self.assertNotRegex(shape["query"], r"(?<![_a-z])level_extracted", shape["name"])  # empty on the line-only seed
        self.assertNotIn("level-filter-body-only", sets)  # would run empty in CI and the weekly run


class HistoricalCaseTest(unittest.TestCase):
    def test_each_revision_resolves_its_own_query_and_unknown_case_fails_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            def git(*args):
                return subprocess.run(["git", "-c", "user.name=Fixture", "-c", "user.email=fixture@example.test",
                                       "-c", "commit.gpgsign=false", *args], cwd=root, check=True,
                                      capture_output=True, text=True).stdout.strip()
            git("init")
            matrix = root / "test/e2e-compat/query-semantics-matrix.json"
            shapes = root / selection.SHAPES
            matrix.parent.mkdir(parents=True)
            shapes.parent.mkdir(parents=True)
            raw = {"ranges": {}, "sets": {"mixed": {"shapes": [{"name": "one", "case_id": "one"}]}}}
            shapes.write_text(json.dumps(raw))
            def commit(query):
                matrix.write_text(json.dumps({"cases": [{"id": "one", "query": query,
                    "endpoint": "query_range", "expectation": "success"}]}))
                git("add", ".")
                git("commit", "-m", query)
                return git("rev-parse", "HEAD")
            old = commit('{app="old"}')
            new = commit('{app="new"}')
            matrix.write_text(json.dumps({"cases": []}))
            with mock.patch.object(selection, "ROOT", directory):
                self.assertEqual(selection.shapes_at(old)["mixed"]["shapes"][0]["query"], '{app="old"}')
                self.assertEqual(selection.shapes_at(new)["mixed"]["shapes"][0]["query"], '{app="new"}')
                self.assertEqual(selection.changed_shapes(old, head=new), [("mixed", "one")])
                git("add", ".")
                git("commit", "-m", "missing case")
                with self.assertRaises(ValueError):
                    selection.shapes_at("HEAD")
                with self.assertRaises(subprocess.CalledProcessError):
                    selection.shapes_at("not-a-revision")


LABEL_BROWSER = ("explore labels (label browser)", "explore labels with selector", "refresh labels (label browser)",
                 "refresh labels with selector")


class RangeCellsTest(unittest.TestCase):
    """Shapes with their own ranges are measured at them in an ordinary pull request run; the others at 1h."""

    def spec(self):
        import copy
        spec = copy.deepcopy(SPEC)
        spec["ranges"].update({"6h": [21600, 10], "24h": [86400, 60], "7d": [604800, 600]})
        spec["sets"]["feature"]["ranges"] = ["1h", "6h", "24h", "7d"]
        spec["sets"]["feature"]["shapes"].append({"name": "own", "query": "w", "ranges": ["1h", "24h"],
                                                  "covers": ["semantics/case-a"]})
        return spec

    def test_a_shape_with_its_own_ranges_gets_cells_and_the_others_none(self):
        result = selection.select(["internal/proxy/ordered_json_metric.go"], spec=self.spec(), items=ITEMS)
        self.assertNotIn("runtime_proof", result)
        self.assertEqual(result["cells"], {"feature/own": ["1h", "24h"]})
        self.assertEqual(selection.cells_of(result), {"feature/own": ["1h", "24h"]})

    def test_no_cells_when_no_selected_shape_has_its_own_ranges(self):
        result = selection.select(["internal/proxy/metric_agg.go"], spec=self.spec(), items=ITEMS)
        self.assertNotIn("cells", result)
        self.assertEqual(selection.cells_of(result), {})

    def test_a_required_runtime_proof_keeps_its_own_cells(self):
        spec = self.spec()
        items = dict(ITEMS, **{"behaviour-b": ({"internal/queryplan/lower/json.go"}, set())})
        result = selection.select(["internal/queryplan/lower/json.go"], spec=spec, items=items)
        self.assertNotIn("cells", result)
        self.assertEqual(selection.cells_of(result), result["runtime_proof"]["cells"])
        self.assertEqual(result["runtime_proof"]["cells"]["feature/own"], ["1h", "24h"])

    def test_check_holds_own_ranges_to_the_set_and_48h(self):
        spec = self.spec()
        self.assertEqual(selection.check(spec, ITEMS), [])
        for bad in (["7d"], ["3h"], [], "24h"):
            spec["sets"]["feature"]["shapes"][-1]["ranges"] = bad
            problems = selection.check(spec, ITEMS)
            self.assertEqual(len(problems), 1, bad)
            self.assertIn("feature/own ranges", problems[0])

    def test_repository_label_and_cache_changes_measure_the_label_browser_at_24h(self):
        for path in ("internal/proxy/metadata_inventory.go", "internal/proxy/label_handlers.go",
                     "internal/proxy/label_metadata.go", "internal/cache/cache.go"):
            result = selection.select([path])
            self.assertNotIn("runtime_proof", result, path)
            cells = dict(result["cells"])
            # The wide-metadata set (the landing volumes WM1 and WM3, the index stats hint WM2, the label tab
            # volume WM4) measures volume and index stats code at its shapes' own ranges, beside the label browser.
            wide = {k: cells.pop(k) for k in list(cells) if k.startswith("wide-metadata/")}
            self.assertEqual(cells, {f"metadata-inventory/{n}": ["1h", "6h", "24h"] for n in LABEL_BROWSER}, path)
            for name, ranges in wide.items():
                self.assertIn(name, {"wide-metadata/WM1 landing volume of every service": ["3h", "24h"],
                                     "wide-metadata/WM2 index stats of an environment": ["1h", "6h"],
                                     "wide-metadata/WM3 landing volume by a primary label": ["1h", "3h", "6h", "24h"],
                                     "wide-metadata/WM4 landing label tab volume": ["1h", "6h"]}, path)
                self.assertEqual(ranges, {"wide-metadata/WM1 landing volume of every service": ["3h", "24h"],
                                          "wide-metadata/WM2 index stats of an environment": ["1h", "6h"],
                                          "wide-metadata/WM3 landing volume by a primary label": ["1h", "3h", "6h", "24h"],
                                          "wide-metadata/WM4 landing label tab volume": ["1h", "6h"]}[name], path)

    def test_repository_other_shapes_keep_1h(self):
        # A broad change selects many sets; only the label browser shapes and the nested spelling
        # guard shape (1 h and 6 h, where its race against the raw rows shows) carry their own ranges.
        nested = "json-filter-pushdown/M explore volume, json filter on a label with a nested spelling"
        result = selection.select(["internal/proxy/ordered_json_metric.go"])
        self.assertGreater(len(result["sets"]), 10)
        self.assertEqual(set(result["cells"]), {f"metadata-inventory/{n}" for n in LABEL_BROWSER} | {nested})
        self.assertEqual(result["cells"][nested], ["1h", "6h"])


if __name__ == "__main__":
    unittest.main()
