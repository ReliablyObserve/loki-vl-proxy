"""Unit tests for pr_smoke.py: per-set windows, the confirm pass and the refresh pass."""
import contextlib
import io
import hashlib
import json
import os
import shutil
import sys
import tempfile
import unittest
import unittest.mock as mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import answers  # noqa: E402
import perf_matrix  # noqa: E402
import pr_smoke  # noqa: E402

END = 1_800_000_000


class RuntimeProofTest(unittest.TestCase):
    def test_metadata_full_original_window_gate_and_documented_facets(self):
        from copy import deepcopy
        path = os.path.join(os.path.dirname(__file__), "fixtures", "loki-metadata-protocol.json")
        with open(path) as source:
            fixture = json.load(source)
        bodies = {r["path"]: r["body"].encode() for r in fixture["responses"]}
        shapes = [s for group in pr_smoke.selection.load_shapes()["sets"].values() for s in group["shapes"] if s.get("path") and answers.metadata_endpoint(s)]
        end = fixture["end"]
        meta = {"end": end, "seed_s": 7200}
        for shape in shapes + [{"path": "/loki/api/v1/index/stats"}]:
            query = perf_matrix.shape_query(shape, 60)
            empty = "semantics/empty-label-list-omits-data" in shape.get("covers", [])
            body = fixture["empty_labels"]["body"].encode() if empty else bodies[shape["path"]]
            urls = {t: "http://"+t for t in ("base", "pr", "loki")}
            measured = {t: dict(status=200, end=end, history_start=end-3600-perf_matrix.query_lookback(query),
                response_bytes=len(body), body_sha256=hashlib.sha256(body).hexdigest(), answer_proof="answer",
                request_url=perf_matrix.request_url(urls[t], shape, query, 3600, 60, end)) for t in urls}
            replies = {t: {"reply": (200, body, .1, end, None)} for t in urls}
            proof = perf_matrix.first_window_correctness(replies, shape, "1h", query, 3600, 60, end, urls, "0", 30)
            wrapper = {"proof": proof, "measured": measured, "target_urls": urls}
            check = lambda item: pr_smoke.original_window_problems(item, shape, "1h", {"end": end}, meta)
            self.assertEqual(check(wrapper), [], shape)
            if shape["path"].endswith("volume"):
                continue
            for mutation in ("cache-present", "cache-status", "kind", "source", "body", "baseline-open", "candidate-open", "facets-null", "facet-nondict"):
                changed = deepcopy(wrapper)
                ref = changed["proof"]["reference"]
                if mutation == "cache-present": ref["cache_absent"] = False
                elif mutation == "cache-status": ref["cache_status"] = "miss"
                elif mutation == "kind": ref["reference_kind"] = "computed-query"
                elif mutation == "source": changed["target_urls"]["loki"] = "http://pr"
                elif mutation == "body": ref["body_sha256"] = "bad"
                elif mutation == "facets-null": changed["proof"]["targets"]["pr"]["facets"] = None
                elif mutation == "facet-nondict": changed["proof"]["targets"]["pr"]["facets"] = ["bad"]
                else:
                    target = "base" if mutation == "baseline-open" else "pr"
                    changed["proof"]["targets"][target].update(parity_vs_reference="differs", facets=[{"kind": "names", "detail": "missing label"}])
                self.assertEqual(bool(check(changed)), mutation != "baseline-open", (shape, mutation))
            if shape["path"] == "/loki/api/v1/labels":
                for target in ("base", "pr"):
                    actual = deepcopy(replies)
                    actual[target]["reply"] = (200, b'{"status":"success","data":["wrong"]}', .1, end, None)
                    changed = deepcopy(wrapper)
                    changed["proof"] = perf_matrix.first_window_correctness(actual, shape, "1h", query, 3600, 60, end, urls, "0", 30)
                    changed["measured"][target].update({key: changed["proof"]["targets"][target][key] for key in
                                                       ("status", "response_bytes", "body_sha256", "answer_proof")})
                    self.assertTrue(changed["proof"]["targets"][target]["facets"])
                    self.assertEqual(bool(check(changed)), target == "pr", target)
        from bench.parity import differ
        for endpoint, facet in (("index/stats", differ.facet("stats", "bytes differ", "10 vs 20", differ.DOC_INDEX_STATS_BYTES)),
                ("detected_labels", differ.facet("cardinality", "label cardinality differs", "a: 10 vs 20", differ.DOC_DETECTED_LABELS_CARDINALITY)),
                ("detected_fields", differ.facet("field", "loki-only service *_extracted", "service_name_extracted", differ.DOC_DETECTED_FIELDS_SERVICE)),
                ("index/volume", differ.facet("values", "values differ (2x)", "10 vs 20", differ.DOC_VOLUME_BYTES))):
            shape = {"path": "/loki/api/v1/"+endpoint}
            self.assertEqual(pr_smoke.report.correctness_parity(shape, [facet]), "documented")
            for mutation in ("unknown", "untagged", "wrong-detail", "open"):
                bad = dict(facet)
                if mutation == "unknown": bad["documented"] = "not-a-registry-case"
                elif mutation == "untagged": bad.pop("documented")
                elif mutation == "wrong-detail": bad["detail"] = "series missing"
                if mutation == "open":
                    with mock.patch.dict(pr_smoke.report.correctness_parity.statuses, {facet["documented"]: "open"}):
                        self.assertEqual(pr_smoke.report.correctness_parity(shape, [bad]), "differs")
                else:
                    self.assertEqual(pr_smoke.report.correctness_parity(shape, [bad]), "differs")
        # A shape that names the registry deviation its values differ by (B2: Loki splits a stream's series per
        # structured-metadata set) is documented for exactly that facet on a range query, and nothing else.
        split = differ.DOC_METADATA_SPLIT
        named = {"query": "sum(x)", "documented_values": split}
        values = differ.facet("values", "values differ (proxy lower)", "a @1: loki 3 proxy 1", split)
        self.assertEqual(pr_smoke.report.correctness_parity(named, [values]), "documented")
        self.assertEqual(pr_smoke.report.correctness_parity({"query": "sum(x)"}, [differ.facet("values", "values differ (proxy lower)", "e")]), "differs")
        self.assertEqual(pr_smoke.report.correctness_parity({"query": "sum(x)"}, [values]), "differs")
        self.assertEqual(pr_smoke.report.correctness_parity(named, [differ.facet("values", "values differ (proxy lower)", "e")]), "differs")
        self.assertEqual(pr_smoke.report.correctness_parity(named, [differ.facet("points", "timestamps differ in matched series", "e")]), "differs")
        self.assertEqual(pr_smoke.report.correctness_parity(named, [values, differ.facet("series", "different series, same count", "e")]), "differs")
        with mock.patch.dict(pr_smoke.report.correctness_parity.statuses, {split: "open"}):
            self.assertEqual(pr_smoke.report.correctness_parity(named, [values]), "differs")
        shapes = {s["name"]: s for sh in pr_smoke.selection.load_shapes()["sets"].values() for s in sh["shapes"]}
        self.assertEqual(shapes["B2 sum by over a ratio of two per-stream metrics"]["documented_values"], split)
        self.assertEqual(pr_smoke.report.correctness_parity({"path": "/loki/api/v1/patterns"},
                         [{"kind": "patterns", "detail": "different patterns", "documented": "drilldown/patterns-mined-differently"}]), "differs")

    def test_stitched_loki_reference_proves_its_pieces_cuts_and_status(self):
        self.check_stitched_loki_reference(b"timed out")

    def test_disconnected_loki_reference_has_the_same_strict_piece_and_status_checks(self):
        self.check_stitched_loki_reference(b"Remote end closed connection without response")

    def test_slow_loki_read_has_the_same_strict_stitched_reference(self):
        """F1 as a pull request's run recorded it: Loki answered 200 after 79.0 s, past its query timeout, with holes."""
        self.check_stitched_loki_reference(b"", slow=79.0)

    def check_stitched_loki_reference(self, failure, slow=None):
        """F1: unavailable whole 24h request; only its complete exact stitched answer is the reference."""
        from copy import deepcopy
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        import test_matrix_loop as loop
        spec = pr_smoke.selection.load_shapes()
        name = "F1 sum by over a ratio of two per-stream metrics, 20s step"
        shape = next(s for s in spec["sets"]["series-level-fine-step"]["shapes"] if s["name"] == name)
        fake = loop.StitchedReferenceTest()
        fake.SHAPE = shape
        raw = fake.run_matrix(fake.loki([], failure=failure, slow=slow, holes=slow is not None))
        by_target = {}
        for r in raw["rows"]:
            by_target.setdefault(r["target"], []).append(r)
        samples = pr_smoke.report.request_samples(by_target, 2, "loki", "pr")
        wrapper = pr_smoke.report.original_window(by_target, "loki", raw["target_urls"])
        meta = {"end": fake.END, "seed_s": 90000}
        check = lambda item: pr_smoke.original_window_problems(item, shape, "24h-20s", samples["loki"], meta)
        self.assertEqual(check(wrapper), [])
        ref = lambda item: item["proof"]["reference"]
        mutations = {
            "hole": lambda w: ref(w)["partitions"].pop(3),
            "overlap": lambda w: ref(w)["partitions"][3].update(end=ref(w)["partitions"][3]["end"] + 20),
            "piece-cached": lambda w: ref(w)["partitions"][3]["cache_raw"]["result"].update(entriesFound=1),
            "piece-failed": lambda w: ref(w)["partitions"][5].update(status=500),
            "piece-from-proxy": lambda w: ref(w)["partitions"][5].update(url=ref(w)["partitions"][5]["url"].replace("http://loki/", "http://pr/")),
            "piece-other-window": lambda w: ref(w)["partitions"][5].update(url=ref(w)["partitions"][6]["url"]),
            "no-whole-check": lambda w: ref(w).pop("whole_check"),
            "unknown-failure": lambda w: w["proof"]["measured_reference"].update(
                **({"signature": "ERR Connection refused"} if slow is None else {"reference_incomplete": None})),
            "whole-check-differs": lambda w: ref(w)["whole_check"].update(matches=False, facets=[{"kind": "values"}]),
            "whole-check-elsewhere": lambda w: ref(w)["whole_check"].update(start=ref(w)["partitions"][0]["start"]),
            "whole-check-cached": lambda w: ref(w)["whole_check"]["cache_raw"]["result"].update(entriesFound=1),
            "whole-check-plain": lambda w: ref(w)["whole_check"].update(actual_query=shape["query"]),
            "loki-answered": lambda w: (w["proof"]["measured_reference"].update(status=200, signature="series=1", **(
                                            {} if slow is None else {"seconds": 12.0, "reference_incomplete": None})),
                                        w["measured"]["loki"].update(status=200)),
            "joined-drops-points": lambda w: ref(w).update(signature=ref(w)["signature"].replace(" points=", " points=1")),
            "joined-extra-series": lambda w: ref(w).update(signature="series=99" + ref(w)["signature"][ref(w)["signature"].index(" points="):]),
            "summed-cache": lambda w: ref(w).update(cache={"result": {"entriesFound": 0, "entriesRequested": 1}}),
            "candidate-differs": lambda w: w["proof"]["targets"]["pr"].update(parity_vs_reference="differs", facets=[{"kind": "series"}]),
        }
        for mutation, change in mutations.items():
            changed = deepcopy(wrapper)
            change(changed)
            self.assertTrue(check(changed), mutation)
        # The cell's whole runtime proof: Loki's status stays the timeout ("0"), accepted only with every run stitched.
        sel = {"sets": {"series-level-fine-step": [name]},
               "runtime_proof": {"required": True, "cells": {f"series-level-fine-step/{name}": ["24h-20s"]}}}
        revisions = {"base": "a" * 40, "head": "b" * 40}
        cost = {"rss_max_sampled_bytes": 100, "rss_samples": 2, "cpu_samples": 2, "cpu_seconds": 0}
        repeat = dict(cost, metric_runs_expected=1, rss_runs_measured=1, cpu_runs_measured=1)
        for target in ("base", "pr"):
            samples[target]["resource_runs"] = 2
        times = dict(base=27.0, pr=27.0, loki=180.0 if slow is None else slow)
        row = dict(shape=name, range="24h-20s", status={"base": "200", "pr": "200", "loki": "0" if slow is None else "200"},
                   cold=times, p50=times,
                   response_bytes=times, parity_vs_reference="same", runtime_samples={"matrix": samples},
                   original_window_correctness={"matrix": wrapper},
                   reuse={t: {"cold": cost, "repeat": repeat} for t in ("base", "pr")})
        summaries = [dict(set="series-level-fine-step", baseline="base", candidate="pr", reference="loki", rows=[deepcopy(row)],
                          revision=revisions, profile=p) for p in pr_smoke.EXECUTION]
        meta = dict(revisions, runs=2, end=fake.END, seed_s=90000)
        self.assertEqual(pr_smoke.runtime_api_problems(summaries, sel, meta), [])
        # A proxy answer that differs from the stitched Loki answer is that difference, not a Loki status problem.
        changed = deepcopy(summaries)
        changed[0]["rows"][0]["original_window_correctness"]["matrix"]["proof"]["targets"]["pr"].update(
            parity_vs_reference="differs", facets=[{"kind": "series"}])
        problems = pr_smoke.runtime_api_problems(changed, sel, meta)
        self.assertTrue(any("original-window answer differs" in p for p in problems), problems)
        self.assertFalse(any("unusable status" in p for p in problems), problems)
        for mutation in ("one-run-not-stitched", "proof-broken"):
            changed = deepcopy(summaries)
            first = changed[0]["rows"][0]
            if mutation == "one-run-not-stitched": first["runtime_samples"]["matrix"]["loki"]["stitched"] = 1
            else: first["original_window_correctness"]["matrix"]["proof"]["reference"]["partitions"].pop()
            problems = pr_smoke.runtime_api_problems(changed, sel, meta)
            if slow is None:
                self.assertTrue(any("loki missing or unusable status" in p for p in problems), (mutation, problems))
            elif mutation == "proof-broken":
                # Loki's status is 200 here, so the status check cannot say it: the stitched proof does. A run that was
                # not stitched is a Loki answer of its own (a read under the timeout), so that one is no problem.
                self.assertTrue(any("stitched Loki reference" in p for p in problems), (mutation, problems))

    REPLAY = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "runtime-proof-loki-rejection-and-short-timeout.json")

    def test_loki_rejection_the_builds_do_not_answer_is_reported_as_the_difference(self):
        """NG5 as a pull request's run recorded it: Loki rejects the query (400, a pipeline error) on every run and
        both builds answer 200. Loki's rejection is its answer, so the proof reports the difference itself, not a
        missing Loki sample, an invalid source and a missing history. The base recorded the same difference, so the
        cell is a base difference; with the base answering like Loki the cell fails on the difference."""
        from copy import deepcopy
        with open(self.REPLAY) as source:
            fixture = json.load(source)
        case, meta = fixture["ng5"], dict(fixture["meta"])
        spec = pr_smoke.selection.load_shapes()
        shape = next(s for s in spec["sets"]["numeric-filter-guard"]["shapes"] if s["name"] == case["shape"])
        def samples(rows):
            by_target = {}
            for r in rows:
                by_target.setdefault(r["target"], []).append(r)
            return pr_smoke.report.request_samples(by_target, meta["runs"], "loki", "pr", 0.01)
        recorded = case["recorded_runtime_samples"]
        self.assertEqual((recorded["loki"]["complete"], recorded["loki"]["measured"]), (False, 0))
        got = samples(deepcopy(case["rows"]))
        self.assertEqual({t: v for t, v in got.items() if t != "loki"}, {t: v for t, v in recorded.items() if t != "loki"})
        proof = case["original_window_correctness"]["proof"]
        self.assertEqual((got["loki"]["complete"], got["loki"]["measured"], got["loki"]["end"]), (True, 4, proof["end"]))
        two = dict(meta, base="a" * 40, head="b" * 40)
        self.assertEqual(pr_smoke.original_window_problems(case["original_window_correctness"], shape, "1h", got["loki"], two), [])
        # One build measured twice (no two revisions) has no base to share a difference with.
        self.assertEqual(pr_smoke.original_window_problems(case["original_window_correctness"], shape, "1h", got["loki"], meta),
                         ["original-window answer differs or reference incomplete"])
        # The same window where only the PR differs from Loki: the base answered like Loki.
        pr_only = deepcopy(case["original_window_correctness"])
        pr_only["proof"]["targets"]["base"].update(facets=[], parity_vs_reference="same")
        self.assertEqual(pr_smoke.original_window_problems(pr_only, shape, "1h", got["loki"], two),
                         ["original-window answer differs or reference incomplete"])
        # A rejection that is not the same on every run, or not a rejection, is still no sample of Loki's answer.
        loki_runs = lambda rows: [r for r in rows if r["target"] == "loki"]
        mutations = {
            "one-run-answers": lambda rows: loki_runs(rows)[2].update(status=200, answer_proof="answer"),
            "other-fingerprint": lambda rows: loki_runs(rows)[1].update(answer_proof="rejection:" + "0" * 64),
            "other-status": lambda rows: loki_runs(rows)[3].update(status=422),
            "run-missing": lambda rows: rows.remove(loki_runs(rows)[3]),
            "run-skipped": lambda rows: loki_runs(rows)[3].update(skipped="loki_timeout"),
            "infrastructure-failure": lambda rows: [r.update(status=500, answer_proof="failure:" + "0" * 64) for r in loki_runs(rows)],
            "other-window": lambda rows: loki_runs(rows)[0].update(end=loki_runs(rows)[0]["end"] + 60),
        }
        for mutation, change in mutations.items():
            rows = deepcopy(case["rows"])
            change(rows)
            self.assertFalse(samples(rows)["loki"]["complete"], mutation)
        # The whole cell: one problem, the difference from Loki.
        name = case["shape"]
        sel = {"sets": {"numeric-filter-guard": [name]},
               "runtime_proof": {"required": True, "cells": {f"numeric-filter-guard/{name}": ["1h"]}}}
        revisions = {"base": "a" * 40, "head": "b" * 40}
        row = dict(deepcopy(case["summary_row"]), shape=name, range="1h", runtime_samples={"matrix": got},
                   original_window_correctness={"matrix": case["original_window_correctness"]})
        summaries = [dict(set="numeric-filter-guard", baseline="base", candidate="pr", reference="loki", rows=[deepcopy(row)],
                          revision=revisions, profile=p) for p in pr_smoke.EXECUTION]
        meta.update(revisions)
        tracked = mock.patch.object(pr_smoke, "known_base_differences",
                                    return_value={f"numeric-filter-guard/{name}": {"cause": "a cause", "issue": 1, "case": None}})
        tracked.start()
        self.addCleanup(tracked.stop)
        self.assertEqual(pr_smoke.runtime_api_problems(summaries, sel, meta), [])
        self.assertEqual([(d["profile"], d["shape"], d["phase"]) for d in pr_smoke.base_differences(summaries, meta)],
                         [(p, name, "matrix") for p in pr_smoke.EXECUTION])
        for summary in summaries:
            summary["rows"][0]["original_window_correctness"] = {"matrix": deepcopy(pr_only)}
        self.assertEqual(pr_smoke.base_differences(summaries, meta), [])
        problems = pr_smoke.runtime_api_problems(summaries, sel, meta)
        self.assertEqual(sorted({p.split(") ", 1)[1] for p in problems}), ["matrix original-window answer differs or reference incomplete"])
        self.assertEqual(len(problems), len(pr_smoke.EXECUTION))
        # Before: Loki's samples were left empty, and the cell failed on them as well.
        for summary in summaries:
            summary["rows"][0]["runtime_samples"] = {"matrix": recorded}
        problems = pr_smoke.runtime_api_problems(summaries, sel, meta)
        self.assertTrue(any("loki incomplete matrix request samples" in p for p in problems), problems)
        self.assertTrue(any("invalid original-window source" in p for p in problems), problems)

    def test_difference_the_base_has_too_is_reported_as_the_base_difference(self):
        """A row that differs from Loki exactly as the base does is a base difference, not a failure of the PR. A
        row that differs only on the PR, whose facets on the base are any other, whose measured answer differs from
        the base's, or whose Loki reference is incomplete (on both builds alike) still fails."""
        from copy import deepcopy
        import argparse
        with open(self.REPLAY) as source:
            fixture = json.load(source)
        case, meta = fixture["ng5"], dict(fixture["meta"])
        by_target = {}
        for r in deepcopy(case["rows"]):
            by_target.setdefault(r["target"], []).append(r)
        got = pr_smoke.report.request_samples(by_target, meta["runs"], "loki", "pr", 0.01)
        name = case["shape"]
        sel = {"sets": {"numeric-filter-guard": [name]},
               "runtime_proof": {"required": True, "cells": {f"numeric-filter-guard/{name}": ["1h"]}}}
        revisions = {"base": "a" * 40, "head": "b" * 40}
        meta.update(revisions)
        row = dict(deepcopy(case["summary_row"]), shape=name, range="1h", runtime_samples={"matrix": got},
                   original_window_correctness={"matrix": case["original_window_correctness"]})
        def summaries(change=None):
            out = [dict(set="numeric-filter-guard", baseline="base", candidate="pr", reference="loki", rows=[deepcopy(row)],
                        revision=revisions, profile=p) for p in pr_smoke.EXECUTION]
            for summary in out:
                if change:
                    change(summary["rows"][0], summary["rows"][0]["original_window_correctness"]["matrix"]["proof"])
            return out
        differs = "original-window answer differs"
        # A row the base differs on too fails until an issue names its cause (bench/ab/base-differences.json).
        same = summaries()
        unlisted = "on the base too, with no issue in bench/ab/base-differences.json"
        for known in ({}, {f"numeric-filter-guard/{name}": {"cause": "a cause", "issue": None, "case": None}}):
            with mock.patch.object(pr_smoke, "known_base_differences", return_value=known):
                problems = pr_smoke.runtime_api_problems(same, sel, meta)
                self.assertEqual(len(problems), len(pr_smoke.EXECUTION), problems)
                self.assertTrue(all(unlisted in p for p in problems), problems)
                self.assertEqual(pr_smoke.base_differences(same, meta, problems), [])
        # Tracked by an issue: no problem, one base difference per profile with the PR's facets and the entry.
        tracked = mock.patch.object(pr_smoke, "known_base_differences", return_value={
            f"numeric-filter-guard/{name}": {"cause": "a cause", "issue": 1234, "case": "quality/x"}})
        tracked.start()
        self.addCleanup(tracked.stop)
        self.assertEqual(pr_smoke.runtime_api_problems(same, sel, meta), [])
        found = pr_smoke.base_differences(same, meta)
        self.assertEqual(len(found), len(pr_smoke.EXECUTION))
        self.assertEqual(found[0]["facets"], case["original_window_correctness"]["proof"]["targets"]["pr"]["facets"])
        self.assertEqual({(d["cause"], d["issue"], d["case"]) for d in found}, {("a cause", 1234, "quality/x")})
        # No base difference on a run that measured one build twice, nor on a row listed with a problem.
        for other in (dict(meta, head=meta["base"]), dict(meta, same_build=True)):
            self.assertEqual(pr_smoke.base_differences(same, other), [])
            failed = [p for p in pr_smoke.runtime_api_problems(same, sel, other) if "answer differs or reference incomplete" in p]
            self.assertEqual(len(failed), len(pr_smoke.EXECUTION))
        key = ("aligned", "numeric-filter-guard", name, "1h")
        self.assertEqual(len(pr_smoke.base_differences(same, meta, [f"runtime API proof: {key} pr missing p50"])),
                         len(pr_smoke.EXECUTION) - 1)
        args = argparse.Namespace(baseline_candidate="", profiles="auto")
        with mock.patch.object(pr_smoke.comment, "render", return_value=("### A/B\n", {"failed": False, "exit": 0})):
            text, verdict = pr_smoke.render_run(args, same, sel, meta, None, None, revisions["base"], problems=[])
        self.assertEqual((verdict["exit"], verdict["runtime_proof"]["complete"]), (0, True))
        self.assertEqual(verdict["runtime_base_differences"], found)
        self.assertIn(f"#### Differs from Loki on the base too ({len(found)}, not this PR's)", text)
        self.assertIn("#1234, quality/x \\(a cause\\)", text)
        def pr_only(row, proof):
            proof["targets"]["base"].update(facets=[], parity_vs_reference="same")
        def facet_changed(row, proof):
            facets = deepcopy(proof["targets"]["pr"]["facets"])
            facets[0]["example"] = facets[0].get("example", "") + " (another series)"
            proof["targets"]["base"].update(facets=facets)
        def measured_differs(row, proof):
            row["parity_vs_baseline"] = "differs"
        def reference_incomplete(row, proof):
            proof["reference"]["complete"] = False
        def reference_skipped(row, proof):  # a well-formed reference Loki skipped: the measured one is that read
            for ref in ("reference", "measured_reference"):
                proof[ref]["reference_skip"] = "cache"
        for mutation, change, problem in (("PR-only difference", pr_only, differs),
                                          ("facets differ on the base", facet_changed, differs),
                                          ("measured PR differs from the base", measured_differs, "differs from the base's"),
                                          ("reference incomplete on both builds", reference_incomplete, "invalid original-window reference"),
                                          ("reference skipped on both builds", reference_skipped, "differs or reference incomplete")):
            with self.subTest(mutation=mutation):
                changed = summaries(change)
                problems = pr_smoke.runtime_api_problems(changed, sel, meta)
                self.assertEqual(len(problems), len(pr_smoke.EXECUTION), problems)
                self.assertTrue(all(problem in p for p in problems), problems)
                self.assertEqual(pr_smoke.base_differences(changed, meta, problems), [])

    def test_base_differences_file_names_shapes_issues_and_open_cases(self):
        """Every entry of bench/ab/base-differences.json names a shape of shapes.json, the issue that tracks its
        cause and a registry case that holds the difference open."""
        spec = pr_smoke.selection.load_shapes()
        known = pr_smoke.known_base_differences()
        self.assertTrue(known)
        root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", "conformance", "registry", "cases")
        for key, entry in known.items():
            with self.subTest(row=key):
                set_name, shape = key.split("/", 1)
                self.assertIn(shape, {sh["name"] for sh in spec["sets"][set_name]["shapes"]})
                self.assertEqual(set(entry), {"cause", "issue", "case"})
                self.assertTrue(isinstance(entry["issue"], int) and entry["issue"] > 0 and entry["cause"])
                with open(os.path.join(root, entry["case"] + ".yaml")) as f:
                    text = f.read()
                self.assertIn("status: open", text)
                self.assertIn(f"/issues/{entry['issue']}", text)

    def test_short_window_loki_timeout_is_stitched_at_quarter_hours(self):
        """B2 at 1h as a pull request's run recorded it: Loki's whole request timed out, and a 1h window had no
        stitch plan (one hour piece), so the cell could never be proven. Cut at quarter hours, the stitched answer
        and its whole-request check prove it like a longer window's."""
        from copy import deepcopy
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        import test_matrix_loop as loop
        with open(self.REPLAY) as source:
            case = json.load(source)["b2"]
        spec = pr_smoke.selection.load_shapes()
        shape = next(s for s in spec["sets"]["aggregation-over-binary"]["shapes"] if s["name"] == case["shape"])
        secs, step = spec["ranges"][case["range"]]
        end = case["loki_run0"]["end"]
        self.assertEqual(case["stitched"]["problem"], "no stitch plan for this request")
        self.assertLess(len(perf_matrix.stitch_plan(end - secs, end, step)), 3)  # the hour pieces of that window
        plan = perf_matrix.stitch_plan(end - secs, end, step, perf_matrix.stitch_partition(secs))
        self.assertGreaterEqual(len(plan), 3)
        self.assertEqual([t for s, e in plan for t in range(s, e + 1, step)], list(range(end - secs, end + 1, step)))
        self.assertEqual(perf_matrix.stitch_partition(spec["ranges"]["6h"][0]), perf_matrix.STITCH_PARTITION_S)
        fake = loop.StitchedReferenceTest()
        fake.SHAPE, fake.END, fake.RANGE, fake.RANGE_SPEC = shape, end, case["range"], [secs, step]
        calls = []
        raw = fake.run_matrix(fake.loki(calls, whole_limit=secs // 2))  # the whole 1h times out, half of it answers
        loki = sorted((r for r in raw["rows"] if r["target"] == "loki"), key=lambda r: r["run"])
        self.assertTrue(all(r["status"] == 0 and r["stitched"]["complete"] for r in loki), [r["stitched"].get("problem") for r in loki])
        self.assertEqual(loki[0]["stitched"]["partition_s"], perf_matrix.STITCH_SHORT_PARTITION_S)
        by_target = {}
        for r in raw["rows"]:
            by_target.setdefault(r["target"], []).append(r)
        samples = pr_smoke.report.request_samples(by_target, 2, "loki", "pr")
        self.assertEqual((samples["loki"]["complete"], samples["loki"]["stitched"]), (True, 2))
        wrapper = pr_smoke.report.original_window(by_target, "loki", raw["target_urls"])
        meta = {"end": end, "seed_s": 90000}
        check = lambda item: pr_smoke.original_window_problems(item, shape, case["range"], samples["loki"], meta)
        self.assertEqual(check(wrapper), [])
        ref = lambda item: item["proof"]["reference"]
        for mutation, change in {
            "hour-partition": lambda w: ref(w).update(partition_s=perf_matrix.STITCH_PARTITION_S),
            "hole": lambda w: ref(w)["partitions"].pop(1),
            "no-whole-check": lambda w: ref(w).pop("whole_check"),
            "candidate-differs": lambda w: w["proof"]["targets"]["pr"].update(parity_vs_reference="differs", facets=[{"kind": "series"}]),
        }.items():
            changed = deepcopy(wrapper)
            change(changed)
            self.assertTrue(check(changed), mutation)

    def test_quarter_hour_pieces_in_one_hour_are_not_answered_from_each_others_cache_entry(self):
        """B2 at 1h on run 48086547331 (aligned, window end 240 s past an hour): Loki timed out on the whole request,
        and the correctness read of its five quarter-hour pieces sent one spelling. Loki's results cache keys an entry
        on the query text, the step and the hour a request starts in, so pieces 2 to 4 found the entry piece 1
        stored, counted as cache hits, and the cell had no reference. Each piece now has its own spelling."""
        from copy import deepcopy
        sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
        import test_matrix_loop as loop
        spec = pr_smoke.selection.load_shapes()
        name = "B2 sum by over a ratio of two per-stream metrics"
        shape = next(s for s in spec["sets"]["aggregation-over-binary"]["shapes"] if s["name"] == name)
        secs, step = spec["ranges"]["1h"]
        end = 1796745840
        plan = perf_matrix.stitch_plan(end - secs, end, step, perf_matrix.stitch_partition(secs))
        self.assertEqual(len({s // 3600 for s, _ in plan[:4]}), 1)  # four pieces start in one hour
        fake = loop.StitchedReferenceTest()
        fake.SHAPE, fake.END, fake.RANGE, fake.RANGE_SPEC = shape, end, "1h", [secs, step]

        def stitched(raw):
            return next(r for r in raw["rows"] if r["run"] == 0 and r["target"] == "loki")["original_window_correctness"]
        raw = fake.run_matrix(fake.loki([], whole_limit=secs // 2, split_cache=True))
        proof = stitched(raw)
        self.assertTrue(proof["complete"], proof.get("problem") or proof["reference"].get("problem"))
        self.assertEqual(proof["extra_reads"], 1)  # the measured pieces found each other's entries: read again
        pieces = proof["reference"]["partitions"]
        self.assertEqual(len({p["actual_query"] for p in pieces}), len(pieces))
        self.assertTrue(all(p["cache_raw"]["result"]["entriesFound"] == 0 for p in pieces))
        by_target = {}
        for r in raw["rows"]:
            by_target.setdefault(r["target"], []).append(r)
        samples = pr_smoke.report.request_samples(by_target, 2, "loki", "pr")
        wrapper = pr_smoke.report.original_window(by_target, "loki", raw["target_urls"])
        check = lambda item: pr_smoke.original_window_problems(item, shape, "1h", samples["loki"], {"end": end, "seed_s": 90000})
        self.assertEqual(check(wrapper), [])
        ref = lambda item: item["proof"]["reference"]

        def respell(piece, text):
            piece["url"] = piece["url"].replace(perf_matrix.urllib.parse.quote_plus(piece["actual_query"]),
                                                perf_matrix.urllib.parse.quote_plus(text))
            piece["actual_query"] = text
        for mutation, change in {
            "pieces-share-a-spelling": lambda w: [respell(p, ref(w)["actual_query"]) for p in ref(w)["partitions"]],
            "piece-plain-spelling": lambda w: respell(ref(w)["partitions"][2], shape["query"]),
            "piece-spelling-not-its-url": lambda w: ref(w)["partitions"][2].update(actual_query=ref(w)["partitions"][3]["actual_query"]),
            "piece-spelling-missing": lambda w: ref(w)["partitions"][2].pop("actual_query"),
        }.items():
            changed = deepcopy(wrapper)
            change(changed)
            self.assertTrue(check(changed), mutation)
        # Before: one spelling for every piece of the read, and the cell had no reference.
        fixed = answers.correctness_spelling(shape["query"], shape)
        with mock.patch.object(perf_matrix, "correctness_spelling", lambda query, shape: fixed):
            proof = stitched(fake.run_matrix(fake.loki([], whole_limit=secs // 2, split_cache=True)))
        self.assertFalse(proof["complete"])
        self.assertEqual(proof["reference"]["problem"], "a piece was not computed")

    def fixture(self):
        name = next(sh["name"] for sh in pr_smoke.selection.load_shapes()["sets"]["control"]["shapes"] if pr_smoke.range_metric(sh))
        sel = {"sets": {"control": [name]}, "runtime_proof": {"required": True, "cells": {f"control/{name}": ["1h"]}}}
        revisions = {"base": "a" * 40, "head": "b" * 40}
        meta = dict(revisions, runs=4, end=END, seed_s=7200)
        cost = {"rss_max_sampled_bytes": 100, "rss_samples": 2, "cpu_samples": 2, "cpu_seconds": 0}
        repeat = dict(cost, metric_runs_expected=3, rss_runs_measured=3, cpu_runs_measured=3)
        times = dict(base=1, pr=2, loki=1)
        samples = {t: dict(measured=4, complete=True, resource_runs=4, start=END-3600, end=END) for t in times}
        row = dict(shape=name, range="1h", status={t: "200" for t in times}, cold=times, p50=times, response_bytes=times,
                   parity_vs_reference="same", runtime_samples={"matrix": samples},
                   reuse={t: {"cold": cost, "repeat": repeat} for t in ("base", "pr")})
        summary = dict(set="control", baseline="base", candidate="pr", reference="loki", rows=[row], revision=revisions)
        shape = next(s for s in pr_smoke.selection.load_shapes()["sets"]["control"]["shapes"] if s["name"] == name)
        secs, step = pr_smoke.selection.load_shapes()["ranges"]["1h"]
        query = perf_matrix.shape_query(shape, step)
        body = json.dumps({"status": "success", "data": {"resultType": "matrix", "result": [
            {"metric": {"app": "a"}, "values": [[END, "1"]]}], "stats": {"cache": {
                "result": {"entriesFound": 0, "entriesRequested": 1}}}}}).encode()
        measured = {t: dict(status=200, end=END, history_start=END-secs-perf_matrix.query_lookback(query),
                           response_bytes=len(body), body_sha256=hashlib.sha256(body).hexdigest(), answer_proof="answer",
                           request_url=perf_matrix.request_url("http://"+t, shape, query, secs, step, END)) for t in times}
        response = {t: {"row": measured[t], "reply": (200, body, 0.1, END, None)} for t in times}
        proof = perf_matrix.first_window_correctness(response, shape, "1h", query, secs, step, END,
                                                     {t: "http://" + t for t in times}, "0", 30)
        row["original_window_correctness"] = {"matrix": {"proof": proof, "measured": measured,
                                              "target_urls": {t: "http://" + t for t in times}}}
        summaries = [dict(summary, profile=p) for p in pr_smoke.EXECUTION]
        return summaries, sel, meta, revisions

    def test_only_a_proven_repeatable_base_500_can_be_a_fix(self):
        from copy import deepcopy
        summaries, sel, meta, _ = self.fixture()
        row = summaries[0]["rows"][0]
        wrapper = row["original_window_correctness"]["matrix"]
        body = b"Internal Server Error"
        fingerprint = perf_matrix.answer_proof(500, body, {})
        receipt = dict(status=500, body_sha256=hashlib.sha256(body).hexdigest(),
                       response_bytes=len(body), answer_proof=fingerprint)
        wrapper["measured"]["base"].update(receipt)
        wrapper["proof"]["targets"]["base"].update(receipt, parity_vs_reference="differs",
                                                   facets=[{"kind": "status", "detail": "loki 200 proxy 500"}])
        row["status"]["base"] = "500"
        runs = row["runtime_samples"]["matrix"]["base"]
        runs["corrected_rejections"] = [dict(run=i, status=500, proof=fingerprint,
                                              signature="ERR Internal Server Error") for i in range(meta["runs"])]
        self.assertEqual(pr_smoke.runtime_api_problems(summaries, sel, meta), [])
        for mutation in ("single-build", "missing", "duplicate", "changed", "transient", "other-body",
                         "pr-failed", "pr-differs", "loki-failed", "other-status", "missing-samples"):
            changed = deepcopy(summaries)
            item = changed[0]["rows"][0]
            current = item["original_window_correctness"]["matrix"]
            samples = item["runtime_samples"]["matrix"]["base"]
            errors = samples["corrected_rejections"]
            options = dict(meta)
            if mutation == "single-build":
                options["same_build"] = True
            elif mutation == "missing":
                errors.pop()
            elif mutation == "duplicate":
                errors[-1]["run"] = 0
            elif mutation == "changed":
                errors[-1]["proof"] = "failure:" + "0" * 64
            elif mutation == "transient":
                errors[1]["status"] = 200
            elif mutation == "other-body":
                for src in (current["measured"]["base"], current["proof"]["targets"]["base"]):
                    src["body_sha256"] = "0" * 64
            elif mutation == "pr-differs":
                current["proof"]["targets"]["pr"].update(parity_vs_reference="differs", facets=[{"kind": "series"}])
            elif mutation == "other-status":
                item["status"]["base"] = "200"
            elif mutation == "missing-samples":
                samples.pop("corrected_rejections")
            else:
                target = "pr" if mutation == "pr-failed" else "loki"
                current["measured"][target].update(receipt)
                proof = current["proof"]
                (proof["targets"]["pr"] if target == "pr" else proof["measured_reference"]).update(receipt)
            self.assertTrue(pr_smoke.runtime_api_problems(changed, sel, options), mutation)

    def test_required_api_cells_and_measurements_cannot_be_omitted(self):
        from copy import deepcopy
        summaries, sel, meta, revisions = self.fixture()
        check = lambda values: pr_smoke.runtime_api_problems(values, sel, meta)
        self.assertEqual(check(summaries), [])
        for mutation in ("missing-full-proof", "cached-full-proof", "candidate-as-reference",
                         "all-loki-urls-are-pr", "declared-loki-is-pr", "malformed-port", "userinfo"):
            changed = deepcopy(summaries)
            row = changed[0]["rows"][0]
            if mutation == "missing-full-proof": row.pop("original_window_correctness")
            elif mutation == "cached-full-proof":
                row["original_window_correctness"]["matrix"]["proof"]["reference"]["cache_raw"]["result"]["entriesFound"] = 1
            elif mutation == "candidate-as-reference":
                proof = row["original_window_correctness"]["matrix"]["proof"]
                for receipt in (proof["reference"], proof["measured_reference"]):
                    receipt["url"] = receipt["url"].replace("http://loki/", "http://pr/")
            else:
                wrapper = row["original_window_correctness"]["matrix"]
                replacement = "http://loki:bad/" if mutation == "malformed-port" else "http://user:pass@loki/" if mutation == "userinfo" else "http://pr/"
                for receipt in (wrapper["proof"]["reference"], wrapper["proof"]["measured_reference"]):
                    receipt["url"] = receipt["url"].replace("http://loki/", replacement)
                if mutation in ("all-loki-urls-are-pr", "declared-loki-is-pr"):
                    wrapper["measured"]["loki"]["request_url"] = wrapper["measured"]["loki"]["request_url"].replace("http://loki/", replacement)
                if mutation == "declared-loki-is-pr": wrapper["target_urls"]["loki"] = "http://pr"
            self.assertTrue(check(changed), mutation)
        alternate = deepcopy(summaries)
        alternate[0]["rows"][0]["parity_vs_reference"] = "n/a"
        self.assertEqual(check(alternate), [])  # exact original-window computed proof, not a spare window
        alternate[0]["rows"][0]["original_window_correctness"]["matrix"]["proof"]["end"] -= 60
        self.assertTrue(check(alternate))
        self.assertTrue(check(summaries[1:]))
        self.assertTrue(check([*summaries, summaries[0]]))
        for mutation in ("revision", "reference", "body", "cpu", "start", "partial", "status"):
            with self.subTest(mutation=mutation):
                changed = deepcopy(summaries)
                first = changed[0]["rows"][0]
                if mutation == "revision": changed[0]["revision"] = {}
                if mutation == "reference": del first["runtime_samples"]["matrix"]["loki"]
                if mutation == "body": del first["response_bytes"]["base"]
                if mutation == "cpu": first["reuse"]["pr"]["cold"]["cpu_seconds"] = -1
                if mutation == "start": first["runtime_samples"]["matrix"]["pr"]["start"] = END-86400
                if mutation == "partial": first["runtime_samples"]["matrix"]["pr"]["complete"] = False
                if mutation == "status": del first["status"]["loki"]
                self.assertTrue(check(changed))
        self.assertEqual(pr_smoke.runtime_api_problems([], {}), [])
        with mock.patch.object(pr_smoke.comment, "render", return_value=("### A/B", {"failed": False})):
            _, verdict = pr_smoke.render_run(args(baseline_candidate=""), [], sel, meta, None, None, revisions["base"])
        self.assertEqual((verdict["failed"], verdict["state"], verdict["exit"]), (True, "failed", 1))

    def test_source_endpoint_normalizes_default_ports_and_keeps_reverse_proxy_paths_distinct(self):
        endpoint = answers.source_endpoint
        self.assertEqual(endpoint("http://LOKI/a/"), endpoint("http://loki:80/a"))
        self.assertNotEqual(endpoint("http://host/base"), endpoint("http://host/loki"))
        self.assertNotEqual(endpoint("http://host:3100"), endpoint("http://host:3101"))
        self.assertNotEqual(endpoint("http://host:0"), endpoint("http://host:80"))
        for url in ("http://user:pass@loki/a", "http://loki:bad/a", "http://[bad"):
            self.assertIsNone(endpoint(url))

    def test_declared_reverse_proxy_prefix_is_a_valid_independent_reference_source(self):
        from copy import deepcopy
        values, sel, meta, _ = self.fixture()
        values = [deepcopy(value) for value in values]
        for summary in values:
            wrapper = summary["rows"][0]["original_window_correctness"]["matrix"]
            wrapper["target_urls"]["loki"] = "http://loki/prefix"
            wrapper["measured"]["loki"]["request_url"] = wrapper["measured"]["loki"]["request_url"].replace("http://loki/", "http://loki/prefix/")
            for receipt in (wrapper["proof"]["reference"], wrapper["proof"]["measured_reference"]):
                if "/prefix/" not in receipt["url"]:
                    receipt["url"] = receipt["url"].replace("http://loki/", "http://loki/prefix/")
        self.assertEqual(pr_smoke.runtime_api_problems(values, sel, meta), [])

    def test_resampled_cold_requires_original_and_every_matching_fresh_proof(self):
        from copy import deepcopy
        summaries, sel, meta, _ = self.fixture()
        summaries = [deepcopy(summary) for summary in summaries]
        meta["cold_samples"] = 2
        shape = next(s for s in pr_smoke.selection.load_shapes()["sets"]["control"]["shapes"]
                     if s["name"] == summaries[0]["rows"][0]["shape"])
        secs, step = pr_smoke.selection.load_shapes()["ranges"]["1h"]
        query = perf_matrix.shape_query(shape, step)
        for summary in summaries:
            row = summary["rows"][0]
            row["baseline_parity_vs_reference"] = "same"
            row["cold_samples"] = {t: [1, 2, 3] for t in ("base", "pr")}
            row["cold"] = dict(base=2, pr=2, loki=1)
            row["cold_resource_samples"] = {}
            row["cold_resample_parity"] = {
                "original_source": "first-pass", "reference_url_supplied": True,
                "original_window": {"parity_vs_reference": "same", "baseline_parity_vs_reference": "differs"},
                "targets": {"base": ["differs", "differs"], "pr": ["same", "same"]},
            }
            requests = {}
            for target in ("base", "pr", "loki"):
                receipts = []
                for i in range(2):
                    end = END - 120 - i * 60
                    receipt = {"phase": "flushed-resample", "end": end,
                               "history_start": end - secs - perf_matrix.query_lookback(query),
                               "url": perf_matrix.request_url("http://" + target, shape, query, secs, step, end),
                               "seconds": i + 2, "status": 200, "response_bytes": 100,
                               "body_sha256": "c" * 64, "answer_proof": "answer", "signature": "series=1 points=1 sum=1"}
                    if target == "loki":
                        actual_query = query + " \t" * 64
                        receipt.update(correctness_cache_control="no-cache", reference_skip="", original_query=query,
                                       actual_query=actual_query, correctness_query_mode="space-tab-suffix-128",
                                       cache={"result": {"entriesRequested": 1, "entriesFound": 0}},
                                       cache_raw={"result": {"entriesRequested": 1, "entriesFound": 0}, "unknown": 1},
                                       url=perf_matrix.request_url("http://loki", shape, actual_query, secs, step, end))
                    else:
                        receipt.update(vl_calls_header=2, reuse=dict(row["reuse"][target]["cold"]),
                                       parity_vs_reference="differs" if target == "base" else "same",
                                       parity_facets=[{"kind": "labels"}] if target == "base" else [])
                    receipts.append(receipt)
                requests[target] = receipts
                if target != "loki":
                    row["cold_resource_samples"][target] = [
                        {"phase": "first-pass", "seconds": 1, "reuse": dict(row["reuse"][target]["cold"])}, *receipts]
                    row["reuse"][target]["cold"].update(metric_runs_expected=3, cpu_runs_measured=3, rss_runs_measured=3)
            summary["cold_resampled"] = [{"shape": row["shape"], "range": "1h", "applied": True, "requests": requests}]
        check = lambda values: pr_smoke.runtime_api_problems(values, sel, meta)
        self.assertEqual(check(summaries), [])  # a corrected baseline is not required to match Loki
        for mutation in ("original-candidate", "original-base", "reference-count", "reference-header",
                         "history", "query", "fresh-parity", "resource-count", "missing-sidecar",
                         "missing-timings", "configured-count", "latency-median", "resource-median",
                         "reference-prefix", "reference-suffix", "reference-length", "reference-cache",
                         "partial-cache", "original-candidate-wrong", "cache-projection", "malformed-raw-cache"):
            with self.subTest(mutation=mutation):
                changed = deepcopy(summaries)
                summary = changed[0]
                row = summary["rows"][0]
                request = summary["cold_resampled"][0]["requests"]
                if mutation == "original-candidate":
                    row["cold_resample_parity"]["original_window"]["parity_vs_reference"] = "n/a"
                if mutation == "original-base":
                    row["cold_resample_parity"]["original_window"]["baseline_parity_vs_reference"] = None
                if mutation == "original-candidate-wrong":
                    row["cold_resample_parity"]["original_window"]["parity_vs_reference"] = "differs"
                if mutation == "reference-count": request["loki"].pop()
                if mutation == "reference-header": request["loki"][0].pop("correctness_cache_control")
                if mutation == "history": request["pr"][0]["history_start"] = END - 99999
                if mutation == "query": request["pr"][0]["url"] += "&query=other"
                if mutation == "fresh-parity": request["pr"][0]["parity_vs_reference"] = "differs"
                if mutation == "resource-count": row["reuse"]["pr"]["cold"]["metric_runs_expected"] = 2
                if mutation == "missing-sidecar": row.pop("cold_resample_parity")
                if mutation == "missing-timings": row.pop("cold_samples")
                if mutation == "latency-median": row["cold"]["pr"] = 0.1
                if mutation == "resource-median": row["reuse"]["pr"]["cold"]["cpu_seconds"] = 99
                if mutation == "reference-prefix": request["loki"][0]["actual_query"] = "other" + " " * 128
                if mutation == "reference-suffix": request["loki"][0]["actual_query"] = query + " " * 127 + "\n"
                if mutation == "reference-length": request["loki"][0]["actual_query"] = query + " " * 127
                if mutation == "reference-cache": request["loki"][0].pop("cache")
                if mutation == "partial-cache": request["loki"][0]["cache"] = {"result": {"entriesFound": 0}}
                if mutation == "cache-projection": request["loki"][0]["cache"]["result"]["entriesRequested"] = 0
                if mutation == "malformed-raw-cache": request["loki"][0]["cache_raw"]["volumeResult"] = "invalid"
                if mutation == "configured-count":
                    with mock.patch.dict(meta, cold_samples=3):
                        self.assertTrue(check(changed), mutation)
                else:
                    self.assertTrue(check(changed), mutation)

    def test_confirm_and_refresh_full_proofs_are_required_even_when_signatures_match(self):
        from copy import deepcopy
        for phase in ("confirm", "refresh"):
            with self.subTest(phase=phase):
                values, sel, meta, _ = self.fixture()
                values = [deepcopy(value) for value in values]
                if phase == "confirm":
                    meta["confirm_runs"] = 4
                else:
                    meta.update(refresh_s=60, refresh_runs=4, end=END + 180)
                for summary in values:
                    row = summary["rows"][0]
                    if phase == "confirm":
                        row["confirmed"] = True
                    row["runtime_samples"][phase] = deepcopy(row["runtime_samples"]["matrix"])
                    if phase == "refresh":
                        history = row["original_window_correctness"]["matrix"]["proof"]["history_start"]
                        for sample in row["runtime_samples"][phase].values():
                            sample.update(start=history, end=END + 180)
                    row["original_window_correctness"][phase] = deepcopy(row["original_window_correctness"]["matrix"])
                self.assertEqual(pr_smoke.runtime_api_problems(values, sel, meta), [])
                values[0]["rows"][0]["original_window_correctness"].pop(phase)
                self.assertTrue(pr_smoke.runtime_api_problems(values, sel, meta))



def read_json(path):
    with open(path) as f:
        return json.load(f)


def args(**over):
    base = dict(ranges=["1h"], runs=4, confirm_runs=7, refresh_s=0, refresh_runs=5, noise=0.3, min_delta=0.1, end_lead=0,
                timeout=90, cold_samples=0, warm_rounds=0)  # the cold re-measure and the warm-up have their own tests
    base.update(over)
    return type("Args", (), base)()


def selection(*sets):
    with open(os.path.join(pr_smoke.HERE, "shapes.json")) as f:
        spec = json.load(f)
    return {"run": True, "sets": {name: [s["name"] for s in spec["sets"][name]["shapes"]] for name in sets}}


class PreFlushLokiPlanTest(unittest.TestCase):
    def test_only_the_declared_cells_of_the_seeding_profile_is_read_before_the_flush(self):
        spec = pr_smoke.selection.load_shapes()
        declared = [(name, s["name"], s["pre_flush_loki_ranges"]) for name, group in spec["sets"].items()
                    for s in group["shapes"] if s.get("pre_flush_loki_ranges")]
        self.assertEqual(declared, [("drilldown-patterns", "DP1 patterns of a plain-text service", ["1h", "6h", "24h"]),
                                    ("drilldown-patterns", "DP2 patterns of an environment", ["1h", "6h", "24h"]),
                                    ("drilldown-patterns", "DP3 patterns on a broad level selector", ["1h", "6h", "24h"]),
                                    ("metadata-inventory", "drilldown detected labels", ["1h", "6h", "24h"]),
                                    ("stream-label-names", "SN7 detected labels", ["1h", "6h", "24h"])])
        sel = selection("control", "metadata-inventory")
        sel["runtime_proof"] = {"required": True, "cells": {"metadata-inventory/drilldown detected labels": ["1h", "6h", "24h"]}}
        a = args(ranges=["1h", "6h", "24h"], refresh_s=60)
        runs = [("loki-defaults", "control", sel["sets"]["control"]),
                ("loki-defaults", "metadata-inventory", sel["sets"]["metadata-inventory"]),
                ("aligned", "metadata-inventory", sel["sets"]["metadata-inventory"])]
        plans, _ = pr_smoke.window_plan(a, sel, END, runs)
        got = pr_smoke.pre_flush_loki_requests(plans, runs, sel, spec, a, "loki-defaults", "http://loki")
        shape = next(s for s in spec["sets"]["metadata-inventory"]["shapes"] if s["name"] == "drilldown detected labels")
        plan = plans[1]
        expected = []
        for rng in ("1h", "6h", "24h"):
            seconds, step = spec["ranges"][rng]
            for key, count, shift in (("end", a.runs, 0), ("confirm_end", a.confirm_runs, 0),
                                      ("refresh_end", a.refresh_runs, a.refresh_s)):
                for run in range(count):
                    end = perf_matrix.run_end_for(plan[key], shape, rng, run, count, shift)
                    url = perf_matrix.request_url("http://loki", shape, shape["query"], seconds, step, end)
                    expected.append((url, perf_matrix.request_headers(shape)))
        self.assertCountEqual(got, expected)
        # Each profile's requests are its own block's: the aligned pass's windows are not the seeding profile's.
        aligned = pr_smoke.pre_flush_loki_requests(plans, runs, sel, spec, a, "aligned", "http://loki")
        self.assertEqual(len(aligned), len(got))
        self.assertFalse({u for u, _ in aligned} & {u for u, _ in got})
        self.assertEqual(pr_smoke.pre_flush_loki_requests(plans, runs[:1], sel, spec, a, "loki-defaults", "http://loki"), [])

    def test_pattern_replies_require_the_exact_seeded_request(self):
        import base64

        spec = pr_smoke.selection.load_shapes()
        group = "drilldown-patterns"
        sel = selection(group)
        windows = ["1h", "6h", "24h"]
        sel["runtime_proof"] = {"required": True, "cells": {
            f"{group}/{name}": windows for name in sel["sets"][group]}}
        a = args(ranges=windows, refresh_s=60)
        runs = [("loki-defaults", group, sel["sets"][group])]
        plans, _ = pr_smoke.window_plan(a, sel, END, runs)
        requests = pr_smoke.pre_flush_loki_requests(plans, runs, sel, spec, a, "loki-defaults", "http://loki")
        self.assertEqual(len(requests), 9 * (a.runs + a.confirm_runs + a.refresh_runs))
        self.assertEqual(len({url for url, _ in requests}), len(requests))
        self.assertEqual(pr_smoke.pre_flush_loki_requests(plans, runs, sel, spec, a, "aligned", "http://loki"), [])
        body = b'{"status":"success","data":[{"pattern":"GET <_>","level":"info","samples":[[17,3]]}]}'
        for shape in spec["sets"][group]["shapes"]:
            headers = perf_matrix.request_headers(shape)
            for rng in windows:
                secs, step = spec["ranges"][rng]
                url = perf_matrix.request_url("http://loki", shape, shape["query"], secs, step, plans[0]["end"])
                self.assertIn((url, headers), requests)
                record = dict(headers=headers, status=200, at=1, seconds=0.1, body_b64=base64.b64encode(body).decode())
                saved = {url: record}
                self.assertEqual(perf_matrix.pre_flush_reply(saved, shape, rng, url, headers), (200, body, 0.1, 1, None))
                self.assertIsNone(perf_matrix.pre_flush_reply(saved, shape, rng, url, {}))
                self.assertIsNone(perf_matrix.pre_flush_reply(saved, shape, rng, url + "&step=1", headers))
                self.assertIsNone(perf_matrix.pre_flush_reply(saved, shape, "48h", url, headers))
                record["body_b64"] = base64.b64encode(b'{"status":"success","data":[]}').decode()
                self.assertIsNone(perf_matrix.pre_flush_reply(saved, shape, rng, url, headers))

    def test_captured_replies_are_kept_as_they_came(self):
        replies = iter([(200, b'{"detectedLabels":[]}', 0.01, 5.0, None), (0, b"connection refused", 0.0, 6.0, None)])
        with tempfile.TemporaryDirectory() as directory, \
                mock.patch.object(pr_smoke.perf_matrix, "request_full", side_effect=lambda *a, **kw: next(replies)), \
                mock.patch.object(pr_smoke.stack, "log"):
            path = os.path.join(directory, "pre-flush-loki.json")
            pr_smoke.capture_pre_flush_loki([("http://loki/a", {"h": "1"}), ("http://loki/b", {})], path, "loki-defaults")
            got = read_json(path)
        self.assertEqual(got["profile"], "loki-defaults")
        self.assertEqual([(r["url"], r["status"], r["headers"]) for r in got["replies"]],
                         [("http://loki/a", 200, {"h": "1"}), ("http://loki/b", 0, {})])

    def test_only_the_seeding_profile_passes_get_the_recorded_replies(self):
        a = args()
        a.pre_flush_loki = {"loki-defaults": "/out/pre-flush-loki.json"}
        for profile, want in (("loki-defaults", True), ("aligned", False)):
            with self.subTest(profile=profile), mock.patch.object(pr_smoke.subprocess, "run") as run, \
                    mock.patch.object(pr_smoke, "open", mock.mock_open(read_data="{}"), create=True):
                st = type("St", (), {"vl_container": "vl", "vl": "http://vl"})()
                pr_smoke.run_matrix("metadata-inventory", [], [("base", "b"), ("pr", "p"), ("loki", "l")], a, END, st,
                                    "/out", 4, profile=profile)
                cmd = run.call_args_list[0].args[0]
                self.assertEqual("--pre-flush-loki" in cmd, want)
                if want:
                    self.assertEqual(cmd[cmd.index("--pre-flush-loki") + 1], "/out/pre-flush-loki.json")


# conformance: semantics/patterns-history-window-reads
class PatternHistoryPlanTest(unittest.TestCase):
    def test_only_the_initial_pattern_matrix_waits(self):
        a = args(runtime_range_plan="/out/selection.json", patterns_history_off=["pr"])
        st = type("St", (), {"vl_container": "vl", "vl": "http://vl"})()
        for name, tag, expected in (("drilldown-patterns", "", True), ("control", "", False),
                                    ("drilldown-patterns", "-confirm", False)):
            with self.subTest(name, tag=tag), mock.patch.object(pr_smoke.subprocess, "run") as run, \
                    mock.patch.object(pr_smoke, "open", mock.mock_open(read_data="{}"), create=True):
                targets = [("base", "a"), ("pr", "b"), ("loki", "l")]
                pr_smoke.run_matrix(name, [], targets, a, END, st, "/out", 4, profile="loki-defaults",
                                    tag=tag, refresh=(END, 60, 4))
                self.assertEqual("--settle-pattern-history" in run.call_args_list[0].args[0], expected)
                self.assertNotIn("--settle-pattern-history", run.call_args_list[1].args[0])
                cmd = run.call_args_list[0].args[0]
                self.assertEqual(cmd[cmd.index("--patterns-full-range-off") + 1] if expected else None, "pr" if expected else None)
                self.assertEqual("--patterns-full-range-off" in cmd, expected)


class WindowPlanTest(unittest.TestCase):
    def test_real_four_way_shards_have_stable_range_ties_and_historic_history(self):
        import subprocess
        script = """
import json, pr_smoke
spec = pr_smoke.selection.load_shapes()
sel = pr_smoke.selection.select_all(spec)
sel['runtime_proof'] = dict(required=True, cells=pr_smoke.selection.runtime_cells(sel['sets'], spec))
print(json.dumps(pr_smoke.split_selection(sel, 4)))
"""
        def plan(seed):
            return subprocess.check_output([sys.executable, "-c", script], cwd=pr_smoke.HERE,
                                           env=dict(os.environ, PYTHONHASHSEED=str(seed)))
        first = plan(0)
        self.assertEqual(first, plan(1))
        shard = next(s for s in json.loads(first) if "metadata-freshness" in s["sets"])
        a = args(ranges=shard["runtime_proof"]["ranges"])
        runs, _ = pr_smoke.plan_profiles("auto", shard, pr_smoke.selection.load_shapes(), True)
        _, seed = pr_smoke.window_plan(a, shard, END, runs)
        self.assertGreater(seed, 72 * 3600)
        st = mock.Mock()
        st.up.side_effect = RuntimeError("stop before starting a stack")
        a = args(ranges=shard["runtime_proof"]["ranges"], profiles="auto", end=END, head=None,
                 same_build=True, keep_stack=False)
        with tempfile.TemporaryDirectory() as out, mock.patch.object(pr_smoke.time, "time", return_value=END), \
                mock.patch.object(pr_smoke.stack, "stack_from", return_value=st), \
                mock.patch.object(pr_smoke.stack, "teardown"), mock.patch.object(pr_smoke, "source_supports_align", return_value=True):
            with self.assertRaisesRegex(RuntimeError, "stop before starting a stack"):
                pr_smoke.measure(a, shard, out, "base")
            self.assertEqual(st.mock_calls[:2], [mock.call.configure_history(out, pr_smoke.execution_order(runs), seed),
                                                mock.call.up()])

    def test_ordinary_controls_keep_cost_and_selected_historical_controls_get_input(self):
        sel = selection("metadata-freshness")
        names = sel["sets"]["metadata-freshness"]
        sel["sets"]["metadata-freshness"] = [n for n in names if "two days ago" not in n]
        plans, seed = pr_smoke.window_plan(args(), sel, END)
        self.assertEqual(seed, 3600 + pr_smoke.blocks_span(plans) + 900)
        sel["sets"]["metadata-freshness"] = [n for n in names if "two days ago" in n]
        self.assertGreater(pr_smoke.window_plan(args(), sel, END)[1], 49 * 3600)

    def test_historical_cells_fit_the_fixture_and_shards_drop_unrelated_ranges(self):
        all_sets = selection('metadata-freshness', "control")
        spec = read_json(os.path.join(pr_smoke.HERE, "shapes.json"))
        historical = next(sh for sh in spec["sets"]['metadata-freshness']["shapes"] if sh.get("end_offset"))
        name = historical["name"]
        all_sets["sets"]['metadata-freshness'] = [name]
        cells = {f"{next(iter(all_sets['sets']))}/{name}": ["1h", "6h", "24h"]}
        cells.update({f"control/{n}": ["1h"] for n in all_sets["sets"]["control"]})
        all_sets["runtime_proof"] = {"required": True, "cells": cells, "ranges": ["1h", "6h", "24h"]}
        shards = pr_smoke.split_selection(all_sets, 2, min_cost=1)
        short = next(s for s in shards if "control" in s["sets"])
        self.assertEqual(short["runtime_proof"]["ranges"], ["1h"])
        plans, seed = pr_smoke.window_plan(args(ranges=["1h","6h","24h"]), all_sets, END)
        last = perf_matrix.run_end_for(plans[0]["confirm_end"], historical, "24h", 6, 7)
        self.assertLessEqual(END - seed, last - 86400)

    def test_every_set_gets_its_own_block_and_the_seed_covers_all(self):
        sel = selection("control", "json-filter-pushdown", "metric-latency-gap")
        plans, seed_s = pr_smoke.window_plan(args(), sel, END)
        self.assertEqual([p["set"] for p in plans], list(sel["sets"]))
        self.assertEqual(len({p["end"] for p in plans}), 3)
        last = plans[-1]
        self.assertEqual(seed_s, 3600 + last["offset"] + last["span"] + 900)
        # the deepest window any pass can start from is inside the seeded data
        deepest = last["confirm_end"] - last["shift"] * 7 - 3600
        self.assertGreaterEqual(deepest, END - seed_s)

    def test_one_set_with_default_shift_costs_a_minute_over_the_old_window(self):
        plans, seed_s = pr_smoke.window_plan(args(), selection("control"), END)
        self.assertEqual(plans[0]["shift"], 60)
        self.assertEqual(seed_s, 3600 + 60 * (4 + 7) + 60 + 900)

    def test_a_shared_query_does_not_grow_the_seed(self):
        plans, seed_s = pr_smoke.window_plan(args(), selection("json-filter-pushdown", "control"), END)
        self.assertNotIn("gap", plans[0])
        self.assertEqual(plans[1]["offset"], plans[0]["span"])
        self.assertEqual(seed_s, 3600 + plans[0]["span"] + plans[1]["span"] + 900)

    def test_refresh_adds_to_the_seed_only_when_asked(self):
        sel = selection("control")
        plain = pr_smoke.window_plan(args(), sel, END)
        with_refresh = pr_smoke.window_plan(args(refresh_s=60), sel, END)
        self.assertGreater(with_refresh[1], plain[1])
        self.assertIsNone(plain[0][0]["refresh_end"])
        self.assertIsNotNone(with_refresh[0][0]["refresh_end"])

    def test_no_selected_set_still_plans(self):
        self.assertEqual(pr_smoke.window_plan(args(), {"run": True, "sets": {}}, END)[0], [])

    def test_the_real_shape_sets_never_repeat_a_window_across_sets(self):
        with open(os.path.join(pr_smoke.HERE, "shapes.json")) as f:
            spec = json.load(f)
        sel = selection(*spec["sets"])
        plans, _ = pr_smoke.window_plan(args(refresh_s=60), sel, END)
        seen = {}
        for plan in plans:
            for sh in spec["sets"][plan["set"]]["shapes"]:
                if sh.get("instant"):
                    rngs = ["instant"]
                else:
                    rngs = ["1h"]
                for rng in rngs:
                    ends = ([perf_matrix.run_end_for(plan["end"], sh, rng, i, 4) for i in range(4)] +
                            [perf_matrix.run_end_for(plan["confirm_end"], sh, rng, i, 7) for i in range(7)] +
                            [perf_matrix.run_end_for(plan["refresh_end"], sh, rng, i, 5, 60) for i in range(5)])
                    for e in ends:
                        key = (sh.get("query"), sh.get("path"), json.dumps(sh.get("params", {}), sort_keys=True), rng, e)
                        # Shapes of one set may share a URL on purpose (a refresh twin of a plain shape);
                        # a URL must never be sent by two different sets.
                        self.assertEqual(seen.setdefault(key, plan["set"]), plan["set"],
                                         f"{plan['set']}/{sh['name']} repeats a request of {seen[key]}")


class ArgsTest(unittest.TestCase):
    def run_main(self, *extra):
        with mock.patch.object(sys, "argv", ["pr_smoke.py", "--out", "/nonexistent-out", *extra]):
            return pr_smoke.main()

    def test_bad_refresh_interval_fails_before_the_stack_starts(self):
        with mock.patch.object(pr_smoke.stack, "stack_from") as stack_from, self.assertRaises(SystemExit) as raised, \
                contextlib.redirect_stderr(io.StringIO()):
            self.run_main("--ranges", "24h", "--refresh-s", "30")
        self.assertEqual(raised.exception.code, 2)
        stack_from.assert_not_called()

    def test_options_do_not_collide_with_the_stack_options(self):
        with mock.patch.object(sys, "argv", ["pr_smoke.py", "--help"]), self.assertRaises(SystemExit) as raised, \
                mock.patch("sys.stdout"):
            pr_smoke.main()
        self.assertEqual(raised.exception.code, 0)


class ConfirmTest(unittest.TestCase):
    def test_confirm_reports_every_measured_range_without_replacing_stable_timings(self):
        old = {"set": "control", "rows": [
            {"shape": "s", "range": "1h", "verdict": "slower"},
            {"shape": "s", "range": "6h", "verdict": "same", "p50": {"pr": 0.1},
             "step_matrix": {"matrix": [{"lookup": "miss"}]}}]}
        observation = {"lookup": "error", "code_match": False, "error_body_match": False}
        again = {"rows": [
            {"shape": "s", "range": "1h", "verdict": "same"},
            {"shape": "s", "range": "6h", "verdict": "slower", "p50": {"pr": 0.3},
             "step_matrix": {"matrix": [observation]}}]}
        with mock.patch.object(pr_smoke, "run_matrix", return_value=again), mock.patch.object(pr_smoke.stack, "log"):
            result = pr_smoke.confirm(old, args(), {"confirm_end": END}, None, "/out", [])
        stable = result["rows"][1]
        self.assertEqual(stable["verdict"], "same")
        self.assertEqual(stable["p50"], {"pr": 0.1})
        self.assertNotIn("confirmed", stable)
        self.assertEqual(stable["step_matrix"], {"matrix": [{"lookup": "miss"}], "confirm": [observation]})

    def test_confirm_preserves_distinct_original_window_proofs(self):
        old = {"set": "control", "valid": True, "rows": [{"shape": "s", "range": "1h", "verdict": "slower",
               "parity_vs_reference": "n/a", "original_window_correctness": {"matrix": {"proof": "first"}}}]}
        again = {"valid": True, "rows": [{"shape": "s", "range": "1h", "verdict": "same",
                 "parity_vs_reference": "same", "original_window_correctness": {"matrix": {"proof": "confirm"}}}]}
        old["rows"][0]["step_matrix"] = {"matrix": ["miss"], "refresh": ["partial"]}
        again["rows"][0]["step_matrix"] = {"matrix": ["hit"]}
        with mock.patch.object(pr_smoke, "run_matrix", return_value=again), mock.patch.object(pr_smoke.stack, "log"):
            result = pr_smoke.confirm(old, args(), {"confirm_end": END}, None, "/out", [])
        row = result["rows"][0]
        self.assertEqual(row["step_matrix"], {"matrix": ["miss"], "refresh": ["partial"], "confirm": ["hit"]})
        self.assertEqual(row["original_window_correctness"],
                         {"matrix": {"proof": "first"}, "confirm": {"proof": "confirm"}})
        self.assertEqual(row["parity_vs_reference"], "same")

    def test_confirm_uses_the_planned_end_and_keeps_the_refresh_columns(self):
        moved = {"set": "control", "valid": True, "rows": [
            {"shape": "s", "range": "1h", "verdict": "slower", "refresh": {"pr": 0.2}, "refresh_status": {"pr": "200"}},
            {"shape": "t", "range": "1h", "verdict": "same"}]}
        redo = {"set": "control", "valid": True, "restart_after": "0", "rows": [
            {"shape": "s", "range": "1h", "verdict": "same", "p50": {}}]}
        plan = {"confirm_end": END - 999}
        with mock.patch.object(pr_smoke, "run_matrix", return_value=redo) as run, \
                mock.patch.object(pr_smoke.stack, "log"):
            out = pr_smoke.confirm(moved, args(), plan, None, "/out", [("base", "u")])
        self.assertEqual(run.call_args.args[4], END - 999)
        self.assertEqual(run.call_args.args[7], 7)
        row = out["rows"][0]
        self.assertTrue(row["confirmed"])
        self.assertEqual(row["verdict"], "same")
        self.assertEqual(row["refresh"], {"pr": 0.2})
        self.assertEqual(row["refresh_status"], {"pr": "200"})

    def test_confirm_does_not_ask_loki_again_about_what_timed_out_in_the_first_pass(self):
        moved = {"set": "control", "valid": True, "rows": [{"shape": "s", "range": "1h", "verdict": "slower"}]}
        redo = {"set": "control", "valid": True, "restart_after": "0", "rows": [
            {"shape": "s", "range": "1h", "verdict": "same", "p50": {}}]}
        with mock.patch.object(pr_smoke, "run_matrix", return_value=redo) as run, \
                mock.patch.object(pr_smoke.stack, "log"):
            pr_smoke.confirm(moved, args(), {"confirm_end": END}, None, "/out", [("base", "u")])
        self.assertEqual(run.call_args.kwargs["extra"], ("--known-timeouts", "/out/raw-control.json"))


FIRST = ("json-filter-pushdown", "D volume, no filters")  # the same query as the control set's row below
REPEAT = ("control", "json volume no filters")


def cold_row(shape, loki_cold, served=False, status="200", rng="1h", **extra):
    row = {"shape": shape, "range": rng, "verdict": "same", "cold": {"base": 0.5, "pr": 0.5, "loki": loki_cold},
           "p50": {"base": 0.2, "pr": 0.2, "loki": 0.05}, "status": {"base": "200", "pr": "200", "loki": status},
           "parity_vs_reference": "same"}
    if served:
        row["cold_cache_served"] = ["loki"]
    row.update(extra)
    return row


def sums(first_row, repeat_row):
    return [{"set": FIRST[0], "reference": "loki", "rows": [first_row]},
            {"set": REPEAT[0], "reference": "loki", "rows": [repeat_row]}]


class ReuseFirstColdTest(unittest.TestCase):
    def test_distinct_matrix_cases_never_share_a_loki_cold_reference(self):
        shapes = pr_smoke.selection.load_shapes()["sets"]["mixed-parser-metrics"]["shapes"]
        self.assertNotEqual(perf_matrix.query_key(shapes[0]), perf_matrix.query_key(shapes[1]))
        rows = [{"set": "mixed-parser-metrics", "reference": "loki", "rows": [
            cold_row(shapes[0]["name"], 0.27), cold_row(shapes[1]["name"], 0.003, served=True)]}]
        result = pr_smoke.reuse_first_cold(rows)[0]["rows"][1]
        self.assertEqual(result["cold"]["loki"], 0.003)
        self.assertNotIn("loki_cold_reused_from", result)

    def test_a_cache_served_repeat_takes_the_first_sets_computed_cold(self):
        first, repeat = pr_smoke.reuse_first_cold(sums(cold_row(FIRST[1], 0.27), cold_row(REPEAT[1], 0.003, served=True)))
        self.assertEqual(first["rows"][0]["cold"]["loki"], 0.27)
        row = repeat["rows"][0]
        self.assertEqual(row["cold"]["loki"], 0.27)
        self.assertNotIn("cold_cache_served", row)
        self.assertEqual(row["loki_cold_reused_from"], {"set": FIRST[0], "shape": FIRST[1]})
        self.assertNotIn("loki_cold_reused_from", first["rows"][0])

    def test_other_targets_stay_marked_and_every_other_field_is_untouched(self):
        repeat = cold_row(REPEAT[1], 0.003, served=True, refresh={"loki": 0.04}, confirmed=True)
        repeat["cold_cache_served"] = ["base", "loki"]
        before = json.loads(json.dumps(repeat))
        row = pr_smoke.reuse_first_cold(sums(cold_row(FIRST[1], 0.27), repeat))[1]["rows"][0]
        self.assertEqual(row["cold_cache_served"], ["base"])
        for key in ("p50", "status", "verdict", "parity_vs_reference", "refresh", "confirmed"):
            self.assertEqual(row[key], before[key], key)
        self.assertEqual(row["cold"]["base"], before["cold"]["base"])

    def test_not_reused_when_the_first_occurrence_was_cache_served_or_not_200(self):
        for first in (cold_row(FIRST[1], 0.003, served=True), cold_row(FIRST[1], 0.01, status="502")):
            repeat = cold_row(REPEAT[1], 0.003, served=True)
            row = pr_smoke.reuse_first_cold(sums(first, repeat))[1]["rows"][0]
            self.assertEqual(row["cold"]["loki"], 0.003)
            self.assertEqual(row["cold_cache_served"], ["loki"])
            self.assertNotIn("loki_cold_reused_from", row)

    def test_a_repeat_whose_cold_was_computed_is_left_alone(self):
        row = pr_smoke.reuse_first_cold(sums(cold_row(FIRST[1], 0.27), cold_row(REPEAT[1], 0.31)))[1]["rows"][0]
        self.assertEqual(row["cold"]["loki"], 0.31)
        self.assertNotIn("loki_cold_reused_from", row)

    def test_a_different_range_is_a_different_extent(self):
        row = pr_smoke.reuse_first_cold(sums(cold_row(FIRST[1], 0.27), cold_row(REPEAT[1], 0.003, served=True, rng="3h")))[1]["rows"][0]
        self.assertEqual(row["cold"]["loki"], 0.003)
        self.assertEqual(row["cold_cache_served"], ["loki"])

    def test_a_different_query_is_not_reused(self):
        row = pr_smoke.reuse_first_cold(sums(cold_row(FIRST[1], 0.27), cold_row("logs plain", 0.003, served=True)))[1]["rows"][0]
        self.assertEqual(row["cold"]["loki"], 0.003)

    def test_the_first_occurrence_stays_the_reference_for_a_third_row(self):
        rows = sums(cold_row(FIRST[1], 0.27), cold_row(REPEAT[1], 0.003, served=True))
        rows.append({"set": "pattern-line-filter", "reference": "loki", "rows": []})
        out = pr_smoke.reuse_first_cold(rows)
        self.assertEqual(out[1]["rows"][0]["cold"]["loki"], 0.27)


class FakeProxy:
    """A started proxy build: its name, url and align state; stopping it is recorded."""

    def __init__(self, name, align="off", url=None):
        self.name, self.align, self.url, self.stopped = name, align, url or f"http://{name}", False
        self.log_path = f"/dev/null/{name}"

    def alive(self):
        return not self.stopped

    def stop(self):
        self.stopped = True


class MeasureTest(unittest.TestCase):
    def test_every_summary_is_marked_as_run_on_its_own_windows(self):
        st = mock.Mock(loki="http://loki")
        a = args(end=END, same_build=True, head=None, proxy_port=1, service="s", keep_stack=False)
        with mock.patch.object(pr_smoke.stack, "stack_from", return_value=st), \
                mock.patch.object(pr_smoke.stack, "build_and_seed", return_value={"pr": "/t"}), \
                mock.patch.object(pr_smoke.stack, "start_proxies",
                                  side_effect=lambda specs, out, st, svc, proxies, **kw: proxies.extend([FakeProxy("base"), FakeProxy("pr")])), \
                mock.patch.object(pr_smoke.stack, "probe_align_support", return_value=False), \
                mock.patch.object(pr_smoke.stack, "teardown"), \
                mock.patch.object(pr_smoke, "run_matrix",
                                  side_effect=lambda name, *a, **kw: {"set": name, "valid": True, "rows": []}), \
                tempfile.TemporaryDirectory() as tmp:
            out = pr_smoke.measure(a, selection("json-filter-pushdown", "control"), tmp, "base")
            saved = [read_json(os.path.join(tmp, f"summary-{s['set']}.json")) for s in out]
        self.assertEqual([s["set"] for s in out], ["json-filter-pushdown", "control"])
        self.assertTrue(all(s["isolated_windows"] is True for s in out))
        self.assertEqual(saved, out)  # the saved summaries carry the marker too


    def test_summary_files_are_written_after_the_reuse_step(self):
        st = mock.Mock(loki="http://loki")
        a = args(end=END, same_build=True, head=None, proxy_port=1, service="s", keep_stack=False)
        rows = {FIRST[0]: cold_row(FIRST[1], 0.27), REPEAT[0]: cold_row(REPEAT[1], 0.003, served=True)}
        with mock.patch.object(pr_smoke.stack, "stack_from", return_value=st), \
                mock.patch.object(pr_smoke.stack, "build_and_seed", return_value={"pr": "/t"}), \
                mock.patch.object(pr_smoke.stack, "start_proxies",
                                  side_effect=lambda specs, out, st, svc, proxies, **kw: proxies.extend([FakeProxy("base"), FakeProxy("pr")])), \
                mock.patch.object(pr_smoke.stack, "probe_align_support", return_value=False), \
                mock.patch.object(pr_smoke.stack, "teardown"), \
                mock.patch.object(pr_smoke, "run_matrix",
                                  side_effect=lambda name, *a, **kw: {"set": name, "valid": True, "reference": "loki",
                                                                      "rows": [rows[name]]}), \
                tempfile.TemporaryDirectory() as tmp:
            out = pr_smoke.measure(a, selection(FIRST[0], REPEAT[0]), tmp, "base")
            with open(os.path.join(tmp, f"summary-{REPEAT[0]}.json")) as f:
                saved = json.load(f)
        self.assertEqual(saved["rows"][0]["cold"]["loki"], 0.27)
        self.assertEqual(saved["rows"][0]["loki_cold_reused_from"], {"set": FIRST[0], "shape": FIRST[1]})
        self.assertNotIn("cold_cache_served", saved["rows"][0])
        self.assertTrue(saved["isolated_windows"])
        self.assertEqual(saved, out[1])


class CommandTest(unittest.TestCase):
    def test_refresh_pass_is_a_second_perf_matrix_call_with_its_own_end(self):
        st = mock.Mock(vl_container="vl", vl="http://vl")
        calls = []

        def fake_run(cmd, **kw):
            calls.append(cmd)

        summary = {"set": "control", "rows": []}
        with mock.patch.object(pr_smoke.subprocess, "run", side_effect=fake_run), \
                mock.patch("builtins.open", mock.mock_open(read_data=json.dumps(summary))):
            pr_smoke.run_matrix("control", ["s"], [("base", "u1"), ("pr", "u2"), ("loki", "u3")], args(), END, st,
                                "/out", 4, refresh=(END - 5000, 60, 5))
        matrix, refresh, report = calls
        self.assertNotIn("--refresh-s", matrix)
        self.assertEqual(matrix[matrix.index("--end") + 1], str(END))
        self.assertEqual(refresh[refresh.index("--refresh-s") + 1], "60")
        self.assertEqual(refresh[refresh.index("--end") + 1], str(END - 5000))
        self.assertEqual(refresh[refresh.index("--runs") + 1], "5")
        self.assertTrue(refresh[refresh.index("--out") + 1].endswith("raw-control-refresh.json"))
        self.assertEqual(report[report.index("--refresh") + 1], refresh[refresh.index("--out") + 1])
        # the refresh pass reads the first pass's timeouts from its raw file
        self.assertEqual(refresh[refresh.index("--known-timeouts") + 1], matrix[matrix.index("--out") + 1])
        self.assertNotIn("--known-timeouts", matrix)

    def test_default_run_makes_no_refresh_call(self):
        st = mock.Mock(vl_container="vl", vl="http://vl")
        calls = []
        with mock.patch.object(pr_smoke.subprocess, "run", side_effect=lambda cmd, **kw: calls.append(cmd)), \
                mock.patch("builtins.open", mock.mock_open(read_data=json.dumps({"set": "c", "rows": []}))):
            pr_smoke.run_matrix("control", None, [("base", "u1"), ("pr", "u2"), ("loki", "u3")], args(), END, st, "/out", 4)
        self.assertEqual(len(calls), 2)
        self.assertNotIn("--refresh", calls[1])


def spec_names(*sets):
    with open(os.path.join(pr_smoke.HERE, "shapes.json")) as f:
        spec = json.load(f)
    return spec, {"run": True, "sets": {n: [s["name"] for s in spec["sets"][n]["shapes"]] for n in sets}}


class WindowAgeTest(unittest.TestCase):
    def raw(self, rows):
        path = os.path.join(self.tmp, "raw.json")
        with open(path, "w") as f:
            json.dump({"rows": rows}, f)
        return path

    def setUp(self):
        self.tmp = tempfile.mkdtemp()

    def test_ages_are_request_time_minus_window_end_over_the_sent_requests_only(self):
        path = self.raw([{"at": 1000, "end": 940}, {"at": 1100, "end": 760}, {"end": 1}, {"at": 5, "end": None}])
        self.assertEqual(pr_smoke.window_ages(path), (60, 340))

    def test_a_window_that_ends_after_its_request_is_a_negative_age(self):
        self.assertEqual(pr_smoke.window_ages(self.raw([{"at": 1000, "end": 1060}, {"at": 1000, "end": 900}])), (-60, 100))

    def test_no_timed_request_no_ages(self):
        self.assertIsNone(pr_smoke.window_ages(self.raw([{"end": 5}])))

    def test_the_ages_of_every_pass_of_every_set_go_into_the_profiles_meta(self):
        out = tempfile.mkdtemp()
        for suffix, rows in (("", [{"at": 100, "end": 40}]), ("-refresh", [{"at": 100, "end": 90}]),
                             ("-confirm", [{"at": 100, "end": 300}])):
            with open(pr_smoke.raw_path(out, "control", "loki-defaults", suffix), "w") as f:
                json.dump({"rows": rows}, f)
        entry = {}
        pr_smoke.note_ages(entry, out, "control", "loki-defaults")
        self.assertEqual(entry["window_age_s"], [-200, 60])
        pr_smoke.note_ages(entry, out, "missing", "loki-defaults")   # a set with no files changes nothing
        self.assertEqual(entry["window_age_s"], [-200, 60])


class PlanProfilesTest(unittest.TestCase):
    def test_range_metric_shapes_are_the_ones_the_flag_changes(self):
        self.assertTrue(pr_smoke.range_metric({"query": "sum(rate({a=\"b\"}[1m]))"}))
        self.assertFalse(pr_smoke.range_metric({"query": "x", "instant": True}))
        self.assertFalse(pr_smoke.range_metric({"query": "{a=\"b\"}", "logs": True}))
        self.assertFalse(pr_smoke.range_metric({"path": "/loki/api/v1/labels"}))

    def test_auto_runs_defaults_for_everything_and_aligned_for_range_metric_shapes_when_a_build_supports_the_flag(self):
        spec, sel = spec_names("control")
        runs, skipped = pr_smoke.plan_profiles("auto", sel, spec, True)
        self.assertEqual(skipped, {})
        # window order is execution order: loki-defaults runs on the Loki the seed wrote to, aligned on a recreated one
        self.assertEqual([r[0] for r in runs], ["loki-defaults", "aligned"])
        self.assertEqual(pr_smoke.execution_order(runs), ["loki-defaults", "aligned"])
        defaults, aligned = runs
        by_name = {s["name"]: s for s in spec["sets"]["control"]["shapes"]}
        self.assertEqual(defaults[2], sel["sets"]["control"])
        self.assertTrue(aligned[2] and all(pr_smoke.range_metric(by_name[n]) for n in aligned[2]))
        self.assertLess(len(aligned[2]), len(defaults[2]))

    def test_auto_skips_aligned_when_no_build_supports_the_flag_and_says_why(self):
        spec, sel = spec_names("control")
        runs, skipped = pr_smoke.plan_profiles("auto", sel, spec, False)
        self.assertEqual({r[0] for r in runs}, {"loki-defaults"})
        self.assertIn("not like-for-like", skipped["aligned"])

    def test_explicit_modes_run_what_they_name_even_unsupported(self):
        spec, sel = spec_names("control")
        both, _ = pr_smoke.plan_profiles("both", sel, spec, False)
        self.assertEqual([(r[0], len(r[2])) for r in both],
                         [("loki-defaults", len(sel["sets"]["control"])), ("aligned", len(sel["sets"]["control"]))])
        self.assertEqual([r[0] for r in pr_smoke.plan_profiles("aligned", sel, spec, False)[0]], ["aligned"])
        self.assertEqual([r[0] for r in pr_smoke.plan_profiles("loki-defaults", sel, spec, True)[0]], ["loki-defaults"])

    def test_a_set_with_no_range_metric_shape_has_no_aligned_run(self):
        spec = {"sets": {"meta": {"shapes": [{"name": "labels", "path": "/loki/api/v1/labels"}]}}}
        runs, skipped = pr_smoke.plan_profiles("auto", {"sets": {"meta": ["labels"]}}, spec, True)
        self.assertEqual([r[0] for r in runs], ["loki-defaults"])
        self.assertIn("aligned", skipped)

    def test_source_support_reads_main_go_at_a_ref(self):
        self.assertFalse(pr_smoke.source_supports_align("no-such-ref"))
        with tempfile.TemporaryDirectory() as repo:
            def git(*a):
                subprocess = pr_smoke.subprocess
                subprocess.run(["git", "-C", repo, "-c", "user.name=t", "-c", "user.email=t@e.x",
                                "-c", "commit.gpgsign=false", "-c", "tag.gpgsign=false", *a], check=True, capture_output=True)
            git("init", "-q")
            os.makedirs(os.path.join(repo, "cmd/proxy"))
            path = os.path.join(repo, "cmd/proxy/main.go")
            for text, tag in (("x", "old"), ('fs.Bool("align-queries-with-step", false, "")', "new")):
                with open(path, "w") as f:
                    f.write(text)
                git("add", ".")
                git("commit", "-q", "-m", tag)
                git("tag", tag)
            self.assertFalse(pr_smoke.source_supports_align("old", repo))
            self.assertTrue(pr_smoke.source_supports_align("new", repo))
            self.assertTrue(pr_smoke.source_supports_align(None, repo))  # the working tree


class ProfileWindowsTest(unittest.TestCase):
    def test_every_profile_run_gets_its_own_block_and_the_seed_covers_them_all(self):
        spec, sel = spec_names("control")
        runs, _ = pr_smoke.plan_profiles("both", sel, spec, True)
        plans, seed_s = pr_smoke.window_plan(args(), sel, END, runs)
        self.assertEqual([p["profile"] for p in plans], ["loki-defaults", "aligned"])
        self.assertEqual(len({p["end"] for p in plans}), 2)
        self.assertEqual(plans[1]["offset"], plans[0]["span"])
        self.assertEqual(seed_s, 3600 + plans[1]["offset"] + plans[1]["span"] + 900)
        # a second profile costs the first block of windows in data, not a second seed
        _, alone = pr_smoke.window_plan(args(), sel, END, runs[:1])
        self.assertEqual(seed_s - alone, plans[0]["span"])

    def test_without_runs_the_plan_is_the_old_one_with_no_profile(self):
        plans, _ = pr_smoke.window_plan(args(), selection("control"), END)
        self.assertEqual(plans[0]["profile"], "")


class RunMatrixProfileTest(unittest.TestCase):
    def test_profile_and_unaligned_builds_go_to_the_matrix_the_files_and_the_summary(self):
        st = mock.Mock(vl_container="vl", vl="http://vl")
        calls = []
        with mock.patch.object(pr_smoke.subprocess, "run", side_effect=lambda cmd, **kw: calls.append(cmd)), \
                mock.patch("builtins.open", mock.mock_open(read_data=json.dumps({"set": "control", "rows": []}))):
            pr_smoke.run_matrix("control", ["s"], [("base", "u1"), ("pr", "u2"), ("loki", "u3")], args(), END, st, "/out",
                                4, profile="aligned", unlike=["base"])
        matrix, report = calls
        self.assertEqual(matrix[matrix.index("--profile") + 1], "aligned")
        self.assertEqual(matrix[matrix.index("--not-like-for-like") + 1], "base")
        self.assertTrue(matrix[matrix.index("--out") + 1].endswith("raw-control-aligned.json"))
        self.assertTrue(report[report.index("--save") + 1].endswith("summary-control-aligned.json"))

    def test_no_profile_leaves_the_old_names_and_flags(self):
        st = mock.Mock(vl_container="vl", vl="http://vl")
        calls = []
        with mock.patch.object(pr_smoke.subprocess, "run", side_effect=lambda cmd, **kw: calls.append(cmd)), \
                mock.patch("builtins.open", mock.mock_open(read_data=json.dumps({"set": "c", "rows": []}))):
            pr_smoke.run_matrix("control", None, [("base", "u1"), ("pr", "u2"), ("loki", "u3")], args(), END, st, "/out", 4)
        self.assertNotIn("--profile", calls[0])
        self.assertNotIn("--not-like-for-like", calls[0])


class ConfirmColdTest(unittest.TestCase):
    def moved(self, **first):
        row = {"shape": "s", "range": "1h", "verdict": "slower", "cold": {"base": 0.5, "pr": 0.9, "loki": 0.2},
               "p50": {}, **first}
        return {"set": "control", "valid": True, "profile": "aligned", "not_like_for_like": ["base"], "reference": "loki",
                "rows": [row]}

    def redo(self, **row):
        base = {"shape": "s", "range": "1h", "verdict": "same", "cold": {"base": 0.05, "pr": 0.06, "loki": 0.003},
                "p50": {}}
        return {"set": "control", "valid": True, "restart_after": "0", "rows": [{**base, **row}]}

    def confirm(self, first, again):
        with mock.patch.object(pr_smoke, "run_matrix", return_value=again) as run, mock.patch.object(pr_smoke.stack, "log"):
            out = pr_smoke.confirm(first, args(), {"confirm_end": END}, None, "/out", [("base", "u")])
        return out["rows"][0], run

    def test_a_cache_served_confirm_cold_is_replaced_by_the_first_pass_for_every_target(self):
        row, _ = self.confirm(self.moved(reuse={"pr": {"cold": {"cpu_seconds": 2}}}),
                              self.redo(cold_cache_served=["loki"], reuse={"pr": {"cold": {"cpu_seconds": 0.01}, "repeat": {"cpu_seconds": 0.005}}}))
        self.assertEqual(row["cold"], {"base": 0.5, "pr": 0.9, "loki": 0.2})
        self.assertNotIn("cold_cache_served", row)
        self.assertTrue(row["cold_from_first_pass"])
        self.assertTrue(row["confirmed"])
        self.assertEqual(row["verdict"], "same")  # only the cold columns come from the first pass
        self.assertEqual(row["reuse"]["pr"]["cold"]["cpu_seconds"], 2)
        self.assertEqual(row["reuse"]["pr"]["repeat"]["cpu_seconds"], 0.005)

    def test_a_first_pass_cold_that_was_served_keeps_its_mark_when_the_confirm_was_served_too(self):
        row, _ = self.confirm(self.moved(cold_cache_served=["loki"]), self.redo(cold_cache_served=["loki"]))
        self.assertEqual(row["cold"]["loki"], 0.2)
        self.assertEqual(row["cold_cache_served"], ["loki"])

    def test_a_computed_confirm_cold_stands(self):
        row, _ = self.confirm(self.moved(), self.redo())
        self.assertEqual(row["cold"]["loki"], 0.003)
        self.assertNotIn("cold_from_first_pass", row)

    def test_the_rerun_keeps_the_profile_the_unaligned_builds_and_the_first_pass_timeouts(self):
        _, run = self.confirm(self.moved(), self.redo())
        self.assertEqual(run.call_args.kwargs["profile"], "aligned")
        self.assertEqual(run.call_args.kwargs["unlike"], ["base"])
        self.assertEqual(run.call_args.kwargs["extra"], ("--known-timeouts", "/out/raw-control-aligned.json"))


class MeasureProfilesTest(unittest.TestCase):
    """measure() with both profiles: Loki moves between them, every profile starts its own proxies and stops them."""

    def run_measure(self, supported, mode="both", sets=("control",)):
        return self.run_measure_with(supported, mode, sets)

    def run_measure_with(self, supported, mode="both", sets=("control",), st_setup=None, **argv):
        events = []
        st = mock.Mock(loki="http://loki")
        st.set_profile.side_effect = lambda profile, *a, **kw: events.append(("loki", profile)) or {"p": profile}
        if st_setup:
            st_setup(st, events)
        a = args(end=argv.get("end", END), end_lead=argv.get("end_lead", 0), same_build=False, head=None,
                 proxy_port=1, service="s", keep_stack=False, profiles=mode)
        made = []

        def start(specs, out, stack_, svc, proxies, profile="", supported=None):
            for name, _, _, port in specs:
                p = FakeProxy(name, "on" if profile == "aligned" and supported[name] else
                              "unsupported" if profile == "aligned" else "off")
                p.profile = profile
                proxies.append(p)
                made.append(p)
            events.append(("proxies", profile))

        def matrix(name, shapes, targets, args_, end, st_, out, runs, **kw):
            events.append(("matrix", kw.get("profile"), name, tuple(kw.get("unlike") or ())))
            return {"set": name, "valid": True, "reference": "loki", "profile": kw.get("profile"),
                    "not_like_for_like": list(kw.get("unlike") or ()), "rows": []}

        meta = {}
        with mock.patch.object(pr_smoke.stack, "stack_from", return_value=st), \
                mock.patch.object(pr_smoke.stack, "build_and_seed", return_value={"pr": "/t", "base": "/t"}), \
                mock.patch.object(pr_smoke.stack, "start_proxies", side_effect=start), \
                mock.patch.object(pr_smoke.stack, "probe_align_support", side_effect=lambda b: supported[os.path.basename(b)[len("proxy-"):]]), \
                mock.patch.object(pr_smoke, "source_supports_align", return_value=any(supported.values())), \
                mock.patch.object(pr_smoke.stack, "teardown"), mock.patch.object(pr_smoke, "run_matrix", side_effect=matrix), \
                tempfile.TemporaryDirectory() as tmp:
            out = pr_smoke.measure(a, selection(*sets), tmp, "base", meta)
        return out, events, made, meta

    def test_defaults_then_aligned_with_the_loki_moved_between_and_the_proxies_restarted(self):
        out, events, made, meta = self.run_measure({"base": False, "pr": True})
        self.assertEqual([e for e in events if e[0] != "matrix"],
                         [("loki", "loki-defaults"), ("proxies", "loki-defaults"), ("loki", "aligned"), ("proxies", "aligned")])
        self.assertEqual([(e[1], e[3]) for e in events if e[0] == "matrix"],
                         [("loki-defaults", ()), ("aligned", ("base",))])  # the base build is not like-for-like in aligned
        self.assertTrue(all(p.stopped for p in made))  # each profile's processes are stopped when it is done
        self.assertEqual([s["profile"] for s in out], ["loki-defaults", "aligned"])
        # only the second profile ran on a Loki recreated on the seeded data
        self.assertEqual([s["loki_restarted"] for s in out], [False, True])
        self.assertEqual(meta["align_flag_supported"], {"base": False, "pr": True})
        self.assertEqual(meta["profiles"]["aligned"]["not_like_for_like"], ["base"])
        self.assertEqual(meta["profiles"]["aligned"]["proxy_align"], {"base": "unsupported", "pr": "on"})
        self.assertEqual(meta["profiles"]["loki-defaults"]["not_like_for_like"], [])
        self.assertEqual(set(meta["phases_s"]) >= {"stack_up", "seed_and_build", "aligned:matrix", "loki-defaults:matrix"}, True)

    def test_a_loki_that_exits_during_a_pass_stops_the_run_with_its_evidence(self):
        """Loki 3.7.10 can exit on its own (grafana/loki#23075) and Docker restarts it: the answers of that pass are
        partly a dead or a just-restarted process's, so the run does not complete, and it says why."""
        def setup(st, events):
            counts = iter([0, 0, 0, 1])  # loki-defaults: ready, after its set; aligned: ready, after its set
            st.loki_restart_count.side_effect = lambda: next(counts)
            st.capture_backends.side_effect = lambda prefix, phase, *a, **kw: events.append(("evidence", prefix, phase))
        with self.assertRaises(RuntimeError) as raised:
            self.run_measure_with({"base": True, "pr": True}, st_setup=setup)
        self.assertIn("Loki exited during the aligned pass of control", str(raised.exception))
        self.assertIn("RestartCount 0 to 1", str(raised.exception))
        # A pass that went well keeps its evidence too; a broken one gets its own.
        events = []
        def capture(st, sink):
            counts = iter([0, 0, 0, 1])
            st.loki_restart_count.side_effect = lambda: next(counts)
            st.capture_backends.side_effect = lambda prefix, phase, *a, **kw: events.append((prefix, phase))
        with self.assertRaises(RuntimeError):
            self.run_measure_with({"base": True, "pr": True}, st_setup=capture)
        self.assertEqual(events, [("profile-loki-defaults", "measure"), ("measure-aligned", "measure")])

    def test_a_profile_loki_that_never_gets_ready_leaves_its_evidence(self):
        events = []
        def setup(st, sink):
            st.set_profile.side_effect = RuntimeError("Loki not ready at http://loki/ready")
            st.capture_backends.side_effect = lambda prefix, phase, error=None, **kw: events.append((prefix, phase, str(error)))
        with self.assertRaises(RuntimeError):
            self.run_measure_with({"base": True, "pr": True}, st_setup=setup)
        self.assertEqual(events, [("profile-loki-defaults", "set_profile", "Loki not ready at http://loki/ready")])

    def test_auto_without_a_build_that_supports_the_flag_runs_defaults_only_and_records_why(self):
        out, events, made, meta = self.run_measure({"base": False, "pr": False}, mode="auto")
        self.assertEqual([e[:2] for e in events if e[0] == "matrix"], [("matrix", "loki-defaults")])
        self.assertFalse(meta["profiles"]["aligned"]["ran"])
        self.assertIn("not like-for-like", meta["profiles"]["aligned"]["why_not"])
        self.assertTrue(meta["profiles"]["loki-defaults"]["ran"])

    def test_reuse_of_a_repeated_loki_cold_stays_within_a_profile(self):
        rows = {"aligned": cold_row(FIRST[1], 0.27), "loki-defaults": cold_row(REPEAT[1], 0.003, served=True)}
        out = pr_smoke.reuse_per_profile([
            {"set": FIRST[0], "reference": "loki", "profile": "aligned", "rows": [rows["aligned"]]},
            {"set": REPEAT[0], "reference": "loki", "profile": "loki-defaults", "rows": [rows["loki-defaults"]]}])
        # the other profile's Loki computed the first; this profile's Loki has not: nothing is borrowed
        self.assertEqual(out[1]["rows"][0]["cold"]["loki"], 0.003)
        self.assertEqual(out[1]["rows"][0]["cold_cache_served"], ["loki"])


class DailyProfilesTest(unittest.TestCase):
    """daily.main() with both profiles: the order, the per-profile summaries and the files they are written to."""

    def run_daily(self, supported, *extra):
        import daily
        events, written = [], []
        st = mock.Mock(loki="http://loki")
        st.set_profile.side_effect = lambda profile, *a, **kw: events.append(("loki", profile)) or {"p": profile}

        self.extras, self.calls_header = [], []

        def start(specs, out, st_, svc, proxies, profile="", supported=None, calls_header=None):
            self.calls_header.append(calls_header)
            for name, _, _, _ in specs:
                proxies.append(FakeProxy(name, "on" if profile == "aligned" and supported[name] else
                                         "unsupported" if profile == "aligned" else "off"))
            events.append(("proxies", profile))

        def matrix(name, shapes, targets, args_, end, st_, out, runs, **kw):
            self.extras.append(kw.get("extra"))
            events.append(("matrix", kw["profile"], name, len(shapes), tuple(kw["unlike"])))
            return {"set": name, "profile": kw["profile"], "valid": True, "date": "2026-10-28", "label": "daily",
                    "candidate": "main", "baseline": "release", "reference": "loki", "runs": 3, "rows": []}

        argv = ["daily.py", "--sets", "control,pattern-line-filter", "--max-range", "1h", "--runs", "3",
                "--baseline-ref", "v1.0.0", *extra]
        with tempfile.TemporaryDirectory() as tmp, \
                mock.patch.object(sys, "argv", [*argv, "--out", tmp]), \
                mock.patch.object(daily.stack, "stack_from", return_value=st), \
                mock.patch.object(daily.stack, "build_and_seed", return_value={"main": "/t", "release": "/t"}), \
                mock.patch.object(daily.stack, "start_proxies", side_effect=start), \
                mock.patch.object(daily.stack, "probe_align_support",
                                  side_effect=lambda b: supported[os.path.basename(b)[len("proxy-"):]]), \
                mock.patch.object(daily.stack, "probe_calls_header_support", side_effect=lambda b: b.endswith("proxy-main")), \
                mock.patch.object(daily.stack, "teardown"), mock.patch.object(daily.stack, "log"), \
                mock.patch.object(daily.pr_smoke, "source_supports_align", return_value=any(supported.values())), \
                mock.patch.object(daily.pr_smoke, "git", return_value="a" * 40), \
                mock.patch.object(daily.pr_smoke, "run_matrix", side_effect=matrix):
            code = daily.main()
            meta = read_json(os.path.join(tmp, "meta.json")) if os.path.exists(os.path.join(tmp, "meta.json")) else {}
        return code, events, meta

    def test_the_smoke_measures_an_exact_repeat_and_the_builds_that_know_the_header_get_it(self):
        _, events, _ = self.run_daily({"release": False, "main": True}, "--no-write", "--smoke")
        self.assertTrue(self.extras)
        for extra in self.extras:
            self.assertIn("--exact-repeat", extra)
            self.assertIn("--proxy-metrics", extra)
        self.assertEqual(self.calls_header[0], {"release": False, "main": True})
        # The full run keeps its single repeat: the exact repeat is the smoke's.
        self.run_daily({"release": False, "main": True}, "--no-write")
        for extra in self.extras:
            self.assertNotIn("--exact-repeat", extra)

    def test_both_profiles_run_in_order_when_a_build_supports_the_flag(self):
        code, events, meta = self.run_daily({"release": False, "main": True}, "--no-write")
        self.assertEqual(code, 0)
        self.assertEqual([e[:2] for e in events if e[0] != "matrix"],
                         [("loki", "loki-defaults"), ("proxies", "loki-defaults"), ("loki", "aligned"), ("proxies", "aligned")])
        matrices = [e for e in events if e[0] == "matrix"]
        self.assertEqual(sorted((e[1], e[2]) for e in matrices),
                         [("aligned", "control"), ("aligned", "pattern-line-filter"),
                          ("loki-defaults", "control"), ("loki-defaults", "pattern-line-filter")])
        self.assertEqual([e[4] for e in matrices if e[1] == "aligned"], [("release",)] * 2)  # unaligned build marked
        self.assertEqual([e[4] for e in matrices if e[1] == "loki-defaults"], [()] * 2)
        aligned_control = next(e for e in matrices if e[1] == "aligned" and e[2] == "control")
        defaults_control = next(e for e in matrices if e[1] == "loki-defaults" and e[2] == "control")
        self.assertLess(aligned_control[3], defaults_control[3])   # aligned: range-metric shapes only
        self.assertTrue(meta["profiles"]["aligned"]["ran"] and meta["profiles"]["loki-defaults"]["ran"])

    def test_without_a_build_that_supports_the_flag_only_loki_defaults_runs(self):
        code, events, meta = self.run_daily({"release": False, "main": False}, "--no-write")
        self.assertEqual({e[1] for e in events if e[0] == "matrix"}, {"loki-defaults"})
        self.assertFalse(meta["profiles"]["aligned"]["ran"])
        self.assertIn("not like-for-like", meta["profiles"]["aligned"]["why_not"])

    def run_written(self, full):
        """(code, files results/ got, the write_history call) of a weekly run of the two test sets; full: that is the whole
        weekly run (the history's definition of one is patched down to these sets, 1h and 3 runs)."""
        import daily
        patches = [mock.patch.object(daily.history, "FULL_RUNS", 3), mock.patch.object(daily.history, "FULL_MAX_RANGE", "1h"),
                   mock.patch.object(daily.history, "full_ranges",
                                     lambda spec, n: {"1h"} if n in ("control", "pattern-line-filter") else None)] if full else []
        with tempfile.TemporaryDirectory() as results, tempfile.TemporaryDirectory() as hist:
            with mock.patch.object(daily, "RESULTS", results), mock.patch.object(daily.history, "HISTORY", hist), \
                    mock.patch.object(daily, "write_history", return_value=[]) as write_history, \
                    mock.patch.object(daily.subprocess, "run"):
                for p in patches:
                    p.start()
                try:
                    code, _, _ = self.run_daily({"release": False, "main": True})
                finally:
                    for p in patches:
                        p.stop()
            return code, sorted(os.listdir(results)), write_history.call_args.args[0]

    def test_a_run_that_is_not_the_full_daily_run_leaves_the_results_alone_but_enters_the_history(self):
        code, files, appended = self.run_written(full=False)
        self.assertEqual(code, 0)
        self.assertEqual(files, [])
        self.assertEqual(sorted({s["profile"] for s in appended}), ["aligned", "loki-defaults"])
        for s in appended:  # every summary of the run names it, and shares one stamp
            self.assertRegex(s["measured_at"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$")
            self.assertEqual(s["date"], s["measured_at"][:10])
        self.assertEqual(len({s["measured_at"] for s in appended}), 1)

    def test_the_summaries_of_the_second_profile_go_to_their_own_files(self):
        code, files, appended = self.run_written(full=True)
        self.assertEqual(code, 0)
        self.assertEqual(files,
                         ["daily-control.json", "daily-control.loki-defaults.json",
                          "daily-pattern-line-filter.json", "daily-pattern-line-filter.loki-defaults.json"])
        self.assertEqual(sorted({s["profile"] for s in appended}), ["aligned", "loki-defaults"])


if __name__ == "__main__":
    unittest.main()


def shard_summary(set_name, shape="logs plain", profile="loki-defaults", restarts=("0", "0"), valid=True):
    return {"set": set_name, "profile": profile, "baseline": "base", "candidate": "pr", "reference": "loki", "runs": 4,
            "valid": valid, "restart_before": restarts[0], "restart_after": restarts[1],
            "rows": [{"shape": shape, "range": "1h", "verdict": "same", "p50": {"base": 0.2, "pr": 0.21, "loki": 0.1},
                      "cold": {"base": 0.4, "pr": 0.42, "loki": 0.3}, "status": {"base": "200", "pr": "200", "loki": "200"},
                      "parity_vs_reference": "same", "baseline_parity_vs_reference": "same"}]}


def write_shard(d, sets, verdict_exit=0, elapsed=300, restarts=("0", "0")):
    os.makedirs(d, exist_ok=True)
    with open(os.path.join(d, "selection.json"), "w") as f:
        json.dump({"run": True, "sets": {s: ["logs plain"] for s in sets}}, f)
    for s in sets:
        pr_smoke.write_summaries([shard_summary(s, restarts=restarts)], d)
    with open(os.path.join(d, "meta.json"), "w") as f:
        json.dump({"base": "a" * 40, "head": "b" * 40, "runs": 4, "ranges": ["1h"], "noise": 0.3, "min_delta": 0.1,
                   "elapsed_s": elapsed, "phases_s": {"stack_up": 30}, "quiet_wait_s": 1.5,
                   "profiles": {"loki-defaults": {"ran": True}, "aligned": {"ran": False, "why_not": "none"}}}, f)
    if verdict_exit is not None:
        with open(os.path.join(d, "verdict.json"), "w") as f:
            json.dump({"exit": verdict_exit}, f)


def merge_args(sel_path, dirs):
    return type("Args", (), dict(selection=sel_path, merge=dirs, over_2x_baseline="", over_2x_loki="fail",
                                 baseline_candidate="", base="HEAD^1", head="HEAD", profiles="auto", runs=4, confirm_runs=7, refresh_s=0, refresh_runs=5))()


class ShardTest(unittest.TestCase):
    def spec(self, sizes):
        """A shapes.json-like spec with one set per size, each shape a log shape (one pass)."""
        return {"sets": {name: {"shapes": [{"name": f"s{i}", "logs": True} for i in range(n)]}
                         for name, n in sizes.items()}}

    def sel(self, sizes):
        return {"run": True, "why": {}, "sets": {name: [f"s{i}" for i in range(n)] for name, n in sizes.items()}}

    def test_every_set_lands_in_exactly_one_shard_in_selection_order(self):
        sizes = {"a": 30, "b": 5, "c": 22, "d": 18, "e": 9, "f": 40, "g": 3}
        shards = pr_smoke.split_selection(self.sel(sizes), 4, self.spec(sizes), min_cost=10)
        self.assertEqual(len(shards), 4)
        names = [n for sh in shards for n in sh["sets"]]
        self.assertEqual(sorted(names), sorted(sizes))
        order = list(sizes)
        for sh in shards:
            self.assertEqual(list(sh["sets"]), sorted(sh["sets"], key=order.index))
            self.assertTrue(sh["run"])
        self.assertEqual(pr_smoke.split_selection(self.sel(sizes), 4, self.spec(sizes), min_cost=10), shards)

    def test_the_split_is_balanced(self):
        sizes = {"a": 30, "b": 5, "c": 22, "d": 18, "e": 9, "f": 40, "g": 3, "h": 12}
        shards = pr_smoke.split_selection(self.sel(sizes), 4, self.spec(sizes), min_cost=10)
        loads = [sum(sizes[n] for n in sh["sets"]) for sh in shards]
        self.assertLessEqual(max(loads) - min(loads), max(sizes.values()))

    def test_a_small_selection_stays_one_shard(self):
        sizes = {"a": 10, "b": 12}
        self.assertEqual(len(pr_smoke.split_selection(self.sel(sizes), 4, self.spec(sizes), min_cost=40)), 1)
        self.assertEqual(len(pr_smoke.split_selection(self.sel(sizes), 4, self.spec(sizes), min_cost=11)), 2)

    def test_no_more_shards_than_sets(self):
        sizes = {"a": 100, "b": 100}
        self.assertEqual(len(pr_smoke.split_selection(self.sel(sizes), 4, self.spec(sizes), min_cost=10)), 2)

    def test_range_metric_shapes_count_twice(self):
        spec = {"sets": {"m": {"shapes": [{"name": "s0"}, {"name": "s1", "instant": True}]}}}
        self.assertEqual(pr_smoke.set_costs({"sets": {"m": ["s0", "s1"]}}, spec), {"m": 3})

    def test_a_set_cost_factor_multiplies_its_cost_and_spreads_the_heavy_sets(self):
        spec = {"sets": {"heavy-a": {"cost_factor": 20, "shapes": [{"name": "s0"}]},
                         "heavy-b": {"cost_factor": 20, "shapes": [{"name": "s0"}]},
                         **{f"plain-{i}": {"shapes": [{"name": "s0"}, {"name": "s1"}]} for i in range(6)}}}
        sel = {"run": True, "sets": {name: [shape["name"] for shape in group["shapes"]] for name, group in spec["sets"].items()}}
        costs = pr_smoke.set_costs(sel, spec)
        self.assertEqual((costs["heavy-a"], costs["plain-0"]), (40, 4))  # a range shape counts twice, the factor multiplies
        shards = pr_smoke.split_selection(sel, 4, spec, min_cost=4)
        homes = {name: i for i, shard in enumerate(shards) for name in shard["sets"]}
        self.assertNotEqual(homes["heavy-a"], homes["heavy-b"])
        loads = [sum(costs[n] for n in shard["sets"]) for shard in shards]
        self.assertLessEqual(max(loads), 40 + 4)

    def test_a_shape_cost_factor_multiplies_only_its_cells(self):
        spec = {"sets": {"m": {"shapes": [{"name": "heavy", "cost_factor": 14}, {"name": "plain"}]},
                         "f": {"cost_factor": 2, "shapes": [{"name": "heavy", "cost_factor": 3}]}}}
        costs = pr_smoke.set_costs({"sets": {"m": ["heavy", "plain"], "f": ["heavy"]}}, spec)
        self.assertEqual(costs, {"m": 14 * 2 + 2, "f": 2 * 3 * 2})  # range shapes count twice, both factors multiply
        self.assertEqual(pr_smoke.set_costs({"sets": {"m": ["plain"]}}, spec), {"m": 2})  # unselected, uncounted

    def test_b2_carries_its_measured_shape_factor_and_gets_a_shard_of_its_own(self):
        with open(os.path.join(pr_smoke.HERE, "shapes.json")) as f:
            spec = json.load(f)
        b2 = next(sh for sh in spec["sets"]["aggregation-over-binary"]["shapes"] if sh["name"].startswith("B2 "))
        self.assertGreaterEqual(b2.get("cost_factor", 1), 14)
        # The #1770 shard that was cancelled: B2 beside control, extracted-pushdown and keep-matchers.
        sel = {"run": True, "sets": {"control": [sh["name"] for sh in spec["sets"]["control"]["shapes"]],
                                     "extracted-pushdown": [sh["name"] for sh in spec["sets"]["extracted-pushdown"]["shapes"]],
                                     "aggregation-over-binary": [b2["name"]],
                                     "keep-matchers": [sh["name"] for sh in spec["sets"]["keep-matchers"]["shapes"]]}}
        shards = pr_smoke.split_selection(sel, 4, spec)
        home = next(sh for sh in shards if "aggregation-over-binary" in sh["sets"])
        self.assertEqual(list(home["sets"]), ["aggregation-over-binary"])

    def test_an_end_offset_counts_in_a_cells_history(self):
        # 24h ending two days ago seeds 72 hours: a long-history set although no range is over 24h.
        spec = {"ranges": {"1h": [3600, 5], "24h": [86400, 60]},
                "sets": {"fresh": {"ranges": ["1h", "24h"], "shapes": [{"name": "now"}, {"name": "old", "end_offset": 172800}]},
                         "plain": {"ranges": ["1h", "24h"], "shapes": [{"name": "s0"}]}}}
        sel = {"run": True, "sets": {"fresh": ["now", "old"], "plain": ["s0"]},
               "runtime_proof": {"required": True, "cells": {"fresh/now": ["1h", "24h"], "fresh/old": ["1h", "24h"], "plain/s0": ["1h", "24h"]}}}
        self.assertEqual(pr_smoke.long_history_sets(sel, spec), {"fresh"})
        sel["sets"]["fresh"] = ["now"]
        self.assertEqual(pr_smoke.long_history_sets(sel, spec), set())

    def test_the_heavy_sets_of_the_real_shapes_carry_their_measured_factor(self):
        with open(os.path.join(pr_smoke.HERE, "shapes.json")) as f:
            spec = json.load(f)
        # series-level-fine-step and mixed-parser-metrics took ten and nine units a cell; a branch may not hold both.
        heavy = [name for name in ("series-level-fine-step", "mixed-parser-metrics") if name in spec["sets"]]
        self.assertIn("series-level-fine-step", heavy)
        for name in heavy:
            self.assertGreaterEqual(spec["sets"][name]["cost_factor"], 8)
        sel = selection(*heavy, "level-filter", "json-detected-level")
        shards = pr_smoke.split_selection(sel, 4, min_cost=1)
        home = {n: i for i, sh in enumerate(shards) for n in sh["sets"]}
        self.assertEqual(len({home[name] for name in heavy}), len(heavy))

    def test_long_history_sets_share_shards_and_the_seed_counts_in_the_load(self):
        # A 7d range makes a shard seed 50 hours (39 minutes); one such set in every shard is a seed in every shard.
        spec = {"ranges": {"1h": [3600, 5], "24h": [86400, 60], "7d": [604800, 600]},
                "sets": {**{f"long-{i}": {"ranges": ["1h", "7d"], "shapes": [{"name": "s0", "instant": True}]} for i in range(3)},
                         **{f"short-{i}": {"ranges": ["1h", "24h"], "shapes": [{"name": "s0", "instant": True}] * 4} for i in range(8)}}}
        sel = {"run": True, "sets": {name: ["s0"] for name in spec["sets"]}}
        self.assertEqual(pr_smoke.long_history_sets(sel, spec), {"long-0", "long-1", "long-2"})
        shards = pr_smoke.split_selection(sel, 4, spec, min_cost=1)
        holding = [i for i, sh in enumerate(shards) if any(n.startswith("long-") for n in sh["sets"])]
        self.assertEqual(holding, [0])  # three cheap long sets share one shard
        self.assertFalse(any(n.startswith("short-") for n in shards[0]["sets"]))  # nothing else carries a seed that long
        self.assertEqual(sorted(n for sh in shards for n in sh["sets"]), sorted(spec["sets"]))

    def test_expensive_long_history_sets_take_a_second_shard(self):
        spec = {"ranges": {"1h": [3600, 5], "7d": [604800, 600]},
                "sets": {f"long-{i}": {"ranges": ["1h", "7d"], "shapes": [{"name": f"s{j}"} for j in range(12)]} for i in range(4)}}
        sel = {"run": True, "sets": {name: [s["name"] for s in g["shapes"]] for name, g in spec["sets"].items()}}
        shards = pr_smoke.split_selection(sel, 4, spec, min_cost=1)
        self.assertEqual(sorted(len(sh["sets"]) for sh in shards), [2, 2])  # 96 units of measuring take two long shards, none is empty
        self.assertTrue(all(sh["sets"] for sh in shards))

    def test_a_selection_without_a_long_range_is_planned_as_before(self):
        sizes = {"a": 30, "b": 5, "c": 22, "d": 18, "e": 9, "f": 40, "g": 3, "h": 12}
        spec = self.spec(sizes)
        spec["ranges"] = {"1h": [3600, 5]}
        for group in spec["sets"].values():
            group["ranges"] = ["1h"]
        self.assertEqual(pr_smoke.long_history_sets(self.sel(sizes), spec), set())

    def test_the_real_seven_day_sets_are_found(self):
        with open(os.path.join(pr_smoke.HERE, "shapes.json")) as f:
            spec = json.load(f)
        sel = selection("metadata-inventory", "level-filter", "json-detected-level")
        self.assertEqual(pr_smoke.long_history_sets(sel, spec), {"metadata-inventory"})

    def test_a_selection_that_does_not_run_is_one_shard(self):
        sel = {"run": False, "sets": {}}
        self.assertEqual(pr_smoke.split_selection(sel, 4, {"sets": {}}), [sel])

    def test_the_real_shapes_split(self):
        sel = selection("control", "json-filter-pushdown", "metric-latency-gap", "level-filter")
        shards = pr_smoke.split_selection(sel, 4, min_cost=1)
        self.assertEqual(sorted(n for sh in shards for n in sh["sets"]), sorted(sel["sets"]))


class MergeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, self.tmp, True)
        self.sel_path = os.path.join(self.tmp, "selection.json")
        with open(self.sel_path, "w") as f:
            json.dump({"run": True, "changed": 1, "why": {}, "sets": {s: ["logs plain"] for s in ("control", "level-filter", "label-replace")}}, f)
        self.out = os.path.join(self.tmp, "out")
        os.makedirs(self.out)

    def merge(self, dirs):
        meta = {"runs": 4, "ranges": ["1h"], "noise": 0.3, "min_delta": 0.1, "over_2x_loki": "fail"}
        with mock.patch.object(pr_smoke, "baseline_and_bounds", return_value=(None, None)), \
                contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            code = pr_smoke.merge_main(merge_args(self.sel_path, dirs), self.out, meta, 0)
        with open(os.path.join(self.out, "comment.md")) as f:
            text = f.read()
        return code, read_json(os.path.join(self.out, "verdict.json")), read_json(os.path.join(self.out, "meta.json")), text

    def test_intermediate_confirm_cannot_replace_missing_final_summary(self):
        path = os.path.join(self.tmp, "shard-1")
        write_shard(path, ["control"])
        canonical = os.path.join(path, "summary-control-loki-defaults.json")
        os.rename(canonical, canonical.replace(".json", "-confirm.json"))
        self.assertEqual(pr_smoke.read_shard(path)[0], [])
        pr_smoke.write_summaries([shard_summary("control")], path)
        self.assertEqual(len(pr_smoke.read_shard(path)[0]), 1)

    def test_required_merge_rechecks_selection_and_revision_against_the_plan(self):
        name = "logs plain"
        sel = {"run": True, "sets": {"control": [name]}, "runtime_proof": {"required": True,
               "cells": {f"control/{name}": ["1h"]}, "ranges": ["1h"]}}
        with open(self.sel_path, "w") as f:
            json.dump(sel, f)
        path = os.path.join(self.tmp, "shard-1")
        write_shard(path, ["control"])
        with mock.patch.object(pr_smoke, "git", return_value="f" * 40):
            code, verdict, _, _ = self.merge([path])
        self.assertEqual(code, 1)
        self.assertTrue(verdict["failed"])
        problems = " ".join(verdict["runtime_problems"])
        self.assertIn("revision mismatch", problems)
        self.assertIn("different shard selection", problems)
        self.assertIn("incomplete matrix request samples", problems)

    def test_large_ordinary_ab_comment_fits_and_preserves_the_failed_headline(self):
        long_text = "<!-- perf-ab-smoke -->\n### Failed\n" + "x" * 90000
        with mock.patch.object(pr_smoke.comment, "render", return_value=(long_text, {"exit": 1})):
            text, verdict = pr_smoke.render_run(args(baseline_candidate=""), [], {}, {}, None, None, "a")
        self.assertLess(len(text), 65536)
        self.assertIn("### Failed", text)
        self.assertIn("artifact", text)
        self.assertEqual(verdict["exit"], 1)

    def test_the_merged_verdict_is_the_one_run_verdict(self):
        a, b = os.path.join(self.tmp, "shard-1"), os.path.join(self.tmp, "shard-2")
        write_shard(a, ["control", "label-replace"], elapsed=300, restarts=("0", "0"))
        write_shard(b, ["level-filter"], elapsed=420, restarts=("2", "2"))
        code, verdict, meta, text = self.merge([a, b])
        one = [shard_summary(s) for s in ("control", "label-replace", "level-filter")]
        _, want = pr_smoke.comment.render(one, read_json(self.sel_path), meta)
        self.assertEqual(code, 0)
        self.assertEqual(verdict, want)
        self.assertEqual(verdict["rows"], 3)
        self.assertEqual(meta["elapsed_s"], 420)
        self.assertEqual(meta["quiet_wait_s"], 3.0)
        self.assertEqual([s["sets"] for s in meta["shards"]], [2, 1])
        self.assertIn("VictoriaLogs restarts per shard 0→0, 2→2", text)
        # the evidence collector reads every summary and the selection from the merged outputs
        self.assertEqual(sorted(n for n in os.listdir(self.out) if n.startswith("summary-")),
                         ["summary-control-loki-defaults.json", "summary-label-replace-loki-defaults.json",
                          "summary-level-filter-loki-defaults.json"])
        self.assertEqual(read_json(os.path.join(self.out, "selection.json")), read_json(self.sel_path))
        self.assertEqual(meta["shards"][1]["phases_s"], {"stack_up": 30})
        self.assertIn("slowest of 2 shards", text)

    def test_the_one_shard_of_a_small_selection_is_read_from_the_download_root(self):
        # download-artifact unpacks a single matching artifact into the download path itself
        root = os.path.join(self.tmp, "ab-shards")
        write_shard(root, ["control", "label-replace", "level-filter"])
        code, verdict, meta, _ = self.merge([os.path.join(root, "perf-ab-shard-1")])
        self.assertEqual(code, 0)
        self.assertEqual(verdict["rows"], 3)
        self.assertEqual(meta["shards"][0]["sets"], 3)

    def test_a_missing_shard_of_several_is_not_read_from_the_root(self):
        root = os.path.join(self.tmp, "ab-shards")
        write_shard(root, ["control"])
        write_shard(os.path.join(root, "perf-ab-shard-2"), ["level-filter"])
        code, _, _, text = self.merge([os.path.join(root, "perf-ab-shard-1"), os.path.join(root, "perf-ab-shard-2")])
        self.assertEqual(code, 3)
        self.assertIn("perf-ab-shard-1", text)

    def test_a_shard_with_no_verdict_makes_the_run_incomplete(self):
        a, b = os.path.join(self.tmp, "shard-1"), os.path.join(self.tmp, "shard-2")
        write_shard(a, ["control"])
        write_shard(b, ["level-filter"], verdict_exit=None)
        code, verdict, _, text = self.merge([a, b, os.path.join(self.tmp, "shard-3")])
        self.assertEqual(code, 3)
        self.assertEqual(verdict["exit"], 3)
        self.assertIn("shard-2, shard-3", text)

    def test_a_cancelled_shard_of_a_required_proof_is_reported_as_incomplete(self):
        # A shard cancelled at the job limit uploads no meta, selection or verdict; the proof must not read them.
        name = "logs plain"
        sel = {"run": True, "sets": {"control": [name], "level-filter": [name]},
               "runtime_proof": {"required": True, "cells": {f"control/{name}": ["1h"], f"level-filter/{name}": ["1h"]},
                                 "ranges": ["1h"]}}
        with open(self.sel_path, "w") as f:
            json.dump(sel, f)
        done, cancelled = os.path.join(self.tmp, "shard-1"), os.path.join(self.tmp, "shard-2")
        write_shard(done, ["control"])
        os.makedirs(cancelled)
        code, verdict, _, text = self.merge([done, cancelled])
        self.assertEqual(code, 3)
        self.assertEqual(verdict["exit"], 3)
        self.assertIn("shard-2 did not complete", text)
        self.assertNotIn("KeyError", text)

    def test_an_invalid_shard_makes_the_run_invalid(self):
        a, b = os.path.join(self.tmp, "shard-1"), os.path.join(self.tmp, "shard-2")
        write_shard(a, ["control"])
        write_shard(b, ["level-filter"], verdict_exit=2)
        pr_smoke.write_summaries([shard_summary("level-filter", restarts=("0", "1"), valid=False)], b)
        code, verdict, _, _ = self.merge([a, b])
        self.assertEqual(code, 2)
        self.assertEqual(verdict["state"], "invalid")


class OwnRangesTest(unittest.TestCase):
    """selection.range_cells in a run without a required proof: planned, split, seeded and passed to perf_matrix."""

    def sel(self, path="internal/proxy/label_handlers.go"):
        return pr_smoke.selection.select([path])

    def test_the_shard_holding_the_shapes_keeps_their_cells_and_the_others_none(self):
        sel = self.sel()
        shards = pr_smoke.split_selection(sel, 4)
        holding = [sh for sh in shards if "metadata-inventory" in sh["sets"]]
        self.assertEqual(len(holding), 1)
        self.assertEqual(holding[0]["cells"], sel["cells"])
        self.assertTrue(all("cells" not in sh for sh in shards if sh is not holding[0]))
        self.assertEqual(sorted(n for sh in shards for n in sh["sets"]), sorted(sel["sets"]))

    def test_a_day_long_cell_counts_its_seed_and_is_not_a_long_history_set(self):
        sel = self.sel("internal/cache/cache.go")
        spec = pr_smoke.selection.load_shapes()
        costs = pr_smoke.set_costs(sel, spec)
        plain = pr_smoke.set_costs(dict(sel, cells={}), spec)
        n = len(sel["sets"]["metadata-inventory"])
        self.assertEqual(plain["metadata-inventory"], n)
        self.assertEqual(costs["metadata-inventory"], n + 4 * 2 + pr_smoke.DAY_SEED_COST)
        self.assertNotIn("metadata-inventory", pr_smoke.long_history_sets(sel, spec))

    def test_the_plan_seeds_the_longest_own_range_and_its_cold_samples(self):
        sel = self.sel("internal/cache/cache.go")
        a = args(cold_samples=3, cell_ranges=["1h", "6h", "24h"])
        plans, seed = pr_smoke.window_plan(a, sel, END)
        self.assertGreater(seed, 24 * 3600 + pr_smoke.blocks_span(plans) + 3 * pr_smoke.cold.SAMPLE_SHIFT)
        _, plain_seed = pr_smoke.window_plan(args(cold_samples=3), dict(sel, cells={}), END)
        self.assertLess(plain_seed, 3 * 3600)
        self.assertEqual(pr_smoke.max_range_secs(a), 86400)

    def test_perf_matrix_gets_the_cells_without_the_proof_bookkeeping(self):
        st = mock.Mock(vl_container="vl", vl="http://vl")
        cmd = pr_smoke.matrix_cmd("metadata-inventory", None, [("base", "u1")], args(cells_plan="/out/selection.json"),
                                  END, st, 4, None, "/out/raw.json")
        self.assertEqual(cmd[cmd.index("--cells-plan") + 1], "/out/selection.json")
        self.assertNotIn("--range-plan", cmd)
        self.assertEqual(cmd[cmd.index("--ranges") + 1], "1h")
        proof = pr_smoke.matrix_cmd("m", None, [("base", "u1")], args(runtime_range_plan="/p.json", cells_plan="/c.json"),
                                    END, st, 4, None, "/out/raw.json")
        self.assertIn("--range-plan", proof)
        self.assertNotIn("--cells-plan", proof)

    def test_merged_meta_keeps_the_union_of_own_ranges(self):
        merged = pr_smoke.merge_meta([{"runs": 4}, {"runs": 4, "cell_ranges": ["1h", "6h", "24h"]}])
        self.assertEqual(merged["cell_ranges"], ["1h", "6h", "24h"])
        self.assertNotIn("cell_ranges", pr_smoke.merge_meta([{"runs": 4}]))
