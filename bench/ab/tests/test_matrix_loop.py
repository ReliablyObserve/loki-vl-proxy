"""perf_matrix.py's loop: no sleep per request, CPU read from the sampler afterwards, one Loki timeout per shape and range.

The loop is driven by rows recorded in a real run (fixtures/raw-unwrap-sum-without-w8-w9.json: the
weekly run of 2026-10-27, where Loki timed out at 180 s on W8 at 6h and at 24h on all 7 runs). Every
request is answered from the recorded rows of its target, in order, with the recorded window checked.
"""
import argparse
import base64
import contextlib
import hashlib
import io
import json
import os
import sys
import tempfile
import unittest
import unittest.mock as mock
import urllib.error
import urllib.parse

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import answers  # noqa: E402
import perf_matrix  # noqa: E402
import report  # noqa: E402

FIXTURE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "fixtures", "raw-unwrap-sum-without-w8-w9.json")
W8 = "W8 sum without pod, count_over_time (production)"
W9 = "W9 label_replace control, instant"
URLS = {"release": "http://release", "main": "http://main", "loki": "http://loki"}


# The wait itself is the Go command test/registry/cmd/settlepatterns (its tests replay the script's recorded answers);
# this holds what the matrix does around it.
# conformance: semantics/patterns-history-window-reads
class PatternHistoryBarrierTest(unittest.TestCase):
    def test_waits_survive_summary_and_send_no_extra_query(self):
        spec = {"ranges": {"1h": [3600, 5], "6h": [21600, 10]}, "sets": {"test": {
            "ranges": ["1h", "6h"], "shapes": [{"name": "DP", "path": "/loki/api/v1/patterns",
                                               "query": '{app="a"}'}]}}}
        steps = {url: 0 for url in URLS.values()}

        def scrape(url):
            steps[url] += 1
            if steps[url] == 1:
                return {}
            return {"patterns_state:read": 1, "patterns_history:prewarmed": 1, "vl_calls": 4}

        def settle(targets, initial, stage, timeout=120, history_off=()):
            return {"stage": stage, "states": {"main": "built"}, "wait_s": 0.0, "since_start": {"main": {"vl_calls": 4}}}

        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "raw.json")
            argv = ["perf_matrix.py", "--set", "test", "--runs", "2", "--proxy-metrics",
                    "--settle-pattern-history", "--patterns-full-range-off", "main", "--out", path]
            for name, url in URLS.items():
                argv += ["--target", f"{name}={url}"]
            with mock.patch.object(sys, "argv", argv), mock.patch.object(perf_matrix, "load_shapes", return_value=spec), \
                    mock.patch.object(perf_matrix, "CPUSampler", FakeSampler), \
                    mock.patch.object(perf_matrix.subprocess, "check_output", return_value="0\n"), \
                    mock.patch.object(perf_matrix.reuse, "scrape", side_effect=scrape), \
                    mock.patch.object(perf_matrix, "settle_pattern_history", side_effect=settle) as waited, \
                    mock.patch.object(perf_matrix, "request_full",
                                      return_value=(200, b'{"status":"success","data":[]}', 0.1, 123, None)) as query, \
                    mock.patch.object(perf_matrix.urllib.request, "urlopen") as health, contextlib.redirect_stdout(io.StringIO()):
                health.return_value.__enter__.return_value.status = 200
                perf_matrix.main()
            with open(path) as source:
                raw = json.load(source)
        self.assertEqual(query.call_count, 12)
        self.assertEqual([c.args[2] for c in waited.call_args_list], ["build", "history"])
        self.assertEqual([c.kwargs["history_off"] for c in waited.call_args_list], [["main"], ["main"]])
        waits = summarize(raw)["pattern_waits"]
        self.assertEqual([w["stage"] for w in waits], ["build", "history"])
        self.assertEqual(waits[1]["since_start"]["main"]["vl_calls"], 4)


class FirstWindowCorrectnessTest(unittest.TestCase):
    def test_recorded_metadata_protocol_validates_all_current_path_shapes_without_extra_reads(self):
        from selection import load_shapes
        with open(os.path.join(os.path.dirname(FIXTURE), "loki-metadata-protocol.json")) as source:
            fixture = json.load(source)
        import hashlib
        for row in [*fixture["responses"], fixture["empty_labels"]]:
            self.assertEqual(hashlib.sha256(row["body"].encode()).hexdigest(), row["sha256"])
        bodies = {r["path"]: r["body"].encode() for r in fixture["responses"]}
        shapes = [s for group in load_shapes()["sets"].values() for s in group["shapes"] if s.get("path")]
        self.assertEqual(len(shapes), 32)
        self.assertEqual({s["name"] for s in shapes if s["path"] == "/loki/api/v1/labels"
                          and s.get("ranges") == ["15m"] and "semantics/short-label-inventory-history" in s["covers"]},
                         {"explore labels short window", "refresh labels short window"})
        self.assertTrue(any(s["path"] == "/loki/api/v1/label/env/values" and s["query"] == '{env="production"}'
                            and s["ranges"] == ["1h", "6h", "24h"]
                            and "semantics/label-browser-cold-first-listing" in s["covers"] for s in shapes))
        self.assertTrue(any(s["path"] == "/loki/api/v1/patterns" and s["query"] == '{level="info"}'
                            and "performance/patterns-owner-wait" in s["covers"] for s in shapes))
        for shape in shapes + [{"path": "/loki/api/v1/index/stats"}]:
            with self.subTest(path=shape["path"], name=shape.get("name")):
                empty = "semantics/empty-label-list-omits-data" in shape.get("covers", [])
                body = fixture["empty_labels"]["body"].encode() if empty else bodies[shape["path"]]
                self.assertEqual(perf_matrix.answer_proof(200, body, shape), "answer")
                query = perf_matrix.shape_query(shape, 60)
                with mock.patch.object(perf_matrix, "request_full", side_effect=AssertionError("extra metadata read")):
                    proof = perf_matrix.first_window_correctness(
                        {t: {"reply": (200, body, .1, 10000, None)} for t in ("base", "pr", "loki")},
                        shape, "1h", query, 3600, 60, 10000, {t: "http://"+t for t in ("base", "pr", "loki")}, "0", 30)
                self.assertTrue(proof["complete"], proof)
                if shape["path"] != "/loki/api/v1/index/volume":
                    self.assertEqual((proof["reference"]["reference_kind"], proof["reference"]["cache_status"]),
                                     ("metadata-api-response", "unavailable"))

    def test_empty_labels_preserve_omitted_data(self):
        for path in ("labels", "label/app/values"):
            shape = {"path": "/loki/api/v1/" + path}
            empty = b'{"status":"success"}\n'
            self.assertEqual(perf_matrix.answer_proof(200, empty, shape), "answer")
            self.assertEqual(perf_matrix.signature(200, empty, False, shape=shape), "names data omitted")
            for body in (b'{}', b'{"status":"success","data":null}', b'{"status":"success","extra":0}'):
                self.assertIsNone(perf_matrix.answer_proof(200, body, shape))
            self.assertNotEqual(perf_matrix.signature(200, b'{"status":"success","data":[]}', False, shape=shape),
                                "names data omitted")

    def test_metadata_cache_presence_and_schema_are_fail_closed(self):
        valid = perf_matrix.answer_proof
        invalid = [({"path": "/loki/api/v1/labels"}, {"data": [1]}),
                   ({"path": "/loki/api/v1/detected_fields"}, {"data": {"fields": []}}),
                   ({"path": "/loki/api/v1/detected_labels"}, {"detectedLabels": [{"label": "x", "cardinality": -1}]}),
                   ({"path": "/loki/api/v1/index/stats"}, {"streams": 1}),
                   ({"path": "/loki/api/v1/index/volume"}, {"volumes": []}),
                   ({"path": "/loki/api/v1/labelsUnknown"}, {"data": []}),
                   ({"path": "/loki/api/v1/patterns"}, {"data": [{"pattern": "x", "samples": [[1, -1]]}]})]
        for shape, body in invalid:
            self.assertIsNone(valid(200, json.dumps(body).encode(), shape), (shape, body))
        shape = {"path": "/loki/api/v1/labels"}
        for cache in (None, {}, {"result": {}}, {"result": {"entriesFound": 1, "entriesRequested": 1}}):
            body = json.dumps({"data": ["a"], "stats": {"cache": cache}}).encode()
            proof, _ = perf_matrix.correctness_reference("http://loki", shape, "", 3600, 60, 10000, "0", 30,
                                                         measured=(200, body, .1, 10000, None))
            self.assertFalse(proof["complete"], cache)

    def test_metadata_identity_duplicates_cannot_collapse_into_equal_answers(self):
        with open(os.path.join(os.path.dirname(FIXTURE), "loki-metadata-protocol.json")) as source:
            fixture = json.load(source)
        for row in fixture["responses"]:
            key = "data" if row["path"].endswith(("/labels", "/values")) else "fields" if row["path"].endswith("/detected_fields") else "detectedLabels" if row["path"].endswith("/detected_labels") else None
            if key is None:
                continue
            parsed = json.loads(row["body"])
            shape = {"path": row["path"]}
            self.assertTrue(parsed[key])
            parsed[key].append(parsed[key][0])
            self.assertIsNone(perf_matrix.answer_proof(200, json.dumps(parsed).encode(), shape), row["path"])
            parsed[key] = []
            self.assertEqual(perf_matrix.answer_proof(200, json.dumps(parsed).encode(), shape), "answer")

    def test_recorded_empty_fields_and_shared_strict_metric_schema(self):
        valid = perf_matrix.answer_proof
        self.assertEqual(valid(200, b'{}', {"path": "/loki/api/v1/detected_fields"}), "answer")
        for path in ("labels", "detected_labels", "patterns", "index/stats"):
            self.assertIsNone(valid(200, b'{}', {"path": "/loki/api/v1/"+path}))
        for value in ("1000", "+1000", "01000", "1e3", "NaN", "+Inf", "-Inf"):
            body = {"data": {"resultType": "matrix", "result": [{"metric": {}, "values": [[1, value]]}]}}
            self.assertEqual(valid(200, json.dumps(body).encode(), {}), "answer")
        for value in ("1_000", " 1000 ", "0x1p2", "1e999"):
            body = {"data": {"resultType": "matrix", "result": [{"metric": {}, "values": [[1, value]]}]}}
            self.assertIsNone(valid(200, json.dumps(body).encode(), {}), value)
            body["data"] = {"resultType": "scalar", "result": [1, value]}
            self.assertIsNone(valid(200, json.dumps(body).encode(), {}), value)
        for result in ([{"metric": {}, "values": [[1, "1"], [1, "1"]]}],
                       [{"metric": {}, "value": [1, "1"]}, {"metric": {}, "value": [1, "1"]}]):
            kind = "matrix" if "values" in result[0] else "vector"
            self.assertIsNone(valid(200, json.dumps({"data": {"resultType": kind, "result": result}}).encode(), {}))

    def test_actual_range_plan_loop_runs_original_and_refresh_proofs_after_timed_targets(self):
        shape = {"name": "one", "query": 'sum(count_over_time({app="a"}[1m]))'}
        spec = {"ranges": {"1h": [3600, 60]}, "sets": {"control": {"description": "unit", "shapes": [shape]}}}
        for cached in (False, True):
            for refresh in (0, 60):
                with self.subTest(cached=cached, refresh=refresh), tempfile.TemporaryDirectory() as directory:
                    calls = []

                    def request(url, headers, tenant, timeout, **kwargs):
                        target = urllib.parse.urlsplit(url).netloc
                        params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
                        query = params["query"][0]
                        extra = query != shape["query"]
                        calls.append((target, extra, int(params["end"][0])))
                        self.assertEqual(headers.get("Cache-Control"), "no-cache" if extra else None)
                        body = json.dumps({"status": "success", "data": {"resultType": "matrix", "result": [
                            {"metric": {"app": "a"}, "values": [[int(params["end"][0]), "1"]]}], "stats": {
                                "cache": {"result": {"entriesRequested": 1, "entriesFound": int(cached and not extra)}}}}}).encode()
                        return 200, body, 0.1, 1000 + len(calls), None

                    output, selection = os.path.join(directory, "raw.json"), os.path.join(directory, "selection.json")
                    with open(selection, "w") as handle:
                        json.dump({"runtime_proof": {"cells": {"control/one": ["1h"]}}}, handle)
                    argv = ["perf_matrix.py", "--set", "control", "--ranges", "1h", "--runs", "2", "--end", "1800000000",
                            "--range-plan", selection, "--out", output, "--refresh-s", str(refresh)]
                    for target in ("base", "pr", "loki"):
                        argv += ["--target", target + "=http://" + target]
                    with mock.patch.object(sys, "argv", argv), mock.patch.object(perf_matrix, "load_shapes", return_value=spec), \
                            mock.patch.object(perf_matrix, "request_full", request), mock.patch.object(perf_matrix, "CPUSampler", FakeSampler), \
                            mock.patch.object(perf_matrix.subprocess, "check_output", return_value="0\n"), \
                            mock.patch.object(perf_matrix.urllib.request, "urlopen") as health, contextlib.redirect_stdout(io.StringIO()):
                        health.return_value.__enter__.return_value.status = 200
                        perf_matrix.main()
                    with open(output) as handle:
                        raw = json.load(handle)
                    proof = next(r for r in raw["rows"] if r["run"] == 0)["original_window_correctness"]
                    self.assertTrue(proof["complete"], proof)
                    self.assertEqual(proof["extra_reads"], int(cached))
                    self.assertEqual(len(raw["rows"]), 6)  # correctness latency never becomes a timed row
                    if cached:
                        self.assertEqual({t for t, extra, _ in calls[:3]}, {"base", "pr", "loki"})
                        self.assertEqual(calls[3], ("loki", True, calls[2][2]))
                    if refresh:
                        phase = report.refresh_timings(raw, "loki", "pr", 0)[("one", "1h")]
                        self.assertTrue(phase["original_window_correctness"]["proof"]["complete"])

    def test_computed_body_is_reused_and_cached_body_gets_one_same_window_read(self):
        shape = {"query": 'sum(count_over_time({app="a"}[1m]))'}
        body = b'{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"a":"b"},"values":[[1000,"1"]]}],"stats":{"cache":{"result":{"entriesFound":0,"entriesRequested":1}}}}}'
        targets = {name: "http://" + name for name in ("base", "pr", "loki")}
        for cached in (False, True):
            with self.subTest(cached=cached):
                responses = {target: {"reply": (200, body, 0.01, 1001, None),
                                      "row": {"status": 200, "end": 1000, "history_start": 640}}
                             for target in targets}
                if cached:
                    responses["loki"]["reply"] = (200, body.replace(b'"entriesFound":0', b'"entriesFound":1'), 0.02, 1001, None)
                with mock.patch.object(perf_matrix, "request_full", return_value=(200, body, 0.03, 1002, None)) as read:
                    proof = perf_matrix.first_window_correctness(responses, shape, "1h", shape["query"],
                                                                 300, 60, 1000, targets, "0", 30)
                self.assertTrue(proof["complete"], proof)
                self.assertEqual(proof["extra_reads"], int(cached))
                self.assertEqual(read.call_count, int(cached))
                self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "same")
                if cached:
                    self.assertEqual(read.call_args.kwargs["max_body_bytes"], 32 * 1024 * 1024)
                    params = urllib.parse.parse_qs(urllib.parse.urlsplit(read.call_args.args[0]).query)
                    self.assertEqual((params["start"], params["end"]), (["700"], ["1000"]))
                    self.assertEqual(len(params["query"][0]), len(shape["query"]) + 128)
                changed = dict(responses)
                changed["pr"] = {"reply": (200, body.replace(b'"a":"b"', b'"a":"wrong"'), 0.01, 1001, None)}
                with mock.patch.object(perf_matrix, "request_full", return_value=(200, body, 0.03, 1002, None)):
                    mismatch = perf_matrix.first_window_correctness(changed, shape, "1h", shape["query"],
                                                                    300, 60, 1000, targets, "0", 30)
                self.assertTrue(mismatch["complete"])
                self.assertEqual(mismatch["targets"]["pr"]["parity_vs_reference"], "differs")

    def test_a_loki_answer_lower_than_every_build_is_read_again_as_evidence_only(self):
        """Run 48164563084: E 6h, Loki 35 where both builds answered 45 (fresh from VictoriaLogs). Loki is asked once
        more with a fresh spelling; the row's parity stays the first reference's."""
        shape = {"query": 'sum by (pipeline) (count_over_time({env="production"} | json | drop __error__ | pipeline!="" [1m]))'}
        stats = (',"stats":{"summary":{"totalLinesProcessed":7},"querier":{"store":{"totalChunksRef":3}},'
                 '"cache":{"result":{"entriesFound":0,"entriesRequested":1}}}')

        def answer(values):
            return ('{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"pipeline":"metrics/prometheus"},'
                    '"values":[' + ",".join(f'[{t},"{v}"]' for t, v in values) + ']}]' + stats + '}}').encode()
        builds, low = answer([(940, 40), (1000, 45)]), answer([(940, 40), (1000, 35)])
        targets = {name: "http://" + name for name in ("base", "pr", "loki")}
        for reread, equal, still_low in ((builds, True, 0), (low, False, 1)):
            with self.subTest(equal=equal):
                responses = {name: {"reply": (200, builds, 0.01, 1001, None), "row": {"status": 200}} for name in ("base", "pr")}
                responses["loki"] = {"reply": (200, low, 0.01, 1001, None), "row": {"status": 200}}
                with mock.patch.object(perf_matrix, "request_full", return_value=(200, reread, 0.03, 1002, None)) as read:
                    proof = perf_matrix.first_window_correctness(responses, shape, "1h", shape["query"], 300, 60, 1000,
                                                                 targets, "0", 30)
                self.assertEqual(read.call_count, 1)
                self.assertEqual(proof["extra_reads"], 0)  # not a reference read
                self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "differs")  # the verdict is unchanged
                evidence = proof["lower_reference_reread"]
                self.assertEqual(evidence["points"], 1)
                self.assertEqual(evidence["first_points"], [['{"pipeline": "metrics/prometheus"}', "1000", "35",
                                                             {"base": "45", "pr": "45"}]])
                self.assertEqual(evidence["reread_equals_builds_at_points"], equal)
                self.assertEqual(evidence["reread_lower_points"], still_low)
                for read_stats in (evidence["first_stats"], evidence["reread_stats"]):  # Loki's own, without the cache
                    self.assertEqual(read_stats, {"summary": {"totalLinesProcessed": 7}, "querier": {"store": {"totalChunksRef": 3}}})
                self.assertEqual(len(urllib.parse.parse_qs(urllib.parse.urlsplit(read.call_args.args[0]).query)["query"][0]),
                                 len(shape["query"]) + 128)
        # Loki leaves out a point both builds answer (F 6h of run 47955868084: "loki 487 points, proxy 491").
        fewer = answer([(940, 40)])
        responses = {name: {"reply": (200, builds, 0.01, 1001, None), "row": {"status": 200}} for name in ("base", "pr")}
        responses["loki"] = {"reply": (200, fewer, 0.01, 1001, None), "row": {"status": 200}}
        with mock.patch.object(perf_matrix, "request_full", return_value=(200, builds, 0.03, 1002, None)) as read:
            proof = perf_matrix.first_window_correctness(responses, shape, "1h", shape["query"], 300, 60, 1000, targets, "0", 30)
        self.assertEqual(read.call_count, 1)
        self.assertEqual([f["kind"] for f in proof["targets"]["pr"]["facets"]], ["points"])
        evidence = proof["lower_reference_reread"]
        self.assertEqual(evidence["first_points"], [['{"pipeline": "metrics/prometheus"}', "1000", None, {"base": "45", "pr": "45"}]])
        self.assertTrue(evidence["reread_equals_builds_at_points"])
        responses = {name: {"reply": (200, low, 0.01, 1001, None), "row": {"status": 200}} for name in ("base", "pr")}
        responses["loki"] = {"reply": (200, builds, 0.01, 1001, None), "row": {"status": 200}}
        with mock.patch.object(perf_matrix, "request_full") as read:  # builds lower than Loki: nothing asked again
            proof = perf_matrix.first_window_correctness(responses, shape, "1h", shape["query"], 300, 60, 1000, targets, "0", 30)
        read.assert_not_called()
        self.assertNotIn("lower_reference_reread", proof)

    def test_reference_reread_shape_holds_a_build_to_the_reads_it_equals(self):
        """Run 50836259663, G10 24h: Loki 1137 points on its first read, 1441 on the next, the builds 1441. A shape with
        reference_reread is judged on both Loki reads: equal to the second read is "same" with both digests kept; equal
        to neither, or a second read equal to the first, or none at all, leaves the first-read verdict."""
        shape = {"query": 'sum by (pipeline) (sum_over_time({env="production"} | logfmt | unwrap latency_ms [1m]))',
                 "reference_reread": True}
        stats = ',"stats":{"summary":{"totalLinesProcessed":7},"cache":{"result":{"entriesFound":0,"entriesRequested":1}}}'

        def answer(values):
            return ('{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"pipeline":"a"},"values":['
                    + ",".join(f'[{t},"{v}"]' for t, v in values) + ']}]' + stats + '}}').encode()
        builds, first, other = answer([(940, 40), (1000, 45)]), answer([(940, 40)]), answer([(940, 40), (1000, 50)])
        targets = {name: "http://" + name for name in ("base", "pr", "loki")}
        cases = (("second read equals the builds", (200, builds), "same", "reread", True),
                 ("second read equals the first", (200, first), "differs", None, False),
                 ("Loki never settles on what the builds answer", (200, other), "differs", None, True),
                 ("second read failed", (500, b"{}"), "differs", None, True))
        for label, reply, parity, read, unstable in cases:
            with self.subTest(label):
                responses = {name: {"reply": (200, builds, 0.01, 1001, None), "row": {"status": 200}} for name in ("base", "pr")}
                responses["loki"] = {"reply": (200, first, 0.01, 1001, None), "row": {"status": 200}}
                with mock.patch.object(perf_matrix, "request_full", return_value=reply + (0.03, 1002, None)) as again:
                    proof = perf_matrix.first_window_correctness(responses, shape, "1h", shape["query"], 300, 60, 1000,
                                                                 targets, "0", 30)
                self.assertEqual(again.call_count, 1)
                for name in ("base", "pr"):
                    self.assertEqual(proof["targets"][name]["parity_vs_reference"], parity)
                    self.assertEqual(proof["targets"][name].get("reference_read"), read)
                    self.assertEqual(bool(proof["targets"][name]["facets"]), parity == "differs")
                self.assertEqual("reference_unstable" in proof, unstable)
                self.assertEqual(proof["reference"]["body_sha256"], hashlib.sha256(first).hexdigest())  # first read kept
                if unstable:
                    self.assertEqual(proof["reference_unstable"]["first"]["body_sha256"], hashlib.sha256(first).hexdigest())
        # A shape without the flag keeps its first-read verdict even when the second read equals the builds.
        responses = {name: {"reply": (200, builds, 0.01, 1001, None), "row": {"status": 200}} for name in ("base", "pr")}
        responses["loki"] = {"reply": (200, first, 0.01, 1001, None), "row": {"status": 200}}
        with mock.patch.object(perf_matrix, "request_full", return_value=(200, builds, 0.03, 1002, None)):
            proof = perf_matrix.first_window_correctness(responses, {"query": shape["query"]}, "1h", shape["query"], 300,
                                                         60, 1000, targets, "0", 30)
        self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "differs")
        self.assertNotIn("reference_unstable", proof)

    def test_reread_verdict_table(self):
        diff = [{"kind": "values"}]
        for args, want in (
                (("a", "a", diff, diff), ("stable", diff)),
                (("a", "b", diff, []), ("matches-reread", [])),
                (("a", "b", diff, diff), ("differs", diff)),
                (("a", "b", diff, None), ("unavailable", diff)),
                (("a", None, diff, []), ("unavailable", diff))):
            self.assertEqual(perf_matrix.reread_verdict(*args), want)

    def test_missing_or_capped_proxy_body_cannot_produce_a_reference_proof(self):
        with mock.patch.object(perf_matrix, "request_full") as read:
            proof = perf_matrix.first_window_correctness({"pr": {"reply": None}}, {"query": "q"}, "1h", "q",
                                                         300, 60, 1000, {"pr": "http://pr", "loki": "http://loki"}, "0", 30)
        self.assertFalse(proof["complete"])
        read.assert_not_called()

    def test_semantic_rejection_contract_reuses_measured_reply_without_result_cache(self):
        body = b'{"status":"error","errorType":"bad_data","error":"parse error: unexpected token"}'
        replies = {t: {"reply": (400, body, 0.1, 1001, None)} for t in ("base", "pr", "loki")}
        with mock.patch.object(perf_matrix, "request_full") as read:
            proof = perf_matrix.first_window_correctness(replies, {"query": "bad"}, "1h", "bad", 300, 60,
                                                         1000, {t: "http://" + t for t in replies}, "0", 30)
        self.assertTrue(proof["complete"], proof)
        self.assertEqual(proof["reference"]["status"], 400)
        self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "same")
        read.assert_not_called()
        replies["pr"]["reply"] = (400, body.replace(b'"bad_data"', b'"wrong"'), 0.1, 1001, None)
        mismatch = perf_matrix.first_window_correctness(replies, {"query": "bad"}, "1h", "bad", 300, 60,
                                                        1000, {t: "http://" + t for t in replies}, "0", 30)
        self.assertEqual(mismatch["targets"]["pr"]["parity_vs_reference"], "differs")

    def test_nonstandard_json_and_unknown_metric_schema_cannot_be_certified(self):
        body = b'{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[1000,"NaN"]]}],"stats":{"cache":{"result":{"entriesFound":0,"entriesRequested":1}}}}}'
        for changed in (body.replace(b'"NaN"', b'NaN'), body.replace(b'"NaN"', b'Infinity'),
                        body.replace(b'"success"', b'"unknown"'),
                        body.replace(b'"NaN"', b'1e999'), body.replace(b'"matrix"', b'"unknown"')):
            replies = {t: {"reply": (200, changed if t == "pr" else body, 0.1, 1001, None)} for t in ("base", "pr", "loki")}
            with self.subTest(changed=changed), mock.patch.object(perf_matrix, "request_full") as read:
                proof = perf_matrix.first_window_correctness(replies, {"query": "q"}, "1h", "q", 300, 60,
                                                             1000, {t: "http://" + t for t in replies}, "0", 30)
                self.assertFalse(proof["complete"])
                read.assert_not_called()
        for value in (b'"NaN"', b'"+Inf"', b'"-Inf"'):
            valid = body.replace(b'"NaN"', value)
            replies = {t: {"reply": (200, valid, 0.1, 1001, None)} for t in ("base", "pr", "loki")}
            proof = perf_matrix.first_window_correctness(replies, {"query": "q"}, "1h", "q", 300, 60,
                                                         1000, {t: "http://" + t for t in replies}, "0", 30)
            self.assertTrue(proof["complete"])
            self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "same")

    def test_proxy_retention_cap_causes_explicit_incomplete_without_extra_read(self):
        replies = {t: {"reply": (200, b"x" * 17, 0.1, 1001, None)} for t in ("base", "pr", "loki")}
        with mock.patch.object(perf_matrix, "CORRECTNESS_BODY_CAP", 16), mock.patch.object(perf_matrix, "request_full") as read:
            proof = perf_matrix.first_window_correctness(replies, {"query": "q"}, "1h", "q", 300, 60,
                                                         1000, {t: "http://" + t for t in replies}, "0", 30)
        self.assertFalse(proof["complete"])
        read.assert_not_called()

    def test_stream_timestamp_and_supported_scalar_string_schemas_do_not_crash(self):
        for kind, result in (("streams", [{"stream": {}, "values": [["abc", "line"]]}]),
                             ("scalar", [1000, "1"]), ("string", [1000, "ok"])):
            body = json.dumps({"status": "success", "data": {"resultType": kind, "result": result,
                         "stats": {"cache": {"result": {"entriesFound": 0, "entriesRequested": 1}}}}}).encode()
            replies = {t: {"reply": (200, body, 0.1, 1001, None)} for t in ("base", "pr", "loki")}
            with self.subTest(kind=kind), mock.patch.object(perf_matrix, "request_full") as read:
                proof = perf_matrix.first_window_correctness(replies, {"query": "q"}, "1h", "q", 300, 60,
                                                             1000, {t: "http://" + t for t in replies}, "0", 30)
                self.assertEqual(proof["complete"], kind != "streams")
                read.assert_not_called()


def recorded():
    with open(FIXTURE) as f:
        return json.load(f)


# conformance: drilldown/detected-labels-sampled-cardinality
class PreFlushLokiTest(unittest.TestCase):
    """perf-smoke runs 47955868084 to 48095588777: after the seed's /flush, Loki answers detected_labels for the
    newest hours with {}, so "drilldown detected labels" 1h had no Loki answer and no Loki sample."""
    SHAPE = {"name": "drilldown detected labels", "path": "/loki/api/v1/detected_labels",
             "query": '{service_name="api-gateway"}', "headers": {"X-Query-Tags": "Source=grafana-lokiexplore-app"},
             "pre_flush_loki_ranges": ["1h"]}
    LABELS = json.dumps({"detectedLabels": [{"label": "level", "cardinality": 3},
                                            {"label": "service_name", "cardinality": 1}]}).encode()

    def run_matrix(self, recorded, ranges="1h"):
        """perf_matrix.main() over a Loki that answers {} (flushed) and builds that answer LABELS; the requests
        each target got, and the raw file."""
        spec = {"ranges": {"1h": [3600, 0], "6h": [21600, 0], "24h": [86400, 0]},
                "sets": {"metadata-inventory": {"description": "unit", "shapes": [self.SHAPE]}}}
        sent = []

        def request(url, headers, tenant, timeout, **kwargs):
            target = urllib.parse.urlsplit(url).netloc
            sent.append(target)
            return 200, (b"{}" if target == "loki" else self.LABELS), 0.01, 1000 + len(sent), None

        with tempfile.TemporaryDirectory() as directory:
            output, plan = os.path.join(directory, "raw.json"), os.path.join(directory, "selection.json")
            with open(plan, "w") as handle:
                json.dump({"runtime_proof": {"cells": {"metadata-inventory/drilldown detected labels": ranges.split(",")}}}, handle)
            argv = ["perf_matrix.py", "--set", "metadata-inventory", "--ranges", ranges, "--runs", "2", "--end",
                    "1800000000", "--range-plan", plan, "--out", output]
            for target in ("base", "pr", "loki"):
                argv += ["--target", target + "=http://" + target]
            if recorded is not None:
                path = os.path.join(directory, "pre-flush-loki.json")
                with open(path, "w") as handle:
                    json.dump({"profile": "loki-defaults", "replies": recorded}, handle)
                argv += ["--pre-flush-loki", path]
            with mock.patch.object(sys, "argv", argv), mock.patch.object(perf_matrix, "load_shapes", return_value=spec), \
                    mock.patch.object(perf_matrix, "request_full", request), mock.patch.object(perf_matrix, "CPUSampler", FakeSampler), \
                    mock.patch.object(perf_matrix, "EMPTY_REFERENCE_WAIT_S", 0), \
                    mock.patch.object(perf_matrix.subprocess, "check_output", return_value="0\n"), \
                    mock.patch.object(perf_matrix.urllib.request, "urlopen") as health, contextlib.redirect_stdout(io.StringIO()):
                health.return_value.__enter__.return_value.status = 200
                perf_matrix.main()
            with open(output) as handle:
                return sent, json.load(handle)

    def recorded(self, rng="1h", secs=3600, **change):
        query = perf_matrix.shape_query(self.SHAPE, 0)
        out = []
        for run in range(2):
            end = perf_matrix.run_end_for(1800000000, self.SHAPE, rng, run, 2)
            reply = {"url": perf_matrix.request_url("http://loki", self.SHAPE, query, secs, 0, end),
                     "headers": perf_matrix.request_headers(self.SHAPE), "status": 200, "seconds": 0.02,
                     "at": 999 + run, "body_b64": base64.b64encode(self.LABELS).decode()}
            reply.update(change)
            out.append(reply)
        return out

    def loki_samples(self, raw):
        by_target = {}
        for row in raw["rows"]:
            by_target.setdefault(row["target"], []).append(row)
        return report.request_samples(by_target, 2, "loki", "pr")["loki"]

    def test_the_declared_cell_reads_loki_before_the_flush_and_still_compares_the_builds(self):
        sent, raw = self.run_matrix(self.recorded())
        self.assertNotIn("loki", sent)  # every Loki request of the cell was answered before the flush
        loki = [r for r in raw["rows"] if r["target"] == "loki"]
        self.assertEqual([r["loki_source"] for r in loki], ["pre-flush", "pre-flush"])
        self.assertEqual([r["seconds"] for r in loki], [0.02, 0.02])
        samples = self.loki_samples(raw)
        self.assertEqual((samples["complete"], samples["measured"]), (True, 2))
        proof = next(r for r in raw["rows"] if r["run"] == 0)["original_window_correctness"]
        self.assertTrue(proof["complete"], proof)
        self.assertEqual(proof["reference"]["reference_kind"], "metadata-api-response")
        self.assertEqual({t: v["parity_vs_reference"] for t, v in proof["targets"].items()}, {"base": "same", "pr": "same"})

    def test_each_long_range_requires_its_own_nonempty_reference(self):
        for rng, seconds in (("6h", 21600), ("24h", 86400)):
            with self.subTest(rng), mock.patch.dict(self.SHAPE, pre_flush_loki_ranges=["1h", "6h", "24h"]):
                recorded = self.recorded(rng, seconds)
                sent, raw = self.run_matrix(recorded, ranges=rng)
                self.assertNotIn("loki", sent)
                self.assertTrue(self.loki_samples(raw)["complete"])
                recorded[1]["body_b64"] = base64.b64encode(b"{}").decode()
                sent, raw = self.run_matrix(recorded + self.recorded(), ranges=rng)
                self.assertIn("loki", sent)
                self.assertFalse(self.loki_samples(raw)["complete"])

    def test_without_recorded_replies_the_flushed_loki_leaves_the_row_without_samples(self):
        sent, raw = self.run_matrix(None)
        self.assertIn("loki", sent)
        self.assertNotIn("loki_source", next(r for r in raw["rows"] if r["target"] == "loki"))
        self.assertEqual(self.loki_samples(raw)["measured"], 0)

    def test_a_recorded_reply_is_used_only_for_its_own_request_and_only_as_an_answer(self):
        for name, recorded in (("another url", self.recorded(url="http://loki/other")),
                               ("other headers", self.recorded(headers={})),
                               ("not a 200", self.recorded(status=500)),
                               ("empty answer", self.recorded(body_b64=base64.b64encode(b"{}").decode()))):
            with self.subTest(name):
                sent, raw = self.run_matrix(recorded)
                self.assertGreaterEqual(sent.count("loki"), 2)  # asked live, as before (and again: an empty answer)
                self.assertNotIn("loki_source", next(r for r in raw["rows"] if r["target"] == "loki"))
        # A range the shape does not list is always sent, even with a reply recorded for its URL.
        sent, raw = self.run_matrix(self.recorded("6h", 21600), ranges="6h")
        self.assertGreaterEqual(sent.count("loki"), 2)


class FakeSampler:
    """Stands in for the docker-stats thread: records how the loop uses it."""
    instances = []

    def __init__(self, container):
        self.samples, self.failed, self.stop = [], 0, False
        self.drained, self.windows = [], []
        FakeSampler.instances.append(self)

    def start(self):
        pass

    def drain(self, until, timeout=10.0):
        self.drained.append(until)
        return True

    def between(self, t0, t1):
        self.windows.append((t0, t1))
        return 12.5, 6.25


class Replay:
    """Answers each request with the recorded row for the same target, query, range and window; keeps what was sent.

    The body carries the recorded signature and cache counters (signature() and loki_cache_stats() are stubbed to
    read them back). The recorded run sent Loki's later timeouts too, so a row is found by what the request says
    (a shortened run asks for fewer of them) instead of being taken in order.
    """

    def __init__(self, raw):
        with open(os.path.join(perf_matrix.HERE, "shapes.json")) as f:
            spec = json.load(f)
        query = {sh["name"]: sh["query"] for sh in spec["sets"][raw["set"]]["shapes"]}
        self.rows = {(r["target"], query[r["shape"]], r["range"], r["end"]): r for r in raw["rows"]}
        self.secs = {name: v[0] for name, v in spec["ranges"].items()}
        self.sent = []
        self.clock = 1000.0
        self.calls = None  # the proxy's X-Loki-VL-Backend-Calls of every answer; None: it sends none

    def request(self, url, headers, tenant, timeout):
        target = next(t for t, base in URLS.items() if url.startswith(base + "/"))
        q = dict(urllib.parse.parse_qsl(urllib.parse.urlparse(url).query))
        if "time" in q:
            rng, end = "instant", int(q["time"])
        else:
            end = int(q["end"])
            rng = next(n for n, secs in self.secs.items() if secs == end - int(q["start"]))
        row = self.rows[(target, q["query"], rng, end)]  # KeyError: the loop asked for a window nobody recorded
        self.sent.append((target, row["shape"], row["range"], row["run"]))
        self.clock += row["seconds"]
        body = json.dumps({"signature": row["signature"], "cache": row.get("cache")}).encode()
        return row["status"], body, row["seconds"], self.clock - row["seconds"]


def run_main(raw, extra=(), shapes=(W8, W9)):
    """perf_matrix.main() over the recorded rows; returns (written raw, replay, sleeps, sampler)."""
    replay = Replay(raw)
    sleeps = []
    FakeSampler.instances = []
    with tempfile.TemporaryDirectory() as d:
        out = os.path.join(d, "raw.json")
        argv = ["perf_matrix.py", "--set", raw["set"], "--runs", str(raw["runs"]), "--ranges", "1h,6h,24h",
                "--end", str(raw["end"]), "--timeout", "180", "--long-runs", "release=3",
                "--out", out, *extra]
        for name in shapes:
            argv += ["--shape", name]
        for name, url in URLS.items():
            argv += ["--target", f"{name}={url}"]
        with mock.patch.object(sys, "argv", argv), \
                mock.patch.object(perf_matrix, "request_full", lambda *a: (*replay.request(*a), replay.calls)), \
                mock.patch.object(perf_matrix, "CPUSampler", FakeSampler), \
                mock.patch.object(perf_matrix, "signature", lambda status, body, logs, ranked=False, shape=None, pattern_edge=None: json.loads(body)["signature"]), \
                mock.patch.object(perf_matrix, "loki_cache_stats", lambda body: json.loads(body)["cache"]), \
                mock.patch.object(perf_matrix.subprocess, "check_output", return_value="0\n"), \
                mock.patch.object(perf_matrix.urllib.request, "urlopen") as urlopen, \
                mock.patch.object(perf_matrix.time, "sleep", side_effect=sleeps.append), \
                contextlib.redirect_stdout(io.StringIO()):
            urlopen.return_value.__enter__.return_value.status = 200
            perf_matrix.main()
        with open(out) as f:
            written = json.load(f)
    return written, replay, sleeps, FakeSampler.instances[0]


def summarize(raw):
    with tempfile.TemporaryDirectory() as d:
        path, saved = os.path.join(d, "raw.json"), os.path.join(d, "summary.json")
        with open(path, "w") as f:
            json.dump(raw, f)
        args = argparse.Namespace(raw=path, baseline="release", candidate="main", reference="loki", label="t",
                                  save=saved, tolerance=0.01, cold=False, noise=0.25, min_delta=0.05, refresh="")
        with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            report.summarize(args)
        with open(saved) as f:
            return json.load(f)


class StepMatrixTest(unittest.TestCase):
    def test_scoped_steps_through_raw_summary_and_merged_artifact(self):
        import pr_smoke
        spec = {"ranges": {"1h": [3600, 10]}, "sets": {"test": {"ranges": ["1h"], "shapes": [
            {"name": "sample", "query": 'count_over_time({app="a"}[5m])', "covers": ["quality/query-range-settled-steps"]}]}}}
        seen = {}

        def respond(req, timeout):
            if isinstance(req, str):
                return mock.MagicMock()
            target = req.host
            run = seen.get(target, 0)
            seen[target] = run + 1
            headers = {}
            if target == "main":
                headers = {"X-Loki-VL-Backend-Calls": str(int(run == 0)), "X-Loki-VL-Query-Plan-Lowering": "on",
                           "X-Loki-VL-Route": "ordered-json-raw", "X-Loki-VL-Cache-Result": "miss",
                           "X-Loki-VL-Query-Steps": "cache=partial" if run else "cache=miss"}
            if run == 2:
                message = b"unexpected" if target == "main" else b""
                raise urllib.error.HTTPError(req.full_url, 400, "", headers, io.BytesIO(message))
            if run:
                # The signatures are identical after clipping. Only one proxy sent the full matching error.
                message = b"invalid " + b"x" * 100 + (b"!" if target == "main" else b"?")
                raise urllib.error.HTTPError(req.full_url, 400, "", headers, io.BytesIO(message))
            response = mock.MagicMock()
            response.__enter__.return_value = response
            response.headers, response.status = headers, 200
            response.read.return_value = b'{"status":"success","data":{"resultType":"matrix","result":[]}}'
            return response

        with tempfile.TemporaryDirectory() as d:
            raw_file = os.path.join(d, "raw.json")
            argv = ["perf_matrix.py", "--set", "test", "--step-matrix", "--runs", "3", "--out", raw_file]
            for name, url in URLS.items():
                argv += ["--target", f"{name}={url}"]
            with mock.patch.object(sys, "argv", argv), mock.patch.object(perf_matrix, "load_shapes", return_value=spec), \
                    mock.patch.object(perf_matrix, "CPUSampler", FakeSampler), \
                    mock.patch.object(perf_matrix.subprocess, "check_output", return_value="0\n"), \
                    mock.patch.object(perf_matrix.urllib.request, "urlopen", side_effect=respond), contextlib.redirect_stdout(io.StringIO()):
                perf_matrix.main()
            with open(raw_file) as f:
                raw = json.load(f)
            self.assertEqual(seen, {"main": 3, "release": 3, "loki": 3})
            summary = summarize(raw)
            self.assertEqual(report.refresh_timings(raw)[("sample", "1h")]["steps"], summary["rows"][0]["step_matrix"]["matrix"])
            pr_smoke.write_summaries([summary], d)
            with open(os.path.join(d, "step-matrix.json")) as f:
                rows = {(r["target"], r["run"]): r for r in json.load(f)}
            self.assertEqual(len(rows), 6)
            self.assertIs(rows["main", 2]["error_body_match"], False)
            self.assertIs(rows["release", 2]["error_body_match"], True)
            self.assertEqual(rows["main", 0]["covers"], ["quality/query-range-settled-steps"])
            self.assertTrue(rows["main", 0]["signature_match"])
            later = rows["main", 1]
            self.assertEqual((later["planner"], later["route"], later["lookup"], later["vl_calls"]),
                             ("on", "ordered-json-raw", "partial", 0))
            self.assertTrue(later["code_match"])
            self.assertFalse(later["error_body_match"])
            self.assertIsNone(later["signature_match"])
            self.assertTrue(rows["release", 1]["error_body_match"])
            for key in ("planner", "route", "eligible", "vl_calls", "lookup"):
                self.assertIsNone(rows["release", 1][key])
            self.assertIn("| main | on | 0 | 2 | 1 |", pr_smoke.step_summary([summary]))
            self.assertIn("| release | unknown |", pr_smoke.step_summary([summary]))

    def test_bypass_fallback_and_missing_reference_are_distinct(self):
        read = perf_matrix.reuse.step_headers
        for reason in ("shape", "disabled"):
            headers = read({"X-Loki-VL-Query-Steps": "eligibility=" + reason, "X-Loki-VL-Query-Plan-Lowering": "off"})
            proxy = {"run": 1, "end": 10, "status": 200, "step_headers": headers}
            row, = report.step_observations({"pr": [proxy]}, "loki", 0)
            self.assertEqual((row["eligible"], row["bypass"], row["planner"]), (False, reason, "off"))
            self.assertIsNone(row["code_match"])
        proxy["step_headers"] = read({"X-Loki-VL-Query-Steps": "cache=fallback,fallback=merge_rejected,admission=evaluator"})
        proxy["original_window_correctness"] = {"complete": True, "end": 10, "targets": {"pr": {"parity_vs_reference": "same"}}}
        ref = {"run": 1, "end": 10, "status": 200, "cache": {"result": {"entriesFound": 1, "entriesRequested": 1}}}
        row, = report.step_observations({"pr": [proxy], "loki": [ref]}, "loki", 0)
        self.assertEqual((row["eligible"], row["fallback"], row["admission"]), (True, "merge_rejected", "evaluator"))
        self.assertEqual((row["reference_skip"], row["oracle_parity"]), ("cache", "same"))
        self.assertIsNone(row["signature_match"])
        invalid = read({"X-Loki-VL-Query-Steps": "cache=hit,cache=miss", "X-Loki-VL-Route": "{user=query}"})
        self.assertNotIn("cache", invalid)
        self.assertIsNone(invalid["route"])


class RankedSignatureTest(unittest.TestCase):
    """Loki picks one of several tied series at each step, so a topk answer's series count is no evidence."""

    @staticmethod
    def body(*series):
        return json.dumps({"data": {"resultType": "matrix", "result": [
            {"metric": {"s": name}, "values": [[1, v], [2, v]]} for name, v in series]}}).encode()

    def test_a_ranked_answer_names_no_series_count(self):
        proxy = perf_matrix.signature(200, self.body(("a", "5"), ("b", "4")), False, True)
        loki = perf_matrix.signature(200, self.body(("a", "5"), ("b", "4"), ("c", "4")), False, True)
        self.assertEqual(proxy, "series=ranked points=4 sum=18")
        self.assertNotEqual(proxy, loki)  # a third series adds points: a real difference stays visible
        again = perf_matrix.signature(200, self.body(("a", "5"), ("c", "4")), False, True)
        self.assertEqual(proxy, again)  # a different tied pick with the same values is the same answer
        self.assertEqual(report.parity(proxy, again, 0.01), "same")

    def test_a_patterns_answer_is_its_lines_and_steps(self):
        # Loki and the proxy mine different patterns: the lines they count, per step, are what compares.
        body = json.dumps({"status": "success", "data": [
            {"pattern": "a <_>", "samples": [[10, 2], [20, 3]]}, {"pattern": "b", "level": "info", "samples": [[20, 1]]}]}).encode()
        self.assertEqual(perf_matrix.signature(200, body, False), "patterns lines=6 steps=2")
        other_text = json.dumps({"status": "success", "data": [{"pattern": "a b", "samples": [[10, 2], [20, 4]]}]}).encode()
        self.assertEqual(perf_matrix.signature(200, other_text, False), "patterns lines=6 steps=2")

    def test_other_answers_keep_the_series_count(self):
        self.assertEqual(perf_matrix.signature(200, self.body(("a", "5"), ("b", "4")), False), "series=2 points=4 sum=18")
        wrong = perf_matrix.signature(200, self.body(("a", "5"), ("b", "9")), False, True)
        self.assertEqual(report.parity(perf_matrix.signature(200, self.body(("a", "5"), ("b", "4")), False, True), wrong, 0.01), "differs")


# conformance: quality/detected-metadata-signatures
class MetadataShapeTest(unittest.TestCase):
    def test_detected_lists_use_the_same_names_with_or_without_the_data_alias(self):
        with open(os.path.join(os.path.dirname(FIXTURE), "loki-metadata-protocol.json")) as source:
            fixture = json.load(source)
        for key, endpoint, kind in (("fields", "detected_fields", "fields"),
                                    ("detectedLabels", "detected_labels", "labels")):
            shape = {"path": "/loki/api/v1/" + endpoint}
            reply = next(r["body"] for r in fixture["responses"] if r["path"] == shape["path"])
            parsed = json.loads(reply)
            rows = list(reversed(parsed[key]))
            expected = perf_matrix.signature(200, reply.encode(), False)
            self.assertTrue(expected.startswith(kind + "="))
            wrapped = json.dumps({**parsed, key: rows, "data": rows, "status": "success"}).encode()
            self.assertEqual(perf_matrix.signature(200, wrapped, False), expected)
            self.assertEqual(perf_matrix.answer_proof(200, wrapped, shape), "answer")
            changed = [{**rows[0], "label": "unrelated"}, *rows[1:]]
            self.assertNotEqual(perf_matrix.signature(200, json.dumps({key: changed}).encode(), False), expected)
            for alias in (None, changed, [{**rows[0], "cardinality": False}, *rows[1:]], rows + rows):
                bad = json.dumps({key: rows, "data": alias}).encode()
                self.assertIsNone(perf_matrix.answer_proof(200, bad, shape))
                self.assertEqual(perf_matrix.signature(200, bad, False), "unparseable")
            for bad in ({key: [None]}, {key: rows + rows}, {"data": rows}, {"data": {key: rows}}):
                self.assertEqual(perf_matrix.signature(200, json.dumps(bad).encode(), False, shape=shape), "unparseable")

    def test_series_signature_ignores_label_key_order(self):
        """Loki lists a series' labels in map order, which differs per answer; the same labels are the same answer."""
        a = json.dumps({"status": "success", "data": [{"a__b": "1", "service_name": "x", "__x": "2"}]}).encode()
        b = json.dumps({"status": "success", "data": [{"service_name": "x", "__x": "2", "a__b": "1"}]}).encode()
        renamed = json.dumps({"status": "success", "data": [{"a_b": "1", "service_name": "x", "_x": "2"}]}).encode()
        self.assertEqual(perf_matrix.signature(200, a, False), perf_matrix.signature(200, b, False))
        self.assertNotEqual(perf_matrix.signature(200, a, False), perf_matrix.signature(200, renamed, False))

    def test_matching_name_signature_still_checks_field_attributes(self):
        shape = {"path": "/loki/api/v1/detected_fields"}
        row = {"label": "amount", "type": "float", "cardinality": 6, "parsers": ["json"]}
        body = json.dumps({"fields": [row]}).encode()
        other = [{**row, "type": "string"}]
        changed = json.dumps({"fields": other, "data": other}).encode()
        self.assertEqual(perf_matrix.signature(200, body, False, shape=shape),
                         perf_matrix.signature(200, changed, False, shape=shape))
        proof = perf_matrix.first_window_correctness(
            {t: {"reply": (200, body if t == "loki" else changed, .1, 10000, None)} for t in ("base", "pr", "loki")},
            shape, "1h", "", 3600, 60, 10000, {t: "http://" + t for t in ("base", "pr", "loki")}, "0", 30)
        self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "differs")

    def test_empty_detected_fields_are_endpoint_specific(self):
        shape = {"path": "/loki/api/v1/detected_fields"}
        expected = perf_matrix.signature(200, b'{"fields":[],"data":[]}', False, shape=shape)
        self.assertTrue(expected.startswith("fields=0 "))
        self.assertEqual(perf_matrix.signature(200, b'{}', False, shape=shape), expected)
        self.assertTrue(perf_matrix.signature(400, b'{}', False, shape=shape).startswith("ERR "))
        for path in ("detected_labels", "labels", "index/stats"):
            self.assertNotEqual(perf_matrix.signature(200, b'{}', False, shape={"path": "/loki/api/v1/" + path}), expected)

    def test_matrix_accepts_metadata_shape_without_query(self):
        with tempfile.TemporaryDirectory() as directory:
            shapes = os.path.join(directory, "shapes.json")
            out = os.path.join(directory, "raw.json")
            with open(shapes, "w") as handle:
                json.dump({"ranges": {"1h": [3600, 60]}, "sets": {"metadata-inventory": {
                    "ranges": ["1h"], "shapes": [{"name": "explore labels", "path": "/loki/api/v1/labels"}]
                }}}, handle)
            argv = ["perf_matrix.py", "--set", "metadata-inventory", "--shapes-file", shapes,
                    "--runs", "1", "--end", "1700003600", "--target", "pr=http://pr", "--out", out]
            FakeSampler.instances = []
            with mock.patch.object(sys, "argv", argv), \
                    mock.patch.object(perf_matrix, "request_full", return_value=(200, b'{"data":["app"]}', 0.01, 1000.0, None)), \
                    mock.patch.object(perf_matrix, "CPUSampler", FakeSampler), \
                    mock.patch.object(perf_matrix.subprocess, "check_output", return_value="0\n"), \
                    contextlib.redirect_stdout(io.StringIO()):
                perf_matrix.main()
            with open(out) as handle:
                rows = json.load(handle)["rows"]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["status"], 200)
            self.assertIn("names=1", rows[0]["signature"])


class ExactRepeatTest(unittest.TestCase):
    """--exact-repeat: the same request twice in a row at a settled window, the second one's cost kept apart."""

    def run_matrix(self, calls_of, extra=(), background=1):
        seen, state = {}, {"vl_calls": 0.0, "vl_bytes": 0.0}
        asked = []

        def request_full(url, headers, tenant, timeout):
            n = seen[url] = seen.get(url, 0) + 1
            calls = calls_of(url, n)
            asked.append((url, calls))
            if not url.startswith("http://loki"):
                # the counters also move by the proxy's own background calls
                state["vl_calls"] += (calls or 0) + background
                state["vl_bytes"] += 100.0 * (calls or 0)
            return 200, b'{"data":["app"]}', 0.01, 1000.0, calls

        with tempfile.TemporaryDirectory() as directory:
            shapes, out = os.path.join(directory, "shapes.json"), os.path.join(directory, "raw.json")
            with open(shapes, "w") as handle:
                json.dump({"ranges": {"1h": [3600, 60]}, "sets": {"meta": {"ranges": ["1h"], "shapes": [
                    {"name": "labels", "path": "/loki/api/v1/labels"}]}}}, handle)
            argv = ["perf_matrix.py", "--set", "meta", "--shapes-file", shapes, "--runs", "2", "--end", "1700003640",
                    "--target", "pr=http://pr", "--target", "loki=http://loki", "--proxy-metrics", "--out", out, *extra]
            FakeSampler.instances = []
            with mock.patch.object(sys, "argv", argv), \
                    mock.patch.object(perf_matrix, "request_full", request_full), \
                    mock.patch.object(perf_matrix.reuse, "scrape", lambda base, timeout=10: dict(state) if base == "http://pr" else None), \
                    mock.patch.object(perf_matrix, "CPUSampler", FakeSampler), \
                    mock.patch.object(perf_matrix.subprocess, "check_output", return_value="0\n"), \
                    contextlib.redirect_stdout(io.StringIO()):
                perf_matrix.main()
            with open(out) as handle:
                return json.load(handle), asked

    def test_the_end_is_settled_and_on_the_step(self):
        self.assertEqual(perf_matrix.exact_repeat_end(1700003640, {}, 60), 1700003640 - 660)
        self.assertEqual(perf_matrix.exact_repeat_end(1700003630, {}, 300) % 300, 0)
        self.assertLess(1700003630 - perf_matrix.exact_repeat_end(1700003630, {}, 300), 660 + 300)
        self.assertEqual(perf_matrix.exact_repeat_end(1700003640, {"end_offset": 600}, 60), 1700003640 - 600 - 660)
        self.assertEqual(perf_matrix.exact_repeat_end(1700003640, {}, 0), 1700003640 - 660)
        # Older than the proxy's -query-range-freshness (10 minutes).
        self.assertGreater(perf_matrix.EXACT_REPEAT_AGE, 600)

    def test_each_proxy_is_asked_twice_in_a_row_and_the_second_ask_is_kept(self):
        # A request answered again at the same URL starts no VictoriaLogs call; the first ask of a URL starts two.
        raw, asked = self.run_matrix(lambda url, n: 2 if n == 1 else 0, ["--exact-repeat"])
        self.assertEqual(raw["exact_repeat_age_s"], perf_matrix.EXACT_REPEAT_AGE)
        (e,) = raw["exact_repeats"]
        self.assertEqual((e["target"], e["shape"], e["range"], e["end"]), ("pr", "labels", "1h", 1700003640 - 660))
        self.assertNotIn("problem", e)
        self.assertEqual(e["fill"]["vl_calls_header"], 2)
        self.assertEqual(e["repeat"]["vl_calls_header"], 0)
        # The request's own calls, not the counters': the proxy's background call moved them by 1 around the repeat.
        self.assertEqual(e["repeat"]["reuse"], {"background_vl_calls": 1.0})
        self.assertEqual(e["fill"]["reuse"], {"vl_calls": 2.0, "vl_bytes": 200.0, "background_vl_calls": 1.0})
        # Loki is not asked; the two asks are adjacent and at the same URL.
        urls = [u for u, _ in asked if "660" not in u]
        exact = [u for u, _ in asked if f"end={1700003640 - 660}000000000" in u]
        self.assertEqual(len(exact), 2)
        self.assertEqual(exact[0], exact[1])
        self.assertFalse(any(u.startswith("http://loki") for u in exact))
        self.assertTrue(urls)
        i = [u for u, _ in asked].index(exact[0])
        self.assertEqual(asked[i + 1][0], exact[0])
        # The runs' rows carry the header's count too, and their reuse is the request's own.
        pr = [r for r in raw["rows"] if r["target"] == "pr"]
        self.assertEqual([r["vl_calls_header"] for r in pr], [2, 2])
        self.assertEqual(pr[0]["reuse"]["vl_calls"], 2.0)

    def test_without_the_flag_nothing_is_measured_apart(self):
        raw, asked = self.run_matrix(lambda url, n: 0, [])
        self.assertEqual(raw["exact_repeats"], [])
        self.assertIsNone(raw["exact_repeat_age_s"])
        self.assertEqual(len(asked), 4)  # two runs, two targets

    def test_a_proxy_without_the_header_is_counted_by_the_counters(self):
        raw, _ = self.run_matrix(lambda url, n: None, ["--exact-repeat"], background=2)
        (e,) = raw["exact_repeats"]
        self.assertIsNone(e["repeat"]["vl_calls_header"])
        self.assertEqual(e["repeat"]["reuse"], {"vl_calls": 2.0})  # the counters' delta: its background call is counted
        self.assertTrue(all("vl_calls_header" not in r for r in raw["rows"]))

    def test_a_pair_that_answered_differently_carries_a_problem_and_no_cost(self):
        raw, _ = self.run_matrix(lambda url, n: 0, ["--exact-repeat"])
        self.assertNotIn("problem", raw["exact_repeats"][0])
        answers = iter(f"answer {i}" for i in range(100))
        with mock.patch.object(perf_matrix, "signature", side_effect=lambda *a, **kw: next(answers)):
            raw, _ = self.run_matrix(lambda url, n: 0, ["--exact-repeat"])
        (e,) = raw["exact_repeats"]
        self.assertEqual(e["problem"], "the repeat answered differently")

    def test_the_summary_keeps_both_repeats_apart(self):
        raw, _ = self.run_matrix(lambda url, n: 2 if n == 1 else 0, ["--exact-repeat"])
        raw["targets"] = ["pr", "loki"]
        with tempfile.TemporaryDirectory() as d:
            path, saved = os.path.join(d, "raw.json"), os.path.join(d, "summary.json")
            with open(path, "w") as f:
                json.dump(raw, f)
            args = argparse.Namespace(raw=path, baseline="pr", candidate="pr", reference="loki", label="t", save=saved,
                                      tolerance=0.01, cold=False, noise=0.25, min_delta=0.05, refresh="")
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                report.summarize(args)
            with open(saved) as f:
                summary = json.load(f)
        slot = summary["rows"][0]["reuse"]["pr"]
        self.assertEqual(slot["cold"]["vl_calls"], 2.0)
        self.assertEqual(slot["exact_repeat"], {"background_vl_calls": 1.0})
        self.assertEqual(slot["exact_fill"]["vl_calls"], 2.0)
        # A problem is carried, never a clean repeat.
        raw["exact_repeats"][0]["problem"] = "the repeat answered differently"
        with tempfile.TemporaryDirectory() as d:
            path, saved = os.path.join(d, "raw.json"), os.path.join(d, "summary.json")
            with open(path, "w") as f:
                json.dump(raw, f)
            args = argparse.Namespace(raw=path, baseline="pr", candidate="pr", reference="loki", label="t", save=saved,
                                      tolerance=0.01, cold=False, noise=0.25, min_delta=0.05, refresh="")
            with contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                report.summarize(args)
            with open(saved) as f:
                slot = json.load(f)["rows"][0]["reuse"]["pr"]
        self.assertNotIn("exact_repeat", slot)
        self.assertEqual(slot["exact_repeat_problem"], "the repeat answered differently")


class ProfileRecordTest(unittest.TestCase):
    def test_the_profile_and_the_unaligned_builds_go_into_the_raw_file(self):
        raw = recorded()
        written, _, _, _ = run_main(raw, ["--profile", "aligned", "--not-like-for-like", "release"])
        self.assertEqual((written["profile"], written["not_like_for_like"]), ("aligned", ["release"]))
        written, _, _, _ = run_main(raw)
        self.assertEqual((written["profile"], written["not_like_for_like"]), ("", []))


class NoSleepTest(unittest.TestCase):
    def test_only_the_servers_own_internal_error_body_is_a_failure_proof(self):
        valid = perf_matrix.answer_proof
        proof = valid(500, b"Internal Server Error\n", {})
        self.assertTrue(proof.startswith("failure:"))
        self.assertEqual(proof, valid(500, b"Internal Server Error", {}))
        self.assertEqual(proof, valid(500, b'{"error":"Internal Server Error"}', {}))  # the same failure in an error envelope
        # not the body, not the status, or not plain: infrastructure and other answers stay unproved
        for status, body in ((500, b"plugin.unavailable"), (500, b"Internal Server Error: upstream down"),
                             (500, b"<html>502 Bad Gateway</html>"), (500, b""), (502, b"Internal Server Error"),
                             (503, b"Internal Server Error"), (504, b"Internal Server Error"),
                             (200, b"Internal Server Error"), (500, b'{"error":"Internal Server Error: upstream down"}'),
                             (500, b"too many outstanding requests")):
            self.assertIsNone(valid(status, body, {}), (status, body))

    def test_runtime_answers_distinguish_empty_query_rejections_and_infrastructure(self):
        valid = perf_matrix.answer_proof
        self.assertEqual(valid(200, b'{"data":{"resultType":"matrix","result":[]}}', {}), "answer")
        self.assertIsNone(valid(200, b'{"data":{"result":[]}}', {}))
        self.assertEqual(valid(200, b'{"data":[]}', {"path": "/loki/api/v1/labels"}), "answer")
        self.assertIsNone(valid(200, b'{}', {}))
        self.assertIsNone(valid(500, b'plugin.unavailable', {}))
        series_limit = (b"maximum number of series (500) reached for a single query; consider reducing query cardinality "
                        b"by adding more specific stream selectors, reducing the time range, or aggregating results with "
                        b"functions like sum(), count() or topk()")
        for body in (series_limit, b"only label matchers are supported", b"limit reached while evaluating the query",
                     b'strconv.Atoi: parsing "abc": invalid syntax'):
            self.assertTrue(valid(400, body, {}).startswith("rejection:"))
        self.assertIsNone(valid(500, b"too many outstanding requests", {}))
        self.assertIsNone(valid(403, b'permission denied', {}))
        self.assertNotEqual(valid(400, b'parse error: bad token', {}), valid(400, b'parse error: unexpected operator', {}))
        self.assertEqual(perf_matrix.query_lookback('sum(rate({a="b"}[1h5m] offset 30s))'), 3930)

    def test_runtime_selection_keeps_each_shapes_own_ranges(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "selection.json")
            with open(path, "w") as f:
                json.dump({"runtime_proof": {"cells": {f"unwrap-sum-without/{W8}": ["1h"],
                                                         f"unwrap-sum-without/{W9}": ["instant"]}}}, f)
            written, _, _, _ = run_main(recorded(), ["--range-plan", path])
        self.assertTrue(written["rows"])
        self.assertEqual({r["range"] for r in written["rows"] if r["shape"] == W8}, {"1h"})

    def test_cells_plan_gives_a_shape_its_own_ranges_and_the_others_the_run_ranges(self):
        with tempfile.TemporaryDirectory() as directory:
            path = os.path.join(directory, "selection.json")
            with open(path, "w") as f:
                json.dump({"cells": {f"unwrap-sum-without/{W8}": ["1h", "24h"]}}, f)
            written, _, _, _ = run_main(recorded(), ["--ranges", "6h", "--cells-plan", path])
        self.assertEqual({r["range"] for r in written["rows"] if r["shape"] == W8}, {"1h", "24h"})
        self.assertEqual({r["range"] for r in written["rows"] if r["shape"] == W9}, {"instant"})
        self.assertFalse(written.get("runtime_proof"))
        self.assertFalse(any("answer_proof" in r for r in written["rows"]))

    def test_no_request_is_followed_by_a_sleep(self):
        _, replay, sleeps, _ = run_main(recorded())
        self.assertGreater(len(replay.sent), 50)
        self.assertEqual(sleeps, [])

    def test_pause_is_opt_in(self):
        _, replay, sleeps, _ = run_main(recorded(), ["--pause", "0.05"])
        self.assertEqual(sleeps, [0.05] * len(replay.sent))

    def test_cpu_is_read_from_the_sampler_after_the_last_request(self):
        written, replay, _, sampler = run_main(recorded())
        measured = [r for r in written["rows"] if "skipped" not in r]
        self.assertEqual(len(sampler.windows), len(measured))
        self.assertEqual(len(sampler.drained), 1)
        # the sampler is given time to take a sample covering the last request's window
        self.assertEqual(sampler.drained[0], max(t1 for _, t1 in sampler.windows) + perf_matrix.SAMPLE_WINDOW)
        self.assertTrue(all((r["vl_cpu_max"], r["vl_cpu_avg"]) == (12.5, 6.25) for r in measured))

    def test_rows_keep_their_field_order(self):
        written, _, _, _ = run_main(recorded())
        first = recorded()["rows"][0]
        self.assertEqual(list(written["rows"][0]), [*first, "at", "response_bytes"])
        self.assertGreater(written["rows"][0]["response_bytes"], 0)
        self.assertTrue(all(isinstance(r["at"], int) for r in written["rows"] if "skipped" not in r))
        self.assertTrue(all("at" not in r for r in written["rows"] if "skipped" in r))


class DrainTest(unittest.TestCase):
    def test_returns_once_a_sample_covers_the_deadline(self):
        s = perf_matrix.CPUSampler("c")
        s.samples = [(100.0, 1.0), (205.0, 2.0)]
        self.assertTrue(s.drain(200.0, timeout=1))

    def test_gives_up_after_the_timeout(self):
        s = perf_matrix.CPUSampler("c")
        s.samples = [(100.0, 1.0)]
        self.assertFalse(s.drain(200.0, timeout=0.2))
        self.assertFalse(perf_matrix.CPUSampler("c").drain(1.0, timeout=0.2))

    def test_between_still_uses_a_window_around_the_request(self):
        s = perf_matrix.CPUSampler("c")
        s.samples = [(9.0, 1.0), (10.5, 5.0), (12.4, 7.0), (14.0, 99.0)]
        self.assertEqual(s.between(10.0, 11.0), (7.0, 13.0 / 3))
        self.assertEqual(s.between(50.0, 51.0), (None, None))


class LokiTimeoutTest(unittest.TestCase):
    def test_is_timeout_needs_status_zero_and_the_timeout_text(self):
        self.assertTrue(perf_matrix.is_timeout(0, b"timed out"))
        self.assertTrue(perf_matrix.is_timeout(0, b"<urlopen error timed out>"))
        self.assertFalse(perf_matrix.is_timeout(0, b"[Errno 61] Connection refused"))
        self.assertFalse(perf_matrix.is_timeout(504, b"timed out"))

    def test_loki_is_asked_once_per_timed_out_shape_and_range(self):
        written, replay, _, _ = run_main(recorded())
        loki = [s for s in replay.sent if s[0] == "loki" and s[1] == W8]
        self.assertEqual(sorted(loki), [("loki", W8, "1h", r) for r in range(7)]
                         + [("loki", W8, "24h", 0), ("loki", W8, "6h", 0)])
        # the proxies still run every run of every range
        for target, runs in (("release", 7 + 7 + 3), ("main", 21)):  # the weekly run caps the baseline's 24h runs at 3
            self.assertEqual(len([s for s in replay.sent if s[0] == target and s[1] == W8]), runs)
        self.assertEqual([t["range"] for t in written["timeouts"]], ["6h", "24h"])
        self.assertEqual({t["run"] for t in written["timeouts"]}, {0})
        self.assertEqual(written["timeouts"][0]["target"], "loki")

    def test_skipped_rows_repeat_the_timeout_and_are_marked(self):
        written, _, _, _ = run_main(recorded())
        rows = [r for r in written["rows"] if r["target"] == "loki" and r["shape"] == W8 and r["range"] == "6h"]
        self.assertEqual([r["run"] for r in rows], list(range(7)))
        self.assertEqual({(r["status"], r["seconds"], r["signature"]) for r in rows}, {(0, 180.002, "ERR timed out")})
        self.assertNotIn("skipped", rows[0])
        self.assertTrue(all(r["skipped"] == "loki_timeout" and r["vl_cpu_max"] is None for r in rows[1:]))
        self.assertEqual([r["end"] for r in rows], [r["end"] for r in recorded()["rows"]
                                                    if r["target"] == "loki" and r["shape"] == W8 and r["range"] == "6h"])

    def test_a_proxy_that_times_out_is_still_measured_every_run(self):
        raw = recorded()
        for r in raw["rows"]:
            if r["target"] == "main" and r["shape"] == W8 and r["range"] == "6h":
                r.update(status=0, signature="ERR timed out", seconds=90.0)
        written, replay, _, _ = run_main(raw)
        self.assertEqual(len([s for s in replay.sent if s[0] == "main" and s[2] == "6h"]), 7)
        self.assertEqual(written["timeouts"][0]["target"], "loki")
        self.assertEqual(len(written["timeouts"]), 2)

    def test_a_timeout_in_a_later_run_skips_only_the_runs_after_it(self):
        raw = recorded()
        for r in raw["rows"]:
            if r["target"] == "loki" and r["shape"] == W8 and r["range"] == "1h" and r["run"] >= 3:
                r.update(status=0, signature="ERR timed out", seconds=180.0)
        written, replay, _, _ = run_main(raw)
        sent = sorted(s[3] for s in replay.sent if s[0] == "loki" and s[1] == W8 and s[2] == "1h")
        self.assertEqual(sent, [0, 1, 2, 3])
        skipped = [r["run"] for r in written["rows"] if r.get("skipped") and r["range"] == "1h"]
        self.assertEqual(skipped, [4, 5, 6])

    def test_a_failure_that_is_not_a_timeout_is_asked_again(self):
        raw = recorded()
        for r in raw["rows"]:
            if r["target"] == "loki" and r["shape"] == W8 and r["range"] == "6h":
                r.update(status=0, signature="ERR [Errno 61] Connection refused")
        # a refused connection is not a timeout; the loop re-checks VictoriaLogs and goes on
        written, replay, _, _ = run_main(raw)
        self.assertEqual(len([s for s in replay.sent if s[0] == "loki" and s[2] == "6h"]), 7)
        self.assertEqual([t["range"] for t in written["timeouts"]], ["24h"])

    def test_known_timeouts_of_an_earlier_pass_are_not_asked_again(self):
        first, _, _, _ = run_main(recorded())
        raw = recorded()
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "raw-first.json")
            with open(path, "w") as f:
                json.dump(first, f)
            written, replay, sleeps, _ = run_main(raw, ["--known-timeouts", path])
        asked = [s for s in replay.sent if s[0] == "loki" and s[2] in ("6h", "24h")]
        self.assertEqual(asked, [])
        self.assertEqual(written["timeouts"], [])
        rows = [r for r in written["rows"] if r["target"] == "loki" and r["range"] == "24h"]
        self.assertEqual(len(rows), 7)
        self.assertTrue(all(r["skipped"] == "loki_timeout" and r["status"] == 0 for r in rows))
        self.assertEqual(sleeps, [])

    def test_no_known_timeouts_file_means_nothing_is_skipped(self):
        self.assertEqual(perf_matrix.read_known_timeouts(""), {})
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "old-raw.json")
            with open(path, "w") as f:
                json.dump({"rows": []}, f)  # a raw file from before the field existed
            self.assertEqual(perf_matrix.read_known_timeouts(path), {})


class ReplayedVerdictsTest(unittest.TestCase):
    """The summary of the shortened run says what the summary of the full recorded run says."""

    def test_summary_of_the_replayed_run_matches_the_recorded_one(self):
        full = summarize(recorded())
        written, _, _, _ = run_main(recorded())
        short = summarize(written)
        self.assertEqual(len(full["rows"]), len(short["rows"]))
        for key in ("verdicts", "result_differs_from_reference", "result_differs_preexisting", "valid", "stale_answers"):
            self.assertEqual(full[key], short[key], key)
        for a, b in zip(full["rows"], short["rows"]):
            self.assertEqual((a["shape"], a["range"]), (b["shape"], b["range"]))
            for key in a:
                if key in ("vl_cpu_max", "p50", "p95"):
                    continue  # CPU is re-sampled; Loki's timeout seconds are the first one's, not the median of 7
                self.assertEqual(a[key], b[key], (a["shape"], a["range"], key))
            for t in ("release", "main"):
                self.assertEqual(a["p50"][t], b["p50"][t])
                self.assertEqual(a["p95"][t], b["p95"][t])
            self.assertAlmostEqual(a["p50"]["loki"], b["p50"]["loki"], delta=0.2)
            self.assertAlmostEqual(a["p95"]["loki"], b["p95"]["loki"], delta=0.2)

    def test_the_timeouts_stay_loki_failures_in_the_over_2x_judgement(self):
        import over2x
        written, _, _, _ = run_main(recorded())
        rows = {(r["shape"], r["range"]): r for r in summarize(written)["rows"]}
        row = rows[(W8, "24h")]
        self.assertEqual(row["status"]["loki"], "0")
        self.assertEqual(over2x.judge(row["p50"]["main"], row["p50"]["loki"], row["status"]["main"],
                                      row["status"]["loki"], False), "loki_failed")


class StitchedReferenceTest(unittest.TestCase):
    """A Loki that cannot answer a whole request: its answer is stitched from pieces of the same grid (AGENTS.md)."""
    SHAPE = {"name": "F", "query": 'sum by (app) (count_over_time({env="p"}[5m]))'}
    END = 1_800_000_060  # on the minute, not on the hour: the first and the last piece are partial
    RANGE, RANGE_SPEC = "24h-20s", [86400, 20]

    @staticmethod
    def value(app, t):
        return str((t // 20) % 7 + (1 if app == "a" else 3))

    def loki(self, calls, cached=(), whole_limit=7200, boundary_shift=0, split_cache=False, failure=b"timed out",
             slow=None, holes=False):
        """request_full for base, pr and a Loki that times out above whole_limit seconds; `cached` lists the plain
        spelling's pieces (by end) that Loki's results cache answers whole; boundary_shift moves the whole-request
        check's points (a Loki that would disagree at a cut). split_cache models Loki's results cache as it keys an
        entry: query text, step and the split interval (1h) a request starts in; a request whose key an earlier
        answered request stored counts an entry found, whatever spelling or Cache-Control it is sent with.
        slow, in seconds, makes the whole request above whole_limit answer 200 after that long instead of timing out; with
        holes the slow answer misses every fifth point, as Loki's answer does after it cancelled work at its deadline."""
        stored = set()

        def request(url, headers, tenant, timeout, **kwargs):
            target = urllib.parse.urlsplit(url).netloc
            params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            start, end, step = int(params["start"][0]), int(params["end"][0]), int(params["step"][0])
            spelled = params["query"][0] != self.SHAPE["query"]
            calls.append((target, start, end, spelled, headers.get("Cache-Control")))
            whole_slow = target == "loki" and end - start > whole_limit
            if whole_slow and slow is None:
                return 0, failure, 180.0, 1000, None
            result = []
            for app in ("a", "b"):
                # b has samples only in the window's second half: a series that some pieces do not hold.
                points = [[t, self.value(app, t)] for t in range(start, end + 1, step)
                          if app == "a" or t >= self.END - 43200]
                if target == "loki" and end - start <= whole_limit and end - start > 3600 and boundary_shift:
                    points = [[t, str(int(v) + boundary_shift)] for t, v in points]
                if whole_slow and holes:
                    points = [p for i, p in enumerate(points) if i % 5]
                if points:
                    result.append({"metric": {"app": app}, "values": points})
            found = int(target == "loki" and not spelled and end in cached)
            if target == "loki" and split_cache:
                key = (params["query"][0], step, start // 3600)
                found = max(found, int(key in stored))
                stored.add(key)
            body = json.dumps({"status": "success", "data": {"resultType": "matrix", "result": result, "stats": {
                "cache": {"result": {"entriesRequested": 1, "entriesFound": found}}}}}).encode()
            return 200, body, slow if whole_slow else 0.1, 1000 + len(calls), None
        return request

    def run_matrix(self, request, runs=2, known=None, extra=()):
        spec = {"ranges": {self.RANGE: self.RANGE_SPEC}, "sets": {"series-level-fine-step": {"description": "unit", "ranges": [self.RANGE], "shapes": [self.SHAPE]}}}
        with tempfile.TemporaryDirectory() as directory:
            output, selection = os.path.join(directory, "raw.json"), os.path.join(directory, "selection.json")
            with open(selection, "w") as handle:
                json.dump({"runtime_proof": {"cells": {"series-level-fine-step/" + self.SHAPE["name"]: [self.RANGE]}}}, handle)
            argv = ["perf_matrix.py", "--set", "series-level-fine-step", "--runs", str(runs), "--end", str(self.END),
                    "--range-plan", selection, "--out", output]
            if known:
                with open(os.path.join(directory, "first.json"), "w") as handle:
                    json.dump(known, handle)
                argv += ["--known-timeouts", os.path.join(directory, "first.json")]
            argv += list(extra)
            for target in ("base", "pr", "loki"):
                argv += ["--target", target + "=http://" + target]
            with mock.patch.object(sys, "argv", argv), mock.patch.object(perf_matrix, "load_shapes", return_value=spec), \
                    mock.patch.object(perf_matrix, "request_full", request), mock.patch.object(perf_matrix, "CPUSampler", FakeSampler), \
                    mock.patch.object(perf_matrix.subprocess, "check_output", return_value="0\n"), \
                    mock.patch.object(perf_matrix.urllib.request, "urlopen") as health, contextlib.redirect_stdout(io.StringIO()):
                health.return_value.__enter__.return_value.status = 200
                perf_matrix.main()
            with open(output) as handle:
                return json.load(handle)

    def test_plan_covers_every_grid_point_once_and_cuts_on_the_hour(self):
        for start, end, step in ((1_800_000_060 - 86400, 1_800_000_060, 20), (0, 7200, 60), (3600, 3600 * 5, 120),
                                 (1_799_998_200, 1_800_003_600, 20), (40, 3640, 20)):
            plan = perf_matrix.stitch_plan(start, end, step)
            points = [t for s, e in plan for t in range(s, e + 1, step)]
            self.assertEqual(points, list(range(start, end + 1, step)), (start, end, step))
            self.assertEqual(plan[0][0], start)
            self.assertEqual(plan[-1][1], end)
            for (_, e), (s, _) in zip(plan, plan[1:]):
                self.assertEqual(s, e + step)
                self.assertEqual(s % perf_matrix.STITCH_PARTITION_S, 0)
        self.assertEqual(len(perf_matrix.stitch_plan(1_800_000_060 - 86400, 1_800_000_060, 20)), 25)
        for start, end, step in ((10, 7210, 20), (0, 7210, 20), (0, 7200, 0), (7200, 0, 20), (0.0, 7200, 20)):
            self.assertEqual(perf_matrix.stitch_plan(start, end, step), [], (start, end, step))

    def test_join_rejects_points_off_the_grid_and_repeats(self):
        def piece(points):
            return {"data": {"resultType": "matrix", "result": [{"metric": {"a": "1"}, "values": points}]}}
        joined, problem = perf_matrix.stitch_join([((0, 40), piece([[0, "1"], [40, "2"]])), ((60, 100), piece([[100, "3"]]))], 20)
        self.assertEqual((joined["data"]["result"], problem), ([{"metric": {"a": "1"}, "values": [[0, "1"], [40, "2"], [100, "3"]]}], ""))
        for parts in ([((0, 40), piece([[50, "1"]]))], [((0, 40), piece([[30, "1"]]))], [((0, 40), piece([[40, "1"]])), ((40, 80), piece([[40, "1"]]))],
                      [((0, 40), {"data": {"resultType": "vector", "result": []}})], [((0, 40), dict(piece([]), warnings=["w"]))]):
            self.assertIsNone(perf_matrix.stitch_join(parts, 20)[0], parts)

    def test_timed_out_loki_gets_a_stitched_reference_and_complete_samples(self):
        calls = []
        raw = self.run_matrix(self.loki(calls))
        loki = sorted((r for r in raw["rows"] if r["target"] == "loki"), key=lambda r: r["run"])
        self.assertEqual([(r["status"], r.get("skipped")) for r in loki], [(0, None), (0, "loki_timeout")])
        self.assertTrue(all(r["stitched"]["complete"] and len(r["stitched"]["partitions"]) == 25 for r in loki))
        self.assertEqual(loki[0]["seconds"], 180.0)  # the timing stays the whole request's timeout
        proof = next(r for r in raw["rows"] if r["run"] == 0)["original_window_correctness"]
        self.assertTrue(proof["complete"], proof.get("problem") or proof["reference"].get("problem"))
        self.assertEqual(proof["extra_reads"], 0)
        self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "same")
        check = proof["reference"]["whole_check"]
        self.assertEqual((check["end"] - check["start"], check["matches"]), (7200 - 20, True))
        # One whole timeout, 25 pieces per run, one whole-request check: nothing else reaches Loki.
        self.assertEqual(sum(1 for c in calls if c[0] == "loki"), 1 + 25 * 2 + 1)
        by_target = {}
        for r in raw["rows"]:
            by_target.setdefault(r["target"], []).append(r)
        samples = report.request_samples(by_target, 2, "loki", "pr")
        self.assertEqual({t: (v["complete"], v["measured"]) for t, v in samples.items()},
                         {"base": (True, 2), "pr": (True, 2), "loki": (True, 2)})
        self.assertEqual(samples["loki"]["stitched"], 2)
        # A confirm pass that does not send Loki the whole request again still proves its original window.
        confirm = self.run_matrix(self.loki([]), runs=3, known=raw)
        first = next(r for r in confirm["rows"] if r["run"] == 0)["original_window_correctness"]
        self.assertTrue(first["complete"], first)
        self.assertEqual(first["measured_reference"]["skipped"], "loki_timeout")

    def test_disconnected_loki_gets_exact_pieces_but_keeps_its_failed_whole_request(self):
        calls = []
        raw = self.run_matrix(self.loki(calls, failure=b"Remote end closed connection without response"))
        loki = sorted((r for r in raw["rows"] if r["target"] == "loki"), key=lambda r: r["run"])
        self.assertEqual([(r["status"], r.get("skipped")) for r in loki], [(0, None), (0, "loki_disconnected")])
        self.assertTrue(all(r["stitched"]["complete"] for r in loki))
        self.assertEqual(loki[0]["signature"], "ERR Remote end closed connection without response")
        self.assertEqual(loki[0]["seconds"], 180.0)
        self.assertEqual(sum(1 for c in calls if c[0] == "loki"), 1 + 25 * 2 + 1)
        proof = next(r for r in raw["rows"] if r["run"] == 0)["original_window_correctness"]
        self.assertTrue(proof["complete"], proof)
        confirm = self.run_matrix(self.loki([], failure=b"Remote end closed connection without response"), known=raw)
        proof = next(r for r in confirm["rows"] if r["run"] == 0)["original_window_correctness"]
        self.assertTrue(proof["complete"], proof)
        self.assertEqual(proof["measured_reference"]["skipped"], "loki_disconnected")

    def test_loki_read_answered_after_its_query_timeout_is_incomplete_and_stitched(self):
        """A 200 that took Loki's query timeout holds holes: it is handled as a timed-out request and stitched. The
        replay is the F1 row of a pull request's run (Loki 79.0 s, an answer of 19,678 points where the pieces hold 64,815)."""
        for holes in (True, False):  # the answer with holes, and one that is slow but complete: the same stitched reference
            calls = []
            raw = self.run_matrix(self.loki(calls, slow=79.0, holes=holes))
            loki = sorted((r for r in raw["rows"] if r["target"] == "loki"), key=lambda r: r["run"])
            self.assertEqual([(r["status"], r.get("skipped"), r["reference_incomplete"]) for r in loki],
                             [(200, None, "loki_timeout"), (200, "loki_timeout", "loki_timeout")])
            self.assertEqual([r["seconds"] for r in loki], [79.0, 79.0])
            self.assertIsNone(loki[0]["answer_proof"])
            self.assertEqual(loki[0]["incomplete_answer_proof"], "answer")
            self.assertTrue(all(r["stitched"]["complete"] and len(r["stitched"]["partitions"]) == 25 for r in loki))
            proof = next(r for r in raw["rows"] if r["run"] == 0)["original_window_correctness"]
            self.assertTrue(proof["complete"], proof.get("problem") or proof["reference"].get("problem"))
            self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "same")
            self.assertEqual(proof["measured_reference"]["reference_incomplete"], "loki_timeout")
            self.assertEqual(proof["reference"]["reference_kind"], perf_matrix.STITCHED_KIND)
            # One whole read, 25 pieces per run and the whole-request check: the same reads as a timeout.
            self.assertEqual(sum(1 for c in calls if c[0] == "loki"), 1 + 25 * 2 + 1)
            by_target = {}
            for r in raw["rows"]:
                by_target.setdefault(r["target"], []).append(r)
            samples = report.request_samples(by_target, 2, "loki", "pr")
            self.assertEqual((samples["loki"]["complete"], samples["loki"]["stitched"]), (True, 2))
            # A confirm pass sends no whole read again and proves its original window the same way.
            confirm = self.run_matrix(self.loki([], slow=79.0, holes=holes), runs=3, known=raw)
            first = next(r for r in confirm["rows"] if r["run"] == 0)["original_window_correctness"]
            self.assertTrue(first["complete"], first)
            self.assertEqual(first["measured_reference"]["skipped"], "loki_timeout")
            self.assertEqual(first["measured_reference"]["reference_incomplete"], "loki_timeout")

    def test_loki_read_faster_than_its_query_timeout_is_its_answer(self):
        for extra, slow in (([], 59.9), (["--loki-query-timeout", "0"], 79.0), (["--loki-query-timeout", "100"], 79.0)):
            calls = []
            raw = self.run_matrix(self.loki(calls, slow=slow), extra=extra)
            loki = [r for r in raw["rows"] if r["target"] == "loki"]
            self.assertTrue(all(r["status"] == 200 and "reference_incomplete" not in r and "stitched" not in r for r in loki), (extra, slow))
            self.assertTrue(all(r["answer_proof"] == "answer" and not r.get("skipped") for r in loki), (extra, slow))

    def test_stitched_reference_of_a_slow_read_still_fails_a_proxy_that_differs(self):
        """The slow read's own answer is no reference, the stitched one is: a proxy that differs from the pieces fails."""
        raw = self.run_matrix(self.loki([], slow=79.0, holes=True), extra=["--loki-query-timeout", "60"])
        proof = next(r for r in raw["rows"] if r["run"] == 0)["original_window_correctness"]
        self.assertTrue(proof["complete"])
        # The proxies answered the whole window: they equal the stitched answer, which holds the points the slow read lost.
        self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "same")
        self.assertEqual(proof["targets"]["base"]["parity_vs_reference"], "same")

        def proxy_with_hole(url, headers, tenant, timeout, **kwargs):
            status, body, seconds, started, calls = self.loki([], slow=79.0, holes=True)(url, headers, tenant, timeout, **kwargs)
            if urllib.parse.urlsplit(url).netloc == "pr" and status == 200:
                doc = json.loads(body)
                doc["data"]["result"][0]["values"].pop(3)
                body = json.dumps(doc).encode()
            return status, body, seconds, started, calls
        raw = self.run_matrix(proxy_with_hole)
        proof = next(r for r in raw["rows"] if r["run"] == 0)["original_window_correctness"]
        self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "differs")
        self.assertEqual(proof["targets"]["base"]["parity_vs_reference"], "same")

    def test_cached_pieces_are_read_again_and_a_cut_mismatch_is_no_reference(self):
        calls = []
        plan = perf_matrix.stitch_plan(self.END - 86400, self.END, 20)
        raw = self.run_matrix(self.loki(calls, cached={plan[3][1]}))
        proof = next(r for r in raw["rows"] if r["run"] == 0)["original_window_correctness"]
        self.assertTrue(proof["complete"], proof)
        self.assertEqual(proof["extra_reads"], 1)
        spelled = [c for c in calls if c[0] == "loki" and c[3]]
        self.assertEqual(len(spelled), 25 + 1)
        self.assertTrue(all(c[4] == "no-cache" for c in spelled))
        raw = self.run_matrix(self.loki([], boundary_shift=1))
        proof = next(r for r in raw["rows"] if r["run"] == 0)["original_window_correctness"]
        self.assertFalse(proof["complete"])
        self.assertFalse(proof["reference"]["whole_check"]["matches"])
        # A Loki that cannot answer the pieces either leaves no reference at all.
        calls = []
        raw = self.run_matrix(self.loki(calls, whole_limit=0))
        loki = [r for r in raw["rows"] if r["target"] == "loki"]
        self.assertTrue(all(not r["stitched"]["complete"] for r in loki))
        # One whole request and one failed piece: a failed stitch is not tried again on the next run.
        self.assertEqual(sum(1 for c in calls if c[0] == "loki"), 2)
        by_target = {}
        for r in raw["rows"]:
            by_target.setdefault(r["target"], []).append(r)
        samples = report.request_samples(by_target, 2, "loki", "pr")
        # The builds were measured on both runs (the window of each run is known); Loki's answer is missing.
        self.assertEqual((samples["pr"]["measured"], samples["loki"]["measured"], samples["loki"]["complete"]), (2, 0, False))



class BoundedCompareTest(unittest.TestCase):
    """DL3 at 24h answers about 517,000 series (33.6 MB), above the 32 MiB body cap every proof keeps: a shape that
    declares bounded_compare is proved on bounded summaries instead. The cap is lowered here so small answers stand
    for it."""
    END = 1_800_000_060
    CAP = 4000
    SERIES = 120

    def shape(self):
        from selection import load_shapes
        return next(s for g in load_shapes()["sets"].values() for s in g["shapes"] if s["name"].startswith("DL3"))

    def answer(self, start, end, step, extra=0, bump=None, cache=True):
        result = []
        for j in range(self.SERIES + extra):
            # A few series hold two points (value 2), the rest one: a tie at value 1 decided by the label sets.
            points = [[end, "1"]] + ([[end - step, "1"]] if j % 40 == 7 else [])
            if bump is not None and j == bump:
                points = [[end, "5"]]
            result.append({"metric": {"job_id": "job-%04d" % j}, "values": sorted(points)})
        data = {"resultType": "matrix", "result": result}
        if cache:
            data["stats"] = {"cache": {"result": {"entriesRequested": 1, "entriesFound": 0}}}
        return json.dumps({"status": "success", "data": data}).encode()

    def run_matrix(self, answers, range_name="1h"):
        fake = StitchedReferenceTest()
        fake.SHAPE, fake.END, fake.RANGE = self.shape(), self.END, range_name
        from selection import load_shapes
        fake.RANGE_SPEC = load_shapes()["ranges"][range_name]
        calls = []

        def request(url, headers, tenant, timeout, **kwargs):
            target = urllib.parse.urlsplit(url).netloc
            params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            calls.append((target, params["query"][0]))
            body = answers(target, int(params["start"][0]), int(params["end"][0]), int(params["step"][0]), len(calls))
            limit = kwargs.get("max_body_bytes")
            return 200, body if limit is None else body[:limit + 1], 0.1, 1000 + len(calls), None
        with mock.patch.object(perf_matrix, "CORRECTNESS_BODY_CAP", self.CAP):
            raw = fake.run_matrix(request)
        return raw, calls

    def proof_of(self, raw):
        by_target = {}
        for r in raw["rows"]:
            by_target.setdefault(r["target"], []).append(r)
        samples = report.request_samples(by_target, 2, "loki", "pr")
        return report.original_window(by_target, "loki", raw["target_urls"]), samples

    def check(self, wrapper, samples, range_name="1h"):
        import pr_smoke
        with mock.patch.object(perf_matrix, "CORRECTNESS_BODY_CAP", self.CAP):
            return pr_smoke.original_window_problems(wrapper, self.shape(), range_name, samples["loki"],
                                                     {"end": self.END, "seed_s": 90000})

    def test_large_equal_answers_are_proved_on_their_summaries(self):
        raw, _ = self.run_matrix(lambda t, s, e, st, n: self.answer(s, e, st, cache=t == "loki"))
        wrapper, samples = self.proof_of(raw)
        proof = wrapper["proof"]
        self.assertTrue(proof["complete"], proof.get("problem"))
        self.assertGreater(min(wrapper["measured"][t]["response_bytes"] for t in ("base", "pr", "loki")), self.CAP)
        self.assertEqual(proof["bounded"], {"top_n": 100, "order": perf_matrix.BOUNDED_ORDER})
        summary = proof["reference"]["bounded"]
        self.assertEqual((summary["series"], len(summary["top"])), (self.SERIES, 100))
        # The two-point series first, then value-1 series by label set.
        self.assertEqual([t["value"] for t in summary["top"][:3]], ["2.0"] * 3)
        self.assertEqual(summary["top"][3]["labels"], json.dumps([["job_id", "job-0000"]]))
        self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "same")
        self.assertEqual(self.check(wrapper, samples), [])
        # A forged proof: facets not those of the summaries, a summary of another size, a bounded proof of small answers.
        from copy import deepcopy
        for mutation, change in {
            "digest-dropped": lambda w: w["proof"]["targets"]["pr"]["bounded"].pop("matrix_sha256"),
            "facets-dropped": lambda w: w["proof"]["targets"]["pr"]["bounded"].update(series=self.SERIES + 1),
            "top-short": lambda w: w["proof"]["reference"]["bounded"]["top"].pop(),
            "other-n": lambda w: w["proof"].update(bounded={"top_n": 10, "order": perf_matrix.BOUNDED_ORDER}),
            "small-answers": lambda w: [w["measured"][t].update(response_bytes=self.CAP) for t in w["measured"]],
        }.items():
            changed = deepcopy(wrapper)
            change(changed)
            self.assertTrue(self.check(changed, samples), mutation)

    def test_series_outside_the_top_are_compared_even_when_totals_match(self):
        def answer(target, start, end, step, _):
            obj = json.loads(self.answer(start, end, step, cache=target == "loki"))
            rows = obj["data"]["result"]
            if target == "pr":
                rows[-1]["values"][0][0] -= step
            if target != "loki":
                rows.reverse()
            return json.dumps(obj).encode()

        raw, _ = self.run_matrix(answer)
        wrapper, samples = self.proof_of(raw)
        targets = wrapper["proof"]["targets"]
        self.assertEqual(targets["base"]["parity_vs_reference"], "same")
        self.assertEqual(targets["pr"]["parity_vs_reference"], "differs")
        self.assertEqual(len(targets["pr"]["facets"]), 1)
        self.assertIn("matrix_sha256", str(targets["pr"]["facets"]))
        self.assertEqual(self.check(wrapper, samples), ["original-window answer differs or reference incomplete"])

    def test_matrix_stream_rejects_bad_envelopes_and_duplicate_identities(self):
        body = self.answer(0, 60, 5)
        for bad in (body[:-1], body + b"{}", body.replace(b'"status":', b'"bad":NaN,"status":'),
                    body.replace(b'"result":', b'"result":[],"result":'),
                    body.replace(b'"result":', b'"other":{"result":[]},"result":'),
                    body.replace(b"job-0119", b"job-0118"), body.replace(b'[60, "1"]', b'[60, "1"],[60, "1"]'),
                    body.replace(b'[60, "1"]', b'[NaN, "1"]'), body.replace(b'[60, "1"]', b'[60, "oops"]')):
            self.assertIsNone(perf_matrix.bounded_summary(200, bad, 100))

    def test_progress_distinguishes_no_observation_from_zero_cache_hits(self):
        row = dict(end=27, response_bytes=150, cache={"statsResult": {"entriesFound": 8}})
        self.assertEqual(perf_matrix.matrix_progress(row), " end=27 bytes=150 result_hits=?/? vl_calls=?")
        row.update(vl_calls_header=0, cache={"result": {"entriesFound": 0, "entriesRequested": 2}})
        self.assertEqual(perf_matrix.matrix_progress(row), " end=27 bytes=150 result_hits=0/2 vl_calls=0")
        row["cache"]["result"]["entriesFound"] = 1
        self.assertIn("result_hits=1/2", perf_matrix.matrix_progress(row))

    def test_rs1_stream_preserves_signature_cache_and_sample_validation(self):
        from selection import load_shapes
        shape = load_shapes()["sets"]["unwrap-root-sum-series"]["shapes"][0]
        self.assertTrue(shape["name"].startswith("RS1 "))
        body = self.answer(0, 60, 5)
        summary, sig = perf_matrix.matrix_measurement(200, body, perf_matrix.bounded_spec(shape)["top_n"])
        self.assertEqual(sig, perf_matrix.signature(200, body, False))
        self.assertEqual(perf_matrix.cache_counters(summary["cache_raw"]), perf_matrix.loki_cache_stats(body))
        self.assertEqual(perf_matrix.answer_proof(200, body, shape), "answer")

    def test_a_difference_in_the_counts_the_sum_or_the_top_series_fails(self):
        for name, answers in {
            "extra-series": lambda t, s, e, st, n: self.answer(s, e, st, extra=1 if t == "pr" else 0, cache=t == "loki"),
            "top-value": lambda t, s, e, st, n: self.answer(s, e, st, bump=3 if t == "pr" else None, cache=t == "loki"),
        }.items():
            raw, _ = self.run_matrix(answers)
            wrapper, samples = self.proof_of(raw)
            self.assertTrue(wrapper["proof"]["complete"], name)
            self.assertEqual(wrapper["proof"]["targets"]["pr"]["parity_vs_reference"], "differs", name)
            self.assertEqual(self.check(wrapper, samples), ["original-window answer differs or reference incomplete"], name)

    def test_a_truncated_or_uncomputed_loki_answer_has_no_reference(self):
        # Loki's body cut short: no summary, and the correctness read is cut the same way.
        raw, calls = self.run_matrix(lambda t, s, e, st, n: self.answer(s, e, st, cache=t == "loki")[:-10] if t == "loki"
                                     else self.answer(s, e, st, cache=False))
        wrapper, _ = self.proof_of(raw)
        self.assertFalse(wrapper["proof"]["complete"])
        self.assertEqual(wrapper["proof"]["problem"], "computed reference unavailable")
        self.assertEqual(wrapper["proof"]["extra_reads"], 1)
        # Loki answers from its results cache on both reads: no computed reference.
        cached = lambda t, s, e, st, n: self.answer(s, e, st).replace(b'"entriesFound": 0', b'"entriesFound": 1')
        raw, _ = self.run_matrix(cached)
        wrapper, _ = self.proof_of(raw)
        self.assertFalse(wrapper["proof"]["complete"])

    def test_answers_under_the_cap_keep_the_full_comparison(self):
        self.CAP = 32 * 1024 * 1024
        raw, _ = self.run_matrix(lambda t, s, e, st, n: self.answer(s, e, st, cache=t == "loki"))
        wrapper, samples = self.proof_of(raw)
        self.assertTrue(wrapper["proof"]["complete"], wrapper["proof"].get("problem"))
        self.assertNotIn("bounded", wrapper["proof"])
        self.assertEqual(wrapper["proof"]["reference"]["reference_kind"], "computed-query")
        self.assertEqual(self.check(wrapper, samples), [])



class EmptyReferenceRetryTest(unittest.TestCase):
    """Drilldown's detected labels at 1h: Loki answered `{}` where both builds answered nine labels. Such a reference
    is asked once more after a short wait, and the first answer stays on the proof."""
    END = 1_800_000_060
    LABELS = json.dumps({"detectedLabels": [{"label": n, "cardinality": 2} for n in ("app", "cluster", "pod")]}).encode()

    def shape(self):
        from selection import load_shapes
        return next(s for g in load_shapes()["sets"].values() for s in g["shapes"] if s["name"] == "drilldown detected labels")

    def run_matrix(self, loki, builds=None):
        fake = StitchedReferenceTest()
        fake.SHAPE, fake.END, fake.RANGE, fake.RANGE_SPEC = self.shape(), self.END, "1h", [3600, 5]
        calls = []

        def request(url, headers, tenant, timeout, **kwargs):
            target = urllib.parse.urlsplit(url).netloc
            spelled = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)["query"][0] != self.shape()["query"]
            calls.append((target, spelled))
            body = loki(spelled) if target == "loki" else (builds or self.LABELS)
            return 200, body, 0.01, 1000 + len(calls), None
        with mock.patch.object(perf_matrix.time, "sleep") as sleep:
            raw = fake.run_matrix(request)
        return raw, calls, sleep

    def wrapper(self, raw):
        by_target = {}
        for r in raw["rows"]:
            by_target.setdefault(r["target"], []).append(r)
        return report.original_window(by_target, "loki", raw["target_urls"]), report.request_samples(by_target, 2, "loki", "pr")

    def check(self, wrapper, end):
        import pr_smoke
        # Loki's measured samples are taken as complete here: the retry is a matter of the original window only.
        return pr_smoke.original_window_problems(wrapper, self.shape(), "1h", {"end": end}, {"end": self.END, "seed_s": 90000})

    def test_an_empty_loki_answer_is_asked_once_more_and_kept(self):
        raw, calls, sleep = self.run_matrix(lambda spelled: self.LABELS if spelled else b"{}\n")
        wrapper, samples = self.wrapper(raw)
        proof = wrapper["proof"]
        self.assertTrue(proof["complete"], proof.get("problem"))
        sleep.assert_called_once_with(perf_matrix.EMPTY_REFERENCE_WAIT_S)
        self.assertEqual([c for c in calls if c == ("loki", True)], [("loki", True)])  # asked once more, only once
        self.assertEqual(proof["empty_reference_retry"]["first"]["response_bytes"], 3)
        self.assertEqual(proof["extra_reads"], 1)
        self.assertEqual(proof["targets"]["pr"]["parity_vs_reference"], "same")
        # The measured Loki answers stay unusable samples: an empty answer is never Loki's timing.
        self.assertFalse(samples["loki"]["complete"])
        self.assertEqual(self.check(wrapper, proof["end"]), [])
        from copy import deepcopy
        for mutation, change in {
            "first-not-recorded": lambda w: w["proof"]["empty_reference_retry"].update(first={}),
            "other-wait": lambda w: w["proof"]["empty_reference_retry"].update(wait_s=0),
            "retry-removed": lambda w: w["proof"].pop("empty_reference_retry"),
        }.items():
            changed = deepcopy(wrapper)
            change(changed)
            self.assertTrue(self.check(changed, proof["end"]), mutation)

    def test_still_empty_fails_and_empty_on_both_sides_is_not_asked_again(self):
        raw, calls, sleep = self.run_matrix(lambda spelled: b"{}\n")
        proof = self.wrapper(raw)[0]["proof"]
        self.assertFalse(proof["complete"])
        self.assertEqual(proof["problem"], "computed reference unavailable")
        self.assertIn("empty_reference_retry", proof)
        empty = json.dumps({"detectedLabels": []}).encode()
        raw, calls, sleep = self.run_matrix(lambda spelled: b"{}\n", builds=empty)
        proof = self.wrapper(raw)[0]["proof"]
        sleep.assert_not_called()
        self.assertNotIn("empty_reference_retry", proof)
        self.assertFalse(any(spelled for _, spelled in calls))


if __name__ == "__main__":
    unittest.main()
