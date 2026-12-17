"""Unit tests for bench/ab/error_series.py: a proxy's pipeline error is accepted only when its series is one Loki could
have named, and every other difference still fails."""
import json
import os
import sys
import unittest
import urllib.parse

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", ".."))
import error_series  # noqa: E402
import report  # noqa: E402
from bench.parity import differ  # noqa: E402

TAIL = ("Use a label filter to intentionally skip this error. (e.g | __error__!=\"{t}\").\n"
        "To skip all potential errors you can match empty errors.(e.g __error__=\"\")\n"
        "The label filter can also be specified after unwrap. (e.g | unwrap latency | __error__=\"\" )\n")


def error(kind, labels, tail=None):
    series = "{" + ", ".join(f"{k}={json.dumps(v)}" for k, v in sorted(labels.items())) + "}"
    return f"pipeline error: '{kind}' for series: '{series}'.\n" + (tail if tail is not None else TAIL.format(t=kind))


SHAPE = {"name": "E6", "query": "max by (service_name) (max_over_time({service_name=\"cache-redis\"} | logfmt | unwrap ttl [1m]))",
         "error_series": {"log_query": "{service_name=\"cache-redis\"} | logfmt", "range_s": 60, "pin_error_labels": False}}
START, STEP, STEPS = 1000, 5, 100


def series(ttl, pod="a"):
    return {"__error__": "SampleExtractionErr", "__error_details__": f"strconv.ParseFloat: parsing \"{ttl}\": invalid syntax",
            "pod": pod, "service_name": "cache-redis", "ttl": ttl}


class FakeLoki:
    """Loki over lines (ts seconds, labels without the error ones): a metric request errs when a line is in a step's
    one-minute window up to its end; the log query answers the lines its pins select."""

    def __init__(self, lines, kind="SampleExtractionErr"):
        self.lines, self.kind, self.urls = lines, kind, []

    def __call__(self, url):
        self.urls.append(url)
        q = dict(urllib.parse.parse_qsl(urllib.parse.urlsplit(url).query))
        if "step" in q:
            start, end = int(q["start"]), int(q["end"])
            if ' | ttl="' in q["query"]:
                for ts, labels in self.lines:
                    if start - 60 < ts <= end and (' | ttl=' + json.dumps(labels["ttl"])) in q["query"]:
                        return 400, error(self.kind, series(labels["ttl"], labels["pod"])).encode()
            first = min((ts for ts, _ in self.lines), default=None)
            if first is not None and start - 60 < first <= end:
                return 400, error(self.kind, series("0s")).encode()
            return 200, b'{"status":"success","data":{"resultType":"matrix","result":[]}}'
        lo, hi = int(q["start"]) / 1e9, int(q["end"]) / 1e9
        pins = dict(p.split("=", 1) for p in (x.strip() for x in q["query"].split("|")[2:]))
        pins = {k: json.loads(v) for k, v in pins.items()}
        result = [{"stream": labels, "values": [[str(ts * 10**9), "line"]]} for ts, labels in self.lines
                  if lo <= ts < hi and all(labels.get(k) == v for k, v in pins.items())]
        return 200, json.dumps({"status": "success", "data": {"resultType": "streams", "result": result}}).encode()


def plain(labels):
    return {k: v for k, v in labels.items() if k not in error_series.ERROR_LABELS}


class ErrorSeriesTest(unittest.TestCase):
    def run_check(self, loki, proxy_text, loki_text=None):
        loki_text = loki_text or error("SampleExtractionErr", series("12777s"))
        return error_series.check(SHAPE, loki_text, proxy_text, "http://loki", SHAPE["query"], START, STEP, STEPS, loki)

    def test_a_series_of_lokis_first_erroring_step_is_accepted(self):
        loki = FakeLoki([(1203, plain(series("60675s"))), (1201, plain(series("12777s"))), (1400, plain(series("7s")))])
        ok, receipt = self.run_check(loki, error("SampleExtractionErr", series("60675s")))
        self.assertTrue(ok, receipt)
        self.assertEqual(receipt["t0"], 1205)  # the first step whose window holds a line
        self.assertGreater(receipt["lines"], 0)

    def test_same_series_metric_requires_every_byte_and_status(self):
        text = error("SampleExtractionErr", series("60675s"))
        for status, body in [(400, text.rstrip().encode()), (400, text.encode() + b" "), (200, text.encode())]:
            loki = FakeLoki([(1203, plain(series("60675s")))])

            def changed(url):
                params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
                if "step" in params and ' | ttl="' in params["query"][0]:
                    return status, body
                return loki(url)

            ok, receipt = self.run_check(changed, text)
            self.assertFalse(ok)
            self.assertFalse(receipt["same_series_bytes"])

    def test_failed_earlier_probe_cannot_prove_first_step(self):
        loki = FakeLoki([(1203, plain(series("60675s")))])

        def unavailable(url):
            params = urllib.parse.parse_qs(urllib.parse.urlsplit(url).query)
            return (503, b"busy") if params["end"] == [str(START)] else loki(url)

        self.assertFalse(self.run_check(unavailable, error("SampleExtractionErr", series("60675s")))[0])

    def test_shifted_window_preserves_unrestricted_difference(self):
        import unittest.mock as mock
        import perf_matrix
        proxy = error("SampleExtractionErr", series("60675s")).encode()
        reference = error("SampleExtractionErr", series("12777s")).encode()
        loki = FakeLoki([(1203, plain(series("60675s"))), (1201, plain(series("12777s")))])
        end = START + STEP * STEPS - 60
        responses = {target: {"row": {"status": 400, "end": end, "run": 1}, "reply": (400, body)}
                     for target, body in [("loki", reference), ("pr", proxy)]}
        with mock.patch.object(perf_matrix, "request_full", side_effect=lambda url, *_: loki(url)):
            perf_matrix.verify_series_window(responses, SHAPE, SHAPE["query"], end, STEP * STEPS,
                                             STEP, {"loki": "http://loki"}, "0", 30)
        proof = responses["pr"]["row"]["error_series"]
        self.assertTrue(proof["verified"])
        self.assertEqual(proof["t0"], 1205)
        self.assertEqual(proof["metric_sha256"], proof["proxy_sha256"])
        self.assertNotEqual(proof["loki_sha256"], proof["proxy_sha256"])
        self.assertIn("start=940", loki.urls[0])

    def test_a_series_that_errs_only_later_fails(self):
        loki = FakeLoki([(1201, plain(series("12777s"))), (1400, plain(series("7s")))])
        ok, receipt = self.run_check(loki, error("SampleExtractionErr", series("7s")))
        self.assertFalse(ok)
        self.assertIn("first erroring step", receipt["problem"])

    def test_a_series_no_line_has_fails(self):
        loki = FakeLoki([(1201, plain(series("12777s")))])
        self.assertFalse(self.run_check(loki, error("SampleExtractionErr", series("99s", pod="zz")))[0])

    def test_a_line_with_more_labels_is_another_series(self):
        loki = FakeLoki([(1201, dict(plain(series("12777s")), extra="1"))])
        self.assertFalse(self.run_check(loki, error("SampleExtractionErr", series("12777s")))[0])

    def test_another_type_template_or_a_series_without_the_error_fails(self):
        loki = FakeLoki([(1201, plain(series("12777s")))])
        self.assertFalse(self.run_check(loki, error("JSONParserErr", dict(series("12777s"), __error__="JSONParserErr")))[0])
        self.assertFalse(self.run_check(loki, error("SampleExtractionErr", series("12777s"), tail="Something else.\n"))[0])
        self.assertFalse(self.run_check(loki, error("SampleExtractionErr", plain(series("12777s"))))[0])
        self.assertFalse(self.run_check(loki, "limit reached while evaluating the query")[0])
        self.assertEqual(loki.urls, [])  # decided from the texts: Loki is not asked

    def test_a_window_loki_answers_without_the_error_fails(self):
        loki = FakeLoki([], kind="SampleExtractionErr")
        ok, receipt = self.run_check(loki, error("SampleExtractionErr", series("12777s")))
        self.assertFalse(ok)
        self.assertIn("no pipeline error", receipt["problem"])

    def test_the_search_asks_few_windows(self):
        loki = FakeLoki([(1201, plain(series("12777s")))])
        self.run_check(loki, error("SampleExtractionErr", series("12777s")))
        self.assertLessEqual(len([u for u in loki.urls if "step=" in u]), 2 + 2 * 7)

    def test_error_labels_are_pinned_where_the_log_query_sees_them(self):
        labels = {"__error__": "JSONParserErr", "__error_details__": "x", "app": "a"}
        pinned = error_series.pinned_query("{a=\"b\"} | json", labels, True)
        self.assertIn('__error__="JSONParserErr"', pinned)
        self.assertNotIn("__error_details__", pinned)  # Loki's label filter on it selects nothing
        self.assertNotIn("__error__", error_series.pinned_query("{a=\"b\"} | logfmt", labels, False))

    def test_labels_read_as_loki_writes_them(self):
        self.assertEqual(error_series.labels_of('{a="1", b="say \\"hi\\"", c=""}'), {"a": "1", "b": 'say "hi"', "c": ""})
        self.assertIsNone(error_series.labels_of('{a=1}'))


class DocumentedOnlyByTheCheckTest(unittest.TestCase):
    def test_an_error_text_facet_is_documented_only_when_the_check_marked_it(self):
        shape = {"query": "sum(rate({a=\"b\"} | json [5m]))"}
        plain_facet = differ.facet("error-text", "400 with different text", "x")
        self.assertEqual(report.correctness_parity(shape, [plain_facet]), "differs")
        marked = differ.facet("error-text", "400 with different text", "x", documented=differ.DOC_ERROR_SERIES)
        self.assertEqual(report.correctness_parity(shape, [marked]), "documented")
        other = differ.facet("error-type", "400 with different errorType", "x")
        self.assertEqual(report.correctness_parity(shape, [marked, other]), "differs")


if __name__ == "__main__":
    unittest.main()


class FirstWindowWiringTest(unittest.TestCase):
    """perf_matrix.first_window_correctness runs the check on a 400 pair of an error_series shape: a candidate Loki
    could have named is documented, another template still differs, and only Loki is asked."""

    def run_window(self, pr_text, loki):
        import unittest.mock as mock
        import perf_matrix
        loki_text = error("SampleExtractionErr", series("12777s"))
        replies = {"base": {"reply": (400, pr_text.encode(), 0.01, 1001, None)},
                   "pr": {"reply": (400, pr_text.encode(), 0.01, 1001, None)},
                   "loki": {"reply": (400, loki_text.encode(), 0.01, 1001, None)}}
        targets = {t: "http://" + t for t in replies}

        def full(url, headers, tenant, timeout, max_body_bytes=None):
            self.assertTrue(url.startswith("http://loki/"), url)
            status, body = loki(url.replace("http://loki", "http://loki", 1))
            return status, body, 0.01, 1002, None
        with mock.patch.object(perf_matrix, "request_full", side_effect=full):
            return perf_matrix.first_window_correctness(replies, SHAPE, "1h", SHAPE["query"], STEPS * STEP, STEP,
                                                        START + STEPS * STEP, targets, "0", 30)

    def test_a_candidate_is_documented_and_another_template_differs(self):
        lines = [(1203, plain(series("60675s"))), (1201, plain(series("12777s")))]
        proof = self.run_window(error("SampleExtractionErr", series("60675s")), FakeLoki(lines))
        self.assertTrue(proof["complete"], proof)
        pr = proof["targets"]["pr"]
        self.assertEqual(pr["parity_vs_reference"], "documented")
        self.assertEqual(pr["facets"][0]["documented"], differ.DOC_ERROR_SERIES)
        self.assertEqual(pr["error_series"]["t0"], 1205)
        other = self.run_window(error("SampleExtractionErr", series("60675s"), tail="Something else.\n"), FakeLoki(lines))
        self.assertEqual(other["targets"]["pr"]["parity_vs_reference"], "differs")
        later = self.run_window(error("SampleExtractionErr", series("7s")), FakeLoki(lines + [(1400, plain(series("7s")))]))
        self.assertEqual(later["targets"]["pr"]["parity_vs_reference"], "differs")
