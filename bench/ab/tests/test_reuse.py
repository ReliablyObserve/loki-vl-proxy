"""Unit tests for bench/ab/reuse.py and the reuse the daily smoke keeps."""
import http.server
import json
import os
import sys
import tempfile
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import reuse  # noqa: E402
import smoke  # noqa: E402
from gostub import EMPTY_REUSE, Go

METRICS = """# HELP x y
loki_vl_proxy_backend_duration_seconds_count{system="victorialogs",endpoint="/select/logsql/query",route="a,b"} 3
loki_vl_proxy_backend_duration_seconds_count{endpoint="/select/logsql/stats_query_range"} 2
loki_vl_proxy_backend_read_bytes_total{kind="query"} 100
loki_vl_proxy_cache_layer_requests_total{layer="loki",component="response",tier="l1_memory"} 4
loki_vl_proxy_cache_layer_hits_total{layer="loki",component="response",tier="l1_memory"} 3
process_cpu_seconds_total 1.5
loki_vl_proxy_translations_total 7
other_total 9
bad_value{a="1"} x
"""


class ReuseTest(unittest.TestCase):
    def test_cpu_requires_two_finite_monotonic_samples_and_preserves_zero(self):
        for before, after in (({}, {"cpu_seconds": 90}), ({"cpu_seconds": 90}, {}),
                              ({"cpu_seconds": 90}, {"cpu_seconds": 1}),
                              ({"cpu_seconds": float("nan")}, {"cpu_seconds": 0})):
            self.assertNotIn("cpu_seconds", reuse.delta(before, after))
        zero = reuse.delta({"cpu_seconds": 5}, {"cpu_seconds": 5})
        self.assertEqual(zero["cpu_seconds"], 0)
        result = reuse.median([zero, None, {"cpu_seconds": 4, "cpu_samples": 2}])
        self.assertEqual((result["cpu_seconds"], result["cpu_runs_measured"], result["metric_runs_expected"]), (2, 2, 3))
        self.assertEqual(reuse.median([zero, {"cpu_samples": 1, "cpu_seconds": 90},
                                    {"cpu_samples": 2, "cpu_seconds": -2}])["cpu_seconds"], 0)

    def test_resident_memory_is_an_absolute_sample_not_a_counter_delta(self):
        before = reuse.parse(METRICS + "process_resident_memory_bytes 104857600\n")
        after = reuse.parse(METRICS + "process_resident_memory_bytes 94371840\n")
        got = reuse.delta(before, after)
        self.assertEqual(got, {"rss_before_bytes": 104857600, "rss_after_bytes": 94371840,
                               "rss_max_sampled_bytes": 104857600, "rss_samples": 2, "cpu_samples": 2, "cpu_seconds": 0})
        # An older proxy without the gauge has no memory measurement, rather than zero RSS.
        self.assertNotIn("rss_max_sampled_bytes", reuse.delta({}, {}))
        one = reuse.delta({}, after)
        self.assertEqual(one["rss_samples"], 1)
        self.assertNotIn("rss_before_bytes", one)
        self.assertEqual(one["rss_max_sampled_bytes"], 94371840)

    def test_missing_memory_samples_are_not_zero_in_a_repeat_median(self):
        got = reuse.median([{"rss_max_sampled_bytes": 80, "rss_samples": 2}, {}, None])
        self.assertEqual(got["rss_max_sampled_bytes"], 80)
        self.assertEqual(got["metric_runs_expected"], 3)
        self.assertEqual(got["rss_runs_measured"], 1)

    def test_parse_delta_ratio_median(self):
        s = reuse.parse(METRICS)
        self.assertEqual(s, {"vl_calls": 5.0, "vl_calls:/select/logsql/query": 3.0, "vl_calls:/select/logsql/stats_query_range": 2.0,
                             "vl_bytes": 100.0, "loki:l1_memory:requests": 4.0, "loki:l1_memory:hits": 3.0,
                             "cpu_seconds": 1.5, "translations": 7.0})
        d = reuse.delta({"vl_calls": 5, "loki:l1_memory:requests": 4}, {"vl_calls": 5, "loki:l1_memory:requests": 6, "loki:l1_memory:hits": 1})
        self.assertEqual(d, {"loki:l1_memory:requests": 2, "loki:l1_memory:hits": 1})
        self.assertEqual(reuse.hit_ratio(d), {"loki:l1_memory": 0.5})
        self.assertEqual(reuse.median([{"vl_calls": 1}, {"vl_calls": 3}, None, {"vl_calls": 0, "vl_bytes": 4}]), {"vl_calls": 1})
        self.assertIsNone(reuse.median([None]))

    def test_scrape(self):
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_response(200 if self.path == "/metrics" else 404)
                self.end_headers()
                self.wfile.write(METRICS.encode())

            def log_message(self, *args):
                pass

        srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            self.assertEqual(reuse.scrape(f"http://127.0.0.1:{srv.server_port}/")["vl_calls"], 5.0)
        finally:
            srv.shutdown()
            srv.server_close()
        self.assertIsNone(reuse.scrape("http://127.0.0.1:1", timeout=1))


def summary(date, repeat_calls, hits=1.0, repeat_bytes=0, exact=None, exact_problem=None):
    row = {"shape": "s", "range": "1h", "verdict": "same", "p50": {"main": 0.2, "loki": 0.2, "release": 0.2},
           "cold": {"main": 0.5, "loki": 0.5, "release": 0.5}, "status": {"main": "200", "loki": "200", "release": "200"},
           "parity_vs_reference": "same",
           "reuse": {"main": {"cold": {"vl_calls": 2, "vl_bytes": 10},
                              "repeat": {"vl_calls": repeat_calls, "vl_bytes": repeat_bytes, "loki:l1_memory:requests": 2,
                                         "loki:l1_memory:hits": 2 * hits},
                              "refresh": {"vl_calls": 1}}}}
    if exact is not None:
        row["reuse"]["main"]["exact_fill"] = {"vl_calls": 2, "vl_bytes": 10}
        row["reuse"]["main"]["exact_repeat"] = {"vl_calls": exact, "vl_bytes": 7 * exact}
    if exact_problem:
        row["reuse"]["main"]["exact_repeat_problem"] = exact_problem
    return {"set": "control", "label": "daily-smoke-control", "date": date, "baseline": "release", "candidate": "main",
            "reference": "loki", "runs": 3, "valid": True, "profile": "loki-defaults", "rows": [row]}


class CallsTest(unittest.TestCase):
    def test_a_missing_header_is_not_zero_calls(self):
        self.assertEqual([reuse.calls_of(v) for v in ("0", "3", None, "", "-1", "x", "1.5")], [0, 3, None, None, None, None, None])

    def test_the_requests_own_count_replaces_the_counters(self):
        # The counters saw 5 calls around the request, 2 of them its own.
        got = reuse.with_request_calls({"vl_calls": 5.0, "vl_calls:/q": 3.0, "vl_bytes": 7.0}, 2)
        self.assertEqual(got, {"vl_calls": 2.0, "background_vl_calls": 3.0, "vl_calls:/q": 3.0, "vl_bytes": 7.0})
        # A cache hit: no call of its own, the counters moved only by background work.
        self.assertEqual(reuse.with_request_calls({"vl_calls": 1.0}, 0), {"background_vl_calls": 1.0})
        # Nothing moved at all.
        self.assertEqual(reuse.with_request_calls({"vl_bytes": 4.0}, 0), {"vl_bytes": 4.0})
        # A request that started more calls than the counters moved by (a late read) has no negative background.
        self.assertEqual(reuse.with_request_calls({"vl_calls": 1.0}, 2), {"vl_calls": 2.0})


class SmokeReuseTest(unittest.TestCase):
    """The smoke keeps what perfhistory reuse says; the judgement itself is tested in Go (test/perf/history)."""

    def setUp(self):
        self.dir = tempfile.mkdtemp()

    def judged(self, **changes):
        rows = {"control|logs | json|1h|loki-defaults": {"cold_vl_calls": 2.0, "refresh_vl_calls": 1.0, "repeat_vl_calls": 0.0}}
        return json.dumps(dict(EMPTY_REUSE, reuse=dict(EMPTY_REUSE["reuse"], rows=1, repeat_without_vl_calls=1, **changes),
                               reuse_rows=rows))

    def test_the_rows_of_the_day_are_kept_and_the_totals_are_reported(self):
        out = tempfile.mkdtemp()
        with Go(reuse=self.judged(cold_vl_calls=2.0)).patch():
            first = smoke.write([summary("2026-11-13", 0)], out, "2026-11-13", "c1", directory=self.dir, ratchet_dir=self.dir)
        self.assertFalse(first["red"])
        with open(os.path.join(self.dir, smoke.REUSE_HISTORY)) as f:
            line = json.loads(f.readline())
        self.assertEqual(line["rows"]["control|logs | json|1h|loki-defaults"]["refresh_vl_calls"], 1.0)
        self.assertEqual((line["date"], line["commit"]), ("2026-11-13", "c1"))
        with open(os.path.join(out, "smoke.md")) as f:
            self.assertIn("1 rows repeat without calling VictoriaLogs", f.read())

    def test_a_day_without_rows_adds_no_line(self):
        with Go().patch():
            smoke.write([summary("2026-11-13", 0)], tempfile.mkdtemp(), "2026-11-13", "c1", directory=self.dir, ratchet_dir=self.dir)
        self.assertFalse(os.path.exists(os.path.join(self.dir, smoke.REUSE_HISTORY)))

    def test_the_exact_repeat_is_reported_apart(self):
        called = [{"set": "control", "shape": "a|b", "range": "1h", "profile": "aligned", "calls": 3.0, "bytes": 21.0}]
        got = dict(EMPTY_REUSE, exact_repeat_called=called, reuse_lost=[dict(called[0], detail="exact repeat VictoriaLogs calls 0 -> 3")],
                   reuse=dict(EMPTY_REUSE["reuse"], rows=1, exact_rows=1, exact_repeat_vl_calls=3.0))
        with Go(reuse=json.dumps(got)).patch():
            verdict = smoke.judge([summary("2026-11-14", 2, exact=3)], [], self.dir)
        self.assertTrue(verdict["red"])
        text = smoke.render(verdict, "2026-11-14", "c2")
        self.assertIn("1 rows measured, 0 without a VictoriaLogs call, 3 calls in all.", text)
        self.assertIn("control / a|b / 1h / aligned: 3 call(s), 21 bytes", text)


if __name__ == "__main__":
    unittest.main()
