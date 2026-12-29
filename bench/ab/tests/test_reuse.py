"""Unit tests for bench/ab/reuse.py."""
import http.server
import os
import sys
import threading
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import reuse  # noqa: E402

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


if __name__ == "__main__":
    unittest.main()
