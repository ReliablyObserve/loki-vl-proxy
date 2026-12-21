"""The fixed visual fixture must give Loki and VictoriaLogs identical plain lines."""
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import stack  # noqa: E402


class StackFixtureTest(unittest.TestCase):
    def test_logfmt_level_shadow_retains_three_distinct_levels_outside_landing(self):
        backend = type("Backend", (), {"loki": "http://loki", "vl": "http://vl"})()
        end = 7200
        with patch.object(stack.urllib.request, "urlopen") as send:
            stack.seed_logfmt_level_shadow_fixture(backend, end)
        loki, vl = [call.args[0] for call in send.call_args_list]
        self.assertEqual(loki.data, vl.data)
        self.assertTrue(vl.full_url.endswith("/insert/loki/api/v1/push?disable_message_parsing=1"))
        stream = json.loads(loki.data)["streams"][0]
        self.assertEqual(stream["stream"], {"app": "cache-redis-shadow", "service_name": "cache-redis-shadow",
                                            "level": "debug"})
        self.assertEqual(len(stream["values"]), 18)
        for ts, line, metadata in stream["values"]:
            self.assertTrue(900 < end - int(ts) / 1_000_000_000 < 3600)
            self.assertEqual(line, "level=info msg=miss")
            self.assertEqual(metadata, {"level": "warn"})

    def test_stored_json_windows_keep_a_success_control_and_reproduce_the_error(self):
        backend = type("Backend", (), {"loki": "http://loki", "vl": "http://vl"})()
        end = 7200
        with patch.object(stack.urllib.request, "urlopen") as send:
            stack.seed_stored_json_gap(backend, end)
        loki, vl = [call.args[0] for call in send.call_args_list]
        self.assertEqual(loki.data, vl.data)
        self.assertTrue(vl.full_url.endswith("/insert/loki/api/v1/push?disable_message_parsing=1"))
        stream = json.loads(loki.data)["streams"][0]
        self.assertEqual(stream["stream"], {"service_name": "stored-json", "pipeline": "logs/loki"})
        for ts, _ in stream["values"]:
            self.assertTrue(900 < end - int(ts) / 10**9 < 3600)
        plain, parsed = stream["values"]
        self.assertEqual(json.loads(parsed[1])["pipeline"], "other")
        self.assertRaises(ValueError, json.loads, plain[1])
        spec = json.loads((Path(stack.__file__).parent / "spec.json").read_text())
        pages = {page["id"]: page for page in spec["pages"]}
        gap = pages["explore-json-stored-label-gap"]
        error = pages["explore-json-stored-label-error"]
        self.assertIn("[1s]", gap["query"])
        self.assertEqual(error["query"], gap["query"].replace("[1s]", "[1750ms]"))
        self.assertEqual(error["ranges"], ["1h"])
        self.assertIn("semantics/json-parser-error-conditional-unpack", error["fixes"])
        for step in (2, 5, 10, 15, 30, 60):
            for window_ms, expected in ((1000, [parsed[1]]), (1750, [plain[1], parsed[1]])):
                hits = [line for ts, line in stream["values"] if (-int(ts)) % (step * 10**9) < window_ms * 10**6]
                self.assertEqual(hits, expected)

    def test_precision_fixture_preserves_explore_windows_outside_landing(self):
        backend = type("Backend", (), {"loki": "http://loki", "vl": "http://vl"})()
        end = 7200
        with patch.object(stack.urllib.request, "urlopen") as send:
            stack.seed_metric_precision_fixture(backend, end)
        loki, vl = [call.args[0] for call in send.call_args_list]
        self.assertEqual(loki.data, vl.data)
        stream = json.loads(loki.data)["streams"][0]
        self.assertEqual(stream["stream"], {"app": "large", "service_name": "large"})
        times, lines = zip(*stream["values"])
        self.assertEqual(lines, ("amount=1152921504606846976", "amount=1e19", "amount=-1e19", "amount=1e300"))
        ages = [(end * 1_000_000_000 - int(ts)) for ts in times]
        self.assertTrue(all(900 * 1_000_000_000 < age < 3600 * 1_000_000_000 for age in ages))
        self.assertEqual([a - b for a, b in zip(ages, ages[1:])], [60 * 1_000_000_000] * 3)

    def test_stream_names_fixture_pushes_the_names_as_written_outside_the_landing_page(self):
        backend = type("Backend", (), {"loki": "http://loki", "vl": "http://vl"})()
        with patch.object(stack.urllib.request, "urlopen") as send:
            stack.seed_stream_names_fixture(backend, 7200)
        loki, vl = [call.args[0] for call in send.call_args_list]
        self.assertEqual(loki.data, vl.data)
        stream = json.loads(loki.data)["streams"][0]
        self.assertEqual(stream["stream"]["service_name"], "slname-visual")
        for name in ("a__b", "a_", "__x", "_x", "a_b", "Ab__C"):
            self.assertEqual(stream["stream"][name], "v-" + name)
        ages = [7200 * 1_000_000_000 - int(ts) for ts, _ in stream["values"]]
        self.assertTrue(all(900 * 1_000_000_000 < age < 3600 * 1_000_000_000 for age in ages))
        self.assertTrue(all(len(line) > 600 and line == line.rstrip() for _, line in stream["values"]))

    def test_nested_keys_fixture_keeps_source_order_and_the_winning_minimum(self):
        backend = type("Backend", (), {"loki": "http://loki", "vl": "http://vl"})()
        with patch.object(stack.urllib.request, "urlopen") as send:
            stack.seed_nested_keys_fixture(backend, 7200)
        loki, vl = [call.args[0] for call in send.call_args_list]
        self.assertEqual(loki.data, vl.data)
        self.assertTrue(vl.full_url.endswith("/insert/loki/api/v1/push?disable_message_parsing=1"))
        stream = json.loads(loki.data)["streams"][0]
        self.assertEqual(stream["stream"]["job"], "kn")
        rows = [json.loads(line) for _, line in stream["values"]]
        self.assertEqual(list(rows[2]), ["zone", "zone.code", "duration_ms"])
        self.assertEqual(rows[2]["zone"]["code"], "east")
        self.assertEqual(rows[2]["zone.code"], "west")
        self.assertEqual([row["duration_ms"] for row in rows], [11, 17, 3, 23])
        # Outside the Drilldown landing page's 15m window, where this tiny service would take a tied slot.
        self.assertTrue(all(int(ts) < (7200 - 900) * 1_000_000_000 for ts, _ in stream["values"]))

    def test_logfmt_identity_fixture_sends_the_same_lines_to_both_backends(self):
        backend = type("Backend", (), {"loki": "http://loki", "vl": "http://vl"})()
        with patch.object(stack.urllib.request, "urlopen") as send:
            stack.seed_logfmt_identity_fixture(backend, 7200)
        loki, vl = [call.args[0] for call in send.call_args_list]
        self.assertEqual(loki.data, vl.data)
        self.assertTrue(vl.full_url.endswith("/insert/loki/api/v1/push?disable_message_parsing=1"))
        stream = json.loads(loki.data)["streams"][0]
        self.assertEqual(stream["stream"], {"job": "kf", "service_name": "api"})
        lines = [line for _, line in stream["values"]]
        self.assertIn("zone.code=east zone_code=west duration_ms=3", lines)
        self.assertIn("op=read status=200 ", lines)
        self.assertEqual(len({ts for ts, _ in stream["values"]}), len(lines))
        # Outside the Drilldown landing page's 15m window, where this tiny service would take a tied slot.
        self.assertTrue(all(int(ts) < (7200 - 900) * 1_000_000_000 for ts, _ in stream["values"]))

    def test_regexp_fixture_mirrors_matrix_inputs_without_message_parsing(self):
        sent = []

        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

        def send(req, timeout):
            sent.append((req.full_url, req.data, req.headers, timeout))
            return Response()

        backend = type("Backend", (), {"loki": "http://loki", "vl": "http://vl"})()
        with patch.object(stack.urllib.request, "urlopen", side_effect=send):
            stack.seed_regexp_exact_fixture(backend, 7200)

        self.assertEqual([url for url, *_ in sent],
                         ["http://loki/loki/api/v1/push",
                          "http://vl/insert/loki/api/v1/push?disable_message_parsing=1"])
        self.assertEqual(sent[0][1], sent[1][1])
        self.assertTrue(all(headers["X-scope-orgid"] == "0" for _, _, headers, _ in sent))
        stream = json.loads(sent[0][1])["streams"][0]
        self.assertEqual(stream["stream"], {"app": "matrix-regexp-exact", "service_name": "matrix-regexp-exact"})
        self.assertEqual([row[1] for row in stream["values"]],
                         ["error", "errors", "error!", "an error", "xerror", "error_x",
                          "xtimeoutx", "timeouttimeoutx", "xtimeout\nx", "timeouttimeout\nx", "x\n", "xy",
                          "z" * 9000, "z" * 8999 + "\n"])
        self.assertTrue(all((7200 - 900) * 1_000_000_000 <= int(at) < 7200 * 1_000_000_000
                            for at, _ in stream["values"]))

    def test_unknown_level_fixture_is_mirrored_without_message_parsing(self):
        sent = []

        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

        def send(req, timeout):
            sent.append((req.full_url, req.data, timeout))
            return Response()

        backend = type("Backend", (), {"loki": "http://loki", "vl": "http://vl"})()
        with patch.object(stack.urllib.request, "urlopen", side_effect=send):
            stack.seed_unknown_level_fixture(backend, 7200)

        self.assertEqual([url for url, _, _ in sent],
                         ["http://loki/loki/api/v1/push",
                          "http://vl/insert/loki/api/v1/push?disable_message_parsing=1"])
        self.assertEqual(sent[0][1], sent[1][1])
        stream = json.loads(sent[0][1])["streams"][0]
        self.assertNotIn("level", stream["stream"])
        self.assertEqual(len(stream["values"]), 119)
        self.assertTrue(all("level" not in line and "error" not in line and "warn" not in line
                            for _, line in stream["values"]))
        self.assertLess(int(stream["values"][-1][0]), 7200 * 1_000_000_000)

    def test_keep_metadata_fixture_uses_equivalent_loki_and_vl_fields(self):
        sent = []

        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

        def send(req, timeout):
            sent.append((req.full_url, req.data, req.headers))
            return Response()

        backend = type("Backend", (), {"loki": "http://loki", "vl": "http://vl"})()
        with patch.object(stack.urllib.request, "urlopen", side_effect=send):
            stack.seed_keep_metadata_fixture(backend, 7200)

        self.assertEqual(len(sent), 2)
        self.assertEqual(sent[0][0], "http://loki/loki/api/v1/push")
        self.assertEqual(sent[1][0], "http://vl/insert/jsonline?_stream_fields=app")
        entry = json.loads(sent[0][1])["streams"][0]
        row = json.loads(sent[1][1])
        self.assertEqual(entry["stream"]["app"], row["app"])
        self.assertEqual(entry["values"][0][1], row["_msg"])
        self.assertEqual(entry["values"][0][2]["deployment_environment"],
                         row["deployment.environment"])
        self.assertEqual(entry["values"][0][0], str(6900 * 1_000_000_000 + 500_000_000))


class PackedUnpackFixtureTest(unittest.TestCase):
    def test_packed_unpack_fixture_is_mirrored_without_message_parsing(self):
        sent = []

        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

        def send(req, timeout):
            sent.append((req.full_url, req.data))
            return Response()

        backend = type("Backend", (), {"loki": "http://loki", "vl": "http://vl"})()
        with patch.object(stack.urllib.request, "urlopen", side_effect=send):
            stack.seed_packed_unpack_fixture(backend, 7200)

        self.assertEqual([url for url, _ in sent],
                         ["http://loki/loki/api/v1/push",
                          "http://vl/insert/loki/api/v1/push?disable_message_parsing=1"])
        self.assertEqual(sent[0][1], sent[1][1])
        stream = json.loads(sent[0][1])["streams"][0]
        lines = [json.loads(line) for _, line in stream["values"]]
        self.assertEqual(len(lines), 119)
        self.assertEqual(sum(isinstance(line.get("_entry"), str) for line in lines), 40)
        self.assertTrue(any("_entry" not in line for line in lines))
        self.assertTrue(any(isinstance(line.get("_entry"), int) for line in lines))
        self.assertLess(int(stream["values"][-1][0]), 7200 * 1_000_000_000)


class PluginWaitTest(unittest.TestCase):
    def test_plugin_ids_drop_versions_and_urls(self):
        self.assertEqual(stack.plugin_ids("victoriametrics-logs-datasource@0.30.0, grafana-lokiexplore-app@2.0.4@https://x/y.zip"),
                         ["victoriametrics-logs-datasource", "grafana-lokiexplore-app"])
        self.assertEqual(stack.plugin_ids(""), [])

    def test_wait_plugins_polls_until_every_plugin_answers(self):
        answers = {"a": [OSError, OSError, None], "b": [None]}
        seen = []

        class Response:
            def __enter__(self):
                return self

            def __exit__(self, *_):
                pass

        def get(url, timeout):
            pid = url.split("/api/plugins/")[1].split("/")[0]
            seen.append(pid)
            outcome = answers[pid].pop(0) if len(answers[pid]) > 1 else answers[pid][0]
            if outcome is OSError:
                raise OSError("404")
            return Response()

        with patch.object(stack.urllib.request, "urlopen", side_effect=get), patch.object(stack.time, "sleep", lambda s: None):
            _, missing = stack.wait_plugins("http://g", ["a", "b"], deadline_s=30)
        self.assertEqual(missing, [])
        self.assertEqual(seen.count("a"), 3)
        self.assertEqual(seen.count("b"), 1)  # answered once, not asked again

    def test_grafana_keeps_the_bundled_loki_client(self):
        # Grafana's default updates its unversioned default plugins (the Loki data source among them) to the newest
        # catalog release; the recorded client-error proofs hold the bundled client's stack.
        runs = []
        args = type("Args", (), {"project": "vp"})()
        pins = "victoriametrics-logs-datasource@0.33.1,grafana-lokiexplore-app@3.2.0"
        with tempfile.TemporaryDirectory() as out, \
                patch.object(stack, "plugins_and_image", return_value=("grafana/grafana:13.3.1", pins, "")), \
                patch.object(stack, "sh", side_effect=lambda *a, **kw: runs.append(a)), \
                patch.object(stack.ab, "wait_http", lambda *a, **kw: None):
            _, ids = stack.start_grafana(args, "/tree", out)
        run = next(a for a in runs if a[:2] == ("docker", "run"))
        env = [run[i + 1] for i, x in enumerate(run) if x == "-e"]
        self.assertIn("GF_PLUGINS_PREINSTALL_AUTO_UPDATE=false", env)
        self.assertIn(f"GF_PLUGINS_PREINSTALL={pins}", env)
        self.assertEqual(run[-1], "grafana/grafana:13.3.1")
        self.assertEqual(ids, ["victoriametrics-logs-datasource", "grafana-lokiexplore-app"])

    def test_a_plugin_that_never_appears_is_reported_not_raised(self):
        with patch.object(stack.urllib.request, "urlopen", side_effect=OSError("404")), patch.object(stack.time, "sleep", lambda s: None):
            _, missing = stack.wait_plugins("http://g", ["a"], deadline_s=0)
        self.assertEqual(missing, ["a"])


class StartProxiesTest(unittest.TestCase):
    SPECS = [("main", "/bin/main", "/tree", 33200), ("pr", "/bin/pr", "/tree", 33202)]

    def run_with(self, outcomes):
        """start_proxies with ab.start_proxies replaced: `outcomes` per call is None (started) or an error."""
        calls, procs = [], []

        def fake(specs, out, st, service, proxies, supported=None):
            calls.append(specs[0][0])
            proxy = type("P", (), {"name": specs[0][0], "stopped": False, "stop": lambda self: setattr(self, "stopped", True)})()
            proxies.append(proxy)
            outcome = outcomes.pop(0)
            if outcome:
                raise RuntimeError(outcome)

        with patch.object(stack.ab, "probe_align_support", return_value=True), patch.object(stack.ab, "start_proxies", side_effect=fake), \
                patch.object(stack.time, "sleep", lambda s: None):
            error = None
            try:
                stack.start_proxies(self.SPECS, "/out", None, procs)
            except RuntimeError as e:
                error = e
        return calls, procs, error

    def test_a_proxy_that_lost_its_port_is_started_again(self):
        calls, procs, error = self.run_with([None, "proxy 'pr' exited with 1", None])
        self.assertIsNone(error)
        self.assertEqual(calls, ["main", "pr", "pr"])
        self.assertEqual([p.name for p in procs], ["main", "pr"])  # the dead attempt is not kept
        self.assertFalse(any(p.stopped for p in procs))

    def test_a_proxy_that_never_starts_fails_the_stack_and_stays_listed_for_teardown(self):
        calls, procs, error = self.run_with([None, "exit 1", "exit 1", "exit 1"])
        self.assertIsNotNone(error)
        self.assertEqual(calls, ["main", "pr", "pr", "pr"])
        self.assertEqual([p.name for p in procs], ["main", "pr"])  # main and the last pr: `down` stops both


if __name__ == "__main__":
    unittest.main()
