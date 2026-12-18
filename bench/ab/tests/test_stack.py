"""Unit tests for stack.py: the seed's count query."""
import json
import importlib.util
import os
import re
import stat
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))
import stack  # noqa: E402


class CountQueryTest(unittest.TestCase):
    def test_every_poll_sends_a_new_query_string(self):
        # Loki caches query_range answers by query string and ignores no-cache: a repeated
        # string would return the first poll's partial counts forever.
        self.assertNotEqual(stack.count_query(600), stack.count_query(600))

    def test_the_filter_keeps_every_line_of_the_selector(self):
        q = stack.count_query(600)
        self.assertRegex(q, r'^sum\(count_over_time\(\{env="production"\} != "seed-count-\d+" \[600s\]\)\)$')
        self.assertTrue(q.startswith("sum(count_over_time(" + stack.SELECTOR + " "))
        self.assertIsNotNone(re.search(r"\[600s\]", q))


# conformance: drilldown/detected-labels-sampled-cardinality
class SeedCoverageTest(unittest.TestCase):
    def check_counts(self, start, *pairs):
        st = mock.Mock()
        st.counts.side_effect = pairs
        with mock.patch.object(stack.time, "time", side_effect=[0] + [1] * len(pairs) + [15]), \
                mock.patch.object(stack.time, "sleep"), mock.patch.object(stack, "log"):
            stack.Stack.wait_equal_counts(st, start, 1800, 10)
        return st.counts.call_count

    def test_equal_but_incomplete_seed_does_not_authorize_recordings(self):
        for vl in ({600: 1, 1200: 0, 1800: 0}, {600: 1, 1800: 1}):
            with self.subTest(vl), self.assertRaisesRegex(RuntimeError, "empty or missing, first ending at 1200"):
                self.check_counts(0, (vl, vl))

    def test_partial_leading_slice_can_be_empty_but_full_slices_must_converge(self):
        counts = {600: 0, 1200: 2, 1800: 3}
        self.assertEqual(self.check_counts(599, ({1200: 2}, counts), (counts, counts)), 2)


class BuildAndSeedResourcesTest(unittest.TestCase):
    def test_both_capped_builds_finish_before_unchanged_seed(self):
        events = []
        st = mock.Mock()
        builds = [("pr", None, "/tmp/proof/proxy-pr"), ("base", "old", "/tmp/proof/proxy-base")]

        def build(ref, out):
            events.append(out)
            return "/tree/" + (ref or "pr")

        def seed(*args):
            self.assertEqual(events, [b[2] for b in builds])
            self.assertEqual(args, (90000, 123456, 15000))
            events.append("seed")
            return 2

        st = mock.create_autospec(stack.Stack, instance=True)  # holds the call to seed_fresh's real signature
        st.seed_fresh.side_effect = lambda *args: seed(*args[:3])
        with mock.patch.object(stack, "build", side_effect=build):
            trees = stack.build_and_seed(st, builds, (90000, 123456, 15000))
        self.assertEqual(trees, {"pr": "/tree/pr", "base": "/tree/old"})
        self.assertEqual(st.artifact_dir, "/tmp/proof")
        self.assertEqual(events[-1], "seed")
        self.assertEqual(st.seed_attempts, 2)

    def test_the_daily_seed_arguments_reach_seed(self):
        """daily.py seeds with its own batch and interval (run 48182632161: seed_fresh took three, daily gave five)."""
        st = stack.Stack("proof")
        with mock.patch.object(stack, "build", return_value="/tree/main"), mock.patch.object(st, "seed") as seed, \
                mock.patch.object(st, "loki_crash", return_value=""), mock.patch.object(st, "loki_restart_count", return_value=0):
            stack.build_and_seed(st, [("main", None, "/tmp/proof/proxy-main")], (90000, 123456, 15000, 120, 30))
        seed.assert_called_once_with(90000, 123456, 15000, 120, 30)
        self.assertEqual(st.seed_attempts, 1)

    def test_failed_build_does_not_start_ingest_and_keeps_completed_trees(self):
        st = mock.Mock()
        failure = RuntimeError("build failed")
        with mock.patch.object(stack, "build", side_effect=["/tree/pr", failure]):
            with self.assertRaises(RuntimeError) as raised:
                stack.build_and_seed(st, [("pr", None, "/tmp/proof/pr"), ("base", "old", "/tmp/proof/base")], (60, 120))
        self.assertIs(raised.exception, failure)
        self.assertEqual(raised.exception.trees, {"pr": "/tree/pr"})
        st.seed.assert_not_called()
        st.seed_fresh.assert_not_called()

    def test_go_build_has_explicit_resource_bounds(self):
        for ref in (None, "old"):
            with self.subTest(ref=ref), mock.patch.object(stack.subprocess, "run") as run, \
                    mock.patch.object(stack.tempfile, "mkdtemp", return_value="/tree/old"):
                stack.build(ref, "/tmp/proof/proxy")
                call = next(call for call in run.call_args_list if call.args[0][0] == "go")
                self.assertIn("-p=1", call.args[0])
                self.assertEqual(call.kwargs["env"]["GOMAXPROCS"], "2")
                self.assertEqual(call.kwargs["env"]["GOMEMLIMIT"], "3GiB")


class SeedFailureEvidenceTest(unittest.TestCase):
    def test_seed_enables_stream_checkpoints_and_keeps_final_flush_and_count_gate(self):
        st = stack.Stack("proof")
        events = []
        def generate(*args, **kwargs):
            events.append("generator")
            self.assertEqual(kwargs["env"].get("LOG_BACKFILL_FLUSH_STREAMS"), "10000")
            self.assertEqual(kwargs["env"]["LOG_BACKFILL_SEED"], "123456")
        def flush(request, timeout):
            events.append("final-flush")
            self.assertEqual(request.full_url, st.loki + "/flush")
            return mock.MagicMock()
        with mock.patch.object(stack.subprocess, "run", side_effect=generate), \
                mock.patch.object(stack.urllib.request, "urlopen", side_effect=flush), \
                mock.patch.object(st, "wait_equal_counts", side_effect=lambda *args: events.append(args)), \
                mock.patch.object(stack, "log"):
            st.seed(90000, 123456, 15000)
        self.assertEqual(events, ["generator", "final-flush", (33456, 123456, 15000)])

    def test_reads_before_the_flush_run_after_the_last_push_and_never_fail_the_seed(self):
        for failing in (False, True):
            with self.subTest(failing=failing):
                st, events = stack.Stack("proof"), []

                def before():
                    events.append("before-flush")
                    if failing:
                        raise OSError("connection refused")
                st.before_flush = before
                with mock.patch.object(stack.subprocess, "run", side_effect=lambda *a, **kw: events.append("generator")), \
                        mock.patch.object(stack.urllib.request, "urlopen",
                                          side_effect=lambda *a, **kw: events.append("final-flush") or mock.MagicMock()), \
                        mock.patch.object(st, "wait_equal_counts", side_effect=lambda *args: events.append("counts")), \
                        mock.patch.object(stack, "log"):
                    st.seed(90000, 123456, 15000)
                self.assertEqual(events, ["generator", "before-flush", "final-flush", "counts"])

    def test_capture_precedes_backend_teardown_and_preserves_completed_tree(self):
        st = stack.Stack("proof")
        events = []
        failure = subprocess.CalledProcessError(1, ["generator"])
        with mock.patch.object(stack, "build", return_value="/tree/pr"), \
                mock.patch.object(stack.subprocess, "run", side_effect=failure), \
                mock.patch.object(st, "capture_seed_failure", side_effect=lambda error: events.append("capture")), \
                mock.patch.object(stack, "remove_tree", side_effect=lambda tree: events.append("remove_tree")), \
                mock.patch.object(st, "down", side_effect=lambda: events.append("down")):
            with self.assertRaises(subprocess.CalledProcessError) as raised:
                stack.build_and_seed(st, [("pr", None, "/tmp/proof/proxy-pr")], (90000, 123456))
            stack.teardown([], raised.exception.trees.values(), st)
        self.assertIs(raised.exception, failure)
        self.assertEqual(events, ["capture", "remove_tree", "down"])

    def test_failure_records_evidence_before_rethrow_and_never_flushes(self):
        st = stack.Stack("proof")
        st.artifact_dir = "/tmp/proof"
        failure = subprocess.CalledProcessError(1, ["generator"])
        with mock.patch.object(stack.subprocess, "run", side_effect=failure), \
                mock.patch.object(st, "capture_seed_failure") as capture, \
                mock.patch.object(stack.urllib.request, "urlopen") as flush:
            with self.assertRaises(subprocess.CalledProcessError) as raised:
                st.seed(90000, 123456, 15000)
        self.assertIs(raised.exception, failure)
        capture.assert_called_once_with(failure)
        flush.assert_not_called()

    def test_capture_contains_backend_state_and_bounded_logs(self):
        st = stack.Stack("proof", profile="loki-defaults")
        state = {"status": "exited", "oom_killed": True, "exit_code": 137, "restart_count": 2}

        def run(command, **kwargs):
            if command[1] == "inspect":
                return subprocess.CompletedProcess(command, 0, json.dumps(state), "")
            kwargs["stdout"].write(b"old" + b"x" * (300 << 10) + b"last backend failure\n")
            return subprocess.CompletedProcess(command, 0)

        with tempfile.TemporaryDirectory() as out, mock.patch.object(stack.subprocess, "run", side_effect=run):
            st.artifact_dir = out
            st.capture_seed_failure(RuntimeError("seed failed"))
            with open(os.path.join(out, "seed-loki-defaults-backends.json")) as source:
                evidence = json.load(source)
            self.assertEqual(set(evidence["backends"]), {"loki", "victorialogs"})
            for item in evidence["backends"].values():
                self.assertEqual(item["state"], state)
                path = os.path.join(out, item["log_file"])
                self.assertLessEqual(os.path.getsize(path), 256 << 10)
                with open(path, "rb") as log:
                    self.assertTrue(log.read().endswith(b"last backend failure\n"))

    def test_evidence_command_errors_cannot_mask_seed_failure(self):
        st = stack.Stack("proof")
        with tempfile.TemporaryDirectory() as out, \
                mock.patch.object(stack.subprocess, "run", side_effect=OSError("docker unavailable")):
            st.artifact_dir = out
            st.capture_seed_failure(RuntimeError("original failure"))
            with open(os.path.join(out, "seed-aligned-backends.json")) as source:
                evidence = json.load(source)
            self.assertEqual(evidence["error"], "original failure")
            self.assertTrue(all("inspect_error" in row and "log_error" in row for row in evidence["backends"].values()))

    def test_loki_crash_is_a_panic_docker_restarted_never_a_silent_kill(self):
        """Run 48157592199 shard 8: Loki 3.7.10 panicked in the pattern ingester's push tee (exit 2) and Docker
        restarted it; the seed's push in flight got RemoteDisconnected. A local B2 24h killed a Loki capped at 8 GiB
        three times with no panic line, and after each restart Docker said oom_killed false, exit_code 0."""
        st = stack.Stack("proof")
        tee = ("level=info msg=\"Loki started\"\n"
               "panic: runtime error: invalid memory address or nil pointer dereference\n"
               "goroutine 1234 [running]:\n")
        silent = "level=info msg=\"executing query\"\nlevel=info msg=\"Starting Loki\"\n"
        panic = "panic: runtime error: invalid memory address or nil pointer dereference"
        cases = [("0 false running 0", tee, ""),
                 ("1 false running 0", tee, f"restarts=1 status=running exit_code=0 {panic}"),
                 ("1 false restarting 2", tee, f"restarts=1 status=restarting exit_code=2 {panic}"),
                 ("0 false exited 2", tee, f"restarts=0 status=exited exit_code=2 {panic}"),
                 ("3 false running 0", silent, ""),  # killed for memory: no panic line
                 ("1 true running 137", tee, ""), ("garbage", tee, "")]
        for inspect, logs, want in cases:
            answers = [subprocess.CompletedProcess([], 0, inspect + "\n", ""), subprocess.CompletedProcess([], 0, "", logs)]
            with self.subTest(inspect=inspect, logs=logs[:20]), \
                    mock.patch.object(stack.subprocess, "run", side_effect=answers) as run:
                self.assertEqual(st.loki_crash(), want)
                self.assertTrue(all("proof-loki" in call.args[0] for call in run.call_args_list))
        with mock.patch.object(stack.subprocess, "run", side_effect=OSError("docker unavailable")):
            self.assertEqual(st.loki_crash(), "")

    def seed_runs(self, outcomes, crash, restarts=0):
        """seed_fresh with seed() answering `outcomes` in turn (an exception or None), loki_crash() `crash` and
        loki_restart_count() `restarts`."""
        st, events = stack.Stack("proof"), []
        outcomes = list(outcomes)
        st.capture_seed_failure = lambda error: events.append(("evidence", str(error)))

        def seed(seconds, end, timeout, batch, interval):
            self.assertEqual((batch, interval), (stack.BACKFILL_BATCH, stack.BACKFILL_INTERVAL))
            events.append(("seed", st.seed_attempt))
            outcome = outcomes.pop(0)
            if outcome:
                raise outcome
        crashes = list(crash) if isinstance(crash, list) else None
        st.loki_restart_count = lambda: restarts
        with mock.patch.object(st, "seed", side_effect=seed), \
                mock.patch.object(st, "loki_crash", side_effect=lambda: crashes.pop(0) if crashes is not None else crash), \
                mock.patch.object(st, "down", side_effect=lambda: events.append("down")), \
                mock.patch.object(st, "up", side_effect=lambda: events.append("up")), mock.patch.object(stack, "log"):
            try:
                return st.seed_fresh(90000, 123456, 15000), events
            except Exception as error:  # noqa: BLE001
                return error, events

    def test_a_seed_loki_crashed_on_is_done_again_on_a_fresh_stack(self):
        crashed = subprocess.CalledProcessError(1, ["generator"])
        # A fresh stack's Loki has not restarted.
        got, events = self.seed_runs([crashed, None], ["restarts=1 status=running exit_code=2", ""])
        self.assertEqual(got, 2)
        # Nothing is pushed again on the stack Loki crashed on: both backends start empty.
        self.assertEqual(events, [("seed", 1), "down", "up", ("seed", 2)])

    def test_a_seed_that_finished_on_a_loki_that_crashed_is_done_again(self):
        # Loki exited after the last push (flush, count wait) and came back: the counts may agree, but the first
        # profile would run on a restarted process its rows call the seeding one.
        crash = "restarts=1 status=running exit_code=2"
        got, events = self.seed_runs([None, None], [crash, ""])
        self.assertEqual(got, 2)
        self.assertEqual(events, [("seed", 1), ("evidence", f"Loki exited on its own during the seed ({crash})"),
                                  "down", "up", ("seed", 2)])
        got, events = self.seed_runs([None] * stack.SEED_ATTEMPTS, crash)
        self.assertIsInstance(got, RuntimeError)
        self.assertIn("exited on its own", str(got))
        self.assertEqual(events.count("down"), stack.SEED_ATTEMPTS - 1)

    def test_a_seed_whose_loki_restarted_without_a_panic_stops_the_run(self):
        got, events = self.seed_runs([None, None], "", restarts=1)
        self.assertIsInstance(got, RuntimeError)
        self.assertIn("without a panic", str(got))
        self.assertEqual(events[0], ("seed", 1))
        self.assertEqual(events[1][0], "evidence")
        self.assertNotIn("down", events)

    def test_a_seed_loki_timed_a_push_out_on_is_done_again_on_a_fresh_stack(self):
        # Run 48260528393 shard 11: Loki answered a push 500 DeadlineExceeded while it flushed, without a restart.
        timed_out = subprocess.CalledProcessError(stack.LOKI_PUSH_DEADLINE_EXIT, ["generator"])
        got, events = self.seed_runs([timed_out, None], "")
        self.assertEqual(got, 2)
        self.assertEqual(events, [("seed", 1), "down", "up", ("seed", 2)])
        # The generator exits with the status the stack reads.
        spec = importlib.util.spec_from_file_location("log_generator_exit", os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", stack.GENERATOR))
        gen = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(gen)
        self.assertEqual(gen.EXIT_LOKI_PUSH_DEADLINE, stack.LOKI_PUSH_DEADLINE_EXIT)
        got, events = self.seed_runs([timed_out] * stack.SEED_ATTEMPTS, "")
        self.assertIs(got.returncode, stack.LOKI_PUSH_DEADLINE_EXIT)
        self.assertEqual(events.count("down"), stack.SEED_ATTEMPTS - 1)

    def test_a_seed_failure_without_a_loki_crash_is_not_retried(self):
        for failure in (subprocess.CalledProcessError(1, ["generator"]), RuntimeError("did not converge")):
            got, events = self.seed_runs([failure, None], "")
            self.assertIs(got, failure)
            self.assertEqual(events, [("seed", 1)])

    def test_seed_attempts_are_bounded(self):
        failures = [subprocess.CalledProcessError(1, ["generator"]) for _ in range(stack.SEED_ATTEMPTS)]
        got, events = self.seed_runs(failures, "restarts=1 status=running exit_code=2")
        self.assertIs(got, failures[-1])
        self.assertEqual([e for e in events if isinstance(e, tuple)], [("seed", n) for n in range(1, stack.SEED_ATTEMPTS + 1)])
        self.assertEqual(events.count("down"), stack.SEED_ATTEMPTS - 1)

    def test_each_seed_attempt_keeps_its_own_evidence(self):
        st = stack.Stack("proof", profile="loki-defaults")
        with tempfile.TemporaryDirectory() as out, \
                mock.patch.object(stack.subprocess, "run", side_effect=OSError("docker unavailable")), \
                mock.patch.object(stack, "log"):
            st.artifact_dir = out
            for attempt in (1, 2):
                st.seed_attempt = attempt
                st.capture_seed_failure(RuntimeError(f"attempt {attempt}"))
            self.assertEqual(sorted(f for f in os.listdir(out) if f.endswith("-backends.json")),
                             ["seed-loki-defaults-attempt2-backends.json", "seed-loki-defaults-backends.json"])
            with open(os.path.join(out, "seed-loki-defaults-attempt2-backends.json")) as source:
                evidence = json.load(source)
            self.assertEqual((evidence["attempt"], evidence["error"], evidence["phase"]), (2, "attempt 2", "seed"))

    def test_unwritable_artifact_dir_does_not_replace_original_failure(self):
        st = stack.Stack("proof")
        st.artifact_dir = "/not-writable"
        with mock.patch.object(stack.os, "makedirs", side_effect=OSError("read-only filesystem")), \
                mock.patch.object(stack, "log") as log:
            st.capture_seed_failure(RuntimeError("original failure"))
        self.assertIn("preserving original RuntimeError", log.call_args.args[0])



def _loki_command(path):
    """The `command:` list of the loki service in a compose file, as written."""
    with open(path) as f:
        lines = f.read().splitlines()
    out, in_loki, in_cmd = [], False, False
    for line in lines:
        if re.match(r"^  \S", line):
            in_loki = line.strip() == "loki:"
            in_cmd = False
            continue
        if in_loki and re.match(r"^    command:", line):
            in_cmd = True
            continue
        if in_cmd:
            m = re.match(r"^      - (\S.*)$", line)
            if m:
                out.append(m.group(1))
            elif re.match(r"^    \S", line):
                in_cmd = False
    return out


class LokiUncachedOverlayTest(unittest.TestCase):
    CACHES = ["-querier.cache-results=false", "-querier.cache-index-stats-results=false",
              "-querier.cache-volume-results=false", "-querier.cache-instant-metric-results=false",
              "-querier.cache-series-results=false", "-querier.cache-label-results=false"]

    def test_overlay_is_the_base_command_with_every_results_cache_off(self):
        base = _loki_command(os.path.join(stack.ROOT, stack.BASE_COMPOSE))
        uncached = _loki_command(os.path.join(stack.ROOT, stack.LOKI_UNCACHED_OVERLAY))
        self.assertTrue(base, "the base stack's loki command was not found")
        self.assertEqual(uncached, base + self.CACHES)

    def test_flag_selects_the_overlay(self):
        import argparse
        ap = argparse.ArgumentParser()
        stack.stack_args(ap)
        self.assertEqual(stack.stack_from(ap.parse_args(["--loki-uncached"])).overlays, [stack.LOKI_UNCACHED_OVERLAY])
        self.assertEqual(stack.stack_from(ap.parse_args([])).overlays, [])


CONFIG = """auth_enabled: false
bloom_build:
  align_queries_with_step: false
query_range:
  align_queries_with_step: true
  cache_results: true
limits_config:
  max_cache_freshness_per_query: 0s
  split_queries_by_interval: 1h
"""


class FixtureRetentionTest(unittest.TestCase):
    def test_every_profile_accepts_the_oldest_batch_through_the_measurement(self):
        st = stack.Stack("proof", profile="loki-defaults")
        # Resolve each profile's checked-in Loki command, as Compose does; include an older VL pin.
        def resolved(*args, **kwargs):
            path = stack.PROFILE_OVERLAYS[st.profile] or [stack.BASE_COMPOSE]
            return json.dumps({"services": {"loki": {"command": _loki_command(os.path.join(stack.ROOT, path[-1]))},
                                            "victorialogs": {"command": ["-storageDataPath=/vlogs", "-retentionPeriod=3d"]}}})
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(st, "compose", side_effect=resolved):
            st.configure_history(tmp, ("loki-defaults", "aligned"), 73 * 3600)
            self.assertEqual(st.profile, "loki-defaults")
            for profile in stack.PROFILES:
                st.profile = profile
                with open(st.overlays[-1]) as f:
                    services = json.load(f)["services"]
                loki, vl = services["loki"]["command"], services["victorialogs"]["command"]
                self.assertIn("-store.retention=96h", loki)
                self.assertIn("-validation.reject-old-samples.max-age=96h", loki)
                self.assertIn("-retentionPeriod=4d", vl)
                self.assertIn("-storageDataPath=/vlogs", vl)
                self.assertEqual("-querier.align-querier-with-step=false" in loki, profile == "loki-defaults")
        # A profile whose config leaves the limits to binary defaults also gets an explicit fixture.
        config = {"services": {"loki": {"command": ["-config.file=/etc/loki/config"]},
                               "victorialogs": {"command": ["-retentionPeriod=7d"]}}}
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(st, "compose", return_value=json.dumps(config)):
            st.configure_history(tmp, ["aligned"], 71 * 3600)
            st.profile = "aligned"
            with open(st.overlays[-1]) as f:
                services = json.load(f)["services"]
            self.assertIn("-store.retention=96h", services["loki"]["command"])
            self.assertIn("-validation.reject-old-samples.max-age=96h", services["loki"]["command"])
            self.assertIn("-retentionPeriod=7d", services["victorialogs"]["command"])

    def test_store_lookback_covers_the_seed_and_is_checked_on_both_profiles(self):
        st = stack.Stack("proof")
        flag = "-ingester.query-store-max-look-back-period"
        config = {"services": {"loki": {"command": [flag + "=3h"]},
                               "victorialogs": {"command": []}}}
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(st, "compose", return_value=json.dumps(config)):
            for age, hours in ((6, 24), (24, 48), (73, 96)):
                st.configure_history(tmp, stack.PROFILES, age * 3600)
                for profile in stack.PROFILES:
                    st.profile = profile
                    with open(st.overlays[-1]) as f:
                        services = json.load(f)["services"]
                    self.assertEqual([x for x in services["loki"]["command"] if x.startswith(flag)],
                                     [f"{flag}={hours}h"])
                    self.assertFalse(any(flag in x for x in services["victorialogs"]["command"]))
                    key = "  query_store_max_look_back_period: "
                    for bad in ("", "ingester:\n" + key + "2h41m0s", "other:\n" + key + f"{hours}h0m0s"):
                        with mock.patch.object(stack, "http_get", return_value=(200, bad.encode())):
                            with self.assertRaisesRegex(RuntimeError, "lookback"):
                                st.loki_settings()
                    body = f"ingester:\n{key}{hours}h0m0s\n"
                    with mock.patch.object(stack, "http_get", return_value=(200, body.encode())):
                        self.assertEqual(st.loki_settings(), stack.profile_settings(body))

    def test_every_profile_loki_takes_large_inner_results(self):
        """perf-smoke: B2 1h timed out when a 93,196,813-byte sharded inner result passed the 64 MiB gRPC limit. Both
        profiles get the flags once, whatever the resolved command already says; VictoriaLogs gets none of them; the
        older frontend client (-querier.frontend-client.*), which Loki refuses next to the newer ones, is never set."""
        st = stack.Stack("proof")
        config = {"services": {"loki": {"command": ["-config.file=/etc/loki/config",
                                                    "-server.grpc-max-recv-msg-size-bytes=1"]},
                               "victorialogs": {"command": ["-retentionPeriod=7d"]}}}
        with tempfile.TemporaryDirectory() as tmp, mock.patch.object(st, "compose", return_value=json.dumps(config)):
            st.configure_history(tmp, stack.PROFILES, 3600)
            for profile in stack.PROFILES:
                st.profile = profile
                with open(st.overlays[-1]) as f:
                    services = json.load(f)["services"]
                loki = services["loki"]["command"]
                self.assertEqual(loki[0], "-config.file=/etc/loki/config")
                for flag in stack.LOKI_AB_FLAGS:
                    self.assertEqual(loki.count(flag), 1)
                self.assertIn(f"-server.grpc-max-recv-msg-size-bytes={128 << 20}", loki)
                self.assertIn(f"-querier.frontend-grpc-client.grpc-max-send-msg-size={128 << 20}", loki)
                self.assertNotIn("-server.grpc-max-recv-msg-size-bytes=1", loki)
                self.assertFalse(any(x.startswith("-querier.frontend-client.") for x in loki))
                self.assertFalse(any("grpc" in x for x in services["victorialogs"]["command"]))


class LokiDefaultsOverlayTest(unittest.TestCase):
    FLAGS = ["-querier.align-querier-with-step=false", "-frontend.max-cache-freshness=10m"]

    def test_overlay_is_the_base_command_with_loki_s_two_defaults_restored(self):
        base = _loki_command(os.path.join(stack.ROOT, stack.BASE_COMPOSE))
        overlay = _loki_command(os.path.join(stack.ROOT, stack.LOKI_DEFAULTS_OVERLAY))
        self.assertTrue(base, "the base stack's loki command was not found")
        self.assertEqual(overlay, base + self.FLAGS)

    def test_the_shared_loki_config_is_the_aligned_profile(self):
        # The profiles are defined against this file; if it changes, the overlay and PROFILE_SETTINGS go with it.
        with open(os.path.join(stack.ROOT, "test/e2e-compat/loki-local-config.yaml")) as f:
            self.assertEqual(stack.profile_settings(f.read()), stack.PROFILE_SETTINGS["aligned"])

    def test_profile_selects_the_overlay(self):
        self.assertEqual(stack.Stack("p", profile="aligned").overlays, [])
        self.assertEqual(stack.Stack("p", profile="loki-defaults").overlays, [stack.LOKI_DEFAULTS_OVERLAY])
        self.assertEqual(stack.Stack("p", overlays=[stack.LOKI_UNCACHED_OVERLAY]).overlays,
                         [stack.LOKI_UNCACHED_OVERLAY])
        with self.assertRaises(ValueError):
            stack.Stack("p", profile="nope")

    def test_uncached_cannot_be_combined_with_the_defaults_profile(self):
        # Both overlays replace Loki's whole command: the later one would silently drop the other's flags.
        with self.assertRaises(ValueError):
            stack.Stack("p", overlays=[stack.LOKI_UNCACHED_OVERLAY], profile="loki-defaults")
        st = stack.Stack("p", overlays=[stack.LOKI_UNCACHED_OVERLAY])
        with self.assertRaises(RuntimeError):
            st.set_profile("loki-defaults")

    def test_profile_flag_is_a_stack_option_only_where_asked(self):
        import argparse
        ap = argparse.ArgumentParser()
        stack.stack_args(ap)
        self.assertEqual(stack.stack_from(ap.parse_args(["--profile", "loki-defaults"])).profile, "loki-defaults")
        ap = argparse.ArgumentParser()
        stack.stack_args(ap, profile=False)
        with self.assertRaises(SystemExit), mock.patch("sys.stderr"):
            ap.parse_args(["--profile", "aligned"])
        self.assertEqual(stack.stack_from(ap.parse_args([])).profile, "aligned")


class ProfileSettingsTest(unittest.TestCase):
    def test_reads_each_setting_from_its_own_section(self):
        # align_queries_with_step appears under another section first, as in Loki's real /config
        self.assertEqual(stack.profile_settings(CONFIG),
                         {"align_queries_with_step": True, "max_cache_freshness_per_query": "0s"})

    def test_a_setting_that_is_missing_is_none(self):
        self.assertEqual(stack.profile_settings("query_range:\n  cache_results: true\n"),
                         {"align_queries_with_step": None, "max_cache_freshness_per_query": None})

    def test_set_profile_recreates_loki_and_checks_it_reads_back_what_the_profile_says(self):
        st = stack.Stack("p")
        seen = []
        with mock.patch.object(st, "compose", side_effect=lambda *a, **kw: seen.append((a, st.overlays))), \
                mock.patch.object(stack, "wait_http"), mock.patch.object(stack, "log"), \
                mock.patch.object(st, "wait_equal_counts") as counts, mock.patch.object(st, "loki_crash", return_value=""), \
                mock.patch.object(st, "loki_restart_count", return_value=0), \
                mock.patch.object(st, "loki_settings", return_value=stack.PROFILE_SETTINGS["loki-defaults"]):
            self.assertEqual(st.set_profile("loki-defaults", (100, 200), 5), stack.PROFILE_SETTINGS["loki-defaults"])
            self.assertEqual(seen, [(("up", "-d", "--no-deps", "--force-recreate", "loki"), [stack.LOKI_DEFAULTS_OVERLAY])])
            counts.assert_called_once_with(100, 200, 5)  # the seeded data is still there
            seen.clear()
            st.set_profile("loki-defaults", (100, 200), 5)  # already there: nothing recreated
            self.assertEqual(seen, [])
        st = stack.Stack("p")
        with mock.patch.object(st, "compose") as compose, mock.patch.object(stack, "wait_http"), \
                mock.patch.object(st, "loki_crash", return_value=""), mock.patch.object(st, "loki_restart_count", return_value=0), \
                mock.patch.object(st, "loki_settings", return_value=stack.PROFILE_SETTINGS["aligned"]):
            with self.assertRaises(RuntimeError):
                st.set_profile("loki-defaults")  # the container came up with the wrong setting
            self.assertEqual(compose.call_count, 1)  # not a crash: not recreated again

    def moves(self, crashes, ready=None, restarts=0):
        """set_profile("loki-defaults") with loki_crash() answering `crashes` in turn, wait_http `ready` and
        loki_restart_count() `restarts`."""
        st, events = stack.Stack("p"), []
        crashes = list(crashes)
        st.loki_restart_count = lambda: restarts
        with mock.patch.object(st, "compose", side_effect=lambda *a, **kw: events.append("recreate")), \
                mock.patch.object(stack, "wait_http", side_effect=ready), mock.patch.object(stack, "log"), \
                mock.patch.object(st, "wait_equal_counts", side_effect=lambda *a: events.append("counts")), \
                mock.patch.object(st, "loki_crash", side_effect=lambda: crashes.pop(0)), \
                mock.patch.object(st, "capture_backends", side_effect=lambda prefix, *a, **kw: events.append(prefix)), \
                mock.patch.object(st, "loki_settings", return_value=stack.PROFILE_SETTINGS["loki-defaults"]):
            try:
                return st.set_profile("loki-defaults", (100, 200), 5), events
            except Exception as error:  # noqa: BLE001
                return error, events

    def test_a_profile_loki_that_exits_on_its_own_is_recreated_on_the_same_data(self):
        """Run 48099518652 shard 1: the recreated Loki never answered /ready ("connection refused" for 180 s)."""
        crash = "restarts=1 status=running exit_code=2"
        got, events = self.moves([crash, ""])
        self.assertEqual(got, stack.PROFILE_SETTINGS["loki-defaults"])
        self.assertEqual(events, ["recreate", "counts", "profile-loki-defaults-attempt1", "recreate", "counts"])
        got, events = self.moves([crash, ""], ready=[RuntimeError("Loki not ready"), None])
        self.assertEqual(got, stack.PROFILE_SETTINGS["loki-defaults"])
        self.assertEqual(events, ["recreate", "profile-loki-defaults-attempt1", "recreate", "counts"])

    def test_profile_recreations_are_bounded_and_other_failures_are_not_retried(self):
        crash = "restarts=1 status=restarting exit_code=2"
        got, events = self.moves([crash] * stack.PROFILE_ATTEMPTS)
        self.assertIsInstance(got, RuntimeError)
        self.assertIn("exited on its own", str(got))
        self.assertEqual(events.count("recreate"), stack.PROFILE_ATTEMPTS)
        not_ready = RuntimeError("Loki not ready")
        got, events = self.moves([""], ready=[not_ready])
        self.assertIs(got, not_ready)
        self.assertEqual(events, ["recreate"])
        got, events = self.moves([""], restarts=1)  # killed without a panic during the count wait
        self.assertIsInstance(got, RuntimeError)
        self.assertIn("without a panic", str(got))
        self.assertEqual(events, ["recreate", "counts", "profile-loki-defaults"])


def fake_binary(directory, body):
    path = os.path.join(directory, "proxy")
    with open(path, "w") as f:
        f.write("#!/bin/sh\n" + body)
    os.chmod(path, os.stat(path).st_mode | stat.S_IEXEC)
    return path


class CallsHeaderFlagTest(unittest.TestCase):
    """-debug-vl-calls-header goes only to a build that knows it: an unknown flag makes the process exit."""

    def test_probe_tells_a_build_that_knows_the_flag_from_one_that_does_not(self):
        with tempfile.TemporaryDirectory() as d:
            record = os.path.join(d, "argv")
            knows = fake_binary(d, f'echo "$@" > {record}; echo "flag: help requested" >&2; exit 1\n')
            self.assertTrue(stack.probe_calls_header_support(knows))
            with open(record) as f:
                self.assertEqual(f.read().split(), ["-debug-vl-calls-header=true", "-help"])
            old = fake_binary(d, 'echo "flag provided but not defined: -debug-vl-calls-header" >&2; exit 1\n')
            self.assertFalse(stack.probe_calls_header_support(old))
            self.assertFalse(stack.probe_calls_header_support(os.path.join(d, "missing")))

    def test_start_proxies_gives_the_flag_to_the_builds_that_know_it_once(self):
        class P(stack.Proxy):
            def start(self):
                pass

        specs = [("release", "/bin/release", "/t1", 1000), ("main", "/bin/main", "/t2", 1002)]
        proxies = []
        with tempfile.TemporaryDirectory() as out, \
                mock.patch.object(stack, "proxy_command", return_value=(["-backend=x", "-debug-vl-calls-header=false"], {})), \
                mock.patch.object(stack, "source_align_default", return_value=False), \
                mock.patch.object(stack, "Proxy", P):
            stack.start_proxies(specs, out, mock.Mock(vl="http://vl"), "svc", proxies, profile="aligned",
                                supported={"release": False, "main": False}, calls_header={"release": False, "main": True})
        by = {p.name: p for p in proxies}
        self.assertEqual(by["main"].args.count("-debug-vl-calls-header=true"), 1)
        self.assertNotIn("-debug-vl-calls-header=false", by["main"].args)  # the stack file's own value is replaced
        self.assertTrue(by["main"].calls_header)
        self.assertFalse(by["release"].calls_header)
        self.assertEqual(by["release"].args, ["-backend=x", "-debug-vl-calls-header=false"])  # not touched

    def test_lowering_run_overrides_the_stack_setting_without_changing_alignment(self):
        for setting in (False, True):
            with self.subTest(setting=setting), tempfile.TemporaryDirectory() as out, \
                    mock.patch.object(stack, "proxy_command", return_value=(["-query-plan-lowering=true"], {})), \
                    mock.patch.object(stack, "source_align_default", return_value=False), mock.patch.object(stack.Proxy, "start"):
                proxies = []
                stack.start_proxies([("pr", "/bin/test", "/tree", 1000)], out, mock.Mock(vl="http://vl"), "svc", proxies,
                                    supported={"pr": True}, calls_header={"pr": True}, query_plan_lowering=setting, sm_series={})
                self.assertEqual([a for a in proxies[0].args if a.startswith("-query-plan-lowering")],
                                 [f"-query-plan-lowering={str(setting).lower()}"])
                self.assertEqual(proxies[0].align, "on")
                self.assertTrue(proxies[0].calls_header)

    def test_no_build_gets_the_flag_unless_the_caller_asks(self):
        class P(stack.Proxy):
            def start(self):
                pass

        proxies = []
        with tempfile.TemporaryDirectory() as out, \
                mock.patch.object(stack, "proxy_command", return_value=(["-backend=x"], {})), \
                mock.patch.object(stack, "source_align_default", return_value=False), \
                mock.patch.object(stack, "probe_calls_header_support", side_effect=AssertionError("not probed")), \
                mock.patch.object(stack, "Proxy", P):
            stack.start_proxies([("release", "/bin/release", "/t1", 1000), ("main", "/bin/main", "/t2", 1002)], out,
                                mock.Mock(vl="http://vl"), "svc", proxies, supported={"release": False, "main": False})
        self.assertEqual([(p.name, p.calls_header, p.args) for p in proxies],
                         [("release", False, ["-backend=x"]), ("main", False, ["-backend=x"])])


    def test_start_proxies_gives_the_metadata_series_flag_to_the_builds_that_know_it_in_both_profiles(self):
        class P(stack.Proxy):
            def start(self):
                pass

        specs = [("base", "/bin/base", "/t1", 1000), ("pr", "/bin/pr", "/t2", 1002)]
        proxies = []
        with tempfile.TemporaryDirectory() as out, \
                mock.patch.object(stack, "proxy_command", return_value=(["-backend=x", "-structured-metadata-series-identity=false"], {})), \
                mock.patch.object(stack, "source_align_default", return_value=False), \
                mock.patch.object(stack, "Proxy", P):
            for profile in stack.PROFILES:
                stack.start_proxies(specs, out, mock.Mock(vl="http://vl"), "svc", proxies, profile=profile,
                                    supported={"base": False, "pr": False}, sm_series={"base": False, "pr": True})
        by = {(p.name, p.profile): p for p in proxies}
        for profile in stack.PROFILES:
            self.assertEqual(by[("pr", profile)].args.count("-structured-metadata-series-identity=true"), 1)
            self.assertNotIn("-structured-metadata-series-identity=false", by[("pr", profile)].args)
            self.assertTrue(by[("pr", profile)].sm_series)
            self.assertFalse(by[("base", profile)].sm_series)
            self.assertIn("-structured-metadata-series-identity=false", by[("base", profile)].args)  # not touched

    def test_start_proxies_runs_without_the_metadata_series_flag_unless_opted_in(self):
        class P(stack.Proxy):
            def start(self):
                pass

        specs = [("base", "/bin/base", "/t1", 1000), ("pr", "/bin/pr", "/t2", 1002)]
        for env, want in (({}, False), ({stack.SM_SERIES_OPT_IN: "0"}, False), ({stack.SM_SERIES_OPT_IN: "1"}, True)):
            proxies = []
            with tempfile.TemporaryDirectory() as out, \
                    mock.patch.dict(os.environ, env, clear=False), \
                    mock.patch.object(stack, "proxy_command", return_value=(["-backend=x"], {})), \
                    mock.patch.object(stack, "source_align_default", return_value=False), \
                    mock.patch.object(stack, "probe_sm_series_support", side_effect=lambda b: b == "/bin/pr") as probe, \
                    mock.patch.object(stack, "Proxy", P):
                if stack.SM_SERIES_OPT_IN not in env:
                    os.environ.pop(stack.SM_SERIES_OPT_IN, None)
                stack.start_proxies(specs, out, mock.Mock(vl="http://vl"), "svc", proxies,
                                    supported={"base": False, "pr": False})
            by = {p.name: p for p in proxies}
            self.assertEqual(by["pr"].sm_series, want, env)
            self.assertEqual(stack.SM_SERIES_ENABLED in by["pr"].args, want, env)
            self.assertFalse(by["base"].sm_series, env)
            self.assertNotIn(stack.SM_SERIES_ENABLED, by["base"].args)
            self.assertEqual(probe.called, want, env)  # off: no build is even probed

    def test_metadata_series_probe(self):
        with tempfile.TemporaryDirectory() as d:
            record = os.path.join(d, "argv")
            knows = fake_binary(d, f'echo "$@" > {record}; echo "flag: help requested" >&2; exit 1\n')
            self.assertTrue(stack.probe_sm_series_support(knows))
            with open(record) as f:
                self.assertEqual(f.read().split(), ["-structured-metadata-series-identity=true", "-help"])
            old = fake_binary(d, 'echo "flag provided but not defined: -structured-metadata-series-identity" >&2; exit 1\n')
            self.assertFalse(stack.probe_sm_series_support(old))


class AlignFlagTest(unittest.TestCase):
    def test_probe_tells_a_build_that_knows_the_flag_from_one_that_does_not(self):
        with tempfile.TemporaryDirectory() as d:
            knows = fake_binary(d, 'echo "flag: help requested" >&2; exit 1\n')
            self.assertTrue(stack.probe_align_support(knows))
            old = fake_binary(d, 'echo "flag provided but not defined: -align-queries-with-step" >&2; exit 1\n')
            self.assertFalse(stack.probe_align_support(old))
            # Anything else (a crash, other output) is not support: the rows are marked, never guessed
            self.assertFalse(stack.probe_align_support(fake_binary(d, "echo panic >&2; exit 2\n")))
            self.assertFalse(stack.probe_align_support(os.path.join(d, "missing")))

    def test_probe_passes_the_flag_before_help_and_never_starts_a_server(self):
        with tempfile.TemporaryDirectory() as d:
            record = os.path.join(d, "argv")
            binary = fake_binary(d, f'echo "$@" > {record}; echo "flag: help requested" >&2; exit 1\n')
            stack.probe_align_support(binary)
            with open(record) as f:
                self.assertEqual(f.read().split(), ["-align-queries-with-step=true", "-help"])

    def test_aligned_profile_adds_the_flag_only_to_a_build_that_has_it(self):
        base = ["-backend=http://vl", "-x=1"]
        self.assertEqual(stack.align_args(base, "aligned", True), (base + ["-align-queries-with-step=true"], "on"))
        # an unknown flag exits the process: a build without it gets nothing and is marked
        self.assertEqual(stack.align_args(base, "aligned", False), (base, "unsupported"))

    def test_the_builds_own_stack_flag_never_leaks_into_another_profile(self):
        # Once the flag is in the compose file every proxy service carries it; the loki-defaults profile runs
        # the proxy on its default, so it is removed, in every spelling, and the state is that default.
        for have in ("-align-queries-with-step=true", "-align-queries-with-step=false", "-align-queries-with-step"):
            args = ["-backend=http://vl", have, "-x=1"]
            self.assertEqual(stack.align_args(args, "loki-defaults", True), (["-backend=http://vl", "-x=1"], "off"))
            self.assertEqual(stack.align_args(args, "loki-defaults", True, True), (["-backend=http://vl", "-x=1"], "on"))
            self.assertEqual(stack.align_args(args, "loki-defaults", False), (["-backend=http://vl", "-x=1"], "off"))
            # a source default without the flag in the binary is not trusted
            self.assertEqual(stack.align_args(args, "loki-defaults", False, True), (["-backend=http://vl", "-x=1"], "off"))
            self.assertEqual(stack.align_args(args, "aligned", True)[0].count("-align-queries-with-step=true"), 1)
            # a build without the flag does not run it even if its compose file somehow had it: nothing is added
            self.assertNotIn("-align-queries-with-step=true", stack.align_args(["-x=1"], "aligned", False)[0])

    def test_source_align_default_reads_the_flag_definition(self):
        with tempfile.TemporaryDirectory() as tree:
            self.assertFalse(stack.source_align_default(tree))  # no main.go
            os.makedirs(os.path.join(tree, "cmd", "proxy"))
            main = os.path.join(tree, "cmd", "proxy", "main.go")
            for line, want in (('fs.Bool("align-queries-with-step", true, "Move")', True),
                               ('fs.Bool("align-queries-with-step", false, "Move")', False),
                               ('fs.Bool("exact-parser-series-identity", true, "x")', False)):
                with open(main, "w") as f:
                    f.write("package main\n" + line + "\n")
                self.assertEqual(stack.source_align_default(tree), want, line)

    def test_like_for_like(self):
        self.assertTrue(stack.like_for_like("aligned", "on"))
        self.assertFalse(stack.like_for_like("aligned", "unsupported"))
        self.assertFalse(stack.like_for_like("aligned", "off"))
        self.assertTrue(stack.like_for_like("loki-defaults", "off"))
        self.assertTrue(stack.like_for_like("loki-defaults", "unsupported"))

    def test_start_proxies_records_each_build_s_state_and_gives_each_profile_its_own_files(self):
        started = []

        class P(stack.Proxy):
            def start(self):
                started.append(self)

        specs = [("base", "/bin/base", "/t1", 1000), ("pr", "/bin/pr", "/t2", 1002)]
        proxies = []
        with tempfile.TemporaryDirectory() as out, \
                mock.patch.object(stack, "proxy_command", return_value=(["-backend=x", "-align-queries-with-step=true"], {})), \
                mock.patch.object(stack, "source_align_default", side_effect=lambda tree: tree == "/t2"), \
                mock.patch.object(stack, "Proxy", P):
            stack.start_proxies(specs, out, mock.Mock(vl="http://vl"), "svc", proxies, profile="aligned",
                                supported={"base": False, "pr": True})
            stack.start_proxies(specs, out, mock.Mock(vl="http://vl"), "svc", proxies, profile="loki-defaults",
                                supported={"base": False, "pr": True})
        self.assertEqual([(p.name, p.profile, p.align) for p in proxies],
                         [("base", "aligned", "unsupported"), ("pr", "aligned", "on"),
                          ("base", "loki-defaults", "off"), ("pr", "loki-defaults", "on")])
        by = {(p.name, p.profile): p.args for p in proxies}
        self.assertNotIn("-align-queries-with-step=true", by[("base", "aligned")])
        self.assertIn("-align-queries-with-step=true", by[("pr", "aligned")])
        self.assertFalse(any(a.startswith("-align-queries-with-step") for a in by[("pr", "loki-defaults")]))
        self.assertEqual(len({p.log_path for p in proxies}), 4)


if __name__ == "__main__":
    unittest.main()
