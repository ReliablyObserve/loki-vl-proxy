#!/usr/bin/env python3
"""A fresh, isolated A/B stack: Loki and VictoriaLogs in Docker, proxy builds as host processes.

Used by pr_smoke.py (every pull request) and daily.py (the scheduled run from
main); run either locally to reproduce CI. The stack is a separate compose
project (docker-compose.ab.yml gives it its own container names and ports), so
it can run next to the e2e stack without touching it.

  stack.py up      --project ab-smoke            start Loki + VictoriaLogs
  stack.py seed    --project ab-smoke --seconds 3900 --end <unix>
  stack.py down    --project ab-smoke            remove containers and volumes

The steps, in order:
  1. `up` starts only Loki and VictoriaLogs from test/e2e-compat/docker-compose.yml.
  2. A/B callers build their proxy binaries sequentially with capped compiler
     parallelism and memory, before starting heavy ingestion.
  3. `seed` runs test/e2e-compat/log-generator.py in backfill mode: the live
     generator's data profile, written for a fixed window ending at --end, to
     both backends, triggering periodic Loki flushes after acknowledged stream
     budgets. This is seed pacing, not a memory bound. It then flushes Loki and
     waits until Loki and VictoriaLogs count the same lines in every 10-minute slice of the window
     (Loki reads data older than query_ingesters_within from its store only,
     so an unflushed backfill would look missing on Loki).
  4. Each proxy build runs as a host process with the command line and
     environment of the stack's proxy service (--service) as that build's own
     compose file defines it, rewritten to host ports; flags pointing at
     services this stack does not start are dropped.
"""
import argparse
import atexit
import contextlib
import json
import math
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
BASE_COMPOSE = "test/e2e-compat/docker-compose.yml"
OVERLAY = "bench/ab/docker-compose.ab.yml"
# --loki-uncached: Loki with every query results cache off, a cold reference.
LOKI_UNCACHED_OVERLAY = "bench/ab/docker-compose.ab-loki-uncached.yml"
# The two Loki profiles a proxy build is compared with (README, "Like for like"):
#   aligned        the stack's Loki as test/e2e-compat/loki-local-config.yaml configures it
#                  (align_queries_with_step on, max_cache_freshness_per_query 0s); every proxy build
#                  that supports -align-queries-with-step runs with it on
#   loki-defaults  Loki's own defaults (align off, freshness 10m), through an overlay that changes
#                  neither the shared config nor the e2e stack; proxy builds run with their defaults
#                  (a build whose -align-queries-with-step defaults to on runs aligned: a Loki with
#                  its defaults floors the start to the step in its 1h query splitter too)
PROFILES = ("aligned", "loki-defaults")
LOKI_DEFAULTS_OVERLAY = "bench/ab/docker-compose.ab-loki-defaults.yml"
PROFILE_OVERLAYS = {"aligned": [], "loki-defaults": [LOKI_DEFAULTS_OVERLAY]}
# The proxy flag that moves a metric query_range request onto the step grid, as Loki's frontend does.
ALIGN_FLAG = "-align-queries-with-step"
ALIGN_FLAG_ENABLED = f"{ALIGN_FLAG}=true"
# Adds X-Loki-VL-Backend-Calls to every read answer: the VictoriaLogs calls the request itself started, so the cache
# reuse rows count a request's calls without the proxy's background work (reuse.py). Only builds that know it get it.
CALLS_HEADER_FLAG = "-debug-vl-calls-header"
CALLS_HEADER_ENABLED = f"{CALLS_HEADER_FLAG}=true"
# Loki's series per structured-metadata set (-structured-metadata-series-identity, internal/proxy/metadata_series.go):
# the generator pushes every row to VictoriaLogs through the Loki push API with disable_message_parsing=1, so every
# field VictoriaLogs stores beside a row's stream fields is its structured metadata, the declaration the flag makes.
# The flag is off by default, so the A/B and visual runs compare every build as an operator runs it (like with like).
# A flag-on proof opts in with LVP_AB_SM_SERIES=1: then every build that knows it runs with it in both Loki profiles
# (probe_sm_series_support); a build without it runs as it is.
SM_SERIES_FLAG = "-structured-metadata-series-identity"
SM_SERIES_ENABLED = f"{SM_SERIES_FLAG}=true"
SM_SERIES_OPT_IN = "LVP_AB_SM_SERIES"
GENERATOR = "test/e2e-compat/log-generator.py"
# Data profile of the backfill. Fixed so every run measures the same density:
# about 75 lines/s across the generator's services (the live generator's rate
# on the e2e stack), one batch -- a new set of pod streams -- per 10 s.
HISTORY_MARGIN_S = 2 * 3600  # covers stack startup, seed, both profiles and the CI job timeout
# Seeds of a run, each on a fresh stack, when Loki exits on its own during one or times a push out (Stack.seed_fresh).
SEED_ATTEMPTS = 3
# The generator's exit status when Loki answered a backfill push with its push deadline (a 5xx naming
# DeadlineExceeded): run 48260528393 shard 11, the distributor's push timed out after 5 s while the ingester flushed
# the seed's first checkpoint, Loki running, no restart and no panic.
LOKI_PUSH_DEADLINE_EXIT = 75


def loki_push_deadline(error):
    """A description of a seed failure that is Loki's push deadline (LOKI_PUSH_DEADLINE_EXIT), or ""."""
    if isinstance(error, subprocess.CalledProcessError) and error.returncode == LOKI_PUSH_DEADLINE_EXIT:
        return "a backfill push Loki answered with its push deadline"
    return ""
# Flags the A/B Loki runs with on top of the stack's (configure_history; the shared e2e config is not touched):
# gRPC messages up to 128 MiB between the querier and the frontend, the server limits and the querier's
# query_frontend_grpc_client and query_scheduler_grpc_client (100 MiB by default; Loki refuses to start when the
# older grpc_client_config, -querier.frontend-client.*, is set next to them). A sharded inner result travels in one
# message: B2 1h ending 4 min past the hour (a 56 min split at step 5s) sent 93,196,813 bytes, the 64 MiB server limit
# refused it ("received message larger than max"), the querier retried until the client timed out at 180 s
# (perf-smoke; reproduced on a local stack in both profiles), while the same query ending 28 min past the hour
# answered in 4-5 s. 128 MiB holds that message with room; a larger limit buys nothing measured (B2 24h runs
# Loki out of memory at 8 and 10 GiB with 64 MiB and with 128 MiB alike). The shared config's own limit was raised
# from 8 to 64 MiB for the same reason.
LOKI_GRPC_MSG_BYTES = 128 << 20
LOKI_AB_FLAGS = (
    f"-server.grpc-max-recv-msg-size-bytes={LOKI_GRPC_MSG_BYTES}",
    f"-server.grpc-max-send-msg-size-bytes={LOKI_GRPC_MSG_BYTES}",
    *(f"-querier.{client}.grpc-max-{way}-msg-size={LOKI_GRPC_MSG_BYTES}"
      for client in ("frontend-grpc-client", "scheduler-grpc-client") for way in ("recv", "send")),
)
# Loki recreations of a profile move (Stack.set_profile) when the new process exits on its own.
PROFILE_ATTEMPTS = 3
BACKFILL_BATCH = 60
BACKFILL_INTERVAL = 10
SELECTOR = '{env="production"}'


def seed_slice_ends(start, end, slice_s):
    """Loki-aligned sample timestamps, including a possible partial first slice."""
    return range((start // slice_s + 1) * slice_s, end + 1, slice_s)


def count_query(slice_s):
    """The seed's Loki line count, unique per call.

    Loki's results cache keys on the query string and ignores Cache-Control:
    no-cache on query_range (Loki 3.7.7), so polling one fixed query keeps
    returning the first, partial answer for slices Loki could not see yet. A line
    filter on a string no line contains changes the cache key per poll and not
    the count.
    """
    return f'sum(count_over_time({SELECTOR} != "seed-count-{time.time_ns()}" [{slice_s}s]))'


def log(msg):
    print(f"[stack] {msg}", file=sys.stderr, flush=True)


def http_get(url, timeout=10, headers=None):
    req = urllib.request.Request(url, headers=headers or {})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.status, r.read()


def wait_http(url, deadline_s, what):
    deadline, last = time.time() + deadline_s, None
    while time.time() < deadline:
        try:
            status, _ = http_get(url, timeout=3)
            if status == 200:
                return
        except (urllib.error.URLError, OSError) as e:
            last = e
        time.sleep(1)
    raise RuntimeError(f"{what} not ready at {url}: {last}")


def port_free(port):
    with socket.socket() as s:
        return s.connect_ex(("127.0.0.1", port)) != 0


# What Loki's /config shows for each profile.
PROFILE_SETTINGS = {"aligned": {"align_queries_with_step": True, "max_cache_freshness_per_query": "0s"},
                    "loki-defaults": {"align_queries_with_step": False, "max_cache_freshness_per_query": "10m"}}


def profile_check(profile):
    if profile not in PROFILES:
        raise ValueError(f"unknown Loki profile {profile!r}; one of {', '.join(PROFILES)}")
    return profile


# (top-level section of Loki's /config, key) of each setting the profiles differ in. align_queries_with_step
# also appears under another section, so the section has to be named.
PROFILE_KEYS = {"align_queries_with_step": ("query_range", "align_queries_with_step"),
                "max_cache_freshness_per_query": ("limits_config", "max_cache_freshness_per_query")}


def profile_settings(config_yaml, expected_lookback=None):
    """The settings the profiles differ in, from Loki's /config (YAML text); a missing one is None."""
    sections, current = {}, None
    for line in config_yaml.splitlines():
        if line and not line[0].isspace() and line.rstrip().endswith(":") and not line.startswith("#"):
            current = line.rstrip()[:-1]
        elif current and (m := re.match(r"^  ([A-Za-z0-9_]+):\s+(\S+)\s*$", line)):
            sections.setdefault(current, {}).setdefault(m.group(1), m.group(2))
    out = {}
    if expected_lookback is not None:
        actual = sections.get("ingester", {}).get("query_store_max_look_back_period")
        if actual != expected_lookback:
            raise RuntimeError(f"Loki store lookback: /config says {actual}, expected {expected_lookback}")
    for name, (section, key) in PROFILE_KEYS.items():
        value = sections.get(section, {}).get(key)
        out[name] = {"true": True, "false": False}.get(value, value)
    return out


class Stack:
    def __init__(self, project, loki_port=23101, vl_port=29428, loki_mem=None, vl_mem=None, root=ROOT, overlays=(),
                 no_level_label=False, profile="aligned"):
        self.project, self.loki_port, self.vl_port, self.root = project, loki_port, vl_port, root
        self.no_level_label = no_level_label  # seed rows whose level lives only in the line
        self.alike_keys = False
        self.stream_names = False
        self.before_flush = None  # called by seed() after the last push, before Loki's /flush
        self.history_overlays = {}
        self.history_lookback = {}
        self.extra_overlays = list(overlays)  # further compose files after OVERLAY (relative to root)
        self.profile = profile_check(profile)
        if self.extra_overlays and self.profile != "aligned":
            raise ValueError("--loki-uncached replaces Loki's whole command; it cannot be combined with the "
                             "loki-defaults profile")
        self.env = dict(os.environ, AB_PROJECT=project, AB_LOKI_PORT=str(loki_port), AB_VL_PORT=str(vl_port))
        if loki_mem:
            # GOMEMLIMIT at ~80% of the cgroup limit, as the base stack sets it.
            gib = float(loki_mem.rstrip("gG"))
            self.env.update(AB_LOKI_MEM=loki_mem, AB_LOKI_GOMEMLIMIT=f"{int(gib * 0.8 * 1024)}MiB")
        if vl_mem:
            self.env["AB_VL_MEM"] = vl_mem
        self.loki = f"http://127.0.0.1:{loki_port}"
        self.vl = f"http://127.0.0.1:{vl_port}"
        self.vl_container = f"{project}-victorialogs"
        self.loki_container = f"{project}-loki"
        self.artifact_dir = None
        self.death_watch = None  # the process that records Loki's container events (watch_loki)
        self.death_events = None  # the file it writes

    @property
    def overlays(self):
        """Compose files after OVERLAY: the profile's, then the extra ones."""
        return [*PROFILE_OVERLAYS[self.profile], *self.extra_overlays, *self.history_overlays.get(self.profile, ())]

    def configure_history(self, out, profiles, oldest_age):
        """Override only retention in this A/B project's resolved backend commands, across Loki restarts.

        Loki also gets larger gRPC messages and a store lookback covering the whole fixture. The shared
        e2e config is not touched."""
        days = max(1, math.ceil((oldest_age + HISTORY_MARGIN_S) / 86400))
        original_profile = self.profile
        try:
            for profile in profiles:
                self.profile = profile
                self.history_overlays.pop(profile, None)
                self.history_lookback.pop(profile, None)
                services = json.loads(self.compose("config", "--format", "json", "loki", "victorialogs",
                                                   capture=True))["services"]
                overlay = {}
                for service, flags, duration in (
                    ("loki", ("-store.retention", "-validation.reject-old-samples.max-age"), f"{days * 24}h"),
                    ("victorialogs", ("-retentionPeriod",), f"{days}d"),
                ):
                    command = list(services[service]["command"])
                    for flag in flags:
                        current = next((x for x in command if x.startswith(flag + "=")), None)
                        if current:
                            value = current.split("=", 1)[1]
                            match = re.fullmatch(r"(\d+)([hdw])", value)
                            if match and int(match[1]) * {"h": 3600, "d": 86400, "w": 604800}[match[2]] >= days * 86400:
                                continue
                            command.remove(current)
                        command.append(f"{flag}={duration}")
                    if service == "loki":
                        # Keep the moving ingester/store boundary outside the seeded window, including
                        # the same measurement margin as retention. Check the effective duration on /config.
                        flags_ab = (*LOKI_AB_FLAGS, f"-ingester.query-store-max-look-back-period={days * 24}h")
                        names = {flag.split("=", 1)[0] for flag in flags_ab}
                        command = [x for x in command if x.split("=", 1)[0] not in names] + list(flags_ab)
                    overlay[service] = {"command": command}
                path = os.path.abspath(os.path.join(out, f"fixture-retention-{profile}.json"))
                with open(path, "w") as f:
                    json.dump({"services": overlay}, f, indent=2)
                self.history_overlays[profile] = [path]
                self.history_lookback[profile] = f"{days * 24}h0m0s"
        finally:
            self.profile = original_profile

    def compose(self, *args, capture=False):
        files = [x for f in (BASE_COMPOSE, OVERLAY, *self.overlays) for x in ("-f", f)]
        cmd = ["docker", "compose", "-p", self.project, *files, *args]
        if capture:
            return subprocess.run(cmd, cwd=self.root, env=self.env, check=True, capture_output=True, text=True).stdout
        subprocess.run(cmd, cwd=self.root, env=self.env, check=True)
        return None

    def up(self):
        for port in (self.loki_port, self.vl_port):
            if not port_free(port):
                raise RuntimeError(f"port {port} is already in use; pick another with --loki-port/--vl-port")
        self.watch_loki()
        self.compose("up", "-d", "--no-deps", "loki", "victorialogs")
        wait_http(f"{self.vl}/health", 180, "VictoriaLogs")
        wait_http(f"{self.loki}/ready", 180, "Loki")
        log(f"up: Loki {self.loki}, VictoriaLogs {self.vl} (project {self.project})")

    def down(self):
        self.save_loki_deaths()
        self.compose("down", "-v", "--remove-orphans")

    def watch_loki(self):
        """Record Loki's container events from now until the stack is torn down, across fresh stacks and recreated
        containers: how a process ended is only in them once Docker has restarted it (loki_deaths). Best effort."""
        if self.death_watch is not None and self.death_watch.poll() is None:
            return
        try:
            if self.death_events is None:
                handle, self.death_events = tempfile.mkstemp(prefix="ab-loki-events-", suffix=".jsonl")
                os.close(handle)
            with open(self.death_events, "ab") as target:
                self.death_watch = subprocess.Popen(
                    ["docker", "events", "--since", str(int(time.time())), "--filter", "type=container",
                     "--filter", f"container={self.loki_container}",
                     *(x for e in ("start", "die", "oom", "kill") for x in ("--filter", f"event={e}")),
                     "--format", "{{json .}}"], stdout=target, stderr=subprocess.DEVNULL, env=self.env)
            atexit.register(self.stop_loki_watch)  # also for a caller without teardown: `stack.py up` keeps its stack
        except OSError as error:
            log(f"Loki's container events are not recorded ({error})")

    def loki_deaths(self):
        """How each Loki process that was not asked to stop ended, read from the recorded events by
        test/registry/cmd/containerdeaths: {"recorded": whether the recording still runs, "deaths": [...], "text"}.
        "error" instead of the deaths when they cannot be read; it never raises."""
        if self.death_watch is None:
            return {"recorded": False, "error": "Loki's container events were not recorded"}
        recorded = self.death_watch.poll() is None
        try:
            with open(self.death_events, "rb") as source:
                done = subprocess.run(["go", "run", "./test/registry/cmd/containerdeaths"], cwd=ROOT, stdin=source,
                                      capture_output=True, text=True, check=False, timeout=180)
            if done.returncode:
                raise RuntimeError((done.stdout + done.stderr)[-2048:])
            return {"recorded": recorded, **json.loads(done.stdout)}
        except Exception as error:  # noqa: BLE001 - evidence must not replace the run's own failure
            return {"recorded": recorded, "error": str(error)}

    def save_loki_deaths(self):
        """Write loki-deaths.json for the whole run so far (every run, also one without a death) and log it."""
        if self.death_watch is None or not self.artifact_dir:
            return
        deaths = self.loki_deaths()
        try:
            with open(os.path.join(self.artifact_dir, "loki-deaths.json"), "w") as target:
                json.dump(deaths, target, indent=2)
        except OSError as error:
            log(f"loki-deaths.json not written ({error})")
        log("Loki deaths: " + (deaths.get("error") or deaths["text"] or "none")
            + ("" if deaths["recorded"] else " (the recording ended early)"))

    def stop_loki_watch(self):
        """End the recording and remove its file; loki-deaths.json stays."""
        if self.death_watch is not None:
            self.death_watch.terminate()
            self.death_watch.wait(10)
            os.unlink(self.death_events)
            self.death_watch = self.death_events = None

    def set_profile(self, profile, window=None, timeout=900):
        """Move the stack's Loki to `profile`; the seeded data and VictoriaLogs stay.

        Loki is recreated with the profile's overlay (its results cache is in memory, so the new Loki starts
        with every cache empty) on the same named volume, so the data written by seed() is still there.
        Returns the Loki config values the profile is read back from /config (profile_settings), and with
        window=(start, end) waits until Loki and VictoriaLogs count the same lines again.
        """
        profile = profile_check(profile)
        if profile == self.profile:
            return self.loki_settings()
        if self.extra_overlays:
            raise RuntimeError("--loki-uncached replaces Loki's whole command; it cannot be combined with moving "
                               "the stack between Loki profiles")
        self.profile = profile
        for attempt in range(1, PROFILE_ATTEMPTS + 1):
            # Recreating Loki pushes nothing: a Loki that exited on its own (loki_crash) is recreated again on the
            # same data, at most PROFILE_ATTEMPTS times, and the profile runs only on a process that has not.
            self.compose("up", "-d", "--no-deps", "--force-recreate", "loki")
            try:
                wait_http(f"{self.loki}/ready", 180, "Loki")
                settings = self.loki_settings()
                if settings != PROFILE_SETTINGS[profile]:
                    raise RuntimeError(f"Loki profile {profile}: /config says {settings}, "
                                       f"expected {PROFILE_SETTINGS[profile]}")
                if window:
                    self.wait_equal_counts(window[0], window[1], timeout)
            except Exception as error:  # noqa: BLE001 - only a Loki crash is retried, everything else re-raises
                crash, failure = self.loki_crash(), error
                if not crash or attempt == PROFILE_ATTEMPTS:
                    raise
            else:
                crash = self.loki_crash()
                if not crash:
                    if self.loki_restart_count():
                        failure = RuntimeError(f"Loki restarted without a panic (killed for memory?) after it was "
                                               f"moved to {profile}: the profile would not run on the process "
                                               f"that was checked")
                        self.capture_backends(f"profile-{profile}", "set_profile", failure)
                        raise failure
                    log(f"Loki profile {profile}: {settings}")
                    return settings
                failure = RuntimeError(f"Loki exited on its own after it was moved to {profile} ({crash})")
                if attempt == PROFILE_ATTEMPTS:
                    raise failure
            self.capture_backends(f"profile-{profile}-attempt{attempt}", "set_profile", failure)
            log(f"Loki profile {profile}: attempt {attempt} of {PROFILE_ATTEMPTS}: Loki exited on its own ({crash}); "
                f"recreating it on the same data")
        raise AssertionError("unreachable")

    def loki_settings(self):
        """The two settings that differ between the profiles, as Loki reports them on /config."""
        _, body = http_get(f"{self.loki}/config", timeout=10)
        expected = self.history_lookback.get(self.profile)
        settings = profile_settings(body.decode(), expected)
        if expected is not None:
            log(f"Loki {self.profile} /config confirms ingester store lookback {expected}")
        return settings

    def restart_count(self):
        out = subprocess.check_output(["docker", "inspect", self.vl_container, "--format", "{{.RestartCount}}"], text=True)
        return int(out.strip())

    def loki_restart_count(self):
        """How often Docker restarted this Loki container (restart: unless-stopped). A recreated container
        (set_profile, a fresh stack) starts at 0."""
        out = subprocess.check_output(["docker", "inspect", self.loki_container, "--format", "{{.RestartCount}}"],
                                      text=True, env=self.env, timeout=10)
        return int(out.strip())

    def loki_crash(self):
        """A description of the Loki process panicking during this container's life, or "".

        Loki 3.7.10 can exit with a nil-pointer panic in the pattern ingester's push tee (grafana/loki#23075: whether
        a process holds the nil depends on the order its modules start in), and Docker restarts it; a request in
        flight then fails (the seed's RemoteDisconnected on run 48157592199). Only that is retried, so a restart
        counts only with a "panic:" line in the container's log, which outlives the restart. A process killed for
        memory leaves none (and after the restart Docker's OOMKilled and exit code describe the new process): B2 24h
        killed a Loki capped at 8 and at 10 GiB that way, a stack too small, reported and never retried. "" when
        Docker cannot be asked."""
        try:
            out = subprocess.run(["docker", "inspect", self.loki_container, "--format",
                                  "{{.RestartCount}} {{.State.OOMKilled}} {{.State.Status}} {{.State.ExitCode}}"],
                                 capture_output=True, text=True, check=False, timeout=10, env=self.env).stdout.split()
            restarts, oom, status, code = int(out[0]), out[1] == "true", out[2], out[3]
            if oom or not (restarts or status in ("restarting", "exited", "dead")):
                return ""
            logs = subprocess.run(["docker", "logs", self.loki_container], capture_output=True, text=True,
                                  check=False, timeout=60, env=self.env)
        except (OSError, subprocess.SubprocessError, ValueError, IndexError):
            return ""
        panic = next((line.strip() for line in (logs.stdout + logs.stderr).splitlines() if line.startswith("panic:")), "")
        if not panic:
            return ""
        return f"restarts={restarts} status={status} exit_code={code} {panic[:200]}"

    def loki_reads(self, *args):
        """test/registry/cmd/lokireads: what it finds wrong with this Loki as a reference is an error."""
        done = subprocess.run(["go", "run", "./test/registry/cmd/lokireads", *map(str, args)], cwd=ROOT,
                              stdout=sys.stderr, stderr=subprocess.PIPE, text=True)
        if done.returncode:
            raise RuntimeError(done.stderr.strip())

    def fresh_loki(self, seconds, end, timeout=900):
        """A new Loki process on the seeded data once the seed has left the old one's memory."""
        self.loki_reads("wait", self.loki, timeout)
        self.compose("up", "-d", "--no-deps", "--force-recreate", "loki")
        wait_http(f"{self.loki}/ready", 180, "Loki")
        self.wait_equal_counts(end - seconds, end, timeout)

    def seed_fresh(self, seconds, end, timeout=900, batch=BACKFILL_BATCH, interval=BACKFILL_INTERVAL, attempts=None):
        """seed() on this stack, and on a new one (down -v, up) when Loki crashed during an attempt or answered a push
        with its push deadline (the generator's exit status LOKI_PUSH_DEADLINE_EXIT); the attempt count.

        A Loki that exited mid-seed, or timed a push out, may or may not have stored the push that was in flight, and
        VictoriaLogs keeps a repeated line where Loki may not: a push sent again could leave the two backends unequal.
        So nothing is sent again on the same stack: the whole seed restarts on empty volumes. Any other failure (a
        refused push, counts
        that never agree, a Loki killed without a panic, for memory) ends the run on its first attempt. Each failed attempt keeps its own evidence
        (capture_seed_failure). Takes seed()'s arguments (daily.py passes its own batch and interval)."""
        attempts = attempts or SEED_ATTEMPTS
        for attempt in range(1, attempts + 1):
            self.seed_attempt = attempt
            try:
                self.seed(seconds, end, timeout, batch, interval)
            except Exception as error:  # noqa: BLE001 - only a Loki crash or push deadline is retried
                crash = self.loki_crash() or loki_push_deadline(error)
                if not crash or attempt == attempts:
                    raise
                what = f"failed ({type(error).__name__})"
            else:
                # A Loki that exited after the last push (in the flush or the count wait) and came back may still
                # count every line, but it keeps no write-ahead log: what it held in memory is not proven stored.
                crash = self.loki_crash()
                if not crash:
                    if self.loki_restart_count():
                        error = RuntimeError("Loki restarted during the seed without a panic (killed for memory?): "
                                             "lines it held in memory may be lost")
                        self.capture_seed_failure(error)
                        raise error
                    return attempt
                error = RuntimeError(f"Loki exited on its own during the seed ({crash})")
                self.capture_seed_failure(error)
                if attempt == attempts:
                    raise error
                what = "finished"
            log(f"seed attempt {attempt} of {attempts} {what} and Loki exited on its own ({crash}); "
                f"seeding again on a fresh stack")
            self.down()
            self.up()
        raise AssertionError("unreachable")

    def seed(self, seconds, end, timeout=900, batch=BACKFILL_BATCH, interval=BACKFILL_INTERVAL):
        env = dict(os.environ, LOKI_URL=self.loki, VL_URL=self.vl, LOG_BATCH=str(batch),
                   LOG_BACKFILL_SECONDS=str(seconds), LOG_BACKFILL_INTERVAL=str(interval),
                   LOG_BACKFILL_END=str(end), LOG_BACKFILL_ONLY="1", LOG_BACKFILL_SEED=str(end),
                   LOG_BACKFILL_FLUSH_STREAMS="10000")
        if self.alike_keys:
            env["LOG_BACKFILL_ALIKE_KEYS"] = "1"
        if self.stream_names:
            env["LOG_BACKFILL_STREAM_NAMES"] = "1"
        if self.no_level_label:
            env["LOG_NO_LEVEL_LABEL"] = "1"
        t0 = time.time()
        try:
            subprocess.run([sys.executable, GENERATOR], cwd=self.root, env=env, check=True, stdout=sys.stderr)
            if self.before_flush:
                # Every line is in, the ingesters still hold the newest hours: reads that need them go now
                # (pr_smoke.capture_pre_flush_loki). Best effort: a read that failed is refused where it is used.
                try:
                    self.before_flush()
                except Exception as error:  # noqa: BLE001
                    log(f"reads before the flush failed ({error}); the rows that need them will say so")
            try:
                with urllib.request.urlopen(urllib.request.Request(f"{self.loki}/flush", method="POST"), timeout=60):
                    pass  # the response body is empty; only the status matters
            except (urllib.error.URLError, OSError) as e:
                log(f"Loki /flush failed ({e}); waiting for the counts anyway")
            self.wait_equal_counts(end - seconds, end, timeout)
        except BaseException as error:
            # Capture before the caller's finally tears down containers and
            # volumes. Evidence is best effort and never replaces this error.
            self.capture_seed_failure(error)
            raise
        log(f"seeded {seconds}s ending {end} in {time.time() - t0:.0f}s")

    def capture_seed_failure(self, error):
        """Keep bounded backend evidence of a failed seed attempt in the shard artifact dir: seed-<profile>-*, and
        seed-<profile>-attempt<n>-* for a later attempt of seed_fresh."""
        attempt = getattr(self, "seed_attempt", 1)
        self.capture_backends(f"seed-{self.profile}" + (f"-attempt{attempt}" if attempt > 1 else ""), "seed", error,
                              extra={"attempt": attempt})

    def capture_backends(self, prefix, phase, error=None, extra=None):
        """Bounded backend evidence in the shard artifact dir: <prefix>-backends.json (each container's state, its
        restart count and whether it was OOM-killed) and <prefix>-<backend>.log (the log tail). Best effort: it
        never raises, so it cannot replace the failure it documents."""
        if not self.artifact_dir:
            return
        out = self.artifact_dir
        what = type(error).__name__ if error is not None else "evidence"
        try:
            os.makedirs(out, exist_ok=True)
            evidence = {"phase": phase, "profile": self.profile, **(extra or {}),
                        "error_type": type(error).__name__ if error is not None else None,
                        "error": str(error) if error is not None else None, "backends": {}}
            state_format = ('{"status":{{json .State.Status}},"oom_killed":{{.State.OOMKilled}},'
                            '"exit_code":{{.State.ExitCode}},"error":{{json .State.Error}},'
                            '"started_at":{{json .State.StartedAt}},"finished_at":{{json .State.FinishedAt}},'
                            '"restart_count":{{.RestartCount}},"image":{{json .Config.Image}},'
                            '"memory_limit_bytes":{{.HostConfig.Memory}}}')
            for backend, container in (("loki", self.loki_container), ("victorialogs", self.vl_container)):
                row = {"container": container}
                evidence["backends"][backend] = row
                try:
                    result = subprocess.run(["docker", "inspect", "--format", state_format, container],
                                            capture_output=True, text=True, check=False, timeout=10, env=self.env)
                    if result.returncode:
                        row["inspect_error"] = result.stderr[-2048:]
                    else:
                        row["state"] = json.loads(result.stdout)
                except Exception as inspect_error:  # diagnostics must not mask the original failure
                    row["inspect_error"] = str(inspect_error)
                if backend == "loki" and self.death_watch is not None:
                    row["process_deaths"] = self.loki_deaths()  # `state` describes the process running now
                name = f"{prefix}-{backend}.log"
                row["log_file"] = name
                try:
                    path = os.path.join(out, name)
                    # Stream to disk rather than buffering backend logs while
                    # diagnosing possible memory pressure. Keep only the tail:
                    # enough lines for a crash's stack trace and the restart after it.
                    with open(path, "wb") as target:
                        result = subprocess.run(["docker", "logs", "--timestamps", "--tail", "1000", container],
                                                stdout=target, stderr=subprocess.STDOUT, check=False, timeout=10,
                                                env=self.env)
                    row["log_exit"] = result.returncode
                    if os.path.getsize(path) > 256 << 10:
                        with open(path, "rb") as source:
                            source.seek(-(256 << 10), os.SEEK_END)
                            tail = source.read(256 << 10)
                        with open(path, "wb") as target:
                            target.write(tail)
                        row["log_truncated"] = True
                except Exception as log_error:  # keep collecting the other backend
                    row["log_error"] = str(log_error)
            with open(os.path.join(out, f"{prefix}-backends.json"), "w") as target:
                json.dump(evidence, target, indent=2)
            log(f"{phase} diagnostics: {prefix}-backends.json and backend log tails")
        except Exception as capture_error:
            log(f"{phase} diagnostics failed ({capture_error}); preserving original {what}")

    def counts(self, start, end, slice_s):
        """Lines per slice (T-slice, T] on each backend, for every step-aligned T in (start, end].

        Loki aligns query_range to the step, so the slices sit on multiples of
        slice_s; the part of the window outside them is covered by the
        per-shape result parity check of the run itself.
        """
        ends = seed_slice_ends(start, end, slice_s)
        first, last = ends.start, end // slice_s * slice_s
        q = count_query(slice_s)
        params = urllib.parse.urlencode({"query": q, "start": first, "end": last, "step": slice_s})
        _, body = http_get(f"{self.loki}/loki/api/v1/query_range?{params}", timeout=120,
                           headers={"X-Scope-OrgID": "0"})
        loki = {}
        for series in json.loads(body)["data"]["result"]:
            for ts, v in series["values"]:
                loki[int(float(ts))] = int(float(v))
        vl = {}
        for t in ends:
            # Nanosecond digits: LogsQL rounds a time range end up to the
            # precision it is written in, so "07:00:00Z" would include 07:00:00.5.
            lo, hi = (time.strftime("%Y-%m-%dT%H:%M:%S.000000000Z", time.gmtime(x)) for x in (t - slice_s, t))
            query = f'{SELECTOR} _time:({lo}, {hi}] | stats count() c'
            _, body = http_get(f"{self.vl}/select/logsql/query?" + urllib.parse.urlencode({"query": query}), timeout=120)
            line = body.decode().strip().splitlines()
            vl[t] = int(json.loads(line[0])["c"]) if line else 0
        return loki, vl

    def wait_equal_counts(self, start, end, timeout, slice_s=600):
        deadline, last = time.time() + timeout, None
        while time.time() < deadline:
            try:
                loki, vl = self.counts(start, end, slice_s)
            except (urllib.error.URLError, OSError, ValueError, KeyError) as e:
                last = f"count query failed: {e}"
            else:
                # The generator writes production logs throughout each full
                # slice. Two empty backends can agree on a missing seed tail.
                missing = [t for t in seed_slice_ends(start, end, slice_s)
                           if t - slice_s >= start and not vl.get(t)]
                diff = {t: (loki.get(t, 0), n) for t, n in vl.items() if loki.get(t, 0) != n}
                if missing:
                    last = f"{len(missing)} full seed slices empty or missing, first ending at {missing[0]}"
                elif diff:
                    last = f"{len(diff)} of {len(vl)} slices differ (loki, vl): " + ", ".join(
                        f"{t}={a}/{b}" for t, (a, b) in sorted(diff.items())[:4])
                elif sum(vl.values()) > 0:
                    log(f"Loki and VictoriaLogs agree: {sum(vl.values())} lines in {len(vl)} slices")
                    return
                else:
                    last = "no production lines in the measured seed window"
            time.sleep(10)
        raise RuntimeError(f"Loki and VictoriaLogs did not converge in {timeout}s: {last}")


def proxy_command(compose_root, service, listen_port, backend, work_dir):
    """The command line and environment of `service` in compose_root's stack, rewritten for a host process."""
    out = subprocess.run(["docker", "compose", "-f", BASE_COMPOSE, "config", "--format", "json"], cwd=compose_root,
                         check=True, capture_output=True, text=True).stdout
    services = json.loads(out)["services"]
    svc = services[service]
    others = [name for name in services if name != "victorialogs"]
    args = []
    for arg in svc.get("command") or []:
        name, _, value = arg.partition("=")
        if name == "-listen":
            continue
        if name == "-backend":
            value = backend
        elif any(f"//{other}:" in value or value.startswith(f"{other}:") for other in others):
            continue  # vmalert, peers: services this stack does not start
        elif value.startswith("/cache/"):
            value = os.path.join(work_dir, os.path.basename(value))
        args.append(f"{name}={value}" if value or "=" in arg else name)
    args += [f"-listen=127.0.0.1:{listen_port}", f"-admin-listen=127.0.0.1:{listen_port + 1}"]
    env = {k: str(v) for k, v in (svc.get("environment") or {}).items()}
    return args, env


def build(ref, out, root=ROOT):
    """Build ./cmd/proxy at a git ref (or the working tree when ref is None) into `out`.

    Returns the tree it built from; a worktree it created is removed again
    when the build fails.
    """
    command = ["go", "build", "-p=1", "-o", out, "./cmd/proxy"]
    env = dict(os.environ, GOMAXPROCS="2", GOMEMLIMIT="3GiB")
    if ref is None:
        subprocess.run(command, cwd=root, env=env, check=True)
        return root
    tree = tempfile.mkdtemp(prefix="ab-tree-")
    try:
        subprocess.run(["git", "worktree", "add", "--detach", "--force", tree, ref], cwd=root, check=True,
                       stdout=subprocess.DEVNULL)
        subprocess.run(command, cwd=tree, env=env, check=True)
    except BaseException:
        remove_tree(tree, root)
        raise
    return tree


def remove_tree(tree, root=ROOT):
    if tree and tree != root:
        subprocess.run(["git", "worktree", "remove", "--force", tree], cwd=root, check=False)
        shutil.rmtree(tree, ignore_errors=True)


def build_and_seed(st, builds, seed_args):
    """Finish capped builds before heavy ingest; returns {name: tree}.

    The seed, time window, density and backend limits are unchanged. A failed
    build never starts ingest. Completed trees remain available for teardown.
    The seed is seed_fresh's: st.seed_attempts holds how many it took.
    """
    if builds:
        st.artifact_dir = os.path.dirname(os.path.abspath(builds[0][2]))
    trees = {}
    try:
        for name, ref, out in builds:
            trees[name] = build(ref, out)
        st.seed_attempts = st.seed_fresh(*seed_args)
    except BaseException as e:
        e.trees = trees
        raise
    return trees


def probe_flag_support(binary, flag, timeout=20):
    """Whether a proxy build knows a flag (given as "-name=value").

    An unknown flag makes the process exit, so a build is asked before it is given the flag: with the flag and
    -help, a build that knows it stops at -help ("flag: help requested") and one that does not stops at the flag
    ("flag provided but not defined"). Only the first answer counts as support; anything else (a timeout, other
    output) is "unsupported", which marks the build's aligned-profile rows not like-for-like instead of
    guessing. The exit status is not read: -help exits 1.
    """
    try:
        out = subprocess.run([binary, flag, "-help"], capture_output=True, text=True, timeout=timeout,
                             stdin=subprocess.DEVNULL)
    except (subprocess.SubprocessError, OSError):
        return False
    text = out.stdout + out.stderr
    return "help requested" in text and "provided but not defined" not in text


def probe_align_support(binary, timeout=20):
    """Whether a proxy build knows -align-queries-with-step (probe_flag_support)."""
    return probe_flag_support(binary, ALIGN_FLAG_ENABLED, timeout)


def probe_calls_header_support(binary, timeout=20):
    """Whether a proxy build knows -debug-vl-calls-header (probe_flag_support)."""
    return probe_flag_support(binary, CALLS_HEADER_ENABLED, timeout)


def probe_sm_series_support(binary, timeout=20):
    """Whether a proxy build knows -structured-metadata-series-identity (probe_flag_support)."""
    return probe_flag_support(binary, SM_SERIES_ENABLED, timeout)


def source_align_default(tree):
    """Whether the proxy built from `tree` defaults to -align-queries-with-step=true (cmd/proxy/main.go).

    The binary cannot say: its -help output is discarded. False when the tree has no such flag or the file
    cannot be read; the probe (probe_align_support) still decides whether the flag exists at all.
    """
    try:
        with open(os.path.join(tree, "cmd", "proxy", "main.go")) as f:
            source = f.read()
    except OSError:
        return False
    return re.search(r'fs\.Bool\("' + ALIGN_FLAG.lstrip("-") + r'",\s*true\b', source) is not None


def align_args(args, profile, supported, default_on=False):
    """(args, state): a proxy's command line with -align-queries-with-step set for the Loki profile.

    The build's own stack file may already carry the flag (the e2e stack's proxies run with it), so any
    occurrence is removed first and the profile decides:
      aligned        "on"           the flag is added   (the stack's Loki aligns queries with the step)
                     "unsupported"  the build has no such flag; nothing is added. The build does not do what
                                    the stack's Loki does, so its aligned rows are not like-for-like
      loki-defaults  "on" / "off"   no flag: the build's default (default_on, source_align_default). A Loki
                                    with its defaults evaluates on the step grid too: its metric splitter
                                    (split_queries_by_interval 1h) floors the start
    """
    profile_check(profile)
    rest = [a for a in args if a.partition("=")[0] != ALIGN_FLAG]
    if profile == "loki-defaults":
        return rest, ("on" if supported and default_on else "off")
    return (rest + [ALIGN_FLAG_ENABLED], "on") if supported else (rest, "unsupported")


def like_for_like(profile, align_state):
    """A proxy build is compared with the Loki profile only when it ran the matching setting."""
    return profile_check(profile) != "aligned" or align_state == "on"


def start_proxies(specs, out, st, service, proxies, profile="aligned", supported=None, calls_header=None, sm_series=None,
                  query_plan_lowering=None):
    """Start (name, binary, tree, port) builds with their tree's stack flags for `profile`; appends to `proxies` first.

    supported maps a build's name to whether its binary knows -align-queries-with-step (probe_align_support);
    each started Proxy records its `align` state (align_args). Each profile has its own work directory and log.
    calls_header maps a build's name to whether to start it with -debug-vl-calls-header (the caller asks
    probe_calls_header_support first: an unknown flag makes the process exit), so each of its answers carries the
    request's own VictoriaLogs call count; a build not listed, or all of them when it is not given, runs without
    it and is counted by the process-wide metrics. The PR and daily runs opt in. Each Proxy records what it got. sm_series maps a build's name to whether it runs with
    -structured-metadata-series-identity (SM_SERIES_FLAG, both profiles); when not given, no build does unless
    LVP_AB_SM_SERIES=1 opts in, and then every build that knows it does (probe_sm_series_support). Each Proxy records
    whether it did.
    """
    supported = supported if supported is not None else {name: probe_align_support(binary) for name, binary, _, _ in specs}
    calls_header = calls_header or {}
    if sm_series is None:
        opted_in = os.environ.get(SM_SERIES_OPT_IN) == "1"
        sm_series = {name: opted_in and probe_sm_series_support(binary) for name, binary, _, _ in specs}
    for name, binary, tree, port in specs:
        work = os.path.join(out, f"work-{name}-{profile}")
        os.makedirs(work, exist_ok=True)
        cmd, env = proxy_command(tree, service, port, st.vl, work)
        cmd, state = align_args(cmd, profile, supported[name], source_align_default(tree))
        if query_plan_lowering is not None:
            flag = "-query-plan-lowering"
            cmd = [a for a in cmd if a.partition("=")[0] != flag] + [f"{flag}={str(query_plan_lowering).lower()}"]
        if calls_header.get(name):
            cmd = [a for a in cmd if a.partition("=")[0] != CALLS_HEADER_FLAG] + [CALLS_HEADER_ENABLED]
        if sm_series.get(name):
            cmd = [a for a in cmd if a.partition("=")[0] != SM_SERIES_FLAG] + [SM_SERIES_ENABLED]
        proxy = Proxy(name, binary, cmd, env, port, out, profile, state)
        proxy.calls_header = bool(calls_header.get(name))
        proxy.sm_series = bool(sm_series.get(name))
        proxies.append(proxy)  # before start(): a start that fails is still stopped
        proxy.start()


def teardown(proxies, trees, st, keep_stack=False):
    """Stop everything; one failing step never skips the others."""
    steps = [(p.stop, ()) for p in proxies] + [(remove_tree, (t,)) for t in trees]
    steps.append((st.save_loki_deaths if keep_stack else st.down, ()))
    steps.append((st.stop_loki_watch, ()))
    for fn, args in steps:
        try:
            fn(*args)
        except Exception as e:  # noqa: BLE001 - cleanup must go on
            log(f"cleanup step {getattr(fn, '__name__', fn)} failed: {e}")


def logs_quiet(paths, quiet=2.0, cap=20.0, poll=0.25):
    """Wait until none of the log files has grown for `quiet` seconds, at most `cap` seconds; whether they went
    quiet. Every upstream request a build makes is logged, so a quiet log means no background work is running."""
    def size(path):
        try:
            return os.path.getsize(path)
        except OSError:
            return 0

    deadline, sizes, since = time.time() + cap, [size(p) for p in paths], time.time()
    while time.time() < deadline:
        time.sleep(poll)
        now = [size(p) for p in paths]
        if now != sizes:
            sizes, since = now, time.time()
        elif time.time() - since >= quiet:
            return True
    return False


class Proxy:
    """One proxy build as a host process on a port proven to be its own."""

    def __init__(self, name, binary, args, env, port, log_dir, profile="aligned", align="off"):
        self.name, self.binary, self.args, self.env, self.port = name, binary, args, env, port
        self.profile, self.align = profile, align  # the Loki profile it runs for, and align_args' state
        self.calls_header = False  # started with -debug-vl-calls-header (start_proxies)
        self.sm_series = False  # started with -structured-metadata-series-identity (start_proxies)
        self.log_path = os.path.join(log_dir, f"proxy-{name}-{profile}.log")
        self.proc = None
        self.url = f"http://127.0.0.1:{port}"

    def start(self):
        for p in (self.port, self.port + 1):
            if not port_free(p):
                raise RuntimeError(f"port {p} for '{self.name}' is taken: a stale process would answer for this build")
        with open(self.log_path, "w") as logf:
            self.proc = subprocess.Popen([self.binary, *self.args], env=dict(os.environ, **self.env),
                                         stdout=logf, stderr=subprocess.STDOUT, start_new_session=True)
        deadline, last_error = time.time() + 90, None
        while time.time() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"proxy '{self.name}' exited with {self.proc.returncode}; see {self.log_path}")
            try:
                status, _ = http_get(f"{self.url}/ready", timeout=3)
                if status == 200:
                    log(f"proxy {self.name} ready on {self.url} (pid {self.proc.pid})")
                    return
                last_error = f"/ready answered {status}"
            except (urllib.error.URLError, OSError) as e:
                last_error = e  # still starting (label index warm-up, backend probe); retry until the deadline
            time.sleep(1)
        self.stop()
        raise RuntimeError(f"proxy '{self.name}' not ready in 90s (last: {last_error}); see {self.log_path}")

    def alive(self):
        return self.proc is not None and self.proc.poll() is None

    def flush_target(self):
        """(URL, admin token) of this build's /admin/cache/flush: the main listener when the stack file gives
        the proxy an admin token (admin endpoints ride the main listener then), else the admin listener."""
        token = next((a.partition("=")[2] for a in self.args if a.startswith("-server.admin-auth-token=")), "")
        return f"{self.url if token.strip() else f'http://127.0.0.1:{self.port + 1}'}/admin/cache/flush", token

    def log_size(self):
        try:
            return os.path.getsize(self.log_path)
        except OSError:
            return 0

    def wait_quiet(self, quiet=2.0, cap=20.0, poll=0.25):
        """Wait until the log has not grown for `quiet` seconds (every upstream request is logged), at most `cap`
        seconds: the build's background work (window warming, label refreshes) is not running next to the
        request that follows. Returns whether it went quiet."""
        return logs_quiet([self.log_path], quiet, cap, poll)

    def stop(self):
        if not self.alive():
            return
        # The process can exit between the alive() check and a signal; that
        # ProcessLookupError means it is already stopped, which is the goal.
        with contextlib.suppress(ProcessLookupError):
            os.killpg(self.proc.pid, signal.SIGTERM)
            try:
                self.proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                log(f"proxy {self.name} ignored SIGTERM for 20s; killing it")
                os.killpg(self.proc.pid, signal.SIGKILL)


def stack_args(ap, profile=True):
    ap.add_argument("--project", default="ab-smoke", help="compose project and container-name prefix")
    ap.add_argument("--loki-port", type=int, default=23101)
    ap.add_argument("--vl-port", type=int, default=29428)
    ap.add_argument("--loki-mem", default="", help="Loki memory limit, e.g. 4g (default: the base stack's)")
    ap.add_argument("--vl-mem", default="", help="VictoriaLogs memory limit (default: the base stack's)")
    ap.add_argument("--loki-uncached", action="store_true",
                    help="start Loki with every query results cache off (docker-compose.ab-loki-uncached.yml), so its "
                         "first request of a window is computed, as a cold reference for the proxies' run 0")
    ap.add_argument("--no-level-label", action="store_true",
                    help="seed rows with no stored level (the level only in the line), for the detected_level routes")
    if profile:  # pr_smoke.py and daily.py choose their profiles with --profiles and move the stack between them
        ap.add_argument("--profile", choices=PROFILES, default="aligned",
                        help="Loki profile the stack starts in: aligned = the stack's Loki as configured, "
                             "loki-defaults = Loki's own defaults for align_queries_with_step and "
                             "max_cache_freshness_per_query (docker-compose.ab-loki-defaults.yml)")


def stack_from(args):
    return Stack(args.project, args.loki_port, args.vl_port, args.loki_mem or None, args.vl_mem or None,
                 overlays=[LOKI_UNCACHED_OVERLAY] if getattr(args, "loki_uncached", False) else [],
                 no_level_label=args.no_level_label, profile=getattr(args, "profile", "aligned"))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    for name in ("up", "down", "seed"):
        stack_args(sub.add_parser(name))
    seed = sub.choices["seed"]
    seed.add_argument("--seconds", type=int, required=True)
    seed.add_argument("--end", type=int, default=0, help="unix seconds; default now, floored to the minute")
    seed.add_argument("--timeout", type=int, default=900)
    args = ap.parse_args()
    stack = stack_from(args)
    if args.cmd == "up":
        stack.up()
    elif args.cmd == "down":
        stack.down()
    else:
        stack.seed(args.seconds, args.end or int(time.time()) // 60 * 60, args.timeout)


if __name__ == "__main__":
    main()
