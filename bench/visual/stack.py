#!/usr/bin/env python3
"""Isolated visual-proof stack: Loki + VictoriaLogs (Docker), two proxy builds
(host processes) and a Grafana (Docker) with three datasources.

  stack.py up   --out OUT [--main-ref origin/main] [--pr-ref WORKTREE] [--hours 24]
  stack.py down --out OUT
  stack.py live-start|live-stop --out OUT   mirrored live generator (Live tail)

Datasources provisioned in Grafana (fixed uids, so specs never resolve names):
  vp-main  "Loki (via VL proxy main)"  proxy built from --main-ref
  vp-pr    "Loki (via VL proxy)"       proxy built from the working tree (the PR)
  vp-loki  "Loki (direct)"             Loki, the reference
The last two carry the names of the e2e stack's datasources, so the e2e-ui
specs also run against this stack.

Data is seeded once with a fixed end (state.json: end) and no live generator
runs, so every datasource answers the same, static window. VictoriaLogs gets
--hours of history; Loki gets only --loki-hours (it stalls on long backfills).
Stack helpers come from bench/ab/stack.py; the proxies run with the flags of
the e2e `loki-vl-proxy-patterns-autodetect` service (Loki-compatible labels, patterns on).
"""
import argparse
import concurrent.futures
import http.server
import threading
import json
import os
import re
import importlib.util
import subprocess
import sys
import time
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
_spec = importlib.util.spec_from_file_location("ab_stack", os.path.join(HERE, "..", "ab", "stack.py"))
ab = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ab)
sys.path.insert(0, HERE)
from vio import dump_json, load_json, write_text  # noqa: E402

# The profile of the datasource Logs Drilldown opens by default in the e2e stack.
SERVICE = "loki-vl-proxy-patterns-autodetect"
# Loki keeps the flushed seed in its ingesters too (see the file).
LOKI_OVERLAY = "bench/visual/docker-compose.visual.yml"
PROXY_TRIES = 3
PORTS = dict(loki=33101, vl=33428, main=33200, pr=33202, grafana=33002)


def stack(project, overlays=(), no_level_label=False):
    """overlays: further compose files after LOKI_OVERLAY (bench/parity raises Loki's gRPC message limits);
    no_level_label: seed rows whose level is only in the line (the generator's LOG_NO_LEVEL_LABEL)."""
    return ab.Stack(project, PORTS["loki"], PORTS["vl"], overlays=[LOKI_OVERLAY, *overlays], no_level_label=no_level_label)


def grafana_host_network():
    """Linux Docker (CI) reaches the host-only listeners through the host network; Docker Desktop
    publishes a port and reaches the host as host.docker.internal."""
    return sys.platform.startswith("linux")


def sh(*a, **kw):
    return subprocess.run(a, check=kw.pop("check", True), **kw)


def plugins_and_image(tree):
    out = subprocess.run(["docker", "compose", "-f", ab.BASE_COMPOSE, "config", "--format", "json"], cwd=tree,
                         check=True, capture_output=True, text=True).stdout
    g = json.loads(out)["services"]["grafana"]
    env = g["environment"]
    env = env if isinstance(env, dict) else dict(e.split("=", 1) for e in env)
    return g["image"], env["GF_PLUGINS_PREINSTALL"], env.get("GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS", "")


def datasources(host=None):
    host = host or ("127.0.0.1" if grafana_host_network() else "host.docker.internal")
    def ds(name, uid, port):
        return (f"  - name: {name}\n    uid: {uid}\n    type: loki\n    access: proxy\n    url: http://{host}:{port}\n"
                "    jsonData:\n      httpHeaderName1: X-Scope-OrgID\n      maxLines: 1000\n      timeout: 300\n"
                "    secureJsonData:\n      httpHeaderValue1: \"0\"\n")
    return ("apiVersion: 1\ndatasources:\n" + ds("Loki (via VL proxy main)", "vp-main", PORTS["main"])
            + ds("Loki (via VL proxy)", "vp-pr", PORTS["pr"]) + ds("Loki (direct)", "vp-loki", PORTS["loki"]))


class Sink(http.server.BaseHTTPRequestHandler):
    """Stands in for Loki: 200 for everything, so the generator's Loki pushes go nowhere."""

    def _ok(self):
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def do_GET(self):
        self._ok()

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self._ok()

    def log_message(self, *a):
        pass


def seed_vl_only(st, start, end, out):
    """History before the Loki window: VictoriaLogs only (Loki pushes go to a sink)."""
    sink = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Sink)
    threading.Thread(target=sink.serve_forever, daemon=True).start()
    env = dict(os.environ, LOKI_URL=f"http://127.0.0.1:{sink.server_address[1]}", VL_URL=st.vl, LOG_BATCH=str(ab.BACKFILL_BATCH),
               LOG_BACKFILL_SECONDS=str(end - start), LOG_BACKFILL_INTERVAL=str(ab.BACKFILL_INTERVAL),
               LOG_BACKFILL_END=str(end), LOG_BACKFILL_ONLY="1", LOG_BACKFILL_SEED=f"{end}-old")
    if st.no_level_label:
        env["LOG_NO_LEVEL_LABEL"] = "1"
    with open(os.path.join(out, "seed-vl-only.log"), "w") as f:
        sh(sys.executable, ab.GENERATOR, cwd=ab.ROOT, env=env, stdout=f, stderr=subprocess.STDOUT)
    sink.shutdown()


def seed_unknown_level_fixture(st, end):
    """Mirror plain lines with no severity so the unknown-level metric has a real visual discriminator."""
    labels = {"service_name": "visual-detected-level", "app": "visual-detected-level",
              "env": "production", "pod": "visual-detected-level-1"}
    values = [[str((end - 3600 + i * 30) * 1_000_000_000 + 500_000_000),
               f"ordinary visual sample {i}"] for i in range(119)]
    payload = json.dumps({"streams": [{"stream": labels, "values": values}]}).encode()
    for url in (f"{st.loki}/loki/api/v1/push",
                f"{st.vl}/insert/loki/api/v1/push?disable_message_parsing=1"):
        req = urllib.request.Request(url, data=payload,
                                     headers={"Content-Type": "application/json", "X-Scope-OrgID": "0"})
        with urllib.request.urlopen(req, timeout=60):
            pass


def seed_keep_metadata_fixture(st, end):
    """Mirror one OTel-style metadata field under Loki and VL's stored names."""
    app = "visual-keep-metadata"
    at = end - 300
    line = "metadata keep visual sample"
    loki = json.dumps({"streams": [{"stream": {"app": app}, "values": [
        [str(at * 1_000_000_000 + 500_000_000), line,
         {"deployment_environment": "production"}],
    ]}]}).encode()
    vl = json.dumps({"_time": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(at)) + ".5Z",
                     "_msg": line, "app": app, "deployment.environment": "production"}).encode()
    for url, payload, content_type in (
        (f"{st.loki}/loki/api/v1/push", loki, "application/json"),
        (f"{st.vl}/insert/jsonline?_stream_fields=app", vl, "application/stream+json"),
    ):
        req = urllib.request.Request(url, data=payload,
                                     headers={"Content-Type": content_type, "X-Scope-OrgID": "0"})
        with urllib.request.urlopen(req, timeout=60):
            pass


def seed_detected_level_stage_fixture(st, end):
    """Keep the drop-level and stream-label presence fixes visible in Grafana."""
    app = "visual-detected-level-stage"
    at = end - 240
    ts = str(at * 1_000_000_000 + 500_000_000)
    loki = json.dumps({"streams": [
        {"stream": {"app": app, "case": "sm-level"},
         "values": [[ts, "stage metadata level sample", {"level": "Warning"}]]},
        {"stream": {"app": app, "case": "label-detected-level", "detected_level": "warn"},
         "values": [[ts, "stage stream level sample"]]},
    ]}).encode()
    vl_metadata = json.dumps({"_time": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(at)) + ".5Z",
                              "_msg": "stage metadata level sample", "app": app,
                              "case": "sm-level", "level": "Warning"}).encode()
    vl_stream = json.dumps({"streams": [{"stream": {"app": app, "case": "label-detected-level",
                                                    "detected_level": "warn"},
                                        "values": [[ts, "stage stream level sample"]]}]}).encode()
    for url, payload, content_type in (
        (f"{st.loki}/loki/api/v1/push", loki, "application/json"),
        (f"{st.vl}/insert/jsonline?_stream_fields=app,case", vl_metadata, "application/stream+json"),
        (f"{st.vl}/insert/loki/api/v1/push?disable_message_parsing=1", vl_stream, "application/json"),
    ):
        req = urllib.request.Request(url, data=payload,
                                     headers={"Content-Type": content_type, "X-Scope-OrgID": "0"})
        with urllib.request.urlopen(req, timeout=60):
            pass


def seed_bare_json_metric_fixture(st, end):
    """Mirror JSON body fields that VictoriaLogs also extracts at ingestion."""
    app = "visual-bare-json-metric"
    values = []
    rows = []
    for offset, level, method, duration in ((240, "debug", "GET", 12), (180, "error", "POST", 13)):
        at = end - offset
        line = json.dumps({"level": level, "method": method, "duration_ms": duration})
        values.append([str(at * 1_000_000_000 + 500_000_000), line])
        rows.append(json.dumps({"_time": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(at)) + ".5Z",
                                "_msg": line, "app": app, "level": "info", "method": method,
                                "duration_ms": duration}))
    loki = json.dumps({"streams": [{"stream": {"app": app, "level": "info"}, "values": values}]}).encode()
    for url, payload, content_type in (
        (f"{st.loki}/loki/api/v1/push", loki, "application/json"),
        (f"{st.vl}/insert/jsonline?_stream_fields=app,level", "\n".join(rows).encode(),
         "application/stream+json"),
    ):
        req = urllib.request.Request(url, data=payload,
                                     headers={"Content-Type": content_type, "X-Scope-OrgID": "0"})
        with urllib.request.urlopen(req, timeout=60):
            pass


def seed_extraction_list_fixture(st, end):
    """Preserve source lines while VL separately stores an unlisted level field."""
    app = "visual-extraction-list"
    values = []
    rows = []
    for index, (case, line) in enumerate((("json", '{"msg":"hello","level":"info"}'),
                                          ("logfmt", "op=read level=info"))):
        at = end - 240 + index
        stamp = str(at * 1_000_000_000 + 500_000_000)
        values.append({"stream": {"app": app, "case": case}, "values": [[stamp, line]]})
        rows.append(json.dumps({"_time": time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(at)) + ".5Z",
                                "_msg": line, "app": app, "case": case, "level": "info"}))
    for url, payload, content_type in (
        (f"{st.loki}/loki/api/v1/push", json.dumps({"streams": values}).encode(), "application/json"),
        (f"{st.vl}/insert/jsonline?_stream_fields=app,case", "\n".join(rows).encode(),
         "application/stream+json"),
    ):
        req = urllib.request.Request(url, data=payload,
                                     headers={"Content-Type": content_type, "X-Scope-OrgID": "0"})
        with urllib.request.urlopen(req, timeout=60):
            pass


def seed_field_sample_fixture(st, end):
    """Older metadata is outside the latest sample and the JSON key stays in the line."""
    service = "visual-fields-sample"
    values = []
    for index in range(130):
        stamp = str((end - 300 + index) * 1_000_000_000)
        line = json.dumps({"sampled": "keep", "outcome": "success" if index % 2 else "retry"})
        row = [stamp, line]
        if index < 30:
            row.append({"historical_only": "old"})
        values.append(row)
    labels = {"service_name": service, "app": service}
    payload = json.dumps({"streams": [{"stream": labels, "values": values}]}).encode()
    for url in (f"{st.loki}/loki/api/v1/push",
                f"{st.vl}/insert/loki/api/v1/push?disable_message_parsing=1"):
        request = urllib.request.Request(url, data=payload,
                                         headers={"Content-Type": "application/json", "X-Scope-OrgID": "0"})
        with urllib.request.urlopen(request, timeout=60):
            pass


def seed_stream_names_fixture(st, end):
    """Push one stream whose label names carry runs and edges of underscores to both backends: Loki keeps a stream label
    under the name it was pushed with (semantics/stream-label-names-renamed). Outside the Drilldown landing page's 15m
    window and the production selectors, like the other small fixtures: inside it the page ranks the services of the
    window again, and the tiny fixtures at its margin tie in Loki's whole-kilobyte volume and fall differently there
    than in VictoriaLogs. The one thing Loki shows there that the proxy does not is the label list of that window: Loki
    lists the labels of a window of at least a few hours, so the landing page at 15m has 25 labels in Loki and 17 in
    the proxy, on main as on this branch. The dotted padding keeps its volume above the tiny fixtures on both sides
    (Loki counts volume in whole kilobytes, so a tiny service ties at 0 there and VictoriaLogs ranks it higher): the
    landing page then picks the same services through the proxy and Loki (see seed_packed_unpack_fixture). It is not
    blank: Loki keeps the trailing blanks of a mined pattern."""
    service = "slname-visual"
    labels = {"service_name": service, "job": service, "a__b": "v-a__b", "a_": "v-a_", "__x": "v-__x",
              "_x": "v-_x", "a_b": "v-a_b", "Ab__C": "v-Ab__C"}
    values = [[str((end - 1500 + i * 20) * 1_000_000_000 + 500_000_000), f"stream names line {i} " + "." * 600]
              for i in range(30)]
    push_plain_fixture(st, labels, values)


def seed_regexp_exact_fixture(st, end):
    """Mirror the short-window matrix witnesses; the generator supplies separate real-volume range evidence."""
    app = "matrix-regexp-exact"
    lines = ("error", "errors", "error!", "an error", "xerror", "error_x",
             "xtimeoutx", "timeouttimeoutx", "xtimeout\nx", "timeouttimeout\nx", "x\n", "xy",
             "z" * 9000, "z" * 8999 + "\n")
    values = [[str((end - 240 + i) * 1_000_000_000 + 500_000_000), line] for i, line in enumerate(lines)]
    # No production env label: the ordinary generator scenes and their controls do not read these witnesses.
    push_plain_fixture(st, {"app": app, "service_name": app}, values)


def seed_logfmt_level_shadow_fixture(st, end):
    """Keep the stream tag distinct from both the stored field and the parsed line."""
    # The ordinary Redis scene can warm the label listing before the first metric request.
    # This collision still exercises the stream restore after that listing is available.
    # Stay outside the 15m landing page and the production selectors.
    service = "cache-redis-shadow"
    push_plain_fixture(st, {"app": service, "service_name": service, "level": "debug"}, [
        [str((end - 1380 + i * 10) * 1_000_000_000), "level=info msg=miss", {"level": "warn"}]
        for i in range(18)
    ])


def seed_stored_json_gap(st, end):
    """The malformed line falls outside the 1s control but inside the 1750ms error window."""
    anchor = (end - 1200) * 1_000_000_000
    push_plain_fixture(st, {"service_name": "stored-json", "pipeline": "logs/loki"}, [
        [str(anchor - 1_500_000_000), "level=info msg=plain"],
        [str(anchor - 500_000_000), '{"pipeline":"other","msg":"json"}'],
    ])


def seed_metric_precision_fixture(st, end):
    """Keep distinct one-minute windows inside Explore's 1h range, outside the 15m landing page."""
    # As in seed_nested_keys_fixture, a tiny service can displace a different service on each backend.
    push_plain_fixture(st, {"app": "large", "service_name": "large"}, [
        [str((end - 1381 + i * 60) * 1_000_000_000), "amount=" + value]
        for i, value in enumerate(("1152921504606846976", "1e19", "-1e19", "1e300"))
    ])


def seed_nested_keys_fixture(st, end):
    """Only the first spelling on the third row gives the east minimum of 3."""
    # 20 minutes before the end, outside the Drilldown landing page's 15m window: this tiny service has 0 bytes in
    # Loki's whole-kilobyte volume and ~185 through VictoriaLogs, so inside that window it took a landing slot on
    # one side and pushed out a different tied fixture on the other (see seed_packed_unpack_fixture).
    rows = ({"zone.code": "east", "duration_ms": 11},
            {"zone.code": "west", "duration_ms": 17},
            {"zone": {"code": "east"}, "zone.code": "west", "duration_ms": 3},
            {"zone.code": "west", "duration_ms": 23})
    values = [[str((end - 1200 + i) * 1_000_000_000 + 500_000_000), json.dumps(row)]
              for i, row in enumerate(rows)]
    push_plain_fixture(st, {"job": "kn", "service_name": "api"}, values)


def seed_logfmt_identity_fixture(st, end):
    """logfmt lines for a range function over one bare `| logfmt`: keys Loki names alike (a dotted and an underscored
    spelling, both orders), a trailing space and an `=` inside a quoted value. Job kf, as the A/B stack seeds it."""
    lines = ("zone.code=east duration_ms=11", "zone_code=east duration_ms=11",
             "zone.code=east zone_code=west duration_ms=3", "zone_code=west zone.code=east duration_ms=3",
             "op=read status=200", "op=read status=200 ",
             'msg="GET /x?a=1" status=200', 'msg="GET /x?a=1" status=200')
    # Outside the Drilldown landing page's 15m window, next to the nested keys fixture of the same service.
    values = [[str((end - 1260 + i * 3) * 1_000_000_000 + 500_000_000), line] for i, line in enumerate(lines)]
    push_plain_fixture(st, {"job": "kf", "service_name": "api"}, values)


def push_plain_fixture(st, labels, values):
    payload = json.dumps({"streams": [{"stream": labels, "values": values}]}).encode()
    for url in (f"{st.loki}/loki/api/v1/push",
                f"{st.vl}/insert/loki/api/v1/push?disable_message_parsing=1"):
        request = urllib.request.Request(url, data=payload,
                                         headers={"Content-Type": "application/json", "X-Scope-OrgID": "0"})
        with urllib.request.urlopen(request, timeout=60):
            pass


def seed_packed_unpack_fixture(st, end):
    """Mirror lines a packing agent writes (a JSON object with a string `_entry`), next to ones `| unpack` leaves
    as they are, for the sums over an unpack. Every line is a JSON object, so no parser error is part of it."""
    app = "visual-unpack"
    shapes = ('{{"agent":"a","_entry":"packed sample {0}"}}', '{{"agent":"a","sample":{0}}}',
              '{{"agent":"a","_entry":{0}}}')
    # Loki counts volume from its index in whole kilobytes, so a tiny service ties at 0 bytes with the other small
    # fixtures and the Drilldown landing page then picks a different one than through the proxy. The blank padding
    # (no new label or value) keeps this service above them on both sides.
    values = [[str((end - 3600 + i * 30) * 1_000_000_000 + 500_000_000),
               shapes[i % len(shapes)].format(i)[:-1] + " " * 600 + "}"]
              for i in range(119)]
    payload = json.dumps({"streams": [{"stream": {"app": app, "service_name": app}, "values": values}]}).encode()
    for url in (f"{st.loki}/loki/api/v1/push",
                f"{st.vl}/insert/loki/api/v1/push?disable_message_parsing=1"):
        req = urllib.request.Request(url, data=payload,
                                     headers={"Content-Type": "application/json", "X-Scope-OrgID": "0"})
        with urllib.request.urlopen(req, timeout=60):
            pass


def start_grafana(a, trees_pr, out):
    """Grafana (Docker) with the three datasources and the pinned plugins; returns once its API answers.

    It needs nothing of the stack but its own ports (the datasources are URLs, not connections), so `up` starts
    it first and the image pull and the plugin install overlap the seed and the builds.
    """
    image, plugins, unsigned = plugins_and_image(trees_pr)
    gdir = os.path.join(os.path.abspath(out), "grafana")
    os.makedirs(gdir, exist_ok=True)
    write_text(os.path.join(gdir, "datasources.yaml"), datasources())
    name = f"{a.project}-grafana"
    sh("docker", "rm", "-f", name, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    net = (["--network", "host", "-e", f"GF_SERVER_HTTP_PORT={PORTS['grafana']}"] if grafana_host_network()
           else ["-p", f"127.0.0.1:{PORTS['grafana']}:3000"])
    # Grafana pre-installs its default plugins (the Loki data source among them) without a version and, by default,
    # updates each one to the newest catalog release a few seconds after start. The stock Loki client then changes
    # with every catalog release, not with the pinned image. The recorded client-error proofs (compare.py
    # client_error_evidence) hold the client's console stack, so such an update fails every page that has one.
    # With auto-update off, the client is the one the pinned image bundles. Versioned GF_PLUGINS_PREINSTALL
    # entries still install at their pinned versions.
    sh("docker", "run", "-d", "--name", name, *net,
       "-e", "GF_AUTH_ANONYMOUS_ENABLED=true", "-e", "GF_AUTH_ANONYMOUS_ORG_ROLE=Admin",
       "-e", "GF_AUTH_DISABLE_LOGIN_FORM=true", "-e", "GF_PLUGINS_PREINSTALL_AUTO_UPDATE=false",
       "-e", f"GF_PLUGINS_PREINSTALL={plugins}",
       "-e", f"GF_PLUGINS_ALLOW_LOADING_UNSIGNED_PLUGINS={unsigned}",
       "-v", f"{gdir}/datasources.yaml:/etc/grafana/provisioning/datasources/datasources.yaml:ro",
       image, stdout=subprocess.DEVNULL)
    base = f"http://127.0.0.1:{PORTS['grafana']}"
    ab.wait_http(f"{base}/api/health", 240, "Grafana")
    return base, plugin_ids(plugins)


def plugin_ids(preinstall):
    """Plugin ids of a GF_PLUGINS_PREINSTALL value (`id@version[@url]`, comma separated)."""
    return [x.split("@")[0].strip() for x in preinstall.split(",") if x.strip()]


def wait_plugins(base, ids, deadline_s=240):
    """Wait until Grafana lists every pre-installed plugin.

    Grafana installs GF_PLUGINS_PREINSTALL in the background after its API is healthy, so the first page that
    needs the app waits for a download. Waiting here, after the seed, takes that wait out of the warm-up.
    A plugin that does not appear is only reported: the warm-up and the captures then decide.
    """
    t0, missing = time.time(), list(ids)
    while missing and time.time() - t0 < deadline_s:
        for pid in list(missing):
            try:
                with urllib.request.urlopen(f"{base}/api/plugins/{pid}/settings", timeout=10):
                    missing.remove(pid)
            except OSError:
                # urllib's URLError and HTTPError (404 while the plugin is still installing) and timeouts are
                # OSErrors: the plugin is not listed yet, so it stays in `missing` and the next sweep asks again.
                continue
        if missing:
            time.sleep(2)
    if missing:
        ab.log(f"plugins not installed after {deadline_s}s: {missing}")
    return round(time.time() - t0, 1), missing


def start_proxies(specs, out, st, procs, tries=PROXY_TRIES):
    """Start the proxies one by one, each up to `tries` times.

    Every port of the stack (33xxx) lies in the kernel's ephemeral range, so the listener of a proxy can lose its
    port to an outgoing connection of the seed, the builds or Grafana between the free-port check and the bind:
    the proxy then logs "proxy listening" and exits 1, which killed a shard's whole bring-up. A proxy that did not
    come up is stopped and started again; one that still does not after `tries` fails the stack, as before.
    A proxy of the last attempt stays in `procs` (it is stopped with the others).
    """
    supported = {name: ab.probe_align_support(binary) for name, binary, _, _ in specs}
    for spec in specs:
        for attempt in range(1, tries + 1):
            before = len(procs)
            try:
                ab.start_proxies([spec], out, st, SERVICE, procs, supported=supported)
                break
            except RuntimeError as e:
                if attempt == tries:
                    raise
                for p in procs[before:]:
                    p.stop()
                del procs[before:]
                ab.log(f"proxy {spec[0]} did not start ({e}); starting it again ({attempt}/{tries})")
                time.sleep(2 * attempt)


def up(a):
    os.makedirs(a.out, exist_ok=True)
    st = stack(a.project, a.overlay, a.no_level_label)
    state = dict(project=a.project, ports=PORTS, pids={}, overlays=a.overlay)
    sp = os.path.join(a.out, "state.json")
    old = load_json(sp) if a.skip_seed and os.path.exists(sp) else {}
    stop_proxies(old)  # a re-run replaces the proxies the earlier one started
    phases = state["phases_s"] = {}

    def save():
        dump_json(sp, state)

    def timed(name, fn, *args):
        t0 = time.time()
        try:
            return fn(*args)
        finally:
            phases[name] = round(time.time() - t0, 1)

    save()
    # --end pins the seed end: the shards of one run seed the same data (the generator is seeded by the end).
    end = a.end or old.get("end") or int(time.time()) // 60 * 60
    state["end"] = end
    state["hours"], state["loki_hours"] = a.hours, a.loki_hours
    builds = [("main", a.main_ref, os.path.join(a.out, "proxy-main.bin")), ("pr", None, os.path.join(a.out, "proxy-pr.bin"))]

    def build_all():
        ab.log("building both proxies")
        return {n: ab.build(ref, out) for n, ref, out in builds}

    def bring_up_and_seed():
        try:  # a stack that is already up (a retry after a slow Loki start) is reused
            ab.wait_http(f"{st.vl}/health", 3, "VictoriaLogs")
            ab.wait_http(f"{st.loki}/ready", 3, "Loki")
        except RuntimeError:
            timed("infra", st.up)
        # The Loki window starts on a 10-minute boundary: the count check compares 10-minute slices.
        loki_start = -(-(end - int(a.loki_hours * 3600)) // 600) * 600
        if a.skip_seed:
            ab.log("reusing the data already seeded")
            return
        if a.hours > a.loki_hours:
            ab.log(f"seeding VictoriaLogs only: {a.hours}h .. {a.loki_hours}h before the end")
            timed("seed_vl_only", seed_vl_only, st, end - int(a.hours * 3600), loki_start, a.out)
        seed_unknown_level_fixture(st, end)
        seed_keep_metadata_fixture(st, end)
        seed_detected_level_stage_fixture(st, end)
        seed_bare_json_metric_fixture(st, end)
        seed_logfmt_level_shadow_fixture(st, end)
        seed_stored_json_gap(st, end)
        seed_metric_precision_fixture(st, end)
        seed_extraction_list_fixture(st, end)
        seed_field_sample_fixture(st, end)
        seed_regexp_exact_fixture(st, end)
        seed_stream_names_fixture(st, end)
        seed_nested_keys_fixture(st, end)
        seed_logfmt_identity_fixture(st, end)
        seed_packed_unpack_fixture(st, end)
        ab.log(f"seeding Loki + VictoriaLogs: last {a.loki_hours}h")
        timed("seed_loki", st.seed, end - loki_start, end)

    # Grafana (image pull, start, plugin install), the two proxy builds and the infra + seed run side by side:
    # none needs another's result until the proxies start, which needs the builds and the seed.
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as pool:
        grafana = pool.submit(timed, "grafana_up", start_grafana, a, ab.ROOT, a.out)
        building = pool.submit(timed, "builds", build_all)
        try:
            bring_up_and_seed()
        finally:
            trees = building.result()  # also when the seed failed: the worktrees are recorded for `down`
            state["trees"] = {k: v for k, v in trees.items() if v != ab.ROOT}
            save()
        specs, procs = [], []
        for name, port in (("main", PORTS["main"]), ("pr", PORTS["pr"])):
            specs.append((name, os.path.join(a.out, f"proxy-{name}.bin"), trees[name], port))
        try:
            timed("proxies", start_proxies, specs, a.out, st, procs)
        finally:
            # Also when a start failed: `down` stops only the PIDs recorded here, and a proxy left running holds its
            # port against the retry of the whole bring-up ("port is taken: a stale process would answer").
            state["pids"] = {p.name: p.proc.pid for p in procs if p.proc is not None}
            # Where each build's cache flush answers, from its own flags (ci_run.flush_proxies): a stack file that
            # gives the proxy an admin token moves the admin routes to the main listener and starts no other one.
            state["flush"] = {p.name: dict(zip(("url", "token"), p.flush_target())) for p in procs}
            save()
        base, ids = grafana.result()
    state["grafana"] = base
    phases["plugins_wait"], missing = wait_plugins(base, ids)
    state["plugins_missing"] = missing
    save()
    ab.log(f"up. Grafana {state['grafana']}  end={end}  state={sp}  phases={phases}")


def port_owners(port):
    """PIDs listening on a TCP port (lsof; on a host without it, the /proc table)."""
    try:
        return subprocess.run(["lsof", "-nP", f"-iTCP:{port}", "-sTCP:LISTEN", "-t"], capture_output=True, text=True).stdout.split()
    except FileNotFoundError:
        out = subprocess.run(["ss", "-ltnpH", f"sport = :{port}"], capture_output=True, text=True).stdout
        return [m for m in re.findall(r"pid=(\d+)", out)]


def stop_proxies(state):
    for name, pid in state.get("pids", {}).items():
        port = PORTS[name]
        owner = port_owners(port)
        if str(pid) in owner:  # only a process this stack started
            try:
                os.killpg(pid, 15)
            except ProcessLookupError:
                pass  # the process group already exited: nothing left to stop


def live(a):
    """start/stop the log generator in live mode: every line goes to Loki and VictoriaLogs (mirrored), for Live tail."""
    sp = os.path.join(a.out, "state.json")
    state = load_json(sp)
    if a.cmd == "live-stop":
        pid = state.pop("live_pid", None)
        if pid:
            try:
                os.killpg(pid, 15)
            except ProcessLookupError:
                pass  # the process group already exited: nothing left to stop
    else:
        env = dict(os.environ, LOKI_URL=f"http://127.0.0.1:{PORTS['loki']}", VL_URL=f"http://127.0.0.1:{PORTS['vl']}",
                   LOG_INTERVAL="1", LOG_BATCH="30")
        with open(os.path.join(a.out, "live-generator.log"), "w") as f:
            proc = subprocess.Popen([sys.executable, ab.GENERATOR], cwd=ab.ROOT, env=env, stdout=f,
                                    stderr=subprocess.STDOUT, start_new_session=True)
        state["live_pid"] = proc.pid
    dump_json(sp, state)


def down(a):
    sp = os.path.join(a.out, "state.json")
    state = load_json(sp) if os.path.exists(sp) else {}
    project = state.get("project", a.project)
    stop_proxies(state)
    if state.get("live_pid"):
        a.cmd = "live-stop"
        live(a)
    sh("docker", "rm", "-f", f"{project}-grafana", check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    stack(project, state.get("overlays", a.overlay)).down()
    for tree in state.get("trees", {}).values():
        ab.remove_tree(tree)
    ab.log("down")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("cmd", choices=["up", "down", "live-start", "live-stop"])
    ap.add_argument("--out", required=True)
    ap.add_argument("--project", default="vp")
    ap.add_argument("--port-offset", type=int, default=0, help="shift every port (a second stack next to another)")
    ap.add_argument("--overlay", action="append", default=[], help="a further compose file for Loki/VictoriaLogs")
    ap.add_argument("--no-level-label", action="store_true",
                    help="seed rows whose level lives only in the line (the detected_level routes that read the body)")
    ap.add_argument("--main-ref", default="origin/main")
    ap.add_argument("--hours", type=float, default=24, help="VictoriaLogs history (hours)")
    ap.add_argument("--end", type=int, default=0,
                    help="seed end (unix seconds, a whole minute): pins the data, so several stacks of one run seed the same")
    ap.add_argument("--skip-seed", action="store_true", help="reuse the data and end of an earlier up (state.json)")
    ap.add_argument("--loki-hours", type=float, default=1.5, help="Loki history (hours); longer backfills stall Loki")
    a = ap.parse_args()
    for k in PORTS:
        PORTS[k] += a.port_offset
    {"up": up, "down": down, "live-start": live, "live-stop": live}[a.cmd](a)


if __name__ == "__main__":
    main()
