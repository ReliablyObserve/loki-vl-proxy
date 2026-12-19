"""Verify the traced Docker peer through Grafana. Run from test/e2e-compat."""
import base64
import json
import os
import secrets
import subprocess
import time
from urllib import error, request


def get(url, headers=None):
    with request.urlopen(request.Request(url, headers={"Accept": "application/json", **(headers or {})}),
                         timeout=5) as response:
        return json.load(response)


def wait_for(check, description):
    deadline = time.monotonic() + 90
    while True:
        try:
            result = check()
            if result:
                return result
        except (error.URLError, ConnectionError, TimeoutError):
            # Grafana may still be starting or VictoriaTraces may not have indexed
            # the trace yet. Retry both under the same deadline as empty results.
            pass
        if time.monotonic() >= deadline:
            raise RuntimeError(f"missing {description}")
        time.sleep(1)


def decode(value):
    return base64.b64decode(value, validate=True).hex()


def spans(api, result):
    if api == "jaeger":
        for trace in result["data"]:
            for span in trace["spans"]:
                parent, = span["references"]
                yield span["traceID"], span["spanID"], parent["spanID"], span["operationName"]
    else:
        for batch in result["batches"]:
            for scope in batch["scopeSpans"]:
                for span in scope["spans"]:
                    yield (decode(span["traceId"]), decode(span["spanId"]),
                           decode(span["parentSpanId"]), span["name"])


def expected_trace(trace, parent, cached):
    lines = subprocess.check_output(["docker", "compose", "logs", "--no-log-prefix", "proxy-traced"])
    entries = [json.loads(line) for line in lines.splitlines() if trace.encode() in line]
    if not entries:
        return None
    requests = [r for r in entries if r["body"] == "request"]
    if not requests:
        return None
    root, = requests
    server = root["span.id"]
    children = [r for r in entries if r["body"] == "upstream_request"]
    if len(children) != root["flow.vl.calls"]:
        return None
    if cached != (root["cache.result"] == "hit") or cached != (not children):
        raise RuntimeError("cache state and VictoriaLogs call count disagree")
    expected_path = "cache_only" if cached else "backend_only"
    if (root["loki_vl_proxy.read_path"] != expected_path or
            root["loki_vl_proxy.primary_attempts"] != len(children) or
            root["loki_vl_proxy.cold_attempts"] != 0):
        raise RuntimeError("analytics read path or backend attempts disagree with trace logs")
    if server == parent or root["http.response.status_code"] != 200:
        raise RuntimeError("expected a successful sampled request with upstream reads")
    for row in [root, *children]:
        if (row["trace.id"] != trace or not row["trace.sampled"] or
                row["trace_id"] != trace or row["span_id"] != row["span.id"]):
            raise RuntimeError("log schema correlation mismatch")
    expected = {(trace, server, parent, root["http.route"])}
    expected.update((trace, child["span.id"], server, "VictoriaLogs") for child in children)
    if len({span[1] for span in expected}) != 1 + len(children):
        raise RuntimeError("duplicate span IDs")
    return expected


def main():
    grafana = "http://127.0.0.1:" + os.getenv("TRACE_GRAFANA_PORT", "3002") + "/api/datasources/"
    proxy = "http://127.0.0.1:" + os.getenv("TRACE_PROXY_PORT", "13189")
    adapters = ("jaeger", "tempo")
    for api in adapters:
        health = grafana + "uid/vt-" + api + "/health"
        wait_for(lambda: get(health)["status"] == "OK", api + " datasource health")

    end = int(time.time()) - 300
    path = f"/loki/api/v1/labels?start={end-60}000000000&end={end}000000000"
    marker = secrets.token_hex(16)
    traces = {}
    first = None
    for cached in (False, True):
        trace, parent = secrets.token_hex(16), secrets.token_hex(8)
        response = get(proxy + path, {"traceparent": f"00-{trace}-{parent}-01", "baggage": "test=" + marker})
        if response["status"] != "success" or (cached and response != first):
            raise RuntimeError("labels query failed or changed on repeat")
        first = response
        traces[trace] = (parent, cached)

    for trace, (parent, cached) in traces.items():
        expected = wait_for(lambda: expected_trace(trace, parent, cached), "request and upstream logs")

        def complete(api):
            result = get(grafana + "proxy/uid/vt-" + api + "/api/traces/" + trace)
            if marker in json.dumps(result):
                raise RuntimeError("baggage reached a trace")
            actual = list(spans(api, result))
            return len(actual) == len(expected) and set(actual) == expected

        for api in adapters:
            wait_for(lambda: complete(api), api + " trace matching the proxy log")
            phase = "repeat" if cached else "cold"
            print(f"VictoriaTraces via Grafana {api} ({phase}): 1 server, {len(expected)-1} upstream spans matched")


if __name__ == "__main__":
    main()
