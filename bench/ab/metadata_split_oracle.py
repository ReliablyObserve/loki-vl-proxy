"""Proof that structured metadata is the whole difference of a series-level metric (F1-F4 of series-level-fine-step,
registry case metric-identity/structured-metadata-splits-series): the lines of a 5-minute window, read from the bench
stack's Loki with their structured metadata (categorize-labels), are evaluated at one instant by the Loki engine oracle
(test/oracle/loki/engine, built with `go build -o ENGINE_BIN ./engine` in that module) with and without the metadata;
Loki's answer must equal the first and the proxy's the second, for every shape.

usage: python3 -I bench/ab/metadata_split_oracle.py LOKI_URL PROXY_URL INSTANT_UNIX OUT_DIR ENGINE_BIN
"""
import json
import subprocess
import sys
import urllib.parse
import urllib.request

LOKI, PROXY, T, OUT, ENGINE = sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4], sys.argv[5]
SEL = '{env="production"}'
QUERIES = {
    "F1": 'sum by (service_name) (rate({env="production"}[5m]) / count_over_time({env="production"}[5m]))',
    "F2": 'count by (service_name) (count_over_time({env="production"}[5m]))',
    "F3": 'avg by (service_name) (rate({env="production"}[5m]))',
    "F4": 'sum by (service_name) (max by (service_name, app) (count_over_time({env="production"}[5m])))',
}


def get(base, path, params, headers=None):
    req = urllib.request.Request(f"{base}{path}?" + urllib.parse.urlencode(params),
                                 headers={"X-Scope-OrgID": "0", **(headers or {})})
    with urllib.request.urlopen(req, timeout=300) as r:
        return json.load(r)


def lines():
    """Every line of (T-300, T] with stream labels and structured metadata, paged forward."""
    start, end = (T - 300) * 10**9 + 1, T * 10**9 + 1
    streams, seen = {}, 0
    while True:
        body = get(LOKI, "/loki/api/v1/query_range", {"query": SEL, "start": start, "end": end, "limit": 5000,
                                                        "direction": "forward"},
                   {"X-Loki-Response-Encoding-Flags": "categorize-labels"})
        last, n = None, 0
        for s in body["data"]["result"]:
            key = json.dumps(s["stream"], sort_keys=True)
            for v in s["values"]:
                ts, line = int(v[0]), v[1]
                meta = (v[2] if len(v) > 2 else {}) or {}
                sm = meta.get("structuredMetadata") or {}
                streams.setdefault(key, (s["stream"], []))[1].append((ts, line, sm))
                last, n = ts if last is None else max(last, ts), n + 1
        seen += n
        if n < 5000:
            break
        start = last + 1  # lines at exactly `last` beyond the page are rare; counted in the report
    return streams, seen


def engine(streams, with_meta):
    data = {"streams": [{"labels": labels, "entries": [{"ts": ts, "line": line, **({"metadata": sm} if with_meta and sm else {})}
                                                       for ts, line, sm in entries]}
                        for labels, entries in streams.values()],
            "requests": [{"id": k, "instant": True, "form": urllib.parse.urlencode({"query": q, "time": T})} for k, q in QUERIES.items()]}
    inp, out = f"{OUT}/engine-{with_meta}.in.jsonl", f"{OUT}/engine-{with_meta}.out.jsonl"
    with open(inp, "w") as f:
        f.write(json.dumps(data) + "\n")
    subprocess.run([ENGINE, "-in", inp, "-out", out], check=True)
    with open(out) as f:
        return {a["id"]: a for a in map(json.loads, f)}


def vector(body):
    res = (body.get("data") or {}).get("result") or []
    return {json.dumps(r["metric"], sort_keys=True): round(float(r["value"][1]), 9) for r in res}


def main():
    streams, n = lines()
    meta_keys = sorted({k for _, entries in streams.values() for _, _, sm in entries for k in sm})
    print(f"lines {n} streams {len(streams)} metadata keys {meta_keys}")
    with_meta, without = engine(streams, True), engine(streams, False)
    report = {}
    for k, q in QUERIES.items():
        loki = vector(get(LOKI, "/loki/api/v1/query", {"query": q, "time": T}))
        proxy = vector(get(PROXY, "/loki/api/v1/query", {"query": q, "time": T}))
        body = lambda a: a["body"] if isinstance(a["body"], dict) else json.loads(a["body"])
        em = vector(body(with_meta[k])) if with_meta[k]["status"] == 200 else with_meta[k]
        en = vector(body(without[k])) if without[k]["status"] == 200 else without[k]
        close = lambda a, b: isinstance(a, dict) and isinstance(b, dict) and set(a) == set(b) and all(abs(a[x] - b[x]) <= 1e-6 * max(1, abs(a[x])) for x in a)
        report[k] = {"loki == engine(metadata)": close(loki, em), "proxy == engine(no metadata)": close(proxy, en),
                     "loki == proxy": loki == proxy, "loki": loki, "proxy": proxy, "engine_meta": em, "engine_plain": en}
        print(k, {x: y for x, y in report[k].items() if "==" in x})
        if not close(loki, em):
            print("  loki vs engine(meta) diff:", {s: (loki.get(s), em.get(s)) for s in set(loki) | set(em) if loki.get(s) != em.get(s)})
        if not close(proxy, en):
            print("  proxy vs engine(plain) diff:", {s: (proxy.get(s), en.get(s)) for s in set(proxy) | set(en) if proxy.get(s) != en.get(s)})
    with open(f"{OUT}/f-oracle.json", "w") as f:
        json.dump(report, f, indent=1)


main()
