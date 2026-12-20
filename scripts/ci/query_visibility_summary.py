"""Render only bounded dimensions and numeric costs from the Docker evidence."""

import itertools
import json
import sys

MODES = ("on", "off")
SHAPES = ("labels", "label_values", "count_over_time")
PHASES = ("cold", "repeat", "shift", "limit")
PATHS = ("cache_only", "cache_and_backend", "backend_only", "no_observed_read")


OPERATIONS = ("raw", "stats", "metadata", "other", "listing_direct", "listing_inventory", "listing_warm")


def operation_mix(backend):
    seen = set()
    parts = []
    calls = size = 0
    for op in backend.get("operations", []):
        name = op["operation"]
        n, b = op["calls"], op["response_bytes"]
        if (name not in OPERATIONS or name in seen or type(n) is not int or n <= 0
                or type(b) is not int or b < 0):
            raise ValueError("invalid backend operation")
        seen.add(name)
        calls += n
        size += b
        parts.append(f"{name} {n}× {b} B")
    if calls != backend["calls"] or size != backend["response_bytes"]:
        raise ValueError("operation costs do not match backend totals")
    return ", ".join(parts) or "—"


def inventory_comparison(v):
    calls = sum(op["calls"] for pool in ("primary", "cold")
                for op in v[pool].get("operations", []) if op["operation"] == "listing_inventory")
    e = v.get("inventory")
    if e is None and not calls:
        return "—"
    fields = ("listings", "pieces", "edges", "count_runs", "empty_cache_calls", "observed_calls", "call_delta",
              "resident_buckets", "missing_count_runs", "memory_model_calls", "memory_model_delta")
    if not isinstance(e, dict) or any(type(e.get(k)) is not int for k in fields):
        raise ValueError("missing or invalid inventory estimate")
    coverage = ("memory_listings", "cached_buckets", "revalidated_buckets", "scanned_buckets", "read_edges")
    if any(type(e.get(k)) is not int or e[k] < 0 for k in coverage) or e["memory_listings"] > e["listings"]:
        raise ValueError("invalid inventory coverage")
    resident = e["resident_buckets"]
    memory = e["memory_model_calls"]
    predicted = e["empty_cache_calls"]
    if (not 0 < e["listings"] <= e["pieces"] or not 0 <= e["edges"] <= e["pieces"]
            or not 0 <= e["count_runs"] <= e["pieces"] - e["edges"]
            or predicted != e["pieces"] + e["count_runs"]
            or not 0 <= resident <= e["pieces"] - e["edges"]
            or not 0 <= e["missing_count_runs"] <= e["pieces"] - e["edges"] - resident
            or memory != e["pieces"] - resident + e["missing_count_runs"]
            or calls - memory != e["memory_model_delta"]
            or calls != e["observed_calls"] or calls - predicted != e["call_delta"]):
        raise ValueError("inventory estimate does not reconcile with observed attempts")
    return (f"empty {predicted} → {calls} ({calls - predicted:+d})"
            f"<br>RAM {memory} → {calls} ({calls - memory:+d}), resident {resident}"
            f"<br>memory {e['memory_listings']}, cached {e['cached_buckets']}, "
            f"confirmed {e['revalidated_buckets']}, scanned {e['scanned_buckets']}, edges {e['read_edges']}")


def summary(records):
    expected = list(itertools.product(SHAPES, MODES, PHASES))
    rows = {}
    for record in records:
        key = record["shape"], record["lowering"], record["phase"]
        if key not in expected or key in rows:
            raise ValueError("unexpected or duplicate query visibility observation")
        rows[key] = record

    output = ["### Docker query costs",
              "One request per row. The 1h window shifts by one minute. The 32d limit control expects HTTP 400.",
              "Calls and returned body bytes are shown for the primary and cold backends respectively.",
              "", "| Shape | Lowering | Phase | HTTP | Loki match | Path | Hits | VL calls | VL bytes | Proxy ms | Operations (primary / cold) | Inventory calls, model → observed (Δ) |",
              "|---|---|---|---:|---|---|---:|---:|---:|---:|---|---|"]
    passed = True
    for shape, mode, phase in expected:
        first = f"| {shape} | {mode} | {phase} |"
        row = rows.get((shape, mode, phase))
        if row is None:
            output.append(first + " — | missing | — | — | — | — | — | — | — |")
            passed = False
            continue
        v = row["visibility"]
        primary, cold = v["primary"], v["cold"]
        path = v["read_path"]
        counts = (row["status"], row["loki_status"], v["cache_hits"], v["duration_us"],
                  primary["calls"], cold["calls"], primary["response_bytes"], cold["response_bytes"])
        if path not in PATHS or any(type(n) is not int or n < 0 for n in counts):
            raise ValueError("invalid query visibility cost or read path")
        match = row["loki_match"] is True and row["status"] == row["loki_status"] == (400 if phase == "limit" else 200)
        passed &= match
        output.append(first + f" {row['status']} | {'yes' if match else 'NO'} | {path} | {v['cache_hits']} | "
                      f"{primary['calls']} / {cold['calls']} | {primary['response_bytes']} / {cold['response_bytes']} | "
                      f"{v['duration_us'] / 1000:.3f} | {operation_mix(primary)} / {operation_mix(cold)} | {inventory_comparison(v)} |")
    return "\n".join(output), passed


if __name__ == "__main__":
    with open(sys.argv[1], encoding="utf-8") as source:
        report, ok = summary(json.loads(line) for line in source)
    print(report)
    sys.exit(0 if ok else 1)
