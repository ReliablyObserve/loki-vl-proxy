"""Render only bounded dimensions and numeric costs from the Docker evidence."""

import itertools
import json
import sys

MODES = ("on", "off")
SHAPES = ("labels", "label_values", "count_over_time")
PHASES = ("cold", "repeat", "shift", "limit")
PATHS = ("cache_only", "cache_and_backend", "backend_only", "no_observed_read")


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
              "", "| Shape | Lowering | Phase | HTTP | Loki match | Path | Hits | VL calls | VL bytes | Proxy ms |",
              "|---|---|---|---:|---|---|---:|---:|---:|---:|"]
    passed = True
    for shape, mode, phase in expected:
        first = f"| {shape} | {mode} | {phase} |"
        row = rows.get((shape, mode, phase))
        if row is None:
            output.append(first + " — | missing | — | — | — | — | — |")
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
                      f"{v['duration_us'] / 1000:.3f} |")
    return "\n".join(output), passed


if __name__ == "__main__":
    with open(sys.argv[1], encoding="utf-8") as source:
        report, ok = summary(json.loads(line) for line in source)
    print(report)
    sys.exit(0 if ok else 1)
