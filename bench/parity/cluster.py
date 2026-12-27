#!/usr/bin/env python3
"""Cluster per-request differences into gap signatures and rank them.

  cluster.py RUN_DIR [--top 40]      reads RUN_DIR/results.jsonl, writes clusters.json and report.md

The clustering is Go: bench/parity/cluster (the signature, the cluster id the registry claims, the ranking, the
report), run through bench/cmd/paritycluster. This module is its adapter for run.py, corpus.py and their tests: each
function sends one request to a paritycluster -serve process started on first use (one per Python process) and
returns its answer. $PARITY_CLUSTER_BIN names a built binary; without it the binary is built once into a private
temporary directory.
"""
import atexit
import json
import os
import shutil
import subprocess
import sys
import tempfile

ROOT = os.path.abspath(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", ".."))
BIN_ENV = "PARITY_CLUSTER_BIN"
_BIN = None
_PROC = None


def binary():
    """The paritycluster binary: $PARITY_CLUSTER_BIN, else built once per process into a private temporary directory
    (removed at exit; a fixed shared path could be planted)."""
    global _BIN
    if os.environ.get(BIN_ENV):
        return os.environ[BIN_ENV]
    if _BIN and os.path.exists(_BIN):
        return _BIN
    tmp = tempfile.mkdtemp(prefix="paritycluster-")  # mode 0700
    atexit.register(shutil.rmtree, tmp, ignore_errors=True)
    out = os.path.join(tmp, "paritycluster")
    subprocess.run(["go", "build", "-o", out, "./cmd/paritycluster"], cwd=os.path.join(ROOT, "bench"), check=True,
                   capture_output=True)
    _BIN = out
    return out


def _stop(proc):
    """Close the process's input (it exits on end of input) and wait for it; kill it when it does not exit."""
    for pipe in (proc.stdin, proc.stdout):
        try:
            pipe.close()
        except OSError:
            pass  # the process is gone already; wait() below reads its exit
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def _ask(op, **args):
    global _PROC
    if _PROC is None or _PROC.poll() is not None:
        _PROC = subprocess.Popen([binary(), "-serve"], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                                 encoding="ascii", bufsize=1)
        atexit.register(_stop, _PROC)
    args["op"] = op
    try:
        _PROC.stdin.write(json.dumps(args) + "\n")
        _PROC.stdin.flush()
    except BrokenPipeError as e:
        raise RuntimeError(f"paritycluster stopped: {e}") from e
    line = _PROC.stdout.readline()
    if not line:
        raise RuntimeError(f"paritycluster stopped without an answer (exit {_PROC.wait()})")
    answer = json.loads(line)
    if "error" in answer:
        raise RuntimeError(f"paritycluster {op}: {answer['error']}")
    return answer["result"]


def shape(query):
    """A coarse query shape: parser and stages, label filter, aggregation."""
    return _ask("shape", query=query)


def error_template(text):
    """An error message with its query-specific parts (quoted text, numbers) masked."""
    return _ask("error_template", text=str(text))


def signature_of(row):
    """A differing request's signature: endpoint class, query shape, primary facet kind and detail."""
    return _ask("signature_of", row=row)


def cluster(rows):
    """One cluster per differing request, ranked: see bench/parity/cluster."""
    return _ask("cluster", rows=rows)


def summary(rows):
    return _ask("summary", rows=rows)


def markdown(clusters, stats, health, top=40):
    return _ask("markdown", clusters=clusters, stats=stats, health=health, top=top)


def load_rows(path):
    with open(path) as handle:
        return [json.loads(line) for line in handle if line.strip()]


def main():
    return subprocess.run([binary()] + sys.argv[1:]).returncode


if __name__ == "__main__":
    sys.exit(main())
