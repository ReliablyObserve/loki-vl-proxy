#!/usr/bin/env python3
"""Error compatibility registry: one item per Loki error message, a route x error kind matrix, and the scores.

Errors and status codes are held to the same standard as answers: every message Loki can answer a client with is a
registry item, every route x error kind is a cell of a coverage matrix, and both are checked against recorded answers
of a real Loki, by the proxy's unit replay and by the end-to-end run on the stack.

Reads (sources of truth, never edited here): internal/lokierr (messages.go, lokierr.go, testdata), the error-layer
gate (internal/proxy/error_layer_gate_test.go), conformance/registry/error-coverage-spec.json (the one input to edit),
the known-differences and known-leaks ratchets, and the proxy's error call sites (generated/proxy/errors.json).

Writes (generated; do not edit): conformance/registry/loki/errors/msg-*.yaml, unmapped-*.yaml and the head of
status-*.yaml, conformance/registry/generated/error-coverage.json and docs/error-compatibility-coverage.md.

The work is the Go command test/registry/cmd/errorregistry (it replaced the script's own code and writes the same
bytes; its tests replay the script's recorded answers). This file starts it from the repository root so the
conformance gate and the generators keep their entry point.

Usage:
  error_registry.py                 write everything
  error_registry.py --check [--base-text FILE]
                                    fail when a generated file is stale, a lokierr message has no item, an item has no
                                    recorded answer and no documented reason, or (with the base file) a cell regressed
"""
import subprocess
import sys


def main(argv=None):
    done = subprocess.run(["go", "run", "./test/registry/cmd/errorregistry", *(sys.argv[1:] if argv is None else argv)])
    return done.returncode


if __name__ == "__main__":
    sys.exit(main())
