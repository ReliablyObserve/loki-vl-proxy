#!/usr/bin/env python3
"""Census of what the proof pipeline claims: the baseline a change to the registry, its runners or its reports is
compared against, so no case, mode, shape, page or test disappears unnoticed.

It counts registry cases and their modes, bench/ab shapes, bench/visual pages, query-semantics-matrix cases, the
Playwright specs with their tests, tags and the CI e2e-ui shards that select them, the tests that claim registry items
and the gates scripts/ci/check_conformance.py enforces. It writes conformance/reports/census.md (counts) and
conformance/registry/generated/census.json (every cell, so two censuses can be diffed). `--diff OLD.json NEW.json`
lists the cells that only one of them holds and exits 1 when any cell is missing from NEW (a cell may only move under
another id).

The work is the Go command test/registry/cmd/census (it replaced the script's own code and writes the same bytes; its
tests replay the script's recorded answers). This file starts it from the repository root so the conformance gate and
the generators keep their entry point.

Usage: python3 conformance/scripts/census.py [--diff OLD NEW]
"""
import subprocess
import sys


def main(argv=None):
    done = subprocess.run(["go", "run", "./test/registry/cmd/census", *(sys.argv[1:] if argv is None else argv)])
    return done.returncode


if __name__ == "__main__":
    sys.exit(main())
