#!/usr/bin/env python3
"""Tie the compatibility matrix to the registry.

test/e2e-compat/compatibility-matrix.json lists the Loki, VictoriaLogs, Grafana
and Drilldown versions each track runs against. The registry says what is
actually proven. This joins them, so a version row carries the evidence behind
it instead of only a workflow name, and writes
conformance/reports/compatibility-matrix.md plus
conformance/registry/generated/matrix-link.json.

`--check` fails when a track names a score test that no longer exists, or when
a pinned version is not among the versions the matrix runs.

The work is the Go command test/registry/cmd/matrixlink (it replaced the script's
own code and writes the same bytes; its tests replay the script's recorded answers).
This file starts it from the repository root so the conformance gate and the
generators keep their entry point.

Usage: python3 conformance/scripts/matrix_link.py [--check]
"""
import subprocess
import sys


def main(argv=None):
    done = subprocess.run(["go", "run", "./test/registry/cmd/matrixlink", *(sys.argv[1:] if argv is None else argv)])
    return done.returncode


if __name__ == "__main__":
    sys.exit(main())
