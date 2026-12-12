#!/usr/bin/env python3
"""Print what each failing Go test reported, from `go test -json` events.

The unit-test step used to print the head (400 lines) of the failing tests'
whole output. A test that logs a lot (upstream error lines, request logs)
filled those lines before its own failure message, which then showed only in
the diagnostics artifact (issue #2164).

This prints the compiler messages of a package that did not build, then, per
failing test and in the order the tests failed (a subtest before its parent):
  1. its report: the `--- FAIL` line and the lines the testing package wrote
     for it (`<file>.go:<line>: ...` from t.Error/t.Fatal/t.Log, with their
     indented continuation lines) and a panic with its stack, or the tail of
     its output when it has none, at most --per-test lines;
  2. the tail of the package-level output of each failing package (timeouts,
     panics outside a test, the `FAIL <package>` line), at most --per-test;
  3. with the lines left of --total, the failing tests' whole output in
     event order, as the step printed before.
Every line is cut at --max-line characters. The log stays bounded by --total.

Usage: failing_test_output.py <go-test-json-file> [--per-test N] [--total N] [--max-line N]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections import OrderedDict

# A line the testing package writes for a test: "    file_test.go:12: message".
REPORT = re.compile(r"^\s+[\w./\\-]+\.go:\d+: ")
FAIL_LINE = re.compile(r"^\s*--- FAIL: ")
PANIC = re.compile(r"^(panic: |fatal error: )")
# The output key of an import path's compiler messages (no test has this name).
BUILD = "\x00build"


def read_events(lines):
    """Yield the JSON events of a `go test -json` stream, skipping other lines."""
    for raw in lines:
        raw = raw.strip()
        if not raw.startswith("{"):
            continue
        try:
            event = json.loads(raw)
        except json.JSONDecodeError:
            continue
        if isinstance(event, dict):
            yield event


def collect(events):
    """Return (outputs, failed_tests, failed_packages, order).

    outputs maps (package, test) to its output lines (test "" is the package's
    own output); failed_tests lists the failing (package, test) in the order
    they failed; failed_packages the packages with a failing package event;
    order lists every output line as (package, test, line) in event order.
    A compile error is a build-fail event of an import path; its messages are
    that path's build-output events, kept as the output of (path, BUILD) and
    listed in failed_packages under the path.
    """
    outputs: dict[tuple[str, str], list[str]] = {}
    failed_tests: "OrderedDict[tuple[str, str], None]" = OrderedDict()
    failed_packages: "OrderedDict[str, None]" = OrderedDict()
    order: list[tuple[str, str, str]] = []
    for event in events:
        package, test, action = event.get("Package") or "", event.get("Test") or "", event.get("Action")
        if action == "build-output":
            outputs.setdefault((event.get("ImportPath") or "", BUILD), []).append((event.get("Output") or "").rstrip("\n"))
        elif action == "build-fail":
            failed_packages[event.get("ImportPath") or ""] = None
        elif action == "output":
            line = (event.get("Output") or "").rstrip("\n")
            outputs.setdefault((package, test), []).append(line)
            order.append((package, test, line))
        elif action == "fail":
            if test:
                failed_tests[(package, test)] = None
            else:
                failed_packages[package] = None
    return outputs, list(failed_tests), list(failed_packages), order


def report_lines(lines):
    """The lines the testing package wrote for a test, with their continuations,
    and a panic with its stack (every line from `panic:` or `fatal error:` on)."""
    out, inside = [], False
    for i, line in enumerate(lines):
        if PANIC.match(line):
            return out + lines[i:]
        if FAIL_LINE.match(line) or REPORT.match(line):
            out.append(line)
            inside = True
        elif inside and line.startswith(("        ", "\t\t")):
            out.append(line)  # a continuation line of a multi-line message
        else:
            inside = False
    return out


def capped(lines, limit, tail=False):
    """At most limit lines (the last ones when tail), with a note of the rest."""
    if len(lines) <= limit:
        return list(lines)
    keep = max(limit - 1, 0)
    if tail:
        return [f"    ... {len(lines) - keep} earlier lines left out"] + lines[len(lines) - keep:]
    return lines[:keep] + [f"    ... {len(lines) - keep} more lines left out"]


def render(stream, per_test=60, total=1500, max_line=2000):
    outputs, failed_tests, failed_packages, order = collect(read_events(stream))
    printed: list[str] = []
    budget = [total]

    def emit(line):
        if budget[0] <= 0:
            return False
        printed.append(line if len(line) <= max_line else line[:max_line] + " ...")
        budget[0] -= 1
        return True

    def section(title, lines):
        if not emit(title):
            return
        for line in lines:
            if not emit(line):
                return

    for path in failed_packages:
        build = outputs.get((path, BUILD), [])
        if build:
            section(f"=== build failure of {path}: {len(build)} compiler lines", capped(build, per_test))
    for package, test in failed_tests:
        own = outputs.get((package, test), [])
        lines = report_lines(own)
        if lines:
            section(f"=== failure of {test} ({package}): {len(lines)} report lines of {len(own)} output lines", capped(lines, per_test))
        else:
            section(f"=== failure of {test} ({package}): no report line, the last of its {len(own)} output lines", capped(own, per_test, tail=True))
    for package in failed_packages:
        own = outputs.get((package, ""), [])
        if own:
            section(f"=== package output of {package}: the last of its {len(own)} lines", capped(own, per_test, tail=True))
    failing = set(failed_tests) | {(p, "") for p in failed_packages}
    rest = [line for package, test, line in order if (package, test) in failing]
    if rest and budget[0] > 1:
        section(f"=== whole output of the failing tests, in event order ({len(rest)} lines)", rest)
    if budget[0] <= 0:
        printed.append(f"... the log is cut at {total} lines; every event is in the unit-results-diagnostics artifact")
    return printed


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("events", help="go test -json output file")
    parser.add_argument("--per-test", type=int, default=60, help="lines per failing test (default 60)")
    parser.add_argument("--total", type=int, default=1500, help="lines in all (default 1500)")
    parser.add_argument("--max-line", type=int, default=2000, help="characters per line (default 2000)")
    args = parser.parse_args(argv)
    with open(args.events, encoding="utf-8", errors="replace") as f:
        lines = render(f, args.per_test, args.total, args.max_line)
    sys.stdout.write("".join(line + "\n" for line in lines))
    return 0


if __name__ == "__main__":
    sys.exit(main())
