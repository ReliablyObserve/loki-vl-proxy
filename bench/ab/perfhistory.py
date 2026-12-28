"""Calls of test/perf/cmd/perfhistory, the Go program that keeps the A/B history and judges the smoke's cache reuse.

The logic is in Go (test/perf/history). daily.py and smoke.py only hand it files and read what it writes or prints.
It runs from the root of the repository, with the Go toolchain the A/B run already needs.
"""
import contextlib
import json
import os
import subprocess
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
BIN_ENV = "PERFHISTORY_BIN"
GO_RUN = ["go", "run", "./test/perf/cmd/perfhistory"]


def run(*args):
    """The standard output of `perfhistory args`: run with `go run`, or from the binary $PERFHISTORY_BIN names. Its own
    messages go to this process's standard error; a failure raises subprocess.CalledProcessError."""
    command = [os.environ[BIN_ENV]] if os.environ.get(BIN_ENV) else GO_RUN
    return subprocess.run([*command, *args], cwd=ROOT, check=True, stdout=subprocess.PIPE, text=True).stdout


@contextlib.contextmanager
def summary_files(summaries):
    """The summaries as files, in their order, for the length of the block."""
    with tempfile.TemporaryDirectory() as directory:
        paths = []
        for n, summary in enumerate(summaries):
            paths.append(os.path.join(directory, f"summary-{n}.json"))
            with open(paths[-1], "w") as f:
                json.dump(summary, f)
        yield paths


def append(summaries, directory, commit=""):
    """Add the summaries' lines to the history in directory; the sets that gained a line, each once, in order."""
    with summary_files(summaries) as paths:
        out = run("append", "-dir", directory, "-commit", commit, *paths).splitlines()
    return list(dict.fromkeys(s["set"] for s, line in zip(summaries, out) if line.startswith("appended to ")))


def reuse(summaries, directory):
    """The cache reuse of the summaries, judged against the reuse history in directory (perfhistory reuse)."""
    with summary_files(summaries) as paths:
        return json.loads(run("reuse", "-dir", directory, *paths))
