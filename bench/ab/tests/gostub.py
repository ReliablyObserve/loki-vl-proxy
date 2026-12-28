"""A stand-in for test/perf/cmd/perfhistory, for the tests of the Python call sites (perfhistory.run)."""
import json
import os
from unittest import mock

import perfhistory

EMPTY_REUSE = {
    "reuse": {"rows": 0, "cold_vl_calls": 0.0, "repeat_vl_calls": 0.0, "repeat_vl_bytes": 0.0, "cold_vl_bytes": 0.0,
              "repeat_without_vl_calls": 0, "exact_rows": 0, "exact_repeat_vl_calls": 0.0, "exact_without_vl_calls": 0,
              "exact_problems": 0},
    "exact_repeat_called": [], "reuse_lost": [], "reuse_rows": {}}


class Go:
    """Records every call as its arguments, and the summaries it was given; answers from `answers` by subcommand."""

    def __init__(self, **answers):
        self.calls, self.summaries, self.answers = [], [], {"reuse": json.dumps(EMPTY_REUSE), **answers}

    def __call__(self, *args):
        self.calls.append(args)
        files = [a for a in args if a.endswith(".json") and os.path.basename(a).startswith("summary-")]
        for path in files:
            with open(path) as f:
                self.summaries.append(json.load(f))
        answer = self.answers.get(args[0], "")
        if callable(answer):
            answer = answer(args)
        if args[0] == "append" and not answer:
            answer = "".join(f"appended to {args[args.index('-dir') + 1]}/{n}.jsonl\n" for n, _ in enumerate(files))
        return answer

    def patch(self):
        return mock.patch.object(perfhistory, "run", self)

    def named(self, name):
        return [c for c in self.calls if c[0] == name]
