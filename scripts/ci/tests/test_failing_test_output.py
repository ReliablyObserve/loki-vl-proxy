"""failing_test_output.py: a failing test's own message reaches the job log, whatever it logged before (#2164)."""
import io
import json
import unittest
from pathlib import Path

from scripts.ci import failing_test_output as fto

REPO = Path(__file__).resolve().parents[3]
CI = (REPO / ".github" / "workflows" / "ci.yaml").read_text()
PKG = "github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"


def out(test, line, package=PKG):
    event = {"Action": "output", "Package": package, "Output": line + "\n"}
    if test:
        event["Test"] = test
    return event


def act(action, test="", package=PKG):
    event = {"Action": action, "Package": package}
    if test:
        event["Test"] = test
    return event


def stream(events, extra_lines=()):
    return io.StringIO("".join(json.dumps(e) + "\n" for e in events) + "".join(extra_lines))


def noisy_failure(test="TestNoisy", noise=500):
    """A test that logs noise lines, then fails with a two-line message."""
    events = [out(test, f"=== RUN   {test}")]
    events += [out(test, f'level=error msg="upstream answered 500" n={i}') for i in range(noise)]
    events += [
        out(test, "    query_range_test.go:42: the answer differs from Loki:"),
        out(test, "         got: 1"),
        out(test, "        want: 2"),
        out(test, f"--- FAIL: {test} (0.01s)"),
        act("fail", test),
    ]
    return events


class FailingTestOutputTest(unittest.TestCase):
    def test_the_failure_message_is_kept_after_more_than_400_noise_lines(self):
        events = noisy_failure() + [out("", "FAIL"), out("", f"FAIL\t{PKG}\t1.0s"), act("fail")]
        lines = fto.render(stream(events))
        text = "\n".join(lines)
        self.assertIn("query_range_test.go:42: the answer differs from Loki:", text)
        self.assertIn("        want: 2", text)
        self.assertIn("--- FAIL: TestNoisy", text)
        # The report comes before any noise line, and the log stays bounded.
        first_noise = next(i for i, l in enumerate(lines) if "upstream answered 500" in l)
        self.assertLess(lines.index("    query_range_test.go:42: the answer differs from Loki:"), first_noise)
        self.assertLessEqual(len(lines), 1500 + 1)

    def test_a_subtest_failure_comes_before_its_parent(self):
        events = [
            out("TestParent", "=== RUN   TestParent"),
            out("TestParent/case", "=== RUN   TestParent/case"),
            out("TestParent/case", "    parent_test.go:9: wrong status 502, Loki answered 400"),
            out("TestParent/case", "--- FAIL: TestParent/case (0.00s)"),
            act("fail", "TestParent/case"),
            out("TestParent", "--- FAIL: TestParent (0.00s)"),
            act("fail", "TestParent"),
        ]
        lines = fto.render(stream(events))
        sub = next(i for i, l in enumerate(lines) if l.startswith("=== failure of TestParent/case"))
        parent = next(i for i, l in enumerate(lines) if l.startswith("=== failure of TestParent ("))
        self.assertLess(sub, parent)
        self.assertEqual(lines[sub + 1], "    parent_test.go:9: wrong status 502, Loki answered 400")

    def test_each_test_is_capped_and_the_total_is_bounded(self):
        events = []
        for n in range(40):
            test = f"TestMany{n}"
            events += [out(test, f"    many_test.go:{i}: mismatch {i}") for i in range(100)]
            events += [out(test, f"--- FAIL: {test} (0.00s)"), act("fail", test)]
        lines = fto.render(stream(events), per_test=10, total=200)
        self.assertLessEqual(len(lines), 201)
        self.assertIn("    ... 92 more lines left out", lines)
        self.assertTrue(lines[-1].startswith("... the log is cut at 200 lines"))
        # Every test's first message fits in before the cut for the first ones.
        self.assertIn("    many_test.go:0: mismatch 0", lines[1])

    def test_a_panic_keeps_its_stack(self):
        events = [out("TestPanics", "noise") for _ in range(30)] + [
            out("TestPanics", "--- FAIL: TestPanics (0.00s)"),
            out("TestPanics", "panic: assignment to entry in nil map [recovered]"),
            out("TestPanics", ""),
            out("TestPanics", "goroutine 6 [running]:"),
            out("TestPanics", "example.com/x.TestPanics(0x0)"),
            act("fail", "TestPanics"),
        ]
        lines = fto.render(stream(events))
        self.assertIn("panic: assignment to entry in nil map [recovered]", lines)
        self.assertIn("goroutine 6 [running]:", lines)
        self.assertLess(lines.index("goroutine 6 [running]:"), lines.index("noise"))

    def test_a_test_without_report_lines_shows_its_tail(self):
        events = [out("TestQuiet", f"line {i}") for i in range(100)] + [act("fail", "TestQuiet")]
        lines = fto.render(stream(events), per_test=5)
        self.assertEqual(lines[1:6], ["    ... 96 earlier lines left out", "line 96", "line 97", "line 98", "line 99"])

    def test_the_package_output_of_a_timeout_is_shown(self):
        events = [
            out("TestSlow", "=== RUN   TestSlow"),
            out("", "panic: test timed out after 50m0s"),
            out("", "\trunning tests:"),
            out("", "\t\tTestSlow (50m0s)"),
            out("", f"FAIL\t{PKG}\t3000.1s"),
            act("fail"),
        ]
        lines = fto.render(stream(events))
        self.assertTrue(any(l.startswith(f"=== package output of {PKG}") for l in lines))
        self.assertIn("panic: test timed out after 50m0s", lines)
        self.assertIn("\t\tTestSlow (50m0s)", lines)

    def test_other_lines_are_skipped_and_long_lines_cut(self):
        events = [
            out("TestLong", "    long_test.go:1: " + "x" * 5000),
            out("TestLong", "--- FAIL: TestLong (0.00s)"),
            act("fail", "TestLong"),
        ]
        lines = fto.render(stream(events, extra_lines=["not json\n", "{broken\n"]), max_line=100)
        long = next(l for l in lines if "long_test.go:1:" in l)
        self.assertEqual(len(long), 100 + len(" ..."))
        self.assertNotIn("not json", "\n".join(lines))

    def test_a_compile_error_is_shown(self):
        path = PKG + " [" + PKG + ".test]"
        events = [
            {"Action": "build-output", "ImportPath": path, "Output": "# " + path + "\n"},
            {"Action": "build-output", "ImportPath": path, "Output": "internal/proxy/x.go:3:23: cannot use \"s\" as int value\n"},
            {"Action": "build-fail", "ImportPath": path},
            out("", f"FAIL\t{PKG} [build failed]"),
            act("fail"),
        ]
        lines = fto.render(stream(events))
        self.assertEqual(lines[0], f"=== build failure of {path}: 2 compiler lines")
        self.assertIn("internal/proxy/x.go:3:23: cannot use \"s\" as int value", lines)
        self.assertIn(f"FAIL\t{PKG} [build failed]", lines)

    def test_nothing_is_printed_without_a_failure(self):
        events = [out("TestOK", "fine"), act("pass", "TestOK"), act("pass")]
        self.assertEqual(fto.render(stream(events)), [])


class WorkflowWiringTest(unittest.TestCase):
    def unit_step(self):
        start = CI.index("      - name: Unit tests\n")
        return CI[start:CI.index("\n      - name:", start + 1)]

    def test_the_unit_step_prints_the_failing_tests_report(self):
        step = self.unit_step()
        self.assertIn("python3 scripts/ci/failing_test_output.py unit-results-full.json", step)
        self.assertNotIn("head -400", step)

    def test_this_test_runs_in_ci(self):
        self.assertIn("scripts.ci.tests.test_failing_test_output", CI)


if __name__ == "__main__":
    unittest.main()
