package main

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

func gunzip(t *testing.T, name string) []byte {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", name)) // #nosec G304 -- a fixture of this package
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	b, err := io.ReadAll(z)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// printed is what the command writes for a stream with these arguments.
func printed(t *testing.T, stream []byte, args ...string) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "events.json")
	if err := os.WriteFile(path, stream, 0o600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if status := run(append([]string{path}, args...), &stdout, &stderr); status != 0 {
		t.Fatalf("status %d: %s", status, stderr.String())
	}
	return stdout.Bytes()
}

// testdata holds inputs and what scripts/ci/failing_test_output.py printed for them, recorded before the script was
// removed: the events of failed CI unit-test runs (ci_*, cut to the failing tests and packages, which the script
// printed the same), hostile lines and limits, and a run of `go test -json -timeout=2s` that timed out.
func TestReplayAgainstTheRecordedPython(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("testdata", "replay.json"))
	if err != nil {
		t.Fatal(err)
	}
	var cases []struct {
		Input, Output string
		Args          []string
	}
	if err := json.Unmarshal(b, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases) < 29 {
		t.Fatalf("%d recorded cases", len(cases))
	}
	for _, c := range cases {
		got, want := printed(t, gunzip(t, c.Input+".jsonl.gz"), c.Args...), gunzip(t, c.Output)
		if !bytes.Equal(got, want) {
			t.Errorf("%s %v: %d bytes, the script printed %d\n%s", c.Input, c.Args, len(got), len(want), got)
		}
	}
}

// The recorded run holds two packages that timed out (a hanging subtest; hanging parallel tests after a failed one)
// and two that passed. The script printed none of the panics.
func TestATimeoutIsPrintedWithItsRunningTests(t *testing.T) {
	stream, before := gunzip(t, "timeout.jsonl.gz"), gunzip(t, "timeout.python.out.gz")
	if bytes.Contains(before, []byte(timeoutPrefix)) {
		t.Fatal("the recorded script output already holds the panic; the fixture shows nothing")
	}
	got := printed(t, stream)
	added, ok := bytes.CutPrefix(got, before)
	if !ok {
		t.Fatalf("the script's output is not kept as it was:\n%s", got)
	}
	want := timeoutSections
	if string(added) != want {
		t.Errorf("added:\n%q\nwant:\n%q", added, want)
	}
	// A log cut at --total still ends with the timeouts.
	if tight := printed(t, stream, "--total", "3"); !bytes.HasSuffix(tight, []byte(want)) {
		t.Errorf("the cut log lost the timeouts:\n%s", tight)
	}
}

func TestATimeoutSectionIsCappedAndOnlyOfAFailingPackage(t *testing.T) {
	var events []event
	for _, p := range []string{"failing", "passing"} {
		events = append(events, out(p, "T", "panic: test timed out after 1s"), out(p, "T", "\trunning tests:"))
		for range 10 {
			events = append(events, out(p, "T", "\t\tT (1s)"))
		}
		events = append(events, out(p, "T", ""), out(p, "T", "\t\tnot part of the list"))
	}
	events = append(events, event{Action: "fail", Package: "failing"}, event{Action: "pass", Package: "passing"})
	got := rendered(t, limits{perTest: 4, total: 0, maxLine: 2000}, events...)
	want := []string{
		"... the log is cut at 0 lines; every event is in the test diagnostics artifact",
		"=== test timeout in failing", "panic: test timed out after 1s", "\trunning tests:", "\t\tT (1s)", "    ... 9 more lines left out",
	}
	if !slices.Equal(got, want) {
		t.Errorf("got %q", got)
	}
}

type event struct {
	Action     string `json:",omitempty"`
	Package    string `json:",omitempty"`
	Test       string `json:",omitempty"`
	Output     string `json:",omitempty"`
	ImportPath string `json:",omitempty"`
}

func out(pkg, test, line string) event {
	return event{Action: "output", Package: pkg, Test: test, Output: line + "\n"}
}

func stream(events ...event) io.Reader {
	var b strings.Builder
	for _, e := range events {
		line, _ := json.Marshal(e)
		b.Write(line)
		b.WriteByte('\n')
	}
	return strings.NewReader(b.String())
}

var defaults = limits{perTest: 60, total: 1500, maxLine: 2000}

func rendered(t *testing.T, l limits, events ...event) []string {
	t.Helper()
	lines, err := render(stream(events...), l)
	if err != nil {
		t.Fatal(err)
	}
	return lines
}

// noisyFailure is a test that logs noise lines, then fails with a two-line message.
func noisyFailure(noise int) []event {
	events := []event{out("p", "TestNoisy", "=== RUN   TestNoisy")}
	for range noise {
		events = append(events, out("p", "TestNoisy", `level=error msg="upstream answered 500"`))
	}
	return append(events,
		out("p", "TestNoisy", "    query_range_test.go:42: the answer differs from Loki:"),
		out("p", "TestNoisy", "         got: 1"),
		out("p", "TestNoisy", "        want: 2"),
		out("p", "TestNoisy", "--- FAIL: TestNoisy (0.01s)"),
		event{Action: "fail", Package: "p", Test: "TestNoisy"})
}

// A failing test's own message reaches the job log, whatever it logged before (issue #2164).
func TestTheFailureMessageComesBeforeTheNoise(t *testing.T) {
	got := rendered(t, defaults, noisyFailure(500)...)
	at := slices.Index(got, "    query_range_test.go:42: the answer differs from Loki:")
	noise := slices.IndexFunc(got, func(l string) bool { return strings.Contains(l, "upstream answered 500") })
	if at < 0 || noise < at || !slices.Contains(got, "        want: 2") || !slices.Contains(got, "--- FAIL: TestNoisy (0.01s)") || len(got) > 1501 {
		t.Errorf("message at %d, noise at %d, %d lines", at, noise, len(got))
	}
}

func TestEachTestIsCappedAndTheTotalIsBounded(t *testing.T) {
	got := string(printed(t, gunzip(t, "many.jsonl.gz"), "--per-test", "10", "--total", "200"))
	lines := strings.Split(strings.TrimSuffix(got, "\n"), "\n")
	if len(lines) != 201 || !slices.Contains(lines, "    ... 92 more lines left out") ||
		lines[1] != "    many_test.go:0: mismatch 0" || lines[200] != "... the log is cut at 200 lines; every event is in the test diagnostics artifact" {
		t.Errorf("%d lines:\n%s", len(lines), got)
	}
}

func TestAPanicKeepsItsStack(t *testing.T) {
	events := []event{out("p", "TestPanics", "noise")}
	for _, l := range []string{"--- FAIL: TestPanics (0.00s)", "panic: assignment to entry in nil map [recovered]", "", "goroutine 6 [running]:"} {
		events = append(events, out("p", "TestPanics", l))
	}
	got := rendered(t, defaults, append(events, event{Action: "fail", Package: "p", Test: "TestPanics"})...)
	if at := slices.Index(got, "goroutine 6 [running]:"); at < 0 || at > slices.Index(got, "noise") {
		t.Errorf("got %q", got)
	}
}

func TestACompileErrorIsShown(t *testing.T) {
	got := rendered(t, defaults,
		event{Action: "build-output", ImportPath: "p [p.test]", Output: "# p [p.test]\n"},
		event{Action: "build-output", ImportPath: "p [p.test]", Output: "x.go:3:23: cannot use \"s\" as int value\n"},
		event{Action: "build-fail", ImportPath: "p [p.test]"},
		out("p", "", "FAIL\tp [build failed]"),
		event{Action: "fail", Package: "p"},
	)
	if len(got) == 0 || got[0] != "=== build failure of p [p.test]: 2 compiler lines" ||
		!slices.Contains(got, "x.go:3:23: cannot use \"s\" as int value") || !slices.Contains(got, "FAIL\tp [build failed]") {
		t.Errorf("got %q", got)
	}
}

func TestArguments(t *testing.T) {
	path, l, err := parseArgs([]string{"--per-test=3", "events.json", "--total", "400", "--max-line", "9"})
	if err != nil || path != "events.json" || l != (limits{perTest: 3, total: 400, maxLine: 9}) {
		t.Errorf("%q %+v %v", path, l, err)
	}
	if _, l, err := parseArgs([]string{"events.json"}); err != nil || l != defaults {
		t.Errorf("%+v %v", l, err)
	}
	for _, args := range [][]string{nil, {"a", "b"}, {"a", "--total"}, {"a", "--total", "x"}, {"a", "--nope"}} {
		var stderr bytes.Buffer
		if status := run(args, io.Discard, &stderr); status != 2 || stderr.Len() == 0 {
			t.Errorf("%q: status %d, %q", args, status, stderr.String())
		}
	}
	var stderr bytes.Buffer
	if status := run([]string{filepath.Join(t.TempDir(), "absent")}, io.Discard, &stderr); status != 1 || stderr.Len() == 0 {
		t.Errorf("an absent file: status %d, %q", status, stderr.String())
	}
	stderr.Reset()
	if status := run([]string{t.TempDir()}, io.Discard, &stderr); status != 1 || stderr.Len() == 0 {
		t.Errorf("an unreadable file: status %d, %q", status, stderr.String())
	}
}
