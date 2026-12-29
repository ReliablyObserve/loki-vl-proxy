// failingoutput prints what each failing Go test reported, from `go test -json` events.
//
// The unit-test step used to print the head (400 lines) of the failing tests' whole output. A test that logs a lot
// (upstream error lines, request logs) filled those lines before its own failure message, which then showed only in
// the diagnostics artifact (issue #2164).
//
// It prints the compiler messages of a package that did not build, then, per failing test and in the order the tests
// failed (a subtest before its parent):
//  1. its report: the `--- FAIL` line and the lines the testing package wrote for it (`<file>.go:<line>: ...` from
//     t.Error/t.Fatal/t.Log, with their indented continuation lines) and a panic with its stack, or the tail of its
//     output when it has none, at most --per-test lines;
//  2. the tail of the package-level output of each failing package (panics outside a test, the `FAIL <package>`
//     line), at most --per-test;
//  3. with the lines left of --total, the failing tests' whole output in event order.
//
// Every line is cut at --max-line characters. Those sections are bounded by --total.
//
// After them it prints, per failing package whose test binary timed out, the `panic: test timed out` line and the
// running tests under it, at most --per-test lines. `go test -json` gives those lines to a test that gets no fail
// event, so the sections above do not hold them (lines given to the package itself are printed twice). They are
// outside --total, so that a long log cannot cut them off.
//
// Usage: go run ./test/failingoutput <go-test-json-file> [--per-test N] [--total N] [--max-line N]
package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyre"
)

var (
	// reportLine is a line the testing package writes for a test: "    file_test.go:12: message".
	reportLine = pyre.Pattern(`^\s+(?:\w|[./\\-])+\.go:\d+: `)
	failLine   = pyre.Pattern(`^\s*--- FAIL: `)
)

// timeoutPrefix starts the panic of a test binary that ran longer than -timeout.
const timeoutPrefix = "panic: test timed out after "

// buildKey is the test name under which an import path's compiler messages are kept (no test has this name).
const buildKey = "\x00build"

type testKey struct{ pkg, test string }

type outputLine struct {
	testKey
	text string
}

type results struct {
	outputs        map[testKey][]string // output lines; test "" is the package's own output
	failedTests    []testKey            // in the order they failed
	failedPackages []string             // packages with a failing package or build event
	order          []outputLine         // every output line in event order
}

type limits struct{ perTest, total, maxLine int }

// collect reads a `go test -json` stream line by line, as Python read the file, skipping every line that is not a JSON object. A compile error is a
// build-fail event of an import path; its messages are that path's build-output events.
func collect(stream io.Reader) (results, error) {
	r := results{outputs: map[testKey][]string{}}
	seenTest, seenPkg := map[testKey]bool{}, map[string]bool{}
	failPackage := func(p string) {
		if !seenPkg[p] {
			seenPkg[p] = true
			r.failedPackages = append(r.failedPackages, p)
		}
	}
	add := func(raw string) {
		raw = pyre.Strip(raw)
		if !strings.HasPrefix(raw, "{") {
			return
		}
		var event map[string]any
		if json.Unmarshal([]byte(raw), &event) != nil {
			return
		}
		str := func(name string) string { s, _ := event[name].(string); return s }
		key := testKey{str("Package"), str("Test")}
		switch str("Action") {
		case "build-output":
			k := testKey{str("ImportPath"), buildKey}
			r.outputs[k] = append(r.outputs[k], strings.TrimRight(str("Output"), "\n"))
		case "build-fail":
			failPackage(str("ImportPath"))
		case "output":
			line := strings.TrimRight(str("Output"), "\n")
			r.outputs[key] = append(r.outputs[key], line)
			r.order = append(r.order, outputLine{key, line})
		case "fail":
			if key.test == "" {
				failPackage(key.pkg)
			} else if !seenTest[key] {
				seenTest[key] = true
				r.failedTests = append(r.failedTests, key)
			}
		}
	}
	lines := bufio.NewReader(stream)
	for {
		b, err := lines.ReadBytes('\n')
		// No UTF-8 sequence and no CRLF crosses a LF, so each line decodes as the whole file would.
		for _, raw := range strings.Split(pyre.Text(b), "\n") {
			add(raw)
		}
		if errors.Is(err, io.EOF) {
			return r, nil
		}
		if err != nil {
			return r, err
		}
	}
}

// reportLines is the lines the testing package wrote for a test, with their continuations, and a panic with its stack
// (every line from `panic:` or `fatal error:` on).
func reportLines(lines []string) []string {
	var out []string
	inside := false
	for i, line := range lines {
		switch {
		case strings.HasPrefix(line, "panic: ") || strings.HasPrefix(line, "fatal error: "):
			return append(out, lines[i:]...)
		case failLine.MatchString(line) || reportLine.MatchString(line):
			out = append(out, line)
			inside = true
		case inside && (strings.HasPrefix(line, "        ") || strings.HasPrefix(line, "\t\t")):
			out = append(out, line) // a continuation line of a multi-line message
		default:
			inside = false
		}
	}
	return out
}

// capped is at most limit lines (the last ones when tail), with a note of the rest.
func capped(lines []string, limit int, tail bool) []string {
	if len(lines) <= limit {
		return lines
	}
	keep := max(limit-1, 0)
	if tail {
		return append([]string{fmt.Sprintf("    ... %d earlier lines left out", len(lines)-keep)}, lines[len(lines)-keep:]...)
	}
	return append(append([]string{}, lines[:keep]...), fmt.Sprintf("    ... %d more lines left out", len(lines)-keep))
}

// cut is the line, cut after maxLine characters. A negative maxLine drops that many characters from the end.
func cut(line string, maxLine int) string {
	n := utf8.RuneCountInString(line)
	if n <= maxLine {
		return line
	}
	keep := maxLine
	if keep < 0 {
		keep = max(n+keep, 0)
	}
	end := 0
	for ; keep > 0; keep-- {
		_, w := utf8.DecodeRuneInString(line[end:])
		end += w
	}
	return line[:end] + " ..."
}

// render is the lines to print for a stream.
func render(stream io.Reader, l limits) ([]string, error) {
	r, err := collect(stream)
	if err != nil {
		return nil, err
	}
	return append(r.failures(l), r.timeouts(l)...), nil
}

// failures is the failing tests and packages, within --total lines.
func (r results) failures(l limits) []string {
	var printed []string
	budget := l.total
	emit := func(line string) bool {
		if budget <= 0 {
			return false
		}
		printed = append(printed, cut(line, l.maxLine))
		budget--
		return true
	}
	section := func(title string, lines []string) {
		if !emit(title) {
			return
		}
		for _, line := range lines {
			if !emit(line) {
				return
			}
		}
	}

	for _, path := range r.failedPackages {
		if build := r.outputs[testKey{path, buildKey}]; len(build) > 0 {
			section(fmt.Sprintf("=== build failure of %s: %d compiler lines", path, len(build)), capped(build, l.perTest, false))
		}
	}
	failing := map[testKey]bool{}
	for _, k := range r.failedTests {
		failing[k] = true
		own := r.outputs[k]
		if lines := reportLines(own); len(lines) > 0 {
			section(fmt.Sprintf("=== failure of %s (%s): %d report lines of %d output lines", k.test, k.pkg, len(lines), len(own)), capped(lines, l.perTest, false))
		} else {
			section(fmt.Sprintf("=== failure of %s (%s): no report line, the last of its %d output lines", k.test, k.pkg, len(own)), capped(own, l.perTest, true))
		}
	}
	for _, p := range r.failedPackages {
		failing[testKey{p, ""}] = true
		if own := r.outputs[testKey{p, ""}]; len(own) > 0 {
			section(fmt.Sprintf("=== package output of %s: the last of its %d lines", p, len(own)), capped(own, l.perTest, true))
		}
	}
	var rest []string
	for _, o := range r.order {
		if failing[o.testKey] {
			rest = append(rest, o.text)
		}
	}
	if len(rest) > 0 && budget > 1 {
		section(fmt.Sprintf("=== whole output of the failing tests, in event order (%d lines)", len(rest)), rest)
	}
	if budget <= 0 {
		printed = append(printed, fmt.Sprintf("... the log is cut at %d lines; every event is in the test diagnostics artifact", l.total))
	}
	return printed
}

// timeouts is, per failing package that timed out, the panic line and the running tests under it, whatever test the
// events give those lines to.
func (r results) timeouts(l limits) []string {
	var printed []string
	for _, p := range r.failedPackages {
		var lines []string
		inside := false
		for _, o := range r.order {
			if o.pkg != p {
				continue
			}
			switch {
			case strings.HasPrefix(o.text, timeoutPrefix):
				lines = append(lines, o.text)
				inside = true
			case inside && (o.text == "\trunning tests:" || strings.HasPrefix(o.text, "\t\t")):
				lines = append(lines, o.text)
			default:
				inside = false
			}
		}
		if len(lines) == 0 {
			continue
		}
		printed = append(printed, cut("=== test timeout in "+p, l.maxLine))
		for _, line := range capped(lines, l.perTest, false) {
			printed = append(printed, cut(line, l.maxLine))
		}
	}
	return printed
}

// parseArgs reads the event file and the limits; a flag may follow the file.
func parseArgs(args []string) (string, limits, error) {
	l := limits{perTest: 60, total: 1500, maxLine: 2000}
	flags := map[string]*int{"--per-test": &l.perTest, "--total": &l.total, "--max-line": &l.maxLine}
	var files []string
	for i := 0; i < len(args); i++ {
		name, value, joined := strings.Cut(args[i], "=")
		target, ok := flags[name]
		if !ok {
			if strings.HasPrefix(args[i], "-") {
				return "", l, fmt.Errorf("unrecognized argument: %s", args[i])
			}
			files = append(files, args[i])
			continue
		}
		if !joined {
			if i++; i == len(args) {
				return "", l, fmt.Errorf("argument %s: expected one argument", name)
			}
			value = args[i]
		}
		n, err := strconv.Atoi(value)
		if err != nil {
			return "", l, fmt.Errorf("argument %s: invalid int value: %q", name, value)
		}
		*target = n
	}
	if len(files) != 1 {
		return "", l, errors.New("expected one go test -json output file")
	}
	return files[0], l, nil
}

// run prints the report and gives the exit status: 1 when the file cannot be read or the report written, 2 on bad
// arguments.
func run(args []string, stdout, stderr io.Writer) int {
	path, l, err := parseArgs(args)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "usage: failingoutput <go-test-json-file> [--per-test N] [--total N] [--max-line N]\n%v\n", err)
		return 2
	}
	f, err := os.Open(path) // #nosec G304 -- the file the caller names
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	defer func() { _ = f.Close() }()
	report, err := render(f, l)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	w := bufio.NewWriter(stdout)
	for _, line := range report {
		_, _ = w.WriteString(line)
		_ = w.WriteByte('\n')
	}
	if err := w.Flush(); err != nil {
		_, _ = fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}

func main() { os.Exit(run(os.Args[1:], os.Stdout, os.Stderr)) }
