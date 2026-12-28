package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/json"
	"io"
	"math"
	"strconv"
	"strings"
)

func newLines(r io.Reader) *bufio.Scanner {
	scan := bufio.NewScanner(r)
	scan.Buffer(make([]byte, 64<<10), maxLine)
	return scan
}

// identity is a test or a coverage block by a digest of its names: 16 bytes whatever the length of the names.
type identity [16]byte

func identify(parts ...string) identity {
	h := sha256.New()
	for _, p := range parts {
		_, _ = io.WriteString(h, p)
		_, _ = h.Write([]byte{0})
	}
	return identity(h.Sum(nil)[:16])
}

// testCounts is what is kept of a run's test events: counts, and the names of the first failures.
type testCounts struct {
	Scope          string   `json:"scope"`
	Passed         int      `json:"passed"`
	Failed         int      `json:"failed"`
	Skipped        int      `json:"skipped"`
	TopLevelPassed int      `json:"top_level_passed"`
	SubtestsPassed int      `json:"subtests_passed"`
	Packages       int      `json:"packages"`
	FailedNames    []string `json:"failed_names,omitempty"`
}

const maxFailedNames = 30

type testState struct {
	action  byte // p, f or s
	subtest bool
	order   int32
}

// testEvents reduces test events to one outcome per test: the last one, but a test that failed once stays failed.
type testEvents struct {
	seen     map[identity]testState
	packages map[string]struct{}
	failed   []failedName // the first maxFailedNames by order
}

type failedName struct {
	order int32
	name  string
}

func newTestEvents() *testEvents {
	return &testEvents{seen: map[identity]testState{}, packages: map[string]struct{}{}}
}

func (e *testEvents) add(pkg, test, action string) error {
	id := identify(pkg, test)
	state, known := e.seen[id]
	if !known {
		if len(e.seen) >= maxIdentities {
			return fail("limit", "more than %d tests", maxIdentities)
		}
		state = testState{subtest: strings.Contains(test, "/"), order: int32(len(e.seen))} // #nosec G115 -- below maxIdentities
		if _, ok := e.packages[pkg]; !ok {
			e.packages[strings.Clone(pkg)] = struct{}{}
		}
	}
	if state.action == 'f' {
		return nil
	}
	state.action = action[0]
	e.seen[id] = state
	if state.action == 'f' {
		at := len(e.failed)
		for at > 0 && e.failed[at-1].order > state.order {
			at--
		}
		if at < maxFailedNames {
			e.failed = append(e.failed, failedName{})
			copy(e.failed[at+1:], e.failed[at:])
			e.failed[at] = failedName{state.order, pkg + ":" + test}
			e.failed = first(e.failed, maxFailedNames)
		}
	}
	return nil
}

func (e *testEvents) counts() *testCounts {
	c := &testCounts{Scope: "internal packages (existing CI artifact)", Packages: len(e.packages)}
	for _, s := range e.seen {
		switch {
		case s.action == 'f':
			c.Failed++
		case s.action == 's':
			c.Skipped++
		case s.subtest:
			c.Passed++
			c.SubtestsPassed++
		default:
			c.Passed++
			c.TopLevelPassed++
		}
	}
	for _, f := range e.failed {
		c.FailedNames = append(c.FailedNames, f.name)
	}
	return c
}

// unitTests counts the tests of `go test -json` output.
func unitTests(s *stream) (*testCounts, error) {
	events := newTestEvents()
	err := s.lines(func(line []byte) error {
		var event *struct {
			Action  string
			Package *string
			Test    string
		}
		if json.Unmarshal(line, &event) != nil || event == nil {
			return fail("format", "%s has a line that is not a test event", s.name)
		}
		if event.Test == "" || !oneOf(event.Action, "pass", "fail", "skip") {
			return nil
		}
		if event.Package == nil {
			return fail("format", "%s has a test event without a package", s.name)
		}
		return events.add(*event.Package, event.Test, event.Action)
	})
	if err != nil {
		return nil, err
	}
	return events.counts(), nil
}

// coverage is the percentage of statements a Go coverage profile covers; nil for a profile without statements. A block
// listed twice counts once, covered when either is.
func coverage(s *stream) (*float64, error) {
	type block struct {
		statements int32
		hit        bool
	}
	blocks, head := map[identity]block{}, true
	bad := func() error { return fail("format", "%s is not a Go coverage profile", s.name) }
	err := s.lines(func(line []byte) error {
		if head {
			head = false
			return nil
		}
		row := string(line)
		count := strings.LastIndexByte(row, ' ')
		if count < 0 {
			return bad()
		}
		size := strings.LastIndexByte(row[:count], ' ')
		if size < 0 {
			return bad()
		}
		statements, err1 := strconv.ParseInt(row[size+1:count], 10, 32)
		hits, err2 := strconv.ParseInt(row[count+1:], 10, 64)
		if err1 != nil || err2 != nil || statements < 0 || hits < 0 {
			return bad()
		}
		id := identify(row[:size])
		old, known := blocks[id]
		if known && int64(old.statements) != statements {
			return bad()
		}
		if !known && len(blocks) >= maxIdentities {
			return fail("limit", "%s has more than %d blocks", s.name, maxIdentities)
		}
		blocks[id] = block{int32(statements), old.hit || hits > 0} // #nosec G115 -- parsed as 32 bits
		return nil
	})
	if err != nil {
		return nil, err
	}
	var covered, total int64
	for _, b := range blocks {
		total += int64(b.statements)
		if b.hit {
			covered += int64(b.statements)
		}
	}
	if total == 0 {
		return nil, nil
	}
	share := float64(100*covered) / float64(total)
	return &share, nil
}

func finite(f float64) bool { return !math.IsInf(f, 0) && !math.IsNaN(f) }
