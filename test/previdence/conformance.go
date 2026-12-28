package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"slices"
	"strings"
	"unicode/utf8"
)

// shownCases is how many recorded tests the comment lists, failures first.
const shownCases = 40

var outcomeRank = map[string]uint8{"not-run": 0, "skip": 1, "pass": 2, "incomplete": 3, "fail": 4}

// caseOrder is the place of an outcome in the comment's list.
var caseOrder = map[string]int{"fail": 0, "incomplete": 1, "skip": 2, "pass": 3}

// recordedCase is one test of the comment's list with the first registry items that name it.
type recordedCase struct {
	Package string   `json:"package"`
	Test    string   `json:"test"`
	Kind    string   `json:"kind"`
	Outcome string   `json:"outcome"`
	Items   []string `json:"items"`
}

func (c recordedCase) compare(o recordedCase) int {
	return cmp.Or(cmp.Compare(caseOrder[c.Outcome], caseOrder[o.Outcome]), cmp.Compare(c.Package, o.Package),
		cmp.Compare(c.Test, o.Test), cmp.Compare(c.Kind, o.Kind))
}

// conformance is what is kept of the recorded tests of the registry: how many tests had each outcome, and the cases
// to list. Tests and their subtests are separate populations. A test counts once however many items name it.
type conformance struct {
	Source   string         `json:"source"`
	Parents  map[string]int `json:"parents"`
	Subtests map[string]int `json:"subtests"`
	Observed int            `json:"observed"`
	Cases    []recordedCase `json:"cases"`
	Artifact string         `json:"artifact_url"`
}

type recordedTest struct {
	Commit   *string `json:"commit"`
	Recorded *string `json:"recorded"`
	childTest
	children []childTest
}

type childTest struct {
	Test    string   `json:"test"`
	Package string   `json:"package"`
	Outcome string   `json:"outcome"`
	Seconds *float64 `json:"seconds"`
}

var itemID = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9_.-]*(/[A-Za-z0-9_][A-Za-z0-9_.-]*)*$`)

func (t *childTest) valid(child bool) bool {
	rank, known := outcomeRank[t.Outcome]
	if child && (rank == 0 || t.Outcome == "incomplete") {
		known = false
	}
	return known && t.Test != "" && utf8.RuneCountInString(t.Test) <= 4096 && utf8.RuneCountInString(t.Package) <= 1024 &&
		t.Seconds != nil && *t.Seconds >= 0
}

// conformanceSummary reads the evidence twice, a row at a time: once for the outcome of every test, which depends on
// all the rows that name it, and once for the names and items of the few cases that are listed.
func conformanceSummary(s *stream, commit string) (*conformance, error) {
	parents, children := map[identity]uint8{}, map[identity]uint8{}
	keep := func(population map[identity]uint8, id identity, outcome string) error {
		old, known := population[id]
		if !known && len(parents)+len(children) >= maxIdentities {
			return fail("limit", "%s has more than %d tests", s.name, maxIdentities)
		}
		population[id] = max(old, outcomeRank[outcome])
		return nil
	}
	err := conformanceRows(s, commit, func(_ string, row *recordedTest) error {
		id := identify(row.Package, row.Test)
		if err := keep(parents, id, row.Outcome); err != nil {
			return err
		}
		if len(row.children) > 0 && parents[id] == outcomeRank["not-run"] {
			parents[id] = outcomeRank["incomplete"]
		}
		for _, c := range row.children {
			child := identify(row.Package, c.Test)
			if err := keep(children, child, c.Outcome); err != nil {
				return err
			}
			if children[child] == outcomeRank["fail"] {
				parents[id] = outcomeRank["fail"]
			}
		}
		return nil
	})
	if errors.Is(err, errNotJSON) {
		return nil, fail("format", "%s: not the evidence document", s.name)
	}
	if err != nil {
		return nil, err
	}
	names := make([]string, len(outcomeRank))
	out := &conformance{Source: commit, Parents: map[string]int{}, Subtests: map[string]int{}}
	for name, rank := range outcomeRank {
		names[rank] = name
		out.Parents[name] = 0
	}
	for _, name := range []string{"pass", "fail", "skip"} {
		out.Subtests[name] = 0
	}
	for _, rank := range parents {
		out.Parents[names[rank]]++
	}
	for _, rank := range children {
		out.Subtests[names[rank]]++
	}
	out.Observed = len(parents) + len(children) - out.Parents["not-run"]
	err = conformanceRows(s, commit, func(item string, row *recordedTest) error {
		out.list(recordedCase{row.Package, row.Test, "parent", names[parents[identify(row.Package, row.Test)]], []string{item}})
		for _, c := range row.children {
			out.list(recordedCase{row.Package, c.Test, "subtest", names[children[identify(row.Package, c.Test)]], []string{item}})
		}
		return nil
	})
	return out, err
}

// list keeps the first cases in the order of the comment. A case that once fell off the end can never come back, so
// what is listed has all its items.
func (c *conformance) list(row recordedCase) {
	if row.Outcome == "not-run" {
		return
	}
	at, known := slices.BinarySearchFunc(c.Cases, row, recordedCase.compare)
	switch {
	case known:
		items := c.Cases[at].Items
		if i, has := slices.BinarySearch(items, row.Items[0]); !has {
			c.Cases[at].Items = first(slices.Insert(items, i, row.Items[0]), 4)
		}
	case at < shownCases:
		c.Cases = first(slices.Insert(c.Cases, at, row), shownCases)
	}
}

// conformanceRows calls each with every row of every registry item, checked. Only one row is held at a time.
func conformanceRows(s *stream, commit string, each func(item string, row *recordedTest) error) error {
	bad := func(what string) error { return fail("format", "%s: %s", s.name, what) }
	return s.each(func(r io.Reader) error {
		dec := json.NewDecoder(r)
		seen := map[string]bool{}
		return firstFailure(bad("not the evidence document"), readObject(dec, func(key string) error {
			if seen[key] {
				return bad("a member is given twice")
			}
			seen[key] = true
			switch key {
			case "commit":
				var got string
				if err := dec.Decode(&got); err != nil || got != commit {
					return bad("recorded for another commit")
				}
			case "recorded":
				var got string
				if err := dec.Decode(&got); err != nil || got == "" || len(got) > 128 {
					return bad("no time of recording")
				}
			case "items":
				return readObject(dec, func(item string) error {
					if len(item) > 256 || !itemID.MatchString(item) {
						return bad("an invalid registry item")
					}
					return array(dec, func() error {
						row, err := readRow(dec)
						if err != nil {
							return firstFailure(bad("an invalid test row"), err)
						}
						if row.Commit == nil || *row.Commit != commit || row.Recorded == nil || *row.Recorded == "" || len(*row.Recorded) > 128 {
							return bad("a test row recorded for another commit")
						}
						if !row.valid(false) {
							return bad("an invalid test row")
						}
						for i := range row.children {
							if !row.children[i].valid(true) || !strings.HasPrefix(row.children[i].Test, row.Test+"/") {
								return bad("an invalid subtest")
							}
						}
						return each(item, row)
					})
				})
			default:
				return skip(dec)
			}
			return nil
		}), func() error {
			if !seen["commit"] || !seen["recorded"] || !seen["items"] {
				return bad("not the evidence document")
			}
			if _, err := dec.Token(); err != io.EOF {
				return bad("text after the document")
			}
			return nil
		})
	})
}

// firstFailure is err when it may be shown, else the failure that stands for it; nil when nothing failed, also not in
// the checks that follow.
func firstFailure(stand, err error, then ...func() error) error {
	if err != nil {
		if _, ok := err.(*failure); ok {
			return err
		}
		return stand
	}
	for _, check := range then {
		if err := check(); err != nil {
			return err
		}
	}
	return nil
}

func readRow(dec *json.Decoder) (*recordedTest, error) {
	row := &recordedTest{}
	err := readObject(dec, func(key string) error {
		switch key {
		case "commit":
			return dec.Decode(&row.Commit)
		case "recorded":
			return dec.Decode(&row.Recorded)
		case "test":
			return dec.Decode(&row.Test)
		case "package":
			return dec.Decode(&row.Package)
		case "outcome":
			return dec.Decode(&row.Outcome)
		case "seconds":
			return dec.Decode(&row.Seconds)
		case "subtests":
			row.children = nil
			return array(dec, func() error {
				if len(row.children) >= maxIdentities {
					return fail("limit", "a test has more than %d subtests", maxIdentities)
				}
				var c childTest
				err := dec.Decode(&c)
				row.children = append(row.children, c)
				return err
			})
		}
		return skip(dec)
	})
	return row, err
}

func skip(dec *json.Decoder) error {
	var ignored json.RawMessage
	return dec.Decode(&ignored)
}

// readObject reads a JSON object: member has to read the value of each key.
func readObject(dec *json.Decoder, member func(key string) error) error {
	if err := delim(dec, '{'); err != nil {
		return err
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := tok.(string)
		if !ok {
			return errNotJSON
		}
		if err := member(key); err != nil {
			return err
		}
	}
	return delim(dec, '}')
}

// readArray reads a JSON array: element has to read each element.
func array(dec *json.Decoder, element func() error) error {
	if err := delim(dec, '['); err != nil {
		return err
	}
	for dec.More() {
		if err := element(); err != nil {
			return err
		}
	}
	return delim(dec, ']')
}

var errNotJSON = fail("format", "not the expected JSON")

func delim(dec *json.Decoder, want json.Delim) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if tok != want {
		return errNotJSON
	}
	return nil
}
