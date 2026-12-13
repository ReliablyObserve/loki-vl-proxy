package logsql

import (
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// conformance: semantics/regexp-line-filter-exact-below-vl-1-56
func TestPipeSequenceLocation(t *testing.T) {
	literal := `| format if (level:*) ` + "`<level>`" + ` as copied keep_original_fields | filter copied:*`
	s, err := CompilePipeSequence(literal)
	if err != nil {
		t.Fatal(err)
	}
	before := (&Query{Pipes: s.variants[0]}).String()
	adjacent := func(p Pipe) bool {
		d, ok := p.(PipeDelete)
		return ok && reflect.DeepEqual(d.Labels, []string{"scratch"})
	}
	queries := []string{
		`app:="a" ` + literal + ` | delete scratch | stats count()`,
		`app:="a" ` + strings.TrimPrefix(before, "*") + ` | delete scratch | stats count()`,
	}
	for i, query := range queries {
		loc, ok := LocatePipeSequence(query, []*PipeSequence{s}, adjacent)
		if !ok || loc.Sequence != 0 || loc.Base != `app:="a"` || loc.Canonical != (i == 1) {
			t.Fatalf("query%d: location=%+v found=%t", i, loc, ok)
		}
		if !strings.HasSuffix(strings.TrimSpace(loc.BoundaryText[:loc.BoundaryAfter]), "| delete scratch") || !strings.HasPrefix(strings.TrimSpace(loc.BoundaryText[loc.BoundaryAfter:]), "| stats ") {
			t.Fatalf("wrong adjacent boundary: %+v", loc)
		}
		if !strings.HasPrefix(strings.TrimSpace(loc.Rest), "| delete scratch") {
			t.Fatal("the optional adjacent pipe disappeared from the replacement tail")
		}
	}
	if got := (&Query{Pipes: s.variants[0]}).String(); got != before {
		t.Fatal("locating mutated the compiled sequence")
	}
	for name, query := range map[string]string{
		"quoted":     `app:="a" | format ` + strconv.Quote(literal) + ` as copied`,
		"unknown":    `app:="a" | future_unknown ` + literal,
		"duplicate":  `app:="a" ` + literal + " " + literal,
		"mixed":      `app:="a" ` + literal + " " + strings.TrimPrefix(before, "* "),
		"incomplete": `app:="a" | filter copied:*`,
		"nested":     `app:in(app:="a" ` + literal + ` | fields app)`,
	} {
		if _, ok := LocatePipeSequence(query, []*PipeSequence{s}, adjacent); ok {
			t.Errorf("%s is not one complete top-level sequence", name)
		}
	}
}

// conformance: semantics/regexp-line-filter-exact-below-vl-1-56
func TestPipeSequenceVariantsAndPriority(t *testing.T) {
	literal := `| filter ~"error\b"`
	query := `app:="a" ` + literal + ` | stats count()`
	guarded := GuardRegexpExact(query)
	s, err := CompilePipeSequence(literal, guarded)
	if err != nil {
		t.Fatal(err)
	}
	for _, text := range []string{query, guarded} {
		loc, ok := LocatePipeSequence(text, []*PipeSequence{nil, s, s}, nil)
		if !ok || loc.Sequence != 1 || loc.BoundaryAfter <= 0 {
			t.Fatalf("equivalent variants must be one match, in declared priority: %+v %t", loc, ok)
		}
	}
	for _, text := range []string{"", "*", "| future_unknown"} {
		if _, err := CompilePipeSequence(text); err == nil {
			t.Errorf("invalid sequence %q compiled", text)
		}
	}
	filter, err := CompilePipeSequence(`| filter level:*`)
	if err != nil {
		t.Fatal(err)
	}
	for name, text := range map[string]string{
		"line comment":       "app:=\"a\" # | filter level:*\n | stats count()",
		"comment until eof":  `app:="a" # | filter level:*`,
		"extended last pipe": `app:="a" | filter level:* extra | stats count()`,
	} {
		if _, ok := LocatePipeSequence(text, []*PipeSequence{filter}, nil); ok {
			t.Errorf("%s is not a complete typed pipe sequence", name)
		}
	}
	for _, text := range []string{
		`app:="a" | filter level:* | stats count()`,
		"app:=\"a\" # ignored pipe | filter nope:*\n | filter level:* | stats count()",
		"app:=\"a\" | filter level:* # ignored suffix\n | stats count()",
		`app:="a" | filter level:*`,
	} {
		if _, ok := LocatePipeSequence(text, []*PipeSequence{filter}, nil); !ok {
			t.Errorf("complete typed pipe sequence was not found in %q", text)
		}
	}
}
