package translate

import (
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

// ExtractPatternStage gives a `| pattern` text the regexp whose named groups, read through the stage's capture set,
// capture what Loki's pattern captures on a line (TestPatternEmptyCaptureLabelsMatchLoki, internal/proxy, holds the
// proxy to Loki's recorded answers over these shapes): a placeholder between literals takes up to the first occurrence of the literal after it, the
// empty string included; a leading literal must start the line; a placeholder whose literal is missing takes the
// rest of the line and the placeholders after it stay unset; a placeholder at the end takes the rest; text after a
// literal at the end is not read.
//
// conformance: semantics/pattern-empty-capture-label
func TestPatternRegexp(t *testing.T) {
	type capture map[string]string
	for _, tc := range []struct {
		pattern string
		line    string
		want    capture // nil: no match (no placeholder set)
	}{
		{`<_>"owner":"<g>"<_>`, `"owner":"", x`, capture{"g": ""}},
		{`<_>"owner":"<g>"<_>`, `"owner":"bob", x`, capture{"g": "bob"}},
		{`<_>"owner":"<g>"<_>`, `{"owner":"","platform":"ios"}`, capture{"g": ""}},
		{`<_>"owner":"<g>"<_>`, `owner none`, nil},
		{`"owner":"<g>"<_>`, `"owner":"", x`, capture{"g": ""}},
		{`<_>"owner":"<g>"`, `"owner":"bob", x`, capture{"g": "bob"}},
		{`orderId: <oid>, reason: <g>`, `orderId: 1, reason: TIMEOUT`, capture{"oid": "1", "g": "TIMEOUT"}},
		// The literal after oid is missing: oid takes the rest, g stays unset.
		{`orderId: <oid>, reason: <g>`, `orderId: 1`, capture{"oid": "1"}},
		{`orderId: <oid>, reason: <g>`, `no order here`, nil},
		{`<a> order here`, `no order here`, capture{"a": "no"}},
		{`<a> order here`, `owner none`, capture{"a": "owner none"}},
		{`order here<a>`, `no order here`, nil},
		{`no <a> here`, `no order here`, capture{"a": "order"}},
		{`no <a> here`, `owner none`, nil},
		{`<_>order <a>`, `no order here`, capture{"a": "here"}},
		{`<_>order <a>`, `orderId: 1`, nil},
		{`<a>:<b>`, `"owner":"", x`, capture{"a": `"owner"`, "b": `"", x`}},
		{`<a>:<b>`, `no order here`, capture{"a": "no order here"}},
		// A capture followed by text that starts with `<` and never closes: the text is a literal, as Loki reads it
		// (semantics/pattern-capture-before-bracket-text).
		{`<_> <a><b`, `x y<b z`, capture{"a": "y"}},
		{`<_> <a><b`, `x y z`, capture{"a": "y z"}},
		{`"<a>"`, `"owner":"bob", x`, capture{"a": "owner"}},
		{`<a>order`, `orderId: 1`, capture{"a": ""}},
		{`<a>order`, `no order here`, capture{"a": "no "}},
		{`o<a>r`, `orderId: 1`, capture{"a": ""}},
		{`o<a>r`, `owner none`, capture{"a": "wne"}},
		{`o<a>r`, `no order here`, nil},
		{`<_x> <a>`, `k v`, capture{"a": "v"}},
		{`a.b<c>`, `a.bX`, capture{"c": "X"}},
		{`a.b<c>`, `aXbX`, nil},
		{`<a>: <b>, error`, `orderId: 1`, capture{"a": "orderId", "b": "1"}},
	} {
		pipes, set, ok := ExtractPatternStage(tc.pattern)
		if !ok || len(pipes) != 1 {
			t.Errorf("%q: no pipe (%v)", tc.pattern, ok)
			continue
		}
		text := pipes[0].String()
		re, err := strconv.Unquote(strings.TrimPrefix(text, "| extract_regexp "))
		if err != nil {
			t.Errorf("%q: pipe %s: %v", tc.pattern, text, err)
			continue
		}
		compiled, err := regexp.Compile(re)
		if err != nil {
			t.Errorf("%q: %s does not compile: %v", tc.pattern, re, err)
			continue
		}
		// The fields VictoriaLogs writes for the line: every named group, "" for one that took no part.
		fields := map[string]string{}
		if m := compiled.FindStringSubmatch(tc.line); m != nil {
			for i, name := range compiled.SubexpNames() {
				if name != "" {
					fields[name] = m[i]
				}
			}
		}
		// What the proxy reads from them: the names the markers tell as set, with their values.
		var got capture
		if names := set.SetNames(func(f string) string { return fields[f] }); names != nil {
			got = capture{}
			for _, name := range names {
				got[name] = fields[name]
			}
		}
		if len(got) == 0 {
			got = nil // a matched line that set no label is a line with no label
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%q on %q: %v, want %v (regexp %s)", tc.pattern, tc.line, got, tc.want, re)
		}
		if plain, ok := PatternRegexp(tc.pattern); !ok || strings.Contains(plain, captureMarkerPrefix) {
			t.Errorf("%q: PatternRegexp %q %v", tc.pattern, plain, ok)
		}
	}
	for _, bad := range []string{"", "no placeholder", "<a><b>", "<a> <_><b>"} {
		if re, ok := PatternRegexp(bad); ok {
			t.Errorf("%q: regexp %s, want none", bad, re)
		}
	}
}

// ExtractPatternStage: a pattern that starts with a placeholder matches every line (its labels are set on every
// row), one that starts with a literal is wrapped in its marker group; a wildcard-only pattern writes no pipe.
//
// conformance: semantics/pattern-empty-capture-label
func TestExtractPatternStage(t *testing.T) {
	pipes, set, ok := ExtractPatternStage(`<_>"owner":"<g>"<_>`)
	if !ok || !set.Always || set.Marker != "" || !reflect.DeepEqual(set.Names, []string{"g"}) || len(pipes) != 1 || len(set.Tails) != 2 {
		t.Errorf("leading placeholder: %v %+v %v", pipes, set, ok)
	}
	if got := pipes[0].String(); !strings.HasPrefix(got, `| extract_regexp "^(?s:.*?)(?:(?P<`+captureMarkerPrefix) {
		t.Errorf("leading placeholder pipe: %s", got)
	}
	// g is set where the first literal was found; the second tail sets no name.
	if got := set.Tails; !reflect.DeepEqual(got[0].Names, []string{"g"}) || got[1].Names != nil || got[0].Marker == got[1].Marker {
		t.Errorf("leading placeholder tails: %+v", got)
	}
	pipes, set, ok = ExtractPatternStage(`orderId: <oid>, reason: <g>`)
	if !ok || set.Always || set.Marker == "" || !reflect.DeepEqual(set.Names, []string{"oid", "g"}) || len(pipes) != 1 || len(set.Tails) != 1 {
		t.Errorf("leading literal: %v %+v %v", pipes, set, ok)
	}
	if got := pipes[0].String(); !strings.Contains(got, `(?P<`+set.Marker+`>^orderId: `) {
		t.Errorf("leading literal pipe: %s", got)
	}
	if !reflect.DeepEqual(PatternCaptureSet(`orderId: <oid>, reason: <g>`), set) {
		t.Error("PatternCaptureSet differs from ExtractPatternStage's set")
	}
	// The names a row's markers tell as set: oid on every matched row, g where the literal after oid was found.
	all := func(string) string { return "1" }
	if got := set.SetNames(all); !reflect.DeepEqual(got, []string{"oid", "g"}) {
		t.Errorf("SetNames with every marker: %v", got)
	}
	headOnly := func(m string) string {
		if m == set.Marker {
			return "x"
		}
		return ""
	}
	if got := set.SetNames(headOnly); !reflect.DeepEqual(got, []string{"oid"}) {
		t.Errorf("SetNames with the lead marker alone: %v", got)
	}
	if got := set.SetNames(func(string) string { return "" }); got != nil {
		t.Errorf("SetNames with no marker: %v", got)
	}
	// The markers a grouping needs: the lead marker for a head name, a tail's marker for one of its names.
	if got := set.MarkersFor([]string{"oid"}); !reflect.DeepEqual(got, []string{set.Marker}) {
		t.Errorf("MarkersFor(oid) = %v, want the lead marker", got)
	}
	if got := set.MarkersFor([]string{"g", "env"}); !reflect.DeepEqual(got, []string{set.Tails[0].Marker}) {
		t.Errorf("MarkersFor(g) = %v, want the tail's marker", got)
	}
	if got := set.MarkersFor([]string{"env"}); got != nil {
		t.Errorf("MarkersFor(env) = %v, want none", got)
	}
	// A placeholder deep in the pattern: a grouping by it carries its tail's marker alone, and the names it tells as
	// set are those up to its tail, the earlier tails' markers read or not. Rows that matched to different depths
	// before its literal fall in one group, as they are one Loki series (method unset).
	_, deep, ok := ExtractPatternStage(`<_> - <_> [<_>] "<method> <_>" <_>`)
	if !ok || !deep.Always || len(deep.Tails) != 5 || !reflect.DeepEqual(deep.Tails[2].Names, []string{"method"}) {
		t.Fatalf("deep pattern: %+v %v", deep, ok)
	}
	if got := deep.MarkersFor([]string{"method"}); !reflect.DeepEqual(got, []string{deep.Tails[2].Marker}) {
		t.Errorf("MarkersFor(method) = %v, want the third tail's marker", got)
	}
	thirdOnly := func(m string) string {
		if m == deep.Tails[2].Marker {
			return `] "`
		}
		return ""
	}
	if got := deep.SetNames(thirdOnly); !reflect.DeepEqual(got, []string{"method"}) {
		t.Errorf("SetNames with the third tail's marker alone: %v, want method", got)
	}
	firstOnly := func(m string) string {
		if m == deep.Tails[0].Marker {
			return " - "
		}
		return ""
	}
	if got := deep.SetNames(firstOnly); len(got) != 0 {
		t.Errorf("SetNames with the first tail's marker alone: %v, want none", got)
	}
	// The regexp the stage is sent as compiles, and LogsQLCaptureSets reads the set back from its text.
	if back := LogsQLCaptureSets(pipes[0].String()); len(back) != 1 || !reflect.DeepEqual(back[0], set) {
		t.Errorf("LogsQLCaptureSets reads %+v, want %+v", back, set)
	}
	if _, err := regexp.Compile(strings.TrimSuffix(strings.TrimPrefix(pipes[0].String(), `| extract_regexp "`), `"`)); err != nil && !strings.Contains(err.Error(), "invalid escape") {
		t.Errorf("the sent regexp does not compile: %v", err)
	}
	for _, noop := range []string{"(.*)", ".*", "<_>", "<_> <_>"} {
		if pipes, _, ok := ExtractPatternStage(noop); ok {
			t.Errorf("%q: pipes %v, want none", noop, pipes)
		}
	}
}
