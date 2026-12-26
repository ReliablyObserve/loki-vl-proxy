package translate

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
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
		// The regexp form reads every pattern as Loki does (the extract form, for the patterns it covers, is held
		// to Loki by TestPatternEmptyCaptureLabelsMatchLoki in internal/proxy against VictoriaLogs itself).
		pipes, set, ok := patternRegexpStage(tc.pattern, PatternCaptureNames(tc.pattern))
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
	// A pattern that starts with a placeholder, with literals bounded by characters outside a word: the extract pipe
	// with plain placeholders, a marker per named placeholder and the repair of one before a literal the line lacks,
	// each conditioned on the placeholder's value being empty.
	pipes, set, ok := ExtractPatternStage(`<_>"owner":"<g>"<_>`)
	if !ok || !set.Always || set.Marker != "" || !reflect.DeepEqual(set.Names, []string{"g"}) || len(set.Tails) != 1 {
		t.Errorf("leading placeholder: %v %+v %v", pipes, set, ok)
	}
	texts := func(pipes []logsql.Pipe) []string {
		var out []string
		for _, p := range pipes {
			out = append(out, p.String())
		}
		return out
	}
	base := captureMarker(`<_>"owner":"<g>"<_>`)
	want := []string{
		`| extract "<plain:>\"owner\":\"<plain:g>\"<plain:>"`,
		`| format if (g:"" AND seq("\"owner\":\"")) "1" as ` + base + `_1`,
		`| format if (g:"" AND seq("\"owner\":\"","\"")) "1" as ` + base + `_1r`,
		`| extract if (g:"" AND ` + base + `_1:="1" AND NOT ` + base + `_1r:="1") "<plain:>\"owner\":\"<plain:g>"`,
	}
	if got := texts(pipes); !reflect.DeepEqual(got, want) {
		t.Errorf("leading placeholder pipes:\n got %q\nwant %q", got, want)
	}
	// g is set where the first literal was found (its tail's marker); the repair marker is no tail.
	if got := set.Tails; !reflect.DeepEqual(got[0].Names, []string{"g"}) || got[0].Marker != base+"_1" {
		t.Errorf("leading placeholder tails: %+v", got)
	}
	// A named head placeholder: the first literal gets the head's repair marker, and the head is read again as the
	// whole line where the line lacks it; b, after the literal, gets its tail's marker.
	pipes, set, ok = ExtractPatternStage(`<a>, <b>`)
	if !ok || !reflect.DeepEqual(set.Names, []string{"a", "b"}) || len(set.Tails) != 1 || !reflect.DeepEqual(set.Tails[0].Names, []string{"b"}) {
		t.Errorf("named head: %+v %v", set, ok)
	}
	headBase := captureMarker(`<a>, <b>`)
	want = []string{
		`| extract "<plain:a>, <plain:b>"`,
		`| format if (a:"" AND seq(", ")) "1" as ` + headBase + `_0r`,
		`| format if (b:"" AND seq(", ")) "1" as ` + headBase + `_1`,
		`| extract if (a:"" AND NOT ` + headBase + `_0r:="1") "<plain:a>"`,
	}
	if got := texts(pipes); !reflect.DeepEqual(got, want) {
		t.Errorf("named head pipes:\n got %q\nwant %q", got, want)
	}
	// A literal after the last placeholder is written in the extract pipe: the placeholder takes the text up to its
	// first occurrence, as in Loki (`<_>"version": "v1"<rest>}` on `{"version": "v1", "error": "x"}` gives rest
	// `, "error": "x"`, and the empty string on `{"version": "v1"}`); the repair alone leaves it out, where the line
	// lacks the literal and Loki fills the placeholder with the rest of the line.
	pipes, set, ok = ExtractPatternStage(`<_>"version": "v1"<rest>}`)
	if !ok || !reflect.DeepEqual(set.Names, []string{"rest"}) || len(set.Tails) != 1 {
		t.Errorf("trailing literal: %+v %v", set, ok)
	}
	tailBase := captureMarker(`<_>"version": "v1"<rest>}`)
	want = []string{
		`| extract "<plain:>\"version\": \"v1\"<plain:rest>}"`,
		`| format if (rest:"" AND seq("\"version\": \"v1\"")) "1" as ` + tailBase + `_1`,
		`| format if (rest:"" AND seq("\"version\": \"v1\"","}")) "1" as ` + tailBase + `_1r`,
		`| extract if (rest:"" AND ` + tailBase + `_1:="1" AND NOT ` + tailBase + `_1r:="1") "<plain:>\"version\": \"v1\"<plain:rest>"`,
	}
	if got := texts(pipes); !reflect.DeepEqual(got, want) {
		t.Errorf("trailing literal pipes:\n got %q\nwant %q", got, want)
	}
	// A named placeholder at the end takes the rest of the line on both sides: a marker, no repair.
	pipes, set, ok = ExtractPatternStage(`<_>: <g>`)
	if !ok || len(set.Tails) != 1 || len(pipes) != 2 || pipes[1].String() != `| format if (g:"" AND seq(": ")) "1" as `+set.Tails[0].Marker {
		t.Errorf("named placeholder at the end: %q %+v %v", texts(pipes), set, ok)
	}
	// Literals bounded by a word character, and a leading literal: the regexp form, as before.
	pipes, set, ok = ExtractPatternStage(`orderId: <oid>, reason: <g>`)
	if !ok || set.Always || set.Marker == "" || !reflect.DeepEqual(set.Names, []string{"oid", "g"}) || len(pipes) != 1 || len(set.Tails) != 1 {
		t.Errorf("leading literal: %v %+v %v", pipes, set, ok)
	}
	if got := pipes[0].String(); !strings.Contains(got, `(?P<`+set.Marker+`>^orderId: `) {
		t.Errorf("leading literal pipe: %s", got)
	}
	if _, wordy, _ := ExtractPatternStage(`<a>:<b>x`); wordy.Marker != "" || !wordy.Always || len(wordy.Tails) != 2 {
		t.Errorf("literal ending in a word character: %+v, want the regexp form's tails", wordy)
	}
	if p, _, _ := ExtractPatternStage(`<a>:<b>x`); !strings.HasPrefix(p[0].String(), "| extract_regexp ") {
		t.Errorf("literal ending in a word character: %s, want the regexp form", p[0])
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
	// A placeholder deep in the pattern: a grouping by it carries its tail's marker alone, written where the
	// placeholder is empty and the line holds the three literals before it; its repair reads the literal after it.
	// Rows that matched to different depths before its literal fall in one group, as they are one Loki series
	// (method unset).
	deepPipes, deep, ok := ExtractPatternStage(`<_> - <_> [<_>] "<method> <_>" <_>`)
	if !ok || !deep.Always || len(deep.Tails) != 1 || !reflect.DeepEqual(deep.Tails[0].Names, []string{"method"}) {
		t.Fatalf("deep pattern: %+v %v", deep, ok)
	}
	deepBase := captureMarker(`<_> - <_> [<_>] "<method> <_>" <_>`)
	want = []string{
		`| extract "<plain:> - <plain:> [<plain:>] \"<plain:method> <plain:>\" <plain:>"`,
		`| format if (method:"" AND seq(" - "," [","] \"")) "1" as ` + deepBase + `_3`,
		`| format if (method:"" AND seq(" - "," [","] \""," ")) "1" as ` + deepBase + `_3r`,
		`| extract if (method:"" AND ` + deepBase + `_3:="1" AND NOT ` + deepBase + `_3r:="1") "<plain:> - <plain:> [<plain:>] \"<plain:method>"`,
	}
	if got := texts(deepPipes); !reflect.DeepEqual(got, want) {
		t.Errorf("deep pattern pipes:\n got %q\nwant %q", got, want)
	}
	if got := deep.MarkersFor([]string{"method"}); !reflect.DeepEqual(got, []string{deep.Tails[0].Marker}) {
		t.Errorf("MarkersFor(method) = %v, want its tail's marker", got)
	}
	methodOnly := func(m string) string {
		if m == deep.Tails[0].Marker {
			return "1"
		}
		return ""
	}
	if got := deep.SetNames(methodOnly); !reflect.DeepEqual(got, []string{"method"}) {
		t.Errorf("SetNames with method's marker: %v", got)
	}
	if got := deep.SetNames(func(string) string { return "" }); len(got) != 0 {
		t.Errorf("SetNames with no marker: %v, want none (the head is anonymous)", got)
	}
	// Two named placeholders: each its own markers; the second's tail is set only where the first's literal was
	// found too (SetNames reads the deepest marker).
	twoPipes, two, ok := ExtractPatternStage(`<_>=<a>;<b>,<_>`)
	if !ok || len(two.Tails) != 2 || len(twoPipes) != 1+2+2+2 {
		t.Fatalf("two named placeholders: %q %+v %v", texts(twoPipes), two, ok)
	}
	bOnly := func(m string) string {
		if m == two.Tails[1].Marker {
			return "1"
		}
		return ""
	}
	if got := two.SetNames(bOnly); !reflect.DeepEqual(got, []string{"a", "b"}) {
		t.Errorf("SetNames with b's marker: %v", got)
	}
}
