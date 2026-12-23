package translate

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"reflect"
	"regexp"
	"strings"
	"testing"
)

// The capture set of a `| regexp` stage: no marker where no named group can be empty (an empty value read back is a
// line not matched, as before), the regexp wrapped in the marker group where a group can be empty and every match
// has a character, Always where the regexp matches every line, and the format marker for a nullable regexp under
// an anchor. The pipe text is unchanged wherever no marker is written.
//
// conformance: semantics/regexp-empty-group-label
func TestRegexpCaptureSet(t *testing.T) {
	for _, tc := range []struct {
		pattern string
		names   []string
		marker  bool // the regexp is wrapped in the marker group
		always  bool
		format  bool // the format marker pipe follows the plain pipe
	}{
		{pattern: `(?P<d>[0-9]+)ms`, names: []string{"d"}},
		{pattern: `(?P<g>[a-z]+)`, names: []string{"g"}},
		{pattern: `(?P<a>x)(?P<b>y+)`, names: []string{"a", "b"}},
		{pattern: `(?P<a>x+)|y`, names: []string{"a"}, marker: true},
		{pattern: `"owner":"(?P<g>[^"]*)"`, names: []string{"g"}, marker: true},
		{pattern: `orderId: (?P<oid>[0-9a-f-]{36})(, error: (?P<kind>[A-Z_]+))?`, names: []string{"oid", "kind"}, marker: true},
		{pattern: `(?P<g>x)?y`, names: []string{"g"}, marker: true},
		{pattern: `(?P<g>x){0,3}y`, names: []string{"g"}, marker: true},
		{pattern: `(?P<g>x)*y`, names: []string{"g"}, marker: true},
		{pattern: `(?P<g>x)+`, names: []string{"g"}},
		{pattern: `(?P<g>zzz_never)?`, names: []string{"g"}, always: true},
		{pattern: `(?P<g>.*)`, names: []string{"g"}, always: true},
		{pattern: `(?P<g>x*)$`, names: []string{"g"}, format: true},
		{pattern: `^(?P<g>x?)`, names: []string{"g"}, format: true},
		{pattern: `\b(?P<g>x*)`, names: []string{"g"}, format: true},
		{pattern: `(?P<a>`, names: nil},
		{pattern: `(x*)`, names: nil},
	} {
		pipes, set := ExtractRegexpStage(tc.pattern)
		if !reflect.DeepEqual(set.Names, tc.names) {
			t.Errorf("%q: names %v, want %v", tc.pattern, set.Names, tc.names)
		}
		if set.Always != tc.always {
			t.Errorf("%q: always %v, want %v", tc.pattern, set.Always, tc.always)
		}
		if (set.Marker != "") != (tc.marker || tc.format) {
			t.Errorf("%q: marker %q, want one: %v", tc.pattern, set.Marker, tc.marker || tc.format)
		}
		if !reflect.DeepEqual(set, RegexpCaptureSet(tc.pattern)) {
			t.Errorf("%q: RegexpCaptureSet differs from ExtractRegexpStage's set", tc.pattern)
		}
		text := make([]string, 0, len(pipes))
		for _, p := range pipes {
			text = append(text, p.String())
		}
		got := strings.Join(text, " ")
		switch {
		case tc.marker:
			want := ExtractRegexp("(?P<" + set.Marker + ">" + tc.pattern + ")").String()
			if got != want {
				t.Errorf("%q: pipes %s, want %s", tc.pattern, got, want)
			}
			if !strings.HasPrefix(set.Marker, captureMarkerPrefix) || !IsCaptureMarker(set.Marker) {
				t.Errorf("%q: marker %q is not a capture marker", tc.pattern, set.Marker)
			}
			// The wrapped regexp compiles and matches what the regexp matches, the marker group holding the match.
			re := regexp.MustCompile("(?P<" + set.Marker + ">" + tc.pattern + ")")
			if idx := re.SubexpIndex(set.Marker); idx != 1 {
				t.Errorf("%q: marker group index %d", tc.pattern, idx)
			}
		case tc.format:
			want := ExtractRegexp(tc.pattern).String() + ` | format if (_msg:~` + quoteGo(tc.pattern) + `) "1" as ` + set.Marker
			if got != want {
				t.Errorf("%q: pipes %s, want %s", tc.pattern, got, want)
			}
		default:
			if want := ExtractRegexp(tc.pattern).String(); got != want {
				t.Errorf("%q: pipes %s, want the plain pipe %s", tc.pattern, got, want)
			}
		}
	}
	if m1, m2 := captureMarker("a"), captureMarker("b"); m1 == m2 || captureMarker("a") != m1 {
		t.Errorf("markers: %q %q", m1, m2)
	}
}

func quoteGo(s string) string { return ExtractRegexp(s).String()[len("| extract_regexp "):] }

// SetsOn: a set without a marker sets its labels on no row unless Always; one with a marker where the row holds it.
//
// conformance: semantics/regexp-empty-group-label
func TestCaptureSetSetsOn(t *testing.T) {
	plain := CaptureSet{Names: []string{"g"}}
	if plain.SetsOn("") || plain.SetsOn("1") || plain.Decided() {
		t.Error("a set without a marker decides nothing")
	}
	always := CaptureSet{Names: []string{"g"}, Always: true}
	if !always.SetsOn("") || !always.Decided() {
		t.Error("an Always set sets its labels on every row")
	}
	marked := CaptureSet{Names: []string{"g"}, Marker: captureMarker("x")}
	if marked.SetsOn("") || !marked.SetsOn("x") || !marked.Decided() {
		t.Error("a marked set sets its labels where the row holds the marker")
	}
}

// LogsQLCaptureSets reads the sets back from the LogsQL the proxy writes: a wrapped regexp with its lead marker, a
// pattern's tail markers, a regexp that matches every line, a format marker pipe, and the label a label_format
// template writes (`| format "<t>" as x`, not a rename's conditional format nor the proxy's own fields); and
// ByLabelsWithCaptureMarkers appends to a by() list the markers that decide its labels (CaptureSet.MarkersFor).
//
// conformance: semantics/regexp-empty-group-label, semantics/pattern-empty-capture-label, semantics/label-format-empty-value-label
// A later stage changes a set as Loki runs it: a drop takes its names out (a matcher on the empty value too), a keep
// leaves the kept names (bare or matched by `=""`, `=~` over a regexp that matches the empty string), a label_format
// moves a renamed name to its target and takes out a name a template writes; the markers stay, and the tails keep
// their order. A set with no name left is left out (AfterStages).
func TestCaptureSetAfter(t *testing.T) {
	stages := func(q string) []logql.Stage {
		lq, err := logql.ParseLogQuery(q)
		if err != nil {
			t.Fatal(err)
		}
		return lq.Pipeline
	}
	_, pset, _ := ExtractPatternStage(`<_>"owner":"<g>"<_>`)
	_, two, _ := ExtractPatternStage(`<_>: <oid>, reason: <g>`)
	_, set := ExtractRegexpStage(`"owner":"(?P<g>[^"]*)"`)
	for _, tc := range []struct {
		name  string
		set   CaptureSet
		q     string
		names []string
		tails [][]string
	}{
		{"drop", set, `{a="b"} | regexp "x" | drop g`, nil, nil},
		{"drop other", set, `{a="b"} | regexp "x" | drop h`, []string{"g"}, nil},
		{"drop matcher empty", set, `{a="b"} | regexp "x" | drop g=""`, nil, nil},
		{"drop matcher other", set, `{a="b"} | regexp "x" | drop g="x"`, []string{"g"}, nil},
		{"drop matcher nullable regexp", set, `{a="b"} | regexp "x" | drop g=~"x*"`, nil, nil},
		{"keep", set, `{a="b"} | regexp "x" | keep app`, nil, nil},
		{"keep it", set, `{a="b"} | regexp "x" | keep g, app`, []string{"g"}, nil},
		{"keep matcher empty", set, `{a="b"} | regexp "x" | keep g=""`, []string{"g"}, nil},
		{"keep matcher other", set, `{a="b"} | regexp "x" | keep g!=""`, nil, nil},
		{"rename", set, `{a="b"} | regexp "x" | label_format h=g`, []string{"h"}, nil},
		{"template over it", set, `{a="b"} | regexp "x" | label_format g="{{.h}}"`, nil, nil},
		{"template other", set, `{a="b"} | regexp "x" | label_format x="{{.g}}"`, []string{"g"}, nil},
		{"line filter", set, `{a="b"} | regexp "x" |= "y" | g=""`, []string{"g"}, nil},
		{"pattern tail dropped", pset, `{a="b"} | pattern "x" | drop g`, nil, [][]string{nil, nil}},
		{"pattern tail renamed", pset, `{a="b"} | pattern "x" | label_format h=g`, []string{"h"}, [][]string{{"h"}, nil}},
		{"two tails keep second", two, `{a="b"} | pattern "x" | keep g`, []string{"g"}, [][]string{nil, {"g"}}},
	} {
		got, ok := tc.set.AfterStages(stages(tc.q), 1)
		if ok != (len(tc.names) > 0) || !reflect.DeepEqual(got.Names, tc.names) || got.Marker != tc.set.Marker || got.Always != tc.set.Always {
			t.Errorf("%s: %+v (ok %v), want names %v", tc.name, got, ok, tc.names)
		}
		if len(got.Tails) != len(tc.set.Tails) {
			t.Errorf("%s: %d tails, want %d", tc.name, len(got.Tails), len(tc.set.Tails))
			continue
		}
		for k, tail := range got.Tails {
			var want []string
			if tc.tails != nil {
				want = tc.tails[k]
			} else if k < len(tc.set.Tails) && len(tc.names) > 0 {
				want = tc.set.Tails[k].Names
			}
			if tail.Marker != tc.set.Tails[k].Marker || !reflect.DeepEqual(tail.Names, want) {
				t.Errorf("%s: tail %d %+v, want names %v", tc.name, k, tail, want)
			}
		}
	}
}
