package translate

import (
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
func TestLogsQLCaptureSets(t *testing.T) {
	wrapped, set := ExtractRegexpStage(`"owner":"(?P<g>[^"]*)"`)
	pat, pset, _ := ExtractPatternStage(`orderId: <oid>, reason: <g>`)
	always, aset := ExtractRegexpStage(`(?P<g>x)?`)
	anchored, anset := ExtractRegexpStage(`(?P<g>x*)$`)
	text := `app:="a" ` + wrapped[0].String() + ` ` + pat[0].String() + ` ` + always[0].String() + ` ` +
		anchored[0].String() + ` ` + anchored[1].String() +
		` | format "<platform>" as x | format if (src:*) "<src>" as dst skip_empty_results | delete src` +
		` | format "<n>" as __lvp_s | format "line <a>" | unpack_json` +
		` | format "<__dl>" as detected_level | format "<svc>" as service_name keep_original_fields`
	got := LogsQLCaptureSets(text)
	want := []CaptureSet{{Names: []string{"x"}, Always: true, Format: true}, set, pset, aset, anset}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("LogsQLCaptureSets:\n got %+v\nwant %+v", got, want)
	}
	// g is a head name of the regexps' sets (their lead markers) and a tail name of the pattern's (the tail's marker,
	// not the lead); oid is the pattern's head name (the lead marker alone).
	by := ByLabelsWithCaptureMarkers(text, "g, _stream")
	if want := "g, _stream, " + set.Marker + ", " + pset.Tails[0].Marker + ", " + anset.Marker; by != want {
		t.Errorf("ByLabelsWithCaptureMarkers = %q, want %q", by, want)
	}
	if by := ByLabelsWithCaptureMarkers(text, "oid"); by != "oid, "+pset.Marker {
		t.Errorf("ByLabelsWithCaptureMarkers(oid) = %q", by)
	}
	if by := ByLabelsWithCaptureMarkers(text, "x, env"); by != "x, env" {
		t.Errorf("ByLabelsWithCaptureMarkers(x, env) = %q: a format set has no marker", by)
	}
	if got := LogsQLCaptureSets(`app:="a" | format "<__dl>" as detected_level | stats by (detected_level) count() as c`); len(got) != 0 {
		t.Errorf("LogsQLCaptureSets(detected_level chain) = %+v, want none: the proxy's own format pipe is no label_format", got)
	}
	if got := LogsQLCaptureSets(`app:="a" | format "<__j_level>" as level | format "lit" as x`); !reflect.DeepEqual(got, []CaptureSet{{Names: []string{"x"}, Always: true, Format: true}}) {
		t.Errorf("LogsQLCaptureSets(scratch template and literal template) = %+v, want only x", got)
	}
	if by := ByLabelsWithCaptureMarkers(`app:="a" | unpack_json`, "g"); by != "g" {
		t.Errorf("ByLabelsWithCaptureMarkers without a set = %q", by)
	}
}
