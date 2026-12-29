package translate

import (
	"encoding/binary"
	"encoding/hex"
	"regexp/syntax"
	"strconv"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// A `| regexp` stage sets every named group of its regexp on a line the regexp matches: the group's text, or the
// empty string for a group that matched nothing or did not take part in the match (an optional group, a branch of an
// alternation not taken). A line the regexp does not match keeps its labels. VictoriaLogs' extract_regexp writes the
// same fields, but an empty value for both an empty group and a line not matched, and its answers (rows and stats
// groups) leave an empty field out: read back, "no value" cannot tell the two apart. A capture set says how the
// proxy tells them apart for one stage: by a marker field the stage writes on the lines it matched, by the regexp
// matching every line, or not at all where no group can be empty (then no value is no match, as before). A
// `| pattern` stage (pattern_extract.go, pattern_regexp.go) sets its placeholders up to the first literal the line
// lacks: a tail marker per literal tells how far the line matched.
//
// A set is read from the typed stage (the parsed query the request's validation kept, or the plan's node), and the
// stages after it change it as Loki runs them (After): a drop takes its names out, a keep leaves only the kept ones,
// a label_format moves a renamed name. Nothing reads a set back from the LogsQL text the proxy sends.

// CaptureSet is the labels a `| regexp` or `| pattern` stage sets on a line it matches, and how a row of
// VictoriaLogs' answer tells that it matched the line, and how far.
type CaptureSet struct {
	// Names are the labels the stage sets, in the order of the regexp's groups (or the pattern's placeholders), each
	// once: the head names, then the names of each tail.
	Names []string
	// Marker is the field a matched line carries with a non-empty value, empty when the set has none: either the
	// stage matches every line (Always) or none of its groups can be empty, so an empty value is a line not matched.
	Marker string
	// Always is a stage whose regexp matches every line: its labels are set on every row.
	Always bool
	// Tails are the names set only where the row holds the tail's marker (a pattern's literal that was found), in
	// pattern order: a tail after one whose marker the row lacks is not set either. The names before the first
	// tail are set on every matched row. A tail may name nothing: its marker then only tells how far a row matched.
	Tails []CaptureTail
	// Format is the set of a label_format's templates: the labels it writes on every line (Always), whatever the
	// template renders, empty included. A label_format writes a label of any name, a stream label's too.
	Format bool
}

// CaptureTail is the names a stage sets on a row only where it holds Marker.
type CaptureTail struct {
	Marker string
	Names  []string
}

// SetsOn reports whether the stage set its labels on a row, given the value the row holds under Marker ("" when the
// row has none). A set with no marker and not Always reports false: its labels are set only where the row holds a
// value, as before.
func (c CaptureSet) SetsOn(markerValue string) bool {
	return c.Always || c.Marker != "" && markerValue != ""
}

// SetNames are the names the stage set on a row, read through markerValue (the value the row holds under a marker,
// "" for none): nil for a row the stage did not match, the head names and the names of each tail up to the deepest
// whose marker the row holds. A tail's literal is found only after every literal before it, so the deepest marker
// held tells how far the row matched, whether or not the row carries the markers before it (a stats group carries
// the markers its by() names, MarkersFor).
func (c CaptureSet) SetNames(markerValue func(string) string) []string {
	head := c.head()
	depth := 0
	for k, tail := range c.Tails {
		if markerValue(tail.Marker) != "" {
			depth = k + 1
		}
	}
	lead := ""
	if c.Marker != "" {
		lead = markerValue(c.Marker)
	}
	if depth == 0 && !c.SetsOn(lead) {
		return nil
	}
	n := head
	for _, tail := range c.Tails[:depth] {
		n += len(tail.Names)
	}
	return c.Names[:n]
}

// head is how many of Names are set on every matched row (the names before the first tail).
func (c CaptureSet) head() int {
	head := len(c.Names)
	for _, tail := range c.Tails {
		head -= len(tail.Names)
	}
	return head
}

// MarkersFor are the markers that tell whether the stage set the labels among names on a row: the lead marker when
// names holds a head name (one set on every matched row), and the marker of each tail that holds one of names. A
// stats grouping by these alone puts the rows that set the same of its labels in one group: with the markers of
// the other tails, the rows that matched to different depths before a label's literal would be groups of their own,
// each the same Loki series.
func (c CaptureSet) MarkersFor(names []string) []string {
	var out []string
	if c.Marker != "" {
		for _, name := range c.Names[:c.head()] {
			if contains(names, name) {
				out = append(out, c.Marker)
				break
			}
		}
	}
	for _, tail := range c.Tails {
		for _, name := range tail.Names {
			if contains(names, name) {
				out = append(out, tail.Marker)
				break
			}
		}
	}
	return out
}

// Markers are the marker fields of the set: the lead marker, then each tail's.
func (c CaptureSet) Markers() []string {
	var out []string
	if c.Marker != "" {
		out = append(out, c.Marker)
	}
	for _, tail := range c.Tails {
		out = append(out, tail.Marker)
	}
	return out
}

// Decided reports whether the set can tell a matched line from one not matched: it has a marker or matches every
// line.
func (c CaptureSet) Decided() bool { return c.Always || c.Marker != "" }

// After is the set as a later stage of the pipeline leaves it, as Loki runs the stage: a drop takes out the names it
// drops, a keep the names it does not keep, and a label_format moves a renamed name to its target and takes out a
// name it writes (the label then holds what the stage wrote). A drop or keep matcher on a name of the set is read
// against the empty value the stage set: `name=""` or a regexp that matches the empty string drops the name under
// drop and keeps it under keep, any other matcher leaves it the other way. Every other stage leaves the set as it is.
func (c CaptureSet) After(st logql.Stage) CaptureSet {
	switch s := st.(type) {
	case *logql.DropStage:
		return c.mapNames(func(name string) (string, bool) {
			return name, !contains(s.Labels, name) && !matchesEmpty(s.Matchers, name)
		})
	case *logql.KeepStage:
		return c.mapNames(func(name string) (string, bool) {
			return name, contains(s.Labels, name) || matchesEmpty(s.Matchers, name)
		})
	case *logql.LabelFormatStage:
		out := c
		for _, f := range s.Formats {
			out = out.mapNames(func(name string) (string, bool) {
				switch {
				case f.Rename && name == f.Value:
					return f.Name, true
				case name == f.Name:
					// A rename's target takes the source's value, a template's label what it renders.
					return "", false
				}
				return name, true
			})
		}
		return out
	}
	return c
}

// AfterStages is set as the stages from `from` on leave it (After); ok is false when no name is left.
func (c CaptureSet) AfterStages(stages []logql.Stage, from int) (CaptureSet, bool) {
	for _, st := range stages[from:] {
		c = c.After(st)
	}
	return c, len(c.Names) > 0
}

// mapNames is the set with each name mapped by f (a name f drops left out, the markers kept): the head names, then
// each tail's, each once.
func (c CaptureSet) mapNames(f func(string) (string, bool)) CaptureSet {
	out := CaptureSet{Marker: c.Marker, Always: c.Always, Format: c.Format}
	add := func(name string) (string, bool) {
		mapped, ok := f(name)
		if !ok || contains(out.Names, mapped) {
			return "", false
		}
		out.Names = append(out.Names, mapped)
		return mapped, true
	}
	for _, name := range c.Names[:c.head()] {
		add(name)
	}
	for _, tail := range c.Tails {
		t := CaptureTail{Marker: tail.Marker}
		for _, name := range tail.Names {
			if mapped, ok := add(name); ok {
				t.Names = append(t.Names, mapped)
			}
		}
		out.Tails = append(out.Tails, t)
	}
	return out
}

// matchesEmpty reports whether a drop or keep matcher on name matches the empty value: `=` with an empty value, `!=`
// with another, `=~` with a regexp that matches the empty string, `!~` with one that does not. A regexp Go does not
// read matches nothing.
func matchesEmpty(matchers []logql.DropMatcher, name string) bool {
	for _, m := range matchers {
		if m.Name != name {
			continue
		}
		switch m.Op {
		case "=":
			if m.Value == "" {
				return true
			}
		case "!=":
			if m.Value != "" {
				return true
			}
		case "=~", "!~":
			re, err := syntax.Parse(m.Value, syntax.Perl)
			if err == nil && nullable(re) == (m.Op == "=~") {
				return true
			}
		}
	}
	return false
}

// captureMarkerPrefix starts the marker field of a stage (logsql.CaptureMarkerPrefix, which the window-grid gate
// reads a repair pipe by); the proxy leaves every __lvp_ field out of its answers.
const captureMarkerPrefix = logsql.CaptureMarkerPrefix

// captureMarker is the marker field of a stage, from the text of its regexp or pattern: two stages with one text
// share it, and set the same labels.
func captureMarker(pattern string) string {
	buf := captureMarkerBuf(pattern)
	return string(buf[:])
}

// captureMarkerLen is the length of a stage's marker field: the prefix and sixteen hex digits.
const captureMarkerLen = len(captureMarkerPrefix) + 16

// captureMarkerBuf is captureMarker's text in a fixed buffer, with no allocation.
func captureMarkerBuf(pattern string) [captureMarkerLen]byte {
	// FNV-1a over the pattern's bytes (hash/fnv's New64a, inlined), the eight bytes big-endian in hex after the
	// prefix.
	h := uint64(14695981039346656037)
	for i := 0; i < len(pattern); i++ {
		h ^= uint64(pattern[i])
		h *= 1099511628211
	}
	var sum [8]byte
	binary.BigEndian.PutUint64(sum[:], h)
	var buf [captureMarkerLen]byte
	copy(buf[:], captureMarkerPrefix)
	hex.Encode(buf[len(captureMarkerPrefix):], sum[:])
	return buf
}

// tailMarker is the marker field of the k-th tail of a stage whose marker base is base.
func tailMarker(base string, k int) string { return base + "_" + strconv.Itoa(k) }

// RegexpCaptureSet is the capture set of a `| regexp` stage with this regexp, with no pipe: ExtractRegexpStage gives
// both. A regexp Go does not compile defines no names and no set.
func RegexpCaptureSet(pattern string) CaptureSet {
	_, set := regexpStage(pattern)
	return set
}

// ExtractRegexpStage is the pipes of a `| regexp` stage and its capture set: `| extract_regexp "<regexp>"` as
// ExtractRegexp writes it when no named group can be empty, or when the regexp matches every line (Always); the
// regexp wrapped in the marker group, `| extract_regexp "(?P<marker><regexp>)"`, when every match of the regexp has
// a character (the marker then holds the match, and is empty on a line not matched); and the plain pipe followed by
// `| format if (_msg:~"<regexp>") "1" as <marker>` for a regexp that matches the empty string under an anchor or a
// word boundary, whose match can be empty where it holds.
func ExtractRegexpStage(pattern string) ([]logsql.Pipe, CaptureSet) {
	return regexpStage(pattern)
}

func regexpStage(pattern string) ([]logsql.Pipe, CaptureSet) {
	plain := []logsql.Pipe{ExtractRegexp(pattern)}
	re, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return plain, CaptureSet{}
	}
	set := CaptureSet{Names: captureNames(re)}
	if len(set.Names) == 0 || !namedGroupMayBeEmpty(re, false) {
		return plain, set
	}
	switch {
	case !nullable(re):
		set.Marker = captureMarker(pattern)
		return []logsql.Pipe{ExtractRegexp("(?P<" + set.Marker + ">" + pattern + ")")}, set
	case !holdsAnchor(re):
		set.Always = true
		return plain, set
	default:
		set.Marker = captureMarker(pattern)
		return append(plain, logsql.PipeFormat{
			Template:    "1",
			ResultField: set.Marker,
			If:          logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: pattern},
		}), set
	}
}

// captureNames are the names of the named groups of a parsed regexp, in order, each once.
func captureNames(re *syntax.Regexp) []string {
	var names []string
	for _, n := range re.CapNames() {
		if n != "" && !contains(names, n) {
			names = append(names, n)
		}
	}
	return names
}

func contains(list []string, s string) bool {
	for _, v := range list {
		if v == s {
			return true
		}
	}
	return false
}

// nullable reports whether the regexp matches the empty string (in some context: an anchor matches it only where it
// holds).
func nullable(re *syntax.Regexp) bool {
	switch re.Op {
	case syntax.OpEmptyMatch, syntax.OpBeginLine, syntax.OpEndLine, syntax.OpBeginText, syntax.OpEndText,
		syntax.OpWordBoundary, syntax.OpNoWordBoundary, syntax.OpStar, syntax.OpQuest:
		return true
	case syntax.OpLiteral:
		return len(re.Rune) == 0
	case syntax.OpCharClass, syntax.OpAnyChar, syntax.OpAnyCharNotNL, syntax.OpNoMatch:
		return false
	case syntax.OpCapture, syntax.OpPlus:
		return nullable(re.Sub[0])
	case syntax.OpRepeat:
		return re.Min == 0 || nullable(re.Sub[0])
	case syntax.OpConcat:
		for _, s := range re.Sub {
			if !nullable(s) {
				return false
			}
		}
		return true
	case syntax.OpAlternate:
		for _, s := range re.Sub {
			if nullable(s) {
				return true
			}
		}
		return false
	}
	return false
}

// holdsAnchor reports whether the regexp holds an anchor or a word boundary: a nullable regexp without one matches
// every line; with one, only where the anchor holds.
func holdsAnchor(re *syntax.Regexp) bool {
	switch re.Op {
	case syntax.OpBeginLine, syntax.OpEndLine, syntax.OpBeginText, syntax.OpEndText, syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		return true
	}
	for _, s := range re.Sub {
		if holdsAnchor(s) {
			return true
		}
	}
	return false
}

// namedGroupMayBeEmpty reports whether a named group of the regexp can hold the empty string on a line the regexp
// matches: its own text matches the empty string, or it can stay out of the match (under ?, *, a repeat from zero,
// or in an alternation). optional is whether the node itself can stay out of the match.
func namedGroupMayBeEmpty(re *syntax.Regexp, optional bool) bool {
	switch re.Op {
	case syntax.OpCapture:
		if re.Name != "" && (optional || nullable(re.Sub[0])) {
			return true
		}
	case syntax.OpStar, syntax.OpQuest:
		optional = true
	case syntax.OpRepeat:
		optional = optional || re.Min == 0
	case syntax.OpAlternate:
		optional = optional || len(re.Sub) > 1
	}
	for _, s := range re.Sub {
		if namedGroupMayBeEmpty(s, optional) {
			return true
		}
	}
	return false
}

// IsCaptureMarker reports whether a field is a capture marker: the proxy's own, never a label of an answer.
func IsCaptureMarker(field string) bool {
	return len(field) >= len(captureMarkerPrefix) && field[:len(captureMarkerPrefix)] == captureMarkerPrefix
}

// LabelsWithCaptureMarkers is a list of by() labels of a stats pipe with the markers that decide its labels
// (CaptureSet.MarkersFor) appended, so the stats groups tell a label a stage set empty from one it did not set; or
// the list itself when no set names one of them. The proxy reads the markers back and leaves them out of the answer.
func LabelsWithCaptureMarkers(sets []CaptureSet, labels []string) []string {
	out := labels
	for _, set := range sets {
		for _, marker := range set.MarkersFor(labels) {
			if contains(out, marker) {
				continue
			}
			if len(out) == len(labels) {
				out = append(labels[:len(labels):len(labels)], marker)
			} else {
				out = append(out, marker)
			}
		}
	}
	return out
}
