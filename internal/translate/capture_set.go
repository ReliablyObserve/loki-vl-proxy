package translate

import (
	"encoding/hex"
	"hash/fnv"
	"regexp/syntax"
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// A `| regexp` stage sets every named group of its regexp on a line the regexp matches: the group's text, or the
// empty string for a group that matched nothing or did not take part in the match (an optional group, a branch of an
// alternation not taken). A line the regexp does not match keeps its labels. VictoriaLogs' extract_regexp writes the
// same fields, but an empty value for both an empty group and a line not matched, and its answers (rows and stats
// groups) leave an empty field out: read back, "no value" cannot tell the two apart. A capture set says how the
// proxy tells them apart for one stage: by a marker field the stage writes on the lines it matched, by the regexp
// matching every line, or not at all where no group can be empty (then no value is no match, as before). A
// `| pattern` stage (pattern_regexp.go) sets its placeholders up to the first literal the line lacks: a tail marker
// per literal tells how far the line matched.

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
	// tail are set on every matched row.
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
	head := len(c.Names)
	for _, tail := range c.Tails {
		head -= len(tail.Names)
	}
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

// MarkersFor are the markers that tell whether the stage set the labels among names on a row: the lead marker when
// names holds a head name (one set on every matched row), and the marker of each tail that holds one of names. A
// stats grouping by these alone puts the rows that set the same of its labels in one group: with the markers of
// the other tails, the rows that matched to different depths before a label's literal would be groups of their own,
// each the same Loki series.
func (c CaptureSet) MarkersFor(names []string) []string {
	head := len(c.Names)
	for _, tail := range c.Tails {
		head -= len(tail.Names)
	}
	var out []string
	if c.Marker != "" {
		for _, name := range c.Names[:head] {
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

// captureMarkerPrefix starts the marker field of a stage; the proxy leaves every __lvp_ field out of its answers.
const captureMarkerPrefix = "__lvp_rm_"

// captureMarker is the marker field of a stage, from the text of its regexp: two stages with one regexp share it,
// and set the same labels.
func captureMarker(pattern string) string {
	h := fnv.New64a()
	h.Write([]byte(pattern))
	var sum [8]byte
	return captureMarkerPrefix + hex.EncodeToString(h.Sum(sum[:0]))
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
func IsCaptureMarker(field string) bool { return strings.HasPrefix(field, captureMarkerPrefix) }

// setOfGroups is the capture set of a regexp the proxy wrote, read from its group names in order: a first name
// that is a marker is the lead marker (the regexp is wrapped in it); a later marker name opens a tail; the other
// names are the labels, those before the first tail the head's.
func setOfGroups(names []string, always bool) CaptureSet {
	set := CaptureSet{Always: always}
	for i, n := range names {
		switch {
		case !IsCaptureMarker(n):
			set.Names = append(set.Names, n)
			if len(set.Tails) > 0 {
				tail := &set.Tails[len(set.Tails)-1]
				tail.Names = append(tail.Names, n)
			}
		case i == 0 && !always:
			set.Marker = n
		default:
			set.Tails = append(set.Tails, CaptureTail{Marker: n})
		}
	}
	return set
}

// LogsQLCaptureSets are the decided capture sets (Decided) the pipes of a LogsQL text carry: an extract_regexp
// of a regexp wrapped in its marker group, one followed by its format marker pipe, one that matches every line
// (Always), and the label a label_format's template writes (`| format "<template>" as <label>`, Format). A reader
// of a stats answer that has the LogsQL alone reads the sets from it.
func LogsQLCaptureSets(logsql string) []CaptureSet {
	const pipe = "| extract_regexp "
	var sets []CaptureSet
	sets = append(sets, formatCaptureSets(logsql)...)
	for rest := logsql; ; {
		i := strings.Index(rest, pipe)
		if i < 0 {
			return sets
		}
		rest = rest[i+len(pipe):]
		quoted, err := strconv.QuotedPrefix(rest)
		if err != nil {
			continue
		}
		pattern, err := strconv.Unquote(quoted)
		if err != nil {
			continue
		}
		rest = rest[len(quoted):]
		if strings.HasPrefix(pattern, "(?P<"+captureMarkerPrefix) {
			if set := setOfGroups(RegexpCaptureNames(pattern), false); set.Marker != "" {
				sets = append(sets, set)
			}
			continue
		}
		if strings.Contains(pattern, "(?P<"+captureMarkerPrefix) {
			// A pattern that matches every line, with the tail markers of its literals.
			sets = append(sets, setOfGroups(RegexpCaptureNames(pattern), true))
			continue
		}
		set := RegexpCaptureSet(pattern)
		switch {
		case set.Always:
			sets = append(sets, set)
		case set.Marker != "" && strings.HasPrefix(rest, " | format if (_msg:~") && strings.Contains(rest, " as "+set.Marker):
			sets = append(sets, set)
		}
	}
}

// formatCaptureSets are the sets of the label_format templates of a LogsQL text: each `| format "<template>" as
// <label>` pipe without a condition (a rename is written with one, and only where the source exists) and with a
// label that is not the proxy's own writes its label on every line. The proxy's own format pipes are left out: a
// label with a _ prefix, a pipe with a flag (label_format writes none) and a template that reads only the proxy's
// scratch fields (`__` prefix), such as the detected_level chain's `format "<__dl>" as detected_level`.
func formatCaptureSets(logsql string) []CaptureSet {
	const pipe = "| format "
	var sets []CaptureSet
	for rest := logsql; ; {
		i := strings.Index(rest, pipe)
		if i < 0 {
			return sets
		}
		rest = rest[i+len(pipe):]
		quoted, err := strconv.QuotedPrefix(rest)
		if err != nil {
			continue
		}
		template, err := strconv.Unquote(quoted)
		if err != nil {
			continue
		}
		rest = rest[len(quoted):]
		if !strings.HasPrefix(rest, " as ") {
			continue
		}
		name := rest[len(" as "):]
		if end := strings.IndexAny(name, " |"); end >= 0 {
			name = name[:end]
		}
		if name == "" || strings.HasPrefix(name, "_") || formatPipeHasFlag(rest[len(" as ")+len(name):]) ||
			templateReadsOnlyScratch(template) {
			continue
		}
		sets = append(sets, CaptureSet{Names: []string{name}, Always: true, Format: true})
	}
}

// formatPipeHasFlag reports whether the text after a format pipe's result field starts with one of the pipe's
// flags, which the proxy writes on its own pipes and never on a label_format template.
func formatPipeHasFlag(after string) bool {
	return strings.HasPrefix(after, " keep_original_fields") || strings.HasPrefix(after, " skip_empty_results")
}

// templateReadsOnlyScratch reports whether a format template reads at least one field and every field it reads is
// one of the proxy's scratch fields (a __ prefix).
func templateReadsOnlyScratch(template string) bool {
	fields := 0
	for rest := template; ; {
		open := strings.IndexByte(rest, '<')
		if open < 0 {
			return fields > 0
		}
		rest = rest[open+1:]
		end := strings.IndexByte(rest, '>')
		if end < 0 {
			return fields > 0
		}
		if !strings.HasPrefix(rest[:end], "__") {
			return false
		}
		fields++
		rest = rest[end+1:]
	}
}

// ByLabelsWithCaptureMarkers is a comma-separated by() list of a stats pipe over logsql with the markers that decide
// its labels (CaptureSet.MarkersFor) appended, so the stats groups tell a label a stage set empty from one it did not
// set: the proxy reads the markers back and leaves them out of the answer.
func ByLabelsWithCaptureMarkers(logsql, byLabels string) string {
	if byLabels == "" || !strings.Contains(logsql, captureMarkerPrefix) {
		return byLabels
	}
	labels := strings.Split(byLabels, ",")
	for i := range labels {
		labels[i] = strings.TrimSpace(labels[i])
	}
	for _, marker := range LabelsWithCaptureMarkers(LogsQLCaptureSets(logsql), labels)[len(labels):] {
		byLabels += ", " + marker
	}
	return byLabels
}

// LabelsWithCaptureMarkers is ByLabelsWithCaptureMarkers over a list of by() labels and the sets of the pipes they
// group: the list with the markers that decide its labels (CaptureSet.MarkersFor) appended, or the list itself when
// no set names one of them.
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
