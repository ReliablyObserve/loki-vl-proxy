package translate

import (
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// A `| pattern` stage, as Loki runs it (its behaviour, recorded against Loki 3.7: TestPatternRegexp and
// TestPatternEmptyCaptureLabelsMatchLoki): the pattern is literals and placeholders in turn; a leading literal must
// start the line; each placeholder takes the text up to the first occurrence of the literal after it, or the rest of
// the line when that literal is not there (the placeholders after it stay unset), the empty string included; a
// placeholder at the end takes the rest of the line, and the text after a literal at the end is not read. `<_>` is
// a placeholder that sets no label. VictoriaLogs' extract pipe reads a placeholder whose text starts with a quote as
// a quoted string (`"owner":"<g>"` on `"owner":"",` captures `,`) and finds a leading literal anywhere in the line,
// so the stage is sent as the equivalent regexp instead.

// PatternRegexp is the regexp of a `| pattern` text, with a named group per named placeholder: ok is false for a
// text with no placeholder (Loki rejects it) or with two placeholders in a row (Loki rejects those too).
func PatternRegexp(text string) (string, bool) {
	re, _, ok := patternRegexpWith(text, "")
	return re, ok
}

// patternRegexpWith is PatternRegexp with, when base is not empty, each literal after a placeholder captured in a tail
// marker group (tailMarker(base, k)), and the tails: the names set only where the literal was found.
func patternRegexpWith(text, base string) (string, []CaptureTail, bool) {
	var b strings.Builder
	b.WriteString("^")
	var tails []CaptureTail
	open := 0 // nested groups to close
	placeholders, lastPlaceholder := 0, false
	for i := 0; i < len(text); {
		if name, end, ok := patternPlaceholder(text, i); ok {
			if lastPlaceholder {
				return "", nil, false
			}
			placeholders++
			lastPlaceholder = true
			if name != "" && len(tails) > 0 {
				tails[len(tails)-1].Names = append(tails[len(tails)-1].Names, name)
			}
			// The literal after the placeholder, if any, decides what the placeholder takes.
			lit, next := patternLiteral(text, end)
			if lit == "" && next < len(text) {
				return "", nil, false // two placeholders in a row
			}
			if lit == "" {
				// At the end: the rest of the line.
				b.WriteString(capture(name, "(?s:.*)"))
			} else {
				// Up to the first occurrence of the literal, then the rest of the pattern; or, without the literal,
				// the rest of the line and nothing more is set.
				b.WriteString(capture(name, "(?s:.*?)"))
				marker := ""
				if base != "" {
					marker = tailMarker(base, len(tails)+1)
					tails = append(tails, CaptureTail{Marker: marker})
				}
				b.WriteString("(?:" + capture(marker, regexpQuote(lit)))
				open++
				lastPlaceholder = false // the literal stands between this placeholder and the next
			}
			i = next
			continue
		}
		lit, next := patternLiteral(text, i)
		b.WriteString(regexpQuote(lit))
		lastPlaceholder = false
		i = next
	}
	for ; open > 0; open-- {
		b.WriteString(`|\z)`)
	}
	if placeholders == 0 {
		return "", nil, false
	}
	return b.String(), tails, true
}

// patternPlaceholder reads a placeholder at text[i]: `<` then a letter or underscore, letters, digits and
// underscores, then `>`. name is empty for one that sets no label (`<_>`, a name starting with an underscore); end is
// the index after the `>`.
func patternPlaceholder(text string, i int) (name string, end int, ok bool) {
	if i >= len(text) || text[i] != '<' {
		return "", 0, false
	}
	j := i + 1
	if j >= len(text) || !isASCIILetter(text[j]) && text[j] != '_' {
		return "", 0, false
	}
	for j++; j < len(text); j++ {
		switch c := text[j]; {
		case c == '>':
			name = text[i+1 : j]
			if name[0] == '_' {
				name = ""
			}
			return name, j + 1, true
		case isASCIILetter(c) || c >= '0' && c <= '9' || c == '_':
		default:
			return "", 0, false
		}
	}
	return "", 0, false
}

// patternLiteral is the literal text starting at text[i] up to the next placeholder, and where it ends.
func patternLiteral(text string, i int) (string, int) {
	j := i
	for j < len(text) {
		if _, _, ok := patternPlaceholder(text, j); ok {
			break
		}
		j++
	}
	return text[i:j], j
}

func capture(name, body string) string {
	if name == "" {
		return body
	}
	return "(?P<" + name + ">" + body + ")"
}

// regexpQuote quotes a literal for a regexp (regexp.QuoteMeta, without the import).
func regexpQuote(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if isRegexpMeta(s[i]) {
			b.WriteByte('\\')
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

// isRegexpMeta reports whether c is a character regexp.QuoteMeta escapes.
func isRegexpMeta(c byte) bool {
	switch c {
	case '\\', '.', '+', '*', '?', '(', ')', '|', '[', ']', '{', '}', '^', '$':
		return true
	}
	return false
}

// ExtractPatternStage is the pipes of a `| pattern` stage and its capture set. A pattern that starts with a
// placeholder and whose literals are bounded by characters outside a word is sent as the extract pipe with the
// marker and repair pipes of pattern_extract.go (every line matches: Always). Any other is sent as
// `| extract_regexp` over the pattern's regexp, each literal after a placeholder in a tail marker group: one that
// starts with a literal matches the lines that start with it, and is wrapped in its marker group. ok is false for a
// wildcard-only pattern (NoopPattern), a pattern with no named placeholder and a text PatternRegexp rejects, which
// write no pipe.
func ExtractPatternStage(text string) ([]logsql.Pipe, CaptureSet, bool) {
	if NoopPattern(text) {
		return nil, CaptureSet{}, false
	}
	if parts, ok := parsePatternParts(text); ok {
		if !parts.named() {
			return nil, CaptureSet{}, false
		}
		if parts.extractable() {
			pipes, set := parts.extractPipes(captureMarkerBuf(text))
			return pipes, set, true
		}
	}
	names := PatternCaptureNames(text)
	if len(names) == 0 {
		return nil, CaptureSet{}, false
	}
	return patternRegexpStage(text, names)
}

// patternRegexpStage is the regexp form of a `| pattern` stage (ExtractPatternStage): `| extract_regexp` over the
// pattern's regexp with a tail marker group per literal after a placeholder, wrapped in the lead marker group for a
// pattern that starts with a literal. names are the pattern's placeholder names.
func patternRegexpStage(text string, names []string) ([]logsql.Pipe, CaptureSet, bool) {
	plain, ok := PatternRegexp(text)
	if !ok {
		return nil, CaptureSet{}, false
	}
	base := captureMarker(plain)
	re, tails, _ := patternRegexpWith(text, base)
	set := CaptureSet{Names: names, Tails: tails}
	if _, _, leading := patternPlaceholder(text, 0); leading {
		set.Always = true
		return []logsql.Pipe{ExtractRegexp(re)}, set, true
	}
	set.Marker = base
	return []logsql.Pipe{ExtractRegexp("(?P<" + set.Marker + ">" + re + ")")}, set, true
}

// PatternCaptureSet is the capture set of a `| pattern` stage, with no pipe.
func PatternCaptureSet(text string) CaptureSet {
	_, set, _ := ExtractPatternStage(text)
	return set
}
