package logql

import (
	"slices"
	"strings"
)

// PatternLineFilterKeeps is whether a pattern line filter keeps line, run in Go as Loki's pattern matcher accepts a
// line (registry semantics/pattern-line-filter-anchoring): an alternative matches when each literal, searched once at
// its first occurrence after the previous one (a leading literal anywhere in the line), leaves every capture before
// it non-empty, a trailing capture reads at least one byte, and a trailing literal ends the line. |> (negative false)
// keeps a line one alternative matches, !> one no alternative matches. The patterns are valid line filter patterns
// (logql's validation rejects named captures and captures in a row first). Held to Loki's recorded verdicts
// (internal/translate TestPatternLineFilterKeepsMatchesLoki), for the evaluators that run a pipeline over lines in the proxy.
func PatternLineFilterKeeps(patterns []string, negative bool, line string) bool {
	return slices.ContainsFunc(patterns, func(p string) bool { return patternMatches(p, line) }) != negative
}

func patternMatches(pattern, line string) bool {
	pos, capture := 0, false
	for _, n := range PatternNodes(pattern) {
		if n.Capture {
			capture = true
			continue
		}
		i := strings.Index(line[pos:], n.Text)
		if i < 0 || capture && i == 0 {
			return false
		}
		pos, capture = pos+i+len(n.Text), false
	}
	if capture {
		return pos < len(line)
	}
	return pos == len(line)
}
