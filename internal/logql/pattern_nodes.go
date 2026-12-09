package logql

import "unicode/utf8"

// PatternNode is one part of a pattern parser's expression: a capture (<name>, Name "_" for <_>) or a literal.
type PatternNode struct {
	Capture bool
	// Text is the capture's name or the literal's text.
	Text string
}

// PatternNodes splits a pattern parser's expression into its captures and literals, as validatePatternParser reads it
// (a capture is <name> with a name of an ASCII letter or underscore, then letters, digits and underscores; everything
// else is literal text, adjacent literal text joined).
func PatternNodes(pattern string) []PatternNode {
	var out []PatternNode
	lit := -1
	for i := 0; i < len(pattern); {
		if name, size := patternCapture(pattern[i:]); size > 0 {
			if lit >= 0 {
				out = append(out, PatternNode{Text: pattern[lit:i]})
				lit = -1
			}
			out = append(out, PatternNode{Capture: true, Text: name})
			i += size
			continue
		}
		if lit < 0 {
			lit = i
		}
		_, size := utf8.DecodeRuneInString(pattern[i:])
		i += size
	}
	if lit >= 0 {
		out = append(out, PatternNode{Text: pattern[lit:]})
	}
	return out
}
