package logsql

// FoldBreak is the Kelvin sign (U+212A), which case-folds to k and K, written as a regexp escape. A negated class that
// leaves it out is not closed under case folding, so Go's regexp/syntax prints it in microseconds.
//
// A negated class that holds the ASCII letters and is closed under case folding takes about a millisecond to print
// (the fold-closed check reads it rune by rune), and VictoriaLogs prints every filter regexp several times while it
// simplifies it on each query parse: one such class costs it about 3.5 to 6 ms per query (v1.49.0, v1.56.0). The regexps of
// the replace_regexp and extract_regexp pipes are compiled as written and do not pay it.
const FoldBreak = `\x{212A}`

// NotInAtEdge is one character outside set, as [^set] is, for the first or the last item of an unanchored regexp only,
// written so that VictoriaLogs parses it cheaply. set is the inside of a character class that does not hold the Kelvin
// sign. An alternation of a class and one character is merged back into the fold-closed class by the parser, so the
// sign is a run here: at the edge of an unanchored regexp the characters a run reads past the one needed decide
// nothing about whether a line matches.
func NotInAtEdge(set string) string {
	return `(?:[^` + set + FoldBreak + `]|` + FoldBreak + `+)`
}
