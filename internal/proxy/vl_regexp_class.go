package proxy

import "github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"

// vlNotInRun is a regexp that matches a run of characters outside set, as [^set]* does, written so that VictoriaLogs
// parses it cheaply. set is the inside of a character class, without ASCII letters.
//
// A negated class spans almost all of Unicode. When it also holds the ASCII letters, Go's regexp/syntax spends about
// a millisecond printing it (String). VictoriaLogs prints every regexp several times while it simplifies it on each
// query parse, so one such class costs it 4-10 ms per query (v1.49.0 and v1.53.0). The proxy's risk probes pay that
// on every request whose window is not covered yet. Here the letters stay out of the wide class: a run of
// non-letters then a run of letters, repeated, is any run of [^set]. Neither class is wide and holds letters, and
// unlike an alternation of the two classes, the parser cannot merge them back into one. A set holding an ASCII letter
// would let [A-Za-z]* match it, so such a set is not written in this form.
func vlNotInRun(set string) string {
	return `(?:[^` + set + `A-Za-z]*[A-Za-z]*)*`
}

// vlFoldBreak is the Kelvin sign (logsql.FoldBreak): a negated class that leaves it out prints in microseconds (the
// slow print is the fold-closed check of vlNotInRun's comment); the sign itself is matched by a branch of its own.
const vlFoldBreak = logsql.FoldBreak

// vlNotInRunFast matches what (?:[^set]|alt)* matches (with alt empty, [^set]*), written so that VictoriaLogs parses it
// cheaply, as vlNotInRun is, and matches it about as fast as the [^set] spelling: the wide class keeps every character
// but the Kelvin sign, so a line without that sign is read one class step per character, where vlNotInRun's nested
// runs of letters and non-letters cost a VictoriaLogs scan up to 15% more (the presence guards over 960,000 lines). It is
// the unrolled loop C*(?:(?:alt|K)C*)*, C the class without the sign. set is the inside of a character class that does
// not hold the sign.
func vlNotInRunFast(set, alt string) string {
	class := `[^` + set + vlFoldBreak + `]`
	sep := vlFoldBreak
	if alt != "" {
		sep = `(?:` + alt + `|` + vlFoldBreak + `)`
	}
	return class + `*(?:` + sep + class + `*)*`
}

// vlNotInLast is logsql.NotInAtEdge, here for the last item of an unanchored regexp.
func vlNotInLast(set string) string { return logsql.NotInAtEdge(set) }
