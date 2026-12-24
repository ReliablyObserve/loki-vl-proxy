package lower

import (
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// The alike-key screen of a sum by labels over a bare or flagged `| logfmt` range function. Loki's reader gives a
// grouping label the first non-empty value among the keys a line writes that its sanitizing turns into the label's
// name (a rune that is not an ASCII letter, digit or underscore read as an underscore, a leading digit read with an
// underscore before it): `zone_code=west zone.code=east` is "west", `zone.code=east zone_code=west` is "east", and
// `k=a k=b` is "a". VictoriaLogs' unpack keeps the last value of a key written twice and reads each spelling apart,
// so the stats read the handlers push down (the spellings folded into the label in a fixed order) names a line that
// writes two such keys by its own order, not the line's. The lines that write the label's key twice, in any
// spelling, are the lines the pushdown may read otherwise; every other line has one key for the label (or none) and
// is read alike by both readers.
//
// The terms hold no letter inside a negated class, so VictoriaLogs parses them at no cost of their own
// (regexp_negated_class_parse_cost); a term is a superset of the lines it names (a key that stands inside a quoted
// value is matched too), which only costs a read by the exact reader.

// logfmtAlikeRune is one rune Loki's sanitizing reads as an underscore: any but an ASCII letter or digit (the
// underscore itself included), written as ranges so that the class holds no letter.
const logfmtAlikeRune = "[\\x00-/:-@\\[-\\x60{-\\x{10FFFF}]"

// logfmtAlikeEdge is the rune before a later key: one that is not part of a word (a key is read from the byte after the
// one that ends the previous pair, and a longer key of which the label's spelling is a suffix is another label).
const logfmtAlikeEdge = "[^0-9A-Z_a-z]"

// LogfmtAlikeKeyPattern is the regexp (RE2, one expression) of the lines that write the key of one of the grouping
// labels groups twice, in any spelling Loki's reader turns into the label (a key, the equals sign after it, and later
// the same again, with a value or bare). ok is false when a label is not a plain name Loki's reader can produce from ASCII letters, digits
// and underscores (a letter or underscore first), which the pattern does not name: the caller treats the window as not
// screened. The pattern holds no backtick, so a LogQL raw string carries it.
func LogfmtAlikeKeyPattern(groups []string) (string, bool) {
	if len(groups) == 0 {
		return "", false
	}
	alts := make([]string, 0, len(groups))
	for _, g := range groups {
		spelling, ok := logfmtAlikeSpelling(g)
		if !ok {
			return "", false
		}
		// The first occurrence carries a value (no word edge before it: the pattern opens with the key's literal text,
		// which VictoriaLogs' regexp search finds by a substring scan, and a line a longer name ends in is a candidate
		// the exact read then clears). The later one has a word edge before it, and a value or none at all (`c="2" c`:
		// VictoriaLogs' unpack keeps the bare key's empty value, Loki's reader the first non-empty one).
		alts = append(alts, spelling+`"?=.*`+logfmtAlikeEdge+spelling+`(?:"?=|[\x00- ]|$)`)
	}
	if len(alts) == 1 {
		return "(?s)" + alts[0], true
	}
	return "(?s)(?:" + strings.Join(alts, "|") + ")", true
}

// LogfmtAlikeKeyCandidates is the filter of the lines LogfmtAlikeKeyPattern names; ok is false for a label it does
// not name.
func LogfmtAlikeKeyCandidates(groups []string) (logsql.FilterExpr, bool) {
	pattern, ok := LogfmtAlikeKeyPattern(groups)
	if !ok {
		return nil, false
	}
	return logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: pattern}, true
}

// logfmtAlikeSpelling is the regexp of the keys Loki's reader turns into the label g: each underscore of g is any
// rune the sanitizing turns into one, each letter and digit itself. A label that starts with an underscore and a
// digit is also the key without that underscore (a leading digit is read with one before it).
func logfmtAlikeSpelling(g string) (string, bool) { return logfmtSpellingWith(g, logfmtAlikeRune) }

// logfmtSpellingWith is logfmtAlikeSpelling with rune for the class of the runes read as an underscore.
func logfmtSpellingWith(g, rune string) (string, bool) {
	if g == "" {
		return "", false
	}
	var b strings.Builder
	for i := 0; i < len(g); i++ {
		c := g[i]
		switch {
		case c == '_':
			if i == 0 && len(g) > 1 && g[1] >= '0' && g[1] <= '9' {
				b.WriteString(rune + "?")
			} else {
				b.WriteString(rune)
			}
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z':
			b.WriteByte(c)
		case c >= '0' && c <= '9' && i > 0:
			b.WriteByte(c)
		default:
			return "", false
		}
	}
	return b.String(), true
}

// LogfmtSimpleLine is the lines of plain logfmt whose every token is a bare key, or a bare key and a bare value (no
// quote, no `=` in a value): the lines on which a value's first occurrence in the line is read from its text by
// FirstWinsPipes. A line that holds the key twice and is not simple (a quoted value, an escape, a key that is
// quoted or not ASCII) is read by Loki's reader.
const LogfmtSimpleLine = `^[\x00- ]*(?:[!#-<>-\[\]-~]+(?:=[!#-<>-\[\]-~]*)?(?:[\x00- ]+|$))*$`

// LogfmtAlikeHardCandidates is the filter of the lines that write the key of a grouping label twice and are not
// simple lines (LogfmtSimpleLine): the lines LogfmtFirstWinsPipes does not read. ok is false for a label the alike-key
// screen does not name.
func LogfmtAlikeHardCandidates(groups []string) (logsql.FilterExpr, bool) {
	alike, ok := LogfmtAlikeKeyCandidates(groups)
	if !ok {
		return nil, false
	}
	return logsql.AllOf{alike, logsql.NotExpr{Expr: logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: LogfmtSimpleLine}}}, true
}

// logfmtKeyRune is logfmtAlikeRune for the keys of a simple line: the printable ASCII that is no letter, digit, quote
// or equals sign.
const logfmtKeyRune = "[!#-/:-<>-@\\[\\]-\\x60{-~]"

// FirstWinsPipes are the pipes, each after a blank, that give label the value Loki's reader gives it on a line that
// writes its key twice in a simple line: the first non-empty value, in line order, of the keys it turns into the
// label. They follow the pipes that fold the spellings in a fixed order (translate.ParsedKeyPipesText), which every
// other line keeps: on a line the alike-key pattern names, the label is read again from the line's
// text, the leftmost of its keys whose value is not empty. ok is false for a label the alike-key screen does not name.
func FirstWinsPipes(label string) (pipes string, ok bool) {
	pattern, named := LogfmtAlikeKeyPattern([]string{label})
	spelling, spelled := logfmtSpellingWith(label, logfmtKeyRune)
	if !named || !spelled {
		return "", false
	}
	when := logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: pattern}
	read := "(?:^|[\\x00- ])" + spelling + "=(?P<" + label + ">[!#-<>-\\[\\]-~]+)"
	// No pipe blanks the label first: a line the pattern names with no non-empty value has none to read, and the fold
	// before this pipe left it empty then.
	return " " + logsql.PipeExtractRegexp{If: when, Pattern: read, From: "_msg"}.String(), true
}
