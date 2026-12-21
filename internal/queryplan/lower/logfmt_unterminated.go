package lower

import "github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"

// logfmtUnterminatedQuote is a quoted value that never closes: a quote right after `=`, then bytes up to the end of the
// line that hold no quote but an escaped one (a backslash and the byte after it, or a backslash that ends the line).
// Loki's logfmt reader ends the line's pairs at such a value; VictoriaLogs' unpack_logfmt reads the quoted value as far
// as the next space and extracts the keys after it. A quote right after `=` opens a value wherever it stands in the
// line, so a line whose unclosed quote starts later than a closed one is matched at the unclosed one. The classes hold
// no letter, so VictoriaLogs parses the term at no cost of its own.
const logfmtUnterminatedQuote = `(?s)="(?:[^"\\]|\\.)*\\?$`

// LogfmtUnterminatedQuoteCandidates is the filter of the lines whose quoted value never closes, the lines on which the
// two logfmt readers read the keys after the quote otherwise (a superset: a line that holds a stray quote after `=` in
// a position neither reader opens a value at is matched too, and read by the exact reader).
func LogfmtUnterminatedQuoteCandidates() logsql.FilterExpr {
	return logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: logfmtUnterminatedQuote}
}
