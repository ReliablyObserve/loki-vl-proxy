package logsql

import "strings"

// WithLeadingFilter returns query with f joined by AND to its leading filter (the filter before its first top-level
// pipe), so VictoriaLogs drops the rows f refuses before any pipe runs on them: `a | p` becomes `(a) AND f | p`.
// The pipes are kept byte for byte. ok is false, and query is returned unchanged, when the scanner cannot read the
// query or it has no leading filter.
func WithLeadingFilter(query string, f FilterExpr) (string, bool) {
	s := NewScanner(query)
	depth := 0
	for {
		tok := s.Next()
		switch {
		case tok.Typ == TokEOF:
			return withLeading(query, len(query), f)
		case tok.Typ == TokError && !strayCharacter(tok):
			return query, false
		case tok.Typ == TokLParen:
			depth++
		case tok.Typ == TokRParen:
			depth--
		case tok.Typ == TokPipe && depth == 0:
			return withLeading(query, s.start, f)
		}
	}
}

func withLeading(query string, at int, f FilterExpr) (string, bool) {
	lead := strings.TrimSpace(query[:at])
	if lead == "" || lead == "*" {
		return query, false
	}
	b := make([]byte, 0, len(query)+64)
	b = append(b, '(')
	b = append(b, lead...)
	b = append(b, ") AND "...)
	b = AppendFilter(b, f)
	if at < len(query) {
		b = append(b, ' ')
		b = append(b, query[at:]...)
	}
	return string(b), true
}
