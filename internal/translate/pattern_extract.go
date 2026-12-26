package translate

import (
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// A `| pattern` stage sent as VictoriaLogs' extract pipe, which reads a line as Loki's pattern does where the
// pattern starts with a placeholder (VictoriaLogs finds a leading literal anywhere in the line, Loki at its start)
// and every literal begins and ends with a character outside a word (then VictoriaLogs' phrase search, which the
// seq filter of the markers runs, is the plain text search Loki runs): each placeholder takes the text up to the
// first occurrence of the literal after it. Its placeholders are written with the `plain` option, so a value that
// starts with a quote is read as text, not as a quoted string. Two differences are put right by pipes after it: the
// placeholders a line sets are told by a marker per named placeholder, written where its value is empty and the
// line holds the literals up to it in order (`format if (name:"" and seq(...)) "1" as <marker>`); and a named
// placeholder before a literal the line lacks, which Loki fills with the rest of the line and VictoriaLogs leaves
// unset, is read again from the literal before it (`extract if (name:"" and <marker> and not <repair marker>)
// "...<plain:name>"`). The searches run on the rows whose placeholder is empty alone; a pattern outside this class
// is sent as its regexp (pattern_regexp.go), which costs several times the extract pipe.

// patternParts are the parts of a pattern in order: lead, the literal before the first placeholder; names[i], the
// i-th placeholder's name ("" for one that sets no label); lits[i], the literal after it ("" for a placeholder at
// the end, the last only).
type patternParts struct {
	lead  string
	names []string
	lits  []string
}

// parsePatternParts reads a pattern; ok is false for a text with no placeholder or with two in a row (Loki rejects
// both).
func parsePatternParts(text string) (patternParts, bool) {
	var p patternParts
	// At most one placeholder per `<`: the slices are sized once.
	n := 0
	for i := 0; i < len(text); i++ {
		if text[i] == '<' {
			n++
		}
	}
	if n > 0 {
		p.names, p.lits = make([]string, 0, n), make([]string, 0, n)
	}
	i := 0
	p.lead, i = patternLiteral(text, 0)
	for i < len(text) {
		name, end, ok := patternPlaceholder(text, i)
		if !ok {
			return patternParts{}, false
		}
		lit, next := patternLiteral(text, end)
		if lit == "" && next < len(text) {
			return patternParts{}, false // two placeholders in a row
		}
		p.names = append(p.names, name)
		p.lits = append(p.lits, lit)
		i = next
	}
	return p, len(p.names) > 0
}

// extractable reports a pattern the extract pipe reads as Loki does: no lead literal, and every literal bounded by
// characters outside a word (VictoriaLogs' phrase search finds a phrase that starts or ends with a word character
// only at a word boundary).
func (p patternParts) extractable() bool {
	if p.lead != "" {
		return false
	}
	for _, lit := range p.lits {
		if lit != "" && (isTokenByte(lit[0]) || isTokenByte(lit[len(lit)-1])) {
			return false
		}
	}
	return true
}

// isTokenByte is VictoriaLogs' token character: a letter, a digit or an underscore.
func isTokenByte(c byte) bool {
	return c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '_'
}

// extractPipes are the pipes of an extractable pattern and its capture set (base is the stage's marker base). Each
// named placeholder i after a literal gets a marker (its tail's) written where the line holds the literals up to it
// in order, and, where another literal follows it, a repair marker written where the line holds that one too and a
// repair extract that reads the placeholder again, as the rest of the line, where the first marker holds and the
// second does not; a named head placeholder gets the repair marker and extract for the first literal alone. Every
// marker and repair is conditioned on the placeholder's value being empty: a row with a value has the placeholder
// set and needs neither (the readers take a value as set, translate.CaptureSet.SetNames adds the empty ones), and
// VictoriaLogs runs the text searches of the condition only on the rows the first filter keeps, so the markers cost
// a text search on the rows whose placeholder is empty alone (measured at 8-10% of the extract pipe on a corpus
// where none is, against 70-190% for a search over every row).
func (p patternParts) extractPipes(base string) ([]logsql.Pipe, CaptureSet) {
	n := len(p.lits)
	if p.lits[n-1] == "" {
		n-- // a placeholder at the end: no literal after it
	}
	named := func(i int) bool { return i < len(p.names) && p.names[i] != "" }
	// empty is the filter on the placeholder i being empty, boxed once: the marker, the repair marker and the repair
	// of a placeholder share it.
	var emptyBuf [8]logsql.FilterExpr
	emptyFilters := emptyBuf[:0]
	if len(p.names) > len(emptyBuf) {
		emptyFilters = make([]logsql.FilterExpr, len(p.names))
	} else {
		emptyFilters = emptyBuf[:len(p.names)]
	}
	empty := func(i int) logsql.FilterExpr {
		if emptyFilters[i] == nil {
			emptyFilters[i] = logsql.FieldFilter{Field: p.names[i], Op: logsql.FieldOpEmpty}
		}
		return emptyFilters[i]
	}
	held := func(marker string) logsql.FilterExpr {
		return logsql.FieldFilter{Field: marker, Op: logsql.FieldOpExact, Value: "1"}
	}
	// markerPipe writes marker where the placeholder i is empty and the line holds the first count literals in order.
	markerPipe := func(marker string, i, count int) logsql.Pipe {
		return logsql.PipeFormat{Template: "1", ResultField: marker, If: logsql.AndExpr{Left: empty(i), Right: logsql.Sequence{Parts: p.lits[:count]}}}
	}
	set := CaptureSet{Always: true, Names: make([]string, 0, len(p.names)), Tails: make([]CaptureTail, 0, n)}
	if named(0) {
		set.Names = append(set.Names, p.names[0])
	}
	// The extract pipe, up to two marker pipes per named placeholder, then the repairs: one slice for all of them.
	pipes := make([]logsql.Pipe, 0, 1+3*len(p.names))
	pipes = append(pipes, logsql.PipeExtract{Pattern: p.extractText(len(p.names), p.names, true)})
	var repairBuf [8]logsql.Pipe
	repairs := repairBuf[:0]
	if named(0) && n >= 1 {
		// The first literal missing: the head placeholder takes the whole line.
		repair := repairMarker(tailMarker(base, 0))
		pipes = append(pipes, markerPipe(repair, 0, 1))
		repairs = append(repairs, logsql.PipeExtract{If: logsql.AndExpr{Left: empty(0), Right: logsql.NotExpr{Expr: held(repair)}}, Pattern: p.extractText(1, p.names[:1], false)})
	}
	for i := 1; i <= n; i++ {
		if !named(i) {
			continue
		}
		marker := tailMarker(base, i)
		pipes = append(pipes, markerPipe(marker, i, i))
		set.Tails = append(set.Tails, CaptureTail{Marker: marker, Names: p.names[i : i+1 : i+1]})
		set.Names = append(set.Names, p.names[i])
		if i < n {
			// The literal after the placeholder missing, the one before it found: the placeholder takes the rest of
			// the line after the literal before it.
			repair := repairMarker(marker)
			pipes = append(pipes, markerPipe(repair, i, i+1))
			cond := logsql.AndExpr{Left: logsql.AndExpr{Left: empty(i), Right: held(marker)}, Right: logsql.NotExpr{Expr: held(repair)}}
			repairs = append(repairs, logsql.PipeExtract{If: cond, Pattern: p.extractText(i+1, p.names[:i+1], false)})
		}
	}
	return append(pipes, repairs...), set
}

// repairMarker is the field that tells the repair of a placeholder that the literal after it was found, from the
// placeholder's tail marker (the head's is tail 0); a capture marker (IsCaptureMarker), never answered.
func repairMarker(marker string) string { return marker + "r" }

// extractText is the extract pipe's pattern over the first count placeholders, named as names (an anonymous one
// `<plain:>`), each followed by its literal, HTML-escaped as VictoriaLogs reads a literal; with last false the last
// placeholder is written without its literal, so it takes the rest of the line (a repair's extract).
func (p patternParts) extractText(count int, names []string, last bool) string {
	size := 0
	for i := 0; i < count; i++ {
		size += len("<plain:>") + len(names[i])
		if i+1 < count || last {
			size += len(p.lits[i]) + 8
		}
	}
	var b strings.Builder
	b.Grow(size)
	for i := 0; i < count; i++ {
		// An anonymous placeholder is `<plain:>`: VictoriaLogs discards a placeholder whose name is empty after its
		// options, where `<plain:_>` is a field called `_` (`<_>` alone is anonymous, but reads a quoted string).
		b.WriteString("<plain:")
		b.WriteString(names[i])
		b.WriteByte('>')
		if i+1 < count || last {
			b.WriteString(htmlEscapeLiteral(p.lits[i]))
		}
	}
	return b.String()
}

// htmlEscapeLiteral escapes a pattern literal for VictoriaLogs' extract pipe, which unescapes HTML entities in a
// literal and reads `<` and `>` as a placeholder's.
func htmlEscapeLiteral(lit string) string {
	plain := true
	for i := 0; plain && i < len(lit); i++ {
		plain = lit[i] != '&' && lit[i] != '<' && lit[i] != '>'
	}
	if plain {
		return lit
	}
	var b strings.Builder
	for i := 0; i < len(lit); i++ {
		switch c := lit[i]; c {
		case '&':
			b.WriteString("&amp;")
		case '<':
			b.WriteString("&lt;")
		case '>':
			b.WriteString("&gt;")
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}
