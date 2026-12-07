package logsql

import (
	"slices"
	"strconv"
	"strings"
)

// ProjectUnpack narrows the one json or logfmt unpack of base to the fields the query reads after it: the fields the
// pipes of base after the unpack read, and tail, the fields the pipes the caller appends to base read up to their first
// stats pipe (StatsReads). The unpack becomes `unpack_json fields (...) keep_original_fields` (or unpack_logfmt). A key
// that is not listed is not unpacked; no pipe reads it, and the stats answer holds only its groups and results.
//
// The difference from the whole unpack: a listed name the row already has (a stream label or a stored field) keeps the
// row's value, where the whole unpack writes the line's value, empty or not, over it. That is Loki's reading: the
// label or structured metadata keeps its name and the parsed key is named <name>_extracted.
//
// ok is false, and the caller keeps the whole unpack, for anything the read analysis does not know (default deny):
// no unpack or more than one; an unpack with a condition, a source, a prefix, a field list or skip_empty_results; a pipe, filter
// or stats function it has no rule for; a format template that reads fields; a read of _time, _msg, _stream or
// _stream_id, of a wildcard, or of a name that is not letters, digits and underscores. VictoriaLogs refuses a field list that
// names _time.
func ProjectUnpack(base Query, tail []string) (Query, bool) {
	unpack, at, ok := UnpackProjection(base, tail, nil)
	if !ok {
		return Query{}, false
	}
	pipes := slices.Clone(base.Pipes)
	pipes[at] = unpack
	return Query{Filter: base.Filter, Pipes: pipes}, true
}

// UnpackProjection is ProjectUnpack's narrowed unpack pipe and its index in base.Pipes, for a caller that writes the
// query itself: base is not copied. The fields read after base are tail and more.
func UnpackProjection(base Query, tail, more []string) (Pipe, int, bool) {
	at := -1
	for i, p := range base.Pipes {
		switch u := p.(type) {
		case PipeUnpackJSON:
			if at >= 0 || !wholeUnpackJSON(u) {
				return nil, 0, false
			}
			at = i
		case PipeUnpackLogfmt:
			if at >= 0 || !wholeUnpackLogfmt(u) {
				return nil, 0, false
			}
			at = i
		}
	}
	if at < 0 {
		return nil, 0, false
	}
	reads := make([]string, 0, 8+len(tail)+len(more))
	for _, p := range base.Pipes[at+1:] {
		var ok bool
		if reads, ok = pipeReads(reads, p); !ok {
			return nil, 0, false
		}
	}
	reads = append(append(reads, tail...), more...)
	slices.Sort(reads)
	reads = slices.Compact(reads)
	if len(reads) == 0 {
		return nil, 0, false
	}
	for _, f := range reads {
		if !projectableField(f) {
			return nil, 0, false
		}
	}
	if _, ok := base.Pipes[at].(PipeUnpackJSON); ok {
		return PipeUnpackJSON{Fields: reads, KeepOriginalFields: true}, at, true
	}
	return PipeUnpackLogfmt{Fields: reads, KeepOriginalFields: true}, at, true
}

// StatsReads are the fields a stats pipe reads: its grouping fields, the fields of its functions and of their
// conditions. ok is false for a bucketed grouping and a function it has no rule for. A pipe after the first stats
// pipe reads only that pipe's groups and results, so a projection needs the reads of the first one only.
func StatsReads(reads []string, p PipeStats) ([]string, bool) {
	for _, k := range p.By {
		if k.Bucket != "" || k.Offset != "" {
			return reads, false
		}
		reads = append(reads, k.Field)
	}
	for _, f := range p.Funcs {
		switch fn := f.Func.(type) {
		case Count:
			reads = append(reads, fn.Fields...)
		case Sum:
			reads = append(reads, fn.Field)
		case SumLen:
			reads = append(reads, fn.Field)
		default:
			return reads, false
		}
		if f.If != nil {
			var ok bool
			if reads, ok = filterReads(reads, f.If); !ok {
				return reads, false
			}
		}
	}
	return reads, true
}

// wholeUnpackJSON reports an unpack_json of every key of _msg, with no condition or prefix. It may keep the stored
// fields already: the projected unpack does.
func wholeUnpackJSON(u PipeUnpackJSON) bool {
	return u.If == nil && (u.From == "" || u.From == "_msg") && len(u.Fields) == 0 && len(u.PreserveKeys) == 0 &&
		u.ResultPrefix == "" && !u.SkipEmptyResults
}

// wholeUnpackLogfmt is wholeUnpackJSON for unpack_logfmt.
func wholeUnpackLogfmt(u PipeUnpackLogfmt) bool {
	return u.If == nil && (u.From == "" || u.From == "_msg") && len(u.Fields) == 0 && u.ResultPrefix == "" &&
		!u.SkipEmptyResults
}

// pipeReads appends the fields p reads; ok is false for a pipe it has no rule for.
func pipeReads(reads []string, p Pipe) ([]string, bool) {
	switch v := p.(type) {
	case PipeFilter:
		return filterReads(reads, v.Expr)
	case PipeFormat:
		// A template field (<name>) is a read; a constant template reads nothing.
		if strings.ContainsRune(v.Template, '<') {
			return reads, false
		}
		if v.If != nil {
			return filterReads(reads, v.If)
		}
		return reads, true
	case PipeDelete:
		return reads, true
	case PipeCopy:
		for _, pair := range v.Pairs {
			reads = append(reads, pair[0])
		}
		return reads, true
	case PipeRename:
		for _, pair := range v.Pairs {
			reads = append(reads, pair[0])
		}
		return reads, true
	}
	return reads, false
}

// filterReads appends the fields f reads; ok is false for a filter it has no rule for (a word or phrase reads _msg,
// a stream filter _stream).
func filterReads(reads []string, f FilterExpr) ([]string, bool) {
	switch v := f.(type) {
	case FieldFilter:
		if v.Field == "" || readsSecondField(v.Op) {
			return reads, false
		}
		return append(reads, v.Field), true
	case FieldScope:
		if v.Field == "" {
			return reads, false
		}
		return append(reads, v.Field), true
	case AllOf:
		return filtersReads(reads, v)
	case AnyOf:
		return filtersReads(reads, v)
	case AndExpr:
		return filtersReads(reads, []FilterExpr{v.Left, v.Right})
	case OrExpr:
		return filtersReads(reads, []FilterExpr{v.Left, v.Right})
	case Exclude:
		return filterReads(reads, v.Expr)
	case Group:
		return filterReads(reads, v.Expr)
	case NotExpr:
		return filterReads(reads, v.Expr)
	case Bang:
		return filterReads(reads, v.Expr)
	case Template:
		return templateReads(reads, v.Expr, &v.Args)
	}
	return reads, false
}

// templateReads is filterReads for the tree of a Template, whose field names may be its arguments (a field argument
// is written quoted when it needs quotes: QuoteFieldName).
func templateReads(reads []string, f FilterExpr, args *[TemplateSlots]string) ([]string, bool) {
	switch v := f.(type) {
	case FieldFilter:
		field := v.Field
		for i, slot := range templateSlots {
			if field == slot {
				field = args[i]
				if len(field) > 1 && field[0] == '"' {
					unquoted, err := strconv.Unquote(field)
					if err != nil {
						return reads, false
					}
					field = unquoted
				}
				break
			}
		}
		if field == "" || strings.IndexByte(field, 0) >= 0 || readsSecondField(v.Op) {
			return reads, false
		}
		return append(reads, field), true
	case AllOf:
		return templatesReads(reads, v, args)
	case AnyOf:
		return templatesReads(reads, v, args)
	case Group:
		return templateReads(reads, v.Expr, args)
	case Exclude:
		return templateReads(reads, v.Expr, args)
	}
	return reads, false
}

func templatesReads(reads []string, fs []FilterExpr, args *[TemplateSlots]string) ([]string, bool) {
	for _, f := range fs {
		var ok bool
		if reads, ok = templateReads(reads, f, args); !ok {
			return reads, false
		}
	}
	return reads, true
}

func filtersReads(reads []string, fs []FilterExpr) ([]string, bool) {
	for _, f := range fs {
		var ok bool
		if reads, ok = filterReads(reads, f); !ok {
			return reads, false
		}
	}
	return reads, true
}

// readsSecondField reports an operator whose value names a second field (eq_field, le_field): a read the analysis
// does not follow.
func readsSecondField(op FieldOp) bool { return op == FieldOpEqField || op == FieldOpLeField }

// projectableField reports a field the projected unpack may list: a name of letters, digits and underscores (a
// dotted name, which the whole unpack writes from a nested object, is not proven to match the same keys), not one of
// VictoriaLogs' own fields (a json key of that name stays as the whole unpack leaves it only when it is listed, and
// VictoriaLogs refuses _time in the list).
func projectableField(f string) bool {
	switch f {
	case "", "_time", "_msg", "_stream", "_stream_id":
		return false
	}
	for i := 0; i < len(f); i++ {
		c := f[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_':
		case c >= '0' && c <= '9' && i > 0:
		default:
			return false
		}
	}
	return true
}
