package lower

import (
	"slices"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// A label filter after a json or logfmt parser. The string translator writes it as a filter pipe of its own
// (`| unpack_json | filter status:>=500`) and matches the label against every key the parser can have stored it
// under: Loki sanitizes http.method and http-method to http_method, VictoriaLogs' unpack_* keeps the key, so
// `http_status="5"` becomes `(http_status:="5" OR "http.status":="5" OR "http-status":="5")`
// (translate.ParsedKeysOf). The leaf builders are the ones of a filter without a parser; only the keys and the
// filter pipe differ (logSelect places the pipe).
//
// The lowering leaves to the string translator the label filters whose text it reads in ways the typed filter
// does not carry, or writes in ways that are defects the lowering must not copy:
//   - a numeric, duration or bytes literal compared with =, == or != that has no single reading in Loki and
//     VictoriaLogs (numericEqualityBound; the translator writes the text of the literal, which the lowering does
//     not copy);
//   - a json extraction label whose name is written both ways the translator tells apart by text (`| json a_b`
//     and `| json a_b="a_b"`), and an expression the rewrite below cannot write;
//   - a name_extracted label in a query whose json or logfmt parsers have flags or an extraction list (the
//     string translator reads those parsers' text as naming the labels they extract, flags included);
//   - a filter whose keys the translator joins with a space, when a key's filter holds an alternation.

// checkParsedLabelFilterExpr names the construct of the first leaf of a label filter after a parser that the
// lowering does not write, "" when it writes all. It adds to checkLabelFilterExpr, which names the rest.
func checkParsedLabelFilterExpr(e *logql.LabelFilterExpr, sel *queryplan.LogSelect) string {
	if !e.IsLeaf() {
		if c := checkParsedLabelFilterExpr(e.Left, sel); c != "" {
			return c
		}
		return checkParsedLabelFilterExpr(e.Right, sel)
	}
	if isNumericEquality(e) {
		if _, ok := numericEqualityBound(e); !ok {
			return numericEqualityConstruct
		}
	}
	label := translate.SanitizeFieldIdentifier(e.Name)
	if namesJSONExtraction(sel, e.Name, label) {
		return "LogSelect label filter json extraction label"
	}
	return ""
}

// namesJSONExtraction reports whether a json stage's extraction list holds the label in the one form the string
// translator tells from another by the text of the stage: `| json a_b` extracts the key a_b (the filter then
// names the keys a_b can be stored under) and `| json a_b="a_b"` defines it (it names that field alone).
func namesJSONExtraction(sel *queryplan.LogSelect, raw, label string) bool {
	if !strings.Contains(label, "_") {
		return false // no keys to name either way
	}
	for _, st := range sel.Stages {
		p, ok := st.(*queryplan.Parse)
		if !ok || p.Type != logql.ParserJSON {
			continue
		}
		for _, f := range p.Fields {
			if f.Expression == f.Name && (f.Name == raw || f.Name == label) {
				return true
			}
		}
	}
	return false
}

// jsonAlias is a label a json stage defines from another key (`| json a="b.c"`).
type jsonAlias struct{ name, key string }

// addJSONAliases records the labels a json stage defines, a later stage's overriding an earlier one's (the string
// translator keeps them in a map).
func (lb *leafBuilder) addJSONAliases(p *queryplan.Parse) {
	if p.Type != logql.ParserJSON {
		return
	}
	for _, f := range p.Fields {
		if f.Expression == f.Name || f.Expression == "" {
			continue
		}
		replaced := false
		for i := range lb.aliases {
			if lb.aliases[i].name == f.Name {
				lb.aliases[i].key = f.Expression
				replaced = true
			}
		}
		if !replaced {
			lb.aliases = append(lb.aliases, jsonAlias{f.Name, f.Expression})
		}
	}
}

// aliased reports whether the label is one a json stage defines or reads (alias or key): the filter then names
// that field alone, not the keys a sanitized label can be stored under.
func (lb *leafBuilder) aliased(label string) bool {
	for _, a := range lb.aliases {
		if a.name == label || a.key == label {
			return true
		}
	}
	return false
}

// rewrite is the key a leaf names through a json alias: the string translator rewrites a filter written as
// `alias<operator>...` (the alias directly followed by the operator) to the key the alias reads, so the filter
// reads the key in the line and not the copy.
func (lb *leafBuilder) rewrite(leaf string) (key string, ok bool) {
	for _, a := range lb.aliases {
		if len(leaf) > len(a.name) && strings.HasPrefix(leaf, a.name) {
			switch leaf[len(a.name)] {
			case '=', '!', '<', '>', '~':
				return a.key, true
			}
		}
	}
	return "", false
}

// parsedLabelFilterLeaf is the filter of one leaf after a parser: the filter of a leaf without a parser when
// the label cannot be a sanitized key, else the filter on each key the label can be stored under, combined
// (translate.ParsedKeyFilter). A leaf that names a json alias is rewritten to its key first. c names the
// construct the lowering does not write, "" when it writes it.
func (lb *leafBuilder) parsedLeaf(e *logql.LabelFilterExpr) (f logsql.FilterExpr, c string) {
	if len(lb.sv) > 0 {
		name := e.Name
		key, rewritten := lb.rewrite(e.Leaf)
		if rewritten {
			name = key
		}
		if label := translate.SanitizeFieldIdentifier(name); slices.Contains(lb.sv, label) && (rewritten || len(lb.streamAliasFields(label)) == 0) {
			if rewritten || lb.aliased(label) {
				return logsql.FieldFilter{}, "LogSelect stream label after parser" // the alias rules come first
			}
			se := *e
			se.Name = translate.StreamValueScratch + label
			return lb.leafFilter(&se, nil), ""
		}
	}
	if key, ok := lb.rewrite(e.Leaf); ok {
		// The rewritten text is a filter on the key: any key the lowering would read differently from the string
		// translator's reading of that text stays with it.
		if translate.SanitizeFieldIdentifier(key) != key || !plainKey(key) {
			return logsql.FieldFilter{}, "LogSelect label filter json extraction label"
		}
		switch key {
		case "service_name", "detected_level", "extract":
			return logsql.FieldFilter{}, "LogSelect label filter json extraction label"
		}
		re := *e
		re.Name = key
		if lb.label != nil {
			if t := lb.label(key); strings.Contains(t, translate.ParsedKeySep) || translate.SanitizeFieldIdentifier(t) == "" {
				return logsql.FieldFilter{}, "LogSelect label filter json extraction label"
			}
		}
		return lb.leafFilter(&re, lb.label), ""
	}
	if !lb.keyParsed {
		return labelFilterLeaf(e, lb.label, lb.caps), "" // a regexp or pattern names its labels itself
	}
	label := translate.SanitizeFieldIdentifier(e.Name)
	translated := label
	if lb.label != nil {
		translated = lb.label(label)
	}
	var keys []string
	plainName := !lb.aliased(label) && !lb.names.exact(label)
	if plainName {
		keys = translate.ParsedKeysOf(label, translated)
	}
	if keys == nil {
		f := lb.leafFilter(e, lb.label)
		if g, c, ok := lb.storedDottedLeaf(e, plainName, label, translated, f); ok {
			return g, c
		}
		if fields := lb.streamAliasFields(label); len(fields) > 0 && lb.keyParsers > 0 {
			// An alias's stream label (-field-mapping-label-mode alias and both) where the entry's stream holds its
			// field, the parsed key of the alias's name where it does not, as Loki's label of that name reads.
			has := logsql.FieldFilter{Field: translate.LogsQLFieldName(fields[0]), Op: logsql.FieldOpAny}
			value := logsql.QuoteFieldName(label)
			if slices.Contains(lb.sv, label) {
				// The value a stream stores under the alias's own name, else the parsed key (aliasStreamReads).
				value = translate.StreamValueScratch + label
			}
			parsed := lb.parsedFieldLeaf(value, e)
			f = logsql.Group{Expr: logsql.AnyOf{
				logsql.Group{Expr: logsql.AllOf{has, f}},
				logsql.Group{Expr: logsql.AllOf{logsql.NotExpr{Expr: has}, parsed}},
			}}
		}
		return f, ""
	}
	if f, c = lb.parsedKeysFilter(e, keys, lb.existsAll && StoredSpellingKeys(label, translated) != nil); c != "" {
		return logsql.FieldFilter{}, c
	}
	var ok bool
	if base, collision := translate.ExtractedBase(label); collision && lb.keyParsers > 0 {
		// A parsed label Loki renamed name_extracted where the stream has the label: its value is in a scratch
		// field the parsers unpack the key into.
		parsed := lb.parsedFieldLeaf(translate.ExtractedScratch+"_"+base, e)
		aliasFields := aliasFieldList(lb.aliasField, base)
		if f, ok = translate.ExtractedFilterAliased(base, aliasFields, parsed, f); !ok {
			return logsql.FieldFilter{}, "LogSelect label filter _extracted"
		}
		lb.noteBase(base)
	}
	return f, ""
}

// storedDottedLeaf is the filter of a leaf after a parser on a label the translation reads from a stored field that
// spells it with dots (an OTel attribute: host_id is host.id), where stored is the filter on that field: Loki's label
// of that name is the stored value where the entry holds it (a parsed key of the name is then name_extracted), else
// the parser's key, so the filter reads both.
// ok is false for any other label (a json alias or an extraction name, plainName false, or no parser before it), which
// keeps the filter on the stored field.
func (lb *leafBuilder) storedDottedLeaf(e *logql.LabelFilterExpr, plainName bool, label, translated string, stored logsql.FilterExpr) (f logsql.FilterExpr, c string, ok bool) {
	if !plainName || lb.keyParsers == 0 || len(lb.streamAliasFields(label)) != 0 || !translate.StoredDottedSpelling(label, translated) {
		return nil, "", false
	}
	parsed, c := lb.parsedKeysFilter(e, slices.DeleteFunc(translate.ParsedKeyVariants(label), func(k string) bool { return k == translated }), false)
	if c != "" {
		return logsql.FieldFilter{}, c, true
	}
	has := logsql.FieldFilter{Field: translate.LogsQLFieldName(translated), Op: logsql.FieldOpAny}
	return logsql.Group{Expr: logsql.AnyOf{
		logsql.Group{Expr: logsql.AllOf{has, stored}},
		logsql.Group{Expr: logsql.AllOf{logsql.NotExpr{Expr: has}, parsed}},
	}}, "", true
}

// parsedKeysFilter is the filter of a leaf on the keys a parser can have stored its label under: an existence check
// reads the first key alone unless existsAll is set, the others combine the filter on each key (translate.ParsedKeyFilter). c names the
// construct the lowering does not write, "" when it writes it.
func (lb *leafBuilder) parsedKeysFilter(e *logql.LabelFilterExpr, keys []string, existsAll bool) (f logsql.FilterExpr, c string) {
	op, _ := translate.LookupLabelFilterOp(e.Cmp) // the operator is known
	isIP := e.Kind == logql.LabelFilterValueIP
	if !existsAll && translate.ParsedKeysKeepsFirst(e.Value, op, isIP) {
		keys = keys[:1]
	}
	filters := make([]logsql.FilterExpr, len(keys))
	for i, key := range keys {
		field := translate.SanitizeFieldIdentifier(key)
		field = logsql.QuoteFieldName(field) // a dot or a hyphen, a key called not, in or the like, an exotic name
		filters[i] = lb.parsedFieldLeaf(field, e)
	}
	// A numeric equality drops an entry without the label under both operators, as a comparison does.
	matchesEmpty := !isNumericEquality(e) && translate.ParsedKeyMatchesEmpty(e.Value, op, isIP)
	f, ok := translate.ParsedKeyFilter(filters, matchesEmpty)
	if !ok {
		return logsql.FieldFilter{}, "LogSelect label filter parsed keys"
	}
	return f, ""
}

// streamAliasFields is aliasFieldList of the profile's AliasField.
func (lb *leafBuilder) streamAliasFields(label string) []string {
	return aliasFieldList(lb.aliasField, label)
}

// aliasFieldList is the stored field aliasField names for label as a list, nil for none or a nil aliasField.
func aliasFieldList(aliasField func(string) string, label string) []string {
	if aliasField == nil {
		return nil
	}
	if field := aliasField(label); field != "" {
		return []string{field}
	}
	return nil
}

// noteBase records a label whose name_extracted rename the query's filters read, for the query and for the stage.
func (lb *leafBuilder) noteBase(base string) {
	if !slices.Contains(lb.bases, base) {
		lb.bases = append(lb.bases, base)
	}
	if !slices.Contains(lb.stageBases, base) {
		lb.stageBases = append(lb.stageBases, base)
	}
}

// plainKey reports whether a json key is letters, digits, underscores, dots and hyphens that starts with a letter
// or an underscore: a name the string translator reads back as the label of the rewritten filter.
func plainKey(key string) bool {
	for i := 0; i < len(key); i++ {
		c := key[i]
		switch {
		case c == '_' || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z':
		case i > 0 && (c >= '0' && c <= '9' || c == '.' || c == '-'):
		default:
			return false
		}
	}
	return key != ""
}

// WritesStoredDottedLabel reports a plan with a label filter after a json or logfmt parser on a label the profile's
// translation reads from a stored field that spells it with dots (translate.StoredDottedSpelling): the plan reads the
// stored field where the entry holds it and the parser's key otherwise, where the string translator reads the stored
// field alone (semantics/otel-name-label-filter-after-parser). It names the rows whose text differs from the translator's;
// the shadows hold them to Loki through the case's differential.
func WritesStoredDottedLabel(p *queryplan.Plan, prof Profile) bool {
	return prof.Label != nil && nodeWritesStoredDotted(p.Root, prof.Label)
}

func nodeWritesStoredDotted(n queryplan.Node, label func(string) string) bool {
	switch n := n.(type) {
	case *queryplan.LogSelect:
		parsed := false
		for _, st := range n.Stages {
			switch s := st.(type) {
			case *queryplan.Parse:
				parsed = parsed || s.Type == logql.ParserJSON || s.Type == logql.ParserLogfmt
			case *queryplan.LabelFilter:
				if parsed && s.Expr != nil && filterReadsStoredDotted(s.Expr, label) {
					return true
				}
			}
		}
	case *queryplan.RangeAgg:
		return n.In != nil && nodeWritesStoredDotted(n.In, label)
	case *queryplan.VectorAgg:
		return nodeWritesStoredDotted(n.In, label)
	case *queryplan.Rank:
		return nodeWritesStoredDotted(n.In, label)
	case *queryplan.LabelReplace:
		return nodeWritesStoredDotted(n.In, label)
	case *queryplan.BinOp:
		return nodeWritesStoredDotted(n.L, label) || nodeWritesStoredDotted(n.R, label)
	}
	return false
}

func filterReadsStoredDotted(e *logql.LabelFilterExpr, label func(string) string) bool {
	if !e.IsLeaf() {
		return filterReadsStoredDotted(e.Left, label) || filterReadsStoredDotted(e.Right, label)
	}
	name := translate.SanitizeFieldIdentifier(e.Name)
	return translate.StoredDottedSpelling(name, label(name))
}
