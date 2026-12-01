package proxy

import (
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// The check of a field value translation against the parsed query.
//
// The text scan (valueScanner) edits string literals in place, so the client's spelling is kept for everything else.
// The parsed query is the definition of what it must do: a fingerprint of the tree lists every matcher and filter
// with its value, and the same function applied with the translation rule gives the fingerprint of the query as it
// must read after the edit. A translation is applied only when the parse of the edited text has exactly that
// fingerprint. A construct the scan does not reach, a literal it edits wrongly or a text the parser reads otherwise
// makes the two differ, and the query is then left as sent: a query is never partly translated.

// valueRule is the new value of a string matcher (name op value), or false for none. blocked is set when a
// label_format earlier in the pipeline assigned the name.
type valueRule func(name, op, value string, blocked bool) (string, bool)

func (t *fieldValueTranslation) rule(vlField func(string) string) valueRule {
	return func(name, op, value string, blocked bool) (string, bool) {
		if blocked {
			return "", false
		}
		return t.newValue(vlField(name), op, value)
	}
}

// Outcomes of translateChecked.
const (
	fieldValueUnchanged   = ""           // the query holds no matcher value of an alias
	fieldValueTranslated  = "translated" // the text was edited and its parse is the translated tree
	fieldValueIncomplete  = "incomplete" // the scan and the tree disagree: the query is left as sent
	fieldValueInvalidText = "invalid"    // the edited text is not a valid query: the query is left as sent
)

// translateChecked is translate with the check above. It returns the query unchanged, with the outcome
// fieldValueUnchanged, when the tree has no alias to translate, and with fieldValueIncomplete when the scan and the
// tree disagree.
func (t *fieldValueTranslation) translateChecked(query string, vlField func(string) string) (string, string) {
	if t == nil || !t.mayChange(query) {
		return query, fieldValueUnchanged
	}
	// The parse is the memoised one (sharedLogQLExpr): it is read only here, and the handlers behind the rewrite
	// read the same tree for the query they get, so the translation adds no parse to a request.
	tree, ok := sharedLogQLExpr(query)
	if !ok {
		return query, fieldValueUnchanged
	}
	want := fingerprint(tree, t.rule(vlField), vlField)
	if want == fingerprint(tree, nil, vlField) {
		return query, fieldValueUnchanged
	}
	text, changed := t.translate(query, vlField)
	if !changed {
		return query, fieldValueIncomplete
	}
	edited, ok := sharedLogQLExpr(text)
	if !ok || fingerprint(edited, nil, vlField) != want {
		return query, fieldValueIncomplete
	}
	return text, fieldValueTranslated
}

// fingerprint is a text that holds every part of the query that a translation can change or must keep, in tree
// order. rule is applied to the string matchers; nil applies none.
func fingerprint(e logql.Expr, rule valueRule, vlField func(string) string) string {
	w := fingerprintWriter{rule: rule, vlField: vlField}
	w.expr(e)
	return w.b.String()
}

type fingerprintWriter struct {
	b       strings.Builder
	rule    valueRule
	vlField func(string) string
}

func (w *fingerprintWriter) text(parts ...string) {
	for _, p := range parts {
		w.b.WriteString(strconv.Quote(p))
		w.b.WriteByte(' ')
	}
}

func (w *fingerprintWriter) value(name, op, value string, blocked bool) string {
	if w.rule != nil {
		if v, ok := w.rule(name, op, value, blocked); ok {
			return v
		}
	}
	return value
}

func (w *fingerprintWriter) expr(e logql.Expr) {
	switch v := e.(type) {
	case nil:
		w.b.WriteString("nil ")
	case *logql.LogQuery:
		w.b.WriteString("LQ{ ")
		if v.Selector != nil {
			for _, m := range v.Selector.Matchers {
				w.text("M", m.Name, m.Op.String(), w.value(m.Name, m.Op.String(), m.Value, false))
			}
		}
		blocked := map[string]bool{}
		for _, stage := range v.Pipeline {
			w.stage(stage, blocked)
		}
		w.b.WriteString("} ")
	case *logql.RangeAggregation:
		w.text("RA", string(v.Op), v.Range, v.Offset, strconv.FormatFloat(v.Param, 'g', -1, 64), strconv.FormatBool(v.HasParam), groupingText(v.Grouping))
		w.expr(v.Inner)
	case *logql.VectorAggregation:
		w.text("VA", string(v.Op), groupingText(v.Grouping), strconv.FormatFloat(v.Param, 'g', -1, 64), strconv.FormatBool(v.HasParam))
		w.expr(v.Inner)
	case *logql.BinOpExpr:
		w.text("BIN", v.Op, strconv.FormatBool(v.ReturnBool), v.VectorMatching.String())
		w.expr(v.Left)
		w.expr(v.Right)
	case *logql.OpaqueMetricExpr:
		if v.Typed {
			w.text("OPQ", v.Func, strings.Join(v.Args, "\x00"), strconv.FormatFloat(v.Value, 'g', -1, 64))
			w.expr(v.Inner)
		} else {
			w.text("OPQRAW", v.Func, v.Raw)
		}
	default:
		w.text("X", e.String())
	}
}

func groupingText(g *logql.Grouping) string {
	if g == nil {
		return ""
	}
	return g.String()
}

func (w *fingerprintWriter) stage(s logql.Stage, blocked map[string]bool) {
	switch v := s.(type) {
	case *logql.LabelFilterStage:
		if v.Expr == nil {
			w.text("LFRAW", v.Raw)
			return
		}
		w.b.WriteString("LF[ ")
		w.filter(v.Expr, blocked)
		w.b.WriteString("] ")
	case *logql.DropStage:
		w.dropKeep("DROP", v.Labels, v.Matchers, blocked)
	case *logql.KeepStage:
		w.dropKeep("KEEP", v.Labels, v.Matchers, blocked)
	case *logql.LabelFormatStage:
		w.text("LFMT", v.Raw)
		for _, f := range v.Formats {
			blocked[w.vlField(f.Name)] = true
		}
	default:
		w.text("S", s.String())
	}
}

func (w *fingerprintWriter) dropKeep(kind string, labels []string, matchers []logql.DropMatcher, blocked map[string]bool) {
	w.text(kind, strings.Join(labels, "\x00"))
	for _, m := range matchers {
		w.text("DM", m.Name, m.Op, w.value(m.Name, m.Op, m.Value, blocked[w.vlField(m.Name)]), strconv.Itoa(m.Bare))
	}
}

func (w *fingerprintWriter) filter(f *logql.LabelFilterExpr, blocked map[string]bool) {
	if f.Op == logql.LabelFilterLeaf {
		value := f.Value
		if f.Kind == logql.LabelFilterValueString {
			value = w.value(f.Name, f.Cmp, f.Value, blocked[w.vlField(f.Name)])
		}
		w.text("L", f.Name, f.Cmp, strconv.Itoa(int(f.Kind)), value)
		return
	}
	w.text("F", strconv.Itoa(int(f.Op)))
	if f.Left != nil {
		w.filter(f.Left, blocked)
	}
	if f.Right != nil {
		w.filter(f.Right, blocked)
	}
}
