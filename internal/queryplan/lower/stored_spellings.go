package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// A label filter with no parser before it reads a stored field. Under -label-style=underscores answers name a stored
// dotted field by its sanitized name (a.b is a_b), and a query that filters on that name must read the same field,
// also where no -field-mapping pair, OpenTelemetry name or learned alias says which field it is
// (semantics/underscore-label-filter-on-stored-dotted-field). The filter then reads every spelling the name can have
// (translate.ParsedKeysOf, the spellings a filter after a parser reads), with no listing of VictoriaLogs' fields and
// no state of the replica: every underscore kept or a dot, and the all-hyphen name. A name with more than six
// underscores reads only itself, the all-dot and the all-hyphen names.

// StoredSpellingKeys are the fields a filter on a stored label reads where translated is what the label translation
// makes of it: nil for a name the translation maps, one with no underscore or a leading one, a name_extracted label,
// detected_level and service_name (the proxy derives them), and a name LogsQL reserves.
func StoredSpellingKeys(label, translated string) []string {
	if label == translate.DetectedLevelLabel || label == "service_name" {
		return nil
	}
	if logsql.ReservedFieldName(label) || logsql.ReservedFieldNameOtherCase(label) {
		return nil
	}
	if _, extracted := translate.ExtractedBase(label); extracted {
		return nil
	}
	return translate.ParsedKeysOf(label, translated)
}

// storedSpellingKeys is StoredSpellingKeys for a leaf whose label translates to field, nil where the profile reads no
// spellings or a stage before the filter can have written the label.
func (lb *leafBuilder) storedSpellingKeys(e *logql.LabelFilterExpr, field string) []string {
	if !lb.spellings || lb.staged {
		return nil
	}
	label := translate.SanitizeFieldIdentifier(e.Name)
	if lb.names.exact(label) {
		return nil
	}
	return StoredSpellingKeys(label, field)
}

// storedSpellingLeaf combines the filter on each spelling as Loki's one label reads: a line holds the label under one
// spelling at most, so a filter that rejects the empty value holds when any spelling satisfies it, and one that
// accepts the empty value (!=, !~, ="") holds only when every spelling does.
func storedSpellingLeaf(e *logql.LabelFilterExpr, keys []string, caps logsql.Capabilities) logsql.FilterExpr {
	filters := make([]logsql.FilterExpr, len(keys))
	for i, key := range keys {
		f := fieldFilterLeaf(e, translate.SanitizeFieldIdentifier(key), caps)
		if translate.HasTopLevelSpace(f.String()) {
			f = logsql.Group{Expr: f}
		}
		filters[i] = f
	}
	op, _ := translate.LookupLabelFilterOp(e.Cmp) // the operator is known
	if !isNumericEquality(e) && translate.ParsedKeyMatchesEmpty(e.Value, op, e.Kind == logql.LabelFilterValueIP) {
		return logsql.Group{Expr: logsql.AllOf(filters)}
	}
	return logsql.Group{Expr: logsql.AnyOf(filters)}
}

// WritesStoredSpellings reports a plan with a label filter that reads several stored spellings: its text differs from
// the string translator's, which reads the name as written. The shadows hold such rows to Loki through the case's
// differential.
func WritesStoredSpellings(p *queryplan.Plan, prof Profile) bool {
	return p != nil && prof.StoredSpellings && nodeWritesStoredSpellings(p.Root, prof)
}

func nodeWritesStoredSpellings(n queryplan.Node, prof Profile) bool {
	switch n := n.(type) {
	case *queryplan.LogSelect:
		return selectWritesStoredSpellings(n, prof, true)
	case *queryplan.RangeAgg:
		return n.In != nil && selectWritesStoredSpellings(n.In, prof, false)
	case *queryplan.VectorAgg:
		return nodeWritesStoredSpellings(n.In, prof)
	case *queryplan.Rank:
		return nodeWritesStoredSpellings(n.In, prof)
	case *queryplan.LabelReplace:
		return nodeWritesStoredSpellings(n.In, prof)
	case *queryplan.BinOp:
		return nodeWritesStoredSpellings(n.L, prof) || nodeWritesStoredSpellings(n.R, prof)
	}
	return false
}

// selectWritesStoredSpellings reports a filter with no parser before it that reads several spellings, or, in a log
// query, an existence check after a json or logfmt parser that does.
func selectWritesStoredSpellings(sel *queryplan.LogSelect, prof Profile, logQuery bool) bool {
	parsed, staged := false, false
	for _, st := range sel.Stages {
		switch s := st.(type) {
		case *queryplan.Parse:
			parsed = parsed || s.Type == logql.ParserJSON || s.Type == logql.ParserLogfmt
			staged = true
		case *queryplan.LabelFilter:
			if s.Expr == nil || !filterReadsSpellings(s.Expr, prof) {
				continue
			}
			if !staged || logQuery && parsed && s.Expr.IsLeaf() && s.Expr.Cmp == "!=" && s.Expr.Value == "" {
				return true
			}
		default:
			staged = staged || changesLabels(st)
		}
	}
	return false
}

func filterReadsSpellings(e *logql.LabelFilterExpr, prof Profile) bool {
	if !e.IsLeaf() {
		return filterReadsSpellings(e.Left, prof) || filterReadsSpellings(e.Right, prof)
	}
	label := translate.SanitizeFieldIdentifier(e.Name)
	translated := label
	if prof.Label != nil {
		translated = translate.SanitizeFieldIdentifier(prof.Label(label))
	}
	return StoredSpellingKeys(label, translated) != nil
}
