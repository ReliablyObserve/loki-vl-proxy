package proxy

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// spellingProbePrefix holds what a parser reads from the line apart from a copied stored value.
const spellingProbePrefix = "__lvp_body_"

// storedSpellingNames are the other fields VictoriaLogs can store the label under where the label translation leaves
// it as written (lower.StoredSpellingKeys without the label itself), nil under another label style.
func storedSpellingNames(lt *LabelTranslator, label string) []string {
	if lt == nil || lt.style != LabelStyleUnderscores {
		return nil
	}
	keys := lower.StoredSpellingKeys(label, lt.ToVL(label))
	if len(keys) < 2 {
		return nil
	}
	return keys[1:]
}

// storedSpellingCopies are the pipes the stats pushdown runs ahead of its own on the labels its filters compare: a
// row that stores the label under another spelling and not under its own name gets it under its own name, where the
// pipes and the checks that follow read it as the stored value Loki's label of that name is
// (semantics/underscore-label-filter-on-stored-dotted-field).
func storedSpellingCopies(lt *LabelTranslator, filters []translator.DropCondition) string {
	var pipes []logsql.Pipe
	var done []string
	for _, filter := range filters {
		if filter.Field == detectedLevelLabel || containsString(done, filter.Field) {
			continue
		}
		done = append(done, filter.Field)
		own := logsql.QuoteFieldName(filter.Field)
		for _, name := range storedSpellingNames(lt, filter.Field) {
			missing := logsql.NotExpr{Expr: logsql.FieldFilter{Field: own, Op: logsql.FieldOpAny}}
			stored := logsql.FieldFilter{Field: logsql.QuoteFieldName(name), Op: logsql.FieldOpAny}
			pipes = append(pipes, logsql.PipeFormat{If: logsql.AllOf{missing, stored}, Template: "<" + name + ">", ResultField: own})
		}
	}
	return appendPipes("", pipes...)
}
