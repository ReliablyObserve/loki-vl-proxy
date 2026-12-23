package lower

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// WritesParsedEmptyLabels reports a plan whose text the lowering writes otherwise than the string translator for a
// regexp or pattern stage that can set a label with an empty value, as Loki keeps it: regexp for a `| regexp` whose
// named group can match nothing, sent with its capture marker (translate.ExtractRegexpStage,
// semantics/regexp-empty-group-label), pattern for a `| pattern` with a named placeholder, sent as the extract pipe
// with plain placeholders and its markers, or as its regexp (translate.ExtractPatternStage,
// semantics/pattern-empty-capture-label), where the translator sends the text as written. The proxy serves the
// plan's text for these rows; the corpus shadow counts them as the cases' known divergence, and the differential
// tests of internal/proxy hold the answers to Loki's.
func WritesParsedEmptyLabels(p *queryplan.Plan) (regexp, pattern bool) {
	if p == nil {
		return false, false
	}
	return writesParsedEmptyLabels(p.Root)
}

func writesParsedEmptyLabels(n queryplan.Node) (regexp, pattern bool) {
	forEachParse(n, func(p *queryplan.Parse) {
		switch p.Type {
		case logql.ParserRegexp:
			if set := translate.RegexpCaptureSet(p.Param); set.Marker != "" {
				regexp = true
			}
		case logql.ParserPattern:
			if _, _, ok := translate.ExtractPatternStage(p.Param); ok {
				pattern = true
			}
		}
	})
	return regexp, pattern
}

// forEachParse calls fn for each parser stage of the log queries under n, in query order.
func forEachParse(n queryplan.Node, fn func(*queryplan.Parse)) {
	switch n := n.(type) {
	case *queryplan.LogSelect:
		for _, st := range n.Stages {
			if p, ok := st.(*queryplan.Parse); ok {
				fn(p)
			}
		}
	case *queryplan.RangeAgg:
		if n.In != nil {
			forEachParse(n.In, fn)
		}
	case *queryplan.VectorAgg:
		forEachParse(n.In, fn)
	case *queryplan.Rank:
		forEachParse(n.In, fn)
	case *queryplan.LabelReplace:
		forEachParse(n.In, fn)
	case *queryplan.BinOp:
		forEachParse(n.L, fn)
		forEachParse(n.R, fn)
	}
}
