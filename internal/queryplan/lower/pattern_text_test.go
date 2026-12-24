package lower

import (
	"slices"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// patternTextsCompared is the pair the comparisons of this package hold when p has a `| pattern` stage: want, the
// string translator's query, with the pipes the lowering writes for each pattern stage in place of the translator's
// `| extract "<pattern>"` (translate.ExtractPatternStage: the extract pipe with plain placeholders and its markers,
// or the pattern's regexp), and got, the lowering's query, without the capture markers its groupings carry for the
// placeholders a literal decides (translate.CaptureSet.MarkersFor). Both are the lowering's own, by design
// (semantics/pattern-empty-capture-label, WritesParsedEmptyLabels), held to Loki by the differentials of
// internal/proxy and pinned by TestPlanRateText, TestPlanVectorAggregationText, TestPlanNestedVectorAggregationText
// and TestPlanRebuildsParsedLabelOperand; the rest of the text is held here. The pair is returned as it was when p
// has no such stage.
func patternTextsCompared(p *queryplan.Plan, want, got *logsql.Query) (*logsql.Query, *logsql.Query) {
	if p == nil || want == nil || got == nil {
		return want, got
	}
	var patterns []string
	forEachParse(p.Root, func(ps *queryplan.Parse) {
		if ps.Type == logql.ParserPattern {
			patterns = append(patterns, ps.Param)
		}
	})
	if len(patterns) == 0 {
		return want, got
	}
	pipes := make([]logsql.Pipe, 0, len(want.Pipes))
	changed := false
	for _, pipe := range want.Pipes {
		if ex, ok := pipe.(logsql.PipeExtract); ok && ex.If == nil && ex.From == "" && slices.Contains(patterns, ex.Pattern) {
			if own, _, ok := translate.ExtractPatternStage(ex.Pattern); ok {
				// Read back from their text, as got is: the nodes the parser builds, not the ones the stage builds.
				parsed, err := logsql.Parse("* " + pipesText(own))
				if err != nil {
					panic(err)
				}
				pipes = append(pipes, parsed.Pipes...)
				changed = true
				continue
			}
		}
		pipes = append(pipes, pipe)
	}
	if !changed {
		return want, got
	}
	w := *want
	w.Pipes = pipes
	g := *got
	g.Pipes = make([]logsql.Pipe, 0, len(got.Pipes))
	for _, pipe := range got.Pipes {
		switch pp := pipe.(type) {
		case logsql.PipeStats:
			var by []logsql.GroupKey // nil when no key is left, as the parser leaves it
			for _, k := range pp.By {
				if !translate.IsCaptureMarker(k.Field) {
					by = append(by, k)
				}
			}
			pp.By = by
			pipe = pp
		case logsql.PipeFields:
			pp.Labels = slices.DeleteFunc(slices.Clone(pp.Labels), translate.IsCaptureMarker)
			pipe = pp
		}
		g.Pipes = append(g.Pipes, pipe)
	}
	return &w, &g
}

// queryLowersPattern reports a query text with a `| pattern` stage the lowering writes its own pipes for
// (WritesParsedEmptyLabels).
func queryLowersPattern(q string) bool {
	expr, err := logql.Parse(q)
	if err != nil {
		return false
	}
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		return false
	}
	queryplan.Resolve(p)
	_, pattern := WritesParsedEmptyLabels(p)
	return pattern
}
