package lower

import (
	"regexp"
	"slices"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// A filter on detected_level after a stage (semantics/level-filter-after-stage). Loki attaches detected_level to
// every entry at ingest, so a later parser never writes it: a key or capture of that name becomes
// detected_level_extracted. Line filters, line_format, decolorize, parsers, and a drop, keep or label_format that
// does not name the label leave it as ingested, and a filter on it selects the same entries ahead of those stages,
// where the lowering writes it. A drop of the name, or a keep without it, removes the label: a filter that follows
// with no parser in between compares "". Any other stage that touches the label (a drop or keep matcher on it, a
// label_format from or to it, a parser after it was removed, unpack) leaves the filter to the string translator.

// levelState is what detected_level holds at a stage of a pipeline.
type levelState uint8

const (
	// levelIngest is the value Loki attached at ingest.
	levelIngest levelState = iota
	// levelAbsent is no label.
	levelAbsent
	// levelOther is a value the lowering does not follow.
	levelOther
)

// levelTransition is the state after the stage st, and whether a filter on detected_level may not stay behind st as
// the string translator writes it (every stage but a line filter, a label filter and a drop of the parser error
// labels alone).
func levelTransition(state levelState, st queryplan.Stage) (levelState, bool) {
	switch s := st.(type) {
	case *queryplan.LineFilter, *queryplan.LabelFilter:
		return state, false
	case *queryplan.Drop:
		if dropsOnlyErrorLabels(s) {
			return state, false
		}
		switch {
		case matchesName(s.Matchers, translate.DetectedLevelLabel):
			return levelOther, true
		case slices.Contains(s.Labels, translate.DetectedLevelLabel) && state != levelOther:
			return levelAbsent, true
		}
		return state, true
	case *queryplan.Keep:
		switch {
		case matchesName(s.Matchers, translate.DetectedLevelLabel):
			return levelOther, true
		case !slices.Contains(s.Labels, translate.DetectedLevelLabel) && state != levelOther:
			return levelAbsent, true
		}
		return state, true
	case *queryplan.LabelFormat:
		for _, f := range s.Formats {
			if f.Name == translate.DetectedLevelLabel || f.Rename && f.Value == translate.DetectedLevelLabel {
				return levelOther, true
			}
		}
		return state, true
	case *queryplan.LineFormat, *queryplan.Decolorize:
		return state, true
	case *queryplan.Parse:
		switch s.Type {
		case logql.ParserJSON, logql.ParserLogfmt, logql.ParserRegexp, logql.ParserPattern:
			if state == levelIngest {
				return state, true
			}
		}
		return levelOther, true
	}
	return levelOther, true
}

// matchesName reports a drop or keep matcher on the label name.
func matchesName(matchers []logql.DropMatcher, name string) bool {
	return slices.ContainsFunc(matchers, func(m logql.DropMatcher) bool { return m.Name == name })
}

// The plans of a filter every entry passes and of one none passes.
var (
	levelAllRows = &levelFilterNodes{}
	levelNoRows  = &levelFilterNodes{Never: true}
)

// isConstantLevelPlan reports a plan that does not read the label: it may stand anywhere.
func isConstantLevelPlan(p *levelFilterNodes) bool { return p == levelAllRows || p == levelNoRows }

// checkLevelAfterStage is the plan of a label filter that names detected_level after a stage, in the state the label
// is in there, or the construct of one the lowering does not write. A filter on the ingest value is written as one no
// stage precedes (levelStage); a comparison with "" there, and any filter on a removed label, passes every entry or
// none.
func checkLevelAfterStage(e *logql.LabelFilterExpr, state levelState, prof Profile) (*levelFilterNodes, string) {
	// A metric query stays with the translator for now: its exact text makes the stats route send a level probe and
	// is slower than the translator's text on a first ask over data with no stored level (a later change).
	if state == levelOther || prof.metric {
		return nil, levelAfterStageConstruct
	}
	if !e.IsLeaf() {
		return nil, levelTreeConstruct
	}
	if e.Name != translate.DetectedLevelLabel {
		return nil, levelSpellingConstruct
	}
	op := e.Cmp
	if op == "==" {
		op = "="
	}
	stringFilter := e.Kind == logql.LabelFilterValueString && (op == "=" || op == "!=" || op == "=~" || op == "!~")
	switch {
	case !stringFilter:
		return nil, levelFormConstruct
	case state == levelAbsent:
		return constantLevelPlan(op, e.Value, "")
	case e.Value == "" && (op == "=" || op == "!="):
		// Every entry has a level at ingest: any value that is not "" answers for it.
		return constantLevelPlan(op, e.Value, "unknown")
	}
	return levelStage(e, prof)
}

// constantLevelPlan is the plan of the matcher op value on a label that holds label on every entry.
func constantLevelPlan(op, value, label string) (*levelFilterNodes, string) {
	var match bool
	switch op {
	case "=", "!=":
		match = label == value
	default:
		re, err := regexp.Compile("^(?:" + translate.LokiLabelFilterPattern(value) + ")$")
		if err != nil {
			return nil, levelFormConstruct
		}
		match = re.MatchString(label)
	}
	if op == "!=" || op == "!~" {
		match = !match
	}
	if match {
		return levelAllRows, ""
	}
	return levelNoRows, ""
}

// hoistLevelFilters is sel with the filters on the ingest value after the stage at index first moved ahead of it,
// in their order: the pipeline Loki answers the same for, since the filters read the value no stage between changes.
func hoistLevelFilters(sel *queryplan.LogSelect, levels *levelStages, first int) *queryplan.LogSelect {
	var moved, rest []queryplan.Stage
	// The plans follow the stage order: those of the moved filters come ahead of the constant ones left behind.
	var ahead, behind []*levelFilterNodes
	k := 0
	for i, st := range sel.Stages {
		if f, ok := st.(*queryplan.LabelFilter); ok && isLevelLeaf(f.Expr) {
			p := levels.plan(k)
			k++
			switch {
			case i < first:
				ahead = append(ahead, p)
			case isConstantLevelPlan(p):
				behind = append(behind, p)
			default:
				ahead = append(ahead, p)
				moved = append(moved, st)
				continue
			}
		}
		if i >= first {
			rest = append(rest, st)
		}
	}
	stages := append(append(append(make([]queryplan.Stage, 0, len(sel.Stages)), sel.Stages[:first]...), moved...), rest...)
	ordered := levelStages{any: levels.any, mode: levels.mode, hoistFrom: len(ahead) - len(moved), hoistTo: len(ahead)}
	for _, p := range append(ahead, behind...) {
		ordered.add(p)
	}
	*levels = ordered
	return &queryplan.LogSelect{Matchers: sel.Matchers, Stages: stages, Sem: sel.Sem}
}

// guard is the pipes of a parser behind the derivation of detected_level in a metric row: a grouping reads the
// derived value from the field of that name, which the parser must not overwrite with a line's own key of the name
// (Loki's detected_level_extracted). VictoriaLogs' keep_original_fields keeps every field already set, as Loki keeps
// a stream label or structured metadata over a parsed key.
func (w *levelWriter) guard(pipes []logsql.Pipe) []logsql.Pipe {
	if !w.wrote || w.levels.mode != translate.DetectedLevelFilterMetric {
		return pipes
	}
	out := slices.Clone(pipes)
	for i, p := range out {
		switch p := p.(type) {
		case logsql.PipeUnpackJSON:
			p.KeepOriginalFields = true
			out[i] = p
		case logsql.PipeUnpackLogfmt:
			p.KeepOriginalFields = true
			out[i] = p
		case logsql.PipeExtract:
			p.KeepOriginalFields = true
			out[i] = p
		case logsql.PipeExtractRegexp:
			p.KeepOriginalFields = true
			out[i] = p
		}
	}
	return out
}

// WritesLevelAfterStage reports a plan with a filter on detected_level after a stage that the lowering writes as
// Loki reads it, where the string translator filters the field a parser, a drop or a formatting stage leaves, or a
// metric with a parser behind such a filter, whose derived value the translator lets the parser overwrite
// (semantics/level-filter-after-stage).
func WritesLevelAfterStage(p *queryplan.Plan) bool { return nodeWritesLevelAfterStage(p.Root) }

func nodeWritesLevelAfterStage(n queryplan.Node) bool {
	switch n := n.(type) {
	case *queryplan.LogSelect:
		return selectWritesLevelAfterStage(n)
	case *queryplan.RangeAgg:
		return n.In != nil && (selectWritesLevelAfterStage(n.In) || parsesBehindLevelFilter(n.In))
	case *queryplan.VectorAgg:
		return nodeWritesLevelAfterStage(n.In)
	case *queryplan.Rank:
		return nodeWritesLevelAfterStage(n.In)
	case *queryplan.LabelReplace:
		return nodeWritesLevelAfterStage(n.In)
	case *queryplan.BinOp:
		return nodeWritesLevelAfterStage(n.L) || nodeWritesLevelAfterStage(n.R)
	}
	return false
}

// parsesBehindLevelFilter reports a log query with a parser behind a filter on detected_level: in a metric row the
// lowering keeps the derived value over the parser (guard).
func parsesBehindLevelFilter(sel *queryplan.LogSelect) bool {
	filtered := false
	for _, st := range sel.Stages {
		switch s := st.(type) {
		case *queryplan.LabelFilter:
			filtered = filtered || s.Expr != nil && isLevelLeaf(s.Expr) && s.Expr.Value != ""
		case *queryplan.Parse:
			if filtered && s.Type != logql.ParserUnpack {
				return true
			}
		}
	}
	return false
}

// FiltersLevelFirst reports a metric of one log query with a filter on detected_level that no stage precedes: the
// string translator's text derives detected_level for it too.
func FiltersLevelFirst(p *queryplan.Plan) bool {
	n := p.Root
	for {
		switch v := n.(type) {
		case *queryplan.VectorAgg:
			n = v.In
			continue
		case *queryplan.LabelReplace:
			n = v.In
			continue
		case *queryplan.RangeAgg:
			if v.In == nil {
				return false
			}
			for _, st := range v.In.Stages {
				if f, ok := st.(*queryplan.LabelFilter); ok {
					if f.Expr != nil && isLevelLeaf(f.Expr) {
						return true
					}
					continue
				}
				if _, changes := levelTransition(levelIngest, st); changes {
					return false
				}
			}
		}
		return false
	}
}

func selectWritesLevelAfterStage(sel *queryplan.LogSelect) bool {
	state, staged, found := levelIngest, false, false
	for _, st := range sel.Stages {
		if f, ok := st.(*queryplan.LabelFilter); ok {
			if staged && f.Expr != nil && namesLevel(f.Expr) {
				if _, c := checkLevelAfterStage(f.Expr, state, Profile{}); c != "" {
					return false
				}
				found = true
			}
			continue
		}
		if next, changes := levelTransition(state, st); changes {
			state, staged = next, true
		}
	}
	return found
}
