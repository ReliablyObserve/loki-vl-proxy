package lower

import (
	"slices"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// TemplateStagesReach is whether the answer of p reads what its template stages write, so that VictoriaLogs' format
// pipe, which runs no template function and leaves a label_format label out of a metric's series, cannot answer it:
// the handlers then evaluate the declared stages (registry semantics/line-format-template-functions-on-victorialogs).
// A log query reads a template that calls a function unless it is the one line_format the proxy renders itself (no
// later stage reads the line); a metric reads it when the output reaches its series or a later stage, or when a
// label_format without a function writes a label of its series.
func TemplateStagesReach(p *queryplan.Plan) bool {
	if p == nil {
		return false
	}
	if ls, ok := p.Root.(*queryplan.LogSelect); ok {
		return logSelectTemplateRefused(ls)
	}
	return templateOutputReaches(p.Root, keepAllLabels) || labelFormatSeriesReaches(p.Root, keepAllLabels, true)
}

// labelKept says whether a label of a log query's entries reaches the answer through the nodes around it.
type labelKept func(name string) bool

func keepAllLabels(string) bool { return true }
func keepNoLabels(string) bool  { return false }

func groupedKept(kept labelKept, g *queryplan.Grouping) labelKept {
	return func(name string) bool { return kept(name) && slices.Contains(g.Labels, name) != g.Without }
}

// templateOutputReaches walks n: whether a template that calls a function has an output the answer reads.
func templateOutputReaches(n queryplan.Node, kept labelKept) bool {
	switch v := n.(type) {
	case *queryplan.LogSelect:
		return pipelineTemplateReaches(v.Stages, kept, true, false)
	case *queryplan.RangeAgg:
		inner := kept
		if v.By != nil {
			inner = groupedKept(kept, v.By)
		}
		bytes := v.Op == logql.RangeBytesOverTime || v.Op == logql.RangeBytesRate
		return pipelineTemplateReaches(v.In.Stages, inner, false, bytes)
	case *queryplan.VectorAgg:
		inner := keepNoLabels // an aggregation with no grouping keeps no label
		if v.By != nil && (len(v.By.Labels) > 0 || v.By.Without) {
			inner = groupedKept(kept, v.By)
		}
		return templateOutputReaches(v.In, inner)
	case *queryplan.Rank:
		return templateOutputReaches(v.In, kept) // a ranking keeps every label of the series it keeps
	case *queryplan.BinOp:
		join := !scalarNode(v.L, 0) && !scalarNode(v.R, 0)
		return operandTemplateReaches(v.L, kept, join, v.Match) || operandTemplateReaches(v.R, kept, join, v.Match)
	case *queryplan.LabelReplace:
		return templateOutputReaches(v.In, kept)
	}
	return false
}

// operandTemplateReaches is templateOutputReaches of a binary operand: a join of two vectors also reads the labels it
// matches on, for an operand the handlers' evaluator answers alone (templateOperandRuns).
func operandTemplateReaches(operand queryplan.Node, kept labelKept, join bool, vm *queryplan.Matching) bool {
	if templateOutputReaches(operand, kept) {
		return true
	}
	return join && templateOperandRuns(operand) && templateOutputReaches(operand, matchedLabels(kept, vm))
}

// templateOperandRuns is whether the template stages of a binary operand asked alone are declared, under any
// label_replace calls.
func templateOperandRuns(operand queryplan.Node) bool {
	for {
		lr, ok := operand.(*queryplan.LabelReplace)
		if !ok {
			break
		}
		operand = lr.In
	}
	_, ok := DeclareTemplateStagesOf(operand, TemplateSplit)
	return ok
}

// matchedLabels is what a join of two vector operands reads of their labels besides kept: every label, the on() list,
// or all but the ignoring() list.
func matchedLabels(kept labelKept, vm *queryplan.Matching) labelKept {
	return func(name string) bool {
		if kept(name) || vm == nil || vm.Card == "" {
			return true
		}
		return slices.Contains(vm.MatchLabels, name) == (vm.Card == "on")
	}
}

// scalarNode is whether n folds to a number (no vector(n) in it): a literal, or arithmetic of literals.
func scalarNode(n queryplan.Node, depth int) bool {
	_, isVector, ok := constantNode(n, depth)
	return ok && !isVector
}

func constantNode(n queryplan.Node, depth int) (value float64, isVector, ok bool) {
	if depth >= 64 {
		return 0, false, false
	}
	switch v := n.(type) {
	case *queryplan.Scalar:
		return v.V, false, true
	case *queryplan.VectorLit:
		return v.V, true, true
	case *queryplan.BinOp:
		if v.Match != nil || v.Op == "and" || v.Op == "or" || v.Op == "unless" {
			return 0, false, false
		}
		_, lv, lok := constantNode(v.L, depth+1)
		_, rv, rok := constantNode(v.R, depth+1)
		if !lok || !rok || (lv || rv) && comparisonOp(v.Op) {
			return 0, false, false
		}
		return 0, lv || rv, true
	}
	return 0, false, false
}

func comparisonOp(op string) bool {
	switch op {
	case "==", "!=", ">", "<", ">=", "<=":
		return true
	}
	return false
}

// pipelineTemplateReaches is whether a template stage of pipeline that calls a function has an output the answer
// reads: the line of a log query (logLines), the line a later stage reads or measures (bytes), or a label that
// survives the later stages and the nodes around (kept) or that a later stage reads.
func pipelineTemplateReaches(pipeline []queryplan.Stage, kept labelKept, logLines, bytes bool) bool {
	for i, stage := range pipeline {
		switch s := stage.(type) {
		case *logql.LineFormatStage:
			if templateCallsFunction(s.Template) && (logLines || lineRead(pipeline[i+1:], bytes)) {
				return true
			}
		case *logql.LabelFormatStage:
			for _, f := range s.Formats {
				if !f.Rename && templateCallsFunction(f.Value) && labelRead(f.Name, pipeline[i+1:], kept) {
					return true
				}
			}
		}
	}
	return false
}

// labelFormatSeriesReaches walks n: whether a label_format without a template function writes a label (or, by a
// rename, removes one) of a metric's series that reaches the answer through the series identity. identity is false
// under a vector aggregation that groups by labels.
func labelFormatSeriesReaches(n queryplan.Node, kept labelKept, identity bool) bool {
	switch v := n.(type) {
	case *queryplan.RangeAgg:
		if !identity || v.By != nil {
			return false
		}
		return pipelineLabelFormatReaches(v.In.Stages, kept)
	case *queryplan.VectorAgg:
		switch {
		case v.By != nil && v.By.Without:
			return labelFormatSeriesReaches(v.In, groupedKept(kept, v.By), identity)
		case v.By != nil && len(v.By.Labels) > 0:
			return labelFormatSeriesReaches(v.In, groupedKept(kept, v.By), false)
		}
		return labelFormatSeriesReaches(v.In, keepNoLabels, identity)
	case *queryplan.Rank:
		return labelFormatSeriesReaches(v.In, kept, identity)
	case *queryplan.BinOp:
		read := kept
		if !scalarNode(v.L, 0) && !scalarNode(v.R, 0) {
			read = matchedLabels(kept, v.Match)
		}
		return labelFormatSeriesReaches(v.L, read, true) && templateOperandRuns(v.L) ||
			labelFormatSeriesReaches(v.R, read, true) && templateOperandRuns(v.R)
	case *queryplan.LabelReplace:
		return labelFormatSeriesReaches(v.In, kept, identity)
	}
	return false
}

// pipelineLabelFormatReaches is whether a label_format of pipeline without a template function writes a label that
// reaches the answer, or renames a label away that would.
func pipelineLabelFormatReaches(pipeline []queryplan.Stage, kept labelKept) bool {
	for i, stage := range pipeline {
		s, ok := stage.(*logql.LabelFormatStage)
		if !ok {
			continue
		}
		for _, f := range s.Formats {
			if !f.Rename {
				if t := logql.ParseLineTemplate(f.Value); t == nil || len(t.Funcs) > 0 {
					continue
				}
			}
			if labelRead(f.Name, pipeline[i+1:], kept) || f.Rename && labelRead(f.Value, pipeline[i+1:], kept) {
				return true
			}
		}
	}
	return false
}

// logSelectTemplateRefused is whether a log query's template that calls a function reaches its entries: any but the
// one line_format the proxy renders (the only one, with no later stage reading the line).
func logSelectTemplateRefused(ls *queryplan.LogSelect) bool {
	formats := 0
	for _, stage := range ls.Stages {
		if isLineFormat(stage) {
			formats++
		}
	}
	for i, stage := range ls.Stages {
		switch s := stage.(type) {
		case *logql.LineFormatStage:
			if templateCallsFunction(s.Template) && (formats > 1 || lineRead(ls.Stages[i+1:], false)) {
				return true
			}
		case *logql.LabelFormatStage:
			for _, f := range s.Formats {
				if !f.Rename && templateCallsFunction(f.Value) && labelRead(f.Name, ls.Stages[i+1:], keepAllLabels) {
					return true
				}
			}
		}
	}
	return false
}

func templateCallsFunction(text string) bool {
	t := logql.ParseLineTemplate(text)
	return t != nil && len(t.Funcs) > 0
}

func templateCallsName(text, name string) bool {
	t := logql.ParseLineTemplate(text)
	return t != nil && slices.Contains(t.Funcs, name)
}

func templateReadsField(text, name string) bool {
	t := logql.ParseLineTemplate(text)
	return t == nil || t.ReadsDot || slices.Contains(t.Fields, name)
}

// lineRead is whether a stage of rest reads the line before a line_format replaces it, or the range function measures
// the line (bytes) and no later line_format replaces it.
func lineRead(rest []queryplan.Stage, bytes bool) bool {
	for _, stage := range rest {
		switch s := stage.(type) {
		case *logql.LineFilterStage, *logql.ParserStage, *logql.DecolorizeStage:
			return true
		case *logql.LineFormatStage:
			return templateCallsName(s.Template, "__line__")
		case *logql.LabelFormatStage:
			for _, f := range s.Formats {
				if !f.Rename && templateCallsName(f.Value, "__line__") {
					return true
				}
			}
		}
	}
	return bytes
}

// labelRead is whether the label a label_format writes reaches the answer: a later stage reads it, or it survives the
// later drop, keep and label_format stages and the nodes around (kept). A conditional drop or keep keeps it.
func labelRead(name string, rest []queryplan.Stage, kept labelKept) bool {
	for _, stage := range rest {
		switch s := stage.(type) {
		case *logql.LabelFilterStage:
			if strings.Contains(s.Raw, name) {
				return true
			}
		case *logql.UnwrapStage:
			if s.Label == name {
				return true
			}
		case *logql.LineFormatStage:
			if templateReadsField(s.Template, name) {
				return true
			}
		case *logql.LabelFormatStage:
			for _, f := range s.Formats {
				if f.Rename && f.Value == name || !f.Rename && templateReadsField(f.Value, name) {
					return true
				}
			}
			for _, f := range s.Formats {
				if f.Name == name {
					return false
				}
			}
		case *logql.DropStage:
			if slices.Contains(s.Labels, name) {
				return false
			}
		case *logql.KeepStage:
			named := slices.Contains(s.Labels, name)
			for _, m := range s.Matchers {
				named = named || m.Name == name
			}
			if !named && (len(s.Labels) > 0 || len(s.Matchers) > 0) {
				return false
			}
		case *logql.ParserStage:
			return true
		}
	}
	return kept(name)
}
