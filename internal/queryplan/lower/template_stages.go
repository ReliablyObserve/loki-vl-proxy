package lower

import (
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// The template stages of a query are the plan's proxy-evaluated part of a query whose pipeline holds a template that
// calls a function. VictoriaLogs' format pipe has no template functions, so the lowering writes no text for such a
// stage. The plan declares instead where the pipeline splits and which stages from there the proxy runs over each
// entry (a bounded proxy evaluation, registry semantics/line-format-template-functions-on-victorialogs): the stages
// before the split, the prefix, are read through the proxy's own routes, and the proxy runs the rest as Loki's
// pipeline runs them. The handlers read the declaration (internal/proxy templatePipelinePlanOf) and evaluate it; a
// query the plan does not declare keeps Loki's fixed 500 (semantics/template-function-stages-the-proxy-does-not-run).

// TemplateStagesConstruct names the declaration where the lowering's delegations are counted (the route parity, the
// shadow and the metric differential): a query whose template stages the proxy evaluates.
const TemplateStagesConstruct = "proxy-evaluated template stages"

// TemplateStages is the plan's declaration of the template stages of a query: a log query, or a range aggregation of
// one under vector aggregations and rankings, whose pipeline splits at Split.
type TemplateStages struct {
	// Levels are the vector aggregations (VectorAgg) and rankings (Rank) around the range aggregation, innermost
	// first.
	Levels []queryplan.Node
	// Range is the range aggregation, nil for a log query.
	Range *queryplan.RangeAgg
	// Select is the log query whose pipeline splits.
	Select *queryplan.LogSelect
	// Pipeline is Select's stages up to the unwrap, as Loki's query optimizer leaves them (LokiRemoveLineFormat: a
	// range aggregation that does not measure the line drops a line_format no line filter or parser reads).
	Pipeline []queryplan.Stage
	// Split is the first stage of Pipeline the proxy runs; every stage from it is one TemplateStageRuns accepts.
	Split int
	// Unwrap is the unwrap stage of a range function over an unwrapped label, Post the label filters after it.
	Unwrap *queryplan.Unwrap
	Post   []*queryplan.LabelFilter
}

// Stages are the stages the proxy runs over each entry: Pipeline from Split.
func (d *TemplateStages) Stages() []queryplan.Stage { return d.Pipeline[d.Split:] }

// TemplateStagesError is the lowering's answer for a plan whose template stages the proxy evaluates
// (DeclareTemplateStages): no VictoriaLogs text is written for the whole query, and the handlers run the declared
// stages. It is ErrNotLowered and unwraps to the NotLoweredError named TemplateStagesConstruct, so a caller that only
// asks whether the plan writes the query keeps reading it as before.
type TemplateStagesError struct {
	Stages *TemplateStages
}

func (e *TemplateStagesError) Error() string {
	return fmt.Sprintf("lower: %s split at stage %d", TemplateStagesConstruct, e.Stages.Split)
}

// Unwrap is the delegation the declaration replaces for a caller that reads NotLoweredError.
func (e *TemplateStagesError) Unwrap() error {
	return &NotLoweredError{Construct: TemplateStagesConstruct}
}

// templateStagesDecision replaces a delegation err of the lowering of p by the plan's declaration of its template
// stages when p has one and its answer reads what they write (TemplateStagesReach): the query the lowering does not
// write is one the proxy evaluates. Any other error, and any other plan, keeps err. The public entry points apply it
// once, at the root: an operand's lowering inside them keeps its own delegation.
func templateStagesDecision(p *queryplan.Plan, err error) error {
	if err == nil || err == ErrBudgetExhausted {
		return err
	}
	var nl *NotLoweredError
	if _, ok := err.(*TemplateStagesError); ok || !asNotLowered(err, &nl) {
		return err
	}
	if !holdsFormatStage(p.Root) {
		return err
	}
	if d, ok := DeclareTemplateStages(p); ok && TemplateStagesReach(p) && !d.Open() {
		return &TemplateStagesError{Stages: d}
	}
	return err
}

// Open is whether the answer the proxy gives from the declared stages is known to differ from Loki's, so the lowering
// does not declare them (they keep their delegation): the prefix before the split holds a json or logfmt extraction
// list, and either
//   - the metric counts lines or bytes and is not directly under a sum by labels: the prefix's own count has one series
//     per stream, where Loki has one per listed value (semantics/unwrap-extraction-list-series-identity), or
//   - a logfmt list is directly under a sum: Loki's parser stops at the labels the sum asks for
//     (semantics/logfmt-parent-sum-hints-without-unwrap).
func (d *TemplateStages) Open() bool {
	if d.Range == nil {
		return false
	}
	list, logfmt := false, false
	for _, stage := range d.Pipeline[:d.Split] {
		if p, ok := stage.(*queryplan.Parse); ok && len(p.Fields) > 0 {
			list, logfmt = list || p.Type == logql.ParserJSON || p.Type == logql.ParserLogfmt, logfmt || p.Type == logql.ParserLogfmt
		}
	}
	if !list {
		return false
	}
	underSum := false
	if len(d.Levels) > 0 {
		v, ok := d.Levels[0].(*queryplan.VectorAgg)
		underSum = ok && v.Op == logql.VectorSum && (v.By == nil || !v.By.Without)
	}
	if d.Unwrap == nil {
		return logfmt || !underSum
	}
	return logfmt && underSum && (d.Range.Op == logql.RangeSumOverTime || d.Range.Op == logql.RangeRate)
}

// holdsFormatStage is whether the pipeline of root (under vector aggregations and rankings, a range aggregation's or
// a log query's) holds a line_format or label_format stage: the declaration names none otherwise, and the check
// allocates nothing.
func holdsFormatStage(root queryplan.Node) bool {
	for {
		switch v := root.(type) {
		case *queryplan.VectorAgg:
			root = v.In
		case *queryplan.Rank:
			root = v.In
		case *queryplan.RangeAgg:
			if v.In == nil {
				return false
			}
			root = v.In
		case *queryplan.LogSelect:
			return slices.ContainsFunc(v.Stages, func(s queryplan.Stage) bool {
				switch s.(type) {
				case *queryplan.LineFormat, *queryplan.LabelFormat:
					return true
				}
				return false
			})
		default:
			return false
		}
	}
}

// asNotLowered is errors.As for a NotLoweredError without the reflection errors.As pays.
func asNotLowered(err error, nl **NotLoweredError) bool {
	for err != nil {
		if e, ok := err.(*NotLoweredError); ok {
			*nl = e
			return true
		}
		u, ok := err.(interface{ Unwrap() error })
		if !ok {
			return false
		}
		err = u.Unwrap()
	}
	return false
}

// TemplateUnwrapOps are the range functions over an unwrapped label the proxy evaluates over template stages.
var TemplateUnwrapOps = map[logql.RangeOp]bool{
	logql.RangeSumOverTime: true, logql.RangeAvgOverTime: true, logql.RangeMinOverTime: true,
	logql.RangeMaxOverTime: true, logql.RangeFirstOverTime: true, logql.RangeLastOverTime: true,
	logql.RangeStddevOverTime: true, logql.RangeStdvarOverTime: true,
	logql.RangeQuantileOverTime: true, logql.RangeRate: true, logql.RangeRateCounter: true,
}

// DeclareTemplateStages is the plan's declaration of the template stages of p, ok false when the plan declares none:
// the pipeline splits before its first template stage that calls a function, or, in a metric, before an earlier
// label_format (TemplateSplit).
func DeclareTemplateStages(p *queryplan.Plan) (*TemplateStages, bool) {
	if p == nil {
		return nil, false
	}
	return DeclareTemplateStagesOf(p.Root, TemplateSplit)
}

// DeclareTemplateStagesOf is DeclareTemplateStages of the node root, with the split chosen by splitOf (the pipeline,
// whether it is a metric's; -1 for none): a log query; or count_over_time, rate, bytes_over_time or bytes_rate of a log
// query without a grouping of its own (rate also over an unwrapped label), or a range function over an unwrapped label
// (TemplateUnwrapOps) with label filters after the unwrap (TemplateLabelFilterRuns), with a positive offset or none;
// under vector aggregations and rankings (a topk or bottomk of at least one).
func DeclareTemplateStagesOf(root queryplan.Node, splitOf func([]queryplan.Stage, bool) int) (*TemplateStages, bool) {
	d := &TemplateStages{}
	n := root
levels:
	for {
		switch v := n.(type) {
		case *queryplan.VectorAgg:
			d.Levels, n = append(d.Levels, v), v.In
		case *queryplan.Rank:
			if (v.Op == logql.VectorTopK || v.Op == logql.VectorBottomK) && v.K < 1 {
				return nil, false
			}
			d.Levels, n = append(d.Levels, v), v.In
		default:
			break levels
		}
	}
	slices.Reverse(d.Levels)
	switch v := n.(type) {
	case *queryplan.LogSelect:
		if len(d.Levels) > 0 {
			return nil, false
		}
		d.Select, d.Pipeline = v, v.Stages
	case *queryplan.RangeAgg:
		if v.In == nil || v.HasOffset && v.Offset <= 0 || v.Range <= 0 {
			return nil, false
		}
		stages := v.In.Stages
		u := slices.IndexFunc(stages, func(s queryplan.Stage) bool { _, ok := s.(*queryplan.Unwrap); return ok })
		switch v.Op {
		case logql.RangeCountOverTime, logql.RangeBytesOverTime, logql.RangeBytesRate:
			if u >= 0 || v.By != nil {
				return nil, false
			}
		case logql.RangeRate:
			if u < 0 && v.By != nil {
				return nil, false
			}
		default:
			if !TemplateUnwrapOps[v.Op] || u < 0 {
				return nil, false
			}
		}
		d.Range, d.Select, d.Pipeline = v, v.In, stages
		if u >= 0 {
			for _, stage := range stages[u+1:] {
				lf, ok := stage.(*queryplan.LabelFilter)
				if !ok || !TemplateLabelFilterRuns(lf) {
					return nil, false
				}
				d.Post = append(d.Post, lf)
			}
			d.Unwrap, d.Pipeline = stages[u].(*queryplan.Unwrap), stages[:u:u]
		}
		if v.Op != logql.RangeBytesOverTime && v.Op != logql.RangeBytesRate {
			d.Pipeline = LokiRemoveLineFormat(d.Pipeline)
		}
	default:
		return nil, false
	}
	if d.Split = splitOf(d.Pipeline, d.Range != nil); d.Split < 0 {
		return nil, false
	}
	return d, true
}

// LokiRemoveLineFormat is the pipeline of a range aggregation that does not measure the line as Loki's query
// optimizer leaves it: a line_format with no line filter or parser after it is removed (it changes nothing a count of
// lines or a label reads).
func LokiRemoveLineFormat(pipeline []queryplan.Stage) []queryplan.Stage {
	if !slices.ContainsFunc(pipeline, isLineFormat) {
		return pipeline
	}
	out := make([]queryplan.Stage, 0, len(pipeline))
	for i, stage := range pipeline {
		if isLineFormat(stage) && !slices.ContainsFunc(pipeline[i:], readsLineForOptimizer) {
			continue
		}
		out = append(out, stage)
	}
	return out
}

func isLineFormat(stage queryplan.Stage) bool {
	_, ok := stage.(*queryplan.LineFormat)
	return ok
}

// readsLineForOptimizer is a stage that keeps a line_format before it in Loki's optimizer: a line filter or a parser.
func readsLineForOptimizer(stage queryplan.Stage) bool {
	switch stage.(type) {
	case *queryplan.LineFilter, *queryplan.Parse:
		return true
	}
	return false
}

// TemplateSplit is where the proxy splits pipeline, -1 when it does not run it: before the first template stage that
// calls a function, or, in a metric (metric), before an earlier label_format, whose labels the native routes leave
// out of the series of the prefix's metric; every stage from the split must be one TemplateStageRuns accepts. A
// metric with no template function splits before its first label_format. An unpack before the split moves the split
// to it when every stage from there runs.
func TemplateSplit(pipeline []queryplan.Stage, metric bool) int {
	runs := func(from int) bool {
		return from >= 0 && !slices.ContainsFunc(pipeline[from:], func(s queryplan.Stage) bool { return !TemplateStageRuns(s) })
	}
	split := slices.IndexFunc(pipeline, StageCallsTemplateFunction)
	if metric {
		if first := slices.IndexFunc(pipeline, IsLabelFormatStage); first >= 0 && (split < 0 || first < split) && runs(first) {
			return first
		}
	}
	if !runs(split) {
		return -1
	}
	// An unpack before the split runs in the proxy too: VictoriaLogs' unpack marks no line it fails on, the proxy's
	// sets Loki's JSONParserErr labels, and a metric over such a line is Loki's pipeline error
	// (semantics/template-prefix-unpack-error-labels).
	if u := slices.IndexFunc(pipeline[:split], isUnpackStage); u >= 0 {
		if runs(u) {
			return u
		}
		if slices.ContainsFunc(pipeline[split:], newTemplateLineFilter) {
			return -1
		}
	}
	return split
}

func isUnpackStage(s queryplan.Stage) bool {
	p, ok := s.(*queryplan.Parse)
	return ok && p.Type == logql.ParserUnpack
}

// newTemplateLineFilter is a pattern filter or a filter with `or` alternatives: after an unpack the proxy cannot run
// (a stage between it and the split does not run), they are not declared.
func newTemplateLineFilter(s queryplan.Stage) bool {
	f, ok := s.(*queryplan.LineFilter)
	return ok && (len(f.Or) > 0 || f.Op == logql.LineFilterContainsPat || f.Op == logql.LineFilterExcludePat)
}

// IsLabelFormatStage is whether s is a label_format.
func IsLabelFormatStage(s queryplan.Stage) bool {
	_, ok := s.(*queryplan.LabelFormat)
	return ok
}

// StageCallsTemplateFunction is whether stage is a line_format or label_format whose template calls a function.
func StageCallsTemplateFunction(stage queryplan.Stage) bool {
	switch s := stage.(type) {
	case *queryplan.LineFormat:
		t := logql.ParseLineTemplate(s.Template)
		return t != nil && len(t.Funcs) > 0
	case *queryplan.LabelFormat:
		for _, f := range s.Formats {
			if t := logql.ParseLineTemplate(f.Value); !f.Rename && t != nil && len(t.Funcs) > 0 {
				return true
			}
		}
	}
	return false
}

// TemplateStageRuns is whether the proxy runs stage over each entry: a line_format, a label_format, a decolorize, a
// line filter (TemplateLineFilterRuns), a label filter (TemplateLabelFilterRuns), a drop or keep whose matchers
// compile, or a parser TemplateParserRuns accepts.
func TemplateStageRuns(stage queryplan.Stage) bool {
	switch s := stage.(type) {
	case *queryplan.LineFormat, *queryplan.LabelFormat, *queryplan.Decolorize:
		return true
	case *queryplan.LineFilter:
		return TemplateLineFilterRuns(s)
	case *queryplan.Drop:
		return dropMatchersCompile(s.Matchers)
	case *queryplan.Keep:
		return dropMatchersCompile(s.Matchers)
	case *queryplan.LabelFilter:
		return TemplateLabelFilterRuns(s)
	case *queryplan.Parse:
		return TemplateParserRuns(s)
	}
	return false
}

func dropMatchersCompile(matchers []logql.DropMatcher) bool {
	for _, m := range matchers {
		if _, err := translate.NewDropCondition(m.Name, m.Op, m.Value); err != nil {
			return false
		}
	}
	return true
}

// TemplateLineFilterRuns is whether the proxy runs a line filter stage over each line, with its `or` alternatives:
// contains, a regexp that compiles, a pattern (|>, as Loki's pattern matcher keeps a line:
// logql.PatternLineFilterKeeps) and their negations. An ip() filter, or an alternative that is one, is not run.
func TemplateLineFilterRuns(s *queryplan.LineFilter) bool {
	if s.IP || slices.ContainsFunc(s.Or, func(a logql.LineFilterAlt) bool { return a.IP }) {
		return false
	}
	switch s.Op {
	case logql.LineFilterContains, logql.LineFilterExcludes, logql.LineFilterContainsPat, logql.LineFilterExcludePat:
		return true
	case logql.LineFilterMatchRe, logql.LineFilterExcludeRe:
		for _, v := range append([]string{s.Value}, alternativeValues(s)...) {
			if _, err := regexp.Compile("(?s)" + v); err != nil {
				return false
			}
		}
		return true
	}
	return false
}

// alternativeValues are the texts of a line filter's `or` alternatives.
func alternativeValues(s *queryplan.LineFilter) []string {
	out := make([]string, len(s.Or))
	for i, a := range s.Or {
		out[i] = a.Value
	}
	return out
}

// TemplateParserRuns is whether the proxy runs a parser stage: json with no parameters or with expressions it reads
// (JSONExpressionPath), logfmt with or without keys and flags, a regexp, a pattern or an unpack.
func TemplateParserRuns(s *queryplan.Parse) bool {
	switch s.Type {
	case logql.ParserRegexp, logql.ParserPattern:
		return s.Param != ""
	case logql.ParserUnpack:
		return s.Param == "" && len(s.Fields) == 0
	case logql.ParserJSON:
		// Param holds the expressions' text when the stage lists some.
		return (s.Param == "" || len(s.Fields) > 0) && !s.Strict && !s.KeepEmpty &&
			!slices.ContainsFunc(s.Fields, func(f logql.ExtractionField) bool { return len(JSONExpressionPath(f.Expression)) == 0 })
	case logql.ParserLogfmt:
		return s.Param == "" || len(s.Fields) > 0 || s.Strict || s.KeepEmpty
	}
	return false
}

// JSONExpressionPath turns a Loki json expression (`a.b`, `a[0]`, `["a b"].c`) into a key path, array indexes as
// "[n]"; nil when it cannot be read.
func JSONExpressionPath(expr string) []string {
	var path []string
	for i := 0; i < len(expr); {
		switch c := expr[i]; c {
		case '.':
			i++
		case '[':
			end := strings.IndexByte(expr[i:], ']')
			if end < 0 {
				return nil
			}
			inner := strings.TrimSpace(expr[i+1 : i+end])
			if key, err := strconv.Unquote(inner); err == nil {
				path = append(path, key)
			} else if _, err := strconv.Atoi(inner); err == nil {
				path = append(path, "["+inner+"]")
			} else {
				return nil
			}
			i += end + 1
		default:
			j := i
			for j < len(expr) && expr[j] != '.' && expr[j] != '[' {
				j++
			}
			path = append(path, strings.TrimSpace(expr[i:j]))
			i = j
		}
	}
	return path
}

// TemplateLabelFilterRuns is whether the proxy runs a label filter stage over each entry: leaves of a string or ip()
// comparison that compile (OrderedLabelFilterExpr), or of a number, duration or byte size comparison of a plain label
// name (UnwrapComparison), joined with and and or.
func TemplateLabelFilterRuns(stage *queryplan.LabelFilter) bool {
	expr := stage.Expr
	if expr == nil {
		expr, _ = logql.ParseLabelFilterExpr(stage.Raw)
	}
	return expr != nil && labelFilterExprRuns(expr)
}

func labelFilterExprRuns(expr *logql.LabelFilterExpr) bool {
	if !expr.IsLeaf() {
		return (expr.Op == logql.LabelFilterAnd || expr.Op == logql.LabelFilterOr) &&
			labelFilterExprRuns(expr.Left) && labelFilterExprRuns(expr.Right)
	}
	leaf := &logql.LabelFilterStage{Raw: expr.Leaf, Expr: expr}
	if e, ok := OrderedLabelFilterExpr(leaf); ok {
		var err error
		if e.Kind == logql.LabelFilterValueIP {
			_, err = translate.NewIPLabelFilterCondition(e.Name, e.Value, e.Cmp == "!=")
		} else {
			cmp, value := LiteralRegexpMatcher(e.Cmp, e.Value)
			_, err = translate.NewLabelFilterCondition(e.Name, cmp, value)
		}
		return err == nil
	}
	_, _, literal, ok := UnwrapComparison(leaf)
	if !ok {
		return false
	}
	if _, err := strconv.ParseFloat(literal, 64); err == nil {
		return true
	}
	if _, err := time.ParseDuration(literal); err == nil {
		return true
	}
	// A byte size the label filter grammar read as one.
	return leaf.Expr.Kind == logql.LabelFilterValueBytes
}
