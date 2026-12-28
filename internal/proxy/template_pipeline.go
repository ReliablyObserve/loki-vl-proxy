package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"text/template"
	"time"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The template pipeline evaluator answers a query whose template that calls a function has an output the answer reads
// (templateFunctionOnVictoriaLogs), which VictoriaLogs' format pipe cannot run (it has no template functions). The
// query's log pipeline is split before its first template stage that calls a function: the proxy's own routes answer
// the log query of the stages before it (the prefix, a nested query_range request, with its labels categorized), and
// the proxy runs the stages from the split over each entry they return, as Loki's pipeline does (Loki's recorded
// answers: TestTemplatePipelineMatchesLoki). A log query pages the prefix until its limit fills or the window ends; a
// range aggregation reads the prefix over its windows, page by page, and folds each entry into the sample grid of the
// raw-row evaluator (orderedJSONSampleGrid, buildOrderedJSONMetric). Memory is bounded by construction: one page of
// the prefix at a time, the limit's entries of a log query, at most two samples a series and step of a metric. As in
// Loki, the number of entries read is not bounded (owner decision 2026-12-09: a page read goes on past
// -manual-range-metric-row-limit, one page in memory; a raw-row read splits in time chunks under it); the series are
// bounded by the series limit, the template functions by their limits, all through the limit resolver and the one
// error layer. A shape the evaluator does not run keeps
// the refusal (Loki's fixed 500).

// templatePipelinePlan is a query the evaluator answers: a log query, or a range aggregation of one under vector
// aggregations.
type templatePipelinePlan struct {
	// prefix is the log query of the stages before the split, which the proxy's routes answer; prefixQuery is it typed.
	prefix      string
	prefixQuery *logqlpkg.LogQuery
	// expr is the query the plan answers, whose JSON parser error probes (jsonErrorProbes) decide a prefix's pipeline
	// error the stages drop (templateTailPipelineError).
	expr logqlpkg.Expr
	// stages are the stages from the split, which the evaluator runs over each entry.
	stages []logqlpkg.Stage
	// rangeOp is the range function of a metric query, empty for a log query.
	rangeOp logqlpkg.RangeOp
	window  time.Duration
	// offset is the range function's offset: each evaluation at t reads the window ending at t less it.
	offset time.Duration
	// aggs are the vector aggregations around the range aggregation, innermost first.
	aggs []*logqlpkg.VectorAggregation
	// rangeText and offsetText are the range function's range and offset as the query writes them.
	rangeText, offsetText string
	// labelOnly is whether the stages from the split read and write labels only (templateSeriesMetric).
	labelOnly bool
	// rawPrefix is whether the prefix is a selector and line filters only, which VictoriaLogs runs as Loki does: a
	// metric reads it as raw rows (templateRawSeries).
	rawPrefix bool
	// unwrap is the unwrap stage of a range function over an unwrapped label (templateUnwrapMetric), post the label
	// filters after it, quantile the quantile_over_time's φ and grouping the range function's own grouping.
	unwrap   *logqlpkg.UnwrapStage
	post     []templateLabelFilter
	quantile float64
	grouping *logqlpkg.Grouping
	// truncBytes, when truncLine, is n of a byte count's {{ __line__ | trunc n }}, the one line_format of stages that
	// are otherwise labels only (templateTruncLine): an entry's bytes are its length up to n.
	truncBytes int
	truncLine  bool
	// errorsDropped marks a plan whose prefix drops the parser's error labels (withoutPrefixErrors).
	errorsDropped bool
	// stepsRoute names the route a complete range answer keeps its settled steps under (armCompleteQuerySteps),
	// empty for a plan whose steps are not kept.
	stepsRoute string
	// storedLabel is the unwrapped label of a listed logfmt read whose list never writes it
	// (listedLogfmtUnwrapPlan): only an entry that holds it as a stored label can make a sample.
	storedLabel string
	// listedOutput is the one label a listed logfmt read writes and unwraps, with no label filter after the unwrap
	// (listedLogfmtUnwrapPlan): an entry that does not store it reads its sample straight from the line
	// (listedOutputSample).
	listedOutput string
	// parserHints are Loki's parser hints of a flagged logfmt stage directly under a sum by labels (the grouping's
	// labels, logfmtFlaggedPlan): the stage extracts those labels only and reads each line until it has them all
	// (templateExpressionParse). nil for none.
	parserHints []string
	// errorHints are the labels Loki's parsers extract for a range function over an unwrapped label
	// (unwrapParserHints), nil for every one: a parsed label outside them is not in the series an error names.
	errorHints map[string]bool
	// listedStats is the stats read of a root listed logfmt extremum (listedStatsReadOf), nil for the raw read only.
	listedStats *listedStatsRead
	// listedParse is the logfmt list of a listed logfmt read, run as Loki's parser runs it under the query's parser
	// hints (listedLogfmtUnwrapPlan).
	listedParse *listedLogfmtParse
	// vlNarrow, when set, is a VictoriaLogs filter every row that can make a sample passes, added to the raw read of
	// the prefix (listedHintedNarrowing).
	vlNarrow logsql.FilterExpr
	// projectKeys are the line keys of a listed read of listedOutput that VictoriaLogs unpacks for the evaluator
	// (listedProjectionPipes), nil when the evaluator reads every line.
	projectKeys []string
}

// templateUnwrapFuncs are the range functions over an unwrapped label the evaluator answers, by the name
// aggregateManualWindow computes them under (a rate over an unwrapped label is its sum per second).
var templateUnwrapFuncs = map[logqlpkg.RangeOp]string{
	logqlpkg.RangeSumOverTime: "sum", logqlpkg.RangeAvgOverTime: "avg", logqlpkg.RangeMinOverTime: "min",
	logqlpkg.RangeMaxOverTime: "max", logqlpkg.RangeFirstOverTime: "first", logqlpkg.RangeLastOverTime: "last",
	logqlpkg.RangeStddevOverTime: "stddev", logqlpkg.RangeStdvarOverTime: "stdvar",
	logqlpkg.RangeQuantileOverTime: "quantile", logqlpkg.RangeRate: "unwrap_rate", logqlpkg.RangeRateCounter: "rate_counter",
}

// templatePipelinePlanOf is the plan of query, nil when the evaluator does not answer it: the query's plan declares
// its template stages (lower.DeclareTemplateStages: where the pipeline splits and the stages the proxy runs from
// there), and the evaluator reads the split from the declaration. An instant log query is not answered (Loki's
// instant query error).
func templatePipelinePlanOf(query string, instant bool) *templatePipelinePlan {
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return nil
	}
	return templateDeclaredPlan(expr, resolvedPlan(query), instant)
}

// templatePipelinePlanOfExpr is templatePipelinePlanOf of a parsed expression (a binary operation's operand asked
// alone), planned on its own.
func templatePipelinePlanOfExpr(expr logqlpkg.Expr, instant bool) *templatePipelinePlan {
	p, err := queryplan.Build(expr, queryplan.Inputs{})
	if err != nil {
		return nil
	}
	return templateDeclaredPlan(expr, p, instant)
}

// templateDeclaredPlan is the evaluator's plan of expr at the split p declares (lower.DeclareTemplateStages), nil
// when p declares no template stages. The evaluator reads expr's own tree for the aggregations and stages it runs:
// p is built from expr, so its stages are expr's.
func templateDeclaredPlan(expr logqlpkg.Expr, p *queryplan.Plan, instant bool) *templatePipelinePlan {
	d, ok := lower.DeclareTemplateStages(p)
	if !ok {
		return nil
	}
	return templatePipelinePlanSplit(expr, instant, func(pipeline []logqlpkg.Stage, _ bool) int {
		if len(pipeline) != len(d.Pipeline) {
			return -1
		}
		return d.Split
	})
}

// templatePipelinePlanSplit is templatePipelinePlanOfExpr with the stage the evaluator runs the pipeline from chosen
// by splitOf (lower.TemplateSplit's signature: the pipeline, whether it is a metric's; -1 for none).
func templatePipelinePlanSplit(expr logqlpkg.Expr, instant bool, splitOf func([]logqlpkg.Stage, bool) int) *templatePipelinePlan {
	plan := &templatePipelinePlan{expr: expr}
	for {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		if !templateAggregationRuns(agg) {
			return nil
		}
		plan.aggs = append(plan.aggs, agg)
		expr = agg.Inner
	}
	slices.Reverse(plan.aggs)
	var lq *logqlpkg.LogQuery
	switch v := expr.(type) {
	case *logqlpkg.LogQuery:
		if instant || len(plan.aggs) > 0 {
			return nil // an instant log query is Loki's instant query error
		}
		lq = v
	case *logqlpkg.RangeAggregation:
		inner, ok := v.Inner.(*logqlpkg.LogQuery)
		if !ok || v.HasOffset() && v.OffsetDuration <= 0 || v.RangeDuration <= 0 {
			return nil
		}
		u := slices.IndexFunc(inner.Pipeline, func(s logqlpkg.Stage) bool { _, ok := s.(*logqlpkg.UnwrapStage); return ok })
		switch v.Op {
		case logqlpkg.RangeCountOverTime, logqlpkg.RangeBytesOverTime, logqlpkg.RangeBytesRate:
			if u >= 0 || v.Grouping != nil {
				return nil
			}
		case logqlpkg.RangeRate:
			if u < 0 && v.Grouping != nil {
				return nil
			}
		default:
			if _, unwrapped := templateUnwrapFuncs[v.Op]; !unwrapped || u < 0 {
				return nil
			}
		}
		plan.rangeOp, plan.window, plan.offset, lq = v.Op, v.RangeDuration, v.OffsetDuration, inner
		plan.rangeText, plan.offsetText = v.Range, v.Offset
		if u >= 0 {
			if lq = templateUnwrapPlan(plan, v, inner, u); lq == nil {
				return nil
			}
			plan.errorHints = templateErrorHints(plan, v, inner, u)
		}
	default:
		return nil
	}
	pipeline := lq.Pipeline
	if plan.rangeOp != "" && plan.rangeOp != logqlpkg.RangeBytesOverTime && plan.rangeOp != logqlpkg.RangeBytesRate {
		pipeline = lokiRemoveLineFormat(pipeline)
	}
	split := splitOf(pipeline, plan.rangeOp != "")
	if split < 0 {
		return nil
	}
	// The prefix also holds the line filters a line the stages keep must pass (templatePrefilters), and a filter after
	// a trunc that keeps the same entries read on the line as read (templateTruncFilter).
	prefix, stages := slices.Clip(pipeline[:split]), pipeline[split:]
	if exact := templateTruncFilter(stages); exact != nil {
		prefix, stages = append(prefix, exact), append([]logqlpkg.Stage{stages[0]}, stages[2:]...)
	}
	prefix = append(prefix, templatePrefilters(stages)...)
	stages = templateCountedStages(plan, stages)
	plan.prefixQuery = &logqlpkg.LogQuery{Selector: lq.Selector, Pipeline: prefix}
	plan.prefix = plan.prefixQuery.String()
	plan.stages = stages
	plan.rawPrefix = !slices.ContainsFunc(prefix, func(s logqlpkg.Stage) bool { return !rawLineFilter(s) })
	bytesOp := plan.rangeOp == logqlpkg.RangeBytesOverTime || plan.rangeOp == logqlpkg.RangeBytesRate
	plan.labelOnly = plan.rangeOp != "" && plan.unwrap == nil && !slices.ContainsFunc(plan.stages, func(s logqlpkg.Stage) bool { return !labelOnlyStage(s, bytesOp) })
	plan.planTruncBytes(bytesOp)
	return plan
}

// templateUnwrapPlan sets the unwrap of plan, the unwrap stage at u of inner, and the label filters after it, and is
// the log query before it; nil when a stage after the unwrap is not a label filter the evaluator runs.
func templateUnwrapPlan(plan *templatePipelinePlan, v *logqlpkg.RangeAggregation, inner *logqlpkg.LogQuery, u int) *logqlpkg.LogQuery {
	plan.unwrap, plan.grouping, plan.quantile = inner.Pipeline[u].(*logqlpkg.UnwrapStage), v.Grouping, v.Param
	for _, stage := range inner.Pipeline[u+1:] {
		lf, ok := stage.(*logqlpkg.LabelFilterStage)
		if !ok {
			return nil
		}
		f, ok := compileTemplateLabelFilter(lf)
		if !ok {
			return nil
		}
		plan.post = append(plan.post, f)
	}
	return &logqlpkg.LogQuery{Selector: inner.Selector, Pipeline: inner.Pipeline[:u]}
}

// templateErrorHints is the errorHints of a plan of template stages over v, whose unwrap is the stage at u of inner. A
// listed logfmt read (listedLogfmtUnwrapPlan) sets none: its own hints (listedParserHints) decide what it extracts, and
// its error names every label it extracted.
func templateErrorHints(plan *templatePipelinePlan, v *logqlpkg.RangeAggregation, inner *logqlpkg.LogQuery, u int) map[string]bool {
	var parent *logqlpkg.VectorAggregation
	if len(plan.aggs) > 0 {
		parent = plan.aggs[0]
	}
	return unwrapParserHints(v, parent, inner.Pipeline[:u], inner.Pipeline[u+1:], plan.unwrap.Label)
}

func isLabelFormatStage(s logqlpkg.Stage) bool {
	_, ok := s.(*logqlpkg.LabelFormatStage)
	return ok
}

// rawLineFilter is a line filter VictoriaLogs runs as Loki does in a raw read: contains, not contains, a regexp or
// its negation, of text (not ip()).
func rawLineFilter(stage logqlpkg.Stage) bool {
	s, ok := stage.(*logqlpkg.LineFilterStage)
	if !ok || s.IP || slices.ContainsFunc(s.Or, func(a logqlpkg.LineFilterAlt) bool { return a.IP }) {
		return false
	}
	switch s.Op {
	case logqlpkg.LineFilterContains, logqlpkg.LineFilterExcludes, logqlpkg.LineFilterMatchRe, logqlpkg.LineFilterExcludeRe:
		return true
	}
	return false
}

// labelOnlyStage is whether a stage reads and writes labels only: a label_format whose templates read neither the line
// nor the entry time, a label filter, a drop, a keep, (a count, which does not measure the line) a decolorize, or a
// line_format that writes the same line for every entry of a series (templateConstantLine).
func labelOnlyStage(stage logqlpkg.Stage, bytesOp bool) bool {
	switch s := stage.(type) {
	case *logqlpkg.LabelFormatStage:
		for _, f := range s.Formats {
			if t := logqlpkg.ParseLineTemplate(f.Value); !f.Rename && (t == nil || slices.Contains(t.Funcs, "__line__") || slices.Contains(t.Funcs, "__timestamp__")) {
				return false
			}
		}
		return true
	case *logqlpkg.LabelFilterStage, *logqlpkg.DropStage, *logqlpkg.KeepStage:
		return true
	case *logqlpkg.DecolorizeStage:
		return !bytesOp
	case *logqlpkg.LineFormatStage:
		if _, ok := templateTruncOf(s); ok && !bytesOp {
			return true // a count reads no line, and a trunc never fails
		}
		return templateConstantLine(s) != nil
	}
	return false
}

// templateLineFuncs are the template functions a line_format of labels only may call (templateConstantLine): they
// map their text and never fail, so every entry of a series gets the same line.
var templateLineFuncs = map[string]bool{"upper": true, "lower": true, "ToUpper": true, "ToLower": true, "trunc": true}

// templateConstantLine is the template of a line_format that writes the same line for every entry of a series: it
// reads labels only (neither the line nor the entry time) through functions that never fail (templateLineFuncs), so
// a byte count of its lines is the series' count times the line's length (templateSeriesMetric). nil for any other.
func templateConstantLine(s *logqlpkg.LineFormatStage) *logqlpkg.LineTemplate {
	t := s.Tmpl
	if t == nil {
		t = logqlpkg.ParseLineTemplate(s.Template)
	}
	if t == nil || t.ReadsDot {
		return nil
	}
	for _, fn := range t.Funcs {
		if !templateLineFuncs[fn] {
			return nil
		}
	}
	return t
}

// templateAggregationRuns is whether the evaluator applies the vector aggregation to the series it builds.
func templateAggregationRuns(agg *logqlpkg.VectorAggregation) bool {
	switch agg.Op {
	case logqlpkg.VectorSum, logqlpkg.VectorAvg, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorCount,
		logqlpkg.VectorStddev, logqlpkg.VectorStdvar, logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
		return true
	case logqlpkg.VectorTopK, logqlpkg.VectorBottomK:
		return agg.HasParam && agg.Param >= 1 && agg.Param == float64(int(agg.Param))
	}
	return false
}

// lokiRemoveLineFormat is the pipeline of a range aggregation that does not measure the line as Loki's query
// optimizer leaves it (removeLineformat): a line_format with no line filter or parser after it is removed.
func lokiRemoveLineFormat(pipeline []logqlpkg.Stage) []logqlpkg.Stage {
	out := make([]logqlpkg.Stage, 0, len(pipeline))
	for i, stage := range pipeline {
		if _, ok := stage.(*logqlpkg.LineFormatStage); ok && !slices.ContainsFunc(pipeline[i:], readsLineForOptimizer) {
			continue
		}
		out = append(out, stage)
	}
	return out
}

// readsLineForOptimizer is a stage that keeps a line_format before it in Loki's optimizer: a line filter or a parser.
func readsLineForOptimizer(stage logqlpkg.Stage) bool {
	switch stage.(type) {
	case *logqlpkg.LineFilterStage, *logqlpkg.ParserStage:
		return true
	}
	return false
}

// templateLineFilter is a line filter stage the evaluator runs over each line (lower.TemplateLineFilterRuns), with
// its `or` alternatives: contains, a regexp and their negations (orderedJSONLineFilter; a positive chain keeps a line
// one alternative keeps, a negative one a line every alternative keeps), and a pattern filter, |> or !>, as Loki's
// pattern matcher keeps a line (logql.PatternLineFilterKeeps).
func templateLineFilter(s *logqlpkg.LineFilterStage) (func(string) bool, bool) {
	if !lower.TemplateLineFilterRuns(s) {
		return nil, false
	}
	if s.Op == logqlpkg.LineFilterContainsPat || s.Op == logqlpkg.LineFilterExcludePat {
		patterns := make([]string, 0, 1+len(s.Or))
		patterns = append(patterns, s.Value)
		for _, alt := range s.Or {
			patterns = append(patterns, alt.Value)
		}
		negative := s.Op == logqlpkg.LineFilterExcludePat
		return func(line string) bool { return logqlpkg.PatternLineFilterKeeps(patterns, negative, line) }, true
	}
	first, err := orderedJSONLineFilter(s)
	if err != nil {
		return nil, false
	}
	if len(s.Or) == 0 {
		return first, true
	}
	keeps, err := orderedMixedLineAlternatives(s, first)
	return keeps, err == nil
}

// templateStageRuns is whether the evaluator runs stage: a line_format, a label_format, a line filter, a label filter
// (string, ip(), number, duration or byte size comparisons, with and and or), a drop, a keep, a decolorize, or a json
// or logfmt parser with no parameters.
func templateStageRuns(stage logqlpkg.Stage) bool {
	switch s := stage.(type) {
	case *logqlpkg.LineFormatStage, *logqlpkg.LabelFormatStage, *logqlpkg.DecolorizeStage:
		return true
	case *logqlpkg.LineFilterStage, *logqlpkg.DropStage, *logqlpkg.KeepStage:
		_, ok := compileOrderedJSONStage(stage)
		return ok
	case *logqlpkg.LabelFilterStage:
		_, ok := compileTemplateLabelFilter(s)
		return ok
	case *logqlpkg.ParserStage:
		return templateParserRuns(s)
	}
	return false
}

// templateParserRuns is whether the evaluator runs a parser stage: json with no parameters or with expressions it
// reads (lower.JSONExpressionPath), logfmt with or without keys and flags, a regexp, a pattern or an unpack.
func templateParserRuns(s *logqlpkg.ParserStage) bool {
	switch s.Type {
	case logqlpkg.ParserRegexp, logqlpkg.ParserPattern:
		return s.Param != ""
	case logqlpkg.ParserUnpack:
		return s.Param == "" && len(s.Fields) == 0
	case logqlpkg.ParserJSON:
		// Param holds the expressions' text when the stage lists some.
		return (s.Param == "" || len(s.Fields) > 0) && !s.Strict && !s.KeepEmpty &&
			!slices.ContainsFunc(s.Fields, func(f logqlpkg.ExtractionField) bool { return len(lower.JSONExpressionPath(f.Expression)) == 0 })
	case logqlpkg.ParserLogfmt:
		return s.Param == "" || len(s.Fields) > 0 || s.Strict || s.KeepEmpty
	}
	return false
}

// templateLabelFilter is a compiled label filter: a leaf, a string or ip() comparison (match) or a comparison with a
// number, a duration or a byte size (numeric, read by unwrapLabelFilterResult), or an `and` or `or` of two filters.
type templateLabelFilter struct {
	match       *translator.DropCondition
	ip          bool
	numeric     *logqlpkg.LabelFilterStage
	and, or     bool
	left, right *templateLabelFilter
}

func compileTemplateLabelFilter(stage *logqlpkg.LabelFilterStage) (templateLabelFilter, bool) {
	expr := stage.Expr
	if expr == nil {
		expr, _ = logqlpkg.ParseLabelFilterExpr(stage.Raw)
	}
	if expr == nil {
		return templateLabelFilter{}, false
	}
	return compileTemplateLabelFilterExpr(expr)
}

func compileTemplateLabelFilterExpr(expr *logqlpkg.LabelFilterExpr) (templateLabelFilter, bool) {
	if !expr.IsLeaf() {
		left, lok := compileTemplateLabelFilterExpr(expr.Left)
		right, rok := compileTemplateLabelFilterExpr(expr.Right)
		f := templateLabelFilter{and: expr.Op == logqlpkg.LabelFilterAnd, or: expr.Op == logqlpkg.LabelFilterOr, left: &left, right: &right}
		return f, lok && rok && (f.and || f.or)
	}
	leaf := &logqlpkg.LabelFilterStage{Raw: expr.Leaf, Expr: expr}
	if e, ok := lower.OrderedLabelFilterExpr(leaf); ok {
		condition, valid := compileOrderedJSONLabelFilter(leaf)
		return templateLabelFilter{match: &condition, ip: e.Kind == logqlpkg.LabelFilterValueIP}, valid
	}
	_, _, literal, ok := lower.UnwrapComparison(leaf)
	if !ok {
		return templateLabelFilter{}, false
	}
	if _, ok := unwrapComparisonConv(literal); !ok {
		return templateLabelFilter{}, false
	}
	return templateLabelFilter{numeric: leaf}, true
}

// ---- entries ----

// templateLabelCategory is the category of a label of an entry, as Loki's labels builder keeps it.
type templateLabelCategory uint8

const (
	categoryStream templateLabelCategory = iota
	categoryMetadata
	categoryParsed
)

type templateLabel struct {
	value    string
	category templateLabelCategory
}

// templatePipelineEntry is one entry as the stages read it: its time as the tuple holds it, its line and its labels,
// each in one category.
type templatePipelineEntry struct {
	ts     string
	ns     int64
	line   string
	labels map[string]templateLabel
}

// flat is every label of the entry, whatever its category: what a template, a filter and a series read.
func (e *templatePipelineEntry) flat() map[string]string {
	out := make(map[string]string, len(e.labels))
	for name, l := range e.labels {
		out[name] = l.value
	}
	return out
}

// setParsed sets name as a parsed label, removing it from the other categories (Loki: Set(ParsedLabel, ...)).
func (e *templatePipelineEntry) setParsed(name, value string) {
	e.labels[name] = templateLabel{value: value, category: categoryParsed}
}

// setError is Loki's SetErr and SetErrorDetails: the error labels, parsed.
func (e *templatePipelineEntry) setError(kind, details string) {
	e.setParsed(errorLabel, kind)
	e.setParsed(errorDetailsLabel, details)
}

func (e *templatePipelineEntry) hasError() bool { return e.labels[errorLabel].value != "" }

// ---- stage runs ----

// templateStageRun is one compiled stage of a run.
type templateStageRun struct {
	stage   logqlpkg.Stage
	line    *template.Template // a line_format
	formats []templateLabelFormat
	filter  func(string) bool // a line filter
	label   templateLabelFilter
	fields  orderedJSONStage   // a drop or a keep
	regexp  *regexp.Regexp     // a regexp parser
	listed  *listedLogfmtParse // the logfmt list of a listed read (listedLogfmtUnwrapPlan)
}

// templateLabelFormat is one format of a label_format: a rename of source, or a template.
type templateLabelFormat struct {
	name, source string
	tmpl         *template.Template
}

// templatePipelineRun runs the compiled stages of a plan over entries, for one request.
type templatePipelineRun struct {
	ctx    context.Context
	stages []templateStageRun
	// hints are the plan's parser hints (templatePipelinePlan.parserHints), nil for none.
	hints []string
	// entry is what __line__ and __timestamp__ of every template of the run read.
	entry templateEntry
	// budgets give each template its execution budget again before an entry (instrumentTemplateBudgetPerExecution).
	budgets map[*template.Template]func()
}

// newTemplatePlanRun is newTemplatePipelineRun of the plan's stages, whose logfmt list of a listed read runs as
// listedLogfmtParse.
func newTemplatePlanRun(ctx context.Context, plan *templatePipelinePlan) (*templatePipelineRun, error) {
	run, err := newTemplatePipelineRun(ctx, plan.stages)
	if err == nil && plan.listedParse != nil {
		run.stages[0].listed = plan.listedParse
	}
	return run, err
}

// newTemplatePipelineRun compiles the stages for the request ctx belongs to. A template that does not parse is Loki's
// parse error (the validation answered it before any read).
func newTemplatePipelineRun(ctx context.Context, stages []logqlpkg.Stage) (*templatePipelineRun, error) {
	run := &templatePipelineRun{ctx: ctx}
	for _, stage := range stages {
		compiled, err := run.compile(stage)
		if err != nil {
			return nil, err
		}
		run.stages = append(run.stages, compiled)
	}
	return run, nil
}

func (run *templatePipelineRun) compile(stage logqlpkg.Stage) (templateStageRun, error) {
	out := templateStageRun{stage: stage}
	switch s := stage.(type) {
	case *logqlpkg.LineFormatStage:
		tmpl, err := run.template("line", s.Template)
		if err != nil {
			return out, lineFormatParseError(s.Template, err)
		}
		out.line = tmpl
	case *logqlpkg.LabelFormatStage:
		for _, f := range s.Formats {
			if f.Rename {
				out.formats = append(out.formats, templateLabelFormat{name: f.Name, source: f.Value})
				continue
			}
			tmpl, err := run.template("label", f.Value)
			if err != nil {
				return out, lokierr.Parse(0, 0, fmt.Sprintf("stage '%s' : invalid label template: %v", s.String(), err)).WithCause(err)
			}
			out.formats = append(out.formats, templateLabelFormat{name: f.Name, tmpl: tmpl})
		}
	case *logqlpkg.LineFilterStage:
		out.filter, _ = templateLineFilter(s)
	case *logqlpkg.LabelFilterStage:
		out.label, _ = compileTemplateLabelFilter(s)
	case *logqlpkg.DropStage, *logqlpkg.KeepStage:
		out.fields, _ = compileOrderedJSONStage(stage)
	case *logqlpkg.ParserStage:
		if s.Type == logqlpkg.ParserRegexp {
			// The validation compiled it already (Loki's parse error otherwise).
			re, err := regexp.Compile(s.Param)
			if err != nil {
				return out, lokierr.Parse(0, 0, "invalid regexp parser: "+err.Error()).WithCause(err)
			}
			out.regexp = re
		}
	}
	return out, nil
}

// template parses text with the functions it calls, bound to the run's entry and bounded like every template run.
func (run *templatePipelineRun) template(name, text string) (*template.Template, error) {
	funcs := newTemplateFuncs(run.ctx, &run.entry)
	var called []string
	typed := logqlpkg.ParseLineTemplate(text)
	if typed != nil {
		called = typed.Funcs
	}
	tmpl, err := funcs.parse(name, text, called, typed != nil)
	if err != nil {
		return nil, err
	}
	reset, err := instrumentTemplateBudgetPerExecution(tmpl, run.ctx)
	if err != nil {
		return nil, err
	}
	if run.budgets == nil {
		run.budgets = map[*template.Template]func(){}
	}
	run.budgets[tmpl] = reset
	return tmpl, nil
}

// execute renders tmpl for e over data. A template error Loki reports on the entry is returned as entryErr; a
// limit of the proxy or a canceled request fails the request (err).
func (run *templatePipelineRun) execute(tmpl *template.Template, e *templatePipelineEntry, data map[string]string) (out string, entryErr, err error) {
	run.entry = templateEntry{line: e.line, ts: e.ts}
	if reset := run.budgets[tmpl]; reset != nil {
		reset()
	}
	buf := &templateOutput{remaining: maxFormattedLineBytes}
	if execErr := tmpl.Execute(buf, data); execErr != nil {
		if templateRequestFailure(run.ctx, execErr) {
			return "", nil, execErr
		}
		return "", execErr, nil
	}
	return buf.String(), nil, nil
}

// templateRequestFailure is whether a template error fails the request rather than the entry: a budget the proxy
// enforces, a limit of the resolver, a canceled request.
func templateRequestFailure(ctx context.Context, err error) bool {
	var limit templateLimitError
	if errors.As(err, &limit) || ctx.Err() != nil {
		return true
	}
	if e, ok := lokierr.As(err); ok {
		if _, _, isLimit := e.Limit(); isLimit {
			return true
		}
	}
	return false
}

// apply runs the stages over e, as Loki's pipeline does; keep is false when a stage drops the entry.
func (run *templatePipelineRun) apply(e *templatePipelineEntry) (keep bool, err error) {
	for i := range run.stages {
		s := &run.stages[i]
		switch st := s.stage.(type) {
		case *logqlpkg.LineFormatStage:
			out, entryErr, err := run.execute(s.line, e, e.flat())
			if err != nil {
				return false, err
			}
			if entryErr != nil {
				e.setError(lineFormatErrorType, entryErr.Error())
				continue
			}
			e.line = out
		case *logqlpkg.LabelFormatStage:
			if err := run.labelFormat(s, e); err != nil {
				return false, err
			}
		case *logqlpkg.LineFilterStage:
			if !s.filter(e.line) {
				return false, nil
			}
		case *logqlpkg.LabelFilterStage:
			if !templateLabelFilterKeeps(s.label, e) {
				return false, nil
			}
		case *logqlpkg.DropStage, *logqlpkg.KeepStage:
			labels := e.flat()
			applyOrderedJSONFields(s.fields, labels)
			for name := range e.labels {
				if _, ok := labels[name]; !ok {
					delete(e.labels, name)
				}
			}
		case *logqlpkg.DecolorizeStage:
			e.line = ansiEscapeRe.ReplaceAllString(e.line, "")
		case *logqlpkg.ParserStage:
			if s.listed != nil {
				templateParseEntry(e, func(labels map[string]string, parsed map[string]bool) {
					s.listed.parse(e.line, labels, parsed)
				})
				continue
			}
			templateParseHinted(st, s.regexp, e, run.hints)
		default:
			return false, fmt.Errorf("template pipeline: stage %T not run", st)
		}
	}
	return true, nil
}

// templateParse runs a json or logfmt parser over the entry's line as Loki's parser does (unwrapParseLine, recorded:
// TestUnwrapParsersMatchRecordedLoki): a key a stream label or structured metadata already holds gets the _extracted
// suffix, a key a parsed label already holds (an earlier parser's, a label_format's) is left as it is, and every label
// the parser writes, its error included, is a parsed label.
func templateParse(stage *logqlpkg.ParserStage, re *regexp.Regexp, e *templatePipelineEntry) {
	templateParseHinted(stage, re, e, nil)
}

// templateParseHinted is templateParse with Loki's parser hints of the stage (templateExpressionParse), nil for none.
func templateParseHinted(stage *logqlpkg.ParserStage, re *regexp.Regexp, e *templatePipelineEntry, hints []string) {
	templateParseEntry(e, func(labels map[string]string, parsed map[string]bool) {
		templateParseLabels(stage, re, e, labels, parsed, hints)
	})
}

// templateParseEntry runs parse over the entry's labels (stored and parsed, parsed marking the parsed ones) and keeps
// every label it writes as a parsed label.
func templateParseEntry(e *templatePipelineEntry, parse func(labels map[string]string, parsed map[string]bool)) {
	labels := e.flat()
	parsed := make(map[string]bool, len(labels))
	for name, l := range e.labels {
		if l.category == categoryParsed {
			parsed[name] = true
		}
	}
	parse(labels, parsed)
	for name, value := range labels {
		if l, had := e.labels[name]; !had || l.value != value {
			e.setParsed(name, value)
		}
	}
}

// templateParseLabels is templateParse over the entry's labels, under Loki's parser hints of the stage (nil for none).
func templateParseLabels(stage *logqlpkg.ParserStage, re *regexp.Regexp, e *templatePipelineEntry, labels map[string]string, parsed map[string]bool, hints []string) {
	switch stage.Type {
	case logqlpkg.ParserRegexp:
		// Loki's regexp parser: each named group of the first match is a parsed label, nothing when the line does not
		// match.
		if m := re.FindStringSubmatch(e.line); m != nil {
			for i, name := range re.SubexpNames() {
				if name != "" {
					templateParsedAdd(labels, parsed, name, m[i])
				}
			}
		}
	case logqlpkg.ParserPattern:
		templatePatternParse(stage.Param, e.line, labels, parsed)
	case logqlpkg.ParserUnpack:
		line := e.line
		unwrapParseLine(stage, line, labels, parsed, false, false, nil)
		if labels[errorLabel] == "" {
			// An unpacked line is the string of its `_entry` member.
			e.line = unpackedLine(line)
		}
	default:
		if len(stage.Fields) > 0 || stage.Strict || stage.KeepEmpty {
			templateExpressionParse(stage, e.line, labels, parsed, hints)
			break
		}
		unwrapParseLine(stage, e.line, labels, parsed, false, false, nil)
	}
}

// templatePatternParse runs a pattern parser's expression over line as the documentation describes it: a literal at
// the start must start the line; each capture reads up to the next occurrence of the literal after it (the rest of the
// line for a last capture, and for a capture whose literal the rest of the line does not hold, where the parser stops;
// recorded from Loki's engine, TestTemplateParsersMatchLoki). A named capture is a parsed label (a stream label or structured metadata of that name gets
// the _extracted suffix; a parsed label already there is left), <_> reads and keeps nothing.
func templatePatternParse(param, line string, labels map[string]string, parsed map[string]bool) {
	nodes := logqlpkg.PatternNodes(param)
	add := func(name, value string) {
		if name != "_" {
			templateParsedAdd(labels, parsed, name, value)
		}
	}
	pos := 0
	for i := 0; i < len(nodes); i++ {
		n := nodes[i]
		if !n.Capture {
			if !strings.HasPrefix(line[pos:], n.Text) {
				return
			}
			pos += len(n.Text)
			continue
		}
		if i+1 == len(nodes) {
			add(n.Text, line[pos:])
			return
		}
		if nodes[i+1].Capture {
			// Two captures side by side: the query's validation rejects them.
			return
		}
		next := nodes[i+1].Text
		at := strings.Index(line[pos:], next)
		if at < 0 {
			// The literal is not in the rest of the line: the capture reads the rest, and the parser stops.
			add(n.Text, line[pos:])
			return
		}
		add(n.Text, line[pos:pos+at])
		pos += at + len(next)
		i++
	}
}

// templateExpressionParse runs a json parser with expressions (`| json a="b.c", d`) or a logfmt parser with keys or
// flags (`| logfmt --strict --keep-empty a, b="c"`) over line. json: each expression's value (jsonLineValue: a string
// unescaped, null empty, any other value as its JSON text, empty for a missing path); a line that is not JSON, or
// whose JSON an expression's path cannot be read through, is Loki's JSONParserErr (jsonExpressionLineError). logfmt:
// the pairs of the line (lokiLogfmtPairs), only the keys it lists under their names when it lists keys, an empty value
// kept under --keep-empty; under --strict a malformed pair is Loki's LogfmtParserErr (templateLogfmtStrictError).
// hints, when set, are Loki's parser hints of an unlisted logfmt stage (the labels a sum's grouping directly over the
// range function asks for, templatePipelinePlan.parserHints): only a key whose label is one of them is extracted, and
// the line is read no further once each has been, so a malformed pair after them fails nothing.
func templateExpressionParse(stage *logqlpkg.ParserStage, line string, labels map[string]string, parsed map[string]bool, hints []string) {
	if stage.Type == logqlpkg.ParserJSON {
		paths := make([][]string, len(stage.Fields))
		for i, f := range stage.Fields {
			paths[i] = lower.JSONExpressionPath(f.Expression)
		}
		if err := jsonExpressionLineError(line, paths); err != nil {
			labels[errorLabel] = "JSONParserErr"
			if details := err.Error(); details != "" {
				labels[errorDetailsLabel] = details
			}
			return
		}
		// A name listed twice holds its last expression's value (recorded from Loki's engine).
		set := map[string]string{}
		for i, f := range stage.Fields {
			templateParsedSet(labels, parsed, set, f.Name, jsonLineValue([]byte(line), paths[i]))
		}
		return
	}
	names := map[string]string{}
	for _, f := range stage.Fields {
		names[f.Expression] = f.Name
	}
	// Listed keys: each is a label, the empty one when the line does not hold it, the value of its last pair when it
	// holds several; unlisted: the first pair of each key, an empty value only under --keep-empty (recorded from Loki's
	// engine).
	set := map[string]string{}
	for _, f := range stage.Fields {
		templateParsedSet(labels, parsed, set, f.Name, "")
	}
	own := map[string]bool{}
	var extracted map[string]bool
	pair := func(key, value string) bool {
		if len(stage.Fields) > 0 {
			if listed, ok := names[key]; ok {
				templateParsedSet(labels, parsed, set, listed, lokiLabelValue(value))
			}
			return true
		}
		name := orderedJSONLabelName(key, true)
		at := name // the label the key is written to (templateParsedAdd), which the hints name
		if _, stored := labels[name]; stored && !parsed[name] {
			at += extractedSuffix
		}
		if hints != nil && (!slices.Contains(hints, at) || extracted[at]) {
			return true
		}
		if value == "" && !stage.KeepEmpty || own[name] {
			return true
		}
		own[name] = true
		templateParsedAdd(labels, parsed, name, lokiLabelValue(value))
		if hints == nil {
			return true
		}
		if extracted == nil {
			extracted = map[string]bool{}
		}
		extracted[at] = true
		return len(extracted) < len(hints) || slices.ContainsFunc(hints, func(h string) bool { return !extracted[h] })
	}
	if !stage.Strict {
		lokiLogfmtPairs(line, func(key, value string) { pair(key, value) })
	} else if details := templateLogfmtStrictPairs(line, pair); details != "" {
		labels[errorLabel], labels[errorDetailsLabel] = "LogfmtParserErr", details
	}
}

// templateParsedSet is templateParsedAdd for a stage that may write a name again: set holds where the stage wrote each
// name, and a second write replaces the first.
func templateParsedSet(labels map[string]string, parsed map[string]bool, set map[string]string, name, value string) {
	if at, ok := set[name]; ok {
		labels[at] = value
		return
	}
	at := name
	if _, stored := labels[name]; stored && !parsed[name] {
		at += extractedSuffix
	}
	if parsed[at] {
		return // an earlier stage's parsed label is left
	}
	labels[at], parsed[at], set[name] = value, true, at
}

// templateLogfmtStrictPairs is the reading of Loki's `| logfmt --strict` (recorded from Loki's engine,
// TestTemplateExpressionParsersMatchLoki): the pairs of lokiLogfmtPairs, in line order, up to the first malformed one,
// whose error it returns as Loki's __error_details__ ("logfmt syntax error at pos N : reason", N counted from 1), or
// empty when every pair of the line is well formed. A key holding a double quote, an empty key before '=', a bare
// value holding '=' or '"', a quoted value that never closes or does not decode are malformed. The reading ends,
// without an error, where yield returns false (Loki's parser hints: every required label extracted).
func templateLogfmtStrictPairs(line string, yield func(key, value string) bool) string {
	fail := func(pos int, reason string) string {
		return "logfmt syntax error at pos " + strconv.Itoa(pos+1) + " : " + reason
	}
	pos := 0
	for pos < len(line) {
		if line[pos] <= ' ' {
			pos++
			continue
		}
		start := pos
		for pos < len(line) && line[pos] > ' ' && line[pos] != '=' && line[pos] != '"' {
			pos++
		}
		key := line[start:pos]
		switch {
		case pos < len(line) && line[pos] == '"':
			return fail(pos, `unexpected '"'`)
		case key == "":
			return fail(pos, "unexpected '='")
		case !logfmtKeyValid(key):
			// At the byte after the key, as every other error of the reading.
			return fail(pos, "invalid key")
		}
		if pos == len(line) || line[pos] != '=' {
			if !yield(key, "") {
				return ""
			}
			continue
		}
		pos++
		if pos < len(line) && line[pos] == '"' {
			end := pos + 1
			for end < len(line) && line[end] != '"' {
				if line[end] == '\\' {
					end++
				}
				end++
			}
			if end >= len(line) {
				return fail(len(line), "unterminated quoted value")
			}
			value, ok := lokiLogfmtUnquote(line[pos : end+1])
			if !ok {
				return fail(end+1, "invalid quoted value")
			}
			if !yield(key, value) {
				return ""
			}
			pos = end + 1
			continue
		}
		vstart := pos
		for pos < len(line) && line[pos] > ' ' {
			// The same texts as above, named rather than sliced from the line.
			if line[pos] == '"' {
				return fail(pos, `unexpected '"'`)
			}
			if line[pos] == '=' {
				return fail(pos, "unexpected '='")
			}
			pos++
		}
		if !yield(key, line[vstart:pos]) {
			return ""
		}
	}
	return ""
}

// templateParsedAdd adds a label a parser extracts: a stream label or structured metadata of that name gets the
// _extracted suffix, a parsed label already there is left.
func templateParsedAdd(labels map[string]string, parsed map[string]bool, name, value string) {
	if _, stored := labels[name]; stored && !parsed[name] {
		name += extractedSuffix
	}
	if parsed[name] {
		return
	}
	labels[name], parsed[name] = value, true
}

// labelFormat is Loki's LabelsFormatter: a rename moves the source's value to the name as a parsed label and removes
// the source; a template renders over the labels as they were at the stage's first template, its value a parsed
// label, or the template error on the entry.
func (run *templatePipelineRun) labelFormat(s *templateStageRun, e *templatePipelineEntry) error {
	var data map[string]string
	for _, f := range s.formats {
		if f.tmpl == nil {
			if l, ok := e.labels[f.source]; ok {
				e.setParsed(f.name, l.value)
				delete(e.labels, f.source)
			}
			continue
		}
		if len(data) == 0 {
			data = e.flat()
		}
		out, entryErr, err := run.execute(f.tmpl, e, data)
		if err != nil {
			return err
		}
		if entryErr != nil {
			e.setError(lineFormatErrorType, entryErr.Error())
			continue
		}
		e.setParsed(f.name, out)
	}
	return nil
}

// templateLabelFilterKeeps is Loki's label filter over the entry: `and` and `or` as Loki's BinaryLabelFilter; a
// string comparison reads the label (empty when absent); an ip() comparison keeps an entry with an error and drops one without the label; a number, duration or
// byte size comparison drops an entry without the label and keeps one whose value does not convert, with Loki's
// error unless the entry has one already.
func templateLabelFilterKeeps(f templateLabelFilter, e *templatePipelineEntry) bool {
	switch {
	case f.and || f.or:
		// Loki's BinaryLabelFilter: an `or` whose left side keeps the entry does not run its right side.
		left := templateLabelFilterKeeps(*f.left, e)
		if f.or && left {
			return true
		}
		right := templateLabelFilterKeeps(*f.right, e)
		if f.or {
			return right
		}
		return left && right
	case f.match != nil && !f.ip:
		return f.match.Matches(e.labels[f.match.Field].value)
	case f.match != nil:
		if e.hasError() {
			return true
		}
		l, ok := e.labels[f.match.Field]
		return ok && f.match.Matches(l.value)
	}
	keep, _, convErr := unwrapLabelFilterResult(f.numeric, e.flat())
	if convErr != nil {
		if !e.hasError() {
			e.setError("LabelFilterErr", convErr.Error())
		}
		return true
	}
	return keep
}

// ---- the prefix reader ----

// templatePrefixPage is one page of the prefix's entries, in the order the request read them (by time, newest first
// for a backward read).
type templatePrefixPage struct {
	entries []templatePipelineEntry
}

// templatePrefixReader reads the prefix of a plan through the proxy's routes, page by page, one page in memory, until
// the window ends or the visit stops (no bound on the entries read, as in Loki).
type templatePrefixReader struct {
	p       *Proxy
	parent  *http.Request
	prefix  string
	forward bool
	// limit is the next page's limit: the client's limit first, then four times larger each page up to maxPage
	// (-max-entries-limit-per-query), so a filter after the split that keeps few entries costs few pages.
	limit, maxPage int
	// refills is whether the routes may answer a page with fewer entries than its limit while the window holds more
	// (a label filter on line fields, refilled up to -label-filter-refill-max-pages).
	refills bool
	// seen are the entries read at the last page's boundary time (seenAt), which the next page reads again.
	seen   map[string]struct{}
	seenAt int64
}

func (p *Proxy) newTemplatePrefixReader(r *http.Request, prefix string, forward bool, limit int) (*templatePrefixReader, error) {
	maxPage := p.requestQueryLimits(r.Context()).MaxEntriesLimitPerQuery
	if maxPage <= 0 {
		maxPage = DefaultMaxEntriesLimitPerQuery
	}
	exposure := p.lineFieldExposure(prefix)
	if limit <= 0 {
		limit = maxPage
	}
	return &templatePrefixReader{p: p, parent: r, prefix: prefix, forward: forward, limit: limit, maxPage: max(maxPage, limit),
		refills: exposure != nil && exposure.filtersLineFields()}, nil
}

// templatePrefixFailure is a non-200 answer of the routes to a page: the answer the client gets, as it is. pipeline,
// when set, is the client's answer instead: the prefix's pipeline error after the stages ran on its series
// (templatePrefixPipelineError).
type templatePrefixFailure struct {
	code     int
	header   http.Header
	body     []byte
	pipeline *orderedJSONPipelineError
}

// templatePrefixErrorKey keys the templatePrefixErrorSlot of a nested read of the template pipeline's prefix.
type templatePrefixErrorKey struct{}

// templatePrefixErrorSlot holds the pipeline error a nested read of the prefix answered, as the error layer wrote it
// (noteTemplatePrefixError): its series is the prefix's failing sample, before the stages from the split.
type templatePrefixErrorSlot struct {
	err atomic.Pointer[orderedJSONPipelineError]
}

// noteTemplatePrefixError keeps err in the slot of the nested prefix read ctx belongs to, when it is a pipeline error
// that names its series.
func noteTemplatePrefixError(ctx context.Context, err error) {
	if ctx == nil {
		return
	}
	slot, ok := ctx.Value(templatePrefixErrorKey{}).(*templatePrefixErrorSlot)
	if !ok {
		return
	}
	if pipelineErr, isPipeline := asType[*orderedJSONPipelineError](err); isPipeline && pipelineErr.series != nil {
		slot.err.Store(pipelineErr)
	}
}

// templatePrefixFailed answers a prefix read of templateSeriesMetric that did not answer 200: the prefix's answer as it
// is, or, for a pipeline error (prefixErr), Loki's error after the stages: the one the stages leave on the prefix's
// failing series, else the earliest failing line of the query they keep (templateTailPipelineError), else, when no
// failing line reaches their series, the stages' answer over the prefix read with the error labels dropped.
func (p *Proxy) templatePrefixFailed(r *http.Request, plan *templatePipelinePlan, run *templatePipelineRun, builder *orderedJSONMetricPlan, isRange bool, grouped []string, buf *bufferedResponseWriter, prefixErr *orderedJSONPipelineError) ([]byte, error) {
	failure := &templatePrefixFailure{code: buf.code, header: buf.header, body: buf.body}
	if prefixErr == nil || buf.code != http.StatusBadRequest {
		return nil, failure
	}
	pipelineErr, err := templatePrefixPipelineError(run, builder, prefixErr)
	if err != nil {
		return nil, err
	}
	if pipelineErr == nil {
		// The stages drop the prefix's failing series: Loki fails on another failing line they keep, or on none.
		var sure bool
		if pipelineErr, sure, err = p.templateTailPipelineError(r, plan, isRange); err != nil {
			return nil, err // the census over its bound: Loki's limit error, or VictoriaLogs did not answer
		}
		if pipelineErr == nil && sure && !plan.errorsDropped {
			return p.templateSeriesMetric(r, plan.withoutPrefixErrors(), run, builder, isRange, grouped)
		}
	}
	failure.pipeline = pipelineErr
	return nil, failure
}

// templateTailPipelineError is Loki's pipeline error for a query whose prefix failed on a line the stages drop: the
// earliest failing line of the query's own probes (jsonErrorProbes, the stages run on each as their tail,
// withoutFormatTail) over the request's windows, read by the JSON parser error check's lookups and, when a lookup page
// holds no line the stages keep, its census (jsonCensus), which decides on every failing line of the windows without
// reading them all. sure is false when the lookups could not decide (no probe, the budget spent, a lookup not built):
// the prefix's answer stands, as before. err is the census's limit error past -json-error-check-census-rows, or a
// lookup VictoriaLogs did not answer.
func (p *Proxy) templateTailPipelineError(r *http.Request, plan *templatePipelinePlan, isRange bool) (*orderedJSONPipelineError, bool, error) {
	if plan.expr == nil {
		return nil, false, nil
	}
	bounds := boundsOf(p.execLimits)
	probes, truncated := jsonErrorProbesWithin(plan.expr, bounds)
	if truncated || len(probes) == 0 {
		return nil, false, nil
	}
	start, end, step, err := orderedJSONMetricTimes(r, isRange)
	if err != nil {
		return nil, false, nil
	}
	c := &unwrapCheck{instant: !isRange, start: start, end: end, step: step}
	c.jsonCheck.Store(p.newJSONErrorCheck(probes, bounds))
	if found, ok := c.jsonErr().confirmHits(r.Context(), p, c, []jsonErrorHit{{}}); ok {
		return found.err, true, nil
	}
	if err := c.jsonErr().backendFailure(); err != nil {
		return nil, false, err
	}
	return nil, !c.jsonErr().uncertain(), nil
}

// withoutPrefixErrors is the plan whose prefix drops the parser's error labels (`| drop __error__, __error_details__`):
// when no failing line of the query reaches the stages' series (templateTailPipelineError), its lines count as
// Loki counts them, every one under the labels the parser gave it, and the series the stages drop take the failing
// ones with them. errorsDropped marks it: its read fails on no parser error.
func (plan *templatePipelinePlan) withoutPrefixErrors() *templatePipelinePlan {
	out := *plan
	q := *plan.prefixQuery
	q.Pipeline = append(slices.Clip(q.Pipeline), &logqlpkg.DropStage{Labels: []string{errorLabel, errorDetailsLabel}})
	out.prefixQuery, out.prefix, out.errorsDropped = &q, q.String(), true
	return &out
}

// templatePrefixPipelineError is Loki's pipeline error for a prefix read that failed with one: Loki runs the stages
// after the parser on the failing line too, so the series its error names holds the labels a label_format writes (a
// rename moves its source; recorded Loki answers: parser_error_failfast_loki_diff_test.go). The stages run on the
// prefix's failing series as they run on every series (templateSeriesLabels); nil when they leave no error (a stage
// drops the series or clears the error), and the prefix's answer stands.
func templatePrefixPipelineError(run *templatePipelineRun, builder *orderedJSONMetricPlan, prefix *orderedJSONPipelineError) (*orderedJSONPipelineError, error) {
	_, _, _, err := templateSeriesLabels(run, builder, prefix.series)
	if pipelineErr, ok := asType[*orderedJSONPipelineError](err); ok {
		return pipelineErr, nil
	}
	if err != nil && templateRequestFailure(run.ctx, err) {
		return nil, err
	}
	return nil, nil
}

func (f *templatePrefixFailure) Error() string {
	return fmt.Sprintf("template pipeline prefix answered %d", f.code)
}

// writeTemplatePrefixFailure answers the routes' answer to a prefix as it is: their headers, status and body, with the
// content types of setReplayContentType set here as constants (text/plain and nosniff for an error, JSON otherwise).
func writeTemplatePrefixFailure(w http.ResponseWriter, failure *templatePrefixFailure) {
	copyBackendHeaders(w.Header(), failure.header)
	if failure.code >= http.StatusBadRequest {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
	} else {
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(failure.code)
	_, _ = w.Write(failure.body)
}

// read calls visit with every entry of the prefix in [from, to) (unix ns), in the reader's direction, until visit
// returns false or the window ends.
func (rd *templatePrefixReader) read(from, to int64, visit func(*templatePipelineEntry) (bool, error)) error {
	for from < to {
		limit := rd.limit
		page, err := rd.page(from, to, limit)
		if err != nil {
			return err
		}
		rd.limit = min(rd.limit*4, rd.maxPage)
		fresh := 0
		next := map[string]struct{}{}
		var boundary int64
		if n := len(page.entries); n > 0 {
			boundary = page.entries[n-1].ns
		}
		for i := range page.entries {
			e := &page.entries[i]
			// Only an entry at the time of a page boundary can be read twice: only its identity is taken.
			if e.ns == boundary || rd.seen != nil && e.ns == rd.seenAt {
				key := templateEntryKey(e)
				if e.ns == boundary {
					next[key] = struct{}{}
				}
				if _, dup := rd.seen[key]; dup && e.ns == rd.seenAt {
					continue
				}
			}
			fresh++
			more, err := visit(e)
			if err != nil || !more {
				return err
			}
		}
		if len(page.entries) == 0 || len(page.entries) < limit && !rd.refills {
			return nil
		}
		// The next page starts at the boundary time again (the entries read there are skipped), or past it when the
		// page brought nothing new: more entries than a page share that time.
		rd.seen, rd.seenAt = next, boundary
		switch {
		case rd.forward && fresh > 0:
			from = boundary
		case rd.forward:
			from, rd.seen = boundary+1, nil
		case fresh > 0:
			to = boundary + 1
		default:
			to, rd.seen = boundary, nil
		}
	}
	return nil
}

// templateEntryKey is an entry's identity across pages: its time, line and labels.
func templateEntryKey(e *templatePipelineEntry) string {
	labels := make(map[string]string, len(e.labels))
	for name, l := range e.labels {
		labels[name] = l.value
	}
	return e.ts + "\x00" + e.line + "\x00" + canonicalLabelsKey(labels)
}

// page asks the routes for one page of the prefix in [from, to), at most limit entries, its labels categorized.
func (rd *templatePrefixReader) page(from, to int64, limit int) (templatePrefixPage, error) {
	child := cloneMetricQueryRequest(rd.parent, rd.prefix)
	direction := "backward"
	if rd.forward {
		direction = "forward"
	}
	for k, v := range map[string]string{"start": strconv.FormatInt(from, 10), "end": strconv.FormatInt(to, 10),
		"limit": strconv.Itoa(limit), "direction": direction} {
		child.Form.Set(k, v)
	}
	for _, k := range []string{"step", "time", "since", "interval"} {
		child.Form.Del(k)
	}
	child.PostForm = nil
	child.URL.RawQuery = child.Form.Encode()
	child.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
	buf := &bufferedResponseWriter{header: make(http.Header)}
	rd.p.handleQueryRange(buf, child)
	if buf.code != 0 && buf.code != http.StatusOK {
		return templatePrefixPage{}, &templatePrefixFailure{code: buf.code, header: buf.header, body: buf.body}
	}
	page, err := decodeTemplatePrefixPage(buf.body, rd.forward)
	if err != nil {
		return page, err
	}
	// Only the entries of [from, to) are the page's: each page then narrows the window, so a read that goes on past
	// -manual-range-metric-row-limit ends, whatever an answer holds outside the window it asked for.
	page.entries = slices.DeleteFunc(page.entries, func(e templatePipelineEntry) bool { return e.ns < from || e.ns >= to })
	return page, nil
}

// templatePrefixAnswer is a log query answer of the routes: streams, each entry a 2-tuple or a categorized 3-tuple.
type templatePrefixAnswer struct {
	Data struct {
		Result []struct {
			Stream map[string]string   `json:"stream"`
			Values [][]json.RawMessage `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

type templateCategorized struct {
	StructuredMetadata map[string]string `json:"structuredMetadata"`
	Parsed             map[string]string `json:"parsed"`
}

// templateRunsParserFlags reports a query the evaluator answers (templatePipelinePlanOf, log or metric) with a logfmt
// stage after its split that carries --strict or --keep-empty: the handlers' text keeps that query's flags
// (handlerTextWithin), so the evaluator runs the stage as Loki does.
func templateRunsParserFlags(query string) bool {
	if !strings.Contains(query, "_format") {
		return false
	}
	plan := templatePipelinePlanOf(query, false)
	if plan == nil {
		if plan = templatePipelinePlanOf(query, true); plan == nil {
			return false
		}
	}
	return slices.ContainsFunc(plan.stages, func(s logqlpkg.Stage) bool {
		ps, ok := s.(*logqlpkg.ParserStage)
		return ok && ps.Type == logqlpkg.ParserLogfmt && (ps.Strict || ps.KeepEmpty)
	})
}

// decodeTemplatePrefixPage reads an answer's entries in the page's order: by time, newest first unless forward,
// equal times by their order in the answer.
func decodeTemplatePrefixPage(body []byte, forward bool) (templatePrefixPage, error) {
	var answer templatePrefixAnswer
	if err := json.Unmarshal(body, &answer); err != nil {
		return templatePrefixPage{}, fmt.Errorf("template pipeline prefix answer: %w", err)
	}
	var page templatePrefixPage
	for _, stream := range answer.Data.Result {
		for _, value := range stream.Values {
			e, err := decodeTemplatePrefixEntry(stream.Stream, value)
			if err != nil {
				return page, err
			}
			page.entries = append(page.entries, e)
		}
	}
	sort.SliceStable(page.entries, func(i, j int) bool {
		if forward {
			return page.entries[i].ns < page.entries[j].ns
		}
		return page.entries[i].ns > page.entries[j].ns
	})
	return page, nil
}

func decodeTemplatePrefixEntry(stream map[string]string, value []json.RawMessage) (templatePipelineEntry, error) {
	var e templatePipelineEntry
	if len(value) < 2 {
		return e, errors.New("template pipeline prefix answer: entry without a line")
	}
	if err := json.Unmarshal(value[0], &e.ts); err != nil {
		return e, fmt.Errorf("template pipeline prefix answer: %w", err)
	}
	ns, err := strconv.ParseInt(e.ts, 10, 64)
	if err != nil {
		return e, fmt.Errorf("template pipeline prefix answer: time %q", e.ts)
	}
	e.ns = ns
	if err := json.Unmarshal(value[1], &e.line); err != nil {
		return e, fmt.Errorf("template pipeline prefix answer: %w", err)
	}
	e.labels = make(map[string]templateLabel, len(stream))
	for name, v := range stream {
		e.labels[name] = templateLabel{value: v}
	}
	if len(value) > 2 {
		var c templateCategorized
		if err := json.Unmarshal(value[2], &c); err != nil {
			return e, fmt.Errorf("template pipeline prefix answer: %w", err)
		}
		for name, v := range c.StructuredMetadata {
			e.labels[name] = templateLabel{value: v, category: categoryMetadata}
		}
		for name, v := range c.Parsed {
			e.labels[name] = templateLabel{value: v, category: categoryParsed}
		}
	}
	return e, nil
}

// ---- serving ----

// serveTemplatePipeline answers a query the template refusal turned away when the evaluator runs it
// (templatePipelinePlanOf), and reports whether it did and with which status.
func (p *Proxy) serveTemplatePipeline(w http.ResponseWriter, r *http.Request, query string, instant bool) (int, bool) {
	plan := templatePipelinePlanOf(query, instant)
	if plan == nil {
		if status, served := p.serveTemplateLabelReplace(w, r, query, instant); served {
			return status, true
		}
		return p.serveTemplateBinary(w, r, query, instant)
	}
	return p.serveTemplatePlan(w, r, plan, instant), true
}

// listedLogfmtUnwrapPlan selects the row evaluator when unpacking every key
// would read a different value. A listed alias reads its source key and a
// missing output name can only come from the labels already on the entry.
// The range function may carry an offset and sit under the vector
// aggregations the evaluator applies, and the list may name several keys
// (listedLogfmtFields): TestUnwrapExtractionListWideMatchesLoki.
func listedLogfmtUnwrapPlan(query string) *templatePipelinePlan {
	if !strings.Contains(query, "logfmt") || !strings.Contains(query, "unwrap") {
		return nil
	}
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return nil
	}
	aggs, root := templateAggregationsOf(expr)
	ra, ok := root.(*logqlpkg.RangeAggregation)
	if !ok || ra.HasOffset() && ra.OffsetDuration <= 0 || ra.RangeDuration <= 0 || templateUnwrapFuncs[ra.Op] == "" {
		return nil
	}
	inner, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok || len(inner.Pipeline) < 2 {
		return nil
	}
	i := slices.IndexFunc(inner.Pipeline, func(s logqlpkg.Stage) bool { return !rawLineFilter(s) })
	if i < 0 || i+1 >= len(inner.Pipeline) {
		return nil
	}
	ps, ok := inner.Pipeline[i].(*logqlpkg.ParserStage)
	if !ok || ps.Type != logqlpkg.ParserLogfmt || len(ps.Fields) == 0 || ps.Strict || ps.KeepEmpty {
		return nil
	}
	uw, ok := inner.Pipeline[i+1].(*logqlpkg.UnwrapStage)
	if !ok {
		return nil
	}
	field := ps.Fields[0]
	fields, ok := listedPlanFields(ra, len(aggs), ps, uw.Label)
	if !ok {
		return nil
	}
	plan := &templatePipelinePlan{expr: expr, rangeOp: ra.Op, window: ra.RangeDuration, rangeText: ra.Range, rawPrefix: true,
		aggs: aggs, offset: ra.OffsetDuration, offsetText: ra.Offset}
	if templateUnwrapPlan(plan, ra, inner, i+1) == nil {
		return nil
	}
	plan.prefixQuery = &logqlpkg.LogQuery{Selector: inner.Selector, Pipeline: inner.Pipeline[:i]}
	plan.prefix = plan.prefixQuery.String()
	// The source and output names both write the label. The last pair
	// wins in either order (TestUnwrapErrorAfterExtractionListMatchesLoki).
	// Keep the shared AST and other template queries unchanged.
	stage := *ps
	stage.Fields = fields
	plan.stages = []logqlpkg.Stage{&stage}
	plan.listedParse = &listedLogfmtParse{fields: ps.Fields, required: listedParserHints(aggs, ra, uw.Label, inner.Pipeline[i+2:])}
	plan.stepsRoute = listedLogfmtStepsRoute
	if len(ps.Fields) == 1 && uw.Label == field.Name && len(plan.post) == 0 {
		plan.listedOutput = field.Name
	}
	// A list writes only the names it lists (the name with _extracted when a
	// stored label holds it) and an unflagged list never sets a parser error,
	// so an unwrapped label it does not name is a stored label of the entry
	// or no sample at all (Loki skips an entry whose unwrapped label is empty).
	if !slices.ContainsFunc(ps.Fields, func(f logqlpkg.ExtractionField) bool {
		return uw.Label == f.Name || uw.Label == f.Name+"_extracted"
	}) {
		plan.storedLabel = uw.Label
	}
	return plan
}

// listedStatsFuncs are the range functions the stats fast path answers for a plain listed key (`| logfmt k | unwrap
// k`): their buckets compose to the window. Any other function over a plain listed key reads the rows here, streamed:
// the bucket merge reads bare parsers only, and the raw read that answered them before buffers one response under
// -backend-max-buffered-response-bytes and refused a long window that Loki answers.
var listedStatsFuncs = map[logqlpkg.RangeOp]bool{
	logqlpkg.RangeSumOverTime: true, logqlpkg.RangeMaxOverTime: true, logqlpkg.RangeMinOverTime: true,
}

// listedStoredLabelName is an unwrapped label whose stored field VictoriaLogs
// filters under the label's own name with nothing else answering for it: a
// plain name (no underscore or dot another spelling could translate to, no
// reserved or derived label) the label translator neither maps nor aliases.
var listedStoredLabelName = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9]*$`)

// listedLogfmtUnwrapRoute is the plan of listedLogfmtUnwrapPlan for a request:
// when the unwrapped label can only be a stored label of the entry, the prefix
// reads only the entries that hold it (`| label != ""` before the parser, which
// keeps exactly the entries whose stored label is not empty), so a list that
// omits the label reads no row where no line holds it.
func (p *Proxy) listedLogfmtUnwrapRoute(ctx context.Context, query string) *templatePipelinePlan {
	plan := listedLogfmtUnwrapPlan(query)
	if plan == nil {
		return nil
	}
	lt := p.labelsFor(ctx)
	plan.vlNarrow = listedHintedNarrowing(plan, lt)
	ownName := func(label string) bool {
		return label != "level" && (lt == nil || lt.ToVL(label) == label && !lt.isAliasLabel(label))
	}
	if out := plan.listedOutput; out != "" && plan.unwrap.Converter == "" && listedSafeKey.MatchString(out) &&
		!strings.HasPrefix(out, "_") && out != detectedLevelLabel && ownName(out) {
		plan.projectKeys = listedProjectKeys(plan)
	}
	if plan.storedLabel == "" {
		plan.listedStats = listedStatsReadOf(plan, lt)
		return plan
	}
	label := plan.storedLabel
	if !listedStoredLabelName.MatchString(label) || !ownName(label) {
		plan.storedLabel = ""
		return plan
	}
	narrowed, ok := sharedLogQLExpr(plan.prefix + " | " + label + ` != ""`)
	lq, isLog := narrowed.(*logqlpkg.LogQuery)
	if !ok || !isLog {
		plan.storedLabel = ""
		return plan
	}
	plan.prefixQuery, plan.prefix = lq, lq.String()
	return plan
}

func (p *Proxy) serveTemplatePlan(w http.ResponseWriter, r *http.Request, plan *templatePipelinePlan, instant bool) int {
	markQueryStepsRoute(r.Context(), "template-pipeline")
	var body []byte
	var err error
	readAt := time.Now().UnixNano()
	if plan.rangeOp == "" {
		body, err = p.templatePipelineLogs(r, plan)
	} else {
		body, err = p.templatePipelineMetric(r, plan, !instant)
	}
	if err == nil && !instant && plan.stepsRoute != "" && plan.rangeOp != "" {
		// Each step's sample reads only the entries of its window (t-range, t], and a conversion or pipeline error
		// answers the whole request, so a complete answer keeps its settled steps.
		armCompleteQuerySteps(r, plan.stepsRoute, readAt)
	}
	var failure *templatePrefixFailure
	switch {
	case errors.As(err, &failure) && failure.pipeline != nil:
		return p.fail(w, r, failure.pipeline)
	case errors.As(err, &failure):
		writeTemplatePrefixFailure(w, failure)
		return failure.code
	case err != nil:
		return p.fail(w, r, err)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; the evaluator's own JSON
	return http.StatusOK
}

// serveTemplateLabelReplace answers label_replace calls at the root over an expression whose template output the
// answer reads: the expression under the calls is asked alone through the handlers (a nested request, not marked as
// decided, so it decides the refusal for itself and the evaluator answers it when it runs it), and the calls are
// applied to its answer, innermost first, as the handlers apply them to any other expression (Loki's 400 for a regexp
// that does not compile first). Any other query is left to the next reader.
func (p *Proxy) serveTemplateLabelReplace(w http.ResponseWriter, r *http.Request, query string, instant bool) (int, bool) {
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return 0, false
	}
	call, ok := expr.(*logqlpkg.OpaqueMetricExpr)
	if !ok || call.Func != "label_replace" {
		return 0, false
	}
	transforms, lerr := labelTransformsOf(query)
	if lerr != nil {
		return p.fail(w, r, lerr), true
	}
	inner := call.Inner
	for {
		next, ok := inner.(*logqlpkg.OpaqueMetricExpr)
		if !ok || next.Func != "label_replace" {
			break
		}
		inner = next.Inner
	}
	if inner == nil {
		return 0, false
	}
	markQueryStepsRoute(r.Context(), "template-pipeline-label-replace")
	// Loki's label_replace writes each series without its empty labels (semantics/template-empty-label-grouping): the
	// evaluator's answer under it holds the labels a stage wrote empty.
	transforms.dropsEmpty = true
	buffered := &bufferedResponseWriter{header: make(http.Header)}
	child := cloneMetricQueryRequest(r, inner.String())
	if instant {
		p.handleQuery(buffered, child)
	} else {
		p.handleQueryRange(buffered, child)
	}
	return writeLabelReplaced(w, buffered, transforms), true
}

// writeLabelReplaced writes the answer of the expression under label_replace calls (buffered) with the calls applied
// (transforms), or its error as it is.
func writeLabelReplaced(w http.ResponseWriter, buffered *bufferedResponseWriter, transforms labelTransforms) int {
	status, body := buffered.code, buffered.body
	if status == 0 {
		status = http.StatusOK
	}
	if status == http.StatusOK {
		body = transforms.apply(body)
	}
	copyBackendHeaders(w.Header(), buffered.Header())
	setReplayContentType(w, status)
	if status == http.StatusOK {
		// Said where the body is written too: a static analyzer reads the type of this response here.
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(status)
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the handlers' own JSON or error, Content-Type copied above
	return status
}

// serveTemplateBinary answers a binary operation (under vector aggregations the evaluator applies) whose operand
// holds a template whose output the answer reads: the binary evaluator asks each operand of the request through the
// handlers, where an operand the evaluator runs is answered by it with every label of its series (the request is not
// marked as decided, so each operand decides for itself), and joins them; the aggregations are applied to the join.
// Any other query is left to the refusal.
func (p *Proxy) serveTemplateBinary(w http.ResponseWriter, r *http.Request, query string, instant bool) (int, bool) {
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return 0, false
	}
	var aggs []*logqlpkg.VectorAggregation
	for {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok || !templateAggregationRuns(agg) {
			break
		}
		aggs = append(aggs, agg)
		expr = agg.Inner
	}
	binary, ok := expr.(*logqlpkg.BinOpExpr)
	if !ok {
		return 0, false
	}
	markQueryStepsRoute(r.Context(), "template-pipeline-binary")
	resultType := "matrix"
	if instant {
		resultType = "vector"
	}
	buffered := &bufferedResponseWriter{header: make(http.Header)}
	p.proxyBinaryLogQL(buffered, cloneMetricQueryRequest(r, binary.String()), binary, resultType)
	status, body := buffered.code, buffered.body
	if status == 0 {
		status = http.StatusOK
	}
	if status == http.StatusOK {
		for i := len(aggs) - 1; i >= 0; i-- {
			body = applyTemplateAggregation(body, aggs[i], !instant)
		}
	}
	copyBackendHeaders(w.Header(), buffered.Header())
	setReplayContentType(w, status)
	if status == http.StatusOK {
		// Said where the body is written too: a static analyzer reads the type of this response here.
		w.Header().Set("Content-Type", "application/json")
	}
	w.WriteHeader(status)
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the binary evaluator's own JSON or error, Content-Type copied above
	return status, true
}

// templatePipelineLogs is the answer to a log query: the entries the stages keep, up to the request's limit, in its
// direction, in the client's encoding.
func (p *Proxy) templatePipelineLogs(r *http.Request, plan *templatePipelinePlan) ([]byte, error) {
	start, end, ok := lokiRangeBounds(r, time.Now())
	if !ok {
		return nil, timestampParamError("start", r.FormValue("start"))
	}
	limit := p.maxLines
	if raw := r.FormValue("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	if maxEntries := p.requestQueryLimits(r.Context()).MaxEntriesLimitPerQuery; maxEntries > 0 && limit > maxEntries {
		limit = maxEntries
	}
	forward := r.FormValue("direction") == "forward"
	run, err := newTemplatePipelineRun(r.Context(), plan.stages)
	if err != nil {
		return nil, err
	}
	kept, err := p.templatePipelineLogEntries(r, plan, run, start, end, limit, forward)
	if err != nil {
		return nil, err
	}
	return templatePipelineStreams(kept, requestWantsCategorizedLabels(r), p.shouldEmitStructuredMetadata(r)), nil
}

// templatePipelineLogEntries reads the entries the stages of plan keep in [start, end), at most limit, in the
// direction asked, one page of the prefix at a time (the log query of templatePipelineLogs and a live tail's history).
func (p *Proxy) templatePipelineLogEntries(r *http.Request, plan *templatePipelinePlan, run *templatePipelineRun, start, end time.Time, limit int, forward bool) ([]templatePipelineEntry, error) {
	reader, err := p.newTemplatePrefixReader(r, plan.prefix, forward, limit)
	if err != nil {
		return nil, err
	}
	var kept []templatePipelineEntry
	// The lines of the answer share the formatted-response bound of a rendered line_format (lineFormatRun).
	output := &templateOutput{remaining: maxFormattedResponseBytes}
	err = reader.read(start.UnixNano(), end.UnixNano(), func(e *templatePipelineEntry) (bool, error) {
		keep, err := run.apply(e)
		if err != nil || !keep {
			return err == nil, err
		}
		if err := output.charge(len(e.line)); err != nil {
			return false, err
		}
		kept = append(kept, *e)
		return len(kept) < limit, nil
	})
	return kept, err
}

// templatePipelineStreams writes the entries as Loki's streams answer: a stream per label set, its entries in the
// read's order. Categorized (the client asked for it and the proxy emits structured metadata), a stream holds the
// stream labels and each entry its structured metadata and parsed labels; otherwise a stream holds every label.
func templatePipelineStreams(entries []templatePipelineEntry, categorizedFlag, categorized bool) []byte {
	type stream struct {
		order  string
		labels map[string]string
		values []interface{}
	}
	var order []*stream
	byKey := map[string]*stream{}
	for i := range entries {
		e := &entries[i]
		labels, meta, parsed := templateEntryLabels(e, categorized)
		key := canonicalLabelsKey(labels)
		s := byKey[key]
		if s == nil {
			s = &stream{order: templateStreamOrderKey(labels), labels: labels}
			byKey[key] = s
			order = append(order, s)
		}
		// The native routes' tuple: a category with no label is left out, as Loki leaves it out.
		s.values = append(s.values, buildStreamValue(e.ts, e.line, meta, parsed, categorized, categorized))
	}
	// Loki answers the streams in the order of their labels' text, each value quoted (templateStreamOrderKey).
	slices.SortFunc(order, func(a, b *stream) int { return strings.Compare(a.order, b.order) })
	streams := make([]map[string]interface{}, 0, len(order))
	for _, s := range order {
		streams = append(streams, map[string]interface{}{"stream": s.labels, "values": s.values})
	}
	rec := &bufferedResponseWriter{header: make(http.Header)}
	writeLokiStreamQueryResponse(rec, streams, categorizedFlag && categorized)
	return rec.body
}

// templateEntryLabels are the labels of an entry as an answer writes them: categorized, its stream labels, structured
// metadata and parsed labels apart; otherwise every label in the stream.
func templateEntryLabels(e *templatePipelineEntry, categorized bool) (labels, meta, parsed map[string]string) {
	labels = map[string]string{}
	if categorized {
		meta, parsed = map[string]string{}, map[string]string{}
	}
	for name, l := range e.labels {
		switch {
		case !categorized || l.category == categoryStream:
			labels[name] = l.value
		case l.category == categoryMetadata:
			meta[name] = l.value
		default:
			parsed[name] = l.value
		}
	}
	return labels, meta, parsed
}

// templateCountedStages is the stages a sum of counts reads, when the others change nothing it counts: a sum (or sum by)
// of count_over_time or rate adds up the entries of each group, and a line_format of the line through functions that
// never fail (templateLineFuncs) keeps every entry and changes only the line, a pattern parser keeps every entry,
// sets no error and writes only its captures (and their _extracted names). Those go when every other stage reads and
// writes labels only (labelOnlyStage) and neither the by clause nor a later stage reads a capture, and so does a |=
// right after a case-only line_format that the prefix's class decides exactly (templateExactCaseFilters); the rest is a
// label-only plan (Grafana's log volume over a pattern: sum by (level, detected_level) (count_over_time(… | line_format
// "{{ __line__ | lower }}" | pattern "…" | drop __error__ [$__auto]))). Any other shape keeps its stages.
func templateCountedStages(plan *templatePipelinePlan, stages []logqlpkg.Stage) []logqlpkg.Stage {
	if plan.unwrap != nil || plan.rangeOp != logqlpkg.RangeCountOverTime && plan.rangeOp != logqlpkg.RangeRate || len(plan.aggs) == 0 {
		return stages
	}
	sum := plan.aggs[0]
	if sum.Op != logqlpkg.VectorSum || sum.Grouping != nil && sum.Grouping.Without {
		return stages
	}
	read := map[string]bool{}
	if sum.Grouping != nil {
		for _, name := range sum.Grouping.Labels {
			read[name] = true
		}
	}
	kept := []logqlpkg.Stage{}
	removed := false
	exact := templateExactCaseFilters(stages)
	for i := len(stages) - 1; i >= 0; i-- {
		switch s := stages[i].(type) {
		case *logqlpkg.LineFilterStage:
			if i >= 1 && i <= exact {
				removed = true // the prefix's class decides it (templateExactCaseFilters)
				continue
			}
		case *logqlpkg.LineFormatStage:
			if t := templateLineChain(s); t != nil && !slices.ContainsFunc(t.LineChain, func(fn string) bool { return !templateLineFuncs[fn] }) {
				removed = true
				continue
			}
		case *logqlpkg.ParserStage:
			if s.Type != logqlpkg.ParserPattern {
				return stages
			}
			for _, n := range logqlpkg.PatternNodes(s.Param) {
				if n.Capture && n.Text != "_" && (read[n.Text] || read[n.Text+"_extracted"]) {
					return stages
				}
			}
			removed = true
			continue
		}
		names, ok := templateStageReads(stages[i])
		if !ok || !labelOnlyStage(stages[i], false) {
			return stages
		}
		for _, name := range names {
			read[name] = true
		}
		kept = append(kept, stages[i])
	}
	if !removed {
		return stages
	}
	slices.Reverse(kept)
	return kept
}

// templateLineChain is the template of a line_format of the line through functions (LineTemplate.LineChain), nil for
// another.
func templateLineChain(s *logqlpkg.LineFormatStage) *logqlpkg.LineTemplate {
	t := s.Tmpl
	if t == nil {
		t = logqlpkg.ParseLineTemplate(s.Template)
	}
	if t == nil || t.LineChain == nil {
		return nil
	}
	return t
}

// templateStreamOrderKey is the text Loki orders a streams answer by: the labels by name, each value quoted as Go
// quotes it ({a="x", b="\x1b[3"}), so a value with an escaped byte sorts by its escape.
func templateStreamOrderKey(labels map[string]string) string {
	names := slices.Sorted(maps.Keys(labels))
	var b strings.Builder
	b.WriteByte('{')
	for i, name := range names {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(name)
		b.WriteByte('=')
		b.WriteString(strconv.Quote(labels[name]))
	}
	b.WriteByte('}')
	return b.String()
}

// templatePipelineMetric is the answer to a range aggregation: each entry of its prefix in the windows of the
// evaluations that the stages keep is a sample of its labels (or of the labels an inner sum keeps), on the evaluation
// grid of the raw-row evaluator, then the vector aggregations around are applied.
// templateKeepsEmpty reports whether stages hold a `| logfmt --keep-empty`, whose labels can be empty.
func templateKeepsEmpty(stages []logqlpkg.Stage) bool {
	return slices.ContainsFunc(stages, func(s logqlpkg.Stage) bool {
		ps, ok := s.(*logqlpkg.ParserStage)
		return ok && ps.Type == logqlpkg.ParserLogfmt && ps.KeepEmpty
	})
}

func (p *Proxy) templatePipelineMetric(r *http.Request, plan *templatePipelinePlan, isRange bool) ([]byte, error) {
	ctx := r.Context()
	start, end, step, err := orderedJSONMetricTimes(r, isRange)
	if err != nil {
		return nil, err
	}
	run, err := newTemplatePlanRun(ctx, plan)
	if err != nil {
		return nil, err
	}
	run.hints = plan.parserHints
	if plan.unwrap != nil {
		aggs := plan.aggs
		builder := &orderedJSONMetricPlan{function: string(plan.rangeOp), window: plan.window}
		if plan.grouping != nil {
			builder.aggregated, builder.grouping = true, plan.grouping
		}
		if templateSumsSamples(plan) {
			builder.aggregated, builder.grouping, builder.keepsEmpty, aggs = true, aggs[0].Grouping, true, aggs[1:]
		}
		if isRange && len(aggs) > 0 && templateFoldsInBuilder(aggs[0]) {
			// The builder folds each series into the innermost aggregation as it evaluates it: the same answer as
			// applyTemplateAggregation over the encoded matrix (TestTemplateUnwrapFoldMatchesTheEncodedFold).
			builder.fold, aggs = &matrixFold{levels: []foldLevel{foldLevelOf(aggs[0])}}, aggs[1:]
		}
		body, err := p.templateUnwrapMetric(r, plan, run, builder, start, end, step, isRange)
		if err != nil {
			return nil, err
		}
		if templateSumsSamples(plan) {
			body = templateWithoutEmptyLabels(body, builder)
		}
		for _, agg := range aggs {
			body = applyTemplateAggregation(body, agg, isRange)
		}
		return body, nil
	}
	// The evaluator's labels are Loki's: a label a stage wrote empty (a template that reads a missing label, a constant
	// "", a JSON value "", `logfmt --keep-empty`) is a label, which Loki's sum by writes (`{m=""}`) and its sum without
	// writes without (semantics/template-empty-label-grouping).
	builder := &orderedJSONMetricPlan{function: string(plan.rangeOp), window: plan.window, keepsEmpty: true}
	aggs := plan.aggs
	if len(aggs) > 0 && aggs[0].Op == logqlpkg.VectorSum {
		builder.aggregated, builder.grouping, aggs = true, aggs[0].Grouping, aggs[1:]
	}
	if plan.labelOnly {
		var body []byte
		var err error
		if names, ok := templateGroupedRead(plan, builder); ok {
			body, err = p.templateSeriesMetric(r, plan, run, builder, isRange, names)
			var pipelineErr *orderedJSONPipelineError
			if errors.As(err, &pipelineErr) {
				// The error names a whole series of the prefix: read them one by one.
				body, err = p.templateSeriesMetric(r, plan, run, builder, isRange, nil)
			}
		} else {
			body, err = p.templateSeriesMetric(r, plan, run, builder, isRange, nil)
		}
		if err != nil {
			return nil, err
		}
		body = templateWithoutEmptyLabels(body, builder)
		for _, agg := range aggs {
			body = applyTemplateAggregation(body, agg, isRange)
		}
		return body, nil
	}
	sample := templateMetricSample(run, builder, plan.rangeOp == logqlpkg.RangeBytesOverTime || plan.rangeOp == logqlpkg.RangeBytesRate)
	// An offset moves every window back: the entries are read and placed on the grid of the evaluations less the
	// offset, and the samples moved forward by it onto the evaluations.
	var series map[string]manualSeriesSamples
	if plan.rawPrefix {
		series, err = p.templateRawSeries(ctx, plan, builder, sample, start.Add(-plan.offset), end.Add(-plan.offset), step)
	} else {
		series, err = p.templatePagedSeries(r, plan, sample, start.Add(-plan.offset), end.Add(-plan.offset), step)
	}
	if err != nil {
		return nil, err
	}
	series = shiftSeriesSamples(series, plan.offset)
	body, err := buildOrderedJSONMetric(withMetricSampleLimit(ctx, p.maxMetricSamples()), builder, series, start, end, step, isRange, p.orderedJSONMetricMaxBytes())
	if err != nil {
		return nil, err
	}
	body = templateWithoutEmptyLabels(body, builder)
	for _, agg := range aggs {
		body = applyTemplateAggregation(body, agg, isRange)
	}
	return body, nil
}

// templateWithoutEmptyLabels writes a sum without as Loki's does: each group without its empty labels, so the group of
// the entries with an empty value and the group of those without the label are one series holding the points of both.
func templateWithoutEmptyLabels(body []byte, builder *orderedJSONMetricPlan) []byte {
	if builder.keepsEmpty && builder.aggregated && builder.grouping != nil && builder.grouping.Without {
		return sortSeriesByLabels(dropEmptySeriesLabels(body), false)
	}
	return body
}

// templateSeriesMetric answers a range aggregation whose stages from the split read and write labels only: every
// entry of a series of the prefix gets the same labels from them, so the proxy's own metric routes answer the count
// (or the bytes) of the prefix per series (a nested request: VictoriaLogs' stats, no raw rows), the stages run once
// per series, and the series that end with the same labels are added up point by point, the rate taken at the end as
// the raw-row evaluator takes it (metricWindowValue). A series left with an error is Loki's pipeline error.
//
// grouped, when not nil, are the labels the request groups the prefix's series by (templateGroupedRead): the sum of
// the series that agree on them, one series per group, which the stages and the sum around read as they read each
// series.
func (p *Proxy) templateSeriesMetric(r *http.Request, plan *templatePipelinePlan, run *templatePipelineRun, builder *orderedJSONMetricPlan, isRange bool, grouped []string) ([]byte, error) {
	fn := "count_over_time"
	// A line_format of labels only writes one line per series: its bytes are the series' count times the line's
	// length, so the count is read.
	lineWritten := slices.ContainsFunc(plan.stages, func(s logqlpkg.Stage) bool { _, ok := s.(*logqlpkg.LineFormatStage); return ok })
	bytesOp := plan.rangeOp == logqlpkg.RangeBytesOverTime || plan.rangeOp == logqlpkg.RangeBytesRate
	if bytesOp && !lineWritten {
		fn = "bytes_over_time"
	}
	var short <-chan templateShortLines
	if plan.truncLine && plan.truncBytes > 0 {
		// Each entry is counted as n bytes; the lines shorter than n bytes are read meanwhile, to take off what they lack.
		ctx, cancel := context.WithCancel(r.Context())
		defer cancel()
		short = p.startTemplateTruncShortLines(r.WithContext(ctx), plan, builder, isRange)
	}
	rangeText := "[" + plan.rangeText + "]"
	if plan.offsetText != "" {
		rangeText += " offset " + plan.offsetText
	}
	query := fn + "(" + plan.prefix + " " + rangeText + ")"
	if grouped != nil {
		inner, ok := sharedLogQLExpr(query)
		if !ok {
			return nil, fmt.Errorf("template pipeline series read: %q does not parse", query)
		}
		sum := &logqlpkg.VectorAggregation{Op: logqlpkg.VectorSum, Inner: inner}
		if len(grouped) > 0 {
			sum.Grouping = &logqlpkg.Grouping{Labels: grouped}
		}
		query = sum.String()
	}
	slot := &templatePrefixErrorSlot{}
	child := cloneMetricQueryRequest(r, query)
	child = child.WithContext(context.WithValue(child.Context(), templatePrefixErrorKey{}, slot))
	buf := &bufferedResponseWriter{header: make(http.Header)}
	if isRange {
		p.handleQueryRange(buf, child)
	} else {
		p.handleQuery(buf, child)
	}
	if buf.code != 0 && buf.code != http.StatusOK {
		return p.templatePrefixFailed(r, plan, run, builder, isRange, grouped, buf, slot.err.Load())
	}
	var answer templateSeriesAnswer
	if err := json.Unmarshal(buf.body, &answer); err != nil {
		return nil, fmt.Errorf("template pipeline series answer: %w", err)
	}
	merged := map[string]*templateSeries{}
	for _, in := range answer.Data.Result {
		labels, line, keep, err := templateSeriesLabels(run, builder, in.Metric)
		if err != nil || !keep {
			if err != nil {
				return nil, err
			}
			continue
		}
		values := in.Values
		if !isRange {
			values = [][2]json.RawMessage{in.Value}
		}
		scale := 1.0
		switch {
		case plan.truncLine:
			scale = float64(plan.truncBytes)
		case bytesOp && lineWritten:
			scale = float64(len(line))
		}
		if err := mergeTemplateSeries(merged, labels, values, scale); err != nil {
			return nil, err
		}
	}
	if short != nil {
		lines := <-short
		if lines.err != nil {
			return nil, lines.err
		}
		for _, in := range lines.series {
			if err := mergeTemplateSeries(merged, in.metric, in.values, 1); err != nil {
				return nil, err
			}
		}
	}
	return templateSeriesBody(merged, plan, isRange), nil
}

// templateGroupedRead is the labels the prefix's series may be summed by before the stages run, when a sum by (or a
// sum) takes the series the stages yield: the labels the stages read and the sum's own labels. Every stage then
// yields the same labels for each series of a group, the sum keeps none the group does not decide, and a count or a
// byte count adds up, so the answer is the one per series. ok is false for any other shape: another aggregation, a
// without clause, a template that reads the whole label map, a name a by clause does not hold, the error labels.
func templateGroupedRead(plan *templatePipelinePlan, builder *orderedJSONMetricPlan) ([]string, bool) {
	if !builder.aggregated || builder.grouping != nil && builder.grouping.Without {
		return nil, false
	}
	names := []string{}
	add := func(read []string) bool {
		for _, name := range read {
			if !templateGroupName.MatchString(name) || name == errorLabel || name == errorDetailsLabel || name == "__preserve_error__" {
				return false
			}
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
		return true
	}
	for _, stage := range plan.stages {
		read, ok := templateStageReads(stage)
		if !ok || !add(read) {
			return nil, false
		}
	}
	if builder.grouping != nil {
		for _, name := range builder.grouping.Labels {
			// A label a stage writes is the stage's, not the series': it is not read from them.
			if !templateStagesWrite(plan.stages, name) && !add([]string{name}) {
				return nil, false
			}
		}
	}
	return names, true
}

// templateStageReads is the labels a label-only stage reads; ok is false when the stage may read every label (a
// template over the whole label map) or is not a stage templateGroupedRead knows.
func templateStageReads(stage logqlpkg.Stage) ([]string, bool) {
	var read []string
	switch s := stage.(type) {
	case *logqlpkg.LabelFormatStage:
		for _, f := range s.Formats {
			if f.Rename {
				read = append(read, f.Value)
				continue
			}
			t := logqlpkg.ParseLineTemplate(f.Value)
			if t == nil || t.ReadsDot {
				return nil, false
			}
			read = append(read, t.Fields...)
		}
	case *logqlpkg.LabelFilterStage:
		return templateFilterReads(s.Expr)
	case *logqlpkg.DropStage:
		for _, m := range s.Matchers {
			read = append(read, m.Name)
		}
	case *logqlpkg.KeepStage:
		for _, m := range s.Matchers {
			read = append(read, m.Name)
		}
	case *logqlpkg.LineFormatStage:
		if _, ok := templateTruncOf(s); ok {
			break // reads the line only
		}
		t := templateConstantLine(s)
		if t == nil {
			return nil, false
		}
		read = append(read, t.Fields...)
	case *logqlpkg.DecolorizeStage:
	default:
		return nil, false
	}
	return read, true
}

// templateFilterReads is the labels a parsed label filter reads.
func templateFilterReads(e *logqlpkg.LabelFilterExpr) ([]string, bool) {
	if e == nil {
		return nil, false
	}
	if e.Op == logqlpkg.LabelFilterLeaf {
		return []string{e.Name}, true
	}
	left, ok := templateFilterReads(e.Left)
	if !ok {
		return nil, false
	}
	right, ok := templateFilterReads(e.Right)
	return append(left, right...), ok
}

// templateStagesWrite is whether a label_format of stages writes name.
func templateStagesWrite(stages []logqlpkg.Stage, name string) bool {
	for _, stage := range stages {
		if s, ok := stage.(*logqlpkg.LabelFormatStage); ok {
			for _, f := range s.Formats {
				if f.Name == name {
					return true
				}
			}
		}
	}
	return false
}

// templateGroupName is a label name a by clause holds as it is.
var templateGroupName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// templateSeriesAnswer is a matrix or vector answer of the metric routes.
type templateSeriesAnswer struct {
	Data struct {
		Result []struct {
			Metric map[string]string    `json:"metric"`
			Value  [2]json.RawMessage   `json:"value"`
			Values [][2]json.RawMessage `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// templateSeries is the points of the series that end with one label set, by the time text of the answer.
type templateSeries struct {
	labels map[string]string
	points map[string]*templateSeriesPoint
}

type templateSeriesPoint struct {
	ts    json.RawMessage
	at    float64
	total float64
}

// templateSeriesLabels runs the stages over a series' labels: the labels its points add to (those an inner sum keeps)
// and the line a line_format of labels only writes for each of its entries, keep false when a stage drops it or a
// replacement character survives, Loki's pipeline error when an error stays.
func templateSeriesLabels(run *templatePipelineRun, builder *orderedJSONMetricPlan, metric map[string]string) (map[string]string, string, bool, error) {
	e := &templatePipelineEntry{labels: make(map[string]templateLabel, len(metric))}
	for name, value := range metric {
		e.labels[name] = templateLabel{value: value}
	}
	keep, err := run.apply(e)
	if err != nil || !keep {
		return nil, "", false, err
	}
	labels := e.flat()
	if labels[errorLabel] != "" && labels["__preserve_error__"] != "true" {
		return nil, "", false, lokiPipelineError(labels)
	}
	labels = builder.groupLabels(labels)
	return labels, e.line, !labelsHoldReplacementChar(labels), nil
}

// mergeTemplateSeries adds a series' points, times scale, to the series of its labels.
func mergeTemplateSeries(merged map[string]*templateSeries, labels map[string]string, values [][2]json.RawMessage, scale float64) error {
	key := canonicalLabelsKey(labels)
	out := merged[key]
	if out == nil {
		out = &templateSeries{labels: labels, points: map[string]*templateSeriesPoint{}}
		merged[key] = out
	}
	for _, v := range values {
		var text string
		var at float64
		if json.Unmarshal(v[1], &text) != nil || json.Unmarshal(v[0], &at) != nil {
			return errors.New("template pipeline series answer: a point without a time and a value")
		}
		value, err := strconv.ParseFloat(text, 64)
		if err != nil {
			return fmt.Errorf("template pipeline series answer: %w", err)
		}
		pt := out.points[string(v[0])]
		if pt == nil {
			pt = &templateSeriesPoint{ts: v[0], at: at}
			out.points[string(v[0])] = pt
		}
		pt.total += value * scale
	}
	return nil
}

// templateSeriesBody writes the merged series as a matrix or vector answer, by label set, each point the range
// function's value of its total (metricWindowValue).
func templateSeriesBody(merged map[string]*templateSeries, plan *templatePipelinePlan, isRange bool) []byte {
	keys := make([]string, 0, len(merged))
	for key := range merged {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]map[string]interface{}, 0, len(keys))
	for _, key := range keys {
		out := merged[key]
		points := make([]*templateSeriesPoint, 0, len(out.points))
		for _, pt := range out.points {
			points = append(points, pt)
		}
		sort.Slice(points, func(i, j int) bool { return points[i].at < points[j].at })
		rows := make([][]interface{}, 0, len(points))
		for _, pt := range points {
			rows = append(rows, []interface{}{pt.ts, formatMetricSampleValue(metricWindowValue(string(plan.rangeOp), pt.total, plan.window))})
		}
		item := map[string]interface{}{"metric": out.labels}
		if isRange {
			item["values"] = rows
		} else if len(rows) > 0 {
			item["value"] = rows[0]
		}
		result = append(result, item)
	}
	resultType := "vector"
	if isRange {
		resultType = "matrix"
	}
	return marshalManualMetricResponse(resultType, result)
}

// templateMetricSample runs the stages over an entry and gives its series and value: Loki's pipeline error for an
// entry left with an error, the labels an inner sum keeps, a count of one or the bytes of the line the stages leave.
// Its calls are serialized: the run's templates hold one entry at a time, and a raw read may read its time chunks
// side by side.
func templateMetricSample(run *templatePipelineRun, builder *orderedJSONMetricPlan, bytesOp bool) func(*templatePipelineEntry) (map[string]string, float64, bool, error) {
	var mu sync.Mutex
	return func(e *templatePipelineEntry) (map[string]string, float64, bool, error) {
		mu.Lock()
		defer mu.Unlock()
		keep, err := run.apply(e)
		if err != nil || !keep {
			return nil, 0, false, err
		}
		labels := e.flat()
		if labels[errorLabel] != "" && labels["__preserve_error__"] != "true" {
			return nil, 0, false, lokiPipelineError(labels)
		}
		value := 1.0
		if bytesOp {
			value = float64(len(e.line))
		}
		return builder.groupLabels(labels), value, true, nil
	}
}

// templateUnwrapMetric answers a range function over an unwrapped label: each entry the stages keep is a sample of
// the label's value, converted as the unwrap names it (a value the conversion rejects is Loki's SampleExtractionErr
// on the entry, a label the entry does not hold makes no sample), the label taken out of the series, the label filters
// after the unwrap run over it, and an entry left with an error is Loki's pipeline error. The series are the labels
// left, or builder's grouping of them. Every sample of a series is kept (the functions read each window's
// samples: a quantile, a deviation, the first and the last), bounded by the entries read; each step's window
// (t-range, t] is evaluated by aggregateManualWindow, the raw evaluators' window function, on the raw-row
// evaluator's grid of steps (buildOrderedJSONMetric).
func (p *Proxy) templateUnwrapMetric(r *http.Request, plan *templatePipelinePlan, run *templatePipelineRun, builder *orderedJSONMetricPlan, start, end time.Time, step time.Duration, isRange bool) ([]byte, error) {
	ctx := r.Context()
	from, to := start.Add(-plan.offset), end.Add(-plan.offset)
	// A pipeline error is Loki's for the earliest entry that holds one in a window of the evaluations: its first
	// erroring step names one of that step's series (quality/pipeline-error-series-chosen-at-random), so the read
	// goes on and keeps the earliest.
	var mu sync.Mutex
	var firstErr error
	firstErrNs := int64(math.MaxInt64)
	sample := func(e *templatePipelineEntry) (map[string]string, float64, bool, error) {
		mu.Lock()
		defer mu.Unlock()
		labels, value, keep, err := templateUnwrapSample(run, plan, builder, e)
		var pipelineErr *orderedJSONPipelineError
		if errors.As(err, &pipelineErr) {
			if e.ns < firstErrNs && orderedJSONSampleVisible(e.ns, from.UnixNano(), to.UnixNano(), int64(step), int64(plan.window)) {
				firstErr, firstErrNs = err, e.ns
			}
			return nil, 0, false, nil
		}
		return labels, value, keep, err
	}
	var series map[string]manualSeriesSamples
	var err error
	if stats, ok := p.listedStatsSeries(ctx, plan, from, to, step); ok {
		series = stats
	} else if plan.rawPrefix {
		series, err = p.templateRawSeriesOf(ctx, plan, builder, sample, from, to, step, false)
	} else {
		series, err = p.templatePagedSeriesOf(r, plan, sample, from, to, step, false)
	}
	if err == nil {
		err = firstErr
	}
	if err != nil {
		return nil, err
	}
	series = shiftSeriesSamples(series, plan.offset)
	builder.unwrapFunc, builder.quantile = templateUnwrapFuncs[plan.rangeOp], plan.quantile
	return buildOrderedJSONMetric(withMetricSampleLimit(ctx, p.maxMetricSamples()), builder, series, start, end, step, isRange, p.orderedJSONMetricMaxBytes())
}

// templateSumsSamples is whether the innermost sum over plan's sum_over_time or rate adds the samples of all its series
// in the order of their time, not the series' own sums: Loki folds each group's samples into one series there, which
// shows in the digits where a sum of large and small values depends on the order. An avg, min, max or count reads the
// inner series. The listed logfmt read keeps its own fold.
//
// conformance: semantics/template-unwrap-sum-sample-order
func templateSumsSamples(plan *templatePipelinePlan) bool {
	return plan.unwrap != nil && plan.listedParse == nil && plan.grouping == nil && len(plan.aggs) > 0 &&
		plan.aggs[0].Op == logqlpkg.VectorSum && (plan.rangeOp == logqlpkg.RangeSumOverTime || plan.rangeOp == logqlpkg.RangeRate)
}

// templateUnwrapSample is an entry's sample of a range function over an unwrapped label (templateUnwrapMetric).
func templateUnwrapSample(run *templatePipelineRun, plan *templatePipelinePlan, builder *orderedJSONMetricPlan, e *templatePipelineEntry) (map[string]string, float64, bool, error) {
	keep, err := run.apply(e)
	if err != nil || !keep {
		return nil, 0, false, err
	}
	raw, held := e.labels[plan.unwrap.Label]
	if !held || raw.value == "" {
		delete(e.labels, plan.unwrap.Label)
		return nil, 0, false, nil
	}
	value, convErr := convertUnwrap(raw.value, plan.unwrap.Converter)
	switch {
	case e.hasError():
		// An entry that already holds an error, a stored __error__ included, keeps the unwrapped label in the
		// error's series (recorded from Loki's engine: TestUnwrapExtractionListStatsMatchesLoki).
	case convErr == nil:
		delete(e.labels, plan.unwrap.Label)
	default:
		// The error's series keeps the label whose value the conversion rejects (recorded from Loki's engine).
		e.setError("SampleExtractionErr", convErr.Error())
	}
	for _, f := range plan.post {
		if !templateLabelFilterKeeps(f, e) {
			return nil, 0, false, nil
		}
	}
	labels := e.flat()
	if labels[errorLabel] != "" && labels["__preserve_error__"] != "true" {
		for name := range labels {
			if plan.errorHints != nil && e.labels[name].category == categoryParsed && !plan.errorHints[name] &&
				name != errorLabel && name != errorDetailsLabel && !templateStagesWrite(plan.stages, name) {
				delete(labels, name)
			}
		}
		return nil, 0, false, lokiPipelineError(labels)
	}
	if labels[errorLabel] == "" {
		// Loki shows __error_details__ only beside __error__: a stored one is not in a series without an error
		// (recorded from Loki's engine: TestUnwrapExtractionListStatsMatchesLoki).
		delete(labels, errorDetailsLabel)
	}
	group := builder.groupLabels(labels)
	if plan.listedParse != nil && builder.aggregated && plan.grouping != nil && !plan.grouping.Without {
		// A range function's `by` keeps a label the list wrote empty (recorded from Loki's engine:
		// TestUnwrapExtractionListWideMatchesLoki, `... by (msg)` answers {msg=""}).
		for _, name := range plan.grouping.Labels {
			if l, ok := e.labels[name]; ok && l.value == "" && l.category == categoryParsed {
				group[name] = ""
			}
		}
	}
	return group, value, true, nil
}

// templateRawSeries reads the prefix as raw rows with the raw-row evaluator's reader (one streamed VictoriaLogs read
// of the windows, split in time chunks past its bounds, a sample per grid interval), each row's labels its stored
// labels with the level Loki derives at ingest. The prefix is a selector and line filters, which VictoriaLogs runs
// as Loki does.
func (p *Proxy) templateRawSeries(ctx context.Context, plan *templatePipelinePlan, builder *orderedJSONMetricPlan, sample func(*templatePipelineEntry) (map[string]string, float64, bool, error), start, end time.Time, step time.Duration) (map[string]manualSeriesSamples, error) {
	return p.templateRawSeriesOf(ctx, plan, builder, sample, start, end, step, true)
}

// templateRawSeriesOf is templateRawSeries; gridded adds each sample into its grid interval, and every sample is kept
// as it is otherwise (a range function over an unwrapped label reads them).
func (p *Proxy) templateRawSeriesOf(ctx context.Context, plan *templatePipelinePlan, builder *orderedJSONMetricPlan, sample func(*templatePipelineEntry) (map[string]string, float64, bool, error), start, end time.Time, step time.Duration, gridded bool) (map[string]manualSeriesSamples, error) {
	query, err := p.translateQueryWithContext(ctx, plan.prefix)
	if err != nil {
		return nil, err
	}
	if plan.vlNarrow != nil {
		query += " " + logsql.PipeFilter{Expr: plan.vlNarrow}.String()
	}
	var keys []string
	if !gridded && listedProjectionServes(plan, start, end) {
		keys = plan.projectKeys
	}
	if keys != nil {
		pipes := listedProjectionPipes(keys, plan.listedOutput, p.defaultMsgValue(),
			p.listedStreamOnlyFields(ctx, query, start.Add(-plan.window), end))
		series, err := p.templateRawSeriesRead(ctx, plan, builder, sample, query+pipes, keys, start, end, step, gridded)
		if !errors.Is(err, errListedProjection) {
			return series, err
		}
	}
	return p.templateRawSeriesRead(ctx, plan, builder, sample, query, nil, start, end, step, gridded)
}

// templateRawSeriesRead is one read of templateRawSeriesOf: query is the translated prefix, with the listed
// projection's pipes when keys are its keys.
func (p *Proxy) templateRawSeriesRead(ctx context.Context, plan *templatePipelinePlan, builder *orderedJSONMetricPlan, sample func(*templatePipelineEntry) (map[string]string, float64, bool, error), query string, keys []string, start, end time.Time, step time.Duration, gridded bool) (map[string]manualSeriesSamples, error) {
	reader, err := p.newOrderedJSONRowReader()
	if err != nil {
		return nil, err
	}
	if gridded {
		reader.grid = newOrderedJSONSampleGrid(start, end, step, plan.window)
		if !requestKeepsPartialSeries(ctx) {
			// Loki's order of the pipeline error and the series limit, step by step (ordered_json_step_order.go).
			reader.steps = newOrderedJSONStepOrder(reader.grid, p.resolvedMaxStatsQuerySeries(ctx))
		}
	}
	var projection *listedProjectionRows
	if keys != nil {
		projection = newListedProjectionRows(keys, plan.unwrap.Converter)
		reader.memo = projection
	}
	reader.rowSample = func(_ context.Context, ts int64, row, base map[string]string, desc cachedLogQueryStreamDescriptor, levels *logRowLevels) (map[string]string, float64, bool, error) {
		if base[detectedLevelLabel] == "" {
			withDerivedLevel(base, levels.stringRow(row, levels.streamLabels(row["_stream"], desc.streamLabels)), desc.streamLabels)
		}
		if projection != nil && projection.projected {
			if err := listedProjectedBase(plan, base); err != nil {
				return nil, 0, false, err
			}
			labels := builder.groupLabels(base)
			projection.remember(labels)
			value, keep, err := listedProjectedValue(plan, projection.raw)
			if err != nil || !keep {
				return nil, 0, false, err
			}
			return labels, value, true, nil
		}
		line := p.placeholderRowLine(row, desc.rawLabels)
		if plan.listedOutput != "" && !gridded {
			if value, keep, read := listedOutputSample(plan, line, base); read {
				if !keep {
					return nil, 0, false, nil
				}
				return builder.groupLabels(base), value, true, nil
			}
		}
		e := &templatePipelineEntry{ts: strconv.FormatInt(ts, 10), ns: ts, line: line, labels: make(map[string]templateLabel, len(base))}
		for name, value := range base {
			e.labels[name] = templateLabel{value: value}
		}
		return sample(e)
	}
	if err := p.readOrderedJSONMetricRows(ctx, builder, reader, query, start.Add(-plan.window), end, start, end, step); err != nil {
		return nil, err
	}
	if err := reader.steps.decide(ctx); err != nil {
		return nil, err
	}
	return capSeriesForRequest(ctx, reader.series, p.resolvedMaxStatsQuerySeries(ctx))
}

// listedOutputSample is templateUnwrapSample of a listed logfmt read that writes and unwraps one label
// (plan.listedOutput) for an entry whose labels are base, without the entry's label maps: the label is the value of
// the line's last pair whose key the list names (empty when there is none), an empty label makes no sample, and the
// entry's series is base. It reads nothing (read false) where the general sample answers otherwise: base stores the
// label (the list writes it with the _extracted suffix), an error label or its details, or the value does not convert
// (the error's series). TestListedOutputSampleMatchesTheGeneralSample holds it to templateUnwrapSample.
func listedOutputSample(plan *templatePipelinePlan, line string, base map[string]string) (value float64, keep, read bool) {
	if _, stored := base[plan.listedOutput]; stored {
		return 0, false, false
	}
	if _, stored := base[errorLabel]; stored {
		return 0, false, false
	}
	if _, stored := base[errorDetailsLabel]; stored {
		return 0, false, false
	}
	// The one listed label is written by a pair of its own name, or of its source key unless the parser hints leave
	// that key out; the last such pair wins, the first when the label is all the hints require
	// (listedLogfmtParse).
	lp := plan.listedParse
	field := lp.fields[0]
	source := field.Expression == field.Name || lp.should(field.Expression)
	first := len(lp.required) == 1 && lp.required[field.Name]
	label, found := "", false
	lokiLogfmtPairs(line, func(key, v string) {
		if found && first {
			return
		}
		if key = orderedJSONLabelName(key, true); key == field.Name || source && key == field.Expression {
			label, found = v, true
		}
	})
	if !utf8.ValidString(label) || strings.ContainsRune(label, utf8.RuneError) {
		label = ""
	}
	if label == "" {
		return 0, false, true
	}
	value, err := convertUnwrap(label, plan.unwrap.Converter)
	if err != nil {
		return 0, false, false
	}
	return value, true, true
}

// templatePagedSeries reads a prefix VictoriaLogs does not run alone (a stage the routes run on the proxy) through
// the routes, page by page.
func (p *Proxy) templatePagedSeries(r *http.Request, plan *templatePipelinePlan, sample func(*templatePipelineEntry) (map[string]string, float64, bool, error), start, end time.Time, step time.Duration) (map[string]manualSeriesSamples, error) {
	return p.templatePagedSeriesOf(r, plan, sample, start, end, step, true)
}

// templatePagedSeriesOf is templatePagedSeries; gridded as in templateRawSeriesOf.
func (p *Proxy) templatePagedSeriesOf(r *http.Request, plan *templatePipelinePlan, sample func(*templatePipelineEntry) (map[string]string, float64, bool, error), start, end time.Time, step time.Duration, gridded bool) (map[string]manualSeriesSamples, error) {
	ctx := r.Context()
	reader, err := p.newTemplatePrefixReader(r, plan.prefix, true, p.requestQueryLimits(ctx).MaxEntriesLimitPerQuery)
	if err != nil {
		return nil, err
	}
	var grid *orderedJSONSampleGrid
	if gridded {
		grid = newOrderedJSONSampleGrid(start, end, step, plan.window)
	}
	series := map[string]manualSeriesSamples{}
	maxSeries := p.resolvedMaxStatsQuerySeries(ctx)
	from, to := start.Add(-plan.window).UnixNano()+1, end.UnixNano()+1
	err = reader.read(from, to, func(e *templatePipelineEntry) (bool, error) {
		if !orderedJSONSampleVisible(e.ns, start.UnixNano(), end.UnixNano(), int64(step), int64(plan.window)) {
			return true, nil
		}
		labels, value, keep, err := sample(e)
		if err != nil || !keep || labelsHoldReplacementChar(labels) {
			return err == nil, err
		}
		key := canonicalLabelsKey(labels)
		entry, exists := series[key]
		if !exists {
			if err := seriesLimitCollecting(ctx, len(series), maxSeries); err != nil {
				return false, err
			}
			entry.Metric = labels
		}
		if grid != nil {
			entry.Samples = appendGridSample(entry.Samples, rangeMetricSample{ts: grid.canonical(e.ns), value: value})
		} else {
			entry.Samples = append(entry.Samples, rangeMetricSample{ts: e.ns, value: value})
		}
		series[key] = entry
		return true, nil
	})
	return series, err
}

// templateFoldsInBuilder is a vector aggregation applyTemplateAggregation answers by foldByGrouping: sum, avg, min, max
// or count, which a range answer's builder folds as it evaluates the series (orderedJSONMetricPlan.fold).
func templateFoldsInBuilder(agg *logqlpkg.VectorAggregation) bool {
	switch agg.Op {
	case logqlpkg.VectorSum, logqlpkg.VectorAvg, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorCount:
		return true
	}
	return false
}

// applyTemplateAggregation applies one vector aggregation to a matrix or vector answer, as the raw-row evaluator's
// vector route does (handleOrderedJSONVectorMetric): a sort orders an instant vector by value and a matrix by labels.
func applyTemplateAggregation(body []byte, agg *logqlpkg.VectorAggregation, isRange bool) []byte {
	switch agg.Op {
	case logqlpkg.VectorStddev, logqlpkg.VectorStdvar:
		if isRange {
			return applyMatrixStddevAgg(body, string(agg.Op), agg.Grouping)
		}
		return applyInstantStddevAgg(body, string(agg.Op), agg.Grouping)
	case logqlpkg.VectorSort, logqlpkg.VectorSortDesc:
		if isRange {
			return sortSeriesByLabels(body, false)
		}
		return applyInstantSortTopkAgg(body, instantMetricPostAgg{name: string(agg.Op)})
	case logqlpkg.VectorTopK, logqlpkg.VectorBottomK:
		if isRange {
			return applyTopKToMatrix(body, int(agg.Param), agg.Op == logqlpkg.VectorTopK, agg.Grouping)
		}
		return applyTopKToVector(body, int(agg.Param), agg.Op == logqlpkg.VectorTopK, agg.Grouping)
	}
	return foldByGrouping(bytes.Clone(body), agg)
}
