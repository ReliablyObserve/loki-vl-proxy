package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"regexp/syntax"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
	"github.com/grafana/jsonparser"
)

// Values of the evaluator and reason labels of
// loki_vl_proxy_parser_metric_evaluations_total for the parser-dependent
// metric routes: VictoriaLogs stats buckets answered the pushdown, or the
// raw-row evaluator answered because a probe found a line the two parsers
// read differently, the pipeline is not one the pushdown covers, the step and
// range give no bucket grid.
const (
	rangeMetricEvaluatorStats   = "vl_stats_buckets"
	rangeMetricEvaluatorRawRows = "raw_rows"
	rangeMetricReasonPushdown   = "pushdown"
	rangeMetricReasonProbe      = "probe"
	rangeMetricReasonIneligible = "ineligible"
	rangeMetricReasonGrid       = "grid"
)

// defaultOrderedJSONMetricMaxBytes admits about one million raw rows (the
// -manual-range-metric-row-limit default) of roughly 1 KiB each: about a day
// of 50k lines per hour. The rows are streamed, so it bounds transfer and
// VictoriaLogs work; retained memory is bounded by the row limit.
const defaultOrderedJSONMetricMaxBytes = 1 << 30

const bareJSONMetricResponseVersion = "@bare-json-metric-labels-v1:"

// Fence cached bare JSON metric replies produced before stored JSON body
// fields were distinguished from parser label collisions.
func bareJSONMetricResponseKeyVersion(r *http.Request, query string) string {
	other := spelledOtherwise(query)
	return bareJSONMetricFence(r, query, containsWord(query, "json", other))
}

// bareJSONMetricFence is the fence of a query that spelledOtherwise reported on (other).
func bareJSONMetricFence(r *http.Request, query string, jsonWord bool) string {
	if !jsonWord {
		return ""
	}
	query = resolveGrafanaRangeTemplateTokens(query, r.FormValue("start"), r.FormValue("end"), r.FormValue("step"))
	spec, ok := parseBareParserMetricCompatSpec(query)
	if ok && pipeWordFold(spec.baseQuery, "json", false) {
		return bareJSONMetricResponseVersion
	}
	return ""
}

// orderedJSONMetricMaxBytes returns -ordered-json-metric-max-bytes, the cap on
// the raw rows response read and the response built by the raw evaluator.
func (p *Proxy) orderedJSONMetricMaxBytes() int64 {
	if p.orderedJSONMaxBytes > 0 {
		return p.orderedJSONMaxBytes
	}
	return defaultOrderedJSONMetricMaxBytes
}

type orderedJSONStage struct {
	parser    bool
	logfmt    bool
	unpack    bool   // an unpack parser: only its parser error is read (the JSON parser error check)
	jsonField string // one top-level key, extracted under its own name
	filter    *translator.DropCondition
	line      func(string) bool
	fields    map[string]bool
	match     []translator.DropCondition
	keep      bool
}

type orderedJSONMetricPlan struct {
	selector   string
	fetchQuery string
	function   string
	window     time.Duration
	// unwrapFunc, when set, evaluates each window over its samples (aggregateManualWindow's function name, quantile
	// its φ) in place of function's sum: a range function over an unwrapped label (templateUnwrapMetric).
	unwrapFunc string
	quantile   float64
	// fold, when set on a range answer, folds each series into the vector aggregation right around the range function
	// as the builder evaluates it (matrixFoldSink), so the per-series matrix is never encoded and read back
	// (templateUnwrapMetric).
	fold       *matrixFold
	stages     []orderedJSONStage
	grouping   *logqlpkg.Grouping
	aggregated bool
	// keepsEmpty marks a sum over a `| logfmt --keep-empty` stage (the template evaluator's): a label the stage wrote
	// with an empty value keeps its entries a group of their own, apart from the entries without it, as Loki groups.
	// `by` writes the empty label; `without` writes the group without it (templatePipelineMetric).
	keepsEmpty            bool
	mixedParsers          bool
	mixedErrorsCanSurvive bool
	reducesLabels         bool
	noLabels              bool
	preserveError         bool
	// projectedLabel is the sole observable mutable label of a certified
	// explicit mixed-parser projection. The original base stays complete.
	projectedLabel string
	required       map[string]bool
	earlyFilters   []translator.DropCondition
	withoutJSON    string
	// preLevelFilters are the label filters on detected_level before the
	// parser of a JSON plan. fetchQuery keeps them for the raw-row fetch;
	// pushdownQuery is the base of the stats pushdown without them (see
	// statsQuery): the pushdown applies them from the stored level fields, as
	// it does a filter after the parser.
	preLevelFilters []translator.DropCondition
	pushdownQuery   string
	// pushdown reports that VictoriaLogs stats buckets can answer the plan
	// exactly (see setStatsPushdown), subject to the parse-risk probes.
	pushdown bool
	// unpackFields lists the keys a VictoriaLogs stats pushdown groups by and
	// unpacks; empty for an ungrouped sum, which unpacks only its filter keys.
	unpackFields []string
	// pushdownFilters are the string label filters that follow the parser in
	// a pushdown plan; VictoriaLogs applies them after unpacking.
	pushdownFilters []translator.DropCondition
	// pushdownErrorFilters names the filter keys the pushdown relies on to
	// exclude lines whose parser failed when the pipeline does not drop
	// __error__: no unparsed line can pass a filter that rejects the empty
	// value. Empty when the pipeline drops the error labels.
	pushdownErrorFilters []string
	// parser is "json", "logfmt" or "" (no parser). Only JSON plans have a raw
	// evaluator; the others answer through the stats pushdown or fall through.
	parser string
	// derivesLevel reports that the plan reads Loki's detected_level: it
	// groups by it, keeps it under `without`, or filters on it. The raw
	// evaluator then gives every row the value Loki's ingest set
	// (withDerivedLevel) before any stage runs.
	derivesLevel bool
	// validOnly reports a `| json | __error__=""` plan: only the lines Loki's
	// parser accepts count, so the pushdown splits the lines VictoriaLogs can
	// vouch for from the ones read as raw rows (ordered_json_valid_split.go).
	validOnly bool
	// split is the mode of a validOnly plan: the lines it counts and what a
	// line Loki's parser rejects does (jsonSplitMode). Every mode but
	// jsonSplitValid groups by detected_level alone and filters nothing.
	split jsonSplitMode
	// afterUnpack are the line filters after the unpack of an unpack split plan (jsonSplitUnpack).
	afterUnpack []*logqlpkg.LineFilterStage
	// groupServiceName reports a validOnly plan grouped by service_name, the
	// stream label Loki assigns at ingest from the other stream labels (a
	// parsed service_name key becomes service_name_extracted): VictoriaLogs
	// derives it from the stream labels before any unpack
	// (serviceNameFromStreamPipes).
	groupServiceName bool
	// logfmtGuard is the logfmt filter class of this request (logfmt_filter_class.go): the stats count the rows
	// whose key VictoriaLogs reads as Loki does and mark the others, which the row evaluator reads.
	logfmtGuard *logfmtFilterClass
}

// splitsRows reports a plan whose stats mark the rows they cannot count, which the row evaluator reads from the
// buckets that hold them: a `| json | __error__=""` split or the logfmt filter class.
func (plan *orderedJSONMetricPlan) splitsRows() bool {
	return plan.validOnly || plan.logfmtGuard != nil
}

// handleOrderedJSONMetricUnderTransform answers a label_replace
// around a metric that the ordered JSON evaluator owns: the evaluator answers
// the expression under the transforms, as Loki evaluates it, and the transforms
// are applied to what it answered. A query it does not own, or whose transform
// arguments are invalid, is left to the general path (which reports them).
func (p *Proxy) handleOrderedJSONMetricUnderTransform(w http.ResponseWriter, r *http.Request, requestStart time.Time, query, inner string, isRange bool) bool {
	if _, ok := compileOrderedMetric(inner, true); !ok {
		if plan, _, vector := orderedJSONVectorPlan(inner); !vector || !plan.mixedParsers {
			return false
		}
	}
	// A query the translation refuses is left to the general path, which reports it.
	if _, err := p.translateQueryWithContext(r.Context(), query); err != nil {
		return false
	}
	transforms, invalid := labelTransformsOf(query)
	if invalid != nil || len(transforms.replaces) == 0 {
		return false
	}
	buffered := &bufferedResponseWriter{header: make(http.Header)}
	if !p.handleOrderedJSONMetric(buffered, cloneMetricQueryRequest(r, inner), requestStart, inner, isRange) {
		return false
	}
	body := buffered.body
	if buffered.code == 0 || buffered.code == http.StatusOK {
		body = sortSeriesByLabels(transforms.apply(body), !isRange && queryIsSortable(query))
	}
	copyBackendHeaders(w.Header(), buffered.Header())
	writeReplayBody(w, buffered.code, body)
	return true
}

// handleOrderedJSONMetric uses the existing metric accumulators, but executes
// parser-dependent stages before reducing rows to samples. VictoriaLogs does not
// attach Loki's parser error labels, so pushing those filters into VL loses rows.
func (p *Proxy) handleOrderedJSONMetric(w http.ResponseWriter, r *http.Request, requestStart time.Time, query string, isRange bool) bool {
	if jsonErrorCheckFrom(r.Context()) != nil {
		// An operand of a checked binary operation: the evaluator answers its
		// own parser errors, its reads are not marked.
		r = r.WithContext(context.WithValue(r.Context(), jsonErrorMarkOffKey{}, true))
	}
	if inner := stripLabelTransforms(query); inner != query {
		return p.handleOrderedJSONMetricUnderTransform(w, r, requestStart, query, inner, isRange)
	}
	if isRange {
		// The presence class counts the ungrouped json-and-logfmt sum natively (ordered_json_presence_class.go), ahead of
		// the stream-grouped cut, whose per-stream sums the class does not take.
		if plan, ok := compileOrderedMetric(query, true); ok && plan.split == jsonSplitNone {
			if _, class := plan.presenceStatsClass(); class {
				return p.serveOrderedJSONMetric(w, r, requestStart, query, isRange, plan, true)
			}
		}
	}
	if p.serveStreamGroupedParsers(w, r, query, isRange) {
		return true
	}
	if p.serveRankedUnpackSplit(w, r, requestStart, query, isRange) {
		return true
	}
	plan, ok := compileOrderedMetric(query, true)
	if ok && plan.split == jsonSplitUnpack {
		if p.serveUnpackSplitMetric(w, r, requestStart, query, isRange, plan) {
			return true
		}
		ok = false
	}
	if !ok {
		return p.handleOrderedJSONVectorMetric(w, r, requestStart, query, isRange)
	}
	return p.serveOrderedJSONMetric(w, r, requestStart, query, isRange, plan, true)
}

func (p *Proxy) serveOrderedJSONMetric(w http.ResponseWriter, r *http.Request, requestStart time.Time, query string, isRange bool, plan *orderedJSONMetricPlan, recordRequest bool) bool {
	if plan.parser != "json" {
		// Drilldown keeps its per-field coalescing and residual-chunk routes, but not for a logs volume of the logfmt
		// filter class's shape: the native count reads the key and the level with VictoriaLogs' unpack_logfmt, which reads
		// a quote that never closes and a repeated key unlike Loki (semantics/logfmt-filter-native-guards). Such a request
		// takes Explore's route: the class where it admits the plan, the parse-risk probe where it does not.
		return isRange && (!isGrafanaDrilldownRequest(r) || plan.logfmtFilterPlanShape()) && p.serveLevelVolumeStatsBuckets(w, r, requestStart, query, plan)
	}
	if isRange && !outerSeriesFolded(r.Context()) && plan.isNativeDrilldownHistogram(r) && p.orderedJSONNativeGroupingIsExact(p.labelsFor(r.Context()), plan) {
		return false
	}
	if plan.withoutJSON != "" && p.orderedJSONNativeGroupingIsExact(p.labelsFor(r.Context()), plan) {
		// The compiled plan proves that JSON and label-only stages cannot
		// affect this aggregation. Retain line filters and reuse the
		// native metric path, avoiding a raw-log scan for broad summed rates.
		child := cloneMetricQueryRequest(r, plan.withoutJSON)
		if isRange {
			p.handleQueryRange(w, child)
		} else {
			p.handleQuery(w, child)
		}
		return true
	}
	endpoint := "query"
	if isRange {
		endpoint = "query_range"
	}
	start, end, step, err := orderedJSONMetricTimes(r, isRange)
	var body []byte
	served := false
	var reason string
	if err == nil {
		var parseDisagreement bool
		readAt := time.Now().UnixNano()
		body, served, parseDisagreement, err = p.orderedJSONStatsBucketsWithReason(r.Context(), plan, start, end, step, !isRange)
		switch {
		case served:
			p.metrics.RecordParserMetricEvaluator(rangeMetricEvaluatorStats, rangeMetricReasonPushdown)
			traceStep(r.Context(), slowTraceStep{kind: "operation", route: "json_metric_evaluator", outcome: rangeMetricEvaluatorStats + "/" + rangeMetricReasonPushdown})
			if isRange && err == nil {
				armOrderedJSONStatsSteps(r, query, plan, readAt)
			}
		case parseDisagreement:
			reason = rangeMetricReasonProbe
		case !plan.pushdown:
			reason = rangeMetricReasonIneligible
		default:
			reason = rangeMetricReasonGrid
		}
	}
	if err == nil && !served {
		readAt := time.Now().UnixNano()
		p.metrics.RecordParserMetricEvaluator(rangeMetricEvaluatorRawRows, reason)
		traceStep(r.Context(), slowTraceStep{kind: "operation", route: "json_metric_evaluator", outcome: rangeMetricEvaluatorRawRows + "/" + reason})
		if body == nil { // a body here is the raw rows' answer, read already (nestedValueGuardRace)
			body, err = p.orderedJSONRawAnswer(r.Context(), plan, start, end, step, isRange)
		}
		if err == nil && isRange {
			route := "ordered-json-raw"
			if plan.mixedParsers {
				route = mixedRawStepsRoute
			}
			armOrderedJSONSteps(r, query, route, readAt)
		}
	}
	status := http.StatusOK
	if err != nil {
		status = p.writeErr(w, r.Context(), err)
	} else {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}
	status = unwrapRecordedStatus(r.Context(), status)
	if run := queryStepsRunFor(r); run != nil && run.inner {
		return true // the outer settled-steps request records client metrics
	}
	if recordRequest {
		p.recordRangeRequest(r.Context(), endpoint, status, time.Since(requestStart))
		p.queryTracker.Record(endpoint, query, time.Since(requestStart), status >= 400)
	}
	return true
}

func armOrderedJSONStatsSteps(r *http.Request, query string, plan *orderedJSONMetricPlan, readAt int64) {
	if plan.mixedParsers {
		if _, exactClass := plan.mixedStatsClass(); exactClass {
			// The complete hybrid answer retains the original mixed
			// evaluator's label order and per-step cache identity.
			armOrderedJSONSteps(r, query, mixedRawStepsRoute, readAt)
		}
	}
	if plan.split == jsonSplitStrict || plan.split == jsonSplitErrors {
		// Split answers are exact per evaluation time, like raw answers.
		armOrderedJSONSteps(r, query, "ordered-json-split", readAt)
	}
}

// armOrderedJSONSteps keeps the steps of a complete ordered JSON answer
// (settled steps), which are independent per evaluation time, under route.
// A Drilldown result ranked or truncated over the whole window is never kept.
func armOrderedJSONSteps(r *http.Request, query, route string, readAt int64) {
	if _, reusable := queryStepsOrderedJSON(query); reusable {
		armCompleteQuerySteps(r, route, readAt)
	}
}

func (p *Proxy) orderedJSONNativeGroupingIsExact(lt *LabelTranslator, plan *orderedJSONMetricPlan) bool {
	if plan.grouping == nil || lt == nil {
		return true
	}
	// An alias selector may match either stored spelling, while VL group-by
	// reads only one column. Keep local grouping unless the spelling is exact.
	for _, label := range plan.grouping.Labels {
		if lt.ToVL(label) != label {
			return false
		}
	}
	return true
}

// Drilldown's field breakdown is answered by the native stats route, which
// returns every series up to the tenant's series limit, ranked by VictoriaLogs
// when over it; ordinary exact metrics still use the fail-closed local evaluator.
func (plan *orderedJSONMetricPlan) isNativeDrilldownHistogram(r *http.Request) bool {
	if !isGrafanaDrilldownRequest(r) || !plan.aggregated || plan.function != "count_over_time" ||
		plan.grouping == nil || plan.grouping.Without || len(plan.grouping.Labels) != 1 {
		return false
	}
	step, ok := parsePositiveStepDuration(r.FormValue("step"))
	if !ok || step != plan.window {
		return false
	}
	field := plan.grouping.Labels[0]
	if strings.HasPrefix(field, "__") {
		return false
	}
	errorCleared, existsFilter, parsed := false, false, false
	for _, stage := range plan.stages {
		switch {
		case stage.parser:
			if parsed {
				return false
			}
			parsed = true
			errorCleared = false
		case stage.line != nil:
			continue
		case stage.filter != nil:
			if !parsed || !errorCleared || stage.filter.Field != field || stage.filter.Op != "!=" || stage.filter.Value != "" {
				return false
			}
			existsFilter = true
		case stage.keep || len(stage.match) != 0:
			return false
		default:
			for name := range stage.fields {
				if name != "__error__" && name != "__error_details__" {
					return false
				}
			}
			errorCleared = errorCleared || stage.fields["__error__"]
		}
	}
	return parsed && errorCleared && existsFilter
}

func orderedJSONMetricTimes(r *http.Request, isRange bool) (time.Time, time.Time, time.Duration, error) {
	if !isRange {
		stamp := time.Now()
		if raw := r.FormValue("time"); raw != "" {
			ns, ok := parseFlexibleUnixNanos(raw)
			if !ok {
				return time.Time{}, time.Time{}, 0, instantTimeError(raw)
			}
			stamp = time.Unix(0, ns)
		}
		return stamp, stamp, time.Second, nil
	}
	start, startOK := parseFlexibleUnixNanos(r.FormValue("start"))
	end, endOK := parseFlexibleUnixNanos(r.FormValue("end"))
	step, stepOK := parseStepToNanos(r.FormValue("step"))
	if !startOK || !endOK || !stepOK {
		return time.Time{}, time.Time{}, 0, rangeParamsError(r, startOK, endOK)
	}
	if _, err := metricEvalPointCount(time.Unix(0, start), time.Unix(0, end), time.Duration(step)); err != nil {
		return time.Time{}, time.Time{}, 0, lokierr.TooManyPoints()
	}
	return time.Unix(0, start), time.Unix(0, end), time.Duration(step), nil
}

func compileOrderedJSONMetric(query string) (*orderedJSONMetricPlan, bool) {
	return compileOrderedMetric(query, false)
}

// compileOrderedMetric is compileOrderedJSONMetric, and with unpack also the plan of an unpack split
// (compileUnpackSplitMetric), from one parse.
func compileOrderedMetric(query string, unpack bool) (*orderedJSONMetricPlan, bool) {
	jsonText := strings.Contains(query, "json") || strings.Contains(query, "detected_level")
	unpack = unpack && strings.Contains(query, "unpack")
	if !jsonText && !unpack {
		return nil, false
	}
	expr, err := parseLogQLExpr(noFlowCtx, query)
	if err != nil {
		return nil, false
	}
	if unpack {
		if plan, ok := compileUnpackSplitMetric(expr); ok {
			return plan, true
		}
	}
	if !jsonText {
		return nil, false
	}
	return compileOrderedJSONMetricExpr(expr)
}

func compileOrderedJSONMetricExpr(expr logqlpkg.Expr) (*orderedJSONMetricPlan, bool) {
	plan := &orderedJSONMetricPlan{}
	if outer, ok := expr.(*logqlpkg.VectorAggregation); ok {
		if outer.Op != logqlpkg.VectorSum {
			return nil, false
		}
		plan.aggregated, plan.grouping = true, outer.Grouping
		expr = outer.Inner
	}
	rangeExpr, ok := expr.(*logqlpkg.RangeAggregation)
	if !ok || rangeExpr.HasOffset() || rangeExpr.Grouping != nil {
		return nil, false
	}
	switch rangeExpr.Op {
	case logqlpkg.RangeRate, logqlpkg.RangeCountOverTime, logqlpkg.RangeBytesRate, logqlpkg.RangeBytesOverTime:
		plan.function = string(rangeExpr.Op)
	default:
		return nil, false
	}
	plan.window = rangeExpr.RangeDuration
	if plan.window <= 0 {
		return nil, false
	}
	logExpr, ok := rangeExpr.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return nil, false
	}
	// Re-quote selector values rather than using the AST's display rendering.
	matchers := make([]string, 0, len(logExpr.Selector.Matchers))
	for _, m := range logExpr.Selector.Matchers {
		op := []string{"=", "!=", "=~", "!~"}[int(m.Op)]
		matchers = append(matchers, m.Name+op+strconv.Quote(m.Value))
	}
	plan.selector = "{" + strings.Join(matchers, ",") + "}"
	retained, hasJSON, hasLogfmt, ok := plan.compilePipeline(logExpr.Pipeline)
	if !ok {
		return nil, false
	}
	plan.setDetectedLevel()
	if !hasJSON {
		plan.preLevelFilters, plan.pushdownQuery = nil, ""
		return plan.levelVolumePlan(hasLogfmt, retained)
	}
	plan.parser = "json"
	plan.setParserHints()
	plan.setMixedProjectionLabel()
	// None of the supported stages modifies the log line, so line filters
	// commute with parsing/label mutations. Push them into VL to avoid scanning
	// discarded lines while retaining their original position in local execution.
	plan.fetchQuery = plan.selector + retained
	if plan.mixedParsers {
		// Neither parser changes the original detected_level. With errors
		// dropped after the last parser, count/rate needs just stored-level
		// buckets when the runtime source and precedence checks succeed.
		plan.pushdown = plan.aggregated && plan.grouping != nil && !plan.grouping.Without &&
			slices.Equal(plan.grouping.Labels, []string{detectedLevelLabel}) &&
			(plan.function == "count_over_time" || plan.function == "rate") &&
			retained == "" && plan.errorsDroppedAfterParser()
		return plan, true
	}
	if plan.noLabels || plan.canElideJSONWithDroppedErrors(logExpr.Selector.Matchers) {
		grouping := ""
		if plan.grouping != nil {
			grouping = plan.grouping.String()
		}
		outer := "sum"
		if grouping != "" {
			outer += " " + grouping
		}
		plan.withoutJSON = outer + "(" + plan.function + "(" + plan.selector + retained + "[" + rangeExpr.Range + "]))"
	}
	plan.setStatsPushdown()
	return plan, true
}

// compilePipeline compiles the pipeline stages into the plan and returns the
// LogQL of the stages VictoriaLogs applies before any evaluator reads a line:
// the line filters, which commute with the supported stages, and the label
// filters before the first parser, which read stream labels and structured
// metadata only (Loki has parsed nothing yet) and so are applied by the
// translator like a log query's filters.
//
// A filter on detected_level before the parser is also recorded in
// preLevelFilters, and the plan's pushdownQuery leaves it out: the translator
// renders it by unpacking every body as logfmt (a `level=` token in a message
// then overrides the stored level, which Loki's ingest-assigned
// detected_level never does), where the stats pushdown reads the stored level
// fields (pushdownLabelFilters). It holds the same value before and after the
// parser, which cannot change it.
func (plan *orderedJSONMetricPlan) compilePipeline(pipeline []logqlpkg.Stage) (retained string, hasJSON, hasLogfmt, ok bool) {
	var sb, pushdown strings.Builder
	unmodified := true // no stage so far changes the labels a filter reads
	var explicit bool
	for _, stage := range pipeline {
		compiled, valid := compileOrderedJSONStage(stage)
		if parser, ok := stage.(*logqlpkg.ParserStage); ok {
			if name := orderedJSONProjectionKey(parser); name != "" {
				compiled.parser, compiled.jsonField, valid, explicit = true, name, true, true
			}
		}
		if !valid {
			return "", false, false, false
		}
		_, lineFilter := stage.(*logqlpkg.LineFilterStage)
		// A filter on __error__ before the parser compares the empty value;
		// it stays a stage of the raw evaluator, which sets the label.
		preParserFilter := compiled.filter != nil && unmodified && !strings.HasPrefix(compiled.filter.Field, "__")
		if lineFilter || preParserFilter {
			sb.WriteByte(' ')
			sb.WriteString(stage.String())
		}
		if preParserFilter && compiled.filter.Field == detectedLevelLabel {
			plan.preLevelFilters = append(plan.preLevelFilters, *compiled.filter)
		} else if lineFilter || preParserFilter {
			pushdown.WriteByte(' ')
			pushdown.WriteString(stage.String())
		}
		if preParserFilter {
			continue
		}
		unmodified = unmodified && lineFilter
		hasJSON = hasJSON || (compiled.parser && !compiled.logfmt)
		hasLogfmt = hasLogfmt || compiled.logfmt
		plan.reducesLabels = plan.reducesLabels || compiled.fields != nil
		plan.stages = append(plan.stages, compiled)
	}
	plan.mixedParsers = hasJSON && hasLogfmt
	if plan.mixedParsers {
		// A written sum-by supplies required-label hints. A bare trailing keep
		// reduces the output labels after both parsers have run without hints.
		sem := queryplan.ParserSemantics(pipeline)
		plan.mixedErrorsCanSurvive = sem.ErrorPolicy != queryplan.ErrorDroppedLabel
		if !mixedMetricStages(plan.grouping, !plan.aggregated, pipeline, sem) {
			return "", false, false, false
		}
	} else if explicit {
		return "", false, false, false
	}
	if len(plan.preLevelFilters) > 0 {
		plan.pushdownQuery = plan.selector + pushdown.String()
	}
	return sb.String(), hasJSON, hasLogfmt, true
}

func orderedJSONProjectionKey(p *logqlpkg.ParserStage) string {
	if p.Type == logqlpkg.ParserJSON && len(p.Fields) == 1 {
		f := p.Fields[0]
		if f.Expression == f.Name || f.Expression == `["`+f.Name+`"]` {
			return f.Name
		}
	}
	return ""
}

// mixedMetricStages decides ownership from validated stages. Response keys
// need that decision, without compiled regexps or a physical row evaluator.
func mixedMetricStages(group *logqlpkg.Grouping, bare bool, stages []logqlpkg.Stage, sem queryplan.PipelineSem) bool {
	if sem.Parsers != 2 {
		return false
	}
	if bare {
		if kept, ok := trailingKeepLabels(stages); !ok || len(kept) == 0 {
			return false
		}
	} else if group == nil || len(group.Labels) == 0 {
		// An ungrouped sum (`sum(...)`, `sum by ()`) needs both parsers only where a stage after them reads a label
		// they write; without one, Loki runs no parser for it (semantics/ungrouped-sum-skips-parsers). A label filter
		// before the first parser reads no parsed label: such a sum keeps its route of before this class (DL4,
		// `{…} | detected_level="info" | json | logfmt | drop …`).
		if group != nil && group.Without || !labelFilterAfterParser(stages) {
			return false
		}
	} else if group.Without {
		return false
	}
	jsonSeen, logfmtSeen := false, false
	for i, stage := range stages {
		switch s := stage.(type) {
		case *logqlpkg.ParserStage:
			if s.Strict || s.KeepEmpty {
				return false
			}
			switch s.Type {
			case logqlpkg.ParserJSON:
				jsonSeen = true
				if s.Param != "" && !mixedJSONProjection(stages, i, orderedJSONProjectionKey(s)) {
					return false
				}
			case logqlpkg.ParserLogfmt:
				if s.Param != "" {
					return false
				}
				logfmtSeen = true
			default:
				return false
			}
		case *logqlpkg.LineFilterStage:
			switch s.Op {
			case logqlpkg.LineFilterContains, logqlpkg.LineFilterExcludes, logqlpkg.LineFilterMatchRe, logqlpkg.LineFilterExcludeRe:
			default:
				return false
			}
			if s.IP || slices.ContainsFunc(s.Or, func(a logqlpkg.LineFilterAlt) bool { return a.IP }) {
				return false
			}
		case *logqlpkg.LabelFilterStage:
			if _, ok := orderedLabelFilterExpr(s); !ok {
				return false
			}
		case *logqlpkg.DropStage, *logqlpkg.KeepStage:
		default:
			return false
		}
	}
	return jsonSeen && logfmtSeen
}

// labelFilterAfterParser reports a label filter stage after the first parser stage.
func labelFilterAfterParser(stages []logqlpkg.Stage) bool {
	parsed := false
	for _, stage := range stages {
		switch stage.(type) {
		case *logqlpkg.ParserStage:
			parsed = true
		case *logqlpkg.LabelFilterStage:
			if parsed {
				return true
			}
		}
	}
	return false
}

// The single projected key, followed by logfmt, error-label removal and
// the key's presence filter, is the explicit Drilldown form.
func mixedJSONProjection(stages []logqlpkg.Stage, i int, key string) bool {
	if key == "" || len(stages)-i != 4 {
		return false
	}
	for _, stage := range stages[:i] {
		f, ok := stage.(*logqlpkg.LabelFilterStage)
		if !ok || f.Expr == nil || strings.HasPrefix(f.Expr.Name, "__") {
			return false
		}
	}
	next, p := stages[i+1].(*logqlpkg.ParserStage)
	drop, d := stages[i+2].(*logqlpkg.DropStage)
	filter, f := stages[i+3].(*logqlpkg.LabelFilterStage)
	return p && next.Type == logqlpkg.ParserLogfmt && d && len(drop.Matchers) == 0 && len(drop.Labels) == 2 &&
		slices.Contains(drop.Labels, "__error__") && slices.Contains(drop.Labels, "__error_details__") &&
		f && filter.Expr != nil && filter.Expr.Name == key && filter.Expr.Cmp == "!=" && filter.Expr.Value == ""
}

// statsQuery is the LogQL whose translation is the base of the stats pushdown,
// of its probes and of the raw-row fetch: the fetch query, without the filters
// on detected_level before the parser (preLevelFilters), which the pushdown
// applies itself and the raw evaluator applies to the derived level
// (passesLevelFilters).
func (plan *orderedJSONMetricPlan) statsQuery() string {
	if plan.pushdownQuery != "" {
		return plan.pushdownQuery
	}
	return plan.fetchQuery
}

// withTranslatedLevelFilters returns the plan with the filters on detected_level
// before the parser left to the fetch query (the translator renders them), for
// a server that does not scan the body for the level. It is the plan itself
// when it has none.
func (plan *orderedJSONMetricPlan) withTranslatedLevelFilters() *orderedJSONMetricPlan {
	if len(plan.preLevelFilters) == 0 {
		return plan
	}
	translated := *plan
	translated.preLevelFilters, translated.pushdownQuery = nil, ""
	translated.derivesLevel, translated.pushdown = false, false
	translated.unpackFields, translated.pushdownFilters, translated.pushdownErrorFilters = nil, nil, nil
	translated.setDetectedLevel()
	translated.setStatsPushdown()
	return &translated
}

// levelRestriction is the pipes that keep, of a query on statsQuery, the rows
// a filter on detected_level before the parser can match: a row whose stored
// level fields name a level the filters accept, and every row they do not
// decide (translator.BuildStoredLevelCopyFilter). It is a superset of the rows
// that pass the filters, so a probe or a fetch that reads only these rows
// misses none of them; the raw evaluator applies the filters exactly.
func (plan *orderedJSONMetricPlan) levelRestriction() string {
	if len(plan.preLevelFilters) == 0 {
		return ""
	}
	const meta, stored = "__lr_d", "__lr_l" // scratch copies, deleted again
	return " | copy detected_level as " + meta + ", level as " + stored +
		translator.BuildStoredLevelCopyFilter(stored, meta, plan.preLevelFilters) +
		" | delete " + meta + ", " + stored
}

// acceptDerivedLevel gives a row of the raw evaluator the detected_level
// Loki's ingest set (withDerivedLevel) when the plan reads it, and reports
// whether the filters on it before the parser let the row through. A plan
// without an aggregation keeps every label of the row in its series, so a row
// of a stream that decides no level (its descriptor carries none) gets the
// value its line or metadata gives, as every Loki series does.
func (plan *orderedJSONMetricPlan) acceptDerivedLevel(base map[string]string, levels *logRowLevels, row map[string]string, desc cachedLogQueryStreamDescriptor) bool {
	if plan.derivesLevel || !plan.aggregated && base[detectedLevelLabel] == "" {
		withDerivedLevel(base, levels.stringRow(row, levels.streamLabels(row["_stream"], desc.streamLabels)), desc.streamLabels)
	}
	return plan.passesLevelFilters(base)
}

// passesLevelFilters applies the filters on detected_level before the parser
// to the labels of a row that has its derived level (withDerivedLevel).
func (plan *orderedJSONMetricPlan) passesLevelFilters(labels map[string]string) bool {
	for _, filter := range plan.preLevelFilters {
		if !filter.Matches(labels[detectedLevelLabel]) {
			return false
		}
	}
	return true
}

// levelVolumePlan completes a plan without a JSON parser. Grafana's plain and
// `| logfmt` logs volume shapes have no raw evaluator here: they compile only
// for the stats pushdown, which must group by the detected_level alias.
func (plan *orderedJSONMetricPlan) levelVolumePlan(logfmt bool, lineFilters string) (*orderedJSONMetricPlan, bool) {
	if logfmt {
		plan.parser = "logfmt"
	}
	plan.fetchQuery = plan.selector + lineFilters
	plan.setStatsPushdown()
	if plan.grouping == nil || !containsString(plan.grouping.Labels, "detected_level") || !plan.pushdown ||
		plan.parser == "" && len(plan.unpackFields) == 0 {
		// A plain plan grouped by detected_level alone is the native route's.
		return nil, false
	}
	return plan, true
}

// Grouping by guaranteed stream labels cannot observe JSON-extracted labels:
// Loki suffixes collisions with _extracted. If every possible parser error is
// subsequently dropped, parsing cannot affect this sum's value or label set.
func (plan *orderedJSONMetricPlan) canElideJSONWithDroppedErrors(matchers []logqlpkg.LabelMatcher) bool {
	if !plan.aggregated || plan.grouping == nil || plan.grouping.Without {
		return false
	}
	for _, label := range plan.grouping.Labels {
		if label == "__error__" || label == "__error_details__" {
			return false
		}
		guaranteed := false
		for _, matcher := range matchers {
			guaranteed = guaranteed || (matcher.Name == label && matcher.Op == logqlpkg.MatchEq && matcher.Value != "")
		}
		if !guaranteed {
			return false
		}
	}
	return plan.errorsDroppedAfterParser()
}

// errorsDroppedAfterParser reports whether the last parser's errors are
// dropped and every other stage is a line filter or a drop of the parser error
// labels, so each selected line contributes exactly once whether or not its
// JSON parses.
func (plan *orderedJSONMetricPlan) errorsDroppedAfterParser() bool {
	errorCleared := false
	for _, stage := range plan.stages {
		switch {
		case stage.parser:
			errorCleared = false
		case stage.line != nil:
			continue
		case stage.filter != nil || stage.keep || len(stage.match) != 0:
			return false
		default:
			for field := range stage.fields {
				if field != "__error__" && field != "__error_details__" {
					return false
				}
			}
			errorCleared = errorCleared || stage.fields["__error__"]
		}
	}
	return errorCleared
}

// orderedJSONPushdownLabelRE matches the label names the pushdown reads from
// VictoriaLogs: LogQL identifiers, which Loki's parsers also produce.
var orderedJSONPushdownLabelRE = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// orderedJSONPushdownLabelOK reports whether a grouped or filtered label can be
// read through unpack_json/unpack_logfmt. Loki's parsers sanitize keys (every
// character outside [A-Za-z0-9_] becomes an underscore, a leading digit gets
// one) and join nested JSON keys with an underscore, so a label holding an
// underscore may also come from a key spelled differently; the parse-risk
// probe (orderedJSONLabelAliasPattern) declines the pushdown for a window
// holding such a line, and a label with many underscores would need too large
// a probe. Loki's own labels, the _extracted collision suffix and the labels
// the proxy derives on the read path are never read from a parsed key.
func orderedJSONPushdownLabelOK(label string) bool {
	if base, ok := orderedJSONExtractedBase(label); ok {
		// name_extracted is the parsed value of the key name where the stream
		// has the label name, the key name_extracted otherwise; both keys are
		// read (orderedJSONExtractedKeys).
		return !strings.HasSuffix(base, "_extracted") && orderedJSONPushdownLabelOK(base) && orderedJSONPushdownLabelRE.MatchString(label) &&
			strings.Count(label, "_") <= maxOrderedJSONAliasUnderscores
	}
	return orderedJSONPushdownLabelRE.MatchString(label) && !strings.HasPrefix(label, "__") &&
		!strings.HasSuffix(label, "_extracted") && label != "service_name" && label != "detected_level" &&
		strings.Count(label, "_") <= maxOrderedJSONAliasUnderscores
}

// orderedJSONExtractedBase returns the label name when label is name_extracted,
// Loki's rename of a parsed key that shares its name with a stream label.
func orderedJSONExtractedBase(label string) (string, bool) {
	base, ok := strings.CutSuffix(label, "_extracted")
	return base, ok && base != ""
}

// orderedJSONExtractedKeys splits the labels the pushdown reads into the keys
// a plain unpack extracts (every name_extracted label contributes the key name
// and the key name_extracted) and the name_extracted labels themselves, which
// translator.ExtractedLabelPipes computes from a scratch unpack.
func orderedJSONExtractedKeys(labels []string) (keys, extracted []string) {
	for _, label := range labels {
		if base, ok := orderedJSONExtractedBase(label); ok {
			extracted = append(extracted, label)
			if !containsString(keys, base) {
				keys = append(keys, base)
			}
		}
		if !containsString(keys, label) {
			keys = append(keys, label)
		}
	}
	return keys, extracted
}

// maxOrderedJSONAliasUnderscores bounds the nested-key splits the spelling
// probe enumerates (2^n - 1 for n underscores).
const maxOrderedJSONAliasUnderscores = 6

// lokiSanitizedPartPattern renders a piece of a Loki label as the regexp of
// the raw keys sanitizeLabelKey maps to it: a letter or digit comes only from
// itself, an underscore from any other rune (class other). differ, when not
// negative, is the index of one underscore that must come from a rune other
// than an underscore, which excludes the label's own spelling.
func lokiSanitizedPartPattern(part, other string, differ int) string {
	var sb strings.Builder
	for i := 0; i < len(part); i++ {
		switch {
		case part[i] != '_':
			sb.WriteByte(part[i])
		case i == differ:
			sb.WriteString(strings.Replace(other, "[^", "[^_", 1))
		default:
			sb.WriteString(other)
		}
	}
	return sb.String()
}

// lokiKeyAliasPatterns returns regexps for every raw key other than label
// itself that Loki's sanitizeLabelKey turns into label, with other the class
// of the runes sanitized to an underscore.
func lokiKeyAliasPatterns(label, other string) []string {
	var out []string
	for i := 0; i < len(label); i++ {
		if label[i] == '_' {
			out = append(out, lokiSanitizedPartPattern(label, other, i))
		}
	}
	if len(label) > 1 && label[0] == '_' && label[1] >= '0' && label[1] <= '9' {
		out = append(out, label[1:2]+lokiSanitizedPartPattern(label[2:], other, -1))
	}
	return out
}

// jsonKeySpace is the class of the runes Loki trims around a JSON key
// (unicode.IsSpace); RE2's \s covers ASCII only.
const jsonKeySpace = `[\s\v\x{85}\p{Z}]`

// jsonKeyPattern renders the JSON text of a key matching the pattern of its
// raw name, with the spaces Loki trims.
func jsonKeyPattern(name string) string {
	return `"` + jsonKeySpace + `*(?:` + name + `)` + jsonKeySpace + `*"\s*:`
}

// orderedJSONLabelSpans returns every piece of a label between underscore
// boundaries, the label itself included. VictoriaLogs' tokenizer takes
// letters, digits and underscores as word characters, and a key Loki
// sanitizes or flattens into the label differs from it only at underscores,
// so every such key holds one of these pieces as a whole word (a leading
// "_<digit>" comes from the bare digit, which is the piece after the
// underscore).
func orderedJSONLabelSpans(label string) []string {
	bounds := []int{-1}
	for i := 0; i < len(label); i++ {
		if label[i] == '_' {
			bounds = append(bounds, i)
		}
	}
	bounds = append(bounds, len(label))
	var spans []string
	for i := 0; i < len(bounds); i++ {
		for j := i + 1; j < len(bounds); j++ {
			if span := label[bounds[i]+1 : bounds[j]]; span != "" && !containsString(spans, span) {
				spans = append(spans, span)
			}
		}
	}
	return spans
}

// logsqlWordPrefilter renders `(_msg:"w1" or _msg:"w2")`. VictoriaLogs
// answers a phrase made of word characters from its per-block token index,
// so a regexp guarded by the prefilter runs only over the lines that hold one
// of the words instead of every line of the range. Empty when there are no
// words.
func logsqlWordPrefilter(words []string) string {
	var alts []string
	for _, word := range words {
		if word != "" && !containsString(alts, "_msg:"+strconv.Quote(word)) {
			alts = append(alts, "_msg:"+strconv.Quote(word))
		}
	}
	if len(alts) == 0 {
		return ""
	}
	return "(" + strings.Join(alts, " or ") + ")"
}

// logsqlTwiceFilter renders a filter that passes every line holding two
// occurrences of the phrases: one phrase twice (seq, which finds the second
// after the first) or two of them (both present). Occurrences that a regexp
// "key ... key" matches are such, so the filter is a superset of it, answered
// from VictoriaLogs' token index and a substring search where the regexp
// would run over every line that holds one key.
//
// A dotted phrase ends in a word that is a phrase of its own (log.level, level):
// the pair of the two is left out, because the one occurrence of log.level
// already holds the word level and the pair would admit every line with that
// single key, while a line with both keys holds the word twice and passes seq.
func logsqlTwiceFilter(phrases []string) string {
	var alts []string
	for i, a := range phrases {
		quoted := strconv.Quote(a)
		alts = append(alts, "_msg:seq("+quoted+","+quoted+")")
		var rest []string
		for _, b := range phrases[i+1:] {
			if strings.HasSuffix(a, "."+b) || strings.HasSuffix(b, "."+a) {
				continue
			}
			rest = append(rest, "_msg:"+strconv.Quote(b))
		}
		if len(rest) > 0 {
			alts = append(alts, "(_msg:"+quoted+" ("+strings.Join(rest, " or ")+"))")
		}
	}
	return "(" + strings.Join(alts, " or ") + ")"
}

// orderedJSONSpellingPrefilter renders the filters every line holding a key
// Loki reads into one of the labels from another spelling passes. Such a key
// differs from the label only where the label has underscores (a sanitized
// rune, a nesting boundary, spaces or a blank key around a piece), so the
// key, or the parent key of a nesting, starts with the label's first piece,
// and the word VictoriaLogs' tokenizer cuts there starts with it too,
// whatever follows (an ASCII separator ends the word; an underscore or a
// non-ASCII letter or digit, which Loki also sanitizes, continues it):
// `_msg:"service"*`, a prefix filter VictoriaLogs answers from its token
// index. A label starting with an underscore comes from a key starting with
// a digit (Loki prefixes it) or a rune it sanitizes; a non-ASCII one leaves
// no ASCII prefix to index, so such labels also admit a key starting with a
// non-ASCII rune by regexp. Empty when no label holds an underscore.
func orderedJSONSpellingPrefilter(labels []string) string {
	var alternatives []string
	for _, label := range labels {
		if !strings.Contains(label, "_") {
			continue
		}
		first := strings.TrimLeft(label, "_")
		if i := strings.IndexByte(first, '_'); i >= 0 {
			first = first[:i]
		}
		if first == "" {
			continue
		}
		alternative := "_msg:" + strconv.Quote(first) + "*"
		if label[0] == '_' {
			alternative = "(" + alternative + " or _msg:~" + strconv.Quote(`"`+jsonKeySpace+`*[^\x00-\x7F]`) + ")"
		}
		if !containsString(alternatives, alternative) {
			alternatives = append(alternatives, alternative)
		}
	}
	if len(alternatives) == 0 {
		return ""
	}
	if len(alternatives) == 1 {
		return alternatives[0]
	}
	return "(" + strings.Join(alternatives, " or ") + ")"
}

// orderedJSONKeyAliasPattern returns a regexp matching JSON text in which a
// key is spelled in a way Loki's parser reads differently from unpack_json
// while yielding one of the labels, or a piece of one that nested keys join
// into it: a rune other than an underscore where the piece has one
// (sanitizeLabelKey), spaces around the key (Loki trims them) or a blank key
// (Loki skips it without a separator). Every alternative is a flat pattern
// VictoriaLogs prepares in microseconds, unlike a balanced-brace pattern
// that cost it a third of a second per query. Empty when no label holds an
// underscore.
func orderedJSONKeyAliasPattern(labels []string) string {
	const other = jsonSanitizedRune
	var alternatives []string
	underscored := false
	for _, label := range labels {
		if !strings.Contains(label, "_") {
			continue
		}
		underscored = true
		var spelled, exact []string
		for _, span := range orderedJSONLabelSpans(label) {
			spelled = append(spelled, lokiKeyAliasPatterns(span, other)...)
			exact = append(exact, regexp.QuoteMeta(span))
		}
		if len(spelled) > 0 {
			alternatives = append(alternatives, jsonKeyPattern(strings.Join(spelled, "|")))
		}
		pieces := "(?:" + strings.Join(exact, "|") + ")"
		alternatives = append(alternatives, `"(?:`+jsonKeySpace+`+`+pieces+jsonKeySpace+`*|`+pieces+jsonKeySpace+`+)"\s*:`)
	}
	if !underscored {
		return ""
	}
	alternatives = append(alternatives, `"`+jsonKeySpace+`*"\s*:`)
	return "(?:" + strings.Join(alternatives, "|") + ")"
}

// jsonSanitizedRune is the class of the runes Loki's sanitizeLabelKey turns
// into an underscore in a JSON key. A quote is in the class: an escaped quote
// inside a key (a\"b) is two runes Loki sanitizes to two underscores.
const jsonSanitizedRune = `[^A-Za-z0-9]`

// jsonKeySpaceNonASCII is the class of the runes of jsonKeySpace outside
// ASCII (U+0085 and the separators of \p{Z}), spelled out so that a filter
// on them is a plain class VictoriaLogs runs in one pass instead of decoding
// every rune against the Unicode tables; TestJSONKeySpaceNonASCIIClass keeps
// it equal to jsonKeySpace.
const jsonKeySpaceNonASCII = `[\x{85}\x{A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}]`

// jsonKeyGate renders the text after the opening quote of a JSON key
// matching the raw name pattern, followed by rest: every match of
// jsonKeyPattern(name)+rest holds one. With a literal name it is led by that
// literal, which VictoriaLogs finds with a substring search before it runs
// the rest of the regexp (lib/regexutil.Regex); jsonKeyPattern is led by the
// quote, after which VictoriaLogs runs the regexp at every quote of a line,
// four to forty times the cost of the gate on a line that lacks the key.
func jsonKeyGate(name, rest string) string {
	return name + jsonKeySpace + `*"\s*:` + rest
}

// orderedJSONKeyAliasGates renders filters every match of
// orderedJSONKeyAliasPattern(labels) passes, alternative by alternative: a
// sanitized spelling holds its pattern (led by the literal piece before the
// rune it sanitizes); spaces after a piece hold the piece and the space
// before the closing quote; spaces before a piece, and a blank key with
// spaces, hold a quote and a space (an ASCII space after a quote, or a
// non-ASCII space anywhere); a blank key without spaces holds two quotes.
// Each is a substring search or a short regexp on a line lacking them.
// Empty when no label holds an underscore.
func orderedJSONKeyAliasGates(labels []string) string {
	var gates []string
	add := func(re string) {
		if gate := "_msg:~" + strconv.Quote(re); !containsString(gates, gate) {
			gates = append(gates, gate)
		}
	}
	for _, label := range labels {
		if !strings.Contains(label, "_") {
			continue
		}
		for _, span := range orderedJSONLabelSpans(label) {
			for _, spelled := range lokiKeyAliasPatterns(span, jsonSanitizedRune) {
				add(spelled)
			}
			add(regexp.QuoteMeta(span) + jsonKeySpace + `+"`)
		}
	}
	if len(gates) == 0 {
		return ""
	}
	add(`"[\t-\r ]`)
	add(jsonKeySpaceNonASCII)
	add(`""`)
	return "(" + strings.Join(gates, " or ") + ")"
}

// orderedJSONNestedGate renders a filter every match of a loose regexp of
// orderedJSONNestedSplits passes: the first key of the nesting, under one of
// its spellings firsts, led by its literal and opening an object
// (jsonKeyGate).
func orderedJSONNestedGate(firsts []string) string {
	gates := make([]string, len(firsts))
	for i, first := range firsts {
		gates[i] = "_msg:~" + strconv.Quote(jsonKeyGate(regexp.QuoteMeta(first), `\s*\{`))
	}
	return "(" + strings.Join(gates, " or ") + ")"
}

// gatedRiskExists runs a probe whose gated query (query(true)) finds the same
// lines as the ungated one (query(false)) with less work per line. A gated
// query too long for VictoriaLogs' default -search.maxQueryLen, or refused as
// too long (an operator may have lowered it), gives way to the ungated one,
// the probe as sent before the gates: the same verdict.
func (p *Proxy) gatedRiskExists(ctx context.Context, query func(gated bool) string, start, end time.Time) (bool, error) {
	if gated := query(true); len(gated)+len(riskRestriction(ctx)) <= vlDefaultMaxQueryLen {
		risky, err := p.statsPushdownRiskExists(ctx, gated, start, end)
		var tooLong *queryTooLongError
		if !errors.As(err, &tooLong) {
			return risky, err
		}
		if ungated := query(false); ungated != gated {
			return p.statsPushdownRiskExists(ctx, ungated, start, end)
		}
		return risky, err
	}
	return p.statsPushdownRiskExists(ctx, query(false), start, end)
}

// orderedJSONNestedSplits returns, for the labels holding underscores, every
// split of a label at its underscores into nested object keys (a blank key
// is skipped by Loki, so splits with one are left out): the name unpack_json
// gives the nested value (the keys joined with a dot; a first key "_<digit>"
// also as the bare digit, which Loki prefixes) and a loose regexp locating
// the keys in order, which every line holding the nesting matches.
func orderedJSONNestedSplits(labels []string) (dotted, loose []string) {
	dotted, loose, _ = orderedJSONNestedSplitsFirsts(labels)
	return dotted, loose
}

// orderedJSONNestedSplitsFirsts is orderedJSONNestedSplits with the spellings
// of the first key of each loose regexp.
func orderedJSONNestedSplitsFirsts(labels []string) (dotted, loose []string, firstKeys [][]string) {
	for _, label := range labels {
		var separators []int
		for i := 0; i < len(label); i++ {
			if label[i] == '_' {
				separators = append(separators, i)
			}
		}
		for mask := 1; mask < 1<<len(separators); mask++ {
			var parts []string
			last := 0
			for bit, at := range separators {
				if mask&(1<<bit) != 0 {
					parts = append(parts, label[last:at])
					last = at + 1
				}
			}
			parts = append(parts, label[last:])
			if slices.Contains(parts, "") {
				continue
			}
			firsts := []string{parts[0]}
			if len(parts[0]) > 1 && parts[0][0] == '_' && parts[0][1] >= '0' && parts[0][1] <= '9' {
				firsts = append(firsts, parts[0][1:])
			}
			quotedFirsts := make([]string, len(firsts))
			for i, first := range firsts {
				quotedFirsts[i] = regexp.QuoteMeta(first)
				if name := strings.Join(append([]string{first}, parts[1:]...), "."); !containsString(dotted, name) {
					dotted = append(dotted, name)
				}
			}
			pattern := jsonKeyPattern(strings.Join(quotedFirsts, "|"))
			for _, part := range parts[1:] {
				pattern += `\s*\{(?s:.*)` + jsonKeyPattern(regexp.QuoteMeta(part))
			}
			loose = append(loose, pattern)
			firstKeys = append(firstKeys, firsts)
		}
	}
	return dotted, loose, firstKeys
}

// logfmtKeyAliasPattern is the key-spelling probe for logfmt lines, where a
// key ends at whitespace or an equals sign and nesting does not exist.
func logfmtKeyAliasPattern(labels []string) string {
	var aliases []string
	for _, label := range labels {
		aliases = append(aliases, lokiKeyAliasPatterns(label, `[^A-Za-z0-9="\s]`)...)
	}
	if len(aliases) == 0 {
		return ""
	}
	return `(?:^|\s)(?:` + strings.Join(aliases, "|") + `)=`
}

// setStatsPushdown enables VictoriaLogs stats buckets for summed log metrics
// in which every selected line counts once and only the grouped and filtered
// labels depend on the JSON body: the pipeline drops parser errors, or a
// label filter rejects every line whose parser failed (pushdownLabelFilters).
// Loki suffixes a parsed key that collides with a stream label or structured
// metadata with _extracted, which unpack_json keep_original_fields reproduces
// by keeping stored values. detected_level is structured metadata Loki sets
// at ingest, so JSON never yields it: a JSON plan grouped by it gets Loki's
// value from the same VictoriaLogs pipes as the native metric path
// (translator.BuildDetectedLevelChain), guarded by the detectedLevel*Risk
// probes for the lines those pipes read differently, which the raw evaluator
// then answers. An ungrouped sum unpacks only its filter keys; without any it
// is served natively (withoutJSON).
func (plan *orderedJSONMetricPlan) setStatsPushdown() {
	if plan.mixedParsers {
		return
	}
	if !plan.aggregated || (plan.grouping != nil && plan.grouping.Without) {
		return
	}
	filters, errorFilters, split, ok := plan.pushdownLabelFilters()
	if !ok {
		return
	}
	validOnly := split != jsonSplitNone
	if split == jsonSplitErrors {
		// Only detected_level, which no parser yields (Loki's ingest gives every
		// line the structured metadata, so a body key of that name becomes
		// detected_level_extracted): every line keeps its stored level whatever
		// the parser makes of it. A strict plan groups like a valid one: while
		// no line fails Loki's parser (the unparsed-line probe and the row
		// evaluator answer Loki's error otherwise) it counts the same lines.
		if len(filters) > 0 || plan.grouping != nil && slices.ContainsFunc(plan.grouping.Labels, func(label string) bool { return label != detectedLevelLabel }) {
			return
		}
	}
	var fields []string
	groupServiceName := false
	for _, filter := range filters {
		if validOnly && strings.HasPrefix(filter.Field, "_") {
			return
		}
	}
	if plan.grouping != nil {
		for _, label := range plan.grouping.Labels {
			if validOnly && strings.HasPrefix(label, "_") {
				// _msg, _time, _stream: the split blanks the grouped fields of
				// the lines it reads as raw rows, which these must not suffer.
				return
			}
			if label == "service_name" && validOnly {
				groupServiceName = true
				continue
			}
			if label == "detected_level" {
				// Computed by VictoriaLogs from the whole row
				// (translator.BuildDetectedLevelChain), not from one key.
				continue
			}
			if !orderedJSONPushdownLabelOK(label) || plan.parser == "" && strings.HasSuffix(label, "_extracted") {
				return
			}
			if !containsString(fields, label) {
				fields = append(fields, label)
			}
		}
	}
	if len(fields) == 0 && len(filters) == 0 && !plan.derivesLevel && !validOnly {
		return
	}
	plan.pushdown = true
	plan.validOnly = validOnly
	plan.split = split
	plan.groupServiceName = groupServiceName
	plan.unpackFields = fields
	plan.pushdownFilters = filters
	plan.pushdownErrorFilters = errorFilters
}

// pushdownLabelFilters reports whether the pipeline fits the stats pushdown
// and returns its label filters. Every stage other than the single parser
// must be a line filter, a drop of the error labels or a string label filter
// (=, !=, =~, !~) on a key after the parser. A filter only removes lines, so
// every remaining line still counts once, and a label missing from a line
// compares as the empty string on both sides. Loki rejects a metric whose
// sample carries __error__, so the last parser's errors must be dropped,
// unless a filter rejects the empty value: a line whose parser failed has no
// value for the key and never passes it. The keys of such filters are
// returned as errorFilters, because a line may still pass one when Loki
// extracted the key before the syntax error (the partial-parse probe) or the
// key is a stored label of the line (the stored-field probe).
//
// A JSON parser followed by `__error__=""` (with no drop of the error label in
// between) keeps only the lines the parser accepts (jsonSplitValid), and such
// a plan needs neither dropped errors nor error filters. A split plan may
// group by detected_level (the stored level fields decide it, see
// orderedJSONStatsBucketsWithReason) but not filter on it: the filter would have
// to run on the stored fields for the counted lines and on the derived level
// for the lines read as raw rows, so that plan stays with the row evaluator.
// A JSON parser followed by `__error__!=""` as its last label stage counts the
// lines it rejects (jsonSplitErrors), and a JSON parser whose errors reach the
// aggregation (failsOnUnparsedLine) is answered by the same split while no line
// fails it (jsonSplitStrict); setStatsPushdown keeps both to plans grouped by
// detected_level alone.
func (plan *orderedJSONMetricPlan) pushdownLabelFilters() (filters []translator.DropCondition, errorFilters []string, split jsonSplitMode, ok bool) {
	parsed, errorCleared := false, false
	// A filter on detected_level before the parser holds the value it holds
	// after it (the parser cannot set it), so it is rendered like one after
	// the parser; any other filter before the parser is the fetch query's.
	for _, filter := range plan.preLevelFilters {
		if filter.Op != "!=" || filter.Value != "" {
			filters = append(filters, filter)
		}
	}
	kept := false
	for _, stage := range plan.stages {
		if (split == jsonSplitErrors || kept) && stage.line == nil {
			// Only line filters may follow the error filter or a keep.
			return nil, nil, jsonSplitNone, false
		}
		switch {
		case stage.parser:
			if parsed {
				return nil, nil, jsonSplitNone, false
			}
			parsed, errorCleared = true, false
		case stage.line != nil:
			continue
		case isErrorPresenceFilter(stage.filter):
			if split, ok = plan.errorFilterSplit(stage.filter, parsed, errorCleared, split); !ok {
				return nil, nil, jsonSplitNone, false
			}
		case stage.filter != nil:
			if !plan.addPushdownFilter(stage.filter, parsed, &filters, &errorFilters) {
				return nil, nil, jsonSplitNone, false
			}
		case stage.keep && plan.keepLeavesGrouping(stage):
			kept = true
		case stage.keep || len(stage.match) != 0:
			return nil, nil, jsonSplitNone, false
		default:
			for field := range stage.fields {
				if field != "__error__" && field != "__error_details__" {
					return nil, nil, jsonSplitNone, false
				}
			}
			errorCleared = errorCleared || stage.fields["__error__"]
		}
	}
	if split != jsonSplitNone && filtersOnLevel(filters) {
		return nil, nil, jsonSplitNone, false
	}
	if errorCleared || split != jsonSplitNone {
		return filters, nil, split, true
	}
	if len(filters) == 0 && len(errorFilters) == 0 && plan.failsOnUnparsedLine() {
		return nil, nil, jsonSplitStrict, true
	}
	return filters, errorFilters, jsonSplitNone, len(errorFilters) > 0
}

// keepLeavesGrouping reports whether a keep stage (with no matcher) changes
// nothing the plan answers: the plan sums its range samples (count_over_time,
// rate and bytes_* add up per series) into groups of labels the keep names, so
// the series a keep folds together add up into the same groups they would
// without it. Keep never removes the error labels, so the parser errors reach
// the aggregation as they do without it.
func (plan *orderedJSONMetricPlan) keepLeavesGrouping(stage orderedJSONStage) bool {
	if len(stage.match) != 0 || !plan.aggregated || plan.grouping != nil && plan.grouping.Without {
		return false
	}
	if plan.grouping != nil {
		for _, label := range plan.grouping.Labels {
			if !stage.fields[label] {
				return false
			}
		}
	}
	return true
}

// addPushdownFilter adds a string label filter stage to the pushdown's filters,
// and to the error filters when it rejects the empty value; false when the
// stats pushdown cannot apply it.
//
// Loki's detected_level is on every line, parsed or not: a filter on it
// compares the derived value (it never rejects an unparsed line, so it cannot
// stand for the error drop) and `!= ""` always holds.
func (plan *orderedJSONMetricPlan) addPushdownFilter(filter *translator.DropCondition, parsed bool, filters *[]translator.DropCondition, errorFilters *[]string) bool {
	level := filter.Field == detectedLevelLabel && plan.derivesLevel
	if !parsed || !level && !plan.pushdownFilterLabelOK(filter.Field) {
		return false
	}
	if level {
		if filter.Op != "!=" || filter.Value != "" {
			*filters = append(*filters, *filter)
		}
		return true
	}
	*filters = append(*filters, *filter)
	if !filter.Matches("") && !containsString(*errorFilters, filter.Field) {
		*errorFilters = append(*errorFilters, filter.Field)
	}
	return true
}

// isErrorPresenceFilter reports a `__error__=""` or `__error__!=""` stage.
func isErrorPresenceFilter(filter *translator.DropCondition) bool {
	return filter != nil && filter.Field == "__error__" && (filter.Op == "=" || filter.Op == "!=") && filter.Value == ""
}

// errorFilterSplit applies a `__error__=""` or `__error__!=""` stage to the
// split mode of pushdownLabelFilters: after the JSON parser, `__error__=""`
// keeps the lines it accepts (passing every line after a drop of __error__)
// and `__error__!=""` the ones it rejects, which a drop before it removes all
// of. ok is false when the stage does not fit the pushdown.
func (plan *orderedJSONMetricPlan) errorFilterSplit(filter *translator.DropCondition, parsed, errorCleared bool, split jsonSplitMode) (jsonSplitMode, bool) {
	if !parsed || plan.parser != "json" {
		return split, false
	}
	if filter.Op == "=" {
		if !errorCleared {
			split = jsonSplitValid
		}
		return split, true
	}
	if errorCleared || split != jsonSplitNone {
		return split, false
	}
	return jsonSplitErrors, true
}

// pushdownFilterLabelOK reports whether the stats pushdown can filter on a
// parsed label.
func (plan *orderedJSONMetricPlan) pushdownFilterLabelOK(label string) bool {
	return orderedJSONPushdownLabelOK(label) && (plan.parser != "" || !strings.HasSuffix(label, "_extracted"))
}

// filtersOnLevel reports a filter on detected_level among filters.
func filtersOnLevel(filters []translator.DropCondition) bool {
	for _, filter := range filters {
		if filter.Field == detectedLevelLabel {
			return true
		}
	}
	return false
}

// logsQLLabelFilter renders a Loki string label filter as a LogsQL filter pipe
// with the same semantics: exact comparison, the regexp Loki's label filter
// matches (translator.LabelFilterRegexpFieldFilter) and the address filter of an
// ip() comparison (translator.DropCondition.IPFilter).
func logsQLLabelFilter(filter translator.DropCondition) string {
	return " | filter " + logsQLLabelCondition(filter)
}

// logsQLLabelCondition is the condition of logsQLLabelFilter.
func logsQLLabelCondition(filter translator.DropCondition) string {
	field := quoteLogsQLIdent(filter.Field)
	if ipFilter, ok := filter.IPFilter(field); ok {
		return ipFilter
	}
	switch filter.Op {
	case "=":
		return field + ":=" + logsql.QuoteValue(filter.Value)
	case "!=":
		return "-" + field + ":=" + logsql.QuoteValue(filter.Value)
	default:
		return translator.LabelFilterRegexpFieldFilter(field, filter.Value, filter.Op == "!~")
	}
}

// levelChainFilter is the filter on detected_level after the chain. A row the
// witness flagged (levelWitnessPipes: the pruned chain may have misread it)
// passes it, so that the flag reaches the stats and the request is sent again
// with the full chain; without a witness nothing is flagged.
func levelChainFilter(filter translator.DropCondition) string {
	return " | filter (" + logsQLLabelCondition(filter) + " OR " + levelWitnessField + `:="1")`
}

// setDetectedLevel records whether the plan reads detected_level (see
// derivesLevel).
func (plan *orderedJSONMetricPlan) setDetectedLevel() {
	// A mixed parser sees a body key named detected_level under its collision
	// suffix. A grouping or filter using that suffix needs the original level
	// in the base labels before either parser can run.
	readsLevel := func(label string) bool {
		return label == detectedLevelLabel || plan.mixedParsers && label == detectedLevelLabel+extractedSuffix
	}
	if plan.aggregated && plan.grouping != nil && slices.ContainsFunc(plan.grouping.Labels, readsLevel) != plan.grouping.Without {
		plan.derivesLevel = true
	}
	plan.derivesLevel = plan.derivesLevel || len(plan.preLevelFilters) > 0
	for _, stage := range plan.stages {
		if stage.filter != nil && readsLevel(stage.filter.Field) {
			plan.derivesLevel = true
		}
	}
}

// withDerivedLevel gives a row the structured metadata Loki's ingest set
// before any parser runs: detected_level, which no parser yields. A body key
// of that name is therefore renamed detected_level_extracted, as Loki does,
// and a stream label detected_level keeps its stored value, the derived one
// then living under detected_level_extracted (detectedLevelName). The value is
// the one the log lines carry (deriveRowLevel): one derivation for every route.
func withDerivedLevel(base map[string]string, level detectedLevel, stream map[string]string) {
	base[detectedLevelName(stream)] = level.String()
}

// errLevelNotStored reports that a window holds rows whose detected_level no
// stored detected_level or level field decides, so the pipes of the chain must
// compute it.
var errLevelNotStored = errors.New("rows without a stored level")

// orderedJSONStatsBucketsWithReason serves an eligible plan (setStatsPushdown)
// from stats_query_range buckets on the anchored sliding grid instead of raw
// rows. An instant query (instant, start == end) asks for the one bucket
// (t-window, t] and answers a vector. served is false when the raw evaluator
// must answer: no bucket grid, a possible series-limit overflow (plain
// pushdowns), a line a probe found to be read differently by the two parsers
// (parseDisagreement), and for a split plan (validOnly) a stats read past the
// memory guard of twice the series limit in groups, a stats response too large
// to read, or a Drilldown request. A validOnly plan counts the lines
// VictoriaLogs vouches for in the same scan that counts the other brace-opened
// lines per bucket, and reads only those as raw rows; Loki's series limit
// applies to its merged answer only.
//
// A `| json | __error__=""` split grouped by detected_level asks for the
// stored fields alone and never for the chain: it is served only when the
// stored level fields decide the level of every counted line exactly as
// Loki's ingest does (storedLevelSeries). A window with a counted line they do
// not decide, a read past the group guard, or a response too large to read
// leaves the query to the row evaluator, which derives the level of every line
// itself; so do the lines read as raw rows. The strict and error-count splits
// (jsonSplitStrict, jsonSplitErrors), whose row evaluator reads every selected
// line, ask the chain next, its guard probes restricted to the lines they
// count (jsonSplitRiskRestriction).
//
// A plan reading detected_level first asks for the stored fields alone: the
// buckets are grouped by the stored detected_level and level fields, and the
// level of each is Loki's value for every row they decide (the first
// non-empty of the two, a known spelling in its canonical form). That is
// main's plan, with no pipe and no guard probe per row. A bucket without a
// stored level, or with a stored detected_level (a stream label keeps its
// spelling, translator.BuildDetectedLevelChain), is a row only the chain and
// its guards read exactly: the query is asked again with them.
func (p *Proxy) orderedJSONStatsBucketsWithReason(ctx context.Context, plan *orderedJSONMetricPlan, start, end time.Time, step time.Duration, instant bool) (body []byte, served bool, parseDisagreement bool, err error) {
	if !instant {
		if body, served, err := p.orderedMixedJSONStatsRange(ctx, plan, start, end, step); served || err != nil {
			return body, served, false, err
		}
	}
	if !plan.pushdown || p.labelTranslator == nil {
		return nil, false, false, nil
	}
	if plan.mixedParsers && (len(p.labelTranslator.vlToLoki) != 0 || p.jsonLineKeysActive()) {
		// Custom label mappings can change the grouping source. The
		// foreign-level guard must inspect every selected row, including
		// the placeholders excluded by JSON line-key parse-risk probes.
		return nil, false, false, nil
	}
	if class, ok := p.logfmtFilterClassFor(ctx, plan, instant); ok && p.detectedLevelBodyScan {
		plan = plan.withLogfmtGuard(class)
	}
	if plan.validOnly && (instant || requestKeepsPartialSeries(ctx) && plan.split == jsonSplitValid) {
		// A Drilldown request keeps the busiest series of an over-limit answer
		// instead of failing, which the split's merged answer does not rank,
		// and an instant query has no bucket grid to add the raw lines to
		// (buildStatsInstantVector reads the one bucket): both take the row
		// evaluator, as they did before the split. A split grouped by
		// detected_level alone ranks its merged answer once the raw rows are
		// in (finishOrderedJSONStats).
		return nil, false, false, nil
	}
	if plan.derivesLevel && !p.detectedLevelBodyScan {
		// VictoriaLogs pipes always read the line; without the body scan only
		// the stored fields decide, which the raw evaluator derives. A plan
		// that reads the level only in a filter before the parser keeps the
		// translator's rendering of that filter, as it did before the pushdown
		// read the level itself.
		if plan = plan.withTranslatedLevelFilters(); plan.derivesLevel || !plan.pushdown {
			return nil, false, false, nil
		}
	}
	if plan.derivesLevel {
		body, served, parseDisagreement, err = p.orderedJSONStatsBuckets(ctx, plan, start, end, step, true, instant)
		if (plan.split == jsonSplitValid || plan.mixedParsers) && (errors.Is(err, errLevelNotStored) || errors.Is(err, errStatsGroupGuard)) {
			return nil, false, false, nil
		}
		if !errors.Is(err, errLevelNotStored) && !errors.Is(err, errStatsGroupGuard) {
			return body, served, parseDisagreement, err
		}
		// A nested-name guard race whose raw rows failed: the next attempt reuses their error (nestedValueGuardRetry).
		ctx = withNestedValueGuardRawErr(ctx, err)
	}
	return p.orderedJSONStatsBuckets(ctx, plan, start, end, step, false, instant)
}

// logfmtLegacyProbeGrace is the longest the full parse-risk probe of the logfmt filter class runs: a probe it ends
// gives no verdict, and the class counts the rows itself.
const logfmtLegacyProbeGrace = 150 * time.Millisecond

// logfmtShortWindow is the longest window whose stats start at once, beside the full parse-risk probe.
const logfmtShortWindow = 2 * time.Hour

// logfmtLegacyProbeHead is how long a long window's probe runs alone before its stats start.
const logfmtLegacyProbeHead = 10 * time.Millisecond

// logfmtLegacyProbeHeadFor is how long the full parse-risk probe runs alone before the stats start. A short window's
// stats are cheap, so they start at once. A long window's stats are the heavy call, so they wait logfmtLegacyProbeHead
// for the probe: a window whose first lines already read differently is found within it and never pays for them.
// The probe then races the stats (logfmtLegacyProbe.waitBeside): stats that answer first leave it undecided, so a
// clean window waits for no probe slower than its stats, which a whole-window grace wait before the stats did (150
// ms on every request of a large window).
func logfmtLegacyProbeHeadFor(window time.Duration) time.Duration {
	if window <= logfmtShortWindow {
		return 0
	}
	return logfmtLegacyProbeHead
}

// orderedJSONRiskResult is the verdict of one check that runs beside the
// stats of orderedJSONStatsBuckets.
type orderedJSONRiskResult struct {
	risky bool
	err   error
}

// startOrderedJSONSideChecks starts the checks that run beside the stats of
// orderedJSONStatsBuckets and beside its parse-risk probe: the foreign stored
// level field check, the Loki reject hazard check and the strict split's
// unparsed-line check. A check the plan does not need answers at once with no
// risk. Each check runs on running and stops with ctx.
func (p *Proxy) startOrderedJSONSideChecks(ctx context.Context, running *sync.WaitGroup, plan *orderedJSONMetricPlan, storedLevel bool, probeBase string, windowStart, start, end time.Time, step time.Duration) (foreignDone, hazardDone, unparsedDone chan orderedJSONRiskResult) {
	// A split plan's stored level is only Loki's when no other stored level
	// field can outrank it (storedLevelForeignFieldRisk).
	foreignDone = make(chan orderedJSONRiskResult, 1)
	if (plan.validOnly || plan.mixedParsers) && storedLevel {
		running.Go(func() {
			foreign, err := p.storedLevelForeignFieldRisk(ctx, probeBase, windowStart, end)
			foreignDone <- orderedJSONRiskResult{foreign, err}
		})
	} else {
		foreignDone <- orderedJSONRiskResult{}
	}
	hazardDone = make(chan orderedJSONRiskResult, 1)
	if plan.validOnly {
		running.Go(func() {
			hazard, err := p.jsonLokiRejectHazardRisk(ctx, probeBase, windowStart, end)
			hazardDone <- orderedJSONRiskResult{hazard, err}
		})
	} else {
		hazardDone <- orderedJSONRiskResult{}
	}
	// A strict split answers only while no evaluated line fails Loki's parser
	// for not opening with a brace; such a line leaves the query to the row
	// evaluator, which answers Loki's error for it.
	unparsedDone = make(chan orderedJSONRiskResult, 1)
	if plan.split == jsonSplitStrict {
		running.Go(func() {
			unparsed, err := p.jsonUnparsedLineRisk(ctx, probeBase, start, end, step, plan.window)
			unparsedDone <- orderedJSONRiskResult{unparsed, err}
		})
	} else {
		unparsedDone <- orderedJSONRiskResult{}
	}
	return foreignDone, hazardDone, unparsedDone
}

// orderedJSONLevelNeedsChain reports whether a stored-level attempt cannot read detected_level from the stored fields
// for this base or for its stats query: the attempt then returns errLevelNotStored and the chain computes the level.
func (p *Proxy) orderedJSONLevelNeedsChain(ctx context.Context, storedLevel bool, base, query string) bool {
	return storedLevel && (p.levelNeedsChain(ctx, base) || p.levelNeedsChain(ctx, base+levelShapeSeparator+query))
}

// orderedJSONStatsBuckets is one attempt of orderedJSONStatsBucketsWithReason:
// storedLevel reads detected_level from the stored fields (and returns
// errLevelNotStored when they do not decide every row), otherwise the chain
// computes it.
func (p *Proxy) orderedJSONStatsBuckets(ctx context.Context, plan *orderedJSONMetricPlan, start, end time.Time, step time.Duration, storedLevel, instant bool) (body []byte, served bool, parseDisagreement bool, err error) {
	base, err := p.translateQueryWithContext(ctx, plan.statsQuery())
	if err != nil {
		return nil, false, false, err
	}
	a := p.withStoredSpellingCopies(ctx, base, plan.pushdownFilters, start.Add(-plan.window), end, func(ctx context.Context, copies string) orderedStatsAnswer {
		body, served, parseDisagreement, err := p.orderedJSONStatsBucketsWith(ctx, plan, base, copies, start, end, step, storedLevel, instant)
		return orderedStatsAnswer{body, served, parseDisagreement, err}
	})
	return a.body, a.served, a.parseDisagreement, a.err
}

// orderedJSONStatsBucketsWith is orderedJSONStatsBuckets over the translated base with the stored spelling copies
// (withStoredSpellingCopies; ctx is marked when copies is not empty).
func (p *Proxy) orderedJSONStatsBucketsWith(ctx context.Context, plan *orderedJSONMetricPlan, base, copies string, start, end time.Time, step time.Duration, storedLevel, instant bool) (body []byte, served bool, parseDisagreement bool, err error) {
	unpack := plan.unpackKeys()
	// A name_extracted label is computed after the plain unpack from a scratch
	// unpack of the key name (translator.ExtractedLabelPipes); the plain unpack
	// and the parse-risk probes read both keys, the probes with the stored
	// value of name ignored because the scratch unpack reads the body anyway.
	plain, allKeys, extracted, extractedKeys := splitPushdownKeys(unpack)
	stored := p.storedPushdownFields(p.labelsFor(ctx), allKeys)
	if instant {
		// One evaluation time: the single bucket (start-window, start].
		step = plan.window
	}
	bucket, ok := slidingStatsBucket(step, plan.window)
	if !ok {
		return nil, false, false, nil
	}
	windowStart := start.Add(-plan.window)
	statsCtx, cancelStats := context.WithCancel(ctx)
	defer cancelStats()
	pipes := p.orderedJSONStatsPipeline(plan, base, storedLevel, allKeys, extracted, stored, nil, copies)
	if pipes.shared != nil {
		statsCtx = withLevelSharedUnpack(statsCtx, pipes.shared)
	}
	// Windows shorter than the step are disjoint, and Loki never evaluates the
	// lines between them (it skips every sample at or before the window start;
	// registry semantics/stddev-stdvar-over-time-range-window): neither their counts
	// nor a line its parser rejects there reach the answer. The stats, the
	// probes and the raw rows then read only the lines inside a window
	// (windowPhaseFilter), and a bucket per step, (t-step, t], holds exactly the
	// window (t-window, t], relabelled onto the window it holds, as on the
	// sliding route. The probes key their verdicts on the filtered base, so a
	// window found clean of window lines is no verdict for a narrower step.
	fetchStart, sampleShift, probeBase := windowStart, time.Duration(0), base
	phased := !instant && plan.window < step
	if phased {
		bucket, fetchStart, sampleShift = step, start.Add(-step), step-plan.window
		probeBase = withWindowPhaseFilter(statsCtx, base, start, step, plan.window)
		if plan.storedJSONErrorPossible() {
			ctx = context.WithValue(ctx, phasedJSONProbe{}, p.storedFilterRestriction(plan, stored))
		}
	}
	probeBase += copies
	groupBy, lokiGroupBy, bytesMetric, statsAggFunc, query := pipes.groupBy, pipes.lokiGroupBy, pipes.bytesMetric, pipes.aggFunc, pipes.query
	p.probeUnstoredLevel(ctx, plan, storedLevel, base, query, windowStart, end)
	if p.orderedJSONLevelNeedsChain(ctx, storedLevel, base, query) {
		return nil, false, false, errLevelNotStored
	}
	if p.strictUnparsedLineKnown(ctx, plan, probeBase, start, end, step) {
		return nil, false, false, nil
	}
	// The parse-risk check and the bucket query run concurrently; the buckets
	// are discarded when the check finds a line the parsers read differently.
	// Every return cancels the checks and the stats and waits for them, so no
	// VictoriaLogs call this attempt started outlives it.
	riskCtx, cancelRisk := context.WithCancel(ctx)
	var running sync.WaitGroup
	defer func() {
		cancelRisk()
		cancelStats()
		running.Wait()
	}()
	riskDone := make(chan orderedJSONRiskResult, 1)
	running.Go(func() {
		// A line no filter on detected_level can let through is none the probes need to read.
		risky, err := p.pushdownParseRisk(riskCtx, plan, probeBase+plan.levelRestriction(), plain, extracted, extractedKeys, stored, storedLevel, windowStart, end, nil)
		riskDone <- orderedJSONRiskResult{risky, err}
	})
	foreignDone, hazardDone, unparsedDone := p.startOrderedJSONSideChecks(riskCtx, &running, plan, storedLevel, probeBase, windowStart, start, end, step)
	runStats := func(ctx context.Context, hazard bool, query string) orderedJSONStatsResult {
		q, agg, aux := query, statsAggFunc, ""
		if plan.splitsRows() {
			q, agg = plan.splitStatsQuery(query, bytesMetric, hazard, groupBy)
			aux = jsonInvalidRowsName
		}
		if phased {
			// Placed with the shared chain's context: after the chain, whose
			// presence probe keys on the pipes before it.
			q = withWindowPhaseFilter(statsCtx, q, start, step, plan.window)
		}
		if storedLevel {
			// The spellings of one level are groups here, series in the answer.
			ctx = guardStatsGroups(ctx)
		}
		series, rowEdges, err := p.collectRangeMetricHitsAux(ctx, q, groupBy, lokiGroupBy, false, agg, fetchStart, end, bucket, aux)
		// The bucket edges stay where the raw rows are read from; only the
		// counts move onto the window they hold.
		return orderedJSONStatsResult{shiftSeriesSamples(series, sampleShift), rowEdges, err}
	}
	legacy, legacyRisky := p.startClassLegacyProbe(riskCtx, &running, plan, probeBase+plan.levelRestriction(), plain, extracted, extractedKeys, stored, storedLevel, windowStart, end)
	defer legacy.cancelProbe()
	if legacyRisky {
		cancelStats()
		return nil, false, true, nil
	}
	statsDone := make(chan orderedJSONStatsResult, 1)
	running.Go(func() { statsDone <- runStats(statsCtx, false, query) })
	if deterministicProbes(ctx) {
		// Every check and the stats reach VictoriaLogs before a verdict cancels them.
		running.Wait()
	}
	if legacy.verdict(ctx, statsDone) {
		cancelStats()
		return nil, false, true, nil
	}
	// A strict split's unparsed-line lookup is read first: a line Loki's parser rejects decides the answer (Loki's
	// error, from the row evaluator) without waiting for the scans the other checks and the stats run.
	unparsed := <-unparsedDone
	if unparsed.err != nil || unparsed.risky {
		cancelStats()
		return nil, false, false, unparsed.err
	}
	risk := <-riskDone
	if risk.err == nil && risk.risky {
		if guards := p.nestedValueGuards(plan, stored); len(guards) > 0 {
			// A line the key-spelling probe flags may be a nested-name line whose sources agree: race the raw rows the
			// flag leads to against the guarded probe and stats (nestedValueGuardRace).
			cancelStats()
			guardedBase, split := base, nestedValueGuardSplits(plan, guards, instant)
			if split {
				// The lines whose sources disagree are read as raw rows, the others counted by the stats.
				guardedBase = base + guards[0].texts().splitStats
			}
			guarded := p.orderedJSONStatsPipeline(plan, guardedBase, storedLevel, allKeys, extracted, stored, guards, copies)
			return p.nestedValueGuardRace(ctx,
				func(ctx context.Context) ([]byte, error) {
					return p.orderedJSONRawAnswer(ctx, plan, start, end, step, !instant)
				},
				func(ctx context.Context) (bool, error) {
					if split {
						ctx = withNestedValueGuardSplit(ctx)
					}
					return p.pushdownParseRisk(ctx, plan, probeBase+plan.levelRestriction(), plain, extracted, extractedKeys, stored, storedLevel, windowStart, end, guards)
				},
				func(ctx context.Context) ([]byte, bool, bool, error) {
					if split {
						ctx = withNestedValueGuardRows(ctx, guards[0])
					}
					sctx := ctx
					if guarded.shared != nil {
						sctx = withLevelSharedUnpack(ctx, guarded.shared)
					}
					stats := runStats(sctx, false, guarded.query)
					return p.finishOrderedJSONStats(ctx, plan, stats, base, guarded.query, storedLevel, false, bucket, start, end, step, instant)
				})
		}
	}
	if risk.err != nil || risk.risky {
		cancelStats()
		return nil, false, risk.risky, risk.err
	}
	foreign := <-foreignDone
	if foreign.err != nil {
		cancelStats()
		return nil, false, false, foreign.err
	}
	if foreign.risky {
		// Not provably Loki's level: the row evaluator derives it.
		cancelStats()
		return nil, false, false, nil
	}
	hazard := <-hazardDone
	if hazard.err != nil {
		cancelStats()
		return nil, false, false, hazard.err
	}
	var stats orderedJSONStatsResult
	if hazard.risky {
		// A line Loki's parser may reject among the ones VictoriaLogs parses:
		// count again with such lines moved to the raw rows, without waiting
		// for the scan that would be discarded.
		cancelStats()
		<-statsDone
		stats = runStats(ctx, true, query)
	} else {
		stats = <-statsDone
	}
	return p.finishOrderedJSONStats(ctx, plan, stats, base, query, storedLevel, hazard.risky, bucket, start, end, step, instant)
}

// storedPushdownFields maps a Loki label to its stored VictoriaLogs field when
// they differ (service_version to service.version). The stored value takes
// precedence over a parsed key of the same name.
func (p *Proxy) storedPushdownFields(lt *LabelTranslator, fields []string) map[string]string {
	stored := make(map[string]string)
	for _, field := range fields {
		if vl := lt.ToVL(field); vl != field {
			stored[field] = vl
		}
	}
	return stored
}

// orderedJSONStatsPipes is the query text of the stats pushdown and what its
// stats group by.
type orderedJSONStatsPipes struct {
	query                string
	aggFunc              string
	groupBy, lokiGroupBy []string
	bytesMetric          bool
	shared               *translator.SharedUnpack
}

// orderedJSONStatsPipeline builds the pipes of one attempt of the stats
// pushdown (see orderedJSONStatsBuckets).
func (p *Proxy) orderedJSONStatsPipeline(plan *orderedJSONMetricPlan, base string, storedLevel bool, allKeys, extracted []string, stored map[string]string, guards []nestedValueGuard, copies ...string) orderedJSONStatsPipes {
	groupBy := plan.statsGroupBy(storedLevel)
	lokiGroupBy := groupBy
	if plan.groupServiceName {
		groupBy = append(append([]string(nil), groupBy...), streamServiceNameField)
		lokiGroupBy = append(append([]string(nil), lokiGroupBy...), "service_name")
	}
	bytesMetric := plan.function == "bytes_rate" || plan.function == "bytes_over_time"
	statsAggFunc := "count() as c"
	if bytesMetric {
		statsAggFunc = "sum_len(_msg) as c, count() as __sample_count"
	}
	var required []string
	if !plan.validOnly {
		// A validOnly plan counts every brace-opened line it cannot vouch for,
		// so no line is dropped before the parse.
		for _, field := range plan.requiredFields(base) {
			if _, ok := orderedJSONExtractedBase(field); !ok {
				required = append(required, field)
			}
		}
	}
	if plan.logfmtGuard != nil {
		// The class reads its key under its own prefix and filters after the marker (splitStatsQuery).
		return orderedJSONStatsPipes{query: base + plan.logfmtGuard.prefilter() + plan.levelPipes(storedLevel) + plan.logfmtGuard.unpackPipe(),
			aggFunc: statsAggFunc, groupBy: groupBy, lokiGroupBy: lokiGroupBy, bytesMetric: bytesMetric}
	}
	remember, compute := translator.ExtractedLabelPipes("unpack_"+plan.parser, extracted, stored)
	beforeUnpack := plan.levelPipes(storedLevel)
	shared := plan.sharedLevelUnpack(storedLevel, allKeys, extracted, stored)
	if shared != nil {
		// One parse of every line: the chain's unpack reads the plan's labels too.
		beforeUnpack = " " + translator.BuildDetectedLevelChainShared(translator.DetectedLevelFieldNames, translator.DetectedLevelChainGrouping, nil, shared)
	}
	query := base + strings.Join(copies, "")
	if plan.validOnly {
		// The copies of the stored level fields come first: nothing of the
		// split (the splice, the marker, the blanked groups) may touch them.
		query += beforeUnpack
		beforeUnpack = ""
		// The brace filter and the sentinel splice, then the service_name
		// derivation from the stream labels, before any unpack. A plan counting
		// the lines Loki rejects keeps the lines without a brace: they are the
		// lines it counts (splitStatsQuery).
		if plan.split != jsonSplitErrors {
			query += " | filter " + p.placeholderJSONStartFilter()
		}
		query += jsonValidityPipes(bytesMetric) + p.placeholderValidPipe()
		if plan.groupServiceName {
			query += serviceNameFromStreamPipes()
		}
	}
	query += remember + orderedJSONUnpackPipesGuarded(plan.parser, allKeys, stored, required, beforeUnpack, shared != nil, guards) + compute
	for _, g := range guards {
		query += g.texts().mapPipes
	}
	// A filter on detected_level compares the derived value: after the chain in
	// VictoriaLogs, or on the stored spellings (levelPipes) and again on the
	// normalised series below. A split plan puts its filters into the counted
	// condition instead (splitStatsQuery).
	for _, filter := range plan.pushdownFilters {
		if plan.validOnly || storedLevel && filter.Field == detectedLevelLabel {
			continue
		}
		if filter.Field == detectedLevelLabel {
			query += levelChainFilter(filter)
			continue
		}
		query += logsQLLabelFilter(filter)
	}
	return orderedJSONStatsPipes{query: query, aggFunc: statsAggFunc, groupBy: groupBy, lokiGroupBy: lokiGroupBy, bytesMetric: bytesMetric, shared: shared}
}

// orderedJSONStatsResult is one stats_query_range read of the pushdown: the
// series, and for a split plan the bucket edges holding lines read as raw rows.
type orderedJSONStatsResult struct {
	series   map[string]manualSeriesSamples
	rowEdges []int64
	err      error
}

// finishOrderedJSONStats turns the stats read of orderedJSONStatsBuckets into the
// answer: the guards that leave the query to another route, the groups merged
// under their Loki labels, the series limit applied to the merged answer, and
// for a split plan the raw rows added.
func (p *Proxy) finishOrderedJSONStats(ctx context.Context, plan *orderedJSONMetricPlan, stats orderedJSONStatsResult, base, query string, storedLevel, hazard bool, bucket time.Duration, start, end time.Time, step time.Duration, instant bool) (body []byte, served bool, parseDisagreement bool, err error) {
	series, err := stats.series, stats.err
	var ok bool
	if storedLevel && errors.Is(err, errStatsGroupGuard) {
		// More groups than the guard reads: the chain's groups are the answer's
		// series, so it counts them and answers Loki's series limit itself.
		p.markLevelNeedsChain(ctx, base+levelShapeSeparator+query)
	}
	if (plan.validOnly || plan.mixedParsers) && (errors.Is(err, errBodyTooLarge) || errors.Is(err, errStatsGroupGuard)) {
		// An intermediate stats read too large to hold says nothing about the series of the
		// answer (the groups merge into fewer series): the row evaluator
		// answers, as it did before the split, with its own limits and Loki's
		// series limit error.
		return nil, false, false, nil
	}
	if err != nil {
		return nil, false, false, err
	}
	if storedLevel {
		if plan.mixedParsers {
			for _, entry := range series {
				// On a reconstructed message an unrecognized level spelling can
				// leave the value to a keyword in the body.
				if canonicalLevel([]byte(entry.Metric[storedLevelField])) == "" {
					return nil, false, false, errLevelNotStored
				}
			}
		}
		if series, ok = storedLevelSeries(series, plan.levelFilters()); !ok {
			p.markLevelNeedsChain(ctx, base)
			return nil, false, false, errLevelNotStored
		}
	} else if !plan.splitsRows() {
		if series, err = capSeriesForRequest(ctx, series, p.resolvedMaxStatsQuerySeries(ctx)); err != nil {
			// Only above the limit: a query with exactly the limit's series passes.
			return nil, false, false, err
		}
	}
	merged := plan.mergeGroups(series)
	if !plan.splitsRows() {
		// The raw rows of a nested value guard's per-line split (ordered_json_nested_value_split.go).
		if merged, err = p.addNestedValueGuardRows(ctx, plan, merged, base, start, end, step); err != nil {
			return nil, false, false, err
		}
	}
	switch {
	case plan.splitsRows():
		// The series limit applies to the answer: the series with a point,
		// after the groups are merged under their Loki labels, and again once
		// the raw rows are added.
		dropSeriesWithoutPoints(merged, start, end, step, plan.window)
		if len(stats.rowEdges) > 0 {
			// Raw rows only add series: over the limit already, fail before
			// reading them. A Drilldown request (a split grouped by
			// detected_level) keeps the busiest series of the whole answer
			// instead, so it ranks only once the rows are in.
			if !requestKeepsPartialSeries(ctx) {
				if _, err = capSeriesForRequest(ctx, merged, p.resolvedMaxStatsQuerySeries(ctx)); err != nil {
					return nil, false, false, err
				}
			}
			merged, err = p.addOrderedJSONRowLines(ctx, plan, merged, base, stats.rowEdges, hazard, bucket, start, end, step)
		} else {
			merged, err = capSeriesForRequest(ctx, merged, p.resolvedMaxStatsQuerySeries(ctx))
		}
	case storedLevel:
		// The spellings of one level are one series, as in Loki: only the
		// merged answer meets the limit.
		limit := p.resolvedMaxStatsQuerySeries(ctx)
		if plan.mixedParsers && limit > 0 && len(merged) > limit {
			// Stored count/rate buckets can include the open lower boundary
			// and data after the last evaluation. A kept group contributes
			// only its visible buckets to the partial-result ranking.
			startNS, endNS := start.UnixNano(), end.UnixNano()
			for key, entry := range merged {
				entry.Samples = slices.DeleteFunc(entry.Samples, func(s rangeMetricSample) bool {
					return s.value == 0 || !orderedJSONSampleVisible(s.ts+1, startNS, endNS, int64(step), int64(plan.window))
				})
				if len(entry.Samples) == 0 {
					delete(merged, key)
				} else {
					merged[key] = entry
				}
			}
			merged, err = capBucketSeriesForRequest(ctx, merged, limit)
		} else {
			merged, err = capSeriesForRequest(ctx, merged, limit)
		}
	}
	if err != nil {
		return nil, false, false, err
	}
	if instant {
		body, err = buildStatsInstantVector(plan, merged, start, p.limits().BufferedBackendBodyBytes)
	} else {
		body, err = buildHitsRangeMetricMatrix(plan.function, merged, start, end, step, plan.window, p.limits().BufferedBackendBodyBytes)
	}
	return body, err == nil, false, err
}

// buildStatsInstantVector answers an instant query from the series of the one
// bucket (evalTime-window, evalTime], which the anchored grid labels with its
// left edge evalTime-window. VictoriaLogs also returns the bucket that ends at
// that edge when a line sits exactly on it (the query start is inclusive); that
// line is outside Loki's window and its bucket label differs, so only the
// window's own bucket counts. Like buildHitsRangeMetricMatrix, a series with
// byte presence data keeps a window that holds only empty lines, a window
// without lines is absent, and the encoded response is bounded by maxBytes with
// the same error. The sample time is the evaluation time in seconds with
// millisecond precision, as Loki's vector marshalling prints it.
func buildStatsInstantVector(plan *orderedJSONMetricPlan, series map[string]manualSeriesSamples, evalTime time.Time, maxBytes int) ([]byte, error) {
	edge := evalTime.Add(-plan.window).UnixNano()
	stamp := float64(evalTime.UnixMilli()) / 1e3
	keys := make([]string, 0, len(series))
	for key := range series {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	results := make([]map[string]interface{}, 0, len(keys))
	encodedBytes := 0
	for _, key := range keys {
		entry := series[key]
		sum := 0.0
		for _, sample := range entry.Samples {
			if sample.ts == edge {
				sum += sample.value
			}
		}
		hasLines := sum != 0
		if entry.PresentBuckets != nil {
			hasLines = slices.Contains(entry.PresentBuckets, edge)
		}
		if !hasLines {
			continue
		}
		formatted := formatMetricSampleValue(metricWindowValue(plan.function, sum, plan.window))
		for k, v := range entry.Metric {
			encodedBytes += len(k) + len(v) + 6
		}
		if encodedBytes += len(formatted) + 26; encodedBytes > maxBytes {
			return nil, newManualMetricResponseTooLarge(int64(maxBytes))
		}
		results = append(results, map[string]interface{}{"metric": entry.Metric, "value": []interface{}{stamp, formatted}})
	}
	return marshalManualMetricResponse("vector", results), nil
}

// mergeGroups folds the stats groups into the plan's series: groups that
// differ only in a field the plan does not group by (the copies of the stored
// level fields, the spellings of one level) are one series.
func (plan *orderedJSONMetricPlan) mergeGroups(series map[string]manualSeriesSamples) map[string]manualSeriesSamples {
	merged := make(map[string]manualSeriesSamples, len(series))
	var grouped []string
	if plan.grouping != nil {
		grouped = plan.grouping.Labels
	}
	for _, entry := range series {
		metric := make(map[string]string, len(grouped))
		for _, label := range grouped {
			value := entry.Metric[label]
			if label == "service_name" && plan.groupServiceName && value == "" {
				value = unknownServiceName
			}
			if value != "" {
				metric[label] = value
			}
		}
		key := canonicalLabelsKey(metric)
		target := merged[key]
		target.Metric = metric
		target.Samples = append(target.Samples, entry.Samples...)
		if entry.PresentBuckets != nil {
			present := append(target.PresentBuckets, entry.PresentBuckets...)
			sort.Slice(present, func(i, j int) bool { return present[i] < present[j] })
			target.PresentBuckets = present
		}
		merged[key] = target
	}
	return merged
}

// splitStatsQuery completes the pipes of a validOnly plan with its label
// filters and returns the stats functions. It marks the lines it reads as raw
// rows once (jsonRawMarker, hazard moves the lines jsonLokiRejectHazard matches
// there) and puts the filters into the counted condition, so the lines read as
// raw rows are counted whatever VictoriaLogs makes of them. They also lose the
// fields the stats group by: they are counted per bucket whatever their labels
// (the row evaluator reads them and derives the labels itself), so they form
// one group instead of one per label set.
//
// A plan counting the lines Loki rejects (jsonSplitErrors) reads every line:
// the brace-opened lines VictoriaLogs cannot vouch for are marked as raw rows,
// the ones it vouches for leave before the stats (they are no group), and what
// remains unmarked is the lines that do not open with a brace, which Loki's
// parser rejects (ObjectEach finds no object) and the stats count.
func (plan *orderedJSONMetricPlan) splitStatsQuery(query string, bytesMetric, hazard bool, groupBy []string) (string, string) {
	if plan.split == jsonSplitErrors {
		query += " | format if (" + jsonObjectStartFilter + " " + jsonInvalidCondition(hazard) + ") \"1\" as " + jsonRawField +
			" | filter (" + jsonRawRowCondition(true) + " or -" + jsonValidField + ":*)"
	} else if plan.logfmtGuard != nil {
		query += plan.logfmtGuard.marker()
	} else {
		query += jsonRawMarker(hazard)
	}
	conds := []string{jsonRawRowCondition(false)}
	var filters []string
	if plan.logfmtGuard != nil {
		filters = append(filters, plan.logfmtGuard.counted())
	} else {
		for _, filter := range plan.pushdownFilters {
			filters = append(filters, logsQLLabelCondition(filter))
		}
	}
	if len(filters) > 0 {
		// VictoriaLogs emits a group, with zero counts, for every row that
		// reaches stats: the lines the filters drop must not form groups. The
		// lines read as raw rows stay, so their buckets are still counted.
		query += " | filter (" + jsonRawRowCondition(true) + " or (" + strings.Join(filters, " ") + "))"
		conds = append(conds, filters...)
	}
	for _, field := range groupBy {
		if plan.logfmtGuard == nil { // a blank stored level would fail the stored-level attempt (storedLevelSeries)
			query += " | format if (" + jsonRawRowCondition(true) + ") \"\" as " + quoteLogsQLIdent(field)
		}
	}
	counted := "if (" + strings.Join(conds, " ") + ")"
	rows := "count() if (" + jsonRawRowCondition(true) + ") as " + jsonInvalidRowsName
	if bytesMetric {
		return query, "sum_len(_msg) " + counted + " as c, count() " + counted + " as __sample_count, " + rows
	}
	return query, "count() " + counted + " as c, " + rows
}

// statsGroupBy lists the fields the pushdown's stats group by: the grouped
// labels it unpacks, and the field(s) detected_level comes from.
func (plan *orderedJSONMetricPlan) statsGroupBy(storedLevel bool) []string {
	groupBy := plan.unpackFields
	switch {
	case storedLevel:
		groupBy = append(append([]string(nil), groupBy...), storedDetectedLevelField, storedLevelField)
	case plan.grouping != nil && containsString(plan.grouping.Labels, "detected_level"):
		groupBy = append(append([]string(nil), groupBy...), "detected_level")
	}
	return groupBy
}

// levelPipes returns the pipes before the unpack that give a plan reading
// detected_level its field: the copies of the stored fields (taken before any
// unpack, so a body key never looks stored) or the chain.
func (plan *orderedJSONMetricPlan) levelPipes(storedLevel bool) string {
	if storedLevel {
		// The filters on detected_level run in VictoriaLogs on the stored
		// spellings (translator.BuildStoredLevelCopyFilter), so the groups it
		// returns are those of the rows the filters keep.
		return " | copy detected_level as " + storedDetectedLevelField + ", level as " + storedLevelField +
			translator.BuildStoredLevelCopyFilter(storedLevelField, storedDetectedLevelField, plan.levelFilters())
	}
	return plan.levelChain()
}

// levelFilters lists the filters on detected_level of a plan reading it.
func (plan *orderedJSONMetricPlan) levelFilters() []translator.DropCondition {
	var filters []translator.DropCondition
	for _, filter := range plan.pushdownFilters {
		if filter.Field == detectedLevelLabel {
			filters = append(filters, filter)
		}
	}
	return filters
}

// unpackKeys lists the keys the pushdown unpacks: the grouped labels and the
// filtered ones, except detected_level, which no key holds.
func (plan *orderedJSONMetricPlan) unpackKeys() []string {
	unpack := append([]string(nil), plan.unpackFields...)
	for _, filter := range plan.pushdownFilters {
		if !containsString(unpack, filter.Field) && (!plan.derivesLevel || filter.Field != detectedLevelLabel) {
			unpack = append(unpack, filter.Field)
		}
	}
	return unpack
}

// levelChain returns the pipes that compute detected_level for a plan reading
// it, placed before the unpack so that the stored level fields and the line
// decide, and a body key never looks stored.
func (plan *orderedJSONMetricPlan) levelChain() string {
	if !plan.derivesLevel {
		return ""
	}
	return " " + fullLevelChain()
}

// splitPushdownKeys splits the labels a pushdown reads: the plain ones, every
// key the plain unpack extracts (a name_extracted label adds name and
// name_extracted), the name_extracted labels, and the keys behind them.
func splitPushdownKeys(unpack []string) (plain, allKeys, extracted, extractedKeys []string) {
	plain = make([]string, 0, len(unpack))
	for _, field := range unpack {
		if _, ok := orderedJSONExtractedBase(field); !ok {
			plain = append(plain, field)
		}
	}
	allKeys, extracted = orderedJSONExtractedKeys(unpack)
	if len(extracted) > 0 {
		extractedKeys, _ = orderedJSONExtractedKeys(extracted)
	}
	return plain, allKeys, extracted, extractedKeys
}

// pushdownParseRisk runs the parse-risk probes of a pushdown plan: for the
// plain labels with their stored values (and the filters that exclude unparsed
// lines), and for the name_extracted labels over both keys with the stored
// value of name deleted, because the scratch unpack reads the body whatever
// the stream holds.
func (p *Proxy) pushdownParseRisk(ctx context.Context, plan *orderedJSONMetricPlan, base string, plain, extracted, extractedKeys []string, stored map[string]string, storedLevel bool, start, end time.Time, guards []nestedValueGuard) (bool, error) {
	if plan.validOnly {
		ctx = withRiskRestriction(ctx, jsonSplitRiskRestriction(plan.split))
	}
	type result struct {
		risky bool
		err   error
	}
	var errorFilters []string
	if plan.logfmtGuard != nil {
		// The class marks the rows its key may be read differently on in the stats themselves (logfmtDirtyFilter):
		// no label probe, only the level probes of the chain.
		plain, extracted, extractedKeys = nil, nil, nil
	} else {
		for _, field := range plan.pushdownErrorFilters {
			if _, ok := orderedJSONExtractedBase(field); !ok {
				errorFilters = append(errorFilters, field)
			}
		}
	}
	var extractedRisk chan result
	if len(extracted) > 0 {
		names := []string{}
		for _, key := range extractedKeys {
			if _, ok := orderedJSONExtractedBase(key); !ok {
				names = append(names, quoteLogsQLIdent(key))
				if vl, ok := stored[key]; ok {
					names = append(names, quoteLogsQLIdent(vl))
				}
			}
		}
		extractedRisk = make(chan result, 1)
		go func() {
			risky, err := p.cachedStatsPushdownRisk(ctx, plan.parser, base+" | delete "+strings.Join(names, ", "), extractedKeys, nil, nil, false, start, end)
			extractedRisk <- result{risky, err}
		}()
	}
	var out result
	if len(plain) > 0 || plan.derivesLevel && !storedLevel {
		// A plan without a parser has no raw evaluator to fall back to. The
		// level probes are for the lines only the chain reads.
		// The stats read a guarded label's nested spelling (orderedJSONStatsPipeline): the probe flags only the lines
		// whose sources of it can disagree.
		guarded := withNestedValueGuards(ctx, guards)
		out.risky, out.err = p.cachedStatsPushdownRisk(guarded, plan.parser, base, plain, stored, errorFilters, plan.derivesLevel && !storedLevel && plan.parser != "", start, end)
	}
	if extractedRisk != nil {
		if second := <-extractedRisk; out.err == nil && !out.risky {
			out = second
		}
	}
	return out.risky, out.err
}

// serveLevelVolumeStatsBuckets answers a plain or `| logfmt` logs volume plan
// from stats buckets. It returns false, leaving the request to the other
// routes, when the pushdown cannot answer exactly.
func (p *Proxy) serveLevelVolumeStatsBuckets(w http.ResponseWriter, r *http.Request, requestStart time.Time, query string, plan *orderedJSONMetricPlan) bool {
	start, end, step, err := orderedJSONMetricTimes(r, true)
	if err != nil {
		return false
	}
	body, served, parseDisagreement, err := p.orderedJSONStatsBucketsWithReason(r.Context(), plan, start, end, step, false)
	if served {
		p.metrics.RecordParserMetricEvaluator(rangeMetricEvaluatorStats, rangeMetricReasonPushdown)
		traceStep(r.Context(), slowTraceStep{kind: "operation", route: "json_metric_evaluator", outcome: rangeMetricEvaluatorStats + "/" + rangeMetricReasonPushdown})
	}
	if err == nil && !served {
		if !parseDisagreement || plan.parser == "" {
			return false
		}
		// VictoriaLogs reads a selected line differently from Loki's decoder, so
		// neither the buckets nor the stored-field routes can answer it exactly.
		// Evaluate the pipeline over the rows instead, as the JSON plans do.
		p.metrics.RecordParserMetricEvaluator(rangeMetricEvaluatorRawRows, rangeMetricReasonProbe)
		traceStep(r.Context(), slowTraceStep{kind: "operation", route: "json_metric_evaluator", outcome: rangeMetricEvaluatorRawRows + "/" + rangeMetricReasonProbe})
		if body == nil { // a body here is the raw rows' answer, read already (nestedValueGuardRace)
			body, err = p.orderedJSONRawAnswer(r.Context(), plan, start, end, step, true)
		}
	}
	status := http.StatusOK
	if err != nil {
		status = p.writeErr(w, r.Context(), err)
	} else {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}
	status = unwrapRecordedStatus(r.Context(), status)
	p.recordRangeRequest(r.Context(), "query_range", status, time.Since(requestStart))
	p.queryTracker.Record("query_range", query, time.Since(requestStart), status >= 400)
	return true
}

// logfmtParseRisk reports whether a selected line lacks a grouped label as a
// stored field and holds `key=` in a shape where Loki's logfmt decoder and
// VictoriaLogs unpack_logfmt may disagree. They agree on lines made of tokens
// `key`, `key=value` or `key="value"` separated by single spaces, where values
// hold no quote, equals sign, backslash or control byte, the key appears once
// and its value is printable ASCII. Loki also splits on tabs, recovers from
// malformed tokens and keeps the first duplicate, while VictoriaLogs splits on
// spaces only and stops after a malformed quoted value.
//
// The probe's line-shape expression reads every candidate line of the window
// (its runs are written with vlNotInRun, so VictoriaLogs parses it in about a
// millisecond, quality/probe-regexp-parse-cost). A candidate probe without it finds
// a line that lacks a label as a stored field and holds its key; every risky
// line is one, so a window without one is clean. What the parts of the window
// checked before found (seen) decides how the two run:
//   - none checked (a first request, or no cache): the probe, its verdict the
//     answer, and beside it the candidate probe over the newest part of the
//     window only (-parse-risk-probe-settle, which every refresh probes
//     again), so the request waits as long as the probe and VictoriaLogs reads
//     a few minutes more; its answer only sets the mark;
//   - only clean parts: the candidate probe first, and the probe only when it
//     finds a line (or fails), so a refresh of a window whose lines carry the
//     label as a stored field never sends the probe;
//   - a part with a candidate line: the probe alone.
//
// It returns the verdict and the mark for the parts checked later
// (logfmtCandidatesClean or logfmtCandidatesSeen). A mark that misreads the
// window only changes which probes are sent, never the verdict.
func (p *Proxy) logfmtParseRisk(ctx context.Context, base string, fields []string, stored map[string]string, start, end time.Time, seen string) (risky bool, held string, err error) {
	full, candidateQuery := logfmtParseRiskQueries(base, fields, stored)
	// The probe written with vlNotInRun is longer than the [^set] spelling: one too long for VictoriaLogs'
	// -search.maxQueryLen (many keys) is sent in the shorter spelling, which selects the same lines.
	probe := func(ctx context.Context, start, end time.Time) (bool, error) {
		return p.gatedRiskExists(ctx, func(cheap bool) string {
			if cheap {
				return full
			}
			short, _ := logfmtParseRiskQueriesSpelled(base, fields, stored, true)
			return short
		}, start, end)
	}
	switch seen {
	case logfmtCandidatesSeen:
		risky, err = probe(ctx, start, end)
		return risky, logfmtCandidatesSeen, err
	case logfmtCandidatesClean:
		if found, err := p.statsPushdownRiskExists(ctx, candidateQuery, start, end); err == nil && !found {
			return false, logfmtCandidatesClean, nil
		}
		risky, err = probe(ctx, start, end)
		return risky, logfmtCandidatesSeen, err
	}
	var found bool
	var foundErr error
	done := make(chan struct{})
	newest := start
	if settle := p.parseRiskProbeSettle; settle > 0 && end.Add(-settle).After(start) {
		newest = end.Add(-settle)
	}
	go func() {
		defer close(done)
		found, foundErr = p.statsPushdownRiskExists(ctx, candidateQuery, newest, end)
	}()
	risky, err = probe(ctx, start, end)
	if risky || err != nil {
		if deterministicProbes(ctx) {
			<-done // the candidate probe reaches VictoriaLogs too
		}
		return risky, logfmtCandidatesSeen, err // never remembered
	}
	<-done
	held = logfmtCandidatesSeen
	if foundErr == nil && !found {
		held = logfmtCandidatesClean
	}
	return risky, held, err
}

// logfmtParseRiskQueries returns the probe of logfmtParseRisk and its
// candidate probe: the lines that lack a label as a stored field and hold its
// key (any such line when a label may come from a key spelled differently).
// Every clause of the probe requires a candidate line, so a window without one
// holds no risky line.
func logfmtParseRiskQueries(base string, fields []string, stored map[string]string) (full, candidates string) {
	return logfmtParseRiskQueriesSpelled(base, fields, stored, false)
}

// logfmtParseRiskQueriesSpelled is logfmtParseRiskQueries; short writes the probe's runs as [^set] classes
// (shortLogfmtRiskPatterns): the same lines, a shorter text that costs VictoriaLogs more to parse.
func logfmtParseRiskQueriesSpelled(base string, fields []string, stored map[string]string, short bool) (full, candidates string) {
	patterns, wellFormed := newLogfmtRiskPatterns, logfmtWellFormedQuoted
	if short {
		patterns, wellFormed = shortLogfmtRiskPatterns, strconv.Quote(shortLogfmtWellFormed)
	}
	conditions := make([]string, 0, len(fields)+1)
	alias := logfmtKeyAliasPattern(fields)
	absent := make([]string, len(fields))
	keyed := make([]string, len(fields))
	for i, field := range fields {
		re := patterns(field)
		absent[i] = "(" + storedFieldsAbsent(field, stored) + ")"
		keyed[i] = "(" + storedFieldsAbsent(field, stored) + " _msg:~" + strconv.Quote(re.key) + ")"
		// The repeated and key-assignment tests are written in the cheaper exact spellings (see logfmtRepeatedKeyFilter and
		// logfmtKeyAssignmentFilter): same lines as the regexps of re, which stay the reference of the tests.
		conditions = append(conditions, "("+storedFieldsAbsent(field, stored)+" _msg:~"+strconv.Quote(re.key)+" (-_msg:~"+wellFormed+
			" or "+logfmtRepeatedKeyFilter(field, re.repeated)+" or ("+logfmtKeyAssignmentFilter(field)+" -_msg:~"+strconv.Quote(re.safeValue)+")))")
	}
	// Loki sanitizes logfmt keys like JSON keys, so a label holding an
	// underscore may come from a key unpack_logfmt spells differently.
	if alias != "" {
		conditions = append(conditions, "(("+strings.Join(absent, " or ")+") _msg:~"+strconv.Quote(alias)+")")
		keyed = absent
	}
	return base + " | filter " + strings.Join(conditions, " or ") + " | limit 1",
		base + " | filter " + strings.Join(keyed, " or ") + " | limit 1"
}

// logfmtRepeatedKeyFilter is the repeated-key test of logfmtRiskPatterns: the regexp, behind the phrase of the key
// twice (logsqlTwiceFilter). Every line the regexp matches holds the key twice as a word-bounded phrase (each
// occurrence starts the line or follows a space and ends at `=`, a space or the line's end), so the filter passes the
// same lines and the regexp runs only on the few that hold the key twice, not on every line holding it once.
func logfmtRepeatedKeyFilter(field, repeated string) string {
	return "(" + logsqlTwiceFilter([]string{field}) + " _msg:~" + strconv.Quote(repeated) + ")"
}

// logfmtKeyAssignmentFilter is `(?:^| )key=` (logfmtRiskPatterns.keyAssignment) as the two literal tests it is: a line
// that starts with `key=` (an exact-prefix filter) or holds ` key=` (a substring search), instead of a regexp
// VictoriaLogs runs through Go's engine on every line.
func logfmtKeyAssignmentFilter(field string) string {
	return logsql.Group{Expr: logsql.AnyOfLower{
		logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpExactPrefix, Value: field + "="},
		logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpPhrase, Value: " " + field + "="},
	}}.String()
}

// storedFieldsAbsent renders the LogsQL condition that a line carries the
// label neither under its own name nor under the stored spelling.
func storedFieldsAbsent(field string, stored map[string]string) string {
	condition := "-" + quoteLogsQLIdent(field) + ":*"
	if vl, ok := stored[field]; ok {
		condition += " -" + quoteLogsQLIdent(vl) + ":*"
	}
	return condition
}

// requiredFields returns the parsed labels a line must hold to pass the
// plan's label filters: the fields of filters that reject the empty value, so
// a line without the label (stored or parsed) never counts. Nothing is
// returned when a pipe other than a filter precedes the parser in base, which
// could set the label under the parser's keep-original rule.
func (plan *orderedJSONMetricPlan) requiredFields(base string) []string {
	if plan.parser == "" || !onlyFilterPipes(base) {
		return nil
	}
	var fields []string
	for _, filter := range plan.pushdownFilters {
		if !filter.Matches("") && !containsString(fields, filter.Field) && filter.Field != detectedLevelLabel {
			fields = append(fields, filter.Field)
		}
	}
	return fields
}

// orderedJSONUnpackPipes renders the pipes that give every unpacked label its
// Loki value: the parser's unpack with stored fields kept, then, for a label
// VictoriaLogs stores under another spelling, that stored value wherever the
// line carries it, since Loki reads a stream label or structured metadata
// before a parsed key of the same name (which it renames with _extracted).
// A label in required is held by every line that can count, so the other
// lines are dropped before the parse (parsedFieldPrefilter), and the parser
// runs only on lines that lack one of the labels as a stored field.
func orderedJSONUnpackPipes(parser string, unpack []string, stored map[string]string, required []string) string {
	return orderedJSONUnpackPipesAfter(parser, unpack, stored, required, "")
}

// orderedJSONUnpackPipesAfter is orderedJSONUnpackPipes with the pipes of
// beforeUnpack placed after the prefilters and before the unpack, so they
// run on the lines that can count and see only stored fields. With no label
// to unpack, only beforeUnpack remains.
func orderedJSONUnpackPipesAfter(parser string, unpack []string, stored map[string]string, required []string, beforeUnpack string) string {
	return orderedJSONUnpackPipesShared(parser, unpack, stored, required, beforeUnpack, false)
}

// orderedJSONUnpackPipesShared is orderedJSONUnpackPipesAfter, optionally
// without the unpack itself: the pipes of beforeUnpack have unpacked the
// labels already (a detected_level chain built with translator.SharedUnpack),
// and only the stored aliases are left to apply.
func orderedJSONUnpackPipesShared(parser string, unpack []string, stored map[string]string, required []string, beforeUnpack string, unpacked bool) string {
	return orderedJSONUnpackPipesGuarded(parser, unpack, stored, required, beforeUnpack, unpacked, nil)
}

// orderedJSONUnpackPipesGuarded is orderedJSONUnpackPipesShared whose prefilter of a guarded label also keeps the
// lines holding its nested spelling (nestedValueGuard.prefilter).
func orderedJSONUnpackPipesGuarded(parser string, unpack []string, stored map[string]string, required []string, beforeUnpack string, unpacked bool, guards []nestedValueGuard) string {
	var sb strings.Builder
	if parser != "" {
		for _, field := range required {
			if g, ok := nestedValueGuardOfLabel(guards, field); ok {
				sb.WriteString(g.texts().prefilter)
				continue
			}
			var alias []string
			if vl, ok := stored[field]; ok {
				alias = append(alias, vl)
			}
			sb.WriteString(parsedFieldPrefilter(parser, field, alias...))
		}
	}
	sb.WriteString(beforeUnpack)
	if parser != "" && !unpacked && len(unpack) > 0 {
		sb.WriteString(" | unpack_" + parser)
		if len(required) != 0 {
			sb.WriteString(" if (" + orderedJSONUnpackCond(unpack, stored) + ")")
		}
		sb.WriteString(" fields (" + strings.Join(unpack, ", ") + ") keep_original_fields")
	}
	for _, field := range unpack {
		if vl, ok := stored[field]; ok {
			sb.WriteString(" | format if (" + quoteLogsQLIdent(vl) + ":*) \"<" + vl + ">\" as " + field)
		}
	}
	return sb.String()
}

// orderedJSONUnpackCond is the condition of a plan's unpack when it has one:
// a row is unpacked when any label is missing as a stored field.
func orderedJSONUnpackCond(unpack []string, stored map[string]string) string {
	conditions := make([]string, len(unpack))
	for i, field := range unpack {
		conditions[i] = "(" + storedFieldsAbsent(field, stored) + ")"
	}
	return strings.Join(conditions, " or ")
}

// sharedLevelUnpackKeyRE is the label names a chain can unpack for its plan:
// plain JSON keys, which no quoting, flattening of nested objects or renaming
// (log.level is the label log_level) can make differ from the plan's own
// unpack, and never a name of the chain's scratch fields.
var sharedLevelUnpackKeyRE = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]*$`)

// sharedLevelUnpack returns the unpack a plan hands to the detected_level chain
// so that the line is parsed once, or nil when the plan keeps its own: the
// chain exists only for a JSON plan that derives the level, and the labels
// must be plain keys with no name_extracted label among them (their scratch
// unpack, ExtractedLabelPipes, reads the body its own way).
func (plan *orderedJSONMetricPlan) sharedLevelUnpack(storedLevel bool, allKeys, extracted []string, stored map[string]string) *translator.SharedUnpack {
	if storedLevel || !plan.derivesLevel || plan.parser != "json" || len(extracted) > 0 || len(allKeys) == 0 {
		return nil
	}
	for _, key := range allKeys {
		if !sharedLevelUnpackKeyRE.MatchString(key) || key == detectedLevelLabel {
			return nil
		}
	}
	// The unpack parses a row only where a label is missing as a stored field
	// (the rest keep their stored values whatever the body says), or where the
	// chain reads the level from the line; the plan's own unpack parses every
	// row when no label is required, and the chain's before it again.
	return &translator.SharedUnpack{Keys: allKeys, Cond: orderedJSONUnpackCond(allKeys, stored)}
}

// A stored filter can let an error through even when no JSON label
// was parsed. Its error series includes every stored metadata label.
func (plan *orderedJSONMetricPlan) storedJSONErrorPossible() bool {
	if plan.parser != "json" || len(plan.pushdownErrorFilters) == 0 {
		return false
	}
	// String filters reject a missing key. The typed IP comparison has
	// separate error semantics and is not a string filter.
	for _, filter := range plan.pushdownFilters {
		if _, ip := filter.IPFilter(filter.Field); ip {
			return false
		}
	}
	for _, key := range plan.pushdownErrorFilters {
		if _, extracted := orderedJSONExtractedBase(key); !extracted {
			return true
		}
	}
	return false
}

type phasedJSONProbe struct{}

// A different stored value cannot pass a single exact filter. In that case
// do not fall back to raw rows just because a different stream failed JSON.
// Keep the broad probe for alternate spellings and compound filters.
func (p *Proxy) storedFilterRestriction(plan *orderedJSONMetricPlan, stored map[string]string) string {
	var restriction string
	if len(plan.pushdownFilters) == 1 {
		filter := plan.pushdownFilters[0]
		if filter.Op == "=" && filter.Value != "" && stored[filter.Field] == "" {
			restriction = logsQLLabelFilter(filter)
		}
	}
	// A stored JSON line that VictoriaLogs replaced with a placeholder
	// has no body to unpack. Keep the existing stats path for those rows.
	if !p.jsonLineKeysActive() {
		restriction = appendPipes(restriction, logsql.PipeFilter{Expr: logsql.Not(p.placeholderMsg())})
	}
	return restriction
}

// statsPushdownStoredFieldRisk reports whether a selected line carries one of
// the labels the pushdown relies on to exclude unparsed lines as a stored
// field while its body yields no value for it: such a line passes the filter
// through the stored value, and Loki fails the query when the body does not
// parse. A line whose body also holds the key parses on both sides (the
// stored value wins on both, as Loki's _extracted rule does), so ingestion
// routes that store the body's keys as fields keep the pushdown. The unpack
// without keep_original_fields overwrites the stored value with the body's.
func (p *Proxy) statsPushdownStoredFieldRisk(ctx context.Context, parser, base string, fields []string, stored map[string]string, start, end time.Time) (bool, error) {
	var present, empty []string
	for _, field := range fields {
		present = append(present, quoteLogsQLIdent(field)+":*")
		if vl, ok := stored[field]; ok {
			present = append(present, quoteLogsQLIdent(vl)+":*")
		}
		empty = append(empty, quoteLogsQLIdent(field)+`:=""`)
	}
	query := base + " | filter " + strings.Join(present, " or ")
	if parser != "" {
		unpack := " | unpack_" + parser + " fields (" + strings.Join(fields, ", ") + ")"
		// After a window-phase filter, a failed JSON unpack can leave the
		// stored label in place, just as a copied spelling can. Read the
		// body separately so the existing row evaluator handles that risk.
		restriction, pipedJSON := ctx.Value(phasedJSONProbe{}).(string)
		if pipedJSON {
			// A stored scratch label must not stand in for a parsed key.
			query = appendPipes(query+restriction, logsql.PipeDelete{Labels: []string{spellingProbePrefix + "*"}})
		}
		if pipedJSON || ctx.Value(storedSpellingCopied{}) != nil && slices.ContainsFunc(fields, func(f string) bool { return storedSpellingNames(p.labelsFor(ctx), f) != nil }) {
			unpack += ` result_prefix "` + spellingProbePrefix + `"`
			for i, field := range fields {
				empty[i] = quoteLogsQLIdent(spellingProbePrefix+field) + `:=""`
			}
		}
		query += unpack + " | filter " + strings.Join(empty, " or ")
	}
	return p.statsPushdownRiskExists(ctx, query+" | limit 1", start, end)
}

// logfmtRiskPatterns holds the regular expressions of logfmtParseRisk for one
// key. A line is a risk when it matches key and either does not match
// wellFormed, matches repeated, or matches keyAssignment without safeValue.
type logfmtRiskPatterns struct {
	key, wellFormed, repeated, keyAssignment, safeValue string
}

// logfmtTokenRun is [^\x00-\x20="]* (a run of a key's or an unquoted value's bytes) written with vlNotInRun.
var logfmtTokenRun = vlNotInRun(`\x00-\x20="`)

// logfmtPairPattern is one well-formed token: a key, then `=` and an unquoted value or a quoted value without an
// escape. A value starting with ' or a backtick is unquoted by unpack_logfmt only. Every run is written with
// vlNotInRun (TestLogfmtRiskPatternsMatchTheNegatedClassSpelling holds it to the [^set] spelling): a negated class
// that holds the ASCII letters costs VictoriaLogs milliseconds to print each time it simplifies the regexp, on every
// query parse. A one-or-more run starts with a non-letter or a letter, as two branches: an alternation of the two
// single classes would be merged back into the wide one.
var logfmtPairPattern = `(?:[^\x00-\x20="A-Za-z]+[A-Za-z]*|[A-Za-z]+)` + logfmtTokenRun +
	`(?:=(?:(?:[^\x00-\x20="'\x60A-Za-z]` + logfmtTokenRun + `|[A-Za-z]` + logfmtTokenRun + `)?|"` + vlNotInRun(`"\\\x00-\x1f`) + `"))?`

// logfmtWellFormed is a line made of well-formed tokens separated by single spaces, for any key. The probe sends it
// quoted (logfmtWellFormedQuoted). Both are built once.
var (
	logfmtWellFormed       = `^` + logfmtPairPattern + `(?: ` + logfmtPairPattern + `)*$`
	logfmtWellFormedQuoted = strconv.Quote(logfmtWellFormed)
)

// logfmtValueRun and logfmtRestRun are [^ ]* and .* of the repeated-key pattern, written with vlNotInRun.
var (
	logfmtValueRun = vlNotInRun(` `)
	logfmtRestRun  = vlNotInRun(`\n`)
)

// shortLogfmtWellFormed and shortLogfmtRiskPatterns are logfmtWellFormed and newLogfmtRiskPatterns with every run a
// [^set] class: the same lines, in a text about 45% shorter, which VictoriaLogs parses in tens of milliseconds per
// key. The probe uses them only when the vlNotInRun text is too long for VictoriaLogs (logfmtParseRisk).
const shortLogfmtWellFormed = `^` + shortLogfmtPairPattern + `(?: ` + shortLogfmtPairPattern + `)*$`

const shortLogfmtPairPattern = `[^\x00-\x20="]+(?:=(?:(?:[^\x00-\x20="'\x60][^\x00-\x20="]*)?|"[^"\\\x00-\x1f]*"))?`

func shortLogfmtRiskPatterns(field string) logfmtRiskPatterns {
	name := regexp.QuoteMeta(field)
	return logfmtRiskPatterns{
		key:           name + "=",
		wellFormed:    shortLogfmtWellFormed,
		repeated:      `(?:^| )` + name + `(?:=[^ ]*)?(?: .*)? ` + name + `(?:[= ]|$)`,
		keyAssignment: `(?:^| )` + name + `=`,
		safeValue:     `(?:^| )` + name + `=(?:(?:[!#-&(-<>-_a-~][!#-<>-~]*)?|"[ !#-\[\]-~]*")(?: |$)`,
	}
}

func newLogfmtRiskPatterns(field string) logfmtRiskPatterns {
	name := regexp.QuoteMeta(field)
	return logfmtRiskPatterns{
		key:           name + "=",
		wellFormed:    logfmtWellFormed,
		repeated:      `(?:^| )` + name + `(?:=` + logfmtValueRun + `)?(?: ` + logfmtRestRun + `)? ` + name + `(?:[= ]|$)`,
		keyAssignment: `(?:^| )` + name + `=`,
		safeValue:     `(?:^| )` + name + `=(?:(?:[!#-&(-<>-_a-~][!#-<>-~]*)?|"[ !#-\[\]-~]*")(?: |$)`,
	}
}

// orderedJSONPartialParseRisk reports whether a selected line lacks a grouped
// label both as a stored field and after unpack_json, yet Loki's JSON parser
// could still yield it. VictoriaLogs adds no field unless the whole line is
// one valid JSON object starting at its first byte, while Loki skips leading
// whitespace, ignores trailing bytes and keeps keys parsed before a syntax
// error. Such a line starts with a brace and holds the quoted key. Loki also
// trims spaces around keys, keeps escaped keys raw, skips arrays, keeps the
// value it extracts first for a repeated key and replaces U+FFFD, where
// unpack_json does not. One matching line keeps the exact raw evaluator.
func (p *Proxy) orderedJSONPartialParseRisk(ctx context.Context, base string, fields []string, stored map[string]string, start, end time.Time) (bool, error) {
	return p.gatedRiskExists(ctx, func(gated bool) string { return orderedJSONPartialParseQuery(ctx, base, fields, stored, gated) }, start, end)
}

// orderedJSONEscapedKey matches a \uXXXX escape inside a JSON key: the escape, then no quote up to the quote and
// colon that end the key ([^"]* written with vlNotInRun).
var orderedJSONEscapedKey = `\\u[0-9A-Fa-f]{4}` + vlNotInRun(`"`) + `"\s*:`

// orderedJSONPartialParseQuery is the probe of orderedJSONPartialParseRisk.
// Gated, it finds the same lines with work VictoriaLogs does per line only
// where a line can be risky (jsonKeyGate):
//   - the lines it unpacks are those starting with a brace and passing the
//     gate of one of the keys, without the key regexp after the brace: each
//     check after the unpack except the escapes holds a key of the fields,
//     which in such a line follows the brace, and the escapes stand for
//     themselves in the candidate filter, so the lines found are the same;
//   - each key regexp after the unpack runs behind a filter its matches pass:
//     the key name led by its literal (jsonKeyGate), or for a repeated key the
//     name as a phrase twice (logsqlTwiceFilter: a key is a phrase between a
//     quote or a space and another).
//
// Ungated it is the probe as sent before the gates, kept for a query over
// VictoriaLogs' length limit (gatedRiskExists).
func orderedJSONPartialParseQuery(ctx context.Context, base string, fields []string, stored map[string]string, gated bool) string {
	// escapedKey: unpack_json unescapes keys, Loki keeps them raw. replaced:
	// Loki turns U+FFFD in string values into a space, whether it is in the
	// text or escaped (the two spellings are separate filters: an alternation
	// with a non-ASCII literal cost VictoriaLogs six times the scan).
	const replaced, replacedEscape = `\x{FFFD}`, `\\u[Ff]{3}[Dd]`
	escapedKey := orderedJSONEscapedKey
	gate := func(re string) string {
		if !gated {
			return ""
		}
		return "_msg:~" + strconv.Quote(re) + " "
	}
	absent := make([]string, len(fields))
	keyed := make([]string, len(fields))
	empty := make([]string, len(fields))
	names := make([]string, len(fields))
	for i, field := range fields {
		names[i] = regexp.QuoteMeta(field)
		absent[i] = storedFieldsAbsent(field, stored)
		// A field is at risk only on a line that lacks it as a stored field
		// and whose body has its own key: a line with another unpacked key
		// but not this one is parsed alike. The key regexp runs only over the
		// lines holding the label as a word (the quotes and spaces around a
		// key are not word characters), which VictoriaLogs finds in its token
		// index instead of scanning every line of the range.
		keyed[i] = "(" + absent[i] + " " + logsqlWordPrefilter([]string{field}) + ")"
		empty[i] = "(" + field + `:="" ` + gate(jsonKeyGate(names[i], "")) + "_msg:~" + strconv.Quote(jsonKeyPattern(names[i])) + ")"
	}
	// Loki trims spaces around a key before sanitizing it.
	key := jsonKeyPattern(strings.Join(names, "|"))
	pattern := "_msg:~" + strconv.Quote(`^\s*\{(?s:.*)`+key)
	if gated {
		// A line the key regexp matches holds one of the keys after the brace,
		// so it passes the gate of that key.
		keyGates := make([]string, len(names))
		for i, name := range names {
			keyGates[i] = "_msg:~" + strconv.Quote(jsonKeyGate(name, ""))
		}
		pattern = "_msg:~" + strconv.Quote(`^\s*\{`) + " (" + strings.Join(keyGates, " or ") + ")"
	}
	for i, name := range names {
		field := jsonKeyPattern(name)
		// A repeated key: Loki keeps one value, unpack_json adds a column per
		// copy. An array: Loki skips it, unpack_json stores it as a string.
		twice, array := "_msg:~"+strconv.Quote(field+`(?s:.*)`+field), "_msg:~"+strconv.Quote(field+`\s*\[`)
		if gated {
			twice = "(" + logsqlTwiceFilter([]string{fields[i]}) + " " + twice + ")"
			array = "(" + gate(jsonKeyGate(name, `\s*\[`)) + array + ")"
		}
		empty = append(empty, twice, array)
	}
	// The escape patterns apply to a line lacking any of the fields; the two
	// spelled with a backslash escape run behind one literal substring
	// filter, which VictoriaLogs answers without a regexp.
	escapes := `(_msg:~"\\\\u" (_msg:~` + strconv.Quote(escapedKey) + " or _msg:~" + strconv.Quote(replacedEscape) + ")) or _msg:~" + strconv.Quote(replaced)
	empty = append(empty, escapes)
	candidate := "((" + strings.Join(keyed, " or ") + ") " + pattern + " or (" + strings.Join(absent, " or ") + ") (" + escapes + "))"
	unpack := " | unpack_json fields (" + strings.Join(fields, ", ") + ") keep_original_fields | filter "
	query := base + " | filter " + candidate + unpack + strings.Join(empty, " or ") + " | limit 1"
	// The same lines read through _msg alone, ahead of a delete of the labels.
	ahead := filterAheadOfDelete(base, "("+logsqlWordPrefilter(fields)+" "+pattern+" or "+escapes+")")
	return fasterRiskQuery(ctx, query, ahead+query[len(base):])
}

// orderedJSONKeySpellingRisk reports whether a selected line lacking one of
// the labels as a stored field spells a key in a way Loki's parser reads into
// the label and unpack_json does not: a key that sanitizes to the label or
// to a piece of it (orderedJSONKeyAliasPattern), or nested object keys Loki
// joins with an underscore into the label. The nesting is verified by
// VictoriaLogs' own parser: a sentinel key is spliced into the object and
// unpack_json is asked for the sentinel and for every dotted name a split of
// the label can take; a line in which the dotted name appears holds the
// nesting, and a line in which the sentinel is missing did not parse as a
// whole, so Loki may have read the keys before the syntax error (a superset,
// which only costs the raw evaluator). Lines are drawn through a word
// prefilter (orderedJSONSpellingPrefilter) and loose key-order regexps, so the
// parser runs over few lines and no regexp needs balanced braces.
func (p *Proxy) orderedJSONKeySpellingRisk(ctx context.Context, base string, fields []string, stored map[string]string, start, end time.Time) (bool, error) {
	// Without a label holding an underscore orderedJSONKeyAliasPattern is
	// empty: there is no spelling to look for.
	if !slices.ContainsFunc(fields, func(field string) bool { return strings.Contains(field, "_") }) {
		return false, nil
	}
	if len(nestedValueGuardsFrom(ctx)) > 0 {
		return p.nestedValueGuardedSpellingRisk(ctx, base, fields, stored, start, end)
	}
	return p.gatedRiskExists(ctx, func(gated bool) string { return orderedJSONKeySpellingQuery(ctx, base, fields, stored, gated) }, start, end)
}

// orderedJSONKeySpellingQuery is the probe of orderedJSONKeySpellingRisk.
// Gated, each regexp runs behind filters its matches pass
// (orderedJSONKeyAliasGates, and for a nesting the first key led by its
// literal, jsonKeyGate), and the filter on _msg that runs ahead of a delete is
// not run again after it: the lines found are the same. Ungated it is the
// probe as sent before the gates (gatedRiskExists).
func orderedJSONKeySpellingQuery(ctx context.Context, base string, fields []string, stored map[string]string, gated bool) string {
	alias := orderedJSONKeyAliasPattern(fields)
	absent := make([]string, len(fields))
	for i, field := range fields {
		absent[i] = storedFieldsAbsent(field, stored)
	}
	dotted, loose, firsts := orderedJSONNestedSplitsFirsts(fields)
	candidates := []string{"_msg:~" + strconv.Quote(alias)}
	if gated {
		candidates[0] = "(" + orderedJSONKeyAliasGates(fields) + " " + candidates[0] + ")"
	}
	for i, pattern := range loose {
		candidate := "_msg:~" + strconv.Quote(pattern)
		if gated {
			candidate = "(" + orderedJSONNestedGate(firsts[i]) + " " + candidate + ")"
		}
		candidates = append(candidates, candidate)
	}
	lines := strings.TrimSpace(orderedJSONSpellingPrefilter(fields) + " (" + strings.Join(candidates, " or ") + ")")
	query := base + " | filter (" + strings.Join(absent, " or ") + ") " + lines
	tail := len(query)
	if len(dotted) > 0 {
		risky := []string{"_msg:~" + strconv.Quote(alias), "-__vlp:*"}
		quoted := make([]string, len(dotted))
		guards := nestedValueGuardsFrom(ctx)
		for i, name := range dotted {
			quoted[i] = quoteLogsQLIdent(name)
			if g, ok := nestedValueGuardFor(guards, name); ok {
				// The nested name is read by the stats (nestedValueGuard): only sources that can disagree are a risk,
				// and none in a per-line split, which reads those lines as raw rows (nestedValueGuardSplits).
				if !nestedValueGuardSplitFrom(ctx) {
					risky = append(risky, g.texts().risk)
				}
				continue
			}
			risky = append(risky, quoted[i]+":*")
		}
		stores, marks := "", ""
		for _, g := range guards {
			t := g.texts()
			stores += t.stores
			marks += t.marks
		}
		query += stores + " | replace_regexp (" + strconv.Quote(`^(\s*)\{`) + ", " + strconv.Quote(`${1}{"__vlp":1,`) + ") at _msg" +
			" | unpack_json from _msg fields (__vlp, " + strings.Join(quoted, ", ") + ")" + marks + " | filter " + strings.Join(risky, " or ")
	}
	query += " | limit 1"
	// The same lines read through _msg alone, ahead of a delete of the labels.
	ahead := filterAheadOfDelete(base, lines)
	rest := query[len(base):]
	if gated && ahead != base {
		// lines reads _msg alone, which the delete keeps: behind it only the
		// absence of the labels is left to check.
		rest = " | filter (" + strings.Join(absent, " or ") + ")" + query[tail:]
	}
	return fasterRiskQuery(ctx, query, ahead+rest)
}

// extractedBothKeysRisk reports whether a selected line holds both the key name
// and the key name_extracted for a label pair in fields. Loki keeps the first
// of them in line order (the later one is skipped as already extracted) where
// the scratch unpack reads name whatever the order, so one such line keeps the
// exact raw evaluator.
func (p *Proxy) extractedBothKeysRisk(ctx context.Context, parser, base string, fields []string, start, end time.Time) (bool, error) {
	var pairs, words []string
	for _, field := range fields {
		if name, ok := orderedJSONExtractedBase(field); ok && containsString(fields, name) {
			a, b := regexp.QuoteMeta(name), regexp.QuoteMeta(field)
			if parser == "json" {
				pairs = append(pairs, jsonKeyPattern(a)+`(?s:.*)`+jsonKeyPattern(b), jsonKeyPattern(b)+`(?s:.*)`+jsonKeyPattern(a))
			} else {
				pairs = append(pairs, `(?:^|\s)`+a+`=(?s:.*)\s`+b+`=`, `(?:^|\s)`+b+`=(?s:.*)\s`+a+`=`)
			}
			// Both keys are words of such a line, which VictoriaLogs finds in its token index.
			words = append(words, "(_msg:"+strconv.Quote(name)+" _msg:"+strconv.Quote(field)+")")
		}
	}
	if len(pairs) == 0 {
		return false, nil
	}
	both := "_msg:~" + strconv.Quote(strings.Join(pairs, "|"))
	query := base + " | filter " + both + " | limit 1"
	if ahead := filterAheadOfDelete(base, "("+strings.Join(words, " or ")+") "+both); ahead != base {
		// The filter reads _msg alone: all of it runs ahead of the delete.
		query = fasterRiskQuery(ctx, query, ahead+" | limit 1")
	}
	return p.statsPushdownRiskExists(ctx, query, start, end)
}

// fasterRiskQuery returns faster, a probe query that finds the same lines as
// query, unless only query fits VictoriaLogs' default -search.maxQueryLen.
func fasterRiskQuery(ctx context.Context, query, faster string) string {
	if extra := len(riskRestriction(ctx)); len(faster)+extra > vlDefaultMaxQueryLen && len(query)+extra <= vlDefaultMaxQueryLen {
		return query
	}
	return faster
}

// filterAheadOfDelete puts filter, which reads _msg alone, in front of the
// delete pipe that ends base (the delete of the stored labels
// pushdownParseRisk adds for the name_extracted probes). VictoriaLogs merges
// a filter pipe that directly follows the query into the query's filters,
// which skip blocks through the token index and read the column whole
// (optimizeNoSubqueries in lib/logstorage/parser.go); behind the delete it
// runs row by row over every selected line. The delete does not touch _msg,
// so the filter keeps the lines it kept there, and the probe's own filter,
// which implies it, still runs after the delete. Only a delete that is the
// first pipe of base is passed (the filter must become the first pipe:
// anywhere else it is only evaluated twice); any other base is returned
// unchanged.
func filterAheadOfDelete(base, filter string) string {
	at := strings.LastIndex(base, " | delete ")
	if at < 0 || filter == "" || strings.Contains(base[:at], "|") {
		return base
	}
	for _, name := range strings.Split(base[at+len(" | delete "):], ",") {
		if name = strings.TrimSpace(name); name == "" || name == "_msg" || strings.ContainsAny(name, "|*()") {
			return base
		}
	}
	return base[:at] + " | filter " + filter + base[at:]
}

// detectedLevelStreamRisk reports whether a selected line belongs to a stream
// with a detected_level label. Loki keeps that label's stored value for
// detected_level (the derived level becomes detected_level_extracted), where
// the pipes of translator.BuildDetectedLevelChain overwrite the field with the
// derived one.
func (p *Proxy) detectedLevelStreamRisk(ctx context.Context, base string, start, end time.Time) (bool, error) {
	query := base + ` | filter _stream:{detected_level=~".+"} | limit 1`
	return p.statsPushdownRiskExists(ctx, query, start, end)
}

// detectedLevelKeyNames lists the body keys Loki reads a level from.
var detectedLevelKeyNames = translator.DetectedLevelFieldNames[1 : len(translator.DetectedLevelFieldNames)-1]

// detectedLevelNames is the alternation of the level key names, escaped.
var detectedLevelNames = func() string {
	names := make([]string, len(detectedLevelKeyNames))
	for i, name := range detectedLevelKeyNames {
		names[i] = regexp.QuoteMeta(name)
	}
	return strings.Join(names, "|")
}()

// detectedLevelJSONKey matches a level key of a JSON line, quoted and followed
// by a colon (a mention inside a string, such as "log level: high", does not
// match); detectedLevelLogfmtKey matches one of a logfmt line.
var (
	detectedLevelJSONKey   = `"(?:` + detectedLevelNames + `)"\s*:`
	detectedLevelLogfmtKey = `(?:^|\s)(?:` + detectedLevelNames + `)=`
)

// detectedLevelWordFilter passes the lines that hold a level key as a word,
// which VictoriaLogs answers from its token index.
func detectedLevelWordFilter() string {
	var words []string
	for _, name := range detectedLevelKeyNames {
		if !strings.Contains(name, ".") {
			words = append(words, name)
		}
	}
	return logsqlWordPrefilter(append(words, "level"))
}

// detectedLevelStoredFilter is the filter excluding the lines a stored level
// field decides, which the pipes read first, as Loki does.
func detectedLevelStoredFilter() string {
	if has := translator.BuildHasLevelFilter(translator.DetectedLevelFieldNames); has != "" {
		return " | filter !(" + has + ")"
	}
	return ""
}

// detectedLevelKeysRisk reports whether a selected line mentions a level key
// twice, holds a level value with an escape, or is read as logfmt although it
// starts with a brace. Loki takes the first level key in document order (and,
// for a value that is not a known spelling, scans the line), while the pipes
// of translator.BuildDetectedLevelChain read the keys in a fixed order: a line
// with two of them can be read differently. Loki reads a JSON value's raw
// bytes, so an escaped spelling (\u0069nfo) is no known level for it, where
// VictoriaLogs decodes it. A line is JSON for Loki when it starts with a brace
// and ends with a closing one: one that starts with a brace only is logfmt,
// which the chain does not unpack. A line starting with a brace is read for
// quoted keys, any other for logfmt keys. The patterns also match a mention
// inside a longer string, a superset that only costs the raw evaluator.
// The two-keys patterns run behind detectedLevelTwiceGate: they scan the rest
// of every line that holds a level key, which is every line of a body-only
// window, and only a line with two of them can match.
func (p *Proxy) detectedLevelKeysRisk(ctx context.Context, base string, start, end time.Time) (bool, error) {
	// The gate only narrows what the patterns run on, so a base too long for the
	// gated text, or one VictoriaLogs refuses as too long (an operator may have
	// lowered -search.maxQueryLen), gets the probe without it: the same verdict.
	if query := detectedLevelKeysQuery(base, true); len(query) <= vlDefaultMaxQueryLen {
		risky, err := p.statsPushdownRiskExists(ctx, query, start, end)
		var tooLong *queryTooLongError
		if !errors.As(err, &tooLong) {
			return risky, err
		}
	}
	return p.statsPushdownRiskExists(ctx, detectedLevelKeysQuery(base, false), start, end)
}

// queryTooLongError is VictoriaLogs' refusal of a query longer than -search.maxQueryLen.
type queryTooLongError struct{ error }

func (e *queryTooLongError) Unwrap() error { return e.error }

// detectedLevelEscapedValue matches a level key whose string value holds a backslash escape: the key, then no quote
// or backslash up to the backslash ([^"\\]* written with vlNotInRun). The probe runs it behind _msg:"\\", which every
// line it matches passes (it ends in a backslash), so VictoriaLogs runs it on the lines holding a backslash only.
var detectedLevelEscapedValue = detectedLevelJSONKey + `\s*"` + vlNotInRun(`"\\`) + `\\`

// exactAnyRune includes newline and stays exact when VictoriaLogs prints a
// regexp suffix. The assertion prevents RE2 from collapsing it into a dot.
// Use it before measuring probes whose byte budget includes these predicates.
const exactAnyRune = `(?:[^\n]|\n(?:\b|\B))`

// detectedLevelKeysQuery is the probe of detectedLevelKeysRisk, with the two-keys
// patterns behind detectedLevelTwiceGate or not.
func detectedLevelKeysQuery(base string, gated bool) string {
	const closed = `\}[\s\v\x{85}\p{Z}]*$`
	braced := strconv.Quote(translator.BracedLineRegexp)
	twice := func(key string) string { return `(?:\b|\B)` + key + exactAnyRune + "*" + key }
	twoKeys := "((_msg:~" + braced + " _msg:~" + strconv.Quote(twice(detectedLevelJSONKey)) + ")" +
		" or (-_msg:~" + braced + " _msg:~" + strconv.Quote(twice(detectedLevelLogfmtKey)) + "))"
	if gated {
		twoKeys = "(" + detectedLevelTwiceGate() + " " + twoKeys + ")"
	}
	return base + detectedLevelStoredFilter() + " | filter " + detectedLevelWordFilter() +
		" (" + twoKeys +
		" or (_msg:~" + braced + ` _msg:"\\" _msg:~` + strconv.Quote(detectedLevelEscapedValue) + ")" +
		" or (_msg:~" + braced + " -_msg:~" + strconv.Quote(closed) + " _msg:~" + strconv.Quote(detectedLevelLogfmtKey) + ")) | limit 1"
}

// detectedLevelTwiceGate passes the lines that hold two level keys, a superset
// of both two-keys patterns of detectedLevelKeysRisk: each occurrence they
// match is a key name between non-word characters (a quote, a space, the
// start of the line, an equals sign), which is a phrase of the name for
// VictoriaLogs, and the two do not overlap.
func detectedLevelTwiceGate() string { return logsqlTwiceFilter(detectedLevelKeyNames) }

// detectedLevelUnpackRisk reports whether a selected JSON line mentions a
// level key that unpack_json yields no value for: a key nested other than
// under log (Loki reads level keys at depth 0 and 1), a line VictoriaLogs
// does not parse as a whole (leading whitespace, text after the closing brace,
// a syntax error: Loki keeps the keys read before it), an array or a
// mention inside text. Loki reads such a key, the pipes of
// translator.BuildDetectedLevelChain do not.
func (p *Proxy) detectedLevelUnpackRisk(ctx context.Context, base string, start, end time.Time) (bool, error) {
	names := make([]string, len(detectedLevelKeyNames))
	empty := make([]string, len(detectedLevelKeyNames))
	for i, name := range detectedLevelKeyNames {
		names[i] = quoteLogsQLIdent(name)
		empty[i] = quoteLogsQLIdent("__lr_"+name) + `:=""`
	}
	query := base + detectedLevelStoredFilter() + " | filter " + detectedLevelWordFilter() +
		" _msg:~" + strconv.Quote(`^\s*\{(?s:.*)`+detectedLevelJSONKey) +
		" | unpack_json from _msg fields (" + strings.Join(names, ", ") + `) result_prefix "__lr_"` +
		" | filter " + strings.Join(empty, " ") + " | limit 1"
	return p.statsPushdownRiskExists(ctx, query, start, end)
}

// The probe verdicts (coveredWindowProbe) are remembered for
// -parse-risk-probe-cache-ttl, counted from the check of the oldest part of a
// window; coverage never extends past -parse-risk-probe-settle before now, so
// lines that arrive late for recent timestamps are still checked on the next
// request. A line that turns risky later than the settle horizon after its
// timestamp, into a window already remembered, is seen when the entry expires.
const (
	defaultParseRiskProbeCacheTTL = time.Hour
	defaultParseRiskProbeSettle   = 5 * time.Minute
)

// parseRiskProbeDuration resolves a Config value: 0 is the default, a
// negative value is an explicit zero (the flags' 0).
func parseRiskProbeDuration(v, def time.Duration) time.Duration {
	switch {
	case v == 0:
		return def
	case v < 0:
		return 0
	}
	return v
}

// cachedStatsPushdownRisk answers the parse-risk check for [start, end],
// remembering the window already found free of risky lines per tenant, query
// and field set, so a refresh or a wider range checks only the uncovered part
// (coveredWindowProbe). A window with a risky line is never cached.
//
// The probes of the labels (parse differences of the grouped fields) and the
// level probes (lines the detected_level pipes read differently) are
// remembered apart: the stored-level attempt and the chain, which the same
// request asks one after the other, share the label probes, and only the chain
// asks for the level probes. A verdict is risky if either is.
func (p *Proxy) cachedStatsPushdownRisk(ctx context.Context, parser, base string, fields []string, stored map[string]string, errorFilters []string, levelRisk bool, start, end time.Time) (bool, error) {
	spelled := make([]string, len(fields))
	for i, field := range fields {
		spelled[i] = field
		if vl, ok := stored[field]; ok {
			spelled[i] += "=" + vl
		}
	}
	labels := func(ctx context.Context) (bool, error) {
		// A clean result restricted to one stored value says nothing
		// about a different value on the same field.
		restriction, _ := ctx.Value(phasedJSONProbe{}).(string)
		key := "stats-pushdown-risk:v6:" + getOrgID(ctx) + ":" + parser + ":" + strings.Join(spelled, ",") + ":" + strings.Join(errorFilters, ",") + ":" + base + riskRestriction(ctx) + nestedValueGuardsVerdictKey(ctx) + "\n" + restriction
		return p.rememberedRisk(ctx, key, start, end, func(from, to time.Time, seen *logfmtCandidatesState) []func(context.Context) (bool, error) {
			probes := []func(context.Context) (bool, error){
				func(ctx context.Context) (bool, error) {
					if len(errorFilters) == 0 {
						return false, nil
					}
					return p.statsPushdownStoredFieldRisk(ctx, parser, base, errorFilters, stored, from, to)
				},
			}
			// A plan that only derives detected_level has no label to probe.
			fieldParser := parser
			if len(fields) == 0 {
				fieldParser = ""
			}
			if fieldParser != "" {
				probes = append(probes, func(ctx context.Context) (bool, error) {
					return p.extractedBothKeysRisk(ctx, fieldParser, base, fields, from, to)
				})
			}
			switch fieldParser {
			case "json":
				probes = append(probes,
					func(ctx context.Context) (bool, error) {
						return p.orderedJSONPartialParseRisk(ctx, base, fields, stored, from, to)
					},
					func(ctx context.Context) (bool, error) {
						return p.orderedJSONKeySpellingRisk(ctx, base, fields, stored, from, to)
					})
			case "logfmt":
				probes = append(probes, func(ctx context.Context) (bool, error) {
					risky, held, err := p.logfmtParseRisk(ctx, base, fields, stored, from, to, seen.before)
					seen.add(held)
					return risky, err
				})
			}
			return probes
		})
	}
	if !levelRisk {
		return labels(ctx)
	}
	levels := func(ctx context.Context) (bool, error) {
		key := "stats-pushdown-risk:v5:level:" + getOrgID(ctx) + ":" + base + riskRestriction(ctx)
		return p.rememberedRisk(ctx, key, start, end, func(from, to time.Time, _ *logfmtCandidatesState) []func(context.Context) (bool, error) {
			return []func(context.Context) (bool, error){
				func(ctx context.Context) (bool, error) { return p.detectedLevelStreamRisk(ctx, base, from, to) },
				func(ctx context.Context) (bool, error) { return p.detectedLevelKeysRisk(ctx, base, from, to) },
				func(ctx context.Context) (bool, error) { return p.detectedLevelUnpackRisk(ctx, base, from, to) },
			}
		})
	}
	return anyRisk(ctx, []func(context.Context) (bool, error){labels, levels})
}

// What the logfmt parse-risk probe found in the parts of a remembered verdict's
// window (logfmtParseRisk): only windows without a candidate line, or one with
// a candidate line. A verdict without either mark had no logfmt probe.
const (
	logfmtCandidatesClean = "logfmt-clean"
	logfmtCandidatesSeen  = "logfmt-candidates"
)

// logfmtCandidatesState carries the mark of the parts checked before (before)
// to the probes of a part and collects what they found.
type logfmtCandidatesState struct {
	before string
	mu     sync.Mutex
	after  string
}

// add merges what a probe found: a candidate line anywhere marks the window.
func (s *logfmtCandidatesState) add(held string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.after != logfmtCandidatesSeen {
		s.after = held
	}
}

// rememberedRisk runs the probes of the parts of [start, end] that the verdict
// under key does not cover (coveredWindowProbe). The verdict remembers what
// the logfmt probe found (logfmtCandidatesState), which only decides how that
// probe is sent for the parts checked later.
func (p *Proxy) rememberedRisk(ctx context.Context, key string, start, end time.Time, probes func(from, to time.Time, seen *logfmtCandidatesState) []func(context.Context) (bool, error)) (bool, error) {
	_, risky, err := p.coveredWindowProbe(ctx, key, start, end, func(from, to time.Time, acc string) (string, bool, error) {
		seen := &logfmtCandidatesState{before: acc, after: acc}
		risky, err := anyRisk(ctx, probes(from, to, seen))
		seen.mu.Lock()
		defer seen.mu.Unlock()
		return seen.after, risky, err
	})
	return risky, err
}

// anyRisk runs the probes beside each other, one round trip. The first risky
// verdict (or error) decides; the other probes are cancelled, and waited for
// only until they return, so none outlives the request. A request marked by
// deterministicProbes waits for every probe and reads the verdicts in the
// probes' order.
func anyRisk(ctx context.Context, probes []func(context.Context) (bool, error)) (bool, error) {
	type result struct {
		i     int
		risky bool
		err   error
	}
	probeCtx, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	defer func() {
		cancel()
		running.Wait()
	}()
	results := make(chan result, len(probes))
	for i, probe := range probes {
		running.Go(func() {
			risky, err := probe(probeCtx)
			results <- result{i, risky, err}
		})
	}
	if deterministicProbes(ctx) {
		running.Wait()
		ordered := make([]result, len(probes))
		for range probes {
			r := <-results
			ordered[r.i] = r
		}
		for _, r := range ordered {
			if r.err != nil || r.risky {
				return r.risky, r.err
			}
		}
		return false, nil
	}
	for range probes {
		r := <-results
		if r.err != nil || r.risky {
			return r.risky, r.err
		}
	}
	return false, nil
}

// statsPushdownRiskExists runs a `| limit 1` risk query over [start, end] and
// reports whether it matched a line.
func (p *Proxy) statsPushdownRiskExists(ctx context.Context, query string, start, end time.Time) (bool, error) {
	if restriction := riskRestriction(ctx); restriction != "" {
		if head, ok := strings.CutSuffix(query, " | limit 1"); ok {
			query = head + restriction + " | limit 1"
		}
	}
	params := url.Values{"query": {query}, "start": {start.UTC().Format(time.RFC3339Nano)}, "end": {end.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano)}}
	if f := p.placeholderRiskFilter(); f != "" {
		params.Set("extra_filters", f)
	}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		err := p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
		if resp.StatusCode == http.StatusBadRequest && bytes.Contains(body, []byte("-search.maxQueryLen")) {
			err = &queryTooLongError{err}
		}
		return false, err
	}
	head, err := io.ReadAll(io.LimitReader(resp.Body, 64))
	if err != nil {
		return false, err
	}
	return strings.TrimSpace(string(head)) != "", nil
}

// cloneMetricQueryRequest retains the admitted request's immutable tenant and
// authentication context while replacing the expression in every parsed view.
// Parent and child URL/form maps must not alias during recursive evaluation.
func cloneMetricQueryRequest(r *http.Request, query string) *http.Request {
	child := r.Clone(r.Context())
	_ = child.ParseForm()
	child.Form = cloneURLValues(child.Form)
	child.PostForm = cloneURLValues(child.PostForm)
	child.Form.Set("query", query)
	if child.Method == http.MethodPost {
		child.PostForm.Set("query", query)
	}
	params := child.URL.Query()
	params.Set("query", query)
	child.URL.RawQuery = params.Encode()
	return child
}

func compileOrderedJSONStage(stage logqlpkg.Stage) (orderedJSONStage, bool) {
	var out orderedJSONStage
	switch s := stage.(type) {
	case *logqlpkg.ParserStage:
		out.logfmt = s.Type == logqlpkg.ParserLogfmt && s.Param == ""
		out.parser = out.logfmt || (s.Type == logqlpkg.ParserJSON && s.Param == "")
		return out, out.parser
	case *logqlpkg.LabelFilterStage:
		condition, ok := compileOrderedJSONLabelFilter(s)
		out.filter = &condition
		return out, ok
	case *logqlpkg.LineFilterStage:
		var err error
		out.line, err = orderedJSONLineFilter(s)
		return out, err == nil
	case *logqlpkg.DropStage:
		return compileOrderedJSONFields(s.Labels, s.Matchers, false)
	case *logqlpkg.KeepStage:
		return compileOrderedJSONFields(s.Labels, s.Matchers, true)
	default:
		return out, false
	}
}

// compileOrderedJSONLabelFilter is the condition of a label filter stage the
// plan evaluates: one string comparison (=, !=, =~, !~) or one ip("...")
// comparison (=, !=). A group, a compound expression and a numeric, duration or
// bytes comparison are not (ok is false), nor is an ip() filter on
// detected_level, which the level pipes compare as a stored word.
func compileOrderedJSONLabelFilter(stage *logqlpkg.LabelFilterStage) (condition translator.DropCondition, ok bool) {
	expr, ok := orderedLabelFilterExpr(stage)
	if !ok {
		return condition, false
	}
	var err error
	if expr.Kind == logqlpkg.LabelFilterValueIP {
		condition, err = translator.NewIPLabelFilterCondition(expr.Name, expr.Value, expr.Cmp == "!=")
	} else {
		cmp, value := literalRegexpMatcher(expr.Cmp, expr.Value)
		condition, err = translator.NewLabelFilterCondition(expr.Name, cmp, value)
	}
	return condition, err == nil
}

// literalRegexpMatcher is a label matcher with a regexp that only spells a literal string, written as the exact
// matcher it is: Loki anchors a label regexp at both ends (`=~"ErrX"` matches the value ErrX and nothing else), so the
// plan's stats pushdown, value restriction and nested value guard take it as `="ErrX"`. Any other matcher is
// returned as it is: a meta character, a case-insensitive flag, an empty pattern.
func literalRegexpMatcher(cmp, value string) (string, string) {
	if cmp != "=~" && cmp != "!~" || value == "" {
		return cmp, value
	}
	re, err := syntax.Parse(value, syntax.Perl)
	if err != nil || re.Op != syntax.OpLiteral || re.Flags&syntax.FoldCase != 0 {
		return cmp, value
	}
	if cmp == "=~" {
		return "=", string(re.Rune)
	}
	return "!=", string(re.Rune)
}

func orderedLabelFilterExpr(stage *logqlpkg.LabelFilterStage) (*logqlpkg.LabelFilterExpr, bool) {
	expr := stage.Expr
	if expr == nil {
		expr, _ = logqlpkg.ParseLabelFilterExpr(stage.Raw)
	}
	if expr == nil || !expr.IsLeaf() || strings.HasPrefix(stage.Raw, "(") {
		return nil, false
	}
	switch expr.Kind {
	case logqlpkg.LabelFilterValueString:
		return expr, slices.Contains([]string{"=", "!=", "=~", "!~"}, expr.Cmp)
	case logqlpkg.LabelFilterValueIP:
		return expr, (expr.Cmp == "=" || expr.Cmp == "!=") && expr.Name != detectedLevelLabel
	default:
		return nil, false
	}
}

// parseLogfmt extracts the line's logfmt pairs the way Loki's decoder does (lokiLogfmtPairs), so a `| logfmt` plan
// has an exact evaluator for lines VictoriaLogs reads differently (a tab separator, an escaped quote in a quoted
// value). As Loki's parser: a key is sanitized into a label name, a quoted value is unescaped, an empty value sets
// no label, the first of duplicate keys wins, and a key that collides with a stream label or structured metadata
// is named name_extracted (the stored value keeps the name).
func (plan *orderedJSONMetricPlan) parseLogfmt(line string, collisions, labels map[string]string, extracted map[string]bool) error {
	var err error
	lokiLogfmtPairs(line, func(key, value string) {
		if err != nil || value == "" {
			return
		}
		name := orderedJSONLabelName(key, true)
		if _, exists := collisions[name]; exists {
			name += extractedSuffix
		}
		if name == "" || plan.required != nil && !plan.required[name] || extracted[name] || plan.skipsParsedErrorKey(name) {
			return
		}
		if plan.mixedParsers && plan.required == nil && (len(extracted) >= 1024 || len(name) > 1024 || len(value) > 64<<10) {
			err = errOrderedJSONComplexity
			return
		}
		value = lokiLabelValue(value)
		labels[name], extracted[name] = value, true
		if !plan.acceptExtractedLabel(name, value) {
			err = errOrderedJSONFilterRejected
		}
	})
	return err
}

// orderedJSONLineFilter is the row evaluator's line filter. It runs an `or` chain the plan declares
// (lower.LineFilterChain), keeping a line one of its operands matches under a positive filter (`|=`, `|~`) and a line
// none of them matches under a negative one (`!=`, `!~`), and refuses any other chain and a pattern filter.
func orderedJSONLineFilter(stage *logqlpkg.LineFilterStage) (func(string) bool, error) {
	if stage.IP {
		return nil, fmt.Errorf("IP filter requires the native pipeline path")
	}
	if len(stage.Or) != 0 && !lower.LineFilterChain(stage) {
		return nil, fmt.Errorf("line filter chain the plan does not declare")
	}
	operands := make([]string, 0, 1+len(stage.Or))
	operands = append(operands, stage.Value)
	for _, alt := range stage.Or {
		operands = append(operands, alt.Value)
	}
	matchers := make([]func(string) bool, 0, len(operands))
	switch stage.Op {
	case logqlpkg.LineFilterContains, logqlpkg.LineFilterExcludes:
		for _, operand := range operands {
			matchers = append(matchers, func(line string) bool { return strings.Contains(line, operand) })
		}
	case logqlpkg.LineFilterMatchRe, logqlpkg.LineFilterExcludeRe:
		for _, operand := range operands {
			re, err := regexp.Compile("(?s)" + operand)
			if err != nil {
				return nil, err
			}
			matchers = append(matchers, re.MatchString)
		}
	default:
		return nil, fmt.Errorf("unsupported line filter")
	}
	keep := stage.Op != logqlpkg.LineFilterExcludes && stage.Op != logqlpkg.LineFilterExcludeRe
	if len(matchers) == 1 {
		match := matchers[0]
		return func(line string) bool { return match(line) == keep }, nil
	}
	return func(line string) bool {
		return slices.ContainsFunc(matchers, func(match func(string) bool) bool { return match(line) }) == keep
	}, nil
}

func compileOrderedJSONFields(labels []string, matchers []logqlpkg.DropMatcher, keep bool) (orderedJSONStage, bool) {
	out := orderedJSONStage{fields: make(map[string]bool), keep: keep}
	for _, label := range labels {
		out.fields[label] = true
	}
	for _, m := range matchers {
		condition, err := translator.NewDropCondition(m.Name, m.Op, m.Value)
		if err != nil {
			return out, false
		}
		out.match = append(out.match, condition)
	}
	return out, true
}

func (plan *orderedJSONMetricPlan) setParserHints() {
	// Match Loki's count/bytes sample extractor hints: without grouping cannot
	// determine required labels, while sum without labels may skip parsing.
	if !plan.aggregated || (plan.grouping != nil && plan.grouping.Without) {
		// Loki retains simple label-filter parser hints when all labels are
		// needed. These can reject a row during extraction, before later drops.
		for _, stage := range plan.stages {
			if stage.filter != nil {
				plan.earlyFilters = append(plan.earlyFilters, *stage.filter)
			}
		}
		return
	}
	plan.required = make(map[string]bool)
	if plan.grouping != nil {
		for _, label := range plan.grouping.Labels {
			plan.required[label] = true
		}
	}
	for _, stage := range plan.stages {
		if stage.filter != nil {
			plan.required[stage.filter.Field] = true
		}
	}
	plan.noLabels = len(plan.required) == 0
	plan.preserveError = plan.required["__error__"]
	originalRequired := make([]string, 0, len(plan.required))
	for label := range plan.required {
		originalRequired = append(originalRequired, label)
	}
	for _, label := range originalRequired {
		if strings.HasSuffix(label, "_extracted") {
			plan.required[strings.TrimSuffix(label, "_extracted")] = true
		}
	}
}

// withoutGroupingHints sets the parser hints of the plan's range as the query the client sent reads them, when the
// grouping is keepSeriesGrouping's synthetic one under a sum with no label (foldsKeepGrouping): Loki needs no label of
// the range then but those its filters read, so its parser skips every line (no JSONParserErr) when none is needed.
// The plan still groups the rows by the kept labels; with no label extracted they fall into one series, whose sum is
// the client's answer.
func (plan *orderedJSONMetricPlan) withoutGroupingHints() {
	grouping := plan.grouping
	plan.grouping = nil
	plan.earlyFilters = nil
	plan.setParserHints()
	plan.grouping = grouping
	plan.setMixedProjectionLabel()
}

// setMixedProjectionLabel narrows only the mutable parser labels. Collision
// provenance and raw metadata validation still use the complete original base.
func (plan *orderedJSONMetricPlan) setMixedProjectionLabel() {
	plan.projectedLabel = ""
	if !plan.mixedParsers || !plan.aggregated || plan.grouping == nil || plan.grouping.Without ||
		len(plan.grouping.Labels) != 1 || len(plan.required) != 1 || plan.mixedErrorsCanSurvive ||
		plan.derivesLevel || len(plan.preLevelFilters) != 0 || plan.preserveError {
		return
	}
	key := plan.grouping.Labels[0]
	if key == "" || strings.HasPrefix(key, "__") || strings.HasSuffix(key, extractedSuffix) ||
		key == "service_name" || key == detectedLevelLabel || !plan.required[key] || !plan.mixedProjectionStages(key) {
		return
	}
	plan.projectedLabel = key
}

func (plan *orderedJSONMetricPlan) mixedProjectionStages(key string) bool {
	if len(plan.stages) != 4 {
		return false
	}
	first, second, drop, filter := plan.stages[0], plan.stages[1], plan.stages[2], plan.stages[3]
	return first.parser && !first.logfmt && first.jsonField == key && second.parser && second.logfmt &&
		!drop.keep && len(drop.match) == 0 && len(drop.fields) == 2 &&
		drop.fields["__error__"] && drop.fields["__error_details__"] &&
		filter.filter != nil && filter.filter.Field == key && filter.filter.Op == "!=" && filter.filter.Value == ""
}

// orderedJSONPipelineError is Loki's pipeline error. series, when set, is the failing sample's labels the message
// names: a route that runs stages after the read that failed (the template pipeline's label-only stages) names the
// series they make of it (templatePrefixErrorSlot).
type orderedJSONPipelineError struct {
	message string
	series  map[string]string
	// at is the evaluation (Unix ns) whose window first reads a failing entry, when the reader that raised the
	// error knows it (0 otherwise).
	at int64
}

func (e *orderedJSONPipelineError) Error() string { return e.message }

// failingAt is e raised at the evaluation at (Unix ns).
func (e *orderedJSONPipelineError) failingAt(at int64) *orderedJSONPipelineError {
	c := *e
	c.at = at
	return &c
}

// lokiSeriesString renders labels as Loki's labels.Labels.String(): sorted
// by name, `{a="1", b="2"}`, values Go-quoted.
func lokiSeriesString(labels map[string]string) string {
	names := make([]string, 0, len(labels))
	for name := range labels {
		names = append(names, name)
	}
	sort.Strings(names)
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

// lokiPipelineError is Loki v3.7.7's error for a metric sample that carries
// __error__ (its pipeline error), with the sample's series.
func lokiPipelineError(labels map[string]string) *orderedJSONPipelineError {
	return lokiPipelineErrorLabels(labels, false)
}

func lokiPipelineErrorLabels(labels map[string]string, sourcePreserveLabel bool) *orderedJSONPipelineError {
	series := make(map[string]string, len(labels))
	for name, value := range labels {
		if name != "__preserve_error__" || sourcePreserveLabel {
			series[name] = value
		}
	}
	errorType := lokiPipelineErrorType(labels["__error__"])
	return &orderedJSONPipelineError{series: series, message: fmt.Sprintf(
		"pipeline error: '%s' for series: '%s'.\n"+
			"Use a label filter to intentionally skip this error. (e.g | __error__!=\"%s\").\n"+
			"To skip all potential errors you can match empty errors.(e.g __error__=\"\")\n"+
			"The label filter can also be specified after unwrap. (e.g | unwrap latency | __error__=\"\" )\n",
		errorType, lokiSeriesString(series), errorType)}
}

// lokiPipelineErrorType preserves the error kind Loki exposes. A numeric
// pipeline can also retain a source __error__ key (recorded numeric-filter
// oracle), so non-empty values are not limited to generated parser constants.
func lokiPipelineErrorType(value string) string {
	switch value {
	case "LogfmtParserErr":
		return "LogfmtParserErr"
	case "SampleExtractionErr":
		return "SampleExtractionErr"
	case "LabelFilterErr":
		return "LabelFilterErr"
	case "TemplateFormatErr":
		return "TemplateFormatErr"
	case "":
		return "JSONParserErr"
	default:
		return value
	}
}

// failsOnUnparsedLine reports whether a selected line that is not a JSON
// object reaches the aggregation with __error__, which fails the query in
// Loki: the parser runs (labels are required), no stage drops __error__, no
// label filter rejects the empty value an unparsed line has for its key, and
// the error is not the grouped label itself.
func (plan *orderedJSONMetricPlan) failsOnUnparsedLine() bool {
	if plan.mixedParsers || plan.parser != "json" || plan.noLabels || plan.preserveError {
		return false
	}
	parsed := false
	for _, stage := range plan.stages {
		switch {
		case stage.parser:
			parsed = true
		case stage.filter != nil:
			if parsed && !stage.filter.Matches("") {
				return false
			}
		case !stage.keep && stage.fields["__error__"]:
			if parsed {
				return false
			}
		}
	}
	return parsed
}

// unparsedLinePipelineError returns Loki's pipeline error for the first
// selected line that is not a JSON object, or nil when there is none, so a
// query Loki fails is answered without reading the rows the raw evaluator
// would otherwise scan up to the first such line. Only lines Loki evaluates
// count: the lookup covers the windows of the evaluations at start,
// start+step, ... up to end (the last may fall before end), and runs only
// when the step is not wider than the window, so no line falls between two
// windows.
//
// Loki fails at the first step whose window holds such a line and names a
// series of that step (quality/pipeline-error-series-chosen-at-random). The
// lookup's `limit 1` row is any row of the window, so when it would answer the
// error and lies after the first step's window, a row of the first step's
// window, or else the earliest row of the window, is looked up and named
// instead: either lies in the window of the first step that holds one (each
// step's window reaches back at least one step).
func (p *Proxy) unparsedLinePipelineError(ctx context.Context, plan *orderedJSONMetricPlan, query string, start, end time.Time, step time.Duration) (error, error) {
	if !plan.failsOnUnparsedLine() || step > plan.window || step <= 0 {
		return nil, nil
	}
	// The strict split's risk check may have read this row already
	// (ordered_json_unparsed_row.go).
	from, to := unparsedLineWindow(start, end, step, plan.window)
	found, err := p.unparsedLineRowFor(ctx, unparsedLineLookup(query), from, to)
	if err != nil || found.Row == nil {
		return nil, err
	}
	pipelineErr, err := p.unparsedRowPipelineError(ctx, plan, found.Row)
	if err != nil || pipelineErr == nil || found.E || found.timed && found.T <= start.UnixNano() {
		return pipelineErr, err
	}
	row, err := p.firstStepUnparsedLineRow(ctx, query, from, start, to, found)
	if err != nil || row == nil {
		return nil, err
	}
	// nil when the row is one a level filter rejects: the row evaluator then
	// finds the first failing line itself.
	return p.unparsedRowPipelineError(ctx, plan, row)
}

// unparsedRowPipelineError returns Loki's pipeline error for one row the
// unparsed-line lookup found, nil when Loki's pipeline does not fail on it.
func (p *Proxy) unparsedRowPipelineError(ctx context.Context, plan *orderedJSONMetricPlan, line []byte) (error, error) {
	var row map[string]string
	if err := json.Unmarshal(line, &row); err != nil {
		return nil, fmt.Errorf("invalid backend metric row: %w", err)
	}
	desc := p.logQueryStreamDescriptor(p.labelsFor(ctx), row["_stream"], row["level"], map[string]map[string]string{}, map[string]cachedLogQueryStreamDescriptor{})
	base, err := p.orderedJSONBaseLabels(row, desc, map[string][]metadataFieldExposure{})
	if err != nil {
		return nil, err
	}
	// The lookup reads the rows a filter on the level can let through; the one
	// it finds may be a row the filter rejects, which Loki never parses.
	if !p.acceptJSONErrorLevel(plan, base, row, desc) {
		return nil, nil
	}
	labels, keep, err := plan.processWithContext(ctx, p.placeholderRowLine(row, desc.rawLabels), base, desc.finalLabels(), row)
	if err != nil || !keep || labels["__error__"] == "" {
		return nil, err
	}
	return lokiPipelineError(labels), nil
}

// A surviving pipeline error includes Loki's ingest metadata even when the
// aggregation never reads it. Supply a missing level before replaying the
// failing row so each parser, keep and drop sees the original label set.
func (plan *orderedJSONMetricPlan) processMetricRow(ctx context.Context, line string, row, base map[string]string, desc cachedLogQueryStreamDescriptor, levels *logRowLevels) (map[string]string, bool, error) {
	labels, keep, err := plan.processWithContext(ctx, line, base, desc.translatedLabels, row)
	if err == nil && keep && plan.mixedErrorsCanSurvive && labels["__error__"] != "" && labels["__preserve_error__"] != "true" && base[detectedLevelName(desc.streamLabels)] == "" {
		withDerivedLevel(base, levels.stringRow(row, levels.streamLabels(row["_stream"], desc.streamLabels)), desc.streamLabels)
		return plan.processWithContext(ctx, line, base, desc.translatedLabels, row)
	}
	return labels, keep, err
}

func (plan *orderedJSONMetricPlan) process(line string, base map[string]string) (map[string]string, bool, error) {
	return plan.processWithStreamLabels(line, base, base)
}

func (plan *orderedJSONMetricPlan) processWithStreamLabels(line string, base, streamLabels map[string]string) (map[string]string, bool, error) {
	return plan.processWithContext(context.Background(), line, base, streamLabels, base)
}

func (plan *orderedJSONMetricPlan) mutableLabels(base map[string]string) map[string]string {
	key := plan.projectedLabel
	if key == "" {
		return cloneStringMap(base)
	}
	labels := make(map[string]string, 1)
	if value, present := base[key]; present {
		labels[key] = value
	}
	return labels
}

func (plan *orderedJSONMetricPlan) processWithContext(ctx context.Context, line string, base, streamLabels, rawFields map[string]string) (map[string]string, bool, error) {
	labels := plan.mutableLabels(base)
	bodyProjection, bodyProjectionReady := false, false
	metadata := make(map[string]bool)
	if !plan.mixedParsers {
		for name := range base {
			if _, isStream := streamLabels[name]; !isStream {
				metadata[name] = true
			}
		}
	}
	extracted := make(map[string]bool)
	for _, stage := range plan.stages {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		switch {
		case stage.parser && !stage.unpack:
			if !plan.noLabels && (plan.required == nil || len(extracted) != len(plan.required)) {
				if plan.mixedParsers && len(line) > 1<<20 {
					return nil, false, errOrderedJSONComplexity
				}
				// Both stages reserve the original stream and metadata names, even
				// if an intervening projection removed their visible values.
				collisions := base
				if !plan.mixedParsers {
					collisions = cloneStringMap(streamLabels)
					for name := range metadata {
						collisions[name] = labels[name]
					}
				}
				if stage.logfmt {
					if err := plan.parseLogfmt(line, collisions, labels, extracted); err != nil {
						if errors.Is(err, errOrderedJSONFilterRejected) {
							return nil, false, nil
						}
						return nil, false, err
					}
					continue
				}
				_, fieldCollision := collisions[stage.jsonField]
				if !bodyProjectionReady && (stage.jsonField == "" || fieldCollision) {
					bodyProjection = storedJSONBodyFieldProjection(line, rawFields, streamLabels)
					bodyProjectionReady = true
				}
				if stage.jsonField != "" {
					if err := plan.parseExplicitJSONField(stage.jsonField, line, collisions, streamLabels, bodyProjection, labels, extracted); err != nil {
						return nil, false, err
					}
					continue
				}
				if err := plan.parseJSON(line, collisions, streamLabels, bodyProjection, labels, extracted); err != nil {
					if errors.Is(err, errOrderedJSONFilterRejected) {
						return nil, false, nil
					}
					return nil, false, err
				}
			}
		case stage.filter != nil:
			if !stage.filter.Matches(rowFilterValue(stage.filter.Field, labels)) {
				return nil, false, nil
			}
		case stage.line != nil:
			if !stage.line(line) {
				return nil, false, nil
			}
		default:
			var err error
			if line, err = plan.applyRowStage(stage, line, labels, metadata); err != nil {
				return nil, false, err
			}
		}
	}
	plan.finishRowLabels(labels)
	return labels, true, nil
}

// rowFilterValue is the value a label filter reads from a row's labels: for __error__ and __error_details__ the error
// a parser of the plan set (generatedErrorKey), never a key of the line named alike.
func rowFilterValue(field string, labels map[string]string) string {
	switch field {
	case errorLabel:
		return labels[generatedErrorKey]
	case errorDetailsLabel:
		return labels[generatedErrorDetailsKey]
	}
	return labels[field]
}

// finishRowLabels removes the parser's error keys from a row's labels once its stages ran. Without a parser error the
// sample keeps only the labels its grouping names, so a key of the line named __error__ outside it leaves no error on
// the series (semantics/json-key-named-error-label).
func (plan *orderedJSONMetricPlan) finishRowLabels(labels map[string]string) {
	if labels[generatedErrorKey] == "" {
		for _, name := range []string{errorLabel, errorDetailsLabel} {
			if plan.groupingDrops(name) {
				delete(labels, name)
			}
		}
	}
	delete(labels, generatedErrorKey)
	delete(labels, generatedErrorDetailsKey)
}

// groupingDrops reports whether an aggregation's grouping, which Loki applies to each sample when no parser error is
// set, leaves out the label name.
func (plan *orderedJSONMetricPlan) groupingDrops(name string) bool {
	if !plan.aggregated {
		return false
	}
	if plan.grouping == nil {
		return true
	}
	return slices.Contains(plan.grouping.Labels, name) == plan.grouping.Without
}

// applyRowStage is a stage of a row that neither parses keys nor filters: an unpack, of which only the parser error
// is read and whose `_entry` the later stages read in place of a packed line, or a drop or a keep, which also forgets
// the metadata labels it removed. It returns the line the later stages read.
func (plan *orderedJSONMetricPlan) applyRowStage(stage orderedJSONStage, line string, labels map[string]string, metadata map[string]bool) (string, error) {
	if stage.unpack {
		if err := plan.recordJSONError(labels, unpackLineError(line)); err != nil {
			return line, err
		}
		if labels["__error__"] == "" {
			line = unpackedLine(line)
		}
		return line, nil
	}
	applyOrderedJSONFields(stage, labels)
	for name := range metadata {
		if _, exists := labels[name]; !exists {
			delete(metadata, name)
		}
	}
	return line, nil
}

func applyOrderedJSONFields(stage orderedJSONStage, labels map[string]string) {
	if stage.keep && len(stage.fields) == 0 && len(stage.match) == 0 {
		return
	}
	for key, value := range labels {
		name := key
		switch key {
		case generatedErrorKey:
			name = errorLabel // a drop of __error__ drops the parser's error too
		case generatedErrorDetailsKey:
			name = errorDetailsLabel
		}
		if stage.keep && (name == "__error__" || name == "__error_details__" || name == "__preserve_error__") {
			continue
		}
		matched := stage.fields[name]
		for _, condition := range stage.match {
			matched = matched || (condition.Field == name && condition.Matches(value))
		}
		if matched != stage.keep {
			delete(labels, key)
		}
	}
}

var errOrderedJSONHintsComplete = errors.New("required JSON labels extracted")

var errOrderedJSONFilterRejected = errors.New("JSON label filter rejected row")

var errOrderedJSONComplexity = errors.New("JSON metric parser depth or field limit exceeded")

// Only infer an ingestion-time JSON body projection when every non-stream VL
// field names a scalar in the body. At least two fields must match: one
// equal-valued metadata field alone is insufficient evidence of projection.
// An extra field is evidence of structured metadata, so preserve Loki's
// collision suffixes for the whole row.
func storedJSONBodyFieldProjection(line string, rawFields, streamLabels map[string]string) bool {
	regularFields := 0
	for name := range rawFields {
		if isVLInternalField(name) || name == "_stream_id" {
			continue
		}
		if _, isStream := streamLabels[name]; isStream {
			continue
		}
		regularFields++
	}
	if regularFields < 2 {
		return false
	}
	matched := 0
	valid := true
	err := jsonparser.ObjectEach([]byte(line), func(key, _ []byte, kind jsonparser.ValueType, _ int) error {
		name := orderedJSONLabelName(string(key), true)
		if _, isStream := streamLabels[name]; isStream {
			return nil
		}
		if name == "" || kind != jsonparser.String && kind != jsonparser.Number && kind != jsonparser.Boolean {
			valid = false
			return nil
		}
		if _, exists := rawFields[name]; !exists {
			valid = false
			return nil
		}
		matched++
		return nil
	})
	return err == nil && valid && matched == regularFields
}

// parseExplicitJSONField reads only the listed field. Loki's expression parser
// leaves non-JSON lines for the next parser with an error, and supplies an empty
// value when a JSON line lacks the key.
func (plan *orderedJSONMetricPlan) parseExplicitJSONField(name, line string, base, streamLabels map[string]string, projection bool, labels map[string]string, extracted map[string]bool) error {
	if len(line) == 0 || line[0] != '{' && line[0] != '[' && line[0] != '"' {
		return plan.recordJSONError(labels, jsonparser.MalformedObjectError)
	}
	value := jsonLineValue([]byte(line), []string{name})
	if len(value) > 64<<10 {
		return errOrderedJSONComplexity
	}
	if strings.ContainsRune(value, utf8.RuneError) {
		// Loki's expression parser leaves object JSON as raw label text;
		// strings and arrays normalize replacement characters instead.
		// Keep the distinction until final metric labels are selected.
		_, kind, _, err := jsonparser.Get([]byte(line), name)
		if err == nil && kind != jsonparser.Object {
			value = lokiLabelValue(value)
		}
	}
	if stored, exists := base[name]; exists {
		if _, stream := streamLabels[name]; stream || !projection || stored != value {
			name += extractedSuffix
		}
	}
	if plan.required[name] && !extracted[name] {
		labels[name], extracted[name] = value, true
	}
	return nil
}

func (plan *orderedJSONMetricPlan) parseJSON(line string, base, streamLabels map[string]string, bodyProjection bool, labels map[string]string, extracted map[string]bool) error {
	if len(line) > 1<<20 {
		return errOrderedJSONComplexity
	}
	fields := 0
	var walk func([]byte, string, int) error
	walk = func(data []byte, prefix string, depth int) error {
		if depth > 64 {
			return errOrderedJSONComplexity
		}
		return jsonparser.ObjectEach(data, func(key, value []byte, kind jsonparser.ValueType, _ int) error {
			if plan.required == nil {
				fields++
				if fields > 1024 {
					return errOrderedJSONComplexity
				}
			}
			name := orderedJSONLabelName(string(key), prefix == "")
			if name == "" && prefix == "" && kind != jsonparser.Object {
				return nil
			}
			if name == "" {
				name = prefix
			} else if prefix != "" {
				name = prefix + "_" + name
			}
			if !plan.wantsJSONField(name, kind, base) {
				return nil
			}
			if plan.required != nil {
				fields++
			}
			if fields > 1024 || len(name) > 1024 || len(value) > 64<<10 && kind != jsonparser.Object {
				return errOrderedJSONComplexity
			}
			if kind == jsonparser.Object {
				return walk(value, name, depth+1)
			}
			if !orderedJSONScalarType(kind) {
				return nil
			}
			decoded := orderedJSONScalar(value, kind)
			if stored, exists := base[name]; exists {
				_, streamCollision := streamLabels[name]
				// VL may store a JSON body key as a field at ingestion; parsing
				// that same value again is not a second Loki label. A stream
				// label or a different stored value is a real collision.
				// Equal-valued structured metadata and a body key are
				// indistinguishable after VL has flattened the row.
				if streamCollision || !bodyProjection || stored != decoded {
					name += extractedSuffix
				}
			}
			if (plan.required != nil && !plan.required[name]) || extracted[name] || plan.skipsParsedErrorKey(name) {
				return nil
			}
			labels[name], extracted[name] = decoded, true
			if !plan.acceptExtractedLabel(name, decoded) {
				return errOrderedJSONFilterRejected
			}
			if plan.required != nil && len(extracted) == len(plan.required) {
				return errOrderedJSONHintsComplete
			}
			return nil
		})
	}
	return plan.recordJSONError(labels, walk([]byte(line), "", 0))
}

// skipsParsedErrorKey reports a key of a line that sanitizes to __error__ or __error_details__ under both parsers,
// which the evaluator does not write. Loki keeps a parser's error apart from such a key: a filter on __error__ reads
// the error (a JSON line holding "__error__":"x" passes __error__="" and fails __error__!=""), the JSON parser's error
// stays when a logfmt key is named __error__, and a sum that does not group by the name never reads the key (recorded:
// mixed_parser_forward_order, mixed_parser_forward_order_sum). A grouping by the name keeps the key.
func (plan *orderedJSONMetricPlan) skipsParsedErrorKey(name string) bool {
	return plan.mixedParsers && (name == errorLabel || name == errorDetailsLabel) &&
		(plan.grouping == nil || !slices.Contains(plan.grouping.Labels, name))
}

// wantsJSONField applies required-label hints before decoded-value budgets.
// Original collisions can make an otherwise unrelated key observable through
// its _extracted name; object prefixes retain the existing walk semantics.
func (plan *orderedJSONMetricPlan) wantsJSONField(name string, kind jsonparser.ValueType, base map[string]string) bool {
	if plan.required == nil {
		return true
	}
	if kind == jsonparser.Object {
		for label := range plan.required {
			if strings.HasPrefix(label, name) {
				return true
			}
		}
		return false
	}
	if plan.required[name] {
		return true
	}
	_, collision := base[name]
	return collision && plan.required[name+extractedSuffix]
}

func orderedJSONScalarType(kind jsonparser.ValueType) bool {
	switch kind {
	case jsonparser.String, jsonparser.Number, jsonparser.Boolean:
		return true
	default:
		return false
	}
}

// generatedErrorKey and generatedErrorDetailsKey hold, beside a row's labels while its stages run, the error a parser
// of the plan set: a filter on __error__ or __error_details__ reads it, never a key of the line that sanitizes to the
// same name (semantics/json-key-named-error-label: a JSON line holding "__error__":"z" fails __error__!="" in Loki).
// No label name holds a NUL byte, so neither collides with a parsed key; processWithContext removes both.
const (
	generatedErrorKey        = "\x00error"
	generatedErrorDetailsKey = "\x00error_details"
)

func (plan *orderedJSONMetricPlan) recordJSONError(labels map[string]string, err error) error {
	if err == nil || errors.Is(err, errOrderedJSONHintsComplete) {
		return nil
	}
	if errors.Is(err, errOrderedJSONComplexity) || errors.Is(err, errOrderedJSONFilterRejected) {
		return err
	}
	labels["__error__"] = "JSONParserErr"
	labels["__error_details__"] = err.Error()
	labels[generatedErrorKey], labels[generatedErrorDetailsKey] = "JSONParserErr", err.Error()
	if plan.preserveError {
		labels["__preserve_error__"] = "true"
	}
	return nil
}

func orderedJSONScalar(value []byte, kind jsonparser.ValueType) string {
	if kind != jsonparser.String {
		return string(value)
	}
	decoded, err := jsonparser.Unescape(value, nil)
	if err != nil {
		return ""
	}
	// Match Loki's unescapeJSONString, including explicit U+FFFD escapes.
	return strings.Map(func(r rune) rune {
		if r == utf8.RuneError {
			return ' '
		}
		return r
	}, string(decoded))
}

func (plan *orderedJSONMetricPlan) acceptExtractedLabel(name, value string) bool {
	if name == errorLabel || name == errorDetailsLabel {
		return true // a filter on these reads the parser's error, not a key named alike (generatedErrorKey)
	}
	for _, filter := range plan.earlyFilters {
		if filter.Field == name {
			return filter.Matches(value)
		}
	}
	return true
}

// orderedJSONLabelName is the label name Loki gives an extracted key: spaces around it trimmed, every character
// other than an ASCII letter, digit or underscore replaced by an underscore, and, for the first part of a name
// (first), an underscore in front of a leading digit. The json parser names a nested key from its parts, the
// logfmt parser a key from itself, first in both cases.
func orderedJSONLabelName(name string, first bool) string {
	name = strings.TrimSpace(name)
	if orderedJSONLabelNameValid(name, first) {
		return name // already a label name: no copy
	}
	var out strings.Builder
	if first && len(name) > 0 && name[0] >= '0' && name[0] <= '9' {
		out.WriteByte('_')
	}
	for _, c := range name {
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' || (c >= '0' && c <= '9') {
			out.WriteRune(c)
		} else {
			out.WriteByte('_')
		}
	}
	return out.String()
}

// orderedJSONLabelNameValid reports whether orderedJSONLabelName keeps name as it is: ASCII letters, digits and
// underscores, and for the first part of a name no leading digit.
func orderedJSONLabelNameValid(name string, first bool) bool {
	if first && name != "" && name[0] >= '0' && name[0] <= '9' {
		return false
	}
	for i := 0; i < len(name); i++ {
		switch c := name[i]; {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_', c >= '0' && c <= '9':
		default:
			return false
		}
	}
	return true
}

func (plan *orderedJSONMetricPlan) groupLabels(labels map[string]string) map[string]string {
	if key := plan.projectedLabel; key != "" && len(labels) == 1 && labels[key] != "" {
		// This row already owns exactly its nonempty output identity.
		return labels
	}
	if !plan.aggregated {
		// Loki merges label-reducing pipelines with a vector aggregation,
		// whose label builder omits empty values from the resulting series.
		if plan.reducesLabels {
			for name, value := range labels {
				if value == "" {
					delete(labels, name)
				}
			}
		}
		return labels
	}
	group := make(map[string]string)
	if plan.grouping == nil {
		return group
	}
	for name, value := range labels {
		included := false
		for _, wanted := range plan.grouping.Labels {
			included = included || name == wanted
		}
		if included != plan.grouping.Without && name != "__name__" && (value != "" || plan.keepsEmpty) {
			group[name] = value
		}
	}
	return group
}

func (p *Proxy) collectOrderedJSONMetric(ctx context.Context, plan *orderedJSONMetricPlan, start, end time.Time, step time.Duration) (map[string]manualSeriesSamples, error) {
	base, err := p.translateQueryWithContext(ctx, plan.statsQuery())
	if err != nil {
		return nil, err
	}
	query := base + plan.levelRestriction()
	if pipelineErr, err := p.unparsedLinePipelineError(ctx, plan, query, start, end, step); err != nil || pipelineErr != nil {
		if err != nil {
			return nil, err
		}
		return nil, pipelineErr
	}
	reader, err := p.newOrderedJSONRowReader()
	if err != nil {
		return nil, err
	}
	// The answer is built on this grid (orderedJSONRawAnswer): the rows are read in time chunks (time_chunks_rows.go),
	// a mixed-parser plan's too (TestOrderedJSONGridRowsMatchOneReadMixedParsers). A certified mixed-parser projection
	// (projectedLabel) keeps its span reads with the request's budgets (readOrderedJSONMetricChunk,
	// TestOrderedRawMetricChunksKeepRequestBudgets).
	if plan.projectedLabel == "" {
		reader.grid = newOrderedJSONSampleGrid(start, end, step, plan.window)
		reader.splitBase = base
	}
	if restriction := p.parsedValueRestriction(p.labelsFor(ctx), plan); restriction != nil {
		// Only the rows an exact label filter after the parser can let through (ordered_json_value_restriction.go);
		// a fallback reads the full rows into the same reader, the restricted read's series cleared: each read has its
		// own bounds (readOrderedJSONGridRows). The restricted read holds only the rows the filter lets through, so it
		// is one read, never parallel parts (measured: parts made it no faster); the fallback's full read may split.
		splitBase := reader.splitBase
		reader.splitBase = ""
		series, done, err := p.readRestrictedOrderedJSONRows(ctx, plan, restriction, reader, base, query, start.Add(-plan.window), start, end, step)
		if done || err != nil {
			return series, err
		}
		reader.splitBase = splitBase
	}
	if err := p.readOrderedJSONMetricRows(ctx, plan, reader, query+p.orderedJSONRowProjection(p.labelsFor(ctx), plan), start.Add(-plan.window), end, start, end, step); err != nil {
		return nil, err
	}
	return capSeriesForRequest(ctx, reader.series, p.resolvedMaxStatsQuerySeries(ctx))
}

// orderedJSONRowReader accumulates the samples of raw rows read by one
// evaluation, possibly over several queries, under one row limit
// (-manual-range-metric-row-limit) and one byte limit
// (-ordered-json-metric-max-bytes).
type orderedJSONRowReader struct {
	series       map[string]manualSeriesSamples
	streamLabels map[string]map[string]string
	descriptors  map[string]cachedLogQueryStreamDescriptor
	exposures    map[string][]metadataFieldExposure
	levels       logRowLevels
	rows, limit  int
	read         int64
	maxBytes     int64
	// originalField is nonempty only for a classified raw-row envelope. Its
	// contents are restored before timestamps, provenance and parser checks.
	originalField string
	// staticClassTransport is set only when the request builds the proven
	// per-row class complement. Decoding an envelope alone proves no query
	// invariance and must not enable retries for arbitrary reverse pipelines.
	staticClassTransport bool
	// grid is the evaluation grid of a reader whose answer is built on it (collectOrderedJSONMetric): its rows are
	// read in time chunks and kept as one sample per grid interval (time_chunks_rows.go). Nil keeps a sample a row.
	grid *orderedJSONSampleGrid
	// rowSample, when set, gives each row's series and value in place of the plan's stages (orderedJSONPlanSample).
	rowSample orderedJSONRowSample
	// memo, when set, answers a row whose series it already knows before the row's labels are built; rowSample
	// answers every other row (listedProjectionRows).
	memo orderedJSONRowMemo
	// firstRowOver reports a read that passed a byte bound on its first row: that row alone is larger than the
	// bound, so no smaller span holding it fits either (readOrderedJSONGridRows keeps the read's error).
	firstRowOver bool
	// decoder reads the rows' JSON (ordered_json_row_decode.go); one per reader, as spans are read side by side.
	decoder orderedJSONRowDecoder
	// splitBase is the selector whose stream count decides a grid read in parallel parts (ordered_json_rows_split.go);
	// empty for a read never split so, such as a part's.
	splitBase string
	// steps, when set, decides the pipeline error and the series limit by the grid's steps, as Loki's evaluation
	// does, not by the order the rows come in (ordered_json_step_order.go): no row ends the read with either error.
	steps *orderedJSONStepOrder
}

func (p *Proxy) newOrderedJSONRowReader() (*orderedJSONRowReader, error) {
	limit := p.rangeMetricRowLimit
	if limit <= 0 {
		limit = DefaultManualRangeMetricRowLimit
	}
	if limit == math.MaxInt {
		return nil, fmt.Errorf("manual range metric row limit is too large")
	}
	return &orderedJSONRowReader{
		series:       make(map[string]manualSeriesSamples),
		streamLabels: make(map[string]map[string]string),
		descriptors:  make(map[string]cachedLogQueryStreamDescriptor),
		exposures:    make(map[string][]metadataFieldExposure),
		levels:       p.newLogRowLevels(),
		limit:        limit,
		maxBytes:     p.orderedJSONMetricMaxBytes(),
	}, nil
}

// noteRowOverBytes marks a read that passed the bytes of the rows (-ordered-json-metric-max-bytes) on its first row:
// a first row of a fresh read whose line and newline pass the bound cannot fit any read.
func (reader *orderedJSONRowReader) noteRowOverBytes(line []byte) {
	reader.firstRowOver = reader.rows == 0 && reader.read == 0 && int64(len(line))+1 > reader.maxBytes
}

// noteRowOverDecoded marks a read whose first row was cut by the decoded-body limit, which hands on the limit's bytes
// before failing (decodedLimit): a first row that long alone passes that limit.
func (reader *orderedJSONRowReader) noteRowOverDecoded(line []byte, readErr error) {
	var capped *backendBodyTooLargeError
	reader.firstRowOver = reader.rows == 1 && errors.As(readErr, &capped) && int64(len(line)) >= capped.limit
}

// readOrderedJSONMetricRows reads the rows query selects in [from, to] (both
// inclusive) and adds the samples of the evaluations at start, start+step, ...
// up to end to reader.
func (p *Proxy) readOrderedJSONMetricRows(ctx context.Context, plan *orderedJSONMetricPlan, reader *orderedJSONRowReader, query string, from, to, start, end time.Time, step time.Duration) error {
	if to.Before(from) || !time.Unix(0, from.UnixNano()).Equal(from) ||
		!time.Unix(0, to.UnixNano()).Equal(to) || uint64(to.UnixNano())-uint64(from.UnixNano()) > math.MaxInt64 {
		return p.readOrderedJSONMetricSpan(ctx, plan, reader, query, from, to, start, end, step)
	}
	if reader.grid != nil {
		return p.readOrderedJSONGridRows(ctx, plan, reader, query, from, to, start, end, step)
	}
	if plan.projectedLabel == "" && !reader.staticClassTransport {
		return p.readOrderedJSONMetricSpan(ctx, plan, reader, query, from, to, start, end, step)
	}
	// Upper-level/frontend splits already determine this requested span.
	// A long but small answer needs one read; transport subdivision is only
	// recovery from a typed decoded-body cap, not another eager split layer.
	return p.readOrderedJSONMetricChunk(ctx, plan, reader, query, from, to, start, end, step)
}

// readOrderedJSONMetricChunk commits only a complete raw span. A decoded-body
// cap retries smaller, disjoint spans; rows and bytes of every attempt remain
// charged to the original request. No partial answer may seed its point cache.
func (p *Proxy) readOrderedJSONMetricChunk(ctx context.Context, plan *orderedJSONMetricPlan, reader *orderedJSONRowReader, query string, from, to, start, end time.Time, step time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	target := reader
	if len(reader.series) != 0 {
		staged := *reader
		staged.series = make(map[string]manualSeriesSamples)
		target = &staged
	}
	err := p.readOrderedJSONMetricSpan(ctx, plan, target, query, from, to, start, end, step)
	if target != reader {
		reader.rows, reader.read, reader.levels = target.rows, target.read, target.levels
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if err == nil {
		if target != reader {
			return p.mergeOrderedJSONMetricChunk(ctx, reader, target.series)
		}
		return nil
	}
	var capped *backendBodyTooLargeError
	if !errors.As(err, &capped) || ctx.Err() != nil || !from.Before(to) ||
		reader.rows > reader.limit || reader.read > reader.maxBytes {
		return err
	}
	// The direct target was empty before the failed attempt. Otherwise its
	// contributions are isolated in target, never in an earlier complete span.
	if target == reader {
		clear(reader.series)
	} else {
		target.series = nil
	}
	n := uint64(to.UnixNano()) - uint64(from.UnixNano())
	if n >= math.MaxInt64 || n == 0 {
		return err
	}
	size := time.Duration((n + listedChunkShrink) / listedChunkShrink)
	parts := splitQueryRangeWindows(from.UnixNano(), to.UnixNano(), size, "forward")
	if last := len(parts) - 1; last >= 0 && parts[last].endNs-parts[last].startNs >= int64(size) {
		// The general splitter folds a final singleton into its preceding
		// span. A retry must keep it separate, even for two adjacent ns.
		parts[last].endNs--
		parts = append(parts, queryRangeWindow{startNs: to.UnixNano(), endNs: to.UnixNano()})
	}
	if len(parts) < 2 || parts[len(parts)-1].endNs != to.UnixNano() {
		return err
	}
	for _, part := range parts {
		if err := p.readOrderedJSONMetricChunk(ctx, plan, reader, query, time.Unix(0, part.startNs), time.Unix(0, part.endNs), start, end, step); err != nil {
			return err
		}
	}
	return nil
}

func (p *Proxy) mergeOrderedJSONMetricChunk(ctx context.Context, reader *orderedJSONRowReader, series map[string]manualSeriesSamples) error {
	for key, next := range series {
		if err := ctx.Err(); err != nil {
			return err
		}
		entry, exists := reader.series[key]
		if !exists {
			if err := seriesLimitCollecting(ctx, len(reader.series), p.resolvedMaxStatsQuerySeries(ctx)); err != nil {
				return err
			}
			reader.series[key] = next
			continue
		}
		entry.Samples = append(entry.Samples, next.Samples...)
		reader.series[key] = entry
	}
	return nil
}

// labelsHoldReplacementChar reports whether a final metric label value holds a replacement character. Recorded Loki
// 3.7.10 drops a sample only when a replacement character survives in its final metric label values. A later drop or
// grouping that removes the label must keep the row.
func labelsHoldReplacementChar(labels map[string]string) bool {
	for _, value := range labels {
		if strings.ContainsRune(value, utf8.RuneError) {
			return true
		}
	}
	return false
}

func (p *Proxy) readOrderedJSONMetricSpan(ctx context.Context, plan *orderedJSONMetricPlan, reader *orderedJSONRowReader, query string, from, to, start, end time.Time, step time.Duration) error {
	// The query argument limit asks VL to sort by timestamp. A final limit pipe
	// bounds raw collection without that sort; local window evaluation sorts
	// the complete accepted rows and rejects overflow instead of truncating.
	query += " | limit " + strconv.Itoa(reader.limit-reader.rows+1)
	lt := p.labelsFor(ctx)
	// VL's end is exclusive; Loki evaluation includes a line exactly at end.
	resp, err := p.postOrderedJSONSpan(ctx, query, from, to)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	readLimit := reader.maxBytes - reader.read
	if readLimit < math.MaxInt64 {
		readLimit++ // one byte past the cap detects overflow
	}
	limited := &io.LimitedReader{R: resp.Body, N: readLimit}
	defer func() { reader.read += readLimit - limited.N }()
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 64<<10), 8<<20)
	sample := reader.rowSample
	if sample == nil {
		sample = p.orderedJSONPlanSample(lt, plan)
	}
	// The phase filter is injected only for disjoint unpack windows. Its
	// scratch field must not become structured metadata in a pipeline error.
	phasedUnpack := plan.split == jsonSplitUnpack && step > plan.window
	fail := spanFailure{phased: phasedUnpack}
	var row map[string]string
	seriesLimit := p.resolvedMaxStatsQuerySeries(ctx)
	for scanner.Scan() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if limited.N <= 0 {
			return fail.overBytes(ctx, reader, scanner.Bytes())
		}
		reader.rows++
		if reader.rows > reader.limit {
			return fail.atBound(ctx, manualRowLimitError(reader.limit))
		}
		row, err = reader.decodeSpanRow(scanner, row)
		if err != nil {
			return err
		}
		ts, ok := parseFlexibleUnixNanos(row["_time"])
		if !ok {
			return fmt.Errorf("invalid backend metric timestamp")
		}
		if !orderedJSONSampleVisible(ts, start.UnixNano(), end.UnixNano(), int64(step), int64(plan.window)) {
			continue
		}
		if phasedUnpack {
			delete(row, "__lvp_window_phase")
		}
		if fail.err != nil && ts >= fail.ts {
			continue
		}
		if reader.steps != nil && reader.steps.skip(ts) {
			continue
		}
		if done, err := p.memoRowSample(ctx, reader, seriesLimit, row, ts); done {
			if err := reader.holdFailure(err, ts, &fail); err != nil {
				return err
			}
			continue
		}
		desc := p.logQueryStreamDescriptor(lt, row["_stream"], row["level"], reader.streamLabels, reader.descriptors)
		base, err := p.orderedJSONBaseLabels(row, desc, reader.exposures)
		if err != nil {
			return err
		}
		labels, value, keep, err := sample(ctx, ts, row, base, desc, &reader.levels)
		if err != nil {
			// Raw rows arrive unordered. Keep the earliest visible failure in this span without sorting or issuing
			// another backend read: Loki fails at the first evaluation whose window holds a failing line, and an
			// earlier line's first evaluation is never later.
			if err := reader.holdFailure(err, ts, &fail); err != nil {
				return err
			}
			continue
		}
		if fail.err != nil || !keep || labelsHoldReplacementChar(labels) {
			continue
		}
		if err := reader.keepSample(ctx, seriesLimit, labels, ts, value); err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	if limited.N <= 0 {
		return fail.atBound(ctx, orderedJSONResponseLimitError(reader.maxBytes))
	}
	// An incomplete span cannot establish which failure came first.
	if fail.err != nil && ctx.Err() == nil {
		return fail.err
	}
	return ctx.Err()
}

// holdFailure keeps a sample's pipeline error at ts instead of ending the read: raw rows arrive unordered, so the
// earliest visible failure is chosen without sorting or another backend read. In Loki's step order the order holds it
// (reader.steps); otherwise the span read keeps the earliest in fail. Any other error ends the read.
func (reader *orderedJSONRowReader) holdFailure(err error, ts int64, fail *spanFailure) error {
	if err == nil {
		return nil
	}
	failure, ok := err.(*orderedJSONPipelineError)
	switch {
	case ok && reader.steps != nil:
		reader.steps.failure(ts, failure)
		return nil
	case ok:
		fail.err, fail.ts = failure, ts
		return nil
	}
	return err
}

// postOrderedJSONSpan asks VictoriaLogs for the raw rows of query in [from, to]; an error status is the backend's
// redacted error.
func (p *Proxy) postOrderedJSONSpan(ctx context.Context, query string, from, to time.Time) (*http.Response, error) {
	params := url.Values{"query": {query}, "start": {from.UTC().Format(time.RFC3339Nano)}, "end": {to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano)}}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		defer resp.Body.Close()
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
	}
	return resp, nil
}

// spanFailure is the earliest failing row a span read holds (err, at ts). When the read passes its row or byte bound
// it answers that row's pipeline error, which is never later than the first failing row VictoriaLogs returned, so a
// busy window after a failing line still fails fast with the pipeline error. The disjoint unpack windows (phased)
// keep their bound and are read again in parts instead.
type spanFailure struct {
	err    *orderedJSONPipelineError
	ts     int64
	phased bool
}

// atBound is the answer of a read that passed a bound: the earliest failing row's error, else limitErr.
func (f *spanFailure) atBound(ctx context.Context, limitErr error) error {
	if f.err != nil && !f.phased && ctx.Err() == nil {
		return f.err
	}
	return limitErr
}

// overBytes is atBound for the byte bound, which notes the row past it when no failing row answers.
func (f *spanFailure) overBytes(ctx context.Context, reader *orderedJSONRowReader, row []byte) error {
	if err := f.atBound(ctx, nil); err != nil {
		return err
	}
	reader.noteRowOverBytes(row)
	return orderedJSONResponseLimitError(reader.maxBytes)
}

// keepSample adds a sample of the series labels name to the reader's series. In Loki's step order (reader.steps) a
// series past the limit makes the answer the limit's error, which the order decides at the end, and no sample is kept
// any more; without it the limit is checked as the series come.
func (reader *orderedJSONRowReader) keepSample(ctx context.Context, limit int, labels map[string]string, ts int64, value float64) error {
	return reader.keepSampleKey(ctx, limit, canonicalLabelsKey(labels), labels, ts, value)
}

// keepSampleKey is keepSample for a series whose canonicalLabelsKey is key.
func (reader *orderedJSONRowReader) keepSampleKey(ctx context.Context, limit int, key string, labels map[string]string, ts int64, value float64) error {
	if reader.steps != nil && !reader.steps.add(key, ts) {
		clear(reader.series)
		return nil
	}
	entry, exists := reader.series[key]
	if !exists {
		if reader.steps == nil {
			if err := seriesLimitCollecting(ctx, len(reader.series), limit); err != nil {
				return err
			}
		}
		entry.Metric = labels
	}
	if reader.grid != nil {
		entry.Samples = appendGridSample(entry.Samples, rangeMetricSample{ts: reader.grid.canonical(ts), value: value})
	} else {
		entry.Samples = append(entry.Samples, rangeMetricSample{ts: ts, value: value})
	}
	reader.series[key] = entry
	return nil
}

// memoRowSample adds the sample of a row reader.memo answers, before its labels are built (keepSampleKey, under
// limit and the reader's step order): done when the memo answered the row or failed (err).
func (p *Proxy) memoRowSample(ctx context.Context, reader *orderedJSONRowReader, limit int, row map[string]string, ts int64) (done bool, err error) {
	if reader.memo == nil {
		return false, nil
	}
	key, labels, value, keep, hit, err := reader.memo.lookup(row)
	if err != nil || !hit || !keep {
		return hit || err != nil, err
	}
	return true, reader.keepSampleKey(ctx, limit, key, labels, ts, value)
}

// orderedJSONRowMemo answers the rows of a read whose series it has seen: hit reports a row it answers (keep false: no
// sample), key and labels the series' canonicalLabelsKey and labels.
type orderedJSONRowMemo interface {
	lookup(row map[string]string) (key string, labels map[string]string, value float64, keep, hit bool, err error)
}

func (reader *orderedJSONRowReader) decodeSpanRow(scanner *bufio.Scanner, row map[string]string) (map[string]string, error) {
	const maxReusableRowFields = 16
	// Discard wide rows because clear retains map storage.
	if len(row) > maxReusableRowFields {
		row = nil
	}
	// Unmarshal preserves keys that are absent from the next row.
	clear(row)
	if err := reader.decoder.decode(scanner.Bytes(), &row); err != nil {
		// Scanner emits its final partial token before reporting a read
		// error. Preserve a size cap or aborted body instead of mistaking
		// the cut NDJSON row for invalid source JSON.
		if readErr := scanner.Err(); readErr != nil {
			reader.noteRowOverDecoded(scanner.Bytes(), readErr)
			return nil, readErr
		}
		return nil, fmt.Errorf("invalid backend metric row: %w", err)
	}
	if reader.originalField != "" {
		var err error
		row, err = restoreMixedClassRow(row, reader.originalField)
		if err != nil {
			return nil, err
		}
	}
	return row, nil
}

// orderedJSONRowSample is the series a raw row counts in and the value it adds (keep false: none), from the row, its
// stored labels (base) and its stream (desc). The plan's stages give it (orderedJSONPlanSample), or the template
// pipeline evaluator's (templatePipelineMetric).
type orderedJSONRowSample func(ctx context.Context, ts int64, row, base map[string]string, desc cachedLogQueryStreamDescriptor, levels *logRowLevels) (labels map[string]string, value float64, keep bool, err error)

// orderedJSONPlanSample is the plan's row sample: the derived level and the filters on it, the plan's stages, the
// pipeline error, the series labels, and a count of one or the bytes of the line.
func (p *Proxy) orderedJSONPlanSample(lt *LabelTranslator, plan *orderedJSONMetricPlan) orderedJSONRowSample {
	return func(ctx context.Context, _ int64, row, base map[string]string, desc cachedLogQueryStreamDescriptor, levels *logRowLevels) (map[string]string, float64, bool, error) {
		if !plan.acceptDerivedLevel(base, levels, row, desc) {
			return nil, 0, false, nil
		}
		// The both mode's stream labels carry every name of a mapped field, which a parsed key named like one
		// collides with; the series keep one name per field until the answer leaves the route.
		desc.translatedLabels = desc.finalLabels()
		labels, keep, err := plan.processMetricRow(ctx, p.placeholderRowLine(row, desc.rawLabels), row, base, desc, levels)
		if err != nil || !keep {
			return nil, 0, false, err
		}
		if err := p.orderedJSONSpanRowError(ctx, plan, row, labels); err != nil {
			return nil, 0, false, err
		}
		labels = p.orderedJSONSpanSeriesLabels(lt, plan, *levels, row, labels, desc)
		value := 1.0
		if plan.function == "bytes_rate" || plan.function == "bytes_over_time" {
			value = float64(len(row["_msg"]))
			if plan.unpacksLine() {
				value = float64(len(unpackedLine(row["_msg"])))
			}
		}
		return labels, value, true, nil
	}
}

// orderedJSONSpanRowError is the error a row whose pipeline set __error__ answers (none when the row keeps the label
// with __preserve_error__): Loki's pipeline error, which names the failing sample's labels with the level its ingest
// set.
func (p *Proxy) orderedJSONSpanRowError(ctx context.Context, plan *orderedJSONMetricPlan, row, labels map[string]string) error {
	if labels["__error__"] == "" || labels["__preserve_error__"] == "true" {
		return nil
	}
	// The failing sample's labels with the level Loki's ingest stored with the line, which the row's own labels lack
	// when an aggregated plan reads no level (acceptDerivedLevel); the stages run again on them, so a drop or keep of
	// the level applies as in Loki.
	if pipelineErr := p.orderedJSONRowPipelineError(ctx, plan, row); pipelineErr != nil {
		return pipelineErr
	}
	return lokiPipelineError(labels)
}

// orderedJSONSpanSeriesLabels is the series a row counts in. For an ungrouped unpack split it is the series of the
// stats read: one per stream and the level of its stored fields, which is all the stats read groups a stream without
// a level label by. levels is a copy, so the body scan it turns off stays off only here.
func (p *Proxy) orderedJSONSpanSeriesLabels(lt *LabelTranslator, plan *orderedJSONMetricPlan, levels logRowLevels, row, labels map[string]string, desc cachedLogQueryStreamDescriptor) map[string]string {
	if plan.split != jsonSplitUnpack || plan.aggregated {
		return plan.groupLabels(labels)
	}
	levels.bodyScan = false
	level := levels.stringRow(row, levels.streamLabels(row["_stream"], desc.streamLabels)).String()
	return p.buildMetricSeriesEntry(lt, row["_stream"], "", &level, []string{"_stream"}, false, []string{"_stream"}).translated
}

// Raw VL rows have not executed unpack_json. Fields outside _stream may be
// structured metadata or keys VL extracted from the JSON body at ingestion.
// Keep them available to filters; parseJSON resolves the common duplicate
// body-field case when it sees the original line.
func (p *Proxy) orderedJSONBaseLabels(row map[string]string, desc cachedLogQueryStreamDescriptor, exposures map[string][]metadataFieldExposure) (map[string]string, error) {
	base := cloneStringMap(desc.translatedLabels)
	for key, value := range row {
		if isVLInternalField(key) || key == "_stream_id" || key == "level" || value == "" {
			continue
		}
		if _, exists := desc.rawLabels[key]; exists {
			continue
		}
		if len(key) > 1024 || len(value) > 64<<10 {
			return nil, errOrderedJSONComplexity
		}
		for _, exposure := range p.metadataFieldExposuresCached(key, exposures) {
			if _, exists := base[exposure.name]; !exists {
				base[exposure.name] = value
			}
		}
		if len(base) > 1024 {
			return nil, errOrderedJSONComplexity
		}
	}
	return base, nil
}

// orderedJSONAppendPoint writes the point [t, "v"] of a matrix series, the n-th of the series (a '[' before the first,
// a ',' before the others), byte for byte as the response writer writes []interface{}{lokiSampleSeconds(ns),
// formatMetricSampleValue(v)} (appendManualJSONArray), held by TestOrderedJSONAppendPointMatchesTheWriter.
func orderedJSONAppendPoint(dst []byte, n int, ns int64, v float64) []byte {
	if n == 0 {
		dst = append(dst, '[')
	} else {
		dst = append(dst, ',')
	}
	dst = append(dst, '[')
	seconds := lokiSampleSeconds(ns)
	if out, ok := appendManualJSONFloat(dst, seconds); ok {
		dst = out
	} else {
		raw, _ := json.Marshal(seconds) // encoding/json's spelling, as the writer's fallback marshals it
		dst = append(dst, raw...)
	}
	dst = append(dst, ',', '"')
	dst = appendMetricSampleValue(dst, v)
	return append(dst, '"', ']')
}

// appendMetricSampleValue writes formatMetricSampleValue(v) without a temporary string.
func appendMetricSampleValue(dst []byte, v float64) []byte {
	return appendFixedFloat(dst, v)
}

// orderedJSONFirstEvalAtOrAfter is the first evaluation of the grid of eval and step that is not before eval and
// not before ts (unix ns): eval itself when ts is not after it.
func orderedJSONFirstEvalAtOrAfter(eval time.Time, ts int64, step time.Duration) time.Time {
	at := eval.UnixNano()
	if ts <= at {
		return eval
	}
	n := (uint64(ts) - uint64(at) + uint64(step) - 1) / uint64(step)
	return eval.Add(time.Duration(n) * step)
}

// The first evaluation at or after a row decides whether any window includes it;
// rows in gaps when step > window must not generate samples or pipeline errors.
func orderedJSONSampleVisible(ts, start, end, step, window int64) bool {
	eval := start
	if ts > start {
		// The distance and the steps in it are unsigned: ts-start overflows for
		// a start far below zero and a row far above it.
		distance := uint64(ts) - uint64(start)
		eval = int64(uint64(start) + distance/uint64(step)*uint64(step))
		if distance%uint64(step) != 0 {
			next, ok := addNs(eval, step)
			if !ok {
				return false // the next evaluation is past int64, so past the end
			}
			eval = next
		}
	}
	return eval <= end && ts <= eval && uint64(eval)-uint64(ts) < uint64(window)
}

// runningVariance is the population variance of the samples' values computed as stddev_over_time and
// stdvar_over_time compute it (a running mean and sum of squared deviations, one sample at a time), so the last digits
// of the answer are Loki's (recorded: TestTemplateUnwrapMatchesLoki).
func runningVariance(samples []rangeMetricSample) float64 {
	var count, mean, aux float64
	for _, s := range samples {
		count++
		delta := s.value - mean
		mean += delta / count
		aux += delta * (s.value - mean)
	}
	return aux / count
}

// orderedJSONResponseLimitError names the flag that bounds the raw rows read.
func orderedJSONResponseLimitError(maxBytes int64) error {
	return newBufferLimitError(flagOrderedJSONMetricMaxBytes, maxBytes+1, maxBytes, causeOrderedResponse)
}

// orderedJSONWindowValue is the value of one window ending at eval over its samples (total their sum); ok is false
// when the function answers no point for the window.
func orderedJSONWindowValue(plan *orderedJSONMetricPlan, samples []rangeMetricSample, total float64, eval time.Time) (float64, bool) {
	switch plan.unwrapFunc {
	case "":
		return metricWindowValue(plan.function, total, plan.window), true
	case "stddev":
		return math.Sqrt(runningVariance(samples)), true
	case "stdvar":
		return runningVariance(samples), true
	}
	return aggregateManualWindow(plan.unwrapFunc, plan.quantile, samples, eval.Add(-plan.window).UnixNano(), eval.UnixNano(), plan.window.Seconds())
}

func buildOrderedJSONMetric(ctx context.Context, plan *orderedJSONMetricPlan, series map[string]manualSeriesSamples, start, end time.Time, step time.Duration, isRange bool, maxBytes int64) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if step <= 0 || end.Before(start) {
		return nil, fmt.Errorf("invalid ordered JSON metric evaluation bounds")
	}
	// Loki's order of the series: by label set, label by label (a set that is a prefix of another first, `{}` before
	// any), which the order of the keys' text is not where a label name is a prefix of another.
	keys := seriesKeysInLabelOrder(series, func(s manualSeriesSamples) map[string]string { return s.Metric })
	result := make([]map[string]interface{}, 0, len(keys))
	var sink *matrixFoldSink
	var typed []typedPoint
	if isRange {
		sink = newMatrixFoldSink(plan.fold)
	}
	totalPoints := 0
	sampleLimit := int64(metricSampleLimit(ctx)) // read once: the loop below runs for every point of every series
	// The context is asked once per series: a deep request context answers Err by walking its chain, and the
	// loop below runs for every step of every series.
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		entry := series[key]
		sort.Slice(entry.Samples, func(i, j int) bool { return entry.Samples[i].ts < entry.Samples[j].ts })
		left, right := 0, 0
		total := 0.0
		// A range answer's points are written as the response writer writes them (orderedJSONAppendPoint), an
		// instant answer keeps its one point.
		var values []byte
		var point []interface{}
		points := 0
		for eval := start; !eval.After(end); eval = eval.Add(step) {
			if plan.unwrapFunc != "" && left == right {
				// A function over an unwrapped label reads only the samples of each window (not the running total
				// of a count or a rate), and an empty window answers no point: go straight to the first evaluation
				// whose window holds the next sample.
				if right == len(entry.Samples) {
					break
				}
				eval = orderedJSONFirstEvalAtOrAfter(eval, entry.Samples[right].ts, step)
				if eval.After(end) {
					break
				}
			}
			for right < len(entry.Samples) && entry.Samples[right].ts <= eval.UnixNano() {
				total += entry.Samples[right].value
				right++
			}
			for left < right && entry.Samples[left].ts <= eval.Add(-plan.window).UnixNano() {
				total -= entry.Samples[left].value
				left++
			}
			if right > left {
				value, ok := orderedJSONWindowValue(plan, entry.Samples[left:right], total, eval)
				if !ok {
					continue
				}
				totalPoints++
				if int64(totalPoints) > sampleLimit {
					return nil, newBufferLimitError(flagOrderedJSONMetricMaxSamples, int64(totalPoints), sampleLimit, causeOrderedSamples)
				}
				if sink != nil {
					typed = append(typed, typedPoint{ts: lokiSampleSeconds(eval.UnixNano()), v: value})
				} else if isRange {
					values = orderedJSONAppendPoint(values, points, eval.UnixNano(), value)
				} else if points == 0 {
					point = []interface{}{lokiSampleSeconds(eval.UnixNano()), formatMetricSampleValue(value)}
				}
				points++
			}
		}
		if points == 0 {
			continue
		}
		if sink != nil {
			sink.add(entry.Metric, typed)
			typed = typed[:0]
			continue
		}
		item := map[string]interface{}{"metric": entry.Metric}
		if isRange {
			item["values"] = json.RawMessage(append(values, ']'))
		} else {
			item["value"] = point
		}
		result = append(result, item)
	}
	resultType := "vector"
	if isRange {
		resultType = "matrix"
	}
	var body []byte
	if sink != nil {
		folded, err := sink.finish(plan.fold, math.MaxInt, nil)
		if err != nil {
			return nil, err
		}
		body = folded
	} else {
		body = marshalManualMetricResponse(resultType, result)
	}
	if int64(len(body)) > maxBytes {
		return nil, newBufferLimitError(flagOrderedJSONMetricMaxBytes, int64(len(body)), maxBytes, causeOrderedOutput)
	}
	return body, nil
}

// unstoredLevelProbe asks for one row without a stored level, or with a stored detected_level, which only the chain reads.
func unstoredLevelProbe(base string) string {
	return appendMixedClassPipes(base, []logsql.Pipe{
		logsql.PipeFilter{Expr: logsql.AnyOf{
			logsql.FieldFilter{Field: "level", Op: logsql.FieldOpPhrase, Value: ""},
			logsql.FieldFilter{Field: "detected_level", Op: logsql.FieldOpAny},
		}},
		logsql.PipeLimit{N: 1},
	})
}

// probeUnstoredLevel sends a logfmt-class request that holds one row without a stored level (or with a stored
// detected_level) straight to the chain: found in a millisecond, where the guarded stored read would count every row
// first to learn it. A window found without such a row is remembered like the parse-risk probes' windows
// (coveredWindowProbe), so a refresh of a moved window probes only the part the remembered one does not cover and
// the part younger than -parse-risk-probe-settle: an unmatched probe reads every row of what it covers, the whole
// window on every refresh before. The probe only saves the guarded read's first attempt; a row it misses (one written
// late into a remembered part) is still found by that read (storedLevelSeries), which then takes the chain.
func (p *Proxy) probeUnstoredLevel(ctx context.Context, plan *orderedJSONMetricPlan, storedLevel bool, base, query string, windowStart, end time.Time) {
	if plan.logfmtGuard == nil || !storedLevel || p.orderedJSONLevelNeedsChain(ctx, storedLevel, base, query) {
		return
	}
	key := unstoredLevelProbeKeyPrefix + getOrgID(ctx) + ":" + base + riskRestriction(ctx)
	_, unstored, err := p.coveredWindowProbe(ctx, key, windowStart, end, func(from, to time.Time, acc string) (string, bool, error) {
		found, err := p.statsPushdownRiskExists(ctx, unstoredLevelProbe(base), from, to)
		return acc, found, err
	})
	if err == nil && unstored {
		p.markLevelNeedsChain(ctx, base)
	}
}

// unstoredLevelProbeKeyPrefix versions the remembered windows of probeUnstoredLevel (local cache only).
const unstoredLevelProbeKeyPrefix = "unstored-level:v1:"

// logfmtLegacyProbe is the full parse-risk probe a logfmt-class request runs beside its stats.
type logfmtLegacyProbe struct {
	done   chan orderedJSONRiskResult
	cancel context.CancelFunc
	// overtaken, when set, runs when the stats answer before the probe decides.
	overtaken func()
	// race is set for a window longer than logfmtShortWindow: its stats answer without waiting for the probe
	// (waitBeside). A shorter window's probe is cheap and its verdict is waited for (wait), so a window whose lines
	// read differently keeps the row evaluator's route on every request.
	race bool
}

// startLogfmtLegacyProbe runs probe under logfmtLegacyProbeGrace and gives it head to decide before the caller starts
// the stats: a window whose first lines already read differently is answered by the row evaluator at once, as before
// the class. risky is the verdict when it came within head.
func startLogfmtLegacyProbe(ctx context.Context, running *sync.WaitGroup, head time.Duration, probe func(context.Context) (bool, error)) (lp *logfmtLegacyProbe, risky bool) {
	var probeCtx context.Context
	var cancel context.CancelFunc
	if deterministicProbes(ctx) {
		// A deadline would reach VictoriaLogs as the call's timeout, a text that moves from run to run.
		probeCtx, cancel = context.WithCancel(ctx)
	} else {
		probeCtx, cancel = context.WithTimeout(ctx, logfmtLegacyProbeGrace)
	}
	lp = &logfmtLegacyProbe{done: make(chan orderedJSONRiskResult, 1), cancel: cancel}
	running.Go(func() {
		risky, err := probe(probeCtx)
		lp.done <- orderedJSONRiskResult{risky && probeCtx.Err() == nil, err}
	})
	if deterministicProbes(ctx) {
		// The route-parity and snapshot runs see every call: the probe's early verdict is read after the stats start.
		return lp, false
	}
	select {
	case r := <-lp.done:
		lp.done <- r
		if r.err == nil && r.risky {
			cancel()
			return lp, true
		}
	case <-time.After(head):
	}
	return lp, false
}

// wait is the probe's verdict once the stats run: a probe the grace ended is no verdict.
func (lp *logfmtLegacyProbe) wait() bool {
	if lp == nil {
		return false
	}
	r := <-lp.done
	lp.cancel()
	return r.err == nil && r.risky
}

// verdict is the probe's verdict once the stats run: waitBeside for a long window (race), else wait, as for a run of
// the route-parity harness, which reads every check (deterministicProbes).
func (lp *logfmtLegacyProbe) verdict(ctx context.Context, stats chan orderedJSONStatsResult) bool {
	if lp == nil || !lp.race || deterministicProbes(ctx) {
		return lp.wait()
	}
	return lp.waitBeside(stats)
}

// waitBeside is the probe's verdict if it comes before the stats in stats answer: stats that answer first leave
// the probe undecided (no verdict, as when its grace ends), cancel it and run overtaken. stats keeps its answer. A
// verdict that comes later could only send the request to the row evaluator, whose answer equals the guarded
// stats' (both are Loki's), so the stats' answer is not held back for it.
func (lp *logfmtLegacyProbe) waitBeside(stats chan orderedJSONStatsResult) bool {
	if lp == nil {
		return false
	}
	select {
	case r := <-lp.done:
		lp.cancel()
		return r.err == nil && r.risky
	default:
	}
	select {
	case r := <-lp.done:
		lp.cancel()
		return r.err == nil && r.risky
	case answer := <-stats:
		stats <- answer
		lp.cancel()
		if lp.overtaken != nil {
			lp.overtaken()
		}
		return false
	}
}

// strictUnparsedLineKnown reports a strict split whose window holds a line Loki's parser rejects, found there before:
// it decides the answer (the row evaluator's) before any check or the stats start.
func (p *Proxy) strictUnparsedLineKnown(ctx context.Context, plan *orderedJSONMetricPlan, probeBase string, start, end time.Time, step time.Duration) bool {
	if plan.split != jsonSplitStrict {
		return false
	}
	first, last := unparsedLineWindow(start, end, step, plan.window)
	_, ok := p.cachedUnparsedLineRow(ctx, unparsedLineLookup(probeBase), first, last, false)
	return ok
}

// startClassLegacyProbe starts the logfmt class's full parse-risk probe, read as the plan without the class; it is
// nil for any other plan.
//
// It is also nil while the probe is remembered undecided over a window as long (classLegacyProbeUndecided): a probe
// the grace ends, or the stats overtake, gives no verdict and its window is read by the class's guarded stats, so
// running it again only scans the window again (a verdict that never came is not remembered). The class's stats answer such a window whatever its rows hold (a row the parsers read
// differently is read by the row evaluator), so leaving the probe out changes the cost only.
func (p *Proxy) startClassLegacyProbe(ctx context.Context, running *sync.WaitGroup, plan *orderedJSONMetricPlan, probeBase string, plain, extracted, extractedKeys []string, stored map[string]string, storedLevel bool, windowStart, end time.Time) (*logfmtLegacyProbe, bool) {
	if plan.logfmtGuard == nil {
		return nil, false
	}
	window := end.Sub(windowStart)
	undecidedKey := p.windowProbeKey(ctx, classLegacyUndecidedKeyPrefix+getOrgID(ctx)+":"+probeBase+riskRestriction(ctx))
	if !deterministicProbes(ctx) && p.classLegacyProbeUndecided(ctx, undecidedKey, window) {
		return nil, false
	}
	classless := *plan
	classless.logfmtGuard = nil
	lp, risky := startLogfmtLegacyProbe(ctx, running, logfmtLegacyProbeHeadFor(window), func(probeCtx context.Context) (bool, error) {
		risky, err := p.pushdownParseRisk(probeCtx, &classless, probeBase, plain, extracted, extractedKeys, stored, storedLevel, windowStart, end, nil)
		if err != nil && errors.Is(probeCtx.Err(), context.DeadlineExceeded) && ctx.Err() == nil {
			// The grace ended it, not the request.
			p.markClassLegacyProbeUndecided(undecidedKey, window)
		}
		return risky, err
	})
	// Stats that answer before the probe decides leave it undecided too: over a window as long, it would only race
	// them again.
	lp.overtaken = func() { p.markClassLegacyProbeUndecided(undecidedKey, window) }
	lp.race = window > logfmtShortWindow
	return lp, risky
}

// classLegacyUndecidedKeyPrefix versions the remembered undecided windows of the class's full parse-risk probe (local
// cache only).
const classLegacyUndecidedKeyPrefix = "logfmt-legacy-undecided:v1:"

// classLegacyProbeUndecided reports a full parse-risk probe of the class the grace ended, under key, over a window no
// longer than window: a probe over this one would take as long or longer. The entry lives for the parse-risk probe
// cache TTL, so the probe is tried again once it expires.
func (p *Proxy) classLegacyProbeUndecided(ctx context.Context, key string, window time.Duration) bool {
	if p.cache == nil {
		return false
	}
	raw, _, ok := p.cacheGetWithTTL(ctx, p.cache, key)
	if !ok {
		return false
	}
	undecided, err := strconv.ParseInt(string(raw), 10, 64)
	return err == nil && window >= time.Duration(undecided)
}

func (p *Proxy) markClassLegacyProbeUndecided(key string, window time.Duration) {
	if p.cache != nil && p.parseRiskProbeCacheTTL > 0 {
		p.cache.SetLocalOnlyWithTTL(key, []byte(strconv.FormatInt(int64(window), 10)), p.parseRiskProbeCacheTTL)
	}
}

func (lp *logfmtLegacyProbe) cancelProbe() {
	if lp != nil {
		lp.cancel()
	}
}
