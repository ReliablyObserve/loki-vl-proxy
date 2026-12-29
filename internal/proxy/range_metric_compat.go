package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/grafana/jsonparser"
	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

type statsCompatSpec struct {
	BaseQuery   string
	GroupBy     []string
	OrigGroupBy []string // original Loki label names before VL translation (e.g. detected_level → level)
	ByExplicit  bool     // true when "by ()" was present — aggregate all into one series
	Func        string
	Field       string
	// Gate is the unwrap gate the decoded base query ended with (translator.DecodeStats), and UnwrapField the
	// field it converts; gated reads whether BaseQuery still ends with it.
	Gate        string
	UnwrapField string
}

// gated reports whether the base query ends with the unwrap gate: true after a rewrite that leaves the gate last
// (withWindowPhaseFilter), false once it is off (withoutUnwrapGate).
func (s statsCompatSpec) gated() bool {
	return s.Gate != "" && strings.HasSuffix(s.BaseQuery, s.Gate)
}

// ungated is the base query without the unwrap gate.
func (s statsCompatSpec) ungated() string {
	if s.gated() {
		return strings.TrimSuffix(s.BaseQuery, s.Gate)
	}
	return s.BaseQuery
}

type originalRangeMetricSpec struct {
	Func        string
	Window      time.Duration
	UnwrapField string
	UnwrapConv  string
	HasUnwrap   bool
	BaseQuery   string // inner stream selector + pipeline, without range window [T]
	// WindowText is the range as written ("5m", "0s"), for the client error of a range the proxy cannot read.
	WindowText string
}

// windowRefusal is the client error for a range metric whose original spec the proxy cannot read, or whose range
// is not a positive duration (see rangeWindowRefusal).
func (s originalRangeMetricSpec) windowRefusal(read bool) *lokierr.Error {
	if !read {
		return notServed("range-metric-spec", nil)
	}
	return rangeWindowRefusal(s.WindowText)
}

type rangeMetricSample struct {
	ts    int64
	value float64
}

var (
	rangeMetricUnwrapRE = regexp.MustCompile(`(?s)\|\s*unwrap\s+([^|\[]+)`)
	outerAggregationRE  = regexp.MustCompile(`^(?:sum|avg|max|min|count(?:_values)?|stddev|stdvar|sort(?:_desc)?|topk|bottomk)\s*(?:(?:by|without)\s*\([^)]*\)\s*)?`)
	withoutClauseRE     = regexp.MustCompile(`\bwithout\s*\(`)
	outerByAfterRE      = regexp.MustCompile(`\)\s+by\s*\(([^)]+)\)\s*$`)
	outerByBeforeRE     = regexp.MustCompile(`^(?:sum|avg|min|max|count[^(]*|stddev|stdvar)\s+by\s*\(([^)]+)\)\s*\(`)
)

// parseSingleFieldCountSpec accepts only a translated query of the exact shape
// `<base> | stats by (<field>) count()` — the shape the single-field count
// paths (the Drilldown ranked breakdown, the top-value rescue of the window path) rebuild
// from BaseQuery. parseStatsCompatSpec reads only the first stats pipe, so the rate
// translation `| stats by (f) count() as __lvp_inner | math __lvp_inner/<window>
// ...` also reports Func "count"; rebuilding it as a bare count() drops the
// per-second division and returns raw window counts where Loki returns rates.
func parseSingleFieldCountSpec(logsqlQuery string) (statsCompatSpec, bool) {
	spec, ok := parseStatsCompatSpec(logsqlQuery)
	if !ok || spec.Func != "count" || len(spec.GroupBy) != 1 {
		return statsCompatSpec{}, false
	}
	// The count() stats pipe must be the final stage.
	rest := logsqlQuery[strings.Index(logsqlQuery, "| stats ")+len("| stats "):]
	if strings.Contains(rest, "|") || !strings.HasSuffix(strings.TrimSpace(rest), "count()") {
		return statsCompatSpec{}, false
	}
	return spec, true
}

// stripOuterLabelReplace removes label_replace(v, ...) wrappers from a logql
// expression, returning the innermost wrapped expression. This allows
// parseOriginalRangeMetricSpec to reach the actual metric function even when
// the query is wrapped in one or more label_replace() calls.
func stripOuterLabelReplace(logql string) string {
	return stripOuterCalls(logql, "label_replace(")
}

// stripLabelTransforms finds the metric expression under label_replace calls.
func stripLabelTransforms(logql string) string {
	return stripOuterCalls(logql, "label_replace(")
}

func stripOuterCalls(logql string, prefixes ...string) string {
	// A nesting is read through one ArgumentReader of the whole text from its second call on: reading each call's
	// first argument from the text would read every call nested in it again, at every level.
	whole, base := logql, 0
	var reader *logqlpkg.ArgumentReader
	for level := 0; ; level++ {
		trimmed := strings.TrimLeftFunc(logql, unicode.IsSpace)
		base += len(logql) - len(trimmed)
		logql = strings.TrimRightFunc(trimmed, unicode.IsSpace)
		inner, ok := "", false
		for _, prefix := range prefixes {
			if strings.HasPrefix(logql, prefix) {
				// The first argument, up to the comma outside strings and brackets,
				// of a call that is the whole expression: `label_replace(a, ...) / b`
				// is a binary, not a transform.
				args := logql[len(prefix):]
				n := 0
				if level == 0 {
					n = logqlpkg.FirstArgumentLen(args)
				} else {
					if reader == nil {
						reader = logqlpkg.NewArgumentReader(whole)
					}
					n = min(reader.FirstArgumentLen(base+len(prefix)), len(args))
				}
				inner, ok = args[:n], n < len(args) && args[n] == ','
				end := len(inner)
				for end < len(args) && args[end] == ',' {
					end += 1 + logqlpkg.FirstArgumentLen(args[end+1:])
				}
				ok = ok && end < len(args) && strings.TrimSpace(args[end+1:]) == ""
				base += len(prefix)
				break
			}
		}
		if !ok {
			return logql
		}
		logql = inner
	}
}

func parseOriginalRangeMetricSpec(logql string) (originalRangeMetricSpec, bool) {
	logql = strings.TrimSpace(logql)
	// Strip label_replace wrappers so the inner metric function is visible.
	logql = stripOuterLabelReplace(logql)
	// Strip outer aggregations like "sum by (method) (rate(...))" → "rate(...)"
	// so we parse the inner range function, not the aggregation operators; a
	// nested one (sum(max(rate(...)))) goes down to the range function too.
	// A vector aggregation over another one, in either spelling of its grouping,
	// goes down to the range aggregation under every level at once.
	nestedRange, nested := nestedVectorRange(logql)
	if nested {
		logql = nestedRange
	}
	for depth := 0; !nested; depth++ {
		loc := outerAggregationRE.FindStringIndex(logql)
		if loc == nil || loc[0] != 0 || loc[1] >= len(logql) {
			break
		}
		if depth > 0 && (withoutClauseRE.MatchString(logql[:loc[1]]) || translator.FoldingWithoutOp(logql) != "") {
			// A nested `without` is not the aggregation the proxy folds
			// (the outermost one): it is answered as it was before.
			break
		}
		inner := strings.TrimSpace(logql[loc[1]:])
		wrapped := strings.HasPrefix(inner, "(") && strings.HasSuffix(inner, ")")
		if !wrapped && depth > 0 {
			// A range function whose name starts like an aggregation's
			// (count_over_time): the operators are already stripped.
			break
		}
		if wrapped {
			inner = strings.TrimSpace(inner[1 : len(inner)-1])
		}
		logql = inner
	}
	openIdx := strings.Index(logql, "(")
	closeIdx := strings.LastIndex(logql, ")")
	if openIdx <= 0 || closeIdx <= openIdx {
		return originalRangeMetricSpec{}, false
	}

	spec := originalRangeMetricSpec{
		Func: strings.TrimSpace(logql[:openIdx]),
	}
	body := strings.TrimSpace(logql[openIdx+1 : closeIdx])
	bracketOpen := strings.LastIndex(body, "[")
	bracketClose := strings.LastIndex(body, "]")
	if bracketOpen < 0 || bracketClose <= bracketOpen {
		return originalRangeMetricSpec{}, false
	}
	spec.WindowText = strings.TrimSpace(body[bracketOpen+1 : bracketClose])
	spec.Window = parseLokiDuration(spec.WindowText)
	if spec.Window < 0 {
		return originalRangeMetricSpec{}, false
	}
	spec.BaseQuery = strings.TrimSpace(body[:bracketOpen])

	unwrap := rangeMetricUnwrapRE.FindStringSubmatch(body)
	if len(unwrap) == 2 {
		spec.HasUnwrap = true
		spec.UnwrapField, spec.UnwrapConv = parseUnwrapExpression(unwrap[1])
	}

	return spec, true
}

// isLogRangeWindowFunc reports the log-line range functions whose Loki window
// (t-range, t] excludes lines on its lower edge and includes the evaluation time.
// A rate over an unwrapped label (unwrap_rate) reads the same window.
func isLogRangeWindowFunc(manualFunc string) bool {
	switch manualFunc {
	case "rate", "count_over_time", "bytes_over_time", "bytes_rate", "unwrap_rate":
		return true
	}
	return false
}

func isManualRangeStatsFunc(funcName string) bool {
	switch strings.TrimSpace(funcName) {
	case "rate", "count", "sum_len", "sum", "avg", "max", "min", "stddev", "stdvar", "quantile", "first", "last", "__rate_counter__":
		return true
	default:
		return false
	}
}

func normalizeManualMetricFunction(spec statsCompatSpec, origSpec originalRangeMetricSpec) string {
	switch strings.TrimSpace(origSpec.Func) {
	case "rate":
		if origSpec.HasUnwrap {
			// rate over an unwrapped label: its sum per second.
			return "unwrap_rate"
		}
		return "rate"
	case "count_over_time":
		return "count_over_time"
	case "bytes_over_time":
		return "bytes_over_time"
	case "bytes_rate":
		return "bytes_rate"
	case "sum_over_time":
		return "sum"
	case "avg_over_time":
		return "avg"
	case "max_over_time":
		return "max"
	case "min_over_time":
		return "min"
	case "stddev_over_time":
		return "stddev"
	case "stdvar_over_time":
		return "stdvar"
	case "first_over_time":
		return "first"
	case "last_over_time":
		return "last"
	case "rate_counter":
		return "rate_counter"
	case "quantile_over_time":
		return "quantile"
	}

	switch strings.TrimSpace(spec.Func) {
	case "rate":
		return "rate"
	case "count":
		return "count_over_time"
	case "sum_len":
		if strings.TrimSpace(origSpec.Func) == "bytes_rate" {
			return "bytes_rate"
		}
		return "bytes_over_time"
	case "sum":
		return "sum"
	case "avg":
		return "avg"
	case "max":
		return "max"
	case "min":
		return "min"
	case "stddev":
		return "stddev"
	case "stdvar":
		return "stdvar"
	case "quantile":
		return "quantile"
	case "first":
		return "first"
	case "last":
		return "last"
	case "__rate_counter__":
		return "rate_counter"
	default:
		return ""
	}
}

func metricFuncRequiresUnwrap(funcName string) bool {
	switch strings.TrimSpace(funcName) {
	case "sum_over_time", "avg_over_time", "max_over_time", "min_over_time", "stddev_over_time", "stdvar_over_time", "first_over_time", "last_over_time", "quantile_over_time", "rate_counter":
		return true
	default:
		return false
	}
}

func unwrapErrorFuncName(funcName string) string {
	funcName = strings.TrimSpace(funcName)
	if funcName != "" {
		return funcName
	}
	return "range_aggregation"
}

func parseStatsQuantileSpec(field string) (float64, string, bool) {
	parts := strings.SplitN(field, ",", 2)
	if len(parts) != 2 {
		return 0, "", false
	}
	phi, err := strconv.ParseFloat(strings.TrimSpace(parts[0]), 64)
	if err != nil {
		return 0, "", false
	}
	return phi, strings.TrimSpace(parts[1]), true
}

func parseUnwrapExpression(expr string) (field, conv string) {
	expr = strings.TrimSpace(expr)
	expr = strings.Trim(expr, "`\"")

	switch {
	case strings.HasPrefix(expr, "duration_seconds(") && strings.HasSuffix(expr, ")"):
		// Loki converts it as duration() (registry semantics/unwrap-duration-seconds).
		field = strings.TrimSpace(expr[len("duration_seconds(") : len(expr)-1])
		conv = "duration"
	case strings.HasPrefix(expr, "duration(") && strings.HasSuffix(expr, ")"):
		field = strings.TrimSpace(expr[len("duration(") : len(expr)-1])
		conv = "duration"
	case strings.HasPrefix(expr, "bytes(") && strings.HasSuffix(expr, ")"):
		field = strings.TrimSpace(expr[len("bytes(") : len(expr)-1])
		conv = "bytes"
	default:
		field = strings.TrimSpace(expr)
	}

	field = strings.Trim(field, "`\"")
	return field, conv
}

// parseOriginalByLabels extracts the outer by(...) label names from a LogQL
// metric query. Handles both "sum(...) by (labels)" and "sum by (labels) (...)"
// forms. Returns nil when no outer by-clause is present.
func parseOriginalByLabels(logql string) []string {
	if labels, ok := innermostByLabels(logql); ok {
		return labels
	}
	if innermostWithout(logql) {
		// The stats read each series' own labels (its stream and level) for the without to fold: no by label of a
		// level above names a column of them.
		return nil
	}
	var raw string
	if m := outerByAfterRE.FindStringSubmatch(logql); m != nil {
		raw = m[1]
	} else if m := outerByBeforeRE.FindStringSubmatch(logql); m != nil {
		raw = m[1]
	}
	if raw == "" {
		return nil
	}
	var out []string
	for _, l := range strings.Split(raw, ",") {
		if l = strings.TrimSpace(l); l != "" {
			out = append(out, l)
		}
	}
	return out
}

// innermostWithout reports a chain of vector aggregations (under any label_replace) whose innermost level groups
// `without`.
func innermostWithout(logql string) bool {
	if !strings.Contains(logql, "without") {
		return false
	}
	expr, ok := sharedLogQLExpr(stripOuterLabelReplace(strings.TrimSpace(logql)))
	if !ok {
		return false
	}
	var innermost *logqlpkg.VectorAggregation
	for {
		agg, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		innermost, expr = agg, agg.Inner
	}
	return innermost != nil && innermost.Grouping != nil && innermost.Grouping.Without
}

func (p *Proxy) handleStatsCompatRange(w http.ResponseWriter, r *http.Request, originalLogql string, stats physical.VLStats) bool {
	// The capture sets of the query's regexp and pattern stages, for the stats readers (captureSetsFrom).
	r = r.WithContext(withCaptureSets(r.Context(), metricCaptureSets(originalLogql)))
	// A stats query answered as translated (statsNative: a stdvar_over_time's
	// standard deviation, squared by the caller) takes only the window
	// evaluator, for the function the stats compute: its windows merge from
	// buckets like the client's function would.
	native := statsNative(r.Context())
	// Queries containing | math are multi-stage VL rate pipelines built by the translator
	// (e.g. sum(rate({...} | json [w]))). For tumbling windows (range == step), VL can
	// execute them natively — no manual decomposition needed. For any other range, fall
	// through to the manual path which evaluates each step's (T-range, T] window.
	//
	// Exception: queries with parser stages (| json, | logfmt, etc.) without an explicit
	// "| drop __error__" opt-in must NOT use VL native stats for tumbling windows. Loki
	// excludes parse-failed lines from metric aggregation; VL counts all lines. The manual
	// path (collectRangeMetricSamples) preserves Loki's error-exclusion semantics.
	// The unwrap gate's own math pipe does not make a query one of these.
	if p.nativeMathTumblingStatsCompatible(r, originalLogql, stats) {
		return false
	}
	spec, ok := statsSpecOf(stats)
	if !ok {
		return false
	}
	// first and last over time read a row per series (row_min, row_max): only
	// their windows longer than the step are evaluated here, merged from buckets
	// (unwrapWindowBuckets); the others keep the step buckets.
	rows := firstLastRowStats(spec.Func)
	if !rangeStatsFunc(spec.Func) {
		return false
	}
	origSpec, hasOrigSpec := parseOriginalRangeMetricSpec(originalLogql)
	step, _ := parsePositiveStepDuration(r.FormValue("step"))
	if windowRouteOnly(native, rows, origSpec, step) {
		// Only a window longer than the step is evaluated here (unwrapWindowRoute).
		return false
	}
	// Capture original Loki by-labels so we can translate VL label names back
	// in the metric response (e.g. VL "level" → Loki "detected_level").
	spec.OrigGroupBy = parseOriginalByLabels(originalLogql)
	forceRawLevelRows := hasOrigSpec && p.extractionListNeedsRawLevelRows(origSpec.BaseQuery, spec.OrigGroupBy)

	manualFunc := manualFunctionOf(spec, origSpec, native)
	if manualFunc == "" {
		return false
	}
	rangeEqualsStep := statsRangeIsTumbling(origSpec.Window, step)
	// For tumbling windows, an explicit "| drop __error__" in the original LogQL opts in to
	// VL's count-all semantics (parse failures counted). The query's plan finds the
	// pipeline of the range aggregation in every spelling (a pipeline after the range, a
	// parenthesised log query).
	if manualFunc != "quantile" && rangeEqualsStep && queryUsesParserStages(spec.BaseQuery) && hasOrigSpec && queryDropsOnlyErrorAfterParser(originalLogql) && !forceRawLevelRows {
		return false
	}
	// Native step buckets answer sum, avg, max and min over time with unwrap
	// for a range up to the step; a longer range merges its windows from
	// anchored buckets (unwrapWindowBuckets).
	unwrapSpec, grouped, unwrapWindows := p.unwrapWindowRoute(r, spec, origSpec, hasOrigSpec, manualFunc, originalLogql, step)
	if firstLastKeepsStepBuckets(rows, unwrapWindows, forceRawLevelRows) {
		return false
	}
	if native {
		// Only the window evaluator, for a window longer than the step (checked
		// above, so the range is read and holds an unwrap). The caller squares the
		// deviation; no aggregation folds before it (the stats already group by
		// the outer labels).
		if !unwrapWindows {
			return false
		}
		return p.proxyManualRangeMetricRange(w, r, unwrapSpec, origSpec, manualFunc)
	}
	if !forceRawLevelRows && !unwrapWindows && !shouldUseManualRangeMetricCompat(spec.BaseQuery, manualFunc, rangeEqualsStep) {
		return false
	}
	if !hasOrigSpec || origSpec.Window <= 0 {
		p.fail(w, r, origSpec.windowRefusal(hasOrigSpec))
		return true
	}
	if metricFuncRequiresUnwrap(origSpec.Func) && (!origSpec.HasUnwrap || strings.TrimSpace(origSpec.UnwrapField) == "") {
		p.fail(w, r, withoutUnwrapError(unwrapErrorFuncName(origSpec.Func)))
		return true
	}
	if grouped {
		// VictoriaLogs groups the buckets by the outer labels (unwrapGroupPushdown).
		return p.proxyManualRangeMetricRange(w, r, unwrapSpec, origSpec, manualFunc)
	}
	// A bare outer aggregation without by() collapses all streams into one empty-label
	// series in Loki. Set ByExplicit=true so buildManualMetricLabels returns {} and
	// collectRangeMetricSamples produces a single series — not one per stream.
	if len(spec.GroupBy) == 0 && !spec.ByExplicit && queryOuterUngrouped(originalLogql) {
		spec.ByExplicit = true
	}
	if manualFunc == "quantile" {
		if shaped, shapedSpec, ok := p.withQuantileShape(r, originalLogql, spec); ok {
			return p.proxyManualRangeMetricRange(w, shaped, shapedSpec, origSpec, manualFunc)
		}
	}
	// The evaluator decides on the request's query text (isSumAllLogRange): the
	// fold must read the same text.
	return foldVectorAggregations(p, w, r, r.FormValue("query"), func(w http.ResponseWriter, r *http.Request) bool {
		return p.proxyManualRangeMetricRange(w, r, spec, origSpec, manualFunc)
	})
}

// windowLongerThanStep reports an unwrap range function whose range is longer
// than the step: the windows the evaluator merges from buckets.
func windowLongerThanStep(origSpec originalRangeMetricSpec, step time.Duration) bool {
	return origSpec.HasUnwrap && origSpec.Window > step
}

// windowRouteOnly reports a stats query that only the window evaluator answers
// here (one answered as translated, native, or first or last over time, rows)
// whose window is not longer than the step: it keeps its step buckets.
func windowRouteOnly(native, rows bool, origSpec originalRangeMetricSpec, step time.Duration) bool {
	return (native || rows) && !windowLongerThanStep(origSpec, step)
}

// firstLastRowStats reports the stats of first and last over time: the row of
// the earliest (row_min) or the latest (row_max) time per series.
func firstLastRowStats(fn string) bool { return fn == "row_min" || fn == "row_max" }

// rangeStatsFunc reports a stats function the range evaluator reads: the
// manual range functions, and first and last over time.
func rangeStatsFunc(fn string) bool { return isManualRangeStatsFunc(fn) || firstLastRowStats(fn) }

// firstLastKeepsStepBuckets reports first or last over time (rows) that the
// window evaluator does not take: its windows do not merge from buckets
// (unwrapWindows), or a level the proxy reads from raw rows is asked for. The
// step buckets answer them, as before.
func firstLastKeepsStepBuckets(rows, unwrapWindows, forceRawLevelRows bool) bool {
	return rows && (!unwrapWindows || forceRawLevelRows)
}

// manualFunctionOf is the function the evaluator computes: the client's, or,
// for a stats query answered as translated (native), the one the stats compute.
func manualFunctionOf(spec statsCompatSpec, origSpec originalRangeMetricSpec, native bool) string {
	if native {
		return normalizeManualMetricFunction(spec, originalRangeMetricSpec{})
	}
	return normalizeManualMetricFunction(spec, origSpec)
}

func (p *Proxy) nativeMathTumblingStatsCompatible(r *http.Request, originalLogql string, stats physical.VLStats) bool {
	if !strings.Contains(stats.UngatedText, "| math ") {
		return false
	}
	step, stepOk := parsePositiveStepDuration(r.FormValue("step"))
	origSpec, hasOrigSpec := parseOriginalRangeMetricSpec(originalLogql)
	if !stepOk || !hasOrigSpec || origSpec.Window <= 0 || !statsRangeIsTumbling(origSpec.Window, step) {
		return false
	}
	spec, specOk := statsSpecOf(stats)
	// Parser stages without an explicit drop-error opt-in require the manual path
	// to preserve Loki's error-exclusion semantics; the query's plan reads the opt-in.
	if !specOk || !queryUsesParserStages(spec.BaseQuery) {
		return true
	}
	return queryDropsOnlyErrorAfterParser(originalLogql) &&
		!p.extractionListNeedsRawLevelRows(origSpec.BaseQuery, parseOriginalByLabels(originalLogql))
}

// statsRangeIsTumbling reports whether native step buckets answer a range
// metric: only when the range equals the step, where one VictoriaLogs bucket is
// exactly one Loki window (the stats_query_range offset arg places the bucket
// edges on the request's windows). With range < step a bucket also holds the
// lines between windows, which Loki never counts, and with range > step the
// windows overlap; both use the anchored window evaluator, for Grafana Logs
// Drilldown requests too.
func statsRangeIsTumbling(window, step time.Duration) bool {
	return step > 0 && window > 0 && window == step
}

// A named parser does not expose an unlisted level from the line. VL's stats
// routes group by its projected level column, so only row evaluation can tell
// that value from a real stream label while retaining detected_level.
func (p *Proxy) extractionListNeedsRawLevelRows(baseQuery string, groupBy []string) bool {
	if !slices.Contains(groupBy, "level") {
		return false
	}
	exposure := p.lineFieldExposure(baseQuery)
	return exposure != nil && len(exposure.extractions) > 0 && !exposure.names.has("level")
}

// instantDropAnsweredByStats reports an instant query VictoriaLogs' stats answer as translated:
//   - Parser stages with an explicit drop of the error labels right after them. VL correctly evaluates
//     [time-range, time] for instant queries; the drop-error opt-in means parse-failed lines are intentionally
//     excluded, so count-all semantics are acceptable.
//   - A sum of a count over a numeric filter's guarded text, with or without a drop of the error labels: VictoriaLogs'
//     stats answer it as they answer the range query (lower.SummedNumericFilter). The row evaluator reads the rows
//     again: it derives their level otherwise (semantics/label-filter-numeric-error-label), keeps a series per stream
//     under an ungrouped sum of a rate, and compares a parsed empty key where Loki compares the stream label of its
//     name (semantics/json-number-filter-instant-sum).
func instantDropAnsweredByStats(baseQuery, originalLogql string) bool {
	if queryUsesParserStages(baseQuery) && queryDropsOnlyErrorAfterParser(originalLogql) {
		return true
	}
	return lower.SummedNumericFilter(resolvedPlan(originalLogql))
}

func (p *Proxy) handleStatsCompatInstant(w http.ResponseWriter, r *http.Request, originalLogql string, stats physical.VLStats) bool {
	r = r.WithContext(withCaptureSets(r.Context(), metricCaptureSets(originalLogql)))
	if statsNative(r.Context()) {
		return false
	}
	spec, ok := statsSpecOf(stats)
	if !ok {
		return false
	}
	if !isManualRangeStatsFunc(spec.Func) {
		return false
	}
	spec.OrigGroupBy = parseOriginalByLabels(originalLogql)
	origSpec, hasOrigSpec := parseOriginalRangeMetricSpec(originalLogql)

	manualFunc := normalizeManualMetricFunction(spec, origSpec)
	if manualFunc == "" {
		return false
	}
	// The series are the dynamic identity of a parser: VictoriaLogs takes the function per series and the
	// aggregation over them (lower.DynamicUnwrapIdentity).
	if p.dynamicIdentityFor(r.Context(), originalLogql) {
		return false
	}
	// An ungrouped sum of an additive unwrap function (rate, sum_over_time): the
	// translated query ends in the outer sum, so VictoriaLogs answers one series
	// from stats; the manual evaluator below would keep a series per stream.
	if hasOrigSpec && origSpec.HasUnwrap && isSumAllLogRange(originalLogql) {
		return false
	}
	// A sum, with no clause or a by clause, of a count or a rate over an unpack: VictoriaLogs answers it from
	// stats, as it does the range query. The evaluator below groups a rate by the stream the translated stats name
	// and reads every line of the window, which fails past its limits.
	if hasOrigSpec && !origSpec.HasUnwrap && isUnpackSum(originalLogql) {
		return false
	}
	if manualFunc != "quantile" && hasOrigSpec && instantDropAnsweredByStats(spec.BaseQuery, originalLogql) {
		return false
	}
	// Instant queries have no step: the range window is the entire lookback interval,
	// not a sliding window. VL native stats correctly evaluates [time-range, time].
	// Only rate_counter still requires the manual path (counter-reset semantics).
	// Exception: parser-stage queries without explicit drop-error still use the manual path
	// so that bare outer aggregations (sum without by()) correctly collapse all streams into
	// one series via ByExplicit=true. Native VL stats returns per-stream series for such
	// queries; the manual path aggregates them into the expected single series.
	if queryUsesParserStages(spec.BaseQuery) {
		// Parser+no-drop-error → always manual for correct stream-collapse semantics.
	} else if !shouldUseManualRangeMetricCompat(spec.BaseQuery, manualFunc, true) {
		return false
	}
	if !hasOrigSpec || origSpec.Window <= 0 {
		p.fail(w, r, origSpec.windowRefusal(hasOrigSpec))
		return true
	}
	if metricFuncRequiresUnwrap(origSpec.Func) && (!origSpec.HasUnwrap || strings.TrimSpace(origSpec.UnwrapField) == "") {
		p.fail(w, r, withoutUnwrapError(unwrapErrorFuncName(origSpec.Func)))
		return true
	}
	// A bare outer aggregation without by() collapses all streams into one empty-label
	// series in Loki. Set ByExplicit=true so buildManualMetricLabels returns {} and
	// collectRangeMetricSamples produces a single series — not one per stream.
	if len(spec.GroupBy) == 0 && !spec.ByExplicit && queryOuterUngrouped(originalLogql) {
		spec.ByExplicit = true
	}
	if manualFunc == "quantile" {
		if shaped, shapedSpec, ok := p.withQuantileShape(r, originalLogql, spec); ok {
			return p.proxyManualRangeMetricInstant(w, shaped, shapedSpec, origSpec, manualFunc)
		}
	}
	return foldVectorAggregations(p, w, r, originalLogql, func(w http.ResponseWriter, r *http.Request) bool {
		return p.proxyManualRangeMetricInstant(w, r, spec, origSpec, manualFunc)
	})
}

// parseTopKWrapper detects a top-level topk(K, expr) or bottomk(K, expr) wrapper
// in any of Loki's spellings. Returns k, whether descending (true=topk,
// false=bottomk) and its by()/without() clause, ok=true only when topk/bottomk
// is outermost with a valid positive integer K.
func parseTopKWrapper(logql string) (k int, descending bool, group *logqlpkg.Grouping, ok bool) {
	if strings.TrimSpace(logql) == "" {
		return 0, false, nil, false
	}
	// The query's plan (resolvedPlan): one parse per query text, shared with the other plan reads.
	p := resolvedPlan(strings.TrimSpace(logql))
	if p == nil {
		return 0, false, nil, false
	}
	rank, isRank := p.Root.(*queryplan.Rank)
	if !isRank || rank.K <= 0 {
		return 0, false, nil, false
	}
	// The grouping is the shared plan's: callers read it and never change it.
	switch rank.Op {
	case logqlpkg.VectorTopK:
		return rank.K, true, rank.By, true
	case logqlpkg.VectorBottomK:
		return rank.K, false, rank.By, true
	}
	return 0, false, nil, false
}

// shouldUseManualRangeMetricCompat reports whether the given metric function
// must be aggregated in the proxy (manual path) rather than offloaded to
// VictoriaLogs /select/logsql/stats_query_range.
//
// rangeEqualsStep must be true when the LogQL range window equals the query
// step. When true, VL's native rate() — which buckets by the step interval —
// is semantically identical to LogQL rate()[range]. Pass false to keep the
// sliding-window manual path for cases where range != step.
func shouldUseManualRangeMetricCompat(baseQuery, manualFunc string, rangeEqualsStep bool) bool {
	manualFunc = strings.TrimSpace(manualFunc)
	// Loki interpolates between adjacent ranked samples. VL's quantile uses a
	// different rank selection, and its range endpoint uses tumbling buckets.
	// The proxy evaluates quantiles from VictoriaLogs' value counts per bucket
	// (collectQuantileHistogram), rate_counter from raw rows.
	if manualFunc == "rate_counter" || manualFunc == "quantile" {
		return true
	}

	// For sliding windows (range != step) VL native stats_query_range buckets by the
	// step interval (tumbling windows) while LogQL evaluates each point over [T-range, T].
	// When the data distribution is non-uniform the two diverge. Route to the manual
	// log-fetch path for correct sliding-window semantics.
	// When range == step windows are non-overlapping and native VL stats is equivalent,
	// including for queries that use parser stages (| unpack_json, | unpack_logfmt): VL stats_query_range
	// natively supports inline filter pipelines and parser stages.
	switch manualFunc {
	case "rate", "bytes_rate", "count_over_time", "bytes_over_time", "unwrap_rate":
		return !rangeEqualsStep
	}

	if !queryUsesParserStages(baseQuery) {
		return false
	}

	// Parser stages present — native VL stats is safe for unwrap-based aggregations
	// (parse failures self-filter via absent fields) and for non-sliding windows.
	switch manualFunc {
	case "avg", "sum", "min", "max", "quantile", "stddev", "stdvar", "first", "last":
		return false
	default:
		return true
	}
}

// proxyManualRangeMetricRange evaluates a range metric in the proxy. Like Loki,
// it emits a sample only for steps whose window (t-range, t] holds log lines,
// for every client: absent steps stay absent (no zero-fill), which also keeps
// absent series out of topk/bottomk ranking.
func (p *Proxy) proxyManualRangeMetricRange(w http.ResponseWriter, r *http.Request, spec statsCompatSpec, origSpec originalRangeMetricSpec, manualFunc string) bool {
	markQueryStepsEvaluated(r.Context())
	// The first translated stats clause may group by stream before the outer
	// sum. For additive log metrics, combine the raw counts/bytes before window
	// evaluation and keep the native stats fast path for aggregate-all queries.
	if isSumAllLogRange(r.FormValue("query")) {
		spec.GroupBy, spec.OrigGroupBy = nil, nil
		spec.ByExplicit = true
	}
	startTS, err := parseTimestamp(r.FormValue("start"))
	if err != nil {
		p.fail(w, r, timestampParamError("start", r.FormValue("start")))
		return true
	}
	endTS, err := parseTimestamp(r.FormValue("end"))
	if err != nil {
		p.fail(w, r, timestampParamError("end", r.FormValue("end")))
		return true
	}
	step := parseLokiDuration(formatVLStep(r.FormValue("step")))
	if step <= 0 {
		step = time.Minute
	}
	field, quantile, fieldErr := p.resolveManualMetricField(p.labelsFor(r.Context()), spec, origSpec, manualFunc)
	if fieldErr != nil {
		p.fail(w, r, fieldErr)
		return true
	}
	if field == "" {
		p.fail(w, r, withoutUnwrapError(unwrapErrorFuncName(origSpec.Func)))
		return true
	}
	forceRawLevelRows := p.extractionListNeedsRawLevelRows(origSpec.BaseQuery, spec.OrigGroupBy)

	// Fast path: count_over_time / rate / bytes_over_time / bytes_rate with
	// explicit groupBy — use VL's stats_query_range endpoint which returns
	// pre-aggregated Prometheus buckets, avoiding reading every raw log entry.
	// Conditions: (1) field is __count__ or __bytes__, (2) groupBy has no _stream
	// sentinel (stats endpoint can group by stream labels; sentinel means caller
	// needs VL to enumerate all distinct streams — skip), (3) labels are explicit
	// (non-empty groupBy or byExplicit aggregate-all).
	// quantile_over_time reads VictoriaLogs' counts of the converted value.
	gated, quantileCounts := spec, readsQuantileCounts(manualFunc, spec)
	// rate_counter under sum: when no series holds two samples, the windows
	// rate 0 and only their presence is read (rate_counter_singletons.go).
	counterSpec, counterFunc := spec, manualFunc
	counterProof, spec, manualFunc := p.startRateCounterProof(r, spec, manualFunc, field, startTS.Add(-origSpec.Window), endTS)
	spec, rawSpec, statsAggFunc := unwrapManualSpecs(spec, manualFunc)
	switch field {
	case "__count__":
		statsAggFunc = "count() as c"
	case "__bytes__":
		// Retain empty log lines without scanning raw logs: byte sum zero
		// alone cannot distinguish an absent bucket from a present empty line.
		statsAggFunc = "sum_len(_msg) as c, count() as __sample_count"
	}
	// Bucket edges must coincide with every evaluation window edge. When no
	// bounded bucket grid exists, the exact raw-sample evaluator answers.
	// fetchStart is the left edge of the first bucket (or raw fetch), and
	// sampleShift moves bucket labels onto the window they hold.
	fetchStart, sampleShift := startTS.Add(-origSpec.Window), time.Duration(0)
	bucket, bucketsOK := slidingStatsBucket(step, origSpec.Window)
	if origSpec.Window < step {
		// Windows shorter than the step are disjoint. Keep only lines inside one,
		// so a bucket per step, (t-step, t], holds exactly the window (t-range, t]
		// and a raw fetch reads only window lines. gcd(step, range) buckets would
		// grow with every step that range does not divide (a 604.8s step and a
		// 5m range need 2.4s buckets: 252k per series over 7 days).
		spec.BaseQuery = withWindowPhaseFilter(r.Context(), spec.BaseQuery, startTS, step, origSpec.Window)
		rawSpec.BaseQuery = withWindowPhaseFilter(r.Context(), rawSpec.BaseQuery, startTS, step, origSpec.Window)
		gated.BaseQuery = withWindowPhaseFilter(r.Context(), gated.BaseQuery, startTS, step, origSpec.Window)
		fetchStart, sampleShift = startTS.Add(-step), step-origSpec.Window
		bucket, bucketsOK = slidingStatsBucket(step, step)
	}
	noteReadGrid(r.Context(), "buckets", step, origSpec.Window, bucket, readGridBuckets(startTS, endTS, origSpec.Window, bucket))
	if !forceRawLevelRows && p.slidingWindowStatsApplies(r.Context(), spec, field, startTS, endTS, step, origSpec.Window, bucket, bucketsOK) {
		if !p.writeRankedRangeFromBuckets(w, r.Context(), spec, statsAggFunc, field, manualFunc, fetchStart, startTS, endTS, step, origSpec.Window, bucket, bucketsOK, sampleShift) {
			p.writeSlidingStatsRoute(w, r.Context(), spec, manualFunc, field, startTS, endTS, step, origSpec.Window)
		}
		return true
	}
	// An extraction list's series identity on a range longer than the step: the windows are evaluated in time chunks,
	// each read under the per-chunk bound and folded as it is read (listed_window_chunks.go).
	// So is every other series identity whose read over the whole range passed the stats body bound on this replica
	// (windowReadOverflowed), or passes it below.
	chunkReads := listedChunkReads{bucketsOK: bucketsOK, counter: counterProof != nil, quantile: quantileCounts, rawRows: &forceRawLevelRows,
		overflowed: p.windowReadOverflowed(r, step, bucket)}
	windowAggFunc := statsAggFunc
	if p.listedWindowChunksRoute(w, r, chunkReads, spec, origSpec, manualFunc, windowAggFunc, startTS, endTS, step, bucket, sampleShift) {
		return true
	}
	if !bucketsOK || (bucket > 0 && (endTS.Sub(startTS)+origSpec.Window)/bucket > heavyQueryBucketThreshold) {
		// No bucket grid, or more buckets than Loki's 11,000-point limit:
		// VictoriaLogs would build every point in memory. The raw evaluator is
		// bounded by -manual-range-metric-row-limit, so it answers instead.
		statsAggFunc, quantileCounts = "", false
	}
	if quantileCounts && !forceRawLevelRows {
		markQueryStepsRoute(r.Context(), "quantile")
		p.writeQuantileHistogramRange(w, r.Context(), gated, quantile, fetchStart, startTS, endTS, step, origSpec.Window, bucket, sampleShift)
		return true
	}
	// Drilldown burst coalescer: groups ~30 per-field field-presence count_over_time
	// queries into a single fused VL conditional-stats call. Detects byExplicit
	// aggregate-all queries with a | filter field != "" pattern.
	// extractCommonBase strips | json / | logfmt + the field filter so VL uses its
	// pre-indexed column index (| json before count() if returns empty in VL).
	if !forceRawLevelRows && p.writeCoalescedManualMetric(w, r, spec, manualFunc, statsAggFunc, startTS, endTS, step, origSpec.Window, bucket, sampleShift) {
		return true
	}
	// Anchored buckets hold every (t-range, t] window whatever range and step
	// are, so per-stream series (range != step) and parser stages use them too.
	// With parser stages the stats query keeps them: VictoriaLogs groups by the
	// parsed fields and counts every line, as the raw evaluator does.
	streamBuckets := origSpec.Window != step
	statsAggFunc = p.withSlidingWithoutCut(r, spec, origSpec, manualFunc, statsAggFunc, step)
	routes := p.statsBucketRoutes(spec, statsAggFunc, bucket, streamBuckets)
	for route, collect := range routes {
		if forceRawLevelRows {
			break
		}
		readCtx, meter := withStatsReadMeter(r.Context())
		meter.chunks = chunkReads.rereadsInChunks(r, windowAggFunc)
		series, ok, err := collect(readCtx, fetchStart, endTS)
		if p.rereadOverflowedInChunks(w, r, meter, &chunkReads, spec, origSpec, manualFunc, windowAggFunc, startTS, endTS, step, bucket, sampleShift) {
			return true
		}
		if err != nil {
			p.writeErr(w, r.Context(), err)
			return true
		}
		if !ok {
			continue
		}
		routeName, matrixFunc, proven := rateCounterBucketRoute(counterProof, manualFunc)
		if !proven {
			break // the per-row evaluator answers
		}
		markQueryStepsRoute(r.Context(), routeName+strconv.Itoa(route))
		p.writeHitsRangeMetricMatrixFolded(r.Context(), w, matrixFunc, shiftSeriesSamples(series, sampleShift), startTS, endTS, step, origSpec.Window, matrixFoldFrom(r.Context()))
		return true
	}

	// VL's raw-query end is exclusive; Loki includes the evaluation time. That
	// holds for every range function, the same way the lower bound is excluded
	// for every one of them, so the fetch is extended unconditionally — leaving
	// it to a subset made the window open at BOTH ends for the rest.
	fetchEnd := endTS.Add(time.Nanosecond)
	if counterProof != nil {
		// Not proven: the per-row evaluator answers as before.
		manualFunc, spec, rawSpec = counterFunc, counterSpec, rateCounterRawSpec(r.Context(), counterSpec, startTS, step, origSpec.Window)
	}
	markQueryStepsRoute(r.Context(), "raw")
	noteReadRoute(r.Context(), "raw")
	series, err := p.collectRangeMetricSamples(r.Context(), rawSpec.BaseQuery, spec.GroupBy, spec.OrigGroupBy, spec.ByExplicit, field, origSpec.UnwrapConv, startTS.Add(-origSpec.Window), fetchEnd, p.lineFieldExposure(origSpec.BaseQuery))
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return true
	}

	_, _ = p.writeEvaluatedAnswer(r.Context(), w, func(stream *answerStream) ([]byte, error) {
		return buildManualRangeMetricMatrixStream(r.Context(), manualFunc, quantile, series, startTS, endTS, step, origSpec.Window, p.manualSeriesLimit(r.Context()), stream)
	})
	return true
}

// writeCoalescedManualMetric handles a Drilldown burst when its field-presence
// query can share one VictoriaLogs conditional-stats call with its peers.
func (p *Proxy) writeCoalescedManualMetric(w http.ResponseWriter, r *http.Request, spec statsCompatSpec, manualFunc, statsAggFunc string, start, end time.Time, step, window, bucket, sampleShift time.Duration) bool {
	if p.drilldownCoalescer == nil || sampleShift != 0 || window < step || statsAggFunc != "count() as c" || !spec.ByExplicit || len(spec.GroupBy) != 0 {
		return false
	}
	// A logfmt field may exist only in _msg. The fused query strips the parser
	// and checks stored columns, which would turn a non-empty field into zero.
	// Keep the parser in the regular stats query until fused parsed-field counts
	// can be proved equivalent to Loki for every selected row.
	if strings.Contains(spec.BaseQuery, "| unpack_logfmt") {
		return false
	}
	// A placeholder exclusion is the request's own (its guard is the field it
	// counts): the fused query of several fields cannot carry each one.
	if placeholderExclusionFrom(r.Context()) != "" {
		return false
	}
	base, field, ok := extractCommonBase(spec.BaseQuery)
	if !ok {
		return false
	}
	orgID := r.Header.Get("X-Scope-OrgID")
	bKey := burstKey{
		scope:   p.contextScopeFingerprint(r.Context()),
		orgID:   orgID,
		base:    base,
		startNs: start.Add(-window).UnixNano(),
		endNs:   end.UnixNano(),
		stepNs:  int64(bucket),
	}
	fireFn := p.fusedFieldHits(orgID, base, start.Add(-window), end, bucket)
	series, err := p.drilldownCoalescer.Submit(r.Context(), bKey, field, fireFn)
	if err != nil {
		return false // a coalescer failure falls through to the regular route
	}
	markQueryStepsRoute(r.Context(), "coalesced")
	p.writeHitsRangeMetricMatrix(w, manualFunc, series, start, end, step, window)
	return true
}

// maxStatsBucketResponseBytes bounds one stats_query_range bucket response of
// the window evaluator; a variable so tests can exercise the overflow paths.
var maxStatsBucketResponseBytes int64 = 64 << 20

// windowPhaseFilter returns LogsQL pipes keeping only the lines inside one of
// the evaluation windows (t-window, t], t = start+k*step, of a range metric
// whose window is shorter than its step. The phase of a line is its distance
// past the window start preceding it, modulo the step: a line is in a window
// when 0 < phase <= window.
//
// VictoriaLogs evaluates math in float64, and a time near 1.8e18 ns is a
// multiple of 256 ns there: the line's _time is read up to 128 ns off, so a
// line exactly on a window edge (any time on a millisecond is an edge for a
// window and a step in milliseconds) fell on either side by the luck of its
// digits: a line at exactly t with a 600 ms window read as phase 600000064
// and was dropped. The anchor is therefore a multiple of 256 ns, which keeps
// the subtraction exact, and the bounds carry what the anchor gave up and the
// 128 ns the read can be off: a line on an edge is classified as it is in
// Loki, and a line within about 256 ns of an edge, not on it, may fall on
// either side. The anchor is the window start modulo the step, the same phase
// for every line: the query text, and with it the stats extent cache key, is
// the same for every start on one step grid, as a refresh moved by whole
// steps is.
func windowPhaseFilter(start time.Time, step, window time.Duration) string {
	return string(appendWindowPhaseFilter(make([]byte, 0, 128), start, step, window))
}

// appendWindowPhaseFilter appends windowPhaseFilter's text to b.
func appendWindowPhaseFilter(b []byte, start time.Time, step, window time.Duration) []byte {
	anchor, lower, upper := windowPhaseBounds(start, step, window)
	b = append(b, " | math ((_time - "...)
	b = strconv.AppendInt(b, anchor, 10)
	b = append(b, ") % "...)
	b = strconv.AppendInt(b, int64(step), 10)
	b = append(b, ") as __lvp_window_phase | filter __lvp_window_phase:>"...)
	b = strconv.AppendInt(b, lower, 10)
	b = append(b, " __lvp_window_phase:<="...)
	return strconv.AppendInt(b, upper, 10)
}

// windowPhaseBounds are the anchor of the phase and its bounds (appendWindowPhaseFilter).
func windowPhaseBounds(start time.Time, step, window time.Duration) (anchor, lower, upper int64) {
	const quantum, readError int64 = 256, 128
	anchor = ((start.Add(-window).UnixNano())%int64(step) + int64(step)) % int64(step)
	rest := anchor % quantum
	anchor -= rest
	lower = rest + readError
	upper = int64(window) + rest + readError
	if upper >= int64(step) {
		upper = int64(step) - 1
	}
	return anchor, lower, upper
}

// withWindowPhaseFilter puts windowPhaseFilter at the head of query's pipeline,
// right after its filters, so the lines outside every window are dropped
// before any pipe parses or rewrites them (for a [5m] range at a 10m step half
// the lines, for [1m] nine in ten). The phase reads only the row's stored
// _time, which no pipe of a metric's log pipeline groups, orders or limits
// by, so the rows the stats see are the same wherever the filter stands. A
// query holding the derived detected_level chain keeps the pipes before the
// chain as they are: they are the base the chain's presence probe is
// remembered under (pruneLevelChain), so the filter follows the chain there.
func withWindowPhaseFilter(ctx context.Context, query string, start time.Time, step, window time.Duration) string {
	original := query
	at := translator.FirstTopLevelPipe(query)
	if loc, ok := locateLevelChain(ctx, query); ok {
		query, at = loc.phaseBoundary(query)
	}
	head, tail := strings.TrimRight(query, " "), ""
	if at >= 0 && strings.TrimSpace(query[at:]) != "" {
		head, tail = strings.TrimRight(query[:at], " "), strings.TrimLeft(query[at:], " ")
	}
	// The query with the filter written into it, in one allocation of its size.
	var fb [windowPhaseFilterMaxLen]byte
	filter := appendWindowPhaseFilter(fb[:0], start, step, window)
	var b strings.Builder
	b.Grow(len(head) + len(filter) + 1 + len(tail))
	b.WriteString(head)
	b.Write(filter)
	if tail != "" {
		b.WriteByte(' ')
		b.WriteString(tail)
	}
	result := b.String()
	if check := unwrapCheckFrom(ctx); check != nil {
		check.numericDerivedQuery(original, result)
		check.deriveStatsTree(original, result, start, step, window)
	}
	return result
}

// windowPhaseFilterMaxLen bounds windowPhaseFilter's text: its fixed words and four integers of at most 20 bytes.
const windowPhaseFilterMaxLen = 192

// shiftSeriesSamples moves every bucket label and present bucket forward by
// shift, in place: a (t-step, t] bucket of windowPhaseFilter lines is labelled
// t-step and holds the window (t-window, t], which the evaluator reads from
// labels in [t-window, t).
func shiftSeriesSamples(series map[string]manualSeriesSamples, shift time.Duration) map[string]manualSeriesSamples {
	if shift == 0 {
		return series
	}
	for key, entry := range series {
		for i := range entry.Samples {
			entry.Samples[i].ts += int64(shift)
		}
		for i := range entry.PresentBuckets {
			entry.PresentBuckets[i] += int64(shift)
		}
		for i := range entry.Counts {
			entry.Counts[i].ts += int64(shift)
		}
		for i := range entry.Deviations {
			entry.Deviations[i].ts += int64(shift)
		}
		series[key] = entry
	}
	return series
}

// writeHitsRangeMetricMatrix writes the bucket matrix and returns the HTTP status.
func (p *Proxy) writeHitsRangeMetricMatrix(w http.ResponseWriter, manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration) int {
	return p.writeHitsRangeMetricMatrixFolded(context.Background(), w, manualFunc, series, start, end, step, window, nil)
}

// writeHitsRangeMetricMatrixFolded is writeHitsRangeMetricMatrix for a request
// whose vector aggregations the builder folds (matrixFold). With ctx, an answer
// of a series per stream that passes the buffered bound streams when the request
// allows it (answer_stream.go).
func (p *Proxy) writeHitsRangeMetricMatrixFolded(ctx context.Context, w http.ResponseWriter, manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, fold *matrixFold) int {
	if finish := p.armEvaluatedAnswer(ctx, w); finish != nil {
		defer finish()
	}
	stream := p.answerStreamFor(ctx, w)
	if fold != nil {
		stream = p.answerStreamForFold(ctx, w)
	}
	result, err := buildHitsRangeMetricMatrixStreamed(manualFunc, series, start, end, step, window, p.limits().BufferedBackendBodyBytes, fold, stream, ctx)
	if stream != nil && stream.started {
		if err == nil {
			err = stream.finish()
		}
		if err != nil {
			stream.abort(err)
		}
		return http.StatusOK
	}
	if err != nil {
		return p.writeErr(w, correlationOnly(requestLogContext(w)), err)
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(result) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; proxy returns pre-built JSON
	return http.StatusOK
}

// ungroupedSumRange returns the range aggregation under a bare `sum(...)`, one
// with no by() or without() (`sum by ()` included): Loki folds every series the
// range aggregation yields into one series per step.
func ungroupedSumRange(query string) (*logqlpkg.RangeAggregation, bool) {
	// The shared parse of the query: the range aggregation is read, never changed.
	expr, ok := sharedLogQLExpr(stripOuterLabelReplace(strings.TrimSpace(query)))
	if !ok {
		return nil, false
	}
	agg, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok || agg.Op != logqlpkg.VectorSum || (agg.Grouping != nil && (agg.Grouping.Without || len(agg.Grouping.Labels) != 0)) {
		return nil, false
	}
	ra, ok := agg.Inner.(*logqlpkg.RangeAggregation)
	return ra, ok && ra.Grouping == nil
}

// hasUnwrapStage reports whether the log query unwraps a label.
func hasUnwrapStage(lq *logqlpkg.LogQuery) bool {
	for _, stage := range lq.Pipeline {
		if _, ok := stage.(*logqlpkg.UnwrapStage); ok {
			return true
		}
	}
	return false
}

// isSumAllLogRange reports whether the query is an ungrouped sum of a range
// aggregation whose per-series values add up to the same number whatever the
// series identity is, so the evaluator may sum the lines (or the unwrapped
// values) of all the streams before windowing and read one series from
// VictoriaLogs: the count and byte functions, and rate and sum_over_time over an
// unwrapped label, whose value is the sum of the values. avg, max, min, quantile and the
// other functions take a value per series, so their series stay apart until the
// outer sum (foldUngroupedSum).
func isSumAllLogRange(query string) bool {
	ra, ok := ungroupedSumRange(query)
	if !ok {
		return false
	}
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return false
	}
	unwrapped := hasUnwrapStage(lq)
	switch ra.Op {
	case logqlpkg.RangeRate:
		return true
	case logqlpkg.RangeSumOverTime:
		return unwrapped
	case logqlpkg.RangeCountOverTime, logqlpkg.RangeBytesRate, logqlpkg.RangeBytesOverTime:
		return !unwrapped
	}
	return false
}

// isUnpackSum reports a sum with no clause or a by clause of a count_over_time or a rate over a log query with an
// unpack stage (semantics/unpack-instant-sum-rate-per-stream, semantics/unpack-instant-grouped-sum-reads-every-line).
// A without clause is not one: the labels it keeps are the ones the unpack promoted.
func isUnpackSum(query string) bool {
	_, ok := unpackSumGrouping(query)
	return ok
}

// isUnpackSumAll reports an isUnpackSum whose sum has no label to group by: one series, whatever the log query
// leaves of each line's labels.
func isUnpackSumAll(query string) bool {
	grouping, ok := unpackSumGrouping(query)
	return ok && (grouping == nil || len(grouping.Labels) == 0)
}

// unpackSumGrouping is the grouping of the sum of an isUnpackSum query, read under the label_replace calls and the
// rankings (sort, sort_desc, topk, bottomk) at its root: an instant ranking hands its operand to the stats routes
// with the whole query as the request's (answerInstantMetricPostAggregation), and the operand is the sum.
func unpackSumGrouping(query string) (*logqlpkg.Grouping, bool) {
	// The shared parse of the query: it is read, never changed.
	expr, ok := sharedLogQLExpr(strings.TrimSpace(query))
	if !ok {
		return nil, false
	}
	return unpackSumGroupingOf(underRankings(expr))
}

// underRankings is the expression under the label_replace calls and the rankings at the root of expr.
func underRankings(expr logqlpkg.Expr) logqlpkg.Expr {
	for {
		switch e := expr.(type) {
		case *logqlpkg.OpaqueMetricExpr:
			if e.Func != "label_replace" || !e.Typed || e.Inner == nil {
				return expr
			}
			expr = e.Inner
		case *logqlpkg.VectorAggregation:
			switch e.Op {
			case logqlpkg.VectorSort, logqlpkg.VectorSortDesc, logqlpkg.VectorTopK, logqlpkg.VectorBottomK:
				expr = e.Inner
			default:
				return expr
			}
		default:
			return expr
		}
	}
}

// unpackSumGroupingOf is unpackSumGrouping of a parsed node.
func unpackSumGroupingOf(expr logqlpkg.Expr) (*logqlpkg.Grouping, bool) {
	agg, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok || agg.Op != logqlpkg.VectorSum || agg.Grouping != nil && agg.Grouping.Without {
		return nil, false
	}
	ra, ok := agg.Inner.(*logqlpkg.RangeAggregation)
	if !ok || ra.Grouping != nil || ra.Op != logqlpkg.RangeRate && ra.Op != logqlpkg.RangeCountOverTime {
		return nil, false
	}
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return nil, false
	}
	for _, stage := range lq.Pipeline {
		if p, isParser := stage.(*logqlpkg.ParserStage); isParser && p.Type == logqlpkg.ParserUnpack {
			return agg.Grouping, true
		}
	}
	return nil, false
}

// unpackMetricResponseVersion fences the answers to a metric query over an unpack cached before its semantics
// changed: an instant sum of a rate answered one series per stream (semantics/unpack-instant-sum-rate-per-stream,
// v1), a topk over a sum with no label behind a keep, or with an empty by clause, answered other values than
// Loki's (semantics/ungrouped-sum-skips-unpack, v2), and a count over a line the unpack rejects answered where Loki
// fails (semantics/unpack-parser-error-not-raised, v3).
const unpackMetricResponseVersion = "@unpack-metric-v3:"

// unpackMetricResponseKeyVersion is that fence: a text screen, so a query that names unpack and a rate or an
// _over_time function is fenced whatever its shape (one more cache miss), and no query without an unpack changes
// its key.
func unpackMetricResponseKeyVersion(query string, other bool) string {
	if containsWord(query, "unpack", other) && (containsWord(query, "rate", other) || containsWord(query, "_over_time", other)) {
		return unpackMetricResponseVersion
	}
	return ""
}

// twoParserMetricResponseVersion fences the answers to a metric query naming both `| json` and `| logfmt` cached
// before the parser probe removed the stage it does not keep from the parsed query
// (semantics/parser-probe-drop-keeps-range): a range query whose removed stage was the last before its range
// answered log streams with a 200 (v1). A sum with no label over both parsers ran the parser the probe kept, whose
// unpack pipe let a JSON key named `_time` move the line (points missing where Loki counts them), and now runs no
// parser (semantics/ungrouped-sum-skips-parsers, v2).
const twoParserMetricResponseVersion = "@two-parser-metric-v2:"

// twoParserMetricResponseKeyVersion is that fence: a text screen on the words the fence chain already read (jsonWord,
// logfmtWord), so a query that names both parsers and a rate or an _over_time function is fenced whatever its shape
// (one more cache miss), and no query without both parsers changes its key.
func twoParserMetricResponseKeyVersion(jsonWord, logfmtWord bool, query string, other bool) string {
	if jsonWord && logfmtWord && (containsWord(query, "rate", other) || containsWord(query, "_over_time", other)) {
		return twoParserMetricResponseVersion
	}
	return ""
}

// skippedParsersResponseVersion fences the answers to a sum that needs no label over bare json and logfmt parsers
// cached before the plan wrote it with no parser (semantics/ungrouped-sum-skips-parsers): VictoriaLogs' unpack pipe
// let a key named `_time`, `_msg` or `_stream` replace the line's own field, so the count missed lines Loki counts
// (recorded on main by TestParserSumMatchesLoki), with one parser as with both.
const skippedParsersResponseVersion = "@parser-sum-skip-v1:"

// skippedParsersResponseKeyVersion is that fence, read from the query's shared plan (lower.WritesSkippedParsers, the
// json and logfmt rule only): every spelling of the shape, and no other query, changes its key.
func skippedParsersResponseKeyVersion(query string) string {
	plan := resolvedPlan(strings.TrimSpace(fenceVariablesResolved(query)))
	if plan != nil && lower.WritesSkippedParsers(plan) && !lower.WritesSkippedUnpack(plan) {
		return skippedParsersResponseVersion
	}
	return ""
}

const logfmtPresenceResponseVersion = "@logfmt-presence-v1:"

// logfmtPresenceResponseKeyVersion fences empty responses and settled steps
// produced by older binaries whose burst coalescer checked only stored fields.
// Scope the one-time cache miss to ungrouped logfmt presence counts.
func logfmtPresenceResponseKeyVersion(r *http.Request, query string) string {
	other := spelledOtherwise(query)
	return logfmtPresenceFence(r, query, containsWord(query, "logfmt", other))
}

// logfmtPresenceFence is the fence of a query that spelledOtherwise reported on (other).
func logfmtPresenceFence(r *http.Request, query string, logfmtWord bool) string {
	if !logfmtWord || !emptyStringComparisonIn(query) {
		return ""
	}
	query = resolveGrafanaRangeTemplateTokens(query, r.FormValue("start"), r.FormValue("end"), r.FormValue("step"))
	ra, ok := ungroupedSumRange(query)
	if !ok || ra.Op != logqlpkg.RangeCountOverTime {
		return ""
	}
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return ""
	}
	for _, stage := range lq.Pipeline {
		if parser, ok := stage.(*logqlpkg.ParserStage); ok && parser.Type == logqlpkg.ParserLogfmt {
			return logfmtPresenceResponseVersion
		}
	}
	return ""
}

func (p *Proxy) proxyManualRangeMetricInstant(w http.ResponseWriter, r *http.Request, spec statsCompatSpec, origSpec originalRangeMetricSpec, manualFunc string) bool {
	evalTS, err := parseTimestamp(r.FormValue("time"))
	if err != nil {
		evalTS = time.Now()
	}
	field, quantile, fieldErr := p.resolveManualMetricField(p.labelsFor(r.Context()), spec, origSpec, manualFunc)
	if fieldErr != nil {
		p.fail(w, r, fieldErr)
		return true
	}
	if field == "" {
		p.fail(w, r, withoutUnwrapError(unwrapErrorFuncName(origSpec.Func)))
		return true
	}

	if readsQuantileCounts(manualFunc, spec) {
		series, err := p.collectQuantileHistogram(r.Context(), spec, evalTS.Add(-origSpec.Window), evalTS, 0)
		if err != nil {
			p.writeErr(w, r.Context(), err)
			return true
		}
		result, err := buildQuantileHistogramVector(r.Context(), quantile, series, evalTS, origSpec.Window)
		if err != nil {
			p.writeErr(w, r.Context(), err)
			return true
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(result) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; proxy returns pre-built JSON
		return true
	}
	// The raw evaluator reads rows whole and converts the value itself.
	spec = withoutUnwrapGate(spec)
	// Inclusive upper bound for every function, as above.
	fetchEnd := evalTS.Add(time.Nanosecond)
	series, err := p.collectRangeMetricSamples(r.Context(), spec.BaseQuery, spec.GroupBy, spec.OrigGroupBy, spec.ByExplicit, field, origSpec.UnwrapConv, evalTS.Add(-origSpec.Window), fetchEnd, p.lineFieldExposure(origSpec.BaseQuery))
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return true
	}

	result, err := buildManualRangeMetricVectorContext(r.Context(), manualFunc, quantile, series, evalTS, origSpec.Window, p.manualSeriesLimit(r.Context()))
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return true
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(result) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; proxy returns pre-built JSON
	return true
}

// collectStatsFastPathHits handles count_over_time / rate / bytes_* queries with an
// explicit groupBy — served from VL's stats_query_range endpoint. withParser selects
// queries with parser stages (kept in the stats query, so parsed by() fields group as
// in the raw evaluator) instead of queries without them. Per-stream grouping (the
// _stream sentinel of bare range metrics) is served only without parser stages and
// when streamBuckets is set.
// Returns nil, false, nil when the fast path is not applicable or VL fails, so
// the caller may use the next path. A non-nil error is the request's answer: a
// series limit error, or a failed Drilldown top-value call.
func (p *Proxy) collectStatsFastPathHits(ctx context.Context, spec statsCompatSpec, statsAggFunc string, windowStart, end time.Time, step time.Duration, streamBuckets, withParser bool) (map[string]manualSeriesSamples, bool, error) {
	if statsAggFunc == "" || queryUsesParserStages(spec.BaseQuery) != withParser {
		return nil, false, nil
	}
	for _, g := range spec.GroupBy {
		if g == "_stream" && (!streamBuckets || withParser) {
			return nil, false, nil
		}
	}
	if len(spec.GroupBy) == 0 && !spec.ByExplicit {
		return nil, false, nil
	}
	series, err := p.collectRangeMetricHits(ctx, spec.BaseQuery, spec.GroupBy, spec.OrigGroupBy, spec.ByExplicit, statsAggFunc, windowStart, end, step)
	if errors.Is(err, errBodyTooLarge) && len(spec.GroupBy) == 1 && spec.GroupBy[0] != "_stream" && !spec.ByExplicit && requestKeepsPartialSeries(ctx) {
		// Drilldown: a response too large for one read keeps the busiest values.
		series, err = p.collectTopValueRangeMetricHits(ctx, spec, statsAggFunc, windowStart, end, step)
		if err != nil {
			return nil, false, err
		}
	}
	if isSeriesLimitError(err) {
		return nil, false, err
	}
	if err != nil {
		return nil, false, identityAheadReadError(ctx, err)
	}
	return series, true, nil
}

// vlDefaultMaxQueryLen is VictoriaLogs' default -search.maxQueryLen.
const vlDefaultMaxQueryLen = 16384

// collectTopValueRangeMetricHits answers a Drilldown single-field grouped bucket
// query whose response is too large to read, in two phases: one stats_query
// ranks the field values by line count over the fetch window, then the bucket
// query runs restricted to the busiest -max-stats-query-series values that fit
// VictoriaLogs' default query length. When more values exist the result is
// partial and the request carries Loki's warning. Lines without the field stay
// in when they rank. The series of the kept values are exact.
func (p *Proxy) collectTopValueRangeMetricHits(ctx context.Context, spec statsCompatSpec, statsAggFunc string, windowStart, end time.Time, step time.Duration) (map[string]manualSeriesSamples, error) {
	field := quoteLogsQLIdent(spec.GroupBy[0])
	if scope := seriesLimitScopeFrom(ctx); scope != nil && scope.lokiCut {
		return p.collectFirstMetRangeMetricHits(ctx, scope, spec, field, statsAggFunc, windowStart, end, step)
	}
	// The tenant's limit, not the raw-row budget of a request that folds its
	// series: this ranks values and sends the limit to VictoriaLogs.
	limit := p.requestQueryLimits(ctx).MaxQuerySeries
	params := url.Values{}
	params.Set("query", spec.BaseQuery+" | stats by ("+field+") count() as _c | sort by (_c desc) | limit "+strconv.Itoa(limit+1))
	params.Set("start", windowStart.UTC().Format(time.RFC3339Nano))
	params.Set("end", end.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	params.Set("time", end.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	resp, err := p.vlPost(ctx, "/select/logsql/stats_query", params)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, p.redactedBackendStatusError("stats_query backend", resp.StatusCode, body)
	}
	body, err := readBodyLimited(resp.Body, 4<<20)
	if err != nil {
		return nil, err
	}
	values := drilldownTopValuesFromMatrix(body, spec.GroupBy[0])
	withEmpty := drilldownTopValuesHaveEmpty(body, spec.GroupBy[0])
	if len(values) == 0 {
		return nil, errBodyTooLarge
	}
	// The whole bucket query must fit VictoriaLogs' query length.
	prefix, suffix := spec.BaseQuery+" | filter ", " | stats by ("+field+") "+statsAggFunc
	if withEmpty {
		prefix, suffix = prefix+"(", " or "+field+`:"")`+suffix
	}
	ranked := len(values)
	if len(values) > limit {
		values = values[:limit]
	}
	filter, values, err := fitTopValueFilter(spec.GroupBy[0], values, prefix, suffix)
	if err != nil {
		return nil, err
	}
	if len(values) < ranked {
		// The ranking is bound by the tenant's limit, whatever the request folds.
		if err := seriesLimitReached(tenantSeriesLimitContext(ctx), len(values)); err != nil {
			return nil, err
		}
	}
	if withEmpty {
		filter = "(" + filter + " or " + field + `:"")`
	}
	return p.collectRangeMetricHits(ctx, spec.BaseQuery+" | filter "+filter, spec.GroupBy, spec.OrigGroupBy, spec.ByExplicit, statsAggFunc, windowStart, end, step)
}

// collectFirstMetRangeMetricHits is collectTopValueRangeMetricHits in the Loki series-limit mode, in one call: the
// bucket read keeps the lines whose field is one of the values met first in a bucket of the request's ranking grid
// (firstMetRanking, an in() subquery VictoriaLogs runs over the read's own time range, as the ranked read of a range
// == step answer does), so no list of values has to fit VictoriaLogs' query length, and lines without the field
// rank as the empty value. The finished answer is cut as Loki cuts it (cutLokiSplits), which keeps the warning only
// where a split passes the limit.
func (p *Proxy) collectFirstMetRangeMetricHits(ctx context.Context, scope *seriesLimitScope, spec statsCompatSpec, field, statsAggFunc string, windowStart, end time.Time, step time.Duration) (map[string]manualSeriesSamples, error) {
	limit := p.requestQueryLimits(ctx).MaxQuerySeries
	// The lines a split's steps read begin a range before each step, a step when the range is shorter (only the
	// windows' lines are read then).
	lookback := scope.startNs - windowStart.UnixNano()
	if scope.rangeNs > 0 {
		lookback = max(scope.rangeNs, scope.stepNs)
	}
	if scope.rankingFallsBack(lookback) {
		// No ranking per step: the whole answer passed the byte bounds, so this is their limit error.
		return nil, newManualMetricResponseTooLarge(int64(p.limits().BufferedBackendBodyBytes))
	}
	// VictoriaLogs aligns a stats_query_range read's start down to its bucket grid, a bucket before windowStart
	// here, and the subquery reads the same aligned range: its lines before the request's reads would rank first in
	// the first bucket, so the subquery keeps only the lines the steps read, (windowStart, end].
	lines := logsql.PipeFilter{Expr: logsql.TimeFilter{Range: "[" + windowStart.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano) + ", " + end.UTC().Format(time.RFC3339Nano) + "]"}}
	ranking := spec.BaseQuery + " " + lines.String() + scope.firstMetRanking(field, "__lvp_rank", true, limit+1, lookback, logsql.PipeFields{Labels: []string{field}})
	if err := seriesLimitReached(tenantSeriesLimitContext(ctx), limit); err != nil {
		return nil, err
	}
	read := logsql.PipeFilter{Expr: logsql.InQuery{Field: field, Query: ranking}}
	return p.collectRangeMetricHits(ctx, spec.BaseQuery+" "+read.String(), spec.GroupBy, spec.OrigGroupBy, spec.ByExplicit, statsAggFunc, windowStart, end, step)
}

// requestKeepsPartialSeries reports whether the request answers a series limit
// with a partial result (Grafana Logs Drilldown) instead of an error.
func requestKeepsPartialSeries(ctx context.Context) bool {
	scope, _ := ctx.Value(seriesLimitScopeKey{}).(*seriesLimitScope)
	return scope != nil && scope.drilldown
}

// seriesCountingReader fails a stats_query_range read once the response holds
// more than limit result entries, so an over-limit query stops without reading
// the rest of the response.
type seriesCountingReader struct {
	r            io.Reader
	limit, seen  int
	tail, window []byte
}

var statsResultMetricKey = []byte(`"metric":`)

func (c *seriesCountingReader) Read(b []byte) (int, error) {
	n, err := c.r.Read(b)
	if n > 0 && c.limit > 0 {
		c.window = append(append(c.window[:0], c.tail...), b[:n]...)
		c.seen += bytes.Count(c.window, statsResultMetricKey)
		keep := len(statsResultMetricKey) - 1
		if keep > len(c.window) {
			keep = len(c.window)
		}
		c.tail = append(c.tail[:0], c.window[len(c.window)-keep:]...)
		if c.limit > 0 && c.seen > c.limit {
			return n, errSeriesCountExceeded
		}
	}
	return n, err
}

var errSeriesCountExceeded = errors.New("stats response holds more series than the limit")

// collectParserStageStatsFastPathHits handles parser-stage GroupBy count queries
// (e.g. Drilldown field histograms with | json | delete __error__) by stripping
// the parser stages and retrying via stats_query_range against VL's column index.
// Safe only when all remaining filters after stripping are field-existence checks.
// Returns nil, false when inapplicable, on error, or when VL returns 0 series
// (non-indexed JSON fields still need parser stages to evaluate correctly).
func (p *Proxy) collectParserStageStatsFastPathHits(ctx context.Context, spec statsCompatSpec, statsAggFunc string, windowStart, end time.Time, step time.Duration) (map[string]manualSeriesSamples, bool, error) {
	if statsAggFunc == "" || !queryUsesParserStages(spec.BaseQuery) || len(spec.GroupBy) == 0 {
		return nil, false, nil
	}
	if !strings.Contains(spec.BaseQuery, "| delete __error__") {
		return nil, false, nil
	}
	for _, g := range spec.GroupBy {
		if g == "_stream" {
			return nil, false, nil
		}
	}
	strippedBase := strings.TrimSpace(drilldownParserPipeRE.ReplaceAllString(spec.BaseQuery, ""))
	if strippedBase == spec.BaseQuery || !allFiltersAreExistenceChecks(strippedBase) {
		return nil, false, nil
	}
	series, err := p.collectRangeMetricHits(ctx, strippedBase, spec.GroupBy, spec.OrigGroupBy, spec.ByExplicit, statsAggFunc, windowStart, end, step)
	if isSeriesLimitError(err) {
		return nil, false, err
	}
	if err != nil || len(series) == 0 {
		return nil, false, nil
	}
	return series, true, nil
}

func (p *Proxy) resolveManualMetricField(lt *LabelTranslator, spec statsCompatSpec, origSpec originalRangeMetricSpec, manualFunc string) (string, float64, error) {
	switch manualFunc {
	case "rate", "count_over_time":
		return "__count__", 0, nil
	case "bytes_over_time", "bytes_rate":
		return "__bytes__", 0, nil
	}

	if manualFunc == "quantile" {
		phi, field, ok := parseStatsQuantileSpec(spec.Field)
		if !ok {
			return "", 0, proxyFailure(errors.New("invalid quantile query"))
		}
		// The field ends the first stats function: a pipe after it (the outer
		// aggregation's own stats) is not part of it.
		field, _, _ = strings.Cut(field, ")")
		field = strings.TrimSpace(field)
		if field == translator.UnwrapValueAlias {
			// The gated translation aggregates the converted value.
			field = origSpec.UnwrapField
		}
		field = lt.ToVL(field)
		if strings.TrimSpace(field) == "" {
			return "", 0, withoutUnwrapError(unwrapErrorFuncName(origSpec.Func))
		}
		return field, phi, nil
	}

	if origSpec.UnwrapField != "" {
		return lt.ToVL(origSpec.UnwrapField), 0, nil
	}
	field := strings.TrimSpace(spec.Field)
	if field == "" {
		return "", 0, nil
	}
	return lt.ToVL(field), 0, nil
}

// slidingStatsBucket returns gcd(step, window): the widest bucket for which every
// evaluation window (t-window, t], t = start+k*step, is an exact union of buckets
// anchored at start-window. There is no bucket-count budget: VictoriaLogs returns
// only non-empty buckets, so a response never holds more points than the log
// lines the raw evaluator would transfer, and collectRangeMetricHits already
// bounds the response bytes (an oversized response falls back to the raw
// evaluator). ok is false below a 1ms bucket, where float response timestamps
// cannot be snapped reliably; callers then use the raw-sample evaluator.
func slidingStatsBucket(step, window time.Duration) (time.Duration, bool) {
	bucket, rest := step, window
	for rest > 0 {
		bucket, rest = rest, bucket%rest
	}
	if bucket < time.Millisecond {
		return 0, false
	}
	return bucket, true
}

// setSlidingStatsRangeParams requests buckets of hitStep whose edges sit at
// start+k*hitStep. Each bucket is (edge, edge+hitStep], Loki's left-open,
// right-closed range boundary: VictoriaLogs buckets cover [T, T+step) with edges
// at k*step-offset, so edges are shifted by 1ns. The end is exclusive in
// VictoriaLogs and inclusive in Loki, hence end+1ns.
func setSlidingStatsRangeParams(params url.Values, start, end time.Time, hitStep time.Duration) {
	params.Set("start", start.UTC().Format(time.RFC3339Nano))
	params.Set("end", end.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	step, offset := slidingStatsGrid(start, hitStep)
	params.Set("step", step)
	params.Set("offset", offset)
}

// tumblingStatsRangeParams is the stats_query_range form of a tumbling fetch:
// the query and setSlidingStatsRangeParams(start, end, window), with the first
// window (start, start+window] read from one nanosecond after start (a line
// exactly at start belongs to the window before, which no sample covers).
// Built in one go: one backing array for the values, one buffer for the times.
func tumblingStatsRangeParams(query string, startNs, endNs int64, window time.Duration) url.Values {
	var buf [48]byte
	vals := make([]string, 5)
	vals[0] = query
	vals[1] = string(time.Unix(0, startNs+1).UTC().AppendFormat(buf[:0], time.RFC3339Nano))
	vals[2] = string(time.Unix(0, endNs).Add(time.Nanosecond).UTC().AppendFormat(buf[:0], time.RFC3339Nano))
	if window%time.Second == 0 {
		vals[3] = string(append(strconv.AppendInt(buf[:0], int64(window/time.Second), 10), 's'))
	} else {
		vals[3] = string(append(strconv.AppendInt(buf[:0], int64(window), 10), 'n', 's'))
	}
	shift := ((startNs+1)%int64(window) + int64(window)) % int64(window)
	vals[4] = string(append(strconv.AppendInt(buf[:0], -shift, 10), 'n', 's'))
	return url.Values{"query": vals[0:1:1], "start": vals[1:2:2], "end": vals[2:3:3], "step": vals[3:4:4], "offset": vals[4:5:5]}
}

// snapSlidingBucketTimestamp maps a stats_query_range timestamp (float seconds)
// to the left edge of its bucket on the start+k*hitStep grid. The float form
// cannot carry the 1ns edge shift or exact nanoseconds, so the nearest edge wins.
func snapSlidingBucketTimestamp(v *fj.Value, start time.Time, hitStep time.Duration) (int64, bool) {
	sec, err := v.Float64()
	if err != nil || hitStep <= 0 {
		return 0, false
	}
	return snapSlidingBucketNanos(int64(math.Round(sec*1e9)), start, hitStep), true
}

// snapSlidingBucketNanos maps a bucket timestamp in nanoseconds, which may carry
// the 1ns edge shift, to the nearest edge of the start+k*hitStep grid.
func snapSlidingBucketNanos(ts int64, start time.Time, hitStep time.Duration) int64 {
	anchor, size := start.UnixNano(), int64(hitStep)
	offset := ts - anchor + size/2
	k := offset / size
	if offset%size < 0 {
		k--
	}
	return anchor + k*size
}

// readStatsBucketBody reads a stats_query_range response, stopping with Loki's
// series limit error once it holds more result entries than the limit allows
// (two per series when byte presence counts ride along). A Drilldown request
// reads it all and keeps the busiest series instead. perSeries is the number
// of results each series carries.
//
// With the groups of the response guarded (guardStatsGroups, and every read
// with an aux result, see collectRangeMetricHitsAux) a VictoriaLogs group is
// no series of the answer: groups merge into fewer series after the read (the
// spellings of one level, the empty-valued groups) and Loki's limit applies to
// the merged answer only. The read then stops at splitGroupSlack times the
// limit as a memory guard, with errStatsGroupGuard instead of the series limit
// error, and the caller asks again in a form whose groups are its series, or
// leaves the query to the row evaluator.
func (p *Proxy) readStatsBucketBody(ctx context.Context, body io.Reader, size int64, limit, perSeries int) ([]byte, error) {
	counter := &seriesCountingReader{r: body}
	guarded := statsGroupsGuarded(ctx)
	if !requestKeepsPartialSeries(ctx) {
		counter.limit = perSeries * limit
		if guarded {
			counter.limit *= splitGroupSlack
		}
	}
	var out []byte
	var err error
	if held, ok := takeMemoryBody(body); ok {
		// An answer the proxy rewrote in memory: counted in place, over the bytes the reader would have read (one past
		// the bound), with the reader's verdicts.
		read := held
		if int64(len(read)) > maxStatsBucketResponseBytes+1 {
			read = read[:maxStatsBucketResponseBytes+1]
		}
		if counter.limit > 0 && bytes.Count(read, statsResultMetricKey) > counter.limit {
			err = errSeriesCountExceeded
		} else {
			out, err = limitedMemoryBody(held, maxStatsBucketResponseBytes)
		}
	} else {
		out, err = readBodyKnownSize(counter, size, maxStatsBucketResponseBytes)
	}
	if errors.Is(err, errSeriesCountExceeded) {
		if guarded {
			return nil, errStatsGroupGuard
		}
		return nil, newSeriesLimitError(ctx, limit)
	}
	if err != nil {
		return nil, err
	}
	return out, nil
}

// readBodyKnownSize is readBodyLimited for a body whose length size is known
// (the VictoriaLogs client rewrote the answer in memory and set its length; -1
// when unknown): it reads into one buffer of that size instead of
// readBodyLimited's 128 KiB start, and reads on past it if the body is longer.
func readBodyKnownSize(r io.Reader, size, limit int64) ([]byte, error) {
	if b, ok := takeMemoryBody(r); ok {
		return limitedMemoryBody(b, limit)
	}
	if size < 0 || size > limit {
		return readBodyLimited(r, limit)
	}
	body := make([]byte, size+1)
	n, err := io.ReadFull(r, body)
	body = body[:n]
	switch {
	case err == io.EOF || err == io.ErrUnexpectedEOF:
		return body, nil
	case err != nil:
		return nil, err
	}
	// Longer than its length said: the rest, within the limit.
	if int64(n) > limit {
		return body[:limit], errBodyTooLarge
	}
	rest, err := io.ReadAll(io.LimitReader(r, limit-int64(n)+1))
	body = append(body, rest...)
	if err != nil {
		return nil, err
	}
	if int64(len(body)) > limit {
		return body[:limit], errBodyTooLarge
	}
	return body, nil
}

// splitGroupSlack scales the series limit into the number of groups a guarded
// stats read holds in memory before the caller asks in another form.
const splitGroupSlack = 2

// errStatsGroupGuard reports a guarded stats response with more than
// splitGroupSlack times the series limit of groups: no verdict on the series
// the answer holds, the memory guard of the read.
var errStatsGroupGuard = errors.New("stats response holds more groups than the guarded read keeps")

type statsGroupGuardKey struct{}

// guardStatsGroups marks the stats reads of ctx as guarded (see readStatsBucketBody).
func guardStatsGroups(ctx context.Context) context.Context {
	return context.WithValue(ctx, statsGroupGuardKey{}, true)
}

// guardAuxStatsGroups guards the groups of a read with an aux result: they are
// the groups of a split plan, no series of the answer.
func guardAuxStatsGroups(ctx context.Context, aux string) context.Context {
	if aux != "" {
		return guardStatsGroups(ctx)
	}
	return ctx
}

func statsGroupsGuarded(ctx context.Context) bool {
	guarded, _ := ctx.Value(statsGroupGuardKey{}).(bool)
	return guarded
}

// collectRangeMetricHits calls VL's /select/logsql/stats_query_range endpoint and
// returns pre-bucketed samples (ts=bucket left edge ns on the start+k*hitStep
// grid, value=bucket_value). This avoids reading all raw log entries for
// count_over_time / rate / bytes_rate queries.
//
// statsAggFunc is the VL stats aggregation clause appended after "| stats [by (...)]",
// e.g. "count() as c" or "sum_len(_msg) as c".
//
// Only applicable when the output label set is fully determined by groupBy, i.e.
// len(groupBy) > 0 or byExplicit == true (so we don't need _stream expansion).
func (p *Proxy) collectRangeMetricHits(
	ctx context.Context,
	baseQuery string,
	groupBy, origGroupBy []string,
	byExplicit bool,
	statsAggFunc string,
	start, end time.Time,
	hitStep time.Duration,
) (map[string]manualSeriesSamples, error) {
	series, _, err := p.collectRangeMetricHitsAux(ctx, baseQuery, groupBy, origGroupBy, byExplicit, statsAggFunc, start, end, hitStep, "")
	return series, err
}

// statsByText is a bucket read's stats pipe up to its function, grouped by groups: " | stats by (g, ...) ", the by
// rowBucketPick repeats.
func statsByText(groups []string) string {
	return " | stats by (" + strings.Join(groups, ", ") + ") "
}

// collectRangeMetricHitsAux is collectRangeMetricHits where statsAggFunc also
// computes the result aux: it is not a series, and the left edges of the
// buckets where it is above zero are returned instead. With an aux result (a
// split query) the groups whose values are all zero are dropped, and the read
// never ends with the series limit error: a group is no series of the answer,
// so the limit is applied by the caller to the merged answer
// (capSeriesForRequest), and the read stops at splitGroupSlack times the limit
// with errStatsGroupGuard (readStatsBucketBody).
func (p *Proxy) collectRangeMetricHitsAux(
	ctx context.Context,
	baseQuery string,
	groupBy, origGroupBy []string,
	byExplicit bool,
	statsAggFunc string,
	start, end time.Time,
	hitStep time.Duration,
	aux string,
) (map[string]manualSeriesSamples, []int64, error) {
	if hitStep <= 0 {
		hitStep = time.Minute
	}
	ctx = withExtremePickRead(guardAuxStatsGroups(ctx, aux), statsAggFunc)
	lt := p.labelsFor(ctx)

	// Build LogsQL stats query so VL returns pre-aggregated bucket values.
	// stats_query_range understands stream labels (stored in _stream), unlike /hits.
	by := " | stats "
	// The request's capture sets (withCaptureSets, from its query): a by() label a regexp or pattern stage sets has
	// its marker join the grouping (translate.LabelsWithCaptureMarkers).
	markedSets := captureSetsFrom(ctx)
	if len(groupBy) > 0 && !byExplicit {
		by = statsByText(translate.LabelsWithCaptureMarkers(markedSets, groupBy))
	}
	// first and last over time read the row's value with a second stats of the
	// same groups (rowBucketPick).
	pick := rowBucketPick(statsAggFunc, by)
	statsQuery := baseQuery + by + statsAggFunc + pick
	admitCountingRead(ctx, statsAggFunc, pick, baseQuery, statsQuery, groupBy, byExplicit)
	// A parser's series identity folds the series that lie in one bucket (series_fold_read.go).
	ctx, statsQuery, fold := seriesFoldFrom(ctx).foldedQuery(ctx, statsQuery, baseQuery, groupBy, statsAggFunc, start, hitStep)

	params := url.Values{}
	params.Set("query", statsQuery)
	setSlidingStatsRangeParams(params, start, end, hitStep)
	params = p.levelLessFirstRead(ctx, "/select/logsql/stats_query_range", params)

	// The detected_level chain is narrowed (a probe request) before a slot is
	// taken, not while holding one.
	ctx = p.pruneBeforeSlot(ctx, params)

	// Acquire concurrency slot. The Drilldown Fields page fires ~30 of these
	// in parallel; without a cap all 30 hit VL simultaneously, causing a CPU storm.
	// Block until a slot is free or the request is cancelled. A folded read takes
	// it in the call its identical reads share (seriesFoldPost).
	release, err := p.statsReadSlot(ctx, fold)
	if err != nil {
		return nil, nil, err
	}
	defer release()

	resp, err := p.vlPost(ctx, "/select/logsql/stats_query_range", params)
	if errors.Is(err, errSeriesFoldTooLong) {
		// A folded read too long for VictoriaLogs reads every series instead.
		release()
		return p.collectRangeMetricHitsAux(context.WithValue(ctx, seriesFoldKey{}, (*seriesFoldRead)(nil)), baseQuery, groupBy, origGroupBy, byExplicit, statsAggFunc, start, end, hitStep, aux)
	}
	if err != nil {
		noteStatsReadOverflow(ctx, err)
		return nil, nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, nil, p.redactedBackendStatusError("stats_query_range backend", resp.StatusCode, body)
	}

	limit := p.statsReadSeriesLimit(ctx)
	withPresence := strings.Contains(statsAggFunc, " as __sample_count")
	body, err := p.readStatsBucketBody(ctx, resp.Body, resp.ContentLength, limit, statsResultsPerSeries(withPresence, aux != "")+deviationResults(statsAggFunc)+fold.extraResults())
	if err != nil {
		noteStatsReadOverflow(ctx, err)
		return nil, nil, err
	}
	// A stream without a level label is one series per level its lines carry.
	// The slot is free again first: the second read and its presence probe do
	// not hold it.
	release()
	if body, err = p.withLevelLessStreams(ctx, "/select/logsql/stats_query_range", params, body, 0); err != nil {
		noteStatsReadOverflow(ctx, err)
		return nil, nil, p.levelLessErr("stats_query_range backend", err)
	}

	// Build VL→Loki label name mapping from groupBy↔origGroupBy.
	vlToLoki := make(map[string]string, len(groupBy))
	for i, vlName := range groupBy {
		if i < len(origGroupBy) {
			vlToLoki[vlName] = origGroupBy[i]
		} else {
			vlToLoki[vlName] = vlName
		}
	}

	// Parse Prometheus range vector response:
	// {"status":"success","data":{"result":[{"metric":{...},"values":[[ts,"v"],...]}]}}
	// The answer holds a point per series and bucket: the points are read in
	// place (eachBucketPoint) and only each series' labels are parsed, with a
	// pooled parser; nothing parsed outlives this call (labels are copied out).
	if !json.Valid(body) {
		return nil, nil, &statsBucketsUnreadableError{"parse stats_query_range response: invalid JSON"}
	}
	if status, _ := jsonparser.GetString(body, "status"); status != "success" {
		return nil, nil, &statsBucketsUnreadableError{"stats_query_range non-success status: " + status}
	}
	parser := statsQRFJPool.Get()
	largestMetricInput := 0
	defer func() { releaseFJParser(&statsQRFJPool, parser, largestMetricInput) }()

	seriesMap := make(map[string]manualSeriesSamples)
	groups := hitsAuxGroups{lt: lt, fold: fold, groupBy: groupBy, origGroupBy: origGroupBy, byExplicit: byExplicit,
		vlToLoki: vlToLoki, rootRows: rootIdentityRows(ctx, fold, groupBy), markedSets: markedSets}
	devs := newDeviationPartials(statsAggFunc)
	var auxEdges []int64
	var resultErr error
	_, _ = jsonparser.ArrayEach(body, func(res []byte, _ jsonparser.ValueType, _ int, _ error) {
		if resultErr != nil {
			return
		}
		metricRaw, _, _, _ := jsonparser.Get(res, "metric")
		values, _, _, _ := jsonparser.Get(res, "values")
		if len(metricRaw) > largestMetricInput {
			largestMetricInput = len(metricRaw)
		}
		mv, err := parser.ParseBytes(metricRaw)
		if err != nil {
			resultErr = fmt.Errorf("parse stats_query_range response: %w", err)
			return
		}
		name := string(mv.GetStringBytes("__name__"))
		if aux != "" && name == aux {
			var entry manualSeriesSamples
			addPresentBucketPoints(&entry, values, start, hitStep)
			auxEdges = append(auxEdges, entry.PresentBuckets...)
			return
		}
		metricObj := mv.GetObject()
		metric, seriesKey := p.hitsAuxGroupSeries(ctx, groups, metricObj)
		if fold != nil && fold.readsRow(seriesMap, seriesKey, metricObj, metric, name, values, start, hitStep) {
			return
		}
		if devs != nil {
			devs.add(seriesKey, statsGroupID(metricObj), metric, name, values, start, hitStep)
			return
		}
		if withPresence && name == "__sample_count" {
			entry := seriesMap[seriesKey]
			entry.Metric = metric
			addPresentBucketPoints(&entry, values, start, hitStep)
			if statsAggFunc == avgBucketSum {
				// avg over time divides each window's sum by its sample count.
				entry.Counts = appendBucketSamples(entry.Counts, values, start, hitStep)
			}
			seriesMap[seriesKey] = entry
			return
		}
		entry, ok := seriesMap[seriesKey]
		if !ok {
			entry.Metric = metric
		}
		entry.Samples = appendBucketSamples(entry.Samples, values, start, hitStep)
		seriesMap[seriesKey] = entry
	}, "data", "result")
	if resultErr != nil {
		return nil, nil, resultErr
	}
	devs.fold(seriesMap)
	series, err := capHitSeries(ctx, seriesMap, limit, aux)
	noteStatsRead(ctx, len(body), len(seriesMap), err)
	return series, auxEdges, err
}

// hitsAuxGroups is what collectRangeMetricHitsAux reads a stats group's series labels with (hitsAuxGroupSeries).
type hitsAuxGroups struct {
	lt                   *LabelTranslator
	fold                 *seriesFoldRead
	groupBy, origGroupBy []string
	byExplicit           bool
	vlToLoki             map[string]string
	rootRows             bool
	markedSets           []translate.CaptureSet
}

// hitsAuxGroupSeries is the series of one stats group of collectRangeMetricHitsAux: its Loki labels and key. A
// stream-grouped group carries the labels the raw evaluator derives from _stream and level, with the parsed by()
// labels where the read keeps them; a folded row of the stream identity has no stream, and its labels are the read's
// other columns (statsGroupSeries). A by() label a capture set put on the group's lines with no value is carried
// empty, as Loki's series carries it (withEmptyGroupCaptures).
func (p *Proxy) hitsAuxGroupSeries(ctx context.Context, g hitsAuxGroups, metricObj *fj.Object) (map[string]string, string) {
	var metric map[string]string
	var seriesKey string
	streamGrouped := slices.Contains(g.groupBy, "_stream")
	if streamGroupedRow(streamGrouped, g.fold, metricObj) {
		derived := statsGroupDerivedLevel(metricObj, streamGrouped && slices.Contains(g.groupBy, "detected_level"))
		entry := p.buildMetricSeriesEntry(g.lt, string(metricObj.Get("_stream").GetStringBytes()), strings.TrimSpace(string(metricObj.Get("level").GetStringBytes())), derived, g.groupBy, g.byExplicit, g.origGroupBy)
		metric, seriesKey = entry.translated, entry.key
		if keepsParsedGroupLabels(ctx) {
			metric = p.withParsedGroupLabels(metric, metricObj, g.groupBy, g.vlToLoki)
			seriesKey = canonicalLabelsKey(metric)
		}
	} else {
		metric, seriesKey = p.statsGroupSeries(g.rootRows, metricObj, g.vlToLoki)
	}
	if len(g.markedSets) > 0 && metric != nil {
		if grown, ok := withEmptyGroupCaptures(metric, g.markedSets, fjObjMarkerValue(metricObj), g.groupBy); ok {
			metric, seriesKey = grown, canonicalLabelsKey(grown)
		}
	}
	return metric, seriesKey
}

// statsBucketsUnreadableError reports a 2xx stats_query_range answer that is not
// a Prometheus success body: the endpoint is not the one the proxy expects, not a
// failure of the backend. A ranked metric answers from the window recurrence then.
type statsBucketsUnreadableError struct{ msg string }

func (e *statsBucketsUnreadableError) Error() string { return e.msg }

// capHitSeries applies the series limit to the series read from stats buckets:
// more than -max-stats-query-series is Loki's error, or for Drilldown the
// busiest series (complete, with byte values and presence) and a warning. With
// an aux result the groups that counted nothing are dropped and the caller
// applies the limit, because the aux lines add to the series; with the groups
// guarded (guardStatsGroups) the groups are no series of the answer either, and
// the caller applies the limit to the merged answer.
func capHitSeries(ctx context.Context, series map[string]manualSeriesSamples, limit int, aux string) (map[string]manualSeriesSamples, error) {
	if aux != "" {
		dropZeroSeries(series)
	}
	if aux != "" || statsGroupsGuarded(ctx) {
		return series, nil
	}
	return capBucketSeriesForRequest(ctx, series, limit)
}

// dropZeroSeries removes the groups that counted nothing.
func dropZeroSeries(series map[string]manualSeriesSamples) {
	for key, entry := range series {
		zero := len(entry.PresentBuckets) == 0
		for _, sample := range entry.Samples {
			zero = zero && sample.value == 0
		}
		if zero {
			delete(series, key)
		}
	}
}

// statsResultsPerSeries counts the stats results each series carries: the
// value, byte presence, and an aux result.
func statsResultsPerSeries(withPresence, withAux bool) int {
	n := 1
	if withPresence {
		n++
	}
	if withAux {
		n++
	}
	return n
}

// statsGroupMetric returns the Loki labels of a stats result's group: its
// fields by their Loki names (vlToLoki, else the label translator), without
// __name__ and the proxy's own __lvp_ fields. Loki never keeps an empty label
// value; VictoriaLogs groups an absent field as "".
// statsGroupSeries is the labels and the key of a stats result's series: statsGroupMetric's labels and their
// canonical key, or, for a root identity read (rootRows), the canonical value alone as the key.
func (p *Proxy) statsGroupSeries(rootRows bool, metricObj *fj.Object, vlToLoki map[string]string) (map[string]string, string) {
	if key, ok := rootIdentitySeriesKey(rootRows, metricObj); ok {
		// A root identity's series is its canonical value (bare_root_bucket_merge.go): kept as the key alone, with no
		// label map and no escaped copy of it (rootSeriesLabels names it).
		return nil, key
	}
	metric := p.statsGroupMetric(metricObj, vlToLoki)
	return metric, canonicalLabelsKey(metric)
}

// rootIdentityRows reports a stats read of a root identity's series (rootIdentityFrom, grouped by the canonical value
// alone and not folded), whose rows statsGroupSeries keys by the canonical value.
func rootIdentityRows(ctx context.Context, fold *seriesFoldRead, groupBy []string) bool {
	return fold == nil && rootIdentityFrom(ctx) && len(groupBy) == 1 && groupBy[0] == dynamicSeriesHashLabel
}

func (p *Proxy) statsGroupMetric(metricObj *fj.Object, vlToLoki map[string]string) map[string]string {
	metric := make(map[string]string)
	metricObj.Visit(func(k []byte, mv *fj.Value) {
		key := string(k)
		if key == "__name__" || strings.HasPrefix(key, "__lvp_") && key != dynamicSeriesHashLabel {
			// The series hash of a parser's identity stays: it tells the series apart until the outer aggregation
			// folds them (matrixFoldSink), which drops it.
			return
		}
		value := string(mv.GetStringBytes())
		if value == "" {
			return
		}
		lokiKey, ok := vlToLoki[key]
		if !ok {
			lokiKey = p.labelTranslator.ToLoki(key)
		}
		metric[lokiKey] = value
	})
	return metric
}

// eachBucketPoint calls fn with the bucket (the left edge on the
// start+k*hitStep grid, snapSlidingBucketNanos) and the value text of every
// [timestamp, "value"] pair of one stats_query_range series, reading the pairs
// in place.
func eachBucketPoint(values []byte, start time.Time, hitStep time.Duration, fn func(ts int64, value []byte)) {
	if hitStep <= 0 {
		return
	}
	// VictoriaLogs writes `[[1700000000.5,"1.25"],...]`: a number and a
	// number as a string per pair, no bracket or comma inside either.
	i := bytes.IndexByte(values, '[')
	if i < 0 {
		return
	}
	for i++; ; {
		open := bytes.IndexByte(values[i:], '[')
		if open < 0 {
			return
		}
		i += open + 1
		comma := bytes.IndexByte(values[i:], ',')
		if comma < 0 {
			return
		}
		ts := bytes.TrimSpace(values[i : i+comma])
		i += comma + 1
		end := bytes.IndexByte(values[i:], ']')
		if end < 0 {
			return
		}
		value := bytes.Trim(bytes.TrimSpace(values[i:i+end]), `"`)
		i += end + 1
		sec, err := jsonparser.ParseFloat(ts)
		if err != nil {
			continue
		}
		fn(snapSlidingBucketNanos(int64(math.Round(sec*1e9)), start, hitStep), value)
	}
}

// appendBucketSamples appends the points of one stats_query_range series as
// samples on the start+k*hitStep grid, keeping dst ascending (series merged
// into one can interleave).
func appendBucketSamples(dst []rangeMetricSample, values []byte, start time.Time, hitStep time.Duration) []rangeMetricSample {
	from := len(dst)
	if n := bytes.Count(values, []byte{'['}) - 1; n > 0 {
		dst = slices.Grow(dst, n) // a pair per bracket but the outer one
	}
	eachBucketPoint(values, start, hitStep, func(ts int64, value []byte) {
		if v, err := jsonparser.ParseFloat(value); err == nil {
			// + 0 reads a value's text "-0" (the text min and max pick, minBucketStats) as 0, as Loki reads it.
			dst = append(dst, rangeMetricSample{ts: ts, value: v + 0})
		}
	})
	if from > 0 && !sort.SliceIsSorted(dst, func(i, j int) bool { return dst[i].ts < dst[j].ts }) {
		sort.Slice(dst, func(i, j int) bool { return dst[i].ts < dst[j].ts })
	}
	return dst
}

// addPresentBucketPoints is addPresentBuckets over a stats_query_range series
// read in place.
func addPresentBucketPoints(entry *manualSeriesSamples, values []byte, start time.Time, hitStep time.Duration) {
	if entry.PresentBuckets == nil {
		entry.PresentBuckets = []int64{}
	}
	eachBucketPoint(values, start, hitStep, func(ts int64, value []byte) {
		if count, err := jsonparser.ParseFloat(value); err == nil && count > 0 {
			entry.PresentBuckets = append(entry.PresentBuckets, ts)
		}
	})
	present := entry.PresentBuckets
	if !sort.SliceIsSorted(present, func(i, j int) bool { return present[i] < present[j] }) {
		sort.Slice(present, func(i, j int) bool { return present[i] < present[j] })
	}
}

func addPresentBuckets(entry *manualSeriesSamples, values []*fj.Value, start time.Time, hitStep time.Duration) {
	if entry.PresentBuckets == nil {
		entry.PresentBuckets = make([]int64, 0, len(values))
	}
	for _, pair := range values {
		arr := pair.GetArray()
		if len(arr) < 2 {
			continue
		}
		ts, tsOK := snapSlidingBucketTimestamp(arr[0], start, hitStep)
		count, countErr := strconv.ParseFloat(string(arr[1].GetStringBytes()), 64)
		if tsOK && countErr == nil && count > 0 {
			entry.PresentBuckets = append(entry.PresentBuckets, ts)
		}
	}
	// VictoriaLogs returns ascending buckets; merged streams can interleave.
	present := entry.PresentBuckets
	if !sort.SliceIsSorted(present, func(i, j int) bool { return present[i] < present[j] }) {
		sort.Slice(present, func(i, j int) bool { return present[i] < present[j] })
	}
}

// metricSeriesCacheEntry holds the pre-computed labels and key for a metric series.
// Cached per (_stream, level) composite within a single collectRangeMetricSamples
// call: entries sharing the same stream identity produce identical series, so the
// expensive label-copy + translation + key-build runs once per distinct stream.
type metricSeriesCacheEntry struct {
	metricLabels map[string]string // pre-translation, needed for parsed-label slow path
	translated   map[string]string // after labelTranslator
	key          string
}

// rawRowNanos reads a raw row's _time as Unix nanoseconds; false when it is absent or unreadable.
func rawRowNanos(timeBytes []byte) (int64, bool) {
	if len(timeBytes) == 0 {
		return 0, false
	}
	normTS, ok := formatEntryTimestamp(string(timeBytes))
	if !ok {
		return 0, false
	}
	ts, err := strconv.ParseInt(normTS, 10, 64)
	if err != nil {
		return 0, false
	}
	if ts < 1e12 {
		ts *= int64(time.Second)
	}
	return ts, true
}

func (p *Proxy) collectRangeMetricSamples(ctx context.Context, baseQuery string, groupBy, origGroupBy []string, byExplicit bool, field, unwrapConv string, start, end time.Time, exposure *lineFieldExposure) (map[string]manualSeriesSamples, error) {
	// A stream-identity grouping reads detected_level from the rows: the query
	// carries the derivation pipes, which filter nothing, so the pipe-free row
	// count precheck runs on the query without them.
	// A function alone, with no grouping clause, is the same identity: its series are the stream and its level.
	streamIdentity := slices.Contains(groupBy, "_stream") && slices.Contains(groupBy, "level") && slices.Contains(groupBy, "detected_level") ||
		len(groupBy) == 0 && !byExplicit
	// A filter after the unwrap that keeps only the rejected samples reads the rows the counting gate flags.
	baseQuery = unwrapRejectedOnlyRows(baseQuery)
	// The request's capture sets (withCaptureSets, from its query): the by() labels a regexp or pattern stage set empty.
	captures := captureSetsFrom(ctx)
	precheckQuery := baseQuery
	lt := p.labelsFor(ctx)
	if streamIdentity {
		precheckQuery = withoutDerivedLevelChain(baseQuery)
	}
	params := url.Values{}
	params.Set("start", formatVLTimestamp(start.UTC().Format(time.RFC3339Nano)))
	params.Set("end", formatVLTimestamp(end.UTC().Format(time.RFC3339Nano)))
	// Fetch one extra row to distinguish a complete response at the configured
	// limit from truncated input. Partial samples cannot produce valid metrics.
	rowLimit, err := p.manualMetricRowBudget()
	if err != nil {
		return nil, err
	}
	// A limit query argument makes VL sort all candidates by timestamp. The
	// limit pipe streams an arbitrary subset instead; successful responses are
	// complete because overflow is rejected, and samples are sorted below.
	// A metric checked for JSON parser errors marks the lines VictoriaLogs
	// cannot vouch for in the same read; the mark is taken off each row below.
	jsonCheck := jsonErrorCheckFrom(ctx)
	baseQuery = unwrapCheckFrom(ctx).legacyNumericSumRows(baseQuery)
	params.Set("query", jsonCheck.rawRowsQuery(baseQuery)+" | limit "+strconv.Itoa(rowLimit+1))
	if err := p.precheckRawMetricRows(ctx, precheckQuery, params, end.Sub(start), rowLimit); err != nil {
		return nil, err
	}

	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
	}

	// seriesCache caches per (_stream + "|" + level) within this request.
	// Avoids repeated label-map allocation for the dominant case where thousands
	// of log lines share the same stream identity (same series).
	seriesCache := make(map[string]*metricSeriesCacheEntry, 32)
	seriesMap := make(map[string]manualSeriesSamples)
	includeParsedLabels := queryUsesParserStages(baseQuery)

	fjp := vlFJParserPool.Get()
	defer vlFJParserPool.Put(fjp)

	// Stream the response line by line — avoids io.ReadAll + bytes.Split which
	// would buffer the entire configured row budget plus overflow probe in memory.
	limited := &io.LimitedReader{R: resp.Body, N: int64(p.limits().BufferedBackendBodyBytes) + 1}
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 64*1024), 8*1024*1024)

	rows, badRows := 0, 0
	done := ctx.Done()
	for scanner.Scan() {
		if err := checkManualMetricReadDone(ctx, done, limited); err != nil {
			return nil, err
		}
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		rows++
		if rows > rowLimit {
			return nil, manualRowLimitError(rowLimit)
		}

		v, parseErr := fjp.ParseBytes(line)
		if parseErr != nil {
			badRows++
			continue
		}

		timeBytes, streamBytes, levelBytes, marked := jsonCheck.rawRowHead(v)
		ts, ok := rawRowNanos(timeBytes)
		if !ok {
			continue
		}
		if skip, err := p.takeMarkedRow(ctx, jsonCheck, v, ts, marked); err != nil {
			return nil, err
		} else if skip {
			continue // kept by the read for the JSON parser error check only
		}
		unwrapCheckFrom(ctx).takeNumericErrorRow(baseQuery, ts, v)

		sampleValue, ok := p.extractManualSampleValueFJ(lt, v, field, unwrapConv)
		if !ok {
			p.reportUnwrapRejectedRow(ctx, v, baseQuery, field, unwrapConv, ts)
			continue
		}

		streamStr := string(streamBytes)
		levelStr := strings.TrimSpace(string(levelBytes))
		var derived *string
		derivedKey := ""
		if streamIdentity {
			value := strings.TrimSpace(string(v.GetStringBytes("detected_level")))
			derived, derivedKey = &value, "|"+value
		}

		hideLevel := exposure.hidesMetricRowLevel(v, levelStr, streamStr)
		if len(captures) > 0 {
			// The capture sets the row matched tell its series apart from one that holds the same values unmatched.
			derivedKey += rowCaptureMarkers(captures, fjMarkerValue(v))
		}
		seriesEntry := p.manualSeriesEntry(lt, seriesCache, v, streamStr, levelStr, derived, derivedKey, groupBy, origGroupBy, byExplicit, includeParsedLabels, hideLevel, captures)

		current := seriesMap[seriesEntry.key]
		if current.Metric == nil {
			if err := seriesLimitCollecting(ctx, len(seriesMap), p.manualSeriesLimit(ctx)); err != nil {
				return nil, err
			}
			current.Metric = seriesEntry.translated
		}
		current.Samples = append(current.Samples, rangeMetricSample{ts: ts, value: sampleValue})
		seriesMap[seriesEntry.key] = current
	}
	if scanErr := scanner.Err(); scanErr != nil {
		return nil, fmt.Errorf("scanning VL response: %w", scanErr)
	}
	if badRows > 0 {
		return nil, errVLBodyNotJSON
	}
	if err := checkManualMetricRead(ctx, limited); err != nil {
		return nil, err
	}

	for key, series := range seriesMap {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		sort.Slice(series.Samples, func(i, j int) bool { return series.Samples[i].ts < series.Samples[j].ts })
		seriesMap[key] = series
	}

	return capSeriesForRequest(ctx, seriesMap, p.manualSeriesLimit(ctx))
}

// manualSeriesEntry returns the series of a row (a raw row, or a stats group
// read the same way): the stream and level labels, plus, when
// includeParsedLabels is set and the query groups, the by(...) fields the row
// holds beyond them. seriesCache holds the entries built in this request.
func (p *Proxy) manualSeriesEntry(lt *LabelTranslator, seriesCache map[string]*metricSeriesCacheEntry, v *fj.Value, streamStr, levelStr string, derived *string, derivedKey string, groupBy, origGroupBy []string, byExplicit, includeParsedLabels, hideLevel bool, captures []translate.CaptureSet) *metricSeriesCacheEntry {
	if hideLevel {
		derivedKey += "|hidden-level"
	}
	if !includeParsedLabels || len(groupBy) == 0 {
		// Hot path: series identity depends only on _stream + level.
		// Build once per unique (stream, level) pair and reuse across all matching lines.
		cacheKey := streamStr + "|" + levelStr + derivedKey
		seriesEntry := seriesCache[cacheKey]
		if seriesEntry == nil {
			seriesEntry = p.buildMetricSeriesEntry(lt, streamStr, levelStr, derived, groupBy, byExplicit, origGroupBy)
			if hideLevel {
				delete(seriesEntry.metricLabels, "level")
				seriesEntry.translated = lt.TranslateStreamLabelsMap(seriesEntry.metricLabels)
				seriesEntry.key = canonicalLabelsKey(seriesEntry.translated)
			}
			seriesCache[cacheKey] = seriesEntry
		}
		return seriesEntry
	}
	// Slow path: by(...) includes parsed fields extracted per entry.
	// Extend the cache key with the extracted field values so entries with
	// the same parsed-field values still hit the cache.
	cacheKey := p.buildParsedGroupByCacheKey(streamStr, levelStr, v, groupBy) + derivedKey
	seriesEntry := seriesCache[cacheKey]
	if seriesEntry == nil {
		base := p.buildMetricSeriesEntry(lt, streamStr, levelStr, derived, groupBy, byExplicit, origGroupBy)
		// Copy base metric labels and inject per-entry parsed fields.
		metricLabels := make(map[string]string, len(base.metricLabels))
		for k, val := range base.metricLabels {
			metricLabels[k] = val
		}
		// Only inject parsed labels that appear in the explicit by(...) list.
		// Adding ALL parsed fields (old behaviour) creates one series per unique
		// JSON-object combination — O(N) series for N distinct log entries.
		// Loki groups by stream labels only when no by(...) is present; parsed
		// fields become metric dimensions only when explicitly named in by(...).
		addGroupByParsedLabelsFJ(metricLabels, v, groupBy)
		if len(captures) > 0 {
			// A by() label a capture set put on the row with no value: Loki's series carries it empty.
			setEmptyGroupCaptures(captures, fjMarkerValue(v), groupBy, metricLabels)
		}
		if hideLevel {
			delete(metricLabels, "level")
		}
		translatedParsed := lt.TranslateRowLabelsMap(metricLabels, base.metricLabels)
		seriesEntry = &metricSeriesCacheEntry{
			metricLabels: metricLabels,
			translated:   translatedParsed,
			key:          canonicalLabelsKey(translatedParsed),
		}
		seriesCache[cacheKey] = seriesEntry
	}
	return seriesEntry
}

// streamDetectedLevel is the detected_level a stream's own fields decide for
// every row of it (deriveRowLevel's stream rule): the first non-empty field
// named in levelFieldNames, normalised, else unknown.
func streamDetectedLevel(stream map[string]string) string {
	if v, ok := streamLevel(stream); ok {
		return v
	}
	return levelUnknown
}

// streamLevel is the stream rule of streamDetectedLevel; ok is false when the
// stream holds none of the level fields. level, the first name and the common
// one, is looked up directly; otherwise the stream's labels are walked once and
// the non-empty one earliest in levelFieldNames (levelFieldSlot) is kept, the
// names screened by first byte and length before the switch.
func streamLevel(stream map[string]string) (string, bool) {
	if v := stream["level"]; v != "" {
		return normalizedLevel(v), true
	}
	best, value := levelSlotSeverityNumber, ""
	for k, v := range stream {
		if v == "" || len(k) < 3 {
			continue
		}
		switch k[0] {
		case 'l', 'L', 's', 'S':
		default:
			continue
		}
		switch len(k) {
		case 3, 5, 8, 9, 12, 13: // the lengths of levelFieldNames
		default:
			continue
		}
		if slot := levelFieldSlot([]byte(k)); slot >= levelSlotFirstName && slot < best {
			best, value = slot, v
		}
	}
	if best == levelSlotSeverityNumber {
		return "", false
	}
	return normalizedLevel(value), true
}

// normalizedLevel is a level value as Loki writes it into detected_level: a
// known spelling normalised (ERROR is error, Warning warn), any other word kept.
func normalizedLevel(v string) string {
	if c := canonicalLevel([]byte(v)); c != "" {
		return c
	}
	return v
}

// ensureStreamDetectedLevel fills detected_level on the labels of a series
// built from one stream, with the rule of streamDetectedLevel: the stream's
// first level field, else the row's level field (labels["level"]), normalised.
// A detected_level already present stays. With neither field the label stays
// absent: the line bodies decide it in Loki, which one series per stream
// cannot split. The level label itself keeps its stored value, as in Loki.
func ensureStreamDetectedLevel(labels, stream map[string]string) {
	if labels == nil || strings.TrimSpace(labels["detected_level"]) != "" {
		return
	}
	if v, ok := streamLevel(stream); ok {
		labels["detected_level"] = v
		return
	}
	if v := strings.TrimSpace(labels["level"]); v != "" {
		labels["detected_level"] = normalizedLevel(v)
	}
}

// statsGroupDerivedLevel is the detected_level VictoriaLogs computed for a
// stream-grouped stats series: when the read grouped by it, or when it read a
// stream without a level label again with the chain (withLevelLessStreams).
// nil when it computed none.
func statsGroupDerivedLevel(metric *fj.Object, grouped bool) *string {
	dl := metric.Get(detectedLevelLabel)
	if !grouped && dl == nil {
		return nil
	}
	value := strings.TrimSpace(string(dl.GetStringBytes()))
	return &value
}

// buildMetricSeriesEntry constructs the label maps and series key for a given
// (_stream, level) pair. Called once per distinct stream identity per request.
// derived, when not nil, is the detected_level VictoriaLogs computed for the
// group or row (the translator's pipes); empty, a stage removed the label.
// Otherwise it is the level, else unknown.
//
// A per-stream read holds a series per stream, so this runs once per series of the answer: the stream's labels are
// parsed into a map of its own (ownedStreamLabels), the stream level is read before the level labels change it, and
// a grouping by the stream keeps that map as the series' labels (buildManualMetricLabels would copy every label).
func (p *Proxy) buildMetricSeriesEntry(lt *LabelTranslator, streamStr, levelStr string, derived *string, groupBy []string, byExplicit bool, origGroupBy []string) *metricSeriesCacheEntry {
	streamLabels := ownedStreamLabels(streamStr)
	var ownLevel string
	ownLevelOK := false
	if derived == nil {
		ownLevel, ownLevelOK = streamLevel(streamLabels)
	}
	if levelStr != "" {
		streamLabels["level"] = levelStr
	}
	switch {
	case derived != nil && *derived != "":
		streamLabels["detected_level"] = *derived
	case derived != nil:
		delete(streamLabels, "detected_level")
	case levelStr == "" && strings.TrimSpace(streamLabels["detected_level"]) != "":
		// A detected_level stream label stays as it was.
	default:
		// Without VictoriaLogs' derivation the stream's level fields decide
		// for every row of the stream, as Loki's ingest does (rule 2): a raw
		// row holds them as fields too, so its level field is the stream's
		// level="ERROR" (error) rather than a value of the row. Then the row's
		// level field (rule 3), normalised, then unknown. A group read by
		// stream alone (stats by (_stream)) carries no level column.
		if ownLevelOK {
			streamLabels["detected_level"] = ownLevel
		} else if levelStr != "" {
			streamLabels["detected_level"] = normalizedLevel(levelStr)
		} else {
			streamLabels["detected_level"] = levelUnknown
		}
	}
	ensureSyntheticServiceName(streamLabels)

	var metricLabels map[string]string
	if streamGroupedLabels(groupBy, byExplicit, origGroupBy) {
		// Every stream label, and the grouping's other keys are the stream's own: the labels as they are.
		metricLabels = streamLabels
	} else {
		metricLabels = buildManualMetricLabels(streamLabels, groupBy, byExplicit)
	}

	// Rename VL-translated groupBy keys back to their original Loki names.
	// Example: VL "level" was produced by translating Loki "detected_level";
	// the response metric must carry "detected_level" to match what Drilldown
	// requested in "sum(...) by (detected_level)".
	if len(origGroupBy) == len(groupBy) {
		for i, vlKey := range groupBy {
			if lokiKey := origGroupBy[i]; lokiKey != vlKey {
				if val, ok := metricLabels[vlKey]; ok {
					delete(metricLabels, vlKey)
					metricLabels[lokiKey] = val
				} else if val, ok := streamLabels[lokiKey]; ok {
					// VL form not found in metric (e.g. "service.name" absent for
					// Loki-push data); fall back to the underscore stream label name.
					metricLabels[lokiKey] = val
				}
			}
		}
	}

	translated := lt.TranslateStreamLabelsMap(metricLabels)
	return &metricSeriesCacheEntry{
		metricLabels: metricLabels,
		translated:   translated,
		key:          canonicalLabelsKey(translated),
	}
}

// streamGroupedLabels reports a grouping whose series labels are the stream's labels as they are
// (buildManualMetricLabels copies every one of them, the other keys of the grouping are among them) and which renames
// none of its keys back to a Loki name.
func streamGroupedLabels(groupBy []string, byExplicit bool, origGroupBy []string) bool {
	if byExplicit && len(groupBy) == 0 || !slices.Contains(groupBy, "_stream") {
		return false
	}
	if len(origGroupBy) == len(groupBy) {
		for i, key := range groupBy {
			if origGroupBy[i] != key {
				return false
			}
		}
	}
	return true
}

// ownedStreamLabels is parseStreamLabels(s) in a map the caller owns: a copy of the parsed map this replica keeps
// for s, else s parsed into a new map (not kept: a per-stream read holds more streams than the parse cache).
func ownedStreamLabels(s string) map[string]string {
	streamLabelsCacheMu.RLock()
	cached, ok := streamLabelsCache[s]
	streamLabelsCacheMu.RUnlock()
	if ok {
		return maps.Clone(cached)
	}
	return parseStreamLabelsUncached(s)
}

// withParsedGroupLabels adds to the labels of a stream-grouped series the other
// fields the stats group by: the labels a parser extracts and the translation
// groups by (an extraction list) tell series of one stream apart. metric is
// shared, so it is copied before it grows.
func (p *Proxy) withParsedGroupLabels(metric map[string]string, row *fj.Object, groupBy []string, vlToLoki map[string]string) map[string]string {
	cloned := false
	for _, g := range groupBy {
		value := string(row.Get(g).GetStringBytes())
		if value == "" || g == "level" || isVLInternalField(g) || strings.HasPrefix(g, "__") {
			continue
		}
		lokiKey, ok := vlToLoki[g]
		if !ok {
			lokiKey = p.labelTranslator.ToLoki(g)
		}
		if _, has := metric[lokiKey]; has {
			continue
		}
		if !cloned {
			metric, cloned = maps.Clone(metric), true
		}
		metric[lokiKey] = value
	}
	return metric
}

// buildParsedGroupByCacheKey builds a cache key for the slow path (parsed labels).
// It extends the (_stream, level) base with the values of each groupBy field found
// in the log entry, so entries with identical parsed-field values still reuse the
// pre-built label map.
func (p *Proxy) buildParsedGroupByCacheKey(streamStr, levelStr string, v *fj.Value, groupBy []string) string {
	var b strings.Builder
	b.Grow(len(streamStr) + 2 + len(levelStr) + len(groupBy)*32)
	b.WriteString(streamStr)
	b.WriteByte('|')
	b.WriteString(levelStr)
	for _, key := range groupBy {
		if isVLInternalField(key) || key == "_stream_id" || key == "_stream" {
			continue
		}
		fv := v.Get(key)
		if fv == nil {
			continue
		}
		val, ok := stringifyFJValue(fv)
		if !ok {
			continue
		}
		b.WriteByte('|')
		b.WriteString(key)
		b.WriteByte('=')
		b.WriteString(val)
	}
	return b.String()
}

// reportUnwrapRejectedRow reports a raw row whose unwrapped value is present
// but does not convert to the request's unwrap conversion check, which
// confirms whether Loki fails on it. The checked aggregations name the fields:
// the evaluator's own field may be another (a nested aggregation).
func (p *Proxy) reportUnwrapRejectedRow(ctx context.Context, v *fj.Value, baseQuery, field, unwrapConv string, ts int64) {
	check := unwrapCheckFrom(ctx)
	if check == nil || field == "__count__" || field == "__bytes__" {
		return
	}
	check.rawRowRejected(baseQuery, ts, func(name string) string {
		value, _ := stringifyFJValue(v.Get(name))
		return value
	})
}

// extractManualSampleValueFJ is the fastjson variant of extractManualSampleValue.
// Zero heap allocation for the __count__ and __bytes__ hot paths.
func (p *Proxy) extractManualSampleValueFJ(lt *LabelTranslator, v *fj.Value, field, unwrapConv string) (float64, bool) {
	switch field {
	case "__count__":
		return 1, true
	case "__bytes__":
		return float64(len(v.GetStringBytes("_msg"))), true
	}

	raw := p.lookupFJField(v, manualValueCandidateFields(lt, field))
	if raw == nil {
		return 0, false
	}

	if unwrapConv == "" {
		return parseFloatValueFJ(raw)
	}
	s, ok := stringifyFJValue(raw)
	if !ok {
		return 0, false
	}
	return convertUnwrapValue(s, unwrapConv)
}

// lookupFJField returns the first non-nil field from v matching any key in keys.
func (p *Proxy) lookupFJField(v *fj.Value, keys []string) *fj.Value {
	for _, key := range keys {
		if fv := v.Get(key); fv != nil {
			return fv
		}
	}
	return nil
}

// parseFloatValueFJ extracts a float64 from a fastjson value without interface{} boxing.
func parseFloatValueFJ(v *fj.Value) (float64, bool) {
	switch v.Type() {
	case fj.TypeNumber:
		f, err := v.Float64()
		return unwrapZero(f), err == nil
	case fj.TypeString:
		f, err := strconv.ParseFloat(string(v.GetStringBytes()), 64)
		return unwrapZero(f), err == nil
	default:
		return 0, false
	}
}

// addGroupByParsedLabelsFJ is the fastjson variant of addGroupByParsedLabels.
func addGroupByParsedLabelsFJ(metricLabels map[string]string, v *fj.Value, groupBy []string) {
	for _, key := range groupBy {
		if isVLInternalField(key) || key == "_stream_id" {
			continue
		}
		if _, exists := metricLabels[key]; exists {
			continue
		}
		fv := v.Get(key)
		if fv == nil {
			continue
		}
		value, ok := stringifyFJValue(fv)
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		if value != "" {
			metricLabels[key] = value
		}
	}
}

// derivedLevelChainStart and derivedLevelChainEnd delimit the pipes the
// translator adds to compute detected_level for a grouping query. They read
// the row and write one field; no routing decision may read them as a parser
// stage the user asked for.
const (
	derivedLevelChainStart = `| format if (detected_level:*) "<detected_level>" as __dl_s`
	derivedLevelChainEnd   = "| delete __dl, __dl_*, __j_*, __l_*"
)

// withoutDerivedLevelChain returns query without those pipes, for the
// heuristics that classify the shape of the query the client sent.
func withoutDerivedLevelChain(query string) string {
	start := strings.Index(query, derivedLevelChainStart)
	if start < 0 {
		return query
	}
	stop := strings.Index(query[start:], derivedLevelChainEnd)
	if stop < 0 {
		return query
	}
	return strings.TrimSpace(query[:start] + query[start+stop+len(derivedLevelChainEnd):])
}

// unpacksMessage reports whether query unpacks _msg into fields. The
// detected_level chain does not count: its unpacks fill scratch fields that
// it deletes again.
func unpacksMessage(query string) bool {
	query = withoutDerivedLevelChain(query)
	return strings.Contains(query, "unpack_json") || strings.Contains(query, "unpack_logfmt")
}

func queryUsesParserStages(baseQuery string) bool {
	baseQuery = translator.WithoutStreamTagRestore(translator.WithoutPatternLineFilterExtracts(withoutDerivedLevelChain(baseQuery)))
	// `| unpack_logfmt` exposes pre-parsed fields without transforming the
	// log line — VL's stats_query_range handles it natively in tens of ms.
	// Excluding it from the "parser stages" check lets queries with a
	// `detected_level="..."` filter (which the translator rewrites to
	// `... | unpack_logfmt | filter level:="..."`) reach the stats fast
	// path instead of falling back to a 5–16s client-side log scan that
	// returned 143k unaggregated series for high-cardinality groupBy.
	if strings.Contains(baseQuery, "| unpack_json") {
		return true
	}
	if strings.Contains(baseQuery, "| extract ") {
		return true
	}
	// The bytes() gate reads the value with an extract_regexp pipe: that is not a
	// parser stage of the query. No gate holds the two pipes above, so the gate is
	// split off only for this last one.
	if base, _, ok := translator.SplitUnwrapGate(baseQuery); ok {
		baseQuery = base
	}
	if strings.Contains(baseQuery, "| extract_regexp ") {
		return true
	}
	return false
}

// addGroupByParsedLabels injects only the labels named in groupBy from the
// parsed log entry. This matches Loki's behaviour: without an explicit by(...)
// clause, rate/count_over_time groups by stream labels only; parsed-field values
// only become metric dimensions when the caller explicitly names them in by(...).
func addGroupByParsedLabels(metricLabels map[string]string, entry map[string]interface{}, groupBy []string) {
	for _, key := range groupBy {
		if isVLInternalField(key) || key == "_stream_id" {
			continue
		}
		if _, exists := metricLabels[key]; exists {
			continue
		}
		if raw, ok := entry[key]; ok {
			if value, ok := stringifyEntryValue(raw); ok {
				value = strings.TrimSpace(value)
				if value != "" {
					metricLabels[key] = value
				}
			}
		}
	}
}

func addParsedEntryLabels(metricLabels map[string]string, entry map[string]interface{}, unwrapField string) {
	if metricLabels == nil {
		return
	}
	excluded := map[string]struct{}{}
	addExcludedField(excluded, unwrapField)
	addExcludedField(excluded, strings.ReplaceAll(unwrapField, ".", "_"))
	addExcludedField(excluded, strings.ReplaceAll(unwrapField, "_", "."))

	for key, raw := range entry {
		if isVLInternalField(key) || key == "_stream_id" {
			continue
		}
		if _, skip := excluded[key]; skip {
			continue
		}
		value, ok := stringifyEntryValue(raw)
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, exists := metricLabels[key]; exists {
			continue
		}
		metricLabels[key] = value
	}
}

func addExcludedField(excluded map[string]struct{}, key string) {
	key = strings.TrimSpace(key)
	if key == "" {
		return
	}
	excluded[key] = struct{}{}
}

type manualSeriesSamples struct {
	Metric map[string]string
	// MetricKey marks a series whose key in its map is its metric as the answer writes it (rawMetricJSON), with no
	// label map kept (Metric nil): the bucket merge's named series (rootSeriesLabels).
	MetricKey bool
	// OrderKey marks a series whose key in its map is its label-order key (label_order_key.go), with no label map
	// kept (Metric nil): a busy sum's prefolded groups (logfmtIdentityLineCollector.prefold).
	OrderKey bool
	Samples  []rangeMetricSample
	// PresentBuckets distinguishes real zero-byte lines from absent buckets: the
	// ascending left edges of buckets holding lines. Non-nil (possibly empty) only
	// for byte sums; raw log samples retain their compact shape.
	PresentBuckets []int64
	// Counts holds the sample count of every present bucket, ascending, for
	// avg over time, which divides a window's sum by them, and for stddev and
	// stdvar over time, which weigh the buckets' means and deviations by them.
	Counts []rangeMetricSample
	// Deviations holds the population standard deviation of every present
	// bucket, ascending, for stddev and stdvar over time (deviationBucketStats).
	Deviations []rangeMetricSample
	// Folded marks the row of the series that lie wholly in one bucket, folded by VictoriaLogs (lower.SeriesFold):
	// Samples holds the sum (or extreme) of their values per bucket and Counts how many they are.
	Folded bool
}

func buildManualMetricLabels(streamLabels map[string]string, groupBy []string, byExplicit bool) map[string]string {
	if byExplicit && len(groupBy) == 0 {
		// Explicit "by ()" — one series total, no label dimensions.
		return map[string]string{}
	}
	if len(groupBy) == 0 {
		labels := make(map[string]string, len(streamLabels))
		for k, v := range streamLabels {
			labels[k] = v
		}
		return labels
	}

	// "_stream" is a sentinel added by addStatsByStreamClause meaning "group by the
	// full stream identity". The streamLabels map already holds the expanded key/value
	// pairs from _stream, so looking up "_stream" directly always misses. Expand it
	// into all stream labels so that applyWithoutGrouping can remove specific keys
	// rather than collapsing every series into one {} bucket.
	streamExpand := false
	for _, key := range groupBy {
		if key == "_stream" {
			streamExpand = true
			break
		}
	}

	labels := make(map[string]string, len(streamLabels))
	if streamExpand {
		for k, v := range streamLabels {
			labels[k] = v
		}
	}
	for _, key := range groupBy {
		if key == "_stream" {
			continue
		}
		if value, ok := streamLabels[key]; ok {
			labels[key] = value
		}
	}
	return labels
}

func manualValueCandidateFields(lt *LabelTranslator, field string) []string {
	seen := map[string]struct{}{}
	var out []string
	add := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		if _, ok := seen[v]; ok {
			return
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}

	add(field)
	add(lt.ToVL(field))
	add(strings.ReplaceAll(field, "_", "."))
	return out
}

func parseFloatValue(raw interface{}) (float64, bool) {
	switch value := raw.(type) {
	case float64:
		return value, true
	case json.Number:
		f, err := value.Float64()
		return f, err == nil
	case string:
		f, err := strconv.ParseFloat(strings.TrimSpace(value), 64)
		return f, err == nil
	default:
		f, err := strconv.ParseFloat(strings.TrimSpace(asString(raw)), 64)
		return f, err == nil
	}
}

// resolvedMaxStatsQuerySeries returns the request tenant's max_query_series:
// -tenant-limits, -tenant-default-limits, -max-stats-query-series, or the
// proxy's default of 1000 (see queryLimitsFor).
func (p *Proxy) resolvedMaxStatsQuerySeries(ctx context.Context) int {
	limit := p.requestQueryLimits(ctx).MaxQuerySeries
	if folding, _ := ctx.Value(foldedSumKey{}).(bool); folding {
		// A `without` request reads a row per stream and folds them before Loki's
		// limit applies (withWithoutFold records the raw-row budget it reads
		// under, unless the tenant's limit is lower). An ungrouped sum folded
		// afterwards records none and keeps the tenant's limit here.
		if scope, _ := ctx.Value(seriesLimitScopeKey{}).(*seriesLimitScope); scope != nil && scope.foldBudget > 0 {
			return scope.foldBudget
		}
	}
	if folded, _ := ctx.Value(foldedGroupsKey{}).(bool); folded && limit > 0 && limit < foldedGroupsSeriesCeiling {
		return foldedGroupsSeriesCeiling
	}
	return limit
}

// defaultStatsQuerySeries is the proxy's default max_query_series, the default
// of -max-stats-query-series. It is above Loki's stock 500: the proxy answers
// faster than Loki, so it can afford more series per query by default.
const defaultStatsQuerySeries = 1000

// capSeriesByTotalCount keeps the maxSeries series with the highest total
// sample value. VictoriaLogs returns stats results in label order, so a plain
// first-N cut keeps the alphabetically-first series, which for churning pod
// names and *_id fields is the noise floor (count 1); ranking by total keeps
// the busiest series, the ones a Drilldown chart shows. Ties break on the key.
// Returns the input unchanged when it already fits or maxSeries<=0.
func capSeriesByTotalCount(series map[string]manualSeriesSamples, maxSeries int) map[string]manualSeriesSamples {
	if maxSeries <= 0 || len(series) <= maxSeries {
		return series
	}
	type scored struct {
		key   string
		total float64
	}
	ranked := make([]scored, 0, len(series))
	for key, s := range series {
		var total float64
		for _, smp := range s.Samples {
			total += smp.value
		}
		ranked = append(ranked, scored{key: key, total: total})
	}
	sort.Slice(ranked, func(i, j int) bool {
		if ranked[i].total != ranked[j].total {
			return ranked[i].total > ranked[j].total
		}
		return ranked[i].key < ranked[j].key
	})
	capped := make(map[string]manualSeriesSamples, maxSeries)
	for i := 0; i < maxSeries; i++ {
		capped[ranked[i].key] = series[ranked[i].key]
	}
	return capped
}

func buildManualRangeMetricMatrix(functionName string, quantile float64, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, maxSeries int) []byte {
	// Legacy callers explicitly requested busiest-series truncation. Production
	// uses the error-returning Context entrypoint and must never silently truncate.
	series = capSeriesByTotalCount(series, maxSeries)
	result, _ := buildManualRangeMetricMatrixContext(context.Background(), functionName, quantile, series, start, end, step, window, maxSeries)
	return result
}

func buildManualRangeMetricMatrixContext(ctx context.Context, functionName string, quantile float64, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, maxSeries int) ([]byte, error) {
	return buildManualRangeMetricMatrixStream(ctx, functionName, quantile, series, start, end, step, window, maxSeries, nil)
}

// buildManualRangeMetricMatrixStream is buildManualRangeMetricMatrixContext whose answer past the buffered bound
// streams (encodeBinarySeries).
func buildManualRangeMetricMatrixStream(ctx context.Context, functionName string, quantile float64, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, maxSeries int, stream *answerStream) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if maxSeries > 0 && len(series) > maxSeries && !keepsSuperset(ctx) {
		return nil, newSeriesLimitError(ctx, maxSeries)
	}
	keys := make([]string, 0, len(series))
	sorted := make(map[string]bool, len(series))
	for key, entry := range series {
		keys = append(keys, key)
		samples := entry.Samples
		sorted[key] = sort.SliceIsSorted(samples, func(i, j int) bool { return samples[i].ts < samples[j].ts })
	}
	sort.Strings(keys)
	metric := func(key string) map[string]string { return series[key].Metric }
	value := func(key string, windowStart, windowEnd int64) (float64, bool) {
		samples := series[key].Samples
		if sorted[key] {
			// Narrow time-ordered samples to [windowStart, windowEnd]; the
			// aggregator applies the exact window bounds to that slice.
			lo := sort.Search(len(samples), func(i int) bool { return samples[i].ts >= windowStart })
			hi := lo + sort.Search(len(samples)-lo, func(i int) bool { return samples[lo+i].ts > windowEnd })
			samples = samples[lo:hi]
		}
		return aggregateManualWindow(functionName, quantile, samples, windowStart, windowEnd, window.Seconds())
	}
	return encodeWindowMatrixStream(ctx, keys, metric, value, start, end, step, window, stream)
}

// encodeWindowMatrix evaluates every series (keys, in order) at each step of
// [start, end] over the window (t-window, t] and encodes the Loki matrix. value
// answers a series' window given its edges in nanoseconds; false leaves the
// step out, as Loki does for a window without samples.
func encodeWindowMatrix(ctx context.Context, keys []string, metric func(key string) map[string]string, value func(key string, windowStart, windowEnd int64) (float64, bool), start, end time.Time, step, window time.Duration) ([]byte, error) {
	return encodeWindowMatrixStream(ctx, keys, metric, value, start, end, step, window, nil)
}

// encodeWindowMatrixStream is encodeWindowMatrix whose answer past the buffered bound streams (encodeBinarySeries).
func encodeWindowMatrixStream(ctx context.Context, keys []string, metric func(key string) map[string]string, value func(key string, windowStart, windowEnd int64) (float64, bool), start, end time.Time, step, window time.Duration, stream *answerStream) ([]byte, error) {
	if outer := quantileOuterFrom(ctx); outer != nil {
		var err error
		if keys, metric, value, err = outer.fold(ctx, keys, metric, value); err != nil {
			return nil, err
		}
	}
	ctx = binaryEvaluationContext(ctx)
	if end.Before(start) {
		return encodeBinarySeriesContext(ctx, nil, "matrix", executionLimitsFrom(ctx).BufferedBackendBodyBytes)
	}
	if step <= 0 {
		return nil, fmt.Errorf("invalid or excessive manual metric evaluation points")
	}
	if err := requestBoundsFrom(ctx).Check(limitspec.MetricEvalPoints, int64(end.Sub(start)/step)+1); err != nil {
		return nil, err
	}

	perSeries := make(map[string]*binaryMatchedSeries)
	budget := binaryOutputBudget(ctx)
	for t := start; !t.After(end); t = t.Add(step) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		windowStart := t.Add(-window).UnixNano()
		windowEnd := t.UnixNano()
		for i, key := range keys {
			// A cancelled request stops within 256 series of a step; checking
			// every one was a sixth of the time of a per-line series fold.
			if i&255 == 255 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			v, ok := value(key, windowStart, windowEnd)
			if !ok {
				continue
			}
			if err := budget.takeOutputSample(); err != nil {
				return nil, err
			}

			dst := perSeries[key]
			if dst == nil {
				labels := metric(key)
				if err := checkBinaryOutputLabels(ctx, labels); err != nil {
					return nil, err
				}
				dst = &binaryMatchedSeries{labels: labels}
				perSeries[key] = dst
			}

			dst.points = append(dst.points, metricPoint{ts: lokiSampleSeconds(t.UnixNano()), v: v})
		}
	}

	return encodeBinarySeries(ctx, perSeries, "matrix", executionLimitsFrom(ctx).BufferedBackendBodyBytes, stream)
}

// armEvaluatedAnswer arms a request no route armed, whose answer the proxy evaluated (an aggregation over raw rows or
// buckets, a binary expression), so it streams past the buffered bound too (armAnswerStreamNow): the end of the
// request's arming, or nil when it is not armed now. It is called once the answer's backend reads are done, so they
// are not held by the answer's hold.
func (p *Proxy) armEvaluatedAnswer(ctx context.Context, w http.ResponseWriter) func() {
	if ctx == nil || answerStreamHoldOf(ctx) != nil || answerStreamUnboundedRoot(ctx) != nil {
		return nil
	}
	return p.armAnswerStreamNow(ctx, w, getOrgID(ctx))
}

// writeEvaluatedAnswer writes the answer build encodes, given the request's stream (nil where the answer stays
// buffered): past the buffered bound the answer streams (answer_stream.go). An error before its first byte is
// answered as any error is; an error after it cuts the body off. err is the answer's error.
func (p *Proxy) writeEvaluatedAnswer(ctx context.Context, w http.ResponseWriter, build func(stream *answerStream) ([]byte, error)) (status int, err error) {
	if finish := p.armEvaluatedAnswer(ctx, w); finish != nil {
		defer finish()
	}
	stream := p.answerStreamFor(ctx, w)
	body, err := build(stream)
	if stream != nil && stream.started {
		if err == nil {
			err = stream.finish()
		}
		if err != nil {
			stream.abort(err)
		}
		return http.StatusOK, nil
	}
	if err != nil {
		return p.writeErr(w, ctx, err), err
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- Content-Type set above; proxy returns pre-built JSON
	return http.StatusOK, nil
}

// buildHitsRangeMetricMatrix builds a Prometheus matrix response from pre-bucketed
// counts returned by collectRangeMetricHits. Buckets are labelled by their left
// edge on a grid that contains every window edge, so the window (T-window, T] of
// step point T is the sum of all buckets whose label falls in [T-window, T).
// Supports count_over_time/bytes_over_time (sum) and rate/bytes_rate (sum/window_s).
//
// Like Loki, a step whose window holds no log line is absent rather than zero.
// Series with PresentBuckets (byte sums) use them to keep windows that contain
// only empty lines. Per-series prefix sums keep each step O(log buckets), so
// finer buckets do not multiply the work by the window length.
//
// The encoded response is bounded by maxBufferedBackendBodyBytes, like the raw
// evaluator's output; an estimate above it returns an error instead.
func buildHitsRangeMetricMatrix(manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, maxBytes int) ([]byte, error) {
	return buildHitsRangeMetricMatrixFolded(manualFunc, series, start, end, step, window, maxBytes, nil)
}

// buildHitsRangeMetricMatrixFolded is buildHitsRangeMetricMatrix; with fold set
// it folds each series into the vector aggregations around the range metric as
// it is built, so the per-series matrix is never encoded (matrix_fold_sink.go).
func buildHitsRangeMetricMatrixFolded(manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, maxBytes int, fold *matrixFold) ([]byte, error) {
	return buildHitsRangeMetricMatrixStreamed(manualFunc, series, start, end, step, window, maxBytes, fold, nil, nil)
}

// buildHitsRangeMetricMatrixStreamed is buildHitsRangeMetricMatrixFolded; with stream, an answer whose encoding
// passes maxBytes is written to it from that point on and nothing is returned (stream.started). held is the request
// of an answer held whole past maxBytes (heldWholeError), or nil.
func buildHitsRangeMetricMatrixStreamed(manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, maxBytes int, fold *matrixFold, stream *answerStream, held context.Context) ([]byte, error) {
	if end.Before(start) || step <= 0 {
		return marshalManualMetricResponse("matrix", []map[string]interface{}{}), nil
	}
	sink := newMatrixFoldSink(fold) // nil without a fold
	var foldStream *answerStream
	if sink != nil {
		// The folded answer is the groups': it streams, where it may, once they are encoded.
		foldStream, stream = stream, nil
	}
	results, err := hitsRangeMetricSeriesStreamed(manualFunc, series, start, end, step, window, maxBytes, sink, nil, 0, stream, held)
	if err != nil {
		return nil, err
	}
	if sink != nil {
		return sink.finish(fold, maxBytes, foldStream)
	}
	if stream != nil && stream.started {
		return nil, nil
	}
	return marshalManualMetricResponse("matrix", results), nil
}

// hitsRangeMetricSeries evaluates the windows of series at the steps of [start, end]: into sink when there is one
// (nothing is returned then), or as the matrix's series.
func hitsRangeMetricSeries(manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, maxBytes int, sink *matrixFoldSink) ([]map[string]interface{}, error) {
	return hitsRangeMetricSeriesBounded(manualFunc, series, start, end, step, window, maxBytes, sink, nil, 0)
}

// hitsRangeMetricSeriesBounded retains the shared window reducer, optionally
// enforcing a caller's preexisting aggregate output budget and cancellation.
// Existing stats callers retain their previous defaults through the wrapper.
func hitsRangeMetricSeriesBounded(manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, maxBytes int, sink *matrixFoldSink, ctx context.Context, maxPoints int) ([]map[string]interface{}, error) {
	return hitsRangeMetricSeriesStreamed(manualFunc, series, start, end, step, window, maxBytes, sink, ctx, maxPoints, nil, ctx)
}

// hitsMatrixOutput reserves space only for series the builder will keep.
// An active stream writes each series immediately. A fold keeps its own groups.
func hitsMatrixOutput(ctx context.Context, stream *answerStream, sink *matrixFoldSink, maxBytes, series int) (answerBudget, []map[string]interface{}) {
	budget := answerBudget{max: stream.threshold(maxBytes), stream: stream, ctx: ctx}
	if stream != nil && stream.started {
		budget.max = math.MaxInt
		return budget, nil
	}
	if sink != nil {
		return budget, nil
	}
	return budget, make([]map[string]interface{}, 0, series)
}

// hitsRangeMetricSeriesStreamed is hitsRangeMetricSeriesBounded; with stream (and no sink), an answer whose
// encoding passes maxBytes is not refused: the series encoded so far are written to the stream, and every further
// series is written to it as it is encoded (answer_stream.go).
func hitsRangeMetricSeriesStreamed(manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, maxBytes int, sink *matrixFoldSink, ctx context.Context, maxPoints int, stream *answerStream, held context.Context) ([]map[string]interface{}, error) {
	keys := hitsSeriesKeysInOrder(series)
	// The folded rows of a parser's series identity join each group after its series one by one: a mean over the
	// series is NaN when a finite series follows an infinite one, and the folded series are finite.
	keys, foldedKeys := splitFoldedKeys(keys, series)
	w, err := newHitsSeriesWriter(manualFunc, start, end, step, window, maxBytes, sink, ctx, maxPoints, stream, held, len(keys))
	if err != nil {
		return nil, err
	}
	for _, key := range keys {
		if err := w.write(key, series[key]); err != nil {
			return nil, err
		}
	}
	if err := addFoldedSeries(sink, series, foldedKeys, w.startNS, w.endNS, w.stepNS, w.windowNS); err != nil {
		return nil, err
	}
	return w.done()
}

// hitsSeriesWriter evaluates the windows of series at the steps of a range, one series at a time in the answer's
// order: into a sink, or as the matrix's series (kept, or written to the stream once the answer streams).
type hitsSeriesWriter struct {
	manualFunc                       string
	zero, mergedUnwrap               bool
	startNS, endNS, stepNS, windowNS int64
	windowSec                        float64
	step, window                     time.Duration
	expectedBuckets                  int
	maxPoints, totalPoints           int
	sink                             *matrixFoldSink
	folded                           []typedPoint
	ctx                              context.Context
	cancel                           <-chan struct{}
	// budget is the encoded size so far, against maxBytes (a stream is never given with a sink: the folded answer is
	// the groups').
	budget  answerBudget
	stream  *answerStream
	results []map[string]interface{}
}

// newHitsSeriesWriter writes about series series (hitsMatrixOutput reserves room for them where the answer keeps them).
func newHitsSeriesWriter(manualFunc string, start, end time.Time, step, window time.Duration, maxBytes int, sink *matrixFoldSink, ctx context.Context, maxPoints int, stream *answerStream, held context.Context, series int) (*hitsSeriesWriter, error) {
	w := &hitsSeriesWriter{stream: stream, sink: sink, ctx: ctx, maxPoints: maxPoints, step: step, window: window, windowNS: window.Nanoseconds(), windowSec: window.Seconds(),
		startNS: start.UnixNano(), endNS: end.UnixNano(), stepNS: step.Nanoseconds()}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		w.cancel = ctx.Done()
	}
	// rate_counter over one-sample series: the unwrap rate's windows, each 0.
	w.manualFunc, w.zero = hitsWindowFunction(manualFunc)
	w.mergedUnwrap = unwrapBucketAgg(w.manualFunc) != ""
	w.expectedBuckets = min(int(end.Sub(start)/step)+1, 32768) // pre-size cap; appends grow beyond it
	w.budget, w.results = hitsMatrixOutput(held, stream, sink, maxBytes, series)
	return w, nil
}

// write evaluates one series (key, seriesEntry); nothing of seriesEntry is kept after it returns.
func (w *hitsSeriesWriter) write(key string, seriesEntry manualSeriesSamples) error {
	if w.ctx != nil {
		if err := w.ctx.Err(); err != nil {
			return err
		}
	}
	samples := sortedHitsSamples(seriesEntry.Samples)
	prefix := hitsSamplePrefix(samples, w.mergedUnwrap)
	present := seriesEntry.PresentBuckets // ascending; nil without presence data
	counts := seriesEntry.Counts          // ascending; avg, stddev and stdvar over time only
	devs := seriesEntry.Deviations        // ascending; stddev and stdvar over time only

	metric, labelBytes := hitsSeriesMetric(key, seriesEntry)
	w.budget.used += labelBytes
	var points []byte
	// A point needs a bucket in its window, and a bucket is in the window of
	// at most window/step+2 evaluation times, so a series with few buckets
	// (one per stream, thousands of streams before an outer fold) does not
	// reserve the room of every step of the range.
	holders := len(samples)
	if present != nil {
		holders = len(present)
	}
	pointHint := min(w.expectedBuckets, holders*(int(w.window/w.step)+2))
	// The windows move forward with t, so each bound only moves forward:
	// samples[lo:hi] (and counts[cLo:cHi]) are the buckets labelled in
	// [t-window, t), present[pLo] the first present bucket from t-window.
	var sampleWindow, countWindow, devWindow windowCursor
	pLo := 0
	startNS, endNS, stepNS := w.startNS, w.endNS, w.stepNS
	for i, n := int64(0), stepCount(startNS, endNS, stepNS); i < n; i++ {
		if w.cancel != nil {
			// Capture the request channel once: polling every point keeps
			// cancellation responsive without walking a WithValue chain.
			select {
			case <-w.cancel:
				return w.ctx.Err()
			default:
			}
		}
		tNS := startNS + i*stepNS
		windowStartNS := tNS - w.windowNS
		lo, hi := sampleWindow.span(samples, windowStartNS, tNS)
		var sum float64
		if w.mergedUnwrap {
			// Unwrap values are floats: one infinity would turn every later
			// prefix difference into NaN, and large values lose precision to
			// cancellation, so each window is merged on its own.
			cLo, cHi := countWindow.span(counts, windowStartNS, tNS)
			if dLo, dHi := devWindow.span(devs, windowStartNS, tNS); lo < hi {
				sum = mergeUnwrapBuckets(w.manualFunc, samples[lo:hi], counts[cLo:cHi], devs[dLo:dHi])
			}
		} else {
			sum = prefix[hi] - prefix[lo]
		}
		hasLines, nextPresent := hitsWindowHasLines(sum, w.mergedUnwrap, lo, hi, present, pLo, windowStartNS, tNS)
		pLo = nextPresent
		if !hasLines {
			next, more := nextHitsStep(tNS, startNS, endNS, stepNS, samples, lo, hi, present, pLo)
			if !more {
				break
			}
			// next is a step of the range at or after tNS: continue from it.
			i = int64((uint64(next) - uint64(startNS)) / uint64(stepNS))
			continue
		}
		value := sum
		if w.maxPoints > 0 {
			w.totalPoints++
			if w.totalPoints > w.maxPoints {
				return fmt.Errorf("ordered JSON metric output exceeds %d samples", w.maxPoints)
			}
		}
		if w.manualFunc == "rate" || w.manualFunc == "bytes_rate" || w.manualFunc == "unwrap_rate" {
			value = sum / w.windowSec
		}
		if w.zero {
			value = 0
		}
		if w.sink != nil {
			if w.folded == nil {
				// One buffer for every series' points, which the sink copies.
				w.folded = make([]typedPoint, 0, pointHint)
			}
			w.folded = append(w.folded, typedPoint{ts: lokiSampleSeconds(tNS), v: value})
			continue
		}
		var formatted int
		points, formatted = appendHitsPoint(points, pointHint, tNS, value)
		// `[1700000000,"<value>"],`: a timestamp of at most 20 bytes plus punctuation.
		if err := w.budget.add(formatted+26, &w.results); err != nil {
			return err
		}
	}
	if w.sink != nil {
		w.sink.add(seriesEntry.Metric, w.folded)
		w.folded = w.folded[:0]
		return nil
	}
	var err error
	w.results, err = w.stream.keep(w.results, metric, points)
	return err
}

// done is the matrix's series kept (none once the answer streams or goes to a sink).
func (w *hitsSeriesWriter) done() ([]map[string]interface{}, error) {
	if w.ctx != nil {
		if err := w.ctx.Err(); err != nil {
			return nil, err
		}
	}
	return w.results, nil
}

func hitsWindowFunction(function string) (string, bool) {
	if function == rateCounterZeroFunc {
		return "unwrap_rate", true
	}
	return function, false
}

func hitsSamplePrefix(samples []rangeMetricSample, mergedUnwrap bool) []float64 {
	if mergedUnwrap {
		return nil
	}
	prefix := make([]float64, len(samples)+1)
	for i, sample := range samples {
		prefix[i+1] = prefix[i] + sample.value
	}
	return prefix
}

func hitsWindowHasLines(sum float64, mergedUnwrap bool, lo, hi int, present []int64, pLo int, windowStartNS, tNS int64) (bool, int) {
	hasLines := sum != 0 || (mergedUnwrap && lo < hi)
	if present != nil {
		for pLo < len(present) && present[pLo] < windowStartNS {
			pLo++
		}
		hasLines = pLo < len(present) && present[pLo] < tNS
	}
	return hasLines, pLo
}

// sortedHitsSamples returns samples in time order. Coalesced results are shared
// between requests: an unsorted slice is sorted as a copy.
func sortedHitsSamples(samples []rangeMetricSample) []rangeMetricSample {
	less := func(i, j int) bool { return samples[i].ts < samples[j].ts }
	if sort.SliceIsSorted(samples, less) {
		return samples
	}
	samples = append([]rangeMetricSample(nil), samples...)
	sort.Slice(samples, less)
	return samples
}

// hitsSeriesKeysInOrder are the keys of series in Loki's order of the series: by label set, label by label (a set
// that is a prefix of another first), which the order of canonicalLabelsKey's text is not where a label name is a
// prefix of another. Series kept under their written metric (MetricKey: the bucket merge's, without a label map) are
// in the order of that JSON text, which is the label order but for the set without labels; series kept under their
// label-order key (OrderKey) in the order of that key, which is the label order.
func hitsSeriesKeysInOrder(series map[string]manualSeriesSamples) []string {
	for _, entry := range series {
		if entry.MetricKey || entry.OrderKey {
			keys := make([]string, 0, len(series))
			for key := range series {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			return keys
		}
	}
	return seriesKeysInLabelOrder(series, func(s manualSeriesSamples) map[string]string { return s.Metric })
}

// hitsSeriesLabelBytes is what a series' labels add to the encoded response.
// hitsSeriesMetric is the metric a series of the bucket matrix is written with and its encoded size: its labels, or
// for a series kept under its written metric (MetricKey) the key itself.
func hitsSeriesMetric(key string, entry manualSeriesSamples) (any, int) {
	if entry.MetricKey {
		return json.RawMessage(key), len(key)
	}
	if entry.OrderKey {
		metric := labelOrderKeyMetric(key)
		return metric, len(metric)
	}
	return entry.Metric, hitsSeriesLabelBytes(entry.Metric)
}

func hitsSeriesLabelBytes(metric map[string]string) int {
	n := 0
	for k, v := range metric {
		n += len(k) + len(v) + 6
	}
	return n
}

// appendHitsPoint appends the point to a series' values array (opened on the
// first), written as encoding/json writes [][]interface{}{{float64 seconds,
// value text}}, and returns the array and the length of the value text.
func appendHitsPoint(points []byte, pointHint int, tNS int64, value float64) ([]byte, int) {
	if points == nil {
		points = make([]byte, 0, 32*pointHint)
		points = append(points, '[')
	} else {
		points = append(points, ',')
	}
	points = append(points, '[')
	points = appendFixedFloat(points, lokiSampleSeconds(tNS))
	points = append(points, ',', '"')
	mark := len(points)
	points = appendFixedFloat(points, value)
	formatted := len(points) - mark
	return append(points, '"', ']'), formatted
}

// nextHitsStep returns, for a window at tNS whose buckets hold no line, the
// step the loop goes on from (it adds one step): the first evaluation time
// past the next bucket (or present bucket) at or after tNS is the next window
// that can hold one, so a series with few buckets (a stream that lived one
// batch, thousands of them before an outer fold) costs its buckets, not the
// steps of the range. more is false when no later window holds a bucket.
func nextHitsStep(tNS, startNS, endNS, stepNS int64, samples []rangeMetricSample, lo, hi int, present []int64, pLo int) (int64, bool) {
	next := int64(math.MaxInt64)
	switch {
	case present != nil:
		if pLo < len(present) {
			next = present[pLo]
		}
	case lo == hi && hi < len(samples):
		next = samples[hi].ts
	case lo < hi:
		return tNS, true // buckets whose values add up to nothing: the next step
	}
	if next == math.MaxInt64 || next >= endNS {
		return 0, false
	}
	// The step at or before next, on the unsigned distance from the start.
	return int64(uint64(startNS) + (uint64(next)-uint64(startNS))/uint64(stepNS)*uint64(stepNS)), true
}

// windowCursor holds the bounds [lo, hi) of the ascending samples labelled in
// a window [from, to) that only moves forward.
type windowCursor struct{ lo, hi int }

func (c *windowCursor) span(samples []rangeMetricSample, from, to int64) (int, int) {
	for c.lo < len(samples) && samples[c.lo].ts < from {
		c.lo++
	}
	for c.hi = max(c.hi, c.lo); c.hi < len(samples) && samples[c.hi].ts < to; c.hi++ {
	}
	return c.lo, c.hi
}

func buildManualRangeMetricVector(functionName string, quantile float64, series map[string]manualSeriesSamples, evalTime time.Time, window time.Duration) []byte {
	result, _ := buildManualRangeMetricVectorContext(context.Background(), functionName, quantile, series, evalTime, window)
	return result
}

func buildManualRangeMetricVectorContext(ctx context.Context, functionName string, quantile float64, series map[string]manualSeriesSamples, evalTime time.Time, window time.Duration, maxSeries ...int) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(maxSeries) > 0 && maxSeries[0] > 0 && len(series) > maxSeries[0] {
		return nil, newSeriesLimitError(ctx, maxSeries[0])
	}
	keys := make([]string, 0, len(series))
	for key := range series {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	metric := func(key string) map[string]string { return series[key].Metric }
	value := func(key string, windowStart, windowEnd int64) (float64, bool) {
		return aggregateManualWindow(functionName, quantile, series[key].Samples, windowStart, windowEnd, window.Seconds())
	}
	return encodeWindowVector(ctx, keys, metric, value, evalTime, window)
}

// encodeWindowVector is encodeWindowMatrix for an instant query: one window
// (evalTime-window, evalTime].
func encodeWindowVector(ctx context.Context, keys []string, metric func(key string) map[string]string, value func(key string, windowStart, windowEnd int64) (float64, bool), evalTime time.Time, window time.Duration) ([]byte, error) {
	if outer := quantileOuterFrom(ctx); outer != nil {
		var err error
		if keys, metric, value, err = outer.fold(ctx, keys, metric, value); err != nil {
			return nil, err
		}
	}
	ctx = binaryEvaluationContext(ctx)
	windowStart := evalTime.Add(-window).UnixNano()
	windowEnd := evalTime.UnixNano()
	results := make(map[string]*binaryMatchedSeries)

	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		v, ok := value(key, windowStart, windowEnd)
		if !ok {
			continue
		}
		if err := checkBinaryOutputSample(ctx); err != nil {
			return nil, err
		}
		labels := metric(key)
		if err := checkBinaryOutputLabels(ctx, labels); err != nil {
			return nil, err
		}
		results[key] = &binaryMatchedSeries{labels: labels, points: []metricPoint{{ts: lokiSampleSeconds(evalTime.UnixNano()), v: v}}}
	}

	return encodeBinarySeriesContext(ctx, results, "vector", executionLimitsFrom(ctx).BufferedBackendBodyBytes)
}

func marshalManualMetricResponse(resultType string, result []map[string]interface{}) []byte {
	if result == nil {
		result = []map[string]interface{}{}
	}
	if payload, ok := appendManualMetricResponse(nil, resultType, result); ok {
		return payload
	}
	payload, _ := json.Marshal(map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": resultType,
			"result":     result,
		},
	})
	return payload
}

// appendManualMetricResponse writes the response marshalManualMetricResponse
// marshals, byte for byte as encoding/json writes it (map keys sorted, the
// float and string forms of encoding/json), without its reflection: a 6h
// matrix of a few dozen series is tens of thousands of points, which
// encoding/json spent most of a cached answer's time on. It reports false for
// a value it does not write the same way (a type other than the ones the
// metric builders use, a float encoding/json writes with an exponent, a
// string that needs escaping), and the caller marshals instead.
func appendManualMetricResponse(dst []byte, resultType string, result []map[string]interface{}) ([]byte, bool) {
	var ok bool
	if dst == nil {
		size := 64
		for _, item := range result {
			points, _ := item["values"].([][]interface{})
			raw, _ := item["values"].(json.RawMessage)
			size += 64 + 24*len(points) + len(raw)
		}
		dst = make([]byte, 0, size)
	}
	dst = append(dst, `{"data":{"result":[`...)
	for i, item := range result {
		if i > 0 {
			dst = append(dst, ',')
		}
		if dst, ok = appendManualJSONValue(dst, item); !ok {
			return nil, false
		}
	}
	dst = append(dst, `],"resultType":`...)
	if dst, ok = appendManualJSONValue(dst, resultType); !ok {
		return nil, false
	}
	return append(dst, `},"status":"success"}`...), true
}

func appendManualJSONValue(dst []byte, value interface{}) ([]byte, bool) {
	switch v := value.(type) {
	case string:
		return appendManualJSONString(dst, v)
	case float64:
		return appendManualJSONFloat(dst, v)
	case map[string]string:
		if v == nil {
			return append(dst, "null"...), true
		}
		return appendManualJSONObject(dst, sortedMapKeys(v), func(dst []byte, k string) ([]byte, bool) { return appendManualJSONString(dst, v[k]) })
	case map[string]interface{}:
		if v == nil {
			return append(dst, "null"...), true
		}
		return appendManualJSONObject(dst, sortedMapKeys(v), func(dst []byte, k string) ([]byte, bool) { return appendManualJSONValue(dst, v[k]) })
	case []interface{}:
		return appendManualJSONArray(dst, v)
	case [][]interface{}:
		return appendManualJSONArrays(dst, v)
	case json.RawMessage:
		// Compact JSON its builder wrote as encoding/json would.
		return append(dst, v...), true
	}
	return nil, false
}

// appendManualJSONString writes a string that needs no escaping, as
// encoding/json writes it.
func appendManualJSONString(dst []byte, v string) ([]byte, bool) {
	for i := 0; i < len(v); i++ {
		if c := v[i]; c < 0x20 || c > 0x7e || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			return nil, false
		}
	}
	return append(append(append(dst, '"'), v...), '"'), true
}

// appendManualJSONFloat writes a float encoding/json writes without an
// exponent, in its form.
func appendManualJSONFloat(dst []byte, v float64) ([]byte, bool) {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return nil, false
	}
	if abs := math.Abs(v); abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		return nil, false
	}
	return appendFixedFloat(dst, v), true
}

// smallFixedInteger reports when integer formatting retains the shortest
// fixed-point spelling. Larger integers can round-trip with different last
// digits, and converting negative zero to int64 would lose its sign.
func smallFixedInteger(v float64) bool {
	return math.Abs(v) < 1<<53 && v == math.Trunc(v) && (v != 0 || !math.Signbit(v))
}

func appendFixedFloat(dst []byte, v float64) []byte {
	if smallFixedInteger(v) {
		return strconv.AppendInt(dst, int64(v), 10)
	}
	return strconv.AppendFloat(dst, v, 'f', -1, 64)
}

// appendManualJSONObject writes an object of keys in order, each value
// written by value.
func appendManualJSONObject(dst []byte, keys []string, value func([]byte, string) ([]byte, bool)) ([]byte, bool) {
	ok := true
	dst = append(dst, '{')
	for i, k := range keys {
		if i > 0 {
			dst = append(dst, ',')
		}
		if dst, ok = appendManualJSONString(dst, k); ok {
			dst, ok = value(append(dst, ':'), k)
		}
		if !ok {
			return nil, false
		}
	}
	return append(dst, '}'), true
}

func sortedMapKeys[V any](m map[string]V) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// appendManualJSONArrays writes the points of a matrix series.
func appendManualJSONArrays(dst []byte, v [][]interface{}) ([]byte, bool) {
	if v == nil {
		return append(dst, "null"...), true
	}
	ok := true
	dst = append(dst, '[')
	for i, elem := range v {
		if i > 0 {
			dst = append(dst, ',')
		}
		if dst, ok = appendManualJSONArray(dst, elem); !ok {
			return nil, false
		}
	}
	return append(dst, ']'), true
}

// appendManualJSONArray is appendManualJSONValue for a []interface{}, taken
// without boxing it (a point of a matrix).
func appendManualJSONArray(dst []byte, v []interface{}) ([]byte, bool) {
	if v == nil {
		return append(dst, "null"...), true
	}
	ok := true
	dst = append(dst, '[')
	for i, elem := range v {
		if i > 0 {
			dst = append(dst, ',')
		}
		if dst, ok = appendManualJSONValue(dst, elem); !ok {
			return nil, false
		}
	}
	return append(dst, ']'), true
}

func manualWindowValues(samples []rangeMetricSample, windowStart, windowEnd int64, excludeStart bool) []float64 {
	values := make([]float64, 0, len(samples))
	for _, sample := range samples {
		if sample.ts < windowStart || sample.ts > windowEnd || (excludeStart && sample.ts == windowStart) {
			continue
		}
		values = append(values, sample.value)
	}
	return values
}

// lokiMean is avg_over_time as Loki computes it: a running mean over the window's samples in time order (mean +=
// v/n - mean/n), where an infinite mean stays until a value of the other sign's infinity or NaN. Its digits differ
// from sum/count in the last places (registry semantics/avg-over-time-loki-mean); it has no multiply, so
// no platform fuses it differently.
type lokiMean struct{ mean, count float64 }

func (m *lokiMean) add(v float64) {
	m.count++
	if math.IsInf(m.mean, 0) {
		if math.IsInf(v, 0) && (m.mean > 0) == (v > 0) {
			return
		}
		if !math.IsInf(v, 0) && !math.IsNaN(v) {
			return
		}
	}
	m.mean += v/m.count - m.mean/m.count
}

// lokiMinMax folds v into a running minimum and maximum as Loki's minOverTime
// and maxOverTime do: a NaN is replaced by the next sample, and never replaces
// one.
func lokiMinMax(minVal, maxVal, v float64) (float64, float64) {
	if v < minVal || math.IsNaN(minVal) {
		minVal = v
	}
	if v > maxVal || math.IsNaN(maxVal) {
		maxVal = v
	}
	return minVal, maxVal
}

func aggregateManualWindow(functionName string, quantile float64, samples []rangeMetricSample, windowStart, windowEnd int64, windowSeconds float64) (float64, bool) {
	// Slice-dependent functions: build filtered slice, then aggregate.
	switch functionName {
	case "quantile", "stddev", "stdvar", "rate_counter":
		// Loki quantile range vectors exclude the lower boundary and include the end.
		values := manualWindowValues(samples, windowStart, windowEnd, true)
		if len(values) == 0 {
			return 0, false
		}
		switch functionName {
		case "quantile":
			return quantileFloat64(values, quantile), true
		case "stddev":
			return stddevFloat64(values), true
		case "stdvar":
			v := stddevFloat64(values)
			return v * v, true
		case "rate_counter":
			if windowSeconds <= 0 {
				return 0, false
			}
			if len(values) == 1 {
				return 0, true
			}
			return rateCounterWindow(values, windowSeconds), true
		}
	}

	// Inline accumulator path — no heap allocation for common aggregations.
	var (
		count    int
		sum      float64
		minVal   float64
		maxVal   float64
		firstVal float64
		lastVal  float64
		hasFirst bool
		mean     lokiMean
	)
	// A LogQL range vector is (start, end] for EVERY function: Loki skips
	// `sample.Timestamp <= start`, for unwrapped ranges too (registry
	// semantics/stddev-stdvar-over-time-range-window).
	const excludeStart = true
	for _, sample := range samples {
		if sample.ts < windowStart || sample.ts > windowEnd || (excludeStart && sample.ts == windowStart) {
			continue
		}
		v := sample.value
		count++
		sum += v
		if functionName == "avg" {
			mean.add(v)
		}
		if !hasFirst {
			firstVal = v
			minVal = v
			maxVal = v
			hasFirst = true
		} else {
			minVal, maxVal = lokiMinMax(minVal, maxVal, v)
		}
		lastVal = v
	}

	if count == 0 {
		return 0, false
	}

	switch functionName {
	case "count_over_time":
		return float64(count), true
	case "rate":
		if windowSeconds <= 0 {
			return 0, false
		}
		return float64(count) / windowSeconds, true
	case "bytes_over_time", "sum":
		return sum, true
	case "bytes_rate", "unwrap_rate":
		if windowSeconds <= 0 {
			return 0, false
		}
		return sum / windowSeconds, true
	case "avg":
		return mean.mean, true
	case "min":
		return minVal, true
	case "max":
		return maxVal, true
	case "first":
		return firstVal, true
	case "last":
		return lastVal, true
	default:
		return 0, false
	}
}

func sumFloat64(values []float64) float64 {
	var out float64
	for _, value := range values {
		out += value
	}
	return out
}

func stddevFloat64(values []float64) float64 {
	mean := sumFloat64(values) / float64(len(values))
	var variance float64
	for _, value := range values {
		diff := value - mean
		variance += diff * diff
	}
	variance /= float64(len(values))
	return math.Sqrt(variance)
}

func quantileFloat64(values []float64, phi float64) float64 {
	if phi < 0 {
		return math.Inf(-1)
	}
	if phi > 1 {
		return math.Inf(1)
	}
	ordered := append([]float64(nil), values...)
	sort.Float64s(ordered)
	if len(ordered) == 1 {
		return ordered[0]
	}
	rank := phi * float64(len(ordered)-1)
	lower := int(math.Floor(rank))
	upper := int(math.Ceil(rank))
	if lower == upper {
		return ordered[lower]
	}
	weight := rank - float64(lower)
	return ordered[lower]*(1-weight) + ordered[upper]*weight
}

func rateCounterWindow(values []float64, windowSeconds float64) float64 {
	var increase float64
	prev := values[0]
	for _, current := range values[1:] {
		if current >= prev {
			increase += current - prev
		} else {
			increase += current
		}
		prev = current
	}
	return increase / windowSeconds
}

// foldedSumKey marks a manual range metric whose series are added up (or
// otherwise folded) by the aggregation around it after the evaluator: Loki
// counts max_query_series on that answer, not on the series the range
// aggregation yields.
type foldedSumKey struct{}

// manualSeriesLimit is the series bound of a manual range metric's own answer,
// in the raw collector and in the builders; none when foldUngroupedSum adds the
// series up afterwards (the raw-row budget still bounds the memory).
func (p *Proxy) manualSeriesLimit(ctx context.Context) int {
	if folded, _ := ctx.Value(foldedSumKey{}).(bool); folded || outerSeriesFolded(ctx) {
		return 0
	}
	return p.resolvedMaxStatsQuerySeries(ctx)
}

// foldUngroupedSum runs a manual range metric evaluator and, for an ungrouped
// `sum(...)` over a function whose series do not add up before the window
// (isSumAllLogRange), sums the series it returns per step: Loki's vector
// aggregation folds every series of its input into one.
func foldUngroupedSum(w http.ResponseWriter, r *http.Request, query string, serve func(http.ResponseWriter, *http.Request) bool) bool {
	if _, ok := ungroupedSumRange(query); !ok || isSumAllLogRange(query) {
		return serve(w, r)
	}
	buf := &bufferedResponseWriter{}
	if !serve(buf, r.WithContext(context.WithValue(r.Context(), foldedSumKey{}, true))) {
		return false
	}
	body := buf.body
	if buf.code == 0 || buf.code == http.StatusOK {
		body = applyWithoutGrouping(body, []string{withoutAllLabels}, "sum", false)
	}
	copyHeaders(w.Header(), buf.Header())
	if buf.code != 0 {
		w.WriteHeader(buf.code)
	}
	_, _ = w.Write(body) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the evaluator's own JSON, Content-Type copied above
	return true
}

// parseStatsCompatSpec reads the first stats pipe of a translated query (translator.StatsShape), for the paths
// that still rewrite the query as text before reading it.
func parseStatsCompatSpec(logsqlQuery string) (statsCompatSpec, bool) {
	stats, _ := translator.StatsShape(logsqlQuery)
	return statsSpecOf(stats)
}

// statsSpecOf is the shape of a decoded stats query as the stats handlers read it; ok is false when the query has
// no stats pipe to read.
func statsSpecOf(stats physical.VLStats) (statsCompatSpec, bool) {
	if !stats.Shaped {
		return statsCompatSpec{}, false
	}
	return statsCompatSpec{BaseQuery: stats.Base, GroupBy: stats.By, ByExplicit: stats.ByExplicit, Func: stats.Func, Field: stats.Field,
		Gate: stats.Gate, UnwrapField: stats.UnwrapField}, true
}

// statsQueryOf is a translated query as the stats handlers take it (translator.DecodeStats).
func statsQueryOf(logsqlQuery string) physical.VLStats {
	stats, _ := translator.DecodeStats(logsqlQuery)
	return stats
}

// hidesMetricRowLevel reports a range-metric row whose stored level is no
// series label: a key of its line that no stage exposes (hidesStoredLevelOf),
// on a row with no stream level that stores no field beside its line
// (storesFieldsBesideLine).
func (e *lineFieldExposure) hidesMetricRowLevel(v *fj.Value, levelStr, streamStr string) bool {
	msg := v.GetStringBytes("_msg")
	if e == nil || levelStr == "" || !e.hidesStoredLevelOf(msg) {
		return false
	}
	stream := parseStreamLabels(streamStr)
	_, streamLevel := stream["level"]
	return !streamLevel && !e.storesFieldsBesideLine(msg, fjFieldNames(v), stream)
}
