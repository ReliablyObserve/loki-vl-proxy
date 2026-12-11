package proxy

import (
	"context"
	"errors"
	"math"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	fj "github.com/valyala/fastjson"
)

// Unwrapped range functions read from VictoriaLogs stats. A step's sample is a function of the window
// (t-range, t] (LogQL docs, "Range Vector aggregation"); for a range up to the step VictoriaLogs' own step buckets
// hold it, and a longer range is merged from buckets of gcd(step, range) that each keep a partial aggregate:
//
//   - sum and the rate of an unwrapped label: the sum of the bucket (the rate divides the window's sum by its
//     seconds);
//   - max and min: the extreme of the bucket;
//   - avg: the sum and the sample count of the bucket;
//   - stddev and stdvar: the mean, the sample count and the population standard deviation of the bucket, combined
//     through their squared deviations;
//   - first and last: the value of the earliest or the latest row of the bucket.
//
// The raw evaluators read rows whole and convert the value themselves, so they take the query without the gate.

// withoutUnwrapGate is spec with the unwrap gate taken off its base query: the query the raw evaluators read.
func withoutUnwrapGate(spec statsCompatSpec) statsCompatSpec {
	spec.BaseQuery = spec.ungated()
	spec.Gate, spec.UnwrapField = "", ""
	return spec
}

// unwrapManualSpecs splits spec for the evaluator of manualFunc: the stats spec and the stats function that reads
// a bucket's partial aggregate (unwrapBucketAgg) when the function merges from buckets and the query holds the
// gate, and the spec the raw evaluator reads. A function that does not merge from buckets reads raw rows only.
func unwrapManualSpecs(spec statsCompatSpec, manualFunc string) (stats, raw statsCompatSpec, statsAggFunc string) {
	raw = withoutUnwrapGate(spec)
	if !spec.gated() {
		return raw, raw, ""
	}
	if agg := unwrapBucketAggOf(manualFunc, unwrapGateKeepsText(spec.Gate, spec.UnwrapField)); agg != "" {
		return spec, raw, agg
	}
	return raw, raw, ""
}

// unwrapGateKeepsText reports a gate that keeps the value's text (unwrapNumberText) beside the value it converts:
// the gate of an unwrap without a conversion, whose text Loki parses as a number (strconv.ParseFloat). The plan's
// route says the same (lower.MetricRoute ExtremeText).
func unwrapGateKeepsText(gate, field string) bool {
	return gate != "" && gate == translate.UnwrapGateFor(field, "")
}

// The stats a bucket keeps for the functions that merge from buckets. The value is the gate's converted field.
const (
	// avgBucketSum is the sum and the sample count of a bucket: avg over time divides the window's sum by its count.
	avgBucketSum = "sum(" + translate.UnwrapValueAlias + ") as __lvp_sum, count() as __sample_count"
	// deviationBucketName names the population standard deviation of a bucket.
	deviationBucketName = "__lvp_sd"
	// deviationMeanName names the mean of a bucket.
	deviationMeanName = "__lvp_avg"
	// deviationBucketStats is the mean, the sample count and the population standard deviation of a bucket.
	deviationBucketStats = "avg(" + translate.UnwrapValueAlias + ") as " + deviationMeanName + ", count() as __sample_count, stddev(" + translate.UnwrapValueAlias + ") as " + deviationBucketName
	// rowBucketInner names the row a first or last bucket picks (VictoriaLogs' row_min and row_max answer the row
	// as a JSON object of the fields asked for).
	rowBucketInner = "__lvp_inner"
	// firstBucketStats and lastBucketStats pick the earliest and the latest row of a bucket.
	firstBucketStats = "row_min(_time, " + translate.UnwrapValueAlias + ") as " + rowBucketInner
	lastBucketStats  = "row_max(_time, " + translate.UnwrapValueAlias + ") as " + rowBucketInner
	// rowBucketUnpack reads the value out of the picked row, and rowBucketValue takes it again per group: the
	// groups of a bucket hold one row each.
	rowBucketUnpack = rowBucketFields + translate.UnwrapValueAlias + ") | math " + translate.UnwrapValueAlias + " as " + rowBucketInner
	// rowBucketFields opens the unpack of the picked row's fields, closed by the field list.
	rowBucketFields = "| unpack_json from " + rowBucketInner + " fields ("
	rowBucketValue  = "max(" + rowBucketInner + ") as c"
	// unwrapNumberText is the gate's copy of the value's text, normalized before VictoriaLogs converts it
	// (translate.UnwrapGateFor).
	unwrapNumberText = "__lvp_n"
	// minBucketStats and maxBucketStats pick the row of a bucket's least and greatest value, with the text the gate
	// kept of it; extremeBucketUnpack and extremeBucketValue read that text again per group. VictoriaLogs' math
	// parse of a value of 17 significant digits can land one ulp off (0.42857142857142855 reads as
	// 0.4285714285714286 on v1.49 and v1.54), so its min() and max() of the converted value answered other last
	// digits than Loki, which parses the text with strconv.ParseFloat; the proxy parses the picked text the same
	// way (semantics/min-max-over-time-loki-digits). Two values that VictoriaLogs' parse cannot tell apart are one
	// value to the pick: either text may be read.
	minBucketStats      = "row_min(" + translate.UnwrapValueAlias + ", " + unwrapNumberText + ") as " + rowBucketInner
	maxBucketStats      = "row_max(" + translate.UnwrapValueAlias + ", " + unwrapNumberText + ") as " + rowBucketInner
	extremeBucketUnpack = rowBucketFields + unwrapNumberText + ")"
	extremeBucketValue  = "max(" + unwrapNumberText + ") as c"
	// firstTextBucketStats and lastTextBucketStats pick the earliest and the latest row of a bucket with the text the
	// gate kept of its value, read like min's and max's (extremeBucketUnpack): first and last over time of an
	// unwrapped label without a conversion read the text as Loki parses it, not VictoriaLogs' converted value.
	firstTextBucketStats = "row_min(_time, " + unwrapNumberText + ") as " + rowBucketInner
	lastTextBucketStats  = "row_max(_time, " + unwrapNumberText + ") as " + rowBucketInner
)

// rowBucketPick is what follows statsAggFunc in a bucket query: for first and last, the pick of the row's value
// grouped like the stats (by is the stats pipe up to its function, " | stats by (...) "); for min, max, first and
// last over a gate that keeps the text, the pick of the row's text; nothing otherwise.
func rowBucketPick(statsAggFunc, by string) string {
	switch statsAggFunc {
	case firstBucketStats, lastBucketStats:
		return " " + rowBucketUnpack + by + rowBucketValue
	case minBucketStats, maxBucketStats, firstTextBucketStats, lastTextBucketStats:
		return " " + extremeBucketUnpack + by + extremeBucketValue
	}
	return ""
}

// extremePickReadKey marks a read whose stats pick the extreme's text (rowBucketPick of minBucketStats or
// maxBucketStats): its detected_level presence witness rides every stats pipe of the pick (pruneLevelChain), so the
// read keeps the narrowed chain the min() and max() read it replaced did.
type extremePickReadKey struct{}

// withExtremePickRead is ctx marked for a read of statsAggFunc when that is the text pick of min or max.
func withExtremePickRead(ctx context.Context, statsAggFunc string) context.Context {
	if statsAggFunc != minBucketStats && statsAggFunc != maxBucketStats {
		return ctx
	}
	return context.WithValue(ctx, extremePickReadKey{}, true)
}

func extremePickRead(ctx context.Context) bool {
	on, _ := ctx.Value(extremePickReadKey{}).(bool)
	return on
}

// textPickReadKey marks a stats read whose answer values are the text of a picked value (unwrapTextQuery).
type textPickReadKey struct{}

// withTextPickRead is ctx marked for a stats read that answers the picked values' text, and for the extreme pick of
// bucket (withExtremePickRead).
func withTextPickRead(ctx context.Context, bucket string) context.Context {
	return withExtremePickRead(context.WithValue(ctx, textPickReadKey{}, true), bucket)
}

// respellTextPickValues is body, a stats_query or stats_query_range answer, with every value written as Loki writes
// the number it parses from the text, when ctx reads picked values' text (withTextPickRead); body otherwise.
func respellTextPickValues(ctx context.Context, body []byte) []byte {
	if on, _ := ctx.Value(textPickReadKey{}).(bool); !on {
		return body
	}
	return respellStatsValues(body)
}

// respellStatsValues writes every value of a stats answer (data.result[].value and .values) that holds the text of a
// number as Loki writes that number: parsed with strconv.ParseFloat, 0 added (Loki reads an unwrapped "-0" as +0),
// and written with strconv.FormatFloat(v, 'f', -1, 64), which writes +Inf, -Inf and NaN as Loki does. The text a
// line holds may be spelled otherwise (5.0, 1e3, +5, .5, 0x1p-2, INF); VictoriaLogs' math wrote it this way. A text
// that is no number stays as it is. body is returned as it is when no value changes or it does not parse.
func respellStatsValues(body []byte) []byte {
	var parser fj.Parser
	v, err := parser.ParseBytes(body)
	if err != nil {
		return body
	}
	var arena fj.Arena
	changed := false
	respell := func(point *fj.Value) {
		pair, err := point.Array()
		if err != nil || len(pair) != 2 {
			return
		}
		text := pair[1].GetStringBytes()
		if text == nil {
			return
		}
		f, err := strconv.ParseFloat(string(text), 64)
		if err != nil && !errors.Is(err, strconv.ErrRange) {
			return
		}
		if spelled := strconv.FormatFloat(f+0, 'f', -1, 64); spelled != string(text) {
			point.SetArrayItem(1, arena.NewString(spelled))
			changed = true
		}
	}
	for _, item := range v.GetArray("data", "result") {
		if point := item.Get("value"); point != nil {
			respell(point)
		}
		for _, point := range item.GetArray("values") {
			respell(point)
		}
	}
	if !changed {
		return body
	}
	return v.MarshalTo(nil)
}

// extremeBucketNumber is statsAggFunc with the text pick of min and max as the min() or max() of the converted
// value: the stats a read that folds the series computes in VictoriaLogs (series_fold_read.go), whose values the
// fold aggregates there.
func extremeBucketNumber(statsAggFunc string) string {
	switch statsAggFunc {
	case minBucketStats:
		return unwrapBucketAgg("min")
	case maxBucketStats:
		return unwrapBucketAgg("max")
	}
	return statsAggFunc
}

// pipesText is the text of pipes after a query: each written with a space before it.
func pipesText(pipes ...logsql.Pipe) string {
	var b strings.Builder
	for _, p := range pipes {
		b.WriteByte(' ')
		b.WriteString(p.String())
	}
	return b.String()
}

// groupKeys are the stats groups of the fields by.
func groupKeys(by []string) []logsql.GroupKey {
	keys := make([]logsql.GroupKey, len(by))
	for i, f := range by {
		keys[i] = logsql.GroupKey{Field: f}
	}
	return keys
}

// oneStats is the stats pipe of one function grouped by keys, named alias ("" keeps the function's own name).
func oneStats(keys []logsql.GroupKey, fn logsql.StatsFunc, alias string) logsql.PipeStats {
	return logsql.PipeStats{By: keys, Funcs: []logsql.StatsFuncAlias{{Func: fn, Alias: alias}}}
}

// pickedText keeps the rows whose pick holds a text: stats that group by nothing answer one row over no rows, with
// nothing picked, and the stats after them would count it (withEmptyInputGuard), where Loki answers no sample.
var pickedText = logsql.PipeFilter{Expr: logsql.FieldFilter{Field: unwrapNumberText, Op: logsql.FieldOpAny}}

// rowTextPick are the stats grouped by keys that keep, per group, the row row picks (row_min or row_max by the value
// or by _time) with its value and its text, the unpack of both, and the rows that picked one.
func rowTextPick(keys []logsql.GroupKey, row logsql.StatsFunc) []logsql.Pipe {
	v, n := translate.UnwrapValueAlias, unwrapNumberText
	return []logsql.Pipe{oneStats(keys, row, rowBucketInner), logsql.PipeUnpackJSON{From: rowBucketInner, Fields: []string{v, n}}, pickedText}
}

// rowPickOf is the row function of a range function (min, max, first, last over time) that keeps its row with the
// value and the text, and the stats function the lowering writes for it.
func rowPickOf(fn string) (pick, lowered logsql.StatsFunc, ok bool) {
	v, n := translate.UnwrapValueAlias, unwrapNumberText
	fields := []string{v, n}
	switch fn {
	case "min":
		return logsql.RowMin{By: v, Fields: fields}, logsql.Min{Field: v}, true
	case "max":
		return logsql.RowMax{By: v, Fields: fields}, logsql.Max{Field: v}, true
	case "first":
		return logsql.RowMin{By: "_time", Fields: fields}, logsql.RowMin{By: "_time", Fields: []string{v}}, true
	case "last":
		return logsql.RowMax{By: "_time", Fields: fields}, logsql.RowMax{By: "_time", Fields: []string{v}}, true
	}
	return nil, nil, false
}

// rowFuncOf is the range function a decoded stats function stands for: row_min and row_max by _time are first and
// last over time.
func rowFuncOf(spec statsCompatSpec) string {
	switch spec.Func {
	case "row_min":
		return "first"
	case "row_max":
		return "last"
	}
	return spec.Func
}

// unwrapTextPickOff reads VictoriaLogs' converted value of first and last over time on every route, and of min and
// max off the bucket route, as before the text pick (tests compare the two).
var unwrapTextPickOff bool

// unwrapTextQuery is the stats of a query (base, then stats, the text after the decoded base) of min, max, first or
// last over time of an unwrapped label whose gate keeps the value's text, written as the pick of the row's text, and
// the bucket stats a read that picked min's or max's text with one stats pipe holds (minBucketStats or
// maxBucketStats, for withExtremePickRead; "" otherwise); ok is false for any other query, which keeps its text. The
// stats a range up to the step or an instant query sends are, as the lowering writes them (lower/unwrap.go):
//
//   - min or max over time: the function of the value per group (`min(__lvp_v)`); now the row of each group's
//     extreme with its text, and the text per group, as the bucket route reads a bucket (minBucketStats);
//   - first or last over time: the earliest (latest) row per group, its value unpacked and read again, and that
//     value per group; now the row with its text, and the text per group;
//   - either of them per series, read again as a number and aggregated by a min or max over the series; now the row
//     of each series with its value and text, the row of the outer extreme of those values, and its text.
//
// VictoriaLogs' value reads the text through its math parse, one unit in the last place off on some values of 17
// significant digits, and a math pipe after the stats parses it again; Loki parses the text (lower.MetricRoute
// ExtremeText). The proxy writes the text again as Loki writes the value it parses (respellStatsValues). Two values
// VictoriaLogs' parse cannot tell apart are one value to an extreme's pick, as on the bucket route. The texts are
// compared with the ones built here from the decoded stats, so a query the lowering wrote otherwise keeps its text.
func unwrapTextQuery(base, stats string, spec statsCompatSpec) (string, string, bool) {
	if unwrapTextPickOff {
		return "", "", false
	}
	fn := rowFuncOf(spec)
	pick, lowered, ok := rowPickOf(fn)
	if !ok {
		return "", "", false
	}
	v, inner := translate.UnwrapValueAlias, rowBucketInner
	keys := groupKeys(spec.GroupBy)
	textValue := oneStats(keys, logsql.Max{Field: unwrapNumberText}, "c")
	row := fn == "first" || fn == "last"
	// A group's value as the lowering reads it: the function's (min, max), or the row's value read again.
	var groups []logsql.Pipe
	if row {
		groups = []logsql.Pipe{oneStats(keys, lowered, inner), logsql.PipeUnpackJSON{From: inner, Fields: []string{v}}, logsql.PipeMath{Expr: v, Alias: inner}}
	}
	if !row && stats == pipesText(oneStats(keys, lowered, "")) || row && stats == pipesText(append(groups, oneStats(keys, logsql.Max{Field: inner}, ""))...) {
		if !unwrapGateKeepsText(spec.Gate, spec.UnwrapField) {
			return "", "", false
		}
		bucket := ""
		if !row {
			// The one stats pipe becomes two: the read that prunes the level chain keeps its witness in both.
			bucket = unwrapBucketAggOf(fn, true)
		}
		return base + pipesText(append(rowTextPick(keys, pick), textValue)...), bucket, true
	}
	// A min or max over the series: the series' values read again as numbers, then the outer stats.
	if !row {
		groups = []logsql.Pipe{oneStats(keys, lowered, inner)}
	}
	series := pipesText(append(groups, logsql.PipeMath{Expr: inner, Alias: inner})...)
	if len(stats) <= len(series) || stats[:len(series)] != series {
		return "", "", false
	}
	outerSpec, ok := statsSpecOf(statsQueryOf("*" + stats[len(series):]))
	if !ok || outerSpec.Field != inner || outerSpec.ByExplicit && len(outerSpec.GroupBy) == 0 {
		return "", "", false
	}
	outerKeys := groupKeys(outerSpec.GroupBy)
	var outer, outerLowered logsql.StatsFunc
	switch outerSpec.Func {
	case "min":
		outer, outerLowered = logsql.RowMin{By: v, Fields: []string{unwrapNumberText}}, logsql.Min{Field: inner}
	case "max":
		outer, outerLowered = logsql.RowMax{By: v, Fields: []string{unwrapNumberText}}, logsql.Max{Field: inner}
	default:
		return "", "", false
	}
	if series+pipesText(oneStats(outerKeys, outerLowered, "")) != stats {
		return "", "", false
	}
	// The series' identity pipes follow the gate, so the decoded base does not end with it.
	if !plainUnwrapGateIn(base) {
		return "", "", false
	}
	pipes := append(rowTextPick(keys, pick),
		oneStats(outerKeys, outer, inner), logsql.PipeUnpackJSON{From: inner, Fields: []string{unwrapNumberText}}, pickedText,
		oneStats(outerKeys, logsql.Max{Field: unwrapNumberText}, "c"))
	return base + pipesText(pipes...), "", true
}

// plainUnwrapGateIn reports a query holding the gate of an unwrap without a conversion (unwrapGateKeepsText).
func plainUnwrapGateIn(query string) bool {
	for _, m := range unwrapGateFieldRE.FindAllStringSubmatchIndex(query, -1) {
		if name, err := strconv.Unquote(query[m[2]:m[3]]); err == nil && strings.HasPrefix(query[m[0]:], translate.UnwrapGateFor(name, "")) {
			return true
		}
	}
	return false
}

// unwrapConvKeepsText reports an unwrap conversion whose gate keeps the value's text (unwrapGateKeepsText).
func unwrapConvKeepsText(conv string) bool { return conv == "" }

// unwrapBucketAggOf is unwrapBucketAgg for a gate that keeps the value's text (keepsText, unwrapGateKeepsText): min
// and max pick the row of the bucket's extreme, first and last its earliest and latest row, and read its text.
func unwrapBucketAggOf(manualFunc string, keepsText bool) string {
	if keepsText {
		switch manualFunc {
		case "min":
			return minBucketStats
		case "max":
			return maxBucketStats
		case "first":
			if !unwrapTextPickOff {
				return firstTextBucketStats
			}
		case "last":
			if !unwrapTextPickOff {
				return lastTextBucketStats
			}
		}
	}
	return unwrapBucketAgg(manualFunc)
}

// unwrapBucketAgg is the stats function of a bucket for the window evaluator's function manualFunc, "" for one
// that does not merge from buckets.
func unwrapBucketAgg(manualFunc string) string {
	switch manualFunc {
	case "sum", "max", "min":
		return manualFunc + "(" + translate.UnwrapValueAlias + ") as c"
	case "avg":
		return avgBucketSum
	case "stddev", "stdvar":
		return deviationBucketStats
	case "first":
		return firstBucketStats
	case "last":
		return lastBucketStats
	case "unwrap_rate":
		return "sum(" + translate.UnwrapValueAlias + ") as c, count() as __sample_count"
	}
	return ""
}

// oneSampleBuckets reports whether every bucket holds one sample (counts beside buckets, bucket for bucket).
func oneSampleBuckets(buckets, counts []rangeMetricSample) bool {
	if len(counts) != len(buckets) {
		return false
	}
	for i, c := range counts {
		if c.value != 1 || c.ts != buckets[i].ts {
			return false
		}
	}
	return true
}

// mergeUnwrapBuckets is the value of one window of manualFunc from the partial aggregates of the buckets it holds
// (ascending; counts and devs where the function keeps them). The rate's division by the window is the caller's.
func mergeUnwrapBuckets(manualFunc string, buckets, counts, devs []rangeMetricSample) float64 {
	switch manualFunc {
	case "first":
		return buckets[0].value
	case "last":
		return buckets[len(buckets)-1].value
	case "max":
		v := buckets[0].value
		for _, b := range buckets[1:] {
			if b.value > v || math.IsNaN(v) {
				v = b.value
			}
		}
		return v
	case "min":
		v := buckets[0].value
		for _, b := range buckets[1:] {
			if b.value < v || math.IsNaN(v) {
				v = b.value
			}
		}
		return v
	case "avg":
		if oneSampleBuckets(buckets, counts) {
			// Each bucket's sum is its one sample: Loki's running mean over them in time order, exactly.
			var mean lokiMean
			for _, b := range buckets {
				mean.add(b.value)
			}
			return mean.mean
		}
		// A bucket of several samples holds only their sum: the mean of the window from the sums, which can differ
		// from Loki's running mean in the last digits (a held difference, semantics/avg-over-time-loki-mean).
		var sum, n float64
		for _, b := range buckets {
			sum += b.value
		}
		for _, c := range counts {
			n += c.value
		}
		return sum / n
	case "stdvar":
		return mergeDeviationBuckets(buckets, counts, devs)
	case "stddev":
		return math.Sqrt(mergeDeviationBuckets(buckets, counts, devs))
	}
	var sum float64
	for _, b := range buckets {
		sum += b.value
	}
	return sum
}

// mergeDeviationBuckets is the population variance of a window from the mean, the sample count and the population
// standard deviation of each of its buckets: the window's sum of squared deviations is the buckets' own plus each
// bucket's count times the squared distance of its mean from the window's mean (two passes over the buckets, so no
// sum of squares is subtracted from another). Partials that do not line up, no bucket, or a value that is not
// finite (an infinite or NaN sample makes the deviation NaN) are NaN.
func mergeDeviationBuckets(means, counts, devs []rangeMetricSample) float64 {
	if len(means) == 0 || len(means) != len(counts) || len(means) != len(devs) {
		return math.NaN()
	}
	// x*0 is 0 for a finite x and NaN for an infinity or NaN: one sum tells a non-finite mean or deviation.
	var n, sum, nonFinite float64
	for i := range means {
		c, m := counts[i].value, means[i].value
		nonFinite += m*0 + devs[i].value*0
		n += c
		sum += c * m
	}
	if nonFinite != 0 {
		return math.NaN()
	}
	mean := sum / n
	var m2 float64
	for i := range means {
		d := means[i].value - mean
		m2 += counts[i].value * (devs[i].value*devs[i].value + d*d)
	}
	return m2 / n
}

// finite reports a number that is neither infinite nor NaN.
func finite(v float64) bool { return !math.IsInf(v, 0) && !math.IsNaN(v) }

// deviationPartials gathers the three stats results of the deviation buckets (deviationBucketStats) per series
// and per VictoriaLogs group, and folds them into the series' samples, counts and deviations.
type deviationPartials struct {
	series map[string]*deviationSeries
	order  []string
}

// deviationSeries is one series' VictoriaLogs groups, in the order they came.
type deviationSeries struct {
	metric map[string]string
	// ids and order are the groups' ids and groups in the order they came: a series holds one group, or a few (its rows
	// apart by the unwrap and level flags), so they are searched in order; byID indexes them once there are more than
	// deviationGroupsScan (a map per series: a day of a series per line, 472,303 series, allocated 304 MB in add
	// against 184 MB without it).
	ids   []string
	order []*deviationGroup
	byID  map[string]*deviationGroup
}

// deviationGroupsScan is the most groups of a series searched in order before they are indexed.
const deviationGroupsScan = 8

// group is the series' group of id, added when it is new.
func (s *deviationSeries) group(id string) *deviationGroup {
	if s.byID != nil {
		if g, ok := s.byID[id]; ok {
			return g
		}
	} else {
		for i, have := range s.ids {
			if have == id {
				return s.order[i]
			}
		}
	}
	g := &deviationGroup{}
	s.ids = append(s.ids, id)
	s.order = append(s.order, g)
	if s.byID == nil && len(s.ids) > deviationGroupsScan {
		s.byID = make(map[string]*deviationGroup, len(s.ids))
		for i, have := range s.ids {
			s.byID[have] = s.order[i]
		}
	} else if s.byID != nil {
		s.byID[id] = g
	}
	return g
}

// deviationGroup is one VictoriaLogs group of a series: its mean, count and deviation per bucket.
type deviationGroup struct {
	means, counts, devs []rangeMetricSample
}

// deviationPoint is a bucket's partial: the sample count, the mean and the sum of squared deviations.
type deviationPoint struct {
	ts          int64
	n, mean, m2 float64
}

// newDeviationPartials returns the gatherer for the stats statsAggFunc, nil for stats that are not the deviation
// buckets.
func newDeviationPartials(statsAggFunc string) *deviationPartials {
	if statsAggFunc != deviationBucketStats {
		return nil
	}
	return &deviationPartials{}
}

// deviationResults is the number of stats results per series the deviation buckets add to the mean and the count.
func deviationResults(statsAggFunc string) int {
	if statsAggFunc == deviationBucketStats {
		return 1
	}
	return 0
}

// add reads one stats result (name, its points) of the group group of the series seriesKey.
func (d *deviationPartials) add(seriesKey, group string, metric map[string]string, name string, values []byte, start time.Time, step time.Duration) {
	if d.series == nil {
		d.series = map[string]*deviationSeries{}
	}
	s, ok := d.series[seriesKey]
	if !ok {
		s = &deviationSeries{metric: metric}
		d.series[seriesKey] = s
		d.order = append(d.order, seriesKey)
	}
	g := s.group(group)
	switch name {
	case deviationMeanName:
		g.means = appendBucketSamples(g.means, values, start, step)
	case "__sample_count":
		g.counts = appendBucketSamples(g.counts, values, start, step)
	case deviationBucketName:
		g.devs = appendBucketSamples(g.devs, values, start, step)
	}
}

// fold writes every series' buckets into series: per bucket the groups of a series combine into one mean, count
// and deviation. A nil gatherer folds nothing.
func (d *deviationPartials) fold(series map[string]manualSeriesSamples) {
	if d == nil {
		return
	}
	var points []deviationPoint
	for _, key := range d.order {
		s := d.series[key]
		points = points[:0]
		for _, g := range s.order {
			points = g.appendPoints(points)
		}
		if len(s.order) > 1 {
			sort.SliceStable(points, func(i, j int) bool { return points[i].ts < points[j].ts })
		}
		buckets := 0
		for i := range points {
			if i == 0 || points[i].ts != points[i-1].ts {
				buckets++
			}
		}
		entry := series[key]
		if entry.Metric == nil {
			entry.Metric = s.metric
		}
		entry.Samples = slices.Grow(entry.Samples, buckets)
		entry.Counts = slices.Grow(entry.Counts, buckets)
		entry.Deviations = slices.Grow(entry.Deviations, buckets)
		if entry.PresentBuckets == nil {
			entry.PresentBuckets = make([]int64, 0, buckets)
		}
		for i := 0; i < len(points); {
			acc := points[i]
			j := i + 1
			for ; j < len(points) && points[j].ts == acc.ts; j++ {
				acc = combineDeviation(acc, points[j])
			}
			i = j
			dev := math.NaN()
			if acc.n > 0 {
				dev = math.Sqrt(acc.m2 / acc.n)
			}
			entry.Samples = append(entry.Samples, rangeMetricSample{ts: acc.ts, value: acc.mean})
			entry.Counts = append(entry.Counts, rangeMetricSample{ts: acc.ts, value: acc.n})
			entry.Deviations = append(entry.Deviations, rangeMetricSample{ts: acc.ts, value: dev})
			entry.PresentBuckets = append(entry.PresentBuckets, acc.ts)
		}
		series[key] = entry
	}
}

// appendPoints appends the group's buckets that hold samples (a count above zero): the mean and the deviation of
// the same bucket, NaN where VictoriaLogs answered none.
func (g *deviationGroup) appendPoints(dst []deviationPoint) []deviationPoint {
	at := func(samples []rangeMetricSample, ts int64) float64 {
		i := sort.Search(len(samples), func(i int) bool { return samples[i].ts >= ts })
		if i < len(samples) && samples[i].ts == ts {
			return samples[i].value
		}
		return math.NaN()
	}
	dst = slices.Grow(dst, len(g.counts))
	for _, c := range g.counts {
		if math.IsNaN(c.value) || c.value <= 0 {
			continue
		}
		mean, dev := at(g.means, c.ts), at(g.devs, c.ts)
		dst = append(dst, deviationPoint{ts: c.ts, n: c.value, mean: mean, m2: dev * dev * c.value})
	}
	return dst
}

// combineDeviation is the partial of the samples of a and b together.
func combineDeviation(a, b deviationPoint) deviationPoint {
	if a.n == 0 {
		return deviationPoint{ts: b.ts, n: b.n, mean: b.mean, m2: b.m2}
	}
	if b.n == 0 {
		return a
	}
	n := a.n + b.n
	delta := b.mean - a.mean
	return deviationPoint{ts: a.ts, n: n, mean: a.mean + delta*b.n/n, m2: a.m2 + b.m2 + delta*delta*a.n*b.n/n}
}

// statsGroupID names the VictoriaLogs group of a stats result: every field of its metric but the result's name,
// sorted, so the results of one group pair up whatever order VictoriaLogs writes them in.
func statsGroupID(metric *fj.Object) string {
	if metric == nil {
		return ""
	}
	// The fields are gathered as byte slices of the parsed metric and written once: one allocation per result, where a
	// string per field and their join cost one each.
	var buf [8][2][]byte
	fields := buf[:0]
	size := 0
	metric.Visit(func(key []byte, v *fj.Value) {
		if string(key) == "__name__" {
			return
		}
		value := v.GetStringBytes()
		fields = append(fields, [2][]byte{key, value})
		size += len(key) + len(value) + 2
	})
	// Sorted as the joined "key=value" texts sort: by key, then by value after "=", so two equal keys order as before.
	slices.SortFunc(fields, compareJoinedField)
	out := make([]byte, 0, size)
	for i, f := range fields {
		if i > 0 {
			out = append(out, '\xff')
		}
		out = append(append(append(out, f[0]...), '='), f[1]...)
	}
	return string(out)
}

// compareJoinedField compares two fields as their texts key+"="+value compare, without writing the texts.
func compareJoinedField(a, b [2][]byte) int {
	at := func(f [2][]byte, i int) (byte, bool) {
		switch {
		case i < len(f[0]):
			return f[0][i], true
		case i == len(f[0]):
			return '=', true
		case i-len(f[0])-1 < len(f[1]):
			return f[1][i-len(f[0])-1], true
		}
		return 0, false
	}
	for i := 0; ; i++ {
		x, okA := at(a, i)
		y, okB := at(b, i)
		switch {
		case !okA && !okB:
			return 0
		case !okA:
			return -1
		case !okB:
			return 1
		case x != y:
			return int(x) - int(y)
		}
	}
}

// unwrapWindowRoute decides how the window evaluator reads spec: windows merged from buckets (ok), and among them
// the ones VictoriaLogs groups by the outer labels (grouped, routed is that spec). Otherwise routed is spec and the
// step buckets answer.
func (p *Proxy) unwrapWindowRoute(r *http.Request, spec statsCompatSpec, origSpec originalRangeMetricSpec, hasOrigSpec bool, manualFunc, originalLogql string, step time.Duration) (routed statsCompatSpec, grouped, ok bool) {
	if !hasOrigSpec {
		return spec, false, false
	}
	if identityAhead(r.Context()) {
		// A parser's identity whose hash stands before the gate: its stats group by the series hash, and the window
		// evaluator answers it whatever the window, in time chunks folded by the outer aggregation as they are read
		// (listedWindowChunksRoute). Loki counts max_query_series on the folded answer, so the series read before the
		// fold are bounded by the raw-row budget of a request that folds its series.
		p.recordFoldBudget(r.Context())
		return spec, false, true
	}
	query := r.FormValue("query")
	if !unwrapWindowBuckets(spec, origSpec, manualFunc, originalLogql, query, step) {
		return spec, false, false
	}
	if manualFunc == "sum" && unwrapSumOfSums(query) {
		// The sum of the series' sums over time is the sum of the lines: one ungrouped bucket series.
		spec.GroupBy, spec.OrigGroupBy, spec.ByExplicit = nil, nil, true
		return spec, true, true
	}
	if pushed, ok := p.unwrapGroupPushdown(p.labelsFor(r.Context()), spec, manualFunc, query); ok {
		return pushed, true, true
	}
	if slices.Contains(spec.GroupBy, "_msg") || queryUsesParserStages(spec.ungated()) && slices.Contains(spec.GroupBy, "_stream") &&
		!p.listedIdentityWindows(r.Context(), query) {
		// A parser names a series by its stream and the labels it extracts: the window evaluator folds no aggregation
		// over such series from buckets (semantics/unwrap-over-time-range-windows-residual-forms).
		return spec, false, false
	}
	if unwrapFoldsSeries(query) {
		// The vector aggregations fold the series after their windows, and Loki counts the folded series against
		// max_query_series: the series read per stream before the fold are bounded by the raw-row budget, as a
		// without's are (the fold's answer keeps the limit).
		p.recordFoldBudget(r.Context())
	}
	return spec, false, true
}

// unwrapFoldsSeries reports a query whose root (an outer label_replace aside) is a vector aggregation.
func unwrapFoldsSeries(query string) bool {
	expr, ok := sharedLogQLExpr(stripOuterLabelReplace(strings.TrimSpace(query)))
	if !ok {
		return false
	}
	_, ok = expr.(*logqlpkg.VectorAggregation)
	return ok
}

// unwrapSumOfSums reports a sum by no labels directly over sum_over_time.
func unwrapSumOfSums(query string) bool {
	expr, ok := sharedLogQLExpr(strings.TrimSpace(query))
	if !ok {
		return false
	}
	va, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok || va.Op != logqlpkg.VectorSum || va.Grouping != nil && (va.Grouping.Without || len(va.Grouping.Labels) > 0) {
		return false
	}
	ra, ok := va.Inner.(*logqlpkg.RangeAggregation)
	return ok && ra.Op == logqlpkg.RangeSumOverTime && ra.Grouping == nil
}

// unwrapGroupPushdownOff turns the outer-label grouping off (tests compare it with the per-series fold).
var unwrapGroupPushdownOff bool

// unwrapGroupPushdown groups the buckets of spec by the outer labels of query in VictoriaLogs: a max of
// max_over_time or a min of min_over_time (decomposableUnwrapAggregation) takes the extreme of the group's lines,
// which is the extreme of its series' extremes, so no series is read. A level label (derived per series) or a
// label the stats would not keep as the clause names it keeps the per-series read.
func (p *Proxy) unwrapGroupPushdown(lt *LabelTranslator, spec statsCompatSpec, manualFunc, query string) (statsCompatSpec, bool) {
	if unwrapGroupPushdownOff || (manualFunc != "max" && manualFunc != "min") {
		return spec, false
	}
	va, ok := decomposableUnwrapAggregation(query, manualFunc)
	if !ok {
		return spec, false
	}
	var labels []string
	if va.Grouping != nil {
		labels = va.Grouping.Labels
	}
	if slices.ContainsFunc(labels, func(name string) bool { return name == "level" || name == translate.DetectedLevelLabel }) {
		return spec, false
	}
	var label translate.LabelTranslateFunc
	if lt != nil {
		label = lt.ToVL
	}
	kept := translate.AppendNormalizedLabels(nil, labels, label)
	if len(kept) != len(labels) || slices.ContainsFunc(kept, func(name string) bool { return name == "_stream" || name == "_msg" }) {
		return spec, false
	}
	spec.GroupBy, spec.OrigGroupBy, spec.ByExplicit = kept, slices.Clone(labels), len(kept) == 0
	return spec, true
}

// decomposableUnwrapAggregation returns the vector aggregation at the root of query when it is the extreme
// manualFunc ("max" or "min") by labels or none, and reports whether it is directly over a range aggregation with
// no grouping of its own. Anything else is nil.
func decomposableUnwrapAggregation(query, manualFunc string) (*logqlpkg.VectorAggregation, bool) {
	expr, ok := sharedLogQLExpr(strings.TrimSpace(query))
	if !ok {
		return nil, false
	}
	va, ok := expr.(*logqlpkg.VectorAggregation)
	if !ok || string(va.Op) != manualFunc || (manualFunc != "max" && manualFunc != "min") || va.Grouping != nil && va.Grouping.Without {
		return nil, false
	}
	ra, ok := va.Inner.(*logqlpkg.RangeAggregation)
	return va, ok && ra.Grouping == nil
}

// unwrapWindowBuckets reports a query whose windows the evaluator merges from buckets: an unwrap function that
// keeps a partial aggregate per bucket (unwrapBucketAgg), a range longer than the step, a gated stats query, and a
// form the evaluator applies after the window (unwrapWindowForm).
func unwrapWindowBuckets(spec statsCompatSpec, origSpec originalRangeMetricSpec, manualFunc, originalLogql, query string, step time.Duration) bool {
	if !origSpec.HasUnwrap || origSpec.Window <= step || unwrapBucketAgg(manualFunc) == "" || !spec.gated() {
		return false
	}
	form, rangeBy := unwrapWindowForm(query)
	// The deviation buckets and the rows first and last pick fold no aggregation over a range aggregation grouped by
	// its own labels: those keep the step buckets (registered as semantics/aggregation-over-range-by-not-applied).
	rowOrDeviation := manualFunc == "stddev" || manualFunc == "stdvar" || manualFunc == "first" || manualFunc == "last"
	return form && (!rangeBy || !rowOrDeviation)
}

// unwrapWindowForm reads query (an outer label_replace aside): form is a range aggregation alone, under topk or
// bottomk, under one of sum, avg, min, max and count, or under a count, min, max or avg of such an aggregation that
// is not a without (each optionally under topk or bottomk); rangeBy is a range aggregation with a grouping of its own
// under one of those aggregations.
func unwrapWindowForm(query string) (form, rangeBy bool) {
	expr, ok := sharedLogQLExpr(stripOuterLabelReplace(strings.TrimSpace(query)))
	if !ok {
		return false, false
	}
	if va, ok := expr.(*logqlpkg.VectorAggregation); ok && (va.Op == logqlpkg.VectorTopK || va.Op == logqlpkg.VectorBottomK) {
		if va.Grouping != nil && va.Grouping.Without {
			return false, false
		}
		expr = va.Inner
	}
	var chain []*logqlpkg.VectorAggregation
	for {
		va, ok := expr.(*logqlpkg.VectorAggregation)
		if !ok {
			break
		}
		switch va.Op {
		case logqlpkg.VectorSum, logqlpkg.VectorAvg, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorCount:
		default:
			return false, false
		}
		if va.Grouping != nil && va.Grouping.Without && len(va.Grouping.Labels) == 0 {
			// A without of no label keeps every label: the translator writes it per series.
			return false, false
		}
		chain = append(chain, va)
		expr = va.Inner
	}
	ra, ok := expr.(*logqlpkg.RangeAggregation)
	if !ok {
		return false, false
	}
	rangeBy = len(chain) > 0 && ra.Grouping != nil
	switch len(chain) {
	case 0, 1:
		return true, rangeBy
	case 2:
		outer, inner := chain[0], chain[1]
		seriesLevel := outer.Op != logqlpkg.VectorSum
		return seriesLevel && (inner.Grouping == nil || !inner.Grouping.Without), rangeBy
	}
	return false, rangeBy
}
