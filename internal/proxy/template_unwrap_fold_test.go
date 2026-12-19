package proxy

import (
	"bytes"
	"context"
	"math"
	"math/rand/v2"
	"strconv"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// TestTemplateUnwrapFoldMatchesTheEncodedFold: a range answer whose builder folds each series into the vector
// aggregation right around the range function (orderedJSONMetricPlan.fold, templateUnwrapMetric) is, to the byte, the
// answer of the per-series matrix encoded and folded afterwards (applyTemplateAggregation), for every function over an
// unwrapped label, every foldable aggregation and grouping, and values that are integral, fractional, zero, negative,
// infinite or NaN. Values stay inside int64: the per-series matrix writes an integral value through an int64
// (appendMetricSampleValue), so one past it is not the value the encoded fold reads back, where the folded answer
// keeps it.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide
func TestTemplateUnwrapFoldMatchesTheEncodedFold(t *testing.T) {
	r := rand.New(rand.NewPCG(7, 11))
	start := time.Unix(1_767_225_600, 0)
	step, window := 30*time.Second, 5*time.Minute
	end := start.Add(40 * step)
	values := []float64{0, 1, -1, 2.5, 1e-9, 1e6, -0.125, 3, 7, math.Inf(1), math.Inf(-1), math.NaN(), 42, 0.1, 0.2}
	groupings := []*logqlpkg.Grouping{nil, {}, {Labels: []string{"app"}}, {Labels: []string{"app", "pod"}}, {Labels: []string{"msg"}},
		{Without: true, Labels: []string{"pod"}}, {Without: true}, {Labels: []string{"absent"}}}
	ops := []logqlpkg.VectorOp{logqlpkg.VectorSum, logqlpkg.VectorAvg, logqlpkg.VectorMin, logqlpkg.VectorMax, logqlpkg.VectorCount}
	funcs := []string{"sum", "avg", "min", "max", "first", "last", "stddev", "stdvar", "quantile", "unwrap_rate", "rate_counter"}
	ctx := withMetricSampleLimit(context.Background(), 1<<40)
	compared := 0
	for round := 0; round < 60; round++ {
		series := map[string]manualSeriesSamples{}
		for i := range 1 + r.IntN(8) {
			metric := map[string]string{"app": "a" + strconv.Itoa(r.IntN(2)), "pod": "p" + strconv.Itoa(i)}
			switch r.IntN(3) {
			case 0:
				metric["msg"] = ""
			case 1:
				metric["msg"] = "m" + strconv.Itoa(r.IntN(2))
			}
			var samples []rangeMetricSample
			for range r.IntN(30) {
				ts := start.Add(-window).Add(time.Duration(r.Int64N(int64(end.Sub(start) + window))))
				samples = append(samples, rangeMetricSample{ts: ts.UnixNano(), value: values[r.IntN(len(values))]})
			}
			series[strconv.Itoa(i)] = manualSeriesSamples{Metric: metric, Samples: samples}
		}
		for _, fn := range funcs {
			for _, op := range ops {
				for _, g := range groupings {
					agg := &logqlpkg.VectorAggregation{Op: op, Grouping: g}
					plain := &orderedJSONMetricPlan{function: "max_over_time", window: window, unwrapFunc: fn, quantile: 0.9}
					body, err := buildOrderedJSONMetric(ctx, plain, cloneSeries(series), start, end, step, true, math.MaxInt64)
					if err != nil {
						t.Fatal(err)
					}
					want := applyTemplateAggregation(body, agg, true)
					folded := &orderedJSONMetricPlan{function: "max_over_time", window: window, unwrapFunc: fn, quantile: 0.9,
						fold: &matrixFold{levels: []foldLevel{foldLevelOf(agg)}}}
					got, err := buildOrderedJSONMetric(ctx, folded, cloneSeries(series), start, end, step, true, math.MaxInt64)
					if err != nil {
						t.Fatal(err)
					}
					if !bytes.Equal(got, want) {
						t.Fatalf("%s %s %v over %v:\nfolded  %s\nencoded %s", fn, op, g, series, got, want)
					}
					compared++
				}
			}
		}
	}
	t.Logf("%d answers compared", compared)
}

func cloneSeries(in map[string]manualSeriesSamples) map[string]manualSeriesSamples {
	out := make(map[string]manualSeriesSamples, len(in))
	for k, s := range in {
		s.Samples = append([]rangeMetricSample(nil), s.Samples...)
		out[k] = s
	}
	return out
}
