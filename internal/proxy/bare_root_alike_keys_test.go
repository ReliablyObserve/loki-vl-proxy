package proxy

import (
	"math"
	"reflect"
	"testing"
)

// Two canonical values that name one Loki series (keys Loki names alike on different lines) are folded into one
// series whose windows equal the windows of all their samples together: every function the merge serves but first and
// last, whose buckets do not keep the row's time.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge
func TestMergeAlikeRootSeries(t *testing.T) {
	// Raw samples of the two values, by time; each sample is a bucket of its own on a 10 s grid.
	a := []rangeMetricSample{{10, 4}, {30, 9}, {50, 1}}
	b := []rangeMetricSample{{10, 7}, {20, 2}, {50, 6}, {60, 3}}
	partials := func(fn string, s []rangeMetricSample) manualSeriesSamples {
		var e manualSeriesSamples
		for _, x := range s {
			switch fn {
			case "avg":
				e.Samples = append(e.Samples, x)
				e.Counts = append(e.Counts, rangeMetricSample{x.ts, 1})
				e.PresentBuckets = append(e.PresentBuckets, x.ts)
			case "stddev", "stdvar":
				e.Samples = append(e.Samples, x)
				e.Counts = append(e.Counts, rangeMetricSample{x.ts, 1})
				e.Deviations = append(e.Deviations, rangeMetricSample{x.ts, 0})
				e.PresentBuckets = append(e.PresentBuckets, x.ts)
			default:
				e.Samples = append(e.Samples, x)
			}
		}
		return e
	}
	all := append(append([]rangeMetricSample(nil), a...), b...)
	window := func(s []rangeMetricSample, from, to int64) []float64 {
		var out []float64
		for _, x := range s {
			if x.ts >= from && x.ts < to {
				out = append(out, x.value)
			}
		}
		return out
	}
	reference := func(fn string, vs []float64) float64 {
		var sum float64
		for _, v := range vs {
			sum += v
		}
		mean := sum / float64(len(vs))
		switch fn {
		case "sum":
			return sum
		case "avg":
			return mean
		case "max":
			m := vs[0]
			for _, v := range vs {
				m = math.Max(m, v)
			}
			return m
		case "min":
			m := vs[0]
			for _, v := range vs {
				m = math.Min(m, v)
			}
			return m
		}
		var m2 float64
		for _, v := range vs {
			m2 += (v - mean) * (v - mean)
		}
		if fn == "stdvar" {
			return m2 / float64(len(vs))
		}
		return math.Sqrt(m2 / float64(len(vs)))
	}
	for _, fn := range []string{"sum", "avg", "max", "min", "stddev", "stdvar"} {
		merged, ok := mergeAlikeRootSeries(fn, partials(fn, a), partials(fn, b))
		if !ok {
			t.Fatalf("%s: not merged", fn)
		}
		for _, w := range [][2]int64{{0, 70}, {10, 40}, {20, 60}, {50, 61}} {
			span := func(s []rangeMetricSample) []rangeMetricSample {
				var out []rangeMetricSample
				for _, x := range s {
					if x.ts >= w[0] && x.ts < w[1] {
						out = append(out, x)
					}
				}
				return out
			}
			got := mergeUnwrapBuckets(fn, span(merged.Samples), span(merged.Counts), span(merged.Deviations))
			if want := reference(fn, window(all, w[0], w[1])); math.Abs(got-want) > 1e-9 {
				t.Errorf("%s window %v: %v, want %v", fn, w, got, want)
			}
		}
		if fn == "avg" && !reflect.DeepEqual(merged.PresentBuckets, []int64{10, 20, 30, 50, 60}) {
			t.Errorf("avg: present buckets %v, want the union", merged.PresentBuckets)
		}
	}
	// first and last: buckets of different times merge in time order; a bucket both hold cannot be decided.
	if merged, ok := mergeAlikeRootSeries("first", manualSeriesSamples{Samples: []rangeMetricSample{{10, 1}, {30, 3}}},
		manualSeriesSamples{Samples: []rangeMetricSample{{20, 2}}}); !ok || !reflect.DeepEqual(merged.Samples, []rangeMetricSample{{10, 1}, {20, 2}, {30, 3}}) {
		t.Errorf("first, disjoint buckets: %v %v", merged.Samples, ok)
	}
	for _, fn := range []string{"first", "last"} {
		if _, ok := mergeAlikeRootSeries(fn, partials(fn, a), partials(fn, b)); ok {
			t.Errorf("%s: buckets both values hold were merged", fn)
		}
	}
	// A folded series, one with presence data and one without, a list out of order, and no function are not merged.
	for name, pair := range map[string][2]manualSeriesSamples{
		"folded":         {{Folded: true}, {}},
		"presence mixed": {{PresentBuckets: []int64{1}}, {}},
		"out of order":   {{Samples: []rangeMetricSample{{20, 1}, {10, 1}}}, {Samples: []rangeMetricSample{{5, 1}}}},
	} {
		if _, ok := mergeAlikeRootSeries("max", pair[0], pair[1]); ok {
			t.Errorf("%s: merged", name)
		}
	}
	if _, ok := mergeAlikeRootSeries("", manualSeriesSamples{}, manualSeriesSamples{}); ok {
		t.Error("no function: merged")
	}
}

func TestUnionBucketsAndSharesBucket(t *testing.T) {
	if got, ok := unionBuckets([]int64{1, 3, 5}, []int64{2, 3, 6}); !ok || !reflect.DeepEqual(got, []int64{1, 2, 3, 5, 6}) {
		t.Errorf("unionBuckets = %v %v", got, ok)
	}
	if got, ok := unionBuckets(nil, []int64{4}); !ok || !reflect.DeepEqual(got, []int64{4}) {
		t.Errorf("unionBuckets(nil) = %v %v", got, ok)
	}
	if _, ok := unionBuckets([]int64{3, 1}, nil); ok {
		t.Error("unionBuckets accepted a list out of order")
	}
	s := func(ts ...int64) []rangeMetricSample {
		out := make([]rangeMetricSample, len(ts))
		for i, x := range ts {
			out[i] = rangeMetricSample{ts: x}
		}
		return out
	}
	if !sharesBucket(s(1, 4, 9), s(2, 9)) || sharesBucket(s(1, 4), s(2, 5)) || sharesBucket(nil, s(1)) {
		t.Error("sharesBucket")
	}
}
