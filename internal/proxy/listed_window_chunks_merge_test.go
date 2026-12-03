package proxy

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"testing"
	"time"
)

// mergeChunkLine is a line of a series at ts.
type mergeChunkLine struct {
	series int
	ts     int64
	bytes  int
}

// mergeChunkRead is a stats bucket read over [from, to] as VictoriaLogs answers one: the lines from from to to, in
// buckets (edge, edge+bucket] whose edges lie on from's grid, each labelled by its edge (a line at from falls in the
// bucket before it, a partial one). Over bodyBound encoded bytes (about 40 a bucket) the read stops at its bound.
func mergeChunkRead(lines []mergeChunkLine, bucket time.Duration, bytes bool, bodyBound int, reads *int) statsBucketRoute {
	return mergeChunkReadCapped(lines, bucket, bytes, bodyBound, 0, reads)
}

// mergeChunkReadCapped is mergeChunkRead whose reads answer the series limit error past seriesCap series (0: none).
func mergeChunkReadCapped(lines []mergeChunkLine, bucket time.Duration, bytes bool, bodyBound, seriesCap int, reads *int) statsBucketRoute {
	return func(ctx context.Context, from, to time.Time) (map[string]manualSeriesSamples, bool, error) {
		*reads++
		type cell struct {
			series int
			edge   int64
		}
		sums := map[cell]float64{}
		for _, l := range lines {
			if l.ts < from.UnixNano() || l.ts > to.UnixNano() {
				continue
			}
			k := (l.ts - from.UnixNano() + int64(bucket) - 1) / int64(bucket) // ceil
			c := cell{l.series, from.UnixNano() + (k-1)*int64(bucket)}
			if bytes {
				sums[c] += float64(l.bytes)
			} else {
				sums[c]++
			}
		}
		if len(sums)*40 > bodyBound {
			noteStatsRead(ctx, len(sums)*40, 0, errBodyTooLarge)
			return nil, false, nil
		}
		out := map[string]manualSeriesSamples{}
		for c, v := range sums {
			key := fmt.Sprintf("s%04d", c.series)
			e, ok := out[key]
			if !ok {
				e = manualSeriesSamples{Metric: map[string]string{"app": "a", "trace_id": key}}
				if bytes {
					e.PresentBuckets = []int64{}
				}
			}
			e.Samples = append(e.Samples, rangeMetricSample{ts: c.edge, value: v})
			if bytes {
				e.PresentBuckets = append(e.PresentBuckets, c.edge)
			}
			out[key] = e
		}
		if seriesCap > 0 && len(out) > seriesCap {
			err := seriesLimitReached(ctx, seriesCap)
			noteStatsRead(ctx, len(sums)*40, len(out), err)
			return nil, false, err
		}
		for key, e := range out {
			sort.Slice(e.Samples, func(i, j int) bool { return e.Samples[i].ts < e.Samples[j].ts })
			sort.Slice(e.PresentBuckets, func(i, j int) bool { return e.PresentBuckets[i] < e.PresentBuckets[j] })
			out[key] = e
		}
		noteStatsRead(ctx, len(sums)*40, len(out), nil)
		return out, true, nil
	}
}

// Read in time chunks whose buckets are merged per series, an answer that is not folded is the answer of the whole
// range's read, byte for byte, over random ranges, steps, windows and lines (bucket edges on every chunk's read
// start, partial buckets at both ends of every read); its series are held to the tenant's series limit as they are
// read.
//
// conformance: metric-identity/structured-metadata-splits-series
func TestSeriesChunkMergeMatchesTheWholeRead(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	p := answerStreamProxy(t, true, 64<<20, Config{MaxStatsQuerySeries: 100_000})
	for trial := 0; trial < 40; trial++ {
		step := time.Duration(5+rng.Intn(60)) * time.Second
		window := step * time.Duration(1+rng.Intn(6))
		if rng.Intn(3) == 0 {
			window = step
		}
		bucket, _ := slidingStatsBucket(step, window)
		// A window shorter than the step: a bucket per step over lines inside the windows only (the phase filter),
		// read from a step before, labels shifted onto the window they hold.
		fetchBack, shift := window, time.Duration(0)
		short := trial%4 == 3
		if short {
			window = step * time.Duration(1+rng.Intn(9)) / 10
			fetchBack, shift, bucket = step, step-window, step
		}
		start := time.Unix(1_790_000_000+int64(rng.Intn(3600)), 0)
		end := start.Add(step * time.Duration(20+rng.Intn(300)))
		fn := []string{"count_over_time", "rate", "bytes_over_time", "bytes_rate"}[rng.Intn(4)]
		bytes := strings.HasPrefix(fn, "bytes")
		var lines []mergeChunkLine
		span := end.Sub(start) + window
		for i, n := 0, 200+rng.Intn(800); i < n; i++ {
			ts := start.Add(-window).UnixNano() + rng.Int63n(int64(span)+1)
			if rng.Intn(5) == 0 { // on a bucket edge
				ts = start.Add(-window).UnixNano() + rng.Int63n(int64(span/bucket)+1)*int64(bucket)
			}
			if short { // in the window (t-window, t] of a step t
				t := start.Add(step * time.Duration(rng.Int63n(int64(end.Sub(start)/step)+1)))
				ts = t.UnixNano() - rng.Int63n(int64(window))
			}
			lines = append(lines, mergeChunkLine{series: rng.Intn(150), ts: ts, bytes: rng.Intn(300)})
		}
		var reads int
		whole, _, _ := mergeChunkRead(lines, bucket, bytes, 1<<30, &reads)(context.Background(), start.Add(-fetchBack), end)
		want := httptest.NewRecorder()
		p.writeHitsRangeMetricMatrixFolded(context.Background(), want, fn, shiftSeriesSamples(whole, shift), start, end, step, window, nil)

		// A body bound a fifth of the whole read's: the chunks shrink until they fit.
		bound := max(40*len(lines)/5, 400)
		reads = 0
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+url.Values{"query": {fmt.Sprintf("%s({app=\"a\"}[%d])", fn, trial)}}.Encode(), nil)
		r = r.WithContext(context.WithValue(r.Context(), orgIDKey, "0"))
		got := httptest.NewRecorder()
		handled, _ := p.writeListedWindowChunks(got, r, []statsBucketRoute{mergeChunkRead(lines, bucket, bytes, bound, &reads)}, fn, start, end, step, window, bucket, shift, nil)
		if !handled || got.Code != http.StatusOK {
			t.Fatalf("trial %d: handled %v, %d %s", trial, handled, got.Code, got.Body.String())
		}
		if got.Body.String() != want.Body.String() {
			t.Fatalf("trial %d (%s, step %v, window %v, bucket %v, shift %v, %d reads): merged chunks differ from the whole read\n got %.300s\nwant %.300s", trial, fn, step, window, bucket, shift, reads, got.Body.String(), want.Body.String())
		}
		if reads < 3 {
			t.Fatalf("trial %d: %d reads, the chunks were not exercised", trial, reads)
		}
	}

	// Past the tenant's series limit, Loki's series limit error, before the further chunks are read.
	limited := answerStreamProxy(t, true, 64<<20, Config{MaxStatsQuerySeries: 20})
	start := time.Unix(1_790_000_000, 0)
	end := start.Add(time.Hour)
	var lines []mergeChunkLine
	for i := 0; i < 400; i++ {
		lines = append(lines, mergeChunkLine{series: i % 100, ts: start.Add(time.Duration(i) * 9 * time.Second).UnixNano()})
	}
	var reads int
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=x", nil)
	r = r.WithContext(context.WithValue(r.Context(), orgIDKey, "0"))
	got := httptest.NewRecorder()
	handled, _ := limited.writeListedWindowChunks(got, r, []statsBucketRoute{mergeChunkRead(lines, time.Minute, false, 4000, &reads)}, "count_over_time", start, end, time.Minute, 5*time.Minute, time.Minute, 0, nil)
	if !handled || got.Code != http.StatusBadRequest || !strings.Contains(got.Body.String(), "maximum number of series") {
		t.Fatalf("over the series limit: handled %v, %d %s", handled, got.Code, got.Body.String())
	}
	// A chunk's read that passes it answers it too (not the row limit of one step's window).
	reads = 0
	got = httptest.NewRecorder()
	handled, _ = limited.writeListedWindowChunks(got, r, []statsBucketRoute{mergeChunkReadCapped(lines, time.Minute, false, 1<<30, 20, &reads)}, "count_over_time", start, end, time.Minute, 5*time.Minute, time.Minute, 0, nil)
	if !handled || got.Code != http.StatusBadRequest || !strings.Contains(got.Body.String(), "maximum number of series") || reads != 1 {
		t.Fatalf("a read over the series limit: handled %v, %d reads, %d %s", handled, reads, got.Code, got.Body.String())
	}
}
