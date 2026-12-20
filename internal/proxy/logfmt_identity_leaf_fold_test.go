package proxy

import (
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// The series of an identity leaf whose labels meet once a label is removed: values that repeat, sum to more digits than
// one of them shows, or are not finite, a key with an empty value and a name that is a prefix of another.
func foldLeafSeries(end time.Time) map[string]manualSeriesSamples {
	labels := []map[string]string{
		{"app": "a", "service_name": "x", "id": "1"},
		{"app": "a", "service_name": "y", "id": "1"},
		{"app": "a", "service_name": "x", "id": "10"},
		{"app": "a", "service_name": "y", "id": "2", "id_extracted": "3"},
		{"app": "a", "service_name": "x", "id": ""},
		{"ap": "a", "service_name": "x"},
		{"app": "a", "service_name": "z", "id": "nan"},
		{"app": "a", "service_name": "w", "id": "nan"},
	}
	values := []float64{1, 2, 6, 7, 0.1, 3, math.NaN(), 5}
	series := map[string]manualSeriesSamples{}
	for i, l := range labels {
		entry := manualSeriesSamples{Metric: l}
		for k := 30; k > i; k-- {
			entry.Samples = append(entry.Samples, rangeMetricSample{ts: end.Add(-time.Duration(k) * time.Minute).UnixNano(), value: values[i]})
		}
		series[canonicalLabelsKey(l)] = entry
	}
	return series
}

// The fold of the leaf's typed series is the fold of its encoded matrix, to the byte, for every aggregation that reads
// its series one by one, with and without the division of a sum over a rate, under any aggregation above it.
//
// conformance: semantics/logfmt-without-parsed-labels-dropped
func TestIdentityLeafFoldEqualsTheEncodedFold(t *testing.T) {
	end := time.Unix(1700000000, 0).Truncate(time.Minute)
	start := end.Add(-40 * time.Minute)
	p := newTestProxy(t, "http://127.0.0.1:1")
	var folds int
	for _, q := range []string{
		`sum without (service_name) (count_over_time({app="a"} | logfmt [5m]))`,
		`sum without (service_name) (rate({app="a"} | logfmt [1m]))`,
		`sum without (service_name, id) (bytes_rate({app="a"} | logfmt [5m]))`,
		`count without (service_name) (count_over_time({app="a"} | logfmt [5m]))`,
		`min without (service_name) (count_over_time({app="a"} | logfmt [5m]))`,
		`max without () (rate({app="a"} | logfmt [1m]))`,
		`avg without (service_name) (count_over_time({app="a"} | logfmt [5m]))`,
		`sum without (service_name) (count_over_time({app="a"} | logfmt --keep-empty [5m]))`,
		`max by (app) (sum without (service_name) (rate({app="a"} | logfmt [1m])))`,
		`topk(2, sum without (service_name) (count_over_time({app="a"} | logfmt [5m])))`,
		`count(sum without (service_name) (rate({app="a"} | logfmt --keep-empty [1m])))`,
	} {
		for _, kind := range []string{"some series", "no series"} {
			expr, ok := sharedLogQLExpr(q)
			if !ok {
				t.Fatalf("%s: not parsed", q)
			}
			leaf, ra := innermostRangeAggregation(expr)
			tp := logfmtFlaggedPlan(t.Context(), expr, false, false)
			if ra == nil || tp == nil {
				t.Fatalf("%s: no plan", q)
			}
			_, perSecond := countingLeaf(tp, ra, leaf.String())
			fn := "count_over_time"
			if perSecond == 0 {
				fn = string(ra.Op)
			}
			series := foldLeafSeries(end)
			if kind == "no series" {
				series = map[string]manualSeriesSamples{}
			}
			rec := &bufferedResponseWriter{}
			p.writeHitsRangeMetricMatrix(rec, fn, series, start, end, time.Minute, ra.RangeDuration)
			want := string(aggregateCountedLeaf(rec.body, tp, true, perSecond))

			r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
			fold := identityLeafFoldFor(r, tp, false, perSecond)
			if fold == nil {
				t.Fatalf("%s: no fold", q)
			}
			out := &bufferedResponseWriter{}
			if !p.serveFoldedIdentityLeaf(out, r, fold, fn, series, start, end, time.Minute, ra.RangeDuration) {
				t.Fatalf("%s, %s: not folded", q, kind)
			}
			folds++
			if got := string(aggregateFoldedLeaf(fold.body, tp, true, perSecond)); got != want || len(out.body) != 0 {
				t.Errorf("%s, %s:\n got %s\nwant %s\nleaf body %d bytes", q, kind, got, want, len(out.body))
			}
		}
	}
	if folds != 22 {
		t.Fatalf("%d folds compared, want 22", folds)
	}
}

// A leaf that may pass the buffered bound is not folded: it is written as JSON, which the bound holds or refuses as
// before.
//
// conformance: semantics/logfmt-without-parsed-labels-dropped
func TestIdentityLeafFoldKeepsTheBound(t *testing.T) {
	end := time.Unix(1700000000, 0).Truncate(time.Minute)
	start := end.Add(-40 * time.Minute)
	series := foldLeafSeries(end)
	p := newTestProxy(t, "http://127.0.0.1:1")
	rec := &bufferedResponseWriter{}
	p.writeHitsRangeMetricMatrix(rec, "count_over_time", series, start, end, time.Minute, 5*time.Minute)
	if !identityLeafFits(series, start, end, time.Minute, 5*time.Minute, 1<<20) {
		t.Fatal("a small leaf does not fit a megabyte")
	}
	if identityLeafFits(series, start, end, time.Minute, 5*time.Minute, len(rec.body)-1) {
		t.Fatalf("a leaf of %d bytes fits a smaller bound", len(rec.body))
	}
}

// The leaf asked under a without aggregation writes no body and keeps its settled steps as the leaf asked by a client
// keeps them: the range function asked next, and another aggregation over it, answer as a proxy that asked nothing
// before, with no more reads of VictoriaLogs than a proxy that writes the leaf as JSON.
//
// conformance: semantics/logfmt-without-parsed-labels-dropped, quality/logfmt-line-read-early-start
func TestIdentityLeafFoldKeepsTheLeafSteps(t *testing.T) {
	const first = `sum without (app) (count_over_time({app="a"} | logfmt [5m]))`
	queries := []string{first, `count_over_time({app="a"} | logfmt [5m])`, `max without (path) (count_over_time({app="a"} | logfmt [5m]))`, `sum without (app) (rate({app="a"} | logfmt [5m]))`}
	run := func(t *testing.T, typed bool, ago time.Duration) (answers []string, reads []int, outcomes map[string]int, folds int) {
		identityLeafFoldOff.Store(!typed)
		defer identityLeafFoldOff.Store(false)
		srv, calls := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%12) }, 12, time.Minute, 0)
		defer srv.Close()
		p, err := New(Config{BackendURL: srv.URL, Cache: cache.NewWithMaxBytes(time.Minute, 10000, 64<<20), LogLevel: "error",
			LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100,
			QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestProxy(p)
		p.identityWithoutLeadOff = true // one order of reads
		end := time.Now().Add(-ago).Truncate(time.Minute)
		for _, q := range queries {
			params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("%s: %d %.300s", q, rec.Code, rec.Body.String())
			}
			answers = append(answers, rec.Body.String())
			p.statsExtentStores.wait()
			reads = append(reads, len(calls()))
		}
		rec := httptest.NewRecorder()
		p.metrics.Handler(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		for _, line := range strings.Split(rec.Body.String(), "\n") {
			if strings.HasPrefix(line, "loki_vl_proxy_internal_operation_total{") && strings.Contains(line, `outcome="leaf_folded"`) {
				folds, _ = strconv.Atoi(line[strings.LastIndexByte(line, ' ')+1:])
			}
		}
		return answers, reads, queryStepsOutcomes(t, p), folds
	}
	// A settled window, and one ending now, whose newest steps are read again on every ask.
	for name, ago := range map[string]time.Duration{"settled": 3 * time.Hour, "ending now": 0} {
		t.Run(name, func(t *testing.T) {
			want, wantReads, wantOutcomes, wantFolds := run(t, false, ago)
			got, gotReads, gotOutcomes, folds := run(t, true, ago)
			for i, q := range queries {
				if got[i] != want[i] {
					t.Errorf("%s:\n got %.400s\nwant %.400s", q, got[i], want[i])
				}
			}
			if folds == 0 || wantFolds != 0 {
				t.Errorf("%d leaves folded, %d with the fold off", folds, wantFolds)
			}
			if fmt.Sprint(gotReads) != fmt.Sprint(wantReads) || gotOutcomes["stored"] != wantOutcomes["stored"] || gotOutcomes["miss"] != wantOutcomes["miss"] {
				t.Errorf("reads %v, steps %v; the leaf written as JSON: reads %v, steps %v", gotReads, gotOutcomes, wantReads, wantOutcomes)
			}
		})
	}
}
