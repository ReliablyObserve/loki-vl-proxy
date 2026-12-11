package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// unwrapFakeVL records every VictoriaLogs call and answers raw log queries with
// fixed rows and stats queries with an empty matrix.
type unwrapFakeVL struct {
	mu    sync.Mutex
	calls []unwrapFakeCall
	rows  []string // NDJSON rows of /select/logsql/query
}

type unwrapFakeCall struct{ path, query string }

func newUnwrapFakeVL(t *testing.T, rows []string) (*httptest.Server, *unwrapFakeVL) {
	t.Helper()
	fake := &unwrapFakeVL{rows: rows}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		fake.mu.Lock()
		fake.calls = append(fake.calls, unwrapFakeCall{r.URL.Path, r.Form.Get("query")})
		fake.mu.Unlock()
		switch r.URL.Path {
		case "/select/logsql/query":
			w.Header().Set("Content-Type", "application/x-ndjson")
			_, _ = w.Write([]byte(strings.Join(fake.rows, "\n")))
		case "/select/logsql/stats_query_range", "/select/logsql/stats_query":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(srv.Close)
	return srv, fake
}

// query returns the last query sent to path ("" when none was).
func (f *unwrapFakeVL) query(path string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := ""
	for _, c := range f.calls {
		if c.path == path {
			out = c.query
		}
	}
	return out
}

func unwrapRow(ts time.Time, fields map[string]string) string {
	row := map[string]string{"_time": ts.UTC().Format(time.RFC3339Nano), "_stream": `{app="x"}`, "_msg": "line"}
	for k, v := range fields {
		row[k] = v
	}
	b, _ := json.Marshal(row)
	return string(b)
}

// unwrapRangeValues runs a range query and returns the values of its only series.
func unwrapRangeValues(t *testing.T, p *Proxy, query string, start, end time.Time, step time.Duration) []string {
	t.Helper()
	params := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {strconv.Itoa(int(step.Seconds()))}}
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("%s: %d %s", query, rec.Code, rec.Body.String())
	}
	var resp struct {
		Data struct {
			Result []struct {
				Values [][]any `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("%s: %v: %s", query, err, rec.Body.String())
	}
	if len(resp.Data.Result) != 1 {
		t.Fatalf("%s: expected one series, got %s", query, rec.Body.String())
	}
	var values []string
	for _, v := range resp.Data.Result[0].Values {
		values = append(values, fmt.Sprint(v[1]))
	}
	return values
}

// duration() and bytes() are converted by VictoriaLogs in Loki's syntax (Go
// durations in seconds, humanize sizes in bytes), so the stats pipe reads the
// rows that convert and nothing is fetched row by row.
func TestUnwrapConversionIsConvertedInTheStatsQuery(t *testing.T) {
	t0 := time.Unix(1700000400, 0).UTC()
	for _, tc := range []struct{ name, query, conv, want string }{
		{"duration", `sum by (app) (max_over_time({app="x"} | unwrap duration(v) [1m]))`, "duration", " | stats by (app, __lvp_bad) max(__lvp_v)"},
		{"bytes", `sum by (app) (max_over_time({app="x"} | unwrap bytes(v) [1m]))`, "bytes", " | stats by (app, __lvp_bad) max(__lvp_v)"},
		{"duration_seconds", `sum by (app) (max_over_time({app="x"} | unwrap duration_seconds(v) [1m]))`, "duration", " | stats by (app, __lvp_bad) max(__lvp_v)"},
		{"duration_seconds rate, sliding", `sum by (app) (rate({app="x"} | unwrap duration_seconds(v) [2m]))`, "duration", " | stats by (app, __lvp_bad) sum(__lvp_v) as c, count() as __sample_count"},
		{"duration_seconds, bare parser buckets", `sum by (app) (sum_over_time({app="x"} | logfmt | unwrap duration_seconds(v) [2m]))`, "duration", " | stats by (app, __lvp_bad) sum(__lvp_v)"},
		{"duration rate, sliding", `sum by (app) (rate({app="x"} | unwrap duration(v) [2m]))`, "duration", " | stats by (app, __lvp_bad) sum(__lvp_v) as c, count() as __sample_count"},
		{"bytes rate, tumbling", `sum by (app) (rate({app="x"} | unwrap bytes(v) [1m]))`, "bytes", " | stats by (app, __lvp_bad) sum(__lvp_v) as __lvp_inner"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, fake := newUnwrapFakeVL(t, nil)
			p := newSlidingTestProxy(t, srv.URL)
			params := url.Values{"query": {tc.query}, "start": {strconv.FormatInt(t0.UnixNano(), 10)}, "end": {strconv.FormatInt(t0.Add(10*time.Minute).UnixNano(), 10)}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("%d %s", rec.Code, rec.Body.String())
			}
			// No filter after the unwrap drops the error: the gate also counts the
			// values the conversion rejects, in a group of their own.
			want := unwrapCountedGate("v", tc.conv) + tc.want
			if q := fake.query("/select/logsql/stats_query_range"); !strings.Contains(q, want) {
				t.Fatalf("expected %q in the VictoriaLogs query, got %q", want, q)
			}
			if q := fake.query("/select/logsql/query"); q != "" {
				t.Fatalf("a conversion must not be fetched row by row: %q", q)
			}
		})
	}
}

// nativeMaxText is the stats of max over time by app that a range up to the step sends, picking the row's text
// (unwrapTextQuery), the unwrap check's flag in each stats pipe.
const nativeMaxText = ` | stats by (app, __lvp_bad) row_max(__lvp_v, __lvp_v, __lvp_n) as __lvp_inner | unpack_json from __lvp_inner fields (__lvp_v, __lvp_n) | filter __lvp_n:* | stats by (app, __lvp_bad) max(__lvp_n) as c`

// A plain unwrap's stats pipe reads only the rows that make a sample: the
// translated query carries the gate, whichever route sends it.
func TestUnwrapStatsQueriesCarryTheSampleGate(t *testing.T) {
	t0 := time.Unix(1700000400, 0).UTC()
	for _, tc := range []struct {
		name, query, path, want string
	}{
		// A filter after the unwrap drops the conversion errors: the gate drops the rejected
		// values, and a plain one still counts the nan values apart (unwrapNaN).
		// The stats pick the row of the extreme and read its text (unwrapTextQuery).
		{"native range", `sum by (app) (max_over_time({app="x"} | unwrap b | __error__="" [1m]))`, "/select/logsql/stats_query_range", unwrapCountedGateMode("b", "", false) + nativeMaxText},
		{"bare parser buckets", `max_over_time({app="x"} | logfmt | unwrap b | __error__="" [2m])`, "/select/logsql/stats_query_range", unwrapCountedGateMode("b", "", false) + " | stats by (_stream, __lvp_bad) " + maxBucketStats + " " + extremeBucketUnpack + " | stats by (_stream, __lvp_bad) " + extremeBucketValue},
		{"a duration has no nan: the plain gate", `sum by (app) (max_over_time({app="x"} | unwrap duration(b) | __error__="" [1m]))`, "/select/logsql/stats_query_range", translator.UnwrapGateFor("b", "duration") + " | stats by (app) max(__lvp_v)"},
		// Without the error filter the gate also counts the rejected values.
		{"native range, counted", `sum by (app) (max_over_time({app="x"} | unwrap b [1m]))`, "/select/logsql/stats_query_range", unwrapCountedGate("b", "") + nativeMaxText},
		{"bare parser buckets, counted", `max_over_time({app="x"} | logfmt | unwrap b [2m])`, "/select/logsql/stats_query_range", unwrapCountedGate("b", "") + " | stats by (_stream, __lvp_bad) " + maxBucketStats + " " + extremeBucketUnpack + " | stats by (_stream, __lvp_bad) " + extremeBucketValue},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, fake := newUnwrapFakeVL(t, nil)
			p := newSlidingTestProxy(t, srv.URL)
			params := url.Values{"query": {tc.query}, "start": {strconv.FormatInt(t0.UnixNano(), 10)}, "end": {strconv.FormatInt(t0.Add(10*time.Minute).UnixNano(), 10)}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("%d %s", rec.Code, rec.Body.String())
			}
			if q := fake.query(tc.path); !strings.Contains(q, tc.want) {
				t.Fatalf("expected %q in the VictoriaLogs query, got %q", tc.want, q)
			}
		})
	}
}

// A tumbling window (range == step) of rate_counter, which VictoriaLogs has no
// exact stats for, is answered by the raw evaluator, which converts duration()
// and bytes() with Go's own functions, as it is for a sliding one: the gate's
// own math pipe must not make the query look like a rate pipeline the native
// stats route can run.
func TestUnwrapTumblingWindowsKeepTheRawEvaluator(t *testing.T) {
	t0 := time.Unix(1700000400, 0).UTC()
	rows := []string{
		unwrapRow(t0.Add(10*time.Second), map[string]string{"n": "10", "d": "1m30s"}),
		unwrapRow(t0.Add(20*time.Second), map[string]string{"n": "20", "d": "30s"}),
		unwrapRow(t0.Add(30*time.Second), map[string]string{"n": "30", "d": "15s"}),
	}
	for _, tc := range []struct{ name, query, want string }{
		{"rate_counter", `rate_counter({app="x"} | unwrap n [1m])`, "0.3333333333333333"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, fake := newUnwrapFakeVL(t, rows)
			p := newSlidingTestProxy(t, srv.URL)
			got := unwrapRangeValues(t, p, tc.query, t0.Add(time.Minute), t0.Add(time.Minute), time.Minute)
			if len(got) != 1 || got[0] != tc.want {
				t.Fatalf("got %v, want [%s]", got, tc.want)
			}
			if q := fake.query("/select/logsql/stats_query_range"); q != "" {
				t.Fatalf("expected the raw evaluator, VictoriaLogs was asked for stats: %q", q)
			}
			if q := fake.query("/select/logsql/query"); q == "" || strings.Contains(q, translator.UnwrapValueAlias) {
				t.Fatalf("expected the raw evaluator on the ungated query, got %q", q)
			}
		})
	}
}

// quantile_over_time grouped by fields reads VictoriaLogs' row counts of the
// gate's converted value (duration() and bytes() in Loki's syntax, rejected
// values counted apart), tumbling or sliding, and never the rows themselves.
// Per-stream quantiles stay on the raw evaluator
// (TestQuantileHistogramDifferential).
func TestUnwrapQuantileReadsValueCounts(t *testing.T) {
	t0 := time.Unix(1700000400, 0).UTC()
	for _, tc := range []struct {
		name, query, gate, by, want string
	}{
		{"tumbling", `quantile_over_time(0.5, {app="x"} | unwrap n [1m]) by (app)`, unwrapCountedGate("n", ""), "app, ", "20"},
		{"sliding", `quantile_over_time(0.5, {app="x"} | unwrap n [2m]) by (app)`, unwrapCountedGate("n", ""), "app, ", "20"},
		{"summed", `sum by (app) (quantile_over_time(0.5, {app="x"} | unwrap n [1m]) by (app))`, unwrapCountedGate("n", ""), "app, ", "20"},
		{"duration", `quantile_over_time(0.5, {app="x"} | unwrap duration(n) [1m]) by (app)`, unwrapCountedGate("n", "duration"), "app, ", "20"},
		{"bytes", `quantile_over_time(0.5, {app="x"} | unwrap bytes(n) [1m]) by (app)`, unwrapCountedGate("n", "bytes"), "app, ", "20"},
		{"duration_seconds", `quantile_over_time(0.5, {app="x"} | unwrap duration_seconds(n) [1m]) by (app)`, unwrapCountedGate("n", "duration"), "app, ", "20"},
		{"summed duration_seconds", `sum by (app) (quantile_over_time(0.5, {app="x"} | unwrap duration_seconds(n) [1m]) by (app))`, unwrapCountedGate("n", "duration"), "app, ", "20"},
		{"error filter", `quantile_over_time(0.5, {app="x"} | unwrap n | __error__="" [1m]) by (app)`, unwrapCountedGateMode("n", "", false), "app, ", "20"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			emu := &vlemu.Emulator{T: t, Field: "n"}
			for _, sec := range []int{10, 20, 30} {
				emu.Rows = append(emu.Rows, vlemu.Row{TS: t0.Add(time.Duration(sec) * time.Second).UnixNano(), Stream: `{app="x"}`, Value: float64(sec)})
			}
			srv := httptest.NewServer(emu.Handler())
			defer srv.Close()
			p := newSlidingTestProxy(t, srv.URL)
			got := unwrapRangeValues(t, p, tc.query, t0.Add(time.Minute), t0.Add(time.Minute), time.Minute)
			if len(got) != 1 || got[0] != tc.want {
				t.Fatalf("got %v, want [%s]", got, tc.want)
			}
			queries := emu.EndpointCalls("/select/logsql/stats_query_range")
			if len(queries) != 1 || !strings.Contains(queries[0], tc.gate+" | stats by ("+tc.by+translator.UnwrapValueAlias) || !strings.HasSuffix(queries[0], ") count() as "+quantileCountName) {
				t.Fatalf("expected the value counts behind the gate, got %q", queries)
			}
			if q := emu.EndpointCalls("/select/logsql/query"); len(q) != 0 {
				t.Fatalf("quantile read raw rows: %q", q)
			}
		})
	}
}

// rate over an unwrapped label is the sum of its values per second, not a line rate: a
// sliding window asks VictoriaLogs for buckets of the converted sum, with the
// sample count as presence, and divides the window's sum by its seconds.
func TestUnwrapRateSlidingWindowSumsBuckets(t *testing.T) {
	t0 := time.Unix(1700000400, 0).UTC()
	srv, fake := newUnwrapFakeVL(t, nil)
	p := newSlidingTestProxy(t, srv.URL)
	params := url.Values{"query": {`sum by (app) (rate({app="x"} | unwrap n [2m]))`}, "start": {strconv.FormatInt(t0.UnixNano(), 10)}, "end": {strconv.FormatInt(t0.Add(10*time.Minute).UnixNano(), 10)}, "step": {"60"}}
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("%d %s", rec.Code, rec.Body.String())
	}
	want := unwrapCountedGate("n", "") + " | stats by (app, __lvp_bad) sum(__lvp_v) as c, count() as __sample_count"
	if q := fake.query("/select/logsql/stats_query_range"); !strings.Contains(q, want) {
		t.Fatalf("expected %q in the VictoriaLogs query, got %q", want, q)
	}
	if q := fake.query("/select/logsql/query"); q != "" {
		t.Fatalf("a sliding unwrap rate is answered from buckets, not rows: %q", q)
	}
}

func TestUnwrapRateWindowIsSumPerSecond(t *testing.T) {
	t0 := time.Unix(1700000400, 0).UTC()
	series := map[string]manualSeriesSamples{"a": {
		Metric: map[string]string{"app": "x"},
		// Buckets (edge, edge+60s] labelled by their left edge: 30 in the first
		// minute, 90 in the third, none in the second.
		Samples:        []rangeMetricSample{{ts: t0.UnixNano(), value: 30}, {ts: t0.Add(2 * time.Minute).UnixNano(), value: 90}},
		PresentBuckets: []int64{t0.UnixNano(), t0.Add(2 * time.Minute).UnixNano()},
	}}
	body, err := buildHitsRangeMetricMatrix("unwrap_rate", series, t0.Add(2*time.Minute), t0.Add(4*time.Minute), time.Minute, 2*time.Minute, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	var resp struct {
		Data struct {
			Result []struct {
				Values [][]any `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, v := range resp.Data.Result[0].Values {
		got = append(got, fmt.Sprintf("%v=%v", v[0], v[1]))
	}
	// t0+2m: window (t0, t0+2m] holds the buckets at t0 (30) and t0+1m (none): 30/120.
	// t0+3m: (t0+1m, t0+3m] holds the buckets at t0+1m (none) and t0+2m (90): 90/120.
	// t0+4m: (t0+2m, t0+4m] holds the buckets at t0+2m (90) and t0+3m (none): 90/120.
	want := []string{
		fmt.Sprintf("%v=0.25", float64(t0.Add(2*time.Minute).Unix())),
		fmt.Sprintf("%v=0.75", float64(t0.Add(3*time.Minute).Unix())),
		fmt.Sprintf("%v=0.75", float64(t0.Add(4*time.Minute).Unix())),
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("got %v, want %v", got, want)
	}
}

// One infinite sample must not turn every later window into NaN, as a prefix sum
// would: each window is summed on its own.
func TestUnwrapRateWindowWithInfinityStaysLocal(t *testing.T) {
	t0 := time.Unix(1700000400, 0).UTC()
	step := time.Minute
	series := map[string]manualSeriesSamples{"a": {
		Metric:         map[string]string{"app": "x"},
		Samples:        []rangeMetricSample{{ts: t0.UnixNano(), value: math.Inf(1)}, {ts: t0.Add(2 * step).UnixNano(), value: 60}},
		PresentBuckets: []int64{t0.UnixNano(), t0.Add(2 * step).UnixNano()},
	}}
	body, err := buildHitsRangeMetricMatrix("unwrap_rate", series, t0.Add(step), t0.Add(3*step), step, step, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(body), `"+Inf"`) {
		t.Fatalf("the window holding the infinity must be +Inf: %s", body)
	}
	if !strings.Contains(string(body), `"1"`) {
		t.Fatalf("the later window holds 60 over 60s = 1, not NaN: %s", body)
	}
}

// The bytes() gate reads its value with an extract_regexp pipe; that must not make
// the query one with parser stages, which would send it to the raw evaluator.
func TestUnwrapGateIsNotAParserStage(t *testing.T) {
	base := `{app="a"} | unpack_logfmt | filter __error__:=""`
	for _, conv := range []string{"", "duration", "bytes"} {
		if queryUsesParserStages(base + translator.UnwrapGateFor("f", conv)) {
			t.Errorf("conv %q: the gate counts as a parser stage", conv)
		}
	}
	if !queryUsesParserStages(base + ` | extract_regexp "x" from y` + translator.UnwrapGateFor("f", "bytes")) {
		t.Error("a real extract_regexp before the gate must still count")
	}
}

// Loki converts duration_seconds() as duration(). Every route of the proxy (native range,
// bare-parser buckets, sliding and tumbling windows, the raw evaluators, an
// instant query) must therefore send VictoriaLogs the very queries it sends for
// duration(), gate and conversion-error counter included, and answer the same.
// conformance: semantics/unwrap-duration-seconds, loki_api_v1_query_range, loki_api_v1_query
func TestUnwrapDurationSecondsRoutesLikeDuration(t *testing.T) {
	t0 := time.Unix(1700000400, 0).UTC()
	rows := []string{
		unwrapRow(t0.Add(10*time.Second), map[string]string{"d": "250ms"}),
		unwrapRow(t0.Add(20*time.Second), map[string]string{"d": "1.5s"}),
		unwrapRow(t0.Add(30*time.Second), map[string]string{"d": "1h"}),
	}
	for _, shape := range []string{
		`sum by (app) (sum_over_time({app="x"} | unwrap %s(d) [1m]))`,
		`sum by (app) (sum_over_time({app="x"} | logfmt | unwrap %s(d) [1m]))`,
		`sum by (app) (max_over_time({app="x"} | json | unwrap %s(d) [2m]))`,
		`sum(sum_over_time({app="x"} | logfmt | unwrap %s(d) [5m]))`,
		`max_over_time({app="x"} | logfmt | unwrap %s(d) [2m])`,
		`avg_over_time({app="x"} | logfmt | unwrap %s(d) [1m])`,
		`sum by (app) (rate({app="x"} | unwrap %s(d) [2m]))`,
		`sum(rate({app="x"} | logfmt | unwrap %s(d) [1m]))`,
		`rate_counter({app="x"} | unwrap %s(d) [1m])`,
		`quantile_over_time(0.5, {app="x"} | unwrap %s(d) [1m])`,
		`quantile_over_time(0.5, {app="x"} | logfmt | unwrap %s(d) [2m])`,
		`stddev_over_time({app="x"} | unwrap %s(d) [1m])`,
	} {
		t.Run(shape, func(t *testing.T) {
			type outcome struct {
				code int
				body string
				vl   []unwrapFakeCall
			}
			run := func(conv string, instant bool) outcome {
				srv, fake := newUnwrapFakeVL(t, rows)
				p := newSlidingTestProxy(t, srv.URL)
				query := strings.Replace(shape, "%s", conv, 1)
				params := url.Values{"query": {query}, "time": {strconv.FormatInt(t0.Add(time.Minute).UnixNano(), 10)}}
				path, handler := "/loki/api/v1/query", p.handleQuery
				if !instant {
					params = url.Values{"query": {query}, "start": {strconv.FormatInt(t0.UnixNano(), 10)}, "end": {strconv.FormatInt(t0.Add(10*time.Minute).UnixNano(), 10)}, "step": {"60"}}
					path, handler = "/loki/api/v1/query_range", p.handleQueryRange
				}
				rec := httptest.NewRecorder()
				handler(rec, httptest.NewRequest(http.MethodGet, path+"?"+params.Encode(), nil))
				fake.mu.Lock()
				defer fake.mu.Unlock()
				return outcome{rec.Code, rec.Body.String(), append([]unwrapFakeCall(nil), fake.calls...)}
			}
			for _, instant := range []bool{false, true} {
				want, got := run("duration", instant), run("duration_seconds", instant)
				if got.code != want.code || got.body != want.body {
					t.Errorf("instant=%v: answer differs\n duration_seconds: %d %s\n duration:         %d %s", instant, got.code, got.body, want.code, want.body)
				}
				if len(got.vl) != len(want.vl) {
					t.Fatalf("instant=%v: %d VictoriaLogs calls, duration() makes %d", instant, len(got.vl), len(want.vl))
				}
				gated := false
				for i := range got.vl {
					if got.vl[i] != want.vl[i] {
						t.Errorf("instant=%v: VictoriaLogs call %d differs\n duration_seconds: %v\n duration:         %v", instant, i, got.vl[i], want.vl[i])
					}
					gated = gated || strings.Contains(got.vl[i].query, translator.UnwrapGateFor("d", "duration")) ||
						strings.Contains(got.vl[i].query, unwrapCountedGate("d", "duration"))
					if strings.Contains(got.vl[i].query, "duration_seconds") {
						t.Errorf("the wrapper must not reach VictoriaLogs: %q", got.vl[i].query)
					}
				}
				// The raw evaluators read the rows and convert them in the proxy.
				raw := false
				for _, c := range got.vl {
					raw = raw || c.path == "/select/logsql/query"
				}
				if !gated && !raw {
					t.Errorf("instant=%v: neither the duration gate nor a raw read: %v", instant, got.vl)
				}
			}
		})
	}
}

// The stats a range up to the step or an instant query sends for min, max, first and last over time of an unwrapped
// label whose gate keeps the value's text pick the row with its text: per group, and per group of the outer labels
// over the series' rows. Any other stats keep their text.
//
// conformance: semantics/min-max-over-time-loki-digits-stats-route
func TestUnwrapTextQueryPicksTheRowsText(t *testing.T) {
	plain := `job:="md" | unpack_logfmt fields (v, pod)` + translator.UnwrapGateFor("v", "")
	duration := `job:="md" | unpack_logfmt fields (v, pod)` + translator.UnwrapGateFor("v", "duration")
	first := ` | stats by (pod) row_min(_time, __lvp_v) as __lvp_inner | unpack_json from __lvp_inner fields (__lvp_v) | math __lvp_v as __lvp_inner`
	series := ` | stats by (pod, __lvp_sid) `
	pick := func(by, fn string) string {
		return ` | stats ` + by + fn + `, __lvp_v, __lvp_n) as __lvp_inner | unpack_json from __lvp_inner fields (__lvp_v, __lvp_n) | filter __lvp_n:*`
	}
	text := func(by string) string { return ` | stats ` + by + `max(__lvp_n) as c` }
	outer := func(by, fn string) string {
		return ` | stats ` + by + fn + `(__lvp_v, __lvp_n) as __lvp_inner | unpack_json from __lvp_inner fields (__lvp_n) | filter __lvp_n:*` + text(by)
	}
	for _, tc := range []struct {
		name, query, want, bucket string
	}{
		{"min by", plain + ` | stats by (pod) min(__lvp_v)`, plain + pick("by (pod) ", "row_min(__lvp_v") + text("by (pod) "), minBucketStats},
		{"max", plain + ` | stats max(__lvp_v)`, plain + pick("", "row_max(__lvp_v") + text(""), maxBucketStats},
		{"first by", plain + first + ` | stats by (pod) max(__lvp_inner)`, plain + pick("by (pod) ", "row_min(_time") + text("by (pod) "), ""},
		{"last by", plain + strings.ReplaceAll(first, "row_min", "row_max") + ` | stats by (pod) max(__lvp_inner)`, plain + pick("by (pod) ", "row_max(_time") + text("by (pod) "), ""},
		{"max by (pod) of min", plain + series + `min(__lvp_v) as __lvp_inner | math __lvp_inner as __lvp_inner | stats by (pod) max(__lvp_inner)`,
			plain + pick("by (pod, __lvp_sid) ", "row_min(__lvp_v") + outer("by (pod) ", "row_max"), ""},
		{"min of last", plain + series + `row_max(_time, __lvp_v) as __lvp_inner | unpack_json from __lvp_inner fields (__lvp_v) | math __lvp_v as __lvp_inner | math __lvp_inner as __lvp_inner | stats min(__lvp_inner)`,
			plain + pick("by (pod, __lvp_sid) ", "row_max(_time") + outer("", "row_min"), ""},
		// Kept: a conversion, another function, another outer aggregation, a second stats pipe of other groups, a pipe
		// after the stats, an empty grouping the lowering writes as `by ()`.
		{"duration", duration + ` | stats by (pod) min(__lvp_v)`, "", ""},
		{"duration under max", duration + series + `min(__lvp_v) as __lvp_inner | math __lvp_inner as __lvp_inner | stats by (pod) max(__lvp_inner)`, "", ""},
		{"sum", plain + ` | stats by (pod) sum(__lvp_v)`, "", ""},
		{"avg of min", plain + series + `min(__lvp_v) as __lvp_inner | math __lvp_inner as __lvp_inner | stats by (pod) avg(__lvp_inner)`, "", ""},
		{"max of min of another field", plain + series + `min(__lvp_v) as __lvp_inner | math __lvp_inner as __lvp_inner | stats by (pod) max(x)`, "", ""},
		{"max of min, a pipe after", plain + series + `min(__lvp_v) as __lvp_inner | math __lvp_inner as __lvp_inner | stats by (pod) max(__lvp_inner) | sort by (pod)`, "", ""},
		{"max of min, no math", plain + series + `min(__lvp_v) as __lvp_inner | stats by (pod) max(__lvp_inner)`, "", ""},
		{"max by () of min", plain + series + `min(__lvp_v) as __lvp_inner | math __lvp_inner as __lvp_inner | stats by () max(__lvp_inner)`, "", ""},
		{"first, other groups", plain + first + ` | stats max(__lvp_inner)`, "", ""},
		{"min, a pipe after", plain + ` | stats by (pod) min(__lvp_v) | sort by (pod)`, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spec, ok := statsSpecOf(statsQueryOf(tc.query))
			if !ok {
				t.Fatalf("no stats spec of %q", tc.query)
			}
			got, bucket, ok := unwrapTextQuery(tc.query[:len(spec.BaseQuery)], tc.query[len(spec.BaseQuery):], spec)
			if tc.want == "" {
				if ok {
					t.Fatalf("rewritten: %q", got)
				}
				return
			}
			if !ok || got != tc.want || bucket != tc.bucket {
				t.Fatalf("got %v %q %q\nwant %q %q", ok, got, bucket, tc.want, tc.bucket)
			}
		})
	}
	if _, _, ok := unwrapTextQuery(`job:="md"`, "", statsCompatSpec{Func: "sum"}); ok {
		t.Fatal("a sum rewritten")
	}
}

// A folded read of min or max over time picks each series' row of a bucket with its text into the bucket's column.
//
// conformance: semantics/min-max-over-time-loki-digits-stats-route
func TestExtremeFoldPickReadsTheText(t *testing.T) {
	for pick, fn := range map[string]string{minBucketStats: "row_min", maxBucketStats: "row_max"} {
		stats, picked := extremeFoldPick(pick, "c")
		var b strings.Builder
		b.WriteString(stats[0].Func.String() + " as " + stats[0].Alias)
		for _, p := range picked {
			b.WriteString(" " + p.String())
		}
		want := fn + `(__lvp_v, __lvp_v, __lvp_n) as __lvp_inner | unpack_json from __lvp_inner fields (__lvp_v, __lvp_n) | format "<__lvp_n>" as c`
		if b.String() != want {
			t.Errorf("%s: %s\nwant %s", fn, b.String(), want)
		}
	}
}

// A read of picked values' text answers each value as Loki writes the number it parses: the spellings a line holds
// (and a negative zero, which Loki reads as 0) are written again, a text that is no number and any other read are
// left as they are.
//
// conformance: semantics/min-max-over-time-loki-digits-stats-route
func TestRespellTextPickValues(t *testing.T) {
	body := []byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"pod":"a"},"values":[[1,"5.0"],[2,"1e3"],[3,"+5"],[4,".5"],[5,"0x1p-2"],[6,"INF"],[7,"-0"],[8,"0.42857142857142855"],[9,"1e400"],[10,"x"],[11,7]]},` +
		`{"metric":{"pod":"b"},"value":[12,"-Infinity"]}]}}`)
	want := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"pod":"a"},"values":[[1,"5"],[2,"1000"],[3,"5"],[4,"0.5"],[5,"0.25"],[6,"+Inf"],[7,"0"],[8,"0.42857142857142855"],[9,"+Inf"],[10,"x"],[11,7]]},` +
		`{"metric":{"pod":"b"},"value":[12,"-Inf"]}]}}`
	if got := string(respellTextPickValues(withTextPickRead(context.Background(), ""), body)); got != want {
		t.Fatalf("got  %s\nwant %s", got, want)
	}
	if got := respellTextPickValues(context.Background(), body); string(got) != string(body) {
		t.Fatalf("a read without the pick changed: %s", got)
	}
	canonical := []byte(`{"data":{"result":[{"metric":{},"values":[[1,"5"],[2,"0.5"]]}]}}`)
	if got := respellStatsValues(canonical); &got[0] != &canonical[0] {
		t.Fatalf("an answer that changes nothing was written again: %s", got)
	}
	for _, bad := range []string{``, `{`, `{"data":{"result":[{"values":[[1]]}]}}`} {
		if got := respellStatsValues([]byte(bad)); string(got) != bad {
			t.Errorf("%q: %s", bad, got)
		}
	}
	if !extremePickRead(withTextPickRead(context.Background(), minBucketStats)) || extremePickRead(withTextPickRead(context.Background(), "")) {
		t.Fatal("the extreme pick mark")
	}
}
