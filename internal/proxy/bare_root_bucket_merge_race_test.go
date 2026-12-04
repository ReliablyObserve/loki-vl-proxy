package proxy

import (
	"context"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// The raw read that races the bucket merge's probes (bare_root_bucket_merge.go): whichever finishes first, the
// request's answer is the one the raw evaluator gives without the merge, or the merge's own.

// rawReadOf is a raw read that waits for release (or its context) and then answers series, err.
func rawReadOf(release <-chan struct{}, series []bareParserMetricSeries, err error, sawCancel *atomic.Bool) rawBareReadFunc {
	return func(ctx context.Context) ([]bareParserMetricSeries, error) {
		select {
		case <-release:
			return series, err
		case <-ctx.Done():
			if sawCancel != nil {
				sawCancel.Store(true)
			}
			return nil, ctx.Err()
		}
	}
}

// okBackend answers every call with an empty JSON object, for tests that need a proxy but no data.
func okBackend(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{}`)) }))
	t.Cleanup(srv.Close)
	return srv
}

// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootProbeRace(t *testing.T) {
	p := newTestProxy(t, okBackend(t).URL)
	ctx := context.Background()
	answer := []bareParserMetricSeries{{metric: map[string]string{"app": "a"}}}
	closed := make(chan struct{})
	close(closed)

	t.Run("no raw read: the probe alone", func(t *testing.T) {
		v, decides := p.rootProbeRace(ctx, nil, func(context.Context) string { return rootTooLarge })
		if v != rootTooLarge || decides {
			t.Fatalf("got %q %v", v, decides)
		}
	})
	t.Run("the probe first: its verdict, the read still running", func(t *testing.T) {
		release := make(chan struct{})
		raw := p.startRawBareRead(ctx, rawReadOf(release, answer, nil, nil))
		v, decides := p.rootProbeRace(ctx, raw, func(context.Context) string { return "" })
		if v != "" || decides || raw.finished() {
			t.Fatalf("got %q %v finished=%v", v, decides, raw.finished())
		}
		raw.stop()
	})
	t.Run("an answer first decides, and the probe is stopped", func(t *testing.T) {
		raw := p.startRawBareRead(ctx, rawReadOf(closed, answer, nil, nil))
		var probeStopped atomic.Bool
		v, decides := p.rootProbeRace(ctx, raw, func(ctx context.Context) string {
			<-ctx.Done()
			probeStopped.Store(true)
			return rootLabelsUnproven
		})
		if !decides || v != "" || !probeStopped.Load() {
			t.Fatalf("got %q %v, probe stopped %v", v, decides, probeStopped.Load())
		}
		series, err := p.rawBareResult(ctx, raw, nil)
		if err != nil || !reflect.DeepEqual(series, answer) {
			t.Fatalf("result %v %v", series, err)
		}
	})
	for name, err := range map[string]error{
		"the series limit":        &seriesLimitError{},
		"a rejected query":        errors.New("bad query"),
		"a failed raw request":    errVLBodyNotJSON,
		"the buffered body limit": newManualMetricResponseTooLarge(10),
		"the decoded body limit":  newBackendBodyTooLarge(10),
		"the row limit":           manualRowLimitError(5),
	} {
		t.Run(name+" first waits for the probe", func(t *testing.T) {
			raw := p.startRawBareRead(ctx, rawReadOf(closed, nil, err, nil))
			<-raw.done
			v, decides := p.rootProbeRace(ctx, raw, func(context.Context) string { return rootTooLarge })
			if decides || v != rootTooLarge {
				t.Fatalf("got %q %v: an error of the raw read must leave the stats read its chance", v, decides)
			}
			if _, got := p.rawBareResult(ctx, raw, nil); got != err {
				t.Fatalf("the raw read's error is %v, want %v", got, err)
			}
		})
	}
	t.Run("a panicking probe sends the request to the raw evaluator", func(t *testing.T) {
		release := make(chan struct{})
		raw := p.startRawBareRead(ctx, rawReadOf(release, answer, nil, nil))
		v, decides := p.rootProbeRace(ctx, raw, func(context.Context) string { panic("probe") })
		if v != rootNotRoot || decides {
			t.Fatalf("got %q %v", v, decides)
		}
		close(release)
		if series, err := p.rawBareResult(ctx, raw, nil); err != nil || len(series) != 1 {
			t.Fatalf("result %v %v", series, err)
		}
	})
	t.Run("stop cancels the read and waits for it", func(t *testing.T) {
		var cancelled atomic.Bool
		raw := p.startRawBareRead(ctx, rawReadOf(make(chan struct{}), answer, nil, &cancelled))
		raw.stop()
		if !raw.finished() || !cancelled.Load() {
			t.Fatalf("finished %v cancelled %v", raw.finished(), cancelled.Load())
		}
	})
	t.Run("a panic of the read is raised on the request's goroutine when used", func(t *testing.T) {
		raw := p.startRawBareRead(ctx, func(context.Context) ([]bareParserMetricSeries, error) { panic("raw") })
		<-raw.done
		if !raw.rawReadDecides() {
			t.Fatal("a panicked read must decide")
		}
		defer func() {
			if recover() == nil {
				t.Fatal("the panic was lost")
			}
		}()
		_, _ = p.rawBareResult(ctx, raw, nil)
	})
	t.Run("no speculative read: the result reads now", func(t *testing.T) {
		series, err := p.rawBareResult(ctx, nil, func(context.Context) ([]bareParserMetricSeries, error) { return answer, nil })
		if err != nil || len(series) != 1 {
			t.Fatalf("result %v %v", series, err)
		}
	})
	counts := shadowCounts(t, p)
	if counts["speculative_started RangeAgg root raw read"] == 0 || counts["speculative_used RangeAgg root raw read"] == 0 {
		t.Fatalf("speculative reads not counted: %v", counts)
	}
}

// The bounds of the stats answer, and the tail of the window the first count reads.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootSeriesBounds(t *testing.T) {
	for _, tc := range []struct {
		rows, buckets int64
		results       int
		want          int64
	}{
		{0, 66, 1, (64 << 20) / (66 * 12)},             // rows unknown: the body limit only
		{21_289, 66, 3, 21_289 * 160 / 198},            // a stddev at 1h over a series per line: the raw read is cheaper
		{21_289, 66, 1, 21_289 * 160 / 66},             // a first at 1h over a series per line: the rows fit (served)
		{1_000_000, 1445, 2, (64 << 20) / (1445 * 24)}, // 24h at a minute: the body limit
		{5, 0, 0, 5 * 160},                             // a degenerate grid counts as one bucket and one result
	} {
		if got := rootMaxSeries(tc.rows, tc.buckets, tc.results); got != tc.want {
			t.Errorf("rootMaxSeries(%d, %d, %d) = %d, want %d", tc.rows, tc.buckets, tc.results, got, tc.want)
		}
	}
	for _, tc := range []struct {
		most, rows int64
		want       float64
	}{
		{1000, 0, 1}, {1000, 2001, 1}, {1000, 1500, 1}, {1000, 100_000, 2001.0 / 100_000},
	} {
		if got := rootTailShare(tc.most, tc.rows); got != tc.want {
			t.Errorf("rootTailShare(%d, %d) = %v, want %v", tc.most, tc.rows, got, tc.want)
		}
	}
	if rootCostRows(rootRaceRows-1) != 0 || rootCostRows(rootRaceRows) != rootRaceRows {
		t.Error("rootCostRows does not switch the cost bound on at rootRaceRows")
	}
	if rootSpeculates(rootSpeculateRows-1) || !rootSpeculates(rootSpeculateRows) {
		t.Error("rootSpeculates does not start at rootSpeculateRows")
	}
}

// FuzzRootSeriesBounds holds the bounds' arithmetic on any input: no negative bound, a share in (0, 1].
func FuzzRootSeriesBounds(f *testing.F) {
	f.Add(int64(21_289), int64(66), 3)
	f.Add(int64(0), int64(0), 0)
	f.Add(int64(1)<<40, int64(11_000), 3)
	f.Fuzz(func(t *testing.T, rows, buckets int64, results int) {
		if rows < 0 || rows > 1<<50 || buckets < 0 || buckets > 11_000 || results < 0 || results > 8 {
			return // the request bounds keep every input in these ranges (rows: a field's hits; buckets: Loki's points)
		}
		most := rootMaxSeries(rows, buckets, results)
		if most < 0 {
			t.Fatalf("rootMaxSeries(%d, %d, %d) = %d", rows, buckets, results, most)
		}
		share := rootTailShare(most, rows)
		if share <= 0 || share > 1 {
			t.Fatalf("rootTailShare(%d, %d) = %v", most, rows, share)
		}
	})
}

// The series probe proves a window of a series per row too large from the tail alone, keeps a window of few series
// without a whole count, and counts the whole window only when the tail leaves it open.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootSeriesProbeTail(t *testing.T) {
	from := time.Unix(1_800_000_000, 0)
	to := from.Add(6 * time.Hour)
	type answer struct {
		u, n   string
		status int
	}
	serve := func(tail, whole answer) (*httptest.Server, *int, *int) {
		tails, wholes := new(int), new(int)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			a := tail
			if r.Form.Get("start") == formatVLTimestamp(from.UTC().Format(time.RFC3339Nano)) {
				a = whole
				*wholes++
			} else {
				*tails++
			}
			w.WriteHeader(a.status)
			_, _ = w.Write([]byte(`{"u":"` + a.u + `","n":"` + a.n + "\"}\n"))
		}))
		t.Cleanup(srv.Close)
		return srv, tails, wholes
	}
	const rows = 300_000 // most = 42,366 (the body limit, 66 buckets x 2 results)
	for _, tc := range []struct {
		name          string
		tail, whole   answer
		want          string
		tails, wholes int
	}{
		{"a series per row: the tail proves it", answer{"84000", "84000", 200}, answer{"300000", "300000", 200}, rootTooLarge, 1, 0},
		{"few series: no whole count", answer{"18", "84000", 200}, answer{"18", "300000", 200}, "", 1, 0},
		{"the tail leaves it open, the whole fits", answer{"20000", "84733", 200}, answer{"40000", "300000", 200}, "", 1, 1},
		{"the tail leaves it open, the whole does not fit", answer{"20000", "84733", 200}, answer{"50000", "300000", 200}, rootTooLarge, 1, 1},
		{"a count that cannot be read is no verdict", answer{"", "", 500}, answer{"", "", 500}, "", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, tails, wholes := serve(tc.tail, tc.whole)
			p := newTestProxy(t, srv.URL)
			got := p.rootSeriesProbe(context.Background(), `app:="a" | unpack_json`, from, to, "amount", 66, avgBucketSum, rows)
			if got != tc.want || *tails != tc.tails || *wholes != tc.wholes {
				t.Fatalf("verdict %q (want %q), %d tail and %d whole counts (want %d, %d)", got, tc.want, *tails, *wholes, tc.tails, tc.wholes)
			}
		})
	}
	t.Run("rows that fit need no count", func(t *testing.T) {
		srv, tails, wholes := serve(answer{"1", "1", 200}, answer{"1", "1", 200})
		p := newTestProxy(t, srv.URL)
		if got := p.rootSeriesProbe(context.Background(), `app:="a" | unpack_json`, from, to, "amount", 66, avgBucketSum, 500); got != "" || *tails+*wholes != 0 {
			t.Fatalf("verdict %q with %d counts", got, *tails+*wholes)
		}
	})
}

// raceScenarioAnswer runs the scenario's query_range through a proxy over the emulator, with wrap around its backend,
// and returns the status and the answer with its series in label order.
func raceScenarioAnswer(t *testing.T, s dynWindowScenario, lowering bool, wrap func(http.Handler) http.Handler) (int, any, string) {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: s.rows, Field: "amount", Version: "v1.54.0"}
	backend := httptest.NewServer(wrap(emu.Handler()))
	defer backend.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	cfg.DisableQueryPlanLowering = !lowering
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	params := url.Values{"query": {s.query()}, "start": {strconv.FormatInt(s.start/1e9, 10)}, "end": {strconv.FormatInt(s.end/1e9, 10)},
		"step": {strconv.FormatInt(int64(s.step/time.Second), 10)}}
	res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+params.Encode(), map[string]string{"X-Scope-OrgID": "0"})
	var decoded any
	_ = stdjson.Unmarshal(res.Body.Bytes(), &decoded)
	sortMatrix(decoded)
	counts := shadowCounts(t, p)
	route := "merge"
	if counts["speculative_used RangeAgg root raw read"] > 0 {
		route = "raw"
	}
	return res.Code, decoded, route
}

// raceAnswerDiff is "" when two decoded answers are equal, values (numbers written as strings) to a relative 1e-9 (the
// merged and the raw evaluation sum in another order), else where they first differ.
func raceAnswerDiff(got, want any, at string) string {
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok || len(g) != len(w) {
			return fmt.Sprintf("%s: %v vs %v", at, got, want)
		}
		for k, v := range w {
			if d := raceAnswerDiff(g[k], v, at+"."+k); d != "" {
				return d
			}
		}
	case []any:
		g, ok := got.([]any)
		if !ok || len(g) != len(w) {
			return fmt.Sprintf("%s: %d items vs %d", at, len(g), len(w))
		}
		for i := range w {
			if d := raceAnswerDiff(g[i], w[i], fmt.Sprintf("%s[%d]", at, i)); d != "" {
				return d
			}
		}
	case string:
		g, _ := got.(string)
		x, errX := strconv.ParseFloat(g, 64)
		y, errY := strconv.ParseFloat(w, 64)
		if errX == nil && errY == nil {
			if math.Abs(x-y) <= 1e-9*math.Max(1, math.Max(math.Abs(x), math.Abs(y))) {
				return ""
			}
		}
		if g != w {
			return fmt.Sprintf("%s: %q vs %q", at, g, w)
		}
	default:
		if !reflect.DeepEqual(got, want) {
			return fmt.Sprintf("%s: %v vs %v", at, got, want)
		}
	}
	return ""
}

// slowed delays the backend calls match picks, or ends them when their caller leaves.
func slowed(match func(*http.Request) bool) func(http.Handler) http.Handler {
	return func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if match(r) {
				select {
				case <-time.After(400 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
			}
			h.ServeHTTP(w, r)
		})
	}
}

// Whichever of the raw read and the merge finishes first, the answer (status, series, values, and Loki's error for a
// value the conversion rejects) is the one the raw evaluator gives with the merge off: a raw read the merge cancelled
// leaves nothing in the request that changes it, and a raw read that answered first is taken as it is.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootBucketMergeRaceKeepsTheAnswer(t *testing.T) {
	oldRows, oldSpan := rootSpeculateRows, rootSpeculateSpan
	rootSpeculateRows, rootSpeculateSpan = 0, 0 // every request races
	t.Cleanup(func() { rootSpeculateRows, rootSpeculateSpan = oldRows, oldSpan })

	rawRead := func(r *http.Request) bool {
		if r.URL.Path != "/select/logsql/query" {
			return false
		}
		_ = r.ParseForm()
		return !strings.Contains(r.Form.Get("query"), "count_uniq_hash")
	}
	fieldListing := func(r *http.Request) bool { return r.URL.Path == "/select/logsql/field_names" }
	for _, fn := range []string{"avg_over_time", "first_over_time", "stddev_over_time"} {
		for _, data := range []string{"numbers", "a value the conversion rejects"} {
			for _, race := range []struct {
				name, route string
				wrap        func(http.Handler) http.Handler
			}{
				{"the raw read is slow", "merge", slowed(rawRead)},
				{"the probes are slow", "raw", slowed(fieldListing)},
			} {
				t.Run(fn+"/"+data+"/"+race.name, func(t *testing.T) {
					rnd := rand.New(rand.NewSource(11))
					s := generateDynWindowScenario(rnd, "", "", fn, "json")
					for hasSeriesTie(s) { // the value of a tie is each engine's own choice (TestBareRootBucketMergeMatchesReference)
						s = generateDynWindowScenario(rnd, "", "", fn, "json")
					}
					s.bare = true
					if data != "numbers" {
						row := dynWindowRow(s.start, "a", "json", map[string]string{"route": "/x"}, 0)
						row.Raw = "abc"
						row.Msg = strings.Replace(row.Msg, `"amount":0`, `"amount":"abc"`, 1)
						s.rows = append(s.rows, row)
					}
					wantCode, want, _ := raceScenarioAnswer(t, s, false, func(h http.Handler) http.Handler { return h })
					gotCode, got, route := raceScenarioAnswer(t, s, true, race.wrap)
					if diff := raceAnswerDiff(got, want, "$"); gotCode != wantCode || diff != "" {
						t.Fatalf("raced answer %d, want (lowering off) %d: %s", gotCode, wantCode, diff)
					}
					if wantCode == http.StatusOK && route != race.route {
						t.Fatalf("answered by the %s route, want the %s route", route, race.route)
					}
				})
			}
		}
	}
}

// The series limit is checked at the merge's first step, through the limit resolver (QuerySeries): a count of the
// series among the first twice-the-limit rows over the limit sends the request to the raw evaluator before any other
// read; a count within it, a count that cannot be read, a Logs Drilldown request (it keeps its first series on the
// raw route) and a limit the count would read too many rows for keep the merge.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootOverSeriesLimit(t *testing.T) {
	from := time.Unix(1_800_000_000, 0)
	to := from.Add(time.Hour)
	serve := func(u string, status int) (*httptest.Server, *[]string) {
		var queries []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			queries = append(queries, r.Form.Get("query"))
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"u":"` + u + `","n":"1002"}` + "\n"))
		}))
		t.Cleanup(srv.Close)
		return srv, &queries
	}
	const base = `app:="a" | unpack_json`
	for name, tc := range map[string]struct {
		u      string
		status int
		limit  int
		ctx    context.Context
		over   bool
		calls  int
	}{
		"more series than the limit":       {"501", 200, 500, context.Background(), true, 1},
		"within the limit":                 {"500", 200, 500, context.Background(), false, 1},
		"a count that cannot be read":      {"", 500, 500, context.Background(), false, 1},
		"a Logs Drilldown request":         {"501", 200, 500, context.WithValue(context.Background(), seriesLimitScopeKey{}, &seriesLimitScope{drilldown: true}), false, 0},
		"a limit too large to count under": {"20001", 200, rootFirstCountRows, context.Background(), false, 0},
	} {
		t.Run(name, func(t *testing.T) {
			srv, queries := serve(tc.u, tc.status)
			p := newTestProxy(t, srv.URL)
			p.maxStatsQuerySeries = tc.limit
			if over := p.rootOverSeriesLimit(tc.ctx, base, from, to); over != tc.over || len(*queries) != tc.calls {
				t.Fatalf("over %v after %d counts, want %v after %d", over, len(*queries), tc.over, tc.calls)
			}
			if tc.calls == 1 && !strings.Contains((*queries)[0], base+" | limit "+strconv.Itoa(2*tc.limit+2)+" | stats count_uniq_hash(__lvp_sid) as u, count() as n") {
				t.Fatalf("count query %q", (*queries)[0])
			}
		})
	}
}

// rootRun is one request through a proxy over the emulator: the status, the decoded answer (series in label order)
// and the request's lowering-shadow counts ("result construct" -> n).
func rootRun(t *testing.T, rows []vlemu.Row, lowering bool, seriesLimit int, wrap func(http.Handler) http.Handler, target string) (int, any, map[string]int) {
	t.Helper()
	return rootRunWith(t, rows, lowering, seriesLimit, wrap, target, nil)
}

// rootRunWith is rootRun with edit applied to the proxy's configuration.
func rootRunWith(t *testing.T, rows []vlemu.Row, lowering bool, seriesLimit int, wrap func(http.Handler) http.Handler, target string, edit func(*Config)) (int, any, map[string]int) {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}
	backend := httptest.NewServer(wrap(emu.Handler()))
	defer backend.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: seriesLimit}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	cfg.DisableQueryPlanLowering = !lowering
	if edit != nil {
		edit(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	res := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "0"})
	var decoded any
	_ = stdjson.Unmarshal(res.Body.Bytes(), &decoded)
	sortMatrix(decoded)
	return res.Code, decoded, shadowCounts(t, p)
}

// Every request the merge gives back answers what the raw evaluator answers with the merge off, and counts why: a
// grid over Loki's 11,000 points, a label filter after the parser, a stats read that fails, a window over the series
// limit (at the first step, query_range and instant alike, and with two keys Loki names alike: the raw evaluator counts
// Loki's series); an instant query is served from one bucket.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootBucketMergeAnswersAsTheRawEvaluator(t *testing.T) {
	rnd := rand.New(rand.NewSource(23))
	s := generateDynWindowScenario(rnd, "", "", "avg_over_time", "json")
	s.bare = true
	plain := func(h http.Handler) http.Handler { return h }
	failStats := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			if r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(r.Form.Get("query"), dynamicSeriesHashLabel) {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			h.ServeHTTP(w, r)
		})
	}
	rangeTarget := func(q string, step time.Duration, end int64) string {
		return "/loki/api/v1/query_range?" + url.Values{"query": {q}, "start": {strconv.FormatInt(s.start/1e9, 10)},
			"end": {strconv.FormatInt(end/1e9, 10)}, "step": {strconv.FormatInt(int64(step/time.Second), 10)}}.Encode()
	}
	instant := "/loki/api/v1/query?" + url.Values{"query": {s.query()}, "time": {strconv.FormatInt(s.end/1e9, 10)}}.Encode()
	// Many series (a request id on every line) for the series-limit rows.
	var many []vlemu.Row
	for i := 0; i < 40; i++ {
		ts := s.start - int64(time.Minute) + int64(i)*int64(time.Second)
		many = append(many, dynWindowRow(ts, "a", "json", map[string]string{"req": "r" + strconv.Itoa(i)}, float64(i)))
	}
	// Two keys Loki names alike, on lines of one stream.
	var colliding []vlemu.Row
	for i := 0; i < 6; i++ {
		key := []string{"a.b", "a_b"}[i%2]
		colliding = append(colliding, vlemu.Row{TS: s.start - int64(time.Minute) + int64(i)*int64(5*time.Second), Stream: `{app="dw",pod="a"}`,
			Labels: map[string]string{key: "x"}, Value: float64(i), Msg: `{"amount":` + strconv.Itoa(i) + `,"` + key + `":"x"}`})
	}
	collideTarget := rangeTarget(`avg_over_time({app="dw"} | json | unwrap amount [5m])`, time.Minute, s.start+int64(time.Minute))
	for _, tc := range []struct {
		name        string
		rows        []vlemu.Row
		limit       int
		wrap        func(http.Handler) http.Handler
		target      string
		wantCounted string
	}{
		// A 61 s window at a 60 s step reads 1 s buckets: over 4 h that is more than Loki's 11,000 points per series,
		// though the request's own points (240) are well within Loki's resolution check.
		{"a bucket grid over Loki's points", s.rows, 0, plain, rangeTarget(`avg_over_time({app="dw"} | json | unwrap amount [61s])`, time.Minute, s.start+int64(4*time.Hour)), "not_lowered " + rootWindowShort},
		{"a label filter after the parser", s.rows, 0, plain, rangeTarget(strings.Replace(s.query(), "| json |", `| json | route="/x" |`, 1), s.step, s.end), "not_lowered " + rootExposure},
		{"a stats read that fails", s.rows, 0, failStats, rangeTarget(s.query(), s.step, s.end), "not_lowered " + rootReadFailed},
		{"an instant query", s.rows, 0, plain, instant, "flipped " + rootServed},
		{"over the series limit", many, 20, plain, rangeTarget(s.query(), s.step, s.end), "not_lowered " + rootSeriesLimit},
		{"over the series limit, instant", many, 20, plain, "/loki/api/v1/query?" + url.Values{"query": {s.query()}, "time": {strconv.FormatInt(s.start/1e9, 10)}}.Encode(), "not_lowered " + rootSeriesLimit},
		// Keys Loki names alike (a.b and a_b are both a_b): two canonical values, one Loki series. At a limit of one the
		// count is over it, and the raw evaluator answers the one series, as Loki does, not the series-limit error.
		{"two keys Loki names alike, at a limit of one", colliding, 1, plain, collideTarget, "not_lowered " + rootSeriesLimit},
		// Under the limit, the stats read returns the two canonical values: their labels are one Loki series, so the
		// merge gives the request back and the raw evaluator answers the one series.
		{"two keys Loki names alike, under the limit", colliding, 0, plain, collideTarget, "not_lowered " + rootLabelsUnproven},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantCode, want, _ := rootRun(t, tc.rows, false, tc.limit, plain, tc.target)
			gotCode, got, counts := rootRun(t, tc.rows, true, tc.limit, tc.wrap, tc.target)
			if diff := raceAnswerDiff(got, want, "$"); gotCode != wantCode || diff != "" {
				t.Fatalf("answer %d, want (merge off) %d: %s", gotCode, wantCode, diff)
			}
			if counts[tc.wantCounted] == 0 {
				t.Fatalf("not counted as %q: %v", tc.wantCounted, counts)
			}
		})
	}
}

// The probe stages name their outcomes from the verdicts.
func TestRootStageOutcome(t *testing.T) {
	for verdict, want := range map[string]string{"": "proceed", rootTooLarge: "too_large", rootLabelsUnproven: "stored_fields", rootNotRoot: "other"} {
		if got := rootStageOutcome(verdict); got != want {
			t.Errorf("rootStageOutcome(%q) = %q, want %q", verdict, got, want)
		}
	}
}

// listing answers the field listings of the merge's first probe with names of hits each (the emulator lists none):
// the stream labels app and pod, VictoriaLogs' own fields and any extra stored field.
func listing(hits int, extra ...string) func(http.Handler) http.Handler {
	return func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/select/logsql/field_names":
				names := append([]string{"_msg", "_stream", "_time", "app", "pod", "level"}, extra...)
				var b strings.Builder
				b.WriteString(`{"values":[`)
				for i, n := range names {
					if i > 0 {
						b.WriteByte(',')
					}
					fmt.Fprintf(&b, `{"value":%q,"hits":%d}`, n, hits)
				}
				b.WriteString(`]}`)
				_, _ = w.Write([]byte(b.String()))
			case "/select/logsql/stream_field_names":
				_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1},{"value":"pod","hits":1}]}`))
			default:
				h.ServeHTTP(w, r)
			}
		})
	}
}

// A window of 1,000 rows and more races the raw read against the series probe: a probe that refuses the window (one
// series per line, a stats answer slower than the raw read) takes the raw read's answer; a raw read the size bound
// stops leaves the merge to serve a window of few series, and is stopped with the request: its answer is the raw
// evaluator's when that evaluator can hold the window (where it cannot, the merge answers and the raw evaluator would
// fail). A stored field the series value cannot hold sends the request to the raw evaluator at the first probe. Every
// other answer is the one the raw evaluator gives with the merge off.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootBucketMergeRacesLargeWindows(t *testing.T) {
	rnd := rand.New(rand.NewSource(29))
	s := generateDynWindowScenario(rnd, "", "", "stddev_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, 40*time.Second
	s.start -= s.start % int64(s.step)
	s.end = s.start + int64(time.Hour)
	spread := func(n int, labels func(i int) map[string]string) []vlemu.Row {
		var rows []vlemu.Row
		from, span := s.start-int64(s.window), s.end-s.start+int64(s.window)
		for i := 0; i < n; i++ {
			rows = append(rows, dynWindowRow(from+int64(i)*span/int64(n)+1, "a", "json", labels(i), float64(i%7)))
		}
		return rows
	}
	perLine := spread(1200, func(i int) map[string]string { return map[string]string{"req": "r" + strconv.Itoa(i)} })
	few := spread(1200, func(i int) map[string]string { return map[string]string{"route": []string{"/x", "/y"}[i%2]} })
	target := "/loki/api/v1/query_range?" + url.Values{"query": {s.query()}, "start": {strconv.FormatInt(s.start/1e9, 10)},
		"end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {"20"}}.Encode()
	smallRawBound := func(c *Config) { c.ExecutionLimits.BackendMaxBufferedResponseBytes = 64 << 10 }
	for _, tc := range []struct {
		name     string
		rows     []vlemu.Row
		wrap     func(http.Handler) http.Handler
		edit     func(*Config)
		wantEdit func(*Config) // the raw evaluator's configuration the answer is held to (edit when nil)
		count    []string
	}{
		{"one series per line: the raw read answers", perLine, listing(1200), nil, nil, []string{"speculative_started " + rootRawRead, "not_lowered " + rootTooLarge}},
		{"few series, the raw read over its bound: the merge serves", few, listing(1200), smallRawBound, func(*Config) {}, []string{"speculative_started " + rootRawRead, "flipped " + rootServed}},
		{"a stored field the series value cannot hold", few, listing(1200, "trace_id"), nil, nil, []string{"not_lowered " + rootLabelsUnproven}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantEdit := tc.wantEdit
			if wantEdit == nil {
				wantEdit = tc.edit
			}
			wantCode, want, _ := rootRunWith(t, tc.rows, false, 1_000_000, func(h http.Handler) http.Handler { return h }, target, wantEdit)
			gotCode, got, counts := rootRunWith(t, tc.rows, true, 1_000_000, tc.wrap, target, tc.edit)
			if diff := raceAnswerDiff(got, want, "$"); gotCode != wantCode || diff != "" {
				t.Fatalf("answer %d, want (merge off) %d: %s", gotCode, wantCode, diff)
			}
			for _, c := range tc.count {
				if counts[c] == 0 {
					t.Fatalf("not counted as %q: %v", c, counts)
				}
			}
		})
	}
}
