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
// without a whole count, and counts the whole window only when the tail leaves it open. A small count of the last
// rootFirstTailRows rows comes first and settles the clear windows (rootFirstTail).
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootSeriesProbeTail(t *testing.T) {
	from := time.Unix(1_800_000_000, 0)
	to := from.Add(6 * time.Hour)
	type answer struct {
		u, n   string
		status int
	}
	const rows = 300_000 // most = 42,366 (the body limit, 66 buckets x 2 results)
	firstFrom := to.Add(-time.Duration(float64(to.Sub(from)) * float64(rootFirstTailRows) / float64(rows)))
	serve := func(first, tail, whole answer) (*httptest.Server, *int, *int, *int) {
		firsts, tails, wholes := new(int), new(int), new(int)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			a := tail
			switch r.Form.Get("start") {
			case formatVLTimestamp(from.UTC().Format(time.RFC3339Nano)):
				a = whole
				*wholes++
			case formatVLTimestamp(firstFrom.UTC().Format(time.RFC3339Nano)):
				a = first
				*firsts++
			default:
				*tails++
			}
			w.WriteHeader(a.status)
			_, _ = w.Write([]byte(`{"u":"` + a.u + `","n":"` + a.n + "\"}\n"))
		}))
		t.Cleanup(srv.Close)
		return srv, firsts, tails, wholes
	}
	open := answer{"700", "2000", 200} // 700 series in 2,000 rows: neither few nor one a row
	for _, tc := range []struct {
		name                  string
		first, tail, whole    answer
		want                  string
		firsts, tails, wholes int
	}{
		{"a series per row: the first count proves it", answer{"2000", "2000", 200}, answer{"84000", "84000", 200}, answer{"300000", "300000", 200}, rootTooLarge, 1, 0, 0},
		{"few series: the first count lets it through", answer{"18", "2000", 200}, answer{"18", "84000", 200}, answer{"18", "300000", 200}, "", 1, 0, 0},
		{"open first count, a series per row: the tail proves it", open, answer{"84000", "84000", 200}, answer{"300000", "300000", 200}, rootTooLarge, 1, 1, 0},
		{"open first count, few series in the tail: no whole count", open, answer{"18", "84000", 200}, answer{"18", "300000", 200}, "", 1, 1, 0},
		{"the tail leaves it open, the whole fits", open, answer{"20000", "84733", 200}, answer{"40000", "300000", 200}, "", 1, 1, 1},
		{"the tail leaves it open, the whole does not fit", open, answer{"20000", "84733", 200}, answer{"50000", "300000", 200}, rootTooLarge, 1, 1, 1},
		{"a count that cannot be read is no verdict", answer{"", "", 500}, answer{"", "", 500}, answer{"", "", 500}, "", 1, 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, firsts, tails, wholes := serve(tc.first, tc.tail, tc.whole)
			p := newTestProxy(t, srv.URL)
			got := p.rootSeriesProbe(context.Background(), `app:="a" | unpack_json`, from, to, "amount", 66, avgBucketSum, rows)
			if got != tc.want || *firsts != tc.firsts || *tails != tc.tails || *wholes != tc.wholes {
				t.Fatalf("verdict %q (want %q), %d first, %d tail and %d whole counts (want %d, %d, %d)", got, tc.want, *firsts, *tails, *wholes, tc.firsts, tc.tails, tc.wholes)
			}
		})
	}
	t.Run("a tail of few rows needs no first count", func(t *testing.T) {
		// 1,445 buckets x 2 results over 6,000 rows: most = 332, so the tail count reads 665 rows and no first count
		// runs before it.
		srv, firsts, tails, wholes := serve(answer{"1", "1", 200}, answer{"1", "665", 200}, answer{"1", "6000", 200})
		p := newTestProxy(t, srv.URL)
		if got := p.rootSeriesProbe(context.Background(), `app:="a" | unpack_json`, from, to, "amount", 1445, avgBucketSum, 6_000); got != "" || *firsts != 0 || *tails != 1 || *wholes != 0 {
			t.Fatalf("verdict %q with %d first, %d tail and %d whole counts", got, *firsts, *tails, *wholes)
		}
	})
	t.Run("rows that fit need no count", func(t *testing.T) {
		srv, firsts, tails, wholes := serve(answer{"1", "1", 200}, answer{"1", "1", 200}, answer{"1", "1", 200})
		p := newTestProxy(t, srv.URL)
		if got := p.rootSeriesProbe(context.Background(), `app:="a" | unpack_json`, from, to, "amount", 66, avgBucketSum, 500); got != "" || *firsts+*tails+*wholes != 0 {
			t.Fatalf("verdict %q with %d counts", got, *firsts+*tails+*wholes)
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
				// A request the time chunks answer starts no raw read before its field probe: the raw read starts with the
				// window's rows known, beside the count over the window's tail when the first count leaves the window open
				// (rootRawReadUseful), so a slow field listing delays both and the merge answers. TestRootProbeRace and
				// TestBareRootBucketMergeRacesLargeWindows hold a raw read that answers.
				{"the field listing is slow", "merge", slowed(fieldListing)},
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
			if over, _ := p.rootOverSeriesLimit(tc.ctx, base, rootCountingGate{}, from, to); over != tc.over || len(*queries) != tc.calls {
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
// Loki's series); an instant query is served from one bucket. Two keys Loki names alike on different lines are served,
// their buckets folded into one series; both on one line are named from the line.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-alike-keys-merge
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
		key := []string{"zone.code", "zone_code"}[i%2]
		colliding = append(colliding, vlemu.Row{TS: s.start - int64(time.Minute) + int64(i)*int64(5*time.Second), Stream: `{app="dw",pod="a"}`,
			Labels: map[string]string{key: "x"}, Value: float64(i), Msg: `{"amount":` + strconv.Itoa(i) + `,"` + key + `":"x"}`})
	}
	// Two keys Loki names alike on one line: Loki keeps the first in line order, which the canonical value does not keep;
	// the merge names the line from its text (rootSameLineRows). The two hold one value: with the merge off (no
	// lowering) the raw evaluator keeps either key (map order); TestBareRootAlikeKeysMatchesLoki holds the line order
	// against Loki.
	var sameLine []vlemu.Row
	for i := 0; i < 6; i++ {
		sameLine = append(sameLine, vlemu.Row{TS: s.start - int64(time.Minute) + int64(i)*int64(5*time.Second), Stream: `{app="dw",pod="a"}`,
			Labels: map[string]string{"zone.code": "x", "zone_code": "x"}, Value: float64(i), Msg: `{"amount":` + strconv.Itoa(i) + `,"zone.code":"x","zone_code":"x"}`})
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
		{"a label filter before the parser", s.rows, 0, plain, rangeTarget(strings.Replace(s.query(), "| json |", `| route="/x" | json |`, 1), s.step, s.end), "not_lowered " + rootExposure},
		{"a label filter after the parser", s.rows, 0, plain, rangeTarget(strings.Replace(s.query(), "| json |", `| json | route="/x" |`, 1), s.step, s.end), "flipped " + rootServed},
		{"a stats read that fails", s.rows, 0, failStats, rangeTarget(s.query(), s.step, s.end), "not_lowered " + rootReadFailed},
		{"an instant query", s.rows, 0, plain, instant, "flipped " + rootServed},
		{"over the series limit", many, 20, plain, rangeTarget(s.query(), s.step, s.end), "not_lowered " + rootSeriesLimit},
		{"over the series limit, instant", many, 20, plain, "/loki/api/v1/query?" + url.Values{"query": {s.query()}, "time": {strconv.FormatInt(s.start/1e9, 10)}}.Encode(), "not_lowered " + rootSeriesLimit},
		// Keys Loki names alike (zone.code and zone_code are both zone_code): two canonical values, one Loki series. At a limit of one the
		// count is over it, and the raw evaluator answers the one series, as Loki does, not the series-limit error.
		{"two keys Loki names alike, at a limit of one", colliding, 1, plain, collideTarget, "not_lowered " + rootSeriesLimit},
		// Under the limit, the stats read returns the two canonical values: their labels are one Loki series, whose
		// buckets the merge folds into one (mergeAlikeRootSeries), the raw evaluator's answer.
		{"two keys Loki names alike, under the limit", colliding, 0, plain, collideTarget, "flipped " + rootServed},
		// Both keys on one line: the merge reads the value's rows and names each from its line, as the raw evaluator does.
		{"two keys Loki names alike on one line", sameLine, 0, plain, collideTarget, "flipped " + rootServed},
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

// A window of 1,000 rows and more races the raw read against the count over its tail: a probe that refuses the window
// (one series per line, a stats answer slower than the raw read) takes the raw read's answer; a raw read the size bound
// stops leaves a window of few series to the merge, and a window of one series per line to the time chunks. The answer is the raw evaluator's when
// that evaluator can hold the window (where it cannot, the merge answers and the raw evaluator would fail). A stored field the series value cannot hold sends the request to the raw evaluator at the first probe. Every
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
	// Under the raw rows of a series per line (and under the rows at a stats row's size), over the answer: the raw read
	// fails or stops, and the chunks answer.
	rawRowsBound := func(c *Config) { c.ExecutionLimits.BackendMaxBufferedResponseBytes = rootRawRowsBoundForTest }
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
		// The raw read cannot hold a window of a series per line: its buckets are read in time chunks and merged per
		// series (bare_root_chunks.go), the answer of a raw read with room for every row.
		{"one series per line, the raw read over its bound: time chunks", perLine, listing(1200), rawRowsBound, func(*Config) {}, []string{"speculative_started " + rootRawRead, "flipped " + rootChunked}},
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
				// A refusal races the raw read: under load the raw read may answer first, the same answer.
				if counts[c] == 0 && (!strings.HasPrefix(c, "not_lowered ") || counts["not_lowered "+rootRawFirst] == 0) {
					t.Fatalf("not counted as %q: %v", c, counts)
				}
			}
		})
	}
}

// A window of a series per line whose stats answer passes the read's body bound is read in time chunks, several at a
// time, a chunk over the bound read again in smaller ones; the chunks hold the series limit as they are merged (Loki's
// series-limit error once the series named by their Loki labels pass it), and every answer is the raw evaluator's
// with room for every row. Root max and min over time name Loki's series too.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootChunks(t *testing.T) {
	rnd := rand.New(rand.NewSource(31))
	s := generateDynWindowScenario(rnd, "", "", "avg_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, 40*time.Second
	s.start -= s.start % int64(s.step)
	s.end = s.start + int64(time.Hour)
	spread := func(n int) []vlemu.Row {
		var rows []vlemu.Row
		from, span := s.start-int64(s.window), s.end-s.start+int64(s.window)
		for i := 0; i < n; i++ {
			rows = append(rows, dynWindowRow(from+int64(i)*span/int64(n)+1, "a", "json", map[string]string{"req": "r" + strconv.Itoa(i)}, float64(i%7)))
		}
		return rows
	}
	target := func(fn string) string {
		q := strings.Replace(s.query(), "avg_over_time", fn, 1)
		return "/loki/api/v1/query_range?" + url.Values{"query": {q}, "start": {strconv.FormatInt(s.start/1e9, 10)},
			"end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {"20"}}.Encode()
	}
	perLine := spread(1200)
	for _, tc := range []struct {
		name       string
		rows       []vlemu.Row
		fn, ref    string // ref: the function whose raw answer the answer equals (one line a series: max = min = avg)
		limit      int
		bodyBound  int64
		count      string
		underCount bool
	}{
		{"chunks over a small body bound", perLine, "avg_over_time", "avg_over_time", 1_000_000, 24 << 10, "flipped " + rootChunked, false},
		{"stddev in chunks", perLine, "stddev_over_time", "stddev_over_time", 1_000_000, 24 << 10, "flipped " + rootChunked, false},
		{"max in chunks", perLine, "max_over_time", "avg_over_time", 1_000_000, 24 << 10, "flipped " + rootChunked, false},
		{"min in chunks", perLine, "min_over_time", "avg_over_time", 1_000_000, 64 << 10, "flipped " + rootChunked, false},
		{"over the series limit", spread(10_200), "avg_over_time", "avg_over_time", 10_000, 256 << 10, "flipped " + rootChunked, false},
		{"rows under-counted: chunks read again smaller", perLine, "avg_over_time", "avg_over_time", 1_000_000, 24 << 10, "flipped " + rootChunked, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.bodyBound > 0 {
				old := maxStatsBucketResponseBytes
				maxStatsBucketResponseBytes = tc.bodyBound
				t.Cleanup(func() { maxStatsBucketResponseBytes = old })
			}
			wantCode, want, _ := rootRunWith(t, tc.rows, false, tc.limit, func(h http.Handler) http.Handler { return h }, target(tc.ref), nil)
			hits := len(tc.rows)
			if tc.underCount {
				hits /= 12 // the field listing under-counts the rows: the first chunk passes its bound and is read again
			}
			gotCode, got, counts := rootRunWith(t, tc.rows, true, tc.limit, listing(hits), target(tc.fn), nil)
			if diff := raceAnswerDiff(got, want, "$"); gotCode != wantCode || diff != "" {
				t.Fatalf("answer %d, want (merge off, room for every row) %d: %s", gotCode, wantCode, diff)
			}
			if counts[tc.count] == 0 {
				t.Fatalf("not counted as %q: %v", tc.count, counts)
			}
		})
	}
}

// The first chunk fills half the body bound at a stats row's size; the bound is the lower of the stats body bound and
// the decoded body bound.
func TestRootFirstChunk(t *testing.T) {
	for _, tc := range []struct{ n, bucketSteps, rows, bound, want int64 }{
		{360, 1000, 0, 64 << 20, 360},
		{360, 100, 0, 64 << 20, 100},
		{360, 1000, 100, 64 << 20, 360},
		{360, 1000, 1_000_000, 40 << 20, 18},
		{360, 1000, 1 << 40, 1 << 20, 1},
	} {
		if got := rootFirstChunk(tc.n, tc.bucketSteps, tc.rows, tc.bound); got != tc.want {
			t.Errorf("rootFirstChunk(%d, %d, %d, %d) = %d, want %d", tc.n, tc.bucketSteps, tc.rows, tc.bound, got, tc.want)
		}
	}
}

// The first chunk counts a row once per result of the bucket stats: three for stddev, two for avg, one for first.
func TestRootStatsResults(t *testing.T) {
	for fn, want := range map[string]int64{"stddev": 3, "stdvar": 3, "avg": 2, "first": 1, "last": 1, "max": 1, "": 1} {
		if got := rootStatsResults(unwrapBucketAgg(fn)); got != want {
			t.Errorf("rootStatsResults(%q) = %d, want %d", fn, got, want)
		}
	}
	// A stddev window of 1,000,000 rows fills half a 40 MiB bound in a third of the steps of a first-over-time window.
	if one, three := rootFirstChunk(360, 1000, 1_000_000, 40<<20), rootFirstChunk(360, 1000, 3_000_000, 40<<20); one != 18 || three != 6 {
		t.Errorf("first chunk %d steps (one result), %d (three), want 18 and 6", one, three)
	}
}

// A window of more series than one stats read holds goes to the time chunks at once when its rows pass the bound at a
// stats row's size, or when they are many enough that the chunks read them faster than the raw read.
func TestRootChunksFirst(t *testing.T) {
	for _, tc := range []struct {
		rows, bound int64
		want        bool
	}{
		{1_000, 64 << 20, false}, {rootChunkRows - 1, 64 << 20, false}, {rootChunkRows, 64 << 20, true},
		{1_000, 1_000 * rootChunkRowBytes, false}, {1_001, 1_000 * rootChunkRowBytes, true}, {0, 64 << 20, false},
	} {
		if got := rootChunksFirst(tc.rows, tc.bound); got != tc.want {
			t.Errorf("rootChunksFirst(%d, %d) = %v, want %v", tc.rows, tc.bound, got, tc.want)
		}
	}
}

// A long window's stats read takes no more parts than the stats read slots free now, so its parts run in one wave;
// fewer than two free slots read it in one call.
func TestRootReadPartsFor(t *testing.T) {
	for _, tc := range []struct{ slots, taken, want int }{
		{6, 0, 6}, {8, 0, 8}, {16, 0, rootReadParts}, {6, 4, 2}, {6, 5, 1}, {6, 6, 0},
	} {
		p := &Proxy{statsQueryRangeSem: makeStatsQueryRangeSem(tc.slots)}
		for range tc.taken {
			<-p.statsQueryRangeSem
		}
		if got := p.rootReadPartsFor(); got != tc.want {
			t.Errorf("%d slots, %d taken: %d parts, want %d", tc.slots, tc.taken, got, tc.want)
		}
	}
	if got := (&Proxy{}).rootReadPartsFor(); got != rootReadParts {
		t.Errorf("no slots: %d parts, want %d", got, rootReadParts)
	}
	if _, verdict, _ := (&Proxy{}).rootPartsRead(context.Background(), rootChunkRead{}, 1); verdict != rootReadFailed {
		t.Errorf("one part: verdict %q, want %q", verdict, rootReadFailed)
	}
}

// rootRawRowsBoundForTest is a buffered bound under the raw rows of TestBareRootBucketMergeRacesLargeWindows' window of a
// series per line and over its answer.
const rootRawRowsBoundForTest = 200 << 10

// The chunks leave a window to the raw evaluator, whose answer the request then gets, when a chunk read fails, when
// one step's window passes the body bound, and for an instant query or a Logs Drilldown request. Two keys Loki names
// alike on different lines are one series the merge answers.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-alike-keys-merge
func TestBareRootChunksLeaveToTheRawEvaluator(t *testing.T) {
	rnd := rand.New(rand.NewSource(37))
	s := generateDynWindowScenario(rnd, "", "", "avg_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, 40*time.Second
	s.start -= s.start % int64(s.step)
	s.end = s.start + int64(time.Hour)
	from, span := s.start-int64(s.window), s.end-s.start+int64(s.window)
	var perLine, colliding []vlemu.Row
	for i := 0; i < 1200; i++ {
		perLine = append(perLine, dynWindowRow(from+int64(i)*span/1200+1, "a", "json", map[string]string{"req": "r" + strconv.Itoa(i)}, float64(i%7)))
	}
	for i := 0; i < 1200; i++ {
		key := []string{"zone.code", "zone_code"}[i%2]
		colliding = append(colliding, vlemu.Row{TS: from + int64(i)*span/1200 + 1, Stream: `{app="dw",pod="a"}`,
			Labels: map[string]string{key: "x"}, Value: float64(i % 5), Msg: `{"amount":` + strconv.Itoa(i%5) + `,"` + key + `":"x"}`})
	}
	rangeQ := "/loki/api/v1/query_range?" + url.Values{"query": {s.query()}, "start": {strconv.FormatInt(s.start/1e9, 10)},
		"end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {"20"}}.Encode()
	instantQ := "/loki/api/v1/query?" + url.Values{"query": {s.query()}, "time": {strconv.FormatInt(s.end/1e9, 10)}}.Encode()
	failChunks := func(h http.Handler) http.Handler {
		list := listing(1200)(h)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			if r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(r.Form.Get("query"), dynamicSeriesHashLabel) {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			list.ServeHTTP(w, r)
		})
	}
	// The first chunk read answers, a later one fails.
	failLater := func(h http.Handler) http.Handler {
		list := listing(1200)(h)
		var reads atomic.Int64
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			if r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(r.Form.Get("query"), dynamicSeriesHashLabel) && reads.Add(1) > 1 {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			list.ServeHTTP(w, r)
		})
	}
	for _, tc := range []struct {
		name      string
		rows      []vlemu.Row
		wrap      func(http.Handler) http.Handler
		target    string
		bodyBound int64
		count     string
	}{
		{"a chunk read that fails", perLine, failChunks, rangeQ, 24 << 10, "not_lowered " + rootReadFailed},
		{"a later chunk read that fails", perLine, failLater, rangeQ, 24 << 10, "not_lowered " + rootReadFailed},
		{"one step past the body bound", perLine, listing(1200), rangeQ, 64, "not_lowered " + rootReadFailed},
		// Two keys Loki names alike on different lines: one Loki series, its buckets folded from both values, which one
		// stats read holds.
		{"two keys Loki names alike", colliding, listing(1200), rangeQ, 24 << 10, "flipped " + rootServed},
		{"an instant query", perLine, listing(1200), instantQ, 24 << 10, "speculative_started " + rootRawRead},
	} {
		t.Run(tc.name, func(t *testing.T) {
			old := maxStatsBucketResponseBytes
			maxStatsBucketResponseBytes = tc.bodyBound
			t.Cleanup(func() { maxStatsBucketResponseBytes = old })
			wantCode, want, _ := rootRunWith(t, tc.rows, false, 1_000_000, func(h http.Handler) http.Handler { return h }, tc.target, nil)
			gotCode, got, counts := rootRunWith(t, tc.rows, true, 1_000_000, tc.wrap, tc.target, nil)
			if diff := raceAnswerDiff(got, want, "$"); gotCode != wantCode || diff != "" {
				t.Fatalf("answer %d, want (merge off) %d: %s", gotCode, wantCode, diff)
			}
			// The raw read races the probes: under load it may answer first, which is the raw evaluator's answer too.
			if counts[tc.count] == 0 && counts["not_lowered "+rootRawFirst] == 0 {
				t.Fatalf("not counted as %q (or %q): %v", tc.count, rootRawFirst, counts)
			}
		})
	}
}

// The chunk bound is the lower of the stats body bound and the decoded body bound; the merge's answer may stream only
// for the functions it serves, with the lowering on and the Loki-compatible profile.
//
// conformance: semantics/unwrap-bare-root-sum-series
func TestRootChunkBoundAndIdentityAnswer(t *testing.T) {
	cfg := Config{BackendURL: "http://127.0.0.1:1", LogLevel: "error", LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	old := maxStatsBucketResponseBytes
	t.Cleanup(func() { maxStatsBucketResponseBytes = old })
	maxStatsBucketResponseBytes = 1 << 50
	if got := p.rootChunkBound(); got != p.decodedBodyLimit() {
		t.Errorf("rootChunkBound = %d, want the decoded body bound %d", got, p.decodedBodyLimit())
	}
	maxStatsBucketResponseBytes = 1 << 10
	if got := p.rootChunkBound(); got != 1<<10 {
		t.Errorf("rootChunkBound = %d, want the stats body bound 1024", got)
	}
	for q, want := range map[string]bool{
		`max_over_time({app="a"} | json | unwrap n [5m])`:      true,
		`sum_over_time({app="a"} | json | unwrap n [5m])`:      true,
		`sum(sum_over_time({app="a"} | json | unwrap n [5m]))`: false,
		`avg_over_time({app="a"} | json | unwrap n [5m]) * 2`:  false,
		`count_over_time({app="a"} | json [5m])`:               false,
	} {
		if got := p.rootIdentityAnswer(q); got != want {
			t.Errorf("rootIdentityAnswer(%s) = %v, want %v", q, got, want)
		}
	}
	cfg.DisableQueryPlanLowering = true
	off, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(off)
	for q, want := range map[string]bool{
		`avg_over_time({app="a"} | json | unwrap n [5m])`:   true,
		`min_over_time({app="a"} | logfmt | unwrap n [5m])`: true,
		`sum_over_time({app="a"} | json | unwrap n [5m])`:   true,
		`avg_over_time({app="a"} | json m | unwrap n [5m])`: false,
	} {
		if off.rawChunksAnswer(q) != want || p.rawChunksAnswer(q) {
			t.Errorf("%s: expected legacy raw chunk eligibility %t only when lowering disabled", q, want)
		}
	}
	if off.rootIdentityAnswer(`avg_over_time({app="a"} | json | unwrap n [5m])`) {
		t.Error("rootIdentityAnswer is true with the lowering off")
	}
}

// A long window the probes let through is read in time parts side by side and merged per series: the answer of the
// raw evaluator, also when a part read fails (the raw evaluator answers then).
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootPartsRead(t *testing.T) {
	rnd := rand.New(rand.NewSource(41))
	s := generateDynWindowScenario(rnd, "", "", "stddev_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, 40*time.Second
	s.start -= s.start % int64(s.step)
	s.end = s.start + int64(2*time.Hour)
	from, span := s.start-int64(s.window), s.end-s.start+int64(s.window)
	var few []vlemu.Row
	for i := 0; i < 900; i++ {
		few = append(few, dynWindowRow(from+int64(i)*span/900+1, "a", "json", map[string]string{"route": []string{"/x", "/y", "/z"}[i%3]}, float64(i%11)))
	}
	target := "/loki/api/v1/query_range?" + url.Values{"query": {s.query()}, "start": {strconv.FormatInt(s.start/1e9, 10)},
		"end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {"20"}}.Encode()
	if !rootSplitsRead(readGridBuckets(time.Unix(0, s.start), time.Unix(0, s.end), s.window, s.step), 0) {
		t.Fatal("the window is not split: the test reads one part")
	}
	failParts := func(h http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			if r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(r.Form.Get("query"), dynamicSeriesHashLabel) {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			h.ServeHTTP(w, r)
		})
	}
	for _, tc := range []struct {
		name  string
		wrap  func(http.Handler) http.Handler
		count string
	}{
		{"parts side by side", func(h http.Handler) http.Handler { return h }, "flipped " + rootServed},
		{"a part read that fails", failParts, "not_lowered " + rootReadFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantCode, want, _ := rootRun(t, few, false, 1_000_000, func(h http.Handler) http.Handler { return h }, target)
			gotCode, got, counts := rootRun(t, few, true, 1_000_000, tc.wrap, target)
			if diff := raceAnswerDiff(got, want, "$"); gotCode != wantCode || diff != "" {
				t.Fatalf("answer %d, want (merge off) %d: %s", gotCode, wantCode, diff)
			}
			if counts[tc.count] == 0 {
				t.Fatalf("not counted as %q: %v", tc.count, counts)
			}
		})
	}
}

// The chunked reads cut their steps into spans of about the chunk size for timeChunks, and carry a chunk's verdict out
// of it as an error: a wrapped verdict stays the verdict, any other error is the caller's failure verdict.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestChunkSpansAndVerdicts(t *testing.T) {
	for _, tc := range []struct {
		first, last, size int64
		want              []timeSpan
	}{
		{0, 9, 3, []timeSpan{{0, 2}, {3, 5}, {6, 8}, {9, 9}}},
		{5, 9, 10, []timeSpan{{5, 9}}},
		{4, 4, 1, []timeSpan{{4, 4}}},
		{0, 3, 0, []timeSpan{{0, 0}, {1, 1}, {2, 2}, {3, 3}}},
	} {
		if got := chunkSpans(tc.first, tc.last, tc.size); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("chunkSpans(%d, %d, %d) = %v, want %v", tc.first, tc.last, tc.size, got, tc.want)
		}
	}
	if got := chunkVerdictOf(nil, "failed"); got != "" {
		t.Errorf("no error: verdict %q", got)
	}
	if got := chunkVerdictOf(fmt.Errorf("chunk: %w", chunkVerdict(rootLabelsUnproven)), "failed"); got != rootLabelsUnproven {
		t.Errorf("wrapped verdict: %q", got)
	}
	if got := chunkVerdictOf(context.Canceled, "failed"); got != "failed" {
		t.Errorf("another error: %q", got)
	}
	if chunkVerdict("x").Error() != "x" {
		t.Error("a verdict's error text is not the verdict")
	}
}
