package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// logfmtIdentityFakeBackend answers the identity route's reads: the field listings of a window of one stream, the
// series probe with a clean canonical value per row (a timestamp key on every line), and counts the stats reads.
func logfmtIdentityFakeBackend(t *testing.T, probeRows int) (*httptest.Server, *atomic.Int64, *atomic.Int64) {
	t.Helper()
	var probes, stats atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100000},{"value":"app","hits":100000}]}`))
		case "/select/logsql/stream_field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
		case "/select/logsql/stats_query_range":
			stats.Add(1)
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		case "/select/logsql/query":
			_ = r.ParseForm()
			if !strings.Contains(r.Form.Get("query"), "| uniq by (__lvp_sid, __lvp_d)") {
				return // the level fields' presence: none
			}
			probes.Add(1)
			var b strings.Builder
			for i := 0; i < probeRows; i++ {
				fmt.Fprintf(&b, `{"__lvp_sid":"{__lvp_p_ts=\"%d\",_stream=\"{app=\\\"a\\\"}\",detected_level=\"info\"}","__lvp_d":""}`+"\n", i)
			}
			_, _ = w.Write([]byte(b.String()))
		default:
			http.NotFound(w, r)
		}
	}))
	return srv, &probes, &stats
}

// A window of a series per line answers Loki's series limit error from the series probe, before the stats read that
// would hold every series at every bucket; a window under the limit reads on, and a request that keeps a partial
// answer at the limit (Drilldown) is not probed.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
func TestLogfmtIdentitySeriesProbe(t *testing.T) {
	const q = `count_over_time({app="a"} | logfmt [1m])`
	run := func(t *testing.T, probeRows int, ctx context.Context) (int64, int64, error) {
		srv, probes, stats := logfmtIdentityFakeBackend(t, probeRows)
		defer srv.Close()
		p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
			LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500})
		if err != nil {
			t.Fatal(err)
		}
		defer closeTestProxy(p)
		plan := p.logfmtIdentityPlan(q)
		if plan == nil {
			t.Fatal("the route does not take the query")
		}
		spec, ok := p.bareParserMetricSpec(p.labelsFor(ctx), q)
		if !ok {
			t.Fatal("no spec")
		}
		end := time.Unix(1_800_000_000, 0)
		spec, ok = resolveBareParserMetricRangeWindow(spec, fmt.Sprint(end.Add(-time.Hour).Unix()), fmt.Sprint(end.Unix()), "60")
		if !ok {
			t.Fatal("unresolved window")
		}
		_, served, err := p.fetchLogfmtIdentityBuckets(ctx, plan, logfmtIdentityStage, spec, end.Add(-time.Hour).UnixNano(), end.UnixNano(), int64(time.Minute))
		if !served {
			t.Fatal("the route did not serve the window")
		}
		return probes.Load(), stats.Load(), err
	}
	t.Run("over the limit", func(t *testing.T) {
		probes, stats, err := run(t, 1002, context.Background())
		if err == nil || !strings.Contains(err.Error(), "maximum number of series (500) reached") || probes != 1 || stats != 0 {
			t.Fatalf("err %v, %d probes, %d stats reads", err, probes, stats)
		}
	})
	t.Run("under the limit", func(t *testing.T) {
		probes, stats, err := run(t, 400, context.Background())
		if err != nil || probes != 1 || stats != 1 {
			t.Fatalf("err %v, %d probes, %d stats reads", err, probes, stats)
		}
	})
	t.Run("partial answer kept", func(t *testing.T) {
		probes, stats, err := run(t, 1002, context.WithValue(context.Background(), seriesLimitScopeKey{}, &seriesLimitScope{drilldown: true}))
		if err != nil || probes != 0 || stats != 1 {
			t.Fatalf("err %v, %d probes, %d stats reads", err, probes, stats)
		}
	})
}

// The filter of a marked canonical value fits the read's room as rendered (quotes escaped); a value too long for it is
// read by a prefix cut at a character, and the read keeps only the rows of the values it names.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
func TestLogfmtIdentityGroupTerm(t *testing.T) {
	short := `{__lvp_p_a="1",_stream="{app=\"a\"}"}`
	if term := logfmtIdentityGroupTerm(short, 1000); term.Op != logsql.FieldOpExact || term.Value != short {
		t.Fatalf("short value: %+v", term)
	}
	long := `{__lvp_p_msg="` + strings.Repeat(`é"x`, 5000) + `",_stream="{app=\"a\"}"}`
	term := logfmtIdentityGroupTerm(long, 1000)
	if term.Op != logsql.FieldOpExactPrefix || !strings.HasPrefix(long, term.Value) || term.Value == "" {
		t.Fatalf("long value: op %v, %d bytes", term.Op, len(term.Value))
	}
	if n := len(term.String()); n > 500 {
		t.Fatalf("prefix filter of %d bytes past half the room", n)
	}
	if !utf8.ValidString(term.Value) {
		t.Fatal("the prefix cuts a character")
	}
	quoted := strings.Repeat(`"`, 600)
	if term := logfmtIdentityGroupTerm(quoted, 1000); term.Op != logsql.FieldOpExactPrefix || len(term.String()) > 500 {
		t.Fatalf("escaped value: op %v, %d bytes", term.Op, len(term.String()))
	}

	r := &logfmtIdentityRowRead{first: false, want: map[string]bool{"v1": true}}
	for _, c := range []struct {
		row   map[string]interface{}
		first bool
		want  bool
	}{
		{map[string]interface{}{"__lvp_sid": "v1", "__lvp_d": ""}, false, true},
		{map[string]interface{}{"__lvp_sid": "v2", "__lvp_d": ""}, false, false},
		{map[string]interface{}{"__lvp_sid": "v1", "__lvp_d": "1"}, false, false},
		{map[string]interface{}{"__lvp_sid": "v9", "__lvp_d": "1"}, true, true},
	} {
		r.first = c.first
		if got := r.counts(c.row); got != c.want {
			t.Fatalf("row %v (first %v): counts %v", c.row, c.first, got)
		}
	}
}

// logfmtIdentityCallLog records every VictoriaLogs call of a fake backend: the path, the start and the query's text.
type logfmtIdentityCallLog struct {
	mu    sync.Mutex
	calls []string
}

func (l *logfmtIdentityCallLog) add(path, query string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.calls = append(l.calls, path+" "+query)
}

func (l *logfmtIdentityCallLog) take() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := l.calls
	l.calls = nil
	return out
}

// logfmtIdentityExtentBackend answers the identity route with one clean series counted at every bucket of a stats
// read, the field listings of a window of one stream, and a series probe of one series; every call is logged.
// With dirty set, every minute holds a line the screen marks (a quoted value holding "="), counted in the stats read's
// marked group and returned by the exact reads. With line set, the line read's bound counts one distinct line and the
// line read is answered (a group per line, the marked line's group beside the clean ones); without it the bound
// counts more lines than any budget, and the screened read answers.
func logfmtIdentityExtentBackend(t *testing.T, log *logfmtIdentityCallLog, wide *atomic.Int64, dirty *atomic.Bool, line bool) *httptest.Server {
	t.Helper()
	sid := func(i int64) string {
		return fmt.Sprintf(`{__lvp_p_ts=\"%04d\",_stream=\"{app=\\\"a\\\"}\",detected_level=\"info\"}`, i)
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		log.add(r.URL.Path, r.Form.Get("start")+" "+r.Form.Get("query"))
		switch r.URL.Path {
		case "/select/logsql/field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100000},{"value":"app","hits":100000}]}`))
		case "/select/logsql/stream_field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
		case "/select/logsql/stats_query_range":
			start, _ := parseVLStatsTime(r.Form.Get("start"))
			end, _ := parseVLStatsTime(r.Form.Get("end"))
			step, _ := parseVLWholeDuration(r.Form.Get("step"))
			offset, _ := parseVLWholeDuration(r.Form.Get("offset"))
			var values []string
			for k := statsExtentFloorDiv(start+offset, step); k <= statsExtentFloorDiv(end-1+offset, step); k++ {
				values = append(values, fmt.Sprintf(`[%.9f,"1"]`, float64(k*step-offset)/1e9))
			}
			series := make([]string, 0, 2+wide.Load())
			if strings.Contains(r.Form.Get("query"), "| stats by (_stream, level, detected_level, _msg) count() as c") {
				if dirty.Load() {
					series = append(series, fmt.Sprintf(`{"metric":{"__name__":"c","_stream":"{app=\"a\"}","detected_level":"info","_msg":"a=\"x=y\" b=2"},"values":[%s]}`, strings.Join(values, ",")))
				}
				for i := int64(0); i <= wide.Load(); i++ {
					series = append(series, fmt.Sprintf(`{"metric":{"__name__":"c","_stream":"{app=\"a\"}","detected_level":"info","_msg":"ts=%04d"},"values":[%s]}`, i, strings.Join(values, ",")))
				}
				fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[%s]}}`, strings.Join(series, ","))
				return
			}
			if dirty.Load() {
				series = append(series, fmt.Sprintf(`{"metric":{"__name__":"c","__lvp_d":"1","__lvp_sid":"-"},"values":[%s]}`, strings.Join(values, ",")))
			}
			for i := int64(0); i <= wide.Load(); i++ {
				series = append(series, fmt.Sprintf(`{"metric":{"__name__":"c","__lvp_d":"","__lvp_sid":"%s"},"values":[%s]}`, sid(i), strings.Join(values, ",")))
			}
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[%s]}}`, strings.Join(series, ","))
		case "/select/logsql/query":
			query := r.Form.Get("query")
			switch {
			case strings.Contains(query, "| stats count_uniq(_stream, level, detected_level, _msg) limit "):
				n := 100000
				if line {
					n = 1
				}
				fmt.Fprintf(w, `{"n":"%d"}`+"\n", n)
			case strings.Contains(query, "| uniq by (__lvp_sid, __lvp_d)"):
				_, _ = w.Write([]byte(`{"__lvp_sid":"` + sid(0) + `","__lvp_d":""}` + "\n"))
			case strings.Contains(query, lower.LogfmtIdentityStreamField) && dirty.Load():
				start, _ := parseVLStatsTime(r.Form.Get("start"))
				end, _ := parseVLStatsTime(r.Form.Get("end"))
				for at := start - start%int64(time.Minute) + int64(30*time.Second); at < end; at += int64(time.Minute) {
					if at < start {
						continue
					}
					fmt.Fprintf(w, `{"_time":%q,"_msg":"a=\"x=y\" b=2","_stream":"{app=\"a\"}","detected_level":"info","__lvp_d":"1","__lvp_sid":"-"}`+"\n",
						time.Unix(0, at).UTC().Format(time.RFC3339Nano))
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
}

// A window the stats extent cache holds whole is answered without a VictoriaLogs call: the listings and the series
// probe ran when its buckets were read. A window moved on reads only its new buckets, and the listings and the probe
// read only those (a time filter on the uncovered part); a window the cache does not hold reads as before. The
// answers equal the uncached ones.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels
func TestLogfmtIdentityExtentHitReadsNothing(t *testing.T) {
	for _, line := range []bool{false, true} {
		for _, c := range []struct {
			name  string
			q     string
			dirty bool
		}{
			{"clean", `count_over_time({app="a"} | logfmt [5m])`, false},
			{"marked rows", `count_over_time({app="a"} | logfmt [5m])`, true},
			{"marked rows bytes", `bytes_over_time({app="a"} | logfmt [5m])`, true},
		} {
			name := "screened " + c.name
			if line {
				name = "line read " + c.name
			}
			t.Run(name, func(t *testing.T) { testLogfmtIdentityExtentHit(t, c.q, c.dirty, line) })
		}
	}
}

func testLogfmtIdentityExtentHit(t *testing.T, q string, marked, line bool) {
	log := &logfmtIdentityCallLog{}
	var wide atomic.Int64
	var dirty atomic.Bool
	dirty.Store(marked)
	srv := logfmtIdentityExtentBackend(t, log, &wide, &dirty, line)
	defer srv.Close()
	newProxy := func(extent bool) *Proxy {
		c := cache.NewWithMaxBytes(time.Minute, 100000, 256<<20)
		t.Cleanup(c.Close)
		p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", LabelStyle: LabelStyleUnderscores,
			MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500,
			QueryRangeExtentCache: extent, QueryRangeExtentCacheTTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeTestProxy(p) })
		return p
	}
	cached, uncached := newProxy(true), newProxy(false)
	span := time.Hour
	// The answer as the route writes it: buckets past the window's last step (VictoriaLogs reads the edge buckets
	// whole) are not part of it.
	fetchErr := func(p *Proxy, end time.Time) (string, []string, error) {
		t.Helper()
		ctx := context.Background()
		if p.queryRangeExtentCache {
			ctx = context.WithValue(ctx, statsExtentRequestKey{}, true)
		}
		plan := p.logfmtIdentityPlan(q)
		spec, ok := p.bareParserMetricSpec(p.labelsFor(ctx), q)
		if plan == nil || !ok {
			t.Fatal("the route does not take the query")
		}
		start := end.Add(-span)
		spec, ok = resolveBareParserMetricRangeWindow(spec, fmt.Sprint(start.Unix()), fmt.Sprint(end.Unix()), "60")
		if !ok {
			t.Fatal("unresolved window")
		}
		series, served, err := p.fetchLogfmtIdentityBuckets(ctx, plan, logfmtIdentityStage, spec, start.UnixNano(), end.UnixNano(), int64(time.Minute))
		if !served {
			t.Fatal("the route did not serve the window")
		}
		if err != nil {
			return "", log.take(), err
		}
		answer, err := buildHitsRangeMetricMatrix(spec.funcName, series, start, end, time.Minute, spec.rangeWindow, 64<<20)
		if err != nil {
			t.Fatal(err)
		}
		return string(answer), log.take(), nil
	}
	fetch := func(p *Proxy, end time.Time) (string, []string) {
		t.Helper()
		series, calls, err := fetchErr(p, end)
		if err != nil {
			t.Fatal(err)
		}
		return series, calls
	}
	// The exact reads of the marked rows are not kept with the extent cache: a held window reads them again (the
	// settled steps of query_range keep the whole answer, TestLogfmtIdentitySettledSteps).
	exactReads := func(calls []string) []string {
		var out []string
		for _, c := range calls {
			if !strings.Contains(c, lower.LogfmtIdentityStreamField) {
				out = append(out, c)
			}
		}
		return out
	}
	count := func(calls []string, path string) (n int) {
		for _, c := range calls {
			if strings.HasPrefix(c, path+" ") {
				n++
			}
		}
		return n
	}
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	want, _ := fetch(uncached, end)
	got, calls := fetch(cached, end)
	if got != want || count(calls, "/select/logsql/stats_query_range") == 0 || count(calls, "/select/logsql/field_names") != 1 {
		t.Fatalf("cold read:\n got %v\nwant %v\n%d calls", got, want, len(calls))
	}
	if n := strings.Count(want, `"metric"`); marked && n != 2 || !marked && n != 1 {
		t.Fatalf("the marked rows name no series of their own: %v", want)
	}
	got, calls = fetch(cached, end)
	// The screened read reads its marked rows again; the line read reads nothing again.
	if got != want || len(exactReads(calls)) != 0 || (marked && !line) != (len(calls) > 0) {
		t.Fatalf("a window the cache holds made %d calls: %v", len(calls), calls)
	}
	// A window whose end is off the bucket grid: VictoriaLogs reads its last bucket whole, and so do the exact reads.
	off := end.Add(-20 * time.Second)
	want, _ = fetch(uncached, off)
	if got, _ = fetch(cached, off); got != want {
		t.Fatalf("an off-grid window answer differs:\n got %v\nwant %v", got, want)
	}
	if got, calls = fetch(cached, off); got != want || len(exactReads(calls)) != 0 {
		t.Fatalf("an off-grid window the cache holds made %d calls: %v", len(calls), calls)
	}

	moved := end.Add(10 * time.Minute)
	want, _ = fetch(uncached, moved)
	got, calls = fetch(cached, moved)
	if got != want {
		t.Fatalf("moved window answer differs")
	}
	readsFrom := func(calls []string, since time.Time) {
		t.Helper()
		for _, c := range calls {
			path, rest, _ := strings.Cut(c, " ")
			start, query, _ := strings.Cut(rest, " ")
			if path == "/select/logsql/stats_query_range" || strings.Contains(query, `"1" as __p_h | stats`) {
				continue // the stats read and its level presence probe read what the extent cache does not hold
			}
			at, err := time.Parse(time.RFC3339Nano, start)
			if ns, nsErr := strconv.ParseInt(start, 10, 64); nsErr == nil {
				at, err = time.Unix(0, ns), nil // the line read's bound posts Unix nanoseconds
			}
			if err != nil || at.Before(since) {
				t.Fatalf("a read from %s, before the uncovered buckets at %s: %s %.200s", start, since, path, query)
			}
		}
	}
	readsFrom(exactReads(calls), end.Add(-time.Minute))
	if count(calls, "/select/logsql/field_names") != 1 || count(calls, "/select/logsql/stats_query_range") != 1 {
		t.Fatalf("moved window: %v", calls)
	}
	if got, calls = fetch(cached, moved); got != want || len(exactReads(calls)) != 0 {
		t.Fatalf("a moved window the cache holds made %d calls: %v", len(calls), calls)
	}
	// A wider window around the held buckets: the reads span both uncovered sides, and the held buckets between are
	// counted once.
	span = 3 * time.Hour
	want, _ = fetch(uncached, moved.Add(time.Hour))
	if got, _ = fetch(cached, moved.Add(time.Hour)); got != want {
		t.Fatalf("a window around the held buckets differs:\n got %v\nwant %v", got, want)
	}
	span = time.Hour

	// A window that ends now: its buckets past -query-range-freshness are read again on every request, with the
	// listings and the probe over them.
	// A proxy of its own: a split keeps one range, and a range read apart from a longer one held there is not kept
	// (storeStatsExtentChunks), so the windows above may share a split with this one, depending on the hour.
	fresh, owned := time.Now().Truncate(time.Minute), newProxy(true)
	_, calls = fetch(owned, fresh)
	_, again := fetch(owned, fresh)
	if len(calls) == 0 || count(again, "/select/logsql/field_names") != 1 || count(again, "/select/logsql/stats_query_range") != 1 {
		t.Fatalf("a fresh window: %v", again)
	}
	readsFrom(exactReads(again), fresh.Add(-owned.queryRangeFreshness-2*time.Minute))

	// The limit is held on the assembled answer: stored buckets under it and new buckets past it answer Loki's error,
	// though the probe of the new buckets finds one series.
	wide.Store(600)
	if _, calls, err := fetchErr(cached, moved.Add(time.Hour+10*time.Minute)); err == nil || !strings.Contains(err.Error(), "maximum number of series (500) reached") || count(calls, "/select/logsql/stats_query_range") != 1 {
		t.Fatalf("a moved window past the limit: err %v, calls %d", err, len(calls))
	}
}

// The identity route's query_range answers are kept per step by the settled steps (query_range_steps.go), as the
// window evaluator's are: a window they hold, marked rows included, is answered with no VictoriaLogs call; a window
// moved by a step evaluates only the step it does not hold; a window that ends now evaluates its fresh steps again. A
// range equal to the step (Explore's $__auto) is kept too: the route reads it by rows, not as VictoriaLogs' buckets.
// Answers equal the proxy's without the caches, and the series limit holds on the merged answer.
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels, quality/query-range-settled-steps
func TestLogfmtIdentitySettledSteps(t *testing.T) {
	for _, c := range []struct {
		name  string
		q     string
		dirty bool
		line  bool
	}{
		{"clean", `count_over_time({app="a"} | logfmt [5m])`, false, false},
		{"marked rows", `rate({app="a"} | logfmt [5m])`, true, false},
		{"marked rows bytes", `bytes_over_time({app="a"} | logfmt [5m])`, true, false},
		// A range equal to the step (Explore's $__auto): the route reads these windows by rows too.
		{"marked rows tumbling", `count_over_time({app="a"} | logfmt [1m])`, true, false},
		{"line read", `count_over_time({app="a"} | logfmt [5m])`, true, true},
		{"line read bytes", `bytes_over_time({app="a"} | logfmt [5m])`, true, true},
		{"line read tumbling", `rate({app="a"} | logfmt [1m])`, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			log := &logfmtIdentityCallLog{}
			var wide atomic.Int64
			var dirty atomic.Bool
			dirty.Store(c.dirty)
			srv := logfmtIdentityExtentBackend(t, log, &wide, &dirty, c.line)
			defer srv.Close()
			newProxy := func(extent bool) *Proxy {
				cc := cache.NewWithMaxBytes(time.Minute, 100000, 256<<20)
				t.Cleanup(cc.Close)
				p, err := New(Config{BackendURL: srv.URL, Cache: cc, LogLevel: "error", LabelStyle: LabelStyleUnderscores,
					MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500,
					QueryRangeExtentCache: extent, QueryRangeExtentCacheTTL: time.Hour})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { closeTestProxy(p) })
				return p
			}
			cached, uncached := newProxy(true), newProxy(false)
			get := func(p *Proxy, start, end time.Time) (int, string, []string) {
				t.Helper()
				code, body := extentQueryRange(t, p, c.q, start, end, time.Minute, nil)
				return code, string(body), log.take()
			}
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			for i, w := range []struct {
				start, end time.Time
				calls      bool
			}{
				{end.Add(-time.Hour), end, true},
				{end.Add(-time.Hour), end, false},
				{end.Add(-time.Hour - time.Minute), end.Add(-time.Minute), true},
				{end.Add(-time.Hour - time.Minute), end.Add(-time.Minute), false},
				{end.Add(-time.Hour), end, false},
			} {
				wantCode, want, _ := get(uncached, w.start, w.end)
				code, got, calls := get(cached, w.start, w.end)
				if code != http.StatusOK || code != wantCode || got != want {
					t.Fatalf("window %d: %d %s\nwant %d %s", i, code, got, wantCode, want)
				}
				if n := strings.Count(want, `"metric"`); c.dirty && n != 2 || !c.dirty && n != 1 {
					t.Fatalf("window %d: %d series", i, n)
				}
				if w.calls != (len(calls) > 0) {
					t.Fatalf("window %d: %d calls, want calls %v: %.300v", i, len(calls), w.calls, calls)
				}
				if i == 2 {
					// the step it does not hold: one evaluation of its window (the screened read after the line read's
					// bound: the listings, the bound, the level presence, the series probe, the stats and the exact reads)
					if count := len(calls); count > 9 {
						t.Fatalf("a window moved by a step read %d calls: %v", count, calls)
					}
				}
			}
			fresh := time.Now().Truncate(time.Minute)
			get(cached, fresh.Add(-time.Hour), fresh)
			if _, _, again := get(cached, fresh.Add(-time.Hour), fresh); len(again) == 0 {
				t.Fatal("a window that ends now evaluated no step again")
			}
			// The merged answer holds the series limit: held steps under it, a new step past it.
			wide.Store(600)
			wantCode, want, _ := get(uncached, end.Add(-time.Hour+time.Minute), end.Add(time.Minute))
			code, got, _ := get(cached, end.Add(-time.Hour+time.Minute), end.Add(time.Minute))
			if code != http.StatusBadRequest || code != wantCode || got != want {
				t.Fatalf("a moved window past the limit: %d %s\nwant %d %s", code, got, wantCode, want)
			}
		})
	}
}
