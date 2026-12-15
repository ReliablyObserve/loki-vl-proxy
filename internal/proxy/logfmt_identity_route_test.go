package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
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
		_, served, err := p.fetchLogfmtIdentityBuckets(ctx, plan, spec, end.Add(-time.Hour).UnixNano(), end.UnixNano(), int64(time.Minute))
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
func logfmtIdentityExtentBackend(t *testing.T, log *logfmtIdentityCallLog, wide *atomic.Int64) *httptest.Server {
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
			series := make([]string, 0, 1+wide.Load())
			for i := int64(0); i <= wide.Load(); i++ {
				series = append(series, fmt.Sprintf(`{"metric":{"__name__":"c","__lvp_d":"","__lvp_sid":"%s"},"values":[%s]}`, sid(i), strings.Join(values, ",")))
			}
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[%s]}}`, strings.Join(series, ","))
		case "/select/logsql/query":
			if strings.Contains(r.Form.Get("query"), "| uniq by (__lvp_sid, __lvp_d)") {
				_, _ = w.Write([]byte(`{"__lvp_sid":"` + sid(0) + `","__lvp_d":""}` + "\n"))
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
	const q = `count_over_time({app="a"} | logfmt [5m])`
	log := &logfmtIdentityCallLog{}
	var wide atomic.Int64
	srv := logfmtIdentityExtentBackend(t, log, &wide)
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
	fetchErr := func(p *Proxy, end time.Time) (map[string]manualSeriesSamples, []string, error) {
		t.Helper()
		ctx := context.WithValue(context.Background(), statsExtentRequestKey{}, true)
		plan := p.logfmtIdentityPlan(q)
		spec, ok := p.bareParserMetricSpec(p.labelsFor(ctx), q)
		if plan == nil || !ok {
			t.Fatal("the route does not take the query")
		}
		start := end.Add(-time.Hour)
		spec, ok = resolveBareParserMetricRangeWindow(spec, fmt.Sprint(start.Unix()), fmt.Sprint(end.Unix()), "60")
		if !ok {
			t.Fatal("unresolved window")
		}
		series, served, err := p.fetchLogfmtIdentityBuckets(ctx, plan, spec, start.UnixNano(), end.UnixNano(), int64(time.Minute))
		if !served {
			t.Fatal("the route did not serve the window")
		}
		return series, log.take(), err
	}
	fetch := func(p *Proxy, end time.Time) (map[string]manualSeriesSamples, []string) {
		t.Helper()
		series, calls, err := fetchErr(p, end)
		if err != nil {
			t.Fatal(err)
		}
		return series, calls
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
	if fmt.Sprint(got) != fmt.Sprint(want) || count(calls, "/select/logsql/stats_query_range") == 0 || count(calls, "/select/logsql/field_names") != 1 {
		t.Fatalf("cold read: %v", calls)
	}
	got, calls = fetch(cached, end)
	if fmt.Sprint(got) != fmt.Sprint(want) || len(calls) != 0 {
		t.Fatalf("a window the cache holds made %d calls: %v", len(calls), calls)
	}

	moved := end.Add(10 * time.Minute)
	want, _ = fetch(uncached, moved)
	got, calls = fetch(cached, moved)
	if fmt.Sprint(got) != fmt.Sprint(want) {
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
			if err != nil || at.Before(since) {
				t.Fatalf("a read from %s, before the uncovered buckets at %s: %s %.200s", start, since, path, query)
			}
		}
	}
	readsFrom(calls, end.Add(-time.Minute))
	if count(calls, "/select/logsql/field_names") != 1 || count(calls, "/select/logsql/stats_query_range") != 1 {
		t.Fatalf("moved window: %v", calls)
	}

	// A window that ends now: its buckets past -query-range-freshness are read again on every request, with the
	// listings and the probe over them.
	fresh := time.Now().Truncate(time.Minute)
	_, calls = fetch(cached, fresh)
	_, again := fetch(cached, fresh)
	if len(calls) == 0 || count(again, "/select/logsql/field_names") != 1 || count(again, "/select/logsql/stats_query_range") != 1 {
		t.Fatalf("a fresh window: %v", again)
	}
	readsFrom(again, fresh.Add(-cached.queryRangeFreshness-2*time.Minute))

	// The limit is held on the assembled answer: stored buckets under it and new buckets past it answer Loki's error,
	// though the probe of the new buckets finds one series.
	wide.Store(600)
	if _, calls, err := fetchErr(cached, moved.Add(10*time.Minute)); err == nil || !strings.Contains(err.Error(), "maximum number of series (500) reached") || count(calls, "/select/logsql/stats_query_range") != 1 {
		t.Fatalf("a moved window past the limit: err %v, calls %d", err, len(calls))
	}
}
