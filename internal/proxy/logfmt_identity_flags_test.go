package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// The identity reads a query's logfmt flags from the plan of the query as sent (the handler text leaves them out):
// --strict and --keep-empty are the stage's, a leaf of a binary operation finds its own flags, an offset the handler
// moved into the request's time still finds its leaf, two leaves alike with other flags (which one is read cannot be
// told) or a sent query without the leaf decline, and a request without flags reads the bare stage. The response key
// of a flagged query is not the bare query's.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityStageOfSentFlags(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	for _, c := range []struct {
		name, leaf, sent  string
		ok, strict, empty bool
	}{
		{"strict", `count_over_time({app="a"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt --strict [5m])`, true, true, false},
		{"keep-empty", `rate({app="a"} | logfmt [1m])`, `RATE({app="a"} | logfmt --keep-empty [1m]) # c`, true, false, true},
		{"both", `bytes_rate({app="a"} | logfmt [2m])`, `bytes_rate({app="a"} | logfmt --keep-empty --strict [2m])`, true, true, true},
		{"binary operand", `count_over_time({app="b"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt [5m]) + count_over_time({app="b"} | logfmt --strict [5m])`, true, true, false},
		{"bare operand", `count_over_time({app="a"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt [5m]) + count_over_time({app="b"} | logfmt --strict [5m])`, true, false, false},
		{"offset moved out", `count_over_time({app="a"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt --strict [5m] offset 40m)`, true, true, false},
		{"two alike, other flags", `count_over_time({app="a"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt --strict [5m]) / count_over_time({app="a"} | logfmt [5m])`, false, false, false},
		{"no such leaf", `count_over_time({app="c"} | logfmt [5m])`, `count_over_time({app="a"} | logfmt --strict [5m])`, false, false, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan := p.logfmtIdentityPlan(c.leaf)
			if plan == nil {
				t.Fatal("the route does not take the leaf")
			}
			r := httptest.NewRequest("GET", "/loki/api/v1/query_range?query="+url.QueryEscape(c.leaf), nil)
			r = withSentParserFlags(r, c.sent)
			if sentParserFlagsText(r.Context()) == "" {
				t.Fatal("the sent flags are not kept")
			}
			stage, ok := logfmtIdentityStageOf(r.Context(), plan)
			if ok != c.ok {
				t.Fatalf("ok %v, want %v", ok, c.ok)
			}
			if ok && (stage.Strict != c.strict || stage.KeepEmpty != c.empty || stage.Type != logqlpkg.ParserLogfmt) {
				t.Fatalf("stage %+v, want strict %v keep-empty %v", stage, c.strict, c.empty)
			}
			if ok && !c.strict && !c.empty && stage != logfmtIdentityStage {
				t.Fatal("an unflagged leaf reads another stage than the bare one")
			}
		})
	}
	bare := httptest.NewRequest("GET", "/?query="+url.QueryEscape(`count_over_time({app="a"} | logfmt [5m])`), nil)
	if stage, ok := logfmtIdentityStageOf(bare.Context(), p.logfmtIdentityPlan(`count_over_time({app="a"} | logfmt [5m])`)); !ok || stage != logfmtIdentityStage {
		t.Fatal("a request without flags does not read the bare stage")
	}
	if withSentParserFlags(bare, `count_over_time({app="a"} | logfmt [5m]) # -- no flag`) != bare {
		t.Fatal("a query without flags is kept in the context")
	}
	const handler = `count_over_time({app="a"} | logfmt [5m])`
	strict := withSentParserFlags(httptest.NewRequest("GET", "/?query="+url.QueryEscape(handler), nil), `count_over_time({app="a"} | logfmt --strict [5m])`)
	keep := withSentParserFlags(httptest.NewRequest("GET", "/?query="+url.QueryEscape(handler), nil), `count_over_time({app="a"} | logfmt --keep-empty [5m])`)
	plain := httptest.NewRequest("GET", "/?query="+url.QueryEscape(handler), nil)
	keys := map[string]bool{}
	for _, site := range []responseKeySite{responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange} {
		for _, req := range []struct {
			name string
			key  string
		}{
			{"strict", responseKeyFencesForMode(strict, handler, site, true)},
			{"keep-empty", responseKeyFencesForMode(keep, handler, site, true)},
			{"bare", responseKeyFencesForMode(plain, handler, site, true)},
		} {
			k := fmt.Sprint(site) + "|" + req.key
			if keys[k] {
				t.Fatalf("site %v: the %s query's response key is another's", site, req.name)
			}
			keys[k] = true
		}
	}
}

// Only the buckets some step reads count: with a step above the range, a group whose rows lie between two steps'
// windows names no series and answers no pipeline error (Loki never reads it); a group read by a step answers the
// error of the first step that reads one, that step's least series named.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityLineSeriesReadsOnlyStepWindows(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 500})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	ctx := context.Background()
	spec, ok := p.bareParserMetricSpec(p.labelsFor(ctx), `count_over_time({app="a"} | logfmt [1m])`)
	if !ok {
		t.Fatal("no spec")
	}
	// Steps every 10 minutes from fetchStart+1m, a one-minute range: the buckets of minutes 1..9 after a step lie
	// between windows.
	fetchStart := time.Unix(1_800_000_000, 0)
	grid := logfmtIdentityGrid{evalStart: fetchStart.Add(time.Minute).UnixNano(), evalEnd: fetchStart.Add(time.Hour).UnixNano(), step: int64(10 * time.Minute), rng: int64(time.Minute)}
	at := fetchStart.Unix()
	group := func(line string, minute int64) string {
		return fmt.Sprintf(`{"metric":{"_stream":"{app=\"a\"}","_msg":%q},"values":[[%d,"1"]]}`, line, at+60*minute)
	}
	strict := &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, Strict: true}
	read := func(groups ...string) (map[string]manualSeriesSamples, error) {
		v, err := fj.Parse("[" + strings.Join(groups, ",") + "]")
		if err != nil {
			t.Fatal(err)
		}
		namer := p.newRootNamer(ctx, nil, spec)
		defer namer.close()
		return logfmtIdentityLineSeries(ctx, namer, strict, p.newLogRowLevels(), v.GetArray(), grid, fetchStart, time.Minute, false, 500)
	}
	// A rejected line between windows (minute 5), a clean one read by the first step (minute 0) and one between windows.
	series, err := read(group(`k=v=w`, 5), group(`a=1`, 0), group(`b=1`, 3))
	if err != nil || len(series) != 1 {
		t.Fatalf("a line between windows counts: %v, %v", series, err)
	}
	// Rejected lines read by the second step (minute 10) and the first (minute 0): the first step's is named.
	_, err = read(group(`late=1 k=v=w`, 10), group(`early="x`, 0), group(`a=1`, 0))
	if err == nil || !holdsAll(err.Error(), "LogfmtParserErr", "pos 9 : unterminated quoted value") {
		t.Fatalf("error %v, want the first step's", err)
	}
	if _, err = read(group(`z=1 k=v=w`, 10), group(`a=1 k=v=w`, 10)); err == nil || !holdsAll(err.Error(), `a="1"`) {
		t.Fatalf("error %v, want the step's least series", err)
	}
}

// holdsAll reports s holding every one of subs.
func holdsAll(s string, subs ...string) bool {
	for _, sub := range subs {
		if !strings.Contains(s, sub) {
			return false
		}
	}
	return true
}

// A query written with logfmt flags is answered by the line read alone (no list of the window's distinct lines, whether
// the flags read any of them otherwise or not): past the bound or with a bound that fails the route declines the
// window (the screened read reads the line without the flags), and the line read names the groups with the flags.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityFlaggedLineReadOnly(t *testing.T) {
	keep := &logqlpkg.ParserStage{Type: logqlpkg.ParserLogfmt, KeepEmpty: true}
	for _, c := range []struct {
		name   string
		n      int
		limit  int
		served bool
		want   map[string]int
	}{
		{"within the limit", 2, 500, true, map[string]int{"listing": 1, "bound": 1, "line": 1}},
		// the series probe does not prove the window's series over the limit (semantics/logfmt-flags-bare-metric-past-line-bound)
		{"past the limit", 501, 500, false, map[string]int{"listing": 1, "bound": 1, "probe": 1}},
		{"bound fails", -1, 500, false, map[string]int{"listing": 1, "bound": 1}},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, calls := logfmtIdentityGateBackend(t, c.n, "")
			defer srv.Close()
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: c.limit})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			const q = `count_over_time({app="a"} | logfmt [1m])`
			ctx := context.Background()
			plan := p.logfmtIdentityPlan(q)
			spec, _ := p.bareParserMetricSpec(p.labelsFor(ctx), q)
			end := time.Unix(1_800_000_000, 0)
			spec, _ = resolveBareParserMetricRangeWindow(spec, fmt.Sprint(end.Add(-time.Hour).Unix()), fmt.Sprint(end.Unix()), "60")
			series, served, err := p.fetchLogfmtIdentityBuckets(ctx, plan, keep, spec, end.Add(-time.Hour).UnixNano(), end.UnixNano(), int64(time.Minute))
			if err != nil || served != c.served {
				t.Fatalf("served %v, err %v", served, err)
			}
			if got := calls(); fmt.Sprint(got) != fmt.Sprint(c.want) {
				t.Fatalf("calls %v, want %v", got, c.want)
			}
			if c.served {
				// Two lines of one key set, `b=2  a=1` and `a=1 b=2`: one series either way.
				if len(series) != 1 {
					t.Fatalf("series %v", series)
				}
			}
		})
	}
}

// logfmtIdentityRepeatBackend is a VictoriaLogs whose rows repeat one of distinct lines bucket after bucket: bucket k
// holds the line `b= n=<k mod distinct>`, so a window has at most distinct groups however long it is, and two spans of
// one window hold the same lines. The bound counts a span's buckets of the request's grid (bucket wide). A stats read that is not the line read (the flag-blind routes, answered with each line's canonical value) is counted as blind, and the
// distinct lines of a --strict window's screen (each well formed) as distinct.
// A raw-row read (the per-entry evaluator's) answers a row a bucket, the line `connection <k mod distinct> closed`
// (text without pairs: one series bare or --strict), and is counted as rows.
func logfmtIdentityRepeatBackend(t *testing.T, distinct int64, bucket time.Duration) (*httptest.Server, func() map[string]int) {
	t.Helper()
	var mu sync.Mutex
	calls := map[string]int{}
	note := func(kind string) {
		mu.Lock()
		calls[kind]++
		mu.Unlock()
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		switch r.URL.Path {
		case "/select/logsql/field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100},{"value":"app","hits":100}]}`))
		case "/select/logsql/stream_field_names":
			_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
		case "/select/logsql/stats_query_range":
			line := strings.Contains(query, "| stats by (_stream, level, detected_level, _msg) count() as c")
			if line {
				note("line")
			} else {
				note("blind")
			}
			start, _ := parseVLStatsTime(r.Form.Get("start"))
			end, _ := parseVLStatsTime(r.Form.Get("end"))
			step, _ := parseVLWholeDuration(r.Form.Get("step"))
			offset, _ := parseVLWholeDuration(r.Form.Get("offset"))
			values := map[int64][]string{}
			for k := statsExtentFloorDiv(start+offset, step); k <= statsExtentFloorDiv(end-1+offset, step); k++ {
				i := ((k % distinct) + distinct) % distinct
				values[i] = append(values[i], fmt.Sprintf(`[%.9f,"1"]`, float64(k*step-offset)/1e9))
			}
			series := make([]string, 0, len(values))
			for i := int64(0); i < distinct; i++ { // in VictoriaLogs' order of the labels, as the extent cache keeps them
				v := values[i]
				switch {
				case len(v) == 0:
				case line:
					series = append(series, fmt.Sprintf(`{"metric":{"__name__":"c","_stream":"{app=\"a\"}","_msg":"b= n=%03d"},"values":[%s]}`, i, strings.Join(v, ",")))
				default:
					// the screened read: each line's canonical value, as the series probe reads it
					series = append(series, fmt.Sprintf(`{"metric":{"__name__":"c","__lvp_sid":"{__lvp_p_n=\"%03d\",_stream=\"{app=\\\"a\\\"}\",detected_level=\"info\"}","__lvp_d":""},"values":[%s]}`, i, strings.Join(v, ",")))
				}
			}
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[%s]}}`, strings.Join(series, ","))
		case "/select/logsql/query":
			if strings.Contains(query, "| uniq by (__lvp_sid, __lvp_d)") {
				// the series probe: the canonical value of each distinct line, a series of its own
				note("probe")
				for i := int64(0); i < distinct; i++ {
					fmt.Fprintf(w, `{"__lvp_sid":"{__lvp_p_n=\"%03d\",_stream=\"{app=\\\"a\\\"}\",detected_level=\"info\"}","__lvp_d":""}`+"\n", i)
				}
				return
			}
			if strings.Contains(query, "NOT _msg:~") && (strings.Contains(query, "| stats count_uniq(") || strings.Contains(query, "| sort by (_time) limit ")) {
				// the flag screen's candidates: every line is plain (`b= n=<k>`), so there are none: no row of the screen's
				// first read, a count of none
				note("candidates")
				if !strings.Contains(query, "| sort by (_time) limit ") {
					_, _ = w.Write([]byte(`{"n":"0"}` + "\n"))
				}
				return
			}
			if strings.Contains(query, "| stats by (_msg) count() as c") {
				// the distinct lines a --strict window is screened with: the line read's lines, each well formed
				note("distinct")
				for i := int64(0); i < distinct; i++ {
					fmt.Fprintf(w, `{"_msg":"b= n=%03d","c":"1"}`+"\n", i)
				}
				return
			}
			if strings.Contains(query, "| stats count_uniq(_stream, level, detected_level, _msg) limit ") {
				note("bound")
				from, _ := parseVLStatsTime(r.Form.Get("start"))
				to, _ := parseVLStatsTime(r.Form.Get("end"))
				n := int64(to-from) / int64(bucket)
				if n > distinct {
					n = distinct
				}
				fmt.Fprintf(w, `{"n":"%d"}`+"\n", n)
				return
			}
			if strings.Contains(query, " as __p_h ") {
				note("levels") // the stored level fields' presence, not a row read
			} else {
				note("rows")
			}
			from, _ := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
			to, _ := time.Parse(time.RFC3339Nano, r.Form.Get("end"))
			for k := statsExtentFloorDiv(from.UnixNano()+int64(bucket)-1, int64(bucket)); k*int64(bucket) < to.UnixNano(); k++ {
				ts := time.Unix(0, k*int64(bucket)).UTC().Format(time.RFC3339Nano)
				fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"a\"}","app":"a","_msg":"connection %03d closed"}`+"\n", ts, ((k%distinct)+distinct)%distinct)
			}
		default:
			http.NotFound(w, r)
		}
	}))
	return srv, func() map[string]int {
		mu.Lock()
		defer mu.Unlock()
		out := calls
		calls = map[string]int{}
		return out
	}
}

// A flagged window moved past the one the caches hold is answered by the line read with the flags, as the window
// asked cold is: the lines the held buckets and the new ones share are one group each, so a window of fewer distinct
// lines than the series limit (and more held and new together) is not turned away, and no route that reads the
// line without the flags answers it.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityFlaggedMovedWindow(t *testing.T) {
	srv, calls := logfmtIdentityRepeatBackend(t, 50, 5*time.Second)
	defer srv.Close()
	newProxy := func() *Proxy {
		cc := cache.NewWithMaxBytes(time.Minute, 100000, 256<<20)
		t.Cleanup(cc.Close)
		p, err := New(Config{BackendURL: srv.URL, Cache: cc, LogLevel: "error", LabelStyle: LabelStyleUnderscores,
			MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60,
			QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeTestProxy(p) })
		return p
	}
	// Explore's 1 h window: a 5 s step of a 5 m range, read in 5 s buckets.
	const q = `count_over_time({app="a"} | logfmt --keep-empty [5m])`
	get := func(p *Proxy, start, end time.Time) (int, string) {
		t.Helper()
		params := url.Values{"query": {q}, "start": {fmt.Sprint(start.UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"5"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		p.statsExtentStores.wait()
		return rec.Code, rec.Body.String()
	}
	cached := newProxy()
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	if code, _ := get(cached, end.Add(-time.Hour), end); code != http.StatusOK {
		t.Fatalf("cold window: %d", code)
	}
	if got := calls(); got["blind"] != 0 || got["line"] == 0 {
		t.Fatalf("cold window calls %v", got)
	}
	for _, shift := range []time.Duration{time.Minute, 2 * time.Minute, 5 * time.Minute} {
		code, got := get(cached, end.Add(shift-time.Hour), end.Add(shift))
		moved := calls()
		wantCode, want := get(newProxy(), end.Add(shift-time.Hour), end.Add(shift))
		calls()
		if code != wantCode || got != want || moved["blind"] != 0 {
			t.Fatalf("moved by %v: calls %v, screened %v\n got %d %.400s\nwant %d %.400s", shift, moved,
				internalOperationCount(cached, logfmtIdentityLineOp, "screened"), code, got, wantCode, want)
		}
	}
}

// A window written with --keep-empty whose distinct lines are past the line read's bound answers what the window
// without the flag answers when the series probe proves its series over the limit: Loki's series limit error (the
// flag only adds labels). --strict past the bound is not proved by the probe: the stage runs on each entry
// (TestLogfmtIdentityEntriesSettledSteps, semantics/logfmt-flags-bare-metric-past-line-bound).
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityKeepEmptyPastBoundSeriesLimit(t *testing.T) {
	srv, calls := logfmtIdentityRepeatBackend(t, 100, 5*time.Second)
	defer srv.Close()
	p, err := New(Config{BackendURL: srv.URL, Cache: cache.NewWithMaxBytes(time.Minute, 100000, 256<<20), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	get := func(q string, end time.Time) (int, string) {
		t.Helper()
		params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"5"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		return rec.Code, rec.Body.String()
	}
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	wantCode, want := get(`count_over_time({app="a"} | logfmt [5m])`, end)
	if wantCode != http.StatusBadRequest || !strings.Contains(want, "maximum number of series (60) reached") {
		t.Fatalf("the window without the flag: %d %s, calls %v", wantCode, want, calls())
	}
	calls()
	code, got := get(`count_over_time({app="a"} | logfmt --keep-empty [5m])`, end.Add(time.Minute))
	if code != wantCode || got != want {
		t.Fatalf("--keep-empty past the bound: %d %s\nwant %d %s", code, got, wantCode, want)
	}
	if c := calls(); c["probe"] != 1 || c["blind"] != 0 || c["line"] != 0 {
		t.Fatalf("--keep-empty past the bound: calls %v", c)
	}
	// --strict is not proved by the probe's series: the stage runs on each entry without it.
	get(`count_over_time({app="a"} | logfmt --strict --keep-empty [5m])`, end.Add(2*time.Minute))
	if c := calls(); c["probe"] != 0 || c["line"] != 0 || c["rows"] == 0 {
		t.Fatalf("--strict past the bound: calls %v", c)
	}
}

// A flagged window past the line read's bound runs the stage on each entry (serveLogfmtIdentityEntries), each step's
// sample reading the entries of its window alone: a window moved past one the proxy answered reads its settled steps
// from the query steps cache and answers what a proxy that holds nothing answers.
//
// conformance: semantics/logfmt-flags-bare-metric-past-line-bound
func TestLogfmtIdentityEntriesSettledSteps(t *testing.T) {
	srv, calls := logfmtIdentityRepeatBackend(t, 100, 5*time.Second)
	defer srv.Close()
	newProxy := func() *Proxy {
		cc := cache.NewWithMaxBytes(time.Minute, 100000, 256<<20)
		t.Cleanup(cc.Close)
		p, err := New(Config{BackendURL: srv.URL, Cache: cc, LogLevel: "error", LabelStyle: LabelStyleUnderscores,
			MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60,
			QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeTestProxy(p) })
		return p
	}
	// 100 distinct lines past a limit of 60, one series under --strict (no pairs).
	const q = `count_over_time({app="a"} | logfmt --strict [1m])`
	get := func(p *Proxy, start, end time.Time) (int, string) {
		t.Helper()
		params := url.Values{"query": {q}, "start": {fmt.Sprint(start.UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		p.WaitOffRequestPathStores()
		return rec.Code, rec.Body.String()
	}
	cached := newProxy()
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	code, cold := get(cached, end.Add(-time.Hour), end)
	if c := calls(); code != http.StatusOK || c["rows"] == 0 || c["blind"] != 0 || strings.Count(cold, `"metric"`) != 1 {
		t.Fatalf("cold window: %d %.300s, calls %v", code, cold, c)
	}
	before := internalOperationCount(cached, "query_steps_cache", "partial")
	code, got := get(cached, end.Add(5*time.Minute-time.Hour), end.Add(5*time.Minute))
	calls()
	wantCode, want := get(newProxy(), end.Add(5*time.Minute-time.Hour), end.Add(5*time.Minute))
	if code != wantCode || got != want {
		t.Fatalf("moved window: %d %.400s\nwant %d %.400s", code, got, wantCode, want)
	}
	if internalOperationCount(cached, "query_steps_cache", "partial") <= before {
		t.Fatal("the moved window read none of its settled steps from the cache")
	}
}

// A range function written with logfmt flags alone, over a window whose lines the flags all read as the bare reader
// does, is answered by the line read, the read of the same function without the flags: a window that function read
// before is answered from the stats extent cache with no VictoriaLogs call, and a moved window reads only its new
// buckets with that one read, no list of the window's lines and no per-row read of the rows VictoriaLogs may parse
// otherwise. The answers equal the uncached ones.
//
// conformance: semantics/logfmt-flags-bare-metric-identity, quality/query-range-extent-cache
func TestLogfmtIdentityFlaggedSharesLineRead(t *testing.T) {
	for _, stage := range []*logqlpkg.ParserStage{
		{Type: logqlpkg.ParserLogfmt, Strict: true},
		{Type: logqlpkg.ParserLogfmt, KeepEmpty: true},
	} {
		t.Run(stage.String(), func(t *testing.T) {
			log := &logfmtIdentityCallLog{}
			var wide atomic.Int64
			var dirty atomic.Bool
			dirty.Store(true)
			srv := logfmtIdentityExtentBackend(t, log, &wide, &dirty, true)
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
			const q = `count_over_time({app="a"} | logfmt [5m])`
			fetch := func(p *Proxy, st *logqlpkg.ParserStage, end time.Time) (string, []string) {
				t.Helper()
				ctx := context.Background()
				if p.queryRangeExtentCache {
					ctx = context.WithValue(ctx, statsExtentRequestKey{}, true)
				}
				plan := p.logfmtIdentityPlan(q)
				spec, _ := p.bareParserMetricSpec(p.labelsFor(ctx), q)
				start := end.Add(-time.Hour)
				spec, _ = resolveBareParserMetricRangeWindow(spec, fmt.Sprint(start.Unix()), fmt.Sprint(end.Unix()), "60")
				series, served, err := p.fetchLogfmtIdentityBuckets(ctx, plan, st, spec, start.UnixNano(), end.UnixNano(), int64(time.Minute))
				if !served || err != nil {
					t.Fatalf("served %v, err %v", served, err)
				}
				answer, err := buildHitsRangeMetricMatrix(spec.funcName, series, start, end, time.Minute, spec.rangeWindow, 64<<20)
				if err != nil {
					t.Fatal(err)
				}
				return string(answer), log.take()
			}
			onlyLineReads := func(calls []string) bool {
				for _, c := range calls {
					if strings.Contains(c, "__lvp_") || strings.Contains(c, "| stats by (_msg)") {
						return false
					}
				}
				return true
			}
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			bare, _ := fetch(cached, logfmtIdentityStage, end)
			want, _ := fetch(uncached, stage, end)
			if want != bare {
				t.Fatalf("the flags read a neutral window otherwise:\n%s\n%s", want, bare)
			}
			if got, calls := fetch(cached, stage, end); got != want || len(calls) != 0 {
				t.Fatalf("a window the bare query read made %d calls: %v", len(calls), calls)
			}
			moved := end.Add(10 * time.Minute)
			want, _ = fetch(uncached, stage, moved)
			got, calls := fetch(cached, stage, moved)
			if got != want || len(calls) == 0 || !onlyLineReads(calls) {
				t.Fatalf("moved window: equal %v, calls %v", got == want, calls)
			}
		})
	}
}
