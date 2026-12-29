package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// A --strict leaf under an aggregation is answered through the identity route alone when the route takes its window
// (no raw row): every distinct line well formed, by the line read of the query without the flag (serveFlagsNeutral:
// --strict rejects none of them); a window that holds a malformed line, by the line read, the window listed once; a
// window of more distinct lines than the limit, by the flag screen and the query without the flag
// (serveFlagsByCandidates), or past it by the leaf's line read under the folded operands' ceiling. The series limit is
// held on the aggregation's series with the limit's own number (the folded operands' ceiling never shows), and a
// window the route turns away (its bound cannot be read) is
// read once, by the aggregation's own entry read: the leaf never reads the entries itself.
//
// conformance: semantics/logfmt-strict-parser-error-not-raised, semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityWrappedStrictLeafReadOnce(t *testing.T) {
	for _, c := range []struct {
		name       string
		distinct   int64
		boundFails bool
		malformed  bool
		code       int
		series     int
		read       string
	}{
		{"leaf within the limit", 20, false, false, http.StatusOK, 20, "line"},
		{"leaf within the limit, a malformed line", 20, false, true, http.StatusOK, 20, "line"},
		{"aggregation past the limit", 100, false, false, http.StatusBadRequest, 0, "line"},
		{"leaf turned away", 20, true, false, http.StatusOK, 1, "rows"},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, calls := logfmtIdentityRepeatBackend(t, c.distinct, 5*time.Second)
			defer srv.Close()
			target, _ := url.Parse(srv.URL)
			forward := httputil.NewSingleHostReverseProxy(target)
			front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				form, _ := url.ParseQuery(string(body))
				query := form.Get("query") + r.URL.Query().Get("query")
				if c.boundFails && strings.Contains(query, "count_uniq(_stream, level, detected_level, _msg)") {
					http.Error(w, "busy", http.StatusServiceUnavailable)
					return
				}
				if c.malformed && strings.Contains(query, "| stats by (_msg) count() as c") {
					_, _ = w.Write([]byte(`{"_msg":"b= n=000","c":"1"}` + "\n" + `{"_msg":"b=x\"y","c":"1"}` + "\n"))
					return
				}
				forward.ServeHTTP(w, r)
			}))
			defer front.Close()
			p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			const q = `sum without (app) (count_over_time({app="a"} | logfmt --strict [1m]))`
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			got, body := calls(), rec.Body.String()
			if rec.Code != c.code || strings.Count(body, `"metric"`) != c.series || strings.Contains(body, "(20000)") {
				t.Fatalf("answer %d %.300s, calls %v", rec.Code, body, got)
			}
			if c.code != http.StatusOK && !strings.Contains(body, "maximum number of series (60)") {
				t.Fatalf("limit text %.300s", body)
			}
			for _, read := range []string{"blind", "line", "rows"} {
				if (got[read] > 0) != (read == c.read) {
					t.Fatalf("calls %v, want the %s read alone", got, c.read)
				}
			}
			if got["distinct"] > 1 {
				t.Fatalf("calls %v: the window's lines listed more than once", got)
			}
		})
	}
}

// A --keep-empty query under an aggregation whose window holds no key without a value is answered as the query without
// the flag (serveFlagsNeutral): the line read of that query, no raw row. A window with such a key (`b=`) is read entry by entry,
// as Loki's reader writes the key as a label.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityWrappedKeepEmptyNeutral(t *testing.T) {
	for _, c := range []struct {
		name  string
		clean bool
		read  string
	}{
		{"no key without a value", true, "line"},
		{"a key without a value", false, "rows"},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, calls := logfmtIdentityRepeatBackend(t, 20, 5*time.Second)
			defer srv.Close()
			target, _ := url.Parse(srv.URL)
			forward := httputil.NewSingleHostReverseProxy(target)
			front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				r.Body = io.NopCloser(bytes.NewReader(body))
				form, _ := url.ParseQuery(string(body))
				if c.clean && strings.Contains(form.Get("query")+r.URL.Query().Get("query"), "| stats by (_msg) count() as c") {
					_, _ = w.Write([]byte(`{"_msg":"b=1 n=000","c":"1"}` + "\n" + `{"_msg":"n=001","c":"1"}` + "\n"))
					return
				}
				forward.ServeHTTP(w, r)
			}))
			defer front.Close()
			p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			const q = `sum without (app) (count_over_time({app="a"} | logfmt --keep-empty [1m]))`
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			got := calls()
			if rec.Code != http.StatusOK {
				t.Fatalf("answer %d %.300s, calls %v", rec.Code, rec.Body.String(), got)
			}
			for _, read := range []string{"blind", "line", "rows"} {
				if (got[read] > 0) != (read == c.read) {
					t.Fatalf("calls %v, want the %s read alone", got, c.read)
				}
			}
		})
	}
}

// An aggregation that answers fewer series than its operand holds Loki's series limit on its own series: the operand
// of a flagged range read entry by entry (a key per line, past the line read's bound) may hold more series than the
// limit, as Loki counts only the query's series. An aggregation whose own series pass the limit answers Loki's error
// with the limit's number.
//
// conformance: semantics/logfmt-strict-parser-error-not-raised
func TestLogfmtIdentityWrappedEntriesCountTheirOwnSeries(t *testing.T) {
	for _, c := range []struct {
		q      string
		code   int
		series int
	}{
		{`avg by (method) (bytes_rate({app="a"} | logfmt --strict [1m]))`, http.StatusOK, 1},
		{`max by (app) (count_over_time({app="a"} | logfmt --strict [1m]))`, http.StatusOK, 1},
		{`sum without (method) (count_over_time({app="a"} | logfmt --strict [1m]))`, http.StatusBadRequest, 0},
		{`sort_desc(count_over_time({app="a"} | logfmt --strict [1m]))`, http.StatusBadRequest, 0},
	} {
		t.Run(c.q, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				query := r.Form.Get("query")
				switch r.URL.Path {
				case "/select/logsql/field_names":
					_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100},{"value":"app","hits":100}]}`))
				case "/select/logsql/stream_field_names":
					_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
				case "/select/logsql/stats_query_range":
					_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
				case "/select/logsql/query":
					switch {
					case strings.Contains(query, "count_uniq("):
						_, _ = w.Write([]byte(`{"n":"100000"}` + "\n"))
					case strings.Contains(query, "uniq by ("), strings.Contains(query, "| stats"):
					default:
						from, _ := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
						to, _ := time.Parse(time.RFC3339Nano, r.Form.Get("end"))
						for ts := from.Truncate(time.Second).Add(time.Second); ts.Before(to); ts = ts.Add(time.Second) {
							fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"a\"}","app":"a","_msg":"method=GET k%d=1"}`+"\n", ts.UTC().Format(time.RFC3339Nano), ts.Unix())
						}
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 30})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			params := url.Values{"query": {c.q}, "start": {fmt.Sprint(end.Add(-10 * time.Minute).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			body := rec.Body.String()
			if rec.Code != c.code || strings.Count(body, `"metric"`) != c.series || strings.Contains(body, "(20000)") {
				t.Fatalf("answer %d %.300s", rec.Code, body)
			}
			if c.code != http.StatusOK && !strings.Contains(body, "maximum number of series (30)") {
				t.Fatalf("limit text %.300s", body)
			}
		})
	}
}

// The evaluation a pipeline error is raised at travels with it, and a nested request's writer under the query steps
// tee still hears the error behind a failed answer.
//
// conformance: semantics/logfmt-strict-parser-error-not-raised
func TestOrderedJSONPipelineErrorFailingAt(t *testing.T) {
	base := &orderedJSONPipelineError{}
	at := base.failingAt(42)
	if at == base || at.at != 42 || base.at != 0 {
		t.Fatalf("failingAt %+v from %+v", at, base)
	}
	buffered := &bufferedResponseWriter{header: make(http.Header)}
	tee := &queryStepsTee{ResponseWriter: buffered, run: &queryStepsRun{}}
	tee.recordFailure(at)
	var got *orderedJSONPipelineError
	if !errors.As(buffered.failure, &got) || got.at != 42 {
		t.Fatalf("failure %v", buffered.failure)
	}
	(&queryStepsTee{ResponseWriter: httptest.NewRecorder(), run: &queryStepsRun{}}).recordFailure(at) // no recorder: no-op
}

// A leaf read under the folded operands' ceiling for a wrapped query leaves nothing a later request of the leaf
// alone reads past its own series limit: the leaf alone answers on a proxy that answered the wrapped query first
// what it answers on a proxy that holds nothing.
//
// conformance: semantics/logfmt-strict-parser-error-not-raised
func TestLogfmtIdentityWrappedLeafCeilingStaysOwn(t *testing.T) {
	srv, _ := logfmtIdentityRepeatBackend(t, 100, 5*time.Second)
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
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	get := func(p *Proxy, q string) (int, string) {
		params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		p.WaitOffRequestPathStores()
		return rec.Code, rec.Body.String()
	}
	const leaf = `count_over_time({app="a"} | logfmt --strict [1m])`
	cached := newProxy()
	if code, body := get(cached, `sum without (n) (`+leaf+`)`); code != http.StatusOK || strings.Count(body, `"metric"`) != 1 {
		t.Fatalf("wrapped: %d %.300s", code, body)
	}
	code, got := get(cached, leaf)
	wantCode, want := get(newProxy(), leaf)
	if code != wantCode || got != want {
		t.Fatalf("leaf alone after the wrapped query: %d %.300s\nwant %d %.300s", code, got, wantCode, want)
	}
}

// A flagged range the line read turns away whose first evaluation passes the series limit (a key per line) is
// answered with Loki's series limit error from that evaluation's window alone: no read of the rest of the range,
// for the leaf alone and under a wrapper.
//
// conformance: semantics/logfmt-flags-bare-metric-past-line-bound
func TestLogfmtIdentityEntriesFirstStepDecides(t *testing.T) {
	for _, q := range []string{
		`count_over_time({app="a"} | logfmt --strict [1m])`,
		`label_replace(count_over_time({app="a"} | logfmt --strict [1m]), "dst", "$1", "app", "(.*)")`,
	} {
		t.Run(q, func(t *testing.T) {
			var mu sync.Mutex
			var widest time.Duration
			raw := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				query := r.Form.Get("query")
				switch r.URL.Path {
				case "/select/logsql/field_names":
					_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100},{"value":"app","hits":100}]}`))
				case "/select/logsql/stream_field_names":
					_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
				case "/select/logsql/stats_query_range":
					_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
				case "/select/logsql/query":
					switch {
					case strings.Contains(query, "count_uniq("):
						_, _ = w.Write([]byte(`{"n":"100000"}` + "\n"))
					case strings.Contains(query, "uniq by ("), strings.Contains(query, "| stats"):
					default:
						from, _ := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
						to, _ := time.Parse(time.RFC3339Nano, r.Form.Get("end"))
						mu.Lock()
						raw++
						widest = max(widest, to.Sub(from))
						mu.Unlock()
						for ts := from.Truncate(time.Second).Add(time.Second); ts.Before(to); ts = ts.Add(time.Second) {
							fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"a\"}","app":"a","_msg":"k%d=1"}`+"\n", ts.UTC().Format(time.RFC3339Nano), ts.Unix())
						}
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 30})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "maximum number of series (30)") {
				t.Fatalf("answer %d %.300s", rec.Code, rec.Body.String())
			}
			if raw == 0 || widest > 2*time.Minute {
				t.Fatalf("raw reads %d, widest window %v: want the first evaluation's window alone", raw, widest)
			}
		})
	}
}

// An aggregation over a flagged range function whose operand names more series over the range than the folded
// operands' ceiling (a key on every line), each step's few, is read in spans of steps whose windows hold no more lines
// than the ceiling: the answer is the range read whole (a proxy without the ceiling: its limit above it), to the
// byte, and a pipeline error in a later span is the answer as the whole read writes it.
//
// conformance: semantics/logfmt-strict-parser-error-not-raised
func TestLogfmtIdentityWrappedOperandReadInSpans(t *testing.T) {
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	start := end.Add(-30 * time.Minute)
	const every = 50 * time.Millisecond
	first := start.Add(-time.Minute)
	for _, c := range []struct {
		q   string
		bad bool
	}{
		{`avg by (method) (bytes_rate({app="a"} | logfmt --strict [1m]))`, false},
		{`sort_desc(max by (method) (count_over_time({app="a"} | logfmt --strict [1m])))`, false},
		{`topk(1, avg by (method) (rate({app="a"} | logfmt --keep-empty [1m])))`, false},
		{`avg by (method) (count_over_time({app="a"} | logfmt --strict [1m]))`, true},
	} {
		t.Run(c.q, func(t *testing.T) {
			line := func(at time.Time) string {
				if c.bad && at.Equal(start.Add(20*time.Minute)) {
					return `method=GET k="unterminated`
				}
				return fmt.Sprintf("method=GET k%d=1", at.UnixMilli())
			}
			var mu sync.Mutex
			raw := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				query := r.Form.Get("query")
				from, _ := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
				to, _ := time.Parse(time.RFC3339Nano, r.Form.Get("end"))
				lines := func(fn func(at time.Time)) {
					for at := first; !at.After(end); at = at.Add(every) {
						if !at.Before(from) && !at.After(to) {
							fn(at)
						}
					}
				}
				switch r.URL.Path {
				case "/select/logsql/field_names":
					_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100},{"value":"app","hits":100}]}`))
				case "/select/logsql/stream_field_names":
					_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
				case "/select/logsql/stats_query_range":
					if !strings.HasSuffix(query, "| stats count() as c") {
						_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
						return
					}
					step, _ := time.ParseDuration(r.Form.Get("step"))
					counts := map[int64]int{}
					lines(func(at time.Time) { counts[from.Add(at.Sub(from).Truncate(step)).Unix()]++ })
					var values []string
					for at := from; at.Before(to); at = at.Add(step) {
						if n := counts[at.Unix()]; n > 0 {
							values = append(values, fmt.Sprintf(`[%d,"%d"]`, at.Unix(), n))
						}
					}
					_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[` + strings.Join(values, ",") + `]}]}}`))
				case "/select/logsql/query":
					switch {
					case strings.Contains(query, "count_uniq("):
						// past every bound: the line read turns the window away, the entries are read
						_, _ = w.Write([]byte(`{"n":"1000000"}` + "\n"))
					case strings.Contains(query, "uniq by ("), strings.Contains(query, "| stats"):
					default:
						mu.Lock()
						raw++
						mu.Unlock()
						lines(func(at time.Time) {
							fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"a\"}","app":"a","_msg":%q}`+"\n", at.UTC().Format(time.RFC3339Nano), line(at))
						})
					}
				default:
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			ask := func(limit int) (*httptest.ResponseRecorder, int) {
				mu.Lock()
				raw = 0
				mu.Unlock()
				p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
					LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: limit})
				if err != nil {
					t.Fatal(err)
				}
				defer closeTestProxy(p)
				params := url.Values{"query": {c.q}, "start": {fmt.Sprint(start.UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
				rec := httptest.NewRecorder()
				p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				mu.Lock()
				defer mu.Unlock()
				return rec, raw
			}
			whole, _ := ask(foldedGroupsSeriesCeiling * 2)
			spanned, reads := ask(30)
			if spanned.Code != whole.Code || spanned.Body.String() != whole.Body.String() {
				t.Fatalf("spans %d %.400s\nwhole %d %.400s", spanned.Code, spanned.Body.String(), whole.Code, whole.Body.String())
			}
			if c.bad != (whole.Code == http.StatusBadRequest) || reads < 3 ||
				!c.bad && strings.Count(whole.Body.String(), "[") < 30 || c.bad && !strings.Contains(whole.Body.String(), "LogfmtParserErr") {
				t.Fatalf("answer %d %.300s, %d raw reads", whole.Code, whole.Body.String(), reads)
			}
		})
	}
}

// flaggedWindowBackend is a VictoriaLogs whose rows hold line(k) in the k-th bucket (bucket wide) and whose distinct
// lines are line(0..distinct-1): the whole-window screen (the bound count and the distinct lines) waits screenDelay
// first, or until the request is cancelled. The calls are counted by kind: bound (with its window), distinct, line
// (the line read), rows (a raw read, with its window's length) and other.
func flaggedWindowBackend(t *testing.T, line func(k int64) string, distinct int64, bucket, screenDelay time.Duration) (*httptest.Server, func() []string) {
	t.Helper()
	var mu sync.Mutex
	var calls []string
	note := func(kind string) {
		mu.Lock()
		calls = append(calls, kind)
		mu.Unlock()
	}
	wait := func(r *http.Request) {
		select {
		case <-time.After(screenDelay):
		case <-r.Context().Done():
		}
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
			from, _ := parseVLStatsTime(r.Form.Get("start"))
			to, _ := parseVLStatsTime(r.Form.Get("end"))
			step, _ := parseVLWholeDuration(r.Form.Get("step"))
			if !strings.Contains(query, "_msg) count() as c") {
				note("other")
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
				return
			}
			note("line")
			values := map[string][]string{}
			var order []string
			for k := statsExtentFloorDiv(from, step); k*step < to; k++ {
				l := line(k * step / int64(bucket))
				if values[l] == nil {
					order = append(order, l)
				}
				values[l] = append(values[l], fmt.Sprintf(`[%.9f,"1"]`, float64(k*step)/1e9))
			}
			series := make([]string, 0, len(order))
			for _, l := range order {
				series = append(series, fmt.Sprintf(`{"metric":{"__name__":"c","_stream":"{app=\"a\"}","_msg":%q},"values":[%s]}`, l, strings.Join(values[l], ",")))
			}
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[%s]}}`, strings.Join(series, ","))
		case "/select/logsql/query":
			switch {
			case strings.Contains(query, "count_uniq(") && strings.Contains(query, `_msg:~"="`):
				// the key witness's count (lower.LogfmtKeyWitness): the distinct lines holding "="
				note("witness")
				n := 0
				for k := int64(0); k < distinct; k++ {
					if strings.Contains(line(k), "=") {
						n++
					}
				}
				fmt.Fprintf(w, `{"n":"%d"}`+"\n", n)
			case strings.Contains(query, "count_uniq("):
				note("bound " + r.Form.Get("start") + " " + r.Form.Get("end"))
				wait(r)
				fmt.Fprintf(w, `{"n":"%d"}`+"\n", distinct)
			case strings.Contains(query, "| stats by (_msg) count() as c"):
				note("distinct")
				wait(r)
				for k := int64(0); k < distinct; k++ {
					fmt.Fprintf(w, `{"_msg":%q,"c":"1"}`+"\n", line(k))
				}
			case strings.Contains(query, "| sort by (_time) limit "):
				// the flag screen's candidate rows in time order, at most the limit (every line is a candidate): one row
				// for each distinct line here, at its first time. The key witness (lower.LogfmtKeyWitness) keeps the lines
				// holding "=".
				witness := strings.Contains(query, `_msg:~"="`)
				note(map[bool]string{false: "candidates", true: "witness"}[witness])
				wait(r)
				limit, _ := strconv.Atoi(strings.Fields(query[strings.LastIndex(query, " limit ")+7:])[0])
				from, _ := parseVLStatsTime(r.Form.Get("start"))
				to, _ := parseVLStatsTime(r.Form.Get("end"))
				seen := map[string]bool{}
				for k := statsExtentFloorDiv(from+int64(bucket)-1, int64(bucket)); k*int64(bucket) < to && limit > 0; k++ {
					if l := line(k); !seen[l] && (!witness || strings.Contains(l, "=")) {
						seen[l] = true
						limit--
						ts := time.Unix(0, k*int64(bucket)).UTC().Format(time.RFC3339Nano)
						fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"a\"}","_msg":%q}`+"\n", ts, l)
					}
				}
			case strings.Contains(query, "min(_time)"):
				// the flag screen's candidate lines, each with its first row's time (every line is a candidate; the key
				// witness keeps the lines holding "=")
				witness := strings.Contains(query, `_msg:~"="`)
				note(map[bool]string{false: "candidates", true: "witness"}[witness])
				wait(r)
				from, _ := parseVLStatsTime(r.Form.Get("start"))
				to, _ := parseVLStatsTime(r.Form.Get("end"))
				seen := map[string]bool{}
				for k := statsExtentFloorDiv(from+int64(bucket)-1, int64(bucket)); k*int64(bucket) < to; k++ {
					if l := line(k); !seen[l] && (!witness || strings.Contains(l, "=")) {
						seen[l] = true
						ts := time.Unix(0, k*int64(bucket)).UTC().Format(time.RFC3339Nano)
						fmt.Fprintf(w, `{"_stream":"{app=\"a\"}","_msg":%q,"n":%q}`+"\n", l, ts)
					}
				}
			case strings.Contains(query, "| stats"), strings.Contains(query, "uniq by"):
				note("other")
			default:
				from, _ := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
				to, _ := time.Parse(time.RFC3339Nano, r.Form.Get("end"))
				note(fmt.Sprintf("rows %v", to.Sub(from).Round(time.Minute)))
				for k := statsExtentFloorDiv(from.UnixNano()+int64(bucket)-1, int64(bucket)); k*int64(bucket) < to.UnixNano(); k++ {
					ts := time.Unix(0, k*int64(bucket)).UTC().Format(time.RFC3339Nano)
					fmt.Fprintf(w, `{"_time":%q,"_stream":"{app=\"a\"}","app":"a","_msg":%q}`+"\n", ts, line(k))
				}
			}
		default:
			http.NotFound(w, r)
		}
	}))
	return srv, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), calls...)
	}
}

// askFlaggedRange answers q over the hour ending three hours ago at a one-minute step, from a proxy on srv with a
// series limit of 60.
func askFlaggedRange(t *testing.T, srv *httptest.Server, q string) (*httptest.ResponseRecorder, time.Duration) {
	t.Helper()
	p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
	rec := httptest.NewRecorder()
	began := time.Now()
	p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
	return rec, time.Since(began)
}

// A range query under Loki's parser hints (a sum by labels over the flagged range function, under a ranking: the flag
// screen alone does not answer it) whose first evaluation fails is answered by that first window's read, which runs
// alongside the whole-window flags screen and does not wait for it: the answer is the one the screen-first order
// writes (the screen answering at once), to the byte, and a window the first step does not decide reads that window
// once. The sum alone is answered by the flag screen (serveFlagsHintedSum): the same error, from the step that reads
// the rejected line, and no read of the first evaluation's window beside the screen.
//
// conformance: semantics/logfmt-strict-parser-error-not-raised
func TestLogfmtIdentityWrappedFirstStepBeforeScreen(t *testing.T) {
	const q = `topk(5, sum by (level) (count_over_time({app="a"} | logfmt --strict [5m])))`
	bad := func(k int64) string {
		if k%20 == 0 {
			return `=x level=info n=1` // rejected by --strict before the hinted level is read
		}
		return fmt.Sprintf("level=info n=%03d", k%20)
	}
	late := func(k int64) string {
		if k%20 == 0 {
			return `level=info n=1 =x` // rejected by --strict after the hinted level: no error under the hints
		}
		return fmt.Sprintf("level=info n=%03d", k%20)
	}
	t.Run("first step fails", func(t *testing.T) {
		quick, _ := flaggedWindowBackend(t, bad, 20, 5*time.Second, 0)
		defer quick.Close()
		want, _ := askFlaggedRange(t, quick, q)
		slow, calls := flaggedWindowBackend(t, bad, 20, 5*time.Second, 30*time.Second)
		defer slow.Close()
		got, took := askFlaggedRange(t, slow, q)
		if got.Code != http.StatusBadRequest || !strings.Contains(got.Body.String(), "LogfmtParserErr") ||
			got.Body.String() != want.Body.String() || got.Code != want.Code {
			t.Fatalf("answer %d %.300s\nscreen first %d %.300s", got.Code, got.Body.String(), want.Code, want.Body.String())
		}
		if took > 10*time.Second {
			t.Fatalf("answered after %v (calls %v): the first step waited for the screen", took, calls())
		}
	})
	t.Run("the sum alone, by the flag screen", func(t *testing.T) {
		const sum = `sum by (level) (count_over_time({app="a"} | logfmt --strict [5m]))`
		srv, calls := flaggedWindowBackend(t, bad, 20, 5*time.Second, 0)
		defer srv.Close()
		got, _ := askFlaggedRange(t, srv, sum)
		if got.Code != http.StatusBadRequest || !strings.Contains(got.Body.String(), "LogfmtParserErr") {
			t.Fatalf("answer %d %.300s", got.Code, got.Body.String())
		}
		// The reads of the unflagged answer asked beside the count ("other") start in no fixed order beside it; the
		// order that matters is the screen's candidate rows (one read, the window holds fewer than the limit) before the
		// failing step's rows.
		seen := slices.DeleteFunc(calls(), func(c string) bool { return c == "other" })
		if len(seen) < 2 || slices.Index(seen, "candidates") < 0 ||
			slices.Index(seen, "rows 5m0s") < slices.Index(seen, "candidates") {
			t.Fatalf("calls %v: want the screen (its candidate rows) before the failing step's read", seen)
		}
	})
	t.Run("first step decides nothing", func(t *testing.T) {
		// Not neutral (the screen finds the rejected line), no error under the hints: the evaluator answers, and the
		// first evaluation's window is not read a second time.
		srv, calls := flaggedWindowBackend(t, late, 20, 5*time.Second, 0)
		defer srv.Close()
		got, _ := askFlaggedRange(t, srv, q)
		first := 0
		for _, c := range calls() {
			if c == "rows 5m0s" {
				first++
			}
		}
		if got.Code != http.StatusOK || first > 1 {
			t.Fatalf("answer %d %.300s, calls %v: want the first window read at most once", got.Code, got.Body.String(), calls())
		}
	})
}

// A window's bounded line count is read once per request: the flags screen (under the series limit) and the leaf's
// line read (under the folded operands' ceiling) count one window, and the screen's exact count answers the leaf.
//
// conformance: semantics/logfmt-strict-parser-error-not-raised
func TestLogfmtIdentityWrappedBoundCountedOnce(t *testing.T) {
	line := func(k int64) string {
		if k%20 == 0 {
			return `=x level=info n=1`
		}
		return fmt.Sprintf("level=info n=%03d", k%20)
	}
	srv, calls := flaggedWindowBackend(t, line, 20, 5*time.Second, 0)
	defer srv.Close()
	got, _ := askFlaggedRange(t, srv, `sort_desc(avg by (n) (bytes_rate({app="a"} | logfmt --strict [5m])))`)
	if got.Code != http.StatusBadRequest || !strings.Contains(got.Body.String(), "LogfmtParserErr") {
		t.Fatalf("answer %d %.300s", got.Code, got.Body.String())
	}
	seen := map[string]int{}
	for _, c := range calls() {
		if strings.HasPrefix(c, "bound ") {
			seen[c]++
		}
	}
	for window, n := range seen {
		if n > 1 {
			t.Fatalf("bound read %d times for one window (%s): calls %v", n, window, calls())
		}
	}
	if len(seen) == 0 {
		t.Fatalf("no bound read: calls %v", calls())
	}
}

func TestLineBoundCounts(t *testing.T) {
	c := &lineBoundCounts{n: map[lineBoundKey]lineBoundCount{}}
	k := lineBoundKey{text: "q", from: 1, to: 2}
	if _, ok := c.within(k, 10); ok {
		t.Fatal("empty answered")
	}
	c.put(k, lineBoundCount{n: 61, budget: 60, capped: true})
	if within, ok := c.within(k, 50); !ok || within {
		t.Fatalf("capped past a smaller budget: %v %v", within, ok)
	}
	if _, ok := c.within(k, 100); ok {
		t.Fatal("capped answered a larger budget")
	}
	c.put(k, lineBoundCount{n: 30, budget: 20, capped: true}) // a smaller cap does not replace a larger one
	if within, ok := c.within(k, 55); !ok || within {
		t.Fatalf("held cap replaced: %v %v", within, ok)
	}
	c.put(k, lineBoundCount{n: 75, budget: 20000})
	if within, ok := c.within(k, 100); !ok || !within {
		t.Fatalf("exact count: %v %v", within, ok)
	}
	var none *lineBoundCounts
	none.put(k, lineBoundCount{n: 1})
	if _, ok := none.within(k, 1); ok {
		t.Fatal("nil answered")
	}
}

// A sum by labels directly over a flagged range function (Loki's parser hints) whose window the flag screen finds
// clean is answered by the screen and the query without the flags alone, whatever the window's distinct line count:
// no bound, no list of the window's distinct lines, no line read, no row read of the first evaluation's window.
//
// conformance: semantics/logfmt-strict-parser-error-not-raised, semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityHintedSumScreenOnly(t *testing.T) {
	for _, c := range []struct {
		q    string
		want map[string]int
	}{
		// --strict: the candidates' count (none) and the query without the flags
		{`sum by (b) (count_over_time({app="a"} | logfmt --strict [1m]))`, map[string]int{"blind": 1, "candidates": 1}},
		// --keep-empty: the grouping's candidates and the lines that write the key twice counted in one read (the
		// fake reads it as the candidates' count: none), and the query without the flags
		{`sum by (n) (rate({app="a"} | logfmt --keep-empty [1m]))`, map[string]int{"blind": 1, "candidates": 1}},
	} {
		q := c.q
		t.Run(q, func(t *testing.T) {
			srv, calls := logfmtIdentityRepeatBackend(t, 20, 5*time.Second)
			defer srv.Close()
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			if got := calls(); rec.Code != http.StatusOK || fmt.Sprint(got) != fmt.Sprint(c.want) {
				t.Fatalf("answer %d %.300s, calls %v: want the screen and the query without the flags alone", rec.Code, rec.Body.String(), got)
			}
			if internalOperationCount(p, logfmtIdentityLineOp, "wrapped_candidates_clean") != 1 {
				t.Fatal("clean screen not counted")
			}
		})
	}
}

// A wrapped flagged range function the screen answers as the query without the flags counts its window's distinct
// lines once, with the extent cache on as off: the screen counts the span the line read under it bounds (the extent
// grid's, which can start a bucket earlier than the query's window), so the line read answers its bound from that
// count instead of counting again.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityWrappedBoundOncePerRequest(t *testing.T) {
	line := func(k int64) string { return fmt.Sprintf("level=info n=%03d", k%20) }
	for _, extent := range []bool{false, true} {
		t.Run(fmt.Sprintf("extent=%v", extent), func(t *testing.T) {
			srv, calls := flaggedWindowBackend(t, line, 20, 5*time.Second, 0)
			defer srv.Close()
			p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(10*time.Minute, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60,
				QueryRangeExtentCache: extent, QueryRangeExtentCacheTTL: 10 * time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			params := url.Values{"query": {`avg by (n) (count_over_time({app="a"} | logfmt --strict [5m]))`},
				"start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"metric":{"n":"000"}`) {
				t.Fatalf("answer %d %.300s", rec.Code, rec.Body.String())
			}
			bounds := 0
			for _, c := range calls() {
				if strings.HasPrefix(c, "bound ") {
					bounds++
				}
			}
			if bounds != 1 || !slices.Contains(calls(), "line") {
				t.Fatalf("%d bound reads, want 1 and the line read: calls %v", bounds, calls())
			}
		})
	}
}

// A count of another window of the same text answers when it tells: within the budget over a window holding the asked
// one, past it over a window inside it; any other count, or another text, is asked again.
func TestLineBoundCountsOtherWindows(t *testing.T) {
	c := &lineBoundCounts{n: map[lineBoundKey]lineBoundCount{}}
	c.put(lineBoundKey{text: "q", from: 0, to: 100}, lineBoundCount{n: 30, budget: 60})
	c.put(lineBoundKey{text: "q", from: 40, to: 50}, lineBoundCount{n: 21, budget: 20, capped: true})
	for _, x := range []struct {
		k          lineBoundKey
		budget     int64
		within, ok bool
	}{
		{lineBoundKey{text: "q", from: 10, to: 100}, 30, true, true},  // inside the exact 30: within
		{lineBoundKey{text: "q", from: 10, to: 100}, 20, false, true}, // the capped count inside it: past
		{lineBoundKey{text: "q", from: 10, to: 30}, 20, false, false}, // 30 over a wider window does not tell 20
		{lineBoundKey{text: "q", from: 0, to: 101}, 70, false, false}, // the wider window may hold more
		{lineBoundKey{text: "r", from: 10, to: 100}, 30, false, false},
	} {
		if within, ok := c.within(x.k, x.budget); within != x.within || ok != x.ok {
			t.Fatalf("%+v budget %d: %v %v, want %v %v", x.k, x.budget, within, ok, x.within, x.ok)
		}
	}
}

// A wrapped flagged query asks its independent reads at once (the bound and the list of distinct lines), and none cancels
// another: fifty runs of the same request make the same calls and answer the same bytes, whether the window is neutral
// (answered as the query without the flags) or not (read entry by entry). Run under -race.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityWrappedReadsAreDeterministic(t *testing.T) {
	for _, clean := range []bool{true, false} {
		t.Run(fmt.Sprintf("neutral=%v", clean), func(t *testing.T) {
			// One window for every run: a clock that crosses a minute between two runs would move the whole answer.
			end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
			var firstCalls string
			var firstBody string
			for run := 0; run < 50; run++ {
				srv, calls := logfmtIdentityRepeatBackend(t, 20, 5*time.Second)
				target, _ := url.Parse(srv.URL)
				forward := httputil.NewSingleHostReverseProxy(target)
				front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(body))
					form, _ := url.ParseQuery(string(body))
					if clean && strings.Contains(form.Get("query")+r.URL.Query().Get("query"), "| stats by (_msg) count() as c") {
						_, _ = w.Write([]byte(`{"_msg":"b=1 n=000","c":"1"}` + "\n" + `{"_msg":"n=001","c":"1"}` + "\n"))
						return
					}
					forward.ServeHTTP(w, r)
				}))
				p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
					LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60})
				if err != nil {
					t.Fatal(err)
				}
				const q = `sum without (app) (count_over_time({app="a"} | logfmt --keep-empty [1m]))`
				params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
				rec := httptest.NewRecorder()
				p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
				got, body := fmt.Sprint(calls()), rec.Body.String()
				closeTestProxy(p)
				front.Close()
				srv.Close()
				if rec.Code != http.StatusOK {
					t.Fatalf("run %d: answer %d %.300s", run, rec.Code, body)
				}
				if run == 0 {
					firstCalls, firstBody = got, body
					continue
				}
				if got != firstCalls || body != firstBody {
					t.Fatalf("run %d: calls %s, want %s (or the answer changed)", run, got, firstCalls)
				}
			}
		})
	}
}

// A query the proxy found neutral is read beside the bound and the list on its next request (flagsNeutralHinted): the
// answer of that read is used only when the two prove the window neutral. A window that stopped being neutral gets the
// answer a request without the hint gets, and so does a neutral one.
//
// conformance: semantics/logfmt-strict-parser-error-not-raised, semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityWrappedNeutralHintKeepsTheAnswer(t *testing.T) {
	const q = `sum without (app) (count_over_time({app="a"} | logfmt --strict [1m]))`
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Minute)
	ask := func(p *Proxy, at time.Time) (int, string) {
		params := url.Values{"query": {q}, "start": {fmt.Sprint(at.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(at.UnixNano())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		return rec.Code, rec.Body.String()
	}
	for _, malformedLater := range []bool{false, true} {
		t.Run(fmt.Sprintf("malformed later=%v", malformedLater), func(t *testing.T) {
			var malformed atomic.Bool
			newProxy := func() (*Proxy, func()) {
				srv, _ := logfmtIdentityRepeatBackend(t, 20, 5*time.Second)
				target, _ := url.Parse(srv.URL)
				forward := httputil.NewSingleHostReverseProxy(target)
				front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(body))
					form, _ := url.ParseQuery(string(body))
					if malformed.Load() && strings.Contains(form.Get("query")+r.URL.Query().Get("query"), "| stats by (_msg) count() as c") {
						_, _ = w.Write([]byte(`{"_msg":"b= n=000","c":"1"}` + "\n" + `{"_msg":"b=x\"y","c":"1"}` + "\n"))
						return
					}
					forward.ServeHTTP(w, r)
				}))
				p, err := New(Config{BackendURL: front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
					LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 60})
				if err != nil {
					t.Fatal(err)
				}
				return p, func() { closeTestProxy(p); front.Close(); srv.Close() }
			}
			hinted, closeHinted := newProxy()
			defer closeHinted()
			malformed.Store(false)
			if code, body := ask(hinted, end); code != http.StatusOK {
				t.Fatalf("first request %d %.200s", code, body)
			}
			hintKey := hinted.flagsNeutralHintKey(context.Background(), `count_over_time({app="a"} | logfmt[1m])`, time.Minute)
			if !hinted.flagsNeutralHinted(context.Background(), hintKey) {
				t.Fatalf("a neutral window left no hint")
			}
			malformed.Store(malformedLater)
			later := end.Add(-2 * time.Minute)
			gotCode, got := ask(hinted, later)
			plain, closePlain := newProxy()
			defer closePlain()
			wantCode, want := ask(plain, later)
			if gotCode != wantCode || got != want {
				t.Fatalf("hinted answer %d %.300s, want the answer without the hint %d %.300s", gotCode, got, wantCode, want)
			}
		})
	}
}
