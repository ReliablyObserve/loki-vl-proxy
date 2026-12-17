package proxy

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// A --strict leaf under an aggregation is answered through the identity route alone when the route takes its window
// (no raw row): every distinct line well formed, by the screened read of the query without the flag
// (serveFlagsNeutral: --strict rejects none of them); a window that holds a malformed line, by the line read, the
// window listed once. The series limit is held on the aggregation's series with the limit's own
// number (the folded operands' ceiling never shows), and a window the route turns away (its bound cannot be read) is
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
		{"leaf within the limit", 20, false, false, http.StatusOK, 20, "blind"},
		{"leaf within the limit, a malformed line", 20, false, true, http.StatusOK, 20, "line"},
		{"aggregation past the limit", 100, false, false, http.StatusBadRequest, 0, "blind"},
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
			if rec.Code != c.code || strings.Count(body, `"metric"`) != c.series || strings.Contains(body, "20000") {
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
// the flag (serveFlagsNeutral): the screened read, no raw row. A window with such a key (`b=`) is read entry by entry,
// as Loki's reader writes the key as a label.
//
// conformance: semantics/logfmt-flags-bare-metric-identity
func TestLogfmtIdentityWrappedKeepEmptyNeutral(t *testing.T) {
	for _, c := range []struct {
		name  string
		clean bool
		read  string
	}{
		{"no key without a value", true, "blind"},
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
			if rec.Code != c.code || strings.Count(body, `"metric"`) != c.series || strings.Contains(body, "20000") {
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
