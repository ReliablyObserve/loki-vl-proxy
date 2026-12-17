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
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// A --strict leaf under an aggregation is answered through the identity route alone when the route takes its window
// (the line read, no raw row), the series limit held on the aggregation's series with the limit's own number (the
// folded operands' ceiling never shows), and a window the route turns away (its bound cannot be read) is read once,
// by the aggregation's own entry read: the leaf never reads the entries itself.
//
// conformance: semantics/logfmt-strict-parser-error-not-raised
func TestLogfmtIdentityWrappedStrictLeafReadOnce(t *testing.T) {
	for _, c := range []struct {
		name       string
		distinct   int64
		boundFails bool
		code       int
		series     int
		line, rows bool
	}{
		{"leaf within the limit", 20, false, http.StatusOK, 20, true, false},
		{"aggregation past the limit", 100, false, http.StatusBadRequest, 0, true, false},
		{"leaf turned away", 20, true, http.StatusOK, 1, false, true},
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
				if c.boundFails && strings.Contains(form.Get("query")+r.URL.Query().Get("query"), "count_uniq(_stream, level, detected_level, _msg)") {
					http.Error(w, "busy", http.StatusServiceUnavailable)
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
			if (got["line"] > 0) != c.line || (got["rows"] > 0) != c.rows {
				t.Fatalf("calls %v, want line %v rows %v", got, c.line, c.rows)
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
