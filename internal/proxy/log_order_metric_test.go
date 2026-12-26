package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func tiedMetricProxy(t *testing.T, status int) (*Proxy, *atomic.Int32) {
	t.Helper()
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		if status != http.StatusOK {
			http.Error(w, "private backend query", status)
			return
		}
		if r.FormValue("limit") != "3" {
			t.Error("wrong bound", r.FormValue("limit"))
		}
		_, _ = fmt.Fprint(w, orderFixture("fixed", `{"ms":2}`)+orderFixture("fixed", `{"ms":9}`))
	}))
	t.Cleanup(server.Close)
	p := newGuardTestProxy(t, Config{BackendURL: server.URL, LogOrderHistory: true, LogOrderHistoryMaxPages: 3, EmitStructuredMetadata: true})
	p.backendHeavyQueryMinRange = time.Hour
	e := &orderEvidence{groups: map[[32]byte][][32]byte{}, profile: "test"}
	if !e.addGroup([]byte(`{"tenant":"","timestamp":"1798090200000000001","stream":{"app":"api","service_name":"api"},"entries":[{"line":"{\"ms\":9}","metadata":{"offset":"fixed","detected_level":"unknown"}},{"line":"{\"ms\":2}","metadata":{"offset":"fixed","detected_level":"unknown"}}]}`)) {
		t.Fatal("archive")
	}
	p.logOrder.evidence = e
	return p, &reads
}
func tiedMetricRequest(fn string) *http.Request {
	q := fn + `_over_time({app="api"} | json | unwrap ms [5m]) by (app)`
	return httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?time=1798090260&query="+url.QueryEscape(q), nil)
}

// conformance: log-order-observation, semantics/verified-first-last
func TestLogOrderMetricPair(t *testing.T) {
	p, reads := tiedMetricProxy(t, http.StatusOK)
	for i, fn := range []string{"last", "first", "first"} {
		if i == 2 {
			p.answerEpochs.bump("")
		}
		r := tiedMetricRequest(fn)
		w := httptest.NewRecorder()
		want := "9"
		if fn == "last" {
			want = "2"
		}
		if !p.serveOrderMetric(w, r, r.FormValue("query"), true) || w.Code != 200 || !strings.Contains(w.Body.String(), `[1798090260,"`+want+`"]`) {
			t.Fatalf("%s %d %s", fn, w.Code, w.Body.String())
		}
		if reads.Load() != int32(1+i/2) {
			t.Fatalf("reads %d", reads.Load())
		}
	}
}

// conformance: log-order-observation, semantics/verified-first-last
func TestLogOrderMetricLimits(t *testing.T) {
	p, reads := tiedMetricProxy(t, http.StatusServiceUnavailable)
	r := tiedMetricRequest("first")
	query := r.FormValue("query")
	skip := func(r *http.Request, q string) {
		t.Helper()
		if p.serveOrderMetric(httptest.NewRecorder(), r, q, true) || reads.Load() != 0 {
			t.Errorf("unexpected route %s", q)
		}
	}
	for _, part := range [][2]string{{"first", "avg"}, {"by (app)", "by (other)"}, {"unwrap ms", "unwrap duration(ms)"}, {"| json", "| logfmt"}, {"| json", "| json | drop key"}, {`app="api"`, `app=~"api"`}} {
		skip(r, strings.Replace(query, part[0], part[1], 1))
	}
	other := r.Clone(r.Context())
	other.Header.Set("X-Scope-OrgID", "second")
	skip(withOrgID(other), query)
	p.logOrder.historyPages = 2
	skip(r, query)
	p.logOrder.historyPages = 3
	w := httptest.NewRecorder()
	if !p.serveOrderMetric(w, r, query, true) || reads.Load() != 1 || w.Code < 400 || strings.Contains(w.Body.String(), "private backend query") {
		t.Fatalf("denial %d %d %s", reads.Load(), w.Code, w.Body.String())
	}
}

// conformance: log-order-observation, semantics/verified-first-last
func TestLogOrderMetricWindow(t *testing.T) {
	p, reads := tiedMetricProxy(t, http.StatusOK)
	q := tiedMetricRequest("first").FormValue("query")
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?start=1798090140&end=1798090260&step=60&query="+url.QueryEscape(q), nil)
	w := httptest.NewRecorder()
	if !p.serveOrderMetric(w, r, q, false) || reads.Load() != 1 || strings.Contains(w.Body.String(), "1798090140") || !strings.Contains(w.Body.String(), `[1798090260,"9"]`) {
		t.Fatalf("partial %s", w.Body.String())
	}
}
