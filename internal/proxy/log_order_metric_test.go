package proxy

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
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
	for _, part := range [][2]string{{"first", "avg"}, {"by (app)", "without (other)"}, {"by (app)", "by (ms)"}, {"by (app)", "by (offset)"}, {"unwrap ms", "unwrap duration(ms)"}, {"| json", "| logfmt"}, {"| json", "| json | drop key"}, {`app="api"`, `app=~"api"`}} {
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

// conformance: log-order-observation, semantics/verified-first-last
func TestLogOrderMetricProjection(t *testing.T) {
	p, reads := tiedMetricProxy(t, http.StatusOK)
	for _, tc := range []struct{ fn, by, metric, value string }{
		{"first", "by (other)", `"metric":{}`, "9"},
		{"last", "by (detected_level)", `"detected_level":"unknown"`, "2"},
		{"first", "", `"service_name":"api"`, "9"},
	} {
		q := strings.Replace(tiedMetricRequest(tc.fn).FormValue("query"), "by (app)", tc.by, 1)
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?time=1798090260&query="+url.QueryEscape(q), nil)
		w := httptest.NewRecorder()
		p.handleQuery(w, r)
		if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), tc.metric) || !strings.Contains(w.Body.String(), `[1798090260,"`+tc.value+`"]`) {
			t.Errorf("%s: %s", q, w.Body.String())
		}
	}
	if reads.Load() != 3 {
		t.Error("unexpected pair reuse", reads.Load())
	}
}

// conformance: log-order-observation, semantics/verified-first-last
func TestLogOrderMetricKeyLimit(t *testing.T) {
	m := orderMetric{field: "ms", fn: "first"}
	rows := []any{}
	for _, line := range []string{`{"ms":2,"bucket":"a"}`, `{"ms":9,"bucket":"b"}`, `{"ms":5,"bucket":"a"}`} {
		rows = append(rows, []any{"1", line, map[string]any{"structuredMetadata": map[string]string{}}})
	}
	project := func(limit int) *verifiedMetricSamples {
		return m.project(map[string]string{}, rows, []byte{2, 1, 0}, []uint64{2, 9, 5}, limit)
	}
	key := canonicalLabelsKey(map[string]string{"bucket": "a"})
	if project(len(key)-1) != nil {
		t.Fatal("oversized identity accepted")
	}
	got := project(len(key))
	if got == nil || len(got.series) != 2 || got.series[key].Samples[0].value != 5 {
		t.Fatalf("first: %+v", got)
	}
	m.fn = "last"
	if got := project(len(key)); got == nil || len(got.series) != 2 || got.series[key].Samples[0].value != 2 {
		t.Fatalf("last: %+v", got)
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricSharedRead(t *testing.T) {
	p, _ := tiedMetricProxy(t, http.StatusOK)
	synctest.Test(t, func(t *testing.T) {
		var reads atomic.Int32
		var stale atomic.Bool
		stale.Store(true)
		p.client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
			reads.Add(1)
			time.Sleep(time.Second)
			line := `{"ms":9}`
			if stale.Load() {
				line = `{"ms":7}`
			}
			body := orderFixture("fixed", `{"ms":2}`) + orderFixture("fixed", line)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
		})
		for round := 1; round <= 2; round++ {
			done := make(chan bool, 2)
			for _, fn := range []string{"first", "last"} {
				go func() {
					r := tiedMetricRequest(fn)
					w := httptest.NewRecorder()
					served := p.serveOrderMetric(w, r, r.FormValue("query"), true)
					want := "9"
					if fn == "last" {
						want = "2"
					}
					done <- served == !stale.Load() && (!served || w.Code == 200 && strings.Contains(w.Body.String(), `[1798090260,"`+want+`"]`))
				}()
			}
			a, b := <-done, <-done
			if !a || !b || reads.Load() != int32(round) {
				t.Fatalf("round %d results %v %v, reads %d", round, a, b, reads.Load())
			}
			stale.Store(false)
		}
	})
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricPositionPair(t *testing.T) {
	var body atomic.Value
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		if r.URL.Path != "/select/logsql/query" || r.FormValue("limit") != "4" {
			t.Errorf("unexpected read %s limit %s", r.URL.Path, r.FormValue("limit"))
		}
		_, _ = io.WriteString(w, body.Load().(string))
	}))
	defer server.Close()
	disk := filepath.Join(t.TempDir(), "index")
	c, closeDisk := openTestIndexCacheClosable(t, disk)
	cfg := Config{BackendURL: server.URL, IndexStore: c, LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 4, EmitStructuredMetadata: true}
	p := newGuardTestProxy(t, cfg)
	a := orderFixture("fixed", `{"ms":41,"seq":"9007199254740992"}`)
	b := orderFixture("fixed", `{"ms":64,"seq":"9007199254740993"}`)
	check := func(fn, expected string) {
		t.Helper()
		r := tiedMetricRequest(fn)
		w := httptest.NewRecorder()
		before := reads.Load()
		ok := p.serveOrderMetric(w, r, r.FormValue("query"), true)
		if reads.Load() != before+1 || ok != (expected != "") || ok && (w.Code != 200 || !strings.Contains(w.Body.String(), expected)) {
			t.Fatalf("%s served=%t want %q got %s", fn, ok, expected, w.Body.String())
		}
	}
	body.Store(b + a)
	check("first", `[1798090260,"41"]`)
	check("last", `[1798090260,"64"]`)
	if p.logOrder.proofHit.Load() != 1 {
		t.Fatal("missing memory hit")
	}
	closeDisk()
	cfg.IndexStore = openTestIndexCache(t, disk)
	p = newGuardTestProxy(t, cfg)
	check("last", `[1798090260,"64"]`)
	if p.logOrder.proofHit.Load() != 1 {
		t.Fatal("missing disk hit")
	}
	body.Store(strings.Replace(b, "0993", "0992", 1) + strings.Replace(a, "0992", "0993", 1))
	check("first", `[1798090260,"64"]`)
	check("last", `[1798090260,"41"]`)
	body.Store(strings.Replace(b, "64", "77", 1) + a)
	check("last", `[1798090260,"77"]`)
	for _, unproven := range []string{a + orderFixture("fixed", `{"ms":64}`), a + strings.Replace(b, "0993", "0992", 1), a + strings.Replace(b, "000000001Z", "000000002Z", 1), a + b + a + b} {
		body.Store(unproven)
		check("first", "")
		check("last", "")
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricSince(t *testing.T) {
	const cut = "2026-12-24T05:31:00Z"
	cfg := Config{LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderMetricSince: cut}
	e, err := loadOrderEvidence(cfg)
	if err != nil {
		t.Fatal(err)
	}
	old := cfg
	old.LogOrderMetricSince = ""
	base, err := loadOrderEvidence(old)
	if err != nil || e.profile == base.profile {
		t.Fatal("missing cache profile boundary")
	}
	for _, bad := range []Config{
		{LogOrderHistory: true, LogOrderMetricSince: cut},
		{LogOrderHistory: true, LogOrderMetricSince: "today", LogOrderJSONField: "seq"},
		{LogOrderHistory: true, LogOrderMetricSince: cut, LogOrderJSONField: "seq", LogOrderArchive: "unused"},
	} {
		if _, err := loadOrderEvidence(bad); err == nil {
			t.Fatal("accepted invalid evidence configuration")
		}
	}
	p := &Proxy{logOrder: &logOrderIndex{evidence: e}}
	boundary, err := time.Parse(time.RFC3339, cut)
	if err != nil {
		t.Fatal(err)
	}
	for _, fn := range []string{"first", "last"} {
		query := tiedMetricRequest(fn).FormValue("query")
		for _, instant := range []bool{true, false} {
			for _, delta := range []time.Duration{-time.Minute, 0, time.Minute} {
				end := boundary.Add(delta)
				params := url.Values{"time": {end.Format(time.RFC3339)}, "start": {end.Add(-2 * time.Minute).Format(time.RFC3339)}, "end": {end.Format(time.RFC3339)}, "step": {"60"}}
				r := httptest.NewRequest(http.MethodGet, "/?"+params.Encode(), nil)
				if _, ok := p.orderMetricFor(r, query, instant); ok != (delta >= 0) {
					t.Fatalf("%s instant=%t delta=%v eligible=%t", fn, instant, delta, ok)
				}
			}
		}
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricAbsentWindow(t *testing.T) {
	var body atomic.Value
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reads.Add(1)
		_, _ = io.WriteString(w, body.Load().(string))
	}))
	defer server.Close()
	p := newGuardTestProxy(t, Config{BackendURL: server.URL, IndexStore: openTestIndexCache(t, filepath.Join(t.TempDir(), "order")), LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 4, EmitStructuredMetadata: true})
	check := func(fn, tenant, control string, want int32, served bool) {
		t.Helper()
		r := tiedMetricRequest(fn)
		r.Header.Set("X-Scope-OrgID", tenant)
		r.Header.Set("Cache-Control", control)
		r = withOrgID(r)
		w := httptest.NewRecorder()
		before := reads.Load()
		ok := p.serveOrderMetric(w, r, r.FormValue("query"), true)
		if ok != served || reads.Load()-before != want || ok && !strings.Contains(w.Body.String(), `[1798090260,"64"]`) {
			t.Fatalf("%s tenant=%s cache=%s served=%t reads=%d body=%s", fn, tenant, control, ok, reads.Load()-before, w.Body.String())
		}
	}
	a := orderFixture("fixed", `{"ms":41}`)
	b := orderFixture("fixed", `{"ms":64}`)
	c := orderFixture("fixed", `{"ms":64,"seq":2}`)
	body.Store(a + b)
	check("first", "a", "", 1, false)
	check("last", "a", "", 0, false)
	check("last", "a", "no-cache", 1, false)
	check("last", "b", "", 1, false)
	p.answerEpochs.bump("a")
	body.Store(c + orderFixture("fixed", `{"ms":41,"seq":1}`))
	check("last", "a", "", 1, true)
	restore := cache.AdvanceClockForTesting(2 * time.Second)
	defer restore()
	check("last", "b", "", 1, true)
	for i, lines := range []string{a + c, a + b + a + b, a + orderFixture("fixed", `{"ms":64,"seq":null}`), c + c, a + orderFixture("fixed", `{"ms":64,"s\u0065q":"2"}`)} {
		body.Store(lines)
		tenant := fmt.Sprint(i)
		check("first", tenant, "", 1, false)
		check("last", tenant, "", 1, false)
	}
}
