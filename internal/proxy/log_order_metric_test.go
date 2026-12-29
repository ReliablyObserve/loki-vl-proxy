package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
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
func TestLogOrderMetricMultipleTimesSharedRead(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 5, EmitStructuredMetadata: true})
	synctest.Test(t, func(t *testing.T) {
		var reads atomic.Int32
		p.client.Transport = roundTripFunc(func(*http.Request) (*http.Response, error) {
			reads.Add(1)
			time.Sleep(time.Second)
			older := orderFixture("fixed", `{"ms":8,"seq":1}`) + orderFixture("fixed", `{"ms":9,"seq":0}`)
			newer := orderFixture("fixed", `{"ms":2,"seq":1}`) + orderFixture("fixed", `{"ms":3,"seq":0}`)
			body := newer + strings.ReplaceAll(older, "05:30:", "05:29:")
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
		})
		done := make(chan string, 2)
		for fn, want := range map[string]string{"first": "9", "last": "2"} {
			go func() {
				r := tiedMetricRequest(fn)
				w := httptest.NewRecorder()
				if !p.serveOrderMetric(w, r, r.FormValue("query"), true) || w.Code != 200 || !strings.Contains(w.Body.String(), `[1798090260,"`+want+`"]`) {
					done <- fn + " failed: " + w.Body.String()
					return
				}
				done <- ""
			}()
		}
		a, b := <-done, <-done
		if a != "" || b != "" || reads.Load() != 1 {
			t.Fatalf("%s %s reads=%d", a, b, reads.Load())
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

// Exercise only the decision to use a verified metric. A declined request
// must continue to ordinary evaluation, whose answer needs its own oracle.
//
// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricReuseScopes(t *testing.T) {
	var reads atomic.Int32
	var page atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.FormValue("query"), " | stats count() as rows") {
			_, _ = fmt.Fprintf(w, `{"rows":"%d"}`, strings.Count(page.Load().(string), "\n"))
			return
		}
		reads.Add(1)
		_, _ = io.WriteString(w, page.Load().(string))
	}))
	defer srv.Close()
	p := newGuardTestProxy(t, Config{BackendURL: srv.URL, IndexStore: openTestIndexCache(t, filepath.Join(t.TempDir(), "index")), LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 5, EmitStructuredMetadata: true})
	now := time.Now().UTC().Truncate(time.Minute)
	row := func(at time.Time, msg string) string {
		return strings.Replace(orderFixture("fixed", msg), "2026-12-24T05:30:00.000000001Z", at.Format(time.RFC3339Nano), 1)
	}
	for _, age := range []int{365, 90, 30, 7, 2} {
		end := now.AddDate(0, 0, -age)
		at := end.Add(-time.Second)
		missing := row(at, `{"ms":8,"other":3}`) + row(at, `{"ms":2,"other":9}`)
		positioned := row(at, `{"ms":2,"seq":12}`) + row(at, `{"ms":8,"seq":3}`)
		check := func(expr string, ts time.Time, instant bool, delta int32, expected string) {
			t.Helper()
			params := url.Values{"query": {expr}}
			if instant {
				params.Set("time", fmt.Sprint(ts.Unix()))
			} else {
				params.Set("start", fmt.Sprint(ts.Add(-time.Minute).Unix()))
				params.Set("end", fmt.Sprint(ts.Unix()))
				params.Set("step", "60")
			}
			r := httptest.NewRequest(http.MethodGet, "/?"+params.Encode(), nil)
			w := httptest.NewRecorder()
			before := reads.Load()
			ok := p.serveOrderMetric(w, r, expr, instant)
			if reads.Load()-before != delta || ok != (expected != "") || ok && (w.Code != 200 || !strings.Contains(w.Body.String(), expected)) {
				t.Fatalf("age=%d instant=%v %s reads=%d served=%v body=%s", age, instant, expr, reads.Load()-before, ok, w.Body.String())
			}
		}
		first := tiedMetricRequest("first").FormValue("query")
		last := tiedMetricRequest("last").FormValue("query")
		page.Store(missing)
		check(first, end, true, 1, "")
		check(strings.Replace(last, "(app)", "(other)", 1), end, true, 0, "")
		check(last, end, false, 1, "")
		check(first, end, false, 0, "")
		page.Store(positioned)
		check(last, end.Add(time.Minute), true, 1, `,"2"]`)
		check(strings.Replace(first, "[5m]", "[1h]", 1), end, true, 1, `,"8"]`)
		check(strings.Replace(first, "| json", `|= "ms" | json`, 1), end, true, 1, `,"8"]`)
		earlier := at.Add(-time.Hour)
		left := row(earlier, `{"ms":3,"seq":12}`) + row(earlier, `{"ms":4,"seq":3}`)
		// Positions may repeat across timestamps. VL can interleave them.
		page.Store(row(earlier, `{"ms":3,"seq":12}`) + positioned + row(earlier, `{"ms":4,"seq":3}`))
		week := func(q string) string { return strings.Replace(q, "[5m]", "[7d]", 1) }
		check(week(first), end, true, 1, `,"4"]`)
		check(week(last), end, true, 1, `,"2"]`)
		page.Store(left + missing)
		check(week(first), end, true, 1, `,"4"]`)
		check(week(last), end, true, 1, "")
		check(week(strings.Replace(first, "(app)", "(other)", 1)), end, true, 1, "")
		page.Store(missing + row(at.Add(-time.Hour), `{"ms":42,"seq":4}`))
		for _, q := range []string{first, last} {
			check(strings.Replace(q, "[5m]", "[7d]", 1), end, true, 1, "")
		}
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricOrderedProjection(t *testing.T) {
	row := func(n int, tag string) any {
		return []any{"1", fmt.Sprintf(`{"ms":%d,"tag":%q,"err":""}`, n, tag), map[string]any{"structuredMetadata": map[string]string{}}}
	}
	group := func(at int64, n int) *orderMetricGroup {
		return &orderMetricGroup{labels: map[string]string{"app": "api"}, stamp: at, rows: []any{row(n, "a"), row(n+1, "a")}, numbers: []uint64{uint64(n), uint64(n + 1)}, pos: []byte{1, 0}}
	}
	groups := []*orderMetricGroup{group(1, 10), group(2, 20)}
	m := orderMetric{field: "ms", discover: true}
	for fn, want := range map[string]float64{"first": 11, "last": 20} {
		m.fn = fn
		got := m.projectTimes(groups, 128)
		if got == nil || len(got.ordered) != 1 || got.ordered[0].samples[0].value != want {
			t.Fatalf("%s: %+v", fn, got)
		}
	}
	groups[1].rows[0] = row(20, strings.Repeat("x", 128))
	if m.projectTimes(groups, 128) != nil {
		t.Fatal("oversized label component accepted")
	}
	groups[1] = group(2, 20)
	groups[1].pos = nil
	m.fn = "last"
	if m.projectTimes(groups, 128) != nil {
		t.Fatal("missing winning position accepted")
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricSharedAdmission(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 5, RangeMetricRowLimit: 5, EmitStructuredMetadata: true})
	p.backendHeavyQueryMinRange = time.Minute
	synctest.Test(t, func(t *testing.T) {
		var counts, reads atomic.Int32
		var total atomic.Int32
		p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			text := r.FormValue("query")
			var body string
			if strings.HasSuffix(text, " | stats count() as rows") {
				counts.Add(1)
				body = fmt.Sprintf(`{"rows":"%d"}`, total.Load())
			} else {
				reads.Add(1)
				body = orderFixture("fixed", `{"ms":2,"seq":1}`) + orderFixture("fixed", `{"ms":9,"seq":0}`)
			}
			time.Sleep(time.Second)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
		})
		run := func(split bool, rows int32) {
			total.Store(rows)
			counts.Store(0)
			reads.Store(0)
			done := make(chan string, 2)
			for fn, want := range map[string]string{"first": "9", "last": "2"} {
				go func() {
					r := tiedMetricRequest(fn)
					if split {
						r.Header.Set("X-Scope-OrgID", fn)
						r = withOrgID(r)
					}
					w := httptest.NewRecorder()
					ok := p.serveOrderMetric(w, r, r.FormValue("query"), true)
					if rows > 5 {
						ok = ok && w.Code == 400 && w.Body.String() == "limit reached while evaluating the query" && w.Header().Get("X-Loki-VL-Own-Limit") == "true"
					} else {
						ok = ok && w.Code == 200 && strings.Contains(w.Body.String(), `[1798090260,"`+want+`"]`)
					}
					if !ok {
						done <- fmt.Sprintf("%s %d %q", fn, w.Code, w.Body.String())
						return
					}
					done <- ""
				}()
			}
			a, b := <-done, <-done
			wantCount := int32(1)
			if split {
				wantCount = 2
			}
			wantReads := wantCount
			if rows > 5 {
				wantReads = 0
			}
			if a != "" || b != "" || counts.Load() != wantCount || reads.Load() != wantReads {
				t.Fatalf("split=%t rows=%d %s %s counts=%d reads=%d", split, rows, a, b, counts.Load(), reads.Load())
			}
		}
		run(false, 6)
		run(false, 2)
		run(true, 2)
		run(true, 6)
	})
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricAdmissionWaiters(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 5, EmitStructuredMetadata: true})
	p.backendHeavyQueryMinRange = time.Minute
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		var calls atomic.Int32
		p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if !strings.HasSuffix(r.FormValue("query"), " | stats count() as rows") {
				return &http.Response{StatusCode: 200, Body: http.NoBody, Header: make(http.Header)}, nil
			}
			calls.Add(1)
			select {
			case <-r.Context().Done():
				return nil, r.Context().Err()
			case <-gate:
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(`{"rows":"6"}`)), Header: make(http.Header)}, nil
		})
		run := func(ctx context.Context, n int) <-chan error {
			done := make(chan error, 1)
			go func() {
				r := tiedMetricRequest("first").WithContext(ctx)
				m, ok := p.orderMetricFor(r, r.FormValue("query"), true)
				if !ok {
					done <- errors.New("not eligible")
					return
				}
				_, err := m.readPair(p, r, p.orderObservation(m.selector, 5), n)
				done <- err
			}()
			synctest.Wait()
			return done
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		leader := run(ctx, 6)
		equal := run(t.Context(), 6)
		strict := run(t.Context(), 5)
		cancel()
		if err := <-leader; !errors.Is(err, context.Canceled) {
			t.Fatalf("leader: %v", err)
		}
		close(gate)
		if err := <-equal; err != nil {
			t.Fatalf("at limit: %v", err)
		}
		if err := <-strict; !isRowLimitError(err) || err.Error() != newRowLimitError(5, "", 6).Error() {
			t.Fatalf("over limit: %v", err)
		}
		if calls.Load() != 2 {
			t.Fatalf("count calls %d", calls.Load())
		}
	})
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricSplitWindow(t *testing.T) {
	testOrderMetricPartitions(t, 65)
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricCombinedWindow(t *testing.T) {
	testOrderMetricPartitions(t, 129)
	o := logOrderObservation{index: &logOrderIndex{historyPages: 129, evidence: &orderEvidence{groups: make(map[[32]byte][][32]byte)}}}
	if o.metricReadBudget(128, 0) != 128 || o.metricReadBudget(200, 94) != 94 || o.metricReadBudget(200, 0) != 129 {
		t.Fatal("combined read escaped its budget")
	}
	o.filtered = true
	if o.metricReadBudget(200, 200) != 0 {
		t.Fatal("filtered selector joined")
	}
}

func testOrderMetricPartitions(t *testing.T, pages int) {
	t.Helper()
	const cut = "2026-12-24T05:30:00.000000001Z"
	for _, tc := range []struct {
		name            string
		older, estimate int
		accept          bool
	}{
		{"exact", 30, 94, true},
		{"at limit", 64, 128, true},
		{"singleton", 1, 65, true},
		{"removed", 29, 94, false},
		{"added", 31, 94, false},
		{"different stream", 30, 94, false},
		{"changed message", 30, 94, false},
		{"overflow", 65, 128, false},
		{"bad conversion", 30, 94, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := &orderEvidence{groups: make(map[[32]byte][][32]byte)}
			batch := func(n, base int, when string) string {
				var entries []archivedLog
				var data string
				for i := 0; i < n; i++ {
					msg := fmt.Sprintf(`{"ms":%d}`, base+i)
					entries = append(entries, archivedLog{msg, map[string]string{"offset": "fixed", "detected_level": "unknown"}})
					data = strings.Replace(orderFixture("fixed", msg), cut, when, 1) + data
				}
				ts, err := time.Parse(time.RFC3339Nano, when)
				if err != nil {
					t.Fatal(err)
				}
				b, err := json.Marshal(map[string]any{"tenant": "", "timestamp": fmt.Sprint(ts.UnixNano()), "stream": map[string]string{"app": "api", "service_name": "api"}, "entries": entries[:min(64, len(entries))]})
				if err != nil || !e.addGroup(b) {
					t.Fatal("archive", err)
				}
				return data
			}
			newer := batch(64, 100, cut)
			older := batch(tc.older, 1, strings.Replace(cut, "05:30", "05:29", 1))
			switch tc.name {
			case "different stream":
				older = strings.ReplaceAll(older, "stream-1", "stream-2")
			case "changed message":
				older = strings.Replace(older, "30", "90", 1)
			case "bad conversion":
				older = strings.ReplaceAll(older, "ms", "bad")
			}
			p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderHistoryMaxPages: pages, EmitStructuredMetadata: true})
			p.backendHeavyQueryMinRange = time.Minute
			p.logOrder.evidence = e
			var calls atomic.Int32
			p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				var data string
				switch {
				case strings.HasSuffix(r.FormValue("query"), " | stats count() as rows, max(_time) as newest"):
					data = fmt.Sprintf(`{"rows":"%d","newest":%q}`, tc.estimate, cut)
				case pages == 129:
					if r.FormValue("limit") != fmt.Sprint(tc.estimate+1) || r.FormValue("start") == cut || r.FormValue("end") == cut {
						return nil, fmt.Errorf("wrong combined request %v", r.Form)
					}
					data = older + newer
				case r.FormValue("limit") != "65":
					return nil, fmt.Errorf("wrong limit %q", r.FormValue("limit"))
				case r.FormValue("start") == cut:
					data = newer
				case r.FormValue("end") == cut:
					data = older
				default:
					return nil, fmt.Errorf("unexpected bounds %v", r.Form)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data)), Header: make(http.Header)}, nil
			})
			for fn, want := range map[string]string{"first": "1", "last": "163"} {
				r := tiedMetricRequest(fn)
				w := httptest.NewRecorder()
				ok := p.serveOrderMetric(w, r, r.FormValue("query"), true)
				if ok != tc.accept || ok && (w.Code != 200 || !strings.Contains(w.Body.String(), `[1798090260,"`+want+`"]`)) {
					t.Fatalf("%s served=%t %d %q", fn, ok, w.Code, w.Body.String())
				}
			}
			if tc.name == "exact" {
				if pages == 129 && calls.Load() != 4 || pages == 65 && calls.Load() != 6 {
					t.Fatalf("calls=%d pages=%d", calls.Load(), pages)
				}
				// The count and cut stay fixed. A stale archive must not
				// validate a replacement at the winning timestamp.
				newer = strings.Replace(newer, orderFixture("fixed", `{"ms":163}`), orderFixture("fixed", `{"ms":164}`), 1)
				req := tiedMetricRequest("last")
				if p.serveOrderMetric(httptest.NewRecorder(), req, req.FormValue("query"), true) {
					t.Fatal("accepted a replacement using a prior proof")
				}
			}
		})
	}
}

func rankFixture(n int) (*logOrderObservation, []any, [][32]byte) {
	o := &logOrderObservation{index: &logOrderIndex{metadata: true, evidence: &orderEvidence{}}, rowsAllowed: 64, metricScope: [32]byte{1}}
	rows := make([]any, n)
	archive := make([][32]byte, n)
	for i := range rows {
		msg := fmt.Sprintf(`{"ms":%d}`, i)
		fields := map[string]string{"offset": "fixed", "detected_level": "unknown"}
		rows[i] = []any{"1", msg, map[string]any{"structuredMetadata": fields}}
		o.observeRaw([]byte(msg))
		archive[n-1-i] = archivedLog{msg, fields}.fingerprint()
	}
	return o, rows, archive
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricSequentialRanks(t *testing.T) {
	p := &Proxy{}
	r := tiedMetricRequest("first")
	o, rows, archive := rankFixture(64)
	check := func(want byte, hits uint64) {
		t.Helper()
		got := o.metricPositions(p, r, rows, archive, nil)
		if len(got) != 64 || got[0] != want || o.index.proofHit.Load() != hits {
			t.Fatalf("positions %v hits %d", got, o.index.proofHit.Load())
		}
		got[0] = 255
	}
	check(63, 0)
	r = tiedMetricRequest("last")
	check(63, 1)
	o.metricScope[0]++
	check(63, 1)
	archive[0], archive[1] = archive[1], archive[0]
	check(62, 1)
	check(62, 2)
	o.multipleTimes = true
	rows[62], rows[63] = rows[63], rows[62]
	check(63, 2)
	rows[62], rows[63] = rows[63], rows[62]
	o.multipleTimes = false
	rows[62].([]any)[1] = "changed"
	o.raw[62][0]++
	if got := o.metricPositions(p, r, rows, archive, nil); got != nil || o.index.proofHit.Load() != 2 {
		t.Fatal("same-size replacement reused stale ranks")
	}
}

func BenchmarkLogOrderSequentialRanks(b *testing.B) {
	p := &Proxy{}
	r := tiedMetricRequest("last")
	for _, n := range []int{8, 30, 64} {
		for _, reuse := range []bool{false, true} {
			b.Run(fmt.Sprintf("rows%d/reuse%t", n, reuse), func(b *testing.B) {
				o, rows, archive := rankFixture(n)
				if !reuse {
					o.metricScope = [32]byte{}
				}
				b.ReportAllocs()
				for b.Loop() {
					if len(o.metricPositions(p, r, rows, archive, nil)) != n {
						b.Fatal("rank")
					}
				}
			})
		}
	}
}

func BenchmarkLogOrderGroupedProjection(b *testing.B) {
	for _, groups := range []int{1, 4, 64} {
		b.Run(fmt.Sprint(groups), func(b *testing.B) {
			m := orderMetric{field: "ms", group: "tag", fn: "last"}
			base := map[string]string{"app": "api", "service_name": "api"}
			var rows []any
			var pos []byte
			var numbers []uint64
			for i := range 64 {
				rows = append(rows, []any{"1", fmt.Sprintf(`{"ms":%d,"tag":"%d","seq":%d}`, i, i%groups, i), map[string]any{"structuredMetadata": map[string]string{"key": "fixed"}}})
				pos = append(pos, byte(i))
				numbers = append(numbers, uint64(i))
			}
			b.ReportAllocs()
			for b.Loop() {
				got := m.project(base, rows, pos, numbers, 128)
				if got == nil || len(got.series) != groups {
					b.Fatal("invalid projection")
				}
			}
		})
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderGroupedProjectionIsolation(t *testing.T) {
	m := orderMetric{field: "ms", group: "tag", fn: "first"}
	base := map[string]string{"app": "api"}
	var rows []any
	var pos []byte
	var numbers []uint64
	for i, extra := range []string{`,"tag":"a"`, `,"tag":"a"`, `,"tag":"a"`, "", `,"tag":""`, `,"tag":"b"`, `,"tag":"a"`} {
		rows = append(rows, []any{"1", fmt.Sprintf(`{"ms":%d%s}`, i, extra), map[string]any{"structuredMetadata": map[string]string{"key": "fixed"}}})
		pos = append(pos, byte(i))
		numbers = append(numbers, uint64(i))
	}
	for fn, winner := range map[string]int{"first": 0, "last": 6} {
		m.fn = fn
		got := m.project(base, rows, pos, numbers, 128)
		if got == nil || len(got.series) != 4 {
			t.Fatalf("%s: %+v", fn, got)
		}
		for _, idx := range []int{winner, 3, 4, 5} {
			want := map[string]string{}
			if idx != 3 {
				want["tag"] = map[int]string{0: "a", 4: "", 5: "b", 6: "a"}[idx]
			}
			k := canonicalLabelsKey(want)
			s, ok := got.series[k]
			if !ok || canonicalLabelsKey(s.Metric) != k || s.Samples[0].value != float64(idx) {
				t.Fatalf("%s %q %+v", fn, k, s)
			}
		}
	}
	numbers[1] = 999
	if m.project(base, rows, pos, numbers, 128) != nil {
		t.Fatal("skipped validation on a repeated label")
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricRollingPositions(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 65, EmitStructuredMetadata: true})
	const cut = "2026-12-24T05:30:00.000000001Z"
	var body atomic.Value
	p.client.Transport = roundTripFunc(func(_ *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body.Load().(string))), Header: make(http.Header)}, nil
	})
	row := func(older bool, value, seq int) string {
		data := orderFixture("fixed", fmt.Sprintf(`{"ms":%d,"seq":%d}`, value, seq))
		if older {
			return strings.Replace(data, cut, "2026-12-24T05:29:00.000000001Z", 1)
		}
		return data
	}
	body.Store(row(false, 2, 1) + row(true, 4, 0) + row(false, 1, 0) + row(true, 5, 1))
	check := func(fn string, want string) {
		t.Helper()
		q := strings.Replace(tiedMetricRequest(fn).FormValue("query"), "[5m]", "[2m]", 1)
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?start=1798090200&end=1798090380&step=60&query="+url.QueryEscape(q), nil)
		w := httptest.NewRecorder()
		ok := p.serveOrderMetric(w, req, q, false)
		if ok != (want != "") || ok && (w.Code != 200 || !strings.Contains(w.Body.String(), want)) {
			t.Fatalf("%s %t %s", fn, ok, w.Body.String())
		}
	}
	check("first", `[[1798090200,"4"],[1798090260,"4"],[1798090320,"1"]]`)
	check("last", `[[1798090200,"5"],[1798090260,"2"],[1798090320,"2"]]`)
	body.Store(row(false, 2, 1) + row(true, 4, 0) + row(false, 1, 0) + row(true, 5, 0))
	check("last", "")
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricPositionBoundary(t *testing.T) {
	const cut = "2026-12-24T05:30:00.000000001Z"
	for _, tc := range []struct {
		name   string
		span   time.Duration
		newest int
		calls  int
		accept bool
	}{
		{"below", 6*time.Hour - time.Nanosecond, 64, 1, false},
		{"exact", 6 * time.Hour, 64, 2, true},
		{"above", 6*time.Hour + time.Nanosecond, 64, 2, true},
		{"overflow", 6 * time.Hour, 65, 2, false},
		{"two full partitions", 6 * time.Hour, 126, 2, false},
		{"beyond both partitions", 6 * time.Hour, 127, 1, false},
		{"large group", 6 * time.Hour, 1024, 1, false},
		{"missing", 6 * time.Hour, 64, 2, false},
		{"duplicate", 6 * time.Hour, 64, 2, false},
		{"changed count", 6 * time.Hour, 64, 2, false},
		{"changed cut", 6 * time.Hour, 64, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 129, EmitStructuredMetadata: true})
			p.backendHeavyQueryMinRange = 6 * time.Hour
			var body strings.Builder
			for i := tc.newest - 1; i >= 0; i-- {
				seq := fmt.Sprintf("%d", uint64(1<<53)+uint64(i))
				if tc.name == "duplicate" && i == 1 {
					seq = "9007199254740992"
				}
				msg := fmt.Sprintf(`{"ms":%d,"seq":"%s"}`, i+1, seq)
				if tc.name == "missing" && i == 1 {
					msg = `{"ms":2}`
				}
				body.WriteString(orderFixture("fixed", msg))
			}
			for i := range 2 {
				line := orderFixture("fixed", fmt.Sprintf(`{"ms":%d,"seq":%d}`, 91-i, 1-i))
				body.WriteString(strings.Replace(line, cut, "2026-12-24T05:29:00.000000001Z", 1))
			}
			var calls atomic.Int32
			p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				data := body.String()
				estimate := tc.newest + 2
				if tc.name == "changed count" {
					estimate++
				}
				if strings.HasSuffix(r.FormValue("query"), " | stats count() as rows, max(_time) as newest") {
					seam := cut
					if tc.name == "changed cut" {
						seam = "2026-12-24T05:29:59Z"
					}
					data = fmt.Sprintf(`{"rows":"%d","newest":%q}`, estimate, seam)
				} else if tc.calls == 2 && r.FormValue("limit") != fmt.Sprint(estimate+1) {
					return nil, fmt.Errorf("limit %v", r.Form)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data)), Header: make(http.Header)}, nil
			})
			for fn, want := range map[string]string{"first": "90", "last": "64"} {
				req := tiedMetricRequest(fn)
				m, ok := p.orderMetricFor(req, req.FormValue("query"), true)
				if !ok {
					t.Fatal("ineligible")
				}
				m.window = tc.span
				w := httptest.NewRecorder()
				served := p.serveVerifiedSamples(w, req, m)
				if got := calls.Swap(0); int(got) != tc.calls || served != tc.accept || served && (w.Code != 200 || !strings.Contains(w.Body.String(), `[1798090260,"`+want+`"]`)) {
					t.Fatalf("%s calls=%d served=%t status=%d body=%s", fn, got, served, w.Code, w.Body.String())
				}
			}
		})
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricSharedNewest(t *testing.T) {
	const cut = "2026-12-24T05:30:00.000000001Z"
	p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 65, EmitStructuredMetadata: true})
	p.backendHeavyQueryMinRange = time.Minute
	var batch strings.Builder
	for i := range 64 {
		batch.WriteString(orderFixture("fixed", fmt.Sprintf(`{"ms":%d,"seq":%d}`, i, i)))
	}
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		var counts, newest, older atomic.Int32
		p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			var data string
			switch {
			case strings.HasSuffix(r.FormValue("query"), " | stats count() as rows, max(_time) as newest"):
				counts.Add(1)
				data = fmt.Sprintf(`{"rows":"66","newest":%q}`, cut)
			case r.FormValue("start") == cut:
				newest.Add(1)
				select {
				case <-gate:
				case <-r.Context().Done():
					return nil, r.Context().Err()
				}
				data = batch.String()
			case r.FormValue("end") == cut:
				older.Add(1)
				data = strings.ReplaceAll(orderFixture("fixed", `{"ms":91,"seq":1}`)+orderFixture("fixed", `{"ms":90,"seq":0}`), cut, "2026-12-24T05:29:00.000000001Z")
			default:
				return nil, fmt.Errorf("unexpected bounds %v", r.Form)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data)), Header: make(http.Header)}, nil
		})
		run := func(ctx context.Context, minutes int, fn string, budget int) <-chan string {
			done := make(chan string, 1)
			go func() {
				r := tiedMetricRequest(fn).WithContext(ctx)
				m, ok := p.orderMetricFor(r, r.FormValue("query"), true)
				if !ok {
					done <- "ineligible"
					return
				}
				m.window = time.Duration(minutes) * time.Minute
				pair, err := m.readPair(p, r, p.orderObservation(m.selector, 65), budget)
				if err != nil {
					done <- err.Error()
					return
				}
				if pair == nil || len(pair.series) != 1 {
					done <- "missing"
					return
				}
				for _, s := range pair.series {
					done <- fmt.Sprint(s.Samples[0].value)
				}
			}()
			synctest.Wait()
			return done
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		leader := run(ctx, 5, "last", 256)
		first := run(t.Context(), 6, "first", 256)
		last := run(t.Context(), 7, "last", 256)
		separate := run(t.Context(), 8, "first", 512)
		cancel()
		if got := <-leader; got != context.Canceled.Error() {
			t.Fatal(got)
		}
		close(gate)
		if a, b, c := <-first, <-last, <-separate; a != "90" || b != "63" || c != "90" {
			t.Fatalf("first %s last %s separate %s", a, b, c)
		}
		if counts.Load() != 4 || newest.Load() != 2 || older.Load() != 3 {
			t.Fatalf("counts=%d newest=%d older=%d", counts.Load(), newest.Load(), older.Load())
		}
		if got := <-run(t.Context(), 7, "last", 256); got != "63" || newest.Load() != 3 {
			t.Fatal("reused a completed read", got, newest.Load())
		}
	})
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricStreamProjection(t *testing.T) {
	m := orderMetric{field: "ms", source: "app", group: "app", value: "api", discover: true}
	batch := func(ts int64, line string) *orderMetricGroup {
		row := func(s string) any {
			return []any{"1", s, map[string]any{"structuredMetadata": map[string]string{"key": "fixed"}}}
		}
		return &orderMetricGroup{labels: map[string]string{"app": "api"}, stamp: ts, rows: []any{row(line), row(`{"ms":2}`)}, numbers: []uint64{1, 2}, pos: []byte{1, 0}}
	}
	for _, fn := range []string{"first", "last"} {
		m.fn = fn
		for _, line := range []string{`{"ms":1}`, `{"app":"other","ms":"1"}`, `{" ms ":9,"ms":1}`, `{"ms":1," ms ":9}`, `{" ms ":"","ms":1}`, `{"ms":1,broken}`, `{"ms":1,"__error__":"shadow"}`} {
			groups := []*orderMetricGroup{batch(1, line), batch(2, `{"ms":1}`)}
			for _, budget := range []int{1, 128} {
				got := m.projectTimes(groups, budget)
				general := m
				general.source = ""
				ref := general.projectTimes(groups, budget)
				if !reflect.DeepEqual(got, ref) {
					t.Fatalf("%s %q budget %d: %+v vs %+v", fn, line, budget, got, ref)
				}
			}
		}
		a, b := batch(1, `{"ms":1}`), batch(2, `{"ms":1}`)
		a.pos = nil
		if got := m.projectTimes([]*orderMetricGroup{a, b}, 128); (got == nil) != (fn == "first") {
			t.Fatal("unproven edge", fn)
		}
		a.rows[1].([]any)[2].(map[string]any)["structuredMetadata"].(map[string]string)[errorLabel] = "failure"
		if m.projectTimes([]*orderMetricGroup{a, b}, 128) != nil {
			t.Fatal("ignored metadata error", fn)
		}
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricOrderIndependentWinner(t *testing.T) {
	batch := func(ts int64, values ...uint64) *orderMetricGroup {
		g := &orderMetricGroup{stamp: ts, labels: map[string]string{"app": "api"}, numbers: values}
		for i, v := range values {
			line := fmt.Sprintf(`{"ms":%d,"tag":"%d","row":%d}`, v, i%2, i)
			g.rows = append(g.rows, []any{fmt.Sprint(ts), line, map[string]any{"structuredMetadata": map[string]string{"key": "v"}}})
		}
		return g
	}
	for _, fn := range []string{"first", "last"} {
		for _, group := range []string{"app", "tag", "missing"} {
			m := orderMetric{field: "ms", source: "app", group: group, value: "api", discover: true, fn: fn}
			check := func(g *orderMetricGroup, ok bool) {
				t.Helper()
				other := batch(2, 8, 9)
				other.pos = []byte{1, 0}
				groups := []*orderMetricGroup{g, other}
				if fn == "last" {
					g.stamp = 3
					groups[0], groups[1] = other, g
				}
				got := m.projectTimes(groups, 128)
				if (got != nil) != ok {
					t.Fatalf("%s %s %v accepted=%t", fn, group, g.numbers, got != nil)
				}
				if ok {
					for _, pos := range [][]byte{{0, 1, 2, 3}, {3, 0, 1, 2}, {2, 3, 1, 0}} {
						g.pos = pos
						if !reflect.DeepEqual(got, m.projectTimes(groups, 128)) {
							t.Fatal("order affected projection")
						}
					}
				}
			}
			check(batch(1, 7, 7, 7, 7), true)
			check(batch(1, 7, 4, 7, 4), group == "tag")
			check(batch(1, 7, 7, 7, 4), false)
			bad := batch(1, 7, 7, 7, 7)
			bad.rows[3].([]any)[2].(map[string]any)["structuredMetadata"].(map[string]string)[errorLabel] = "failure"
			check(bad, false)
		}
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricDiscoveryHint(t *testing.T) {
	const stamp = "1798090200000000001"
	key := orderDigest([3]string{"tenant", "app", "api"})
	for _, simpleFirst := range []bool{false, true} {
		e := &orderEvidence{primaryStreamField: "app"}
		simple := map[string]string{"app": "api", "service_name": "api"}
		full := map[string]string{"app": "api", "service_name": "api", "pod": "x"}
		if simpleFirst {
			e.rememberReadSize("tenant", stamp, simple, 4)
			if e.hints[key].rows != 4 {
				t.Fatal("missing single group size")
			}
		}
		e.rememberReadSize("tenant", stamp, full, 4)
		if !simpleFirst {
			e.rememberReadSize("tenant", stamp, simple, 4)
		}
		if h, ok := e.hints[key]; !ok || h != (orderReadHint{}) || len(e.hints) != 1 {
			t.Fatal("expected discovery only", e.hints)
		}
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricLateWriteTTL(t *testing.T) {
	p, _ := tiedMetricProxy(t, http.StatusOK)
	p.compatCache = cache.New(time.Hour, 100)
	t.Cleanup(p.compatCache.Close)
	r := tiedMetricRequest("last")
	m, ok := p.orderMetricFor(r, r.FormValue("query"), true)
	if !ok {
		t.Fatal("expected eligible request")
	}
	key, ttl, cacheable, settled, _ := p.compatAnswerKey("query", r)
	pair, pairTTL := m.pairKey(p, r)
	if !cacheable || settled || !strings.HasSuffix(key, "@order-burst-v2") || ttl <= 0 || ttl > time.Second || pair == "" || pairTTL != ttl {
		t.Fatalf("answer=%q ttl=%s pair=%q ttl=%s", key, ttl, pair, pairTTL)
	}
	p.logOrder.evidence = nil
	if k, _, _, _, _ := p.compatAnswerKey("query", r); strings.Contains(k, "@order-burst") {
		t.Fatal("changed ordinary request")
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricCoveredRange(t *testing.T) {
	row := func(line string) any {
		return []any{"1", line, map[string]any{"structuredMetadata": map[string]string{}}}
	}
	m := orderMetric{field: "ms", group: "tag", fn: "first", step: time.Minute, window: 5 * time.Minute, to: time.Unix(600, 0)}
	early := &orderMetricGroup{labels: map[string]string{"app": "api"}, stamp: time.Unix(301, 0).UnixNano(), rows: []any{row(`{"tag":"a","ms":9}`), row(`{"tag":"a","ms":7}`)}, numbers: []uint64{9, 7}, pos: []byte{1, 0}}
	late := &orderMetricGroup{labels: map[string]string{"app": "api"}, stamp: time.Unix(400, 0).UnixNano(), rows: []any{row(`{"tag":"a","ms":3}`), row(`{"tag":"a","ms":4}`)}, numbers: []uint64{3, 4}}
	check := func(want bool) {
		t.Helper()
		got := m.projectRangeTimes([]*orderMetricGroup{early, late}, 128)
		if (got != nil) != want {
			t.Fatalf("want accepted=%t got %+v", want, got)
		}
		if got != nil {
			s := got.series[`{tag="a"}`].Samples
			if len(got.series) != 1 || len(s) != 1 || s[0].value != 7 || s[0].ts != early.stamp {
				t.Fatalf("unexpected winner %+v", got.series)
			}
		}
	}
	check(true)
	m.fn = "last"
	check(false)
	early.pos, late.pos = nil, []byte{0, 1}
	m.from = time.Unix(400, 0)
	got := m.projectRangeTimes([]*orderMetricGroup{early, late}, 128)
	if got == nil || got.series[`{tag="a"}`].Samples[0].value != 4 {
		t.Fatal("later verified sample must win from the first step")
	}
	m.from = m.from.Add(-time.Nanosecond)
	check(false)
	early.pos, late.pos = []byte{1, 0}, nil
	m.fn = "first"
	m.to = time.Unix(601, 0)
	check(false)
	m.to = time.Unix(600, 0)
	for _, line := range []string{`{"tag":"b","ms":4}`, `{"ms":4}`, `{"tag":"a","ms":8}`, `not json`} {
		late.rows[1] = row(line)
		check(false)
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricShortPartitions(t *testing.T) {
	for _, first := range []string{"older", "newer"} {
		o := logOrderObservation{rowsAllowed: 64, partition: &metricReadPartition{}}
		for i := range 64 {
			for _, stamp := range []string{first, "other"} {
				if !o.acceptMetricRow(stamp) {
					t.Fatalf("rejected row %d of %s", i, stamp)
				}
				o.count++
			}
		}
		if o.acceptMetricRow("other") || o.acceptMetricRow(first) {
			t.Fatal("accepted a 65th row")
		}
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricShortReadBudget(t *testing.T) {
	const cut = "2026-12-24T05:30:00.000000001Z"
	for _, tc := range []struct {
		pages, newest, limit int
		served               bool
	}{
		{65, 64, 65, false}, {128, 64, 65, false}, {129, 64, 129, true}, {129, 65, 129, false},
	} {
		p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: tc.pages, EmitStructuredMetadata: true})
		p.backendHeavyQueryMinRange = 6 * time.Hour
		var calls atomic.Int32
		p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			if r.FormValue("limit") != fmt.Sprint(tc.limit) {
				return nil, fmt.Errorf("wrong read bound: %v", r.Form)
			}
			var data strings.Builder
			for i := range tc.newest + 2 {
				if i >= tc.limit {
					break
				}
				line := orderFixture("fixed", fmt.Sprintf(`{"ms":%d,"seq":%d}`, i+1, i))
				if i < 2 {
					line = strings.Replace(line, cut, "2026-12-24T05:29:00.000000001Z", 1)
				}
				data.WriteString(line)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(data.String())), Header: make(http.Header)}, nil
		})
		q := tiedMetricRequest("first").FormValue("query")
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?start=1798090200&end=1798090380&step=60&query="+url.QueryEscape(q), nil)
		w := httptest.NewRecorder()
		if ok := p.serveOrderMetric(w, req, q, false); ok != tc.served || calls.Load() != 1 || w.Code != 200 || ok && !strings.Contains(w.Body.String(), `[1798090380,"1"]`) {
			t.Fatalf("%+v served=%t calls=%d body=%s", tc, ok, calls.Load(), w.Body.String())
		}
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricUniformWithoutPositions(t *testing.T) {
	var body atomic.Value
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reads.Add(1)
		_, _ = io.WriteString(w, body.Load().(string))
	}))
	defer server.Close()
	p := newGuardTestProxy(t, Config{BackendURL: server.URL, LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 4, EmitStructuredMetadata: true})
	a := orderFixture("fixed", `{"ms":17,"tag":"東京","row":1}`)
	b := orderFixture("fixed", `{"ms":17,"tag":"Łódź","row":2}`)
	for _, fn := range []string{"first", "last"} {
		for _, instant := range []bool{true, false} {
			for _, tc := range []struct {
				rows string
				want bool
			}{
				{a + b, true}, {b + a, true},
				{a + orderFixture("fixed", `{"ms":18,"tag":"東京"}`), false},
				{a + orderFixture("fixed", `{"ms":"bad","tag":"東京"}`), false},
			} {
				body.Store(tc.rows)
				r := tiedMetricRequest(fn)
				if !instant {
					r = httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?start=1798090260&end=1798090560&step=60&query="+url.QueryEscape(r.FormValue("query")), nil)
				}
				r.Header.Set("Cache-Control", "no-cache")
				w := httptest.NewRecorder()
				before := reads.Load()
				ok := p.serveOrderMetric(w, r, r.FormValue("query"), instant)
				if ok != tc.want || reads.Load()-before != 1 || ok && (w.Code != 200 || !strings.Contains(w.Body.String(), `[1798090260,"17"]`)) {
					t.Fatalf("%s instant=%t want=%t served=%t reads=%d body=%s", fn, instant, tc.want, ok, reads.Load()-before, w.Body.String())
				}
			}
		}
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricLaneConflict(t *testing.T) {
	a := orderFixture("fixed", `{"ms":8,"lane":"a"}`)
	b := orderFixture("fixed", `{"ms":9,"lane":"b"}`)
	conflict := orderFixture("fixed", `{"ms":10,"lane":"a"}`)
	for _, raw := range []string{a + b + conflict, conflict + b + a} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, raw) }))
		t.Cleanup(server.Close)
		p := newGuardTestProxy(t, Config{BackendURL: server.URL, LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 4, EmitStructuredMetadata: true})
		for _, fn := range []string{"first", "last"} {
			r := tiedMetricRequest(fn)
			r.Header.Set("Cache-Control", "no-cache")
			q := strings.Replace(r.FormValue("query"), "(app)", "(lane)", 1)
			w := httptest.NewRecorder()
			if p.serveOrderMetric(w, r, q, true) || w.Body.Len() != 0 {
				t.Fatalf("%s served a partial or ambiguous tie: %s", fn, w.Body.String())
			}
		}
	}
}

// conformance: log-order-observation, semantics/verified-first-last
func TestLogOrderMetricDeliveryLimit(t *testing.T) {
	a := orderFixture("fixed", `{"ms":2}`)
	b := orderFixture("fixed", `{"ms":9}`)
	for _, tc := range []struct {
		name, rows    string
		tenant, limit int
		verified      bool
	}{
		{"complete", a + a + b, 4, 4, true},
		{"no sentinel", a + a + b, 3, 3, false},
		{"missing entry", a + a, 4, 4, false},
		{"different metadata", a + orderFixture("other", `{"ms":2}`) + b, 4, 4, false},
		{"physical cap", a + b, 200, 65, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _ := tiedMetricProxy(t, http.StatusOK)
			p.logOrder.historyPages = 129
			p.tenantDefaultLimits = map[string]any{limitMaxEntriesLimitPerQuery: tc.tenant}
			var calls atomic.Int32
			p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls.Add(1)
				if r.FormValue("limit") != fmt.Sprint(tc.limit) {
					return nil, fmt.Errorf("read limit %s, want %d", r.FormValue("limit"), tc.limit)
				}
				return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(tc.rows)), Header: make(http.Header)}, nil
			})
			r := tiedMetricRequest("last")
			w := httptest.NewRecorder()
			ok := p.serveOrderMetric(w, r, r.FormValue("query"), true)
			if ok != tc.verified || calls.Load() != 1 || ok && (w.Code != 200 || !strings.Contains(w.Body.String(), `[1798090260,"2"]`)) || !ok && w.Body.Len() != 0 {
				t.Fatalf("verified=%v reads=%d body=%s", ok, calls.Load(), w.Body.String())
			}
		})
	}
}
