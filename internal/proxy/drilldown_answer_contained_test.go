package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// markDrilldownListReadsSlow sets the recent read time of every list endpoint
// to a second, as recent VictoriaLogs reads slower than the test budgets.
func markDrilldownListReadsSlow(p *Proxy) {
	for i := range p.metadataEdges.ddListRead {
		p.metadataEdges.ddListRead[i].Store(int64(time.Second))
	}
}

// spanResponse is a Drilldown answer with its warnings.
type spanResponse struct {
	edgeResponse
	warnings []string
}

// ddSpanRequest sends a Logs Drilldown (or, with drilldown false, another
// client's) request for the window of length span ending at end.
func ddSpanRequest(t *testing.T, mux *http.ServeMux, path, tenant string, end time.Time, span time.Duration, drilldown bool, extra url.Values) spanResponse {
	t.Helper()
	q := url.Values{"start": {strconv.FormatInt(end.Add(-span).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	for k, v := range extra {
		q[k] = v
	}
	req := httptest.NewRequest(http.MethodGet, path+"?"+q.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", tenant)
	if drilldown {
		req.Header.Set("X-Query-Tags", drilldownQueryTags)
	}
	rec := httptest.NewRecorder()
	began := time.Now()
	mux.ServeHTTP(rec, req)
	var body struct {
		Data     []string `json:"data"`
		Warnings []string `json:"warnings"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	return spanResponse{
		edgeResponse: edgeResponse{code: rec.Code, data: body.Data, stale: rec.Header().Get(staleResponseHeader) != "", took: time.Since(began)},
		warnings:     body.Warnings,
	}
}

func (r spanResponse) partial() bool {
	return r.code == http.StatusOK && r.stale && slices.Equal(r.warnings, []string{drilldownPartialWarning})
}

func (r spanResponse) exact() bool {
	return r.code == http.StatusOK && !r.stale && len(r.warnings) == 0
}

// A Logs Drilldown /labels or /label/{name}/values whose time range grew (15m
// to 3h) has no last answer of its own length. While VictoriaLogs holds the
// read it is answered within -drilldown-answer-budget from the last answer of
// the 15m range, which lies inside its window: marked stale and carrying
// Loki's warnings field, because it lists only part of the window. The read
// completes in the background and the next request gets the exact answer of
// the 3h window, with what the 15m answer did not list.
//
// conformance: quality/drilldown-answer-budget, drilldown/new-range-partial-answer, loki_api_v1_labels, loki_api_v1_label_name_values
func TestDrilldownAnswer_LongerRangeAnsweredFromAShorterOneMarkedPartial(t *testing.T) {
	for _, path := range []string{"/loki/api/v1/labels", "/loki/api/v1/label/app/values"} {
		t.Run(path, func(t *testing.T) {
			vl := &edgeVL{base: []string{"app", "pod"}}
			p, mux := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 50 * time.Millisecond})
			now := time.Now()
			first := ddSpanRequest(t, mux, path, "1", now.Add(-time.Minute), 15*time.Minute, true, nil)
			if !first.exact() || len(first.data) == 0 {
				t.Fatalf("15m answer %+v", first)
			}

			vl.addFresh("canary")
			vl.close()
			t.Cleanup(vl.open)
			markDrilldownListReadsSlow(p)
			got := within(t, 5*time.Second, func() spanResponse { return ddSpanRequest(t, mux, path, "1", now, 3*time.Hour, true, nil) })
			if !got.partial() || !slices.Equal(got.data, first.data) {
				t.Fatalf("3h answer %+v, want the 15m answer %v marked stale with the partial warning", got, first.data)
			}
			if n := internalOperationCount(p, "drilldown_answer", "partial"); n != 1 {
				t.Fatalf("drilldown_answer partial = %v, want 1", n)
			}
			await(t, "the background read at the gate", func() bool { return vl.waiting.Load() > 0 })

			vl.open()
			want := "canary"
			if path != "/loki/api/v1/labels" {
				want = "canary-1"
			}
			await(t, "the exact 3h answer", func() bool {
				next := ddSpanRequest(t, mux, path, "1", now, 3*time.Hour, true, nil)
				return next.exact() && slices.Contains(next.data, want)
			})
		})
	}
}

// Another client, another tenant, another query, a shorter range whose window
// ended more than the bound before the request's, a longer range than the
// request's and a historic window never lend an answer to a new range: the
// request waits for VictoriaLogs as before and gets the exact answer.
//
// conformance: quality/drilldown-answer-budget, drilldown/new-range-partial-answer
func TestDrilldownAnswer_ShorterRangeOnlyFromTheSameViewInsideTheWindow(t *testing.T) {
	vl := &edgeVL{base: []string{"app", "pod"}}
	p, mux := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 20 * time.Millisecond})
	now := time.Now()
	for _, seed := range []struct {
		end  time.Time
		span time.Duration
	}{{now.Add(-time.Minute), 15 * time.Minute}, {now.Add(-time.Minute), 6 * time.Hour}} {
		if got := ddSpanRequest(t, mux, "/loki/api/v1/labels", "1", seed.end, seed.span, true, nil); !got.exact() {
			t.Fatalf("seed answer %+v", got)
		}
	}
	vl.close()
	t.Cleanup(vl.open)
	markDrilldownListReadsSlow(p)

	cases := []struct {
		name      string
		tenant    string
		end       time.Time
		span      time.Duration
		drilldown bool
		extra     url.Values
	}{
		{name: "explore client", tenant: "1", end: now, span: 3 * time.Hour},
		{name: "another tenant", tenant: "2", end: now, span: 3 * time.Hour, drilldown: true},
		{name: "another query", tenant: "1", end: now, span: 3 * time.Hour, drilldown: true, extra: url.Values{"query": {`{app="x"}`}}},
		{name: "shorter range ended past the bound", tenant: "1", end: now.Add(5 * time.Minute), span: 3 * time.Hour, drilldown: true},
		{name: "only a longer range answered", tenant: "1", end: now, span: 5 * time.Minute, drilldown: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan spanResponse, 1)
			go func() {
				done <- ddSpanRequest(t, mux, "/loki/api/v1/labels", tc.tenant, tc.end, tc.span, tc.drilldown, tc.extra)
			}()
			select {
			case got := <-done:
				t.Fatalf("answered %+v while VictoriaLogs held every read", got)
			case <-time.After(200 * time.Millisecond):
			}
			vl.open()
			got := <-done
			vl.close()
			if !got.exact() {
				t.Fatalf("answer %+v, want an exact answer", got)
			}
		})
	}
	if got := ddSpanRequest(t, mux, "/loki/api/v1/labels", "1", now.Add(-2*time.Hour), 3*time.Hour, true, nil); !got.exact() {
		t.Fatalf("historic window answer %+v, want exact", got)
	}
}

// The shorter range's last answer goes through the cache tiers with its read
// start, so a replica that never answered it (a restart with the disk cache,
// a peer copy) answers the new range from it too.
//
// conformance: quality/drilldown-answer-budget, drilldown/new-range-partial-answer, peer-cache-fleet-recovery
func TestDrilldownAnswer_ShorterRangeAnswerServesAnotherReplica(t *testing.T) {
	vl := &edgeVL{base: []string{"app", "pod"}}
	srv := httptest.NewServer(vl)
	t.Cleanup(srv.Close)
	shared := cache.New(time.Hour, 100000)
	t.Cleanup(shared.Close)
	o := drilldownProxyOptions{staleness: 5 * time.Minute, budget: 50 * time.Millisecond, cache: shared, backendURL: srv.URL}
	_, a := newDrilldownProxy(t, nil, o)
	now := time.Now()
	first := ddSpanRequest(t, a, "/loki/api/v1/labels", "1", now.Add(-time.Minute), 15*time.Minute, true, nil)
	if !first.exact() {
		t.Fatalf("15m answer on a %+v", first)
	}
	vl.close()
	t.Cleanup(vl.open)
	_, b := newDrilldownProxy(t, nil, o)
	got := within(t, 5*time.Second, func() spanResponse {
		return ddSpanRequest(t, b, "/loki/api/v1/labels", "1", now, 3*time.Hour, true, nil)
	})
	if !got.partial() || !slices.Equal(got.data, first.data) {
		t.Fatalf("3h answer on b %+v, want a's 15m answer marked partial", got)
	}
}

// The time conditions of a shorter range's answer, at the edges.
//
// conformance: drilldown/new-range-partial-answer
func TestDrilldownContainedAnswerFits(t *testing.T) {
	now := time.Unix(1_800_000_000, 0)
	bound := 5 * time.Minute
	ref := drilldownLastAnswerRef{ok: true, startNs: now.Add(-3 * time.Hour).UnixNano(), endNs: now.UnixNano(), bound: bound}
	at := func(readAgo, endAgo, span time.Duration) drilldownLastAnswer {
		end := now.Add(-endAgo)
		return drilldownLastAnswer{readStart: now.Add(-readAgo), startNs: end.Add(-span).UnixNano(), endNs: end.UnixNano()}
	}
	cases := []struct {
		name string
		last drilldownLastAnswer
		want bool
	}{
		{"15m ending now, read now", at(0, 0, 15*time.Minute), true},
		{"read at the bound", at(bound, time.Minute, 15*time.Minute), true},
		{"read past the bound", at(bound+time.Second, time.Minute, 15*time.Minute), false},
		{"read in the future within the tolerance", at(-drilldownClockTolerance, 0, 15*time.Minute), true},
		{"read in the future past the tolerance", at(-drilldownClockTolerance-time.Second, 0, 15*time.Minute), false},
		{"ended at the bound before the request", at(0, bound, 15*time.Minute), true},
		{"ended past the bound before the request", at(0, bound+time.Second, 15*time.Minute), false},
		{"ends after the request", at(0, -time.Second, 15*time.Minute), false},
		{"starts at the request's start", at(0, 0, 3*time.Hour), true},
		{"starts before the request's start", at(0, 0, 3*time.Hour+time.Second), false},
		{"empty window", at(0, 0, 0), false},
	}
	for _, tc := range cases {
		if got := drilldownContainedAnswerFits(ref, tc.last, now); got != tc.want {
			t.Errorf("%s: fits = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// Only list endpoints take a shorter range's answer, and only the shorter
// Drilldown ranges are looked up, longest first.
//
// conformance: drilldown/new-range-partial-answer
func TestDrilldownContainedKeysOnlyForListsAndShorterRanges(t *testing.T) {
	vl := &edgeVL{base: []string{"app"}}
	p, _ := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 50 * time.Millisecond})
	now := time.Now()
	req := func(path string, span time.Duration) *http.Request {
		q := url.Values{"start": {strconv.FormatInt(now.Add(-span).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}
		r := httptest.NewRequest(http.MethodGet, path+"?"+q.Encode(), nil)
		r.Header.Set("X-Scope-OrgID", "1")
		r.Header.Set("X-Query-Tags", drilldownQueryTags)
		return r
	}
	ref := p.drilldownLastAnswerFor(req("/loki/api/v1/labels", 3*time.Hour), "labels", "1")
	keys := drilldownContainedKeys(ref)
	var want []string
	for _, span := range []time.Duration{time.Hour, 30 * time.Minute, 15 * time.Minute, 5 * time.Minute} {
		want = append(want, p.drilldownLastAnswerFor(req("/loki/api/v1/labels", span), "labels", "1").key)
	}
	if !slices.Equal(keys, want) {
		t.Fatalf("3h labels shorter keys\n %v\nwant the 1h, 30m, 15m and 5m keys\n %v", keys, want)
	}
	// A query holding the parameter's text keeps its own key.
	q := req("/loki/api/v1/label/app/values", 3*time.Hour)
	values := q.URL.Query()
	values.Set("query", `{app="dd_span=10800"}`)
	q.URL.RawQuery = values.Encode()
	withText := p.drilldownLastAnswerFor(q, "label_values", "1", "app")
	if got := drilldownContainedKeys(withText); len(got) != 4 || strings.Contains(got[0], "dd_span%3D3600") {
		t.Fatalf("query text changed by the span rewrite: %v", got)
	}
	for _, endpoint := range []string{"volume", "index_stats"} {
		if got := drilldownContainedKeys(p.drilldownLastAnswerFor(req("/loki/api/v1/index/stats", 3*time.Hour), endpoint, "1")); len(got) != 0 {
			t.Fatalf("%s takes shorter ranges: %v", endpoint, got)
		}
	}
	if got := drilldownContainedKeys(p.drilldownLastAnswerFor(req("/loki/api/v1/labels", 5*time.Minute), "labels", "1")); len(got) != 0 {
		t.Fatalf("5m labels has shorter keys %v", got)
	}
}

// A shortened answer TTL fences the detected labels and fields keys
// (@ttl=...); their shorter ranges are still looked up.
//
// conformance: drilldown/new-range-partial-answer
func TestDrilldownContainedKeysWithAnAnswerTTLFence(t *testing.T) {
	c := cache.New(time.Hour, 1000)
	t.Cleanup(c.Close)
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: c, LogLevel: "error", DisableLabelsCacheWarm: true,
		DrilldownMaxStaleness: 5 * time.Minute, AnswerCacheTTLs: map[string]time.Duration{"detected_labels": 10 * time.Second, "detected_fields": 10 * time.Second}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	now := time.Now()
	for _, endpoint := range []string{"detected_labels", "detected_fields"} {
		q := url.Values{"query": {`{app="a"}`}, "start": {strconv.FormatInt(now.Add(-3*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/"+endpoint+"?"+q.Encode(), nil)
		r.Header.Set("X-Scope-OrgID", "1")
		r.Header.Set("X-Query-Tags", drilldownQueryTags)
		ref := p.drilldownLastAnswerFor(r, endpoint, "1")
		if !strings.Contains(ref.key, "@ttl=") {
			t.Fatalf("%s key %s has no TTL fence", endpoint, ref.key)
		}
		if got := drilldownContainedKeys(ref); len(got) != 4 {
			t.Fatalf("%s with a TTL fence: shorter keys %v, want 4", endpoint, got)
		}
	}
}

// A replica whose recent list reads answered within half the budget looks no
// shorter range up: the request waits for its read, as before. A replica that
// has not read the endpoint yet, or whose recent reads were slow, does.
//
// conformance: drilldown/new-range-partial-answer
func TestDrilldownAnswer_ShorterRangeOnlyWhileListReadsAreSlow(t *testing.T) {
	vl := &edgeVL{base: []string{"app", "pod"}}
	p, mux := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 200 * time.Millisecond})
	if !p.drilldownListReadsSlow("labels") {
		t.Fatal("before any read the shorter ranges must be looked up")
	}
	now := time.Now()
	if first := ddSpanRequest(t, mux, "/loki/api/v1/labels", "1", now.Add(-time.Minute), 15*time.Minute, true, nil); !first.exact() {
		t.Fatalf("15m answer %+v", first)
	}
	if p.drilldownListReadsSlow("labels") {
		t.Fatalf("recent read time %v after a fast read, want below half the budget", time.Duration(p.metadataEdges.ddListRead[0].Load()))
	}
	vl.close()
	t.Cleanup(vl.open)
	done := make(chan spanResponse, 1)
	go func() { done <- ddSpanRequest(t, mux, "/loki/api/v1/labels", "1", now, 3*time.Hour, true, nil) }()
	select {
	case got := <-done:
		t.Fatalf("answered %+v while VictoriaLogs held the read and recent reads were fast", got)
	case <-time.After(500 * time.Millisecond):
	}
	vl.open()
	if got := <-done; !got.exact() {
		t.Fatalf("answer %+v, want exact", got)
	}
	// Slow reads open the lookups again: each read halves the distance to its own time.
	for range 3 {
		p.noteDrilldownListRead("labels", 2*time.Second)
	}
	if !p.drilldownListReadsSlow("labels") {
		t.Fatalf("recent read time %v after slow reads, want at least half the budget", time.Duration(p.metadataEdges.ddListRead[0].Load()))
	}
	if p.drilldownListReadsSlow("volume") {
		t.Fatal("volume is no list endpoint")
	}
}
