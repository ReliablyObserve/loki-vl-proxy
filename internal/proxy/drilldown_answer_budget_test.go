package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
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

const drilldownQueryTags = "Source=grafana-lokiexplore-app"

type drilldownProxyOptions struct {
	staleness, budget time.Duration
	refreshes         int
	cache             *cache.Cache
	backendURL        string // shared by replicas: the backend is part of the auth scope
	forwardHeaders    []string
}

func newDrilldownProxy(t *testing.T, backend http.Handler, o drilldownProxyOptions) (*Proxy, *http.ServeMux) {
	t.Helper()
	backendURL := o.backendURL
	if backendURL == "" {
		srv := httptest.NewServer(backend)
		t.Cleanup(srv.Close)
		backendURL = srv.URL
	}
	c := o.cache
	if c == nil {
		c = cache.New(time.Hour, 100000)
		t.Cleanup(c.Close)
	}
	p, err := New(Config{
		BackendURL:                      backendURL,
		Cache:                           c,
		LogLevel:                        "error",
		DisableLabelsCacheWarm:          true,
		MetadataInventoryParallelism:    -1,
		MetadataCacheFreshness:          24 * time.Hour,
		RecentTailRefreshMaxStaleness:   time.Nanosecond,
		DrilldownMaxStaleness:           o.staleness,
		DrilldownAnswerBudget:           o.budget,
		DrilldownMaxBackgroundRefreshes: o.refreshes,
		ForwardHeaders:                  o.forwardHeaders,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	return p, mux
}

// ddAnswerRequest sends a request for the 3h window ending at end, as Logs
// Drilldown does (drilldown sets its X-Query-Tags).
func ddAnswerRequest(t *testing.T, mux *http.ServeMux, path, tenant string, end time.Time, drilldown bool, extra url.Values) edgeResponse {
	t.Helper()
	q := url.Values{"start": {strconv.FormatInt(end.Add(-3*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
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
	out := edgeResponse{code: rec.Code, stale: rec.Header().Get(staleResponseHeader) != "", took: time.Since(began)}
	if out.code == http.StatusOK && (path == "/loki/api/v1/labels" || path == "/loki/api/v1/label/app/values") {
		if got := rec.Header().Get("Content-Type"); got != "application/json; charset=UTF-8" {
			t.Errorf("%s stale=%t: Content-Type %q, want Loki JSON with UTF-8", path, out.stale, got)
		}
	}
	var body struct {
		Data    []string `json:"data"`
		Entries int64    `json:"entries"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &body)
	out.data = body.Data
	if body.Entries > 0 {
		out.data = []string{strconv.FormatInt(body.Entries, 10)}
	}
	return out
}

// within runs fn and fails the test when it takes longer than d (the caller's
// cleanup releases what it waits for).
func within[T any](t *testing.T, d time.Duration, fn func() T) T {
	t.Helper()
	done := make(chan T, 1)
	go func() { done <- fn() }()
	select {
	case v := <-done:
		return v
	case <-time.After(d):
		t.Fatalf("the request waited longer than %s", d)
		var zero T
		return zero
	}
}

// A Logs Drilldown /labels or /label/{name}/values whose window moved past
// the response cache key, while VictoriaLogs holds every read, is answered
// within -drilldown-answer-budget from the last answer of the same view,
// marked stale; the read completes in the background and the next request
// lists what appeared meanwhile.
//
// conformance: quality/drilldown-answer-budget, loki_api_v1_labels, loki_api_v1_label_name_values
func TestDrilldownAnswer_MovedWindowAnsweredWithinBudgetThenExact(t *testing.T) {
	for _, path := range []string{"/loki/api/v1/labels", "/loki/api/v1/label/app/values"} {
		t.Run(path, func(t *testing.T) {
			vl := &edgeVL{base: []string{"app", "pod"}}
			_, mux := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 50 * time.Millisecond})
			now := time.Now()
			first := ddAnswerRequest(t, mux, path, "1", now.Add(-4*time.Minute), true, nil)
			if first.code != http.StatusOK || first.stale || len(first.data) == 0 {
				t.Fatalf("first answer %+v", first)
			}

			vl.addFresh("canary")
			vl.close()
			t.Cleanup(vl.open)
			// The window moved by four minutes: another 5-minute key bucket.
			second := within(t, 5*time.Second, func() edgeResponse { return ddAnswerRequest(t, mux, path, "1", now, true, nil) })
			if second.code != http.StatusOK || !second.stale || !slices.Equal(second.data, first.data) {
				t.Fatalf("moved window answer %+v, want the last answer %v marked stale", second, first.data)
			}
			await(t, "the background read at the gate", func() bool { return vl.waiting.Load() > 0 })

			vl.open()
			want := "canary"
			if path != "/loki/api/v1/labels" {
				want = "canary-1"
			}
			await(t, "the exact answer", func() bool {
				third := ddAnswerRequest(t, mux, path, "1", now, true, nil)
				return third.code == http.StatusOK && !third.stale && slices.Contains(third.data, want)
			})
		})
	}
}

// Requests of other clients, a moved window longer than the bound, another
// window length, another tenant and a historic window never get a last
// answer: they wait for VictoriaLogs as before.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownAnswer_OnlyTheSameViewWithinTheBound(t *testing.T) {
	vl := &edgeVL{base: []string{"app", "pod"}}
	_, mux := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 20 * time.Millisecond})
	now := time.Now()
	if first := ddAnswerRequest(t, mux, "/loki/api/v1/labels", "1", now.Add(-4*time.Minute), true, nil); first.code != http.StatusOK || len(first.data) == 0 {
		t.Fatalf("first answer %+v", first)
	}
	vl.close()
	t.Cleanup(vl.open)

	cases := []struct {
		name      string
		tenant    string
		end       time.Time
		drilldown bool
		extra     url.Values
	}{
		{name: "explore client", tenant: "1", end: now, drilldown: false},
		{name: "another tenant", tenant: "2", end: now, drilldown: true},
		{name: "moved past the bound", tenant: "1", end: now.Add(2 * time.Minute), drilldown: true},
		{name: "another query", tenant: "1", end: now, drilldown: true, extra: url.Values{"query": {`{app="x"}`}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			done := make(chan edgeResponse, 1)
			go func() {
				done <- ddAnswerRequest(t, mux, "/loki/api/v1/labels", tc.tenant, tc.end, tc.drilldown, tc.extra)
			}()
			select {
			case got := <-done:
				t.Fatalf("answered %+v while VictoriaLogs held every read", got)
			case <-time.After(200 * time.Millisecond):
			}
			vl.open()
			got := <-done
			vl.close()
			if got.code != http.StatusOK || got.stale {
				t.Fatalf("answer %+v, want an exact answer", got)
			}
		})
	}
	// A historic window reads settled data (the fake holds only near-now
	// reads) and is never answered stale.
	if got := ddAnswerRequest(t, mux, "/loki/api/v1/labels", "1", now.Add(-2*time.Hour), true, nil); got.code != http.StatusOK || got.stale {
		t.Fatalf("historic window answer %+v, want exact", got)
	}
}

// The last answer carries the start of its VictoriaLogs read in the entry, so
// a replica that did not read it (a restart with the disk cache, a peer copy)
// answers from it too.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownAnswer_LastAnswerTravelsWithItsReadStart(t *testing.T) {
	vl := &edgeVL{base: []string{"app", "pod"}}
	shared := cache.New(time.Hour, 100000)
	t.Cleanup(shared.Close)
	srv := httptest.NewServer(vl)
	t.Cleanup(srv.Close)
	_, first := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 20 * time.Millisecond, cache: shared, backendURL: srv.URL})
	now := time.Now()
	if got := ddAnswerRequest(t, first, "/loki/api/v1/labels", "1", now.Add(-4*time.Minute), true, nil); got.code != http.StatusOK {
		t.Fatalf("first answer %+v", got)
	}
	_, second := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 20 * time.Millisecond, cache: shared, backendURL: srv.URL})
	vl.close()
	t.Cleanup(vl.open)
	got := within(t, 5*time.Second, func() edgeResponse { return ddAnswerRequest(t, second, "/loki/api/v1/labels", "1", now, true, nil) })
	if !got.stale || len(got.data) == 0 {
		t.Fatalf("other replica answered %+v, want the last answer", got)
	}
}

// A delete request of the tenant retires its last answers.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownAnswer_DeleteRetiresLastAnswers(t *testing.T) {
	vl := &edgeVL{base: []string{"app", "pod"}}
	p, mux := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 20 * time.Millisecond})
	now := time.Now()
	ddAnswerRequest(t, mux, "/loki/api/v1/labels", "1", now.Add(-4*time.Minute), true, nil)
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels?"+url.Values{
		"start": {strconv.FormatInt(now.Add(-3*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)},
	}.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "1")
	req.Header.Set("X-Query-Tags", drilldownQueryTags)
	ref := p.drilldownLastAnswerFor(req, "labels", "1")
	if _, ok := p.usableDrilldownLastAnswer(context.Background(), ref); !ok {
		t.Fatal("no usable last answer before the delete")
	}
	time.Sleep(time.Millisecond)
	p.noteDrilldownDelete("1")
	if _, ok := p.usableDrilldownLastAnswer(context.Background(), ref); ok {
		t.Fatal("a last answer read before the delete is still usable")
	}
	p.noteDrilldownDelete("2")
	other := p.drilldownLastAnswerFor(req, "labels", "2")
	if other.key == ref.key {
		t.Fatal("tenants share a last-answer key")
	}
}

// indexStatsVL answers /index/stats rows; while held, every read waits.
type indexStatsVL struct {
	entries atomic.Int64
	mu      sync.Mutex
	gate    chan struct{}
	calls   atomic.Int64
}

func (f *indexStatsVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.calls.Add(1)
	f.mu.Lock()
	gate := f.gate
	f.mu.Unlock()
	if gate != nil {
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = fmt.Fprintf(w, `{"entries":"%d","streams":"2"}`+"\n", f.entries.Load())
}

func (f *indexStatsVL) hold() {
	f.mu.Lock()
	f.gate = make(chan struct{})
	f.mu.Unlock()
}

func (f *indexStatsVL) release() {
	f.mu.Lock()
	if f.gate != nil {
		close(f.gate)
		f.gate = nil
	}
	f.mu.Unlock()
}

// /index/stats of a moved Drilldown window answers from its last answer while
// the read is held, at most -drilldown-max-background-refreshes reads stay
// detached (a request past them waits), and an empty answer is never served
// stale.
//
// conformance: quality/drilldown-answer-budget, loki_api_v1_index_stats
func TestDrilldownAnswer_IndexStatsAndTheBackgroundBound(t *testing.T) {
	vl := &indexStatsVL{}
	vl.entries.Store(7)
	_, mux := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 20 * time.Millisecond, refreshes: 1})
	now := time.Now()
	for _, q := range []string{`{app="a"}`, `{app="b"}`} {
		if got := ddAnswerRequest(t, mux, "/loki/api/v1/index/stats", "1", now.Add(-time.Minute), true, url.Values{"query": {q}}); got.code != http.StatusOK || got.stale {
			t.Fatalf("first answer %+v", got)
		}
	}
	vl.hold()
	t.Cleanup(vl.release)
	a := within(t, 5*time.Second, func() edgeResponse {
		return ddAnswerRequest(t, mux, "/loki/api/v1/index/stats", "1", now, true, url.Values{"query": {`{app="a"}`}})
	})
	if !a.stale || !slices.Equal(a.data, []string{"7"}) {
		t.Fatalf("moved window answer %+v, want the last answer marked stale", a)
	}
	// Reloads of a's view with windows moved again while its read is held
	// answer stale at once and start no read of their own.
	await(t, "a's read at VictoriaLogs", func() bool { return vl.calls.Load() == 3 })
	for i := 1; i <= 3; i++ {
		again := within(t, 5*time.Second, func() edgeResponse {
			return ddAnswerRequest(t, mux, "/loki/api/v1/index/stats", "1", now.Add(time.Duration(i)*time.Second), true, url.Values{"query": {`{app="a"}`}})
		})
		if !again.stale || again.took > time.Second {
			t.Fatalf("reload %d answered %+v, want the last answer at once", i, again)
		}
	}
	if n := vl.calls.Load(); n != 3 {
		t.Fatalf("reloads of one view sent %d VictoriaLogs reads in all, want 3 (two first answers and one refresh)", n)
	}
	// The one background slot holds a's read: b waits for VictoriaLogs.
	done := make(chan edgeResponse, 1)
	go func() {
		done <- ddAnswerRequest(t, mux, "/loki/api/v1/index/stats", "1", now, true, url.Values{"query": {`{app="b"}`}})
	}()
	select {
	case got := <-done:
		t.Fatalf("answered %+v past the background bound", got)
	case <-time.After(200 * time.Millisecond):
	}
	vl.release()
	if got := <-done; got.code != http.StatusOK || got.stale {
		t.Fatalf("answer past the bound %+v, want exact", got)
	}

	// An empty answer is never kept as a last answer.
	vl.entries.Store(0)
	later := now.Add(time.Minute)
	ddAnswerRequest(t, mux, "/loki/api/v1/index/stats", "1", later, true, url.Values{"query": {`{app="c"}`}})
	vl.hold()
	done = make(chan edgeResponse, 1)
	go func() {
		done <- ddAnswerRequest(t, mux, "/loki/api/v1/index/stats", "1", later.Add(time.Minute), true, url.Values{"query": {`{app="c"}`}})
	}()
	select {
	case got := <-done:
		t.Fatalf("answered %+v from an empty last answer", got)
	case <-time.After(200 * time.Millisecond):
	}
	vl.release()
	<-done
}

// conformance: quality/drilldown-answer-budget
func TestDrilldownAnswer_FitsTheBound(t *testing.T) {
	now := time.Now()
	bound := 5 * time.Minute
	ref := drilldownLastAnswerRef{ok: true, bound: bound, startNs: now.Add(-3 * time.Hour).UnixNano(), endNs: now.UnixNano()}
	at := func(read, end time.Duration) drilldownLastAnswer {
		return drilldownLastAnswer{readStart: now.Add(read), startNs: now.Add(end - 3*time.Hour).UnixNano(), endNs: now.Add(end).UnixNano()}
	}
	for _, tc := range []struct {
		name string
		last drilldownLastAnswer
		want bool
	}{
		{"same window just read", at(-time.Second, 0), true},
		{"moved by the bound", at(-time.Second, -bound), true},
		{"moved past the bound", at(-time.Second, -bound-time.Second), false},
		{"read past the bound", at(-bound-time.Second, -time.Minute), false},
		{"newer window than asked", at(-time.Second, time.Second), false},
		{"read in the future within the tolerance", at(time.Second, 0), true},
		{"read in the future past the tolerance", at(time.Minute, 0), false},
	} {
		if got := drilldownLastAnswerFits(ref, tc.last, now); got != tc.want {
			t.Errorf("%s: fits %v, want %v", tc.name, got, tc.want)
		}
	}
	body := []byte(`{"status":"success","data":["a"]}`)
	enc := encodeDrilldownLastAnswer(now, 1, 2, body)
	dec, ok := decodeDrilldownLastAnswer(enc)
	if !ok || !dec.readStart.Equal(time.Unix(0, now.UnixNano())) || dec.startNs != 1 || dec.endNs != 2 || string(dec.body) != string(body) {
		t.Fatalf("round trip %+v %v", dec, ok)
	}
	for _, raw := range [][]byte{nil, []byte("DDL1"), body, enc[:len(drilldownLastAnswerMagic)+24]} {
		if _, ok := decodeDrilldownLastAnswer(raw); ok {
			t.Errorf("decoded %q", raw)
		}
	}
	for _, tc := range []struct {
		endpoint, body string
		empty          bool
	}{
		{"labels", `{"status":"success","data":[]}`, true},
		{"labels", `{"status":"success","data":["a"]}`, false},
		{"detected_labels", `{"detectedLabels":[]}`, true},
		{"detected_labels", `{"detectedLabels":[{"label":"a"}]}`, false},
		{"detected_fields", `{"fields":[]}`, true},
		{"detected_fields", `{"fields":[{"label":"a"}]}`, false},
		{"volume", `{"data":{"result":[]}}`, true},
		{"volume", `{"data":{"result":[{"metric":{}}]}}`, false},
		{"index_stats", `{"streams":1,"entries":0}`, true},
		{"index_stats", `{"entries":3,"streams":1}`, false},
		{"query_range", `{}`, true},
	} {
		if got := drilldownAnswerEmpty(tc.endpoint, []byte(tc.body)); got != tc.empty {
			t.Errorf("%s %s: empty %v, want %v", tc.endpoint, tc.body, got, tc.empty)
		}
	}
}

// The identity keeps tenant, query, parameters and window length; it drops
// only the window's position. A tenant override of 0 turns it off.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownAnswer_IdentityKeepsEverythingButThePosition(t *testing.T) {
	p, _ := newDrilldownProxy(t, http.NotFoundHandler(), drilldownProxyOptions{staleness: 5 * time.Minute, budget: time.Second})
	p.tenantLimits = map[string]map[string]any{"off": {limitDrilldownMaxStaleness: "0"}}
	now := time.Now()
	ref := func(tenant string, end time.Time, span time.Duration, q url.Values, drilldown bool) drilldownLastAnswerRef {
		v := url.Values{"start": {strconv.FormatInt(end.Add(-span).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
		for k, vals := range q {
			v[k] = vals
		}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/index/volume?"+v.Encode(), nil)
		if drilldown {
			req.Header.Set("X-Query-Tags", drilldownQueryTags)
		}
		return p.drilldownLastAnswerFor(req, "volume", tenant)
	}
	base := ref("1", now, 3*time.Hour, url.Values{"query": {`{a="b"}`}, "limit": {"10"}}, true)
	if !base.ok {
		t.Fatal("no reference for a Drilldown request")
	}
	if moved := ref("1", now.Add(-time.Minute), 3*time.Hour, url.Values{"query": {`{a="b"}`}, "limit": {"10"}}, true); moved.key != base.key {
		t.Fatalf("a moved window changed the identity: %q vs %q", moved.key, base.key)
	}
	for name, other := range map[string]drilldownLastAnswerRef{
		"tenant": ref("2", now, 3*time.Hour, url.Values{"query": {`{a="b"}`}, "limit": {"10"}}, true),
		"length": ref("1", now, time.Hour, url.Values{"query": {`{a="b"}`}, "limit": {"10"}}, true),
		"query":  ref("1", now, 3*time.Hour, url.Values{"query": {`{a="c"}`}, "limit": {"10"}}, true),
		"limit":  ref("1", now, 3*time.Hour, url.Values{"query": {`{a="b"}`}, "limit": {"20"}}, true),
	} {
		if other.key == base.key {
			t.Errorf("%s does not change the identity", name)
		}
	}
	for name, off := range map[string]drilldownLastAnswerRef{
		"other client":    ref("1", now, 3*time.Hour, nil, false),
		"tenant off":      ref("off", now, 3*time.Hour, nil, true),
		"multi-tenant":    ref("1|2", now, 3*time.Hour, nil, true),
		"historic window": ref("1", now.Add(-time.Hour), 3*time.Hour, nil, true),
	} {
		if off.ok {
			t.Errorf("%s got a last-answer reference", name)
		}
	}
}

// Two callers of one tenant with different forwarded credentials never share
// a last answer: the auth scope is part of the view.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownAnswer_AuthScopesNeverShareALastAnswer(t *testing.T) {
	vl := &edgeVL{base: []string{"app", "pod"}}
	_, mux := newDrilldownProxy(t, vl, drilldownProxyOptions{staleness: 5 * time.Minute, budget: 20 * time.Millisecond, forwardHeaders: []string{"Authorization"}})
	now := time.Now()
	send := func(auth string, end time.Time) *httptest.ResponseRecorder {
		q := url.Values{"start": {strconv.FormatInt(end.Add(-3*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels?"+q.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", "1")
		req.Header.Set("X-Query-Tags", drilldownQueryTags)
		req.Header.Set("Authorization", auth)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec
	}
	if rec := send("Bearer alice", now.Add(-4*time.Minute)); rec.Code != http.StatusOK {
		t.Fatalf("alice's first answer %d", rec.Code)
	}
	vl.close()
	t.Cleanup(vl.open)
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() { done <- send("Bearer bob", now) }()
	select {
	case rec := <-done:
		t.Fatalf("bob answered (%d, stale %q) from alice's last answer while VictoriaLogs held every read", rec.Code, rec.Header().Get(staleResponseHeader))
	case <-time.After(200 * time.Millisecond):
	}
	vl.open()
	if rec := <-done; rec.Code != http.StatusOK || rec.Header().Get(staleResponseHeader) != "" {
		t.Fatalf("bob's answer %d stale %q, want exact", rec.Code, rec.Header().Get(staleResponseHeader))
	}
	vl.close()
	if rec := within(t, 5*time.Second, func() *httptest.ResponseRecorder { return send("Bearer alice", now) }); rec.Header().Get(staleResponseHeader) == "" {
		t.Fatal("alice's moved window did not answer from her own last answer")
	}
}

// A detached Drilldown read gets the request's backend timeout, never the
// shorter label background timeout that cut slow listings before they stored
// an answer.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownAnswer_DetachedReadKeepsTheBackendTimeout(t *testing.T) {
	p, _ := newDrilldownProxy(t, http.NotFoundHandler(), drilldownProxyOptions{staleness: 5 * time.Minute, budget: time.Second})
	if got, short := p.drilldownReadTimeout(), p.labelBackgroundTimeout(); got < p.backendTimeout() || got <= short {
		t.Fatalf("detached read timeout %s, want the backend timeout %s (label background timeout %s)", got, p.backendTimeout(), short)
	}
}

// A last answer is never replaced by a poorer one: an exact answer that lists
// fewer detected labels (a narrower read) leaves the richer last answer in
// place, so a stale answer never lists less than an exact one did. A richer or
// different answer replaces it, and so does any answer after a delete request.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownAnswer_LastAnswerNeverReplacedByAPoorerOne(t *testing.T) {
	p, _ := newDrilldownProxy(t, http.NotFoundHandler(), drilldownProxyOptions{staleness: 5 * time.Minute, budget: 50 * time.Millisecond})
	body := func(labels ...string) []byte {
		var items []string
		for _, l := range labels {
			items = append(items, `{"label":"`+l+`","cardinality":1}`)
		}
		return []byte(`{"status":"success","detectedLabels":[` + strings.Join(items, ",") + `]}`)
	}
	now := time.Now()
	q := url.Values{"query": {`{service_name="svc-01"}`}, "start": {strconv.FormatInt(now.Add(-3*time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/detected_labels?"+q.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "1")
	req.Header.Set("X-Query-Tags", drilldownQueryTags)
	ref := p.drilldownLastAnswerFor(req, "detected_labels", "1")
	if !ref.ok {
		t.Fatal("no last-answer reference for a Drilldown request")
	}
	last := func() string {
		t.Helper()
		got, ok := p.usableDrilldownLastAnswer(context.Background(), ref)
		if !ok {
			t.Fatal("no usable last answer")
		}
		items, _ := drilldownAnswerItems("detected_labels", got.body)
		return strings.Join(items, ",")
	}
	rich := []string{"cluster", "level", "namespace", "pod", "service_name"}
	p.storeDrilldownLastAnswer(ref, time.Now(), body(rich...))
	p.storeDrilldownLastAnswer(ref, time.Now(), body("level", "service_name"))
	if got := last(); got != strings.Join(rich, ",") {
		t.Fatalf("a poorer answer replaced the last answer: %s", got)
	}
	p.storeDrilldownLastAnswer(ref, time.Now(), body("level", "service_name", "zone"))
	if got := last(); got != "level,service_name,zone" {
		t.Fatalf("a different answer did not replace the last answer: %s", got)
	}
	p.storeDrilldownLastAnswer(ref, time.Now(), body(append(rich, "zone")...))
	p.noteDrilldownDelete("1")
	time.Sleep(time.Millisecond)
	p.storeDrilldownLastAnswer(ref, time.Now(), body("service_name"))
	if got := last(); got != "service_name" {
		t.Fatalf("an answer after a delete request did not replace the last answer: %s", got)
	}
	for _, tc := range []struct {
		endpoint  string
		body, old string
		poorer    bool
	}{
		{"labels", `{"status":"success","data":["app"]}`, `{"status":"success","data":["app","pod"]}`, true},
		{"labels", `{"status":"success","data":["app","pod"]}`, `{"status":"success","data":["app","pod"]}`, false},
		{"label_values", `{"status":"success","data":["b"]}`, `{"status":"success","data":["a","c"]}`, false},
		{"detected_fields", `{"fields":[{"label":"msg"}]}`, `{"fields":[{"label":"msg"},{"label":"user"}]}`, true},
		{"volume", `{"data":{"result":[]}}`, `{"data":{"result":[{}]}}`, false},
	} {
		if got := drilldownAnswerPoorer(tc.endpoint, []byte(tc.body), []byte(tc.old)); got != tc.poorer {
			t.Errorf("%s %s vs %s: poorer %v, want %v", tc.endpoint, tc.body, tc.old, got, tc.poorer)
		}
	}
}
