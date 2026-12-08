package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus/plancorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Loki's answers for constant queries (semantics/constant-query-from-plan), recorded with Loki's engine
// (test/oracle/loki engine; LVP_RUN_ORACLES=1 records them again): every plan-corpus row that is a constant query
// (lower.Constant) and the edges below, as an instant query, a range query on the step grid and one off it, with
// the proxy aligning range requests to the step (its default, as Loki's engine does) and without.

const constantQueryAnswers = "constant_queries"

// constantQueryEdges are the constant queries the corpus may not hold: every operator family, the set operators, the
// bool modifier and its absence, vector matching between constants, label_replace calls at the root, precedence, the
// edge values and a comparison that keeps nothing.
var constantQueryEdges = []string{
	`1`, `-1`, `(1)`, `((vector(2)))`, `1e3`, `.5`, `00`,
	`vector(1)`,
	`1 + 2 * 3`, `2 ^ 0.5`, `2 ^ -1`, `5 % 3`, `vector(-5) % 3`, `0 * -1`, `vector(0) * -1`,
	`-1 / 0`, `0 / 0`, `1 % 0`, `vector(0) / 0`, `vector(5) % 0`, `2 ^ 1000 * 2 ^ 1000`,
	`1 > 2`, `1 != 1`, `1 == bool 1`, `1 < bool 2`, `1 > bool 0 > bool 0`, `2.5 <= on (a) group_left () -1`,
	`vector(1) > 2`, `vector(3) > 2`, `vector(1) != 1`, `vector(2) < 3`, `2 < vector(3)`, `3 > bool vector(2)`,
	`vector(1) > bool 0`, `vector(1) == bool vector(1)`, `vector(1) == vector(2)`, `vector(1) == vector(1)`,
	`vector(1) / vector(0) > bool 0`, `vector(1) >= bool vector(1) * 0`, `1 + vector(1) * 2 > bool 2`,
	`vector(1) + vector(2)`, `2 * vector(3)`, `-1 * on (a) group_left 1 + 2`,
	`(vector(2) ^ vector(3)) ^ vector(2)`, `vector(2) ^ (vector(3) ^ vector(2))`,
	`vector(8) - vector(3) - vector(2)`, `vector(1) + vector(2) * vector(3)`,
	`vector(1) + ignoring(a) vector(2)`, `vector(1) + on() group_right vector(2)`, `vector(1) - on(a) vector(1)`,
	`vector(1) + on(app) group_left(zone) vector(2) * vector(3)`,
	`vector(1) and vector(2)`, `vector(1) or vector(2)`, `vector(1) unless vector(2)`,
	`vector(1) > 2 or vector(5)`, `vector(1) > 2 unless vector(1)`, `vector(2) > 1 and vector(0) > 1`,
	`vector(1) or vector(2) > bool vector(3)`,
	`label_replace(vector(1), "a", "$1", "b", "(.*)")`, `label_replace(vector(1), "a", "x", "", "")`,
	`label_replace(vector(1) + 1, "a", "x", "", "")`, `label_replace(vector(3) > 2, "a", "x", "", "")`,
	`label_replace(vector(1) > 2, "a", "x", "", "")`, `label_replace(vector(1), "dst", "a-$1-b", "src", "(.*)")`,
	`label_replace(label_replace(vector(1), "a", "x", "", ""), "b", "$1", "a", "(.*)")`,
	strings.Repeat(`label_replace(`, 20) + `vector(1)` + strings.Repeat(`, "a", "x", "", "")`, 20),
	`LABEL_REPLACE(vector(1), "a", "{x}", "", "")`, `VECTOR(1) + 1`,
}

// constantQueryControls are data-free queries next to the class that are not constant queries here: a label_replace
// call inside a binary operation, label_replace over a number, a set operator next to a number and a vector(n) the parser refuses. They keep main's route, and are held to Loki too.
var constantQueryControls = []string{
	`label_replace(vector(1), "a", "x", "", "") + vector(1)`,
	`label_replace(vector(1), "a", "x", "", "") + on() vector(1)`,
	`label_replace(1.5, "d", "x", "a", "(?P<n>x)")`,
	`vector(1) or 1`,
	`vector(-1)`, `vector(1e400)`,
}

// constantQueryKnown are the control runs that differ from Loki, by query: the request kinds, with the registry case
// that holds them open. A listed run that matches fails too, so the list only shrinks.
var constantQueryKnown = map[string]constantKnownRuns{
	`label_replace(1.5, "d", "x", "a", "(?P<n>x)")`: {id: "semantics/label-replace-over-number", runs: []string{"instant", "range", "range-off-grid", "range-off-grid-unaligned"}},
	// A join of two vectors is moved to the step grid whatever -align-queries-with-step says.
	`label_replace(vector(1), "a", "x", "", "") + on() vector(1)`: {id: "semantics/binary-step-grid", runs: []string{"range-off-grid-unaligned"}},
}

// constantKnownRuns is a registry case and the request kinds it holds open.
type constantKnownRuns struct {
	id   string
	runs []string
}

// constantQueryRows are the constant queries of the differential: the corpus's, then the edges.
func constantQueryRows(t testing.TB) []string {
	t.Helper()
	qs, err := plancorpus.Queries(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	var out []string
	for _, q := range append(qs, constantQueryEdges...) {
		if seen[q] {
			continue
		}
		if p := resolvedPlan(strings.TrimSpace(q)); p != nil && lower.Constant(p.Root) {
			seen[q] = true
			out = append(out, q)
		}
	}
	return out
}

// constantQueryRequest is one request of the differential.
type constantQueryRequest struct {
	kind    string
	instant bool
	aligned bool
	form    url.Values
}

func constantQueryRequests(q string) []constantQueryRequest {
	rangeForm := func(start, step string) url.Values {
		return url.Values{"query": {q}, "start": {start}, "end": {"1700000100"}, "step": {step}}
	}
	out := []constantQueryRequest{
		{kind: "instant", instant: true, aligned: true, form: url.Values{"query": {q}, "time": {"1700000100"}}},
		{kind: "range", aligned: true, form: rangeForm("1700000000", "30")},
		{kind: "range-off-grid", aligned: true, form: rangeForm("1700000007", "30")},
		{kind: "range-off-grid-unaligned", form: rangeForm("1700000007", "30")},
	}
	if q == `vector(1)` {
		// Malformed ranges are Loki's 400 before any evaluation.
		out = append(out,
			constantQueryRequest{kind: "range-end-before-start", aligned: true, form: rangeForm("1700000200", "30")},
			constantQueryRequest{kind: "range-zero-step", aligned: true, form: rangeForm("1700000000", "0")},
		)
	}
	return out
}

func constantQueryDataSet(rows []string) oraclerun.EngineDataSet {
	rows = append(append([]string(nil), rows...), constantQueryControls...)
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{{
		Labels: map[string]string{"app": "x"}, Entries: []oraclerun.EngineEntry{{TS: 1700000000 * 1e9, Line: "x"}},
	}}}
	for _, q := range rows {
		for _, r := range constantQueryRequests(q) {
			// Keyed by the query, so the recording holds when the corpus or a list here changes.
			set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: r.kind + "/" + q, Instant: r.instant, Unaligned: !r.aligned, Form: r.form.Encode()})
		}
	}
	return set
}

// constantQueryServe answers one request through the proxy's handlers and counts the VictoriaLogs requests it sent.
func constantQueryServe(t *testing.T, aligned bool, r constantQueryRequest) (*httptest.ResponseRecorder, int64) {
	t.Helper()
	var calls atomic.Int64
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer vl.Close()
	p, err := New(Config{BackendURL: vl.URL, Cache: cache.New(time.Minute, 100), LogLevel: "error", AlignQueriesWithStep: aligned})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	path := "/loki/api/v1/query_range"
	if r.instant {
		path = "/loki/api/v1/query"
	}
	req := httptest.NewRequest(http.MethodGet, path+"?"+r.form.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "0")
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec, calls.Load()
}

// TestConstantQueriesMatchLoki holds the proxy's answer to every constant query to Loki's: the status, the result
// type, every series' labels and every point, time and value text. A scalar instant answer is stamped in integer
// milliseconds where Loki's engine writes seconds (semantics/scalar-sample-time-units: Loki's frontend prints the
// millisecond count). No request reaches VictoriaLogs.
//
// conformance: semantics/constant-query-from-plan, semantics/scalar-sample-time-units, semantics/binary-division-by-zero-nan, semantics/label-replace-over-number, semantics/binary-step-grid
func TestConstantQueriesMatchLoki(t *testing.T) {
	rows := constantQueryRows(t)
	if len(rows) < len(constantQueryEdges) {
		t.Fatalf("%d constant queries, fewer than the %d edges", len(rows), len(constantQueryEdges))
	}
	set := constantQueryDataSet(rows)
	checkConstantQueries(t, rows, lokiEngineAnswers(t, constantQueryAnswers, []oraclerun.EngineDataSet{set}))
}

// checkConstantQueries holds the proxy's answers to the rows and the controls to Loki's, by request ID.
func checkConstantQueries(t *testing.T, rows []string, loki map[string]lokiEngineAnswer) {
	t.Helper()
	runs, ok200, corpus, open := 0, 0, 0, 0
	for i, q := range append(append([]string(nil), rows...), constantQueryControls...) {
		control := i >= len(rows)
		if !control && !slices.Contains(constantQueryEdges, q) {
			corpus++
		}
		for _, r := range constantQueryRequests(q) {
			want := loki[r.kind+"/"+q]
			rec, calls := constantQueryServe(t, r.aligned, r)
			runs++
			if calls != 0 && !control {
				t.Errorf("%s %s: %d VictoriaLogs requests, want none", r.kind, q, calls)
			}
			diff := ""
			switch {
			case rec.Code != want.Status:
				diff = fmt.Sprintf("status %d (%.200s), Loki %d (%.200s)", rec.Code, rec.Body.String(), want.Status, want.Error)
			case want.Status == http.StatusOK:
				ok200++
				if msg := constantAnswerDiff(want.Body, rec.Body.Bytes()); msg != "" {
					diff = fmt.Sprintf("%s\n proxy %.400s\n  Loki %.400s", msg, rec.Body.String(), want.Body)
				}
			}
			known := constantQueryKnown[q]
			switch listed := slices.Contains(known.runs, r.kind); {
			case listed && diff == "":
				t.Errorf("%s %s matches Loki: remove it from constantQueryKnown (%s)", r.kind, q, known.id)
			case listed:
				open++
			case diff != "":
				t.Errorf("%s %s: %s", r.kind, q, diff)
			}
		}
	}
	listed := 0
	for _, k := range constantQueryKnown {
		listed += len(k.runs)
	}
	if open != listed {
		t.Errorf("%d runs listed in constantQueryKnown were open, %d are listed", open, listed)
	}
	t.Logf("constant queries against Loki: %d queries (%d from the corpus) and %d controls, %d runs, %d answered 200, %d open", len(rows), corpus, len(constantQueryControls), runs, ok200, open)
	if corpus == 0 {
		t.Error("no corpus row is a constant query")
	}
}

// constantAnswerDiff compares a proxy answer with Loki's engine answer: "" when they are the same.
func constantAnswerDiff(lokiBody, proxyBody []byte) string {
	want, err := decodeLokiSeries(lokiBody)
	if err != nil {
		return "Loki's answer: " + err.Error()
	}
	got, err := decodeLokiSeries(proxyBody)
	if err != nil {
		return "the proxy's answer: " + err.Error()
	}
	if got.ResultType != want.ResultType {
		return fmt.Sprintf("result type %s, Loki %s", got.ResultType, want.ResultType)
	}
	if want.Scalar != nil {
		wantTime, _ := want.Scalar[0].(float64)
		gotTime, _ := got.Scalar[0].(float64)
		if gotTime != wantTime*1000 || got.Scalar[1] != want.Scalar[1] {
			return fmt.Sprintf("scalar %v, Loki %v (seconds; the proxy writes milliseconds)", *got.Scalar, *want.Scalar)
		}
		return ""
	}
	if !reflect.DeepEqual(got.Labels, want.Labels) {
		return fmt.Sprintf("series %v, Loki %v", got.Labels, want.Labels)
	}
	if !reflect.DeepEqual(got.Points, want.Points) {
		return fmt.Sprintf("points %v, Loki %v", got.Points, want.Points)
	}
	return ""
}

// TestConstantQueryMultiTenantOneAnswer: a constant query from a multi-tenant request is answered once, as for one
// tenant, on both endpoints, with no VictoriaLogs request: one series without __tenant_id__. A Loki 3.7.10 with
// multi-tenant queries enabled answers `vector(1)`, `vector(1) + vector(2)`, `1 + 2` and
// `label_replace(vector(1), "a", "x", "", "")` for `X-Scope-OrgID: team-a|team-b` with one series and the labels of
// the single-tenant answer (black-box probe, 2026-12-07).
//
// conformance: semantics/constant-query-from-plan, loki_api_v1_query_range, loki_api_v1_query
func TestConstantQueryMultiTenantOneAnswer(t *testing.T) {
	var calls atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(backend.Close)
	_, _, mux := newTwoTenantProxy(t, backend.URL)
	get := func(org, path string) (int, string) {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.Header.Set("X-Scope-OrgID", org)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		return rec.Code, rec.Body.String()
	}
	for _, q := range []string{`vector(1)`, `vector(1) + vector(2)`, `1 + 2`, `label_replace(vector(1), "a", "x", "", "")`} {
		for _, path := range []string{
			"/loki/api/v1/query?" + url.Values{"query": {q}, "time": {"1704067200"}}.Encode(),
			"/loki/api/v1/query_range?" + url.Values{"query": {q}, "start": {"1704063600"}, "end": {"1704067200"}, "step": {"60"}}.Encode(),
		} {
			// The answers are compared without the query stats, whose execution time differs from request to request.
			wantCode, want := get("tenant-a", path)
			code, got := get("tenant-a|tenant-b", path)
			if wantCode != http.StatusOK || code != wantCode || constantResult(t, got) != constantResult(t, want) || strings.Contains(got, "__tenant_id__") {
				t.Errorf("%s: multi-tenant %d %s\n one tenant %d %s", path, code, got, wantCode, want)
			}
		}
	}
	if n := calls.Load(); n != 0 {
		t.Errorf("%d VictoriaLogs requests, want none", n)
	}
	// The tenant checks run before the handler: a header naming a tenant the proxy does not route is refused for a
	// constant query as for a log metric.
	for _, org := range []string{"tenant-a|tenant-unknown", "tenant-unknown"} {
		for _, endpoint := range []string{"query", "query_range"} {
			params := func(q string) string {
				v := url.Values{"query": {q}, "time": {"1704067200"}}
				if endpoint == "query_range" {
					v = url.Values{"query": {q}, "start": {"1704063600"}, "end": {"1704067200"}, "step": {"60"}}
				}
				return "/loki/api/v1/" + endpoint + "?" + v.Encode()
			}
			wantCode, want := get(org, params(`count_over_time({app="x"}[1m])`))
			code, got := get(org, params(`vector(1)`))
			if wantCode == http.StatusOK || code != wantCode || got != want {
				t.Errorf("%s %s: constant query %d %.200s, log metric %d %.200s", org, endpoint, code, got, wantCode, want)
			}
		}
	}
}

// constantResult is the result type and result of an answer, as text.
func constantResult(t *testing.T, body string) string {
	t.Helper()
	var resp struct {
		Data struct {
			ResultType string          `json:"resultType"`
			Result     json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(body), &resp); err != nil {
		t.Fatalf("%v: %.200s", err, body)
	}
	return resp.Data.ResultType + " " + string(resp.Data.Result)
}
