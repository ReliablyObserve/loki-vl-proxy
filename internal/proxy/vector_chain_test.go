package proxy

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The handlers read a vector chain from the query's plan (lower.VectorChainOf) and its levels and operand from the
// query's tree: the range aggregation under a range `by`, the innermost level with it in a nest. Not with
// -query-plan-lowering off, nor with Loki's structured-metadata series.
//
// conformance: semantics/nested-aggregation-outer-by-native-routes, semantics/aggregation-over-range-by-not-applied
func TestVectorChainOfReadsThePlanAndTheTree(t *testing.T) {
	p := &Proxy{queryPlanLowering: true}
	ctx := context.Background()
	for _, c := range []struct {
		query, operand string
		levels         []string // innermost first
	}{
		{`max(sum without (pod) (max_over_time({app="a"} | logfmt amount | unwrap amount [5m])))`,
			`sum without (pod) (max_over_time({app="a"} | logfmt amount | unwrap amount[5m]))`, []string{"max"}},
		{`MIN BY (ns) (AVG_OVER_TIME({app="a"} | LOGFMT | UNWRAP amount [5m]) BY (ns, pod))`,
			`avg_over_time({app="a"} | logfmt | unwrap amount[5m]) by (ns, pod)`, []string{"min"}},
		{`avg(sum by (app) (min(first_over_time({app="a"} | json | unwrap n [5m]) by (app, pod))))`,
			`first_over_time({app="a"} | json | unwrap n[5m]) by (app, pod)`, []string{"min", "sum", "avg"}},
	} {
		chain, ok := p.vectorChainOf(ctx, c.query)
		if !ok {
			t.Fatalf("%s: not a chain", c.query)
		}
		if got := chain.operand.String(); got != c.operand {
			t.Errorf("%s: operand %q, want %q", c.query, got, c.operand)
		}
		var ops []string
		for _, agg := range chain.levels {
			ops = append(ops, string(agg.Op))
		}
		if strings.Join(ops, ",") != strings.Join(c.levels, ",") {
			t.Errorf("%s: levels %v, want %v", c.query, ops, c.levels)
		}
	}
	chainQuery := `max(first_over_time({app="a"} | logfmt | unwrap n [5m]) by (pod))`
	for _, q := range []string{
		`max(first_over_time({app="a"} | unwrap n [5m]) by (pod))`,                      // no parser
		`stddev by (pod) (last_over_time({app="a"} | logfmt | unwrap n [5m]))`,          // a deviation
		`max(sum without (pod) (rate({app="a"} | logfmt amount | unwrap amount [5m])))`, // a rate
		`max(first_over_time({app="a"} | logfmt | unwrap n [5m]))`,                      // one level, no range by
		`max(first_over_time({app="a"} | logfmt | unwrap n [5m]) by (pod)) / 2`,         // a binary root
		`sum(count_over_time({app="a"} | logfmt [5m]))`,                                 // no unwrap
		`max(first_over_time({app="a"} | logfmt | unwrap n [5m]) by (pod)`,              // does not parse
	} {
		if _, ok := p.vectorChainOf(ctx, q); ok {
			t.Errorf("%s: read as a chain", q)
		}
	}
	if _, ok := (&Proxy{}).vectorChainOf(ctx, chainQuery); ok {
		t.Error("a chain with -query-plan-lowering off")
	}
	metadata := context.WithValue(ctx, metadataSeriesKey{}, &metadataSeriesMemo{})
	if _, ok := p.vectorChainOf(metadata, chainQuery); ok {
		t.Error("a chain with the structured-metadata series identity")
	}
}

// The shadows hold a chain's lowering to the operand's operators, translated alone, under one SeriesAgg per level.
//
// conformance: architecture-syntax-package-layering
func TestPostAggregationPhysicalReadsAVectorChain(t *testing.T) {
	const operand = `sum without (pod) (max_over_time({app="a"} | logfmt amount | unwrap amount[5m]))`
	query := `avg by (ns) (max(` + operand + `))`
	var asked []string
	translate := func(q string) (string, error) {
		asked = append(asked, q)
		return translator.TranslateLogQL(q)
	}
	op, text, routed, err := PostAggregationPhysical(query, translate)
	if err != nil || !routed {
		t.Fatalf("routed %v, %v", routed, err)
	}
	if len(asked) != 1 || asked[0] != operand {
		t.Fatalf("translated %q, want the operand alone", asked)
	}
	in, err := translator.DecodePhysical(text)
	if err != nil {
		t.Fatal(err)
	}
	want := physical.SeriesAgg{Op: "avg", By: &physical.Grouping{Labels: []string{"ns"}}, In: physical.SeriesAgg{Op: "max", In: in}}
	if !physical.Equal(op, want) {
		t.Fatalf("got %#v, want %#v", op, want)
	}
	boom := errors.New("boom")
	if _, _, routed, err := PostAggregationPhysical(query, func(string) (string, error) { return "", boom }); !routed || !errors.Is(err, boom) {
		t.Fatalf("a failed translation: routed %v, %v", routed, err)
	}
}

// A chain's answer is held to Loki's series limit (the operand's own answer is a fold's, bounded by the folded-groups
// ceiling), and an operand that fails answers through the error layer as its handler wrote it, on both endpoints.
//
// conformance: semantics/nested-aggregation-outer-by-native-routes, limits/series-limit-error
func TestServeVectorChainHoldsTheSeriesLimitAndReplaysErrors(t *testing.T) {
	const query = `sum by (ns) (sum without (pod) (max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m])))`
	rows, end := extractionListFixture()
	for _, mode := range extractionListModes {
		t.Run(mode.name, func(t *testing.T) {
			// two ns groups over a limit of one; the operand's four series pass it
			if got := withoutScopeAnswer(t, rows, query, mode.step == "", 1); got != "400 series limit (1)" {
				t.Errorf("limit 1: %.160s, want the series limit error", got)
			}
			if got := withoutScopeAnswer(t, rows, query, mode.step == "", 2); strings.HasPrefix(got, "400") {
				t.Errorf("limit 2: %.160s, want the answer", got)
			}
			// a backend whose queries fail: the chain answers what its operand's handler answers alone
			failed := func(q string) (int, string) {
				emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.52.0"}
				inner := emu.Handler()
				backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if strings.HasPrefix(r.URL.Path, "/select/logsql/") && !strings.HasSuffix(r.URL.Path, "field_names") {
						http.Error(w, "storage node unavailable", http.StatusServiceUnavailable)
						return
					}
					inner.ServeHTTP(w, r)
				}))
				defer backend.Close()
				p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error", BackendMinVersion: "v1.40.0", BackendVersionCheckTimeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = p.Shutdown(context.Background()) }()
				if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
					t.Fatal(err)
				}
				params := url.Values{"query": {q}}
				if mode.step == "" {
					params.Set("time", strconv.FormatInt(end/1e9, 10))
				} else {
					params.Set("start", strconv.FormatInt(end/1e9-900, 10))
					params.Set("end", strconv.FormatInt(end/1e9, 10))
					params.Set("step", mode.step)
				}
				res := doCompatProxyRequest(p, mode.target+params.Encode(), map[string]string{"X-Scope-OrgID": "0"})
				return res.Code, res.Body.String()
			}
			code, body := failed(query)
			operandCode, operandBody := failed(`sum without (pod) (max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`)
			if code != http.StatusInternalServerError || code != operandCode || body != operandBody || strings.Contains(body, "storage node") {
				t.Fatalf("a failed operand: %d %q, the operand alone %d %q", code, body, operandCode, operandBody)
			}
		})
	}
}

// A range whose operand answer passes the manual metric response limit is evaluated again on halves of its steps,
// each folded, and the merged answer is the fold of the whole range; any other failure is returned as written.
//
// conformance: semantics/nested-aggregation-outer-by-native-routes
func TestFoldedAggregationResponseSplitsAnOversizedRange(t *testing.T) {
	p := newTestProxy(t, "http://127.0.0.1:1")
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=q&start=0&end=240&step=60", nil)
	if err := r.ParseForm(); err != nil {
		t.Fatal(err)
	}
	var windows []string
	evaluate := func(r *http.Request) *bufferedResponseWriter {
		start, end := r.FormValue("start"), r.FormValue("end")
		windows = append(windows, start+"-"+end)
		if start == "0" && end == "240" {
			return &bufferedResponseWriter{code: http.StatusInternalServerError, failure: newManualMetricResponseTooLarge(1)}
		}
		s, _ := strconv.ParseInt(start, 10, 64)
		e, _ := strconv.ParseInt(end, 10, 64)
		var values []string
		for ts := s / 1e9; ts <= e/1e9; ts += 60 {
			values = append(values, `[`+strconv.FormatInt(ts, 10)+`,"1"]`)
		}
		body := `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"pod":"a"},"values":[` + strings.Join(values, ",") + `]},{"metric":{"pod":"b"},"values":[` + strings.Join(values, ",") + `]}]}}`
		return &bufferedResponseWriter{code: http.StatusOK, body: []byte(body)}
	}
	sum, ok := vectorChainOfQuery(`sum(max(first_over_time({app="a"} | logfmt | unwrap n [5m]) by (pod)))`)
	if !ok {
		t.Fatal("not a chain")
	}
	fold := func(body []byte) []byte { return foldVectorChain(body, sum.levels) }
	buf := p.foldedAggregationResponse(r, evaluate, fold, "matrix", 0)
	if buf.code != 0 && buf.code != http.StatusOK {
		t.Fatalf("%d %s", buf.code, buf.body)
	}
	if strings.Join(windows, " ") == "0-240" || len(windows) < 3 {
		t.Fatalf("evaluated %v, want the range and its halves", windows)
	}
	if !strings.Contains(string(buf.body), `"metric":{}`) || strings.Contains(string(buf.body), `"pod"`) {
		t.Fatalf("merged answer %s, want one folded series", buf.body)
	}
	// any other failure, or an instant query, is returned as written
	other := func(*http.Request) *bufferedResponseWriter {
		return &bufferedResponseWriter{code: http.StatusBadRequest, body: []byte("bad")}
	}
	if got := p.foldedAggregationResponse(r, other, fold, "matrix", 0); got.code != http.StatusBadRequest {
		t.Fatalf("a 400 answered %d", got.code)
	}
	tooLarge := func(*http.Request) *bufferedResponseWriter {
		return &bufferedResponseWriter{code: http.StatusInternalServerError, failure: newManualMetricResponseTooLarge(1)}
	}
	if got := p.foldedAggregationResponse(r, tooLarge, fold, "vector", 0); got.code != http.StatusInternalServerError {
		t.Fatalf("an instant answered %d", got.code)
	}
	// a half that fails answers its failure; merged halves past the series limit answer the limit error
	leftFails := func(r *http.Request) *bufferedResponseWriter {
		if r.FormValue("start") == "0" && r.FormValue("end") != "240" {
			return &bufferedResponseWriter{code: http.StatusBadRequest, body: []byte("left")}
		}
		return evaluate(r)
	}
	if got := p.foldedAggregationResponse(r, leftFails, fold, "matrix", 0); got.code != http.StatusBadRequest || string(got.body) != "left" {
		t.Fatalf("a failed half answered %d %s", got.code, got.body)
	}
	limited := newTestProxy(t, "http://127.0.0.1:1")
	limited.maxStatsQuerySeries = 1
	keep := func(body []byte) []byte { return body }
	if got := limited.foldedAggregationResponse(r, evaluate, keep, "matrix", 0); got.code != http.StatusBadRequest || !strings.Contains(string(got.body), "series") {
		t.Fatalf("two merged series over a limit of one answered %d %s", got.code, got.body)
	}
}

// The `without ()` rewrite reads a root sum, avg, min or max `without ()` as its operand, except over the lines of a
// json or logfmt parser of every key, whose series its answer at the root does not read on every request kind.
//
// conformance: semantics/without-empty-grouping-range-collapses
func TestEmptyWithoutRootKeepsEveryKeyLogRanges(t *testing.T) {
	for _, c := range []struct{ query, want string }{
		{`sum without () (count_over_time({app="a"}[5m]))`, `count_over_time({app="a"}[5m])`},
		{`max without () (max_over_time({app="a"} | logfmt | unwrap n [5m]))`, `max_over_time({app="a"} | logfmt | unwrap n [5m])`},
		{`sum without () (count_over_time({app="a"} | logfmt route [5m]))`, `count_over_time({app="a"} | logfmt route [5m])`},
		{`sum without () (count_over_time({app="a"} | unpack [5m]))`, `count_over_time({app="a"} | unpack [5m])`},
		{`max without () (rate({app="a"} | logfmt [5m]))`, ""},
		{`sum without () (count_over_time({app="a"} | json [5m]))`, ""},
		{`sum without (pod) (count_over_time({app="a"}[5m]))`, ""},
		{`max(1 + 1) without ()`, ""},
		{`sum without () (rate({app="a"}[5m]) / 2)`, ""},
		{`sum without () (sum by (app) (rate({app="a"}[5m])))`, `sum by (app) (rate({app="a"}[5m]))`},
	} {
		got, ok := emptyWithoutRootOperand(c.query)
		if !ok {
			got = ""
		}
		if got != c.want {
			t.Errorf("%s: %q, want %q", c.query, got, c.want)
		}
	}
}

// An exact repeat of a vector chain on query_range at a settled window reads nothing from VictoriaLogs (the chain's
// answer is cached), for a range by and for a nest. An instant repeat sends what the first request sent, as these
// queries do on the routes that answered them before the chain route (1 request for the range by, 3 for the nest).
// The route's work is counted as operation="vector_chain" in loki_vl_proxy_internal_operation_total.
//
// conformance: semantics/aggregation-over-range-by-not-applied, semantics/nested-aggregation-outer-by-native-routes
func TestVectorChainExactRepeatReadsNoBackend(t *testing.T) {
	rows, fixtureEnd := extractionListFixture()
	end := time.Now().Add(-2 * time.Hour).Truncate(time.Minute).UnixNano()
	for i := range rows {
		rows[i].TS += end - fixtureEnd
	}
	for _, query := range []string{
		`max(max_over_time({app="uw"} | logfmt amount | unwrap amount [5m]) by (pod))`,
		`sum by (ns) (sum without (pod) (max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m])))`,
	} {
		for _, mode := range extractionListModes[1:] {
			t.Run(mode.name+"/"+query[:12], func(t *testing.T) {
				emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.52.0"}
				inner := emu.Handler()
				calls := 0
				backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if strings.HasPrefix(r.URL.Path, "/select/logsql/") {
						calls++
					}
					inner.ServeHTTP(w, r)
				}))
				defer backend.Close()
				p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error", BackendMinVersion: "v1.40.0", BackendVersionCheckTimeout: time.Second})
				if err != nil {
					t.Fatal(err)
				}
				defer func() { _ = p.Shutdown(context.Background()) }()
				if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
					t.Fatal(err)
				}
				params := url.Values{"query": {query}, "start": {strconv.FormatInt(end/1e9-900, 10)},
					"end": {strconv.FormatInt(end/1e9, 10)}, "step": {mode.step}}
				var bodies [2]string
				var counts [2]int
				for i := range bodies {
					before := calls
					res := doCompatProxyRequest(p, mode.target+params.Encode(), map[string]string{"X-Scope-OrgID": "0"})
					if res.Code != http.StatusOK {
						t.Fatalf("%d %.200s", res.Code, res.Body.String())
					}
					bodies[i], counts[i] = res.Body.String(), calls-before
				}
				if counts[0] == 0 || counts[1] != 0 || bodies[0] != bodies[1] {
					t.Fatalf("first %d calls, repeat %d calls (want 0), same answer %v", counts[0], counts[1], bodies[0] == bodies[1])
				}
				// the route's work is counted once: the repeat is the cache's
				w := httptest.NewRecorder()
				p.metrics.Handler(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
				if !strings.Contains(w.Body.String(), `loki_vl_proxy_internal_operation_total{operation="vector_chain",outcome="folded"} 1`) {
					t.Fatal("the chain route's work is not counted once")
				}
			})
		}
	}
}

// The operand of a vector chain counts, in an avg_over_time grouped by labels of its own, the lines without the
// unwrapped label (lower Profile LabellessAvg), as the Loki server answers the chain; the same range aggregation at
// the root keeps its text, and the translation of one is never served for the other, in either order.
//
// conformance: semantics/aggregation-over-range-by-not-applied
func TestVectorChainOperandCountsLabellessLines(t *testing.T) {
	const (
		chain   = `min by (namespace) (avg_over_time({app="p"} | logfmt | unwrap amount [5m]) by (namespace, app))`
		operand = `avg_over_time({app="p"} | logfmt | unwrap amount [5m]) by (namespace, app)`
		zero    = `format "0" as amount keep_original_fields`
	)
	for _, run := range []struct {
		order []string
		cache int
	}{{[]string{chain, operand}, 0}, {[]string{operand, chain}, 0}, {[]string{chain, operand}, 64 << 20}, {[]string{operand, chain}, 64 << 20}} {
		order := run.order
		var seen []string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			if q := r.Form.Get("query"); strings.Contains(q, "| stats") {
				seen = append(seen, q)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
		}))
		// With the caches on too: a cached answer of one is never served for the other.
		p := newOversizedReplyProxy(t, srv.URL, run.cache, run.cache)
		p.storeBackendVersion("v1.54.0", "v1.54.0")
		end := time.Now().Add(-time.Hour).Truncate(time.Minute)
		for _, q := range order {
			seen = nil
			target := "/loki/api/v1/query_range?" + url.Values{"query": {q}, "start": {strconv.FormatInt(end.Add(-time.Hour).Unix(), 10)},
				"end": {strconv.FormatInt(end.Unix(), 10)}, "step": {"60"}}.Encode()
			rec := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "0"})
			if rec.Code != http.StatusOK || len(seen) == 0 {
				t.Fatalf("%s: status %d, %d stats requests: %.300s", q, rec.Code, len(seen), rec.Body)
			}
			for _, s := range seen {
				if got, want := strings.Contains(s, zero), q == chain; got != want {
					t.Errorf("%s (after %s): the stats request counts the lines without amount %v, want %v:\n%s", q, order[0], got, want, s)
				}
			}
		}
		srv.Close()
	}
}
