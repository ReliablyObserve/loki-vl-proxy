package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// dynamicSeriesHashPipe is the end of the identity pipes of a dynamic identity: the hash, and the unwrapped value read
// again as a number.
const dynamicSeriesHashPipe = "| hash(__lvp_sid) as __lvp_sid | math __lvp_v as __lvp_v"

// A range function over an unwrapped label after a json or logfmt parser with no keep, under sum, max, min or avg, is
// translated by the typed lowering: its stats group by a hash of the stream and each line's parsed labels. With
// -query-plan-lowering=false, and for every other query, the string translator translates it as before.
//
// conformance: semantics/unwrap-per-series-identity-raw-rows, semantics/stdvar-grouped-pooled-variance
func TestDynamicIdentityServedFromPlan(t *testing.T) {
	newProxy := func(disable bool) *Proxy {
		p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(time.Minute, 100), LogLevel: "error", DisableQueryPlanLowering: disable})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		return p
	}
	on, off := newProxy(false), newProxy(true)
	for q, want := range map[string]string{
		`sum(avg_over_time({app="a"} | json | unwrap n [5m]))`:                             dynamicSeriesHashPipe + " | stats by (__lvp_sid) avg(__lvp_v) as __lvp_inner | math __lvp_inner as __lvp_inner | stats sum(__lvp_inner)",
		`sum(min_over_time({app="a"} | json | n > 1 | unwrap n [5m]))`:                     dynamicSeriesHashPipe + " | stats by (__lvp_sid) min(__lvp_v) as __lvp_inner",
		`max by (app) (stdvar_over_time({app="a"} | logfmt | unwrap n [5m]))`:              "| math __lvp_inner*__lvp_inner as __lvp_inner_var | stats by (app) max(__lvp_inner_var)",
		`sum(stddev_over_time({app="a"} | json | __error__="" | unwrap duration_ms [5m]))`: dynamicSeriesHashPipe + " | stats by (__lvp_sid) stddev(__lvp_v) as __lvp_inner",
	} {
		got, err := on.translateQuery(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if !strings.Contains(got, want) || !strings.Contains(got, dynamicSeriesHashPipe) {
			t.Errorf("%s: served %s, want it to hold %s", q, got, want)
		}
		legacy, err := off.translateQuery(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		if strings.Contains(legacy, "__lvp_sid") {
			t.Errorf("%s: with the lowering off, translated %s", q, legacy)
		}
	}
	// Queries the lowering does not serve this way keep the string translator's text.
	prof := loweringProfileWith(translate.WithStreamLabels(on.labelTranslator.ToVL, nil), nil, on.logsqlCapabilities(), false, 0)
	for _, q := range []string{
		``,
		`{app="a"} | json`,
		`sum(rate({app="a"} | json | unwrap n [5m]))`,
		`sum(sum_over_time({app="a"} | json | unwrap n [5m]))`,
		`sum by (app) (quantile_over_time(0.9, {app="a"} | json | unwrap n [5m]))`,
		`sum(rate_counter({app="a"} | json | unwrap n [5m]))`,
		`avg_over_time({app="a"} | json | unwrap n [5m])`,
		`sum(avg_over_time({app="a"} | json | keep app, n | unwrap n [5m]))`,
		`sum(avg_over_time({app="a"} | unwrap n [5m]))`,
		`json unwrap (`,
	} {
		if text, ok := on.lowerDynamicIdentity(context.Background(), q, prof); ok {
			t.Errorf("%q: served from the lowering: %s", q, text)
		}
		if on.dynamicUnwrapIdentity(on.labelTranslator, q) {
			t.Errorf("%q: the handlers read a dynamic identity", q)
		}
	}
}

// The handlers read the identity only where the lowering serves the query, and only with the lowering on. A range
// longer than the step is marked before it is translated: at its root it reads the series hash before the unwrap
// gate (identityAheadKey), except a max of max_over_time or a min of min_over_time, which keeps the stream's series as
// a ranking or a label_replace over the identity does (streamIdentityKey). A binary operation is not marked: each
// operand decides in its own request.
//
// conformance: semantics/unwrap-per-series-identity-raw-rows
func TestDynamicIdentityHandlersReadThePlan(t *testing.T) {
	const q = `sum(avg_over_time({app="a"} | json | unwrap n [5m]))`
	p := newTestProxy(t, "http://127.0.0.1:1")
	prof := loweringProfileWith(translate.WithStreamLabels(p.labelTranslator.ToVL, nil), nil, p.logsqlCapabilities(), false, 0)
	for _, s := range []string{q, `sum(avg_over_time({app="a"} | logfmt | unwrap n [5m]))`, `sum(avg_over_time({app="a"} |unwrap n | json [5m]))`} {
		_, served := p.lowerDynamicIdentity(context.Background(), s, prof)
		if served != p.dynamicUnwrapIdentity(p.labelTranslator, s) {
			t.Errorf("%s: served from the lowering %v, the handlers read the identity %v", s, served, !served)
		}
	}
	for _, tc := range []struct {
		q, step       string
		marked, ahead bool
	}{
		{q, "60", false, true},
		{`sum by (app) (stdvar_over_time({app="a"} | logfmt | unwrap n [2m]))`, "60", false, true},
		{`max by (app) (max_over_time({app="a"} | json | unwrap n [5m]))`, "60", true, false},
		{`min(min_over_time({app="a"} | json | unwrap n [5m]))`, "60", true, false},
		{`max by (app) (min_over_time({app="a"} | json | unwrap n [5m]))`, "60", false, true},
		// An unwrapped label named like a reserved field in another case: its gate is written in the outbound guard's
		// form, which the window evaluator cannot read with the hash ahead.
		{`sum(max_over_time({app="a"} | logfmt | unwrap _TIME [5m]))`, "60", true, false},
		{q, "300", false, false},
		{q, "900", false, false},
		{q, "", false, false},
		{`topk(1, sum by (app) (avg_over_time({app="a"} | json | unwrap n [5m])))`, "60", true, false},
		// A binary operation is not marked: each operand is a request of its own, which decides on its own range.
		{`sum(avg_over_time({app="a"} | json | unwrap n [5m])) * 2`, "60", false, false},
		{`sum(avg_over_time({app="a"} | json | unwrap n [1m])) - sum(count_over_time({app="a"}[5m]))`, "60", false, false},
		{`sum(sum(avg_over_time({app="a"} | json | unwrap n [5m])) - sum(max_over_time({app="a"} | json | unwrap n [5m])))`, "60", false, false},
		{`label_replace(sum by (app) (avg_over_time({app="a"} | json | unwrap n [5m])), "x", "$1", "app", "(.*)")`, "60", true, false},
		{`label_replace(sum by (app) (avg_over_time({app="a"} | json | unwrap n [5m])), "x", "$1", "app", "(.*)")`, "300", false, false},
		{`topk(1, sum by (app) (avg_over_time({app="a"} | json | unwrap n [5m])))`, "300", false, false},
		{`sum(sum_over_time({app="a"} | json | unwrap n [5m]))`, "60", false, false},
		{`sum by (app) (quantile_over_time(0.9, {app="a"} | json | unwrap n [5m]))`, "60", false, false},
		// An extraction list's series are fields of the row: the window evaluator merges them, the identity stays.
		{`sum(stdvar_over_time({app="a"} | logfmt n | unwrap n [5m]))`, "60", false, false},
		{`sum by (app) (max_over_time({app="a"} | json n, m | unwrap n [5m]))`, "60", false, false},
		{`topk(1, sum by (app) (avg_over_time({app="a"} | logfmt n, m | unwrap n [5m])))`, "60", true, false},
		// A clause by a level label reads the line's level from raw rows: the stream's series stay.
		{`sum by (level) (max_over_time({app="a"} | logfmt n | unwrap n [5m]))`, "60", true, false},
	} {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?step="+tc.step, nil)
		out := p.dynamicIdentityWindows(r, tc.q)
		if streamIdentityOnly(out.Context()) != tc.marked || identityAhead(out.Context()) != tc.ahead {
			t.Errorf("%s step %q: stream identity %v, hash ahead %v; want %v, %v", tc.q, tc.step, streamIdentityOnly(out.Context()), identityAhead(out.Context()), tc.marked, tc.ahead)
		}
		if tc.marked && p.dynamicIdentityFor(out.Context(), q) {
			t.Errorf("%s: a marked request reads the identity", tc.q)
		}
		// A marked request is not decided again.
		if again := p.dynamicIdentityWindows(out, tc.q); again != out {
			t.Errorf("%s: decided twice", tc.q)
		}
	}
	// An extraction list's identity on a range longer than the step is marked for the bucket reads
	// (listedWindowsMarked); on a range up to the step, a parser of every key and a level clause it is not.
	for lq, want := range map[string]bool{
		`sum(stdvar_over_time({app="a"} | logfmt n | unwrap n [5m]))`:          true,
		`sum by (app) (max_over_time({app="a"} | json n, m | unwrap n [5m]))`:  true,
		`sum by (app) (max_over_time({app="a"} | json n="n" | unwrap n [5m]))`: true,
		`sum by (app) (max_over_time({app="a"} | json n | unwrap n [1m]))`:     false,
		`sum by (app) (max_over_time({app="a"} | json | unwrap n [5m]))`:       false,
		`sum by (level) (max_over_time({app="a"} | logfmt n | unwrap n [5m]))`: false,
	} {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?step=60", nil)
		if got := listedWindowsMarked(p.dynamicIdentityWindows(r, lq).Context()); got != want {
			t.Errorf("%s: listed windows %v, want %v", lq, got, want)
		}
	}
	for qq, want := range map[string]time.Duration{
		q: 5 * time.Minute,
		`max by (app) (stdvar_over_time({app="a"} | logfmt | unwrap n [1m]))`: time.Minute,
		`sum(quantile_over_time(0.9, {app="a"} | json | unwrap n [5m]))`:      0,
		`avg_over_time({app="a"} | json | unwrap n [5m])`:                     0,
		`sum(vector(1))`: 0,
		`sum(`:           0,
	} {
		if got, ok := dynamicWindowRange(qq); got != want || ok != (want > 0) {
			t.Errorf("%s: range %s %v, want %s", qq, got, ok, want)
		}
	}
	// A long query is decided without the memo, and the lowering turns away a query that does not parse.
	long := `sum(avg_over_time({app="` + strings.Repeat("a", validationCacheMaxQueryBytes) + `"} | json | unwrap n [5m]))`
	if !p.dynamicUnwrapIdentity(p.labelTranslator, long) {
		t.Error("a long dynamic query is not decided")
	}
	if _, ok := p.lowerDynamicIdentity(context.Background(), `sum(avg_over_time({app="a"} | json | unwrap n [5m]`, prof); ok {
		t.Error("a query that does not parse was lowered")
	}
	v := &boundedVerdicts{entries: map[string]bool{}, max: 2}
	v.put("a", true)
	v.put("b", false)
	if got, ok := v.get("a"); !ok || !got {
		t.Errorf("a: %v %v", got, ok)
	}
	v.put("c", true) // full: starts over
	if _, ok := v.get("a"); ok || len(v.entries) != 1 {
		t.Errorf("a full map kept %d entries", len(v.entries))
	}
	// With the lowering off the string translator serves the query, and the handlers read no identity.
	off, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(time.Minute, 100), LogLevel: "error", DisableQueryPlanLowering: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = off.Shutdown(context.Background()) })
	if off.dynamicUnwrapIdentity(off.labelTranslator, q) {
		t.Error("the handlers read the dynamic identity with the lowering off")
	}
}

// The answers cached before the fix are not served after it: a query with the identity carries the fence, every
// other query keeps its key.
//
// conformance: semantics/unwrap-per-series-identity-raw-rows
func TestDynamicIdentityCacheKeysFenced(t *testing.T) {
	for q, want := range map[string]string{
		`sum(avg_over_time({app="a"} | json | unwrap n [5m]))`:                             dynamicUnwrapIdentityResponseVersion,
		`sum(stddev_over_time({app="a"} | json | __error__="" | unwrap duration_ms [5m]))`: dynamicUnwrapIdentityResponseVersion,
		` max by (app) (stddev_over_time({app="a"} | logfmt | unwrap n [5m]))`:             dynamicUnwrapIdentityResponseVersion,
		`sum(sum_over_time({app="a"} | json | unwrap n [5m]))`:                             "",
		`sum(avg_over_time({app="a"} | json | keep app, n | unwrap n [5m]))`:               "",
		`sum(avg_over_time({app="a"} | unwrap n [5m]))`:                                    "",
		`{app="a"} | json`: "",
		// An identity operand of a binary operation, a ranking, a label_replace or an aggregation over a binary
		// operation: the handlers evaluate it as the operand alone, so the answer changed too.
		`sum by (app) (max_over_time({app="a"} | json | unwrap n [5m])) - sum by (app) (min_over_time({app="a"} | json | unwrap n [5m]))`:      dynamicUnwrapIdentityResponseVersion,
		`2 * SUM(STDDEV_OVER_TIME({app="a"} | LOGFMT | UNWRAP n [5m]))`:                                                                        dynamicUnwrapIdentityResponseVersion,
		`sum by (app) (count_over_time({app="a"}[5m])) / on (app) group_left sum by (app) (avg_over_time({app="a"} | json | unwrap n [5m]))`:   dynamicUnwrapIdentityResponseVersion,
		`topk(2, sum by (app) (avg_over_time({app="a"} | json | unwrap n [5m])))`:                                                              dynamicUnwrapIdentityResponseVersion,
		`label_replace(max by (app) (stdvar_over_time({app="a"} | json | unwrap n [5m])), "x", "$1", "app", "(.*)")`:                           dynamicUnwrapIdentityResponseVersion,
		`sum(sum by (app) (max_over_time({app="a"} | json | unwrap n [5m])) - sum by (app) (min_over_time({app="a"} | json | unwrap n [5m])))`: dynamicUnwrapIdentityResponseVersion,
		// Binary operations of operands without the identity keep their keys.
		`sum by (app) (rate({app="a"} | json [5m])) / sum by (app) (count_over_time({app="a"} | json [5m]))`:                   "",
		`sum(sum_over_time({app="a"} | json | unwrap n [5m])) - sum(avg_over_time({app="a"} | json | keep n | unwrap n [5m]))`: "",
		`sum(avg_over_time({app="a"} | unwrap n [5m])) * 2`:                                                                    "",
	} {
		if got := dynamicUnwrapIdentityResponseKeyVersion(q); got != want {
			t.Errorf("%s: fence %q, want %q", q, got, want)
		}
		if got := responseKeyFences(httptest.NewRequest("GET", "/loki/api/v1/query_range?step=60", nil), q, responseKeyInnerQueryRange); !strings.Contains(got, want) || want == "" && strings.Contains(got, dynamicUnwrapIdentityResponseVersion) {
			t.Errorf("%s: response key fences %q", q, got)
		}
	}
}

// The handlers, the response key fence and the translation decide a query alike whatever case its keywords are
// written in: the translation reads the lower-case spelling (logql.LowercaseKeywords), so the handlers and the fence
// must too, or the handlers would read stream groups from a query VictoriaLogs groups by the series hash.
//
// conformance: semantics/unwrap-per-series-identity-raw-rows
func TestDynamicIdentityDecidedAlikeInEverySpelling(t *testing.T) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(time.Minute, 100), LogLevel: "error"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	for _, tc := range []struct {
		q    string
		want bool
		// fenced is a query the fence covers though its root is not served from the identity: the fence reads the
		// plan at any depth, where an operand evaluated alone (its text printed without the comment) reads the
		// hash, so it fences every such plan (one more cache miss, never a stale answer).
		fenced bool
	}{
		{`sum by (app) (avg_over_time({a="b"} | json | unwrap x [5m]))`, true, true},
		{`SUM by (app) (avg_over_time({a="b"} | json | unwrap x [5m]))`, true, true},
		{`sum BY (app) (AVG_OVER_TIME({a="b"} | JSON | UNWRAP x [5m]))`, true, true},
		{`  sum(avg_over_time({a="b"} | json | unwrap x [5m]))`, true, true},
		{"# c\nsum(avg_over_time({a=\"b\"} | json | unwrap x [5m]))", false, true},
		{`SUM(QUANTILE_OVER_TIME(0.9, {a="b"} | JSON | UNWRAP x [5m]))`, false, false},
	} {
		translated, err := p.translateQuery(tc.q)
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		served := strings.Contains(translated, "__lvp_sid")
		handler := p.dynamicUnwrapIdentity(p.labelTranslator, tc.q)
		fence := dynamicUnwrapIdentityResponseKeyVersion(tc.q) != ""
		if handler != tc.want || served != tc.want || fence != tc.fenced {
			t.Errorf("%q: handlers %v, translation hashes %v, want %v; fence %v, want %v", tc.q, handler, served, tc.want, fence, tc.fenced)
		}
	}
}

// The answers cached before an unwrap after a json or logfmt parser that names its keys answered Loki's conversion
// error are not served after it: a query with that shape carries the fence, every other query keeps its key.
//
// conformance: semantics/unwrap-extraction-list-conversion-error
func TestUnwrapListConversionCacheKeysFenced(t *testing.T) {
	for q, want := range map[string]string{
		`max_over_time({app="a"} | logfmt duration_ms | unwrap duration_ms [5m])`:                       unwrapListConversionResponseVersion,
		`max_over_time({app="a"} | json d="duration_ms" | unwrap d [5m])`:                               unwrapListConversionResponseVersion,
		`sum by (app) (avg_over_time({app="a"} | logfmt duration_ms, route | unwrap duration_ms [5m]))`: unwrapListConversionResponseVersion,
		`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]) * 2`:                         unwrapListConversionResponseVersion,
		`topk(1, sum by (app) (max_over_time({app="a"} | json duration_ms | unwrap duration_ms [5m])))`: unwrapListConversionResponseVersion,
		`MAX_OVER_TIME({app="a"} | LOGFMT duration_ms | UNWRAP duration_ms [5m])`:                       unwrapListConversionResponseVersion,
		`max_over_time({app="a"} | logfmt | unwrap duration_ms [5m])`:                                   "",
		`max_over_time({app="a"} | logfmt duration_ms [5m])`:                                            "",
		`max_over_time({app="a"} | unwrap duration_ms [5m])`:                                            "",
		`{app="a"} | logfmt duration_ms`:                                                                "",
		`count_over_time({app="a"} |= "unwrap" | logfmt duration_ms [5m])`:                              "",
	} {
		if got := unwrapListConversionResponseKeyVersion(q, spelledOtherwise(q)); got != want {
			t.Errorf("%s: fence %q, want %q", q, got, want)
		}
		got := responseKeyFences(httptest.NewRequest("GET", "/loki/api/v1/query_range?step=60", nil), q, responseKeyInnerQueryRange)
		if strings.Contains(got, unwrapListConversionResponseVersion) != (want != "") {
			t.Errorf("%s: response key fences %q", q, got)
		}
	}
}

// The list fence reads the plan alone: it fires for the same queries, and writes the same key, with the lowering on
// and off (the conversion check runs both ways), and it adds nothing to another query's key in either mode.
//
// conformance: semantics/unwrap-extraction-list-conversion-error
func TestUnwrapListConversionFenceIsModeIndependent(t *testing.T) {
	for _, q := range []string{
		`max_over_time({app="a"} | logfmt duration_ms | unwrap duration_ms [5m])`,
		`sum by (app) (avg_over_time({app="a"} | json d="duration_ms" | unwrap d [5m]))`,
		`max_over_time({app="a"} | logfmt | unwrap duration_ms [5m])`,
		`sum(rate({app="a"} | json [5m]))`,
	} {
		r := httptest.NewRequest("GET", "/loki/api/v1/query_range?step=60", nil)
		on := responseKeyFencesForMode(r, q, responseKeyInnerQueryRange, true)
		off := responseKeyFencesForMode(r, q, responseKeyInnerQueryRange, false)
		if got, want := strings.Contains(on, unwrapListConversionResponseVersion), strings.Contains(off, unwrapListConversionResponseVersion); got != want {
			t.Errorf("%s: list fence on %v, off %v", q, got, want)
		}
		wantFence := unwrapListConversionResponseKeyVersion(q, spelledOtherwise(q)) != ""
		if strings.Contains(on, unwrapListConversionResponseVersion) != wantFence {
			t.Errorf("%s: fence in key %q, want %v", q, on, wantFence)
		}
		if !wantFence && strings.Contains(off, "unwrap-list") {
			t.Errorf("%s: list fence on a query without the shape: %q", q, off)
		}
	}
}
