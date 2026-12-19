package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// projectionBackend answers every VictoriaLogs read with no rows and records the stats_query_range and query texts.
func projectionBackend(t *testing.T) (*httptest.Server, func() (stats, raw []string)) {
	t.Helper()
	var mu sync.Mutex
	var stats, raw []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.Form.Get("query")
		mu.Lock()
		switch r.URL.Path {
		case "/select/logsql/stats_query_range":
			stats = append(stats, q)
		case "/select/logsql/query":
			raw = append(raw, q)
		}
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/select/logsql/stats_query_range", "/select/logsql/stats_query":
			_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
		case "/select/logsql/query":
		default:
			_, _ = io.WriteString(w, `{"values":[]}`)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, func() ([]string, []string) {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), stats...), append([]string(nil), raw...)
	}
}

func projectionProxy(t *testing.T, backend string) *Proxy {
	t.Helper()
	p, err := New(Config{BackendURL: backend, Cache: cache.New(time.Minute, 1000), LogLevel: "error", LabelStyle: LabelStyleUnderscores,
		MetadataFieldMode: MetadataFieldModeTranslated, BackendFeatureProbesDisabled: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	return p
}

// The counting read of a numeric filter (the stats read with the conversion-error flag) unpacks only the fields it
// reads on the routes that build it from typed parts: a step equal to the range (the translated text), a step shorter
// than the range (the bucket read) and a step longer than the range (the bucket read after the window phase filter).
// The lookups of flagged rows read the whole base.
//
// conformance: semantics/label-filter-numeric-error-label
// conformance: quality/numeric-filter-unpack-projection
func TestNumericCountingReadProjectsTheUnpack(t *testing.T) {
	const query = `sum by (method) (count_over_time({app="a"} | json | status >= 400 [5m]))`
	for _, tc := range []struct {
		name    string
		step    string
		project bool
	}{
		{"step=range", "300", true},
		{"step<range", "15", true},
		{"step>range", "900", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend, sent := projectionBackend(t)
			p := projectionProxy(t, backend.URL)
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			form := url.Values{"query": {query}, "start": {"1700000000"}, "end": {"1700003600"}, "step": {tc.step}}
			req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+form.Encode(), nil)
			req.Header.Set("X-Scope-OrgID", "0")
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("status %d: %s", rec.Code, rec.Body.String())
			}
			stats, raw := sent()
			counting := 0
			for _, q := range stats {
				if !strings.Contains(q, unwrapBadField) {
					continue
				}
				counting++
				// The JSON parser error check of the comparison splices its validity sentinel (jsonValidField) into
				// the read: the projection holds the fields the read uses and the sentinel, nothing else.
				projected := strings.Contains(q, "| unpack_json fields (__error__, __lvp_nc1, __preserve_error__, method, status, "+jsonValidField+") keep_original_fields |")
				if projected != tc.project {
					t.Errorf("projected=%v, want %v: %s", projected, tc.project, q)
				}
			}
			if counting == 0 {
				t.Fatalf("no counting read among %q", stats)
			}
			for _, q := range raw {
				if strings.Contains(q, "fields (") {
					t.Errorf("a raw read is projected: %s", q)
				}
			}
			outcome := projectionWhole
			if tc.project {
				outcome = projectionProjected
			}
			if internalOperationCount(p, statsUnpackProjectionOperation, outcome) == 0 {
				t.Errorf("%s not counted", outcome)
			}
		})
	}
}

// A text no route admitted, a check with no tree, and a tree whose projection fails keep the whole unpack; an instant
// read is never projected.
//
// conformance: semantics/label-filter-numeric-error-label
// conformance: quality/numeric-filter-unpack-projection
func TestNumericCountingReadKeepsTheWholeUnpack(t *testing.T) {
	p := newProfileProxy(t, "http://unused", LabelStyleUnderscores, MetadataFieldModeTranslated, false)
	p.queryPlanLowering = true
	const query = `sum by (method) (count_over_time({app="a"} | json | status >= 400 [5m]))`
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		t.Fatal("query must parse")
	}
	check := &unwrapCheck{probes: unwrapErrorProbes(expr)}
	ctx := context.WithValue(t.Context(), unwrapCheckKey{}, check)
	translated, err := p.translateQueryWithContext(ctx, query)
	if err != nil {
		t.Fatal(err)
	}
	// The tree came from the translation's own lowering, not from a second one.
	if lowered, err := p.translateQueryOpts(ctx, query, false); err != nil {
		t.Fatal(err)
	} else if _, ok := numericProjectionMemo.loweredRead(lowered); !ok {
		t.Fatal("the translation's lowering kept no typed read")
	}
	if _, _, outcome, _ := check.countingStatsQuery("/select/logsql/stats_query_range", url.Values{"query": {translated}}); outcome != projectionProjected {
		t.Fatalf("the translated text is not projected: %q", outcome)
	}
	// The instant read keeps the whole unpack and is not counted.
	out, _, outcome, ok := check.countingStatsQuery("/select/logsql/stats_query", url.Values{"query": {translated}})
	if !ok || outcome != "" || strings.Contains(out.Get("query"), "fields (") {
		t.Fatalf("instant read: %q %q", outcome, out.Get("query"))
	}
	// A request with two numeric probes (a binary operation of two filtered operands) never sends a projected read, even
	// for a text another request admitted: its lookups bind each flagged base to its operand by the whole base.
	twoProbes := &unwrapCheck{probes: append(append([]unwrapErrorProbe{}, check.probes...), check.probes...)}
	out, _, outcome, _ = twoProbes.countingStatsQuery("/select/logsql/stats_query_range", url.Values{"query": {translated}})
	if outcome != projectionWhole || strings.Contains(out.Get("query"), "fields (") {
		t.Fatalf("two probes: %q %q", outcome, out.Get("query"))
	}
	twoProbes.admitStatsRead("x", "y", nil)
	if _, known := numericProjectionMemo.counting("y"); known {
		t.Fatal("two probes admitted a read")
	}
	// The window phase read is admitted on the check only, with the filter in the projected base where it stands in
	// the whole one.
	_, base0, _ := numericFilterCountingQuery(translated)
	phased := withWindowPhaseFilter(ctx, base0, time.Unix(1700000017, 0), 15*time.Minute, 5*time.Minute)
	phasedRead := phased + " | stats by (method) " + countRowsAgg
	check.admitStatsRead(phased, phasedRead, []string{"method"})
	if _, known := numericProjectionMemo.counting(phasedRead); known {
		t.Fatal("a window phase read was remembered for the process")
	}
	out, _, outcome, _ = check.countingStatsQuery("/select/logsql/stats_query_range", url.Values{"query": {phasedRead}})
	if outcome != projectionProjected || !strings.Contains(out.Get("query"), " | math ((_time - ") || !strings.Contains(out.Get("query"), "fields (__error__, __lvp_nc1, __preserve_error__, method, status) keep_original_fields") {
		t.Fatalf("window phase read: %q %s", outcome, out.Get("query"))
	}
	// A phased text the check did not note (written without the check) is not admitted.
	other3 := withWindowPhaseFilter(context.Background(), base0, time.Unix(1700000043, 0), 15*time.Minute, 5*time.Minute)
	check.admitStatsRead(other3, other3+" | stats count() as c", nil)
	if _, ok := check.phasedCountingOf(other3 + " | stats count() as c"); ok {
		t.Fatal("a phased text the check did not note was admitted")
	}
	// A text no route admitted (another stats tail over the same base).
	other := strings.Replace(translated, "count()", "count() as other", 1)
	out, _, outcome, _ = check.countingStatsQuery("/select/logsql/stats_query_range", url.Values{"query": {other}})
	if outcome != projectionWhole || strings.Contains(out.Get("query"), "fields (") {
		t.Fatalf("an unadmitted text: %q %q", outcome, out.Get("query"))
	}
	// A bucket read whose count reads a field the tree does not list is admitted with that field.
	_, base, _ := numericFilterCountingQuery(translated)
	bucket := base + " | stats by (method, path) count() as c"
	check.admitStatsRead(base, bucket, []string{"method", "path"})
	out, _, _, _ = check.countingStatsQuery("/select/logsql/stats_query_range", url.Values{"query": {bucket}})
	if !strings.Contains(out.Get("query"), "fields (__error__, __lvp_nc1, __preserve_error__, method, path, status)") {
		t.Fatalf("bucket read: %s", out.Get("query"))
	}
	// A bucket read whose grouping cannot be listed keeps the whole unpack.
	odd := base + " | stats by (_stream) count() as c"
	check.admitStatsRead(base, odd, []string{"_stream"})
	if e, _ := numericProjectionMemo.counting(odd); e.ok {
		t.Fatal("a read of _stream was admitted")
	}
	// A check with no tree for the base admits nothing; a nil check admits nothing.
	(&unwrapCheck{}).admitStatsRead(base, bucket+" ", nil)
	var none *unwrapCheck
	none.admitStatsRead(base, bucket, nil)
	// A translated text whose stats pipes are not the lowering's (another grouping over the same base) is not
	// admitted with the lowering's reads.
	other2 := strings.Replace(translated, "stats by (method) count()", "stats by (path) count()", 1)
	if other2 == translated {
		t.Fatal("the grouping was not replaced")
	}
	fresh := &unwrapCheck{probes: check.probes}
	p.noteNumericStatsTree(ctx, fresh, query, other2, other2)
	if e, _ := numericProjectionMemo.counting(other2); e.ok {
		t.Fatal("a text whose stats differ from the tree's was admitted")
	}
	// The tree of a second translation of the same base is reused.
	p.noteNumericStatsTree(ctx, check, query, translated, translated)
	if _, ok := numericProjectionMemo.treeHead(base); !ok {
		t.Fatal("the base has no tree")
	}
	// A full memo map is emptied and fills again.
	numericProjectionMemo.mu.Lock()
	numericProjectionMemo.countings = map[string]projectedCounting{}
	numericProjectionMemo.mu.Unlock()
	for i := 0; i <= numericProjectionMemoMax; i++ {
		numericProjectionMemo.storeCounting(strconv.Itoa(i), projectedCounting{})
	}
	if e, _ := numericProjectionMemo.counting("0"); e.ok || len(numericProjectionMemo.countings) != 1 {
		t.Fatalf("the full map was not emptied: %d", len(numericProjectionMemo.countings))
	}
}

// The fields the counting read's flag pipes read are numericCountingReads: the projection lists them.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericCountingReadsMatchTheFlagPipes(t *testing.T) {
	flag := logsql.Query{Pipes: []logsql.Pipe{logsql.PipeUnpackJSON{},
		logsql.PipeFormat{Template: "0", ResultField: unwrapBadField},
		logsql.PipeFormat{Template: "1", ResultField: unwrapBadField, If: numericErrorCondition}}}
	if got := flag.String()[len("* | unpack_json "):]; got != numericErrorCountingPipes {
		t.Fatalf("the flag pipes print %q, want %q", got, numericErrorCountingPipes)
	}
	unpack, _, ok := logsql.UnpackProjection(flag, nil, nil)
	if !ok {
		t.Fatal("the flag pipes are not read")
	}
	want := slices.Clone(numericCountingReads)
	slices.Sort(want)
	if got := unpack.(logsql.PipeUnpackJSON).Fields; !slices.Equal(got, want) {
		t.Fatalf("the flag pipes read %v, want %v", got, want)
	}
}

// Emptying the memo keeps the lowering's reads unless asked; a text built again after it answers the same.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericProjectionMemoReset(t *testing.T) {
	numericProjectionMemo.storeLowered("lowered-text", lower.Read{OK: true})
	numericProjectionMemo.storeCounting("counting-text", projectedCounting{ok: true})
	numericProjectionMemo.reset(false)
	if _, ok := numericProjectionMemo.loweredRead("lowered-text"); !ok {
		t.Fatal("the lowering's read was emptied")
	}
	if _, known := numericProjectionMemo.counting("counting-text"); known {
		t.Fatal("a decision was kept")
	}
	numericProjectionMemo.reset(true)
	if _, ok := numericProjectionMemo.loweredRead("lowered-text"); ok {
		t.Fatal("the lowering's read was kept")
	}
}

// A metric whose counting read may be projected keys its answers apart from the ones cached with the whole unpack, on
// every response key; a log query of the same pipeline keeps its key.
func TestNumericUnpackProjectionResponseFence(t *testing.T) {
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?step=60", nil)
	sites := []responseKeySite{responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange}
	for _, q := range []string{
		`sum by (method) (count_over_time({app="a"} | json | status >= 500 [5m]))`,
		`rate({app="a"} | logfmt | size > 1KB [5m])`,
		`topk(2, sum(count_over_time({app="a"} | json | status = 200 [5m])))`,
	} {
		for _, site := range sites {
			if got := responseKeyFences(r, q, site); !strings.Contains(got, numericUnpackProjectionResponseVersion) {
				t.Errorf("%s on site %d: %q lacks the projection fence", q, site, got)
			}
		}
	}
	for _, q := range []string{
		`{app="a"} | json | status >= 500`,
		`sum(count_over_time({app="a"} | json | method = "GET" [5m]))`,
		`sum(count_over_time({app="a"} [5m]))`,
	} {
		for _, site := range append(sites, responseKeyLogWindowShape) {
			if got := responseKeyFences(r, q, site); strings.Contains(got, numericUnpackProjectionResponseVersion) {
				t.Errorf("%s on site %d: %q carries the projection fence", q, site, got)
			}
		}
	}
}
