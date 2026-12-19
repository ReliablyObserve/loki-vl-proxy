package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// conformance: semantics/label-filter-numeric-error-label
func TestNumericParserHintsStayRequestLocal(t *testing.T) {
	p := newProfileProxy(t, "http://unused", LabelStyleUnderscores, MetadataFieldModeTranslated, false)
	p.queryPlanLowering = true
	for _, grouped := range []bool{false, true, false} {
		query := `count_over_time({app="a"} | json | n=200 [1m])`
		if grouped {
			query = "sum(" + query + ")"
		}
		expr, ok := sharedLogQLExpr(query)
		if !ok {
			t.Fatal("query must parse")
		}
		check := &unwrapCheck{probes: unwrapErrorProbes(expr)}
		ctx := context.WithValue(t.Context(), unwrapCheckKey{}, check)
		translated, err := p.translateLogResponseQuery(ctx, query)
		if err != nil {
			t.Fatal(err)
		}
		dropsSource := strings.Contains(translated, "delete __error__, __error_details__, __preserve_error__")
		if dropsSource != grouped {
			t.Fatalf("grouped=%v: source-error hints not applied: %s", grouped, translated)
		}
		if !strings.Contains(translated, `"LabelFilterErr" as __error__`) {
			t.Fatal("source hints must retain generated conversion errors")
		}
	}
}

// conformance: semantics/label-filter-numeric-error-label
func TestNumericOperandBindingSurvivesWindowPhase(t *testing.T) {
	left := unwrapErrorProbe{numeric: true, numericSource: "left", window: 5 * time.Second}
	right := unwrapErrorProbe{numeric: true, numericSource: "right", window: 5 * time.Second}
	base := `app:="a" | unpack_json | filter n:*`
	check := &unwrapCheck{probes: []unwrapErrorProbe{left, right}, numericBases: map[string][]unwrapErrorProbe{base: {right}}}
	ctx := context.WithValue(t.Context(), unwrapCheckKey{}, check)
	derived := withWindowPhaseFilter(ctx, base, time.Unix(1700000000, 0), time.Minute, 5*time.Second)
	probes := check.numericProbesFor(derived)
	if len(probes) != 1 || probes[0].numericSource != "right" || check.numericFailure != nil {
		t.Fatalf("window rewrite lost its operand: %+v, failure=%v", probes, check.numericFailure)
	}
}

// conformance: semantics/label-filter-numeric-error-label
func TestNumericOperandBindingKeepsDistinctParserHints(t *testing.T) {
	bare := `count_over_time({app="a"} | json | n=200 [1m])`
	grouped := "sum(" + bare + ")"
	expr, ok := sharedLogQLExpr(grouped + " + (" + bare + ")")
	if !ok {
		t.Fatal("query must parse")
	}
	check := &unwrapCheck{probes: unwrapErrorProbes(expr)}
	physical := `app:="a" | unpack_json | format if (n:="abc") "LabelFilterErr" as __error__ | stats count()`
	for _, query := range []string{bare, grouped} {
		translated := check.numericQuery(query, physical)
		base := strings.Split(translated, " | stats ")[0]
		bound := check.numericProbesFor(base)
		if len(bound) != 1 || (bound[0].hints != nil) != (query == grouped) {
			t.Fatalf("operand %s bound to wrong parser hints: %+v", query, bound)
		}
	}
	// A marker for the whole binary is handled operand-by-operand, not parsed
	// as one pipeline (including when there is only one non-scalar operand).
	if got := check.numericQuery(grouped+" + ("+bare+")", physical); got != physical || check.numericFailure != nil {
		t.Fatalf("binary marker was rewritten: %s; %v", got, check.numericFailure)
	}
	if got := check.numericProbesFor("unrelated"); len(got) != 0 || check.numericFailure == nil {
		t.Fatal("an unbound error must fail closed")
	}
}

// conformance: semantics/label-filter-numeric-error-label
func TestNumericErrorMetadataRetainsConversionDetails(t *testing.T) {
	line := `{"n":"abc","__preserve_error__":"true"}`
	query := `{app="a"} | json | n=200`
	p := newProfileProxy(t, "http://unused", LabelStyleUnderscores, MetadataFieldModeTranslated, false)
	expr, err := logqlpkg.ParseLogQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	// The replay is held to the recorded Loki pipeline in TestNumericLabelFilterErrorStageOrder.
	want, _, known := unwrapLokiLabels(unwrapErrorProbe{numeric: true, pipeline: expr.Pipeline}, map[string]string{"app": "a"}, line, line)
	if !known || want[errorDetailsLabel] == "" {
		t.Fatal("conversion replay must include details")
	}
	entry := map[string]interface{}{"_msg": line, "n": "abc", "__preserve_error__": "true", errorLabel: "LabelFilterErr"}
	stream := map[string]string{"app": "a"}
	_, parsed := p.classifyEntryMetadataFields(entry, stream, stream, stream, p.lineFieldExposure(query), true, map[string][]metadataFieldExposure{}, map[string]string{}, map[string]string{})
	for _, key := range []string{errorLabel, errorDetailsLabel, "__preserve_error__", "n"} {
		if parsed[key] != want[key] {
			t.Errorf("%s: got %q, want %q", key, parsed[key], want[key])
		}
	}
}

// conformance: semantics/label-filter-numeric-equality, semantics/unwrap-conversion-error
func TestNumericLabelFilterErrorStageOrder(t *testing.T) {
	var cases []oraclerun.ProcessCase
	for _, tc := range []struct {
		name, tail, line string
	}{
		{"invalid-number", `n = 200`, `{"n":"abc"}`},
		{"empty-present", `n != 200`, `{"n":""}`},
		{"missing", `n != 200`, `{}`},
		{"filter-after", `n = 200 | __error__=""`, `{"n":"abc"}`},
		{"filter-before", `__error__="" | n = 200`, `{"n":"abc"}`},
		{"filter-before-keeps-error", `__error__="LabelFilterErr" | n = 200`, `{"n":"abc"}`},
		{"details-before", `__error_details__!="" | n = 200`, `{"n":"abc"}`},
		{"filter-before-string", `__error__="" | n="abc" | n = 200`, `{"n":"abc"}`},
		{"drop-after", `n = 200 | drop __error__, __error_details__`, `{"n":"abc"}`},
		{"valid", `n = 200`, `{"n":"2e2"}`},
		{"reserved-source-error", `n = 200`, `{"n":"200","__error__":"LabelFilterErr"}`},
		{"reserved-source-detail", `n = 200`, `{"n":"200","__error__":"LabelFilterErr","__error_details__":"source"}`},
		{"reserved-custom-error", `n = 200`, `{"n":"200","__error__":"custom_source_error"}`},
		{"source-filter-empty", `n = 200 | __error__=""`, `{"n":"200","__error__":"custom_source_error"}`},
		{"source-filter-nonempty", `n = 200 | __error__!=""`, `{"n":"200","__error__":"custom_source_error"}`},
		{"partial-json-clean-filter", `n = 200 | __error__=""`, `{"n":"200"`},
		{"partial-json-error-filter", `n = 200 | __error__!=""`, `{"n":"200"`},
		{"source-internal-looking-key", `n = 200 | __error__=""`, `{"n":"200","__lvp_numeric_error":"user-value"}`},
		{"source-preserve-true", `n = 200`, `{"n":"abc","__preserve_error__":"true"}`},
		{"source-preserve-custom", `n = 200`, `{"n":"abc","__preserve_error__":"custom"}`},
		{"overflow", `n = 200`, `{"n":"1e309"}`},
		{"duration", `n = 5s`, `{"n":"abc"}`},
		{"size", `n = 1KB`, `{"n":"1_000"}`},
	} {
		cases = append(cases, oraclerun.ProcessCase{ID: tc.name, Query: `{app="a"} | json | ` + tc.tail, Labels: map[string]string{"app": "a"}, Line: tc.line})
	}
	answers := lokiProcessAnswers(t, "numeric_label_filter_error", cases)
	// The two exact adjacent-filter shapes remain open. Keep executing them:
	// an unknown mismatch or a fixed case left in this table fails the test.
	// conformance: semantics/label-filter-numeric-error-label
	knownGaps := map[string]map[string]string{
		`{app="a"} | json | __error__="" | n = 200`:               answers[0].Labels,
		`{app="a"} | json | __error__="LabelFilterErr" | n = 200`: nil,
	}
	mismatches := 0
	for i, tc := range cases {
		t.Run(tc.ID, func(t *testing.T) {
			want := answers[i]
			if want.Error != "" {
				t.Fatal(want.Error)
			}
			query, err := logqlpkg.ParseLogQuery(tc.Query)
			if err != nil {
				t.Fatal(err)
			}
			labels, _, known := unwrapLokiLabels(unwrapErrorProbe{pipeline: query.Pipeline}, tc.Labels, tc.Line, tc.Line)
			if !known {
				t.Fatalf("replay does not evaluate %s", tc.Query)
			}
			differs := (labels != nil) != want.Keep || (labels != nil && unwrapLabelsText(labels) != unwrapLabelsText(want.Labels))
			knownLabels, gap := knownGaps[tc.Query]
			if differs {
				mismatches++
				if !gap {
					t.Errorf("unknown difference: labels=%v, Loki keep=%v labels=%v", labels, want.Keep, want.Labels)
				} else if (labels == nil) != (knownLabels == nil) || unwrapLabelsText(labels) != unwrapLabelsText(knownLabels) {
					t.Errorf("known difference changed: labels=%v, recorded deviation=%v", labels, knownLabels)
				} else {
					t.Logf("open semantics/label-filter-numeric-error-label: labels=%v, Loki keep=%v labels=%v", labels, want.Keep, want.Labels)
				}
			} else if gap {
				t.Errorf("stale known difference: %s now matches Loki", tc.Query)
			}
		})
	}
	t.Logf("bounded numeric-filter replay: %d/%d differences from recorded Loki", mismatches, len(cases))
}

// conformance: semantics/label-filter-numeric-error-label
func TestNumericFilterProofFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		status     int
	}{
		{"backend-error", "unavailable", http.StatusServiceUnavailable},
		{"malformed-body", "not json", http.StatusOK},
		{"empty-body", "", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer backend.Close()
			p := newTestProxy(t, backend.URL)
			at := time.Unix(1700000000, 0)
			probe := unwrapErrorProbe{numeric: true, label: errorLabel, conv: numericFilterConversion, window: time.Minute}
			check := &unwrapCheck{probes: []unwrapErrorProbe{probe}, start: at, end: at, instant: true}
			if got := check.lookupHit(t.Context(), p, probe, unwrapHit{base: `*`, conv: numericFilterConversion}, at.Add(-time.Minute), at); got != nil {
				t.Fatalf("failed proof invented a Loki pipeline error: %v", got)
			}
			if check.numericFailure == nil {
				t.Fatal("a failed proof must not turn a flagged metric into a successful answer")
			}
			out := httptest.NewRecorder()
			writer := &unwrapLookupWriter{p: p, ctx: t.Context(), parent: t.Context(), check: check, out: out, header: http.Header{}}
			writer.WriteHeader(http.StatusOK)
			if out.Code != http.StatusInternalServerError || strings.Contains(out.Body.String(), tc.body) && tc.body != "" {
				t.Fatalf("proof failure must use the Loki error layer: %d %s", out.Code, out.Body.String())
			}
		})
	}
}

// A row VictoriaLogs marks whose value Loki's pipeline, replayed on the stored row, converts (a value Go's parsing
// accepts) is not Loki's error: the answer stands, with no error and no failed proof. A row whose value Loki fails to
// convert answers Loki's error.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericFilterAcceptedValueLeavesTheAnswer(t *testing.T) {
	at := time.Unix(1700000000, 0)
	for _, tc := range []struct {
		value  string
		failed bool
	}{
		// recorded Loki: internal/querycorpus/testdata/numeric-filter-loki-probe.json
		{"1e3", false}, {"Infinity", false}, {"inf", false}, {"1_000", false}, {"0x1F4", true}, {"abc", true}, {"5abc", true},
	} {
		t.Run(tc.value, func(t *testing.T) {
			line := `{"status":"` + tc.value + `"}`
			stored := `{"_time":"` + at.UTC().Format(time.RFC3339Nano) + `","_stream_id":"s1","_stream":"{app=\"a\"}","_msg":` + strconv.Quote(line)
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				if strings.Contains(r.Form.Get("query"), "__error__") {
					// the metric's lookup: the row VictoriaLogs marked
					_, _ = w.Write([]byte(stored + `,"__error__":"LabelFilterErr"}` + "\n"))
					return
				}
				_, _ = w.Write([]byte(stored + "}\n")) // the stored row
			}))
			defer backend.Close()
			p := newTestProxy(t, backend.URL)
			expr, err := logqlpkg.ParseLogQuery(`{app="a"} | json | status >= 500`)
			if err != nil {
				t.Fatal(err)
			}
			probe := unwrapErrorProbe{numeric: true, label: errorLabel, conv: numericFilterConversion, window: time.Minute, pipeline: expr.Pipeline}
			check := &unwrapCheck{probes: []unwrapErrorProbe{probe}, start: at, end: at, instant: true}
			got := check.lookupHit(t.Context(), p, probe, unwrapHit{base: `*`, conv: numericFilterConversion}, at.Add(-time.Minute), at)
			if tc.failed {
				if got == nil {
					t.Fatalf("%s: Loki fails to convert it, the answer must be Loki's error", tc.value)
				}
				return
			}
			if got != nil || check.numericFailure != nil {
				t.Fatalf("%s: Loki converts it: got error %v, failed proof %v; the answer must stand", tc.value, got, check.numericFailure)
			}
		})
	}
}

// The conversion check reports each read of an eligible pipeline as marked or unmarked, and each lookup of the
// marked rows by what it found (a value Loki fails to convert, values Loki converts, or no decision), in
// loki_vl_proxy_internal_operation_total{operation="numeric_filter_conversion_check"}; a query the check does not
// cover adds nothing.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericFilterCheckOutcomesAreCounted(t *testing.T) {
	at := time.Unix(1700000000, 0)
	const op = numericCheckOperation
	for _, tc := range []struct {
		value, outcome string
		fail           bool
	}{
		{"abc", numericCheckError, false},
		{"1e3", numericCheckConverted, false},
		{"abc", numericCheckUnconfirmed, true},
	} {
		t.Run(tc.outcome, func(t *testing.T) {
			line := `{"status":"` + tc.value + `"}`
			stored := `{"_time":"` + at.UTC().Format(time.RFC3339Nano) + `","_stream_id":"s1","_stream":"{app=\"a\"}","_msg":` + strconv.Quote(line)
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.fail {
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
					return
				}
				_ = r.ParseForm()
				if strings.Contains(r.Form.Get("query"), "__error__") {
					_, _ = w.Write([]byte(stored + `,"__error__":"LabelFilterErr"}` + "\n"))
					return
				}
				_, _ = w.Write([]byte(stored + "}\n"))
			}))
			defer backend.Close()
			p := newTestProxy(t, backend.URL)
			expr, err := logqlpkg.ParseLogQuery(`{app="a"} | json | status >= 500`)
			if err != nil {
				t.Fatal(err)
			}
			probe := unwrapErrorProbe{numeric: true, label: errorLabel, conv: numericFilterConversion, window: time.Minute, pipeline: expr.Pipeline}
			check := &unwrapCheck{probes: []unwrapErrorProbe{probe}, start: at, end: at, instant: true}
			check.lookupHit(t.Context(), p, probe, unwrapHit{base: `*`, conv: numericFilterConversion}, at.Add(-time.Minute), at)
			for _, outcome := range []string{numericCheckError, numericCheckConverted, numericCheckUnconfirmed} {
				want := 0.0
				if outcome == tc.outcome {
					want = 1
				}
				if got := internalOperationCount(p, op, outcome); got != want {
					t.Fatalf("%s: %s counted %v, want %v", tc.value, outcome, got, want)
				}
			}
		})
	}

	p := newTestProxy(t, "http://unused")
	numeric, ok := sharedLogQLExpr(`count_over_time({app="a"} | json | status >= 500 [1m])`)
	if !ok {
		t.Fatal("query must parse")
	}
	check := &unwrapCheck{probes: unwrapErrorProbes(numeric)}
	p.observeNumericRead(t.Context(), check, `app:="a" | unpack_json | format if (__lvp_nc0:="2") "LabelFilterErr" as __error__ | stats count()`)
	p.observeNumericRead(t.Context(), check, `app:="a" | unpack_json | filter status:>=500 | stats count()`)
	plain, _ := sharedLogQLExpr(`count_over_time({app="a"} | json | status="500" [1m])`)
	p.observeNumericRead(t.Context(), &unwrapCheck{probes: unwrapErrorProbes(plain)}, `app:="a" | stats count()`)
	p.observeNumericRead(t.Context(), nil, `app:="a" | stats count()`)
	if got := internalOperationCount(p, op, numericCheckMarked); got != 1 {
		t.Fatalf("marked reads %v, want 1", got)
	}
	if got := internalOperationCount(p, op, numericCheckUnmarked); got != 1 {
		t.Fatalf("unmarked reads %v, want 1 (a query the check does not cover adds nothing)", got)
	}
}

// conformance: semantics/label-filter-numeric-error-label
func TestNumericFilterStatsCounterAndRawSharing(t *testing.T) {
	query := `app:="a" | unpack_json | format if (n:="abc") "LabelFilterErr" as __error__ | stats count()`
	probe := unwrapErrorProbe{numeric: true, label: errorLabel, conv: numericFilterConversion}
	check := &unwrapCheck{probes: []unwrapErrorProbe{probe}}
	params, strip, _, ok := check.countingStatsQuery("/select/logsql/stats_query", url.Values{"query": {query}, "start": {"1700000000"}, "end": {"1700000060"}})
	if !ok || !strings.Contains(params.Get("query"), "by ("+unwrapBadField+")") {
		t.Fatal("numeric errors must be counted inside the existing stats read")
	}
	body := []byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__lvp_bad":"0","app":"a"},"value":[1700000060,"3"]},{"metric":{"__lvp_bad":"1","app":"a"},"value":[1700000060,"1"]}]}}`)
	out, err := strip(body)
	if err != nil || strings.Contains(string(out), unwrapBadField) || len(check.hits) != 1 || !strings.Contains(string(out), `"3"`) {
		t.Fatalf("counter leaked or lost a clean group: %s hits=%v err=%v", out, check.hits, err)
	}
	if !check.sharedNumericRawRead("/select/logsql/query") || check.sharedNumericRawRead("/select/logsql/stats_query") {
		t.Fatal("only raw reads report their request-local hits outside the transport")
	}
	check.jsonCheck.Store(&jsonErrorCheck{})
	if check.sharedNumericRawRead("/select/logsql/query") {
		t.Fatal("a different error check must retain its own coalescing isolation")
	}
}

// conformance: semantics/label-filter-numeric-error-label
func TestNumericFilterRawHitsIgnoreWindowGaps(t *testing.T) {
	start := time.Unix(1700000040, 0)
	probe := unwrapErrorProbe{numeric: true, label: errorLabel, conv: numericFilterConversion, window: 5 * time.Second}
	check := &unwrapCheck{probes: []unwrapErrorProbe{probe}, start: start, end: start.Add(time.Minute), step: time.Minute}
	for i := 0; i < unwrapMaxRawHits+1; i++ {
		check.numericRowHit("base", start.Add(20*time.Second).UnixNano())
	}
	if check.rawHits != 0 || len(check.hits) != 0 {
		t.Fatal("rows outside every evaluated window consumed the error budget")
	}
	check.numericRowHit("base", start.Add(59*time.Second).UnixNano())
	if check.rawHits != 1 || len(check.hits) != 1 {
		t.Fatal("a visible retained error was lost")
	}
}

// An unwrapped range aggregation the bare-parser evaluator answers reads the select before its final unwrap when the
// plan writes the select's numeric, duration or size label filter after a parser in the guarded form, so a value Loki
// fails to convert is marked, not dropped by the plain filter of the string translator; any other pipeline is read as
// before.
// conformance: semantics/label-filter-numeric-error-label
func TestBareParserUnwrapReadsGuardedSelect(t *testing.T) {
	for _, tc := range []struct{ query, read string }{
		{`avg_over_time({app="x"} | json | status > 300 | unwrap status [5m])`, `{app="x"} | json | status>300`},
		{`quantile_over_time(0.9, {app="x"} | logfmt | b > 1KB | unwrap bytes(b) [5m])`, `{app="x"} | logfmt | b>1KB`},
		// A duration ordering keeps main's text (owner decision 2026-12-03): read as before.
		{`quantile_over_time(0.9, {app="x"} | logfmt | d > 1s | unwrap duration(d) [5m])`, ""},
		{`avg_over_time({app="x"} | json | unwrap status [5m])`, ""},
		{`avg_over_time({app="x"} | json | status = "500" | unwrap status [5m])`, ""},
		{`avg_over_time({app="x"} | json | status > 300 | unwrap status | __error__="" [5m])`, ""},
		{`count_over_time({app="x"} | json | status > 300 [5m])`, ""},
	} {
		spec, ok := parseBareParserMetricCompatSpec(tc.query)
		if !ok {
			t.Fatalf("%s: no bare-parser spec", tc.query)
		}
		if spec.guardedSelect != tc.read {
			t.Errorf("%s: guarded select %q, want %q", tc.query, spec.guardedSelect, tc.read)
		}
		want := tc.read
		if want == "" {
			want = spec.baseQuery
		}
		if got := spec.readQuery(); got != want {
			t.Errorf("%s: reads %q, want %q", tc.query, got, want)
		}
	}
}

// A drop of __error__ after a numeric filter takes the mark off every line before Loki extracts a sample: Loki
// answers the counts, so the query carries no conversion-error probe and no lookup can fail it (a grouping by
// detected_level over many marked lines answered 500 when the lookups ran out).
func TestNumericProbeSkipsDroppedError(t *testing.T) {
	for q, want := range map[string]int{
		`sum by (level, detected_level) (count_over_time({app="x"} | json | n >= 1 | drop __error__, __error_details__ [5m]))`: 0,
		`sum(count_over_time({app="x"} | json | n >= 1 | drop __error__, __error_details__ [5m]))`:                             0,
		`sum by (level, detected_level) (count_over_time({app="x"} | json | n >= 1 [5m]))`:                                     1,
		`sum(count_over_time({app="x"} | json | n >= 1 [5m]))`:                                                                 1,
	} {
		expr, err := logqlpkg.Parse(q)
		if err != nil {
			t.Fatal(err)
		}
		got := 0
		for _, probe := range unwrapErrorProbes(expr) {
			if probe.numeric {
				got++
			}
		}
		if got != want {
			t.Errorf("%s: %d numeric probes, want %d", q, got, want)
		}
	}
}
