package lower

import (
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// A drop of __error__ alone under a sum that adds the series up without __error_details__ (Grafana's log volume,
// `sum by (level, detected_level) (count_over_time({…} | json | method>=1 | drop __error__ [r]))`) is written in the
// guarded form, as the drop of both error labels is: Loki keeps every line it fails to convert, in a series of its own
// __error_details__, and the sum adds those series into its groups. Every other wrapper of that drop keeps the
// unguarded text: the series themselves, and a count, avg, min or max of them, a without clause and a by clause that
// names __error_details__, all of which tell the split series apart.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericDropOfErrorAloneUnderSum(t *testing.T) {
	prof := Profile{Caps: logsql.CapabilitiesFor("v1.54.0")}
	const sel = `{app="a"} | json | method >= 1 | drop __error__`
	for _, tc := range []struct {
		q       string
		guarded bool
	}{
		{`sum by (level, detected_level) (count_over_time(` + sel + ` [1m]))`, true},
		{`sum by (level) (count_over_time(` + sel + ` [1m]))`, true},
		{`sum(count_over_time(` + sel + ` [1m]))`, true},
		{`sum by (level) (rate(` + sel + ` [1m]))`, true},
		{`sum by (level) (bytes_over_time(` + sel + ` [1m]))`, true},
		{`sum by (level) (bytes_rate(` + sel + ` [1m]))`, true},
		{`sum by (level) (count_over_time({app="a"} | json | method >= 1 | drop __error__, __error_details__ [1m]))`, true},
		{`count by (level) (count_over_time(` + sel + ` [1m]))`, false},
		{`max by (level) (count_over_time(` + sel + ` [1m]))`, false},
		{`sum without (app) (count_over_time(` + sel + ` [1m]))`, false},
		{`sum by (level, __error_details__) (count_over_time(` + sel + ` [1m]))`, false},
		{`count_over_time(` + sel + ` [1m])`, false},
		{`sum by (level) (count_over_time({app="a"} | json | method >= 1 | drop __error_details__ [1m]))`, false},
	} {
		p := rangeAggPlan(tc.q)
		if p == nil {
			t.Fatalf("%s: does not parse", tc.q)
		}
		op, err := Plan(p, prof)
		if err != nil {
			t.Fatalf("%s: %v", tc.q, err)
		}
		text := physical.Encode(op)
		if got := strings.Contains(text, "__lvp_nc1"); got != tc.guarded {
			t.Errorf("%s: guarded %v, want %v:\n%s", tc.q, got, tc.guarded, text)
		}
		// The response fence follows the same decision for the ordering (an equality is fenced in either form).
		if got := WritesNumericEquality(p); got != tc.guarded {
			t.Errorf("%s: fenced %v, want %v", tc.q, got, tc.guarded)
		}
	}
}

// A sum of a count, a rate or bytes over a numeric filter the lowering writes in the guarded form, with or without a
// drop of the error labels, and under a ranking or label_replace, is answered by VictoriaLogs' stats on an instant
// request too (SummedNumericFilter); every other root and select keeps the earlier instant route.
//
// conformance: semantics/json-number-filter-instant-sum
func TestSummedNumericFilter(t *testing.T) {
	const sel = `{app="a"} | json | status >= 500`
	for _, tc := range []struct {
		q    string
		want bool
	}{
		{`sum(rate(` + sel + ` [5m]))`, true},
		{`sum(count_over_time(` + sel + ` [5m]))`, true},
		{`sum by (method) (count_over_time(` + sel + ` [5m]))`, true},
		{`sum by (status) (bytes_over_time(` + sel + ` [5m]))`, true},
		{`sum(bytes_rate({app="a"} | logfmt | size > 1KB [5m]))`, true},
		{`sum(count_over_time(` + sel + ` | drop __error__ [5m]))`, true},
		{`sum(count_over_time(` + sel + ` | drop __error__, __error_details__ [5m]))`, true},
		{`sort(sum(rate(` + sel + ` [5m])))`, true},
		{`topk(1, sum by (method) (rate(` + sel + ` [5m])))`, true},
		{`label_replace(sum(rate(` + sel + ` [5m])), "x", "y", "", "")`, true},
		{`sort_desc(label_replace(sum(rate(` + sel + ` [5m])), "x", "y", "", ""))`, true},
		{`sum by (__error_details__) (count_over_time(` + sel + ` [5m]))`, false},
		{`sum without (app) (count_over_time(` + sel + ` [5m]))`, false},
		{`count(count_over_time(` + sel + ` [5m]))`, false},
		{`max(rate(` + sel + ` [5m]))`, false},
		{`rate(` + sel + ` [5m])`, false},
		{`sum(sum_over_time({app="a"} | json | status >= 500 | unwrap latency [5m]))`, false},
		{`sum(count_over_time({app="a"} | json [5m]))`, false},
		{`sum(count_over_time({app="a"} | json | status = "500" [5m]))`, false},
		{`sum(rate(` + sel + ` [5m])) * 2`, false},
		{`{app="a"} | json | status >= 500`, false},
	} {
		p := rangeAggPlan(tc.q)
		if p == nil {
			t.Fatalf("%s: does not parse", tc.q)
		}
		if got := SummedNumericFilter(p); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.q, got, tc.want)
		}
	}
	if SummedNumericFilter(nil) {
		t.Error("a nil plan answers true")
	}
}

// The unpack keeps the stored fields only in a sum of a count, a rate or bytes over guarded numeric comparisons whose
// output cannot carry a compared key's label: no clause, or a by clause naming no compared key and no _extracted name,
// at the root, under a ranking or label_replace, and as a binary operand. A log query, the series themselves, a
// without clause, another aggregation and an unwrap keep the plain unpack. A pipe that keeps every stored field (the
// derivation of detected_level) keeps that option instead: VictoriaLogs takes one of the two.
//
// conformance: semantics/parsed-empty-key-before-stream-label-listing
func TestSummedNumericUnpackKeepsStoredFields(t *testing.T) {
	prof := Profile{Caps: logsql.CapabilitiesFor("v1.54.0")}
	const j, l = `{app="a"} | json | status >= 500`, `{app="a"} | logfmt | status >= 500`
	for _, tc := range []struct {
		q     string
		keeps bool
	}{
		{`sum(count_over_time(` + j + ` [5m]))`, true},
		{`sum by (method) (rate(` + j + ` [5m]))`, true},
		{`sum by (level, detected_level) (count_over_time(` + j + ` | drop __error__ [5m]))`, true},
		{`sum(bytes_over_time(` + l + ` [5m]))`, true},
		{`sum by (method) (bytes_rate(` + l + ` [5m]))`, true},
		{`sort(sum(count_over_time(` + j + ` [5m])))`, true},
		{`topk(1, sum by (method) (count_over_time(` + j + ` [5m])))`, true},
		{`label_replace(sum(count_over_time(` + j + ` [5m])), "x", "y", "", "")`, true},
		{`sum(count_over_time({app="a"} | json | d == 5s [5m]))`, true},
		{`sum(count_over_time(` + j + ` | method = "GET" [5m]))`, true},
		{`sum by (status) (count_over_time(` + j + ` [5m]))`, false},
		{`sum by (method) (count_over_time(` + j + ` | method = "GET" [5m]))`, false},
		{`sum by (status_extracted) (count_over_time(` + j + ` [5m]))`, false},
		{`sum by (method_extracted) (count_over_time(` + j + ` [5m]))`, false},
		{`sum(count_over_time(` + j + ` | method_extracted = "GET" [5m]))`, false},
		{`sum without (method) (count_over_time(` + j + ` [5m]))`, false},
		{`count_over_time(` + j + ` [5m])`, false},
		{`count by (method) (count_over_time(` + j + ` [5m]))`, false},
		{`max by (method) (rate(` + l + ` [5m]))`, false},
		{`sum by (method) (sum_over_time(` + j + ` | unwrap n [5m]))`, false},
		{`sum(count_over_time({app="a"} | json | status = "500" [5m]))`, false},
		{j, false},
	} {
		p := rangeAggPlan(tc.q)
		if p == nil {
			t.Fatalf("%s: does not parse", tc.q)
		}
		if got := WritesKeptUnpack(p); got != tc.keeps {
			t.Errorf("%s: WritesKeptUnpack %v, want %v", tc.q, got, tc.keeps)
		}
		op, err := Plan(p, prof)
		if err != nil {
			continue // the whole plan is not one VictoriaLogs query (a ranking, label_replace)
		}
		text := physical.Encode(op)
		kept := strings.Contains(text, "unpack_json keep_original_fields") || strings.Contains(text, "unpack_logfmt keep_original_fields")
		if kept != tc.keeps {
			t.Errorf("%s: keep_original_fields written %v: %.200s", tc.q, !tc.keeps, text)
		}
	}
	level := rangeAggPlan(`sum by (detected_level) (count_over_time(` + j + ` | detected_level="error" [5m]))`)
	op, err := Plan(level, prof)
	if err != nil {
		t.Fatal(err)
	}
	if text := physical.Encode(op); !strings.Contains(text, "| unpack_json keep_original_fields |") || strings.Contains(text, "keep_original_fields skip_empty_results") {
		t.Errorf("the derived level keeps every stored field: %.300s", text)
	}
}
