package lower

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// A label filter after the unwrap that keeps only the samples the conversion rejects (`__error__="SampleExtractionErr"`,
// `__error__!=""`) is written after the gate, as translate.UnwrapRejectedOnlyPipe: before it, it would test the empty
// __error__ of every row and leave none for the conversion check to flag. Every other filter after the unwrap stays
// where it stands, ahead of the gate.
//
// conformance: semantics/unwrap-conversion-error-rejected-only-filters
func TestPlanWritesRejectedOnlyFiltersAfterTheGate(t *testing.T) {
	for q, want := range map[string]string{
		`sum_over_time({app="a"} | unwrap n | __error__="SampleExtractionErr" [5m])`:           `app:="a" <gate n >` + translate.UnwrapRejectedOnlyPipe + ` | stats sum(__lvp_v)`,
		`sum_over_time({app="a"} | unwrap n | __error__!="" [5m])`:                             `app:="a" <gate n >` + translate.UnwrapRejectedOnlyPipe + ` | stats sum(__lvp_v)`,
		`sum_over_time({app="a"} | unwrap n | __error__=~"Sample.+" [5m])`:                     `app:="a" <gate n >` + translate.UnwrapRejectedOnlyPipe + ` | stats sum(__lvp_v)`,
		`max_over_time({app="a"} | unwrap duration(n) | __error__="SampleExtractionErr" [5m])`: `app:="a" <gate n duration>` + translate.UnwrapRejectedOnlyPipe + ` | stats max(__lvp_v)`,
		`sum_over_time({app="a"} | unwrap n | k!="a" | __error__!="" [5m])`:                    `app:="a" -k:="a" <gate n >` + translate.UnwrapRejectedOnlyPipe + ` | stats sum(__lvp_v)`,
		// Filters that keep the samples that convert stay ahead of the gate.
		`sum_over_time({app="a"} | unwrap n | __error__="" [5m])`:                     `app:="a" __error__:="" <gate n > | stats sum(__lvp_v)`,
		`sum_over_time({app="a"} | unwrap n | __error__!="SampleExtractionErr" [5m])`: `app:="a" -__error__:="SampleExtractionErr" <gate n > | stats sum(__lvp_v)`,
		`sum_over_time({app="a"} | unwrap n | __error__=~"X.*" [5m])`:                 `app:="a" __error__:~"X" <gate n > | stats sum(__lvp_v)`,
		// A filter before the unwrap is a filter of the line's own error.
		`sum_over_time({app="a"} | __error__!="" | unwrap n [5m])`: `app:="a" __error__:!"" <gate n > | stats sum(__lvp_v)`,
	} {
		if got := unwrapText(t, q, Profile{}); got != want {
			t.Errorf("%s:\n got %s\nwant %s", q, got, want)
		}
	}
}

// UnwrapRejectedOnlyFilter reads one string comparison of __error__ that Loki's SampleExtractionErr passes and the
// empty value fails; a group, an and, an or, another label or a filter that also keeps the empty value is not one.
//
// conformance: semantics/unwrap-conversion-error-rejected-only-filters
func TestUnwrapRejectedOnlyFilter(t *testing.T) {
	for _, tc := range []struct {
		filter string
		want   bool
	}{
		{`__error__="SampleExtractionErr"`, true},
		{`__error__!=""`, true},
		{`__error__=~"Sample.*"`, true},
		{`__error__=~".+"`, true},
		{`__error__=""`, false},
		{`__error__!="SampleExtractionErr"`, false},
		{`__error__=~".*"`, false},
		// Loki's label filter drops a branch that keeps everything (translate.LokiLabelFilterPattern): `S.*|` keeps
		// no empty value.
		{`__error__=~"S.*|"`, true},
		{`__error__="JSONParserErr"`, false},
		{`__error_details__!=""`, false},
		{`k!=""`, false},
		{`(__error__!="")`, false},
		{`__error__!="" and k="a"`, false},
		{`__error__!="" or k="a"`, false},
	} {
		expr, err := logql.Parse(`sum_over_time({app="a"} | unwrap n | ` + tc.filter + ` [5m])`)
		if err != nil {
			t.Fatalf("%s: %v", tc.filter, err)
		}
		lq := expr.(*logql.RangeAggregation).Inner.(*logql.LogQuery)
		lf, ok := lq.Pipeline[len(lq.Pipeline)-1].(*queryplan.LabelFilter)
		if !ok {
			t.Fatalf("%s: last stage %T", tc.filter, lq.Pipeline[len(lq.Pipeline)-1])
		}
		if got := UnwrapRejectedOnlyFilter(lf); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.filter, got, tc.want)
		}
	}
}
