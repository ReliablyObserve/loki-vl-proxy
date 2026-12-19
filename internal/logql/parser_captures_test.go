package logql

import (
	"strings"
	"testing"
)

// conformance: parsed-label-series-identity
// Loki names a metric series with the labels its pipeline extracted. Only
// `| regexp` and `| pattern` name those labels in the query itself.
func TestParserCaptureLabels(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  string
	}{
		{`count_over_time({app="x"} | regexp "job_id=(?P<jid>\\w+)" [1m])`, "jid"},
		{`count_over_time({app="x"} | regexp "(?P<a>x)(?P<b>y)" [1m])`, "a,b"},
		{`count_over_time({app="x"} | pattern "<_> <method> <path>" [1m])`, "method,path"},
		{`sum by (jid) (count_over_time({app="x"} | regexp "(?P<jid>\\w+)" [1m]))`, "jid"},
		{`count_over_time({app="x"} | regexp "(?P<a>x)" | pattern "<a> <b>" [1m])`, "a,b"},
		// Dynamic-key parsers name nothing in the query.
		{`count_over_time({app="x"} | json [1m])`, ""},
		{`count_over_time({app="x"} | logfmt [1m])`, ""},
		// An unnamed group extracts nothing in Loki either.
		{`count_over_time({app="x"} | regexp "(\\w+)" [1m])`, ""},
		{`{app="x"} | regexp "(?P<jid>\\w+)"`, "jid"},
		{`count_over_time({app="x"}[1m])`, ""},
		{`not a query`, ""},
	} {
		if got := strings.Join(ParserCaptureLabels(tc.query), ","); got != tc.want {
			t.Errorf("ParserCaptureLabels(%s) = %q, want %q", tc.query, got, tc.want)
		}
	}
}

// The labels an extraction list names, once each and in query order; a stage that extracts every key names none.
//
// conformance: semantics/unwrap-bare-root-sum-series
func TestListedLabels(t *testing.T) {
	for q, want := range map[string][]string{
		`sum_over_time({a="b"} | json x, y="y" | unwrap x [5m])`:               {"x", "y"},
		`max_over_time({a="b"} | logfmt route, amount | unwrap amount [5m])`:   {"route", "amount"},
		`sum(sum_over_time({a="b"} | logfmt x | logfmt x, z | unwrap x [5m]))`: {"x", "z"},
		`sum_over_time({a="b"} | json | unwrap x [5m])`:                        nil,
		`{a="b"} | regexp "(?P<x>.+)"`:                                         nil,
		`{a="b"} | (`:                                                          nil,
	} {
		got := ListedLabels(q)
		if len(got) != len(want) {
			t.Errorf("%s: ListedLabels = %v, want %v", q, got, want)
			continue
		}
		for i := range got {
			if got[i] != want[i] {
				t.Errorf("%s: ListedLabels = %v, want %v", q, got, want)
			}
		}
	}
}
