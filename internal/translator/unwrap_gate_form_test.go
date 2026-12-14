package translator

import (
	"strings"
	"testing"
)

// The gate of an unwrapped field reads a text copy of the value when the pipes before it leave the stored column
// (translate.UnwrapFieldIsText), and the field itself after a json or logfmt parser, a label_format or a regexp or
// pattern parser naming it. Every metric shape of the string translator follows the rule.
//
// conformance: semantics/unwrap-stored-integer-field-gate
func TestUnwrapGateFormFollowsTheParser(t *testing.T) {
	for _, tc := range []struct {
		logql  string
		stored bool
	}{
		{`sum by (x) (sum_over_time({a="b"} | unwrap f [5m]))`, true},
		{`sum by (x) (sum_over_time({a="b"} |= "p" | unwrap f [5m]))`, true},
		{`sum by (x) (sum_over_time({a="b"} |= "| unpack_json" | unwrap f [5m]))`, true},
		{`sum by (x) (sum_over_time({a="b"} | regexp "<f>(?P<g>[0-9]+)" | unwrap f [5m]))`, true},
		{`sum by (x) (sum_over_time({a="b"} | level="error" | unwrap f [5m]))`, true},
		{`max_over_time({a="b"} | unwrap f [5m]) by (x)`, true},
		{`sum by (x) (max_over_time({a="b"} | unwrap duration(f) [5m]))`, true},
		{`sum by (x) (max_over_time({a="b"} | unwrap bytes(f) [5m]))`, true},
		{`quantile_over_time(0.9, {a="b"} | unwrap f [5m])`, true},
		{`sum by (x) (rate({a="b"} | unwrap f [5m]))`, true},
		{`first_over_time({a="b"} | unwrap f [5m])`, true},
		{`sum by (x) (sum_over_time({a="b"} | regexp "(?P<g>[0-9]+)" | unwrap f [5m]))`, true},
		{`sum by (x) (sum_over_time({a="b"} | json | unwrap f [5m]))`, false},
		{`sum by (x) (sum_over_time({a="b"} | logfmt | unwrap f [5m]))`, false},
		{`sum by (x) (sum_over_time({a="b"} | json | keep x, f | unwrap f [5m]))`, false},
		{`sum by (x) (sum_over_time({a="b"} | json f="a.b" | unwrap f [5m]))`, false},
		{`sum by (x) (sum_over_time({a="b"} | regexp "(?P<f>[0-9]+)" | unwrap f [5m]))`, false},
		{`sum by (x) (sum_over_time({a="b"} | pattern "<_> f=<f> <_>" | unwrap f [5m]))`, false},
		{`sum by (x) (sum_over_time({a="b"} | label_format f="{{.g}}" | unwrap f [5m]))`, false},
		{`sum by (x) (sum_over_time({a="b"} | label_format f=g | unwrap f [5m]))`, false},
		{`sum by (x) (max_over_time({a="b"} | logfmt | unwrap duration(f) [5m]))`, false},
		{`sum by (x) (max_over_time({a="b"} | logfmt | unwrap bytes(f) [5m]))`, false},
		{`quantile_over_time(0.9, {a="b"} | json | unwrap f [5m]) by (x)`, false},
	} {
		got, err := TranslateLogQL(tc.logql)
		if err != nil {
			t.Fatalf("%s: %v", tc.logql, err)
		}
		conv := ""
		switch {
		case strings.Contains(tc.logql, "duration("):
			conv = "duration"
		case strings.Contains(tc.logql, "bytes("):
			conv = "bytes"
		}
		stored, text := strings.Contains(got, UnwrapGateForStored("f", conv)), strings.Contains(got, UnwrapGateFor("f", conv))
		if stored == text || stored != tc.stored {
			t.Errorf("%s: stored gate %v, text gate %v, want stored %v in %q", tc.logql, stored, text, tc.stored, got)
		}
	}
}
