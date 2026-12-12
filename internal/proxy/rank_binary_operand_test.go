package proxy

import (
	"testing"
)

// TestEvaluatesSidesApart: the queries the handlers evaluate side by side need no one time shift of the whole query,
// whatever offsets their range vectors carry; any other query keeps extractLogQLOffset's refusal.
//
// conformance: semantics/sort-offset-ratio-evaluation-failure, semantics/offset-different-per-range-vector
func TestEvaluatesSidesApart(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  bool
	}{
		{`rate({a="b"}[5m]) / rate({a="b"}[5m] offset 1h)`, true},
		{`rate({a="b"}[5m] offset 1h) / rate({a="b"}[5m] offset 2h)`, true},
		{`sum(rate({a="b"}[5m] offset 1h)) / sum(rate({a="b"}[5m]))`, true},
		{`sum by (c) (rate({a="b"}[5m] offset 1h) / rate({a="b"}[5m]))`, true},
		{`sort(rate({a="b"}[5m]) / rate({a="b"}[5m] offset 1h))`, true},
		{`sort_desc(rate({a="b"}[5m]) / rate({a="b"}[5m] offset 1h))`, true},
		{`topk(1, rate({a="b"}[5m] offset 1h) + rate({a="b"}[5m]))`, true},
		{`bottomk(1, sum(rate({a="b"}[5m] offset 1h) + rate({a="b"}[5m])))`, true},
		{`stddev(rate({a="b"}[5m]) / rate({a="b"}[5m] offset 1h))`, true},
		{`stdvar(label_replace(rate({a="b"}[5m]) / rate({a="b"}[5m] offset 1h), "x", "$1", "a", "(.*)"))`, true},
		// No binary operation, or one the handlers do not evaluate side by side.
		{`rate({a="b"}[5m] offset 1h)`, false},
		{`sort(rate({a="b"}[5m] offset 1h))`, false},
		{`topk(1, sum(rate({a="b"}[5m] offset 1h)))`, false},
		{`quantile_over_time(0.5, {a="b"} | unwrap x [5m] offset 1h)`, false},
		{`label_replace(rate({a="b"}[5m]) / rate({a="b"}[5m] offset 1h), "x", "$1", "a", "(.*)")`, false},
	} {
		expr, err := parseLogQLExpr(t.Context(), tc.query)
		if err != nil {
			t.Fatalf("%s: %v", tc.query, err)
		}
		if got := evaluatesSidesApart(expr); got != tc.want {
			t.Errorf("evaluatesSidesApart(%s) = %v, want %v", tc.query, got, tc.want)
		}
	}
}
