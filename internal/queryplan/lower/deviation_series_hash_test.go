package lower

import "testing"

// HoldsParsedLabelDeviation names every query whose stddev or stdvar by labels reads a label unwrapped after a parser,
// at the root or under another operation, and no other.
//
// conformance: architecture-syntax-package-layering
func TestHoldsParsedLabelDeviation(t *testing.T) {
	for q, want := range map[string]bool{
		`stddev by (pod) (last_over_time({job="vcl"} | logfmt | unwrap amount [5m]))`:                                                  true,
		`stdvar by (app) (max_over_time({job="vcl"} | logfmt | unwrap amount [5m]))`:                                                   true,
		`stddev by (level) (stddev_over_time({job="vcj"} | json |= "error" | status >= 500 | unwrap duration_ms | __error__="" [5m]))`: true,
		`stddev by (pod) (max_over_time({app="a"} | regexp "(?P<n>\\d+)" | unwrap n [5m])) / 2`:                                        true,
		`topk(2, stdvar by (pod) (avg_over_time({app="a"} | json | unwrap n [5m])))`:                                                   true,
		`label_replace(stddev by (pod) (avg_over_time({app="a"} | json | unwrap n [5m])), "a", "$1", "pod", "(.*)")`:                   true,
		`sum(stddev by (pod) (max_over_time({app="a"} | logfmt | unwrap n [5m])))`:                                                     true,
		`stddev by (pod) (sum by (pod) (max_over_time({app="a"} | logfmt | unwrap n [5m])))`:                                           true,
		`stddev by (pod) (max_over_time({app="a"} | json | unwrap n [5m]) / 2)`:                                                        true,
		`stddev by (pod) (topk(2, max_over_time({app="a"} | json | unwrap n [5m])))`:                                                   true,
		`stddev by (pod) (label_replace(max_over_time({app="a"} | json | unwrap n [5m]), "a", "$1", "pod", "(.*)"))`:                   true,
		`stddev by (pod) (count_over_time({app="a"} [5m]) / 2)`:                                                                        false,
		// no parser, no unwrap, no by labels
		`stddev by (pod) (max_over_time({app="a"} | unwrap n [5m]))`:               false,
		`stddev by (pod) (count_over_time({app="a"} | logfmt [5m]))`:               false,
		`stddev(max_over_time({app="a"} | logfmt | unwrap n [5m]))`:                false,
		`stddev without (pod) (max_over_time({app="a"} | logfmt | unwrap n [5m]))`: false,
		`stddev by () (max_over_time({app="a"} | logfmt | unwrap n [5m]))`:         false,
		`max by (pod) (max_over_time({app="a"} | logfmt | unwrap n [5m]))`:         false,
		`stddev_over_time({app="a"} | logfmt | unwrap n [5m])`:                     false,
	} {
		p := rangeAggPlan(q)
		if p == nil {
			t.Fatalf("%s: does not parse", q)
		}
		if got := HoldsParsedLabelDeviation(p); got != want {
			t.Errorf("%s: got %v, want %v", q, got, want)
		}
	}
	if HoldsParsedLabelDeviation(nil) {
		t.Error("a nil plan holds no deviation")
	}
}
