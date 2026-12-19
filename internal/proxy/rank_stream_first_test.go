package proxy

import "testing"

// A ranking over a max, min, avg or count by labels ranks the series of that aggregation: its stats count each
// stream first and combine the streams in a stats pipe of their own, which the ranked range route's window stats do
// not read, so the route leaves such an operand to the stats route (which answers the combining level) and the
// ranking runs on its series. A bare range function and a without keep the ranked route: their series are the
// streams' own.
//
// conformance: semantics/rank-over-stream-first-aggregation-range
func TestCombinesStreamSeriesLeavesTheStreamFirstOperand(t *testing.T) {
	stream := []string{"env", "_stream", "level", "detected_level"}
	for _, tc := range []struct {
		operand string
		groupBy []string
		want    bool
	}{
		{`max by (env) (count_over_time({app="api"}[1h]))`, stream, true},
		{`max(count_over_time({app="api"}[1h]))`, []string{"_stream", "level", "detected_level"}, true},
		// The other operations stay on the route: no recorded row holds them.
		{`min by (env) (rate({app="api"}[1h]))`, stream, false},
		{`count(count_over_time({app="api"}[1h]))`, []string{"_stream", "level", "detected_level"}, false},
		// A sum adds the streams up: the ranked route reads an ungrouped one as the sum of every stream.
		{`sum(rate({app="api"}[1h]))`, []string{"_stream"}, false},
		// The stats group by the labels alone: nothing is combined after them.
		{`sum by (env) (count_over_time({app="api"}[1h]))`, []string{"env"}, false},
		// The streams' own series.
		{`count_over_time({app="api"}[1h])`, []string{"_stream", "level", "detected_level"}, false},
		{`sum without (pod) (count_over_time({app="api"}[1h]))`, []string{"_stream", "level", "detected_level"}, false},
		{`max by (env) (count_over_time({app="api"}[1h])`, stream, false}, // unparsable
	} {
		if got := combinesStreamSeries(tc.operand, tc.groupBy); got != tc.want {
			t.Errorf("%s by %v: combinesStreamSeries %v, want %v", tc.operand, tc.groupBy, got, tc.want)
		}
	}
}
