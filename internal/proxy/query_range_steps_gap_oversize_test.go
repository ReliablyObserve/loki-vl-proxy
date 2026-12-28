package proxy

import (
	"net/http/httptest"
	"testing"
)

// A moved window of a root answer with many series is not asked for its gaps: each gap's answer is held whole and
// answers the operand bound's 400 when it passes -binary-metric-max-operand-samples, and the window is read again.
//
// conformance: semantics/unwrap-bare-root-sum-series
func TestQueryStepsGapsOversize(t *testing.T) {
	p := &Proxy{}
	chunk := func(series int, last int64) map[int64]*statsExtentChunk {
		c := &statsExtentChunk{from: 0, to: last}
		for i := 0; i < series; i++ {
			c.series = append(c.series, &statsExtentSeries{points: []statsExtentPoint{{k: last - 1}, {k: last}}})
		}
		// A series that ended before the last stored step holds no sample in the gaps.
		c.series = append(c.series, &statsExtentSeries{points: []statsExtentPoint{{k: 3}}})
		return map[int64]*statsExtentChunk{0: c}
	}
	r := httptest.NewRequest("GET", "/loki/api/v1/query_range", nil)
	for _, tc := range []struct {
		name   string
		chunks map[int64]*statsExtentChunk
		gaps   [][2]int64
		want   bool
	}{
		{"many series, many missing steps", chunk(50_000, 700), [][2]int64{{701, 732}}, true},
		{"many series, one missing step", chunk(50_000, 700), [][2]int64{{701, 701}}, false},
		{"few series, many missing steps", chunk(500, 700), [][2]int64{{701, 732}}, false},
		{"gaps add up", chunk(50_000, 700), [][2]int64{{701, 710}, {720, 730}}, true},
		{"nothing stored", nil, [][2]int64{{0, 700}}, false},
	} {
		if got := p.queryStepsGapsOversize(r, tc.chunks, tc.gaps); got != tc.want {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
