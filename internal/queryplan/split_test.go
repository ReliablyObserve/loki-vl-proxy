package queryplan

import (
	"slices"
	"testing"
)

// conformance: semantics/ungrouped-mixed-parser-sum-filter
func TestSplitCuts(t *testing.T) {
	const sec = int64(1e9)
	for _, tc := range []struct {
		name                      string
		first, last, step, offset int64
		want                      []int64
	}{
		{"3 h from 00:25 in minutes", 25, 239, 60 * sec, 0, []int64{60, 120, 180}},
		{"inside one hour", 70, 100, 60 * sec, 0, nil},
		{"aligned hour", 60, 119, 60 * sec, 0, nil},
		{"straddling bucket starts the later cell", 3, 40, 420 * sec, 0, []int64{9, 18, 26, 35}},
		{"single bucket tail is not a cut", 0, 60, 60 * sec, 0, nil},
		{"empty", 5, 5, 60 * sec, 0, nil},
	} {
		if got := SplitCuts(tc.first, tc.last, tc.step, tc.offset, 0); !slices.Equal(got, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
}
