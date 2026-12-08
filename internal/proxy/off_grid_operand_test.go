package proxy

import (
	"context"
	"net/http/httptest"
	"testing"
)

// A fold over a label_replace call is not served under a join whose bounds an offset moved off the step's multiples,
// at a step longer than its range; everywhere else it is (offGridBinaryOperand).
//
// conformance: semantics/binary-offset-step-over-range-grid
func TestOffGridBinaryOperandOnlyUnderAnOffGridJoin(t *testing.T) {
	const fold = `sum by (n) (label_replace(sum by (app) (count_over_time({job="ok"}[1m] offset 5m)), "n", "$1", "app", "(.*)"))`
	for _, c := range []struct {
		name  string
		step  string
		shift bool
		want  bool
	}{
		{"off-grid join, step over the range", "180", true, true},
		{"off-grid join, step equal to the range", "60", true, false},
		{"no join mark", "180", false, false},
	} {
		r := httptest.NewRequest("GET", "/loki/api/v1/query_range?step="+c.step, nil)
		if c.shift {
			r = r.WithContext(context.WithValue(r.Context(), offGridJoinKey{}, true))
		}
		if got := offGridBinaryOperand(r, resolvedPlan(fold)); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
	}
	// The join marks its operands only for an offset that is no multiple of the step.
	for _, c := range []struct {
		step string
		want bool
	}{{"180", true}, {"60", false}} {
		r := httptest.NewRequest("GET", "/loki/api/v1/query_range?start=0&end=3600000000000&step="+c.step, nil)
		r = alignBinaryRangeRequest(r.WithContext(withEvaluationShift(r.Context(), 300e9)))
		if got, _ := r.Context().Value(offGridJoinKey{}).(bool); got != c.want {
			t.Errorf("offset 5m at step %s: marked %v, want %v", c.step, got, c.want)
		}
	}
}
