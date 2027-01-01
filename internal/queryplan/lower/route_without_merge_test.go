package lower

import (
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// PushedFoldMerge names the merge of a single `without` level over a range aggregation, read from the plan in every
// spelling, and none where the groups VictoriaLogs folds cannot be combined from the answer: an avg, a level above,
// a binary operation, a `by` level.
//
// conformance: semantics/without-pushdown-derived-label-merge
func TestPushedFoldMerge(t *testing.T) {
	for _, tc := range []struct {
		q    string
		want FoldMerge
	}{
		{`sum without (pod) (count_over_time({a="b"}[1m]))`, FoldMerge{Op: logql.VectorSum}},
		{`SUM WITHOUT (pod) (RATE({a="b"}[1m]))`, FoldMerge{Op: logql.VectorSum, Per: time.Minute}},
		{`sum(bytes_rate({a="b"}[30s])) without (pod)`, FoldMerge{Op: logql.VectorSum, Per: 30 * time.Second}},
		{`sum(bytes_over_time({a="b"}[1m])) without (pod, zone)`, FoldMerge{Op: logql.VectorSum}},
		{`count without (pod) (rate({a="b"}[1m]))`, FoldMerge{Op: logql.VectorSum}},
		{`max without (pod) (count_over_time({a="b"} |= "x" [1m]))`, FoldMerge{Op: logql.VectorMax}},
		{`min without (pod) (rate({a="b"}[1m]))`, FoldMerge{Op: logql.VectorMin}},
		{`avg without (pod) (count_over_time({a="b"}[1m]))`, FoldMerge{}},
		{`stddev without (pod) (count_over_time({a="b"}[1m]))`, FoldMerge{}},
		{`sum without (pod) (absent_over_time({a="b"}[1m]))`, FoldMerge{}},
		{`sum by (app) (sum without (pod) (count_over_time({a="b"}[1m])))`, FoldMerge{}},
		{`sum without (pod) (count_over_time({a="b"}[1m])) / 2`, FoldMerge{}},
		{`sum by (pod) (count_over_time({a="b"}[1m]))`, FoldMerge{}},
		{`sum(count_over_time({a="b"}[1m]))`, FoldMerge{}},
		{`count_over_time({a="b"}[1m])`, FoldMerge{}},
	} {
		got, ok := PushedFoldMerge(planOf(t, tc.q).Root)
		if got != tc.want || ok != (tc.want != FoldMerge{}) {
			t.Errorf("%s: %+v %v, want %+v", tc.q, got, ok, tc.want)
		}
	}
}
