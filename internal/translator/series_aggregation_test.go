package translator

import (
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// conformance: metric-series-identity
// count/min/max/avg of a range aggregation read one value per Loki series, so
// the inner stats pipe keeps the series identity and the outer pipe
// aggregates those values. sum stays a single pipe: summing the values of the
// series of a group is the same as counting their rows.
func TestSeriesLevelOuterAggregationsKeepSeriesIdentity(t *testing.T) {
	for _, tc := range []struct{ logql, want string }{
		{
			`count by (pod) (count_over_time({app="x"}[1m]))`,
			`app:="x" | stats by (pod, _stream, level) count() as __lvp_inner | stats by (pod) count()`,
		},
		{
			`max by (pod) (count_over_time({app="x"}[1m]))`,
			`app:="x" | stats by (pod, _stream, level) count() as __lvp_inner | stats by (pod) max(__lvp_inner)`,
		},
		{
			`avg by (pod) (bytes_over_time({app="x"}[1m]))`,
			`app:="x" | stats by (pod, _stream, level) sum_len(_msg) as __lvp_inner | stats by (pod) avg(__lvp_inner)`,
		},
		{
			`min(count_over_time({app="x"}[1m]))`,
			`app:="x" | stats by (_stream, level) count() as __lvp_inner | stats min(__lvp_inner)`,
		},
		{
			`count(count_over_time({app="x"}[1m]))`,
			`app:="x" | stats by (_stream, level) count() as __lvp_inner | stats count()`,
		},
		{
			// With a parser stage the identity is the stream: the keys of
			// `| json` and `| logfmt` are known only once a line is read, so
			// Loki's per-parsed-label series are a documented deviation.
			`count by (pod) (count_over_time({app="x"} | json [1m]))`,
			`app:="x" | unpack_json | stats by (pod, _stream) count() as __lvp_inner | stats by (pod) count()`,
		},
		{
			// Counting series does not read the per-second value.
			`count by (pod) (rate({app="x"}[1m]))`,
			`app:="x" | stats by (pod, _stream, level) count() as __lvp_inner | stats by (pod) count()`,
		},
		{
			`max by (pod) (rate({app="x"}[1m]))`,
			`app:="x" | stats by (pod, _stream, level) count() as __lvp_inner | math __lvp_inner/60 as __lvp_rate | stats by (pod) max(__lvp_rate)`,
		},
		{
			// `without` keeps the identity in the outer pipe: the proxy drops
			// the excluded labels and aggregates the rows that remain.
			`count without (pod) (count_over_time({app="x"}[1m]))`,
			`app:="x" | stats by (_stream, level) count() as __lvp_inner | stats by (_stream, level) count()` + WithoutMarkerSuffix + `count:pod`,
		},
		{
			`max without (pod) (count_over_time({app="x"}[1m]))`,
			`app:="x" | stats by (_stream, level) count() as __lvp_inner | stats by (_stream, level) max(__lvp_inner)` + WithoutMarkerSuffix + `max:pod`,
		},
		{
			// sum without keeps the single pipe it always had.
			`sum without (pod) (count_over_time({app="x"}[1m]))`,
			`app:="x" | stats count()` + WithoutMarkerSuffix + `sum:pod`,
		},
		{
			`max by (pod) (max_over_time({app="x"} | unwrap d [1m]))`,
			`app:="x" ` + translate.UnwrapStreamLabelDrop("d") + UnwrapGateForStored("d", "") + ` | stats by (pod, _stream, level) max(__lvp_v) as __lvp_inner | stats by (pod) max(__lvp_inner)`,
		},
		{
			// sum aggregates rows, so it keeps the single stats pipe.
			`sum by (pod) (count_over_time({app="x"}[1m]))`,
			`app:="x" | stats by (pod) count()`,
		},
	} {
		got, err := TranslateLogQL(tc.logql)
		got = withoutDetectedLevelShape(got)
		if err != nil || got != tc.want {
			t.Errorf("%s:\n got %s (%v)\nwant %s", tc.logql, got, err, tc.want)
		}
	}
}

func TestJoinByLabels(t *testing.T) {
	for _, tc := range []struct{ by, identity, want string }{
		{"pod", "_stream, level", "pod, _stream, level"},
		{"", "_stream", "_stream"},
		{"pod, _stream", "_stream, level", "pod, _stream, level"},
		{emptyByGrouping, "_stream, level", emptyByGrouping},
	} {
		if got := joinByLabels(tc.by, tc.identity); got != tc.want {
			t.Errorf("joinByLabels(%q, %q) = %q, want %q", tc.by, tc.identity, got, tc.want)
		}
	}
}

// conformance: semantics/unwrap-stream-label-dropped-from-series
func TestDropsUnwrapStreamLabel(t *testing.T) {
	for _, tc := range []struct {
		query, by, outer string
		want             bool
	}{
		{`sum_over_time({app="a"} | unwrap n [5m])`, "", "", true},
		{`max(max_over_time({app="a"} | unwrap n [5m]))`, "", "max", false},
		{`sum_over_time({app="a"} | unwrap n [5m])`, "_stream", "", true},
		{`sum_over_time({app="a"} | unwrap n [5m])`, "pod, _stream, level", "", true},
		{`sum_over_time({app="a"} | unwrap n [5m])`, "pod", "", false},
		{`sum_over_time({app="a"} | unwrap n [5m])`, emptyByGrouping, "", false},
		{`sum_over_time({app="a"} | json | unwrap n [5m])`, "", "", false},
		{`sum_over_time({app="a"} | logfmt | unwrap n [5m])`, "_stream", "", false},
		// The names of the grouping: the last one, leading spaces, and what is not exactly the stream.
		{`sum_over_time({app="a"} | unwrap n [5m])`, "pod,_stream", "", true},
		{`sum_over_time({app="a"} | unwrap n [5m])`, "_stream,pod", "", true},
		{`sum_over_time({app="a"} | unwrap n [5m])`, "pod,   _stream", "", true},
		{`sum_over_time({app="a"} | unwrap n [5m])`, "pod, _stream ", "", false},
		{`sum_over_time({app="a"} | unwrap n [5m])`, "_streams", "", false},
		{`sum_over_time({app="a"} | unwrap n [5m])`, "pod,", "", false},
		{`sum_over_time({app="a"} | unwrap n [5m])`, ",_stream", "", true},
		{`sum_over_time({app="a"} | unwrap n [5m])`, `"_stream"`, "", false},
	} {
		if got := dropsUnwrapStreamLabel(tc.query, tc.by, tc.outer); got != tc.want {
			t.Errorf("dropsUnwrapStreamLabel(%q, %q) = %v, want %v", tc.query, tc.by, got, tc.want)
		}
	}
}
