package proxy

import (
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// TestVectorChainNestedWithoutMatchesLoki: a sum, min or max over a `sum without` of an unwrapped label after a parser
// is a vector chain (lower.VectorChainOf): the proxy answers the `sum without` at the root and folds the outer level
// over that answer at each step. Its answers equal Loki's recorded engine answers over the same rows on an instant
// query, a tumbling window and a sliding one (the sliding answer is the case origin/main got wrong).
//
// conformance: semantics/nested-aggregation-outer-by-native-routes
func TestVectorChainNestedWithoutMatchesLoki(t *testing.T) {
	for _, q := range []string{
		`min(sum without (pod) (min_over_time({app="uw"} | logfmt amount | unwrap amount [5m])))`,
		`max(sum without (pod) (max_over_time({app="uw"} | logfmt amount | unwrap amount [5m])))`,
		`sum by (ns) (sum without (pod) (max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m])))`,
	} {
		for _, mode := range extractionListModes {
			t.Run(mode.name+"/"+q, func(t *testing.T) {
				_, answer := runExtractionListShape(t, q, mode)
				got := extractionListPoints(t, answer)
				rows, end := extractionListFixture()
				start, step := end, time.Duration(0)
				if mode.step != "" {
					seconds, _ := strconv.Atoi(mode.step)
					start, step = end-900e9, time.Duration(seconds)*time.Second
				}
				set := oraclerun.EngineDataSet{
					Streams:  engineStreams(rows, func(r vlemu.Row) (string, map[string]string) { return r.Msg, nil }),
					Requests: []oraclerun.EngineRequest{lokiMetricRequest("q", q, start, end, step)},
				}
				points, labels := lokiMetricPoints(t, q, lokiEngineAnswerOf(t, "vector_chain_nested_without", set))
				want := map[string]map[int64]float64{}
				for key, series := range points {
					group := chainLabelText(labels[key])
					want[group] = map[int64]float64{}
					for ns, v := range series {
						want[group][ns/1e9] = v
					}
				}
				if len(got) != len(want) {
					t.Fatalf("got %d series %v, Loki %d %v", len(got), got, len(want), want)
				}
				for group, series := range want {
					if !sameSeconds(got[group], series) {
						t.Fatalf("series %s: got %v, Loki %v", group, got[group], series)
					}
				}
			})
		}
	}
}

// extractionListPoints reads runExtractionListShape's answer text as series (labels as `{k=v,...}`) -> second -> value.
func extractionListPoints(t *testing.T, answer string) map[string]map[int64]float64 {
	t.Helper()
	_, list, ok := strings.Cut(answer, " series: ")
	if !ok {
		t.Fatalf("answer %q", answer)
	}
	out := map[string]map[int64]float64{}
	for _, series := range strings.Split(list, "; ") {
		fields := strings.Fields(series)
		points := map[int64]float64{}
		for _, f := range fields[1:] {
			ts, v, _ := strings.Cut(f, "=")
			sec, err1 := strconv.ParseFloat(ts, 64)
			val, err2 := strconv.ParseFloat(v, 64)
			if err1 != nil || err2 != nil {
				t.Fatalf("point %q", f)
			}
			points[int64(sec)] = val
		}
		out[fields[0]] = points
	}
	return out
}

// chainLabelText writes labels as runExtractionListShape does: `{k=v,...}`, sorted.
func chainLabelText(labels map[string]string) string {
	names := make([]string, 0, len(labels))
	for k, v := range labels {
		names = append(names, k+"="+v)
	}
	sort.Strings(names)
	return "{" + strings.Join(names, ",") + "}"
}

func sameSeconds(a, b map[int64]float64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if w, ok := b[k]; !ok || v != w {
			return false
		}
	}
	return true
}
