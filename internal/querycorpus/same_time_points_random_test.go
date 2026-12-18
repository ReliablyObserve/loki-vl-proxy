package querycorpus_test

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Loki writes the points of one time in a series, and the elements of one label set in an instant answer, in an
// order of their own each request: two groups that one label set names (a `| logfmt --keep-empty` key without a
// value beside lines without the key, under `sum without` or label_replace, which write the series without the empty
// label) come out of Loki's map of the step's series. The same request over the same data, asked again and again of
// the Loki engine oracle, writes those points in more than one order and the same points every time. Each answer of
// a request is otherwise one: the series, their order, the times and the values. An instant sort writes the elements
// of one value in an order of its own each request too, and so does an instant sort_desc (a range sort is ordered by
// label set).
//
// conformance: quality/same-time-points-order-at-random
func TestLokiSameTimePointsOrderIsRandom(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs the Loki engine oracle: LVP_RUN_ORACLES=1")
	}
	const s, runs = int64(1_000_000_000), 40
	var entries []oraclerun.EngineEntry
	for i, line := range []string{`n=1 e=`, `n=1 e=`, `n=1`, `n=2 e=`, `n=2`, `n=2`, `n=2`} {
		entries = append(entries, oraclerun.EngineEntry{TS: (110 + int64(i)) * s, Line: line})
	}
	var ties []oraclerun.EngineEntry
	for i := 0; i < 6; i++ {
		ties = append(ties, oraclerun.EngineEntry{TS: (110 + int64(i)) * s, Line: fmt.Sprintf("k=%d", i)})
	}
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{
		{Labels: map[string]string{"app": "a"}, Entries: entries},
		{Labels: map[string]string{"app": "b"}, Entries: ties},
	}}
	queries := []string{
		`sum without (app) (count_over_time({app="a"} | logfmt --keep-empty [1m]))`,
		`label_replace(count_over_time({app="a"} | logfmt --keep-empty [1m]), "dst", "$1", "n", "(.*)")`,
		// An instant sort keeps elements of one value in the order of its map of series: here every series counts 1.
		`sort(count_over_time({app="b"} | logfmt [1m]))`,
		// sort_desc keeps elements of one value in that order too.
		`sort_desc(count_over_time({app="b"} | logfmt [1m]))`,
	}
	for k, q := range queries {
		for r := 0; r < runs; r++ {
			set.Requests = append(set.Requests,
				oraclerun.EngineRequest{ID: fmt.Sprintf("%d-range-%d", k, r), Form: url.Values{"query": {q}, "start": {"0"}, "end": {"240"}, "step": {"60"}}.Encode()},
				oraclerun.EngineRequest{ID: fmt.Sprintf("%d-instant-%d", k, r), Instant: true, Form: url.Values{"query": {q}, "time": {"120"}}.Encode()})
		}
	}
	answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
	if err != nil {
		t.Fatal(err)
	}
	for k, q := range queries {
		for _, kind := range []string{"range", "instant"} {
			orders := map[string]int{}
			first := answers[fmt.Sprintf("%d-%s-0", k, kind)]
			for r := 0; r < runs; r++ {
				a := answers[fmt.Sprintf("%d-%s-%d", k, kind, r)]
				if a.Status != 200 {
					t.Fatalf("%s %s: Loki %d %q", kind, q, a.Status, a.Error)
				}
				if _, same, diff := compareResultOrder(first.Body, a.Body, strings.HasPrefix(q, "sort")); !same {
					t.Fatalf("%s %s: two answers differ beyond the order of one time's points: %s", kind, q, diff)
				}
				orders[string(a.Body)]++
			}
			if len(orders) < 2 && (!strings.HasPrefix(q, "sort") || kind != "range") {
				t.Errorf("%s %s: %d identical requests wrote one order: %s", kind, q, runs, first.Body)
			}
			t.Logf("%s %s: %d requests wrote %d orders", kind, q, runs, len(orders))
		}
	}
}
