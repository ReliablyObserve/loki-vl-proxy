package querycorpus_test

import (
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// How Loki adds the series of a `sum` over a `rate`. Over sixty streams that write a line every few seconds, so
// that the counts of a five-minute window differ stream by stream and the sum of the per-stream quotients rounds
// otherwise than the quotient of the summed counts, Loki's engine answered (recorded, 31 points of each query) the
// quotient of the summed counts at every point: `sum without (pod) (rate(... | logfmt [5m]))`, the same without the
// parser stage, and `sum by (app) (rate(... | logfmt [5m]))`. Adding the per-stream quotients in stream order matched
// 12 of 31 points, in reverse order 13, and a compensated (Kahan) sum 28. A route that divides each stream's count and
// then adds the quotients (the handlers' sum over a rate, and a rate under a `without` folded in the proxy) writes
// other last digits.
//
// The answers are recorded (LVP_RUN_ORACLES=1 records them again); the test checks Loki's recorded values against the
// formulas, and holds the finding the open case names.
//
// conformance: semantics/sum-of-rate-divides-the-summed-count-once
func TestLokiSumOfRateDividesTheSummedCountOnce(t *testing.T) {
	const pods = 60
	var fix metricFixture
	from := metricEnd.Add(-40 * time.Minute)
	for k := 0; k < pods; k++ {
		fix.Streams = append(fix.Streams, map[string]string{"app": "rw", "pod": "p" + strconv.Itoa(k), "service_name": "rw"})
	}
	for k := 0; k < pods; k++ {
		gap := time.Duration(5+k%17*3+k/17) * time.Second
		for at := from.Add(time.Duration(k*137) * time.Millisecond); !at.After(metricEnd); at = at.Add(gap) {
			fix.Entries = append(fix.Entries, metricEntry{Stream: k, TS: at.UnixNano(), Line: "level=info path=/x"})
		}
	}
	queries := []string{
		`sum without (pod) (rate({app="rw"} | logfmt [5m]))`,
		`sum without (pod) (rate({app="rw"} [5m]))`,
		`sum by (app) (rate({app="rw"} | logfmt [5m]))`,
	}
	start, end := metricEnd.Add(-30*time.Minute), metricEnd
	path := filepath.Join("testdata", "sum-of-rate-loki.json")
	recorded := map[string]json.RawMessage{}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		var reqs []oraclerun.EngineRequest
		for i, q := range queries {
			form := url.Values{"query": {q}, "start": {fmt.Sprint(start.UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
			reqs = append(reqs, oraclerun.EngineRequest{ID: strconv.Itoa(i), Form: form.Encode()})
		}
		ans, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{{Streams: fix.lokiStreams(), Requests: reqs}})
		if err != nil {
			t.Fatal(err)
		}
		for i := range queries {
			recorded[strconv.Itoa(i)] = ans[strconv.Itoa(i)].Body
		}
		out, _ := json.MarshalIndent(recorded, "", " ")
		if err := os.WriteFile(path, append(out, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v: record it with LVP_RUN_ORACLES=1", err)
	}
	if err := json.Unmarshal(raw, &recorded); err != nil {
		t.Fatal(err)
	}
	count := func(k int, ts time.Time) float64 {
		n := 0
		for _, e := range fix.Entries {
			if e.Stream == k && e.TS > ts.Add(-5*time.Minute).UnixNano() && e.TS <= ts.UnixNano() {
				n++
			}
		}
		return float64(n)
	}
	for i, q := range queries {
		var body struct {
			Data struct {
				Result []struct {
					Values [][2]interface{}
				}
			}
		}
		if err := json.Unmarshal(recorded[strconv.Itoa(i)], &body); err != nil || len(body.Data.Result) != 1 {
			t.Fatalf("%s: %v %.200s", q, err, recorded[strconv.Itoa(i)])
		}
		var points, single, plain int
		for _, v := range body.Data.Result[0].Values {
			ts := time.Unix(int64(v[0].(float64)), 0)
			got, _ := strconv.ParseFloat(v[1].(string), 64)
			var total, sum float64
			for k := 0; k < pods; k++ {
				c := count(k, ts)
				total += c
				sum += c / 300
			}
			points++
			if got == total/300 {
				single++
			}
			if got == sum {
				plain++
			}
		}
		if single != points {
			t.Errorf("%s: Loki's value is the summed counts divided once at %d of %d points", q, single, points)
		}
		if plain == points {
			t.Errorf("%s: the sum of the per-stream quotients matches at every point: the fixture no longer tells the formulas apart", q)
		}
	}
}
