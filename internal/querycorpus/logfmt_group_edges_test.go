package querycorpus_test

import (
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The first assignment, hinted fallback and stream ownership must agree on
// both sides of the left-open boundary, with steps below, at and above the range.
// conformance: semantics/logfmt-duplicate-key-first-wins
func TestLogfmtGroupEdgesMatchLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	const path = "testdata/logfmt-group-edges-loki-diff.jsonl.gz"
	var queries []metricQuery
	for i, line := range []string{
		"zone_code=east zone.code=west", "zone.code=east zone_code=west", "x=1 zone.code=east zone_code=west",
		`zone.code="north east" zone_code=west`, "zone.code= zone_code=west", "zone.code=east broken=",
		"zone.code=east a=b=c", "zoneécode=north zone_code=west", "zone_code=south zone_code=west",
		"zone_code=east", "zone_code=west", "x=1", "zone.code=east lvpFirstGroup=bogus",
		"zone.code=west __error__=error", "bad==pair zone.code=east", "zone.code=east zone_code=west",
	} {
		app := fmt.Sprintf("edge%d", i)
		labels := map[string]string{"app": app, "service_name": app}
		if i == 9 || i == 10 {
			labels["zone_code"] = "stored"
		}
		if i == 15 {
			labels["lvpFirstGroup"] = "stale"
			labels["lvpFirstStream"] = "stale"
		}
		fix := metricFixture{Streams: []map[string]string{labels}}
		for j, offset := range []time.Duration{-10 * time.Minute, -10*time.Minute + 1, -5 * time.Minute, -5*time.Minute + 1, -1, 0} {
			msg := line
			if j == 2 || j == 4 {
				msg = "zone_code=south zone.code=north"
			}
			fix.Entries = append(fix.Entries, metricEntry{TS: metricEnd.Add(offset).UnixNano(), Line: msg, Metadata: map[string]string{"detected_level": "info"}})
		}
		for _, flags := range []string{" --strict", ""} {
			q := fmt.Sprintf(`sum by (zone_code) (count_over_time({app="%s"} | logfmt%s [5m]))`, app, flags)
			plan, err := planOfText(q)
			if err != nil {
				t.Fatal(err)
			}
			var reqs []metricRequest
			for _, req := range metricRequests(q, 5*time.Minute) {
				if req.instant {
					continue
				}
				reqs = append(reqs, req)
				req.kind += " lowering off"
				req.loweringOff = true
				reqs = append(reqs, req)
			}
			queries = append(queries, metricQuery{q: q, id: queryID("logql", q), plan: plan, fix: fix, reqs: reqs, httpReceipts: true, maxSeries: 500})
		}
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, path, queries)
	}
	errors, values := checkErrorDifferential(t, path, queries, nil)
	t.Logf("%d errors and %d values", errors, values)
	if errors == 0 || values == 0 || len(queries) != 32 {
		t.Fatalf("incomplete differential: %d queries, %d errors, %d values", len(queries), errors, values)
	}
}
