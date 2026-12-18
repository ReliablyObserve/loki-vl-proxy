package querycorpus_test

import (
	"fmt"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The first evaluation sees exactly one failing stream. Later evaluations
// see many more, and an unordered read can return one of them first.
//
// conformance: quality/stddev-json-count-pipeline-error-text
func TestStddevJSONCountFirstWindowMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	const q = `stddev(count_over_time({env="production"} | json [5m]))`
	const path = "testdata/stddev-json-count-first-window-loki-diff.jsonl.gz"
	p, err := planOfText(q)
	if err != nil {
		t.Fatal(err)
	}
	mq := metricQuery{q: q, id: queryID("logql", q), plan: p, httpReceipts: true}
	// The engine fixture bypasses ingest. Supply the stream labels sent by the generator.
	for i := range 40 {
		mq.fix.Streams = append(mq.fix.Streams, map[string]string{
			"env": "production", "app": "worker-service", "service_name": "worker-service",
			"cluster": "us-east-1", "container": "worker", "namespace": "prod", "level": "info",
			"pod": fmt.Sprintf("worker-%d", i),
		})
	}
	for _, hours := range []int{24, 6, 3} {
		start := metricEnd.Add(-time.Duration(hours) * time.Hour)
		for i := range mq.fix.Streams {
			offset := time.Duration(10+5*i) * time.Second
			if i == 39 {
				offset = -30 * time.Second
			}
			mq.fix.Entries = append(mq.fix.Entries, metricEntry{
				Stream: i, TS: start.Add(offset).UnixNano(),
				Line: `level=info msg="job completed"`, Metadata: map[string]string{"detected_level": "info"},
			})
		}
		form := url.Values{"query": {q}, "start": {start.Format(time.RFC3339)}, "end": {metricEnd.Format(time.RFC3339)}, "step": {"60"}}
		for _, align := range []bool{false, true} {
			for _, off := range []bool{false, true} {
				mq.reqs = append(mq.reqs, metricRequest{
					kind: fmt.Sprintf("%dh aligned=%t lowering=%t", hours, align, !off),
					form: form, align: align, loweringOff: off,
				})
			}
		}
	}
	queries := []metricQuery{mq}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, path, queries)
	}
	errors, values := checkErrorDifferential(t, path, queries, nil)
	if errors != 24 || values != 0 {
		t.Fatalf("got %d errors and %d values, want 24 exact errors", errors, values)
	}
}
