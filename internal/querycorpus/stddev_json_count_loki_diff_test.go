package querycorpus_test

import (
	"fmt"
	"net/url"
	"os"
	"strconv"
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

// Six streams fail at the first evaluation and 34 more later, at each range of the F3 shape of bench/ab/shapes.json
// and in its instant form.
// Loki names one of the six, another one on identical requests (the recording asks each request again and again and
// keeps one complete answer per series Loki names), so no two answers need be equal, Loki's own included. The proxy's
// answer must be, to the byte, one Loki gives: it names a series of the first failing step, with the complete answer Loki
// gives for that series.
//
// conformance: quality/stddev-json-count-pipeline-error-text
func TestStddevJSONCountSeveralFailingStreamsMatchLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	const q = `stddev(count_over_time({env="production"} | json [5m]))`
	const path = "testdata/stddev-json-count-several-streams-loki-diff.jsonl.gz"
	const failing = 6
	p, err := planOfText(q)
	if err != nil {
		t.Fatal(err)
	}
	mq := metricQuery{q: q, id: queryID("logql", q), plan: p, httpReceipts: true}
	for i := range 40 {
		mq.fix.Streams = append(mq.fix.Streams, map[string]string{
			"env": "production", "app": "worker-service", "service_name": "worker-service",
			"cluster": "us-east-1", "container": "worker", "namespace": "prod", "level": "info",
			"pod": fmt.Sprintf("worker-%d", i),
		})
	}
	for _, hours := range []int{24, 6, 3, 1} {
		start := metricEnd.Add(-time.Duration(hours) * time.Hour)
		for i := range mq.fix.Streams {
			offset := time.Duration(10+5*i) * time.Second
			if i >= 40-failing {
				offset = -time.Duration(30+i) * time.Second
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
	// The instant request, over the last five minutes: the same six streams fail there, and no other has a line.
	for i := 40 - failing; i < 40; i++ {
		mq.fix.Entries = append(mq.fix.Entries, metricEntry{
			Stream: i, TS: metricEnd.Add(-time.Duration(30+i) * time.Second).UnixNano(),
			Line: `level=info msg="job completed"`, Metadata: map[string]string{"detected_level": "info"},
		})
	}
	instant := url.Values{"query": {q}, "time": {strconv.FormatInt(metricEnd.UnixNano(), 10)}}
	for _, off := range []bool{false, true} {
		mq.reqs = append(mq.reqs, metricRequest{kind: fmt.Sprintf("instant lowering=%t", !off), form: instant, instant: true, loweringOff: off})
	}
	queries := []metricQuery{mq}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, path, queries)
	}
	rec := readMetricAnswersFrom(t, path)[q]
	if rec == nil {
		t.Fatal("no recording")
	}
	for kind, loki := range rec.Loki {
		named := map[string]bool{}
		for _, a := range lokiAnswers(loki) {
			named[namedSeries(a.Error)] = true
		}
		if loki.FirstStep == nil || len(loki.FirstStep.Series) != failing || len(named) != failing {
			t.Errorf("%s: Loki's identical requests name %d series (first step %+v), want each of the %d that fail first",
				kind, len(named), loki.FirstStep, failing)
		}
	}
	runs := 0
	for _, prof := range diffProfiles() {
		for _, mr := range mq.reqs {
			run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
			if missing := answerRequests(run.missing); len(missing) > 0 {
				t.Fatalf("%s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, missing[0])
			}
			if _, how := compareMetricLoki(q, rec.Loki[mr.kind], run); !how.pipeline || !how.firstStep || !how.sameSeriesSame {
				t.Errorf("%s %s: answers %d %q, no answer of Loki for a series of its first failing step", prof.name, mr.kind, run.status, run.body)
			}
			runs++
		}
	}
	if runs != 36 {
		t.Fatalf("compared %d runs, want 36", runs)
	}
}
