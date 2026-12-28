package querycorpus_test

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The first request on a replica has no stream label inventory. Exercise both
// translations against the same stored rows, including a stored field that
// shadows the stream tag and two groups whose instant order must be stable.
//
// conformance: semantics/logfmt-count-by-level-windows
func TestBareLogfmtLevelCountMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	const path = "testdata/logfmt-level-count-loki-diff.jsonl.gz"
	var queries []metricQuery
	for _, tc := range []struct{ service, stream, meta string }{
		{"cache-redis", "debug", ""}, {"parsed", "", ""}, {"metadata", "", "warn"}, {"shadow", "debug", "warn"},
	} {
		q := fmt.Sprintf(`sum by (level) (count_over_time({service_name="%s"} | logfmt [1m]))`, tc.service)
		plan, err := planOfText(q)
		if err != nil {
			t.Fatal(err)
		}
		mq := metricQuery{q: q, id: queryID("logql", q), plan: plan}
		labels := map[string]string{"service_name": tc.service}
		if tc.stream != "" {
			labels["level"] = tc.stream
		}
		mq.fix.Streams = []map[string]string{labels}
		for _, age := range []time.Duration{60, 45, 30, 10} {
			entry := metricEntry{TS: metricEnd.Add(-age * time.Second).UnixNano(), Line: "level=info msg=miss"}
			if age == 30 {
				entry.Line = "level=debug msg=hit"
			}
			if tc.meta != "" {
				entry.Metadata = map[string]string{"level": tc.meta}
			}
			mq.fix.Entries = append(mq.fix.Entries, entry)
		}
		for _, shape := range []string{"range", "shift", "instant"} {
			form := url.Values{"query": {q}}
			end := metricEnd
			if shape == "shift" {
				end = end.Add(5 * time.Second)
			}
			if shape == "instant" {
				form.Set("time", end.Format(time.RFC3339))
			} else {
				form.Set("start", end.Add(-time.Minute).Format(time.RFC3339))
				form.Set("end", end.Format(time.RFC3339))
				form.Set("step", "5")
			}
			for _, off := range []bool{false, true} {
				mq.reqs = append(mq.reqs, metricRequest{kind: fmt.Sprintf("%s lowering=%t", shape, !off), form: form, instant: shape == "instant", loweringOff: off})
			}
		}
		queries = append(queries, mq)
	}
	compareLevelCounts(t, path, queries)
}

// The windows of issue #2206 on the 5s step it reports: 1h, where Loki answered one group and the proxy two, and the 3h
// control, over a line every 40s. Each level a line can hold (stream, parsed, structured metadata, a metadata level
// beside the stream's) is a service of its own. The operand, the count before the outer grouping, is compared too:
// every label of its series and the order of the series are Loki's, so equal groups are not equal by their sums only.
//
// conformance: semantics/logfmt-count-by-level-windows
func TestBareLogfmtLevelCountWindowsMatchLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	var queries []metricQuery
	for _, tc := range []struct{ service, stream, meta string }{
		{"cache-redis", "debug", ""}, {"parsed", "", ""}, {"metadata", "", "warn"}, {"shadow", "debug", "warn"},
	} {
		var fix metricFixture
		labels := map[string]string{"service_name": tc.service}
		if tc.stream != "" {
			labels["level"] = tc.stream
		}
		fix.Streams = []map[string]string{labels}
		for i, age := 0, 3*time.Hour+time.Minute; age > 0; i, age = i+1, age-40*time.Second {
			entry := metricEntry{TS: metricEnd.Add(-age).UnixNano(), Line: "level=info msg=miss", LokiLevel: "info"}
			if i%3 == 0 {
				entry.Line, entry.LokiLevel = "level=debug msg=hit", "debug"
			}
			// The level Loki's push stores beside the line, which the engine fixture skips: the stream's, else the
			// metadata's, else the line's (recorded from a live Loki in
			// ../proxy/testdata/detected_level_golden.json).
			if level := cmp.Or(tc.stream, tc.meta); level != "" {
				entry.LokiLevel = level
			}
			if tc.meta != "" {
				entry.Metadata = map[string]string{"level": tc.meta}
			}
			fix.Entries = append(fix.Entries, entry)
		}
		operand := fmt.Sprintf(`count_over_time({service_name="%s"} | logfmt [1m])`, tc.service)
		for _, q := range []string{"sum by (level) (" + operand + ")", operand} {
			plan, err := planOfText(q)
			if err != nil {
				t.Fatal(err)
			}
			mq := metricQuery{q: q, id: queryID("logql", q), plan: plan, fix: fix}
			for _, hours := range []int{0, 1, 3} {
				form := url.Values{"query": {q}, "time": {metricEnd.Format(time.RFC3339)}}
				kind := "instant"
				if hours > 0 {
					kind = fmt.Sprintf("%dh", hours)
					form = url.Values{"query": {q}, "step": {"5"}, "end": {metricEnd.Format(time.RFC3339)},
						"start": {metricEnd.Add(-time.Duration(hours) * time.Hour).Format(time.RFC3339)}}
				}
				for _, off := range []bool{false, true} {
					mq.reqs = append(mq.reqs, metricRequest{kind: fmt.Sprintf("%s lowering=%t", kind, !off), form: form, instant: hours == 0, loweringOff: off})
				}
			}
			queries = append(queries, mq)
		}
	}
	compareLevelCounts(t, "testdata/logfmt-level-count-windows-loki-diff.jsonl.gz", queries)
}

// compareLevelCounts holds every run to Loki's recorded answer: the labels, the samples and the order.
func compareLevelCounts(t *testing.T, path string, queries []metricQuery) {
	t.Helper()
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, path, queries)
	}
	answers := readMetricAnswersFrom(t, path)
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("missing or stale recording for %s", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				want := rec.Loki[mr.kind]
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s: missing %s", mq.q, mr.kind, missing[0])
				}
				if want.Status != 200 || run.status != want.Status || !reflect.DeepEqual(levelCountPayload(t, want.Body), levelCountPayload(t, []byte(run.body))) {
					t.Errorf("%s %s %s: got %d %s, Loki %d %s", prof.name, mq.q, mr.kind, run.status, run.body, want.Status, want.Body)
				}
			}
		}
	}
}

// Keep the wire order and exact sample strings. Query statistics are runtime specific.
func levelCountPayload(t *testing.T, body []byte) any {
	t.Helper()
	var reply struct {
		Status   string
		Warnings []string
		Data     struct {
			ResultType string
			Result     []struct {
				Metric map[string]string
				Value  []any
				Values [][]any
			}
		}
	}
	if err := json.Unmarshal(body, &reply); err != nil || len(reply.Data.Result) == 0 {
		t.Fatalf("empty or invalid result %s: %v", body, err)
	}
	return reply
}
