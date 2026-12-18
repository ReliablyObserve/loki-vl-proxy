package querycorpus_test

import (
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
// conformance: semantics/logfmt-level-group-membership-residual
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
