package querycorpus_test

import (
	"fmt"
	"os"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// jsonNumberInstantAnswersPath records the Loki engine's and VictoriaLogs' answers to jsonNumberInstantQueries.
const jsonNumberInstantAnswersPath = "testdata/json-number-filter-instant-loki.jsonl.gz"

// jsonNumberInstantStreams are the streams of the differential. App w: one stream carries a stream label named like
// the compared JSON key (status), with a line whose key is empty and a line without the key; the other stream has no
// such label and a line with a number in the key. Loki names a parsed key status_extracted where the stream has the
// label, so the filter compares the stream label's value on both lines of the first stream. App v: two streams with
// no such label, numbers in the key on every line (the control of the sum's grouping).
func jsonNumberInstantStreams() []streamGroupedStream {
	all := metricWindow + 50*time.Minute
	return []streamGroupedStream{
		{labels: map[string]string{"app": "w", "service_name": "w", "status": "502"}, lines: "labelled", from: all},
		{labels: map[string]string{"app": "w", "service_name": "w"}, lines: "plain", from: all},
		{labels: map[string]string{"app": "v", "pod": "a", "service_name": "v"}, lines: "numbers", from: all},
		{labels: map[string]string{"app": "v", "pod": "b", "service_name": "v"}, lines: "numbers", from: all},
		{labels: map[string]string{"app": "e", "pod": "a", "service_name": "e"}, lines: "failing", from: all},
		{labels: map[string]string{"app": "e", "pod": "b", "service_name": "e"}, lines: "numbers", from: all},
	}
}

// jsonNumberInstantLines are the lines of each kind of stream.
var jsonNumberInstantLines = map[string][]string{
	"labelled": {`{"status":"","method":"GET"}`, `{"method":"PUT"}`},
	"plain":    {`{"status":503,"method":"GET"}`},
	"numbers":  {`{"status":503,"method":"GET"}`, `{"status":200,"method":"PUT"}`, `{"status":"502","method":"GET"}`},
	"failing":  {`{"status":503,"method":"GET"}`, `{"status":"abc","method":"GET"}`},
}

func jsonNumberInstantFixture() metricFixture {
	var f metricFixture
	for s, st := range jsonNumberInstantStreams() {
		f.Streams = append(f.Streams, st.labels)
		lines := jsonNumberInstantLines[st.lines]
		for i := 0; ; i++ {
			at := metricEnd.Add(-st.from).Add(time.Duration(i)*47*time.Second + time.Duration(s)*7*time.Second + time.Duration(i*7919%900)*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd.Add(-st.to)) {
				break
			}
			md := map[string]string{"detected_level": metricStreamLevels[s%len(metricStreamLevels)]}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: lines[i%len(lines)], Metadata: md})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// jsonNumberInstantQueries are metric queries with a number comparison after `| json` over that fixture: the sums of
// the issue, their groupings, and the same functions without a sum.
var jsonNumberInstantQueries = []string{
	`sum(rate({app="v"} | json | status < 600 [5m]))`,
	`sum(count_over_time({app="v"} | json | status >= 500 [5m]))`,
	`sum by (method) (rate({app="v"} | json | status >= 500 [5m]))`,
	// The wrappers an instant sum is read under: a ranking, label_replace, a scalar operation and an offset.
	`sort(sum(rate({app="v"} | json | status < 600 [5m])))`,
	`topk(1, sum(rate({app="v"} | json | status < 600 [5m])))`,
	`label_replace(sum(rate({app="v"} | json | status < 600 [5m])), "x", "y", "", "")`,
	`sum(rate({app="v"} | json | status < 600 [5m])) * 2`,
	`sum(rate({app="v"} | json | status < 600 [5m] offset 1m))`,
	// App e holds a value Loki fails to convert in every window: Loki answers its 400 under every wrapper.
	`sum(rate({app="e"} | json | status < 600 [5m]))`,
	`sort(sum(rate({app="e"} | json | status < 600 [5m])))`,
	`topk(1, sum(rate({app="e"} | json | status < 600 [5m])))`,
	`label_replace(sum(rate({app="e"} | json | status < 600 [5m])), "x", "y", "", "")`,
	`sum(rate({app="w"} | json | status < 600 [5m]))`,
	`sum(count_over_time({app="w"} | json | status >= 500 [5m]))`,
	`sum by (method) (count_over_time({app="w"} | json | status >= 500 [5m]))`,
	`sum by (status) (count_over_time({app="w"} | json | status >= 500 [5m]))`,
	`sum by (method) (rate({app="w"} | json | status < 600 [5m]))`,
	`sum(bytes_over_time({app="w"} | json | status >= 500 [5m]))`,
	`count_over_time({app="w"} | json | status >= 500 [5m])`,
	`rate({app="w"} | json | status < 600 [5m])`,
}

// jsonNumberInstantStreamNames are the stream label names of the fixture's tenant, as VictoriaLogs lists them to the
// proxy's background listing: each request runs on a proxy that has not listed them yet (cold) and on one that has
// (warm).
var jsonNumberInstantStreamNames = []string{"app", "pod", "service_name", "status"}

// jsonNumberInstantKnown are the runs that differ from Loki, by query: version, state and request kind. A listed run
// that matches fails too, so the list only shrinks. Each entry names the registry case that holds it.
var jsonNumberInstantKnown = func() map[string]unpackSumOpen {
	kinds := []string{"instant", "step=range", "step<range", "step>range"}
	runs := func(kinds []string, states ...string) []string {
		var out []string
		for _, v := range []string{"v1.54.0", "v1.49.0"} {
			for _, s := range states {
				for _, k := range kinds {
					out = append(out, v+" "+s+" "+k)
				}
			}
		}
		return out
	}
	const (
		cold     = "semantics/parsed-empty-key-before-listing-outside-sums"
		series   = "semantics/parsed-empty-key-extracted-series-label"
		entries  = "semantics/parsed-empty-key-extracted-log-label"
		metadata = "semantics/parsed-empty-key-over-structured-metadata"
		noStored = "semantics/label-filter-numeric-error-label"
	)
	out := map[string]unpackSumOpen{}
	add := func(id string, kinds, states []string, queries ...string) {
		for _, q := range queries {
			out[q] = unpackSumOpen{id, runs(kinds, states...)}
		}
	}
	both, first, logs := []string{"cold", "warm"}, []string{"cold"}, []string{"logs"}
	// A sum grouped by the compared key reads rows on its instant request. Its range reads are sent with the projected
	// unpack, which keeps the stored fields (numeric_unpack_projection.go), and match.
	instant := []string{"instant"}
	add(cold, instant, first, `sum by (status) (count_over_time({app="w"} | json | status >= 500 [5m]))`)
	// Before the listing, outside the sums whose unpack keeps the stored fields.
	add(cold, kinds, first,
		`sum by (method) (sum_over_time({app="f",status="502"} | json | status >= 500 | unwrap n [5m]))`)
	add(cold, logs, first, `{app="b"} | json | status >= 500`, `{app="l"} | logfmt | status >= 500`)
	// The series Loki names with the empty parsed key.
	add(series, kinds, both,
		`count_over_time({app="w"} | json | status >= 500 [5m])`,
		`rate({app="w"} | json | status < 600 [5m])`,
		`sum by (status_extracted) (count_over_time({app="w"} | json | status >= 500 [5m]))`,
		`sum by (status) (count_over_time({app="f"} | json | n > 1 [5m]))`)
	// The log entries Loki labels with the empty parsed key; before the listing some are dropped too.
	add(entries, logs, both,
		`{app="w"} | json | status >= 500`,
		`{app="f"} | json | n > 1`,
		`{app="f"} | json | n > 1 | status = ""`,
		`{app="f"} | json | n > 1 | status != ""`,
		`{app="g"} | json | status > 300`)
	// An empty or missing key over structured metadata, which a stream label listing does not hold.
	add(metadata, instant, both,
		`sum by (status) (rate({app="d"} | json | status >= 500 [5m]))`,
		`sum by (status) (count_over_time({app="r"} | json | status >= 100 [5m]))`)
	add(metadata, logs, both,
		`{app="d"} | json | status >= 500`,
		`{app="r"} | json | status >= 100`,
		`{app="m"} | logfmt | status >= 500`)
	// An empty key with no stored field of its name: Loki fails the metric and keeps the log line with its error.
	add(noStored, kinds, both,
		`sum(count_over_time({app="n"} | json | status >= 500 [5m]))`,
		`sum by (method) (count_over_time({app="n"} | json | status != 200 [5m]))`)
	add(noStored, logs, both, `{app="n"} | json | status >= 500`)
	return out
}()

// extractedValue matches a label of an answer that Loki names <key>_extracted, with a value.
var extractedValue = regexp.MustCompile(`"\w+_extracted":"[^"]+"`)

// TestJSONNumberFilterInstantMatchesLoki replays the recorded answers through the handlers: a sum of a count, a rate
// or bytes over a number comparison after `| json` or `| logfmt` answers Loki's series and values on instant and range
// requests, on VictoriaLogs v1.49 and v1.54, under the wrappers an instant sum is read under, before and after the
// proxy has listed the tenant's stream label names, where the parsed key is empty or holds another value over a stream
// label of its name too.
// No answer carries a value in a <key>_extracted label that Loki does not write. The runs that differ are held in
// jsonNumberInstantKnown.
//
// conformance: semantics/json-number-filter-instant-sum, semantics/parsed-empty-key-before-stream-label-listing, semantics/parsed-empty-key-before-listing-outside-sums, semantics/parsed-empty-key-extracted-series-label, semantics/parsed-empty-key-extracted-log-label, semantics/parsed-empty-key-over-structured-metadata
func TestJSONNumberFilterInstantMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	queries := jsonNumberDifferentialQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, jsonNumberInstantAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, jsonNumberInstantAnswersPath)
	open, listed := 0, 0
	for _, k := range jsonNumberInstantKnown {
		listed += len(k.runs)
	}
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki, ok := rec.Loki[mr.kind]
				if !ok {
					t.Fatalf("no Loki answer for %s %s: record them again", mr.kind, mq.q)
				}
				failing := mr.kind != "logs" && (strings.Contains(mq.q, `{app="e"}`) || strings.Contains(mq.q, `{app="g"}`) || strings.Contains(mq.q, `{app="n"}`))
				if failing != (loki.Status == 400) {
					t.Fatalf("%s %s: Loki answers %d: apps e, g and n hold a value Loki fails to convert", mr.kind, mq.q, loki.Status)
				}
				for _, warm := range []bool{false, true} {
					front := &metricFront{version: prof.version, answers: rec.VL[prof.version]}
					state := "cold"
					if warm {
						front.streamNames, state = mq.streamNames, "warm"
					}
					run := runMetricHandler(t, prof, mr, front)
					if missing := answerRequests(run.missing); len(missing) > 0 {
						t.Fatalf("%s %s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, state, mr.kind, mq.q, missing[0])
					}
					for _, label := range extractedValue.FindAllString(run.body, -1) {
						if !strings.Contains(string(loki.Body), label) {
							t.Errorf("%s %s %s %s writes %s, which Loki does not", prof.name, state, mr.kind, mq.q, label)
							break
						}
					}
					diff := ""
					if mr.kind == "logs" {
						diff, _ = logDiffOf(loki, run)
					} else if diff = parserErrorDiff(loki, run, false); diff == "" {
						if d := compareMetric(loki, run); len(d.classes) != 0 {
							diff = fmt.Sprintf("another answer: %v", d.classes)
						}
					}
					known := jsonNumberInstantKnown[mq.q]
					runKey := prof.version + " " + state + " " + mr.kind
					switch {
					case known.has(runKey) && diff == "":
						t.Errorf("%s %s %s %s matches Loki: remove it from jsonNumberInstantKnown (%s)", prof.name, state, mr.kind, mq.q, known.id)
					case known.has(runKey):
						open++
					case diff != "":
						t.Errorf("%s %s %s %s (%d VictoriaLogs requests): %.600s", prof.name, state, mr.kind, mq.q, len(run.sent), diff)
					}
				}
			}
		}
	}
	if open != listed {
		t.Errorf("%d listed runs differ from Loki, %d are listed", open, listed)
	}
}
