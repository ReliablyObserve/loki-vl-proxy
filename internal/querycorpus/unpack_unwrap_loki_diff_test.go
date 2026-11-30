package querycorpus_test

import (
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// The Loki differential of unwrapped range functions over an unpack: real Loki (the engine oracle) and real
// VictoriaLogs (the serve oracle, v1.54.0 and v1.49.0) over the same data, through the proxy's query and query_range
// handlers. Loki's unpack promotes the string members of a packed line (a JSON object whose top-level `_entry` is a
// string) less `_entry`, and nothing from any other line; an unwrapped label it did not promote makes no sample. The
// lines tell those apart where VictoriaLogs' unpack_json reads them alike:
//
//   - job=ul (which lines yield a sample): a packed line, a line with no `_entry`, a numeric value on a packed line,
//     a string value beside a numeric `_entry`, an empty `_entry`, a nested object beside the value;
//   - job=us (the series a function is taken per): the same promoted keys in another order (one series), another
//     value of a promoted key (another series), a member that is no string (not promoted), a packed key named like a
//     stream label;
//   - job=ue (lines VictoriaLogs reads only with an escape): an escaped `_entry` value, an escaped key, a repeated key.
//
// A range function at the root keeps the proxy's stream identity of parser metrics (owner-kept), so only a sum over
// time is asked bare, held to Loki's total per timestamp (a maximum per stream is not the maximum per series); a vector
// aggregation over a range function is held series by series and value by value.
//
// The answers are recorded (unpackUnwrapAnswersPath; LVP_RUN_ORACLES=1 records them again, with LVP_RECORD_PACE=1s).

const unpackUnwrapAnswersPath = "testdata/unpack-unwrap-loki-diff.jsonl.gz"

// unpackUnwrapKnown are the runs that differ from Loki, by query and request kind, with the registry case holding
// them open. A listed run that matches fails too, so the list only shrinks.
var unpackUnwrapKnown = map[string]map[string]string{
	`sum_over_time({job="ul"} | unpack | unwrap a [1m])`:                     unpackUnwrapOpen(unpackUnwrapAll),
	`sum(sum_over_time({job="ul"} | unpack | unwrap a [1m]))`:                unpackUnwrapOpen(unpackUnwrapAll),
	`sum(max_over_time({job="ul"} | unpack | unwrap a [1m]))`:                unpackUnwrapOpen(unpackUnwrapAll),
	`sum(min_over_time({job="ul"} | unpack | unwrap a [1m]))`:                unpackUnwrapOpen([]string{"v1.54.0 step=range", "v1.54.0 step<range", "v1.54.0 step>range", "v1.49.0 step=range", "v1.49.0 step<range", "v1.49.0 step>range"}),
	`sum(avg_over_time({job="ul"} | unpack | unwrap a [1m]))`:                unpackUnwrapOpen(unpackUnwrapAll),
	`sum(last_over_time({job="ul"} | unpack | unwrap a [1m]))`:               unpackUnwrapOpen(unpackUnwrapAll),
	`max by (app) (avg_over_time({job="ul"} | unpack | unwrap a [1m]))`:      unpackUnwrapOpen(unpackUnwrapAll),
	`sum(max_over_time({job="us"} | unpack | unwrap a [1m]))`:                unpackUnwrapOpen(unpackUnwrapAll),
	`sum(min_over_time({job="us"} | unpack | unwrap a [1m]))`:                unpackUnwrapOpen(unpackUnwrapAll),
	`sum(avg_over_time({job="us"} | unpack | unwrap a [1m]))`:                unpackUnwrapOpen(unpackUnwrapAll),
	`sum(last_over_time({job="us"} | unpack | unwrap a [1m]))`:               unpackUnwrapOpen(unpackUnwrapAll),
	`max by (app) (avg_over_time({job="us"} | unpack | unwrap a [1m]))`:      unpackUnwrapOpen(unpackUnwrapAll),
	`sum(max_over_time({job="ue"} | unpack | unwrap a [1m]))`:                unpackUnwrapOpen([]string{"v1.54.0 step=range", "v1.54.0 step<range", "v1.54.0 step>range", "v1.49.0 step=range", "v1.49.0 step<range", "v1.49.0 step>range"}),
	`sum(min_over_time({job="ue"} | unpack | unwrap a [1m]))`:                unpackUnwrapOpen([]string{"v1.54.0 step=range", "v1.54.0 step<range", "v1.54.0 step>range", "v1.49.0 step=range", "v1.49.0 step<range", "v1.49.0 step>range"}),
	`sum(avg_over_time({job="ue"} | unpack | unwrap a [1m]))`:                unpackUnwrapOpen([]string{"v1.54.0 step=range", "v1.54.0 step<range", "v1.54.0 step>range", "v1.49.0 step=range", "v1.49.0 step<range", "v1.49.0 step>range"}),
	`sum(last_over_time({job="ue"} | unpack | unwrap a [1m]))`:               unpackUnwrapOpen(unpackUnwrapAll),
	`max by (app) (avg_over_time({job="ue"} | unpack | unwrap a [1m]))`:      unpackUnwrapOpen([]string{"v1.54.0 step=range", "v1.54.0 step<range", "v1.54.0 step>range", "v1.49.0 step=range", "v1.49.0 step<range", "v1.49.0 step>range"}),
	`sum by (b) (max_over_time({job="us"} | unpack | unwrap a [1m]))`:        unpackUnwrapOpen(unpackUnwrapAll),
	`sum(max_over_time({job="us"} | unpack | __error__="" | unwrap a [1m]))`: unpackUnwrapOpen(unpackUnwrapAll),
}

// unpackUnwrapAll are the request kinds of every profile.
var unpackUnwrapAll = []string{"v1.54.0 instant", "v1.54.0 step=range", "v1.54.0 step<range", "v1.54.0 step>range",
	"v1.49.0 instant", "v1.49.0 step=range", "v1.49.0 step<range", "v1.49.0 step>range"}

// unpackUnwrapOpen holds runs open under the unpack case: the proxy reads an unpack as VictoriaLogs' unpack_json (every
// line, every member) and takes a per-series function per stream or per line, where Loki reads only a packed line's
// string members and takes it per series of the labels it promoted.
func unpackUnwrapOpen(runs []string) map[string]string {
	out := make(map[string]string, len(runs))
	for _, r := range runs {
		out[r] = unpackSumCase
	}
	return out
}

// unpackUnwrapLines are the lines of each job, in the order the fixture writes them.
var unpackUnwrapLines = map[string][]string{
	"ul": {
		`{"a":"2","_entry":"x"}`,
		`{"a":"1000"}`,
		`{"a":5,"_entry":"y"}`,
		`{"a":"7","_entry":3}`,
		`{"a":"1","_entry":""}`,
		`{"_entry":"z","a":"3","n":{"a":"9"}}`,
	},
	"us": {
		`{"a":"2","b":"p","_entry":"x"}`,
		`{"b":"p","a":"3","_entry":"y"}`,
		`{"a":"4","b":"q","_entry":"z"}`,
		`{"a":"5","c":1,"_entry":"w"}`,
		`{"a":"6","_entry":"v"}`,
		`{"a":"8","b":"p","app":"x","_entry":"k"}`,
	},
	"ue": {
		`{"a":"2","_entry":"x\"q"}`,
		`{"a":"4","_entry":"y"}`,
		`{"a":"3","a":"9","_entry":"d"}`,
		`{"a":"5","b":"p\/q","_entry":"e"}`,
	},
}

func unpackUnwrapQueries() []string {
	var out []string
	for _, job := range []string{"ul", "us", "ue"} {
		sel := `{job="` + job + `"} | unpack | unwrap a [1m]`
		out = append(out,
			`sum_over_time(`+sel+`)`,
			`sum(sum_over_time(`+sel+`))`,
			`sum(max_over_time(`+sel+`))`,
			`sum(min_over_time(`+sel+`))`,
			`sum(avg_over_time(`+sel+`))`,
			`sum(last_over_time(`+sel+`))`,
			`max by (app) (avg_over_time(`+sel+`))`,
		)
	}
	// A grouping by a promoted label, and a filter on the parser error before the unwrap.
	return append(out,
		`sum by (b) (max_over_time({job="us"} | unpack | unwrap a [1m]))`,
		`sum(max_over_time({job="us"} | unpack | __error__="" | unwrap a [1m]))`,
	)
}

func unpackUnwrapFixture() metricFixture {
	f := metricFixture{Streams: []map[string]string{
		{"job": "ul", "app": "api", "pod": "a", "service_name": "api"},
		{"job": "us", "app": "api", "pod": "b", "service_name": "api"},
		{"job": "us", "app": "web", "pod": "c", "service_name": "web"},
		{"job": "ue", "app": "api", "pod": "d", "service_name": "api"},
	}}
	span := metricWindow + 20*time.Minute
	first := metricEnd.Add(-span)
	for s, labels := range f.Streams {
		lines := unpackUnwrapLines[labels["job"]]
		md := map[string]string{"detected_level": metricStreamLevels[s%len(metricStreamLevels)]}
		for i := 0; ; i++ {
			// A phase per stream, half a millisecond past a millisecond: no line sits on a window edge.
			at := first.Add(time.Duration(i)*23*time.Second + time.Duration(s)*7*time.Second + time.Duration(i*7919%900)*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: lines[(i+s)%len(lines)], Metadata: md})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// TestUnpackUnwrapMatchesLoki replays the recorded answers through the handlers.
//
// conformance: semantics/translator-writes-unpack-as-unpack-json, semantics/unwrap-per-series-identity-raw-rows
func TestUnpackUnwrapMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	fix := unpackUnwrapFixture()
	var queries []metricQuery
	for _, q := range unpackUnwrapQueries() {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		queries = append(queries, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, unpackUnwrapAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, unpackUnwrapAnswersPath)
	report := os.Getenv("LVP_UNPACK_UNWRAP_REPORT") == "1"
	match, runs, open := 0, 0, 0
	seen := map[string]bool{}
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		_, aggregated := mq.plan.Root.(*queryplan.VectorAgg)
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki, ok := rec.Loki[mr.kind]
				if !ok {
					t.Fatalf("no Loki answer for %s %s: record them again", mr.kind, mq.q)
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				runs++
				diff := parserErrorDiff(loki, run, true)
				if aggregated && diff == "" && loki.Status == 200 {
					if d := compareMetric(loki, run); len(d.classes) != 0 {
						var cs []string
						for c := range d.classes {
							cs = append(cs, c)
						}
						sort.Strings(cs)
						diff = "another answer: " + strings.Join(cs, "; ")
					}
				}
				runKey := prof.version + " " + mr.kind
				known := unpackUnwrapKnown[mq.q][runKey]
				seen[mq.q+"\x00"+runKey] = true
				switch {
				case report && diff != "":
					t.Logf("DIFF %s\t%s\t%.300s", runKey, mq.q, diff)
				case report:
					match++
				case diff == "" && known != "":
					t.Errorf("%s %s %s matches Loki: remove it from unpackUnwrapKnown (%s)", prof.name, mr.kind, mq.q, known)
				case diff == "":
					match++
				case known != "":
					open++
				default:
					t.Errorf("%s %s %s (Loki %d, %d VictoriaLogs requests): %.600s", prof.name, mr.kind, mq.q, loki.Status, len(run.sent), diff)
				}
			}
		}
	}
	if !report {
		for q, kinds := range unpackUnwrapKnown {
			for kind := range kinds {
				if !seen[q+"\x00"+kind] {
					t.Errorf("unpackUnwrapKnown lists %s %s, which the differential does not run", kind, q)
				}
			}
		}
	}
	t.Log(fmt.Sprintf("unwrapped functions over an unpack against Loki: %d of %d runs match, %d listed as open", match, runs, open))
}
