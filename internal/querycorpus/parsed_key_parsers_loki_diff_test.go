package querycorpus_test

import (
	"fmt"
	"net/url"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

const parsedKeyAnswersPath = "testdata/parsed-key-parsers-loki-diff.jsonl.gz"

// parsedKeyLines are the lines of each job of the parsed key differential.
var parsedKeyLines = map[string][]string{
	// What Loki's JSON parser makes of a method key, with no logfmt key in the text: the cut query answers these.
	"values": {
		`{"method":"GET","path":"/a"}`,
		`{"method":"POST"}`,
		`{"path":"/x"}`,
		`{"method":1}`,
		`{"method":2.50}`,
		`{"method":true}`,
		`{"method":null}`,
		`{"method":{"a":"b"}}`,
		`{"method":["x","y"]}`,
		`{"m":{"method":"n"}}`,
		`{"method":"GET","method":"PUT"}`,
		`{"method":"DEL"}`,
		`{"method":"a\"b"}`,
		`{"Method":"UP"}`,
		`{"method_extracted":"z"}`,
		`{"method": "SP", "path": "/s"}`,
	},
	// The bench generator's api-gateway lines, and lines without the key: the common case.
	"clean": {
		`{"service": {"name": "api-gateway"}, "method": "GET", "path": "/api/v1/users", "status": 200}`,
		`{"service": {"name": "api-gateway"}, "method": "POST", "path": "/api/v1/orders/7", "status": 404}`,
		`{"path": "/health", "status": 503}`,
	},
	// An empty value: Loki keeps the label with no value in a range answer.
	"empty": {
		`{"method":""}`,
		`{"method":"GET"}`,
	},
	// A logfmt key in the text: Loki's logfmt parser reads the method key from these.
	"tokens": {
		`{"method":"GET","msg":"x method=PATCH"}`,
		`{"msg":"x method=PATCH"}`,
		`{"msg":"a` + "\t" + `method=TAB"}`,
		`{"msg":"\"method=Q"}`,
		`{"msg":"x method"}`,
		`{"method":"GET","msg":"method= y"}`,
		`{"method":"GET"}`,
	},
	"logfmt": {
		`method=GET path=/a`,
		`path=/b`,
		`method= path=/c`,
		`method="PO ST" x=1`,
	},
	"invalid": {
		`{"method":"GET"`,
		`{"method":"POST"}`,
		`plain text`,
	},
}

func parsedKeyStreams() []streamGroupedStream {
	all := metricWindow + 50*time.Minute
	return []streamGroupedStream{
		{labels: map[string]string{"job": "pkv", "app": "a"}, lines: "values", from: all},
		{labels: map[string]string{"job": "pkv", "app": "b"}, lines: "values", from: all},
		{labels: map[string]string{"job": "pkc", "app": "j"}, lines: "clean", from: all},
		{labels: map[string]string{"job": "pkc", "app": "k"}, lines: "clean", from: all},
		{labels: map[string]string{"job": "pke", "app": "l"}, lines: "empty", from: all},
		{labels: map[string]string{"job": "pkt", "app": "c"}, lines: "tokens", from: all},
		{labels: map[string]string{"job": "pkl", "app": "d"}, lines: "logfmt", from: all},
		{labels: map[string]string{"job": "pki", "app": "e"}, lines: "invalid", from: all},
		// The key as a stream label of one stream, and as structured metadata.
		{labels: map[string]string{"job": "pks", "app": "f", "method": "LBL"}, lines: "values", from: all},
		{labels: map[string]string{"job": "pks", "app": "g"}, lines: "values", from: all},
		{labels: map[string]string{"job": "pkm", "app": "h"}, lines: "values", from: all, metadata: map[string]string{"method": "MD"}},
	}
}

func parsedKeyFixture() metricFixture {
	var f metricFixture
	for s, st := range parsedKeyStreams() {
		f.Streams = append(f.Streams, st.labels)
		lines := parsedKeyLines[st.lines]
		for i := 0; ; i++ {
			at := metricEnd.Add(-st.from).Add(time.Duration(i)*47*time.Second + time.Duration(s)*7*time.Second + time.Duration(i*7919%900)*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd.Add(-st.to)) {
				break
			}
			md := map[string]string{"detected_level": metricStreamLevels[s%len(metricStreamLevels)]}
			for k, v := range st.metadata {
				md[k] = v
			}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: lines[(i+s)%len(lines)], Metadata: md})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

func parsedKeyQueries() []string {
	sum := func(by, fn, s, pipe, rng string) string {
		return `sum by (` + by + `) (` + fn + `(` + s + pipe + ` [1m]` + rng + `))`
	}
	var out []string
	for _, s := range []string{`{job="pkc"}`, `{job="pke"}`, `{job="pkv"}`, `{job="pkt"}`, `{job="pkl"}`, `{job="pki"}`, `{job="pks"}`, `{job="pkm"}`} {
		out = append(out,
			sum("method", "count_over_time", s, ` | json | logfmt`+streamGroupedDrop, ""),
			sum("method", "count_over_time", s, ` | logfmt | json`+streamGroupedDrop, ""),
			sum("method", "count_over_time", s, ` | json | logfmt`, ""),
		)
	}
	for _, s := range []string{`{job="pkc"}`, `{job="pkv"}`, `{job="pkt"}`} {
		out = append(out,
			sum("method", "rate", s, ` | json | logfmt | drop __error__`, ""),
			sum("method", "bytes_over_time", s, ` | logfmt | json`+streamGroupedDrop, ""),
			sum("method, app", "count_over_time", s, ` | json | logfmt`+streamGroupedDrop, ""),
			sum("path", "count_over_time", s, ` | json | logfmt`+streamGroupedDrop, ""),
			`topk(2, `+sum("method", "count_over_time", s, ` | json | logfmt`+streamGroupedDrop, "")+`)`,
			`sort(`+sum("method", "count_over_time", s, ` | json | logfmt`+streamGroupedDrop, "")+`)`,
			`sort_desc(`+sum("method", "count_over_time", s, ` | logfmt | json`+streamGroupedDrop, "")+`)`,
			sum("method", "count_over_time", s, ` | json | logfmt`+streamGroupedDrop, "")+` * 2`,
			sum("method", "count_over_time", s, ` | json | logfmt`+streamGroupedDrop, " offset 40m"),
		)
	}
	return out
}

// parsedKeyKnown are the runs that differ from Loki, by query, with the registry case that holds them open. Every one
// differs on main too (recorded with this harness at 83be74d3b), but the topk over pkv at step=range and step<range,
// where main's evaluator happened to pick Loki's member of a tie and the cut query's stats pick the other: the class
// semantics/topk-per-step-membership-differs, open on main for the pkc data. A listed run that matches fails too.
var parsedKeyKnown = func() map[string]unpackSumOpen {
	ranged := []string{"v1.56.0 step=range", "v1.56.0 step<range", "v1.56.0 step>range", "v1.49.0 step=range", "v1.49.0 step<range", "v1.49.0 step>range"}
	all := append([]string{"v1.56.0 instant", "v1.49.0 instant"}, ranged...)
	const twoParsers, topk = "semantics/two-parsers-keep-one", "semantics/topk-per-step-membership-differs"
	return map[string]unpackSumOpen{
		// An empty value: Loki keeps a series whose label has no value, which the evaluator merges into the series
		// with no label.
		`sum by (method) (count_over_time({job="pke"} | json | logfmt | drop __error__, __error_details__ [1m]))`: {twoParsers, ranged},
		`sum by (method) (count_over_time({job="pke"} | logfmt | json | drop __error__, __error_details__ [1m]))`: {twoParsers, ranged},
		`sum by (method) (count_over_time({job="pke"} | json | logfmt [1m]))`:                                     {twoParsers, ranged},
		// Lines both parsers fail: the 400 names a series Loki's first failing step does not name (Loki's series carries
		// the key one parser extracted before the other failed; the fixture's streams have no service_name, which a
		// Loki push would add). Held since the comparison reads the complete error text of the same series.
		`sum by (method) (count_over_time({job="pkl"} | json | logfmt [1m]))`: {twoParsers, all},
		`sum by (method) (count_over_time({job="pki"} | json | logfmt [1m]))`: {twoParsers, all},
		// Ties at some steps: Loki's pick of the member it keeps differs.
		`topk(2, sum by (method) (count_over_time({job="pkc"} | json | logfmt | drop __error__, __error_details__ [1m])))`: {topk, ranged},
		`topk(2, sum by (method) (count_over_time({job="pkv"} | json | logfmt | drop __error__, __error_details__ [1m])))`: {topk, []string{"v1.56.0 step=range", "v1.56.0 step<range", "v1.49.0 step=range", "v1.49.0 step<range"}},
	}
}()

// parsedKeyCutData reports a query over data the parsed key cut answers with VictoriaLogs stats alone: plain JSON
// objects, no logfmt key of the grouping keys in any line (the single-parser route reads raw rows for the JSON
// spellings it guards, such as pkv's).
func parsedKeyCutData(q string) bool {
	if strings.HasPrefix(q, "sort") {
		return false // sort and sort_desc keep the evaluator
	}
	for _, s := range []string{`{job="pkc"} |`} {
		if strings.Contains(q, s) {
			return !strings.Contains(q, "by (path)")
		}
	}
	return false
}

// parsedKeyRawRead reports a sent request that reads raw rows: the ordered JSON evaluator's read (a check reads at
// most one row).
func parsedKeyRawRead(sent string) bool {
	path, raw, _ := strings.Cut(sent, "?")
	form, _ := url.ParseQuery(raw)
	q := form.Get("query")
	return path == "/select/logsql/query" && !strings.Contains(q, " | stats ") && !strings.HasSuffix(q, " | limit 1")
}

// TestParsedKeyParsersMatchLoki replays the recorded answers through the handlers: a sum over `| json` and `| logfmt`
// grouped by a key the lines carry answers Loki's status, series and values, and over data the cut query answers
// (parsedKeyCutData) reads no raw row.
//
// conformance: semantics/parsed-key-sum-skips-logfmt, semantics/stream-grouped-sum-skips-parsers, semantics/two-parsers-keep-one, semantics/topk-per-step-membership-differs
func TestParsedKeyParsersMatchLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	fix := parsedKeyFixture()
	var queries []metricQuery
	for _, q := range parsedKeyQueries() {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		queries = append(queries, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
	}
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, parsedKeyAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, parsedKeyAnswersPath)
	match, runs, cut, open := 0, 0, 0, 0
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
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				runs++
				raw := 0
				for _, sent := range run.sent {
					if parsedKeyRawRead(sent) {
						raw++
					}
				}
				if raw == 0 && loki.Status == 200 {
					cut++
				}
				diff := parserErrorDiff(loki, run, true)
				if diff == "" && loki.Status == 200 {
					if d := compareMetric(loki, run); len(d.classes) != 0 {
						diff = fmt.Sprintf("another answer: %v", d.classes)
					}
				}
				known := parsedKeyKnown[mq.q]
				runKey := prof.version + " " + mr.kind
				switch {
				case known.has(runKey) && diff == "":
					t.Errorf("%s %s %s matches Loki: remove it from parsedKeyKnown (%s)", prof.name, mr.kind, mq.q, known.id)
					continue
				case known.has(runKey):
					open++
					continue
				}
				if diff != "" {
					t.Errorf("%s %s %s (Loki %d, %d VictoriaLogs requests): %.600s", prof.name, mr.kind, mq.q, loki.Status, len(run.sent), diff)
					continue
				}
				if parsedKeyCutData(mq.q) && strings.Contains(mq.q, "drop __error__") && raw > 0 {
					t.Errorf("%s %s %s: %d raw-row reads over data the cut query answers", prof.name, mr.kind, mq.q, raw)
				}
				match++
			}
		}
	}
	listed := 0
	for _, k := range parsedKeyKnown {
		listed += len(k.runs)
	}
	if open != listed {
		t.Errorf("%d runs listed in parsedKeyKnown were open, %d are listed: a listed query is no longer run", open, listed)
	}
	t.Logf("parsed key sums against Loki: %d of %d runs match, %d listed as open; %d runs read no raw row", match, runs, open, cut)
	if cut == 0 {
		t.Error("no run was answered without a raw-row read")
	}
}
