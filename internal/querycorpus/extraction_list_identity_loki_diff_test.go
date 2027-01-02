package querycorpus_test

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of the series a range function reads after a parser that names the keys it extracts
// (`| logfmt amount, route`, `| json amount`): real Loki (the engine oracle, test/oracle/loki) and real VictoriaLogs
// (the serve oracle, test/oracle/vl, v1.57.0 and v1.49.0) over the same data, through the proxy's real query and
// query_range handlers, as the metric differential runs them (plan_loki_vl_metric_diff_test.go).
//
// A Loki series after an extraction list is the stream plus the labels the list extracts that the line holds (an
// empty value is no label), less the unwrapped one; every other key of the line is no label. A vector aggregation
// over the range function folds those series.
//
//   - Data (extractionListFixture): logfmt lines on five streams of three namespaces (one written as the e2e
//     generator writes payment-service), json lines on two more, a stream with an unconvertible value and one (app
//     um) with structured metadata named route on the lines without a route key; a line every 13 seconds per
//     stream, each on a phase of its own; every line has an amount, a route of three, a unique id and a message, and
//     every fifth line no route.
//   - Requests (metricRequests): instant, and query_range with the step equal to the range, a fifth of it and three
//     times it.
//
// The answers are recorded (extractionListAnswersPath; LVP_RUN_ORACLES=1 records them again). Every run must match
// Loki, or be listed in extractionListKnown with the registry case that holds the difference open; a listed run that
// matches fails too, so the list only shrinks.

const extractionListAnswersPath = "testdata/extraction-list-identity-loki-diff.jsonl.gz"

// extractionListFuncs are the range functions over an unwrapped label.
var extractionListFuncs = []string{
	"max_over_time", "min_over_time", "avg_over_time", "sum_over_time", "first_over_time", "last_over_time",
	"quantile_over_time", "stddev_over_time", "stdvar_over_time", "rate", "rate_counter",
}

// extractionListParsers are the extraction lists, %s the selector's app.
var extractionListParsers = []string{
	`{app="%s"} | logfmt amount | unwrap amount [5m]`,
	`{app="%s"} | logfmt amount, route | unwrap amount [5m]`,
}

// extractionListHead is the call head of a function.
func extractionListHead(fn string) string {
	if fn == "quantile_over_time" {
		return fn + "(0.9, "
	}
	return fn + "("
}

// extractionListQueryTexts are the differential's queries.
func extractionListQueryTexts() []string {
	var out []string
	for _, fn := range extractionListFuncs {
		for _, p := range extractionListParsers {
			inner := extractionListHead(fn) + fmt.Sprintf(p, "uw") + ")"
			out = append(out, inner)
			out = append(out, "sum("+inner+")", "sum by (ns) ("+inner+")", "count by (ns) ("+inner+")")
		}
	}
	for _, p := range []string{
		`{app="uj"} | json amount | unwrap amount [5m]`,
		`{app="uj"} | json amount, route | unwrap amount [5m]`,
		`{app="uj"} | json a="amount", route | unwrap a [5m]`,
	} {
		for _, fn := range []string{"max_over_time", "stdvar_over_time", "rate", "quantile_over_time"} {
			inner := extractionListHead(fn) + p + ")"
			out = append(out, inner, "sum("+inner+")", "count by (ns) ("+inner+")")
		}
	}
	// The maximum of the series' maxima and the minimum of their minima, which read the rows of each group
	// (lower.foldsRows): ungrouped, by a stream label and, below, by a listed label.
	for _, p := range []string{
		`{app="uw"} | logfmt amount | unwrap amount [5m]`,
		`{app="uw"} | logfmt amount, route | unwrap amount [5m]`,
		`{app="uj"} | json amount | unwrap amount [5m]`,
		`{app="uj"} | json amount, route | unwrap amount [5m]`,
	} {
		for _, fn := range []string{"max", "min"} {
			inner := fn + "_over_time(" + p + ")"
			out = append(out, fn+"("+inner+")", fn+" by (ns) ("+inner+")")
		}
	}
	// The functions the root bucket merge serves, over a json list of plain keys (the logfmt lists have them above).
	for _, fn := range []string{"sum_over_time", "avg_over_time", "min_over_time", "first_over_time", "last_over_time", "stddev_over_time"} {
		out = append(out, fn+`({app="uj"} | json amount, route | unwrap amount [5m])`)
	}
	inner := `max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m])`
	out = append(out,
		`avg by (ns) (avg_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`,
		`max by (route) (`+inner+`)`,
		`min by (ns, route) (min_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`,
		`max by (route) (max_over_time({app="um"} | logfmt amount, route | unwrap amount [5m]))`,
		`min without (route) (`+inner+`)`,
		`topk(2, `+inner+`)`,
		`sort_desc(`+inner+`)`,
		`max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]) by (route)`,
		`max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]) without (pod)`,
		`max_over_time({app="uw"} | logfmt amount, route | __error__="" | unwrap amount [5m])`,
		`max_over_time({app="uw"} | logfmt amount, route | route="/x" | unwrap amount [5m])`,
		`count_over_time({app="uw"} | logfmt route [5m])`,
		`count by (ns) (count_over_time({app="uw"} | logfmt route [5m]))`,
		`sum(count_over_time({app="uw"} | logfmt route [5m]))`,
		`rate({app="uw"} | logfmt route [5m])`,
		`count by (ns) (rate({app="uw"} | logfmt route [5m]))`,
		`bytes_over_time({app="uw"} | logfmt route [5m])`,
		`count_over_time({app="uj"} | json route [5m])`,
		`count by (ns) (count_over_time({app="uj"} | json route [5m]))`,
		// Structured metadata named route on the lines without a route key: read as the listed label after
		// `| logfmt amount, route`, and a series of its own on Loki after `| logfmt amount` (owner-kept).
		`sum(max_over_time({app="um"} | logfmt amount, route | unwrap amount [5m]))`,
		`sum by (route) (max_over_time({app="um"} | logfmt amount, route | unwrap amount [5m]))`,
		`avg(avg_over_time({app="um"} | logfmt amount, route | unwrap amount [5m]))`,
		`sum(max_over_time({app="um"} | logfmt amount | unwrap amount [5m]))`,
		`avg(avg_over_time({app="um"} | logfmt amount | unwrap amount [5m]))`,
		// The unwrapped label carries a value Loki cannot convert: the error answers.
		`max_over_time({app="ub"} | logfmt amount | unwrap amount [5m])`,
		`sum by (ns) (max_over_time({app="ub"} | logfmt amount | unwrap amount [5m]))`,
		`max_over_time({app="ub"} | logfmt amount | __error__="" | unwrap amount [5m])`,
		// The maximum of maxima and the minimum of minima over a value the unwrap cannot convert (lower.foldsRows).
		`max(max_over_time({app="ub"} | logfmt | unwrap amount [5m]))`,
		`min by (ns) (min_over_time({app="ub"} | logfmt amount | unwrap amount [5m]))`,
	)
	return out
}

// extractionListQueries are the differential's queries over extractionListFixture.
func extractionListQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := extractionListFixture()
	var out []metricQuery
	for _, q := range extractionListQueryTexts() {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
	}
	return out
}

// extractionListFixture is the data of every query.
func extractionListFixture() metricFixture {
	f := metricFixture{Streams: []map[string]string{
		{"app": "uw", "ns": "x", "pod": "a", "service_name": "uw"},
		{"app": "uw", "ns": "x", "pod": "b", "service_name": "uw"},
		{"app": "uw", "ns": "y", "pod": "a", "service_name": "uw"},
		{"app": "uw", "ns": "y", "pod": "c", "service_name": "uw"},
		{"app": "uj", "ns": "x", "pod": "d", "service_name": "uj"},
		{"app": "uj", "ns": "y", "pod": "e", "service_name": "uj"},
		{"app": "ub", "ns": "x", "pod": "f", "service_name": "ub"},
		// As the e2e generator writes payment-service: a level stream label, a level= key and a quoted message.
		{"app": "uw", "level": "info", "ns": "z", "pod": "g", "service_name": "uw"},
		// Structured metadata named like a listed key, on the lines without the key: an app of its own, so the
		// owner-kept split of a stream by its structured metadata (metric-identity/structured-metadata-splits-series)
		// touches its own queries only.
		{"app": "um", "ns": "z", "pod": "h", "service_name": "um"},
	}}
	span := metricWindow + 20*time.Minute
	first := metricEnd.Add(-span)
	const every = 13 * time.Second
	routes := []string{"/x", "/y", "/z"}
	for s, labels := range f.Streams {
		for i := 0; ; i++ {
			at := first.Add(time.Duration(i)*every + time.Duration(s)*2*time.Second + time.Duration((i*7919+s*31)%900)*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			amount := strconv.Itoa((i*7919+s*104729)%500 + 1)
			if labels["app"] == "ub" && i%7 == 3 {
				amount = "abc"
			}
			route := routes[(i/4+s)%3]
			id := "r" + strconv.Itoa(s) + "-" + strconv.Itoa(i)
			var line string
			if labels["app"] == "uj" {
				line = `{"amount":"` + amount + `","id":"` + id + `","msg":"paid"`
				if i%5 != 0 {
					line += `,"route":"` + route + `"`
				}
				line += "}"
			} else {
				line = "amount=" + amount + " id=" + id + " msg=paid"
				if labels["level"] != "" {
					line = "level=" + labels["level"] + ` msg="payment ok" tx_id=tx_` + id + " amount=" + amount
				}
				if i%5 != 0 {
					line += " route=" + route
				}
			}
			metadata := map[string]string{"detected_level": metricStreamLevels[s%len(metricStreamLevels)]}
			if labels["level"] != "" {
				metadata["detected_level"] = labels["level"]
			}
			if labels["pod"] == "h" && i%5 == 0 {
				metadata["route"] = "/sm"
			}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: line, Metadata: metadata})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// extractionListKnown are the runs that differ from Loki, by query and request kind, with the registry case that
// holds the difference open.
var extractionListKnown = func() map[string]map[string]string {
	known := map[string]map[string]string{}
	for _, e := range extractionListKnownRuns {
		if known[e.q] == nil {
			known[e.q] = map[string]string{}
		}
		for _, k := range e.kinds {
			known[e.q][k] = e.id
		}
	}
	return known
}()

const namedLineQuery = `max(max_over_time({app="ub"} | logfmt | unwrap amount [5m]))`
const namedLineSecondPath = "testdata/extraction-list-named-line-loki-diff.jsonl.gz"

// The two real recordings share the input but disagree on which invalid row
// fails first. Each pair is ordered Loki, proxy. Keep the archived v1.54
// evidence separate from the active profiles used for new recordings.
type namedLinePair struct{ loki, proxy string }

var namedLineOriginal = map[string]namedLinePair{
	"instant":    {"r6-360", "r6-346"},
	"step=range": {"r6-73", "r6-73"},
	"step<range": {"r6-80", "r6-73"},
	"step>range": {"r6-80", "r6-80"},
}
var namedLineSecond = map[string]namedLinePair{
	"instant":    {"r6-360", "r6-353"},
	"step=range": {"r6-73", "r6-73"},
	"step<range": {"r6-87", "r6-73"},
	"step>range": {"r6-80", "r6-87"},
}

// On the second recording the v1.49.0 rows and the newer releases' rows of the first window differ at
// 900s: each names a line of Loki's first failing window (22:55, 23:00].
var namedLineSecondV156 = map[string]namedLinePair{
	"instant":    namedLineSecond["instant"],
	"step=range": namedLineSecond["step=range"],
	"step<range": namedLineSecond["step<range"],
	"step>range": {"r6-80", "r6-73"},
}

// v1.57.0 returned other rows of the same read when the second observation was recorded; the lines the proxy then
// names are the ones v1.56.0 named on the first recording, so the pairs are the first recording's at those grids.
var namedLineSecondV157 = map[string]namedLinePair{
	"instant":    namedLineOriginal["instant"],
	"step=range": namedLineSecond["step=range"],
	"step<range": namedLineSecond["step<range"],
	"step>range": namedLineOriginal["step>range"],
}

// namedLineFirstWindow are the failing lines of Loki's first failing evaluation window (22:55, 23:00] of the range
// requests: Loki names one of them at random, and the proxy must name one of them too (#2215; it named r6-101 and
// r6-150, lines of later steps, before the lookup kept the rows of the flagged bucket's first step).
var namedLineFirstWindow = map[string]bool{"r6-73": true, "r6-80": true, "r6-87": true}

// SHA-256 of each complete observed engine or handler error including its
// final newline. The same row has the same body in every retained observation.
var namedLineBodies = map[string]string{
	"r6-101": "2a76785c24f54733bda8d0aee06aeb146b21202095323b3f9c389ad958b12fb2",
	"r6-150": "e58d108c62f281f3dc7dfb7a622da2230ac7ba0b79541a27d00e5082f804ecb0",
	"r6-346": "02b05a20a684f853d9d09ca1d9a1496176c4185673d98457e63e21e72b13ba46",
	"r6-353": "70e2c025e9f8094d2a8c36401bed7d1d2e4fbe3aeb8b0e9b73b8d4a1ff2af52a",
	"r6-360": "502b222e2ea84abf5e4b4e01c40881917ffcf32205c9476c98ecbe48bc2676e5",
	"r6-73":  "56f18215c28a76ad7eab27d58bd78fa20f7e7804e1701d7ed39b34636cb7c8ae",
	"r6-80":  "105f32082bd898d1da81a0ce847687fb1a3319a3f7836cd6b96bad1345e46659",
	"r6-87":  "90a8893b0594f47e1b7f87873d9d09b1352a44e1253e3446ea02d8ffab956946",
}

func (pair namedLinePair) check(loki metricLokiAnswer, run metricHandlerRun) error {
	if loki.Status != 400 || run.status != 400 {
		return fmt.Errorf("expected 400, Loki %d proxy %d", loki.Status, run.status)
	}
	if fmt.Sprintf("%x", sha256.Sum256([]byte(loki.Error))) != namedLineBodies[pair.loki] ||
		fmt.Sprintf("%x", sha256.Sum256([]byte(run.body))) != namedLineBodies[pair.proxy] {
		return fmt.Errorf("expected Loki %s and proxy %s, got Loki %q proxy %q", pair.loki, pair.proxy, loki.Error, run.body)
	}
	return nil
}

// conformance: quality/unwrap-named-line-replay, semantics/unwrap-conversion-error-names-another-line, semantics/unwrap-conversion-error-first-failing-window
func TestExtractionListNamedLineGuards(t *testing.T) {
	rec := readMetricAnswersFrom(t, namedLineSecondPath)[namedLineQuery]
	if rec == nil {
		t.Fatal("missing second observation")
	}
	loki := rec.Loki["step=range"]
	pair := namedLineOriginal["step=range"]
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"status", 200, loki.Error},
		{"conversion details", 400, strings.Replace(loki.Error, "invalid syntax", "out of range", 1)},
		{"id", 400, strings.Replace(loki.Error, "r6-73", "r6-80", 1)},
		{"route", 400, strings.Replace(loki.Error, "/x", "/z", 1)},
		{"newline", 400, strings.TrimSuffix(loki.Error, "\n")},
	} {
		if pair.check(loki, metricHandlerRun{status: tc.status, body: tc.body}) == nil {
			t.Errorf("accepted changed %s", tc.name)
		}
	}
	if second := rec.Loki["step<range"]; namedLineSecond["step<range"].check(second, metricHandlerRun{status: 400, body: second.Error}) == nil {
		t.Error("accepted a match in place of the second recording's mismatch")
	}
}

func checkExtractionNamedLines(t *testing.T, mq metricQuery, original *metricRecord) {
	t.Helper()
	for _, observation := range []struct {
		path     string
		rec      *metricRecord
		profiles map[string]map[string]namedLinePair
	}{
		{extractionListAnswersPath, original, map[string]map[string]namedLinePair{"v1.49.0": namedLineOriginal, "v1.54.0": namedLineOriginal, "v1.56.0": namedLineOriginal, "v1.57.0": namedLineOriginal}},
		{namedLineSecondPath, readMetricAnswersFrom(t, namedLineSecondPath)[mq.q], map[string]map[string]namedLinePair{"v1.49.0": namedLineSecond, "v1.56.0": namedLineSecondV156, "v1.57.0": namedLineSecondV157}},
	} {
		rec := observation.rec
		if rec == nil || rec.Inputs != "9dc6f709df9bc1ee" || rec.Inputs != mq.inputsHash() || len(rec.VL) != len(observation.profiles) || len(rec.Loki) != 4 || len(mq.reqs) != 4 {
			t.Fatalf("%s: check input, version and grid coverage", observation.path)
		}
		for _, version := range sortedKeysOf(observation.profiles) {
			outcomes := observation.profiles[version]
			if rec.VL[version] == nil {
				t.Fatalf("%s missing %s", observation.path, version)
			}
			seen := map[string]bool{}
			prof := diffProfiles()[0]
			prof.version = version
			for _, mr := range mq.reqs {
				run := runMetricHandler(t, prof, mr, &metricFront{version: version, answers: rec.VL[version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s missing %s", observation.path, version, mr.kind, missing[0])
				}
				pair, ok := outcomes[mr.kind]
				if !ok || seen[mr.kind] {
					t.Fatalf("%s unexpected or repeated grid %s", version, mr.kind)
				}
				seen[mr.kind] = true
				if err := pair.check(rec.Loki[mr.kind], run); err != nil {
					t.Errorf("%s %s %s: %v", observation.path, version, mr.kind, err)
				}
				if observation.path == namedLineSecondPath && mr.kind != "instant" && !namedLineFirstWindow[pair.proxy] {
					t.Errorf("%s %s %s: the proxy names %s, a line outside Loki's first failing window", observation.path, version, mr.kind, pair.proxy)
				}
				t.Logf("%s %s %s Loki=%s proxy=%s", observation.path, version, mr.kind, pair.loki, pair.proxy)
			}
		}
	}
}

// extractionListKnownRuns are the differences of extractionListKnown, with the registry case of each:
//   - semantics/unwrap-extraction-list-series-identity: what the extraction list's identity does not reach yet: count
//     over the series (first and last under a count too), quantile, rate and rate_counter under an aggregation, a
//     json alias, a ranking,
//     sort and a grouping by an extracted label, a count of lines;
//   - semantics/unwrap-per-series-identity-raw-rows: a range longer than the step keeps the stream's series (and an
//     ungrouped sum each line's) for what the identity does not serve (quantile, rate_counter, a json
//     alias); the identity's own shapes merge each series' step buckets into its window (listedIdentityWindows);
//   - semantics/stdvar-grouped-pooled-variance: an aggregation by labels over stdvar_over_time the identity does not
//     serve (a range longer than the step) takes the variance of the group's pooled samples (count by counts the
//     series since semantics/count-over-stdvar-answers-variance, of the stream after a list of more keys than the
//     unwrapped one: count over the series);
//   - metric-identity/structured-metadata-splits-series (owner-kept): Loki splits a stream's series by its structured
//     metadata (app um carries route=/sm on the lines without a route key); after `| logfmt amount` the proxy reads
//     that stream as one series, after `| logfmt amount, route` the metadata is the listed label and is read;
//   - semantics/extraction-list-empty-label: Loki labels a line without an extracted key with the key empty;
//   - semantics/unwrap-rate-counter-window-extrapolation: rate_counter's sixth digit;
//   - semantics/unwrap-conversion-error-names-another-line: checkExtractionNamedLines checks the historical pin and
//     the second recording. The original recording's instant and 60s rows name a series of Loki's recorded first
//     failing step with Loki's complete answer for it (compareMetric), so they are no longer listed.
var extractionListKnownRuns = []struct {
	id, q string
	kinds []string
}{
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (min_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (avg_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (sum_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (first_over_time({app="uw"} | logfmt amount | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (first_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (last_over_time({app="uw"} | logfmt amount | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (last_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sum(quantile_over_time(0.9, {app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step>range"}},
	{"semantics/unwrap-per-series-identity-raw-rows", `sum(quantile_over_time(0.9, {app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"step<range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sum by (ns) (quantile_over_time(0.9, {app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (quantile_over_time(0.9, {app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (stddev_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (rate({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sum(rate_counter({app="uw"} | logfmt amount | unwrap amount [5m]))`, []string{"instant", "step=range", "step>range"}},
	{"semantics/unwrap-per-series-identity-raw-rows", `sum(rate_counter({app="uw"} | logfmt amount | unwrap amount [5m]))`, []string{"step<range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sum by (ns) (rate_counter({app="uw"} | logfmt amount | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sum(rate_counter({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step>range"}},
	{"semantics/unwrap-per-series-identity-raw-rows", `sum(rate_counter({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"step<range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sum by (ns) (rate_counter({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (rate_counter({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (max_over_time({app="uj"} | json amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (rate({app="uj"} | json amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sum(quantile_over_time(0.9, {app="uj"} | json amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step>range"}},
	{"semantics/unwrap-per-series-identity-raw-rows", `sum(quantile_over_time(0.9, {app="uj"} | json amount, route | unwrap amount [5m]))`, []string{"step<range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (quantile_over_time(0.9, {app="uj"} | json amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sum(max_over_time({app="uj"} | json a="amount", route | unwrap a [5m]))`, []string{"instant", "step=range", "step>range"}},
	{"semantics/unwrap-per-series-identity-raw-rows", `sum(max_over_time({app="uj"} | json a="amount", route | unwrap a [5m]))`, []string{"step<range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (max_over_time({app="uj"} | json a="amount", route | unwrap a [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (rate({app="uj"} | json a="amount", route | unwrap a [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sum(quantile_over_time(0.9, {app="uj"} | json a="amount", route | unwrap a [5m]))`, []string{"instant", "step=range", "step>range"}},
	{"semantics/unwrap-per-series-identity-raw-rows", `sum(quantile_over_time(0.9, {app="uj"} | json a="amount", route | unwrap a [5m]))`, []string{"step<range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (quantile_over_time(0.9, {app="uj"} | json a="amount", route | unwrap a [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `max by (route) (max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `topk(2, max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sort_desc(max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]) by (route)`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `max_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]) without (pod)`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count_over_time({app="uw"} | logfmt route [5m])`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (count_over_time({app="uw"} | logfmt route [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (rate({app="uw"} | logfmt route [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count_over_time({app="uj"} | json route [5m])`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (count_over_time({app="uj"} | json route [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/extraction-list-empty-label", `max_over_time({app="uj"} | json a="amount", route | unwrap a [5m])`, []string{"step=range", "step<range", "step>range"}},
	{"semantics/extraction-list-empty-label", `min by (ns, route) (min_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/extraction-list-empty-label", `rate({app="uw"} | logfmt route [5m])`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/extraction-list-empty-label", `bytes_over_time({app="uw"} | logfmt route [5m])`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-rate-counter-window-extrapolation", `rate_counter({app="uw"} | logfmt amount | unwrap amount [5m])`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-rate-counter-window-extrapolation", `rate_counter({app="uw"} | logfmt amount, route | unwrap amount [5m])`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (stdvar_over_time({app="uw"} | logfmt amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (stdvar_over_time({app="uj"} | json amount, route | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"semantics/unwrap-extraction-list-series-identity", `sum(stdvar_over_time({app="uj"} | json a="amount", route | unwrap a [5m]))`, []string{"instant", "step=range", "step>range"}},
	{"semantics/unwrap-per-series-identity-raw-rows", `sum(stdvar_over_time({app="uj"} | json a="amount", route | unwrap a [5m]))`, []string{"step<range"}},
	{"semantics/unwrap-extraction-list-series-identity", `count by (ns) (stdvar_over_time({app="uj"} | json a="amount", route | unwrap a [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"metric-identity/structured-metadata-splits-series", `sum(max_over_time({app="um"} | logfmt amount | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
	{"metric-identity/structured-metadata-splits-series", `avg(avg_over_time({app="um"} | logfmt amount | unwrap amount [5m]))`, []string{"instant", "step=range", "step<range", "step>range"}},
}

// TestExtractionListIdentityMatchLoki replays the recorded answers through the handlers and holds every run to Loki's
// answer, or to its listed difference.
//
// conformance: quality/unwrap-named-line-replay, semantics/unwrap-extraction-list-conversion-error, semantics/unwrap-extraction-list-series-identity, semantics/unwrap-bare-range-exposes-parsed-labels, semantics/unwrap-per-series-identity-raw-rows, semantics/unwrap-over-time-range-windows-residual-forms, semantics/unwrap-conversion-error-names-another-line, semantics/count-over-stdvar-answers-variance, semantics/unwrap-conversion-error-first-failing-window
func TestExtractionListIdentityMatchLoki(t *testing.T) {
	short := testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1"
	t.Cleanup(querycorpus.PauseRecording())
	queries := extractionListQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, extractionListAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, extractionListAnswersPath)
	checked := false
	for _, mq := range queries {
		if mq.q == namedLineQuery {
			checkExtractionNamedLines(t, mq, answers[mq.q])
			checked = true
			break
		}
	}
	if !checked {
		t.Fatal("missing named-line witness")
	}
	if short {
		return
	}
	report := os.Getenv("LVP_XLIST_REPORT") == "1"
	type row struct{ match, runs int }
	table := map[string]*row{}
	seenKnown := map[string]bool{}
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
				if os.Getenv("LVP_XLIST_SENT") != "" && strings.Contains(mq.q, os.Getenv("LVP_XLIST_SENT")) && prof.name == diffProfiles()[0].name && mr.kind == "instant" {
					for _, k := range run.sent {
						t.Logf("SENT %s | %.400s", mq.q, k)
					}
				}
				d := compareMetric(loki, run)
				key := prof.name + " " + mr.kind
				if table[key] == nil {
					table[key] = &row{}
				}
				table[key].runs++
				known := extractionListKnown[mq.q][mr.kind]
				seenKnown[mq.q+"\x00"+mr.kind] = true
				switch {
				case report:
					if len(d.classes) == 0 {
						table[key].match++
						continue
					}
					if prof.name == diffProfiles()[0].name {
						var cs []string
						for c, ex := range d.classes {
							cs = append(cs, c+": "+ex)
						}
						sort.Strings(cs)
						t.Logf("DIFF %s | %s | %.600s", mr.kind, mq.q, strings.Join(cs, "; "))
						if os.Getenv("LVP_XLIST_EMIT") == "1" {
							b, _ := json.Marshal([]string{mq.q, mr.kind, strings.Join(cs, "; ")})
							t.Logf("EMIT %s", b)
						}
					}
				case len(d.classes) == 0 && known != "":
					t.Errorf("%s %s %s matches Loki: remove it from extractionListKnown (%s)", prof.name, mr.kind, mq.q, known)
				case len(d.classes) == 0:
					table[key].match++
				case known == "":
					for c, ex := range d.classes {
						t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
					}
				}
			}
		}
	}
	if !report {
		for q, kinds := range extractionListKnown {
			for kind := range kinds {
				if !seenKnown[q+"\x00"+kind] {
					t.Errorf("extractionListKnown lists %s %s, which the differential does not run", kind, q)
				}
			}
		}
	}
	keys := make([]string, 0, len(table))
	for k := range table {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "\n  %-32s %3d of %3d match Loki", k, table[k].match, table[k].runs)
	}
	t.Logf("extraction lists against Loki:%s", b.String())
}
