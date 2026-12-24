package querycorpus_test

import (
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

const extractionListParentHintsAnswersPath = "testdata/extraction-list-parent-hints-loki-diff.jsonl.gz"

// extractionListParentHintsQueries are logfmt lists under a parent sum, whose grouping Loki's parser hints read
// (semantics/unwrap-extraction-list-range-grouping-hints), with the list naming the unwrapped label as a plain key or
// without an unwrap at all, and the count of the series of such lists.
var extractionListParentHintsQueries = []string{
	`sum by (currency) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`,
	`sum by (currency) (rate({app="till"} | logfmt currency, amount | unwrap amount [5m]))`,
	`sum(sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`,
	`sum by (currency) (count_over_time({app="till"} | logfmt currency, amount [5m]))`,
	`sum by (currency) (rate({app="till"} | logfmt currency, amount [5m]))`,
	`sum by (currency) (bytes_over_time({app="till"} | logfmt currency, amount [5m]))`,
	`sum by (currency, amount) (count_over_time({app="till"} | logfmt currency, amount [5m]))`,
	`sum by (currency) (count_over_time({app="till"} | logfmt currency, amount, shop [5m]))`,
	`sum by (currency) (sum by (currency, env) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m])))`,
	// The range function's own grouping sets the hints too.
	`max_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]) by (currency)`,
	`avg_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]) by (currency)`,
	`sum by (currency) (sum_over_time({app="till"} | logfmt amount, currency | unwrap amount [5m]))`,
	// The same nesting without a list, and without a parser.
	`sum by (env) (sum by (env, service_name) (sum_over_time({app="till"} | logfmt | unwrap amount [5m])))`,
	`sum by (env) (sum by (env, service_name) (count_over_time({app="till"} [5m])))`,
	// Without hints, or with a hinted label no list writes: every pair is read.
	`sum by (currency, env) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`,
	`sum without (env) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`,
	`max by (currency) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`,
	// The count of the series by a listed label (extractionListSeriesIdentityQueries holds the others).
	`count by (currency) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`,
}

// extractionListSeriesIdentityQueries are aggregations that read one value per series of a range function over an
// unwrapped label behind a logfmt parser: a series is the stream and the labels the parser writes (all but the
// unwrapped one), however many lines it holds.
func extractionListSeriesIdentityQueries() []string {
	var out []string
	for _, parser := range []string{"logfmt currency, amount", "logfmt"} {
		for _, fn := range []string{"sum_over_time", "rate", "max_over_time", "quantile_over_time"} {
			arg := ""
			if fn == "quantile_over_time" {
				arg = "0.5, "
			}
			inner := fmt.Sprintf(`%s(%s{app="till"} | %s | unwrap amount [5m])`, fn, arg, parser)
			for _, agg := range []string{"count(%s)", "max(%s)", "avg(%s)", "stddev(%s)", "topk(1, %s)"} {
				out = append(out, fmt.Sprintf(agg, inner))
			}
		}
	}
	return out
}

// extractionListRootJSONLines are json lines of a list: an id and a nested object beside the listed currency and
// amount, a currency missing, and a level key in the line (the level the stream's entry holds), which the list does not
// extract: a series has no level label of its own.
var extractionListRootJSONLines = []string{
	`{"amount":%d,"currency":"USD","id":"a","level":"info"}`,
	`{"currency":"EUR","amount":%d,"id":"b"}`,
	`{"amount":%d,"id":"c","level":"info"}`,
	`{"amount":%d,"currency":"USD","extra":{"currency":"JPY"}}`,
}

// extractionListRootLevelLines are logfmt lines of a list with a level key in the line.
var extractionListRootLevelLines = []string{
	"currency=USD amount=%d level=info",
	"currency=EUR amount=%d",
	"amount=%d level=info id=c",
	"amount=%d currency=USD level=info",
}

// extractionListRootDetectedLines are lines of a list with a detected_level key in the line: Loki's series keep the
// detected_level of the stream's entry, as the root route does; the raw evaluator (the lowering off, and a window
// shorter than the step) reads the line with a bare unpack of every key (the translator writes each json and logfmt
// list that way), which writes the line's key over the stored field: an open difference of the raw evaluator that was
// there before the lists took the root route (semantics/unwrap-parsed-series-identity).
var extractionListRootDetectedLines = []string{
	`{"amount":%d,"currency":"USD","detected_level":"warn"}`,
	`currency=EUR amount=%d detected_level=trace`,
}

// extractionListRootFunctions are the range functions the root bucket merge serves over a list.
var extractionListRootFunctions = []string{"sum_over_time", "avg_over_time", "max_over_time", "min_over_time", "first_over_time", "last_over_time", "stddev_over_time"}

// extractionListParentHintsDuplicates are lines with a listed key twice, under hints and without.
var extractionListParentHintsDuplicates = []string{
	"currency=USD amount=%d currency=EUR",
	"amount=%d currency=GBP amount=9",
	"amount=%d currency=JPY",
}

// extractionListParentHintsDuplicateQueries are the queries over extractionListParentHintsDuplicates.
var extractionListParentHintsDuplicateQueries = []string{
	`sum by (currency) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`,
	`sum by (currency) (count_over_time({app="till"} | logfmt currency, amount [5m]))`,
	`sum by (currency, env) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`,
	`sum without (env) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`,
	`sum by (currency) (sum_over_time({app="till"} | logfmt | unwrap amount [5m]))`,
	`sum by (currency, env) (sum_over_time({app="till"} | logfmt | unwrap amount [5m]))`,
}

// extractionListParentHintsSingle are lines of one listed key, once or twice, for a list of that key alone.
var extractionListParentHintsSingle = []string{
	"amount=%d",
	"amount=%d amount=9",
	"shop=s1 amount=%d",
}

// extractionListParentHintsSingleQueries are a list of the unwrapped key alone under a parent sum by none, by the
// unwrapped label and by a stream label, and the bare parser beside it.
var extractionListParentHintsSingleQueries = []string{
	`sum(sum_over_time({app="till"} | logfmt amount | unwrap amount [5m]))`,
	`sum by (amount) (sum_over_time({app="till"} | logfmt amount | unwrap amount [5m]))`,
	`sum by (env) (sum_over_time({app="till"} | logfmt amount | unwrap amount [5m]))`,
	`sum(sum_over_time({app="till"} | logfmt | unwrap amount [5m]))`,
	`sum by (env) (sum_over_time({app="till"} | logfmt | unwrap amount [5m]))`,
	`sum without (env) (sum_over_time({app="till"} | logfmt amount | unwrap amount [5m]))`,
}

// extractionListParentHintsOrders are lines that hold each listed key once, in both orders, with an unlisted key
// before, between or after them: only the order of the keys tells Loki's hinted parser from a read of every pair.
// The amounts repeat, so many lines share one series.
var extractionListParentHintsOrders = []string{
	"amount=%d currency=USD shop=s1",
	"currency=EUR amount=%d shop=s2",
	"shop=s3 amount=%d currency=GBP",
	"currency=JPY shop=s1 amount=%d",
	"level=info amount=%d currency=EUR",
}

// extractionListParentHintsOthers are the other lines of a list: a listed key missing, a key twice, and a quoted
// value that holds a pair.
var extractionListParentHintsOthers = []string{
	"amount=%d currency=USD",
	"amount=%d",
	"currency=CAD shop=s%d",
	"currency=USD amount=%d currency=EUR",
	"amount=%d currency=GBP amount=9",
	`msg="paid amount=7" currency=USD amount=%d`,
}

// extractionListParentHintsFixture is the fixture of lines over two streams.
func extractionListParentHintsFixture(lines []string) metricFixture {
	fix := metricFixture{Streams: []map[string]string{
		{"app": "till", "env": "prod", "service_name": "till"}, {"app": "till", "env": "dev", "service_name": "till"},
	}}
	start := metricEnd.Add(-metricWindow - 6*time.Minute)
	n := 0
	for ts := start; !ts.After(metricEnd); ts = ts.Add(23 * time.Second) {
		line := fmt.Sprintf(lines[n%len(lines)], 10+n%3)
		fix.Entries = append(fix.Entries, metricEntry{Stream: n % 2, TS: ts.UnixNano(), Line: line, Metadata: map[string]string{"detected_level": "info"}})
		n++
	}
	fix.Selected = len(fix.Entries)
	return fix
}

// extractionListParentHintsRows are the rows of the table: every query over the lines of the key orders, and each
// query again, under another selector, over the other lines.
func extractionListParentHintsRows(t *testing.T) []metricQuery {
	t.Helper()
	orders, others := extractionListParentHintsFixture(extractionListParentHintsOrders), extractionListParentHintsFixture(extractionListParentHintsOthers)
	for i := range others.Streams {
		others.Streams[i]["app"] = "till-other"
	}
	out := make([]metricQuery, 0, 2*len(extractionListParentHintsQueries)+40+len(extractionListParentHintsDuplicateQueries)+len(extractionListParentHintsSingleQueries))
	add := func(q string, fix metricFixture) {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		reqs := metricRequests(q, firstRangeOf(p.Root))
		for _, r := range reqs[:len(reqs):len(reqs)] {
			r.kind += " lowering off"
			r.loweringOff = true
			reqs = append(reqs, r)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs, httpReceipts: true})
	}
	for _, q := range extractionListParentHintsQueries {
		add(q, orders)
	}
	for _, q := range extractionListSeriesIdentityQueries() {
		add(q, orders)
	}
	for _, q := range extractionListParentHintsQueries {
		add(strings.ReplaceAll(q, `{app="till"}`, `{app="till-other"}`), others)
	}
	dups := extractionListParentHintsFixture(extractionListParentHintsDuplicates)
	for i := range dups.Streams {
		dups.Streams[i]["app"] = "till-dup"
	}
	for _, q := range extractionListParentHintsDuplicateQueries {
		add(strings.ReplaceAll(q, `{app="till"}`, `{app="till-dup"}`), dups)
	}
	single := extractionListParentHintsFixture(extractionListParentHintsSingle)
	for i := range single.Streams {
		single.Streams[i]["app"] = "till-one"
	}
	// A range function at the root over a list: the series are the stream and the listed labels, over every shape of
	// line (the key orders, a key missing, a key twice, a quoted value that holds a pair).
	// json lines with keys beside the listed ones: the list extracts the listed keys only, so no other key is part of a series.
	jsonLines := extractionListParentHintsFixture(extractionListRootJSONLines)
	for i := range jsonLines.Streams {
		jsonLines.Streams[i]["app"] = "till-json"
	}
	levelLines := extractionListParentHintsFixture(extractionListRootLevelLines)
	for i := range levelLines.Streams {
		levelLines.Streams[i]["app"] = "till-level"
	}
	detectedLines := extractionListParentHintsFixture(extractionListRootDetectedLines)
	for i := range detectedLines.Streams {
		detectedLines.Streams[i]["app"] = "till-detected"
	}
	add(`sum_over_time({app="till-detected"} | json currency, amount | unwrap amount [5m])`, detectedLines)
	add(`sum_over_time({app="till-detected"} | logfmt currency, amount | unwrap amount [5m])`, detectedLines)
	for _, fn := range extractionListRootFunctions {
		add(fn+`({app="till-json"} | json currency, amount | unwrap amount [5m])`, jsonLines)
		add(fn+`({app="till-level"} | logfmt currency, amount | unwrap amount [5m])`, levelLines)
	}
	for _, fn := range extractionListRootFunctions {
		root := fn + `({app="till"} | logfmt currency, amount | unwrap amount [5m])`
		add(root, orders)
		add(strings.ReplaceAll(root, `{app="till"}`, `{app="till-other"}`), others)
		add(strings.ReplaceAll(root, `{app="till"}`, `{app="till-dup"}`), dups)
		add(fn+`({app="till-one"} | logfmt amount | unwrap amount [5m])`, single)
	}
	for _, q := range extractionListParentHintsSingleQueries {
		add(strings.ReplaceAll(q, `{app="till"}`, `{app="till-one"}`), single)
	}
	return out
}

// The open cases of the table's known runs.
const (
	extractionListIdentityCase = "semantics/unwrap-parsed-series-identity"
	extractionListEmptyCase    = "semantics/extraction-list-empty-label"
	extractionListHintsCase    = "semantics/logfmt-parent-sum-hints-without-unwrap"
)

// extractionListParentHintsKnown are the runs that answer otherwise than Loki, each with its open case: the query, the
// case, and the request kinds (every kind, with the lowering on and off, when none is named). A run that comes to match
// Loki fails the test until it leaves the table.
var extractionListParentHintsKnown = []struct {
	q, id string
	kinds []string
}{
	{`sum_over_time({app="till-detected"} | json currency, amount | unwrap amount [5m])`, extractionListIdentityCase, []string{"instant lowering off", "step<range lowering off", "step=range lowering off", "step>range lowering off", "step>range"}},
	{`sum_over_time({app="till-detected"} | logfmt currency, amount | unwrap amount [5m])`, extractionListIdentityCase, []string{"instant lowering off", "step<range lowering off", "step=range lowering off", "step>range lowering off", "step>range"}},
	{`avg(max_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, []string{"instant lowering off", "step<range lowering off", "step=range lowering off", "step>range lowering off"}},
	{`avg(max_over_time({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, []string{"instant lowering off", "step<range lowering off", "step=range lowering off", "step>range lowering off"}},
	{`avg(quantile_over_time(0.5, {app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`avg(quantile_over_time(0.5, {app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`avg(rate({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`avg(rate({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`avg(sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`avg(sum_over_time({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`avg_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]) by (currency)`, extractionListHintsCase, nil},
	{`avg_over_time({app="till-other"} | logfmt currency, amount | unwrap amount [5m]) by (currency)`, extractionListEmptyCase, nil},
	{`count by (currency) (sum_over_time({app="till-other"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListEmptyCase, nil},
	{`count(max_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`count(max_over_time({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`count(quantile_over_time(0.5, {app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`count(quantile_over_time(0.5, {app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`count(rate({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`count(rate({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`count(sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`count(sum_over_time({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`max by (currency) (sum_over_time({app="till-other"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListEmptyCase, nil},
	{`max(quantile_over_time(0.5, {app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, []string{"step<range", "step<range lowering off", "step=range", "step=range lowering off", "step>range", "step>range lowering off"}},
	{`max(quantile_over_time(0.5, {app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, []string{"step<range", "step<range lowering off", "step=range", "step=range lowering off", "step>range", "step>range lowering off"}},
	{`max(rate({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`max(rate({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`max(sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`max(sum_over_time({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`max_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]) by (currency)`, extractionListHintsCase, nil},
	{`max_over_time({app="till-other"} | logfmt currency, amount | unwrap amount [5m]) by (currency)`, extractionListEmptyCase, nil},
	{`stddev(max_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`stddev(max_over_time({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`stddev(quantile_over_time(0.5, {app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`stddev(quantile_over_time(0.5, {app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`stddev(rate({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`stddev(rate({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`sum by (amount) (sum_over_time({app="till-one"} | logfmt amount | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (bytes_over_time({app="till"} | logfmt currency, amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (bytes_over_time({app="till-other"} | logfmt currency, amount [5m]))`, extractionListEmptyCase, nil},
	{`sum by (currency) (count_over_time({app="till"} | logfmt currency, amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (count_over_time({app="till"} | logfmt currency, amount, shop [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (count_over_time({app="till-dup"} | logfmt currency, amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (count_over_time({app="till-other"} | logfmt currency, amount [5m]))`, extractionListEmptyCase, nil},
	{`sum by (currency) (count_over_time({app="till-other"} | logfmt currency, amount, shop [5m]))`, extractionListEmptyCase, nil},
	{`sum by (currency) (rate({app="till"} | logfmt currency, amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (rate({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (rate({app="till-other"} | logfmt currency, amount [5m]))`, extractionListEmptyCase, nil},
	{`sum by (currency) (rate({app="till-other"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListEmptyCase, nil},
	{`sum by (currency) (sum by (currency, env) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m])))`, extractionListIdentityCase, []string{"step<range", "step<range lowering off"}},
	{`sum by (currency) (sum by (currency, env) (sum_over_time({app="till-other"} | logfmt currency, amount | unwrap amount [5m])))`, extractionListIdentityCase, nil},
	{`sum by (currency) (sum_over_time({app="till"} | logfmt amount, currency | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (sum_over_time({app="till-dup"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (sum_over_time({app="till-dup"} | logfmt | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency) (sum_over_time({app="till-other"} | logfmt amount, currency | unwrap amount [5m]))`, extractionListEmptyCase, nil},
	{`sum by (currency) (sum_over_time({app="till-other"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListEmptyCase, nil},
	{`sum by (currency, amount) (count_over_time({app="till"} | logfmt currency, amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency, amount) (count_over_time({app="till-other"} | logfmt currency, amount [5m]))`, extractionListEmptyCase, nil},
	{`sum by (currency, env) (sum_over_time({app="till-dup"} | logfmt | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum by (currency, env) (sum_over_time({app="till-other"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListEmptyCase, nil},
	{`sum by (env) (sum by (env, service_name) (sum_over_time({app="till"} | logfmt | unwrap amount [5m])))`, extractionListIdentityCase, []string{"step<range", "step<range lowering off"}},
	{`sum by (env) (sum by (env, service_name) (sum_over_time({app="till-other"} | logfmt | unwrap amount [5m])))`, extractionListIdentityCase, nil},
	{`sum by (env) (sum_over_time({app="till-one"} | logfmt | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum(sum_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum(sum_over_time({app="till-one"} | logfmt amount | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum(sum_over_time({app="till-one"} | logfmt | unwrap amount [5m]))`, extractionListHintsCase, nil},
	{`sum(sum_over_time({app="till-other"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListEmptyCase, nil},
	{`topk(1, max_over_time({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`topk(1, max_over_time({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`topk(1, quantile_over_time(0.5, {app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`topk(1, quantile_over_time(0.5, {app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`topk(1, rate({app="till"} | logfmt currency, amount | unwrap amount [5m]))`, extractionListIdentityCase, nil},
	{`topk(1, rate({app="till"} | logfmt | unwrap amount [5m]))`, extractionListIdentityCase, nil},
}

// TestExtractionListParentHintsMatchLoki replays the recorded answers of logfmt lists under a parent sum through the
// handlers, with the lowering on and off, instant and the three range kinds, against Loki's engine: under the parent's
// hints the parser stops once it has written every hinted label, so the order of the keys in the line decides the
// labels; and the count of the series of a list.
//
// conformance: semantics/unwrap-extraction-list-range-grouping-hints
func TestExtractionListParentHintsMatchLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := extractionListParentHintsRows(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, extractionListParentHintsAnswersPath, queries)
	}
	known := map[string]map[string]string{}
	for _, k := range extractionListParentHintsKnown {
		known[k.q] = map[string]string{}
	}
	for _, mq := range queries {
		for _, k := range extractionListParentHintsKnown {
			if k.q != mq.q {
				continue
			}
			for _, mr := range mq.reqs {
				if len(k.kinds) == 0 || slices.Contains(k.kinds, mr.kind) {
					known[mq.q][mr.kind] = k.id
				}
			}
		}
	}
	errors, values := checkErrorDifferential(t, extractionListParentHintsAnswersPath, queries, known)
	t.Logf("%d error answers (to the byte) and %d answers with values compared", errors, values)
	if values == 0 {
		t.Fatalf("%d answers with values compared, want some", values)
	}
}
