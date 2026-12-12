package querycorpus_test

import (
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of the last digits of min, max, first and last over time of an unwrapped label: real Loki
// (the engine oracle) and real VictoriaLogs (the serve oracle, v1.54.0 and v1.49.0) over the same data, through the
// proxy's real handlers, as the metric differential runs them (plan_loki_vl_metric_diff_test.go).
//
// VictoriaLogs' math parse of a value of 17 significant digits can land one ulp off (0.42857142857142855 reads as
// 0.4285714285714286), so its min(), max() and row picks of the converted value answered other last digits than
// Loki, which parses the text with strconv.ParseFloat. The stats keep the picked row with the text the gate copied
// and the proxy reads that text on every route: a bucket's row (internal/proxy minBucketStats, firstTextBucketStats),
// a group's row on the stats a range up to the step or an instant query sends, a min or max over the series of those
// rows (unwrapTextQuery), and a folded read (extremeFoldPick; lower.MetricRoute ExtremeText).
//
//   - Data (minMaxDigitsFixture): logfmt lines v=<n/7> on three streams of job=md, n spread over 0..996, so most
//     values are written with 17 significant digits; no two values of one stream are one ulp apart (VictoriaLogs'
//     parse cannot order those, semantics/min-max-over-time-loki-digits).
//   - Requests (metricRequests): an instant query, and query_range with the step equal to the range, a fifth of it
//     and three times it.
//
// The answers are recorded (minMaxDigitsAnswersPath; LVP_RUN_ORACLES=1 records them again).

const minMaxDigitsAnswersPath = "testdata/min-max-digits-loki-diff.jsonl.gz"

// minMaxDigitsShapes are the query shapes, %s the function.
var minMaxDigitsShapes = []string{
	`%s({job="md"} | logfmt | unwrap v [1m])`,
	`%s({job="md"} | logfmt | unwrap v [1m]) by (pod)`,
	`%s({job="md"} | logfmt | unwrap v [1m]) by (detected_level)`,
	`%s({job="md"} | logfmt | unwrap v [1m] offset 5m)`,
	`max by (pod) (%s({job="md"} | logfmt | unwrap v [1m]))`,
	`min(%s({job="md"} | logfmt | unwrap v [1m]))`,
}

// minMaxDigitsResidual are the runs (query, request kind) whose last digits still differ from Loki's: a min or max
// over the series of these functions reads VictoriaLogs' converted values (semantics/min-max-over-time-loki-digits-
// vector-forms, open, issue #2132; the same runs differ on main). A residual that matches Loki fails the test, so the
// list only shrinks; a new entry needs an open registry case.
var minMaxDigitsResidual = map[[2]string]bool{
	{`max by (pod) (min_over_time({job="md"} | logfmt | unwrap v [1m]))`, "step<range"}:  true,
	{`max by (pod) (min_over_time({job="md"} | logfmt | unwrap v [1m]))`, "step=range"}:  true,
	{`max by (pod) (min_over_time({job="md"} | logfmt | unwrap v [1m]))`, "step>range"}:  true,
	{`max by (pod) (last_over_time({job="md"} | logfmt | unwrap v [1m]))`, "step=range"}: true,
	{`min(last_over_time({job="md"} | logfmt | unwrap v [1m]))`, "step=range"}:           true,
}

// minMaxSpellings are the spellings of a value a line may hold that Loki and the gate both read as a number, one
// stream each (minMaxSpellingsFixture): the proxy reads the picked text, which it must write as Loki writes the number.
// A negative zero is not among them: Loki's engine writes it "-0" where Loki over its HTTP API answers "0", which
// TestUnwrapNegativeZeroMatchesRecordedLoki (internal/proxy) holds against recorded HTTP answers.
var minMaxSpellings = []string{"5.0", "1e3", "+5", ".5", "007", "INF", "-Infinity", "0x1p-2", "1.50", "1E-3", "5.", "+0.0"}

// minMaxSpellingsShapes are the query shapes over minMaxSpellingsFixture, %s the function; the last one selects no
// line: an aggregation that groups by nothing answers no sample over no input, as Loki.
var minMaxSpellingsShapes = []string{
	`%s({job="ms"} | logfmt | unwrap v [1m])`,
	`%s({job="ms"} | logfmt | unwrap v [1m]) by (pod)`,
	`max by (pod) (%s({job="ms"} | logfmt | unwrap v [1m]))`,
	`min(%s({job="ms", pod="none"} | logfmt | unwrap v [1m]))`,
}

// minMaxSpellingsFixture writes minMaxSpellings, one stream (pod) each, a line every 7 seconds.
func minMaxSpellingsFixture() metricFixture {
	var f metricFixture
	for i := range minMaxSpellings {
		f.Streams = append(f.Streams, map[string]string{"job": "ms", "app": "api", "pod": "s" + strconv.Itoa(i), "service_name": "api"})
	}
	first := metricEnd.Add(-(metricWindow + 20*time.Minute))
	for s, text := range minMaxSpellings {
		for i := 0; ; i++ {
			at := first.Add(time.Duration(i)*7*time.Second + time.Duration(s)*500*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: "v=" + text,
				Metadata: map[string]string{"detected_level": metricStreamLevels[s%len(metricStreamLevels)]}})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// minMaxDigitsQueries are the differential's queries over minMaxDigitsFixture and minMaxSpellingsFixture.
func minMaxDigitsQueries(t *testing.T) []metricQuery {
	t.Helper()
	var out []metricQuery
	for _, set := range []struct {
		fix    metricFixture
		shapes []string
	}{{minMaxDigitsFixture(), minMaxDigitsShapes}, {minMaxSpellingsFixture(), minMaxSpellingsShapes}} {
		for _, fn := range []string{"min_over_time", "max_over_time", "first_over_time", "last_over_time"} {
			for _, shape := range set.shapes {
				q := fmt.Sprintf(shape, fn)
				p, err := planOfText(q)
				if err != nil {
					t.Fatalf("%s: %v", q, err)
				}
				out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: set.fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
			}
		}
	}
	return out
}

// minMaxDigitsFixture is the data of every query.
func minMaxDigitsFixture() metricFixture {
	f := metricFixture{Streams: []map[string]string{
		{"job": "md", "app": "api", "pod": "a", "service_name": "api"},
		{"job": "md", "app": "api", "pod": "b", "service_name": "api"},
		{"job": "md", "app": "web", "pod": "c", "service_name": "web"},
	}}
	span := metricWindow + 20*time.Minute
	first := metricEnd.Add(-span)
	const every = 7 * time.Second
	for s := range f.Streams {
		for i := 0; ; i++ {
			// Each stream on a phase of its own, half a millisecond past a millisecond: no line on a window edge.
			at := first.Add(time.Duration(i)*every + time.Duration(s)*2*time.Second + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			n := (i*37 + s*11) % 997
			line := "v=" + strconv.FormatFloat(float64(n)/7, 'f', -1, 64)
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: line,
				Metadata: map[string]string{"detected_level": metricStreamLevels[s%len(metricStreamLevels)]}})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// seventeenDigits reports a value text of 17 significant digits: the values VictoriaLogs' math parse can move.
func seventeenDigits(text string) bool {
	v, err := strconv.ParseFloat(text, 64)
	if err != nil {
		return false
	}
	digits := strings.TrimLeft(strings.ReplaceAll(strings.TrimLeft(strconv.FormatFloat(v, 'e', -1, 64), "-"), ".", ""), "0")
	if at := strings.IndexByte(digits, 'e'); at >= 0 {
		digits = digits[:at]
	}
	return len(digits) >= 17
}

// TestMinMaxOverTimeMatchLokiDigits replays the recorded answers through the handlers and holds every run to Loki's
// answer, last digits included.
//
// conformance: semantics/min-max-over-time-loki-digits, semantics/min-max-over-time-loki-digits-stats-route
func TestMinMaxOverTimeMatchLokiDigits(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := minMaxDigitsQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, minMaxDigitsAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, minMaxDigitsAnswersPath)
	type row struct{ match, runs int }
	table := map[string]*row{}
	long, residuals := 0, 0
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
				if res, err := decodeMetricBody(loki.Body); loki.Status == 200 && err == nil {
					for _, s := range res.series {
						for _, v := range s.points {
							if seventeenDigits(v) {
								long++
							}
						}
					}
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				d := compareMetric(loki, run)
				residual := minMaxDigitsResidualFor(mq.q, mr.kind)
				if d.float {
					// compareMetric takes a value within the float tolerance as equal; the last digit is what
					// this test holds.
					d.add("writes another last digit", lastDigitExample(loki, run))
				}
				key := prof.name + " " + mr.kind
				if table[key] == nil {
					table[key] = &row{}
				}
				table[key].runs++
				if len(d.classes) == 0 {
					table[key].match++
					if residual {
						t.Errorf("%s %s %s matches Loki: remove it from minMaxDigitsResidual", prof.name, mr.kind, mq.q)
					}
					continue
				}
				if residual {
					residuals++
					t.Logf("listed residual: %s %s %s: %v", prof.name, mr.kind, mq.q, d.classes)
					continue
				}
				for c, ex := range d.classes {
					t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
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
		fmt.Fprintf(&b, "\n  %-36s %3d of %3d match Loki", k, table[k].match, table[k].runs)
	}
	t.Logf("min and max over time against Loki's last digits (%d Loki points of 17 significant digits; %d listed residual runs):%s", long, residuals, b.String())
	if long == 0 {
		t.Error("no Loki point of 17 significant digits: the data does not reach the difference")
	}
}

// minMaxDigitsResidualFor reports a run minMaxDigitsResidual lists.
func minMaxDigitsResidualFor(q, kind string) bool {
	return minMaxDigitsResidual[[2]string{q, kind}]
}

// lastDigitExample is the first point whose text differs from Loki's: the proxy's text and Loki's.
func lastDigitExample(loki metricLokiAnswer, run metricHandlerRun) string {
	want, werr := decodeMetricBody(loki.Body)
	got, gerr := decodeMetricBody([]byte(run.body))
	if werr != nil || gerr != nil {
		return "a value equal to Loki's only within the float tolerance"
	}
	keys := make([]string, 0, len(want.series))
	for k := range want.series {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		g, ok := got.series[k]
		if !ok {
			continue
		}
		w := want.series[k]
		stamps := make([]string, 0, len(w.points))
		for ts := range w.points {
			stamps = append(stamps, ts)
		}
		sort.Strings(stamps)
		for _, ts := range stamps {
			if gv, ok := g.points[ts]; ok && gv != w.points[ts] {
				return fmt.Sprintf("{%s} at %s: %s, Loki %s", k, ts, gv, w.points[ts])
			}
		}
	}
	return "a value equal to Loki's only within the float tolerance"
}
