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

// The Loki differential of the vector chains the plan composes: a vector aggregation over a nest of an unwrapped
// label, a range aggregation's own `by` under a vector aggregation, a `without ()` clause, and a stddev over the
// series of a parsed label. The proxy folds the chains lower.VectorChainOf names over their operand's answer at the
// root (internal/proxy/vector_chain.go) and answers a root `without ()` as its operand; the other shapes keep their
// routes and are listed in vectorChainKnown where they differ. Real Loki (the engine oracle, test/oracle/loki) and real VictoriaLogs
// (the serve oracle, test/oracle/vl, v1.54.0 and v1.49.0) over the same data, through the proxy's real query and
// query_range handlers, as the metric differential runs them (plan_loki_vl_metric_diff_test.go).
//
//   - Data (vectorChainFixture): logfmt lines on four streams of job=vcl (two pods of app=api in ns=a, two of app=web
//     in ns=b, each with a stream level, which is also its detected_level), json lines on the same layout under
//     job=vcj, and plain lines with an amount in their structured metadata under job=vcm (an unwrap with no parser
//     reads it; its series are only read under an aggregation by stream labels, since Loki's series also carry
//     structured metadata, metric-identity/structured-metadata-splits-series), and the logfmt layout again under
//     job=vcu with each stream at a cadence and a value level of its own, and under job=vcr with a line in four that
//     has no amount.
//   - Requests (metricRequests): an instant query, and query_range with the step equal to the range, a fifth of it
//     and three times it.
//
// The answers are recorded (vectorChainAnswersPath; LVP_RUN_ORACLES=1 records them again). Every run must match Loki,
// or be listed in vectorChainKnown with the registry case that holds the difference open; a listed run that matches
// fails too, so the list only shrinks. LVP_VCHAIN_REPORT=1 prints every run's result instead of failing.

const vectorChainAnswersPath = "testdata/vector-chain-loki-diff.jsonl.gz"

// vectorChainShapes are the differential's queries, by class.
var vectorChainShapes = []string{
	// a nest over an unwrapped label (VectorAgg nested unwrap)
	`max(sum without (pod) (max_over_time({job="vcl"} | logfmt amount | unwrap amount [5m])))`,
	`sum by (ns) (sum without (pod) (max_over_time({job="vcl"} | logfmt amount, route | unwrap amount [5m])))`,
	`max(sum without (pod) (rate({job="vcl"} | logfmt amount | unwrap amount [5m])))`,
	`sum without (pod) (sum by (pod, level) (rate({job="vcl"} | logfmt amount | unwrap amount [5m])))`,
	`sum without (pod) (sum by (pod, ns) (rate({job="vcm"} | unwrap amount [5m])))`,
	`avg by (app) (min by (app, pod) (sum_over_time({job="vcl"} | logfmt | unwrap amount [5m])))`,
	// a range aggregation's own by under a vector aggregation (VectorAgg grouping)
	`max(first_over_time({job="vcl"} | logfmt | unwrap amount [5m]) by (pod))`,
	`max(stdvar_over_time({job="vcj"} | json | unwrap duration_ms [5m]) by (pod))`,
	`sum by (app) (stddev_over_time({job="vcj"} | json | unwrap duration_ms [5m]) by (app, pod))`,
	`min by (ns) (avg_over_time({job="vcl"} | logfmt | unwrap amount [5m]) by (ns, app))`,
	// the same over series of uneven cadence (job vcu): a group's window mean is the mean of its lines, not of its
	// series' or buckets' means; the root operand alone is main's route
	`min by (ns) (avg_over_time({job="vcu"} | logfmt | unwrap amount [5m]) by (ns, app))`,
	`avg_over_time({job="vcu"} | logfmt | unwrap amount [5m]) by (ns, app)`,
	// lines without the unwrapped label among them (job vcr, as the bench generator's retry lines)
	`min by (ns) (avg_over_time({job="vcr"} | logfmt | unwrap amount [5m]) by (ns, app))`,
	`avg_over_time({job="vcr"} | logfmt | unwrap amount [5m]) by (ns, app)`,
	`avg_over_time({job="vcr"} | logfmt | unwrap amount [5m])`,
	`min_over_time({job="vcr"} | logfmt | unwrap amount [5m])`,
	`count_over_time({job="vcr"} | logfmt | unwrap amount [5m])`,
	// a without clause with no label (VectorAgg without empty)
	`sum without () (count_over_time({job="vcj"} | unpack [5m]))`,
	`sum without () (max_over_time({job="vcl"} | logfmt amount | unwrap amount [5m]))`,
	`sum without () (count_over_time({job="vcl"}[5m]))`,
	`max without () (rate({job="vcl"} | logfmt [5m]))`,
	// a stddev over the series of a parsed label (VectorAgg stddev parsed label operand)
	`stddev by (level) (stddev_over_time({job="vcj"} | json |= "error" | status >= 500 | unwrap duration_ms | __error__="" [5m]))`,
	`stddev by (pod) (last_over_time({job="vcl"} | logfmt | unwrap amount [5m]))`,
	`stdvar by (app) (max_over_time({job="vcl"} | logfmt | unwrap amount [5m]))`,
}

// vectorChainKnown are the runs that differ from Loki, by query and request kind, with the registry case holding the
// difference open. None is a chain the proxy folds (lower.VectorChainOf): each keeps the route it had, with the
// answers it had.
var vectorChainKnown = func() map[string]map[string]string {
	all := []string{"instant", "step=range", "step<range", "step>range"}
	known := map[string]map[string]string{}
	add := func(q, id string, kinds ...string) {
		known[q] = map[string]string{}
		for _, k := range kinds {
			known[q][k] = id
		}
	}
	// Loki's series of a range aggregation with no parser also split by structured metadata (vcm lines carry their
	// amount there); owner-kept.
	add(`sum without (pod) (sum by (pod, ns) (rate({job="vcm"} | unwrap amount [5m])))`,
		"metric-identity/structured-metadata-splits-series", all...)
	// sum_over_time of a parser's unwrapped label at the root reads the stream's series, not the parsed ones.
	add(`avg by (app) (min by (app, pod) (sum_over_time({job="vcl"} | logfmt | unwrap amount [5m])))`,
		"semantics/unwrap-per-series-identity-raw-rows", all...)
	// every parsed label of a parser of every key names a series of the operand.
	add(`max without () (rate({job="vcl"} | logfmt [5m]))`, "semantics/extracted-ungrouped-metric-raw-rows", all...)
	// a stddev or stdvar folds the series of the parsed labels, which its operand does not name on these kinds.
	const deviation = "semantics/stddev-stdvar-parsed-label-series-identity"
	add(`stddev by (level) (stddev_over_time({job="vcj"} | json |= "error" | status >= 500 | unwrap duration_ms | __error__="" [5m]))`,
		deviation, "step=range", "step<range", "step>range")
	add(`stddev by (pod) (last_over_time({job="vcl"} | logfmt | unwrap amount [5m]))`, deviation, "step<range")
	add(`stdvar by (app) (max_over_time({job="vcl"} | logfmt | unwrap amount [5m]))`, deviation, all...)
	// the root avg_over_time by labels of its own leaves out the lines without the unwrapped label; the Loki server
	// counts them in its mean (the recorded server answers). The vector chain's operand counts them.
	add(`avg_over_time({job="vcr"} | logfmt | unwrap amount [5m]) by (ns, app)`,
		"semantics/avg-over-time-by-counts-labelless-lines", all...)
	return known
}()

// vectorChainQueries are the differential's queries over vectorChainFixture.
func vectorChainQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := vectorChainFixture()
	var out []metricQuery
	for _, q := range vectorChainShapes {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
	}
	return out
}

// vectorChainFixture is the data of every query.
func vectorChainFixture() metricFixture {
	layout := []map[string]string{
		{"app": "api", "pod": "a", "ns": "a", "level": "info"},
		{"app": "api", "pod": "b", "ns": "a", "level": "warn"},
		{"app": "web", "pod": "c", "ns": "b", "level": "info"},
		{"app": "web", "pod": "d", "ns": "b", "level": "error"},
	}
	var f metricFixture
	for _, job := range []string{"vcl", "vcj", "vcm", "vcu", "vcr"} {
		for _, l := range layout {
			s := map[string]string{"job": job, "service_name": l["app"]}
			for k, v := range l {
				s[k] = v
			}
			f.Streams = append(f.Streams, s)
		}
	}
	span := metricWindow + 20*time.Minute
	first := metricEnd.Add(-span)
	const every = 37 * time.Second
	for s := range f.Streams {
		job := f.Streams[s]["job"]
		cadence := every
		if job == "vcu" {
			// Each series of job vcu at a cadence of its own, from several lines per step to one in several steps.
			cadence = []time.Duration{3 * time.Second, 29 * time.Second, 11 * time.Second, 47 * time.Second}[s%4]
		}
		for i := 0; ; i++ {
			// Each stream on a phase of its own, half a millisecond past a millisecond (every bound and step is whole
			// milliseconds, so no line sits on a window edge).
			at := first.Add(time.Duration(i)*cadence + time.Duration(s)*5*time.Second + time.Duration(i*7919%900)*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			value := (i*31 + s*7) % 97
			if job == "vcu" {
				// and at a level of its own, so a mean of the series' means is not the mean of their lines
				value += []int{0, 400, 150, 900}[s%4]
			}
			amount := strconv.Itoa(value)
			md := map[string]string{"detected_level": f.Streams[s]["level"]}
			var line string
			switch job {
			case "vcj":
				status := []string{"200", "404", "500", "503"}[(i+s)%4]
				word := []string{"ok", "error"}[(i/2+s)%2]
				line = `{"duration_ms":` + strconv.Itoa((i*13+s*5)%211) + `,"status":` + status + `,"route":"r` + strconv.Itoa(i%3) + `","msg":"` + word + ` request"}`
			case "vcl", "vcu":
				line = "amount=" + amount + " route=r" + strconv.Itoa(i%3) + " msg=done"
			case "vcr":
				line = "amount=" + amount + " route=r" + strconv.Itoa(i%3) + " msg=done"
				if i%4 == 1 {
					line = "attempt=" + strconv.Itoa(i%5) + " route=r" + strconv.Itoa(i%3) + " msg=retry"
				}
			default:
				line = "plain line " + strconv.Itoa(i)
				md["amount"] = amount
			}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: line, Metadata: md})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// TestVectorChainsMatchLoki replays the recorded answers through the handlers and holds every run to Loki's answer, or
// to its listed difference.
//
// conformance: semantics/aggregation-over-range-by-not-applied, semantics/nested-aggregation-outer-by-native-routes, semantics/without-empty-grouping-range-collapses, architecture-syntax-package-layering
func TestVectorChainsMatchLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	report := os.Getenv("LVP_VCHAIN_REPORT") == "1"
	queries := vectorChainQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, vectorChainAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, vectorChainAnswersPath)
	if base := os.Getenv("LVP_RECORD_LOKI_SERVER"); base != "" {
		recordVectorChainServer(t, base, queries)
	}
	server := readVectorChainServer(t)
	for _, q := range vectorChainServerQueries {
		if server[q] == nil {
			t.Fatalf("no recorded Loki server answers for %s: record them with LVP_RECORD_LOKI_SERVER=<Loki URL>", q)
		}
	}
	type row struct{ match, runs int }
	table := map[string]*row{}
	seenKnown := map[string]bool{}
	nonEmpty := 0
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		srv := server[mq.q]
		if srv != nil && srv.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded Loki server answers of %s are stale: record them again with LVP_RECORD_LOKI_SERVER=<Loki URL>", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki, ok := rec.Loki[mr.kind]
				if srv != nil {
					// The server's answer is the reference where it is recorded (vectorChainServerQueries).
					loki, ok = srv.Loki[mr.kind]
				}
				if !ok {
					t.Fatalf("no Loki answer for %s %s: record them again", mr.kind, mq.q)
				}
				if res, err := decodeMetricBody(loki.Body); loki.Status == 200 && err == nil && len(res.series) > 0 {
					nonEmpty++
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				d := compareMetric(loki, run)
				key := prof.name + " " + mr.kind
				if table[key] == nil {
					table[key] = &row{}
				}
				table[key].runs++
				known := vectorChainKnown[mq.q][mr.kind]
				seenKnown[mq.q+"\x00"+mr.kind] = true
				if report {
					verdict := "MATCH"
					if len(d.classes) > 0 {
						var cs []string
						for c, ex := range d.classes {
							cs = append(cs, c+": "+ex)
						}
						sort.Strings(cs)
						verdict = "DIFF " + strings.Join(cs, " | ")
					}
					ref := "engine"
					if srv != nil {
						ref = "server " + srv.Build
					}
					t.Logf("VCHAIN\t%s\t%s\t%s\t%s\t%s", prof.name, mr.kind, mq.q, ref, verdict)
				}
				switch {
				case len(d.classes) == 0 && known != "":
					if !report {
						t.Errorf("%s %s %s matches Loki: remove it from vectorChainKnown (%s)", prof.name, mr.kind, mq.q, known)
					}
				case len(d.classes) == 0:
					table[key].match++
				case known == "" && !report:
					for c, ex := range d.classes {
						t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
					}
				}
			}
		}
	}
	for q, kinds := range vectorChainKnown {
		for kind := range kinds {
			if !seenKnown[q+"\x00"+kind] {
				t.Errorf("vectorChainKnown lists %s %s, which the differential does not run", kind, q)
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
	t.Logf("vector chains against Loki (%d non-empty Loki answers):%s", nonEmpty, b.String())
	if nonEmpty < len(queries)*len(metricKinds())*len(diffProfiles())/2 {
		t.Errorf("only %d of the runs have a non-empty Loki answer", nonEmpty)
	}
}
