package querycorpus_test

import (
	"fmt"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of the bucket merge (internal/proxy/bare_root_bucket_merge.go) over keys Loki names alike: on
// different lines, zone.code on one line and zone_code on the next name one Loki series (zone_code), while the
// canonical value of VictoriaLogs' stats tells the two keys apart; on one line, Loki keeps the first of them in line
// order. The merge folds the buckets of the values of one series, picks the bucket rows of first and last by their
// time, and names the rows of a value holding both keys from their lines (bare_root_alike_keys.go); before, it left
// such a window to the raw evaluator, which answered 500 past the buffered bound (issue 2072).
//
//   - Data (alikeKeysFixture): json lines on job=ka and logfmt lines on job=kf, each line holding zone.code or
//     zone_code (in turn) with one of two values, and duration_ms; every seventh line holds both keys, in either
//     order (json: a nested {"zone":{"code":..}} for one of them; logfmt: an empty first value for some), and some json
//     lines hold two spellings VictoriaLogs keeps one of (an empty first key, a nested object next to a dotted key:
//     rootSpellingRows). No two lines
//     of a stream share a time: VictoriaLogs keeps no push order at one time (an open difference, see the case).
//   - Requests (metricRequests): an instant query, and query_range with the step equal to the range, a fifth of it and
//     three times it. Every function runs its step=range and step<range requests under a
//     -backend-max-buffered-response-bytes (alikeKeysBuf) the window's raw rows pass and its stats read does not: the
//     raw evaluator answers those 500, so only the merge can answer them as Loki does.
//   - Functions: every function the merge serves.
//
// The answers are recorded (alikeKeysAnswersPath; LVP_RUN_ORACLES=1 records them again, with GOMODCACHE set to a
// fresh directory when the shared module cache holds other copies of VictoriaLogs). Every run must match Loki, and a
// range run of a function whose buckets merge must be served by the bucket merge.

const alikeKeysAnswersPath = "testdata/bare-root-alike-keys-loki-diff.jsonl.gz"

// alikeKeysShapes are the query shapes, %s the function.
var alikeKeysShapes = []string{
	`%s({job="ka"} | json | unwrap duration_ms [5m])`,
	`%s({job="kf"} | logfmt | unwrap duration_ms [5m])`,
}

// alikeKeysBuf is the buffered bound of the merged runs: below the raw rows of the window (about 1 MiB), above the
// stats read of its four canonical values.
const alikeKeysBuf = 256 << 10

// alikeKeysFunctions are the functions of the differential; alikeKeysMerged those the merge must serve under the bound.
var (
	alikeKeysFunctions = []string{"avg_over_time", "max_over_time", "min_over_time", "stddev_over_time", "stdvar_over_time", "first_over_time", "last_over_time"}
	alikeKeysMerged    = map[string]bool{"avg_over_time": true, "max_over_time": true, "min_over_time": true, "stddev_over_time": true, "stdvar_over_time": true,
		"first_over_time": true, "last_over_time": true}
)

// alikeKeysFixture is the data of every query.
func alikeKeysFixture() metricFixture {
	f := metricFixture{Streams: []map[string]string{
		{"job": "ka", "app": "api", "pod": "a", "service_name": "api"},
		{"job": "kf", "app": "api", "pod": "f", "service_name": "api"},
	}}
	span := metricWindow + 20*time.Minute
	first := metricEnd.Add(-span)
	const every = 3 * time.Second
	for s, labels := range f.Streams {
		for i := 0; ; i++ {
			// Half a millisecond past a millisecond: every bound and step is whole milliseconds, so no line sits on a
			// window edge.
			at := first.Add(time.Duration(i)*every + time.Duration(s)*5*time.Second + time.Duration(i*7919%900)*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			key := "zone_code"
			if i%2 == 1 {
				key = "zone.code"
			}
			value, other, d := alikeKeysValues[(i/2)%2], alikeKeysValues[(i/2+1)%2], strconv.Itoa((i*7919+s*104729)%5000)
			line := fmt.Sprintf(`{%q:%q,"duration_ms":%s}`, key, value, d)
			if labels["job"] == "kf" {
				line = fmt.Sprintf(`%s=%s duration_ms=%s`, key, value, d)
			}
			if i%7 == 3 {
				// Both keys on one line: Loki keeps the first in line order (logfmt: the first non-empty value).
				switch {
				case labels["job"] == "kf" && i%4 == 3:
					line = fmt.Sprintf(`zone.code= zone_code=%s duration_ms=%s`, value, d)
				case labels["job"] == "kf":
					line = fmt.Sprintf(`%s=%s %s=%s duration_ms=%s`, key, value, alikeKeysOther(key), other, d)
				case i%4 == 3:
					line = fmt.Sprintf(`{"zone":{"code":%q},"zone_code":%q,"duration_ms":%s}`, value, other, d)
				default:
					line = fmt.Sprintf(`{%q:%q,%q:%q,"duration_ms":%s}`, key, value, alikeKeysOther(key), other, d)
				}
			}
			if i%7 == 5 && labels["job"] == "ka" {
				// Two spellings of the label where VictoriaLogs keeps one: an empty first key (VictoriaLogs drops it;
				// Loki keeps the empty label value), and a nested object next to a dotted key (VictoriaLogs
				// stores both as zone.code; Loki keeps the nested one, first in line order).
				switch i % 4 {
				case 1:
					line = fmt.Sprintf(`{"zone.code":"","zone_code":%q,"duration_ms":%s}`, value, d)
				case 3:
					line = fmt.Sprintf(`{"zone":{"code":%q},"zone.code":%q,"duration_ms":%s}`, value, other, d)
				}
			}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: line,
				Metadata: map[string]string{"detected_level": metricStreamLevels[s%len(metricStreamLevels)]}})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

// alikeKeysValues are the values of the keys.
var alikeKeysValues = [2]string{"east", "west"}

// alikeKeysOther is the other spelling of the key.
func alikeKeysOther(key string) string {
	if key == "zone_code" {
		return "zone.code"
	}
	return "zone_code"
}

// alikeKeysQueries are the differential's queries over alikeKeysFixture.
func alikeKeysQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := alikeKeysFixture()
	var out []metricQuery
	for _, fn := range alikeKeysFunctions {
		for _, shape := range alikeKeysShapes {
			q := fmt.Sprintf(shape, fn)
			p, err := planOfText(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			reqs := metricRequests(q, firstRangeOf(p.Root))
			if alikeKeysMerged[fn] {
				for i := range reqs {
					if reqs[i].kind == "step=range" || reqs[i].kind == "step<range" {
						reqs[i].bufLimit = alikeKeysBuf
						reqs[i].alsoDefaultBuffer = true
					}
				}
			}
			out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: reqs})
		}
	}
	return out
}

// TestBareRootAlikeKeysMatchesLoki replays the recorded answers through the handlers and holds every run to Loki's
// answer: one series per Loki label set (zone_code), whichever of zone.code and zone_code each line held, the first of
// them on a line holding both, with Loki's points.
//
// conformance: semantics/unwrap-bare-root-alike-keys-merge, semantics/unwrap-bare-root-alike-keys-route-open, semantics/unwrap-bare-root-json-empty-first-spelling, semantics/unwrap-bare-root-json-nested-next-to-dotted, loki_api_v1_query, loki_api_v1_query_range
func TestBareRootAlikeKeysMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := alikeKeysQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, alikeKeysAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, alikeKeysAnswersPath)
	type row struct{ match, runs, merged, mergeable int }
	table := map[string]*row{}
	nonEmpty := 0
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		merges := alikeKeysMerged[strings.SplitN(mq.q, "(", 2)[0]]
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki, ok := rec.Loki[mr.kind]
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
				runAlikeKeysLegacy(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]}, &loki)
				d := compareMetric(loki, run)
				if mr.alsoDefaultBuffer {
					checkCompactAlikeRead(t, prof, mr, mq.q, run)
					defaults := mr
					defaults.bufLimit = 0
					unbounded := runMetricHandler(t, prof, defaults, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
					if diff := compareMetric(loki, unbounded); len(diff.classes) > 0 {
						t.Errorf("%s %s %s: default buffer differs from Loki: %v", prof.name, mr.kind, rec.Q, diff.classes)
					}
					checkCompactAlikeRead(t, prof, defaults, mq.q, unbounded)
				}
				key := prof.name + " " + mr.kind
				if table[key] == nil {
					table[key] = &row{}
				}
				r := table[key]
				r.runs++
				if len(d.classes) == 0 {
					r.match++
				}
				for c, ex := range d.classes {
					t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
				}
				if merges && mr.bufLimit > 0 {
					// With lowering enabled these windows must still use the bucket merge.
					r.mergeable++
					if len(d.classes) == 0 && bucketMergeReads(run.sent) > 0 {
						r.merged++
					}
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
		fmt.Fprintf(&b, "\n  %-36s %3d of %3d match Loki, %3d of %3d mergeable runs served by the bucket merge", k, table[k].match, table[k].runs, table[k].merged, table[k].mergeable)
	}
	t.Logf("keys Loki names alike against Loki (%d non-empty Loki answers):%s", nonEmpty, b.String())
	for _, k := range keys {
		if table[k].merged != table[k].mergeable {
			t.Errorf("%s: %d runs served by the bucket merge, want %d", k, table[k].merged, table[k].mergeable)
		}
	}
	if want := len(queries) * len(metricKinds()) * len(diffProfiles()); nonEmpty != want {
		t.Errorf("%d of %d runs have a non-empty Loki answer, want all", nonEmpty, want)
	}
}

// Use the same raw reads when recording and replaying. The two aligned
// grids exercise both the single read and the bounded time chunks.
func runAlikeKeysLegacy(t *testing.T, prof diffProfile, mr metricRequest, front *metricFront, loki *metricLokiAnswer) {
	t.Helper()
	mr.loweringOff = true
	for {
		run := runMetricHandler(t, prof, mr, front)
		if loki != nil {
			if missing := answerRequests(run.missing); len(missing) > 0 {
				t.Fatalf("%s OFF %s missing %s", prof.name, mr.kind, missing[0])
			}
			if diff := compareMetric(*loki, run); len(diff.classes) > 0 {
				t.Errorf("%s OFF %s %s buffer=%d: %v", prof.name, mr.kind, mr.form.Get("query"), mr.bufLimit, diff.classes)
			}
			if bucketMergeReads(run.sent) > 0 {
				t.Errorf("%s OFF %s used bucket merge", prof.name, mr.kind)
			}
		}
		if !mr.alsoDefaultBuffer || mr.bufLimit == 0 {
			return
		}
		mr.bufLimit = 0
	}
}

// The same window with room for one projected read must keep every series,
// including the empty first spelling, without a second row or timestamp read.
func checkCompactAlikeRead(t *testing.T, prof diffProfile, mr metricRequest, query string, run metricHandlerRun) {
	t.Helper()
	if missing := answerRequests(run.missing); len(missing) > 0 {
		t.Fatalf("%s %s: missing compact read %s", prof.name, mr.kind, missing[0])
	}
	reads := 0
	for _, k := range run.sent {
		if strings.HasPrefix(k, "/select/logsql/query?") && strings.Contains(k, url.QueryEscape("| fields _time, _msg, __lvp_sid,")) {
			reads++
			aliased := strings.Contains(k, url.QueryEscape("| format if (__lvp_sid:="))
			if aliased != (mr.bufLimit > 0) {
				t.Errorf("%s %s %s: aliases=%t at buffer %d", prof.name, mr.kind, query, aliased, mr.bufLimit)
			}
		}
		if strings.Contains(k, url.QueryEscape("__lvp_sid:in(")) {
			t.Errorf("%s %s %s: unexpected selective reread", prof.name, mr.kind, query)
		}
	}
	if reads != 1 || bucketMergeReads(run.sent) == 0 {
		t.Errorf("%s %s %s: got %d projected reads, want one after the bucket read", prof.name, mr.kind, query, reads)
	}
}
