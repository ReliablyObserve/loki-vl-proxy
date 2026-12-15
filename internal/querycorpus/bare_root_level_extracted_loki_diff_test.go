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

// The Loki differential of the bucket merge's series labels when a parsed key is named like a stream label
// (internal/proxy/bare_root_bucket_merge.go): the streams hold a `level` label and their lines a `level` key, so
// Loki names the parsed one `level_extracted`. Real Loki (the engine oracle) and real VictoriaLogs (the serve oracle)
// over the same data, through the proxy's own handlers, as the bucket merge's differential
// (bare_root_bucket_merge_loki_diff_test.go). The answers are recorded beside it (LVP_RUN_ORACLES=1 records them
// again, with GOMODCACHE set to a fresh directory when the shared module cache holds other copies of VictoriaLogs).

const bareRootLevelAnswersPath = "testdata/bare-root-level-extracted-loki-diff.jsonl.gz"

// bareRootLevelFunctions are every function the bucket merge serves at the root.
var bareRootLevelFunctions = []string{"first_over_time", "last_over_time", "avg_over_time", "stddev_over_time", "stdvar_over_time", "max_over_time", "min_over_time"}

// jsonJob is the jobs whose lines are json; the others are logfmt.
var jsonJob = map[string]bool{"bv": true, "bn": true, "bu": true}

// bareRootLevelShapes are the query shapes, %s the function.
var bareRootLevelShapes = []string{
	`%s({job="bv"} | json | unwrap duration_ms [5m])`,
	`%s({job="bw"} | logfmt | unwrap duration_ms [5m])`,
	`%s({job="bn"} | json | unwrap duration_ms [5m])`,
	`%s({job="bm"} | logfmt | unwrap duration_ms [5m])`,
	`%s({job="bu"} | json | unwrap duration_ms [5m])`,
	`%s({job="bs"} | logfmt | unwrap duration_ms [5m])`,
}

// bareRootLevelFixture: a stream per `level` label value, its lines keyed with a `level` of their own (equal to the
// stream's on some, another on others, absent on a third), a route and the unwrapped value.
func bareRootLevelFixture() metricFixture {
	f := metricFixture{Streams: []map[string]string{
		{"job": "bv", "app": "api", "pod": "a", "level": "info", "service_name": "api"},
		{"job": "bv", "app": "api", "pod": "b", "level": "error", "service_name": "api"},
		{"job": "bw", "app": "web", "pod": "c", "level": "info", "service_name": "web"},
		{"job": "bw", "app": "web", "pod": "d", "level": "warn", "service_name": "web"},
		// A level on every line, the stream's own value: one canonical series per route.
		{"job": "bu", "app": "api", "pod": "g", "level": "info", "service_name": "api"},
		{"job": "bs", "app": "web", "pod": "h", "level": "error", "service_name": "web"},
		// No level label: a parsed level is a label of its own. Other keys are named like stream labels, with the
		// stream's value on some lines and another on the rest.
		{"job": "bn", "app": "api", "pod": "e", "service_name": "api"},
		{"job": "bm", "app": "web", "pod": "f", "service_name": "web"},
	}}
	span := metricWindow + 20*time.Minute
	first := metricEnd.Add(-span)
	const every = 29 * time.Second
	keyLevels := []string{"warn", "info", "debug", "error", ""}
	for s, labels := range f.Streams {
		for i := 0; ; i++ {
			at := first.Add(time.Duration(i)*every + time.Duration(s)*3*time.Second + time.Duration(i*7919%900)*time.Millisecond + 500*time.Microsecond)
			if !at.Before(metricEnd) {
				break
			}
			v := strconv.Itoa((i*7919+s*104729)%5000 + 1)
			route := []string{"/x", "/y"}[(i/3+s)%2]
			level := keyLevels[(i+s)%len(keyLevels)]
			if labels["job"] == "bu" || labels["job"] == "bs" {
				level = labels["level"]
			}
			// The line's keys: the unwrapped value, a route, and (on the streams of bn and bm) keys named like stream labels
			// with the stream's value on some lines and another on the rest; a level on four lines in five.
			pairs := [][2]string{{"duration_ms", v}, {"route", route}}
			if labels["job"] == "bn" || labels["job"] == "bm" {
				pairs = append(pairs, [2]string{"pod", []string{labels["pod"], "zz"}[(i/2)%2]}, [2]string{"app", []string{labels["app"], "other"}[i%2]})
			}
			if level != "" {
				pairs = append(pairs, [2]string{"level", level})
			}
			var parts []string
			for _, kv := range pairs {
				if jsonJob[labels["job"]] {
					parts = append(parts, strconv.Quote(kv[0])+":"+strconv.Quote(kv[1]))
				} else {
					parts = append(parts, kv[0]+"="+kv[1])
				}
			}
			line := strings.Join(parts, " ")
			if jsonJob[labels["job"]] {
				line = "{" + strings.Join(parts, ",") + "}"
			}
			// The detected_level Loki derives at ingest: the level label, else the line's level, else unknown.
			detected := map[bool]string{true: labels["level"], false: level}[labels["level"] != ""]
			if detected == "" {
				detected = "unknown"
			}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: line, Metadata: map[string]string{"detected_level": detected}})
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

func bareRootLevelQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := bareRootLevelFixture()
	var out []metricQuery
	for _, fn := range bareRootLevelFunctions {
		for _, shape := range bareRootLevelShapes {
			q := fmt.Sprintf(shape, fn)
			p, err := planOfText(q)
			if err != nil {
				t.Fatalf("%s: %v", q, err)
			}
			out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: fix, reqs: metricRequests(q, firstRangeOf(p.Root))})
		}
	}
	return out
}

// TestBareRootBucketMergeLevelExtractedMatchesLoki replays the recorded answers and holds every run to Loki's answer:
// the series (their labels, `level_extracted` among them) and the points.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRootBucketMergeLevelExtractedMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := bareRootLevelQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordMetricAnswers(t, bareRootLevelAnswersPath, queries)
	}
	answers := readMetricAnswersFrom(t, bareRootLevelAnswersPath)
	withExtracted := 0
	for _, mq := range queries {
		rec := answers[mq.q]
		if rec == nil || rec.Inputs != mq.inputsHash() {
			t.Fatalf("the recorded answers of %s are stale: record them again with LVP_RUN_ORACLES=1", mq.q)
		}
		for _, prof := range diffProfiles() {
			for _, mr := range mq.reqs {
				loki := rec.Loki[mr.kind]
				if strings.Contains(string(loki.Body), `"level_extracted"`) {
					withExtracted++
				}
				run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
				if missing := answerRequests(run.missing); len(missing) > 0 {
					t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
				}
				for c, ex := range compareMetric(loki, run).classes {
					t.Errorf("%s %s %s: %s: %s", prof.name, mr.kind, mq.q, c, ex)
				}
				// The merge must serve what it names: a fallback that matches Loki must not pass for it (a step above the
				// range is the raw evaluator's).
				if served := bucketMergeReads(run.sent) > 0; served != (mr.kind != "step>range") {
					t.Errorf("%s %s %s: served by the bucket merge: %v", prof.name, mr.kind, mq.q, served)
				}
			}
		}
	}
	if withExtracted == 0 {
		t.Error("no Loki answer holds a level_extracted series: the fixture does not collide")
	}
}
