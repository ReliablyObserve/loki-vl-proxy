package querycorpus_test

import (
	"fmt"
	"maps"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
)

// The Loki differential of the JSON parser errors a metric fails on after the parser, over lines of the kinds a
// mixed production stream holds: JSON objects next to logfmt, access-log and database lines, every stream's lines
// spread over the whole window, so every window of every request holds lines `| json` rejects. Real Loki (the
// engine oracle) and real VictoriaLogs (v1.49.0 and v1.56.0) over the same data, through the proxy's handlers.
//
// What it pins (Loki's answers, recorded in parserErrorFailFastAnswersPath):
//
//   - A line `| json` rejects fails a metric that reaches the sample with __error__, whatever line_format or
//     label_format ends the pipeline, and whatever function wraps it (stddev of a count). A sum without grouping
//     needs no label, so Loki does not parse and answers; a label filter, a drop or an __error__ filter keeps its
//     answer, as before.
//   - An unwrap over the same lines is answered: the rejected line has no unwrapped label, so Loki drops its
//     sample (U1, U10 of the raw-row census). The failure is the line's own label, not the line's parse error.
//   - Under a buffered-body limit too small for the read (the census' 64 MiB), the proxy answers Loki's error, not
//     its own limit error: the check decides on the first failing line, before the read ends.

const parserErrorFailFastAnswersPath = "testdata/parser-error-failfast-loki-diff.jsonl.gz"

// parserErrorFailFastQueries are the differential's queries, all over {env="production"} with [1m] ranges.
var parserErrorFailFastQueries = []string{
	// C8, C11 and V6 of the census: Loki fails.
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" [1m]))`,
	`sum by (x) (bytes_over_time({env="production"} | json | label_format x="{{.app}}" [1m]))`,
	`stddev(count_over_time({env="production"} | json [1m]))`,
	// Spellings and wrappers of the same failure.
	`sum by (app) (rate({env="production"} | json | line_format "{{.method}} {{.path}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" | label_format x="{{.app}}" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x=app [1m]))`,
	`sum by (x, y) (count_over_time({env="production"} | json | label_format x="{{.app}}", y="{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method | upper}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{ printf \"%s-%s\" .method .path }}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{ if .method }}x{{ else }}y{{ end }}" [1m]))`,
	`topk(2, sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" [1m])))`,
	`sort(sum by (app) (rate({env="production"} | json | line_format "{{.method}}" [1m])))`,
	`stddev(sum by (app) (count_over_time({env="production"} | json [1m])))`,
	`stdvar(rate({env="production"} | json | line_format "{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" [1m])) / 2`,
	`rate({env="production"} | json | label_format x="{{.app}}" [1m])`,
	// The series a label_format writes, under the wrappers Loki keeps the error through.
	`topk(2, sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" [1m])))`,
	`sort(sum by (x) (rate({env="production"} | json | label_format x=app [1m])))`,
	`label_replace(rate({env="production"} | json | label_format x="{{.app}}" [1m]), "y", "$1", "x", "(.*)")`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" [1m])) / 2`,
	`max by (x) (sum by (x, app) (count_over_time({env="production"} | json | label_format x="{{.app}}" [1m])))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" [1m] offset 5m))`,
	// A label_format that reads no label adds no hint: Loki parses nothing under a sum without grouping.
	`sum(count_over_time({env="production"} | json | label_format x="const" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | label_format x="const" [1m]))`,
	// Loki answers: no label needed, or a stage keeps or filters the failing lines.
	`sum(count_over_time({env="production"} | json | line_format "{{.method}}" [1m]))`,
	`sum(bytes_over_time({env="production"} | json | label_format x="{{.app}}" [1m]))`,
	`stddev(sum(count_over_time({env="production"} | json | line_format "{{.method}}" [1m])))`,
	`sum by (app) (count_over_time({env="production"} | json | method="GET" | line_format "{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" | method="GET" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | __error__="" | line_format "{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | drop __error__, __error_details__ | line_format "{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" | drop __error__, __error_details__ [1m]))`,
	`sum by (app) (count_over_time({env="production"} | line_format "{{.method}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | logfmt | line_format "{{.level}}" | drop __error__, __error_details__ [1m]))`,
	// Lines cut after the keys the grouping and the templates read, and before the last of them (stream
	// edge-service): the parser fails with the labels it extracted before the failure, so the hints Loki derives from
	// the grouping, the filters and the label_format templates can change the answer.
	`sum by (method) (count_over_time({env="edge"} | json | line_format "{{.path}}" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x="{{.path}}" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x=path [1m]))`,
	`sum by (app) (count_over_time({env="edge"} | json | label_format x="{{.path}}" [1m]))`,
	`sum by (x) (count_over_time({env="edge"} | json | label_format x=method [1m]))`,
	`sum by (x) (count_over_time({env="edge"} | json | label_format x="{{.path}}" [1m]))`,
	`sum by (path) (count_over_time({env="edge"} | json | label_format x="{{.method}}" [1m]))`,
	`sum(count_over_time({env="edge"} | json | label_format x="{{.path}}" [1m]))`,
	`sum(count_over_time({env="edge"} | json | label_format x="{{.method}}" [1m]))`,
	`sum(count_over_time({env="edge"} | json | label_format x=path, y=method [1m]))`,
	`sum(count_over_time({env="edge"} | json | line_format "{{.path}}" [1m]))`,
	`sum by (app) (count_over_time({env="edge"} | json | line_format "{{.path}}" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | method="GET" | line_format "{{.path}}" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x="{{.path}}" | drop __error__, __error_details__ [1m]))`,
	`stddev(count_over_time({env="edge"} | json [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x="{{.path}}", y="{{.method}}" [1m]))`,
	`count_over_time({env="edge"} | json | label_format x="{{.path}}" [1m])`,
	// A label filter, a drop, a keep, a line filter or a format stage after a label_format runs on the line the parser
	// rejected too, over its labels (the stream's, what the parser extracted before it failed, what the label_format
	// wrote): a failing line the stages keep fails the metric, whatever label the filter reads (one the label_format
	// wrote, a stream label, a parsed one), and Loki answers when they drop every failing line or when a stage filters
	// or drops __error__ (semantics/parser-error-label-filter-after-format).
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x!="worker-service" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x=~"db-.*" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="api-gateway" or x="nginx-ingress" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x=app | x!="worker-service" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | app="db-postgres" [1m]))`,
	`sum by (y) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" | label_format y="{{.x}}" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" | line_format "{{.x}}" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | drop app [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | keep x [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" |= "duration" [1m]))`,
	`sum(count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" [1m]))`,
	`sum by (x) (rate({env="production"} | json | label_format x="{{.app}}" | x!="worker-service" [1m]))`,
	`topk(1, sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" [1m])))`,
	`count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" [1m])`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{ .app | ToUpper }}" | x="DB-POSTGRES" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="api-gateway" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.method}}" | x="GET" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | method="GET" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" | __error__="" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | drop __error__, __error_details__ [1m]))`,
	// Two operands over one plan with other filters: each decides on its own failing lines, in either order.
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="api-gateway" [1m])) + sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" [1m])) + sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="api-gateway" [1m]))`,
	// A filter's label is one of the parser's hints, a label the label_format wrote included: Loki's parser reads a cut
	// line to its end looking for it, and fails.
	`sum(count_over_time({env="edge"} | json | label_format x="{{.method}}" | x!="POST" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x="{{.method}}" | path="/a" [1m]))`,
	// Lines cut inside their JSON object whose extracted keys a filter keeps (stream edge-service): the filter before
	// or after the format reads what the parser extracted before the cut, and Loki fails; the read's own filter keeps
	// the cut line for the check (semantics/parser-error-label-filter-after-format).
	`sum by (method) (count_over_time({env="edge"} | json | label_format x="{{.method}}" | x="GET" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x="{{.path}}" | x="/a" [1m]))`,
	`sum by (method) (count_over_time({env="edge"} | json | method="GET" | label_format x="{{.path}}" [1m]))`,
	// Lines cut inside their JSON object whose extracted keys a template function's filter drops (stream edge-service):
	// Loki answers.
	`sum by (x) (count_over_time({env="edge"} | json | label_format x="{{ .method | ToUpper }}" | x="POST" [1m]))`,
	// A template function (the template pipeline route) whose filter drops every failing line, over more failing
	// lines than one lookup reads: Loki answers; one it keeps fails.
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{ .app | ToUpper }}" | x="API-GATEWAY" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{ .app | ToUpper }}" | x="API-GATEWAY" [5m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{ .app | ToUpper }}" | x=~"API.*" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{ .app | ToUpper }}" | x!="DB-POSTGRES" [1m]))`,
	// The kinds of a cut line (stream trunc-service): after whole keys, inside a key, inside a string, inside a number,
	// inside a nested object, an array, a cut object after whitespace, `{ }`, beside whole objects.
	`sum by (method) (count_over_time({env="trunc"} | json | label_format x="{{.method}}" | x="GET" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} | json | label_format x="{{.method}}" | x=~"G.+" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} | json | method="GET" | label_format x="{{.app}}" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} | json | method=~"G.+" | label_format x="{{.app}}" [1m]))`,
	`sum by (x) (count_over_time({env="trunc"} | json | label_format x="{{.status}}" | x="20" [1m]))`,
	// Indented lines that open no object (stream stack-service): a filter on a parsed label drops them, Loki answers;
	// without the filter they fail the metric.
	`sum by (level) (count_over_time({env="stack"} | json | level="info" [1m]))`,
	`sum by (level) (count_over_time({env="stack"} | json | level="error" [1m]))`,
	`sum by (x) (count_over_time({env="stack"} | json | label_format x="{{.level}}" | x="info" [1m]))`,
	`sum by (app) (count_over_time({env="stack"} | json [1m]))`,
	// A census that tells two groups apart by a stream label only (streams early-service and late-service).
	`sum by (x) (count_over_time({env="census"} | json | label_format x="{{ .app | ToUpper }}" | x="LATE-SERVICE" [1m]))`,
	`sum by (x) (count_over_time({env="census"} | json | label_format x="{{ .app | ToUpper }}" | x="NONE" [1m]))`,
	// One kind alone, by a line filter: a cut object after whitespace, an array, `{ }`, a line cut inside a string.
	`sum by (method) (count_over_time({env="trunc"} |~ "^\\s+\\{" | json | label_format x="{{.method}}" | x="GET" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} |~ "^\\[" | json | label_format x="{{.method}}" | x="GET" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} |= "{ }" | json | label_format x="{{.method}}" | x="GET" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} |~ "GE$" | json | label_format x="{{.method}}" | x!="GET" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} | json | label_format x="{{.method}}" | x!="GET" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} | json | label_format x="{{.method}}" | x="POST" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} | json | method!="GET" | label_format x="{{.app}}" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} | json | method="POST" | label_format x="{{.app}}" [1m]))`,
	`sum by (x) (count_over_time({env="trunc"} | json | label_format x="{{.req_method}}" | x="GET" [1m]))`,
	`sum(count_over_time({env="trunc"} | json | label_format x="{{.method}}" | x="GET" [1m]))`,
	`sum by (x) (count_over_time({env="trunc"} | json | label_format x="{{ .method | ToUpper }}" | x="GET" [1m]))`,
	`sum by (x) (count_over_time({env="trunc"} | json | label_format x="{{ .method | ToUpper }}" | x="POST" [1m]))`,
	`sum by (method) (count_over_time({env="trunc"} | json | label_format x="{{.app}}" [1m]))`,
	// More lines cut inside their object than -json-error-check-census-rows (stream bulk-service): the oldest failing
	// line is kept and decides at once (one row_min read, no page and no census).
	`sum by (x) (count_over_time({env="bulk"} | json | label_format x="{{.method}}" | x="GET" [1m]))`,
	// A line filter after the format reads the line: it keeps a failing line (Loki fails), or drops every one.
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{ .app | ToUpper }}" |= "payment" [1m]))`,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{ .app | ToUpper }}" |= "users" [1m]))`,
	// An unwrap over the same lines: Loki drops the rejected lines' samples and answers (U1, U10, I1, G1 of the census).
	`first_over_time({env="production"} | json | unwrap duration_ms [1m])`,
	`avg_over_time({env="production"} | json | unwrap duration_ms [1m])`,
	`avg_over_time({env="production"} | json | unwrap duration_ms [1m]) by (app)`,
	`quantile_over_time(0.95, {env="production"} | json | unwrap duration_ms [1m]) by (app)`,
	`sum by (app) (rate_counter({env="production"} | json | unwrap duration_ms [1m]))`,
	`sum by (app) (sum_over_time({env="production"} | json | status >= 500 | unwrap duration_ms [1m]))`,
}

// A filter after JSON reads a stored stream label even when parsing fails.
// Keep the HTTP receipts for both step sizes and the clean control (#2148).
const storedJSONDemo = `sum by (app) (count_over_time({env="demo"} | json | app="service-b" [5m]))`

func storedJSONDemoFixture() metricFixture {
	var f metricFixture
	for _, app := range []string{"service-a", "service-b"} {
		f.Streams = append(f.Streams, map[string]string{"env": "demo", "app": app, "service_name": app})
	}
	first := metricEnd.Add(-80 * time.Minute)
	for i := range 240 {
		for s := range 2 {
			line := `{"app":"service-other","method":"GET"}`
			if i%2 == 1 {
				line = `level=info msg="job completed"`
			}
			f.Entries = append(f.Entries, metricEntry{Stream: s, TS: first.Add(time.Duration(i)*20*time.Second + time.Duration(1+s)*time.Millisecond).UnixNano(), Line: line})
		}
	}
	f.Selected = len(f.Entries)
	return f
}

var parserErrorStoredFieldQueries = []string{
	storedJSONDemo,
	`sum by (app) (count_over_time({env="production"} | json | app="worker-service" [1m]))`,
	`sum by (app) (count_over_time({env="production"} | json | app="api-gateway" [1m]))`,
	`sum by (app) (rate({env="production"} | json | app=~"worker.*" [1m]))`,
	`sum by (app) (count_over_time({env="stack"} | json | app="stack-service" [1m]))`,
}

// parserErrorFailFastOpenQueries are recorded differences that stay open, with the statuses held as recorded per
// request kind, Loki's then the proxy's, so the day the proxy answers Loki's the row fails and moves to
// parserErrorFailFastQueries. One stays open: a template filter that drops every failing line of a window holding more
// lines cut inside their object than -json-error-check-census-rows (semantics/parser-error-tail-past-census-bound). Loki
// answers 200; the proxy answers as without the census (the template route its prefix's 400), after one read that
// stops past the bound. The instant query and a step longer than the range read too few cut lines to pass it.
var parserErrorFailFastOpenQueries = map[string]map[string][2]int{
	`sum by (x) (count_over_time({env="bulk"} | json | label_format x="{{ .method | ToUpper }}" | x="PATCH" [1m]))`: {
		"instant": {200, 200}, "step<range": {200, 400}, "step=range": {200, 400}, "step>range": {200, 200},
	},
}

// parserErrorFailFastCensus are rows whose range requests read a first lookup page of failing lines the stages all
// drop, so the census decides them (its group read is sent): the late stream's group is told apart by its stream label.
var parserErrorFailFastCensus = map[string]bool{
	`sum by (x) (count_over_time({env="census"} | json | label_format x="{{ .app | ToUpper }}" | x="LATE-SERVICE" [1m]))`: true,
	`sum by (x) (count_over_time({env="census"} | json | label_format x="{{ .app | ToUpper }}" | x="NONE" [1m]))`:         true,
}

// parserErrorFailFastNoLookup are rows whose failing lines a filter drops in VictoriaLogs and the read keeps none of
// for the check (indented lines that open no JSON object), and rows that filter or drop __error__: the proxy must
// answer them without a lookup or a census.
var parserErrorFailFastNoLookup = map[string]bool{
	`sum by (app) (count_over_time({env="production"} | json | __error__="" | line_format "{{.method}}" [1m]))`:                      true,
	`sum by (app) (count_over_time({env="production"} | json | drop __error__, __error_details__ | line_format "{{.method}}" [1m]))`: true,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" | drop __error__, __error_details__ [1m]))`: true,
	`sum by (method) (count_over_time({env="edge"} | json | label_format x="{{.path}}" | drop __error__, __error_details__ [1m]))`:   true,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | x="db-postgres" | __error__="" [1m]))`:      true,
	`sum by (x) (count_over_time({env="production"} | json | label_format x="{{.app}}" | drop __error__, __error_details__ [1m]))`:   true,
	`sum by (level) (count_over_time({env="stack"} | json | level="info" [1m]))`:                                                     true,
	`sum by (level) (count_over_time({env="stack"} | json | level="error" [1m]))`:                                                    true,
	`sum by (x) (count_over_time({env="stack"} | json | label_format x="{{.level}}" | x="info" [1m]))`:                               true,
}

// parserErrorFailFastBufLimited are the queries the differential also runs under a buffered-body limit too small
// for the read: the census' 64 MiB limit, at the size of this fixture.
var parserErrorFailFastBufLimited = map[string]bool{
	`stddev(count_over_time({env="production"} | json [1m]))`:                                    true,
	`sum by (app) (count_over_time({env="production"} | json | line_format "{{.method}}" [1m]))`: true,
	`avg_over_time({env="production"} | json | unwrap duration_ms [1m]) by (app)`:                false,
	`first_over_time({env="production"} | json | unwrap duration_ms [1m])`:                       false,
}

// parserErrorFailFastFixture is the data: one stream per kind of line, the lines of the repository's log
// generator (test/e2e-compat/log-generator.py), each stream's lines spread over the window and the range before it.
func parserErrorFailFastFixture() metricFixture {
	type kind struct {
		app  string
		line func(i int) string
	}
	kinds := []kind{
		{"api-gateway", func(i int) string {
			return `{"service":{"name":"api-gateway"},"method":"GET","path":"/api/v1/users","status":` + strconv.Itoa(200+i%3*150) +
				`,"duration_ms":` + strconv.Itoa(i%97+1) + `,"user_id":"usr_1","level":"info"}`
		}},
		{"worker-service", func(i int) string {
			if i%2 == 0 {
				return `level=info msg="job completed" queue=email job_id=job_ab12cd34 duration_ms=` + strconv.Itoa(i%97+1) + ` worker=w-1 retries=0`
			}
			return `level=info msg="job started" queue=email job_id=job_ab12cd34 worker=w-1`
		}},
		{"payment-service", func(i int) string {
			return `level=info msg="payment processed" tx_id=tx_abc amount=1.5 currency=USD provider=stripe latency_ms=` + strconv.Itoa(i%97+1) + ` user_id=usr_2`
		}},
		{"nginx-ingress", func(i int) string {
			return `10.0.0.1 - admin [01/Jan/2026:00:00:00 +0000] "GET /api/v1/orders HTTP/1.1" 200 5677 "-" "curl/8.4.0" 0.012`
		}},
		{"db-postgres", func(i int) string {
			return `2026-01-01 00:00:00 UTC [12345] app_prod LOG: duration: ` + strconv.Itoa(i%97+1) + `.5 ms  statement: SELECT 1`
		}},
	}
	kinds = append(kinds, kind{"edge-service", func(i int) string {
		// A line in four is cut after the keys a grouping or a template reads, and a line in four before the last
		// of them.
		switch i % 4 {
		case 0:
			return `{"app":"web","method":"GET","path":"/a"`
		case 1:
			return `{"app":"web","method":"GET"`
		}
		return `{"app":"web","method":"GET","path":"/a","duration_ms":` + strconv.Itoa(i%97+1) + `}`
	}})
	kinds = append(kinds, kind{"trunc-service", func(i int) string {
		// Every kind of a line cut inside its object, an array and `{ }`, beside whole objects.
		switch i % 10 {
		case 0:
			return `{"app":"web","method":"GET"`
		case 1:
			return `{"app":"web","meth`
		case 2:
			return `{"app":"web","method":"GE`
		case 3:
			return `{"app":"web","method":"GET","status":20`
		case 4:
			return `{"app":"web","req":{"method":"GET"`
		case 5:
			return `[{"app":"web","method":"GET"}]`
		case 6:
			return `  {"app":"web","method":"GET"`
		case 7:
			return `{ }`
		}
		return `{"app":"web","method":"GET","status":200,"req":{"method":"GET"}}`
	}})
	kinds = append(kinds, kind{"stack-service", func(i int) string {
		// JSON lines beside the indented continuation lines of a stack trace: Loki's parser rejects those and extracts
		// nothing, so a filter on a parsed label drops them, and the read keeps none of them for the check.
		switch i % 3 {
		case 1:
			return "\tat com.example.Handler.run(Handler.java:42)"
		case 2:
			return "    at com.example.Main.main(Main.java:7)"
		}
		return `{"app":"web","level":"info","msg":"request"}`
	}})
	// Two streams of lines that are no JSON, one only in the last sixth of the span: a census of a page of the early
	// stream's lines finds the late stream's group by its stream label alone.
	kinds = append(kinds, kind{"early-service", func(i int) string {
		return `level=info msg="tick" n=` + strconv.Itoa(i)
	}}, kind{"late-service", func(i int) string {
		if i < 200 {
			return ""
		}
		return `level=info msg="tock" n=` + strconv.Itoa(i)
	}})
	kinds = append(kinds, kind{"bulk-service", func(i int) string {
		// Half the lines cut inside their object, after the keys a template reads: more of them in the window than
		// -json-error-check-census-rows.
		if i%2 == 0 {
			return `{"app":"bulk","method":"GET","path":"/b"`
		}
		return `{"app":"bulk","method":"GET","path":"/b","status":200}`
	}})
	f := metricFixture{}
	first := metricEnd.Add(-metricWindow - 20*time.Minute)
	span := metricEnd.Sub(first)
	const perStream = 240
	for s, k := range kinds {
		env := "production"
		switch k.app {
		case "edge-service":
			env = "edge" // its own environment: the other queries' selector does not read the truncated lines
		case "trunc-service":
			env = "trunc"
		case "stack-service":
			env = "stack"
		case "early-service", "late-service":
			env = "census"
		case "bulk-service":
			env = "bulk"
		}
		lines := perStream
		if k.app == "bulk-service" {
			lines = 4000 // about 1,500 cut lines in a request's window and range
		}
		f.Streams = append(f.Streams, map[string]string{"env": env, "app": k.app, "service_name": k.app, "cluster": "us-east-1"})
		for i := 0; i < lines; i++ {
			at := first.Add(span*time.Duration(i)/time.Duration(lines) + time.Duration(s)*7*time.Millisecond + 500*time.Microsecond)
			if line := k.line(i); line != "" {
				f.Entries = append(f.Entries, metricEntry{Stream: s, TS: at.UnixNano(), Line: line})
			}
		}
	}
	sort.SliceStable(f.Entries, func(i, j int) bool { return f.Entries[i].TS < f.Entries[j].TS })
	f.Selected = len(f.Entries)
	return f
}

func parserErrorFailFastMetricQueries(t *testing.T) []metricQuery {
	t.Helper()
	fix := parserErrorFailFastFixture()
	var out []metricQuery
	all := append(slices.Clone(parserErrorFailFastQueries), parserErrorStoredFieldQueries...)
	closed := len(all)
	for q := range parserErrorFailFastOpenQueries {
		all = append(all, q)
	}
	sort.Strings(all[closed:])
	for _, q := range all {
		p, err := planOfText(q)
		if err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		data, reqs := fix, metricRequests(q, firstRangeOf(p.Root))
		if q == storedJSONDemo {
			data = storedJSONDemoFixture()
			for i := range reqs {
				if reqs[i].kind == "step>range" {
					reqs[i].form.Set("step", "600")
					reqs[i].route.Step = 10 * time.Minute
				}
			}
		}
		out = append(out, metricQuery{q: q, id: queryID("logql", q), plan: p, fix: data, reqs: reqs, httpReceipts: slices.Contains(parserErrorStoredFieldQueries, q)})
	}
	return out
}

// Check both lowering modes against the same status, Content-Type and
// complete HTTP error bytes, plus a filter that drops every failing row.
//
// conformance: semantics/json-parser-error-conditional-unpack, parser-error-and-label-collision, loki_api_v1_query_range
func TestJSONStoredFilterMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	var rows []metricQuery
	for _, mq := range parserErrorFailFastMetricQueries(t) {
		if mq.httpReceipts {
			rows = append(rows, mq)
		}
	}
	for _, off := range []bool{false, true} {
		for _, mq := range rows {
			for i := range mq.reqs {
				mq.reqs[i].loweringOff = off
			}
		}
		errors, values := checkErrorDifferential(t, parserErrorFailFastAnswersPath, rows, nil)
		grids := len(metricKinds()) * len(diffProfiles())
		if errors != 4*grids || values != grids {
			t.Fatalf("lowering off %t: got %d errors, %d successes, want %d and %d", off, errors, values, 4*grids, grids)
		}
	}
}

// TestParserErrorFailFastMatchesLoki replays the recorded answers through the handlers and holds every run to
// Loki's status and error text.
//
// conformance: semantics/json-parser-error-fail-fast
// conformance: semantics/parser-error-label-filter-after-format
// conformance: semantics/parser-error-tail-open
// conformance: semantics/parser-error-tail-past-census-bound
// conformance: semantics/json-parser-error-conditional-unpack
func TestParserErrorFailFastMatchesLoki(t *testing.T) {
	if testing.Short() && os.Getenv("CI") == "" && os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs every shape on a fresh proxy per request; run without -short")
	}
	t.Cleanup(querycorpus.PauseRecording())
	queries := parserErrorFailFastMetricQueries(t)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		if os.Getenv("LVP_METRIC_DIFF_RECORD") == "missing" {
			recordMissingMetricAnswers(t, parserErrorFailFastAnswersPath, queries)
		} else {
			recordMetricAnswers(t, parserErrorFailFastAnswersPath, queries)
		}
	}
	answers := readMetricAnswersFrom(t, parserErrorFailFastAnswersPath)
	lokiErrors, lokiAnswers, openEqual, openDiffer := 0, 0, 0, 0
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
				if kinds, open := parserErrorFailFastOpenQueries[mq.q]; open {
					// Open difference: held as recorded per request kind.
					want := kinds[mr.kind]
					run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
					if missing := answerRequests(run.missing); len(missing) > 0 {
						t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
					}
					if loki.Status != want[0] || run.status != want[1] {
						t.Errorf("%s %s %s: the open difference moved (Loki %d, proxy %d, recorded %v): if the proxy now answers Loki's, move the query to parserErrorFailFastQueries and close its open case (semantics/parser-error-tail-past-census-bound)", prof.name, mr.kind, mq.q, loki.Status, run.status, want)
					}
					if loki.Status == run.status {
						openEqual++
					} else {
						openDiffer++
					}
					continue
				}
				if loki.Status == 400 {
					lokiErrors++
				} else {
					lokiAnswers++
				}
				for _, limited := range []bool{false, true} {
					if limited {
						if !parserErrorFailFastBufLimited[mq.q] {
							continue
						}
						mr.bufLimit = 256 << 10 // below the fixture's rows (about 600 KiB): the read ends at its limit unless the check ends it first
					}
					run := runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
					for retry := 0; retry < 3 && (len(answerRequests(run.missing)) > 0 || run.status == 500 && loki.Status != 500); retry++ {
						time.Sleep(time.Duration(1+retry*retry*4) * time.Second)
						run = runMetricHandler(t, prof, mr, &metricFront{version: prof.version, answers: rec.VL[prof.version]})
					}
					if missing := answerRequests(run.missing); len(missing) > 0 {
						t.Fatalf("%s %s %s: VictoriaLogs request %s was not recorded: record them again with LVP_RUN_ORACLES=1", prof.name, mr.kind, mq.q, missing[0])
					}
					if parserErrorFailFastCensus[mq.q] && mr.kind != "instant" && !limited {
						census := false
						for _, sent := range sentStatsQueries(run.sent) {
							census = census || strings.Contains(sent, "row_min(_time)")
						}
						if !census {
							t.Errorf("%s %s %s: no census read", prof.name, mr.kind, mq.q)
						}
					}
					if parserErrorFailFastNoLookup[mq.q] {
						for _, sent := range sentStatsQueries(run.sent) {
							if strings.Contains(sent, "| filter NOT __vlp:*") {
								t.Errorf("%s %s %s: a lookup or census read for lines no filter keeps: %s", prof.name, mr.kind, mq.q, sent)
							}
						}
					}
					if limited && loki.Status == 200 {
						continue // under the tiny limit an answer is the proxy's own limit error: only Loki's failures are held
					}
					if diff := parserErrorDiff(loki, run, false); diff != "" {
						t.Errorf("%s %s limited=%v %s: %s", prof.name, mr.kind, limited, mq.q, diff)
					} else if diff := parserErrorSeriesLabelsDiff(loki, run); diff != "" {
						t.Errorf("%s %s limited=%v %s: %s", prof.name, mr.kind, limited, mq.q, diff)
					}
				}
			}
		}
	}
	if lokiErrors == 0 || lokiAnswers == 0 {
		t.Errorf("the differential needs both Loki's errors and answers: %d errors, %d answers", lokiErrors, lokiAnswers)
	}
	t.Logf("%d runs Loki fails, %d it answers, every one held to Loki's status and error text; open rows: %d runs equal, %d differ, held as recorded", lokiErrors, lokiAnswers, openEqual, openDiffer)
}

// parserErrorSeriesLabelsDiff holds the series a pipeline error names to the labels Loki gives a failing sample, "" when
// they hold. Loki names one failing series of its first erroring step at random, so the two series may be different
// samples; the labels a sample carries are not random: the stream's, those the parser extracted, the error labels, and
// the labels a label_format after the parser writes (a rename moves its source, a template writes the label even when
// it renders empty). Series of the same stream are equal label for label; series of other streams carry the same label
// names (a series without service_name, which a keep or a drop removed, is of no stream the comparison can tell).
// __error_details__ is left out of the comparison of two series of the same stream: lines of one stream cut at
// different places fail with other details (stream trunc-service), and one step can hold several of them.
// detected_level is left out where Loki's series carries none: the engine oracle runs no ingest-time level
// discovery, the stack's Loki does (the perf smoke's error_series check holds it there).
func parserErrorSeriesLabelsDiff(loki metricLokiAnswer, run metricHandlerRun) string {
	if loki.Status != 400 || run.status != 400 {
		return ""
	}
	_, wantSeries := maskPipelineErrorSeries(strings.TrimSpace(loki.Error))
	_, gotSeries := maskPipelineErrorSeries(strings.TrimSpace(proxyErrorText(run.body)))
	if wantSeries == "" || gotSeries == "" {
		return ""
	}
	want, err := parserErrorLabels(wantSeries)
	if err != nil {
		return "Loki's series does not read: " + err.Error()
	}
	got, err := parserErrorLabels(gotSeries)
	if err != nil {
		return "the proxy's series does not read: " + err.Error()
	}
	if _, ok := want["detected_level"]; !ok {
		delete(got, "detected_level")
	}
	names := func(m map[string]string) string {
		out := make([]string, 0, len(m))
		for name := range m {
			out = append(out, name)
		}
		sort.Strings(out)
		return strings.Join(out, ",")
	}
	if names(got) != names(want) {
		return fmt.Sprintf("names a series with labels %s where Loki's failing samples carry %s: proxy %s, Loki %s", names(got), names(want), gotSeries, wantSeries)
	}
	// A series a keep or a drop left without its stream's labels names no stream: any failing sample's labels hold.
	gotSame, wantSame := maps.Clone(got), maps.Clone(want)
	delete(gotSame, "__error_details__")
	delete(wantSame, "__error_details__")
	if got["service_name"] != "" && got["service_name"] == want["service_name"] && !maps.Equal(gotSame, wantSame) {
		return fmt.Sprintf("names another series of the same stream: proxy %s, Loki %s", gotSeries, wantSeries)
	}
	return ""
}
