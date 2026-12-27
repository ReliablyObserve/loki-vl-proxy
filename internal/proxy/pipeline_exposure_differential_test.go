package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// mainPipelineAddsLabels and mainExposureBefore are pipelineAddsLabels and
// exposureBefore as they were before the prefix exposure was taken from the
// running walk: copied from internal/proxy/loki_profile.go at 51a8c7625 with
// the two function names changed and the names set written in the canonical
// form of the current type (namesOf), and with one addition that is not in
// that copy: the detected_level rule of a label filter stage
// (levelFilterRules) is applied as pipelineAddsLabels applies it, by the same
// helper, so this comparison does not check that rule.
// TestDetectedLevelFilterIsNoLineFieldFilter pins it with a table of expected
// filters. They are the reference the running walk must equal, field by field,
// on every pipeline.
func mainPipelineAddsLabels(pipeline []logqlpkg.Stage) lineFieldExposure {
	var exposure lineFieldExposure
	for i, stage := range pipeline {
		switch s := stage.(type) {
		case *logqlpkg.ParserStage:
			full := len(s.Fields) == 0
			for _, f := range s.Fields {
				x := lineExtraction{name: f.Name, path: []string{f.Expression}, logfmt: s.Type == logqlpkg.ParserLogfmt}
				if !x.logfmt {
					x.path = lower.JSONExpressionPath(f.Expression)
				}
				if x.path != nil {
					exposure.extractions = append(exposure.extractions, x)
				}
			}
			switch s.Type {
			case logqlpkg.ParserRegexp:
				if re, err := regexp.Compile(s.Param); err == nil {
					exposure.regexps = append(exposure.regexps, re)
				}
			case logqlpkg.ParserJSON:
				exposure.jsonAll = exposure.jsonAll || full
			case logqlpkg.ParserLogfmt:
				exposure.logfmtAll = exposure.logfmtAll || full
				exposure.logfmt = true
			case logqlpkg.ParserUnpack:
				exposure.unpack = true
			}
		case *logqlpkg.LabelFilterStage:
			conditions := labelFilterConditions(s.Expr, mainExposureBefore(pipeline[:i]))
			exposure.filters = append(exposure.filters, levelFilterRules(conditions, pipeline[:i])...)
		case *logqlpkg.LabelFormatStage:
			before := mainExposureBefore(pipeline[:i])
			for _, f := range s.Formats {
				exposure.labelFormats = append(exposure.labelFormats, newLabelFormatTarget(f, before))
			}
		case *logqlpkg.KeepStage:
			exposure.kept = keepStageNames(s, exposure.kept)
		}
		if _, parser := stage.(*logqlpkg.ParserStage); parser {
			exposure.kept = nil
		}
	}
	exposure.names = namesOf(pipelineLineFields(pipeline))
	if numericEqualityPipeline(pipeline) {
		exposure.numericPipeline = pipeline
	}
	return exposure
}

// mainExposureBefore is what the stages of a pipeline prefix expose, without
// the per-stage details only the whole pipeline uses.
func mainExposureBefore(prefix []logqlpkg.Stage) lineFieldExposure {
	before := mainPipelineAddsLabels(prefix)
	before.filters, before.labelFormats, before.extractions = nil, nil, nil
	return before
}

// exposureStageMenu is one stage of each kind pipelineAddsLabels reads or
// passes over, in the spellings Loki accepts: parsers with and without
// extraction lists and flags, valid and invalid regexp expressions, every
// label filter value kind joined by and, or and a comma, __error__ filters,
// label_format templates, renames and __line__, keep and drop with matchers,
// line_format, line filters and decolorize.
var exposureStageMenu = []string{
	// parsers
	`| json`,
	`| json user`,
	`| json u="user", n="svc.name"`,
	`| json first="tags[0]", nested="svc[\"name\"]"`,
	`| json bad="a..b"`,
	`| logfmt`,
	`| logfmt --strict`,
	`| logfmt --keep-empty`,
	`| logfmt --strict --keep-empty user, code="status"`,
	`| logfmt status`,
	`| regexp "(?P<who>\\w+) (?P<code>\\d+)"`,
	`| regexp "(?P<status>\\d{3})"`,
	`| regexp "(?P<x>["`,
	`| regexp "(?=x)(?P<x>a)"`,
	`| pattern "<_> <user> <status>"`,
	`| pattern "<m> <_>"`,
	`| unpack`,
	// label filters: string, numeric, duration, bytes, ip
	`| user="u1"`,
	`| user!="u1"`,
	`| user=~"u.*"`,
	`| user!~"x.*"`,
	`| user=""`,
	`| status >= 500`,
	`| status == 200`,
	`| status = 200`,
	`| status != 404`,
	`| status < 300.5`,
	`| took > 10ms`,
	`| took = 1s`,
	`| size > 1KB`,
	`| size = 20B`,
	`| addr = ip("10.0.0.0/8")`,
	`| addr != ip("192.168.1.1")`,
	`| addr = "ip(10.0.0.1)"`,
	`| user="u1" and status >= 500`,
	`| user="u1" or user="u2"`,
	`| user="u1", status="200"`,
	`| (user="u1" or status > 500) and took < 1s`,
	`| app="gen"`,
	`| __error__=""`,
	`| __error__!=""`,
	// label_format
	`| label_format sev="{{.level}}"`,
	`| label_format who=user`,
	`| label_format l="{{ __line__ }}"`,
	`| label_format a="{{.user}}-{{.app}}", b=status`,
	`| label_format x="{{ if .user }}y{{ end }}"`,
	`| label_format status=code`,
	// keep and drop
	`| keep user, status`,
	`| keep user="u1", status`,
	`| keep level=~"err.*"`,
	`| drop user`,
	`| drop level="debug", status`,
	`| drop __error__, __error_details__`,
	// line stages
	`| line_format "{{.user}}"`,
	`| line_format "{{ __line__ }}"`,
	`|= "x"`,
	`!= "y"`,
	`|~ "a.*"`,
	`!~ "b"`,
	`|= ip("10.0.0.1")`,
	`|= "a" or "b"`,
	`| decolorize`,
}

// filterOrFormatStages counts the label filter and label_format stages, the
// stages for which the reference walks the prefix again.
func filterOrFormatStages(pipeline []logqlpkg.Stage) int {
	n := 0
	for _, stage := range pipeline {
		switch stage.(type) {
		case *logqlpkg.LabelFilterStage, *logqlpkg.LabelFormatStage:
			n++
		}
	}
	return n
}

// generatedExposureQueries returns the empty pipeline, every menu stage alone,
// every ordered pair of menu stages, and count pipelines of 3 to 10 stages
// drawn with a fixed seed (at most maxFiltersForReference label filter and
// label_format stages each, so the reference finishes).
func generatedExposureQueries(count int) []string {
	const selector = `{service_name="app"}`
	queries := []string{selector}
	for _, a := range exposureStageMenu {
		queries = append(queries, selector+" "+a)
		for _, b := range exposureStageMenu {
			queries = append(queries, selector+" "+a+" "+b)
		}
	}
	rng := rand.New(rand.NewPCG(1958, 1))
	for len(queries) < count {
		stages := make([]string, 3+rng.IntN(8))
		filters := 0
		for i := range stages {
			s := exposureStageMenu[rng.IntN(len(exposureStageMenu))]
			if strings.HasPrefix(s, "| label_format") || isMenuLabelFilter(s) {
				if filters == maxFiltersForReference {
					s = `| json`
				} else {
					filters++
				}
			}
			stages[i] = s
		}
		queries = append(queries, selector+" "+strings.Join(stages, " "))
	}
	return queries
}

// maxFiltersForReference bounds the label filter and label_format stages of a
// pipeline compared with the reference, whose time doubles with each.
const maxFiltersForReference = 10

func isMenuLabelFilter(s string) bool {
	if !strings.HasPrefix(s, "| ") {
		return false
	}
	for _, p := range []string{"| json", "| logfmt", "| regexp", "| pattern", "| unpack", "| label_format", "| keep", "| drop", "| line_format", "| decolorize"} {
		if strings.HasPrefix(s, p) {
			return false
		}
	}
	return true
}

// exposureSnapshots returns the prefix exposures an exposure holds, one per
// label filter or label_format stage (the conditions of one filter stage and
// the entries of one label_format stage share the snapshot of their stage),
// in stage order, with the stage index each belongs to.
func exposureSnapshots(pipeline []logqlpkg.Stage, e *lineFieldExposure) (snapshots []*lineFieldExposure, stageOf []int) {
	nf, nl := 0, 0
	for i, stage := range pipeline {
		switch s := stage.(type) {
		case *logqlpkg.LabelFilterStage:
			n := len(levelFilterRules(labelFilterConditions(s.Expr, lineFieldExposure{}), pipeline[:i]))
			for k := 0; k < n; k++ {
				snapshots, stageOf = append(snapshots, &e.filters[nf+k].before), append(stageOf, i)
			}
			nf += n
		case *logqlpkg.LabelFormatStage:
			for k := range s.Formats {
				snapshots, stageOf = append(snapshots, &e.labelFormats[nl+k].before), append(stageOf, i)
			}
			nl += len(s.Formats)
		}
	}
	return snapshots, stageOf
}

// exposureCoverage counts the branches of the walk a set of pipelines reached,
// so the differential can show it compared every kind it claims to.
type exposureCoverage struct {
	stages           map[string]int
	invalidRegexp    int
	keptBeforeFilter int
	keptReset        int
	numericPrefix    int
	empty            int
	snapshots        int
}

func (c *exposureCoverage) add(pipeline []logqlpkg.Stage) {
	if c.stages == nil {
		c.stages = map[string]int{}
	}
	if len(pipeline) == 0 {
		c.empty++
	}
	kept := false
	for i, stage := range pipeline {
		name := fmt.Sprintf("%T", stage)
		switch s := stage.(type) {
		case *logqlpkg.ParserStage:
			name += fmt.Sprintf("/%d/fields=%t/strict=%t/keepEmpty=%t", s.Type, len(s.Fields) > 0, s.Strict, s.KeepEmpty)
			if s.Type == logqlpkg.ParserRegexp {
				if _, err := regexp.Compile(s.Param); err != nil {
					c.invalidRegexp++
				}
			}
			if kept {
				c.keptReset++
			}
			kept = false
		case *logqlpkg.KeepStage:
			kept = true
		case *logqlpkg.LabelFilterStage, *logqlpkg.LabelFormatStage:
			c.snapshots++
			if kept {
				c.keptBeforeFilter++
			}
			if numericEqualityPipeline(pipeline[:i]) {
				c.numericPrefix++
			}
		}
		c.stages[name]++
	}
}

// checkExposureMatchesMain fails when the running walk's exposure of pipeline
// differs from the reference in any field, the prefix snapshots included, or
// when a write into one snapshot (or into the whole exposure) shows up in
// another one.
func checkExposureMatchesMain(t testing.TB, query string, pipeline []logqlpkg.Stage) {
	t.Helper()
	got, want := pipelineAddsLabels(pipeline), mainPipelineAddsLabels(pipeline)
	if canonical := canonicalExposure(got); !reflect.DeepEqual(canonical, want) {
		t.Fatalf("%s:\n got  %#v\n want %#v", query, canonical, want)
	}
	checkExposureSnapshotsIsolated(t, query, pipeline)
}

// checkExposureSnapshotsIsolated writes into one stage's snapshot (or into the
// whole exposure) at a time, in every way the shared state allows: a name added
// to its names set and a regexp appended to its regexps. Every other stage's
// snapshot and the whole exposure must keep the value a fresh walk gives.
//
// The snapshots share the running state of the walk, so a write that replaces
// an element of a kept map or of a regexps slice in place is not isolated; no
// code does that (TestExposureSharedStateIsNeverWrittenInPlace), and a write
// the walk made after a snapshot was taken would differ from the reference in
// checkExposureMatchesMain.
func checkExposureSnapshotsIsolated(t testing.TB, query string, pipeline []logqlpkg.Stage) {
	t.Helper()
	control := pipelineAddsLabels(pipeline)
	controlSnapshots, stageOf := exposureSnapshots(pipeline, &control)
	for k, s := range controlSnapshots {
		if cap(s.regexps) != len(s.regexps) {
			t.Fatalf("%s: snapshot %d (stage %d) can append into shared regexps: len %d cap %d", query, k, stageOf[k], len(s.regexps), cap(s.regexps))
		}
	}
	// The whole exposure's slice is the walk's own and may have room to append;
	// no snapshot reads past its own length.
	sentinel := regexp.MustCompile(`sentinel`)
	write := func(e *lineFieldExposure) {
		e.names.add("\x00written")
		e.regexps = append(e.regexps, sentinel)
		if !e.names.has("\x00written") {
			t.Fatalf("%s: the written name is not in the set it was added to", query)
		}
	}
	for target := -1; target < len(controlSnapshots); target++ {
		e := pipelineAddsLabels(pipeline)
		snapshots, _ := exposureSnapshots(pipeline, &e)
		if target < 0 {
			write(&e)
		} else {
			// The conditions of one stage share nothing but what the walk
			// shares, and each holds its own copy of the struct.
			write(snapshots[target])
		}
		for k, s := range snapshots {
			if target >= 0 && stageOf[k] == stageOf[target] {
				continue
			}
			if !reflect.DeepEqual(canonicalExposure(*s), canonicalExposure(*controlSnapshots[k])) {
				t.Fatalf("%s: writing into snapshot %d (stage %d) changed snapshot %d (stage %d)", query, target, stageOf[max(target, 0)], k, stageOf[k])
			}
		}
		if target >= 0 {
			whole, ctl := e, control
			whole.filters, whole.labelFormats, ctl.filters, ctl.labelFormats = nil, nil, nil, nil
			if !reflect.DeepEqual(canonicalExposure(whole), canonicalExposure(ctl)) {
				t.Fatalf("%s: writing into snapshot %d (stage %d) changed the whole exposure", query, target, stageOf[target])
			}
		}
	}
}

// TestPipelineAddsLabels_MatchesMainOnGeneratedPipelines: the exposure taken
// from the running walk equals the one main computed by walking each prefix
// again, on the empty pipeline, every stage kind alone, every ordered pair of
// stage kinds and seeded random pipelines of up to ten stages (repeated
// parsers, keep before and after a parser, numeric filters after a parser,
// invalid regexps), and a name or regexp added to one stage's snapshot shows
// in no other.
//
// conformance: profiles/stage-field-exposure
func TestPipelineAddsLabels_MatchesMainOnGeneratedPipelines(t *testing.T) {
	count := 30000
	if testing.Short() {
		count = 12000
	}
	var cov exposureCoverage
	rejected := 0
	queries := generatedExposureQueries(count)
	for _, query := range queries {
		lq, err := logqlpkg.ParseLogQuery(query)
		if err != nil {
			rejected++
			continue
		}
		cov.add(lq.Pipeline)
		checkExposureMatchesMain(t, query, lq.Pipeline)
	}
	// Every menu stage parses on its own, so the pairs and the random
	// pipelines reach every kind.
	for _, s := range exposureStageMenu {
		if _, err := logqlpkg.ParseLogQuery(`{service_name="app"} ` + s); err != nil {
			t.Errorf("menu stage %s does not parse: %v", s, err)
		}
	}
	for _, kind := range []string{
		"*logql.ParserStage/0/fields=false/strict=false/keepEmpty=false",
		"*logql.ParserStage/0/fields=true/strict=false/keepEmpty=false",
		"*logql.ParserStage/1/fields=false/strict=true/keepEmpty=false",
		"*logql.ParserStage/1/fields=false/strict=false/keepEmpty=true",
		"*logql.ParserStage/1/fields=true/strict=true/keepEmpty=true",
		"*logql.ParserStage/2/fields=false/strict=false/keepEmpty=false",
		"*logql.ParserStage/3/fields=false/strict=false/keepEmpty=false",
		"*logql.ParserStage/4/fields=false/strict=false/keepEmpty=false",
		"*logql.LabelFilterStage", "*logql.LabelFormatStage", "*logql.KeepStage", "*logql.DropStage",
		"*logql.LineFormatStage", "*logql.LineFilterStage", "*logql.DecolorizeStage",
	} {
		if cov.stages[kind] == 0 {
			t.Errorf("no generated pipeline holds %s", kind)
		}
	}
	for name, n := range map[string]int{
		"empty pipeline":                         cov.empty,
		"invalid regexp":                         cov.invalidRegexp,
		"keep before a filter or label_format":   cov.keptBeforeFilter,
		"parser resetting an earlier keep":       cov.keptReset,
		"numeric equality pipeline as a prefix":  cov.numericPrefix,
		"label filter or label_format snapshots": cov.snapshots,
	} {
		if n == 0 {
			t.Errorf("no generated pipeline reaches: %s", name)
		}
	}
	if rejected > 0 {
		t.Errorf("%d of %d generated queries do not parse", rejected, len(queries))
	}
	t.Logf("%d stage spellings, %d ordered pairs; %d pipelines, %d prefix snapshots compared; %d invalid regexps, %d keep-before-filter, %d keep resets, %d numeric prefixes",
		len(exposureStageMenu), len(exposureStageMenu)*len(exposureStageMenu), len(queries), cov.snapshots, cov.invalidRegexp, cov.keptBeforeFilter, cov.keptReset, cov.numericPrefix)
}

// FuzzPipelineAddsLabelsMatchesMain: on any log query the parser accepts, the
// running walk's exposure equals main's prefix walk and keeps its snapshots
// apart (checkExposureSnapshotsIsolated). Queries with more than maxFiltersForReference label filter and
// label_format stages are left out (the reference's time doubles with each).
//
// conformance: profiles/stage-field-exposure
func FuzzPipelineAddsLabelsMatchesMain(f *testing.F) {
	f.Add(`{service_name="app"}`)
	for _, s := range exposureStageMenu {
		f.Add(`{service_name="app"} ` + s)
	}
	for _, q := range labelFilterQueries() {
		f.Add(q)
	}
	for _, q := range []string{
		drilldownQuery(8, ""),
		drilldownQuery(3, ` | json | status >= 500 | label_format sev="{{.level}}" | keep status, sev`),
		`{a="b"} | json | logfmt | drop __error__, __error_details__ | x="1" | y!="2"`,
		`{a="b"} | regexp "(?P<code>\\d+)" | code="500" | label_format c=code | c="500"`,
		`{a="b"} | json a="x.y", b="z" | a="1" | logfmt q | q!="" | keep a, q | b="2"`,
		`{a="b"} | keep a | json | keep b | a="1" | label_format c=a | logfmt | c="2"`,
		`{a="b"} | json | status = 500 | method="GET" | unpack | k="v"`,
		`{a="b"} | status >= 500 | json | status = 404 | label_format m="{{.method}}"`,
		`{a="b"} | regexp "(?P<x>[" | x="1" | regexp "(?P<y>\\d)" | y="2"`,
		`{a="b"} | pattern "<_> <user>" | user="u1" | line_format "{{.user}}" | decolorize | user!=""`,
	} {
		f.Add(q)
	}
	f.Fuzz(func(t *testing.T, query string) {
		if len(query) > 2048 {
			return
		}
		lq, err := logqlpkg.ParseLogQuery(query)
		if err != nil || filterOrFormatStages(lq.Pipeline) > maxFiltersForReference {
			return
		}
		checkExposureMatchesMain(t, query, lq.Pipeline)
	})
}

// runWithin runs fn and fails the test when it has not returned within limit.
// The walk takes no context: a request that is cancelled does not stop it, so
// its time must be bounded by the query itself. The deadline is far above the
// time the running walk needs and far below the time a walk that recomputes
// each prefix would need (2^64 prefix walks for 64 filter stages), so the
// outcome does not depend on the machine.
func runWithin(t *testing.T, limit time.Duration, name string, fn func()) {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		fn()
	}()
	select {
	case <-done:
	case <-time.After(limit):
		t.Fatalf("%s did not finish within %s: the exposure of each stage's prefix must not be computed again per stage", name, limit)
	}
}

// deepPipelineQueries are queries with 64 label filter or label_format stages
// in the shapes Logs Drilldown and hand-written queries take: one filter per
// field, parsers between filters, label_format between filters, keep between
// filters. A walk that recomputes each prefix needs 2^64 prefix walks for any
// of them.
func deepPipelineQueries() map[string]string {
	var renames, mixed, kept strings.Builder
	renames.WriteString(`{service_name="app"} | json`)
	mixed.WriteString(`{service_name="app"}`)
	kept.WriteString(`{service_name="app"} | logfmt`)
	for i := 0; i < 64; i++ {
		fmt.Fprintf(&renames, ` | label_format l%d=user`, i)
		switch i % 4 {
		case 0:
			fmt.Fprintf(&mixed, ` | json | f%d="v"`, i)
		case 1:
			fmt.Fprintf(&mixed, ` | logfmt --strict | status >= %d`, 100+i)
		case 2:
			fmt.Fprintf(&mixed, ` | label_format g%d="{{.user}}"`, i)
		default:
			fmt.Fprintf(&mixed, ` | took > %dms, size < %dKB`, i, i+1)
		}
		fmt.Fprintf(&kept, ` | keep user, status | user!="x%d"`, i)
	}
	return map[string]string{
		"64 label filters (Drilldown)": drilldownQuery(64, ""),
		"64 label_format stages":       renames.String(),
		"64 mixed stages":              mixed.String(),
		"64 keep and filter stages":    kept.String(),
	}
}

// TestPipelineAddsLabels_DeepPipelinesFinish: the time of the walk no longer
// doubles with each label filter or label_format stage; 64 such stages finish
// well inside a hard deadline, and each filter keeps the exposure of its own
// prefix.
//
// conformance: profiles/stage-field-exposure
func TestPipelineAddsLabels_DeepPipelinesFinish(t *testing.T) {
	for name, query := range deepPipelineQueries() {
		pipeline := mustPipeline(t, query)
		var e lineFieldExposure
		runWithin(t, 20*time.Second, name, func() { e = pipelineAddsLabels(pipeline) })
		if n := filterOrFormatStages(pipeline); n != 64 {
			t.Fatalf("%s: %d label filter and label_format stages, want 64", name, n)
		}
		if snapshots, _ := exposureSnapshots(pipeline, &e); len(snapshots) == 0 || len(snapshots) != len(e.filters)+len(e.labelFormats) {
			t.Fatalf("%s: %d snapshots for %d filters and %d label_format entries", name, len(snapshots), len(e.filters), len(e.labelFormats))
		}
	}
	// One filter per field (the Drilldown shape): filter i sees the f0..f(i-1)
	// filters before it and no parser, like the first one.
	e := pipelineAddsLabels(mustPipeline(t, drilldownQuery(64, " | json | f0=\"v0\"")))
	for i, f := range e.filters[:64] {
		if f.name != fmt.Sprintf("f%d", i) || f.before.jsonAll || f.matchesEmpty {
			t.Fatalf("filter %d: %q jsonAll=%t matchesEmpty=%t", i, f.name, f.before.jsonAll, f.matchesEmpty)
		}
	}
	if last := e.filters[64]; last.name != "f0" || !last.before.jsonAll {
		t.Fatalf("filter after | json: %q jsonAll=%t", last.name, last.before.jsonAll)
	}
}

// TestQueryRange_DeepPipelinesAnswer: a log query and a metric query with 64
// label filter or label_format stages are answered through the query_range
// and query handlers well inside a hard deadline, on the buffered, streamed
// and windowed paths.
//
// conformance: profiles/stage-field-exposure, loki_api_v1_query_range
func TestQueryRange_DeepPipelinesAnswer(t *testing.T) {
	srv := httptest.NewServer(&stageFieldsBackend{})
	defer srv.Close()
	for _, path := range []string{"buffered", "streamed", "windowed"} {
		p := lineFieldsProxy(t, srv.URL, path)
		for name, query := range deepPipelineQueries() {
			for _, q := range []string{query, `count_over_time(` + query + ` [1m])`} {
				runWithin(t, 20*time.Second, path+" "+name, func() {
					w := deepQueryRange(p, q)
					if w.Code != http.StatusOK {
						t.Errorf("%s %s: status %d %.300s", path, q, w.Code, w.Body.String())
					}
				})
			}
		}
	}
}

func deepQueryRange(p *Proxy, query string) *httptest.ResponseRecorder {
	q := url.Values{}
	q.Set("query", query)
	// 17:00 to 17:30 on 2026-10-01: the stageFieldsBackend rows lie inside.
	q.Set("start", "1790874000000000000")
	q.Set("end", "1790875800000000000")
	q.Set("limit", "10")
	q.Set("step", "60")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+q.Encode(), nil)
	ctx, cancel := context.WithTimeout(req.Context(), time.Minute)
	defer cancel()
	w := httptest.NewRecorder()
	p.handleQueryRange(w, req.WithContext(ctx))
	return w
}

// exposureProxy is lineFieldsProxy with a label style and a metadata field
// mode of choice.
func exposureProxy(t *testing.T, backendURL, path string, style LabelStyle, mode MetadataFieldMode) *Proxy {
	t.Helper()
	p, err := New(Config{
		BackendURL:                 backendURL,
		Cache:                      cache.New(30*time.Second, 100),
		LogLevel:                   "error",
		EmitStructuredMetadata:     true,
		StreamResponse:             path == "streamed",
		QueryRangeWindowingEnabled: path == "windowed",
		QueryRangeSplitInterval:    15 * time.Minute,
		LabelStyle:                 style,
		MetadataFieldMode:          mode,
		LabelFilterRefillMaxPages:  DefaultLabelFilterRefillMaxPages,
	})
	if err != nil {
		t.Fatalf("failed to create proxy: %v", err)
	}
	return p
}

// metricResult runs a metric query_range and returns its result, or the
// status and body when it is not a 200.
func metricResult(t *testing.T, p *Proxy, query string) string {
	t.Helper()
	w := deepQueryRange(p, query)
	if w.Code != http.StatusOK {
		return fmt.Sprintf("status %d: %s", w.Code, w.Body.String())
	}
	var resp struct {
		Data struct {
			ResultType string          `json:"resultType"`
			Result     json.RawMessage `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
		t.Fatalf("%s: decode: %v %s", query, err, w.Body.String())
	}
	return resp.Data.ResultType + " " + string(resp.Data.Result)
}

// TestLabelFilterRepeatedAnswersLikeOnce: Loki evaluates a label filter stage
// on the labels the stages before it leave, so repeating the stage keeps the
// answer of one copy. Each filter below answers as Loki does (the counts are
// those TestLogQuery_LabelFilterOnLineFieldLikeLoki and the e2e comparison
// with Loki hold for one copy) with 1, 2 and 24 copies, on the buffered,
// streamed and windowed paths, with and without categorize-labels; the
// metric query over it answers the same for every count of copies (the test
// backend does not evaluate VictoriaLogs filters, so only the proxy's part of
// the metric answer is compared); and in
// every label style and metadata field mode the answer with 24 copies is the
// answer with one.
//
// conformance: profiles/stage-field-exposure, profiles/label-filter-on-line-field, loki_api_v1_query_range
func TestLabelFilterRepeatedAnswersLikeOnce(t *testing.T) {
	cases := []struct {
		prefix, filter, suffix string
		want                   int // entries in the Loki-compatible profile
	}{
		{`{app="gen"}`, `| user="u1"`, ``, 0},
		{`{app="gen"}`, `| user=~"u.*"`, ``, 0},
		{`{app="gen"}`, `| status > 100`, ``, 0},
		{`{app="gen"}`, `| svc_name="api"`, ``, 0},
		{`{app="gen"}`, `| user="u1"`, ` | json`, 0},
		{`{app="gen"} | json user`, `| status="200"`, ``, 0},
		{`{app="gen"} | json`, `| user="u1"`, ``, 1},
		{`{app="gen"} | json user`, `| user="u1"`, ``, 1},
		{`{app="gen"}`, `| user!="u1"`, ``, 1},
		{`{app="gen"}`, `| user=""`, ``, 1},
		{`{app="gen"}`, `| k8s_pod_name="pod-1"`, ``, 1},
		{`{app="gen"}`, `| app="gen"`, ``, 1},
		{`{app="gen"}`, `| user="u1" or app="gen"`, ``, 1},
		{`{app="pl"}`, `| user="u1"`, ``, 1},
	}
	query := func(i, copies int) string {
		c := cases[i]
		return c.prefix + strings.Repeat(" "+c.filter, copies) + c.suffix
	}
	srv := httptest.NewServer(&stageFieldsBackend{})
	defer srv.Close()
	series := 0
	for _, path := range []string{"buffered", "streamed", "windowed"} {
		p := lineFieldsProxy(t, srv.URL, path)
		for i, c := range cases {
			once := metricResult(t, p, `count_over_time(`+query(i, 1)+` [1m])`)
			if once != "matrix []" {
				series++
			}
			for _, copies := range []int{1, 2, 24} {
				q := query(i, copies)
				for _, categorize := range []bool{true, false} {
					if got := len(stageRows(t, p, q, categorize)); got != c.want {
						t.Errorf("%s %s (categorize-labels %v): %d entries, want %d", path, q, categorize, got, c.want)
					}
				}
				if got := metricResult(t, p, `count_over_time(`+q+` [1m])`); got != once {
					t.Errorf("%s count_over_time(%s [1m]): %s, want the answer of one copy %s", path, q, got, once)
				}
			}
		}
	}
	if series == 0 {
		t.Error("no metric query answered a series: the metric comparison compares nothing")
	}
	for _, style := range []LabelStyle{LabelStyleUnderscores, LabelStylePassthrough} {
		for _, mode := range []MetadataFieldMode{MetadataFieldModeTranslated, MetadataFieldModeHybrid, MetadataFieldModeNative} {
			p := exposureProxy(t, srv.URL, "buffered", style, mode)
			for i := range cases {
				for _, categorize := range []bool{true, false} {
					once, deep := stageRows(t, p, query(i, 1), categorize), stageRows(t, p, query(i, 24), categorize)
					if !reflect.DeepEqual(once, deep) {
						t.Errorf("%s/%s %s (categorize-labels %v): 24 copies answer %+v, one copy %+v", style, mode, cases[i].filter, categorize, deep, once)
					}
				}
				once, deep := metricResult(t, p, `count_over_time(`+query(i, 1)+` [1m])`), metricResult(t, p, `count_over_time(`+query(i, 24)+` [1m])`)
				if once != deep {
					t.Errorf("%s/%s count_over_time over %s: 24 copies answer %s, one copy %s", style, mode, cases[i].filter, deep, once)
				}
			}
		}
	}
}

// BenchmarkPipelineAddsLabelsCommonShapes measures the exposure walk on the
// pipelines Explore and Logs Drilldown send most: no stage, a parser, a few
// label filters, and a parser with label_format and keep.
func BenchmarkPipelineAddsLabelsCommonShapes(b *testing.B) {
	for name, query := range map[string]string{
		"selector":               `{service_name="app"}`,
		"json":                   `{service_name="app"} | json`,
		"filters=3":              drilldownQuery(3, ""),
		"json+filters=3":         drilldownQuery(3, ` | json | status >= 500`),
		"json+label_format+keep": `{service_name="app"} | json | status >= 500 | label_format sev="{{.level}}" | keep status, sev | sev="error"`,
	} {
		lq, err := logqlpkg.ParseLogQuery(query)
		if err != nil {
			b.Fatal(err)
		}
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				pipelineAddsLabels(lq.Pipeline)
			}
		})
	}
}
