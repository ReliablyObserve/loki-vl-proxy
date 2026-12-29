package proxy

import (
	"fmt"
	"maps"
	"math/rand"
	"reflect"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// pipelineAddsLabelsRecursive is the implementation before exposureAt: every
// label filter and label_format stage recomputed the exposure of its prefix
// by calling this function again, which repeated the recomputation for each
// filter stage inside the prefix. The cost doubled with every filter stage.
// Kept here as the reference the incremental version must match. The
// detected_level rule of a label filter (levelFilterRules) is shared with the
// incremental version, so this reference does not check that rule.
func pipelineAddsLabelsRecursive(pipeline []logqlpkg.Stage) lineFieldExposure {
	before := func(prefix []logqlpkg.Stage) lineFieldExposure {
		b := pipelineAddsLabelsRecursive(prefix)
		b.filters, b.labelFormats, b.extractions = nil, nil, nil
		return b
	}
	var exposure lineFieldExposure
	for i, stage := range pipeline {
		switch s := stage.(type) {
		case *logqlpkg.ParserStage:
			full := len(s.Fields) == 0
			for _, f := range s.Fields {
				x := lineExtraction{name: f.Name, path: []string{f.Expression}, logfmt: s.Type == logqlpkg.ParserLogfmt}
				if !x.logfmt {
					x.path = lokiJSONExpressionPath(f.Expression)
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
			conditions := labelFilterConditions(s.Expr, before(pipeline[:i]))
			exposure.filters = append(exposure.filters, levelFilterRules(conditions, pipeline[:i])...)
		case *logqlpkg.LabelFormatStage:
			b := before(pipeline[:i])
			for _, f := range s.Formats {
				exposure.labelFormats = append(exposure.labelFormats, newLabelFormatTarget(f, b))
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

// pipelineAddsLabelsPerPrefix is the walk as it was before snapshots shared
// the running state (loki_profile.go at 9edcc752e). It serves as the reference
// for pipelines longer than the recursive one can compare. Every snapshot copies the regexps and the kept map and rebuilds the
// names (compiling every regexp of the prefix again) and the numeric pipeline
// from the prefix.
func pipelineAddsLabelsPerPrefix(pipeline []logqlpkg.Stage) lineFieldExposure {
	at := func(running lineFieldExposure, prefix []logqlpkg.Stage) lineFieldExposure {
		before := running
		before.filters, before.labelFormats, before.extractions = nil, nil, nil
		if running.regexps != nil {
			before.regexps = append([]*regexp.Regexp(nil), running.regexps...)
		}
		if running.kept != nil {
			before.kept = make(map[string]bool, len(running.kept))
			for k, v := range running.kept {
				before.kept[k] = v
			}
		}
		before.names = namesOf(pipelineLineFields(prefix))
		before.numericPipeline = nil
		if numericEqualityPipeline(prefix) {
			before.numericPipeline = prefix
		}
		return before
	}
	var exposure lineFieldExposure
	for i, stage := range pipeline {
		switch s := stage.(type) {
		case *logqlpkg.ParserStage:
			full := len(s.Fields) == 0
			for _, f := range s.Fields {
				x := lineExtraction{name: f.Name, path: []string{f.Expression}, logfmt: s.Type == logqlpkg.ParserLogfmt}
				if !x.logfmt {
					x.path = lokiJSONExpressionPath(f.Expression)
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
			exposure.filters = append(exposure.filters, labelFilterConditions(s.Expr, at(exposure, pipeline[:i]))...)
		case *logqlpkg.LabelFormatStage:
			b := at(exposure, pipeline[:i])
			for _, f := range s.Formats {
				exposure.labelFormats = append(exposure.labelFormats, newLabelFormatTarget(f, b))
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

// namesOf is the set of pipelineLineFields' answer in one canonical form
// (sorted), the form canonicalExposure writes.
func namesOf(set map[string]bool) exposedNames {
	names := make([]string, 0, len(set))
	for name, in := range set {
		if in {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var out exposedNames
	for _, name := range names {
		out.addName(name)
	}
	return out
}

// namesIn lists the names of a set, sorted.
func namesIn(s exposedNames) map[string]bool {
	var out map[string]bool
	for name, i := range s.namePos {
		if i < s.n {
			if out == nil {
				out = map[string]bool{}
			}
			out[name] = true
		}
	}
	return out
}

// canonicalExposure writes the names of e and of every snapshot it holds in
// namesOf's form, so exposures holding the same sets compare equal with
// reflect.DeepEqual whatever order the names were added in.
func canonicalExposure(e lineFieldExposure) lineFieldExposure {
	e.names = namesOf(namesIn(e.names))
	if e.filters != nil {
		filters := append([]lineFieldFilter(nil), e.filters...)
		for i := range filters {
			filters[i].before = canonicalExposure(filters[i].before)
		}
		e.filters = filters
	}
	if e.labelFormats != nil {
		formats := append([]labelFormatTarget(nil), e.labelFormats...)
		for i := range formats {
			formats[i].before = canonicalExposure(formats[i].before)
		}
		e.labelFormats = formats
	}
	return e
}

// drilldownQuery is the shape Logs Drilldown writes when a user filters by
// several fields of the event details: one label filter stage per field.
func drilldownQuery(filters int, extra string) string {
	var b strings.Builder
	b.WriteString(`{service_name="app"}`)
	for i := 0; i < filters; i++ {
		fmt.Fprintf(&b, ` | f%d="v%d"`, i, i)
	}
	b.WriteString(extra)
	return b.String()
}

func mustPipeline(t *testing.T, query string) []logqlpkg.Stage {
	t.Helper()
	lq, err := logqlpkg.ParseLogQuery(query)
	if err != nil {
		t.Fatalf("parse %q: %v", query, err)
	}
	return lq.Pipeline
}

// conformance: profiles/stage-field-exposure
func TestPipelineAddsLabels_IncrementalEqualsRecursive(t *testing.T) {
	cases := []string{
		drilldownQuery(1, ""),
		drilldownQuery(8, ""),
		drilldownQuery(3, ` | json | status >= 500 | label_format sev="{{.level}}" | keep status, sev`),
		`{a="b"} | json | logfmt | drop __error__, __error_details__ | x="1" | y!="2"`,
		`{a="b"} | regexp "(?P<code>\\d+)" | code="500" | label_format c=code | c="500"`,
		`{a="b"} | json a="x.y", b="z" | a="1" | logfmt q | q!="" | keep a, q | b="2"`,
		`{a="b"} | json | status = 500 | method="GET" | unpack | k="v"`,
		`{a="b"} | status >= 500 | json | status = 404 | label_format m="{{.method}}"`,
		// A group named _ is a name for a regexp, never for a pattern, an
		// extraction list or label_format.
		`{a="b"} | regexp "(?P<_>x)(?P<a>y)" | _="1" | a="1" | pattern "<_> <b>" | b="2" | label_format _=a | _="x"`,
		// An expression VictoriaLogs' regexp syntax rejects adds no name.
		`{a="b"} | regexp "(?P<bad" | bad="1" | regexp "(?P<ok>x)" | ok="1"`,
		// The same name from several stages keeps its first position.
		`{a="b"} | json a | a="1" | regexp "(?P<a>x)" | a="2" | label_format a=b | a="3" | logfmt a | a="4"`,
		// keep, then a parser (which drops the keep), then keep again.
		`{a="b"} | json | keep a, b | a="1" | logfmt | b="2" | keep b | b="3" | label_format c=b | c="4"`,
		// No stage adds a name before the filter, one after it.
		`{a="b"} | x="1" | label_format y=x`,
		// A numeric equality pipeline whose prefixes hold and stop holding.
		`{a="b"} | json | status = 500 | __error__="" | status = 404 | json | status = 1`,
	}
	for _, query := range cases {
		pipeline := mustPipeline(t, query)
		got, want := canonicalExposure(pipelineAddsLabels(pipeline)), pipelineAddsLabelsRecursive(pipeline)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\n got  %#v\n want %#v", query, got, want)
		}
	}
}

// exposureStages are the stages the generated pipelines are made of: every
// stage kind pipelineAddsLabels reads, with names shared between them.
var exposureStages = []string{
	// parsers
	`| json`, `| json a, b="x.y", c="z[0]"`, `| json a="x.y"`, `| json code`, `| logfmt`, `| logfmt a, b`,
	`| logfmt --strict`, `| logfmt --keep-empty a`, `| regexp "(?P<code>\\d+) (?P<m>\\w+)"`, `| regexp "(?P<a>x)"`,
	`| regexp "(?P<bad"`, `| regexp "(?P<_>x)(?P<l0>y)"`, `| pattern "<ip> - <_> <code>"`, `| pattern "<a> <l0>"`, `| unpack`,
	// label filters
	`| a="1"`, `| a!="2"`, `| a=~"x.*"`, `| a!~"y"`, `| a=""`, `| status >= 500`, `| status = 500`,
	`| status == 500`, `| status != 500`, `| d > 10s`, `| d = 10s`, `| sz < 1KB`, `| sz = 1KB`, `| a > 1.5`,
	`| addr = ip("10.0.0.0/8")`, `| addr != ip("10.0.0.1")`, `| addr=ip("10.0.0.1-10.0.0.5")`,
	`| a="1" or b="2"`, `| (a="1" or b="2") and c="3"`, `| a="1", b="2"`, `| a="1" and b!="2"`, `| a="1" b="2"`,
	`| __error__=""`, `| __error__!=""`, `| __error_details__=""`, `| code="500"`, `| m="GET"`, `| l0="x"`,
	`| ip="x"`, `| a_extracted="1"`, `| code >= 400 or m="POST"`, `| _="1"`,
	// label_format
	`| label_format l0="{{.a}}"`, `| label_format l1=a`, `| label_format l2="x-{{.code}}-{{ .m }}"`,
	`| label_format a="{{.a | upper}}"`, `| label_format l3="{{.__line__}}"`, `| label_format a=b, c="{{.d}}"`,
	`| label_format code="{{.status}}"`, `| label_format _=a`,
	// keep / drop
	`| keep a, b`, `| keep a, code`, `| keep a="1", l0`, `| keep l0`, `| drop __error__, __error_details__`,
	`| drop a`, `| drop a="1"`,
	// line stages
	`| line_format "{{.a}}"`, `| line_format "{{.code}} {{.__line__}}"`, `|= "x"`, `!= "y"`, `|~ "z+"`,
	`|= ip("10.0.0.1")`, `| decolorize`,
}

func generatedExposurePipeline(rng *rand.Rand, stages int) (string, []logqlpkg.Stage, bool) {
	var b strings.Builder
	b.WriteString(`{app="x"}`)
	for i := 0; i < stages; i++ {
		b.WriteString(" ")
		b.WriteString(exposureStages[rng.Intn(len(exposureStages))])
	}
	query := b.String()
	lq, err := logqlpkg.ParseLogQuery(query)
	if err != nil {
		return query, nil, false
	}
	return query, lq.Pipeline, true
}

// exposureRows are lines the generated pipelines' filters and label_format
// entries are read against: JSON lines holding some of the generated names
// (top level, nested, an object key), logfmt lines and plain text.
var exposureRows = []string{
	`{"a":"1","b":"2","code":"500","m":"GET"}`,
	`{"l0":"x","status":503,"a":{"b":"c"}}`,
	`{"_entry":"{\"a\":\"1\"}","code":"404"}`,
	`{"addr":"10.0.0.1","d":"12s","sz":"2KB","ip":"x"}`,
	`{"x":{"y":"1"},"z":["q"],"_":"u"}`,
	`a=1 b=2 code=500 m=GET`,
	`l0=x status=503 addr=10.0.0.1`,
	`plain text line 500 GET`,
	``,
}

// sameObservableAnswers checks that two exposures of one pipeline drop the
// same rows and give the same label_format corrections on every row.
func sameObservableAnswers(t *testing.T, query string, got, want *lineFieldExposure) {
	t.Helper()
	defer func() {
		t.Helper()
		// The snapshots share state: a write through any alias on the paths
		// above shows as a difference from a walk made after it.
		if exposureDiffersFromFreshWalk(t, query, *got) {
			t.Fatalf("%s: the exposure changed while rows were classified against it", query)
		}
	}()
	for _, line := range exposureRows {
		for _, stream := range []map[string]string{nil, {"a": "s", "code": "s"}} {
			row := func() *lineRow {
				return &lineRow{line: []byte(line), keys: jsonLineKeys([]byte(line)), stream: stream}
			}
			if g, w := got.dropsRow(row()), want.dropsRow(row()); g != w {
				t.Fatalf("%s: dropsRow(%s) = %v, want %v", query, line, g, w)
			}
			labels := func() (map[string]string, map[string]string) {
				return map[string]string{"a": "1", "b": "2", "code": "500", "l0": "x", "c": "v"}, map[string]string{"m": "GET", "d": "x"}
			}
			gp, gm := labels()
			wp, wm := labels()
			got.fixLabelFormats(row(), gp, gm)
			want.fixLabelFormats(row(), wp, wm)
			if !reflect.DeepEqual(gp, wp) || !reflect.DeepEqual(gm, wm) {
				t.Fatalf("%s: fixLabelFormats(%s) = %v %v, want %v %v", query, line, gp, gm, wp, wm)
			}
		}
	}
}

// exposureDiffersFromFreshWalk reports whether got is no longer what a new walk
// of the query's pipeline gives, snapshots included.
func exposureDiffersFromFreshWalk(t *testing.T, query string, got lineFieldExposure) bool {
	t.Helper()
	lq, err := logqlpkg.ParseLogQuery(query)
	if err != nil {
		t.Fatalf("%s: %v", query, err)
	}
	return !reflect.DeepEqual(canonicalExposure(got), canonicalExposure(pipelineAddsLabels(lq.Pipeline)))
}

// A write through an alias of the shared state, on any path a consumer takes,
// is a difference from a new walk: the guard in sameObservableAnswers sees it.
//
// conformance: profiles/stage-field-exposure
func TestExposureGuardSeesWritesThroughAliases(t *testing.T) {
	const query = `{app="x"} | json | regexp "(?P<c>x)" | keep a, c | c="1" | a="2"`
	lq, err := logqlpkg.ParseLogQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	fresh := func() lineFieldExposure { return pipelineAddsLabels(lq.Pipeline) }
	last := func(e lineFieldExposure) lineFieldExposure { return e.filters[len(e.filters)-1].before }
	if exposureDiffersFromFreshWalk(t, query, fresh()) {
		t.Fatal("an untouched exposure differs from a new walk")
	}
	if last(fresh()).kept == nil || len(last(fresh()).regexps) == 0 {
		t.Fatalf("the query holds no kept names or regexps in its last snapshot: %#v", last(fresh()))
	}
	for name, write := range map[string]func(e lineFieldExposure){
		"an element written through an alias of kept": func(e lineFieldExposure) {
			kept := last(e).kept
			kept["written"] = true
		},
		"an append to a resliced regexps": func(e lineFieldExposure) {
			regexps := last(e).regexps
			_ = append(regexps[:0], regexp.MustCompile(`other`))
		},
		"a deletion through an alias of kept": func(e lineFieldExposure) {
			kept := last(e).kept
			for name := range kept {
				delete(kept, name)
			}
		},
	} {
		e := fresh()
		write(e)
		if !exposureDiffersFromFreshWalk(t, query, e) {
			t.Errorf("%s is not seen by the guard", name)
		}
	}
}

// TestPipelineAddsLabels_GeneratedEqualsRecursive holds the walk to the
// recursive reference on generated pipelines of up to 14 stages: the same
// exposure, snapshots included, and the same answers on rows.
//
// conformance: profiles/stage-field-exposure
func TestPipelineAddsLabels_GeneratedEqualsRecursive(t *testing.T) {
	rng := rand.New(rand.NewSource(1938))
	iterations := 20000
	if testing.Short() {
		iterations = 4000
	}
	parsed := 0
	for iter := 0; iter < iterations; iter++ {
		n := rng.Intn(11)
		if iter%50 == 0 {
			n = 11 + rng.Intn(4)
		}
		query, pipeline, ok := generatedExposurePipeline(rng, n)
		if !ok {
			continue
		}
		parsed++
		got, want := pipelineAddsLabels(pipeline), pipelineAddsLabelsRecursive(pipeline)
		if canonical := canonicalExposure(got); !reflect.DeepEqual(canonical, want) {
			t.Fatalf("%s:\n got  %#v\n want %#v", query, canonical, want)
		}
		if iter%10 == 0 {
			sameObservableAnswers(t, query, &got, &want)
		}
	}
	if parsed < iterations/3 {
		t.Fatalf("only %d of %d generated pipelines parsed", parsed, iterations)
	}
}

// TestPipelineAddsLabels_LongGeneratedEqualsPerPrefix holds the walk to the
// per-prefix reference on generated pipelines longer than the recursive
// reference can compare.
//
// conformance: profiles/stage-field-exposure
func TestPipelineAddsLabels_LongGeneratedEqualsPerPrefix(t *testing.T) {
	rng := rand.New(rand.NewSource(1939))
	iterations := 40
	if testing.Short() {
		iterations = 10
	}
	for iter := 0; iter < iterations; iter++ {
		query, pipeline, ok := generatedExposurePipeline(rng, 100+rng.Intn(400))
		if !ok {
			// A long generated query almost always holds a stage the parser
			// rejects in that place; keep the stages that parse one by one.
			pipeline = nil
			var b strings.Builder
			b.WriteString(`{app="x"}`)
			for len(pipeline) < 100 {
				next := b.String() + " " + exposureStages[rng.Intn(len(exposureStages))]
				if lq, err := logqlpkg.ParseLogQuery(next); err == nil {
					b.Reset()
					b.WriteString(next)
					pipeline = lq.Pipeline
				}
			}
			query = b.String()
		}
		got, want := pipelineAddsLabels(pipeline), canonicalExposure(pipelineAddsLabelsPerPrefix(pipeline))
		if canonical := canonicalExposure(got); !reflect.DeepEqual(canonical, want) {
			t.Fatalf("%d stages differ: %.200s", len(pipeline), query)
		}
		sameObservableAnswers(t, query, &got, &want)
	}
}

// conformance: profiles/stage-field-exposure
func TestPipelineAddsLabels_DrilldownWithManyFiltersIsCheap(t *testing.T) {
	pipeline := mustPipeline(t, drilldownQuery(40, ""))
	start := time.Now()
	exposure := pipelineAddsLabels(pipeline)
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("40 label filters took %s; the exposure of a prefix must not be recomputed per stage", d)
	}
	if len(exposure.filters) != 40 {
		t.Fatalf("filters = %d, want 40", len(exposure.filters))
	}
	for i, f := range exposure.filters {
		if f.name != fmt.Sprintf("f%d", i) {
			t.Fatalf("filter %d = %q", i, f.name)
		}
	}
}

// FuzzPipelineAddsLabels holds the walk to the per-prefix reference on any
// log query that parses: the same exposure, snapshots included, and the same
// answers on rows.
//
// conformance: profiles/stage-field-exposure
func FuzzPipelineAddsLabels(f *testing.F) {
	for _, stage := range exposureStages {
		f.Add(`{app="x"} ` + stage + ` | a="1" ` + stage + ` | label_format b=a | b="2"`)
	}
	f.Add(`{app="x"} | json | status = 500 | __error__="" | regexp "(?P<_>x)(?P<a>y)" | a="1" | keep a | logfmt | a!="2"`)
	f.Fuzz(func(t *testing.T, query string) {
		if len(query) > 4096 {
			return
		}
		lq, err := logqlpkg.ParseLogQuery(query)
		if err != nil {
			return
		}
		got := pipelineAddsLabels(lq.Pipeline)
		want := canonicalExposure(pipelineAddsLabelsPerPrefix(lq.Pipeline))
		if canonical := canonicalExposure(got); !reflect.DeepEqual(canonical, want) {
			t.Fatalf("%s:\n got  %#v\n want %#v", query, canonical, want)
		}
		sameObservableAnswers(t, query, &got, &want)
	})
}

// exposureScalingShapes are pipelines of n repetitions of one pattern: a stage
// that adds names, or a label_format entry, followed by a label filter that
// reads them. Shapes that only repeat filters or keep stages are left out: they
// give the same allocation however the walk keeps its state.
func exposureScalingShapes(n int) map[string]string {
	repeat := func(prefix string, unit func(i int) string) string {
		var b strings.Builder
		b.WriteString(prefix)
		for i := 0; i < n; i++ {
			b.WriteString(unit(i))
		}
		return b.String()
	}
	return map[string]string{
		"shape A": repeat(`{app="x"}`, func(i int) string { return fmt.Sprintf(` | regexp "(?P<a%d>a)(?P<b%d>b)" | a%d="1"`, i, i, i) }),
		"shape B": repeat(`{app="x"}`, func(i int) string { return fmt.Sprintf(` | pattern "<p%d> <_>" | p%d="1"`, i, i) }),
		"shape C": repeat(`{app="x"} | json`, func(i int) string { return fmt.Sprintf(` | label_format l%d="{{.a}}" | l%d="x"`, i, i) }),
	}
}

// exposureAllocated is the median of the bytes the exposure walk allocates for
// a pipeline over 15 runs.
//
// Under -race, as in CI, a sync.Pool drops a quarter of what is put back at
// random, so a run allocates again what the pools of regexp, fmt and
// text/template would have kept: the bytes of one run vary with the drops, and
// the fewest of five runs of the short pipeline could be a low outlier that
// made the long one look x6.3 (1,265,280 bytes against a median near
// 1,850,000). The median holds the ratio within about x3.7 to x4.3.
//
// TotalAlloc counts every goroutine of the process, and other tests of the
// package leave goroutines behind. As testing.AllocsPerRun does, the runs are
// measured with GOMAXPROCS at 1, so no other goroutine runs beside the walk.
func exposureAllocated(pipeline []logqlpkg.Stage) uint64 {
	const runs = 15
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	measured := make([]uint64, 0, runs)
	for run := 0; run < runs; run++ {
		var before, after runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&before)
		exposure := pipelineAddsLabels(pipeline)
		runtime.ReadMemStats(&after)
		runtime.KeepAlive(exposure)
		measured = append(measured, after.TotalAlloc-before.TotalAlloc)
	}
	slices.Sort(measured)
	return measured[runs/2]
}

// The memory the exposure walk allocates is proportional to the number of
// stages: every stage adds the same amount whatever the stages before it hold.
// The bound separates that from a walk that copies the state of the earlier
// stages at each stage.
//
// conformance: profiles/stage-field-exposure
func TestPipelineAddsLabels_AllocationIsProportionalToStages(t *testing.T) {
	const small, large = 100, 400
	smallShapes, largeShapes := exposureScalingShapes(small), exposureScalingShapes(large)
	for _, name := range slices.Sorted(maps.Keys(smallShapes)) {
		a := exposureAllocated(mustPipeline(t, smallShapes[name]))
		b := exposureAllocated(mustPipeline(t, largeShapes[name]))
		ratio := float64(b) / float64(a)
		t.Logf("%s: %d bytes for %d repetitions, %d for %d (x%.1f)", name, a, small, b, large, ratio)
		if ratio > 6 {
			t.Errorf("%s: allocation grew x%.1f for a x%d longer pipeline, want about x%d", name, ratio, large/small, large/small)
		}
	}
}

// BenchmarkPipelineAddsLabels measures the query-shape cost per label-filter
// count; the recursive reference is capped at 18 filters.
func BenchmarkPipelineAddsLabels(b *testing.B) {
	for _, n := range []int{10, 18, 34} {
		lq, err := logqlpkg.ParseLogQuery(drilldownQuery(n, ""))
		if err != nil {
			b.Fatal(err)
		}
		b.Run(fmt.Sprintf("incremental/filters=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				pipelineAddsLabels(lq.Pipeline)
			}
		})
		if n <= 18 {
			b.Run(fmt.Sprintf("recursive/filters=%d", n), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					pipelineAddsLabelsRecursive(lq.Pipeline)
				}
			})
		}
	}
}
