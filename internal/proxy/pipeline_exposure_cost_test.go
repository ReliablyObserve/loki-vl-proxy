package proxy

import (
	"fmt"
	"reflect"
	"regexp"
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
	exposure.names = pipelineLineFields(pipeline)
	if numericEqualityPipeline(pipeline) {
		exposure.numericPipeline = pipeline
	}
	return exposure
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
	}
	for _, query := range cases {
		pipeline := mustPipeline(t, query)
		got, want := pipelineAddsLabels(pipeline), pipelineAddsLabelsRecursive(pipeline)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\n got  %#v\n want %#v", query, got, want)
		}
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

// BenchmarkPipelineAddsLabels measures the query-shape cost per label-filter
// count; the recursive reference is capped at 18 filters (44 ms a call).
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
