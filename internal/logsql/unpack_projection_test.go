package logsql

import (
	"reflect"
	"testing"
)

// conformance: semantics/label-filter-numeric-error-label
func TestProjectUnpack(t *testing.T) {
	sel := FieldFilter{Field: "app", Op: FieldOpExact, Value: "a"}
	status := FieldFilter{Field: "status", Op: FieldOpGT, Value: "300"}
	flag := PipeFormat{Template: "1", ResultField: "__lvp_bad", If: AllOf{FieldFilter{Field: "__error__", Op: FieldOpAny}, Exclude{Expr: FieldFilter{Field: "__preserve_error__", Op: FieldOpExact, Value: "true"}}}}
	tmpl := Template{Expr: AnyOf{FieldFilter{Field: TemplateSlot(0), Op: FieldOpGT, Value: "300"}, Group{Expr: FieldFilter{Field: TemplateSlot(1), Op: FieldOpExact}}}, Args: [TemplateSlots]string{`"status.code"`, "__lvp_nc1"}}
	cases := []struct {
		name  string
		pipes []Pipe
		tail  []string
		want  string // "" when the whole unpack is kept
	}{
		{"json filter and group", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: status}}, []string{"method"},
			`app:="a" | unpack_json fields (method, status) keep_original_fields | filter status:>300`},
		{"logfmt", []Pipe{PipeUnpackLogfmt{}, PipeFilter{Expr: status}}, nil,
			`app:="a" | unpack_logfmt fields (status) keep_original_fields | filter status:>300`},
		{"counting flag reads the error fields", []Pipe{PipeUnpackJSON{}, PipeDelete{Labels: []string{"__error__"}}, PipeFilter{Expr: status}, PipeFormat{Template: "0", ResultField: "__lvp_bad"}, flag}, nil,
			`app:="a" | unpack_json fields (__error__, __preserve_error__, status) keep_original_fields | delete __error__ | filter status:>300 | format "0" as __lvp_bad | format if (__error__:* -__preserve_error__:="true") "1" as __lvp_bad`},
		{"template fields, quoted argument", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: tmpl}}, nil, ""},
		{"template fields", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: Template{Expr: tmpl.Expr, Args: [TemplateSlots]string{`"status_code"`, "__lvp_nc1"}}}}, nil,
			`app:="a" | unpack_json fields (__lvp_nc1, status_code) keep_original_fields | filter "status_code":>300 OR (__lvp_nc1:="")`},
		{"dotted name", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: FieldFilter{Field: "status.code", Op: FieldOpAny}}}, nil, ""},
		{"copy and rename read their sources", []Pipe{PipeUnpackJSON{}, PipeCopy{Pairs: [][2]string{{"a", "b"}}}, PipeRename{Pairs: [][2]string{{"c", "d"}}}}, nil,
			`app:="a" | unpack_json fields (a, c) keep_original_fields | copy a as b | rename c as d`},
		{"pipes before the unpack are not read", []Pipe{PipeFilter{Expr: Word{Value: "x"}}, PipeUnpackJSON{}, PipeFilter{Expr: status}}, nil,
			`app:="a" | filter x | unpack_json fields (status) keep_original_fields | filter status:>300`},
		{"every logical filter", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: AllOf{
			AndExpr{Left: FieldFilter{Field: "a", Op: FieldOpAny}, Right: OrExpr{Left: FieldFilter{Field: "b", Op: FieldOpAny}, Right: NotExpr{Expr: FieldFilter{Field: "c", Op: FieldOpAny}}}},
			Bang{Expr: FieldFilter{Field: "d", Op: FieldOpAny}}, FieldScope{Field: "e", Expr: Word{Value: "x"}}, Exclude{Expr: Group{Expr: FieldFilter{Field: "f", Op: FieldOpAny}}}}}}, nil,
			`app:="a" | unpack_json fields (a, b, c, d, e, f) keep_original_fields | filter a:* AND (b:* OR NOT c:*) !d:* e:(x) -(f:*)`},
		{"an unknown filter inside a logical one", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: AndExpr{Left: FieldFilter{Field: "a", Op: FieldOpAny}, Right: Word{Value: "x"}}}}, nil, ""},
		{"field-less filters", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: FieldScope{Expr: Word{Value: "x"}}}}, nil, ""},
		{"template with an unknown node", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: Template{Expr: AllOf{Word{Value: "x"}}}}}, nil, ""},
		{"template with a bad quoted argument", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: Template{Expr: FieldFilter{Field: TemplateSlot(0), Op: FieldOpAny}, Args: [TemplateSlots]string{`"a`}}}}, nil, ""},
		{"format condition reads", []Pipe{PipeUnpackJSON{}, PipeFormat{Template: "1", ResultField: "x", If: FieldFilter{Field: "a", Op: FieldOpAny}}}, nil,
			`app:="a" | unpack_json fields (a) keep_original_fields | format if (a:*) "1" as x`},
		{"unpack that keeps the stored fields", []Pipe{PipeUnpackJSON{KeepOriginalFields: true}, PipeFilter{Expr: status}}, nil,
			`app:="a" | unpack_json fields (status) keep_original_fields | filter status:>300`},
		{"logfmt unpack that keeps the stored fields", []Pipe{PipeUnpackLogfmt{KeepOriginalFields: true}, PipeFilter{Expr: status}}, nil,
			`app:="a" | unpack_logfmt fields (status) keep_original_fields | filter status:>300`},
		{"unpack that skips empty results", []Pipe{PipeUnpackJSON{SkipEmptyResults: true}, PipeFilter{Expr: status}}, nil, ""},
		{"no unpack", []Pipe{PipeFilter{Expr: status}}, nil, ""},
		{"two unpacks", []Pipe{PipeUnpackJSON{}, PipeUnpackLogfmt{}, PipeFilter{Expr: status}}, nil, ""},
		{"unpack with a list", []Pipe{PipeUnpackJSON{Fields: []string{"a"}}, PipeFilter{Expr: status}}, nil, ""},
		{"unpack with a source", []Pipe{PipeUnpackJSON{From: "body"}, PipeFilter{Expr: status}}, nil, ""},
		{"unpack with a prefix", []Pipe{PipeUnpackLogfmt{ResultPrefix: "p_"}, PipeFilter{Expr: status}}, nil, ""},
		{"unpack with a condition", []Pipe{PipeUnpackJSON{If: status}, PipeFilter{Expr: status}}, nil, ""},
		{"word filter reads _msg", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: Word{Value: "x"}}}, nil, ""},
		{"stream filter", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: StreamFilter{}}}, nil, ""},
		{"format template reads a field", []Pipe{PipeUnpackJSON{}, PipeFormat{Template: "<status>", ResultField: "x"}}, nil, ""},
		{"unknown pipe", []Pipe{PipeUnpackJSON{}, PipeMath{Expr: "a+1", Alias: "b"}}, nil, ""},
		{"tail reads _time", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: status}}, []string{"_time"}, ""},
		{"tail reads _msg", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: status}}, []string{"_msg"}, ""},
		{"filter reads _stream", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: FieldFilter{Field: "_stream", Op: FieldOpAny}}}, nil, ""},
		{"wildcard", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: status}}, []string{"a*"}, ""},
		{"name that needs quotes", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: FieldFilter{Field: "status-code", Op: FieldOpAny}}}, nil, ""},
		{"eq_field reads a second field", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: FieldFilter{Field: "a", Op: FieldOpEqField, Value: "b"}}}, nil, ""},
		{"le_field in a template", []Pipe{PipeUnpackJSON{}, PipeFilter{Expr: Template{Expr: FieldFilter{Field: TemplateSlot(0), Op: FieldOpLeField, Value: "b"}, Args: [TemplateSlots]string{"a"}}}}, nil, ""},
		{"nothing read", []Pipe{PipeUnpackJSON{}, PipeDelete{Labels: []string{"a"}}}, nil, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			q := Query{Filter: sel, Pipes: c.pipes}
			before := q.String()
			got, ok := ProjectUnpack(q, c.tail)
			if q.String() != before {
				t.Fatalf("the input changed: %s", q.String())
			}
			if c.want == "" {
				if ok {
					t.Fatalf("projected %s, want the whole unpack", got.String())
				}
				return
			}
			if !ok || got.String() != c.want {
				t.Fatalf("got %q (ok=%v), want %q", got.String(), ok, c.want)
			}
		})
	}
}

// conformance: semantics/label-filter-numeric-error-label
func TestStatsReads(t *testing.T) {
	cases := []struct {
		p    PipeStats
		want []string
		ok   bool
	}{
		{PipeStats{By: []GroupKey{{Field: "method"}}, Funcs: []StatsFuncAlias{{Func: Count{}}}}, []string{"method"}, true},
		{PipeStats{Funcs: []StatsFuncAlias{{Func: SumLen{Field: "_msg"}}, {Func: Count{}, If: FieldFilter{Field: "x", Op: FieldOpAny}}}}, []string{"_msg", "x"}, true},
		{PipeStats{Funcs: []StatsFuncAlias{{Func: Sum{Field: "v"}}, {Func: Count{Fields: []string{"w"}}}}}, []string{"v", "w"}, true},
		{PipeStats{By: []GroupKey{{Field: "_time", Bucket: "1m"}}, Funcs: []StatsFuncAlias{{Func: Count{}}}}, nil, false},
		{PipeStats{Funcs: []StatsFuncAlias{{Func: Quantile{}}}}, nil, false},
		{PipeStats{Funcs: []StatsFuncAlias{{Func: Count{}, If: Word{Value: "x"}}}}, nil, false},
	}
	for i, c := range cases {
		got, ok := StatsReads(nil, c.p)
		if ok != c.ok || ok && !reflect.DeepEqual(got, c.want) {
			t.Errorf("%d: got %v ok=%v, want %v ok=%v", i, got, ok, c.want, c.ok)
		}
	}
}

// Every pipe type the read analysis has no rule for keeps the whole unpack: a new pipe type is denied until a rule
// for it is written.
//
// conformance: semantics/label-filter-numeric-error-label
func TestProjectUnpackDeniesUnknownPipes(t *testing.T) {
	known := map[string]bool{"PipeFilter": true, "PipeFormat": true, "PipeDelete": true, "PipeCopy": true, "PipeRename": true}
	pipes := []Pipe{PipeCoalesce{}, PipeCollapseNums{}, PipeCopy{}, PipeDecolorize{}, PipeDelete{}, PipeDropEmptyFields{},
		PipeExtract{}, PipeExtractRegexp{}, PipeFacets{}, PipeFieldNames{}, PipeFields{}, PipeFieldValues{}, PipeFilter{Expr: Word{}},
		PipeFirst{}, PipeFormat{}, PipeGenerateSequence{}, PipeHash{}, PipeJoin{}, PipeJSONArrayConcat{}, PipeJSONArrayLen{},
		PipeLast{}, PipeLen{}, PipeLimit{}, PipeMath{}, PipeOffset{}, PipePackJSON{}, PipePackLogfmt{}, PipeQueryStats{},
		PipeRename{}, PipeReplace{}, PipeReplaceRegexp{}, PipeRunningStats{}, PipeSample{}, PipeSetStreamFields{}, PipeSort{},
		PipeSplit{}, PipeStats{}, PipeStreamContext{}, PipeTimeAdd{}, PipeTop{}, PipeTotalStats{}, PipeUnion{}, PipeUniq{},
		PipeUnpackSyslog{}, PipeUnpackWords{}, PipeUnroll{}, PipeUpdate{}}
	for _, p := range pipes {
		name := reflect.TypeOf(p).Name()
		_, ok := pipeReads(nil, p)
		if name == "PipeFilter" {
			ok = !ok // a word filter reads _msg: denied
		}
		if ok != known[name] {
			t.Errorf("%s: read rule ok=%v, want %v", name, ok, known[name])
		}
	}
}
