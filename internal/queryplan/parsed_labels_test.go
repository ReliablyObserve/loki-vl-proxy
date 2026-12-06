package queryplan

import (
	"reflect"
	"testing"
)

// Plan.Parsed reads which labels a query's stages write from the line (the
// attribute of RuleParsedLabelOneName), per pipeline (ParsedLabelsOf) and as
// the plan's union.
//
// conformance: semantics/field-mapping-both-parsed-key-one-name, field-mapping-label-names
func TestResolveParsedLabels(t *testing.T) {
	for _, tc := range []struct {
		q    string
		want ParsedLabels
	}{
		{`{app="x"}`, ParsedLabels{}},
		{`{app="x"} |= "e" | line_format "{{.msg}}"`, ParsedLabels{}},
		{`count_over_time({app="x"} | json [5m])`, ParsedLabels{All: true}},
		{`count_over_time({app="x"} | logfmt | drop __error__ [5m])`, ParsedLabels{All: true}},
		{`{app="x"} | unpack`, ParsedLabels{All: true}},
		{`{app="x"} | json status, svc="service.name"`, ParsedLabels{Names: []string{"status", "svc"}}},
		{`{app="x"} | logfmt --strict op`, ParsedLabels{Names: []string{"op"}}},
		{`{app="x"} | regexp "(?P<pod>[a-z]+) (?P<code>\\d+)"`, ParsedLabels{Names: []string{"pod", "code"}}},
		{`{app="x"} | pattern "<_> <pod> <code>"`, ParsedLabels{Names: []string{"pod", "code"}}},
		{`{app="x"} | label_format dst="{{.app}}", moved=app`, ParsedLabels{Names: []string{"dst", "moved"}}},
		{`{app="x"} | json status | keep status`, ParsedLabels{Names: []string{"status"}}},
		// label_replace writes a label after evaluation, not from the line.
		{`label_replace(count_over_time({app="x"} [5m]), "dst", "$1", "app", "(.*)")`, ParsedLabels{}},
		// The union of two pipelines: a full parser on one side reads as every name.
		{`count_over_time({a="x"} | json status [5m]) / count_over_time({a="y"} | logfmt op [5m])`, ParsedLabels{Names: []string{"status", "op"}}},
		{`count_over_time({a="x"} | json status [5m]) / count_over_time({a="y"} | json [5m])`, ParsedLabels{All: true}},
	} {
		p := mustBuild(t, tc.q, Inputs{})
		if got := p.Parsed(); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: parsed %+v, want %+v", tc.q, got, tc.want)
		}
	}
	// Each pipeline has its own.
	p := mustBuild(t, `count_over_time({a="x"} | json status [5m]) / count_over_time({a="y"} | logfmt op [5m])`, Inputs{})
	bin := p.Root.(*BinOp)
	l, r := ParsedLabelsOf(firstSelect(bin.L).Stages), ParsedLabelsOf(firstSelect(bin.R).Stages)
	if !reflect.DeepEqual(l.Names, []string{"status"}) || !reflect.DeepEqual(r.Names, []string{"op"}) {
		t.Errorf("per pipeline: %+v %+v", l, r)
	}
}

// ParsedLabels answers Has and Empty as the stages decide; an unreadable regexp
// reads as every name.
//
// conformance: semantics/field-mapping-both-parsed-key-one-name
func TestParsedLabelsHas(t *testing.T) {
	all := ParsedLabels{All: true}
	some := ParsedLabels{Names: []string{"a"}}
	if !all.Has("x") || !some.Has("a") || some.Has("b") || !(ParsedLabels{}).Empty() || some.Empty() || all.Empty() {
		t.Errorf("Has/Empty: %+v %+v", all, some)
	}
	if got := some.union(ParsedLabels{}); !reflect.DeepEqual(got, some) {
		t.Errorf("union with nothing: %+v", got)
	}
	if got := (ParsedLabels{}).union(some); !reflect.DeepEqual(got, some) {
		t.Errorf("nothing with union: %+v", got)
	}
	bad := ParsedLabelsOf([]Stage{&Parse{Type: 2, Param: "(?P<x"}})
	if !bad.All {
		t.Errorf("unreadable regexp: %+v", bad)
	}
}
