package lower

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus/plancorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
)

// The plan declares the template stages of a query the proxy evaluates, at the split the evaluator runs from, and
// answers the lowering's entry points with the declaration only when the answer reads what the stages write. The
// declaration is held whole to the evaluator by internal/proxy TestTemplateStagesDeclarationMatchesTheEvaluator and
// TestTemplateStagesDecisionMatchesTheHandlers; these rows pin the shapes.
//
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplateStagesDecision(t *testing.T) {
	req := RouteRequest{Step: time.Minute, Span: time.Hour, End: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)}
	for _, tc := range []struct {
		q        string
		declared bool
		split    int
	}{
		// A function whose output reaches the series of a metric.
		{q: `sum by (a) (count_over_time({app="x"} | json | label_format a="{{ .b | upper }}" [5m]))`, declared: true, split: 1},
		{q: `topk(2, sum by (a) (rate({app="x"} | logfmt | label_format a="{{ .b | trunc 3 }}" [1m])))`, declared: true, split: 1},
		{q: `sum(max_over_time({app="x"} | logfmt | line_format "{{ .a | lower }}" | logfmt | unwrap b [5m]))`, declared: true, split: 1},
		// A log query whose line_format the proxy does not render last.
		{q: `{app="x"} | line_format "{{ .a | upper }}" |= "A"`, declared: true, split: 0},
		{q: `{app="x"} | label_format a="{{ .b | upper }}"`, declared: true, split: 0},
		// A label_format without a function that writes a label of the series.
		{q: `count_over_time({app="x"} | logfmt | label_format foo=bar [5m])`, declared: true, split: 1},
		// The output reaches nothing: the aggregation drops the label, the proxy renders the last line_format.
		{q: `sum(count_over_time({app="x"} | json | label_format a="{{ .b | upper }}" [5m]))`},
		{q: `{app="x"} | line_format "{{ .a | upper }}"`},
		// A stage the evaluator does not run after the split.
		{q: `sum by (a) (count_over_time({app="x"} | label_format a="{{ .b | upper }}" |= ip("1.2.3.4") [5m]))`},
		{q: `{app="x"} | line_format "{{ .a | upper }}" |= "A" or ip("1.2.3.4")`},
		{q: `{app="x"} | line_format "{{ .a | upper }}" |~ "a" or "("`},
		// Pattern filters and `or` alternatives after the split run in the evaluator.
		{q: `{app="x"} | line_format "{{ .a | upper }}" |> "<_> A <_>" or "B<_>"`, declared: true, split: 0},
		{q: `{app="x"} | label_format a="{{ .b | trim }}" !> "<_> <_>"`, declared: true, split: 0},
		{q: `{app="x"} | line_format "{{ .a | upper }}" != "A" or "B"`, declared: true, split: 0},
		{q: `sum by (a) (count_over_time({app="x"} | label_format a="{{ .b | upper }}" !~ "x" or "y" [5m]))`, declared: true, split: 0},
		// An unpack before the template runs in the proxy, which marks the lines it fails on as Loki does.
		{q: `{app="x"} | unpack | label_format a="{{ .b | trim }}" !> "<_> <_>"`, declared: true, split: 0},
		{q: `{app="x"} |= "x" | unpack | line_format "{{ .a | upper }}" != "A" or "B"`, declared: true, split: 1},
		{q: `sum by (a) (count_over_time({app="x"} | unpack | label_format a="{{ .b | trim }}" |> "<_> <_>" [5m]))`, declared: true, split: 0},
		{q: `{app="x"} | json | unpack | label_format a="{{ .b | trim }}" != "A"`, declared: true, split: 1},
		// A stage between the unpack and the template the proxy does not run: the prefix keeps the unpack, and no
		// pattern or `or` filter after it is declared.
		{q: `{app="x"} | unpack |= ip("1.2.3.4") | label_format a="{{ .b | trim }}" != "A"`, declared: true, split: 2},
		{q: `{app="x"} | unpack |= ip("1.2.3.4") | label_format a="{{ .b | trim }}" !> "<_> <_>"`},
		{q: `{app="x"} | unpack |= ip("1.2.3.4") | label_format a="{{ .b | trim }}" != "A" or "B"`},
		{q: `{app="x"} | json | label_format a="{{ .b | trim }}" !> "<_> <_>"`, declared: true, split: 1},
		// An extraction list before the template: only the forms whose answer equals Loki's (TemplateStages.Open).
		{q: `sum by (a) (count_over_time({app="x"} | json b, c | label_format a="{{ .b | trim }}" [5m]))`, declared: true, split: 1},
		{q: `count_over_time({app="x"} | json b, c | label_format a="{{ .b | trim }}" [5m])`},
		{q: `max by (a) (rate({app="x"} | json b, c | label_format a="{{ .b | trim }}" [5m]))`},
		{q: `sum without (b) (count_over_time({app="x"} | json b, c | label_format a="{{ .b | trim }}" [5m]))`},
		{q: `sum by (a) (count_over_time({app="x"} | logfmt b, c | label_format a="{{ .b | trim }}" [5m]))`},
		{q: `sum by (a) (sum_over_time({app="x"} | logfmt b, n | label_format a="{{ .b | trim }}" | unwrap n [5m]))`},
		{q: `max by (a) (sum_over_time({app="x"} | logfmt b, n | label_format a="{{ .b | trim }}" | unwrap n [5m]))`, declared: true, split: 1},
		{q: `sum by (a) (sum_over_time({app="x"} | json b, n | label_format a="{{ .b | trim }}" | unwrap n [5m]))`, declared: true, split: 1},
		{q: `{app="x"} | logfmt b, c | label_format a="{{ .b | trim }}"`, declared: true, split: 1},
		// No template.
		{q: `sum by (a) (count_over_time({app="x"} | json [5m]))`},
	} {
		p := planOf(t, tc.q)
		var err error
		if _, isLog := p.Root.(*queryplan.LogSelect); isLog {
			_, err = PlanLogText(p, Profile{})
		} else {
			_, err = RouteQuery(p, Profile{}, req)
		}
		var ts *TemplateStagesError
		got := errors.As(err, &ts)
		if got != tc.declared {
			t.Errorf("%s: declared %v (%v), want %v", tc.q, got, err, tc.declared)
			continue
		}
		if !got {
			continue
		}
		if ts.Stages.Split != tc.split {
			t.Errorf("%s: split at %d, want %d", tc.q, ts.Stages.Split, tc.split)
		}
		var nl *NotLoweredError
		if !errors.Is(err, ErrNotLowered) || !errors.As(err, &nl) || nl.Construct != TemplateStagesConstruct {
			t.Errorf("%s: the declaration does not read as the delegation %q: %v", tc.q, TemplateStagesConstruct, err)
		}
		if ts.Error() == "" || len(ts.Stages.Stages()) == 0 {
			t.Errorf("%s: an empty declaration", tc.q)
		}
	}
}

// Every corpus query reads through the declaration and its readers without a panic, and the declaration only names
// pipelines whose stages from the split each run (TemplateStageRuns), with the split on a template stage, an unpack before one, or a
// label_format of a metric.
//
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplateStagesOverTheCorpus(t *testing.T) {
	qs, err := plancorpus.Queries("../../..")
	if err != nil {
		t.Fatal(err)
	}
	declared, reached := 0, 0
	for _, q := range qs {
		expr, msg := logql.ValidateLogQLExpr(q)
		if msg != "" || expr == nil {
			continue
		}
		p, err := queryplan.Build(expr, queryplan.Inputs{})
		if err != nil {
			continue
		}
		if TemplateStagesReach(p) {
			reached++
		}
		walkLogSelects(p.Root, func(ls *queryplan.LogSelect) {
			for _, stage := range ls.Stages {
				TemplateStageRuns(stage)
				switch s := stage.(type) {
				case *logql.LabelFilterStage:
					OrderedLabelFilterExpr(s)
					UnwrapComparison(s)
				case *logql.ParserStage:
					for _, f := range s.Fields {
						JSONExpressionPath(f.Expression)
					}
				}
			}
		})
		d, ok := DeclareTemplateStages(p)
		if !ok {
			continue
		}
		declared++
		for _, stage := range d.Stages() {
			if !TemplateStageRuns(stage) {
				t.Errorf("%s: declares a stage the evaluator does not run: %s", q, stage)
			}
		}
		// The split is a template stage, a metric's label_format, or an unpack the proxy runs before one.
		if first := d.Pipeline[d.Split]; !StageCallsTemplateFunction(first) && (d.Range == nil || !IsLabelFormatStage(first)) && !isUnpackStage(first) {
			t.Errorf("%s: splits at %s", q, first)
		}
	}
	if declared == 0 || reached == 0 {
		t.Errorf("the corpus declares %d plans, %d reach: its template rows are gone", declared, reached)
	}
	for _, tc := range []struct{ cmp, value, wantCmp, wantValue string }{
		{"=~", "ErrX", "=", "ErrX"},
		{"!~", "a.b", "!~", "a.b"},
		{"=~", "", "=~", ""},
		{"=~", "(?i)x", "=~", "(?i)x"},
	} {
		if c, v := LiteralRegexpMatcher(tc.cmp, tc.value); c != tc.wantCmp || v != tc.wantValue {
			t.Errorf("LiteralRegexpMatcher(%q, %q) = %q %q, want %q %q", tc.cmp, tc.value, c, v, tc.wantCmp, tc.wantValue)
		}
	}
	for _, tc := range []struct {
		q     string
		reach bool
	}{
		{`sum(count_over_time({app="x"} | line_format "{{ .a | upper }}" | line_format "{{ __line__ }}" |= "A" [5m]))`, true},
		{`sum(count_over_time({app="x"} | label_format b="{{ .a | upper }}" | label_format c="{{ __line__ }}" [5m]))`, false},
		{`sum(count_over_time({app="x"} | label_format b="{{ .a | upper }}" | drop b [5m]))`, false},
		{`sum by (b) (count_over_time({app="x"} | label_format b="{{ .a | upper }}" | keep c [5m]))`, false},
		{`sum by (b) (count_over_time({app="x"} | label_format b="{{ .a | upper }}" | b="X" [5m]))`, true},
		{`sum(count_over_time({app="x"} | label_format b="{{ .a | upper }}" | line_format "{{ .b }}" | logfmt [5m]))`, true},
		{`sum(count_over_time({app="x"} | label_format b="{{ .a | upper }}", c=b | line_format "{{ .c }}" |= "x" [5m]))`, true},
		{`sum(sum_over_time({app="x"} | label_format b="{{ .a | upper }}" | unwrap b [5m]))`, true},
		{`sum by (b) (count_over_time({app="x"} | label_format b="{{ .a | upper }}" [5m])) + on (b) sum by (b) (count_over_time({app="y"} [5m]))`, true},
		{`sum(count_over_time({app="x"} | label_format b="{{ .a | upper }}" [5m])) * 2`, false},
		{`2 * (1 + vector(1))`, false},
		{`sum without (c) (count_over_time({app="x"} | logfmt | label_format b=a [5m]))`, true},
		{`label_replace(count_over_time({app="x"} | logfmt | label_format b=a [5m]), "d", "$1", "b", "(.*)")`, true},
		{`topk(1, count_over_time({app="x"} | logfmt | label_format b=a [5m])) / count_over_time({app="x"} | logfmt | label_format b=a [5m])`, true},
	} {
		if got := TemplateStagesReach(planOf(t, tc.q)); got != tc.reach {
			t.Errorf("TemplateStagesReach(%s) = %v, want %v", tc.q, got, tc.reach)
		}
	}
	if TemplateStagesReach(nil) {
		t.Error("a nil plan reaches")
	}
	if !UnwrapPlainLabelName("a_1") || UnwrapPlainLabelName("1a") || UnwrapPlainLabelName("a.b") || UnwrapPlainLabelName("") {
		t.Error("UnwrapPlainLabelName reads another set of names")
	}
}

// walkLogSelects calls f on every LogSelect of the tree under n.
func walkLogSelects(n queryplan.Node, f func(*queryplan.LogSelect)) {
	switch v := n.(type) {
	case *queryplan.LogSelect:
		f(v)
	case *queryplan.RangeAgg:
		f(v.In)
	case *queryplan.VectorAgg:
		walkLogSelects(v.In, f)
	case *queryplan.Rank:
		walkLogSelects(v.In, f)
	case *queryplan.BinOp:
		walkLogSelects(v.L, f)
		walkLogSelects(v.R, f)
	case *queryplan.LabelReplace:
		walkLogSelects(v.In, f)
	}
}

// The decision replaces only a delegation: a lowered query, an exhausted budget and an error that is not a delegation
// pass through, a delegation wrapped in another error is found, and a plan without a format stage or a nil plan
// declares nothing.
func TestTemplateStagesDecisionPassesOtherErrors(t *testing.T) {
	declared := planOf(t, `{app="x"} | line_format "{{ .a | upper }}" |= "A"`)
	other := errors.New("other")
	for _, err := range []error{nil, ErrBudgetExhausted, other, &TemplateStagesError{}} {
		if got := templateStagesDecision(declared, err); got != err {
			t.Errorf("%v: replaced by %v", err, got)
		}
	}
	wrapped := fmt.Errorf("wrapped: %w", &NotLoweredError{Construct: "x"})
	var ts *TemplateStagesError
	if !errors.As(templateStagesDecision(declared, wrapped), &ts) {
		t.Error("a wrapped delegation of a declared plan is not replaced by the declaration")
	}
	var nl *NotLoweredError
	if asNotLowered(fmt.Errorf("plain %s", "text"), &nl) {
		t.Error("a plain error read as a delegation")
	}
	plain := planOf(t, `sum(count_over_time({app="x"} | json [5m]))`)
	if got := templateStagesDecision(plain, wrapped); got != wrapped {
		t.Errorf("a plan without a format stage: %v", got)
	}
	if holdsFormatStage(&queryplan.RangeAgg{}) || holdsFormatStage(&queryplan.Scalar{}) {
		t.Error("a node without a pipeline holds a format stage")
	}
	if _, ok := DeclareTemplateStages(nil); ok {
		t.Error("a nil plan declares template stages")
	}
}
