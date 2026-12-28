package proxy

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus/plancorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// templatePipelineSplitBefore is the evaluator's own split before the plan declared it: the reference the
// declaration is held to (TestTemplateStagesDeclarationMatchesTheEvaluator).
func templatePipelineSplitBefore(pipeline []logqlpkg.Stage, metric bool) int {
	runs := func(from int) bool {
		return from >= 0 && !slices.ContainsFunc(pipeline[from:], func(s logqlpkg.Stage) bool { return !templateStageRuns(s) })
	}
	split := slices.IndexFunc(pipeline, lower.StageCallsTemplateFunction)
	if metric {
		if first := slices.IndexFunc(pipeline, isLabelFormatStage); first >= 0 && (split < 0 || first < split) && runs(first) {
			return first
		}
	}
	if !runs(split) {
		return -1
	}
	return split
}

// templateStagesGrid is a generated set of queries over every stage family the evaluator reads, with a template
// stage, under the shapes the plan declares and the ones it does not.
func templateStagesGrid() []string {
	stages := []string{
		`|= "a"`, `!= "a"`, `|~ "a.b"`, `!~ "a|b"`, `|= "a" or "b"`, `!= "a" or "b"`, `|~ "a" or "b."`,
		`|> "<_>a"`, `!> "a<_>"`, `|> "a" or "<_> b"`, `|= ip("10.0.0.1")`,
		`| json`, `| logfmt`, `| json x="a.b"`, `| json x="a[0]"`, `| logfmt --strict`, `| pattern "<a> <_>"`,
		`| regexp "(?P<a>.)"`, `| unpack`,
		`| a="b"`, `| a=~"b.*"`, `| n > 1`, `| d > 1s`, `| s > 1KB`, `| a="b" or n > 2`, `| a = ip("10.0.0.1")`,
		`| drop a`, `| keep a, b="c"`, `| drop a=~"x"`, `| decolorize`,
		`| line_format "{{.a}}"`, `| label_format b="{{.a}}"`, `| label_format b=a`,
	}
	formats := []string{`| line_format "{{.a | upper}}"`, `| label_format b="{{.a | lower}}"`, `| label_format b="{{.a}}"`}
	var pipelines []string
	for _, f := range formats {
		for i, a := range stages {
			pipelines = append(pipelines, f+" "+a, a+" "+f)
			b := stages[(i*7+3)%len(stages)]
			pipelines = append(pipelines, a+" "+f+" "+b)
		}
	}
	wrap := []string{
		"%s",
		"count_over_time(%s [5m])", "rate(%s [5m])", "bytes_rate(%s [5m])", "bytes_over_time(%s [5m] offset 1m)",
		"sum by (a) (count_over_time(%s [5m]))", "topk(2, rate(%s [5m]))", "sort_desc(count_over_time(%s [5m]))",
		"stddev(count_over_time(%s [5m]))",
		"avg_over_time(%s | unwrap n [5m])", "quantile_over_time(0.9, %s | unwrap n | a=\"b\" [5m])",
		"sum(rate(%s | unwrap n [5m]))", "max by (a) (min_over_time(%s | unwrap n [5m]) by (a))",
		"count_over_time(%s [5m]) by (a)", "rate(%s [5m]) by (a)", "absent_over_time(%s [5m])",
		"sum_over_time(%s | unwrap n [5m])", "sum_over_time(%s | unwrap n | n > 2 [5m])", "first_over_time(%s | unwrap n | keep a [5m])",
	}
	var out []string
	for _, w := range wrap {
		for _, p := range pipelines {
			out = append(out, fmt.Sprintf(w, `{app="x"} `+p))
		}
	}
	return out
}

// TestTemplateStagesDeclarationMatchesTheEvaluator holds the plan's declaration of template stages
// (lower.DeclareTemplateStages, read by templatePipelinePlanOf) to the split the evaluator decided by itself before
// (templatePipelineSplitBefore) on the plan corpus, the template differential's requests and a generated grid: the
// same queries are answered by the evaluator, from the same split, with the same prefix and stages.
//
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplateStagesDeclarationMatchesTheEvaluator(t *testing.T) {
	queries, err := plancorpus.Queries(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range slices.Concat(templatePipelineRequests(), templateBeforeUnwrapRequests()) {
		queries = append(queries, r.query)
	}
	queries = append(queries, templateStagesGrid()...)
	declared, compared, widened, fenced, movedToUnpack, grouped := 0, 0, 0, 0, 0, 0
	var problems []string
	for _, raw := range queries {
		if _, msg := logqlpkg.ValidateLogQLExpr(raw); msg != "" {
			continue
		}
		q := RequestQueryText(raw)
		expr, ok := sharedLogQLExpr(q)
		if !ok {
			continue
		}
		for _, instant := range []bool{false, true} {
			compared++
			before := templatePipelinePlanSplit(expr, instant, templatePipelineSplitBefore)
			after := templatePipelinePlanOf(q, instant)
			if after != nil {
				declared++
				// An answer that groups or relabels the series the evaluator yields now holds the labels a stage wrote
				// empty as Loki does, and is never served from a key cached before (templateEmptyLabelsResponseVersion).
				if exprGroupsLabels(expr) && lower.TemplateStagesReach(resolvedPlan(q)) {
					grouped++
					if templateEmptyLabelsResponseKeyVersion(q) == "" {
						problems = append(problems, fmt.Sprintf("instant=%v %q: an evaluated grouping, not fenced", instant, raw))
					}
				}
				// An answer the evaluator now gives from every `or` alternative (a declaration whose output the answer
				// reads, so the handlers evaluate it) is never served from a key cached before
				// (templateLineFiltersResponseVersion).
				if before != nil && orAlternatives(after.stages) && lower.TemplateStagesReach(resolvedPlan(q)) {
					fenced++
					if templateLineFiltersResponseKeyVersion(q) == "" {
						problems = append(problems, fmt.Sprintf("instant=%v %q: an `or` filter the evaluator runs, not fenced", instant, raw))
					}
				}
			}
			switch {
			case before == nil && after != nil && widenedLineFilter(after.stages):
				// The evaluator runs a pattern filter or the alternatives of an `or` since the plan declares them.
				widened++
			case before != nil && after != nil && len(after.stages) > len(before.stages) && unpackFirst(after.stages) &&
				strings.HasPrefix(before.prefix, after.prefix):
				// The split moved to an unpack before the template: the proxy runs the unpack, which marks the lines it
				// fails on as Loki does (semantics/template-prefix-unpack-error-labels).
				movedToUnpack++
				if lower.TemplateStagesReach(resolvedPlan(q)) && templateUnpackPrefixResponseKeyVersion(q) == "" {
					problems = append(problems, fmt.Sprintf("instant=%v %q: an unpack the evaluator now runs, not fenced", instant, raw))
				}
			case (before == nil) != (after == nil):
				problems = append(problems, fmt.Sprintf("instant=%v %q: before %v, declared %v", instant, raw, before != nil, after != nil))
			case before != nil && (before.prefix != after.prefix || len(before.stages) != len(after.stages) ||
				before.rangeOp != after.rangeOp || before.labelOnly != after.labelOnly || before.rawPrefix != after.rawPrefix):
				problems = append(problems, fmt.Sprintf("instant=%v %q: before prefix %q (%d stages), declared %q (%d stages)",
					instant, raw, before.prefix, len(before.stages), after.prefix, len(after.stages)))
			}
		}
	}
	t.Logf("%d query requests compared, %d declared, %d of them for a pattern filter or `or` alternatives, %d evaluated `or` filters fenced, %d split at an unpack, %d evaluated groupings fenced", compared, declared, widened, fenced, movedToUnpack, grouped)
	if movedToUnpack == 0 {
		t.Error("no request splits at an unpack before its template: the grid lost them")
	}
	if fenced == 0 {
		t.Error("no request the evaluator answers holds an `or` filter: the fence check checks nothing")
	}
	if widened == 0 {
		t.Error("no request declares a pattern filter or `or` alternatives: the grid lost them")
	}
	if declared < 1000 {
		t.Errorf("only %d declared requests: the grid lost its template shapes", declared)
	}
	if len(problems) > 0 {
		t.Errorf("%d differences, first ones:\n%s", len(problems), strings.Join(problems[:min(len(problems), 60)], "\n"))
	}
}

// The plan's decision (lower.TemplateStagesError from the lowering's entry points) names exactly the requests the
// handlers send to the template pipeline evaluator: a request the plan declares is one the handlers refuse for
// VictoriaLogs and the evaluator runs, and a request the evaluator runs whose lowering fails is one the plan declares.
// A request the lowering writes while the handlers evaluate it (a label_format without a function that names a label
// of the series) is counted apart.
//
// conformance: semantics/line-format-template-functions-on-victorialogs
func TestTemplateStagesDecisionMatchesTheHandlers(t *testing.T) {
	queries, err := plancorpus.Queries(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range slices.Concat(templatePipelineRequests(), templateBeforeUnwrapRequests()) {
		queries = append(queries, r.query)
	}
	queries = append(queries, templateStagesGrid()...)
	profiles := []lower.Profile{{}, {StatsSlots: 6, SeriesLimit: 500}}
	end := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	counts := map[string]int{}
	var problems, writes []string
	p := newTestProxy(t, "http://127.0.0.1:1")
	for _, raw := range queries {
		if _, msg := logqlpkg.ValidateLogQLExpr(raw); msg != "" {
			continue
		}
		q := RequestQueryText(raw)
		plan := resolvedPlan(q)
		if plan == nil {
			continue
		}
		_, isLog := plan.Root.(*queryplan.LogSelect)
		if expr, ok := sharedLogQLExpr(q); ok {
			var handlers bool
			if lq, log := expr.(*logqlpkg.LogQuery); log {
				handlers = logQueryTemplateRefused(lq)
			} else {
				handlers = templateOutputReaches(expr, keepAll) || labelFormatSeriesReaches(expr, keepAll, true)
			}
			if lower.TemplateStagesReach(plan) != handlers {
				problems = append(problems, fmt.Sprintf("%q: the plan's reach %v, the handlers' %v", raw, !handlers, handlers))
			}
		}
		for _, instant := range []bool{false, true} {
			if isLog && instant {
				continue // Loki's instant log query error comes first
			}
			served := p.templateRootRefusal(context.Background(), q, instant) != nil && templatePipelinePlanOf(q, instant) != nil
			for pi, prof := range profiles {
				var lerr error
				if isLog {
					_, lerr = lower.PlanLogText(plan, prof)
				} else {
					_, lerr = lower.RouteQuery(plan, prof, lower.RouteRequest{Instant: instant, Step: time.Minute, Span: time.Hour, End: end})
					if _, perr := lower.Plan(plan, prof); perr != nil && lerr != nil && errors.As(perr, new(*lower.TemplateStagesError)) != errors.As(lerr, new(*lower.TemplateStagesError)) {
						problems = append(problems, fmt.Sprintf("profile %d instant=%v %q: Plan and RouteQuery decide apart: %v / %v", pi, instant, raw, perr, lerr))
					}
				}
				declared := errors.As(lerr, new(*lower.TemplateStagesError))
				// A sum over time at the root has a series identity of its own in VictoriaLogs (lower.WritesRootSumIdentity):
				// a plan that writes it declares no template stages and the handlers do not evaluate it.
				if lower.WritesRootSumIdentity(plan) {
					counts["root sum identity"]++
					if declared || served {
						problems = append(problems, fmt.Sprintf("profile %d instant=%v %q: a root sum with two routes: declared %v, evaluated %v", pi, instant, raw, declared, served))
					}
				}
				switch {
				case declared && !served:
					problems = append(problems, fmt.Sprintf("profile %d instant=%v %q: declared, the handlers do not evaluate it", pi, instant, raw))
				case served && !declared && openTemplateStages(plan):
					counts["evaluated, left open"]++
				case served && !declared && lerr != nil:
					problems = append(problems, fmt.Sprintf("profile %d instant=%v %q: the handlers evaluate it, the lowering delegates it: %v", pi, instant, raw, lerr))
				case served && !declared:
					counts["evaluated, lowering writes it"]++
					if pi == 0 {
						writes = append(writes, fmt.Sprintf("instant=%v %q", instant, raw))
					}
				case declared:
					counts["declared"]++
				}
			}
		}
	}
	t.Logf("%v", counts)
	for _, w := range writes[:min(len(writes), 10)] {
		t.Logf("evaluated, lowering writes it: %s", w)
	}
	if counts["declared"] < 1000 {
		t.Errorf("only %d declared requests: the grid lost its template shapes", counts["declared"])
	}
	if counts["evaluated, left open"] == 0 {
		t.Error("no request holds the extraction lists the plan leaves open: the grid lost them")
	}
	if counts["root sum identity"] == 0 {
		t.Error("no request writes the root sum identity: the grid lost the native route")
	}
	if len(problems) > 0 {
		t.Errorf("%d differences, first ones:\n%s", len(problems), strings.Join(problems[:min(len(problems), 60)], "\n"))
	}
}

// openTemplateStages is whether the plan has template stages whose answer is known to differ from Loki's
// (lower.TemplateStages.Open).
func openTemplateStages(plan *queryplan.Plan) bool {
	d, ok := lower.DeclareTemplateStages(plan)
	return ok && d.Open()
}

// widenedLineFilter is whether stages hold a line filter the evaluator runs only since the plan declares pattern
// filters and `or` alternatives.
func widenedLineFilter(stages []logqlpkg.Stage) bool {
	return slices.ContainsFunc(stages, func(stage logqlpkg.Stage) bool {
		s, ok := stage.(*logqlpkg.LineFilterStage)
		return ok && (len(s.Or) > 0 || s.Op == logqlpkg.LineFilterContainsPat || s.Op == logqlpkg.LineFilterExcludePat)
	})
}

// unpackFirst is whether the evaluator's stages start with an unpack.
func unpackFirst(stages []logqlpkg.Stage) bool {
	p, ok := stages[0].(*logqlpkg.ParserStage)
	return ok && p.Type == logqlpkg.ParserUnpack
}

// orAlternatives is whether stages hold a line filter with `or` alternatives.
func orAlternatives(stages []logqlpkg.Stage) bool {
	return slices.ContainsFunc(stages, func(stage logqlpkg.Stage) bool {
		s, ok := stage.(*logqlpkg.LineFilterStage)
		return ok && len(s.Or) > 0
	})
}

// A query whose template stages hold a line filter with `or` alternatives gets a new response key: the evaluator ran
// only the first alternative before. Its spellings (a keyword in upper case, a comment) read the same tree; a query the
// change does not move keeps its key.
//
// conformance: semantics/template-metric-internal-error
func TestTemplateLineFiltersFence(t *testing.T) {
	for _, tc := range []struct {
		q     string
		fence bool
	}{
		{`sum by (a) (count_over_time({app="x"} | label_format a="{{ .b | upper }}" |= "x" or "y" [5m]))`, true},
		{`sum by (a) (count_over_time({app="x"} | label_format a="{{ .b | upper }}" |= "x" OR "y" [5m]))`, true},
		{`sum by (a) (count_over_time({app="x"} # c
 | label_format a="{{ .b | upper }}" != "x" or "y" [5m]))`, true},
		{`{app="x"} | label_format a="{{ .b | upper }}" |~ "x" or "y"`, true},
		{`sum by (a) (count_over_time({app="x"} | label_format a="{{ .b | upper }}" |> "<_>x" [5m]))`, false},
		{`sum by (a) (count_over_time({app="x"} |= "x" or "y" | json [5m]))`, false},
		{`sum(count_over_time({app="x"} | label_format a="{{ .b | upper }}" |= "x" or "y" [5m]))`, false},
	} {
		if got := templateLineFiltersResponseKeyVersion(tc.q) != ""; got != tc.fence {
			t.Errorf("%s: fenced %v, want %v", tc.q, got, tc.fence)
		}
	}
}
