package proxy

import (
	"context"
	"regexp"
	"regexp/syntax"
	"time"
	"unicode"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// The per-line split of a nested value guard.
//
// A window whose guarded probe finds lines whose sources of the label disagree (nestedValueGuard.risk) is no longer
// read whole as raw rows. Its lines are split by that same risk filter, on one row each:
//   - the guarded stats count the lines the filter does not match, whose stats count is Loki's (the guard's proof);
//   - the raw-row evaluator reads only the lines it matches, and adds them to the stats' series
//     (mergeOrderedJSONRowSeries, as the `| json | __error__=""` split adds its raw lines).
//
// The guarded probe of a split leaves the guard's own risk clause out (the lines it flags are read raw); every other
// probe and clause still reads every line, so a line any other probe flags still sends the window to the raw rows.
// The filter reads VictoriaLogs' value of the nested name from a scratch unpack under nestedValueGuardSplitPrefix and
// a marked copy of the line (markPipes); the scratch fields are deleted before the stats and the evaluator read the row,
// and _msg is never rewritten. A split applies to a range query of a sum over one guard; any other plan keeps the race
// as before.

// nestedValueGuardSplitPrefix is the result prefix of the split's scratch unpack of the nested name.
const nestedValueGuardSplitPrefix = "__vlns_"

// nestedValueGuardFilter is a filter a guard may take: an exact value, or (re set) a regexp.
type nestedValueGuardFilter struct {
	label, value, re string
}

// nestedValueGuardFilters returns the exact filters the value restriction covers and the regexp filters after the
// parser.
func (plan *orderedJSONMetricPlan) nestedValueGuardFilters() []nestedValueGuardFilter {
	var out []nestedValueGuardFilter
	for _, f := range plan.parsedValueFilters() {
		out = append(out, nestedValueGuardFilter{label: f.label, value: f.value})
	}
	parsed := false
	for _, stage := range plan.stages {
		switch {
		case stage.parser:
			parsed = true
		case stage.filter != nil && parsed && stage.filter.Op == "=~":
			out = append(out, nestedValueGuardFilter{label: stage.filter.Field, re: stage.filter.Value})
		}
	}
	return out
}

// nestedValueGuardRegexp returns, for a label filter regexp, the whole-value pattern Loki's label filter matches
// (translate.LokiLabelFilterPattern: Loki simplifies `Err.*` to a substring check, and anchors only what it cannot
// simplify) and the pattern of the JSON string contents it accepts: that pattern with every class and "any character"
// narrowed to leave out the quote, the backslash and the newline, so that between two quotes it matches a whole string
// content and no further. A string holding an escape is never matched, so the guard sees it as another value (a
// risk). false for a regexp whose filter accepts the empty value, holds an anchor or a word boundary, or spells a
// quote, backslash or newline.
func nestedValueGuardRegexp(re string) (lokiPattern, pattern string, ok bool) {
	lokiPattern = translate.LokiLabelFilterPattern(re)
	whole, err := regexp.Compile(`^(?:` + lokiPattern + `)$`)
	if err != nil || whole.MatchString("") {
		return "", "", false
	}
	parsed, err := syntax.Parse(lokiPattern, syntax.Perl)
	if err != nil || !narrowGuardRegexp(parsed) {
		return "", "", false
	}
	return lokiPattern, parsed.String(), true
}

// narrowGuardRegexp rewrites re in place (nestedValueGuardRegexp).
func narrowGuardRegexp(re *syntax.Regexp) bool {
	switch re.Op {
	case syntax.OpAnyChar, syntax.OpAnyCharNotNL:
		re.Op, re.Rune = syntax.OpCharClass, guardClass([]rune{0, unicode.MaxRune})
	case syntax.OpCharClass:
		re.Rune = guardClass(re.Rune)
		if len(re.Rune) == 0 {
			return false
		}
	case syntax.OpLiteral:
		for _, r := range re.Rune {
			if r == '"' || r == '\\' || r == '\n' {
				return false
			}
		}
	case syntax.OpBeginLine, syntax.OpEndLine, syntax.OpBeginText, syntax.OpEndText, syntax.OpWordBoundary, syntax.OpNoWordBoundary:
		return false
	}
	for _, sub := range re.Sub {
		if !narrowGuardRegexp(sub) {
			return false
		}
	}
	return true
}

// guardClass is the class of rune ranges (pairs) without the quote, the backslash and the newline.
func guardClass(ranges []rune) []rune {
	var out []rune
	for i := 0; i+1 < len(ranges); i += 2 {
		lo, hi := ranges[i], ranges[i+1]
		for _, cut := range []rune{'\n', '"', '\\'} {
			if cut < lo || cut > hi {
				continue
			}
			if lo < cut {
				out = append(out, lo, cut-1)
			}
			lo = cut + 1
		}
		if lo <= hi {
			out = append(out, lo, hi)
		}
	}
	return out
}

// splitField is the field the split's scratch unpack gives the nested name.
func (g nestedValueGuard) splitField() string {
	return quoteLogsQLIdent(nestedValueGuardSplitPrefix + g.dotted())
}

// splitPipes keep, of the rows they read, the lines whose sources of the label cannot disagree (rows false: the
// stats' lines) or the lines they can (rows true: the raw rows), and delete the scratch fields they set. Only a
// candidate line (the guard's prefilter, or a row with a stored nested name) can hold a source: the unpack, the marked
// copy of the line and the risk filter run on candidates only, so a line without the label's words costs one index
// check (VictoriaLogs reads the second branch of an or only for the rows the first leaves).
func (g nestedValueGuard) splitPipes(rows bool) []logsql.Pipe {
	stored := logsql.FieldFilter{Field: quoteLogsQLIdent(g.dotted()), Op: logsql.FieldOpAny}
	candidate := logsql.Group{Expr: logsql.AnyOfLower{g.prefilterExpr(), stored}}
	marks := g.markPipes()
	pipes := append([]logsql.Pipe(nil), g.storedPipes()...)
	pipes = append(pipes,
		logsql.PipeUnpackJSON{If: candidate, Fields: []string{quoteLogsQLIdent(g.dotted())}, ResultPrefix: nestedValueGuardSplitPrefix},
		logsql.PipeFormat{If: candidate, Template: "<_msg>", ResultField: g.markField()},
	)
	mark := marks[1].(logsql.PipeReplaceRegexp)
	mark.If = candidate
	pipes = append(pipes, mark)
	risky := logsql.Group{Expr: logsql.AllOf{candidate, g.risk(g.splitField())}}
	var keep logsql.FilterExpr = risky
	if !rows {
		keep = logsql.Group{Expr: logsql.AnyOfLower{logsql.Exclude{Expr: candidate}, logsql.Exclude{Expr: g.risk(g.splitField())}}}
	}
	return append(pipes, logsql.PipeFilter{Expr: keep}, logsql.PipeDelete{Labels: []string{g.storedField(), g.splitField(), g.markField()}})
}

// nestedValueGuardSplitKey marks the guarded probes of a split (orderedJSONKeySpellingQuery leaves the guard's risk
// clause out).
type nestedValueGuardSplitKey struct{}

func withNestedValueGuardSplit(ctx context.Context) context.Context {
	return context.WithValue(ctx, nestedValueGuardSplitKey{}, true)
}

func nestedValueGuardSplitFrom(ctx context.Context) bool {
	split, _ := ctx.Value(nestedValueGuardSplitKey{}).(bool)
	return split
}

// nestedValueGuardSplits reports a plan whose guarded window is split per line: a range query of a sum over one guard.
func nestedValueGuardSplits(plan *orderedJSONMetricPlan, guards []nestedValueGuard, instant bool) bool {
	return len(guards) == 1 && plan.aggregated && !instant
}

// nestedValueGuardRowsKey carries the pipes that keep the raw rows of a split (finishOrderedJSONStats adds them).
type nestedValueGuardRowsKey struct{}

func withNestedValueGuardRows(ctx context.Context, g nestedValueGuard) context.Context {
	return context.WithValue(ctx, nestedValueGuardRowsKey{}, g.texts().splitRows)
}

// addNestedValueGuardRows reads the raw rows of a split (the lines the guard's risk filter matches), evaluates them with
// the row evaluator and adds them to the stats' series; merged unchanged when ctx carries no split.
func (p *Proxy) addNestedValueGuardRows(ctx context.Context, plan *orderedJSONMetricPlan, merged map[string]manualSeriesSamples, base string, start, end time.Time, step time.Duration) (map[string]manualSeriesSamples, error) {
	pipes, _ := ctx.Value(nestedValueGuardRowsKey{}).(string)
	if pipes == "" {
		return merged, nil
	}
	rowQuery := base + pipes + p.orderedJSONRowProjection(p.labelsFor(ctx), plan)
	if plan.window < step {
		// Only the lines inside a window, as the stats counted them.
		rowQuery = withWindowPhaseFilter(ctx, rowQuery, start, step, plan.window)
	}
	rows, err := p.collectOrderedJSONRowSpans(ctx, plan, rowQuery, [][2]time.Time{{start.Add(-plan.window), end}}, start, end, step)
	if err != nil {
		return nil, err
	}
	mergeOrderedJSONRowSeries(merged, rows, plan.function == "bytes_rate" || plan.function == "bytes_over_time")
	return capSeriesForRequest(ctx, merged, p.resolvedMaxStatsQuerySeries(ctx))
}
