package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"unicode/utf8"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// A byte count of {{ __line__ | trunc n }} measures every line of the window up to n bytes, so the evaluator read every
// entry (a raw read of the window) to add up min(length, n). The sum is n times the count of the entries, which the
// metric routes answer from VictoriaLogs' stats per series, less n minus the length of each entry shorter than n
// bytes: those have fewer than n runes, which a line filter finds (!~ "^(?s).{n}", anchored: one match attempt a line), and they are few. The answer is
// the same sum, read from the counts and the short lines only.

// templateTruncMaxBytes is the largest n of a trunc the short lines are found for: a regular expression repeats at
// most 1000 times (RE2's bound), so a larger one is read entry by entry.
const templateTruncMaxBytes = 1000

// templateTruncOf is n of a line_format {{ __line__ | trunc n }} (or {{ trunc n __line__ }}) with a decimal count, the
// bytes it keeps of the line: n from the start, -n from the end.
func templateTruncOf(s *logqlpkg.LineFormatStage) (int, bool) {
	n, ok := templateTruncArg(s)
	if n < 0 {
		n = -n
	}
	return n, ok && n <= templateTruncMaxBytes
}

// templateTruncArg is the signed n of templateTruncOf, of any size.
func templateTruncArg(s *logqlpkg.LineFormatStage) (int, bool) {
	t := s.Tmpl
	if t == nil {
		t = logqlpkg.ParseLineTemplate(s.Template)
	}
	if t == nil || len(t.LineChain) != 1 || t.LineChain[0] != "trunc" || len(t.LineChainArgs[0]) != 1 {
		return 0, false
	}
	n, err := strconv.Atoi(t.LineChainArgs[0][0])
	return n, err == nil
}

// templateTruncFilter is the line filter on the line as read that keeps the same entries as stages' first two, a
// line_format {{ __line__ | trunc n }} and a |= of a text of n ASCII characters: the line cut to n characters holds
// such a text only when it is all of it, so the line starts with the text (n > 0) or ends with it (n < 0), in bytes
// and in runes alike. nil for any other stages.
func templateTruncFilter(stages []logqlpkg.Stage) *logqlpkg.LineFilterStage {
	if len(stages) < 2 {
		return nil
	}
	lf, ok := stages[0].(*logqlpkg.LineFormatStage)
	filter, isFilter := stages[1].(*logqlpkg.LineFilterStage)
	if !ok || !isFilter || filter.Op != logqlpkg.LineFilterContains || filter.IP || len(filter.Or) > 0 {
		return nil
	}
	n, ok := templateTruncArg(lf)
	text := filter.Value
	if !ok || text == "" || !templateASCII(text) || (len(text) != n && len(text) != -n) {
		return nil
	}
	if n > 0 {
		return &logqlpkg.LineFilterStage{Op: logqlpkg.LineFilterMatchRe, Value: "^" + regexp.QuoteMeta(text)}
	}
	return &logqlpkg.LineFilterStage{Op: logqlpkg.LineFilterMatchRe, Value: regexp.QuoteMeta(text) + "$"}
}

// templateASCII is whether text is ASCII only.
func templateASCII(text string) bool {
	for i := 0; i < len(text); i++ {
		if text[i] >= utf8.RuneSelf {
			return false
		}
	}
	return true
}

// planTruncBytes makes a byte count of {{ __line__ | trunc n }} and labels-only stages (templateTruncLine) read the
// counts per series (labelOnly).
func (plan *templatePipelinePlan) planTruncBytes(bytesOp bool) {
	if plan.labelOnly || !bytesOp || plan.unwrap != nil {
		return
	}
	plan.truncBytes, plan.truncLine = templateTruncLine(plan.stages)
	plan.labelOnly = plan.truncLine
}

// templateTruncLine is the bytes a trunc keeps when stages are one line_format {{ __line__ | trunc n }} and stages that
// read and write labels only (labelOnlyStage of a byte count): every entry's bytes are its length up to n.
func templateTruncLine(stages []logqlpkg.Stage) (int, bool) {
	n, found := 0, false
	for _, stage := range stages {
		if lf, ok := stage.(*logqlpkg.LineFormatStage); ok {
			if found {
				return 0, false
			}
			if n, found = templateTruncOf(lf); !found {
				return 0, false
			}
			continue
		}
		if !labelOnlyStage(stage, true) {
			return 0, false
		}
	}
	return n, found
}

// templateShortLines is the answer of templateTruncShortLines: its series' points, or the error that answers the query.
type templateShortLines struct {
	series []templateSeriesPoints
	err    error
}

// templateSeriesPoints is one series of a matrix or vector answer.
type templateSeriesPoints struct {
	metric map[string]string
	values [][2]json.RawMessage
}

// startTemplateTruncShortLines reads the bytes the entries shorter than n bytes lack (templateTruncShortLines) while
// the counts are read; the channel gets the answer once. r's context ends the read.
func (p *Proxy) startTemplateTruncShortLines(r *http.Request, plan *templatePipelinePlan, builder *orderedJSONMetricPlan, isRange bool) <-chan templateShortLines {
	out := make(chan templateShortLines, 1)
	go func() {
		series, err := p.templateTruncShortLines(r, plan, builder, isRange)
		out <- templateShortLines{series: series, err: err}
	}()
	return out
}

// templateTruncShortLines is the bytes the entries shorter than n bytes lack, as series to add to those of the counts
// times n: the prefix's lines with fewer than n runes are read entry by entry (a superset of those shorter than n
// bytes) through the stages (a run of their own), and each one shorter than n bytes is a sample of its length less n,
// on the same evaluations and series.
func (p *Proxy) templateTruncShortLines(r *http.Request, plan *templatePipelinePlan, builder *orderedJSONMetricPlan, isRange bool) ([]templateSeriesPoints, error) {
	ctx := r.Context()
	start, end, step, err := orderedJSONMetricTimes(r, isRange)
	if err != nil {
		return nil, err
	}
	run, err := newTemplatePipelineRun(ctx, plan.stages)
	if err != nil {
		return nil, err
	}
	run.hints = plan.parserHints
	expr, ok := sharedLogQLExpr(plan.prefix)
	prefix, isLog := expr.(*logqlpkg.LogQuery)
	if !ok || !isLog {
		return nil, fmt.Errorf("template trunc bytes: prefix %q is not a log query", plan.prefix)
	}
	short := *plan
	pipeline := append(slices.Clip(prefix.Pipeline), &logqlpkg.LineFilterStage{Op: logqlpkg.LineFilterExcludeRe, Value: "^(?s)." + "{" + strconv.Itoa(plan.truncBytes) + "}"})
	short.prefix = (&logqlpkg.LogQuery{Selector: prefix.Selector, Pipeline: pipeline}).String()
	shortBuilder := *builder
	shortBuilder.function = string(logqlpkg.RangeBytesOverTime)
	bytesOf := templateMetricSample(run, &shortBuilder, true)
	sample := func(e *templatePipelineEntry) (map[string]string, float64, bool, error) {
		labels, kept, keep, err := bytesOf(e)
		if err != nil || !keep || int(kept) >= plan.truncBytes {
			return nil, 0, false, err
		}
		return labels, kept - float64(plan.truncBytes), true, nil
	}
	var series map[string]manualSeriesSamples
	if short.rawPrefix {
		series, err = p.templateRawSeries(ctx, &short, &shortBuilder, sample, start.Add(-plan.offset), end.Add(-plan.offset), step)
	} else {
		series, err = p.templatePagedSeries(r, &short, sample, start.Add(-plan.offset), end.Add(-plan.offset), step)
	}
	if err != nil || len(series) == 0 {
		return nil, err
	}
	series = shiftSeriesSamples(series, plan.offset)
	body, err := buildOrderedJSONMetric(withMetricSampleLimit(ctx, p.maxMetricSamples()), &shortBuilder, series, start, end, step, isRange, p.orderedJSONMetricMaxBytes())
	if err != nil {
		return nil, err
	}
	var answer templateSeriesAnswer
	if err := json.Unmarshal(body, &answer); err != nil {
		return nil, fmt.Errorf("template trunc bytes answer: %w", err)
	}
	out := make([]templateSeriesPoints, 0, len(answer.Data.Result))
	for _, in := range answer.Data.Result {
		values := in.Values
		if !isRange {
			values = [][2]json.RawMessage{in.Value}
		}
		out = append(out, templateSeriesPoints{metric: in.Metric, values: values})
	}
	return out, nil
}
