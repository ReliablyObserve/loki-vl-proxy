package proxy

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
	"github.com/grafana/jsonparser"
)

// Unwrap conversion errors (LogQL docs, "Unwrapped range aggregations"): a line whose unwrapped label holds a value
// the conversion rejects makes a sample marked __error__="SampleExtractionErr", and a metric query fails with that
// pipeline error (HTTP 400, text) unless a label filter after the unwrap drops it. The answers come from Loki,
// recorded: TestUnwrapConversionErrorMatchesRecordedLoki (status, text, the series the error names, which lines
// make no sample).
//
// The proxy detects the error on the metric's own VictoriaLogs read: the unwrap gate of every stats query counts
// the values it would drop instead of dropping them (flag 1, value 0, a group of their own in every stats pipe),
// the flagged groups are taken out of the answer, and the buckets they held are remembered (hits). A clean read
// costs nothing more. After a hit, bounded lookups read the flagged rows of the hit's buckets, each line is read
// again as stored, and Loki's value of the label is derived from the line with Loki's parsers; only a value Loki
// rejects answers Loki's error. A nan value is a sample (strconv.ParseFloat reads it): the gate counts nan rows
// apart (flag 2) so the answer carries the NaN where every function of the query poisons its result.

// unwrapErrorProbe is one range aggregation over an unwrapped label whose conversion errors fail the query: the
// label, its conversion, the range, the stages before and after the unwrap, and the parser hints (the labels the
// parsers extract; nil extracts every label).
type unwrapErrorProbe struct {
	jsonSum        *logqlpkg.RangeAggregation
	listedSum      bool // a direct sum over plain JSON or logfmt extraction keys
	numeric        bool // a numeric label-filter error, without an unwrap
	numericSource  string
	label          string
	conv           string
	window         time.Duration
	offset         time.Duration
	pipeline, post []logqlpkg.Stage
	hints          map[string]bool
}

// unwrapErrorProbes returns the range aggregations of expr whose conversion errors fail the query and the detection
// evaluates: a range aggregation, under vector aggregations and binary operations (not under label_replace, nor at
// an offset: registered as outside the detection).
func unwrapErrorProbes(expr logqlpkg.Expr) []unwrapErrorProbe {
	var out []unwrapErrorProbe
	var walk func(e logqlpkg.Expr, parent *logqlpkg.VectorAggregation)
	walk = func(e logqlpkg.Expr, parent *logqlpkg.VectorAggregation) {
		switch n := e.(type) {
		case *logqlpkg.RangeAggregation:
			if probe, ok := unwrapErrorProbeFor(n, parent); ok {
				out = append(out, probe)
			}
		case *logqlpkg.VectorAggregation:
			walk(n.Inner, n)
		case *logqlpkg.BinOpExpr:
			walk(n.Left, nil)
			walk(n.Right, nil)
		case *logqlpkg.OpaqueMetricExpr:
			if n.Typed && n.Inner != nil {
				walk(n.Inner, nil) // label_replace keeps its sample expression's errors
			}
		}
	}
	if expr != nil {
		walk(expr, nil)
	}
	return out
}

// unwrapProbeKeepsOnlyRejected reports a probe with a filter after the unwrap that keeps only the samples the
// conversion rejects (lower.UnwrapRejectedOnlyFilter). The typed lowering writes that filter after the gate
// (rejectedOnlyConstruct, servesRejectedOnly), where the check counts and reads the rejected rows. A query the
// lowering does not serve (the lowering off, or a plan it cannot write) is the string translator's, which writes the
// filter ahead of the gate: its answer stays the one it gave before the lowering served the construct, with no
// conversion check (semantics/unwrap-conversion-error-postfilter-forms, lowering off).
func unwrapProbeKeepsOnlyRejected(probe unwrapErrorProbe) bool {
	for _, st := range probe.post {
		if lf, ok := st.(*logqlpkg.LabelFilterStage); ok && lower.UnwrapRejectedOnlyFilter(lf) {
			return true
		}
	}
	return false
}

// dropsErrorLabel reports a bare drop of __error__ in stages.
func dropsErrorLabel(stages []logqlpkg.Stage) bool {
	for _, st := range stages {
		if d, ok := st.(*logqlpkg.DropStage); ok && slices.Contains(d.Labels, errorLabel) {
			return true
		}
	}
	return false
}

// unwrapErrorProbeFor is the probe of ra under the vector aggregation parent (nil: none), and whether Loki fails
// the query on its conversion errors in a way the detection evaluates.
func unwrapErrorProbeFor(ra *logqlpkg.RangeAggregation, parent *logqlpkg.VectorAggregation) (unwrapErrorProbe, bool) {
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return unwrapErrorProbe{}, false
	}
	at := -1
	for i, st := range lq.Pipeline {
		if _, ok := st.(*logqlpkg.UnwrapStage); ok {
			at = i
		}
	}
	if at < 0 {
		if !numericEqualityPipeline(lq.Pipeline) || dropsErrorLabel(lq.Pipeline) {
			// A drop of __error__ after the comparison takes the mark off every line before Loki extracts a sample,
			// so Loki answers the counts and there is no conversion error to confirm.
			return unwrapErrorProbe{}, false
		}
		return unwrapErrorProbe{numeric: true, numericSource: lq.String(), label: errorLabel, conv: numericFilterConversion,
			window: ra.RangeDuration, offset: ra.OffsetDuration, pipeline: lq.Pipeline,
			hints: unwrapParserHints(ra, parent, lq.Pipeline, nil, "")}, true
	}
	if ra.Offset != "" {
		// Offset unwrap conversions retain their registered detection boundary.
		return unwrapErrorProbe{}, false
	}
	uw := lq.Pipeline[at].(*logqlpkg.UnwrapStage)
	if strings.TrimSpace(uw.Label) == "" {
		return unwrapErrorProbe{}, false
	}
	post := lq.Pipeline[at+1:]
	if fails, known := unwrapErrorPostFilters(post); !fails || !known {
		return unwrapErrorProbe{}, false
	}
	pipeline := lq.Pipeline[:at]
	probe := unwrapErrorProbe{
		label:    uw.Label,
		conv:     translator.UnwrapConv(uw.Converter),
		window:   ra.RangeDuration,
		offset:   ra.OffsetDuration,
		pipeline: pipeline,
		post:     post,
	}
	if ra.Op == logqlpkg.RangeSumOverTime && ra.Grouping == nil && len(post) == 0 &&
		(parent == nil || parent.Op == logqlpkg.VectorTopK || parent.Op == logqlpkg.VectorBottomK ||
			parent.Op == logqlpkg.VectorSort || parent.Op == logqlpkg.VectorSortDesc) {
		switch len(pipeline) {
		case 1:
			parser, _ := pipeline[0].(*logqlpkg.ParserStage)
			probe.listedSum = lower.PlainSumExtraction(parser, uw.Label)
		case 2:
			if numericJSONUnwrap(pipeline, uw) {
				probe.jsonSum = ra
			}
		}
	}
	probe.hints = unwrapParserHints(ra, parent, pipeline, post, uw.Label)
	return probe, true
}

// unwrapErrorPostFilters reads the label filters after the unwrap: fails is whether a line whose conversion
// failed can pass them (Loki then fails the query), known whether the detection evaluates them the way Loki does.
// A filter on __error__ or __error_details__ is decided here: at that point Loki holds __error__ as
// SampleExtractionErr and __error_details__ empty (recorded). VictoriaLogs' rows hold neither, so a filter that
// keeps Loki's failing line but drops a VictoriaLogs row hides the line from the counter: not evaluated, unless it
// keeps only the rejected samples (lower.UnwrapRejectedOnlyFilter), which the plan writes after the gate as a read of
// the flagged rows (semantics/unwrap-conversion-error-rejected-only-filters). A string
// filter on another label is evaluated per line (unwrapLabelFilterKeeps). Anything else (a numeric comparison, a
// group, and, or) is not evaluated.
func unwrapErrorPostFilters(post []logqlpkg.Stage) (fails, known bool) {
	fails = true
	for _, st := range post {
		lf, ok := st.(*logqlpkg.LabelFilterStage)
		if !ok {
			return false, false
		}
		expr := lf.Expr
		if expr == nil || !expr.IsLeaf() || strings.HasPrefix(strings.TrimSpace(lf.Raw), "(") || expr.Kind != logqlpkg.LabelFilterValueString {
			return false, false
		}
		condition, err := translator.NewLabelFilterCondition(expr.Name, expr.Cmp, expr.Value)
		if err != nil {
			return false, false
		}
		var lokiValue string
		switch expr.Name {
		case errorLabel:
			lokiValue = "SampleExtractionErr"
		case errorDetailsLabel:
			lokiValue = ""
		default:
			continue
		}
		lokiKeeps, vlKeeps := condition.Matches(lokiValue), condition.Matches("")
		switch {
		case !lokiKeeps:
			fails = false
		case !vlKeeps && !lower.UnwrapRejectedOnlyFilter(lf):
			return false, false
		}
	}
	return fails, true
}

// unwrapParserHints is the set of labels Loki's parsers extract for ra under parent: the labels the series of the
// aggregation keep and the unwrapped label, when the query names them (a range aggregation's own by, a sum by labels
// or none of sum_over_time or rate, absent_over_time, which keeps none), with the labels the query's label filters
// read; nil when Loki extracts every label.
// Recorded: TestUnwrapConversionErrorMatchesRecordedLoki (the series named in the error).
func unwrapParserHints(ra *logqlpkg.RangeAggregation, parent *logqlpkg.VectorAggregation, pipeline, post []logqlpkg.Stage, label string) map[string]bool {
	var labels []string
	switch {
	case ra.Op == logqlpkg.RangeAbsentOverTime:
	case ra.Grouping != nil:
		if ra.Grouping.Without {
			return nil
		}
		labels = ra.Grouping.Labels
	case parent != nil && parent.Op == logqlpkg.VectorSum && (label == "" || ra.Op == logqlpkg.RangeSumOverTime || ra.Op == logqlpkg.RangeRate):
		if parent.Grouping != nil {
			if parent.Grouping.Without {
				return nil
			}
			labels = parent.Grouping.Labels
		}
	default:
		return nil
	}
	hints := make(map[string]bool, len(labels)+1)
	if label != "" {
		hints[label] = true
	}
	if base, ok := strings.CutSuffix(label, extractedSuffix); ok && base != "" {
		// The parser extracts the key under its own name; the suffix comes from the collision.
		hints[base] = true
	}
	for _, name := range labels {
		hints[name] = true
	}
	// A label a filter reads is extracted for it.
	for _, st := range append(append([]logqlpkg.Stage{}, pipeline...), post...) {
		if lf, ok := st.(*logqlpkg.LabelFilterStage); ok && lf.Expr != nil {
			unwrapFilterLabels(lf.Expr, hints)
		}
	}
	return hints
}

// unwrapFilterLabels adds the labels a label filter expression reads to names.
func unwrapFilterLabels(e *logqlpkg.LabelFilterExpr, names map[string]bool) {
	if e == nil {
		return
	}
	if e.IsLeaf() {
		if e.Name != "" {
			names[e.Name] = true
		}
		return
	}
	unwrapFilterLabels(e.Left, names)
	unwrapFilterLabels(e.Right, names)
}

// unwrapNaNPattern is a nan value, which strconv.ParseFloat reads and the gate counts apart.
const unwrapNaNPattern = `^(?i:nan)$`

// unwrapAcceptablePattern is the syntax of the values the conversion conv accepts or overflows on (a number by
// syntax): a value outside it is a conversion error.
func unwrapAcceptablePattern(conv string) string {
	out := "(?:" + translator.UnwrapPattern(conv) + ")"
	if conv == "" {
		out += "|(?:" + unwrapNaNPattern + ")"
	}
	return out
}

// unwrapLookupQuery reads the rows of base whose unwrapped field the counting gate flags.
func unwrapLookupQuery(base, field, conv string) string {
	return base + unwrapCountedGate(base, field, conv) + ` | filter ` + unwrapBadField + `:="1"`
}

// unwrapBadField is the counting gate's flag: 0 a value that makes a sample, 1 a value the conversion rejects,
// 2 nan, 3 infinity (read as inf, then 0).
const unwrapBadField = translate.UnwrapRejectedField

// unwrapRejectedOnlyPipe is translate.UnwrapRejectedOnlyPipe as one pipe of unwrapSplitPipes.
var unwrapRejectedOnlyPipe = strings.TrimPrefix(translate.UnwrapRejectedOnlyPipe, " | ")

// unwrapGateFieldRE finds the pipe that may start an unwrap gate: the format pipe of a stringified gate (group 1)
// or the filter of a text gate (group 2).
var unwrapGateFieldRE = regexp.MustCompile(`(?: \| format ("(?:[^"\\]|\\.)*") as ` + translator.UnwrapStringField + ` \| filter "` + translator.UnwrapStringField + `"| \| filter ("(?:[^"\\]|\\.)*")):~`)

// unwrapCountingQuery is unwrapCountingRewrite that counts the conversion errors of every gate accept takes.
func unwrapCountingQuery(query string, accept func(field, conv string) bool) (rewritten, base, field, conv string, ok bool) {
	rewritten, base, field, conv, _, ok = unwrapCountingRewrite(query, func(f, c string) (bool, bool) { return true, accept(f, c) })
	return rewritten, base, field, conv, ok
}

// unwrapCountingRewrite rewrites a stats query that holds an unwrap gate (translator.UnwrapGateFor) into the
// counting gate (unwrapCountedGateMode) and groups every stats pipe after it by the flag. accept decides, for the
// gate's field and conversion, whether the rewrite applies (ok) and whether it counts the conversion errors too
// (errors), not only the nan values. A query whose pipes after the gate could drop a flagged group, or that holds
// no stats pipe after it, is returned unchanged with ok false.
func unwrapCountingRewrite(query string, accept func(field, conv string) (errors, ok bool)) (rewritten, base, field, conv string, errors, ok bool) {
	at, stringify := -1, false
	for _, m := range unwrapGateFieldRE.FindAllStringSubmatchIndex(query, -1) {
		name, form, ok := translator.UnwrapGateMarker(query[m[0]:m[1]])
		if !ok {
			continue
		}
		for _, c := range []string{"", "duration", "bytes"} {
			if strings.HasPrefix(query[m[0]:], translator.UnwrapGateForForm(name, c, form)) {
				at, field, conv, stringify = m[0], name, c, form
				break
			}
		}
		if at >= 0 {
			break
		}
	}
	if at < 0 {
		return query, "", "", "", false, false
	}
	errors, ok = accept(field, conv)
	if !ok {
		return query, "", "", "", false, false
	}
	rest, grouped := unwrapGroupStatsByFlag(query[at+len(translator.UnwrapGateForForm(field, conv, stringify)):])
	if !grouped {
		return query, "", "", "", false, false
	}
	base = query[:at]
	return base + unwrapCountedGateMode(field, conv, errors, stringify) + rest, base, field, conv, errors, true
}

// unwrapRejectedOnlyRows rewrites a raw-row read whose plain unwrap gate is followed by the filter that keeps only
// the rejected samples (translate.UnwrapRejectedOnlyPipe) into the counting gate with that filter: the plain gate
// drops the rows the filter keeps, so the read held no row, where the counting gate flags them and the filter keeps
// them. The evaluator then reads the rows whose value does not convert, makes no sample of them and reports them to
// the conversion check (reportUnwrapRejectedRow), as Loki keeps only those samples and fails on the first one
// (semantics/unwrap-conversion-error-rejected-only-filters). Any other query is returned unchanged.
func unwrapRejectedOnlyRows(query string) string {
	if !strings.Contains(query, translate.UnwrapRejectedOnlyPipe) {
		return query
	}
	for _, m := range unwrapGateFieldRE.FindAllStringSubmatchIndex(query, -1) {
		name, form, ok := translator.UnwrapGateMarker(query[m[0]:m[1]])
		if !ok {
			continue
		}
		for _, c := range []string{"", "duration", "bytes"} {
			gate := translator.UnwrapGateForForm(name, c, form)
			if strings.HasPrefix(query[m[0]:], gate+translate.UnwrapRejectedOnlyPipe) {
				return query[:m[0]] + unwrapCountedGateMode(name, c, true, form) + query[m[0]+len(gate):]
			}
		}
	}
	return query
}

// unwrapGroupStatsByFlag adds the flag to the grouping of every stats pipe of rest (the pipes after the gate) but a
// folded read's series stats.
// ok is false for a pipe that could drop or reorder a flagged group (anything but stats and the row-wise pipes,
// unwrapRowPipe), or when no stats pipe follows. Under a parser's series identity (the series hash in rest), a stats
// pipe that follows another one flags as nan the rows whose value one of its sums or averages reads is NaN
// (unwrapNaNMark).
func unwrapGroupStatsByFlag(rest string) (string, bool) {
	pipes, ok := unwrapSplitPipes(rest)
	if !ok {
		return rest, false
	}
	var b strings.Builder
	b.Grow(len(rest) + 32)
	stats := false
	identity := strings.Contains(rest, dynamicSeriesHashLabel)
	for _, pipe := range pipes {
		b.WriteString(" | ")
		switch {
		case lower.SeriesFoldKeepsFlag(pipe):
			// A folded read's series stats and the pipes around them: each series' rows carry the flag (lower.SeriesFold).
			b.WriteString(pipe)
		case strings.HasPrefix(pipe, "stats "):
			by, funcs, ok := splitStatsPipe(pipe)
			if !ok {
				return rest, false
			}
			if stats && identity {
				if mark := unwrapNaNMark(funcs); mark != "" {
					b.WriteString(mark)
					b.WriteString(" | ")
				}
			}
			stats = true
			b.WriteString("stats by (")
			for _, name := range by {
				b.WriteString(name)
				b.WriteString(", ")
			}
			b.WriteString(unwrapBadField + ") ")
			b.WriteString(funcs)
		case unwrapRowPipe(pipe):
			b.WriteString(pipe)
		default:
			return rest, false
		}
	}
	return b.String(), stats
}

// unwrapNaNMark is the pipe that flags as nan (2) the clean rows whose value a sum or an average of the stats
// function list funcs reads is NaN, or "" when the list holds neither. VictoriaLogs' sum keeps NaN as its empty
// value: a sum over a row of NaN answers 0 or NaN by how the block holds the column (a float column's sum skips
// NaN), so a series whose value is NaN (lines of an infinity of each sign in one bucket, the deviation of a value and
// an infinity) left the outer sum, or a series that keeps its hash came out of the fold's second stats pipe as 0,
// where Loki's sum and average are NaN. The nan group then makes the series NaN where it sits (unwrapNaN). A folded
// read's merge of the folded values (lower.SeriesFoldField) is never marked: only a finite value folds, the field is
// blank on the rows of a series that keeps its hash, and those rows' partials pass the last stats pipe through any,
// which keeps a NaN.
func unwrapNaNMark(funcs string) string {
	fs, ok := statsFunctions(funcs)
	if !ok {
		return ""
	}
	var conds []string
	for _, f := range fs {
		if (f.fn == "sum" || f.fn == "avg") && f.arg != "" && f.arg != lower.SeriesFoldField && !strings.ContainsAny(f.arg, " ,()\"\\") && !slices.Contains(conds, "-"+f.arg+":<=inf") {
			conds = append(conds, "-"+f.arg+":<=inf")
		}
	}
	if len(conds) == 0 {
		return ""
	}
	return "format if (" + unwrapBadField + `:="0" (` + strings.Join(conds, " or ") + `)) "` + unwrapNaNFlag + `" as ` + unwrapBadField
}

// unwrapRowPipes are the pipes that compute fields of each row and keep every row and its fields: the flag reaches
// the stats after them.
var unwrapRowPipes = []string{"math ", "unpack_json ", "unpack_logfmt ", "delete ", "pack_json ", "set_stream_fields ", "rename ", "hash(", "format ", "copy ",
	"replace_regexp ", "extract_regexp "}

// unwrapRowPipe reports a pipe the flag passes: a row-wise pipe, or a filter on the proxy's own fields (the window
// phase, the rate's presence), which flagged rows pass like any other.
func unwrapRowPipe(pipe string) bool {
	if pipe == unwrapRejectedOnlyPipe {
		// The lowering's filter after the gate of a query that keeps only the rejected samples: it keeps the
		// flagged rows the counter reads.
		return true
	}
	if strings.HasPrefix(pipe, "filter __lvp_") {
		return !strings.Contains(pipe, " or ") && !strings.Contains(pipe, unwrapBadField)
	}
	for _, head := range unwrapRowPipes {
		if strings.HasPrefix(pipe, head) {
			return !strings.Contains(pipe, unwrapBadField)
		}
	}
	return false
}

// unwrapSplitPipes splits text (which starts with " | ") into its pipes at the separators outside quotes and
// parentheses.
func unwrapSplitPipes(text string) ([]string, bool) {
	if !strings.HasPrefix(text, " | ") {
		return nil, false
	}
	var pipes []string
	depth, start := 0, 3
	for i := 3; i < len(text); i++ {
		switch c := text[i]; c {
		case '"', '`', '\'':
			end := unwrapClosingQuote(text, i)
			if end < 0 {
				return nil, false
			}
			i = end
		case '(':
			depth++
		case ')':
			depth--
		case ' ':
			if depth == 0 && strings.HasPrefix(text[i:], " | ") {
				pipes = append(pipes, text[start:i])
				start = i + 3
				i += 2
			}
		case '|':
			if depth == 0 {
				return nil, false
			}
		}
	}
	return append(pipes, text[start:]), depth == 0
}

// unwrapClosingQuote is the index of the quote that closes the one at text[open], or -1.
// topLevelStatsIndex is the index of the first " | stats " of query outside parentheses and quotes (not a
// subquery's), -1 when there is none.
func topLevelStatsIndex(query string) int {
	depth := 0
	for i := 0; i < len(query); i++ {
		switch c := query[i]; c {
		case '"', '`', '\'':
			end := unwrapClosingQuote(query, i)
			if end < 0 {
				return -1
			}
			i = end
		case '(':
			depth++
		case ')':
			depth--
		case ' ':
			if depth == 0 && strings.HasPrefix(query[i:], " | stats ") {
				return i
			}
		}
	}
	return -1
}

func unwrapClosingQuote(text string, open int) int {
	q := text[open]
	for i := open + 1; i < len(text); i++ {
		switch text[i] {
		case '\\':
			if q != '`' {
				i++
			}
		case q:
			return i
		}
	}
	return -1
}

// splitStatsPipe reads a stats pipe: the names it groups by and its function list.
func splitStatsPipe(pipe string) (by []string, funcs string, ok bool) {
	rest := strings.TrimPrefix(pipe, "stats ")
	if strings.HasPrefix(rest, "by (") {
		end := strings.IndexByte(rest, ')')
		if end < 0 {
			return nil, "", false
		}
		for _, name := range strings.Split(rest[len("by ("):end], ",") {
			if name = strings.TrimSpace(name); name != "" && name != unwrapBadField {
				by = append(by, name)
			}
		}
		rest = strings.TrimPrefix(rest[end+1:], " ")
	}
	if _, ok := statsFunctions(rest); !ok {
		return nil, "", false
	}
	return by, rest, true
}

// statsFunction is one function of a stats pipe: its name, its argument as written and the name of its result.
type statsFunction struct{ fn, arg, result string }

// statsFunctions reads a stats pipe's function list (`sum(x) as c, count()`): each function and the name of its
// result (the alias, else the call as written).
func statsFunctions(list string) ([]statsFunction, bool) {
	var out []statsFunction
	for len(list) > 0 {
		open := strings.IndexByte(list, '(')
		if open <= 0 {
			return nil, false
		}
		fn := list[:open]
		for _, c := range fn {
			if !lower.UnwrapNameRune(c) {
				return nil, false
			}
		}
		depth, end := 0, -1
		for i := open; i < len(list) && end < 0; i++ {
			switch list[i] {
			case '(':
				depth++
			case ')':
				if depth--; depth == 0 {
					end = i
				}
			}
		}
		if end < 0 {
			return nil, false
		}
		f := statsFunction{fn: fn, arg: list[open+1 : end], result: list[:end+1]}
		list = list[end+1:]
		if alias, ok := strings.CutPrefix(list, " as "); ok {
			stop := strings.Index(alias, ", ")
			if stop < 0 {
				stop = len(alias)
			}
			f.result = alias[:stop]
			if f.result == "" || strings.ContainsAny(f.result, " |()\"") {
				return nil, false
			}
			list = alias[stop:]
		}
		out = append(out, f)
		if list == "" {
			break
		}
		next, ok := strings.CutPrefix(list, ", ")
		if !ok {
			return nil, false
		}
		list = next
	}
	return out, len(out) > 0
}

// unwrapCountedGate is the counting gate that also counts the conversion errors.
func unwrapCountedGate(base, field, conv string) string {
	return unwrapCountedGateMode(field, conv, true, !translator.UnwrapFieldIsText(base, field))
}

// unwrapCountedGateStored and unwrapCountedGateText are the counting gate of a stored field (classified on its
// text copy) and of a field a parser left as text.
func unwrapCountedGateStored(field, conv string) string {
	return unwrapCountedGateMode(field, conv, true, true)
}
func unwrapCountedGateText(field, conv string) string {
	return unwrapCountedGateMode(field, conv, true, false)
}

// The flags of the counting gate that are not the clean value: nan and infinity.
const (
	unwrapNaNFlag      = "2"
	unwrapInfinityFlag = "3"
)

// unwrapCountedGateMode is the gate of field for conv that flags each row instead of dropping it: a value whose
// syntax converts is 0, infinity 3 (plain), nan 2 (plain), and with errors any other present value 1. The flagged
// rows pass with the value 0 (the math pipe's default), a value whose conversion overflows is flagged 1 (with
// errors) or dropped, and the value is converted as the plain gate converts it. Without errors a duration or a
// byte size keeps only the values that convert.
func unwrapCountedGateMode(field, conv string, errors, stringify bool) string {
	i := 0
	switch conv {
	case "duration":
		i = 2
	case "bytes":
		i = 4
	}
	if errors {
		i++
	}
	if stringify {
		i += 6
	}
	unwrapCountedGateOnce.Do(func() {
		for k, c := range []string{"", "", "duration", "duration", "bytes", "bytes"} {
			unwrapCountedGateTemplates[k] = buildUnwrapCountedGate(unwrapGateFieldMark, c, k%2 == 1, false)
			unwrapCountedGateTemplates[k+6] = buildUnwrapCountedGate(unwrapGateFieldMark, c, k%2 == 1, true)
		}
	})
	out := strings.ReplaceAll(unwrapCountedGateTemplates[i], strconv.Quote("<"+unwrapGateFieldMark+">"), strconv.Quote("<"+field+">"))
	return strings.ReplaceAll(out, strconv.Quote(unwrapGateFieldMark), strconv.Quote(field))
}

// The counting gates are written once per conversion and mode around a marker field, which a request's quoted field
// replaces.
const unwrapGateFieldMark = "§field§"

var (
	unwrapCountedGateOnce      sync.Once
	unwrapCountedGateTemplates [12]string
)

// buildUnwrapCountedGate writes the counting gate of unwrapCountedGateMode.
func buildUnwrapCountedGate(field, conv string, errors, stringify bool) string {
	q := strconv.Quote(field)
	// Classified on the text copy of UnwrapStringify when the field may be an integer column
	// (semantics/unwrap-stored-integer-field-gate, translate.UnwrapFieldIsText).
	s := strconv.Quote(translator.UnwrapGateClassField(field, stringify))
	type class struct{ flag, cond string }
	var classes []class
	if conv == "" {
		classes = []class{
			{"0", s + ":~" + strconv.Quote(translator.UnwrapPatternWithoutInfinity(""))},
			{unwrapInfinityFlag, s + ":~" + strconv.Quote(translator.UnwrapInfinityPattern)},
			{unwrapNaNFlag, s + ":~" + strconv.Quote(unwrapNaNPattern)},
		}
	} else {
		classes = []class{{"0", s + ":~" + strconv.Quote(translator.UnwrapPattern(conv))}}
	}
	if errors {
		classes = append(classes, class{"1", q + ":*"})
	}
	var b strings.Builder
	if stringify {
		b.WriteString(translator.UnwrapStringify(field))
	}
	var kept []string
	for i, c := range classes {
		b.WriteString(" | format if (")
		for _, prev := range classes[:i] {
			b.WriteString("-" + unwrapBadField + `:="` + prev.flag + `" `)
		}
		b.WriteString(c.cond + `) "` + c.flag + `" as ` + unwrapBadField)
		kept = append(kept, unwrapBadField+`:="`+c.flag+`"`)
	}
	b.WriteString(" | filter " + strings.Join(kept, " or "))
	inRange := translator.UnwrapInRange(conv)
	if conv == "" {
		b.WriteString(translator.UnwrapPlainConvert(field, unwrapBadField+`:="`+unwrapInfinityFlag+`"`))
		b.WriteString(` | format if (` + unwrapBadField + `:="` + unwrapInfinityFlag + `") "0" as ` + unwrapBadField)
	} else {
		_, convert := translator.UnwrapGateParts(field, conv)
		b.WriteString(convert)
	}
	switch {
	case errors:
		b.WriteString(` | format if (` + unwrapBadField + `:="0" -(` + inRange + `)) "1" as ` + unwrapBadField)
	case conv == "":
		b.WriteString(` | filter ` + unwrapBadField + `:="` + unwrapNaNFlag + `" or (` + inRange + `)`)
	default:
		b.WriteString(` | filter ` + inRange)
	}
	b.WriteString(` | math ` + translator.UnwrapValueAlias + ` default 0 as ` + translator.UnwrapValueAlias)
	return b.String()
}

// unwrapHit is a bucket of a stats answer that held a flagged row (or a raw row the conversion rejects): the query
// before the gate, the gate's field and conversion, and the bucket's time span [from, to).
type unwrapHit struct {
	rootCount         bool // first-window lookup beside the series count
	base, field, conv string
	from, to          time.Time
}

// stripUnwrapCounter takes the groups of flagged rows out of a stats answer, and the flag off every other series;
// it returns the bucket times (seconds) of the groups it took out.
func stripUnwrapCounter(body []byte) ([]byte, []float64, error) {
	return stripUnwrapFlags(body, nil)
}

// unwrapNaN is how the nan groups (flag 2) of a query's answer apply: poison when every function of the query is
// NaN over a nan value (the value is NaN where a nan group sits), counts the results that count rows (a nan row is
// a sample: its count adds up). A query that does not poison drops the nan groups.
type unwrapNaN struct {
	poison bool
	counts map[string]bool
}

// unwrapPoisonFuncs are the stats functions whose result is NaN when a value is.
var unwrapPoisonFuncs = map[string]bool{"sum": true, "avg": true, "stddev": true, "stdvar": true}

// unwrapNaNFor reads how the nan groups of the stats query apply: the stats pipes from the first one of the query
// itself (not one of a subquery, lower.SeriesFold's), up to the value of a folded read (lower.SeriesFoldField),
// whose second stats pipe passes the series that keep their hash as they are.
func unwrapNaNFor(query string) *unwrapNaN {
	n := &unwrapNaN{counts: map[string]bool{"__sample_count": true}}
	pipes, ok := unwrapSplitPipes(query[max(topLevelStatsIndex(query), 0):])
	if !ok {
		return n
	}
	poison, last := true, false
	for _, pipe := range pipes {
		if strings.HasSuffix(pipe, " as "+lower.SeriesFoldField) {
			break
		}
		if !strings.HasPrefix(pipe, "stats ") {
			continue
		}
		_, list, ok := splitStatsPipe(pipe)
		if !ok {
			return n
		}
		funcs, _ := statsFunctions(list)
		last = false
		for _, f := range funcs {
			if f.fn == "count" {
				n.counts[f.result] = true
				continue
			}
			last = true
			poison = poison && unwrapPoisonFuncs[f.fn]
		}
	}
	n.poison = poison && last
	return n
}

// unwrapPoint is one point of a series: its time and its value, as written.
type unwrapPoint struct{ ts, value json.RawMessage }

// stripUnwrapFlags takes the counting gate's flag out of a stats answer: the groups of flag 1 are dropped and their
// bucket times returned (seconds, as the answer lists them), the nan groups (flag 2) apply to the answer as nan says
// (nil: dropped), and the clean series lose the flag. An answer without a flagged group keeps its bytes, the flag
// cut out.
func stripUnwrapFlags(body []byte, nan *unwrapNaN) ([]byte, []float64, error) {
	if !unwrapFlagged(body) {
		return dropKeptFlag(body, unwrapKeptFlag), nil, nil
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil, nil, err
	}
	var data map[string]json.RawMessage
	if err := json.Unmarshal(doc["data"], &data); err != nil {
		return nil, nil, err
	}
	var kind string
	_ = json.Unmarshal(data["resultType"], &kind)
	vector := kind == "vector"
	var results []map[string]json.RawMessage
	if err := json.Unmarshal(data["result"], &results); err != nil {
		return nil, nil, err
	}
	pointsKey := "values"
	if vector {
		pointsKey = "value"
	}
	kept := make([]map[string]json.RawMessage, 0, len(results))
	var nanGroups []map[string]json.RawMessage
	var times []float64
	for _, res := range results {
		var metric map[string]string
		if err := json.Unmarshal(res["metric"], &metric); err != nil {
			return nil, nil, err
		}
		flag := metric[unwrapBadField]
		delete(metric, unwrapBadField)
		raw, err := json.Marshal(metric)
		if err != nil {
			return nil, nil, err
		}
		res["metric"] = raw
		switch flag {
		case "1":
			points, err := unwrapPointsOf(res[pointsKey], vector)
			if err != nil {
				return nil, nil, err
			}
			for _, p := range points {
				ts, err := strconv.ParseFloat(string(unwrapUnquote(p.ts)), 64)
				if err != nil {
					return nil, nil, err
				}
				times = append(times, ts)
			}
		case unwrapNaNFlag:
			nanGroups = append(nanGroups, res)
		default:
			kept = append(kept, res)
		}
	}
	if nan != nil && nan.poison {
		for _, res := range nanGroups {
			var metric map[string]string
			_ = json.Unmarshal(res["metric"], &metric)
			points, err := unwrapPointsOf(res[pointsKey], vector)
			if err != nil {
				return nil, nil, err
			}
			if err := nan.apply(&kept, metric, points, vector); err != nil {
				return nil, nil, err
			}
		}
	}
	encoded, err := json.Marshal(kept)
	if err != nil {
		return nil, nil, err
	}
	data["result"] = encoded
	if doc["data"], err = json.Marshal(data); err != nil {
		return nil, nil, err
	}
	out, err := json.Marshal(doc)
	return out, times, err
}

// unwrapKeptFlag is the flag of the clean rows, as an answer writes it.
var unwrapKeptFlag = []byte(`"` + unwrapBadField + `":"0"`)

// unwrapFlagged reports an answer holding a group of flagged rows (1) or of nan rows (2), in one scan.
func unwrapFlagged(body []byte) bool {
	prefix := []byte(`"` + unwrapBadField + `":"`)
	for i := 0; ; {
		at := bytes.Index(body[i:], prefix)
		if at < 0 {
			return false
		}
		i += at + len(prefix)
		if i < len(body) && (body[i] == '1' || body[i] == unwrapNaNFlag[0]) {
			return true
		}
	}
}

// unwrapPointsOf reads the points of a series (values) or of a vector sample (value).
func unwrapPointsOf(raw json.RawMessage, vector bool) ([]unwrapPoint, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if vector {
		var pair []json.RawMessage
		if err := json.Unmarshal(raw, &pair); err != nil || len(pair) < 2 {
			return nil, err
		}
		return []unwrapPoint{{pair[0], pair[1]}}, nil
	}
	var pairs [][]json.RawMessage
	if err := json.Unmarshal(raw, &pairs); err != nil {
		return nil, err
	}
	out := make([]unwrapPoint, 0, len(pairs))
	for _, pair := range pairs {
		if len(pair) >= 2 {
			out = append(out, unwrapPoint{pair[0], pair[1]})
		}
	}
	return out, nil
}

// dropKeptFlag cuts the clean rows' flag (kept) out of an answer, with the comma that joins it to a neighbour: every
// ",kept", then every "kept,", then every "kept". The answer is rewritten in place (it is the reader's own copy); a
// pass that finds nothing costs one scan.
func dropKeptFlag(body, kept []byte) []byte {
	var with [64]byte
	body = cutAll(body, append(append(with[:0], ','), kept...))
	if !bytes.Contains(body, kept) {
		return body
	}
	body = cutAll(body, append(append(with[:0], kept...), ','))
	return cutAll(body, kept)
}

// cutAll removes every occurrence of pat from b, in place.
func cutAll(b, pat []byte) []byte {
	at := bytes.Index(b, pat)
	if at < 0 {
		return b
	}
	w := at
	for r := at + len(pat); ; {
		next := bytes.Index(b[r:], pat)
		if next < 0 {
			w += copy(b[w:], b[r:])
			return b[:w]
		}
		w += copy(b[w:], b[r:r+next])
		r += next + len(pat)
	}
}

// unwrapSeriesKey is a series' identity: its labels, sorted, quoted.
func unwrapSeriesKey(metric map[string]string) string {
	names := make([]string, 0, len(metric))
	for name := range metric {
		names = append(names, name)
	}
	sort.Strings(names)
	var b strings.Builder
	for _, name := range names {
		b.WriteString(strconv.Quote(name) + "=" + strconv.Quote(metric[name]) + ",")
	}
	return b.String()
}

// apply adds one nan group (metric without the flag, its points) to the kept series: a count adds the group's
// count at each time, any other result is NaN there; a series the group alone holds is added.
func (n *unwrapNaN) apply(kept *[]map[string]json.RawMessage, metric map[string]string, points []unwrapPoint, vector bool) error {
	key := unwrapSeriesKey(metric)
	count := n.counts[metric["__name__"]]
	pointsKey := "values"
	if vector {
		pointsKey = "value"
	}
	value := func(old json.RawMessage, add json.RawMessage) json.RawMessage {
		if !count {
			return json.RawMessage(`"NaN"`)
		}
		return json.RawMessage(strconv.Quote(strconv.FormatFloat(unwrapCount(old)+unwrapCount(add), 'f', -1, 64)))
	}
	for _, series := range *kept {
		var m map[string]string
		if err := json.Unmarshal(series["metric"], &m); err != nil {
			return err
		}
		if unwrapSeriesKey(m) != key {
			continue
		}
		existing, err := unwrapPointsOf(series[pointsKey], vector)
		if err != nil {
			return err
		}
		for _, p := range points {
			at := -1
			for i, e := range existing {
				if bytes.Equal(unwrapUnquote(e.ts), unwrapUnquote(p.ts)) {
					at = i
					break
				}
			}
			if at >= 0 {
				existing[at].value = value(existing[at].value, p.value)
				continue
			}
			np := unwrapPoint{ts: p.ts, value: value(json.RawMessage(`"0"`), p.value)}
			existing = append(existing, np)
		}
		sort.SliceStable(existing, func(i, j int) bool {
			a, _ := strconv.ParseFloat(string(unwrapUnquote(existing[i].ts)), 64)
			b, _ := strconv.ParseFloat(string(unwrapUnquote(existing[j].ts)), 64)
			return a < b
		})
		encoded, err := encodeUnwrapPoints(existing, vector)
		if err != nil {
			return err
		}
		series[pointsKey] = encoded
		return nil
	}
	fresh := make([]unwrapPoint, len(points))
	for i, p := range points {
		fresh[i] = unwrapPoint{ts: p.ts, value: value(json.RawMessage(`"0"`), p.value)}
	}
	encoded, err := encodeUnwrapPoints(fresh, vector)
	if err != nil {
		return err
	}
	rawMetric, err := json.Marshal(metric)
	if err != nil {
		return err
	}
	*kept = append(*kept, map[string]json.RawMessage{"metric": rawMetric, pointsKey: encoded})
	return nil
}

// unwrapCount reads a count written as a JSON value: a finite number, else 0.
func unwrapCount(raw json.RawMessage) float64 {
	v, err := strconv.ParseFloat(string(unwrapUnquote(raw)), 64)
	if err != nil || !finite(v) {
		return 0
	}
	return v
}

// encodeUnwrapPoints writes points as a series' values, or a vector sample's value.
func encodeUnwrapPoints(points []unwrapPoint, vector bool) (json.RawMessage, error) {
	pairs := make([][]json.RawMessage, len(points))
	for i, p := range points {
		pairs[i] = []json.RawMessage{p.ts, p.value}
	}
	if vector {
		if len(pairs) == 0 {
			return json.RawMessage("[]"), nil
		}
		return json.Marshal(pairs[0])
	}
	return json.Marshal(pairs)
}

// unwrapUnquote is a JSON value as text: a string unquoted, null empty, anything else as written.
func unwrapUnquote(raw json.RawMessage) json.RawMessage {
	s := bytes.TrimSpace(raw)
	if bytes.Equal(s, []byte("null")) {
		return nil
	}
	if len(s) >= 2 && s[0] == '"' {
		var out string
		if err := json.Unmarshal(s, &out); err == nil {
			return json.RawMessage(out)
		}
	}
	return s
}

// parseVLStepParam reads a stats_query_range step: seconds as a number, or a Go duration; 0 when it is neither or
// not positive.
func parseVLStepParam(raw string) time.Duration {
	if v, err := strconv.ParseFloat(raw, 64); err == nil {
		if v > 0 {
			return time.Duration(v * float64(time.Second))
		}
		return 0
	}
	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return d
	}
	return 0
}

// unwrapCheckKey carries a request's unwrap conversion check in its context.
type unwrapCheckKey struct{}

// unwrapCheck is a request's unwrap conversion check: its probes, the bounds Loki evaluates, the hits its
// VictoriaLogs reads met, and the writer that holds the answer until the check decides.
type unwrapCheck struct {
	legacyTranslation bool

	probes       []unwrapErrorProbe
	vlName       func(string) string
	instant      bool
	start, end   time.Time
	step         time.Duration
	mu           sync.Mutex
	hits         []unwrapHit
	rawHits      int
	writer       *unwrapLookupWriter
	heavy        *unwrapHit
	first        *unwrapFirstWindow
	cancel       context.CancelFunc
	firstMinSpan time.Duration
	firstOnce    sync.Once
	// confirmed counts the hits already looked up and lookups the lookups made: a request whose inner evaluations
	// record their status before its last read decides again on the hits that came later, within one budget.
	confirmed, lookups int
	looked             map[unwrapHit]bool
	// query is the request's query as it arrived, the key of the recent errors.
	query string
	// readFrom is the earliest start of the request's counting stats_query_range reads, zero when none ran: a read
	// that starts after the first evaluation window's start (a shifted read of a range longer than the step) counts
	// no line of that window's early part.
	readFrom time.Time

	// jsonCheck is the request's JSON parser error detection, nil when the query has nothing to check
	// (json_parser_error_check.go). It is attached after the conversion check started its first-slice probe
	// (startNumericFirstSlice), whose calls read it concurrently, so it is read through jsonErr.
	jsonCheck atomic.Pointer[jsonErrorCheck]
	// numericFailure holds an unconfirmed numeric error flag. Such an answer
	// must fail closed rather than cache a success with a flagged group missing.
	numericFailure error
	numericBases   map[string][]unwrapErrorProbe
	// slice is the first-slice probe of a numeric filter's conversion errors (numeric_first_slice.go), nil when
	// none runs; sliceCancel stops it once the answer is decided without it.
	slice       *unwrapFirstWindow
	sliceCancel context.CancelFunc
	// phased is the window phase base the request derived from a base with a projection tree, and phasedRead the
	// stats read over it admitted with phasedCounting, its projected counting read (numeric_unpack_projection.go).
	phased         phasedBase
	phasedRead     string
	phasedCounting projectedCounting
}

// unwrapFirstWindow is the lookup of the first evaluation window: done closes when it answered, err is Loki's
// error found there, nil when none.
type unwrapFirstWindow struct {
	done chan struct{}
	err  *orderedJSONPipelineError
}

// jsonErr is the request's JSON parser error detection, nil when the query has nothing to check.
func (c *unwrapCheck) jsonErr() *jsonErrorCheck {
	return c.jsonCheck.Load()
}

// unwrapCheckFrom returns the request's check, nil when the request has none.
func unwrapCheckFrom(ctx context.Context) *unwrapCheck {
	if ctx == nil {
		return nil
	}
	c, _ := ctx.Value(unwrapCheckKey{}).(*unwrapCheck)
	return c
}

// accepts reports whether a probe of the check unwraps field (a VictoriaLogs name) with conv.
func (c *unwrapCheck) accepts(field, conv string) bool {
	return len(c.probesFor(field, conv)) > 0
}

// probesFor returns the probes that unwrap field (a VictoriaLogs name) with conv.
func (c *unwrapCheck) probesFor(field, conv string) []unwrapErrorProbe {
	if c == nil {
		return nil
	}
	var out []unwrapErrorProbe
	for _, probe := range c.probes {
		if probe.conv == conv && slices.Contains(c.fieldNames(probe), field) {
			out = append(out, probe)
		}
	}
	return out
}

// addHit remembers a hit.
func (c *unwrapCheck) addHit(h unwrapHit) {
	c.mu.Lock()
	c.hits = append(c.hits, h)
	c.mu.Unlock()
}

// countingStatsQuery rewrites a stats request of the check's request into its counting form; strip reads the
// answer (the flags out, the hits remembered). ok is false when the request is not rewritten. projection is the
// outcome of a numeric filter's range read (stats_unpack_projection), "" for any other read.
func (c *unwrapCheck) countingStatsQuery(path string, params url.Values) (_ url.Values, _ func([]byte) ([]byte, error), projection string, _ bool) {
	if c == nil || (path != "/select/logsql/stats_query_range" && path != "/select/logsql/stats_query") {
		return params, nil, "", false
	}
	query := params.Get("query")
	var nan *unwrapNaN
	rewritten, base, field, conv, errors, ok := unwrapCountingRewrite(query, func(field, conv string) (bool, bool) {
		errors := c.accepts(field, conv)
		return errors, errors || conv == ""
	})
	if ok && errors && c.legacyTranslation && conv == "" {
		rewritten, base = c.legacyNumericSumGate(rewritten, base, field)
	}
	if !ok && c.accepts(errorLabel, numericFilterConversion) {
		field, conv, errors = errorLabel, numericFilterConversion, true
		// The range read unpacks only the fields it reads when a route admitted its text (numeric_unpack_projection.go).
		// The lookup of the rows it flags reads the same projected base: the whole unpack would read a json or logfmt
		// _time key as the row's time and miss the row the read flagged at its stored time.
		if e, hit := c.projectedCountingOf(query); hit && path == "/select/logsql/stats_query_range" {
			rewritten, base, ok, projection, nan = e.text, e.text[:e.base], true, projectionProjected, e.nan
		} else if rewritten, base, ok = numericFilterCountingQuery(query); ok && path == "/select/logsql/stats_query_range" {
			projection = projectionWhole
		}
	}
	if !ok {
		return params, nil, "", false
	}
	out := make(url.Values, len(params))
	for k, v := range params {
		out[k] = v
	}
	out.Set("query", rewritten)
	if nan == nil {
		nan = unwrapNaNFor(rewritten)
	}
	span := unwrapVLSpan(params)
	heavy := errors && c.firstMinSpan > 0 && isHeavyBackendRequest(path, params, c.firstMinSpan)
	if errors && path == "/select/logsql/stats_query_range" {
		c.noteReadFrom(unwrapParamTime(params.Get("start")))
	}
	strip := func(body []byte) ([]byte, error) {
		stripped, times, err := stripUnwrapFlags(body, nan)
		if err != nil {
			return nil, err
		}
		if errors {
			for _, ts := range times {
				from := time.Unix(0, int64(ts*float64(time.Second)))
				h := unwrapHit{base: base, field: field, conv: conv, from: from, to: from.Add(span)}
				if path == "/select/logsql/stats_query" {
					h.from, h.to = unwrapParamTime(params.Get("start")), unwrapParamTime(params.Get("end"))
				}
				c.addHit(h)
				if heavy {
					c.mu.Lock()
					if c.heavy == nil {
						hh := h
						c.heavy = &hh
					}
					c.mu.Unlock()
				}
			}
		}
		return stripped, nil
	}
	return out, strip, projection, true
}

// noteReadFrom remembers the start of a counting read, keeping the earliest.
func (c *unwrapCheck) noteReadFrom(from time.Time) {
	if from.IsZero() {
		return
	}
	c.mu.Lock()
	if c.readFrom.IsZero() || from.Before(c.readFrom) {
		c.readFrom = from
	}
	c.mu.Unlock()
}

// missesFirstWindow reports a range request whose counting reads started after the start of the first evaluation
// window of a probe of h: lines of that window before the read's start were never counted, and every one of them
// belongs to the first evaluation time (they are older than the read, which starts at or before it), so Loki's first
// failing step may be there with no hit to show it.
func (c *unwrapCheck) missesFirstWindow(h unwrapHit, readFrom time.Time) bool {
	if c.instant || c.step <= 0 || readFrom.IsZero() {
		return false
	}
	probes := c.probesFor(h.field, h.conv)
	if h.conv == numericFilterConversion {
		probes = c.numericProbesFor(h.base)
	}
	for _, probe := range probes {
		if from, _, _ := c.windows(probe); readFrom.After(from) {
			return true
		}
	}
	return false
}

// unwrapParamTime reads a VictoriaLogs time parameter (RFC 3339 or Unix time); zero when it is neither.
func unwrapParamTime(raw string) time.Time {
	if ns, ok := parseFlexibleUnixNanos(raw); ok {
		return time.Unix(0, ns)
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t
	}
	return time.Time{}
}

// rawRowRejected reports a raw row (of the query base, at ts) whose unwrapped value is present and the conversion
// rejects inside a window of the probe; value reads a field of the row.
func (c *unwrapCheck) rawRowRejected(base string, ts int64, value func(field string) string) {
	if c == nil {
		return
	}
	for _, probe := range c.probes {
		for _, field := range c.fieldNames(probe) {
			v := value(field)
			if v == "" {
				continue
			}
			if _, err := convertUnwrap(v, probe.conv); err == nil {
				break
			}
			// A row no window of the probe holds (a range shorter than the step leaves lines between the windows)
			// fails no sample in Loki: it is not a hit, so it spends none of the lookups the hits in a window need.
			if _, _, last := c.windows(probe); !c.visible(ts, probe, last) {
				break
			}
			// A raw row's hit is its own time: the lookup reads that instant (and a nanosecond on either side).
			c.mu.Lock()
			if c.rawHits < unwrapMaxRawHits {
				c.rawHits++
				at := time.Unix(0, ts)
				c.hits = append(c.hits, unwrapHit{base: base, field: field, conv: probe.conv, from: at, to: at.Add(1)})
			}
			c.mu.Unlock()
			return
		}
	}
}

// fieldNames are the VictoriaLogs names of the probe's label.
func (c *unwrapCheck) fieldNames(probe unwrapErrorProbe) []string {
	name := probe.label
	if c != nil && c.vlName != nil {
		if v := c.vlName(name); v != "" && v != name {
			return []string{v, name}
		}
	}
	return []string{name}
}

// Bounds of the check: the raw rows reported, and the lookups after the read.
const (
	unwrapMaxRawHits = 64
	unwrapMaxLookups = 4
)

// unwrapVLSpan is the span of a stats request's bucket: the step of stats_query_range, the whole range of
// stats_query.
func unwrapVLSpan(params url.Values) time.Duration {
	if step := parseVLStepParam(params.Get("step")); step > 0 {
		return step
	}
	from, to := unwrapParamTime(params.Get("start")), unwrapParamTime(params.Get("end"))
	if !from.IsZero() && !to.IsZero() && to.After(from) {
		return to.Sub(from)
	}
	return time.Nanosecond
}

// startFirstWindow starts the lookup of the first evaluation window for the hit's field and conversion, once per
// request; early runs it while the metric's read is still on its way, and cancels that read when it finds the
// error.
func (c *unwrapCheck) startFirstWindow(h unwrapHit, early bool) *unwrapFirstWindow {
	c.firstOnce.Do(func() {
		fw := &unwrapFirstWindow{done: make(chan struct{})}
		c.mu.Lock()
		c.first = fw
		c.mu.Unlock()
		writer := c.writer
		go func() {
			if writer != nil {
				probes := c.probesFor(h.field, h.conv)
				if h.conv == numericFilterConversion {
					probes = c.numericProbesFor(h.base)
				}
				for _, probe := range probes {
					from, _, _ := c.windows(probe)
					firstEnd := c.start.Add(-probe.offset)
					if err := c.lookupHit(writer.ctx, writer.p, probe, h, from, firstEnd); err != nil {
						fw.err = err
						break
					}
				}
			}
			close(fw.done)
			if fw.err != nil && early && c.cancel != nil {
				// Loki stops at the first rejected value: the metric's read is not needed any more.
				c.cancel()
			}
		}()
	})
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.first
}

// recentKey names the request's query, tenant and probed field: a recent conversion error of the same key starts
// the next heavy read's first-window lookup early.
func (c *unwrapCheck) recentKey(ctx context.Context, p *Proxy, h unwrapHit) string {
	return p.contextScopeFingerprint(ctx) + "\x00" + c.query + "\x00" + h.field + "\x00" + h.conv
}

// How long, and how many, recent conversion errors are remembered.
const (
	unwrapRecentTTL = 10 * time.Minute
	unwrapRecentMax = 1024
)

// unwrapRecent is a bounded set of keys with the time each was marked. A Proxy holds its own (the queries that met a
// conversion error lately, per tenant); the zero value is ready to use.
type unwrapRecent struct {
	mu sync.Mutex
	at map[string]time.Time
}

// seen reports a key marked within unwrapRecentTTL.
func (r *unwrapRecent) seen(key string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	t, ok := r.at[key]
	if ok && time.Since(t) > unwrapRecentTTL {
		delete(r.at, key)
		return false
	}
	return ok
}

// mark remembers a key, dropping expired keys (and, when still full, the oldest) to stay bounded.
func (r *unwrapRecent) mark(key string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.at == nil {
		r.at = map[string]time.Time{}
	}
	now := time.Now()
	if _, ok := r.at[key]; !ok && len(r.at) >= unwrapRecentMax {
		oldest, oldestAt := "", now
		for k, t := range r.at {
			if now.Sub(t) > unwrapRecentTTL {
				delete(r.at, k)
				continue
			}
			if t.Before(oldestAt) {
				oldest, oldestAt = k, t
			}
		}
		if len(r.at) >= unwrapRecentMax {
			delete(r.at, oldest)
		}
	}
	r.at[key] = now
}

// confirmUnwrap decides the check: Loki's error when a line of the read's hits fails Loki's conversion, nil
// otherwise (the JSON parser error is decided after it, jsonErrorCheck.confirm).
func (c *unwrapCheck) confirmUnwrap(ctx context.Context, p *Proxy) *orderedJSONPipelineError {
	if c == nil || len(c.probes) == 0 {
		return nil
	}
	if err := c.sliceError(); err != nil {
		return err
	}
	c.mu.Lock()
	fw := c.first
	heavy := c.heavy
	hits := append([]unwrapHit(nil), c.hits[c.confirmed:]...)
	c.confirmed = len(c.hits)
	readFrom := c.readFrom
	c.mu.Unlock()
	if fw == nil && heavy != nil {
		fw = c.startFirstWindow(*heavy, false)
	}
	if fw == nil && len(hits) > 0 {
		earliest := slices.MinFunc(hits, func(a, b unwrapHit) int { return a.from.Compare(b.from) })
		if c.missesFirstWindow(earliest, readFrom) {
			// The read met a rejected value, so the answer fails: the first window, which the read did not count
			// from its start, is looked up first, as for a heavy read.
			fw = c.startFirstWindow(earliest, false)
		}
	}
	if fw != nil {
		// The lookup reads with the request's context and ends with it.
		<-fw.done
		if fw.err != nil {
			return fw.err
		}
	}
	if len(hits) == 0 {
		return nil
	}
	return c.confirmHits(ctx, p, hits)
}

// confirmHits looks the hits up, earliest first, at most unwrapMaxLookups of them; the first line that fails
// Loki's conversion decides.
func (c *unwrapCheck) confirmHits(ctx context.Context, p *Proxy, hits []unwrapHit) *orderedJSONPipelineError {
	sort.SliceStable(hits, func(i, j int) bool { return hits[i].from.Before(hits[j].from) })
	for _, h := range hits {
		if c.looked[h] {
			continue // the same rows read by an earlier operand, or twice by one
		}
		if c.looked == nil {
			c.looked = map[unwrapHit]bool{}
		}
		c.looked[h] = true
		looked := map[[2]time.Duration]bool{}
		probes := c.probesFor(h.field, h.conv)
		if h.conv == numericFilterConversion {
			probes = c.numericProbesFor(h.base)
		}
		for _, probe := range probes {
			if looked[[2]time.Duration{probe.window, probe.offset}] {
				continue // an identical aggregation (both operands of a binary operation) reads the same rows
			}
			looked[[2]time.Duration{probe.window, probe.offset}] = true
			if c.lookups >= unwrapMaxLookups {
				if probe.numeric {
					c.failNumericProof(io.ErrUnexpectedEOF)
				}
				return nil
			}
			from, to, _ := c.windows(probe)
			span := h.to.Sub(h.from)
			lo, hi := h.from.Add(-span), h.to.Add(span)
			if lo.Before(from) {
				lo = from
			}
			if hi.After(to) {
				hi = to
			}
			if hi.Before(lo) {
				continue
			}
			c.lookups++
			if err := c.lookupHit(ctx, p, probe, h, lo, hi); err != nil {
				return err
			}
		}
	}
	return nil
}

// lookupHit reads the flagged rows of the hit's query between from and to (inclusive) and returns Loki's error
// for the first row Loki fails on.
func (c *unwrapCheck) lookupHit(ctx context.Context, p *Proxy, probe unwrapErrorProbe, h unwrapHit, from, to time.Time) *orderedJSONPipelineError {
	// The rows are read again as stored by their _stream_id: a base that ends with the series identity the plan
	// writes ahead of the gate (a window evaluator's read) is read without it (lower.UnwrapLookupBase).
	base := h.base
	if c.query != "" {
		base = lower.UnwrapLookupBase(resolvedPlan(dynamicQuery(c.query)), base)
	}
	query := unwrapLookupQuery(unwrapLookupRead(base), h.field, h.conv)
	started := time.Now()
	observe := func(outcome string) {
		if probe.numeric {
			p.observeInternalOperation(ctx, numericCheckOperation, outcome, time.Since(started))
		}
	}
	if probe.numeric {
		query = unwrapLookupRead(h.base) + " " + numericErrorLookupPipe
		if !c.instant && c.step > probe.window {
			query = withWindowPhaseFilter(ctx, query, c.start.Add(-probe.offset), c.step, probe.window)
		}
	}
	rows, err := p.unwrapLookupRows(ctx, query+" | limit 3", from, to)
	if err != nil {
		if probe.numeric {
			c.failNumericProof(err)
			observe(numericCheckUnconfirmed)
		}
		return nil
	}
	_, _, last := c.windows(probe)
	var visible []map[string]string
	for _, row := range rows {
		ts, err := time.Parse(time.RFC3339Nano, row["_time"])
		if err != nil || !c.visible(ts.UnixNano(), probe, last) {
			continue
		}
		visible = append(visible, row)
	}
	if own, narrowed := c.hitStepRows(probe, h, from, to, visible); narrowed {
		if len(own) == 0 && len(visible) > 0 {
			// The widened read returned rows of later steps only: the hit's own bucket is read alone.
			return c.lookupHit(ctx, p, probe, h, h.from, h.to.Add(-1))
		}
		visible = own
	}
	if len(visible) == 0 {
		if probe.numeric {
			c.failNumericProof(io.ErrUnexpectedEOF)
			observe(numericCheckUnconfirmed)
		}
		return nil
	}
	// A ranked or relabelled sum can read several windows in one lookup. VictoriaLogs
	// can return the later hit first; Loki evaluates the earlier window first.
	c.orderListedSumHits(probe, visible)
	var (
		stored   []map[string]string
		storeErr error
	)
	if probe.numeric {
		// The numeric check reads the marked rows' stored rows in one read.
		stored, storeErr = p.unwrapStoredRows(ctx, visible)
	} else if h.rootCount {
		// Read each candidate on demand. The first confirmed failure
		// decides the window without fetching later stored rows.
		stored = visible
	} else {
		stored = make([]map[string]string, len(visible))
		var wg sync.WaitGroup
		for i, row := range visible {
			wg.Add(1)
			go func() {
				defer wg.Done()
				stored[i], _ = p.unwrapStoredRow(ctx, probe, row)
			}()
		}
		wg.Wait()
	}
	clean := 0
	for _, row := range stored {
		if h.rootCount && !probe.numeric {
			row, _ = p.unwrapStoredRow(ctx, probe, row)
		}
		if row == nil {
			continue
		}
		err, replayed := p.unwrapRowReplay(ctx, probe, row)
		if err != nil {
			observe(numericCheckError)
			return c.firstRejection(ctx, p, probe, row, err)
		}
		if replayed {
			clean++
		}
	}
	if probe.numeric {
		if storeErr != nil {
			c.failNumericProof(storeErr)
			observe(numericCheckUnconfirmed)
			return nil
		}
		if clean == len(visible) {
			// Every row VictoriaLogs marked is one Loki's pipeline, replayed on the stored row, reads without an
			// error (a value Go's conversion accepts): Loki fails on none of them, so the answer stands.
			observe(numericCheckConverted)
			return nil
		}
		c.failNumericProof(io.ErrUnexpectedEOF)
		observe(numericCheckUnconfirmed)
	}
	return nil
}

// orderListedSumHits puts the rows of a ranked or relabelled sum's lookup in time order: one lookup can read several
// windows, VictoriaLogs can return the later hit first and Loki evaluates the earlier window first.
func (c *unwrapCheck) orderListedSumHits(probe unwrapErrorProbe, visible []map[string]string) {
	if !probe.listedSum || c.instant || len(visible) < 2 {
		return
	}
	sort.SliceStable(visible, func(i, j int) bool {
		a, _ := time.Parse(time.RFC3339Nano, visible[i]["_time"])
		b, _ := time.Parse(time.RFC3339Nano, visible[j]["_time"])
		return a.Before(b)
	})
}

// firstRejection is the error of the earliest rejected line: an earlier line the JSON check fails on decides, as it
// does in Loki, over the one the lookup found.
func (c *unwrapCheck) firstRejection(ctx context.Context, p *Proxy, probe unwrapErrorProbe, row map[string]string, found *orderedJSONPipelineError) *orderedJSONPipelineError {
	if earlier := c.earlierJSONError(ctx, p, probe, row["_time"]); earlier != nil {
		return earlier
	}
	return found
}

// hitStepRows keeps the rows of a hit's lookup whose first evaluation time is at most the hit's own (the evaluation
// time its bucket's middle belongs to), earliest first: Loki fails at the first evaluation time holding a rejected
// value, and a lookup widened around the hit can return rows of a later one first. narrowed is false where the rule
// does not apply (an instant request, a numeric check, the hit's own bucket read alone, the first evaluation window's
// own lookup beside a series count, which holds no bucket and reads rows of the first evaluation time only).
func (c *unwrapCheck) hitStepRows(probe unwrapErrorProbe, h unwrapHit, from, to time.Time, rows []map[string]string) (own []map[string]string, narrowed bool) {
	if c.instant || c.step <= 0 || probe.numeric || h.rootCount || !from.Before(h.from) && !to.After(h.to.Add(-1)) {
		return rows, false
	}
	limit := c.firstStepAt(h.from.Add(h.to.Sub(h.from)/2), probe)
	type timed struct {
		at  int64
		row map[string]string
	}
	var kept []timed
	for _, row := range rows {
		ts, err := time.Parse(time.RFC3339Nano, row["_time"])
		if err != nil {
			continue
		}
		if at := c.firstStepAt(ts, probe); at <= limit {
			kept = append(kept, timed{at, row})
		}
	}
	slices.SortStableFunc(kept, func(a, b timed) int { return cmp.Compare(a.at, b.at) })
	for _, k := range kept {
		own = append(own, k.row)
	}
	return own, true
}

// firstStepAt is the first evaluation time (Unix nanoseconds) whose window holds a line at ts (stored time).
func (c *unwrapCheck) firstStepAt(ts time.Time, probe unwrapErrorProbe) int64 {
	at := ts.UnixNano() + int64(probe.offset)
	start, step := c.start.UnixNano(), int64(c.step)
	if at <= start {
		return start
	}
	return start + (at-start+step-1)/step*step
}

// windows are the bounds of the lines Loki reads for probe, in the stored time (the offset applied): from is
// exclusive, to inclusive; last is the last evaluation time.
func (c *unwrapCheck) windows(probe unwrapErrorProbe) (from, to, last time.Time) {
	last = c.end
	if !c.instant && c.step > 0 && c.end.After(c.start) {
		last = c.start.Add(c.end.Sub(c.start) / c.step * c.step)
	}
	if c.instant {
		last = c.start
	}
	from = c.start.Add(-probe.offset - probe.window).Add(1)
	to = last.Add(-probe.offset)
	return from, to, last
}

// visible reports whether a line at ts (stored time) is inside a window (t-range, t] of an evaluation time t.
func (c *unwrapCheck) visible(ts int64, probe unwrapErrorProbe, last time.Time) bool {
	ts += int64(probe.offset)
	window := int64(probe.window)
	start := c.start.UnixNano()
	if c.instant || c.step <= 0 {
		return ts > start-window && ts <= start
	}
	if ts > last.UnixNano() || ts <= start-window {
		return false
	}
	step := int64(c.step)
	// The first evaluation time at or after ts.
	k := (ts - start + step - 1) / step
	if ts <= start {
		k = 0
	}
	t := start + k*step
	return t <= last.UnixNano() && ts > t-window
}

// unwrapLookupRows reads the rows of query between from and to (both inclusive: VictoriaLogs' end is exclusive),
// each as its fields' text.
func (p *Proxy) unwrapLookupRows(ctx context.Context, query string, from, to time.Time) ([]map[string]string, error) {
	params := url.Values{
		"query": {query},
		"start": {from.UTC().Format(time.RFC3339Nano)},
		"end":   {to.Add(1).UTC().Format(time.RFC3339Nano)},
	}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= 400 {
		return nil, &upstreamStatusError{status: resp.StatusCode}
	}
	var rows []map[string]string
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 64<<10), 4<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		row := map[string]string{}
		if err := jsonparser.ObjectEach(line, func(key, value []byte, kind jsonparser.ValueType, _ int) error {
			row[string(key)] = orderedJSONScalarText(value, kind)
			return nil
		}); err != nil {
			continue
		}
		rows = append(rows, row)
	}
	return rows, sc.Err()
}

// orderedJSONScalarText is a JSON value's text: a string unescaped, anything else as written.
func orderedJSONScalarText(value []byte, kind jsonparser.ValueType) string {
	if kind == jsonparser.String {
		if s, err := jsonparser.ParseString(value); err == nil {
			return s
		}
	}
	return string(value)
}

// unwrapLookupRead is base as the conversion check reads its flagged rows: a keep stage's fields pipe keeps
// _stream_id too, so each row can be read again as stored (unwrapStoredRow, unwrapStoredRows). Without it a keep
// before the unwrap left the rows without their id, no row was replayed and Loki's error was lost. Every other
// read is base as it is.
func unwrapLookupRead(base string) string {
	if out, ok := logsql.FieldsKeepStreamID(base); ok {
		return out
	}
	return base
}

// unwrapFormattedField carries the lookup's line (after the query's line_format stages) with the stored row.
const unwrapFormattedField = "__lvp_formatted"

// unwrapStoredRow reads a looked-up row again as it is stored (by its stream, time and line), without the fields
// the query's parsers wrote over it.
func (p *Proxy) unwrapStoredRow(ctx context.Context, probe unwrapErrorProbe, row map[string]string) (map[string]string, error) {
	id, msg := row["_stream_id"], row["_msg"]
	ts, err := time.Parse(time.RFC3339Nano, row["_time"])
	if id == "" || err != nil {
		return nil, err
	}
	rows, err := p.unwrapLookupRows(ctx, "_stream_id:"+strconv.Quote(id)+" _msg:="+strconv.Quote(msg)+" | limit "+strconv.Itoa(unwrapMaxRawHits), ts, ts)
	if err != nil || len(rows) == 0 {
		return nil, err
	}
	// The row of the same time and line; VictoriaLogs' filter already holds the line, the time picks among equal
	// lines of the stream.
	stored := rows[0]
	for i := len(rows) - 1; i >= 0; i-- {
		if rows[i]["_msg"] == msg && (rows[i]["_time"] == row["_time"] || stored["_msg"] != msg) {
			stored = rows[i]
		}
	}
	// The lookup's line is the one the query's line_format stages wrote.
	stored[unwrapFormattedField] = msg
	return stored, nil
}

// unwrapStoredRows reads the looked-up rows again as they are stored (each by its stream, time and line), without
// the fields the query's parsers wrote over them, in one read: stored[i] is rows[i]'s stored row, nil for a row
// without a stream or a time, or one the read did not return.
func (p *Proxy) unwrapStoredRows(ctx context.Context, rows []map[string]string) ([]map[string]string, error) {
	stored := make([]map[string]string, len(rows))
	var (
		terms    logsql.AnyOf
		from, to time.Time
	)
	for _, row := range rows {
		ts, err := time.Parse(time.RFC3339Nano, row["_time"])
		if row["_stream_id"] == "" || err != nil {
			continue
		}
		terms = append(terms, logsql.Group{Expr: logsql.AllOf{
			logsql.FieldFilter{Field: "_stream_id", Op: logsql.FieldOpPhrase, Value: row["_stream_id"]},
			logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpExact, Value: row["_msg"]},
		}})
		if from.IsZero() || ts.Before(from) {
			from = ts
		}
		if ts.After(to) {
			to = ts
		}
	}
	if len(terms) == 0 {
		return stored, nil
	}
	read, err := p.unwrapLookupRows(ctx, logsql.Query{Filter: terms, Pipes: []logsql.Pipe{logsql.PipeLimit{N: unwrapMaxRawHits * len(terms)}}}.String(), from, to)
	if err != nil {
		return stored, err
	}
	for i, row := range rows {
		id, msg := row["_stream_id"], row["_msg"]
		// The row of the same stream, time and line; VictoriaLogs' filter already holds the line, the time picks
		// among equal lines of the stream.
		for _, r := range read {
			if r["_stream_id"] != id || r["_msg"] != msg {
				continue
			}
			if stored[i] == nil || r["_time"] == row["_time"] {
				stored[i] = cloneStringMap(r)
			}
		}
		if stored[i] != nil {
			// The lookup's line is the one the query's line_format stages wrote.
			stored[i][unwrapFormattedField] = msg
		}
	}
	return stored, nil
}

// unwrapRowReplay is Loki's error for a stored row, nil when Loki does not fail on it. The row's labels are the
// ones the proxy answers for the stream (service_name and the level as every route derives them) and the row's
// stored fields as structured metadata.
// replayed reports whether the check reproduced the row's pipeline: a nil error of a replayed row is a row Loki reads
// without one.
func (p *Proxy) unwrapRowReplay(ctx context.Context, probe unwrapErrorProbe, row map[string]string) (*orderedJSONPipelineError, bool) {
	stored := cloneStringMap(row)
	delete(stored, unwrapFormattedField)
	dropIngestUnpackedFields(stored)
	desc := p.logQueryStreamDescriptor(p.labelsFor(ctx), row["_stream"], row["level"], map[string]map[string]string{}, map[string]cachedLogQueryStreamDescriptor{})
	base, err := p.orderedJSONBaseLabels(stored, desc, map[string][]metadataFieldExposure{})
	if err != nil {
		return nil, false
	}
	// A conversion error names the ingest level even when the outer
	// aggregation omits it. Keep a stored level and derive only a missing one.
	if probe.numeric || base[detectedLevelLabel] == "" {
		levels := p.newLogRowLevels()
		stream := levels.stream([]byte(row["_stream"]))
		name := detectedLevelName(stream.labels)
		if base[name] == "" {
			base[name] = levels.stringRow(stored, stream).String()
		}
	}
	formatted := row[unwrapFormattedField]
	if formatted == "" {
		formatted = row["_msg"]
	}
	return unwrapLokiReplay(probe, base, row["_msg"], formatted)
}

// dropIngestUnpackedFields drops the fields VictoriaLogs unpacked from a JSON line at ingest (each top-level scalar
// of the line, stored under its key with its value): they are the line's, not structured metadata.
func dropIngestUnpackedFields(stored map[string]string) {
	line := stored["_msg"]
	if len(line) < 2 || line[0] != '{' {
		return
	}
	_ = jsonparser.ObjectEach([]byte(line), func(key, value []byte, kind jsonparser.ValueType, _ int) error {
		name := string(key)
		if strings.HasPrefix(name, "_") {
			return nil
		}
		if v, ok := stored[name]; ok && kind != jsonparser.Object && kind != jsonparser.Array && v == orderedJSONScalarText(value, kind) {
			delete(stored, name)
		}
		return nil
	})
}

// unwrapLokiError is Loki's pipeline error for the line (with the stored labels base) under probe, nil when Loki
// makes a sample of it, makes none, or the pipeline is not one the check reproduces.
func unwrapLokiError(probe unwrapErrorProbe, base map[string]string, line, formatted string) *orderedJSONPipelineError {
	err, _ := unwrapLokiReplay(probe, base, line, formatted)
	return err
}

// unwrapLokiReplay is unwrapLokiError and, for a numeric label filter's probe, whether the check reproduced the
// line's pipeline: a nil error of a reproduced line is a line Loki reads without one.
func unwrapLokiReplay(probe unwrapErrorProbe, base map[string]string, line, formatted string) (*orderedJSONPipelineError, bool) {
	labels, parsed, ok := unwrapLokiLabels(probe, base, line, formatted)
	if !ok {
		return nil, false
	}
	if labels == nil {
		return nil, probe.numeric
	}
	if probe.numeric {
		if labels[errorLabel] != "" && labels["__preserve_error__"] != "true" {
			return lokiPipelineErrorLabels(labels, true), true
		}
		return nil, true
	}
	return unwrapSampleError(probe, labels, parsed), false
}

// unwrapSampleError is unwrapLokiError of an unwrap probe's line after its stages (labels, the parsers' names parsed).
func unwrapSampleError(probe unwrapErrorProbe, labels map[string]string, parsed map[string]bool) *orderedJSONPipelineError {
	if labels["__preserve_error__"] != "" {
		return nil
	}
	value := labels[probe.label]
	if value == "" {
		return nil
	}
	_, err := convertUnwrap(value, probe.conv)
	if err == nil {
		return nil
	}
	out := make(map[string]string, len(labels))
	for name, v := range labels {
		if parsed[name] && probe.hints != nil && !probe.hints[name] {
			continue
		}
		out[name] = v
	}
	out[errorLabel] = "SampleExtractionErr"
	out[errorDetailsLabel] = ""
	for _, st := range probe.post {
		lf, _ := st.(*logqlpkg.LabelFilterStage)
		if keep, known := unwrapLabelFilterKeeps(lf, out); !known || !keep {
			return nil
		}
	}
	out[errorDetailsLabel] = err.Error()
	return lokiPipelineError(out)
}

// unwrapLokiLabels runs the probe's stages before the unwrap over the line, as Loki does, from the stored labels
// base: the labels, the names the parsers extracted, and ok false when a stage is not one the check reproduces.
// formatted is the line after the query's line_format stages (VictoriaLogs' answer to the lookup), which the
// parsers after a line_format read. labels is nil when a filter drops the line.
func unwrapLokiLabels(probe unwrapErrorProbe, base map[string]string, line, formatted string) (map[string]string, map[string]bool, bool) {
	labels := cloneStringMap(base)
	parsed := map[string]bool{}
	preserve := probe.hints[errorLabel]
	includeSourceErrors := probe.numeric || numericEqualityPipeline(probe.pipeline)
	generatedError := ""
	text := line
	for _, st := range probe.pipeline {
		switch s := st.(type) {
		case *logqlpkg.ParserStage:
			if probe.listedSum {
				// A stored label may change the name of the rejected field.
				for _, field := range s.Fields {
					if _, exists := labels[field.Name]; exists {
						return nil, nil, false
					}
				}
			}
			var generated *string
			if includeSourceErrors {
				generated = &generatedError
			}
			if !unwrapParseLine(s, text, labels, parsed, preserve, includeSourceErrors, generated) {
				return nil, nil, false
			}
			if probe.numeric && probe.hints != nil {
				unwrapDropUnhinted(probe.hints, labels, parsed, generatedError != "")
			}
		case *logqlpkg.LineFormatStage:
			text = formatted
		case *logqlpkg.LabelFormatStage:
			if !unwrapLabelFormat(s, probe, text, labels, parsed) {
				return nil, nil, false
			}
		case *logqlpkg.LabelFilterStage:
			filterLabels := labels
			if includeSourceErrors && s.Expr != nil && s.Expr.IsLeaf() && s.Expr.Name == errorLabel {
				filterLabels = cloneStringMap(labels)
				filterLabels[errorLabel] = generatedError
			}
			keep, known, conversionErr := unwrapLabelFilterResult(s, filterLabels)
			if conversionErr != nil {
				generatedError = "LabelFilterErr"
				labels[errorLabel] = "LabelFilterErr"
				labels[errorDetailsLabel] = conversionErr.Error()
			}
			if !known {
				return nil, nil, false
			}
			if !keep {
				return nil, parsed, true
			}
		case *logqlpkg.LineFilterStage:
			// VictoriaLogs ran the line filters on the line the lookup read.
		case *logqlpkg.DropStage, *logqlpkg.KeepStage:
			compiled, ok := compileOrderedJSONStage(st)
			if !ok {
				return nil, nil, false
			}
			applyOrderedJSONFields(compiled, labels)
		default:
			return nil, nil, false
		}
	}
	return labels, parsed, true
}

// unwrapLabelFormatRefRE is a template that is one label reference ({{.name}}).
var unwrapLabelFormatRefRE = regexp.MustCompile(`^\{\{-?\s*\.([A-Za-z_][A-Za-z0-9_]*)\s*-?\}\}$`)

// unwrapLabelFormat applies a label_format stage as Loki does (recorded: TestUnwrapConversionErrorMatchesRecordedLoki,
// TestPlanMatchesLokiOnMetricQueries): the formats read the labels as they were before the stage, without the parsed
// ones the query's hints leave out (Loki's parser never extracts those), and a template writes its label even when it
// renders empty. A template that is no single label reference runs in the shared evaluator (templatePipelineRun). A
// stage that writes the unwrapped label, or whose template fails, is not reproduced (ok false).
func unwrapLabelFormat(stage *logqlpkg.LabelFormatStage, probe unwrapErrorProbe, line string, labels map[string]string, parsed map[string]bool) bool {
	before := cloneStringMap(labels)
	for name := range parsed {
		if probe.hints != nil && !probe.hints[name] {
			delete(before, name)
		}
	}
	for _, f := range stage.Formats {
		if f.Name == probe.label {
			// The unwrapped label written by the stage: not reproduced.
			return false
		}
		source := f.Value
		if !f.Rename {
			m := unwrapLabelFormatRefRE.FindStringSubmatch(f.Value)
			if m == nil {
				v, ok := unwrapTemplateLabel(f, line, before)
				if !ok {
					return false
				}
				labels[f.Name] = v
				continue
			}
			source = m[1]
		}
		switch v := before[source]; {
		case !f.Rename:
			// A template writes its text, empty when the label it reads is missing: Loki's series names the label
			// with an empty value (recorded: semantics/average-first-by-level).
			labels[f.Name] = v
		case v != "":
			labels[f.Name] = v
		default:
			delete(labels, f.Name)
		}
		if f.Rename && source != f.Name {
			delete(labels, source)
		}
	}
	return true
}

// unwrapTemplateLabel is what the template of f writes over labels and the text of the one line an error names, within
// the template budget. ok is false for a template that fails or reads the line's time, which the probe does not hold.
func unwrapTemplateLabel(f logqlpkg.LabelFormat, line string, labels map[string]string) (string, bool) {
	if strings.Contains(f.Value, "__timestamp__") {
		return "", false
	}
	run, err := newTemplatePipelineRun(context.Background(), []logqlpkg.Stage{&logqlpkg.LabelFormatStage{Formats: []logqlpkg.LabelFormat{f}}})
	if err != nil {
		return "", false
	}
	out, entryErr, err := run.execute(run.stages[0].formats[0].tmpl, &templatePipelineEntry{line: line}, labels)
	return out, err == nil && entryErr == nil
}

// unwrapLabelFilterKeeps evaluates a label filter stage over labels as Loki does: a string or ip() comparison, or a
// comparison with a number, a duration or a byte size (a label missing is dropped, one that does not convert kept,
// with Loki's error). known is false for any other filter.
func unwrapLabelFilterKeeps(stage *logqlpkg.LabelFilterStage, labels map[string]string) (keep, known bool) {
	keep, known, _ = unwrapLabelFilterResult(stage, labels)
	return keep, known
}

// unwrapLabelFilterResult retains a conversion error separately from its keep
// verdict. A failed conversion keeps the line; subsequent stages must see its
// error during the bounded stored-row replay.
func unwrapLabelFilterResult(stage *logqlpkg.LabelFilterStage, labels map[string]string) (keep, known bool, conversionErr error) {
	if stage == nil {
		return false, false, nil
	}
	if compiled, valid := compileOrderedJSONStage(stage); valid && compiled.filter != nil {
		return compiled.filter.Matches(labels[compiled.filter.Field]), true, nil
	}
	label, cmp, literal, ok := lower.UnwrapComparison(stage)
	if !ok {
		return false, false, nil
	}
	conv, ok := unwrapComparisonConv(literal)
	if !ok {
		return false, false, nil
	}
	bound, _ := convertUnwrap(literal, conv)
	raw, present := labels[label]
	if !present {
		return false, true, nil
	}
	value, err := convertUnwrap(raw, conv)
	if err != nil {
		return true, true, err
	}
	switch cmp {
	case ">":
		return value > bound, true, nil
	case ">=":
		return value >= bound, true, nil
	case "<":
		return value < bound, true, nil
	case "<=":
		return value <= bound, true, nil
	case "!=":
		return value != bound, true, nil
	}
	return value == bound, true, nil
}

// unwrapComparisonConv is the conversion a comparison literal is read with: a number, a duration, a byte size.
func unwrapComparisonConv(literal string) (string, bool) {
	if _, err := strconv.ParseFloat(literal, 64); err == nil {
		return "", true
	}
	if _, err := time.ParseDuration(literal); err == nil {
		return "duration", true
	}
	if _, err := parseHumanBytes(literal); err == nil {
		return "bytes", true
	}
	return "", false
}

// unwrapDropUnhinted removes the parsed names the query does not read from labels and parsed, keeping the error
// labels when the parser generated an error.
func unwrapDropUnhinted(hints map[string]bool, labels map[string]string, parsed map[string]bool, generatedError bool) {
	for name := range parsed {
		if !hints[name] && (!generatedError || !numericErrorKey(name)) {
			delete(labels, name)
			delete(parsed, name)
		}
	}
}

// unwrapParseLine runs one parser stage over the line into labels, as Loki's parser does (recorded:
// TestUnwrapParsersMatchRecordedLoki): a name the stage extracts that a stored label already holds gets the
// _extracted suffix, a name an earlier stage extracted is kept, and the stage's own first non-empty value of a
// name wins (json, logfmt) or its last (unpack). ok is false for a stage the check does not reproduce.
func unwrapParseLine(stage *logqlpkg.ParserStage, line string, labels map[string]string, parsed map[string]bool, preserveError, includeSourceErrors bool, generated *string) bool {
	add := func(name, value string, last bool) {
		if name == "" || (!includeSourceErrors && numericErrorKey(name)) {
			return
		}
		if _, stored := labels[name]; stored && !parsed[name] {
			name += extractedSuffix
		}
		if parsed[name] && !last {
			return
		}
		labels[name], parsed[name] = value, true
	}
	if len(stage.Fields) > 0 {
		return unwrapParseList(stage, line, labels, parsed, add, preserveError, generated)
	}
	switch stage.Type {
	case logqlpkg.ParserJSON:
		if stage.Param != "" {
			return false
		}
		own := map[string]bool{}
		err := unwrapWalkJSON([]byte(line), "", 0, func(name, value string) {
			if own[name] {
				return
			}
			own[name] = true
			add(name, value, false)
		})
		if err != nil {
			labels[errorLabel] = "JSONParserErr"
			if generated != nil {
				*generated = "JSONParserErr"
			}
			labels[errorDetailsLabel] = err.Error()
			if preserveError {
				labels["__preserve_error__"] = "true"
			}
		}
		return true
	case logqlpkg.ParserLogfmt:
		if stage.Param != "" {
			return false
		}
		own := map[string]bool{}
		lokiLogfmtPairs(line, func(key, value string) {
			name := orderedJSONLabelName(key, true)
			if value == "" || own[name] {
				return
			}
			own[name] = true
			add(name, lokiLabelValue(value), false)
		})
		return true
	case logqlpkg.ParserUnpack:
		if err := unpackLineError(line); err != nil {
			labels[errorLabel], labels[errorDetailsLabel] = "JSONParserErr", err.Error()
			if generated != nil {
				*generated = "JSONParserErr"
			}
			if preserveError {
				labels["__preserve_error__"] = "true"
			}
			return true
		}
		unwrapPackedLabels(line, add)
		return true
	case logqlpkg.ParserRegexp, logqlpkg.ParserPattern:
		return unwrapParseCaptures(stage, line, labels, parsed, add)
	}
	return false
}

// unwrapParseCaptures is a regexp or pattern parser over line: its named captures are parsed labels. The pattern
// parser is the one the template evaluator runs (recorded from Loki's engine: TestTemplateParsersMatchLoki).
func unwrapParseCaptures(stage *logqlpkg.ParserStage, line string, labels map[string]string, parsed map[string]bool, add func(name, value string, last bool)) bool {
	if stage.Type == logqlpkg.ParserPattern {
		if stage.Param == "" {
			return false
		}
		templatePatternParse(stage.Param, line, labels, parsed)
		return true
	}
	re, err := regexp.Compile(unwrapRegexpParam(stage.Param))
	if err != nil {
		return false
	}
	m := re.FindStringSubmatch(line)
	for i, name := range re.SubexpNames() {
		if name == "" || i >= len(m) || m == nil {
			continue
		}
		add(name, m[i], false)
	}
	return true
}

// unwrapParseList is a json or logfmt stage with an extraction list over line (false: not reproduced).
func unwrapParseList(stage *logqlpkg.ParserStage, line string, labels map[string]string, parsed map[string]bool, add func(name, value string, last bool), preserveError bool, generated *string) bool {
	switch {
	case stage.Type == logqlpkg.ParserJSON:
		return unwrapParseJSONList(stage, line, labels, parsed, add, preserveError, generated)
	case stage.Type == logqlpkg.ParserLogfmt && !stage.Strict && !stage.KeepEmpty:
		unwrapParseLogfmtList(stage, line, labels, parsed, add)
		return true
	}
	return false
}

// unwrapParseLogfmtList is the logfmt parser's extraction list over line: it reads the listed keys alone, each under
// the label it names (`a="key"`, or the key itself); a listed key the line does not hold, or holds empty, is that
// label empty, which the error's series names (recorded: TestUnwrapErrorAfterExtractionListMatchesLoki).
func unwrapParseLogfmtList(stage *logqlpkg.ParserStage, line string, labels map[string]string, parsed map[string]bool, add func(name, value string, last bool)) {
	listed := make(map[string][]string, len(stage.Fields))
	for _, f := range stage.Fields {
		listed[f.Expression] = append(listed[f.Expression], f.Name)
	}
	found := map[string]bool{}
	lokiLogfmtPairs(line, func(key, value string) {
		if value == "" {
			return
		}
		for _, name := range listed[key] {
			if !found[name] {
				found[name] = true
				add(name, lokiLabelValue(value), false)
			}
		}
	})
	unwrapEmptyListed(stage, labels, parsed, found)
}

// unwrapParseJSONList is the json parser's extraction list over line: each listed expression that names a top-level
// key (letters, digits and underscores) gives its scalar value to the label the entry names, a key the line does not
// hold or holds as null gives none. A line that is not one JSON object marks the error the all-keys parser marks. An
// expression that is a path, or a key holding an object or an array, is not reproduced (false).
func unwrapParseJSONList(stage *logqlpkg.ParserStage, line string, labels map[string]string, parsed map[string]bool, add func(name, value string, last bool), preserveError bool, generated *string) bool {
	for _, f := range stage.Fields {
		if !lower.UnwrapPlainLabelName(f.Expression) {
			return false
		}
	}
	if unwrapWalkJSON([]byte(line), "", 0, func(string, string) {}) != nil {
		labels[errorLabel] = "JSONParserErr"
		if generated != nil {
			*generated = "JSONParserErr"
		}
		// Loki sets no __error_details__ under an extraction list (semantics/unwrap-json-extraction-list-parser-error).
		if preserveError {
			labels["__preserve_error__"] = "true"
		}
		return true
	}
	found := map[string]bool{}
	for _, f := range stage.Fields {
		value, kind, _, err := jsonparser.Get([]byte(line), f.Expression)
		if err != nil || kind == jsonparser.NotExist || kind == jsonparser.Null {
			continue
		}
		if kind == jsonparser.Object || kind == jsonparser.Array {
			return false
		}
		if v := orderedJSONScalar(value, kind); v != "" && !found[f.Name] {
			found[f.Name] = true
			add(f.Name, v, false)
		}
	}
	unwrapEmptyListed(stage, labels, parsed, found)
	return true
}

// unwrapEmptyListed gives the labels of an extraction list that the line did not give a value (found) the empty value
// Loki gives them (semantics/extraction-list-empty-label). A name a stored label already has is left alone: the label
// the parser would write for it is not reproduced.
func unwrapEmptyListed(stage *logqlpkg.ParserStage, labels map[string]string, parsed, found map[string]bool) {
	for _, f := range stage.Fields {
		if _, stored := labels[f.Name]; !found[f.Name] && !stored {
			labels[f.Name], parsed[f.Name] = "", true
		}
	}
}

// unwrapRegexpParam is a regexp parser's expression: its string literal unquoted.
func unwrapRegexpParam(param string) string {
	param = strings.TrimSpace(param)
	if strings.HasPrefix(param, "`") && strings.HasSuffix(param, "`") && len(param) >= 2 {
		return param[1 : len(param)-1]
	}
	if s, err := strconv.Unquote(param); err == nil {
		return s
	}
	return param
}

// unwrapWalkJSON calls yield with every scalar of a JSON object line (strings unescaped, numbers and booleans as
// written), nested objects flattened with "_" between the sanitized parts; arrays and null yield nothing.
func unwrapWalkJSON(data []byte, prefix string, depth int, yield func(name, value string)) error {
	if depth > 64 {
		return errOrderedJSONComplexity
	}
	return jsonparser.ObjectEach(data, func(key, value []byte, kind jsonparser.ValueType, _ int) error {
		name := orderedJSONLabelName(string(key), prefix == "")
		if prefix != "" {
			name = prefix + "_" + name
		}
		switch kind {
		case jsonparser.Object:
			return unwrapWalkJSON(value, name, depth+1, yield)
		case jsonparser.String, jsonparser.Number, jsonparser.Boolean:
			yield(name, orderedJSONScalar(value, kind))
		}
		return nil
	})
}

// unwrapLookupWriter holds a checked request's answer until the check decides: the handler's answer, or Loki's
// error in its place.
type unwrapLookupWriter struct {
	p        *Proxy
	ctx      context.Context
	parent   context.Context
	check    *unwrapCheck
	out      http.ResponseWriter
	header   http.Header
	status   int
	query    string
	passed   bool
	err      *orderedJSONPipelineError
	recorded bool
	mu       sync.Mutex
	// backendErr is a JSON parser error lookup VictoriaLogs did not answer:
	// the request answers it as a failed backend (jsonErrorCheck.failure);
	// backendStatus is the status the error layer gave it.
	backendErr    error
	backendStatus int
}

// startUnwrapConversionCheck gives a metric request with an unwrap its check: the request to serve (carrying the
// check) and, when a conversion error can fail the query, the writer the handler writes to. A heavy range read of
// a query that met a conversion error lately looks its first window up at once.
func (p *Proxy) startUnwrapConversionCheck(w http.ResponseWriter, r *http.Request, logql string, isRange bool) (*http.Request, *unwrapLookupWriter) {
	if strings.HasPrefix(strings.TrimSpace(logql), "{") {
		return r, nil // log responses reconstruct marked labels; they have no metric-error writer
	}
	if (!strings.Contains(logql, "unwrap") && !strings.Contains(logql, "json") && !strings.Contains(logql, "logfmt")) || unwrapCheckFrom(r.Context()) != nil {
		// An inner request (an operand, a fold's evaluation) reports to the check of the request it serves.
		return r, nil
	}
	expr, known := sharedLogQLExpr(logql)
	var err error
	if !known {
		expr, err = parseLogQLExpr(r.Context(), logql)
	}
	if err != nil {
		return r, nil
	}
	probes := unwrapErrorProbes(expr)
	if slices.ContainsFunc(probes, unwrapProbeKeepsOnlyRejected) && !p.servesRejectedOnly(p.labelsFor(r.Context()), logql) {
		probes = slices.DeleteFunc(probes, unwrapProbeKeepsOnlyRejected)
	}
	check := &unwrapCheck{legacyTranslation: !p.queryPlanLowering, probes: probes, instant: !isRange, query: logql}
	if len(check.probes) == 0 && !unwrapExprHasUnwrap(expr) {
		return r, nil
	}
	if p.labelTranslator != nil {
		check.vlName = p.labelsFor(r.Context()).ToVL
	}
	if isRange {
		if ns, ok := parseLokiTimeToUnixNano(r.FormValue("start")); ok {
			check.start = time.Unix(0, ns)
		}
		if ns, ok := parseLokiTimeToUnixNano(r.FormValue("end")); ok {
			check.end = time.Unix(0, ns)
		}
		check.step, _ = parsePositiveStepDuration(r.FormValue("step"))
		if _, binary := expr.(*logqlpkg.BinOpExpr); binary && check.step > 0 {
			// Binary operands are evaluated on the step-aligned axis (alignBinaryRangeRequest), as the JSON parser
			// error check reads them (startJSONParserErrorCheck).
			check.start = check.start.Add(-time.Duration(check.start.UnixNano() % int64(check.step)))
			check.end = check.end.Add(-time.Duration(check.end.UnixNano() % int64(check.step)))
		}
	} else {
		at := time.Now()
		if ns, ok := parseLokiTimeToUnixNano(r.FormValue("time")); ok {
			at = time.Unix(0, ns)
		}
		check.start, check.end = at, at
	}
	if len(check.probes) == 0 {
		return r.WithContext(context.WithValue(r.Context(), unwrapCheckKey{}, check)), nil
	}
	check.firstMinSpan = p.backendHeavyQueryMinRange
	ctx, cancel := context.WithCancel(r.Context())
	check.cancel = cancel
	ctx = context.WithValue(ctx, unwrapCheckKey{}, check)
	writer := &unwrapLookupWriter{p: p, ctx: ctx, parent: r.Context(), check: check, out: w, header: make(http.Header), query: logql}
	check.writer = writer
	p.startNumericFirstSlice(ctx, check, logql)
	if isRange && check.firstMinSpan > 0 {
		probe := check.probes[0]
		h := unwrapHit{field: check.fieldNames(probe)[0], conv: probe.conv}
		if check.end.Sub(check.start)+probe.window >= check.firstMinSpan && p.unwrapRecentErrors.seen(check.recentKey(ctx, p, h)) {
			if base, ok := p.unwrapFirstWindowBase(ctx, logql, h.field, h.conv); ok {
				h.base = base
				check.startFirstWindow(h, true)
			}
		}
	}
	return r.WithContext(ctx), writer
}

// unwrapExprHasUnwrap reports a range aggregation over an unwrapped label in expr.
func unwrapExprHasUnwrap(expr logqlpkg.Expr) bool {
	found := false
	var walk func(logqlpkg.Expr)
	walk = func(e logqlpkg.Expr) {
		switch n := e.(type) {
		case *logqlpkg.RangeAggregation:
			if lq, ok := n.Inner.(*logqlpkg.LogQuery); ok {
				for _, st := range lq.Pipeline {
					if _, ok := st.(*logqlpkg.UnwrapStage); ok {
						found = true
					}
				}
			}
		case *logqlpkg.VectorAggregation:
			walk(n.Inner)
		case *logqlpkg.BinOpExpr:
			walk(n.Left)
			walk(n.Right)
		case *logqlpkg.OpaqueMetricExpr:
			if n.Inner != nil {
				walk(n.Inner)
			}
		}
	}
	walk(expr)
	return found
}

// unwrapFirstWindowBase is the translated query before the unwrap gate of field and conv, for an early
// first-window lookup.
func (p *Proxy) unwrapFirstWindowBase(ctx context.Context, logql, field, conv string) (string, bool) {
	text, err := p.translateQueryWithContext(ctx, logql)
	if err != nil {
		return "", false
	}
	clean, _ := translator.SplitPost(text)
	_, base, _, _, _, ok := unwrapCountingRewrite(clean, func(f, c string) (bool, bool) { return true, f == field && c == conv })
	return base, ok
}

// setQuery records the query the handler serves (after a rewrite of its text).
func (l *unwrapLookupWriter) setQuery(logql string) {
	if l == nil {
		return
	}
	l.mu.Lock()
	l.query = logql
	l.mu.Unlock()
}

// decide runs the check on the hits not looked up yet, as long as nothing of the answer went out: before the first
// byte, when the route records its status, and when the route asks whether the answer failed. Loki's error is written
// at once and ends the decision.
func (l *unwrapLookupWriter) decide() {
	if l.err != nil || l.backendErr != nil || l.passed {
		return
	}
	l.err = l.check.confirmUnwrap(l.ctx, l.p)
	unwrapFailed := l.err != nil
	if l.err == nil && l.check.jsonErr() != nil {
		l.err = l.check.jsonErr().confirm(l.ctx, l.p, l.check)
	}
	if l.err == nil {
		l.check.mu.Lock()
		l.backendErr = l.check.numericFailure
		l.check.mu.Unlock()
		if l.backendErr == nil {
			l.backendErr = l.check.jsonErr().backendFailure()
		}
		if l.backendErr != nil {
			// A JSON parser error lookup VictoriaLogs did not answer: Loki's failed-backend answer, through the
			// error layer, with the client's context.
			l.backendStatus = l.p.writeErr(l.out, l.parent, l.backendErr)
			if l.check.cancel != nil {
				l.check.cancel()
			}
		}
		return
	}
	if l.err != nil {
		// A conversion error starts a later request's early first-window lookup (a JSON parser error is not what that
		// lookup finds); a JSON parser error starts a later request's early oldest-row read at once.
		if key := l.recentHitKey(); unwrapFailed && key != "" {
			l.p.unwrapRecentErrors.mark(key)
		} else if !unwrapFailed && l.check.jsonErr() != nil && l.check.jsonErr().stopEarly != nil {
			// A JSON parser error of a request with an early read: the next one sends that read at once.
			l.p.unwrapRecentErrors.mark(l.check.jsonRecentKey(l.ctx, l.p))
		}
		// Written with the client's context; the request's own reads (a later operand's) stop: the answer is sent.
		l.p.writeErr(l.out, l.parent, l.err)
		if l.check.cancel != nil {
			l.check.cancel()
		}
	}
}

// pass sends the handler's header and status once, when its answer goes out.
func (l *unwrapLookupWriter) pass() {
	if l.passed {
		return
	}
	l.passed = true
	l.check.stopSlice()
	dst := l.out.Header()
	for k, v := range l.header {
		dst[k] = v
	}
	if l.status != 0 {
		l.out.WriteHeader(l.status)
	}
}

// recentHitKey is the recent-error key of the check's first probe.
func (l *unwrapLookupWriter) recentHitKey() string {
	if len(l.check.probes) == 0 {
		return ""
	}
	probe := l.check.probes[0]
	return l.check.recentKey(l.ctx, l.p, unwrapHit{field: l.check.fieldNames(probe)[0], conv: probe.conv})
}

// Header is the handler's header, copied out when its answer goes out.
func (l *unwrapLookupWriter) Header() http.Header { return l.header }

// WriteHeader decides the check, then writes the handler's status unless Loki's error went out instead.
func (l *unwrapLookupWriter) WriteHeader(code int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.passed || l.err != nil || l.backendErr != nil {
		return
	}
	l.status = code
	l.decide()
	if l.err == nil && l.backendErr == nil {
		l.pass()
	}
}

// Write decides the check first; the handler's bytes go out only when no error did.
func (l *unwrapLookupWriter) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.decide()
	if l.err != nil || l.backendErr != nil {
		return len(b), nil
	}
	if !l.passed {
		// The handler's header and status go out with its first bytes; an implicit 200 takes the defaults every
		// answer writer applies.
		l.passed = true
		dst := l.out.Header()
		for k, v := range l.header {
			dst[k] = v
		}
		if l.status == 0 {
			l.status = http.StatusOK
			if dst.Get("Content-Type") == "" {
				dst.Set("Content-Type", "application/json")
			}
			dst.Set("X-Content-Type-Options", "nosniff")
		}
		l.out.WriteHeader(l.status)
	}
	return l.out.Write(b)
}

// Flush flushes the handler's answer.
func (l *unwrapLookupWriter) Flush() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.passed {
		if f, ok := l.out.(http.Flusher); ok {
			f.Flush()
		}
	}
}

// unwrapAnswerFailed reports whether the answer a route is about to keep is replaced by Loki's error: the route's own
// check, or, for an inner request (an operand), the check of the request it serves.
func unwrapAnswerFailed(ctx context.Context, l *unwrapLookupWriter) bool {
	if l == nil {
		if c := unwrapCheckFrom(ctx); c != nil {
			l = c.writer
		}
	}
	return l.failed()
}

// failed reports an answer replaced by Loki's error; it decides on the hits so far first, so a route that keeps
// its answer (the response cache) asks after its reads.
func (l *unwrapLookupWriter) failed() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.decide()
	return l.err != nil || l.backendErr != nil
}

// unwrapAnswerUncertain reports whether the answer a route is about to keep holds JSON parser error marks that were
// not all confirmed, for the route's own check or, for an inner request (an operand), the check of the request it
// serves (as unwrapAnswerFailed).
func unwrapAnswerUncertain(ctx context.Context, l *unwrapLookupWriter) bool {
	if l == nil {
		if c := unwrapCheckFrom(ctx); c != nil {
			l = c.writer
		}
	}
	return l.uncertain()
}

// uncertain reports an answer whose JSON parser error marks were not all
// confirmed: it is sent, and not kept in the response cache.
func (l *unwrapLookupWriter) uncertain() bool {
	if l == nil {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.decide()
	return l.check.jsonErr().uncertain()
}

// unwrapRecordedStatus is the status a route records for its request: Loki's 400 when the check answers the
// error (it decides now when the answer has not gone out yet), the handler's otherwise.
func unwrapRecordedStatus(ctx context.Context, code int) int {
	c := unwrapCheckFrom(ctx)
	if c == nil || c.writer == nil {
		return code
	}
	l := c.writer
	l.mu.Lock()
	defer l.mu.Unlock()
	l.decide()
	l.recorded = true
	if l.err != nil {
		return http.StatusBadRequest
	}
	if l.backendErr != nil {
		return l.backendStatus // a lookup VictoriaLogs did not answer
	}
	return code
}

// finish decides a check the handler never wrote for, and records the request when Loki's error went out and the
// handler did not record it.
func (l *unwrapLookupWriter) finish(endpoint, logql string, requestStart time.Time) {
	l.mu.Lock()
	l.decide()
	failed, recorded := l.err != nil || l.backendErr != nil, l.recorded
	status := http.StatusBadRequest
	if l.err == nil && l.backendErr != nil {
		status = l.backendStatus
	}
	l.mu.Unlock()
	if l.check.cancel != nil {
		l.check.cancel()
	}
	if failed && !recorded {
		elapsed := time.Since(requestStart)
		l.p.metrics.RecordRequest(endpoint, status, elapsed)
		l.p.queryTracker.Record(endpoint, logql, elapsed, true)
	}
}

// unwrapStripResponse replaces a successful VictoriaLogs answer's body with what strip makes of it.
func (p *Proxy) unwrapStripResponse(resp *http.Response, strip func([]byte) ([]byte, error)) error {
	if resp == nil || resp.StatusCode < 200 || resp.StatusCode >= 300 || resp.Body == nil {
		return nil
	}
	limit := p.decodedBodyLimit()
	// Read in one allocation when the length is known (a folded answer, or one VictoriaLogs sends with its length);
	// a body of unknown length (a chunked answer) grows from a small buffer, not readBodyLimited's 128 KiB.
	var body []byte
	var err error
	if held, ok := takeMemoryBody(resp.Body); ok {
		body, err = limitedMemoryBody(held, limit)
	} else if n := resp.ContentLength; n >= 0 && n <= limit {
		body, err = readBodyKnownSize(resp.Body, n, limit)
	} else if body, err = io.ReadAll(io.LimitReader(resp.Body, limit+1)); err == nil && int64(len(body)) > limit {
		err = errBodyTooLarge
	}
	_ = resp.Body.Close()
	if errors.Is(err, errBodyTooLarge) {
		return newBackendBodyTooLarge(limit)
	}
	if err != nil {
		return err
	}
	out, err := strip(body)
	if err != nil {
		return err
	}
	resp.Body = newMemoryBody(out)
	resp.ContentLength = int64(len(out))
	resp.Header.Set("Content-Length", strconv.Itoa(len(out)))
	return nil
}
