package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// JSON parser errors under any metric function.
//
// Loki fails a metric query when a sample that reaches a range vector carries
// __error__: a line its JSON parser rejects, under a range aggregation whose
// parser runs (some label is required: Loki skips the parser only under a sum
// without grouping of rate, count_over_time or the bytes functions) and whose
// pipeline neither filters on __error__ nor drops it. Every function above the
// range aggregation keeps the failure: sort, topk, label_replace, binary
// operations, nested aggregations, offsets (recorded Loki answers:
// internal/querycorpus parser_error_wrappers_loki_diff_test.go). The ordered
// JSON evaluator answers the shapes it owns itself; this check covers the
// metrics the other routes answer.
//
// The decision is taken on the parsed query (jsonErrorProbes), and the
// detection rides on the metric's own VictoriaLogs queries, as the unwrap
// conversion check does, so a query whose lines all parse sends no other
// request: a stats query or a raw-row read that unpacks JSON marks the lines
// VictoriaLogs cannot vouch for (jsonErrorFlagPipes) in the same pass. A
// stats answer groups them apart, and the groups are taken out before any
// caller reads the answer; a raw-row read drops the mark from the row it
// counts. Only after such a mark, one `| limit` lookup per probe reads the
// stored rows of the marked span and evaluates them with the evaluator's
// Loki-faithful parser, and only a row Loki fails on answers Loki's error. A
// stats answer whose marks Loki does not fail on (a line Loki's parser accepts
// that the mark cannot vouch for, such as `: nan` inside a string) is fetched
// again without the mark, so its values are the metric's own.

// jsonErrorField marks a raw row of a rewritten VictoriaLogs read: "1" on a
// line VictoriaLogs cannot parse as one JSON object, absent otherwise. A stats
// query groups by the sentinel (jsonValidField) instead: its group is "1" for
// the lines VictoriaLogs parsed, empty for the marked ones.
const jsonErrorField = "__lvp_perr"

// jsonErrorProbe is one range aggregation whose JSON parser errors reach the
// result.
type jsonErrorProbe struct {
	// plan is the range aggregation as the ordered JSON evaluator compiles it,
	// under its sum when the sum pushes its grouping down (Loki's parser hints).
	plan           *orderedJSONMetricPlan
	window, offset time.Duration
	// tail is the pipeline from its first label_format on (withoutFormatTail): the plan runs without it, and it runs on
	// each failing row's labels and line before the row's error is written, as Loki's pipeline runs it on a line its
	// parser rejected: the series Loki names carries the labels it writes, and a row a filter of it drops fails
	// nothing. Empty when no label_format is part of it.
	tail []logqlpkg.Stage
	// tailFilters reports a tail that can drop a failing row (a label or line filter): a lookup page whose rows it
	// all drops does not end the lookup.
	tailFilters bool
	// tailText is the tail as written: the lookups of two probes of one plan with other tails are not one lookup.
	tailText string
	// tailReads are the labels the tail reads (withoutFormatTail), tailReadsAll a template of it that reads the whole
	// label map, tailLine a line filter of it (it reads the line a line_format may have written): the census groups the
	// failing lines by what the tail and the plan read (jsonCensus).
	tailReads    []string
	tailReadsAll bool
	tailLine     bool
}

// jsonErrorProbes returns the range aggregations in expr whose JSON parser
// errors reach the result, in evaluation order.
func jsonErrorProbes(expr logqlpkg.Expr) []jsonErrorProbe {
	out, _ := jsonErrorProbesWithin(expr, boundsOf(defaultExecutionLimits()))
	return out
}

// jsonErrorProbesWithin is jsonErrorProbes held to the request's bounds (-json-error-check-max-probes and
// -json-error-check-max-probe-depth): a query nested deeper, or with more range aggregations, is not checked past
// them, which truncated reports.
func jsonErrorProbesWithin(expr logqlpkg.Expr, bounds requestBounds) (out []jsonErrorProbe, truncated bool) {
	maxDepth, maxProbes := bounds.Value(limitspec.JSONErrorProbeDepth), bounds.Value(limitspec.JSONErrorProbes)
	var walk func(e logqlpkg.Expr, parent *logqlpkg.VectorAggregation, depth int)
	walk = func(e logqlpkg.Expr, parent *logqlpkg.VectorAggregation, depth int) {
		if int64(depth) > maxDepth || int64(len(out)) >= maxProbes {
			truncated = true
			return
		}
		switch n := e.(type) {
		case *logqlpkg.VectorAggregation:
			walk(n.Inner, n, depth+1)
		case *logqlpkg.BinOpExpr:
			walk(n.Left, nil, depth+1)
			walk(n.Right, nil, depth+1)
		case *logqlpkg.OpaqueMetricExpr:
			if n.Typed && n.Inner != nil {
				walk(n.Inner, nil, depth+1) // label_replace keeps its sample expression's errors
			}
		case *logqlpkg.RangeAggregation:
			if probe, ok := jsonErrorProbeFor(n, parent); ok {
				out = append(out, probe)
			}
		}
	}
	walk(expr, nil, 0)
	return out, truncated
}

// jsonErrorProbeFor describes one range aggregation; ok is false when its
// samples never carry a JSON parser error: no JSON parser, a pipeline the
// evaluator does not compile, no required label (Loki does not parse), a
// filter on __error__ (Loki keeps the error as a label) or a drop of it after
// the parser.
func jsonErrorProbeFor(ra *logqlpkg.RangeAggregation, parent *logqlpkg.VectorAggregation) (jsonErrorProbe, bool) {
	if ra.HasOffset() && ra.OffsetDuration <= 0 {
		return jsonErrorProbe{}, false
	}
	if !hasJSONParser(ra) {
		return unpackErrorProbeFor(ra, parent)
	}
	stripped, tail, reads, readsAll, ok := withoutFormatTail(ra)
	if !ok {
		return jsonErrorProbe{}, false
	}
	leaf := *stripped
	leaf.Offset, leaf.OffsetDuration = "", 0
	var expr logqlpkg.Expr = &leaf
	if parent != nil && parent.Op == logqlpkg.VectorSum {
		expr = &logqlpkg.VectorAggregation{Op: logqlpkg.VectorSum, Grouping: parent.Grouping, Inner: &leaf}
	}
	plan, ok := compileOrderedJSONMetricExpr(expr)
	if ok && len(tail) > 0 {
		plan.requireFormatReads(reads, readsAll)
	}
	if !ok || plan.parser != "json" || plan.noLabels || plan.preserveError || plan.dropsParserErrors() {
		return jsonErrorProbe{}, false
	}
	probe := jsonErrorProbe{plan: plan, window: ra.RangeDuration, offset: ra.OffsetDuration, tail: tail, tailReads: reads, tailReadsAll: readsAll}
	var text strings.Builder
	for _, stage := range tail {
		text.WriteString(stage.String())
		text.WriteByte(' ')
		switch st := stage.(type) {
		case *logqlpkg.LabelFilterStage:
			probe.tailFilters = true
		case *logqlpkg.LineFilterStage:
			probe.tailFilters, probe.tailLine = true, true
		case *logqlpkg.LabelFormatStage:
			probe.tailLine = probe.tailLine || labelFormatReadsRow(st)
		}
	}
	probe.tailText = text.String()
	return probe, true
}

// withoutFormatTail is the range aggregation without the tail of its pipeline that starts at its first label_format:
// the stages after every parser that rewrite the line or labels (line_format, label_format, decolorize), filter on
// labels or on the line, or keep or drop labels, as the template evaluator runs them (templateStageRuns), with the
// line_format stages right before that label_format. Loki runs them on a line its parser rejected too (recorded Loki
// answers: parser_error_failfast_loki_diff_test.go): a format stage neither clears nor sets __error__, and a filter
// reads the failing line's labels (its stream labels, what the parser extracted before it failed, what a
// label_format wrote): a failing line it keeps fails the metric, one it drops fails nothing. So the rows Loki fails
// on are the rows of the pipeline without the tail that the tail keeps (the tail runs on each, jsonLookup).
//
// The labels the tail reads join the grouping's and the filters' as the parser's hints (reads; all when a template
// reads the whole label map): a template's {{.name}}, a rename's source and every label a filter reads, a label an
// earlier label_format wrote included, while a line_format's template adds none (recorded Loki answers: a line cut
// before such a label fails the metric, and under a sum without grouping Loki parses for a label_format or a filter).
//
// Without a label_format at the end of the pipeline, only the line_format stages that end it leave, with no tail, as
// before. ok is false for a tail the check cannot take: a template Loki does not accept (untyped), a label_format
// that writes an internal label (`__error__`), and a filter on __error__ or a drop of it (Loki keeps the error as a
// label, or drops it: no row fails).
func withoutFormatTail(ra *logqlpkg.RangeAggregation) (stripped *logqlpkg.RangeAggregation, tail []logqlpkg.Stage, reads []string, all, ok bool) {
	lq, isLog := ra.Inner.(*logqlpkg.LogQuery)
	if !isLog {
		return ra, nil, nil, false, true
	}
	pipeline := lq.Pipeline
	first := -1
	if slices.ContainsFunc(pipeline, startsFormatTail) { // the common pipeline has none: no stage is compiled
		from := len(pipeline)
		for from > 0 && formatTailStage(pipeline[from-1]) {
			from--
		}
		for i := from; i < len(pipeline); i++ {
			if startsFormatTail(pipeline[i]) {
				first = i
				break
			}
		}
	}
	start := len(pipeline)
	if first >= 0 {
		start = first
	}
	for start > 0 {
		lf, isLine := pipeline[start-1].(*logqlpkg.LineFormatStage)
		if !isLine {
			break
		}
		if logqlpkg.ParseLineTemplate(lf.Template) == nil {
			return nil, nil, nil, false, false
		}
		start--
	}
	if start == 0 {
		return nil, nil, nil, false, false // a pipeline of format stages alone has no parser
	}
	if first >= 0 {
		tail = pipeline[start:]
		for _, stage := range tail {
			read, readsAll, accepted := formatTailReads(stage)
			if !accepted {
				return nil, nil, nil, false, false
			}
			reads, all = append(reads, read...), all || readsAll
		}
	}
	if start == len(pipeline) {
		return ra, nil, nil, false, true
	}
	cut := *lq
	cut.Pipeline = pipeline[:start:start]
	out := *ra
	out.Inner = &cut
	return &out, tail, reads, all, true
}

// startsFormatTail is whether a tail withoutFormatTail strips starts at stage: a label_format, or a label filter the
// ordered plan does not compile (a comparison with a number, a duration or a byte size, an `and` or `or` of filters),
// which the template evaluator runs as Loki does (templateLabelFilterKeeps): it drops a failing line without the label
// and keeps one whose extracted value passes, so that line's parser error reaches the metric
// (semantics/delegated-metric-status-differs: `| json | status >= 500`).
func startsFormatTail(stage logqlpkg.Stage) bool {
	if isLabelFormatStage(stage) {
		return true
	}
	filter, ok := stage.(*logqlpkg.LabelFilterStage)
	if !ok {
		return false
	}
	_, compiled := compileOrderedJSONStage(filter)
	return !compiled
}

// formatTailStage is whether stage can be part of a tail withoutFormatTail strips: a stage the template evaluator runs
// that is not a parser.
func formatTailStage(stage logqlpkg.Stage) bool {
	if _, parser := stage.(*logqlpkg.ParserStage); parser {
		return false
	}
	return templateStageRuns(stage)
}

// formatTailReads is the labels a stage of a tail asks the parser for (withoutFormatTail), all when it reads the whole
// label map; accepted is false for a stage the check does not take.
func formatTailReads(stage logqlpkg.Stage) (reads []string, all, accepted bool) {
	switch st := stage.(type) {
	case *logqlpkg.LineFormatStage:
		return nil, false, logqlpkg.ParseLineTemplate(st.Template) != nil
	case *logqlpkg.LabelFormatStage:
		for _, f := range st.Formats {
			if strings.HasPrefix(f.Name, "__") {
				return nil, false, false
			}
			if f.Rename {
				reads = append(reads, f.Value)
				continue
			}
			tmpl := logqlpkg.ParseLineTemplate(f.Value)
			if tmpl == nil {
				return nil, false, false
			}
			reads = append(reads, tmpl.Fields...)
			all = all || tmpl.ReadsDot
		}
		return reads, all, true
	case *logqlpkg.LabelFilterStage:
		expr := st.Expr
		if expr == nil {
			expr, _ = logqlpkg.ParseLabelFilterExpr(st.Raw)
		}
		reads, ok := templateFilterReads(expr)
		if !ok || slices.Contains(reads, errorLabel) {
			return nil, false, false
		}
		return reads, false, true
	case *logqlpkg.DropStage:
		compiled, ok := compileOrderedJSONStage(stage)
		return nil, false, ok && !compiled.fields[errorLabel]
	}
	return nil, false, true
}

// requireFormatReads adds the labels a stripped label_format reads to the parser's hints: Loki asks the parser for
// them as it does for the grouping's, so a sum without grouping needs a label, and a line cut before one of them
// fails. A plan that already reads every label (no aggregation, or `without`) keeps doing so; so does one whose
// template reads the whole label map.
func (plan *orderedJSONMetricPlan) requireFormatReads(reads []string, all bool) {
	if plan.required == nil {
		return
	}
	if all {
		plan.required, plan.noLabels = nil, false
		return
	}
	for _, name := range reads {
		plan.required[name] = true
		if base, ok := strings.CutSuffix(name, extractedSuffix); ok {
			plan.required[base] = true
		}
	}
	plan.noLabels = len(plan.required) == 0
}

// hasJSONParser reports whether the range aggregation's pipeline holds a JSON
// parser stage, in any spelling the parser reads (`| json`, `| JSON`): the
// tree is read, so a query without one costs no compile.
func hasJSONParser(ra *logqlpkg.RangeAggregation) bool {
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return false
	}
	for _, stage := range lq.Pipeline {
		if p, isParser := stage.(*logqlpkg.ParserStage); isParser && p.Type == logqlpkg.ParserJSON {
			return true
		}
	}
	return false
}

// dropsParserErrors reports whether the pipeline intercepts the parser
// errors: a stage after the last parser drops __error__ for every line, or a
// label filter on __error__ follows a parser (Loki then keeps the error as a
// label, or filters the failing lines out).
func (plan *orderedJSONMetricPlan) dropsParserErrors() bool {
	dropped, parsed := false, false
	for _, stage := range plan.stages {
		switch {
		case stage.parser:
			dropped, parsed = false, true
		case stage.filter != nil && stage.filter.Field == "__error__" && parsed:
			return true
		case !stage.keep && len(stage.match) == 0 && stage.filter == nil && stage.line == nil && stage.fields["__error__"]:
			dropped = true
		}
	}
	return dropped
}

// jsonErrorCheck is the JSON parser error detection of one Loki request.
type jsonErrorCheck struct {
	probes []jsonErrorProbe
	// parsedLines are the stored lines the mark counts as parsed (unpackParsedLines), none when a probe parses
	// JSON: Loki's unpack fails on none of them.
	parsedLines []string

	mu sync.Mutex
	// rawHits are the marked rows the raw-row evaluators read, confirmed when
	// the answer is written; a stats answer confirms its own marks when it
	// arrives (confirmAnswer), each from its own hits, so the lookups a request
	// sends do not depend on the order its concurrent reads finish in.
	rawHits []jsonErrorHit
	found   []jsonFoundError
	// confirmedRaw counts the raw hits already looked up: the check decides
	// again on the hits that came later (an operand read after another one
	// recorded its status), as the unwrap check does.
	confirmedRaw int
	// looked holds the answer of each lookup the request sent (by lookup text
	// and span): a stats answer read again over the same data (a level
	// derivation's read after the first) confirms its marks without sending
	// the same lookup again.
	looked map[string]jsonLookedSpan
	// oldest holds the answer of each oldest-row read (jsonOldest) by probe and span: the early read of a heavy
	// request's first window (startJSONEarlyOldest) serves the lookup of the same span.
	oldest map[string]jsonOldestSpan
	// stopEarly stops the early read of the first window (startJSONEarlyOldest), unsent or with its read cancelled;
	// nil when none was started. earlyStopped (under mu) is set by it: a later result of the read is dropped.
	stopEarly    func()
	earlyStopped bool
	err          *orderedJSONPipelineError
	errTS        int64

	// bounds are the request's -json-error-check-* values; onBound counts a request one of them held back.
	bounds  requestBounds
	onBound func(limitspec.ID)
	noted   atomic.Uint32

	// lookups counts the request's lookups against -json-error-check-max-lookups, every stats
	// answer and the raw rows together. failure is the first lookup
	// VictoriaLogs did not answer: the request answers it as a failed backend,
	// since Loki's answer is unknown. unsure reports marks the budget left
	// unconfirmed: the answer is sent, and not kept in the response cache.
	lookups atomic.Int32
	failure error
	unsure  bool
}

// noteBound counts, once per request, that bound id held work back.
func (j *jsonErrorCheck) noteBound(id limitspec.ID) {
	bit := uint32(1) << id
	if j.onBound != nil && j.noted.Or(bit)&bit == 0 {
		j.onBound(id)
	}
}

// Value is the request's bound id (the limit resolver's Value), or the default one for a check built without bounds.
func (j *jsonErrorCheck) Value(id limitspec.ID) int64 {
	if v := j.bounds.Value(id); v > 0 {
		return v
	}
	return boundsOf(defaultExecutionLimits()).Value(id)
}

// jsonLookedSpan is the answer of one lookup: the failing row it found, if any.
type jsonLookedSpan struct {
	found jsonFoundError
	ok    bool
}

// jsonFoundError is a confirmed failing row: Loki's error and the row's time.
type jsonFoundError struct {
	ts  int64
	err *orderedJSONPipelineError
}

// jsonErrorHit is a span of data time holding a marked line.
type jsonErrorHit struct{ from, to time.Time }

func (j *jsonErrorCheck) addRawHit(h jsonErrorHit) {
	j.mu.Lock()
	defer j.mu.Unlock()
	if int64(len(j.rawHits)) < j.Value(limitspec.JSONErrorHits) { // -json-error-check-max-hits
		j.rawHits = append(j.rawHits, h)
	} else {
		j.noteBound(limitspec.JSONErrorHits)
	}
}

func (j *jsonErrorCheck) addFound(f jsonFoundError) {
	j.mu.Lock()
	defer j.mu.Unlock()
	j.found = append(j.found, f)
}

// jsonErrorCheckFrom is the request's JSON parser error check, or nil.
func jsonErrorCheckFrom(ctx context.Context) *jsonErrorCheck {
	if c := unwrapCheckFrom(ctx); c != nil {
		return c.jsonErr()
	}
	return nil
}

type jsonErrorMarkOffKey struct{}

// startJSONParserErrorCheck attaches the detection of logql's JSON parser
// errors to the request, after the ordered JSON evaluator declined it. The
// probes join the request's unwrap conversion check when it has one (its
// writer then decides for both); otherwise the returned writer, non-nil, holds
// the metric's answer until the detection decided.
func (p *Proxy) startJSONParserErrorCheck(w http.ResponseWriter, r *http.Request, logql string, isRange bool) (*http.Request, *unwrapLookupWriter) {
	if c := unwrapCheckFrom(r.Context()); c != nil && c.jsonErr() != nil {
		return r, nil // an operand request of a binary operation: the outer check reads it
	}
	expr, ok := sharedLogQLExpr(logql)
	if !ok {
		return r, nil
	}
	bounds := boundsOf(p.execLimits)
	probes, truncated := jsonErrorProbesWithin(expr, bounds)
	if truncated {
		p.recordBoundFallback(limitspec.JSONErrorProbes)
	}
	if len(probes) == 0 {
		return r, nil
	}
	ctx := r.Context()
	if c := unwrapCheckFrom(ctx); c != nil {
		c.jsonCheck.Store(p.newJSONErrorCheck(probes, bounds))
		if c.writer != nil {
			return r, nil
		}
		// A check that only counts the unwrap nan values has no writer yet.
		l := &unwrapLookupWriter{p: p, ctx: ctx, parent: ctx, check: c, out: w, header: http.Header{}, query: logql}
		c.writer = l
		return r, l
	}
	start, end, step, err := orderedJSONMetricTimes(r, isRange)
	if err != nil {
		return r, nil
	}
	if _, binary := expr.(*logqlpkg.BinOpExpr); binary && isRange && step > 0 {
		// Binary operands are evaluated on the step-aligned axis (alignBinaryRangeRequest).
		start, end = start.Add(-time.Duration(start.UnixNano()%int64(step))), end.Add(-time.Duration(end.UnixNano()%int64(step)))
	}
	c := &unwrapCheck{instant: !isRange, start: start, end: end, step: step, query: logql}
	c.jsonCheck.Store(p.newJSONErrorCheck(probes, bounds))
	_, binary := expr.(*logqlpkg.BinOpExpr)
	early := isRange && !binary && len(probes) == 1 && p.backendHeavyQueryMinRange > 0 && end.Sub(start)+probes[0].window >= p.backendHeavyQueryMinRange
	if early {
		var cancel context.CancelCauseFunc
		ctx, cancel = context.WithCancelCause(ctx)
		c.cancel = func() { cancel(errCheckDecided) }
	}
	ctx = context.WithValue(ctx, unwrapCheckKey{}, c)
	l := &unwrapLookupWriter{p: p, ctx: ctx, parent: r.Context(), check: c, out: w, header: http.Header{}, query: logql}
	c.writer = l
	if early {
		c.startJSONEarlyOldest(ctx, p)
	}
	return r.WithContext(ctx), l
}

// startJSONEarlyOldest reads, beside the metric's own read, the oldest failing row of a heavy request's first window
// (jsonOldest). When the plan and its tail keep it, it is the earliest failing row Loki meets, the request's error is
// known before the metric's read answers, and that read is stopped: Loki stops at its first failing sample. Otherwise
// the read's answer serves the lookup of the same span. It is one lookup of the request's budget, on a range of at
// least -backend-heavy-query-min-range, whose metric read costs far more than one window's oldest row. It is sent
// after jsonEarlyOldestDelay, so a stats read the proxy answers from its caches decides first and it is never sent;
// at once when the same request (query and tenant) failed with a JSON parser error lately (jsonRecentKey).
func (c *unwrapCheck) startJSONEarlyOldest(ctx context.Context, p *Proxy) {
	j := c.jsonErr()
	ctx, cancel := context.WithCancel(ctx)
	read := func() {
		if int64(j.lookups.Add(1)) > j.Value(limitspec.JSONErrorLookups) { // -json-error-check-max-lookups
			return
		}
		probe := &j.probes[0]
		base, run, err := c.jsonLookupBase(ctx, p, probe)
		if err != nil {
			return
		}
		from, to, last := c.jsonWindows(probe)
		if end := from.Add(probe.window); end.Before(to) {
			to = end
		}
		if f, outcome, err := c.jsonOldest(ctx, p, probe, run, base, from, to, last, true); err == nil && outcome == jsonOldestKept {
			j.mu.Lock()
			stopped := j.earlyStopped
			if !stopped {
				j.found = append(j.found, f)
			}
			j.mu.Unlock()
			if w := c.writer; !stopped && w != nil {
				// Loki's error is known: the writer sends it with the client's context, then stops the metric's read.
				w.mu.Lock()
				w.decide()
				w.mu.Unlock()
			}
		}
	}
	var timer *time.Timer
	var stopHeld func() bool
	if p.jsonEarlyTimer != nil {
		stopHeld = p.jsonEarlyTimer(c.jsonEarlyDelay(ctx, p), read)
	} else {
		timer = time.AfterFunc(c.jsonEarlyDelay(ctx, p), read)
	}
	j.stopEarly = func() {
		j.mu.Lock()
		j.earlyStopped = true
		j.mu.Unlock()
		if timer != nil {
			timer.Stop()
		} else {
			stopHeld()
		}
		cancel()
	}
}

// jsonEarlyDelay is how long the early read waits for the metric's read: jsonEarlyOldestDelay, or nothing when the
// same request (query and tenant) failed with a JSON parser error lately, as its first window likely fails again.
func (c *unwrapCheck) jsonEarlyDelay(ctx context.Context, p *Proxy) time.Duration {
	if p.unwrapRecentErrors.seen(c.jsonRecentKey(ctx, p)) {
		return 0
	}
	return jsonEarlyOldestDelay
}

// jsonRecentKey names the request's query and tenant in the recent-error set (unwrapRecentErrors) for a JSON parser
// error the check decided on a request with an early read: the next such request sends that read at once.
func (c *unwrapCheck) jsonRecentKey(ctx context.Context, p *Proxy) string {
	return p.contextScopeFingerprint(ctx) + "\x00" + c.query + "\x00\x00json"
}

// errCheckDecided is the cause of a request's context the check cancelled once it decided the request's answer (Loki's
// error, written by the writer with the client's context): the route's own failure on that context (its read stopped)
// answers nothing and is not recorded (noteFailureAnswered).
var errCheckDecided = errors.New("the request's answer was decided by its check")

// jsonEarlyOldestDelay is how long a heavy request's stats read has before the early oldest-row read is sent: about
// the floor of a stats read VictoriaLogs answers (18 ms measured on v1.54), so a read the proxy's window cache
// answers decides without it.
const jsonEarlyOldestDelay = 25 * time.Millisecond

// newJSONErrorCheck is the check of probes. When every probe is an unpack, the lines VictoriaLogs keeps none of
// (an empty one, the -defaultMsgValue of a JSON object it unpacked at ingest, as a Loki push does) are counted as
// parsed by the mark: Loki's unpack fails on neither, so they take no lookup and no second read.
func (p *Proxy) newJSONErrorCheck(probes []jsonErrorProbe, bounds requestBounds) *jsonErrorCheck {
	j := &jsonErrorCheck{probes: probes, bounds: bounds, onBound: p.recordBoundFallback}
	for i := range probes {
		if !probes[i].plan.unpacksLine() {
			return j
		}
	}
	j.parsedLines = []string{"", vlDefaultMsgValue}
	if v := p.defaultMsgValue(); v != "" && v != vlDefaultMsgValue {
		j.parsedLines = append(j.parsedLines, v)
	}
	return j
}

// markSpec is the mark of the check's reads and the prefix of its texts in the memo.
func (j *jsonErrorCheck) markSpec() (logsql.JSONMark, string) {
	if len(j.parsedLines) == 0 {
		return jsonErrorMarkSpec, ""
	}
	spec := jsonErrorMarkSpec
	spec.Parsed = j.parsedLines
	return spec, "u" + strings.Join(j.parsedLines, "\x00") + "\x00"
}

// jsonErrorMarkSpec marks, around a query's own unpack_json, the lines
// VictoriaLogs cannot parse as one JSON object (logsql.JSONMark): a line that
// does not open with a brace and a broken object. Loki's parser rejects each
// of them, unless the line is one VictoriaLogs rejects and Loki accepts
// (leading whitespace on VictoriaLogs v1.49, `{ }`): the lookup tells them
// apart. A line both parsers read as JSON while Loki's rejects it (a value
// `NaN`, `.5` or `+1`, an invalid key escape: jsonLokiRejectHazard) is not
// marked: that filter costs VictoriaLogs about 9 ms to compile on every query
// and a regular expression per line, which is the success path's cost, and the
// lines are not JSON a logger writes (semantics/json-parser-error-under-wrappers).
var jsonErrorMarkSpec = logsql.JSONMark{Sentinel: jsonValidField, Flag: jsonErrorField}

// jsonMarkedTexts remembers the marked text of a query, by the read it is
// for: a metric sends the same few texts on every request, and the mark is a
// function of the text alone (no tenant, no time), so one parse serves them
// all. A full memo starts over: at max entries, or when its texts would hold
// more than maxBytes. A level derivation's read (a long `format if` chain)
// is several KiB, so the bound is on bytes, not only on entries.
var jsonMarkedTexts = &jsonMarkMemo{entries: map[string]jsonMarkedText{}, max: DefaultJSONErrorCheckMemoMaxEntries,
	maxBytes: DefaultJSONErrorCheckMemoMaxBytes, maxText: DefaultJSONErrorCheckMemoMaxTextBytes}

// setBounds sets the memo's bounds from the proxy's limits (-json-error-check-memo-max-entries, -memo-max-bytes and
// -memo-max-text-bytes). The memo is one per process, so the last proxy built sets them; the flags are instance-wide. It holds
// no reference to the proxy that set them.
func (m *jsonMarkMemo) setBounds(b requestBounds) {
	m.mu.Lock()
	m.max = int(b.Value(limitspec.JSONErrorMemoEntries))
	m.maxBytes = int(b.Value(limitspec.JSONErrorMemoBytes))
	m.maxText = int(b.Value(limitspec.JSONErrorMemoTextBytes))
	m.mu.Unlock()
}

type jsonMarkedText struct {
	text string
	ok   bool
}

type jsonMarkMemo struct {
	mu       sync.Mutex
	entries  map[string]jsonMarkedText
	max      int
	maxBytes int
	// maxText is the longest query text the memo keeps; a longer one is marked on every read (0: the default).
	maxText int
	bytes   int
}

// mark is mark(query) through the memo; rows tells the raw-row form, spec the mark's own prefix (markSpec).
func (m *jsonMarkMemo) mark(query string, rows bool, spec string, mark func(string) (string, bool)) (string, bool) {
	m.mu.Lock()
	maxText := m.maxText
	m.mu.Unlock()
	if maxText <= 0 {
		maxText = DefaultJSONErrorCheckMemoMaxTextBytes
	}
	if len(query) > maxText {
		return mark(query) // a very long text is marked each time: the memo stays bounded in bytes
	}
	key := spec + "s" + query
	if rows {
		key = spec + "r" + query
	}
	m.mu.Lock()
	e, hit := m.entries[key]
	m.mu.Unlock()
	if hit {
		return e.text, e.ok
	}
	text, ok := mark(query)
	size := len(key) + len(text)
	m.mu.Lock()
	if len(m.entries) >= m.max || m.maxBytes > 0 && m.bytes+size > m.maxBytes {
		clear(m.entries)
		m.bytes = 0
	}
	m.entries[key] = jsonMarkedText{text: text, ok: ok}
	m.bytes += size
	m.mu.Unlock()
	return text, ok
}

// jsonCountingStatsQuery is the hook of the VictoriaLogs client for stats
// queries: the query to send and a function that takes the marked groups out
// of a 200 answer and returns the spans they cover.
func (j *jsonErrorCheck) jsonCountingStatsQuery(ctx context.Context, path string, params url.Values) (url.Values, func([]byte) ([]byte, []jsonErrorHit, error), bool) {
	if j == nil || (path != "/select/logsql/stats_query_range" && path != "/select/logsql/stats_query") {
		return params, nil, false
	}
	if off, _ := ctx.Value(jsonErrorMarkOffKey{}).(bool); off {
		return params, nil, false
	}
	spec, tag := j.markSpec()
	rewritten, ok := jsonMarkedTexts.mark(params.Get("query"), false, tag, spec.MarkStats)
	if !ok {
		return params, nil, false
	}
	sent := url.Values{}
	for k, v := range params {
		sent[k] = append([]string(nil), v...)
	}
	sent.Set("query", rewritten)
	step := parseVLStepParam(params.Get("step"))
	ranged := path == "/select/logsql/stats_query_range"
	strip := func(body []byte) ([]byte, []jsonErrorHit, error) {
		out, times, err := stripJSONErrorGroups(body)
		if err != nil {
			return nil, nil, err
		}
		hits := make([]jsonErrorHit, 0, len(times))
		for _, ts := range times {
			t := time.Unix(0, int64(ts*float64(time.Second)))
			h := jsonErrorHit{}
			if ranged && step > 0 {
				// A bucket labelled T holds [T, T+step) or, with the offset
				// argument, (T, T+step]: read a step on either side.
				h.from, h.to = t.Add(-step), t.Add(2*step)
			}
			if int64(len(hits)) < j.Value(limitspec.JSONErrorHits) { // -json-error-check-max-hits
				hits = append(hits, h)
			} else {
				j.noteBound(limitspec.JSONErrorHits)
			}
		}
		return out, hits, nil
	}
	return sent, strip, true
}

// stripJSONErrorGroups removes the marked groups from a stats answer (the
// groups whose sentinel is empty) and the sentinel from the others; times are
// the timestamps of the marked groups' points.
func stripJSONErrorGroups(body []byte) ([]byte, []float64, error) {
	marked := []byte(`"` + jsonValidField + `":""`)
	kept := []byte(`"` + jsonValidField + `":"1"`)
	if !bytes.Contains(body, marked) {
		return dropKeptFlag(body, kept), nil, nil
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil {
		return nil, nil, err
	}
	var data map[string]json.RawMessage
	if err := json.Unmarshal(top["data"], &data); err != nil {
		return nil, nil, err
	}
	var result []map[string]json.RawMessage
	if raw, ok := data["result"]; ok && string(raw) != "null" {
		if err := json.Unmarshal(raw, &result); err != nil {
			return nil, nil, err
		}
	}
	var times []float64
	out := result[:0]
	for _, series := range result {
		var metric map[string]string
		if err := json.Unmarshal(series["metric"], &metric); err != nil {
			return nil, nil, err
		}
		sentinel, grouped := metric[jsonValidField]
		if grouped && sentinel == "" {
			var rows [][]json.RawMessage
			if raw, ok := series["values"]; ok {
				_ = json.Unmarshal(raw, &rows)
			}
			if raw, ok := series["value"]; ok {
				var row []json.RawMessage
				if json.Unmarshal(raw, &row) == nil {
					rows = append(rows, row)
				}
			}
			for _, row := range rows {
				var ts float64
				if len(row) == 2 && json.Unmarshal(row[0], &ts) == nil {
					times = append(times, ts)
				}
			}
			continue
		}
		if grouped {
			delete(metric, jsonValidField)
			encoded, err := json.Marshal(metric)
			if err != nil {
				return nil, nil, err
			}
			series["metric"] = encoded
		}
		out = append(out, series)
	}
	encodedResult, err := json.Marshal(out)
	if err != nil {
		return nil, nil, err
	}
	data["result"] = encodedResult
	if top["data"], err = json.Marshal(data); err != nil {
		return nil, nil, err
	}
	encoded, err := json.Marshal(top)
	return encoded, times, err
}

// rawRowsQuery is the query a raw-row metric evaluator sends for base: base
// with the lines its unpack_json reads marked, or base when there is nothing
// to mark.
func (j *jsonErrorCheck) rawRowsQuery(base string) string {
	if j == nil {
		return base
	}
	spec, tag := j.markSpec()
	marked, _ := jsonMarkedTexts.mark(base, true, tag, spec.MarkRows)
	return marked
}

// rawRowHead reads a raw row's time, stream and level, and whether the row
// carries the mark. A checked request reads them in one pass over the row's
// keys, so the mark costs one key comparison per row instead of a lookup of
// its own, wherever VictoriaLogs places the field; a request without a check
// looks the three fields up as before. The first of a repeated key wins, as in
// a lookup, and a field that is not a string reads as absent.
func (j *jsonErrorCheck) rawRowHead(v *fj.Value) (rawTS, stream, level []byte, marked bool) {
	if j == nil {
		return v.GetStringBytes("_time"), v.GetStringBytes("_stream"), v.GetStringBytes("level"), false
	}
	o, err := v.Object()
	if err != nil {
		return nil, nil, nil, false
	}
	var seen uint8
	o.Visit(func(k []byte, kv *fj.Value) {
		switch string(k) {
		case "_time":
			if seen&1 == 0 {
				seen |= 1
				rawTS = rawRowString(kv)
			}
		case "_stream":
			if seen&2 == 0 {
				seen |= 2
				stream = rawRowString(kv)
			}
		case "level":
			if seen&4 == 0 {
				seen |= 4
				level = rawRowString(kv)
			}
		case jsonErrorField:
			marked = true
		}
	})
	return rawTS, stream, level, marked
}

func rawRowString(v *fj.Value) []byte {
	if v.Type() != fj.TypeString {
		return nil
	}
	b, _ := v.StringBytes()
	return b
}

// takeRawRowMark drops the mark from a raw row that carries it and records the
// row's time; exempt is true for a row the read's filters dropped and kept only
// for the check (logsql.JSONMark: a line cut inside its object), which counts
// nowhere.
func (j *jsonErrorCheck) takeRawRowMark(v *fj.Value, ts int64) (exempt bool) {
	exempt = string(v.GetStringBytes(jsonErrorField)) == jsonExemptMark
	v.Del(jsonErrorField)
	t := time.Unix(0, ts)
	j.addRawHit(jsonErrorHit{from: t, to: t.Add(time.Nanosecond)})
	return exempt
}

// jsonExemptMark is the mark of a raw row the read's filters dropped and kept for the check only (takeRawRowMark).
const jsonExemptMark = "2"

// takeRawRowEntry is takeRawRowMark for a decoded row; marked is false for a row without the mark.
func (j *jsonErrorCheck) takeRawRowEntry(entry map[string]interface{}, ts int64) (marked, exempt bool) {
	if j == nil {
		return false, false
	}
	mark, ok := entry[jsonErrorField]
	if !ok {
		return false, false
	}
	delete(entry, jsonErrorField)
	t := time.Unix(0, ts)
	j.addRawHit(jsonErrorHit{from: t, to: t.Add(time.Nanosecond)})
	return true, mark == jsonExemptMark
}

// takeMarkedRow takes the mark off a raw row that carries one (marked) and decides the check on it; skip is true for a
// row the read keeps for the check only, which the caller counts nowhere.
func (p *Proxy) takeMarkedRow(ctx context.Context, j *jsonErrorCheck, v *fj.Value, ts int64, marked bool) (skip bool, err error) {
	if !marked {
		return false, nil
	}
	skip = j.takeRawRowMark(v, ts)
	return skip, p.decideOnMark(ctx)
}

// takeMarkedEntry is takeMarkedRow for a decoded row.
func (p *Proxy) takeMarkedEntry(ctx context.Context, j *jsonErrorCheck, entry map[string]interface{}, ts int64) (skip bool, err error) {
	marked, skip := j.takeRawRowEntry(entry, ts)
	if !marked {
		return false, nil
	}
	return skip, p.decideOnMark(ctx)
}

// decideOnMark runs the request's check on the marks a raw-row read has met, as soon as it meets one, so that a
// request Loki fails ends at the first failing line it reads instead of after the whole read (the read can reach
// the buffered-body limit first, which answered a 500 where Loki answers its 400). It sends no request the end of
// the read would not: the marks are confirmed against the same lookup budget, one lookup per distinct marked row
// at most as before, and a mark Loki does not fail on costs the lookup it always cost. Loki's error is written
// through the check's writer, which also stops the request's other reads, and is returned: the read ends with the
// typed error the check decided, so the handler's own error layer records the 400 and not an internal failure.
// It returns nil while the check has not failed.
func (p *Proxy) decideOnMark(ctx context.Context) error {
	c := unwrapCheckFrom(ctx)
	if c == nil || c.jsonErr() == nil || c.writer == nil {
		return nil
	}
	l := c.writer
	l.mu.Lock()
	defer l.mu.Unlock()
	l.decide()
	if l.err != nil {
		return l.err
	}
	if l.backendErr != nil {
		return l.backendErr
	}
	return nil
}

// confirmAnswer confirms the marks of one stats answer: whether a row Loki
// fails on is among them (the error is kept for the request's decision).
func (j *jsonErrorCheck) confirmAnswer(ctx context.Context, p *Proxy, c *unwrapCheck, hits []jsonErrorHit) bool {
	f, ok := j.confirmHits(ctx, p, c, hits)
	if ok {
		j.addFound(f)
	}
	return ok
}

// confirm returns Loki's error for the request: the earliest failing row among
// the stats answers' confirmed marks and the raw rows' marks, or nil. It runs
// whenever the writer decides before the answer went out, on the raw hits not
// looked up yet; once it found an error, that error stands.
func (j *jsonErrorCheck) confirm(ctx context.Context, p *Proxy, c *unwrapCheck) *orderedJSONPipelineError {
	if j.stopEarly != nil {
		// The early read of the first window (startJSONEarlyOldest) decides only while the metric's read runs: once
		// the writer decides, that read answered (its marks confirmed as they came) or the early read found the error.
		j.stopEarly()
	}
	j.mu.Lock()
	if j.err != nil {
		defer j.mu.Unlock()
		return j.err
	}
	raw := append([]jsonErrorHit(nil), j.rawHits[j.confirmedRaw:]...)
	j.confirmedRaw = len(j.rawHits)
	j.mu.Unlock()
	if len(raw) > 0 {
		if f, ok := j.confirmHits(ctx, p, c, raw); ok {
			j.addFound(f)
		}
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	for _, f := range j.found {
		if j.err == nil || f.ts < j.errTS || f.ts == j.errTS && f.err.message < j.err.message {
			j.err, j.errTS = f.err, f.ts
		}
	}
	return j.err
}

// confirmHits returns the earliest failing row the lookups of hits find, in
// the order of the hits' spans.
func (j *jsonErrorCheck) confirmHits(ctx context.Context, p *Proxy, c *unwrapCheck, hits []jsonErrorHit) (jsonFoundError, bool) {
	hits = append([]jsonErrorHit(nil), hits...)
	sort.SliceStable(hits, func(a, b int) bool { return hits[a].from.Before(hits[b].from) })
	seen := map[string]bool{}
	for _, h := range hits {
		for i := range j.probes {
			probe := &j.probes[i]
			from, to, last := c.jsonWindows(probe)
			// A raw read is unordered. A mark in the first window can be
			// confirmed at its timestamp. For a later mark, keep the prefix
			// so jsonLookup checks the first window and then searches up to
			// the mark in time order. Stats hits already delimit their buckets.
			raw := !h.from.IsZero() && h.to.Sub(h.from) == time.Nanosecond
			if !h.from.IsZero() {
				if raw && !c.jsonVisible(h.from.UnixNano(), probe, last) {
					continue
				}
				if h.from.After(from) && (!raw || h.from.Before(from.Add(probe.window))) {
					from = h.from
				}
				if h.to.Before(to) {
					to = h.to
				}
			}
			if !to.After(from) {
				continue
			}
			key := probe.plan.fetchQuery + "\x00" + probe.tailText + "\x00" + from.String() + "\x00" + to.String()
			if seen[key] {
				continue
			}
			seen[key] = true
			j.mu.Lock()
			prev, done := j.looked[key]
			j.mu.Unlock()
			if done {
				if prev.ok {
					return prev.found, true
				}
				continue
			}
			if int64(j.lookups.Add(1)) > j.Value(limitspec.JSONErrorLookups) { // -json-error-check-max-lookups
				j.noteBound(limitspec.JSONErrorLookups)
				j.setUnsure()
				return jsonFoundError{}, false
			}
			f, ok, err := c.jsonLookup(ctx, p, probe, from, to, raw)
			if errors.Is(err, errJSONLookupUnbuilt) {
				j.setUnsure() // no lookup to send: the marks stay unconfirmed
				continue
			}
			if err != nil {
				j.setFailure(err)
				return jsonFoundError{}, false
			}
			j.mu.Lock()
			if j.looked == nil {
				j.looked = map[string]jsonLookedSpan{}
			}
			j.looked[key] = jsonLookedSpan{found: f, ok: ok}
			j.mu.Unlock()
			if ok {
				return f, true
			}
		}
	}
	return jsonFoundError{}, false
}

// errJSONLookupUnbuilt is a lookup the proxy could not write for a probe.
var errJSONLookupUnbuilt = errors.New("json parser error lookup not built")

func (j *jsonErrorCheck) setUnsure() {
	j.mu.Lock()
	j.unsure = true
	j.mu.Unlock()
}

func (j *jsonErrorCheck) setFailure(err error) {
	j.mu.Lock()
	if j.failure == nil {
		j.failure = err
	}
	j.mu.Unlock()
}

// backendFailure is the lookup failure the request answers, once no row
// confirmed Loki's error.
func (j *jsonErrorCheck) backendFailure() error {
	if j == nil {
		return nil
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return nil
	}
	return j.failure
}

// uncertain reports an answer whose marks were not all confirmed.
func (j *jsonErrorCheck) uncertain() bool {
	if j == nil {
		return false
	}
	j.mu.Lock()
	defer j.mu.Unlock()
	return j.unsure || j.failure != nil
}

// jsonWindows returns the data time Loki evaluates for probe, as VictoriaLogs
// bounds [from, to), and the last evaluation time.
func (c *unwrapCheck) jsonWindows(probe *jsonErrorProbe) (from, to, last time.Time) {
	last = c.start
	if !c.instant && c.step > 0 && !c.end.Before(c.start) {
		last = c.start.Add(c.end.Sub(c.start) / c.step * c.step)
	}
	// Loki's window is left-open, right-closed; VictoriaLogs' end is exclusive.
	return c.start.Add(-probe.offset - probe.window).Add(time.Nanosecond), last.Add(-probe.offset).Add(time.Nanosecond), last
}

// jsonVisible reports whether a line at data time ts is in a window Loki
// evaluates for probe.
func (c *unwrapCheck) jsonVisible(ts int64, probe *jsonErrorProbe, last time.Time) bool {
	ts += int64(probe.offset)
	if c.instant || c.step <= 0 {
		return ts > c.start.Add(-probe.window).UnixNano() && ts <= c.start.UnixNano()
	}
	return orderedJSONSampleVisible(ts, c.start.UnixNano(), last.UnixNano(), int64(c.step), int64(probe.window))
}

// jsonLookup reads the stored rows of probe's selection in [from, to) that
// VictoriaLogs cannot vouch for, and returns Loki's error for the earliest one
// Loki fails on. A page of rows that holds none the plan and its tail keep while
// rows past it are unread does not end the lookup: the census of the span decides
// (jsonCensus), or, where the census cannot group the rows, the next pages, each a
// lookup of the request's budget (-json-error-check-max-lookups). Past the budget
// the marks stay unconfirmed.
func (c *unwrapCheck) jsonLookup(ctx context.Context, p *Proxy, probe *jsonErrorProbe, from, to time.Time, raw bool) (jsonFoundError, bool, error) {
	base, run, err := c.jsonLookupBase(ctx, p, probe)
	if err != nil {
		return jsonFoundError{}, false, err
	}
	_, _, last := c.jsonWindows(probe)
	spec, _ := c.jsonErr().markSpec()
	// The oldest failing row of the span's first window, without sorting the span: when the plan and its tail keep
	// it, it is the earliest kept row of the span. A span of one instant (a raw row's mark) is read by the page alone.
	chunkEnd := from.Add(probe.window)
	if !chunkEnd.Before(to) {
		chunkEnd = to
	}
	outcome := jsonOldestUnknown
	if to.Sub(from) > time.Nanosecond {
		var found jsonFoundError
		found, outcome, err = c.jsonOldest(ctx, p, probe, run, base, from, chunkEnd, last, !raw)
		if err != nil || outcome == jsonOldestKept {
			return found, outcome == jsonOldestKept, err
		}
		if outcome == jsonOldestNone && chunkEnd.Equal(to) {
			return jsonFoundError{}, false, nil // no failing row in the span
		}
	}
	if _, grouped := probe.censusReads(); grouped && outcome == jsonOldestDropped && chunkEnd.Before(to) {
		// A census past -json-error-check-census-rows answers as without it: one read that stops past the bound
		// tells, before any page or census read is sent. A span of one window (a stats bucket's) is paged as before.
		if over, err := c.jsonCensusOver(ctx, p, spec, base, from, to); err != nil || over {
			return jsonFoundError{}, false, err
		}
	}
	// The phase is no label: the lookup drops it with its own fields.
	limit := int(c.jsonErr().Value(limitspec.JSONErrorLookupRows))
	query, ok := spec.Lookup(base, limit, "__lvp_window_phase")
	if !ok {
		return jsonFoundError{}, false, errJSONLookupUnbuilt
	}
	for page := 0; ; page++ {
		if page > 0 && int64(c.jsonErr().lookups.Add(1)) > c.jsonErr().Value(limitspec.JSONErrorLookups) { // -json-error-check-max-lookups
			c.jsonErr().noteBound(limitspec.JSONErrorLookups)
			return jsonFoundError{}, false, errJSONLookupUnbuilt
		}
		found, ok, read, err := c.jsonLookupPage(ctx, p, probe, run, query, from, to, last)
		if err != nil || ok {
			return found, ok, err
		}
		if read.rows < limit {
			return jsonFoundError{}, false, nil
		}
		if reads, grouped := probe.censusReads(); grouped && page == 0 {
			// A full page the plan and its tail keep none of: the census decides on every failing line of the span.
			if int64(c.jsonErr().lookups.Add(1)) > c.jsonErr().Value(limitspec.JSONErrorLookups) {
				c.jsonErr().noteBound(limitspec.JSONErrorLookups)
				return jsonFoundError{}, false, errJSONLookupUnbuilt
			}
			return c.jsonCensus(ctx, p, probe, run, spec, base, reads, from, to, last)
		}
		if read.first == read.last {
			return jsonFoundError{}, false, errJSONLookupUnbuilt // a full page of one instant: no next page reads past it
		}
		// The next page starts at the page's last instant again: rows of that instant past the limit are not read
		// yet, and one of them can be the failing row the tail keeps. The rows of it read again were dropped.
		from = time.Unix(0, read.last)
	}
}

// jsonLookupBase is the read the lookups of probe filter: the plan's stats query with its level restriction and, for a
// step longer than the range, the window phase filter, and the run of probe's tail (nil without one).
func (c *unwrapCheck) jsonLookupBase(ctx context.Context, p *Proxy, probe *jsonErrorProbe) (string, *templatePipelineRun, error) {
	plan := probe.plan
	base, err := p.translateQueryWithContext(ctx, plan.statsQuery())
	if err != nil {
		return "", nil, errJSONLookupUnbuilt
	}
	base += plan.levelRestriction()
	if !c.instant && c.step > probe.window {
		// Only the lines inside a window count; the phase is no label.
		base = withWindowPhaseFilter(ctx, base, c.start.Add(-probe.offset), c.step, probe.window)
	}
	var run *templatePipelineRun
	if len(probe.tail) > 0 {
		if run, err = newTemplatePipelineRun(ctx, probe.tail); err != nil {
			return "", nil, err
		}
	}
	return base, run, nil
}

// jsonOldest reads the oldest failing row of [from, to) (logsql JSONMark.Oldest: one row, no sort of the span) and
// decides on it: kept, when the plan and its tail keep it with its error (no failing row of the span is older, so
// found is Loki's error for the earliest kept one); dropped, when Loki fails on it and the plan or the tail drops it;
// none, for a span without a failing row; unknown otherwise (Loki parses it, it is in no window, the answer does not
// read). The request reads each probe's span once.
func (c *unwrapCheck) jsonOldest(ctx context.Context, p *Proxy, probe *jsonErrorProbe, run *templatePipelineRun, base string, from, to, last time.Time, resolveTies bool) (jsonFoundError, jsonOldestOutcome, error) {
	key := probe.plan.fetchQuery + "\x00" + probe.tailText + "\x00" + from.String() + "\x00" + to.String()
	j := c.jsonErr()
	j.mu.Lock()
	prev, done := j.oldest[key]
	j.mu.Unlock()
	if done {
		return prev.found, prev.outcome, nil
	}
	spec, _ := j.markSpec()
	query, built := spec.Oldest(base, censusRowField, "__lvp_window_phase")
	if !built {
		return jsonFoundError{}, jsonOldestUnknown, nil
	}
	var found jsonFoundError
	outcome := jsonOldestUnknown
	err := c.jsonCensusRead(ctx, p, query, from, to, func(line map[string]any) (bool, error) {
		raw, listed := line[censusRowField].(string)
		if listed && raw == "" {
			outcome = jsonOldestNone
			return false, nil
		}
		var fields map[string]any
		if json.Unmarshal([]byte(raw), &fields) != nil {
			return false, nil
		}
		row := censusRowStrings(fields)
		ts, parsed := parseFlexibleUnixNanos(row["_time"])
		if !parsed || !c.jsonVisible(ts, probe, last) {
			return false, nil
		}
		labels, dropped := p.orderedJSONRowErrorDecision(ctx, probe.plan, row)
		if labels == nil {
			if dropped {
				outcome = jsonOldestDropped
			}
			return false, nil
		}
		if run != nil {
			var keep bool
			var ferr error
			if labels, keep, ferr = formatErrorLabels(run, row["_msg"], ts, labels); ferr != nil {
				return false, ferr
			}
			if !keep || labels[errorLabel] == "" {
				outcome = jsonOldestDropped
				return false, nil
			}
		}
		found, outcome = jsonFoundError{ts: ts, err: lokiPipelineError(labels)}, jsonOldestKept
		return false, nil
	})
	if err != nil {
		return jsonFoundError{}, jsonOldestUnknown, err
	}
	if outcome == jsonOldestKept {
		// For an unordered raw mark, this row already proves a failure at
		// the first step. Do not fetch a second series at the same instant
		// or populate the tie-resolved cache used by the stats route.
		if !resolveTies {
			return found, outcome, nil
		}
		// Rows of other streams may share its instant, and the row the stats read returns is any of them: the lookup
		// page of that one instant picks among them as a lookup does.
		if page, built := spec.Lookup(base, int(j.Value(limitspec.JSONErrorLookupRows)), "__lvp_window_phase"); built {
			at := time.Unix(0, found.ts)
			f, ok, _, err := c.jsonLookupPage(ctx, p, probe, run, page, at, at.Add(time.Nanosecond), last)
			if err != nil {
				return jsonFoundError{}, jsonOldestUnknown, err
			}
			if ok {
				found = f
			}
		}
	}
	j.mu.Lock()
	if j.oldest == nil {
		j.oldest = map[string]jsonOldestSpan{}
	}
	j.oldest[key] = jsonOldestSpan{found: found, outcome: outcome}
	j.mu.Unlock()
	return found, outcome, nil
}

// jsonOldestOutcome is what the oldest failing row of a span decides (jsonOldest).
type jsonOldestOutcome uint8

const (
	jsonOldestUnknown jsonOldestOutcome = iota
	jsonOldestNone
	jsonOldestDropped
	jsonOldestKept
)

// jsonOldestSpan is the answer of one oldest-row read (jsonOldest).
type jsonOldestSpan struct {
	found   jsonFoundError
	outcome jsonOldestOutcome
}

// jsonCensusOver reports whether [from, to) holds more failing lines that open a JSON object than
// -json-error-check-census-rows, with one read that stops past the bound (logsql JSONMark.FailingObjectTimes). Past it
// the census could not decide, so the marks stay unconfirmed at once (overCensus) and the request answers as without
// the census. Like the oldest-row read, it is part of its lookup: the budget counts the lookup and its later pages.
func (c *unwrapCheck) jsonCensusOver(ctx context.Context, p *Proxy, spec logsql.JSONMark, base string, from, to time.Time) (bool, error) {
	bound := int(c.jsonErr().Value(limitspec.JSONErrorCensusRows))
	query, ok := spec.FailingObjectTimes(base, bound+1, "__lvp_window_phase")
	if !ok {
		return true, errJSONLookupUnbuilt
	}
	n := 0
	if err := c.jsonCensusRead(ctx, p, query, from, to, func(map[string]any) (bool, error) {
		n++
		return n <= bound, nil
	}); err != nil {
		return true, err
	}
	if n > bound {
		return true, c.jsonErr().overCensus()
	}
	return false, nil
}

// labelFormatReadsRow is whether a label_format writes a value from the line or the time of its row (__line__,
// __timestamp__): two lines with one label set can then get other labels.
func labelFormatReadsRow(stage *logqlpkg.LabelFormatStage) bool {
	for _, f := range stage.Formats {
		if f.Rename {
			continue
		}
		if tmpl := logqlpkg.ParseLineTemplate(f.Value); tmpl == nil || slices.Contains(tmpl.Funcs, "__line__") || slices.Contains(tmpl.Funcs, "__timestamp__") {
			return true
		}
	}
	return false
}

// censusRowField is the field of a census group that holds its oldest row (FailingGroups).
const censusRowField = "__lvp_row"

// censusReads are the labels the plan's stages after the parser and its tail decide on (filters, drop and keep
// matchers, template and rename sources): the census groups the failing lines that open no JSON object by the stored
// fields that give those labels (jsonCensus). The parser extracts nothing of such a line, so its labels are its stored
// fields, and every line of a group is kept or dropped alike. grouped is false when the decision reads more than such
// labels: the line (a line filter, a second parser, a template of the line or time), every label (a template that
// reads the map), or the level the proxy derives from the line (detected_level).
func (probe *jsonErrorProbe) censusReads() (reads []string, grouped bool) {
	if probe.tailLine || probe.tailReadsAll || len(probe.plan.preLevelFilters) > 0 {
		return nil, false
	}
	reads = append(reads, probe.tailReads...)
	parsed := false
	for _, stage := range probe.plan.stages {
		switch {
		case stage.parser && !parsed:
			parsed = true
		case !parsed:
		case stage.parser, stage.unpack, stage.jsonField != "", stage.line != nil:
			return nil, false
		case stage.filter != nil:
			reads = append(reads, stage.filter.Field)
		default:
			for _, m := range stage.match {
				reads = append(reads, m.Field)
			}
		}
	}
	for _, name := range reads {
		if name == detectedLevelLabel || strings.HasPrefix(name, "__") {
			return nil, false
		}
	}
	return reads, true
}

// censusGroupFields are the fields the census groups by: the stored level and every listed field the proxy exposes
// under a label of reads (orderedJSONBaseLabels, stream fields included), so the labels a decision reads are one per
// group. Not the stream: the groups follow the values the stages read, not how many streams fail, and each group's
// oldest row carries its own stream labels for the error's series.
func (p *Proxy) censusGroupFields(names []string, reads []string) []string {
	fields := []string{"level"}
	exposures := map[string][]metadataFieldExposure{}
	for _, name := range names {
		if isVLInternalField(name) || name == "_stream_id" || slices.Contains(fields, name) {
			continue
		}
		for _, exposure := range p.metadataFieldExposuresCached(name, exposures) {
			if slices.Contains(reads, exposure.name) || slices.Contains(reads, exposure.name+extractedSuffix) {
				fields = append(fields, name)
				break
			}
		}
	}
	return fields
}

// jsonCensus returns Loki's error for the earliest failing line of [from, to) the plan and its tail keep, when a
// lookup page held none (jsonLookup), with three reads instead of every page. The failing lines that open no JSON
// object give the parser nothing, so their labels are their stored fields: VictoriaLogs lists their field names
// (FailingFieldNames) and groups them by the fields that give the labels the plan and the tail read (censusReads,
// censusGroupFields, FailingGroups), each group with its oldest line, and the plan and the tail decide each group on
// that line. The lines that open an object (a line cut inside it: Loki's parser reads keys before it
// fails) are read oldest first (FailingObjects) and decided one by one, up to the first kept one or the earliest
// group's line. More groups or lines than -json-error-check-census-rows leave the marks unconfirmed (overCensus).
func (c *unwrapCheck) jsonCensus(ctx context.Context, p *Proxy, probe *jsonErrorProbe, run *templatePipelineRun, spec logsql.JSONMark, base string, reads []string, from, to, last time.Time) (jsonFoundError, bool, error) {
	bound := int(c.jsonErr().Value(limitspec.JSONErrorCensusRows))
	listed, ok := spec.FailingFieldNames(base, "__lvp_window_phase")
	if !ok {
		return jsonFoundError{}, false, errJSONLookupUnbuilt
	}
	var names []string
	err := c.jsonCensusRead(ctx, p, listed, from, to, func(line map[string]any) (bool, error) {
		if len(names) >= bound {
			return false, c.jsonErr().overCensus()
		}
		if name, _ := line["name"].(string); name != "" {
			names = append(names, name)
		}
		return true, nil
	})
	if err != nil {
		return jsonFoundError{}, false, err
	}
	groups, ok := spec.FailingGroups(base, p.censusGroupFields(names, reads), censusRowField, bound+1, "__lvp_window_phase")
	if !ok {
		return jsonFoundError{}, false, errJSONLookupUnbuilt
	}
	objects, ok := spec.FailingObjects(base, bound+1, "__lvp_window_phase")
	if !ok {
		return jsonFoundError{}, false, errJSONLookupUnbuilt
	}
	var best jsonFoundError
	have := false
	decide := func(row map[string]string, group bool) (bool, error) {
		ts, ok := parseFlexibleUnixNanos(row["_time"])
		if !ok || group && !c.jsonVisible(ts, probe, last) {
			return false, errJSONLookupUnbuilt // a row the census cannot place: no decision for its group
		}
		if !c.jsonVisible(ts, probe, last) {
			return false, nil // a line in no window gives Loki no sample
		}
		labels, dropped := p.orderedJSONRowErrorDecision(ctx, probe.plan, row)
		if labels == nil {
			if group && !dropped {
				// The oldest line of the group makes no failing sample for a reason of its own (Loki's parser takes
				// it, it is too large): it tells nothing of the group's other lines.
				return false, errJSONLookupUnbuilt
			}
			return false, nil
		}
		if run != nil {
			var keep bool
			var err error
			if labels, keep, err = formatErrorLabels(run, row["_msg"], ts, labels); err != nil {
				return false, err
			}
			if !keep || labels[errorLabel] == "" {
				return false, nil
			}
		}
		if !have || ts < best.ts {
			best, have = jsonFoundError{ts: ts, err: lokiPipelineError(labels)}, true
		}
		return true, nil
	}
	n := 0
	err = c.jsonCensusRead(ctx, p, groups, from, to, func(line map[string]any) (bool, error) {
		if n++; n > bound {
			return false, c.jsonErr().overCensus()
		}
		raw, _ := line[censusRowField].(string)
		var row map[string]any
		if json.Unmarshal([]byte(raw), &row) != nil {
			return false, errJSONLookupUnbuilt
		}
		_, err := decide(censusRowStrings(row), true)
		return true, err
	})
	if err != nil {
		return jsonFoundError{}, false, err
	}
	n = 0
	err = c.jsonCensusRead(ctx, p, objects, from, to, func(line map[string]any) (bool, error) {
		row := censusRowStrings(line)
		if ts, ok := parseFlexibleUnixNanos(row["_time"]); ok && have && ts >= best.ts {
			return false, nil // later than the earliest kept line already found
		}
		if n++; n > bound {
			return false, c.jsonErr().overCensus()
		}
		kept, err := decide(row, false)
		return !kept, err // the lines come oldest first: the first kept one is the earliest
	})
	if err != nil {
		return jsonFoundError{}, false, err
	}
	return best, have, nil
}

// overCensus is a census past -json-error-check-census-rows: like a lookup past the lookup budget, the marks stay
// unconfirmed (each route answers as it did before the census: the JSON route without the error, the template route
// its prefix's error), never an error of its own, and the bound's hit is counted.
func (j *jsonErrorCheck) overCensus() error {
	j.noteBound(limitspec.JSONErrorCensusRows)
	return errJSONLookupUnbuilt
}

// censusRowStrings is a census row's fields as strings, as a lookup row reads them.
func censusRowStrings(in map[string]any) map[string]string {
	out := make(map[string]string, len(in))
	for k, v := range in {
		switch t := v.(type) {
		case string:
			out[k] = t
		case nil:
		default:
			b, _ := json.Marshal(t)
			out[k] = string(b)
		}
	}
	return out
}

// jsonCensusRead sends one census read of [from, to) and hands each answer row to each, until it returns false.
func (c *unwrapCheck) jsonCensusRead(ctx context.Context, p *Proxy, query string, from, to time.Time, each func(map[string]any) (bool, error)) error {
	params := url.Values{"query": {query}, "start": {from.UTC().Format(time.RFC3339Nano)}, "end": {to.UTC().Format(time.RFC3339Nano)}}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 8<<20)
	for scanner.Scan() {
		var line map[string]any
		if json.Unmarshal(scanner.Bytes(), &line) != nil {
			continue
		}
		more, err := each(line)
		if err != nil || !more {
			return err
		}
	}
	return scanner.Err()
}

// jsonLookupRead is what one lookup page read: its rows and the times of its first and last one.
type jsonLookupRead struct {
	rows        int
	first, last int64
}

// jsonLookupPage sends one lookup page of [from, to) and returns Loki's error for the earliest row Loki fails on: a
// row the plan fails that the probe's tail, run over it, keeps with its error.
func (c *unwrapCheck) jsonLookupPage(ctx context.Context, p *Proxy, probe *jsonErrorProbe, run *templatePipelineRun, query string, from, to, last time.Time) (jsonFoundError, bool, jsonLookupRead, error) {
	var read jsonLookupRead
	params := url.Values{"query": {query}, "start": {from.UTC().Format(time.RFC3339Nano)}, "end": {to.UTC().Format(time.RFC3339Nano)}}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return jsonFoundError{}, false, read, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return jsonFoundError{}, false, read, p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 8<<20)
	for scanner.Scan() {
		var row map[string]string
		if json.Unmarshal(scanner.Bytes(), &row) != nil {
			continue
		}
		ts, ok := parseFlexibleUnixNanos(row["_time"])
		if !ok {
			continue
		}
		if read.rows == 0 {
			read.first = ts
		}
		read.rows, read.last = read.rows+1, ts
		if !c.jsonVisible(ts, probe, last) {
			continue
		}
		labels := p.orderedJSONRowErrorLabels(ctx, probe.plan, row)
		if labels == nil {
			continue
		}
		if run != nil {
			var keep bool
			if labels, keep, err = formatErrorLabels(run, row["_msg"], ts, labels); err != nil {
				return jsonFoundError{}, false, read, err
			}
			if !keep || labels[errorLabel] == "" {
				continue
			}
		}
		return jsonFoundError{ts: ts, err: lokiPipelineError(labels)}, true, read, nil
	}
	if err := scanner.Err(); err != nil {
		return jsonFoundError{}, false, read, err
	}
	return jsonFoundError{}, false, read, nil
}

// orderedJSONRowPipelineError is Loki's pipeline error for a stored row the
// plan evaluates, or nil when Loki makes no failing sample of it.
func (p *Proxy) orderedJSONRowPipelineError(ctx context.Context, plan *orderedJSONMetricPlan, row map[string]string) *orderedJSONPipelineError {
	if labels := p.orderedJSONRowErrorLabels(ctx, plan, row); labels != nil {
		return lokiPipelineError(labels)
	}
	return nil
}

// formatErrorLabels runs a probe's tail (withoutFormatTail) over a failing row's labels and line, with the shared
// template evaluator: Loki's pipeline runs it on a line its parser rejected, so the series its error names holds what
// its label_format stages write, and a filter of it reads those labels (recorded Loki answers:
// parser_error_failfast_loki_diff_test.go). A rename moves its source's value and writes nothing when the source is
// absent; a template writes its label even when it renders empty. keep is false when a filter drops the row. A
// template limit or a canceled request fails the lookup.
func formatErrorLabels(run *templatePipelineRun, line string, ts int64, labels map[string]string) (map[string]string, bool, error) {
	e := &templatePipelineEntry{ts: strconv.FormatInt(ts, 10), ns: ts, line: line, labels: make(map[string]templateLabel, len(labels))}
	for name, value := range labels {
		e.labels[name] = templateLabel{value: value}
	}
	keep, err := run.apply(e)
	if err != nil || !keep {
		return nil, false, err
	}
	return e.flat(), true, nil
}

// orderedJSONRowErrorLabels is the labels of the failing sample Loki makes of a stored row the plan evaluates, or nil
// when it makes none.
func (p *Proxy) orderedJSONRowErrorLabels(ctx context.Context, plan *orderedJSONMetricPlan, row map[string]string) map[string]string {
	labels, _ := p.orderedJSONRowErrorDecision(ctx, plan, row)
	return labels
}

// orderedJSONRowErrorDecision is orderedJSONRowErrorLabels with why it makes no failing sample: dropped is true only
// when a stage of the plan drops the failing row (a decision on its labels), false when the parser accepts the line,
// the row is too large to evaluate, the level filters drop it, or VictoriaLogs keeps no line of it.
func (p *Proxy) orderedJSONRowErrorDecision(ctx context.Context, plan *orderedJSONMetricPlan, row map[string]string) (labels map[string]string, dropped bool) {
	dropIngestUnpackedFields(row)
	desc := p.logQueryStreamDescriptor(p.labelsFor(ctx), row["_stream"], row["level"], map[string]map[string]string{}, map[string]cachedLogQueryStreamDescriptor{})
	base, err := p.orderedJSONBaseLabels(row, desc, map[string][]metadataFieldExposure{})
	if err != nil {
		return nil, false
	}
	if stored, stream := row["level"], desc.streamLabels["level"]; stored != "" && stream != "" && stored != stream {
		// A level the line was pushed with beside a level stream label: VictoriaLogs' row holds the line's value and
		// its stream the label's, and Loki's failing sample names the line's level_extracted.
		base["level"+extractedSuffix] = stored
	}
	if !p.acceptJSONErrorLevel(plan, base, row, desc) {
		return nil, false
	}
	if plan.unpacksLine() && isVLMissingMsg(row["_msg"], p.defaultMsgValue()) {
		// VictoriaLogs keeps no line for an empty one or for a JSON object it unpacked at ingest (a Loki push):
		// Loki's unpack fails on neither.
		return nil, false
	}
	labels, keep, err := plan.processWithContext(ctx, row["_msg"], base, desc.finalLabels(), row)
	if err != nil || !keep || labels[errorLabel] == "" {
		return nil, err == nil && !keep
	}
	return labels, false
}

// acceptJSONErrorLevel prepares a candidate error series before the parser
// and its keep/drop stages run, including for the unparsed-line shortcut.
func (p *Proxy) acceptJSONErrorLevel(plan *orderedJSONMetricPlan, base, row map[string]string, desc cachedLogQueryStreamDescriptor) bool {
	levels := p.newLogRowLevels()
	if stored := row[detectedLevelLabel]; stored != "" && desc.streamLabels[detectedLevelLabel] == "" {
		// Loki's ingest keeps the detected_level a line was pushed with over the stream's level label (rule 1 of
		// deriveRowLevel), and the failing sample carries that one; the stream descriptor names the label's.
		base[detectedLevelLabel] = normalizedDetectedLevel([]byte(stored)).String()
	}
	if !plan.acceptDerivedLevel(base, &levels, row, desc) {
		return false
	}
	if base[detectedLevelLabel] == "" {
		// Loki's error names the failing sample's labels, which carry the level its ingest set under any
		// aggregation (detected_level="unknown" on a line that names none), though a sum by other labels drops it.
		withDerivedLevel(base, levels.stringRow(row, levels.streamLabels(row["_stream"], desc.streamLabels)), desc.streamLabels)
	}
	return true
}

// jsonStripResponse applies strip to a 200 stats answer; when the answer held
// marked groups, the marks are confirmed at once, and an answer whose marks
// Loki does not fail on is fetched again without them.
func (p *Proxy) jsonStripResponse(ctx context.Context, resp *http.Response, strip func([]byte) ([]byte, []jsonErrorHit, error), path string, sent url.Values) (*http.Response, bool, error) {
	if resp.StatusCode != http.StatusOK {
		return resp, false, nil
	}
	var hits []jsonErrorHit
	err := p.unwrapStripResponse(resp, func(body []byte) ([]byte, error) {
		out, h, err := strip(body)
		hits = h
		return out, err
	})
	if err != nil {
		return nil, false, err
	}
	if len(hits) == 0 {
		return resp, false, nil
	}
	if c := unwrapCheckFrom(ctx); c == nil || c.jsonErr() == nil || c.jsonErr().confirmAnswer(ctx, p, c, hits) || c.jsonErr().backendFailure() != nil {
		return resp, false, nil // Loki's error, or the lookup's failure, replaces the answer
	}
	_ = resp.Body.Close()
	resp, err = p.vlPostHTTP(context.WithValue(ctx, jsonErrorMarkOffKey{}, true), path, sent)
	return resp, true, err
}
