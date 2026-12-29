package proxy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"hash/maphash"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/grafana/jsonparser"
	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The line read of the logfmt series identity (lower.LogfmtIdentityLineStats): one stats read per bucket grid groups
// the rows by stream, stored level, stored detected_level and line, and each group is named once with Loki's logfmt
// reader (logfmtIdentityRowLabels), as the screened route names the rows it reads again. Where the selection stores no
// other field (rootStoredFieldsHeld) those four are everything a row's series depends on, so every group is named as
// Loki names its rows, with no unpack and no screen in VictoriaLogs. Groups that name one series are summed, the series
// limit is held on the merged series, and a group whose line names __error__ answers Loki's pipeline error.
//
// The read costs a group per distinct line of a bucket. Before it, a bounded count of the distinct groups of the span
// the stats extent cache does not hold (lower.LogfmtIdentityLineBound), added to the distinct groups it holds in the
// window, proves the assembled read holds at most the series limit of them (an upper bound: a group in both counts
// twice); a window with more (lines that differ while naming fewer series, such as text without pairs), a request
// without a series limit, or a bound that could not be read is answered by the screened read instead.
//
// A query written with logfmt flags (`--strict`, `--keep-empty`, logfmtIdentityStageOf) names each group with them, as
// Loki's reader reads them: under --strict the first pair it rejects answers its pipeline error, under --keep-empty a
// key with an empty value is a label. The screened read reads the line with VictoriaLogs' parser, which has neither, so
// such a query is answered by the line read alone: a window the line read does not take is not the route's. A window
// whose lines the flags all read as the bare stage does is answered by the line read too: it names each line exactly
// with or without the flags, in one read that shares its extent cache with the query without them, where the screened
// read would read every row it marks again.

// logfmtIdentityLineOp names the line read's decisions in the internal operation metrics.
const logfmtIdentityLineOp = "logfmt_identity_line_read"

// logfmtIdentityHeld is a span (from, to] whose stored fields the listings proved held (rootStoredFieldsHeld); the
// zero value holds none.
type logfmtIdentityHeld struct{ from, to time.Time }

// covers reports whether the span (from, to] lies within the proved one.
func (h logfmtIdentityHeld) covers(from, to time.Time) bool {
	return !h.to.IsZero() && !from.Before(h.from) && !to.After(h.to)
}

// logfmtIdentitySpan is the span (from, to] of a read's window its stats extent cache does not hold; read is false
// for a window it holds whole (logfmtIdentityUncovered).
type logfmtIdentitySpan struct {
	from, to time.Time
	read     bool
}

// smaller reports whether s leaves less of the window to read than o.
func (s logfmtIdentitySpan) smaller(o logfmtIdentitySpan) bool {
	switch {
	case !o.read:
		return false
	case !s.read:
		return true
	}
	return s.to.Sub(s.from) < o.to.Sub(o.from)
}

// fetchLogfmtIdentityLines answers the window (fetchStart, fetchEnd] with the line read. done is false when the
// screened read answers it instead, with the span the listings already proved (the screened read does not list it
// again); ok is false (with done) for a window the route does not answer. A window the screened read's extent cache
// holds more of than the line read's (screened, its span still to read) stays with the screened read, so a window
// the bound once sent there is not listed and bounded again on every request.
func (p *Proxy) fetchLogfmtIdentityLines(ctx context.Context, plan *queryplan.Plan, stage *logqlpkg.ParserStage, spec bareParserMetricCompatSpec, grid logfmtIdentityGrid, fetchStart, fetchEnd time.Time, bucket time.Duration, bytesFunc bool, screened logfmtIdentitySpan) (series map[string]manualSeriesSamples, ok, done bool, held logfmtIdentityHeld, err error) {
	// flagged: the screened read cannot answer the query, so every outcome but the line read declines the window.
	flagged := stage != logfmtIdentityStage
	lim := p.identityLineLimit(ctx, spec)
	if lim.limit <= 0 {
		p.recordLogfmtIdentityLine("unbounded", time.Time{})
		return nil, false, flagged, held, nil
	}
	selector, err := p.logfmtIdentitySelector(ctx, plan)
	if err != nil {
		return nil, false, flagged, held, nil
	}
	params := url.Values{}
	params.Set("query", logfmtIdentityLineText(selector, lower.LogfmtIdentityLineStats()...))
	setSlidingStatsRangeParams(params, fetchStart, fetchEnd, bucket)
	// A busy sum's settled buckets kept from earlier reads (logfmt_identity_fold_hours.go): only the buckets they do not
	// hold are read.
	var hours *identityFoldHours
	if lim.prefold {
		fold := identityLeafFoldOf(ctx)
		if hours = p.identityFoldHoursFor(ctx, fold, params, grid, fetchStart); hours != nil {
			fold.hoursRead = true
		}
	}
	// As the screened read: the listings and the bound read only what the stats extent cache does not hold; a sum whose
	// buckets are kept folded reads the span they do not hold, and its line read is neither assembled nor kept by the
	// stats extent cache (hours.lineSpan).
	from, to, read, heldGroups, none := hours.lineSpan()
	if hours == nil {
		from, to, read, heldGroups, none = p.logfmtIdentityUncoveredGroups(ctx, params, fetchStart, fetchEnd)
	} else {
		ctx = context.WithValue(ctx, statsExtentRequestKey{}, false)
	}
	if !flagged && read && screened.smaller(logfmtIdentitySpan{from, to, read}) {
		p.recordLogfmtIdentityLine("screened_held", time.Time{})
		return nil, false, false, held, nil
	}
	// The groups the extent cache holds in the window count against the limit with the uncovered span's: tails each
	// within it cannot grow the assembled read past it. A window held whole was bounded when its buckets were read, by
	// windows of their own: held past the limit together, it is the screened read's.
	if heldGroups > lim.limit && lim.level == nil {
		p.recordLogfmtIdentityLine("screened", time.Time{})
		if err := p.logfmtIdentityFlaggedSeriesProbe(ctx, plan, stage, spec, grid, fetchStart, fetchEnd, lim.limit); err != nil {
			return nil, true, true, held, err
		}
		return nil, false, flagged, held, nil
	}
	var early *logfmtIdentityEarlyRead
	if read && !hours.heldAll() {
		b := identityLineBound{selector: selector, params: params, from: from, to: to, heldGroups: heldGroups, early: none && hours.whole()}
		verdict := p.boundIdentityLines(ctx, lim, b, fetchStart, fetchEnd)
		early, held = verdict.early, verdict.held
		switch verdict.outcome {
		case identityLinesUnlisted:
			return nil, false, true, held, nil
		case identityLinesBoundFailed:
			return nil, false, flagged, held, nil
		case identityLinesScreened:
			if err := p.logfmtIdentityFlaggedSeriesProbe(ctx, plan, stage, spec, grid, fetchStart, fetchEnd, lim.limit); err != nil {
				return nil, true, true, held, err
			}
			return nil, false, flagged, held, nil
		}
	}
	read2 := identityLineRead{spec: spec, stage: stage, grid: grid, fetchStart: fetchStart, bucket: bucket, bytesFunc: bytesFunc, early: early, hours: hours}
	series, err = p.readIdentityLines(ctx, lim, params, read2)
	if err != nil {
		return nil, true, true, held, err
	}
	if lim.level != nil && (!lim.prefold || len(lim.answerBy) > 0) {
		return series, true, true, held, nil // the limit was held on the aggregation's groups, or the answer's series
	}
	series, err = capBucketSeriesForRequest(ctx, series, lim.limit)
	return series, true, true, held, err
}

// identityLineLimits is the series limit a line read holds and on what: the request's own series (level nil), or,
// for the leaf of a without aggregation past the line ceiling (identityLeafFold.streams), the aggregation's groups
// (level) with the request's limit as Loki holds it on the answer's series, so the window's distinct lines may pass it;
// prefold: a sum's lines are folded into those groups as they are named (its windows add up), any other aggregation's
// are kept apart and folded as the answer is built.
type identityLineLimits struct {
	limit   int
	level   *foldLevel
	prefold bool
	// answerBy are the levels folded above level (identityLeafFold.outer): the limit is then held on the answer's
	// series, the groups that remain after every level, not on level's groups (Loki counts the query's own series).
	answerBy []foldLevel
}

func (p *Proxy) identityLineLimit(ctx context.Context, spec bareParserMetricCompatSpec) identityLineLimits {
	lim := identityLineLimits{limit: p.resolvedMaxStatsQuerySeries(ctx)}
	run, _ := ctx.Value(queryStepsRunKey{}).(*queryStepsRun)
	if fold := identityLeafFoldOf(ctx); fold != nil && fold.streams && (run == nil || !run.inner) {
		l := foldLevelOf(fold.agg)
		lim.level = &l
		lim.prefold = fold.agg.Op == logqlpkg.VectorSum && (spec.funcName == "count_over_time" || spec.funcName == "bytes_over_time")
		lim.limit = p.requestQueryLimits(ctx).MaxQuerySeries
		lim.answerBy = fold.outer
	}
	return lim
}

// identityLineBound is what the bound of a line read counts: the uncovered span (from, to] of the line read's window,
// with heldGroups the groups the extent cache holds beside it; early starts the line read beside the bound (a cold
// window, nothing of it held).
type identityLineBound struct {
	selector   logsql.FilterExpr
	params     url.Values
	from, to   time.Time
	heldGroups int
	early      bool
}

// identityLinesOutcome is the bound's verdict on a line read.
type identityLinesOutcome int

const (
	identityLinesRead        identityLinesOutcome = iota // the line read answers the window
	identityLinesUnlisted                                // a stored field the canonical value does not hold: declined
	identityLinesBoundFailed                             // the bound could not be counted
	identityLinesScreened                                // past the limit: the screened read's
)

type identityLinesVerdict struct {
	outcome identityLinesOutcome
	early   *logfmtIdentityEarlyRead
	held    logfmtIdentityHeld
}

// boundIdentityLines counts the window's distinct lines against the limit, beside the listings of its stored fields
// (neither needs the other's answer, and a bound read for a window the listings turn away is a count that stops at
// the limit), with the line read started beside them when b.early.
func (p *Proxy) boundIdentityLines(ctx context.Context, lim identityLineLimits, b identityLineBound, fetchStart, fetchEnd time.Time) identityLinesVerdict {
	started := time.Now()
	budget := lim.limit - b.heldGroups
	if lim.level != nil {
		budget = max(budget, 1)
	}
	boundText := logfmtIdentityLineText(b.selector, lower.LogfmtIdentityLineBound(budget)...)
	boundByHour := logfmtIdentityLineText(b.selector, lower.LogfmtIdentityLineBoundByHour(budget)...)
	// A cold window starts its read beside them (logfmt_identity_early.go), kept only on their verdict: nothing of
	// it is held, so the count is the window's own and its verdict is final (no recount below).
	var early *logfmtIdentityEarlyRead
	if b.early {
		early = p.startLogfmtIdentityEarlyRead(ctx, b.params, boundText, b.from, b.to, budget)
	}
	type bound struct{ within, known bool }
	bounded := make(chan bound, 1)
	go func() {
		within, known := p.logfmtIdentityLinesWithin(ctx, boundText, boundByHour, b.from, b.to, budget)
		if !known || !within && lim.level == nil {
			early.stop()
		}
		bounded <- bound{within, known}
	}()
	text := b.params.Get("query")
	stored := p.identityStoredFieldsHeld(ctx, text, b.from, b.to)
	if !stored {
		early.stop()
	}
	got := <-bounded
	if !stored {
		p.dropLogfmtIdentityEarlyRead(ctx, early, text, true)
		return identityLinesVerdict{outcome: identityLinesUnlisted}
	}
	held := logfmtIdentityHeld{b.from, b.to}
	within, known := got.within, got.known
	if lim.level != nil {
		within = known // the limit is held on the aggregation's groups as the lines are named
	}
	if known && !within && b.heldGroups > 0 {
		// The held groups and the span's were counted apart, so their sum counts a line both hold twice: over the
		// limit together, the window's own distinct groups decide, counted at once over the whole window (a count
		// that stops at the limit, as the span's). A moved window of lines that repeat (fewer distinct lines than
		// the limit, more than it summed) keeps the line read.
		p.recordLogfmtIdentityLine("recount", time.Time{})
		wholeFrom, wholeTo := p.logfmtIdentityWholeSpan(ctx, b.params, fetchStart, fetchEnd)
		within, known = p.logfmtIdentityLinesWithin(ctx, logfmtIdentityLineText(b.selector, lower.LogfmtIdentityLineBound(lim.limit)...), logfmtIdentityLineText(b.selector, lower.LogfmtIdentityLineBoundByHour(lim.limit)...), wholeFrom, wholeTo, lim.limit)
	}
	switch {
	case !known:
		p.dropLogfmtIdentityEarlyRead(ctx, early, text, false)
		p.recordLogfmtIdentityLine("bound_failed", started)
		return identityLinesVerdict{outcome: identityLinesBoundFailed, held: held}
	case !within:
		p.dropLogfmtIdentityEarlyRead(ctx, early, text, true)
		p.recordLogfmtIdentityLine("screened", started)
		return identityLinesVerdict{outcome: identityLinesScreened, held: held}
	}
	p.recordLogfmtIdentityLine("line", started)
	if early != nil {
		p.recordLogfmtIdentityLine("early_kept", time.Time{})
	}
	return identityLinesVerdict{outcome: identityLinesRead, early: early, held: held}
}

// identityLineRead is how a line read is sent and named.
type identityLineRead struct {
	spec       bareParserMetricCompatSpec
	stage      *logqlpkg.ParserStage
	grid       logfmtIdentityGrid
	fetchStart time.Time
	bucket     time.Duration
	bytesFunc  bool
	early      *logfmtIdentityEarlyRead
	// hours: a busy sum's stored buckets, folded with the read's (nil: none kept).
	hours *identityFoldHours
}

// readIdentityLines sends the line read (or takes the one started beside the bound) and names its groups: as they
// arrive for the leaf of a without aggregation (logfmt_identity_line_stream.go), a sum's folded at once and its stored
// buckets folded in (only the span they do not hold is read; nothing when they hold the window), otherwise the answer
// read whole.
func (p *Proxy) readIdentityLines(ctx context.Context, lim identityLineLimits, params url.Values, rd identityLineRead) (map[string]manualSeriesSamples, error) {
	readAt := cache.Now().UnixNano() // as the stats extent cache dates its reads (statsExtentFragment.readAt)
	var body io.ReadCloser
	if rd.hours.whole() || rd.hours.read {
		resp, err := p.sendIdentityLineRead(ctx, rd.early, rd.hours.readParams(params))
		if err != nil {
			return nil, err
		}
		body = resp.Body
		defer body.Close()
	}
	namer := p.newRootNamer(ctx, nil, rd.spec)
	defer namer.close()
	if lim.level == nil {
		raw, err := p.readBufferedBackendBody(body)
		if err != nil {
			return nil, err
		}
		return logfmtIdentityLineSeriesOf(ctx, namer, rd.stage, p.newLogRowLevels(), raw, rd.grid, rd.fetchStart, rd.bucket, rd.bytesFunc, lim.limit)
	}
	// The read is named as it arrives, a sum's series folded into its groups (logfmt_identity_line_stream.go).
	var r io.Reader
	if body != nil {
		r = body
	}
	series, err := logfmtIdentityLineSeriesReadHeld(ctx, namer, rd.stage, p.newLogRowLevels(), r, rd.grid, rd.fetchStart, rd.bucket, rd.bytesFunc, lim.limit, p.limits().BufferedBackendBodyBytes, lim.level, lim.prefold, rd.hours)
	fold := identityLeafFoldOf(ctx)
	fold.prefolded = err == nil && lim.prefold
	if err == nil && fold.runs != nil {
		// Its groups passed identityFoldRunBytes: the answer and the kept buckets are read from the runs written.
		p.observeInternalOperation(ctx, "identity_fold_runs", "written", 0)
	}
	if err == nil {
		rd.hours.store(p, series, fold.runs, readAt)
	}
	return series, err
}

// sendIdentityLineRead sends the line read, or takes the one started beside the bound; a VictoriaLogs refusal is the
// request's error.
func (p *Proxy) sendIdentityLineRead(ctx context.Context, early *logfmtIdentityEarlyRead, params url.Values) (*http.Response, error) {
	var resp *http.Response
	var err error
	if early != nil {
		resp, err = early.take()
	} else {
		resp, err = p.vlPost(ctx, "/select/logsql/stats_query_range", params)
	}
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= http.StatusBadRequest {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		_ = resp.Body.Close()
		return nil, p.redactedBackendStatusError("stats_query_range", resp.StatusCode, body)
	}
	return resp, nil
}

// logfmtIdentityLineSeries names the groups of a line read with stage (the query's logfmt stage) and sums the buckets
// of the groups that name one series: a group's sample is its rows, or for a bytes function its rows times its line's
// bytes (the group's lines are one line). Only the buckets some step of grid reads count (a step above the range
// leaves buckets between its windows, which Loki never reads); a group with none names no series. Every group a line
// names without __error__ is named first, with the series limit held on each new series; a group whose line names
// __error__ then answers Loki's pipeline error at the first step that reads one, that step's least such series named
// in it.
func logfmtIdentityLineSeries(ctx context.Context, namer *rootNamer, stage *logqlpkg.ParserStage, rowLevels logRowLevels, results []*fj.Value, grid logfmtIdentityGrid, fetchStart time.Time, bucket time.Duration, bytesFunc bool, limit int) (map[string]manualSeriesSamples, error) {
	c := newLogfmtIdentityLineCollector(ctx, namer, stage, rowLevels, grid, fetchStart, bucket, bytesFunc, limit)
	for _, res := range results {
		if err := c.add(res); err != nil {
			return nil, err
		}
	}
	return c.finish()
}

// logfmtIdentityLineSeriesOf is logfmtIdentityLineSeries over a stats_query_range answer (body), read one group at a
// time (eachStatsJSONSeries): one pooled parser whose arena holds the largest group, not a tree of the whole answer.
// The answer's status and result array are found with one scan each; every group is parsed whole, and an answer
// whose array cannot be found that way is parsed whole.
func logfmtIdentityLineSeriesOf(ctx context.Context, namer *rootNamer, stage *logqlpkg.ParserStage, rowLevels logRowLevels, body []byte, grid logfmtIdentityGrid, fetchStart time.Time, bucket time.Duration, bytesFunc bool, limit int) (map[string]manualSeriesSamples, error) {
	status, statusErr := jsonparser.GetString(body, "status")
	raw, kind, _, resultErr := jsonparser.Get(body, "data", "result")
	if statusErr != nil || resultErr != nil || kind != jsonparser.Array {
		v, err := fj.ParseBytes(body)
		if err != nil {
			return nil, fmt.Errorf("parse stats_query_range: %w", err)
		}
		if status := string(v.GetStringBytes("status")); status != "success" {
			return nil, fmt.Errorf("stats_query_range non-success status: %s", status)
		}
		return logfmtIdentityLineSeries(ctx, namer, stage, rowLevels, v.GetArray("data", "result"), grid, fetchStart, bucket, bytesFunc, limit)
	}
	if status != "success" {
		return nil, fmt.Errorf("stats_query_range non-success status: %s", status)
	}
	c := newLogfmtIdentityLineCollector(ctx, namer, stage, rowLevels, grid, fetchStart, bucket, bytesFunc, limit)
	parser := statsTranslateFJPool.Get()
	largest := 0
	defer func() { releaseFJParser(&statsTranslateFJPool, parser, largest) }()
	var err error
	if !eachStatsJSONSeries(raw, parser, &largest, func(res *fj.Value) {
		if err == nil {
			err = c.add(res)
		}
	}) {
		return nil, fmt.Errorf("parse stats_query_range: a group is not an object")
	}
	if err != nil {
		return nil, err
	}
	return c.finish()
}

// logfmtIdentityLineCollector is logfmtIdentityLineSeries' state over the groups of one answer.
type logfmtIdentityLineCollector struct {
	ctx        context.Context
	namer      *rootNamer
	stage      *logqlpkg.ParserStage
	rowLevels  logRowLevels
	grid       logfmtIdentityGrid
	fetchStart time.Time
	bucket     time.Duration
	bytesFunc  bool
	limit      int
	series     map[string]manualSeriesSamples
	errored    map[string]string
	erroredAt  int64
	// buckets is the current group's buckets that a step reads, reused from group to group.
	buckets []rangeMetricSample
	// samples counts the buckets kept over every series.
	samples int64
	// prefolded holds a sum's groups as the lines are folded into them (prefold), by label-order key: what is held
	// grows with the sum's answer, not with the lines read.
	prefolded map[string]manualSeriesSamples
	// prefoldAt indexes the buckets of the prefolded groups past prefoldIndexed samples, by label-order key.
	prefoldAt map[string]map[int64]int
	// prefoldBytes estimates what the prefolded groups held cost; past identityFoldRunBytes they are written as a run
	// to runs (logfmt_identity_fold_runs.go), which the request's fold (runsTo) answers from. runsTo is nil where the
	// groups are always held whole: no fold to answer from, or a request that keeps a partial answer at the series
	// limit (its groups are capped by their values, capBucketSeriesForRequest).
	prefoldBytes int
	runs         *identityFoldRuns
	runsTo       *identityLeafFold
	// seen holds, once groups were written as runs, a digest of every group's key (written or held): the series limit
	// is held on their count as the groups are named, so the runs never hold more than the limit's groups. A digest
	// two keys share counts them once: a count past the limit is past it, one within it is checked exactly at the end.
	seen     map[uint64]struct{}
	seenSeed maphash.Seed
	// prefold, when set, is a sum's without level the series are folded by as they are named: each line's labels lose
	// the level's excluded ones, so lines whose series meet then add their buckets into one (identityLeafFold.prefolded).
	prefold *foldLevel
	// groupsBy, when set, is the level of an aggregation whose series are folded later: the series limit is held on
	// its groups (groups, the kept labels' keys seen), not on the series named.
	groupsBy *foldLevel
	// answerBy, when set, are the levels folded above the first (identityLeafFold.outer): the series limit is held on
	// the answer's series (groups, the keys of the labels every level keeps), as Loki holds it, not on the first
	// level's groups or the series named.
	answerBy    []foldLevel
	groups      map[string]struct{}
	groupLabels map[string]string
	// within, when set, is the times of the buckets the read is named for: a span of a window whose other buckets are
	// kept (identityFoldHours.addStored).
	within *[2]int64
	// orderKey and orderNames are scratch of addPrefolded.
	orderKey   []byte
	orderNames []string
}

func newLogfmtIdentityLineCollector(ctx context.Context, namer *rootNamer, stage *logqlpkg.ParserStage, rowLevels logRowLevels, grid logfmtIdentityGrid, fetchStart time.Time, bucket time.Duration, bytesFunc bool, limit int) *logfmtIdentityLineCollector {
	return &logfmtIdentityLineCollector{ctx: ctx, namer: namer, stage: stage, rowLevels: rowLevels, grid: grid, fetchStart: fetchStart,
		bucket: bucket, bytesFunc: bytesFunc, limit: limit, series: make(map[string]manualSeriesSamples), erroredAt: math.MaxInt64}
}

// add names one group and adds its buckets; nothing of res is kept after it returns.
func (c *logfmtIdentityLineCollector) add(res *fj.Value) error {
	c.buckets = c.buckets[:0]
	at, read := int64(math.MaxInt64), false
	for _, pair := range res.GetArray("values") {
		arr := pair.GetArray()
		if len(arr) < 2 {
			continue
		}
		ts, tsOK := snapSlidingBucketTimestamp(arr[0], c.fetchStart, c.bucket)
		rows, valErr := strconv.ParseFloat(string(arr[1].GetStringBytes()), 64)
		if !tsOK || valErr != nil || math.IsNaN(rows) || math.IsInf(rows, 0) || rows <= 0 {
			continue
		}
		t, ok := c.grid.stepReading(ts, int64(c.bucket))
		if !ok {
			continue // between two steps' windows: Loki never reads it
		}
		if c.within != nil && (ts < c.within[0] || ts > c.within[1]) {
			continue // a bucket of the window kept apart (identityFoldHours): the read's edge bucket holds a part of it
		}
		if t < at {
			at, read = t, true
		}
		c.buckets = append(c.buckets, rangeMetricSample{ts: ts, value: rows})
	}
	if !read {
		return nil
	}
	entry, line := logfmtIdentityLineEntry(res.GetObject("metric"))
	labels := c.namer.logfmtIdentityRowLabelsWith(c.stage, entry, &c.rowLevels)
	if labels[errorLabel] != "" {
		if at < c.erroredAt || at == c.erroredAt && canonicalLabelsKey(labels) < canonicalLabelsKey(c.errored) {
			c.errored, c.erroredAt = labels, at
		}
		return nil
	}
	lineBytes := float64(len(line))
	if c.prefold != nil {
		return c.addPrefolded(labels, lineBytes)
	}
	key := canonicalLabelsKey(labels)
	s, seen := c.series[key]
	if !seen {
		if err := c.holdLimit(labels); err != nil {
			return err
		}
		s.Metric = labels
	}
	c.samples += int64(len(c.buckets))
	for _, b := range c.buckets {
		if c.bytesFunc {
			b.value *= lineBytes
			s.PresentBuckets = append(s.PresentBuckets, b.ts)
		}
		s.Samples = append(s.Samples, b)
	}
	c.series[key] = s
	return nil
}

// addPrefolded folds the current group into the sum's group its labels name (the level's excluded labels dropped):
// the group is kept under its label-order key with no label map (manualSeriesSamples.OrderKey), a new one only once
// the series limit lets it.
func (c *logfmtIdentityLineCollector) addPrefolded(labels map[string]string, lineBytes float64) error {
	for name := range labels {
		if !c.prefold.keeps(name) {
			delete(labels, name)
		}
	}
	c.orderKey, c.orderNames = appendLabelOrderKey(c.orderKey[:0], c.orderNames, labels)
	s, held := c.prefolded[string(c.orderKey)]
	if !held {
		if err := c.holdLimit(labels); err != nil {
			return err
		}
		if c.prefolded == nil {
			c.prefolded = make(map[string]manualSeriesSamples)
		}
		s.OrderKey = true
		c.prefoldBytes += len(c.orderKey) + identityFoldGroupBytes
	}
	grown := !held
	for _, b := range c.buckets {
		if c.bytesFunc {
			b.value *= lineBytes
		}
		if i := c.sampleIndex(&s, b.ts); i >= 0 {
			s.Samples[i].value += b.value // in the group's array, which the map's copy shares
			continue
		}
		c.appendPrefolded(&s, string(c.orderKey), b)
		grown = true
	}
	if grown {
		c.prefolded[string(c.orderKey)] = s
	}
	return c.spillPrefolded()
}

// spillPrefolded writes the prefolded groups as a run once they pass identityFoldRunBytes.
func (c *logfmtIdentityLineCollector) spillPrefolded() error {
	if c.prefoldBytes <= identityFoldRunBytes || c.runsTo == nil {
		return nil
	}
	if c.runs == nil {
		c.runs = &identityFoldRuns{bytesFunc: c.bytesFunc}
		c.seen, c.seenSeed = make(map[uint64]struct{}, len(c.prefolded)), maphash.MakeSeed()
		for key := range c.prefolded {
			c.seen[maphash.String(c.seenSeed, key)] = struct{}{}
		}
	}
	if err := c.runs.writeRun(c.prefolded); err != nil {
		return err
	}
	c.prefolded, c.prefoldAt, c.prefoldBytes = make(map[string]manualSeriesSamples), nil, 0
	return nil
}

// appendPrefolded appends a bucket the group s (kept under key) does not hold yet.
func (c *logfmtIdentityLineCollector) appendPrefolded(s *manualSeriesSamples, key string, b rangeMetricSample) {
	if at := c.prefoldAt[key]; at != nil {
		at[b.ts] = len(s.Samples)
	}
	s.Samples = append(s.Samples, b)
	if c.bytesFunc {
		s.PresentBuckets = append(s.PresentBuckets, b.ts)
	}
	c.samples++
	c.prefoldBytes += 24
}

// prefoldIndexed is how many samples a prefolded series holds before its buckets are indexed (at); below it a bucket
// is found by a scan of its samples, which most groups (a line or a few of their own) never pass.
const prefoldIndexed = 32

// sampleIndex is the index of the sample of bucket ts in the group s of the current label-order key, or -1 (the
// group's index built on the first look past prefoldIndexed samples).
func (c *logfmtIdentityLineCollector) sampleIndex(s *manualSeriesSamples, ts int64) int {
	if len(s.Samples) < prefoldIndexed {
		for i := range s.Samples {
			if s.Samples[i].ts == ts {
				return i
			}
		}
		return -1
	}
	at := c.prefoldAt[string(c.orderKey)]
	if at == nil {
		at = make(map[int64]int, 2*len(s.Samples))
		for i, sample := range s.Samples {
			at[sample.ts] = i
		}
		if c.prefoldAt == nil {
			c.prefoldAt = make(map[string]map[int64]int)
		}
		c.prefoldAt[string(c.orderKey)] = at
	}
	if i, held := at[ts]; held {
		return i
	}
	return -1
}

// holdLimit holds the series limit before a new series is kept: on the series named, or on the groups of groupsBy.
func (c *logfmtIdentityLineCollector) holdLimit(labels map[string]string) error {
	if len(c.answerBy) > 0 {
		return c.holdAnswerLimit(labels)
	}
	if c.seen != nil {
		d := maphash.Bytes(c.seenSeed, c.orderKey)
		if _, ok := c.seen[d]; ok {
			return nil // a group a run holds already
		}
		if err := seriesLimitCollecting(c.ctx, len(c.seen), c.limit); err != nil {
			return err
		}
		c.seen[d] = struct{}{}
		return nil
	}
	if c.groupsBy == nil {
		return seriesLimitCollecting(c.ctx, len(c.series)+len(c.prefolded), c.limit)
	}
	if c.groupLabels == nil {
		c.groupLabels, c.groups = make(map[string]string, len(labels)), make(map[string]struct{})
	}
	clear(c.groupLabels)
	for name, value := range labels {
		if c.groupsBy.keeps(name) {
			c.groupLabels[name] = value
		}
	}
	group := canonicalLabelsKey(c.groupLabels)
	if _, seen := c.groups[group]; seen {
		return nil
	}
	if err := seriesLimitCollecting(c.ctx, len(c.groups), c.limit); err != nil {
		return err
	}
	c.groups[group] = struct{}{}
	return nil
}

// holdAnswerLimit holds the series limit on the answer's series: a group is the labels the first level (prefold or
// groupsBy) and every level of answerBy keep.
func (c *logfmtIdentityLineCollector) holdAnswerLimit(labels map[string]string) error {
	if c.groupLabels == nil {
		c.groupLabels, c.groups = make(map[string]string, len(labels)), make(map[string]struct{})
	}
	clear(c.groupLabels)
	for name, value := range labels {
		if c.keptInAnswer(name) {
			c.groupLabels[name] = value
		}
	}
	group := canonicalLabelsKey(c.groupLabels)
	if _, seen := c.groups[group]; seen {
		return nil
	}
	if err := seriesLimitCollecting(c.ctx, len(c.groups), c.limit); err != nil {
		return err
	}
	c.groups[group] = struct{}{}
	return nil
}

// keptInAnswer reports a label every level of the fold keeps: it names the answer's series.
func (c *logfmtIdentityLineCollector) keptInAnswer(name string) bool {
	if c.prefold != nil && !c.prefold.keeps(name) || c.groupsBy != nil && !c.groupsBy.keeps(name) {
		return false
	}
	for _, level := range c.answerBy {
		if !level.keeps(name) {
			return false
		}
	}
	return true
}

// heldGroupLabels are the labels of a held group's label-order key when the limit is held on the answer's series
// (holdAnswerLimit reads them); nil otherwise, where the limit counts the groups alone.
func (c *logfmtIdentityLineCollector) heldGroupLabels(key string) map[string]string {
	if len(c.answerBy) == 0 {
		return nil
	}
	return labelOrderKeyLabels(key)
}

// finish answers the pipeline error of the first erroring step, or the series with their samples in time order.
func (c *logfmtIdentityLineCollector) finish() (map[string]manualSeriesSamples, error) {
	if c.errored != nil {
		return nil, lokiPipelineError(c.errored).failingAt(c.erroredAt)
	}
	if c.runs != nil {
		return c.finishRuns()
	}
	if c.prefolded != nil {
		// A group's samples are one per bucket (addPrefolded adds a bucket it holds into its sample), sorted in their
		// own arrays: the groups are the answer's series as they are held, never copied.
		c.prefoldAt = nil
		for _, s := range c.prefolded {
			slices.SortFunc(s.Samples, func(a, b rangeMetricSample) int { return cmp.Compare(a.ts, b.ts) })
			slices.Sort(s.PresentBuckets)
		}
		return c.prefolded, nil
	}
	for key, s := range c.series {
		sort.Slice(s.Samples, func(i, j int) bool { return s.Samples[i].ts < s.Samples[j].ts })
		s.Samples = mergeEqualBucketSamples(s.Samples)
		s.PresentBuckets = uniqueSortedBuckets(s.PresentBuckets)
		c.series[key] = s
	}
	return c.series, nil
}

// finishRuns writes the groups still held as the last run and holds the series limit on the runs' distinct groups:
// the request's fold answers from the runs; the series returned are none.
func (c *logfmtIdentityLineCollector) finishRuns() (map[string]manualSeriesSamples, error) {
	if len(c.prefolded) > 0 {
		if err := c.runs.writeRun(c.prefolded); err != nil {
			return nil, err
		}
	}
	c.prefolded, c.prefoldAt = nil, nil
	groups, err := c.runs.count()
	if err != nil {
		return nil, err
	}
	if c.limit > 0 && groups > c.limit && len(c.answerBy) == 0 {
		if err := seriesLimitCollecting(c.ctx, c.limit, c.limit); err != nil {
			return nil, err
		}
	}
	c.runsTo.runs = c.runs
	return map[string]manualSeriesSamples{}, nil
}

// logfmtIdentityGrid is the evaluation grid of an identity request: steps evalStart, evalStart+step, ... evalEnd, each
// reading the window (t-rng, t] (an instant request: evalStart == evalEnd).
type logfmtIdentityGrid struct{ evalStart, evalEnd, step, rng int64 }

// gapped reports a grid whose steps' windows leave time between them (a range request whose step is above the range).
func (g logfmtIdentityGrid) gapped() bool { return g.evalEnd > g.evalStart && g.step > g.rng }

// readsAny reports whether some step reads one of a stats group's buckets (values, labelled from fetchStart on the
// bucket grid).
func (g logfmtIdentityGrid) readsAny(values []*fj.Value, fetchStart time.Time, bucket time.Duration) bool {
	for _, pair := range values {
		arr := pair.GetArray()
		if len(arr) < 2 {
			continue
		}
		if ts, ok := snapSlidingBucketTimestamp(arr[0], fetchStart, bucket); ok {
			if _, read := g.stepReading(ts, int64(bucket)); read {
				return true
			}
		}
	}
	return false
}

// stepReading is the first step whose window (t-rng, t] holds the bucket (edge, edge+size].
func (g logfmtIdentityGrid) stepReading(edge, size int64) (int64, bool) {
	t := g.evalStart
	if g.step > 0 && edge+size > t {
		k := (edge + size - t + g.step - 1) / g.step
		t += k * g.step
	}
	if t > g.evalEnd || t-g.rng > edge {
		return 0, false
	}
	return t, true
}

// logfmtIdentityLineEntry is a line read group's row as the exact reader reads one (logfmtIdentityRowLabels): its
// stream, stored level fields and line, each as encoding/json decodes the exact read's rows (vlJSONText), and the
// line's bytes as stored. VictoriaLogs stores a byte that is not UTF-8 as it came (a line pushed other than through
// JSON) and writes it into its JSON answers unchanged: the exact read's decoder reads it as U+FFFD, its length (the
// bytes of sum_len and of Loki) is the stored byte's.
func logfmtIdentityLineEntry(metric *fj.Object) (map[string]interface{}, []byte) {
	entry := make(map[string]interface{}, len(lower.LogfmtIdentityLineFields))
	var line []byte
	if metric == nil {
		return entry, nil
	}
	metric.Visit(func(k []byte, v *fj.Value) {
		switch name := string(k); name {
		case "_stream", "level", detectedLevelLabel, "_msg":
			raw := v.GetStringBytes()
			entry[name] = vlJSONText(raw)
			if name == "_msg" {
				line = raw
			}
		}
	})
	return entry, line
}

// vlJSONText is a string VictoriaLogs wrote into a JSON answer as encoding/json reads it: a byte that is not UTF-8 is
// U+FFFD, one for each such byte.
func vlJSONText(b []byte) string {
	if utf8.Valid(b) {
		return string(b)
	}
	var s strings.Builder
	s.Grow(len(b) + 8)
	for len(b) > 0 {
		r, n := utf8.DecodeRune(b)
		if r == utf8.RuneError && n == 1 {
			s.WriteRune(utf8.RuneError)
		} else {
			s.Write(b[:n])
		}
		b = b[n:]
	}
	return s.String()
}

// uniqueSortedBuckets is buckets sorted, each once.
func uniqueSortedBuckets(buckets []int64) []int64 {
	if len(buckets) < 2 {
		return buckets
	}
	sort.Slice(buckets, func(i, j int) bool { return buckets[i] < buckets[j] })
	out := buckets[:1]
	for _, b := range buckets[1:] {
		if b != out[len(out)-1] {
			out = append(out, b)
		}
	}
	return out
}

// logfmtIdentityLinesWithin reports whether the window (from, to] holds at most budget distinct groups of the line
// read, counted with the bounded count text (lower.LogfmtIdentityLineBound) as the bare root's series count is read
// (rateCounterStatsRow: the window's start is read too, which can only count more); known is false when the count
// could not be read.
func (p *Proxy) logfmtIdentityLinesWithin(ctx context.Context, text, byHour string, from, to time.Time, budget int) (within, known bool) {
	return p.logfmtIdentityLinesWithinFirst(ctx, func() {}, text, byHour, from, to, budget)
}

// logfmtIdentityLinesWithinFirst is logfmtIdentityLinesWithin for a count another part of the request is asked beside:
// registered runs once a count of the same lines finds this one (held, or in flight before it is sent), so the part
// that starts after it waits for this count (lineBoundCounts.awaitRead) and never sends a count of its own first. A
// narrower count sent first does not tell for this window, and VictoriaLogs would count the lines twice.
func (p *Proxy) logfmtIdentityLinesWithinFirst(ctx context.Context, registered func(), text, byHour string, from, to time.Time, budget int) (within, known bool) {
	defer registered()
	counts, key := lineBoundCountOf(ctx, text, from, to, budget)
	if within, ok := counts.within(key, int64(budget)); ok {
		return within, true
	}
	if counts.awaitRead(ctx, key) {
		if within, ok := counts.within(key, int64(budget)); ok {
			return within, true
		}
		if ctx.Err() != nil {
			return false, false
		}
	}
	defer counts.startRead(key)()
	registered()
	if within, decided := p.lineBoundByHours(ctx, text, byHour, from, to, budget); decided {
		return within, true
	}
	row, ok := p.rateCounterStatsRow(ctx, text, from, to)
	if !ok {
		return false, false
	}
	n, err := strconv.ParseInt(row[lower.LogfmtIdentityLineBoundAlias], 10, 64)
	if err != nil {
		return false, false
	}
	counts.put(key, lineBoundCount{n: n, capped: n > int64(budget), budget: int64(budget)})
	return n <= int64(budget), true
}

// lineBoundCountOf is the request's bounded counts and the key text's count over (from, to] is kept under: the count
// is kept without its cap (budget+1, lower.LogfmtIdentityLineBound), so one counted under another budget answers this
// one when it is exact (under its cap) or its cap is past this budget.
func lineBoundCountOf(ctx context.Context, text string, from, to time.Time, budget int) (*lineBoundCounts, lineBoundKey) {
	counts, _ := ctx.Value(lineBoundCountsKey{}).(*lineBoundCounts)
	return counts, lineBoundKey{text: strings.Replace(text, fmt.Sprintf(" limit %d as ", budget+1), " as ", 1), from: from.UnixNano(), to: to.UnixNano()}
}

// logfmtIdentityLinesCounted reports whether the request already counted text's lines over (from, to] under budget
// (logfmtIdentityLinesWithin answers it with no read).
func logfmtIdentityLinesCounted(ctx context.Context, text string, from, to time.Time, budget int) bool {
	counts, key := lineBoundCountOf(ctx, text, from, to, budget)
	_, ok := counts.within(key, int64(budget))
	return ok
}

// lineBoundCountsKey carries a request's bounded line counts (lineBoundCounts): a wrapped flagged query's screen
// (serveFlagsNeutral) and its leaf's line read count one window, each under its own budget, and the later count reads
// the earlier one when it tells.
type lineBoundCountsKey struct{}

type lineBoundKey struct {
	text     string
	from, to int64
}

// lineBoundCount is one bounded count: n the window's groups, exact unless capped (more groups than budget, counted
// no further than budget+1).
type lineBoundCount struct {
	n, budget int64
	capped    bool
}

// lineBoundCounts are the bounded counts one request read, by text (without its cap) and window; a nil one keeps
// nothing.
type lineBoundCounts struct {
	mu sync.Mutex
	n  map[lineBoundKey]lineBoundCount
	// reading holds the counts being read now, closed when the read ends: a count of the same lines over a window the
	// held read could answer waits for it instead of reading the same lines again (awaitRead).
	reading map[lineBoundKey]chan struct{}
	// hours is what the by-hour rule learned of the windows of a text (lineBoundByHours): the counts it read per hour.
	hours map[string]*lineBoundHoursMemo
	// registering, when a test sets it, runs before a count registers as being read.
	registering func(k lineBoundKey)
}

// countRegistration is a count's registration (logfmtIdentityLinesWithinFirst) the parts asked beside it wait for.
type countRegistration struct {
	done func()
	ch   chan struct{}
}

func newCountRegistration() countRegistration {
	ch := make(chan struct{})
	return countRegistration{done: sync.OnceFunc(func() { close(ch) }), ch: ch}
}

// wait returns once the count registered or ctx ended.
func (c countRegistration) wait(ctx context.Context) {
	select {
	case <-c.ch:
	case <-ctx.Done():
	}
}

func withLineBoundCounts(ctx context.Context) context.Context {
	if _, ok := ctx.Value(lineBoundCountsKey{}).(*lineBoundCounts); ok {
		return ctx
	}
	return context.WithValue(ctx, lineBoundCountsKey{}, &lineBoundCounts{n: map[lineBoundKey]lineBoundCount{}, reading: map[lineBoundKey]chan struct{}{}, hours: map[string]*lineBoundHoursMemo{}})
}

// within answers budget from a held count: an exact one always, a capped one (more groups than its budget) when
// budget is no larger than its budget. A count of another window of the same text answers when it tells: one of a
// window holding k's within the budget (k's window holds no more groups), one of a window inside k's past it (k's holds
// no fewer).
func (c *lineBoundCounts) within(k lineBoundKey, budget int64) (within, ok bool) {
	if c == nil {
		return false, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if held, ok := c.n[k]; ok {
		switch {
		case !held.capped:
			return held.n <= budget, true
		case budget <= held.budget:
			return false, true
		}
		return false, false
	}
	for other, held := range c.n {
		if other.text != k.text {
			continue
		}
		holds := other.from <= k.from && k.to <= other.to
		inside := k.from <= other.from && other.to <= k.to
		switch {
		case holds && !held.capped && held.n <= budget:
			return true, true
		case inside && (held.capped && budget <= held.budget || !held.capped && held.n > budget):
			return false, true
		}
	}
	return false, false
}

// exact is the number of groups of a count held under k exactly (not capped).
func (c *lineBoundCounts) exact(k lineBoundKey) (n int64, ok bool) {
	if c == nil {
		return 0, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	held, ok := c.n[k]
	if !ok || held.capped {
		return 0, false
	}
	return held.n, true
}

// startRead registers the read of k's count; the returned function ends it (after the count is put) and wakes the counts
// waiting for it. A read of the same key already registered is left to its reader.
func (c *lineBoundCounts) startRead(k lineBoundKey) (done func()) {
	if c == nil {
		return func() {}
	}
	if c.registering != nil {
		c.registering(k)
	}
	ch := make(chan struct{})
	c.mu.Lock()
	if _, busy := c.reading[k]; busy || c.reading == nil {
		c.mu.Unlock()
		return func() {}
	}
	c.reading[k] = ch
	c.mu.Unlock()
	return func() {
		c.mu.Lock()
		delete(c.reading, k)
		c.mu.Unlock()
		close(ch)
	}
}

// awaitRead waits, until ctx ends, for the reads in flight of the same lines over a window holding k's or inside it (the
// windows a held count answers from: within), and reports whether it waited.
func (c *lineBoundCounts) awaitRead(ctx context.Context, k lineBoundKey) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	var waits []chan struct{}
	for other, ch := range c.reading {
		if other.text != k.text || other == k {
			continue
		}
		if other.from <= k.from && k.to <= other.to || k.from <= other.from && other.to <= k.to {
			waits = append(waits, ch)
		}
	}
	if ch, ok := c.reading[k]; ok {
		waits = append(waits, ch)
	}
	c.mu.Unlock()
	for _, ch := range waits {
		select {
		case <-ch:
		case <-ctx.Done():
			return true
		}
	}
	return len(waits) > 0
}

// put keeps a count, an exact one or one capped past the held one's budget replacing the held one.
func (c *lineBoundCounts) put(k lineBoundKey, count lineBoundCount) {
	if c == nil {
		return
	}
	c.mu.Lock()
	if held, ok := c.n[k]; !ok || held.capped && (!count.capped || count.budget > held.budget) {
		c.n[k] = count
	}
	c.mu.Unlock()
}

// logfmtLinesNeutral reports whether stage's flags read every distinct line of the window [from, to] as the stage
// without them does (logfmtLineNeutral), the lines listed with one row each (lower.LogfmtIdentityDistinctLines). The
// caller bounded the window's distinct lines before (no more than the series limit), so the list is small: a part of
// the line read, which groups each line again in every bucket. false when a line is not neutral or the list could
// not be read.
func (p *Proxy) logfmtLinesNeutral(ctx context.Context, selector logsql.FilterExpr, from, to time.Time, stage *logqlpkg.ParserStage, limit int) bool {
	started := time.Now()
	// Whether every line of an hour is read alike with and without the flags is a fact about the hour's rows and the
	// flags: each settled hour that was is kept as a clean verdict (the flag screen's store, a text of its own), so a
	// moved window lists only the part no verdict covers and a window every verdict covers lists nothing.
	listText := logfmtIdentityLineText(selector, lower.LogfmtIdentityDistinctLines()...)
	verdict := listText + " /*neutral strict=" + strconv.FormatBool(stage.Strict) + " keep_empty=" + strconv.FormatBool(stage.KeepEmpty) + "*/"
	front, lo, hi, read := p.flagScreenSpan(ctx, verdict, from, to)
	if !read {
		p.recordLogfmtIdentityLine("flags_neutral", started)
		return true
	}
	if !front[0].IsZero() {
		lo = front[0]
	}
	from, to = lo, hi
	list := url.Values{
		"query": {logfmtIdentityLineText(selector, lower.LogfmtIdentityDistinctLinesBounded(limit)...)},
		"start": {from.UTC().Format(time.RFC3339Nano)},
		"end":   {to.UTC().Format(time.RFC3339Nano)},
	}
	resp, err := p.vlPost(ctx, "/select/logsql/query", list)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		return false
	}
	const maxBytes = 64 << 20
	body, err := readBodyLimited(resp.Body, maxBytes)
	if err != nil {
		return false
	}
	var parser fj.Parser
	rows := 0
	for len(body) > 0 {
		row := body
		if i := bytes.IndexByte(body, '\n'); i >= 0 {
			row, body = body[:i], body[i+1:]
		} else {
			body = nil
		}
		if len(bytes.TrimSpace(row)) == 0 {
			continue
		}
		v, err := parser.ParseBytes(row)
		if err != nil {
			return false
		}
		if rows++; rows > limit {
			// More lines than the limit: the window is past the bound that decides it, and a list cut at the limit proves
			// nothing of the lines beyond it, so no verdict is kept.
			p.recordLogfmtIdentityLine("flags_over", started)
			return false
		}
		if !logfmtLineNeutral(string(v.GetStringBytes("_msg")), stage) {
			p.recordLogfmtIdentityLine("flags_read", started)
			return false
		}
	}
	p.storeFlagScreenClean(ctx, verdict, from, to)
	p.recordLogfmtIdentityLine("flags_neutral", started)
	return true
}

// logfmtLineNeutral reports whether stage's flags read line as the stage without them does: --strict rejects none of
// its pairs (a well-formed line's pairs are the bare reader's, FuzzTemplateLogfmtStrict), and under --keep-empty no
// key is without a value (`a=`, `a=""`, a word without `=`), which only --keep-empty writes as a label.
func logfmtLineNeutral(line string, stage *logqlpkg.ParserStage) bool {
	if stage.Strict && templateLogfmtStrictPairs(line, func(string, string) bool { return true }) != "" {
		return false
	}
	if stage.KeepEmpty {
		empty := false
		lokiLogfmtPairs(line, func(_, value string) { empty = empty || value == "" })
		return !empty
	}
	return true
}

// logfmtIdentityFlaggedSeriesProbe answers Loki's series limit error for a window written with --keep-empty alone whose
// lines are past the line read's bound, when the series probe proves the window's series over the limit: the flag
// only adds labels (a key written without a value), so two lines of other series without it are of other series with
// it, and the window has at least the series the probe names. A --strict window is not proved this way: Loki stops
// such a line's parse at its first error, so the probe's series are not the window's.
func (p *Proxy) logfmtIdentityFlaggedSeriesProbe(ctx context.Context, plan *queryplan.Plan, stage *logqlpkg.ParserStage, spec bareParserMetricCompatSpec, grid logfmtIdentityGrid, fetchStart, fetchEnd time.Time, limit int) error {
	if stage == logfmtIdentityStage || stage.Strict {
		return nil
	}
	namer := p.newRootNamer(ctx, nil, spec)
	defer namer.close()
	return p.logfmtIdentitySeriesProbe(ctx, namer, plan, grid, fetchStart, fetchEnd, limit)
}

// recordLogfmtIdentityLine counts a decision of the line read: line, screened (more distinct lines than the budget),
// bound_failed, unbounded (no series limit); recount counts a window whose held and new groups summed past the limit
// and were counted again over the whole window.
func (p *Proxy) recordLogfmtIdentityLine(outcome string, started time.Time) {
	if p.metrics == nil {
		return
	}
	var took time.Duration
	if !started.IsZero() {
		took = time.Since(started)
	}
	p.metrics.RecordInternalOperation(logfmtIdentityLineOp, outcome, took)
}

// identityStoredHeldGrid is the grid the end of the stored-fields proof's window is widened to (outward, so the proof
// covers the window it is asked for and a little more; the start is the asked one, as the listings read no bucket the
// extent cache holds).
const identityStoredHeldGrid = 5 * time.Minute

// identityStoredHeldTTL is how long a replica keeps the proof of a selection, counted from the first listing the proof
// holds a piece of (a proof extended by a later window keeps the age of its oldest piece): a field a row starts to
// store is met by the first proof read after it expires. The proof is kept in the memory of this replica alone (never
// the shared tiers), so no peer holds or serves it and a restart loses it.
const identityStoredHeldTTL = 2 * time.Minute

// identityStoredHeld is a kept proof: every field stored by the rows of a selection in [lo, hi] is one the canonical
// value holds (held), proved from born.
type identityStoredHeld struct {
	held       bool
	lo, hi, at int64
}

func (h identityStoredHeld) encode() []byte {
	b := make([]byte, 25)
	if h.held {
		b[0] = 1
	}
	binary.BigEndian.PutUint64(b[1:], uint64(h.lo))
	binary.BigEndian.PutUint64(b[9:], uint64(h.hi))
	binary.BigEndian.PutUint64(b[17:], uint64(h.at))
	return b
}

func decodeIdentityStoredHeld(b []byte) (identityStoredHeld, bool) {
	if len(b) != 25 {
		return identityStoredHeld{}, false
	}
	return identityStoredHeld{b[0] == 1, int64(binary.BigEndian.Uint64(b[1:])), int64(binary.BigEndian.Uint64(b[9:])), int64(binary.BigEndian.Uint64(b[17:]))}, true
}

// identityStoredFieldsHeld is rootStoredFieldsHeld for the identity route: the two listings are read over the window
// with its end widened to identityStoredHeldGrid and the proof is kept per selection, tenant and auth scope, so a window the kept
// proof covers (a refresh moved the window on, or a span of it is read apart) and ends before the proof was read by more than
// -query-range-freshness reads neither listing. A widened window can
// only list more fields: a field stored just outside the asked window can decline the identity route (the handlers
// answer), never accept a window with a stored field in it. Two proofs of windows that meet are one proof of their
// union, aging from the older. An unknown proof (a failed listing) is not kept.
func (p *Proxy) identityStoredFieldsHeld(ctx context.Context, text string, from, to time.Time) bool {
	lo := from.UnixNano() // the start is not widened: the listing reads no bucket the extent cache holds
	hi := to.Truncate(identityStoredHeldGrid).Add(identityStoredHeldGrid).UnixNano()
	key := p.metadataFieldNamesCacheKey(ctx, "identity_stored_held:v2:", url.Values{"query": {text}})
	now := time.Now()
	var old identityStoredHeld
	var oldOK bool
	if p.cache != nil {
		if v, hit := p.cachePeek(ctx, p.cache, key); hit {
			if old, oldOK = decodeIdentityStoredHeld(v); oldOK && now.UnixNano()-old.at >= int64(identityStoredHeldTTL) {
				oldOK = false
			}
		}
	}
	// A window that ends within -query-range-freshness of the proof is read again: rows of a fresh tail may still arrive.
	if oldOK && old.lo <= from.UnixNano() && to.UnixNano() <= old.hi && to.UnixNano() <= old.at-int64(p.queryRangeFreshness) {
		return old.held
	}
	held, _, known := p.rootStoredFields(ctx, text, time.Unix(0, lo), time.Unix(0, hi), "")
	if known && p.cache != nil {
		next := identityStoredHeld{held: held, lo: lo, hi: hi, at: now.UnixNano()}
		if oldOK && old.held && held && old.lo <= hi && lo <= old.hi {
			next.at = old.at
			if old.lo < next.lo {
				next.lo = old.lo
			}
			if old.hi > next.hi {
				next.hi = old.hi
			}
		}
		if left := identityStoredHeldTTL - time.Duration(now.UnixNano()-next.at); left > 0 {
			p.cache.SetLocalOnlyWithTTL(key, next.encode(), left)
		}
	}
	return held
}
