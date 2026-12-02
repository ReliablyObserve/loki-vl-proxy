package proxy

import (
	"context"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	fj "github.com/valyala/fastjson"

	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

var (
	// drilldownFieldFilterRE matches field-not-empty existence filters in a base query.
	// Three formats: Loki-style "| filter field != \"\"" and VL-style with either
	// unquoted "| filter field:!\"\"" or quoted "| filter \"field.with.dots\":!\"\"".
	// The translator quotes dotted/OTel field names ("k8s.pod.name", "service.name")
	// because VL requires quoting for identifiers with special characters.
	drilldownFieldFilterRE = regexp.MustCompile(`\|\s*filter\s+(?:"([^"]+)"|([\w.]+))(?:\s*!=\s*""|:!"")`)
	// drilldownParserPipeRE matches parser-stage pipes to strip before building
	// fused conditional-stats queries. VL's field:* existence check works on
	// pre-indexed columns WITHOUT | json / | logfmt. Including them returns empty.
	drilldownParserPipeRE = regexp.MustCompile(`\|\s*(?:unpack_json|unpack_logfmt|json|logfmt)\b[^|]*`)
	// drilldownDeletePipeRE matches | delete pipes; stripInternalDeletePipes
	// drops the ones that are safe to drop when rewriting to a conditional-count
	// fast path (column-indexed fields don't need __error__ cleanup before a
	// count() if aggregation).
	drilldownDeletePipeRE = regexp.MustCompile(`\|\s*delete\b[^|]*`)
)

// internalDeleteFields are the fields the proxy's own pipes write and delete:
// the parse error fields, the detected_level scratch fields and the translator's
// scratch prefixes. A delete of only these never changes a result.
var internalDeleteFields = map[string]bool{
	"__error__": true, "__error_details__": true,
	"__dl": true, "__dl_*": true, "__j_*": true, "__l_*": true,
	"__lxsv_*": true, "__lxp*": true,
}

// stripInternalDeletePipes removes the | delete pipes of query that name only
// internal fields. A delete of a label the client dropped (`| drop level`,
// `| drop detected_level`) stays: the stats group by it afterwards.
func stripInternalDeletePipes(query string) string {
	return drilldownDeletePipeRE.ReplaceAllStringFunc(query, func(pipe string) string {
		names := strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(strings.TrimPrefix(pipe, "|")), "delete"))
		for _, name := range strings.Split(names, ",") {
			if !internalDeleteFields[strings.TrimSpace(name)] {
				return pipe
			}
		}
		return ""
	})
}

// allFiltersAreExistenceChecks returns true when every | filter clause in the
// VL base query is a pure field-not-empty existence check — Loki: field!="" or
// VL translated: field:!"". These are safe to evaluate without a preceding
// | unpack_json / | unpack_logfmt when the fields are stored in VL's column
// index (OTel / explicitly indexed).
// Used to decide whether stripping parser stages is safe for the stats fast path.
func allFiltersAreExistenceChecks(vlQuery string) bool {
	// Remove all existence-filter clauses; if any | filter remains, it's a
	// value-comparison filter that requires the parser stage to have run.
	return !strings.Contains(drilldownFieldFilterRE.ReplaceAllString(vlQuery, ""), "| filter ")
}

// extractCommonBase strips the per-field filter and parser-stage pipes from a
// Drilldown Fields baseQuery, returning the pure stream selector and field name.
// Returns ("", "", false) if baseQuery does not match the Drilldown presence pattern.
//
// The regex captures the field name in group 1 (when quoted) OR group 2 (when
// unquoted) — exactly one of the two alternatives matches per filter clause.
func extractCommonBase(baseQuery string) (base, field string, ok bool) {
	m := drilldownFieldFilterRE.FindStringSubmatchIndex(baseQuery)
	if m == nil {
		return "", "", false
	}
	// Group 1 (m[2]:m[3]) is the quoted form, group 2 (m[4]:m[5]) is unquoted.
	// Exactly one matches; the other has index -1.
	switch {
	case m[2] >= 0:
		field = baseQuery[m[2]:m[3]]
	case m[4] >= 0:
		field = baseQuery[m[4]:m[5]]
	default:
		return "", "", false
	}
	prefix := baseQuery[:m[0]]
	prefix = drilldownParserPipeRE.ReplaceAllString(prefix, "")
	base = strings.TrimSpace(prefix)
	return base, field, true
}

type burstKey struct {
	scope   string
	orgID   string
	base    string
	startNs int64 // bucket grid anchor (evaluation start minus window)
	endNs   int64
	stepNs  int64 // bucket width
}

type fieldResult struct {
	series map[string]manualSeriesSamples
	err    error
}

type burstGroup struct {
	shared *mw.SharedContext // cancelled when the last waiter leaves
	fields []string
	chans  []chan fieldResult
}

// DrilldownBurstCoalescer groups concurrent per-field count_over_time queries from
// Grafana Drilldown Fields into a single fused VL conditional-stats call, reducing
// ~30 VL round-trips to 1 per page refresh.
type DrilldownBurstCoalescer struct {
	mu        sync.Mutex
	pending   map[burstKey]*burstGroup
	window    time.Duration
	maxFields int
	// onJoined, when set, is told of a request whose field the fused call of
	// another request read.
	onJoined func(context.Context)
}

func newDrilldownBurstCoalescer(windowMs, maxFields int) *DrilldownBurstCoalescer {
	if windowMs <= 0 {
		windowMs = 50
	}
	if maxFields <= 0 {
		maxFields = 30
	}
	return &DrilldownBurstCoalescer{
		pending:   make(map[burstKey]*burstGroup),
		window:    time.Duration(windowMs) * time.Millisecond,
		maxFields: maxFields,
	}
}

// Submit registers field in the burst group for key, waits for the window to
// close, and returns the per-field result from the fused fireFn call. The fused
// call stops with its last waiter: a waiter whose ctx is done returns at once,
// and when none is left the VictoriaLogs scan is cancelled.
func (c *DrilldownBurstCoalescer) Submit(
	ctx context.Context,
	key burstKey,
	field string,
	fireFn func(ctx context.Context, fields []string) (map[string]fieldResult, error),
) (map[string]manualSeriesSamples, error) {
	// A caller that has already left joins no group: nobody would wait for its scan.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	ch := make(chan fieldResult, 1)
	joined := false

	c.mu.Lock()
	g := c.pending[key]
	if g != nil && len(g.fields) >= c.maxFields {
		delete(c.pending, key)
		g = nil
	}
	// A group whose waiters all left is cancelled; a later field starts its own.
	if g != nil && !g.shared.Join() {
		delete(c.pending, key)
		g = nil
	}
	if g == nil {
		g = &burstGroup{
			shared: mw.NewSharedContext(ctx, false),
			fields: []string{field},
			chans:  []chan fieldResult{ch},
		}
		c.pending[key] = g
		window := c.window
		time.AfterFunc(window, func() { c.fire(key, g, fireFn) })
	} else {
		g.fields = append(g.fields, field)
		g.chans = append(g.chans, ch)
		joined = true
	}
	c.mu.Unlock()

	select {
	case res := <-ch:
		if joined && res.err == nil && c.onJoined != nil {
			// Read by the fused call another request started: its own scan
			// was never sent. The fused call's cost is not this field's, so
			// the reuse has no recorded cost.
			c.onJoined(ctx)
		}
		return res.series, res.err
	case <-ctx.Done():
		g.shared.Leave()
		return nil, ctx.Err()
	}
}

func (c *DrilldownBurstCoalescer) fire(
	key burstKey,
	g *burstGroup,
	fireFn func(ctx context.Context, fields []string) (map[string]fieldResult, error),
) {
	c.mu.Lock()
	if c.pending[key] == g {
		delete(c.pending, key)
	}
	c.mu.Unlock()

	defer g.shared.Close()
	ctx, cancel := context.WithTimeout(g.shared.Context(), 30*time.Second)
	defer cancel()

	var results map[string]fieldResult
	err := ctx.Err() // every waiter left during the window: nothing to scan for
	if err == nil {
		results, err = fireFn(ctx, g.fields)
	}
	if err != nil {
		err = fmt.Errorf("burst coalescer fused query: %w", err)
	}
	for i, f := range g.fields {
		var r fieldResult
		if err != nil {
			r.err = err
		} else if res, ok := results[f]; ok {
			r = res
		} else {
			r.err = fmt.Errorf("burst coalescer: no result for field %q", f)
		}
		g.chans[i] <- r
	}
}

// isLogsQLIdentChar reports whether c is a valid bare LogsQL identifier character
// (ASCII letter, digit, or underscore).
func isLogsQLIdentChar(c rune) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9' || c == '_'
}

// quoteLogsQLIdent wraps a field name in backticks if it contains characters
// that are not safe as bare LogsQL identifiers (letters, digits, underscore).
func quoteLogsQLIdent(name string) string {
	for _, c := range name {
		if !isLogsQLIdentChar(c) {
			return "`" + strings.ReplaceAll(name, "`", "\\`") + "`"
		}
	}
	return name
}

// fusedFieldHits returns a fireFn for DrilldownBurstCoalescer.Submit.
// It fires one VL stats_query_range with count() if (field:*) conditional
// aggregations for all fields, parsing each alias's time series into fieldResult.
//
// VL's count() if (field:*) works on pre-indexed columns without | json / | logfmt.
// extractCommonBase must have stripped parser pipes from commonBase already.
func (p *Proxy) fusedFieldHits(
	orgID, commonBase string,
	start, end time.Time,
	step time.Duration,
) func(ctx context.Context, fields []string) (map[string]fieldResult, error) {
	return func(ctx context.Context, fields []string) (map[string]fieldResult, error) {
		if len(fields) == 0 {
			return map[string]fieldResult{}, nil
		}

		aliasToField := make(map[string]string, len(fields))
		var sb strings.Builder
		for i, f := range fields {
			alias := fmt.Sprintf("_f%d", i)
			aliasToField[alias] = f
			if i > 0 {
				sb.WriteString(", ")
			}
			fmt.Fprintf(&sb, "count() if (%s:*) as %s", quoteLogsQLIdent(f), alias)
		}
		fusedQuery := commonBase + " | stats " + sb.String()

		params := url.Values{}
		params.Set("query", fusedQuery)
		setSlidingStatsRangeParams(params, start, end, step)

		// Acquire the same concurrency slot used by individual stats_query_range calls
		// so burst-fused calls don't bypass the back-pressure contract.
		if sem := p.statsQueryRangeSem; sem != nil && !drilldownCacheOnlyCtx(ctx) {
			select {
			case <-sem:
				defer func() { sem <- struct{}{} }()
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}

		callCtx := context.WithValue(ctx, orgIDKey, orgID)
		resp, err := p.vlPost(callCtx, "/select/logsql/stats_query_range", params)
		if err != nil {
			return nil, err
		}
		defer resp.Body.Close()

		if resp.StatusCode >= 400 {
			body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
			return nil, p.redactedBackendStatusError("fused stats_query_range", resp.StatusCode, body)
		}

		const maxFusedResponseBytes = 64 << 20
		body, err := readBodyLimited(resp.Body, maxFusedResponseBytes)
		if err != nil {
			return nil, err
		}

		v, parseErr := fj.ParseBytes(body)
		if parseErr != nil {
			return nil, fmt.Errorf("parse fused stats_query_range: %w", parseErr)
		}
		if status := string(v.GetStringBytes("status")); status != "success" {
			return nil, fmt.Errorf("fused stats_query_range non-success: %s", status)
		}

		out := make(map[string]fieldResult, len(fields))
		for _, res := range v.GetArray("data", "result") {
			field, ok := aliasToField[string(res.GetStringBytes("metric", "__name__"))]
			if !ok {
				continue
			}
			rawValues := res.GetArray("values")
			samples := make([]rangeMetricSample, 0, len(rawValues))
			for _, pair := range rawValues {
				arr := pair.GetArray()
				if len(arr) < 2 {
					continue
				}
				ts, tsOK := snapSlidingBucketTimestamp(arr[0], start, step)
				if !tsOK {
					continue
				}
				val, parseFloatErr := strconv.ParseFloat(string(arr[1].GetStringBytes()), 64)
				if parseFloatErr != nil {
					continue
				}
				samples = append(samples, rangeMetricSample{
					ts:    ts,
					value: val,
				})
			}
			out[field] = fieldResult{
				series: map[string]manualSeriesSamples{
					"": {Metric: map[string]string{}, Samples: samples},
				},
			}
		}
		return out, nil
	}
}
