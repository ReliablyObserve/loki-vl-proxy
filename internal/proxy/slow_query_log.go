package proxy

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// The slow-query log: a client request at or over -slow-query-threshold, and one VictoriaLogs call at or over
// -slow-upstream-threshold (timed to the end of its body), are counted (loki_vl_proxy_slow_requests_total) and
// logged at WARN whatever the request-log sampling, with their queries and, for a request, its trace: every
// VictoriaLogs call it sent (the LogsQL, its window, status, bytes and time), every proxy-side operation and
// route decision, and every rewrite of its LogQL, each with its offset from the request's start.

// DefaultSlowQueryThreshold and DefaultSlowUpstreamThreshold are -slow-query-threshold and
// -slow-upstream-threshold's defaults, set from measured timings (2026-11-07): a client request is slow at 3 s,
// the 99th percentile of the daily A/B benchmark's cold first loads (3.1 s over 1,334 shape×range rows; 95th 1.0 s)
// and about the slowest 4% of the compose stack's client requests; a VictoriaLogs call is slow at 2 s, rarer than
// 1 in 50 calls on the stack: the 98th percentile of 2,511 calls over 24h of heavy Drilldown use timed to their
// headers (1.96 s), above the 99.9th of 11,458 calls timed to the end of their bodies (99.99% under 2.5 s).
const (
	DefaultSlowQueryThreshold    = 3 * time.Second
	DefaultSlowUpstreamThreshold = 2 * time.Second
)

const (
	// slowTraceMaxSteps bounds a request's trace; further steps are counted, not kept.
	slowTraceMaxSteps = 64
	// slowTraceMaxCacheSteps bounds the cache lookups among them, so a request that reads the cache many times
	// (an inventory scan) keeps room for its VictoriaLogs calls.
	slowTraceMaxCacheSteps = 16
	// slowQueryMaxBytes caps a query's text in a slow line (a split's LogsQL runs to several KB).
	slowQueryMaxBytes = 8 << 10
	// slowLineQueryBudget caps all the query text of one slow_request line (log pipelines cut long lines; Loki's
	// max_line_size defaults to 256 KB): past it, a query is its hash.
	slowLineQueryBudget = 32 << 10
)

// slowTraceStep is one step of a request's trace.
type slowTraceStep struct {
	kind     string // upstream, operation, rewrite, cache
	at       time.Duration
	duration time.Duration
	route    string // upstream path; operation name; cache tier
	outcome  string // operation outcome; upstream body outcome; cache result
	query    string // upstream LogsQL; the rewritten LogQL
	from     string // rewrite: the LogQL before
	start    string // upstream: start, end and step as sent
	end      string
	step     string
	status   int
	bytes    int64
}

// slowTraceOn reports whether the proxy keeps request traces: either slow threshold is set and the slow lines
// are logged (-slow-query-log-level is not off). The trace only feeds the lines.
func (p *Proxy) slowTraceOn() bool {
	return p != nil && !p.slowLogOff && (p.slowQueryThreshold > 0 || p.slowUpstreamThreshold > 0)
}

// ParseSlowQueryLogLevel reads -slow-query-log-level: the level slow lines are logged at (warn, info, debug), or
// off, which logs none and still counts loki_vl_proxy_slow_requests_total.
func ParseSlowQueryLogLevel(s string) (level slog.Level, off bool, err error) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "", "warn":
		return slog.LevelWarn, false, nil
	case "info":
		return slog.LevelInfo, false, nil
	case "debug":
		return slog.LevelDebug, false, nil
	case "off":
		return slog.LevelWarn, true, nil
	}
	return slog.LevelWarn, false, fmt.Errorf("-slow-query-log-level %q: want warn, info, debug or off", s)
}

// traceStep adds a step to the request's trace, when the request keeps one and its log line is not written yet.
// It reports false for work that outlives its request (a background build), whose own slow lines say so.
func traceStep(ctx context.Context, step slowTraceStep) bool {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return false
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if !rt.traceOn || rt.traceClosed {
		return false
	}
	step.at = time.Since(rt.start) - step.duration
	if step.at < 0 {
		step.at = 0
	}
	if step.kind == "cache" {
		if rt.traceCache >= slowTraceMaxCacheSteps {
			rt.traceDropped++
			return true
		}
		rt.traceCache++
	}
	if len(rt.trace) >= slowTraceMaxSteps {
		rt.traceDropped++
		return true
	}
	rt.trace = append(rt.trace, step)
	return true
}

// closeTrace ends the request's trace and returns its steps.
func closeTrace(ctx context.Context) ([]slowTraceStep, int) {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return nil, 0
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	rt.traceClosed = true
	return rt.trace, rt.traceDropped
}

// traceRewrite records a handler rewriting the request's LogQL.
func traceRewrite(ctx context.Context, from, to string) {
	if from != to {
		traceStep(ctx, slowTraceStep{kind: "rewrite", from: from, query: to})
	}
}

// slowQueryText is a query as a slow line carries it: its text, capped, or its hash with
// -slow-query-log-raw-queries=false.
func (p *Proxy) slowQueryText(q string) string {
	if !p.slowQueryLogRawQueries {
		return redactQuery(q, false)
	}
	if len(q) > slowQueryMaxBytes {
		return q[:slowQueryMaxBytes] + "...(" + strconv.Itoa(len(q)) + " bytes)"
	}
	return q
}

// slowUpstreamWindow is the start, end and step a VictoriaLogs call was sent with.
func slowUpstreamWindow(start, end, step string) string {
	var parts []string
	for _, kv := range [][2]string{{"start", start}, {"end", end}, {"step", step}} {
		if kv[1] != "" {
			parts = append(parts, kv[0]+"="+kv[1])
		}
	}
	return strings.Join(parts, " ")
}

// callIsBackground reports a VictoriaLogs call that does not belong to a client request: it runs in the background
// inventory lane, outside any request, or after its request ended (a detached refresh).
func callIsBackground(ctx context.Context) bool {
	if isBackgroundInventory(ctx) {
		return true
	}
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return true
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.traceClosed
}

// observeUpstreamDone records a VictoriaLogs call once its body is read (or the call failed): a step of the
// request's trace and, at or over -slow-upstream-threshold, a slow line and count.
func (p *Proxy) observeUpstreamDone(ctx context.Context, path string, params url.Values, status int, outcome string, bytes int64, total time.Duration) {
	p.finishUpstreamCall(ctx, path, params, status, outcome, bytes, total, false)
}

// finishUpstreamCall is observeUpstreamDone. A caller that already wrote the slow fields on the call's
// upstream_request line (lineWritten) gets the trace step and the count but no second line.
func (p *Proxy) finishUpstreamCall(ctx context.Context, path string, params url.Values, status int, outcome string, bytes int64, total time.Duration, lineWritten bool) {
	if path == "/select/logsql/tail" { // a tail stream lasts as long as its session
		return
	}
	recordFlowVL(ctx, total, bytes)
	if !p.slowTraceOn() {
		// With the slow lines off the slow call is still counted.
		if p.slowLogOff && p.slowUpstreamThreshold > 0 && total >= p.slowUpstreamThreshold {
			p.metrics.RecordSlowRequest("vl", normalizeObservedRoute(path))
		}
		return
	}
	query := params.Get("query")
	inRequest := traceStep(ctx, slowTraceStep{kind: "upstream", route: path, query: query, start: params.Get("start"),
		end: params.Get("end"), step: params.Get("step"), status: status, outcome: outcome, bytes: bytes, duration: total})
	if p.slowUpstreamThreshold <= 0 || total < p.slowUpstreamThreshold {
		return
	}
	route := normalizeObservedRoute(path)
	p.metrics.RecordSlowRequest("vl", route)
	if lineWritten {
		return
	}
	meta := requestRouteMetaFromContext(ctx)
	attrs := []any{
		"http.route", route,
		"loki.api.system", "vl",
		"proxy.direction", "upstream",
		"http.response.status_code", status,
		"event.duration", total.Nanoseconds(),
	}
	attrs = append(attrs, p.slowUpstreamAttrs(ctx, params, outcome, bytes, true)...)
	attrs = append(attrs, p.callerLogAttrs(ctx)...)
	if meta.route != "" {
		attrs = append(attrs, "http.parent_route", meta.route)
	}
	if !inRequest {
		attrs = append(attrs, "proxy.background", true)
	}
	p.log.Log(ctx, p.slowLogLevel, "slow_upstream_request", attrs...)
}

// slowUpstreamAttrs are the fields only a slow VictoriaLogs call line carries: its threshold, its LogsQL (as the
// slow lines write queries), its window, its body and its tenant scope. The line of a failed background call
// (upstream_request) carries them too, so one line says it all. withTenant adds loki.tenant.id after the threshold,
// where the slow_upstream_request line has always had it (the upstream_request line has its own).
func (p *Proxy) slowUpstreamAttrs(ctx context.Context, params url.Values, outcome string, bytes int64, withTenant bool) []any {
	query := params.Get("query")
	attrs := []any{"slow.threshold_ms", p.slowUpstreamThreshold.Milliseconds()}
	if withTenant {
		attrs = append(attrs, "loki.tenant.id", getOrgID(ctx))
	}
	attrs = append(attrs,
		"vl.query", p.slowQueryText(query),
		"vl.window", slowUpstreamWindow(params.Get("start"), params.Get("end"), params.Get("step")),
		"vl.body_bytes", bytes,
		"vl.body_outcome", outcome,
	)
	return p.appendTenantScopeAttrs(ctx, attrs, getOrgID(ctx))
}

// slowUpstreamFailureAttrs are slowUpstreamAttrs for a call that failed before it had a body, when the call is slow
// (at or over -slow-upstream-threshold) and its slow lines are on; nil otherwise.
func (p *Proxy) slowUpstreamFailureAttrs(ctx context.Context, path string, params url.Values, total time.Duration) []any {
	if path == "/select/logsql/tail" || !p.slowTraceOn() || p.slowUpstreamThreshold <= 0 || total < p.slowUpstreamThreshold {
		return nil
	}
	return p.slowUpstreamAttrs(ctx, params, "error", 0, false)
}

// slowRequestExempt reports a route whose requests last as long as a client keeps them open (live tail).
func slowRequestExempt(endpoint, route string) bool {
	return strings.Contains(endpoint, "tail") || strings.HasSuffix(route, "/tail")
}

// slowRequest is a client request at or over -slow-query-threshold, ready to be written as a slow line.
type slowRequest struct {
	endpoint, route string
	status          int
	elapsed         time.Duration
	telemetry       requestTelemetrySnapshot
	query           string // the LogQL as a slow line carries it
	tenant          string
	trace           []map[string]any
	dropped         int
}

// noteSlowRequest ends the request's trace and, for a request at or over -slow-query-threshold, counts it and
// returns it (nil for a request that is not slow, a live tail, or with the slow lines off). The caller writes the
// slow line: logSlowRequest, or with -log-compact writeSlowRequest, which holds the request line's fields too.
func (p *Proxy) noteSlowRequest(ctx context.Context, endpoint, route, query string, status int, elapsed time.Duration, telemetry requestTelemetrySnapshot) *slowRequest {
	steps, dropped := closeTrace(ctx)
	if p.slowQueryThreshold <= 0 || elapsed < p.slowQueryThreshold || slowRequestExempt(endpoint, route) {
		return nil
	}
	p.metrics.RecordSlowRequest("loki", route)
	if p.slowLogOff {
		return nil
	}
	// Steps are added as they finish; the line lists them as they started. A query is written once (a split's
	// checks repeat its base query): a step repeating one names the step that holds it; past the line's budget a
	// query is its hash.
	sort.SliceStable(steps, func(i, j int) bool { return steps[i].at < steps[j].at })
	budget := slowLineQueryBudget - len(query)
	seen := map[string]int{}
	text := func(step int, q string) any {
		if j, ok := seen[q]; ok {
			return map[string]int{"same_as_step": j}
		}
		seen[q] = step
		t := p.slowQueryText(q)
		if budget -= len(t); budget < 0 {
			return redactQuery(q, false)
		}
		return t
	}
	trace := make([]map[string]any, 0, len(steps))
	for i, s := range steps {
		entry := map[string]any{"kind": s.kind, "at_ms": s.at.Milliseconds()}
		switch s.kind {
		case "upstream":
			entry["route"] = s.route
			entry["query"] = text(i, s.query)
			entry["window"] = slowUpstreamWindow(s.start, s.end, s.step)
			entry["status"] = s.status
			entry["bytes"] = s.bytes
			entry["outcome"] = s.outcome
			entry["duration_ms"] = s.duration.Milliseconds()
		case "operation":
			entry["operation"] = s.route
			entry["outcome"] = s.outcome
			entry["duration_ms"] = s.duration.Milliseconds()
		case "rewrite":
			entry["from"] = text(i, s.from)
			entry["to"] = text(i, s.query)
		case "cache":
			entry["tier"] = s.route
			entry["result"] = s.outcome
			entry["bytes"] = s.bytes
			entry["duration_ms"] = s.duration.Milliseconds()
		}
		trace = append(trace, entry)
	}
	tenant := getOrgID(ctx)
	if tenant == "" {
		if r := requestRouteMetaFromContext(ctx).req; r != nil {
			tenant = r.Header.Get("X-Scope-Orgid")
		}
	}
	return &slowRequest{endpoint: endpoint, route: route, status: status, elapsed: elapsed, telemetry: telemetry,
		query: p.slowQueryText(query), tenant: sanitizeCallerValue(tenant, callerIdentityMaxBytes), trace: trace, dropped: dropped}
}

// logSlowRequest writes the slow line of a client request: its own fields, as it always has.
func (p *Proxy) logSlowRequest(ctx context.Context, s *slowRequest) {
	telemetry := s.telemetry
	attrs := []any{
		"http.route", s.route,
		"loki.request.type", s.endpoint,
		"loki.api.system", "loki",
		"proxy.direction", "downstream",
		"http.response.status_code", s.status,
		"event.duration", s.elapsed.Nanoseconds(),
		"slow.threshold_ms", p.slowQueryThreshold.Milliseconds(),
		"loki.tenant.id", s.tenant,
		"loki.query", s.query,
		"cache.result", telemetry.cacheResult,
		"upstream.calls", telemetry.upstreamCalls,
		"upstream.duration_ms", telemetry.upstreamDuration.Milliseconds(),
		"proxy.steps", s.trace,
	}
	attrs = append(attrs, telemetry.flow.logAttrs(s.elapsed, telemetry.sharedWait)...)
	attrs = telemetry.inventory.appendLogAttrs(attrs)
	attrs = appendInventorySlowLogAttrs(ctx, attrs)
	attrs = append(attrs, "flow.vl.rows", telemetry.flow.vlRows)
	attrs = p.appendTenantScopeAttrs(ctx, attrs, s.tenant)
	attrs = append(attrs, p.callerLogAttrs(ctx)...)
	if s.dropped > 0 {
		attrs = append(attrs, "proxy.steps_dropped", s.dropped)
	}
	p.log.Log(ctx, p.slowLogLevel, "slow_request", attrs...)
}

// setLogAttr sets key in a key-value list, replacing its value or appending the pair.
func setLogAttr(attrs []any, key string, value any) []any {
	for i := 0; i+1 < len(attrs); i += 2 {
		if k, _ := attrs[i].(string); k == key {
			attrs[i+1] = value
			return attrs
		}
	}
	return append(attrs, key, value)
}

// writeSlowRequest (-log-compact) writes a slow request's one slow line: every field of its request line (requestAttrs) and the
// slow ones, so the slow line says all the request line says. A key both hold has the slow line's value: the
// LogQL of the slow line (the request line's is cut at 200 bytes and ignores -slow-query-log-raw-queries), and the
// tenant as the slow line sanitises it.
func (p *Proxy) writeSlowRequest(ctx context.Context, s *slowRequest, requestAttrs []any) {
	attrs := requestAttrs
	attrs = setLogAttr(attrs, "loki.tenant.id", s.tenant)
	attrs = setLogAttr(attrs, "loki.query", s.query)
	attrs = setLogAttr(attrs, "flow.vl.rows", s.telemetry.flow.vlRows)
	attrs = append(attrs, "slow.threshold_ms", p.slowQueryThreshold.Milliseconds(), "proxy.steps", s.trace)
	attrs = p.appendTenantScopeAttrs(ctx, attrs, s.tenant)
	if s.dropped > 0 {
		attrs = append(attrs, "proxy.steps_dropped", s.dropped)
	}
	p.log.Log(ctx, p.slowLogLevel, "slow_request", attrs...)
}
