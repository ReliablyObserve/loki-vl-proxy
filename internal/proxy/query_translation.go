package proxy

import (
	"bufio"
	"bytes"
	"context"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/clientprofile"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/observability"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

//nolint:gocyclo // middleware wraps every request with telemetry, client/tenant attribution, panic guards and structured logging; complexity is inherent to instrumentation.
func (p *Proxy) requestLogger(endpoint, route string, next http.HandlerFunc) http.Handler {
	answerCacheHits, answerCacheMisses, answerCacheShared := p.metrics.EndpointCacheCounters(endpoint, route)
	timeShapeEndpoint, timeShaped := metrics.TimeShapeEndpointIndex(endpoint)
	// Boxed once for the request line, so a request does not box them again.
	routeAttr, endpointAttr := any(route), any(endpoint)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		tenant := r.Header.Get("X-Scope-OrgID")
		query := r.FormValue("query")
		var visibility *metrics.QueryVisibility
		if timeShaped {
			window := readClientWindow(endpoint, r)
			if p.enableQueryAnalytics {
				visibility = clientVisibility(r, endpoint, start, window)
			}
			if end, aligned, ok := p.requestTimeShape(endpoint, r, start, window); ok {
				p.metrics.RecordRequestTimeShape(timeShapeEndpoint, end, aligned)
			}
		}
		clientID, _ := p.resolveClient(r)
		p.metrics.RecordClientInflight(clientID, 1)
		defer p.metrics.RecordClientInflight(clientID, -1)

		rt := newRequestTelemetry()
		rt.start, rt.traceOn = start, p.slowTraceOn()
		rt.cancelRoot = r.Context() // its end before the handler returns: the client went away (proxyCanceled)
		rt.noteClientDeadline(r.Context())
		ctx := context.WithValue(r.Context(), requestTelemetryKey, rt)
		ctx = context.WithValue(ctx, requestRouteMetaKey, requestRouteMeta{endpoint: endpoint, route: route, req: r})
		var trace *requestTrace
		if p.traces != nil {
			ctx, trace = p.traces.start(ctx, r.Header, route, start)
		} else if p.logSchema != logSchemaLegacy || p.logBody != logBodyEvent {
			ctx = withLogCorrelation(ctx, r.Header)
		}
		grafanaProfile := detectGrafanaClientProfile(r, endpoint, route)
		ctx = clientprofile.With(ctx, grafanaProfile)
		p.caps.ObserveClient(grafanaProfile.client)
		ctx = withExecutionLimits(ctx, p.requestExecutionLimits(tenant))
		reqWithTelemetry := r.WithContext(ctx)
		sc := &statusCapture{ResponseWriter: w, code: 200, logCtx: ctx}
		if endpoint == "query_range" {
			rt.answerRoot = sc // the writer a streamed answer goes to (answer_stream.go)
		}
		if p.debugVLCallsHeader {
			steps := &stepDebug{}
			reqWithTelemetry = reqWithTelemetry.WithContext(context.WithValue(ctx, stepDebugKey{}, steps))
			sc.beforeHeader = func(h http.Header) {
				steps.headers(h, p.queryPlanLowering)
				rt.setVLCallsHeaders(h)
				p.setCapabilitiesHeader(ctx, h)
			}
		}
		next.ServeHTTP(sc, reqWithTelemetry)
		// Whether the client had gone away by the answer: work of the request cancelled from now on is the client's
		// if it had, the proxy's if not (proxyCanceled).
		gone := errors.Is(r.Context().Err(), context.Canceled)
		rt.mu.Lock()
		rt.handlerDone, rt.clientGone = true, gone
		rt.mu.Unlock()

		elapsed := time.Since(start)
		// The client request's outcome, counted once: a 499 is the client's when it went away, else the proxy's.
		p.metrics.RecordDownstreamOutcome(endpoint, metrics.RequestOutcome(sc.code, !gone))
		telemetry := snapshotTelemetry(reqWithTelemetry.Context())
		// The Loki answer cache's outcome of the request as a whole (the
		// request line's cache.result): a nested lookup of the same request
		// (the step layer's) leaves one result.
		switch telemetry.cacheResult {
		case cacheResultHit:
			answerCacheHits.Add(1)
		case "miss":
			answerCacheMisses.Add(1)
		case cacheResultShared:
			answerCacheShared.Add(1)
		}
		slow := p.noteSlowRequest(reqWithTelemetry.Context(), endpoint, route, query, sc.code, elapsed, telemetry)
		if slow != nil && !p.logCompact {
			// The slow line first, whatever the sampling, then the request line: as it always has.
			p.logSlowRequest(reqWithTelemetry.Context(), slow)
			slow = nil
		}
		// The proxy's own time: neither its VictoriaLogs calls nor the time it waited for identical work in flight.
		proxyOverhead := max(elapsed-telemetry.upstreamDuration-telemetry.sharedWait, 0)
		p.metrics.RecordUpstreamCallsPerRequestWithRoute(endpoint, route, telemetry.upstreamCalls)
		flow := telemetry.flow.metricsFlow(elapsed, telemetry.sharedWait)
		flow.CacheReads = telemetry.cacheReads.counts()
		if trace != nil {
			trace.finish(p.traces, sc.code, elapsed, flow)
		}
		p.metrics.RecordRequestFlow(endpoint, route, flow)
		served := servedClass(sc.code, telemetry.flow.vlCalls, telemetry.flow.cacheHits(), telemetry.reuse)
		p.metrics.RecordServedRequest(endpoint, route, served, elapsed, int64(sc.bytesWritten), metrics.VLWork{
			Calls: int64(telemetry.flow.vlCalls), Duration: telemetry.flow.vlDur, Bytes: telemetry.flow.vlBytes, Rows: telemetry.flow.vlRows})

		// Per-tenant metrics
		p.metrics.RecordTenantRequestWithRoute(tenant, endpoint, route, sc.code, elapsed)
		if visibility != nil {
			finishVisibility(reqWithTelemetry.Context(), visibility, query, start, elapsed, sc.bytesWritten, served, &telemetry.flow)
			visibility.CacheResult = telemetry.cacheResult
			visibility.SharedWaitUS = telemetry.sharedWait.Microseconds()
			p.metrics.RecordQueryReadPath(visibility)
		} else if timeShaped && p.basicQueryAnalytics {
			p.recordBasicQueryCost(endpoint, query, elapsed, served, telemetry.flow.cacheHits(), rt)
		}
		p.recordCallerCost(reqWithTelemetry.Context(), tenant, query, sc.code, elapsed,
			vlCost{telemetry.flow.vlCalls, telemetry.flow.vlDur, telemetry.flow.vlBytes, telemetry.flow.vlRows}, visibility)

		// Per-client identity metrics (Grafana user > tenant > IP)
		p.metrics.RecordClientIdentityWithRoute(clientID, endpoint, route, elapsed, int64(sc.bytesWritten))
		p.metrics.RecordClientStatusWithRoute(clientID, endpoint, route, sc.code)
		p.metrics.RecordClientQueryLengthWithRoute(clientID, endpoint, route, len(query))

		// Client error categorization
		if sc.code >= 400 && sc.code < 500 {
			reason := "bad_request"
			switch sc.code {
			case 400:
				reason = "bad_request"
			case 429:
				reason = "rate_limited"
			case 404:
				reason = "not_found"
			case 413:
				reason = "body_too_large"
			case lokierr.StatusClientClosedRequest:
				// The client went away; the status follows Loki's 499.
				reason = "canceled"
			}
			p.metrics.RecordClientErrorWithRoute(endpoint, route, reason)
		}

		// Adaptive request log sampling:
		// - At low rate (<QuietThreshold req/s): log every request individually
		// - At high rate: suppress OK traffic, emit periodic digest; errors always counted,
		//   collapsed into digest at high error rates
		logLevel := slog.LevelInfo
		if sc.code >= 500 {
			logLevel = slog.LevelError
		} else if sc.code >= 400 {
			logLevel = slog.LevelWarn
		}
		reqCtx := reqWithTelemetry.Context()
		// -log-compact: a slow request writes its one slow line, with the request line's fields, whatever the
		// sampling, when the logger lets that line through.
		slowLine := slow != nil && p.log.Enabled(reqCtx, p.slowLogLevel)
		// requestAttrs appends the fields of the request line to logAttrs (the caller's stack array, so the default path
		// allocates what it always did). A slow request writes them on its slow line.
		requestAttrs := func(logAttrs []interface{}) []interface{} {
			authUser, authSource := p.resolveAuth(r)
			clientAddr := forwardedClientAddress(r, p.metricsTrustProxyHeaders)
			peerAddr, _ := splitHostPortValue(r.RemoteAddr)
			grafanaVersion := grafanaProfile.version
			upstreamDurationByTypeMs := make(map[string]int64, len(telemetry.upstreamDurationByType))
			for key, value := range telemetry.upstreamDurationByType {
				upstreamDurationByTypeMs[key] = value.Milliseconds()
			}
			internalDurationByTypeMs := make(map[string]int64, len(telemetry.internalDurationByType))
			for key, value := range telemetry.internalDurationByType {
				internalDurationByTypeMs[key] = value.Milliseconds()
			}
			logAttrs = append(logAttrs,
				"http.route", routeAttr,
				"url.path", r.URL.Path,
				"http.request.method", r.Method,
				"http.response.status_code", sc.code,
				"loki.request.type", endpointAttr,
				"loki.api.system", "loki",
				"proxy.direction", "downstream",
				"event.duration", elapsed.Nanoseconds(),
				"loki.tenant.id", tenant,
				"loki.query", truncateQuery(query, 200),
				"cache.result", telemetry.cacheResult,
				"proxy.duration_ms", elapsed.Milliseconds(),
				"proxy.overhead_ms", proxyOverhead.Milliseconds(),
				"upstream.calls", telemetry.upstreamCalls,
				"upstream.duration_ms", telemetry.upstreamDuration.Milliseconds(),
				"upstream.status_code", telemetry.upstreamLastCode,
				"upstream.error", telemetry.upstreamErrorSeen,
			)
			logAttrs = append(logAttrs, telemetry.flow.logAttrs(elapsed, telemetry.sharedWait)...)
			// The rows and reuse counts are written only when the request had them, so other lines keep their size.
			logAttrs = append(logAttrs, "flow.served", servedClassNames[served])
			if visibility != nil {
				logAttrs = appendVisibilityAttrs(logAttrs, visibility)
			}
			if telemetry.flow.vlRows > 0 {
				logAttrs = append(logAttrs, "flow.vl.rows", telemetry.flow.vlRows)
			}
			if telemetry.reuse.recorded > 0 || telemetry.reuse.unknown > 0 {
				logAttrs = append(logAttrs, "flow.reuse.recorded", int(telemetry.reuse.recorded), "flow.reuse.unknown", int(telemetry.reuse.unknown))
			}
			logAttrs = telemetry.inventory.appendLogAttrs(logAttrs)
			logAttrs = appendInventorySlowLogAttrs(reqCtx, logAttrs)
			logAttrs = append(logAttrs, p.callerLogAttrs(reqCtx)...)
			if len(telemetry.upstreamCallsByType) > 0 {
				logAttrs = append(logAttrs, "upstream.call_types", len(telemetry.upstreamCallsByType))
			}
			if len(upstreamDurationByTypeMs) > 0 {
				logAttrs = append(logAttrs, "upstream.duration_types", len(upstreamDurationByTypeMs))
			}
			if len(telemetry.internalOpsByType) > 0 {
				logAttrs = append(logAttrs, "proxy.operation_types", len(telemetry.internalOpsByType))
			}
			if len(internalDurationByTypeMs) > 0 {
				logAttrs = append(logAttrs, "proxy.operation_duration_types", len(internalDurationByTypeMs))
			}
			if p.log.Enabled(reqCtx, slog.LevelDebug) {
				if len(telemetry.upstreamCallsByType) > 0 {
					logAttrs = append(logAttrs, "upstream.calls_by_type", telemetry.upstreamCallsByType)
				}
				if len(upstreamDurationByTypeMs) > 0 {
					logAttrs = append(logAttrs, "upstream.duration_ms_by_type", upstreamDurationByTypeMs)
				}
				if len(telemetry.internalOpsByType) > 0 {
					logAttrs = append(logAttrs, "proxy.operations_by_type", telemetry.internalOpsByType)
				}
				if len(internalDurationByTypeMs) > 0 {
					logAttrs = append(logAttrs, "proxy.operation_duration_ms_by_type", internalDurationByTypeMs)
				}
			}
			if clientAddr != "" {
				logAttrs = append(logAttrs, "client.address", clientAddr)
			}
			if peerAddr != "" {
				logAttrs = append(logAttrs, "network.peer.address", peerAddr)
			}
			if userAgent := strings.TrimSpace(r.Header.Get("User-Agent")); userAgent != "" {
				logAttrs = append(logAttrs, "user_agent.original", userAgent)
			}
			if grafanaVersion != "" {
				logAttrs = append(logAttrs, "grafana.version", grafanaVersion)
			}
			if grafanaProfile.runtimeFamily != "" {
				logAttrs = append(logAttrs, "grafana.runtime.family", grafanaProfile.runtimeFamily)
			}
			if grafanaProfile.drilldownProfile != "" {
				logAttrs = append(logAttrs, "grafana.drilldown.profile", grafanaProfile.drilldownProfile)
			}
			if grafanaProfile.datasourceProfile != "" {
				logAttrs = append(logAttrs, "grafana.datasource.profile", grafanaProfile.datasourceProfile)
			}
			if authUser != "" {
				// authUser is the Basic-Auth username, read from the Authorization
				// header — credential material. We never emit the value (or anything
				// derived from it) to the log, only the auth *mechanism* (a constant
				// like "basic_auth"). Identity for audit is carried by the
				// trusted-proxy enduser.* fields instead. This keeps credential data
				// out of logs entirely (CodeQL go/clear-text-logging).
				logAttrs = append(logAttrs, "auth.source", authSource)
			}
			return logAttrs
		}
		if !p.log.Enabled(reqCtx, logLevel) {
			// Still feed the sampler for digest stats even when level is disabled.
			if p.requestSampler != nil {
				p.requestSampler.ShouldLog(observability.RequestInfo{
					StatusCode:  sc.code,
					LatencyMs:   elapsed.Milliseconds(),
					CacheHit:    telemetry.cacheResult == cacheResultHit,
					CacheShared: telemetry.cacheResult == cacheResultShared,
				})
			}
			if slowLine {
				p.writeSlowRequest(reqCtx, slow, requestAttrs(make([]interface{}, 0, 88)))
			}
			return
		}

		// Emit periodic digest if interval elapsed.
		if p.requestSampler != nil {
			if attrs := p.requestSampler.DigestAttrs(); attrs != nil {
				dr := slog.NewRecord(time.Now(), slog.LevelInfo, "request_digest", 0)
				dr.AddAttrs(attrs...)
				_ = p.log.Handler().Handle(reqCtx, dr)
			}
		}

		// Adaptive sampling decision.
		shouldLog := true
		if p.requestSampler != nil {
			shouldLog = p.requestSampler.ShouldLog(observability.RequestInfo{
				StatusCode:  sc.code,
				LatencyMs:   elapsed.Milliseconds(),
				Query:       r.FormValue("query"),
				CacheHit:    telemetry.cacheResult == cacheResultHit,
				CacheShared: telemetry.cacheResult == cacheResultShared,
				Endpoint:    endpoint,
				Route:       route,
				Tenant:      tenant,
			})
		} else if p.logSampleN > 1 && sc.code < 400 {
			// Legacy fallback: static sampling when sampler not initialized.
			if p.logSampleCount.Add(1)%p.logSampleN != 0 {
				shouldLog = false
			}
		}
		if slowLine {
			// The slow line holds every field of the request line, so an INFO request line is not written beside it.
			p.writeSlowRequest(reqCtx, slow, requestAttrs(make([]interface{}, 0, 88)))
			if logLevel == slog.LevelInfo {
				return
			}
		}
		if !shouldLog && trace == nil {
			return
		}
		p.log.Log(reqCtx, logLevel, "request", requestAttrs(make([]interface{}, 0, 88))...) // 88 values: 1408 B, a size class
	})
}

func truncateQuery(q string, maxLen int) string {
	if len(q) <= maxLen {
		return q
	}
	return q[:maxLen] + "..."
}

func detectGrafanaClientProfile(r *http.Request, endpoint, route string) grafanaClientProfile {
	client := clientprofile.Detect(r.Header)
	profile := grafanaRuntimeProfile(r, endpoint, route)
	profile.client = client
	// The Grafana family keeps its earlier reading of the User-Agent; the version that leaves the proxy (log lines,
	// the VictoriaLogs request headers, drilldown-limits) is the normalised one, or none.
	profile.version, profile.datasourceVersion = "", ""
	if client.Grafana.Known {
		// The User-Agent's own text when it is the label already (the usual case), so no string is built.
		if profile.version = parseGrafanaVersionFromUserAgent(r.Header.Get("User-Agent")); !client.Grafana.IsLabel(profile.version) {
			profile.version = client.Grafana.Label()
		}
	}
	if client.Datasource.Known {
		if profile.datasourceVersion = userAgentToken(r.Header.Get("User-Agent"), " loki/"); !client.Datasource.IsLabel(profile.datasourceVersion) {
			profile.datasourceVersion = client.Datasource.Label()
		}
	}
	return profile
}

// userAgentToken is the text after token in ua, up to the first character that is not a digit or a dot.
func userAgentToken(ua, token string) string {
	i := strings.Index(ua, token)
	if i < 0 {
		return ""
	}
	rest := ua[i+len(token):]
	end := 0
	for end < len(rest) && (rest[end] == '.' || rest[end] >= '0' && rest[end] <= '9') {
		end++
	}
	return rest[:end]
}

// grafanaRuntimeProfile is the string profile the response cache key and the Drilldown windowing read (surface,
// runtime family, Drilldown and datasource profiles), without the typed client profile: the cache key computes it
// on every lookup and needs nothing more.
func grafanaRuntimeProfile(r *http.Request, endpoint, route string) grafanaClientProfile {
	version := parseGrafanaVersionFromUserAgent(r.Header.Get("User-Agent"))
	sourceTag := parseGrafanaSourceTag(r.Header.Values("X-Query-Tags"))
	surface := "unknown"

	sourceLower := strings.ToLower(sourceTag)
	switch {
	case strings.Contains(sourceLower, "lokiexplore"), strings.Contains(sourceLower, "drilldown"):
		surface = "grafana_drilldown"
	case strings.Contains(sourceLower, "loki"):
		surface = "grafana_loki_datasource"
	}

	// Fallback: infer surface from endpoint family when request is known to come from Grafana.
	if surface == "unknown" && version != "" {
		switch endpoint {
		case "patterns", "detected_fields", "detected_labels", "volume", "volume_range", "drilldown_limits":
			surface = "grafana_drilldown"
		default:
			if strings.HasPrefix(route, "/loki/api/") {
				surface = "grafana_loki_datasource"
			}
		}
	}

	major := parseGrafanaRuntimeMajor(version)
	runtimeFamily := ""
	switch {
	case major >= 12:
		runtimeFamily = "12.x+"
	case major == 11:
		runtimeFamily = "11.x"
	case major > 0:
		runtimeFamily = strconv.Itoa(major) + ".x"
	}

	drilldownProfile := ""
	if surface == "grafana_drilldown" {
		switch {
		case major >= 12:
			drilldownProfile = "drilldown-v2"
		case major == 11:
			drilldownProfile = "drilldown-v1"
		}
	}

	datasourceProfile := ""
	if surface == "grafana_loki_datasource" {
		switch {
		case major >= 12:
			datasourceProfile = "grafana-datasource-v12"
		case major == 11:
			datasourceProfile = "grafana-datasource-v11"
		}
	}

	return grafanaClientProfile{
		surface:           surface,
		sourceTag:         sourceTag,
		version:           version,
		runtimeMajor:      major,
		runtimeFamily:     runtimeFamily,
		drilldownProfile:  drilldownProfile,
		datasourceProfile: datasourceProfile,
	}
}

func parseGrafanaSourceTag(values []string) string {
	for _, raw := range values {
		for _, part := range strings.Split(raw, ",") {
			part = strings.TrimSpace(part)
			if part == "" {
				continue
			}
			key, val, ok := strings.Cut(part, "=")
			if !ok {
				continue
			}
			if !strings.EqualFold(strings.TrimSpace(key), "source") {
				continue
			}
			clean := strings.Trim(strings.TrimSpace(val), `"`)
			if clean != "" {
				return clean
			}
		}
	}
	return ""
}

func parseGrafanaVersionFromUserAgent(userAgent string) string {
	userAgent = strings.TrimSpace(userAgent)
	if userAgent == "" {
		return ""
	}
	lower := strings.ToLower(userAgent)
	idx := strings.Index(lower, "grafana/")
	if idx < 0 {
		return ""
	}
	rest := userAgent[idx+len("grafana/"):]
	end := 0
	for end < len(rest) {
		ch := rest[end]
		if (ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || ch == '.' || ch == '-' {
			end++
			continue
		}
		break
	}
	version := strings.Trim(rest[:end], ".-")
	return version
}

func parseGrafanaRuntimeMajor(version string) int {
	if version == "" {
		return 0
	}
	majorPart := version
	if idx := strings.IndexByte(majorPart, '.'); idx >= 0 {
		majorPart = majorPart[:idx]
	}
	major, err := strconv.Atoi(majorPart)
	if err != nil {
		return 0
	}
	return major
}

func deriveEnduserName(clientID, clientSource string) string {
	switch clientSource {
	case "grafana_user", "forwarded_user", "webauth_user", "auth_request_user", "user_header":
		return clientID
	default:
		return ""
	}
}

// translateQuery translates a LogQL query to LogsQL, applying label name translation.
func (p *Proxy) translateQuery(logql string) (string, error) {
	return p.translateQueryWithContext(context.Background(), logql)
}

// translateBinOpSide translates one side of a binary expression into its physical operator. A scalar literal
// (e.g. "100") is read as it is written, without translation: the translator cannot handle bare numeric literals.
func (p *Proxy) translateBinOpSide(ctx context.Context, expr logqlpkg.Expr) (physical.Op, error) {
	return p.translateBinOpSideText(ctx, expr, "")
}

// translateBinOpSideText is translateBinOpSide of an operand whose printed text is already in hand (text, or empty
// to print it here).
func (p *Proxy) translateBinOpSideText(ctx context.Context, expr logqlpkg.Expr, text string) (physical.Op, error) {
	if lit, ok := expr.(*logqlpkg.LiteralExpr); ok {
		return binaryOperand(lit.String())
	}
	if text == "" {
		text = expr.String()
	}
	logsql, err := p.translateQueryWithContext(ctx, text)
	if err != nil {
		return nil, err
	}
	return binaryOperand(logsql)
}

// translateLogResponseQuery translates the query of a query or query_range
// request: a log query goes through backendLogQuery first (see there).
func (p *Proxy) translateLogResponseQuery(ctx context.Context, logql string) (string, error) {
	query, keepLine := p.backendLogQuery(logql)
	translated, err := p.translateQueryOpts(ctx, query, keepLine)
	if check := unwrapCheckFrom(ctx); err == nil && check != nil {
		lowered := translated
		translated = check.numericQuery(logql, translated)
		p.observeNumericRead(ctx, check, translated)
		p.noteNumericStatsTree(ctx, check, logql, lowered, translated)
	}
	return translated, err
}

func (p *Proxy) translateQueryWithContext(ctx context.Context, logql string) (string, error) {
	query, err := p.translateQueryOpts(ctx, logql, false)
	if check := unwrapCheckFrom(ctx); err == nil && check != nil {
		lowered := query
		query = check.numericQuery(logql, query)
		p.observeNumericRead(ctx, check, query)
		p.noteNumericStatsTree(ctx, check, logql, lowered, query)
	}
	return query, err
}

// templateTranslateRefusal is Loki's fixed 500 for a template function VictoriaLogs' format pipe would print as text
// where the answer reads it. A request whose handler decided it for the whole query (templateRootRefusal) is not
// decided again for one of its operands, which the aggregations around it may read differently.
func templateTranslateRefusal(ctx context.Context, logql string) error {
	if templatesChecked(ctx) {
		return nil
	}
	return templateFunctionOnVictoriaLogs(logql)
}

// restoreGroupedLevel applies the same stream label restoration to both
// translation paths before caching the final query.
func restoreGroupedLevel(normalized string, streamLabels []string, text string) string {
	if len(streamLabels) == 1 && streamLabels[0] == "level" && isBareLevelCount(normalized) {
		return translator.RestoreStreamLevel(text)
	}
	return text
}

// translateQueryOpts translates a query; keepLine translates a log query
// with translator.TranslateLogQueryKeepingLine.
func (p *Proxy) translateQueryOpts(ctx context.Context, logql string, keepLine bool) (string, error) {
	start := time.Now()
	normalized := strings.TrimSpace(logql)
	switch normalized {
	case "", "*", `"*"`, "`*`":
		p.observeInternalOperation(ctx, "translate_query", "passthrough", time.Since(start))
		return "*", nil
	}
	if err := templateTranslateRefusal(ctx, normalized); err != nil {
		return "", err
	}
	cacheKey := normalized
	if keepLine {
		cacheKey = "\x00keep-line\x00" + normalized
	}
	baseIdentity := streamIdentityOnly(ctx)
	if baseIdentity {
		// A window the dynamic identity's evaluators do not read (dynamicIdentityWindows): the string translator's
		// text, kept apart from the lowering's.
		cacheKey = "\x00stream-identity\x00" + cacheKey
	}
	if absentPresence(ctx) {
		// The presence query of an absent_over_time: the translator's text over an unpack, kept apart from a client's
		// sum, which the lowering writes with no unpack (absentPresenceKey).
		cacheKey = "\x00absent-presence\x00" + cacheKey
	}
	ahead := !baseIdentity && identityAhead(ctx)
	if ahead {
		// A root dynamic identity over a range longer than the step (dynamicIdentityWindows): the lowering's text with
		// the series hash before the unwrap gate, kept apart from the text of the instant and step-bucket requests.
		cacheKey = "\x00identity-ahead\x00" + cacheKey
	}
	cacheKey, rootIdentity := rootIdentityCacheKey(ctx, baseIdentity || ahead, cacheKey)
	cacheKey, firstWins := logfmtFirstWinsCacheKey(ctx, cacheKey)
	streamLabels := p.plainStreamLabelNames(ctx, normalized)
	if len(streamLabels) > 0 {
		cacheKey += streamLabelsCacheKey(streamLabels)
	}
	lt := p.labelsFor(ctx) // outside configMu: it may read the routing under it
	// The translator the request's view was made from (the routing's snapshot at the request's start): a text made
	// with it is not cached once a field-mapping reload has replaced it (cacheTranslation).
	configured := p.routingForContext(ctx).translator
	// The text reads the aliases learned in the request's VictoriaLogs tenant scope (label_alias_scopes.go): the key
	// names the scope, and no later translator gives the same key.
	cacheKey += lt.aliasMemoKey()
	exact := p.exactRegexps()
	cacheKey += exactTranslationKey(exact, normalized, lt.reservedRegexpMappings)
	if p.translationCache != nil {
		if cached, ok := p.translationCache.Get(cacheKey); ok {
			p.observeInternalOperation(ctx, "translate_query", "cache_hit", time.Since(start))
			return string(cached), nil
		}
	}

	type translationResult struct {
		query string
		err   error
	}
	led := false // this call ran the translation; the others waited for it
	v, _, _ := p.translationGroup.Do(cacheKey, func() (interface{}, error) {
		led = true
		if p.translationCache != nil {
			if cached, ok := p.translationCache.Get(cacheKey); ok {
				return translationResult{query: string(cached)}, nil
			}
		}

		p.configMu.RLock()
		labelFn := translate.WithStreamLabels(lt.ToVL, streamLabels)
		streamFieldsMap := p.streamFieldsMap
		p.configMu.RUnlock()

		caps := p.logsqlCapabilities()
		caps.NoDetectedLevelBodyScan = !p.detectedLevelBodyScan
		caps.ExactRegexps = exact // the key's reading of the gate (cacheKey)

		canon := logqlpkg.CanonicalizeLogRanges(normalized)
		// A query the typed lowering covers is served from it: the same text, so the shadow has nothing to compare.
		if p.queryPlanLowering {
			prof := p.loweringProfile(labelFn, streamFieldsMap, caps, keepLine)
			prof = lt.withAliases(prof)
			prof = lt.withStoredSpellings(prof)
			// A root identity over a range longer than the step writes its series hash ahead of the gate.
			prof.IdentityAhead = ahead
			prof.RootIdentity = rootIdentity
			prof.LogfmtFirstWins = firstWins
			// Only the text served here: the delete filter, the shadows and the verdicts keep the derivation alone.
			prof.ServiceNameStreamLabelOnly = p.serviceNameStreamLabelOnly
			// The planning budget (query_budget.go) stops the lowering at a node; a stopped lowering must not fall back
			// to the string translator, which would do the work again.
			seg := p.beginPlan(ctx, p.limits())
			prof.Budget = budgetOf(seg)
			lowered, ok := p.lowerTranslation(ctx, canon, prof, baseIdentity)
			stopped := !ok && seg.Exhausted()
			if stopped {
				err := p.planTrip(ctx, "lowering", seg)
				seg.end(false)
				return translationResult{err: err}, nil
			}
			seg.end(false)
			if ok {
				lowered = restoreGroupedLevel(normalized, streamLabels, lowered)
				return translationResult{query: p.cacheTranslation(configured, cacheKey, lowered)}, nil
			}
		}

		translate := translator.TranslateLogQLWithCapabilities
		if keepLine {
			translate = translator.TranslateLogQueryKeepingLine
		}
		// The string translator is not interrupted while it runs; the planning budget is asked once it returns, before
		// its text is cached or read by the handlers: a translation over the budget is refused here, not after the
		// handlers' readers of the translated text.
		seg := p.beginPlan(ctx, p.limits())
		translated, err := translate(canon, labelFn, streamFieldsMap, caps)
		if seg.Exhausted() {
			tripErr := p.planTrip(ctx, "translation", seg)
			seg.end(false)
			return translationResult{err: tripErr}, nil
		}
		seg.end(false)
		// The lowering shadow (-translate-shadow-sample) sees the options the translator saw and its answer, once
		// the answer is final; it runs in the background and changes nothing here.
		if err != nil {
			if p.loweringShadow != nil {
				p.shadowLowering(shadowInput{query: normalized, keepLine: keepLine, label: labelFn, streamFields: streamFieldsMap, caps: caps, legacyErr: err, guardBytes: p.numericGuardMaxQueryBytes})
			}
			return translationResult{err: err}, nil
		}
		legacy := translated
		translated = exactTranslation(translated, caps.ExactRegexps)
		translated = restoreGroupedLevel(normalized, streamLabels, translated)
		translated = p.cacheTranslation(configured, cacheKey, translated)
		if p.loweringShadow != nil {
			p.shadowLowering(shadowInput{query: normalized, keepLine: keepLine, label: labelFn, streamFields: streamFieldsMap, caps: caps, legacy: legacy, guardBytes: p.numericGuardMaxQueryBytes})
		}
		return translationResult{query: translated}, nil
	})
	res := v.(translationResult)
	if res.err != nil {
		if isPlanTimeError(res.err) {
			if !led { // the request that ran the translation counted its refusal; each waiting request counts its own
				p.metrics.RecordQueryComplexityRejection("plan_time")
			}
		} else if p.metrics != nil {
			p.metrics.RecordTranslationError()
		}
		p.observeInternalOperation(ctx, "translate_query", "error", time.Since(start))
		if !led {
			uncountPlanWait(ctx, time.Since(start))
		}
		return "", res.err
	}
	if p.metrics != nil {
		p.metrics.RecordTranslation()
	}
	p.observeInternalOperation(ctx, "translate_query", "translated", time.Since(start))
	if !led {
		uncountPlanWait(ctx, time.Since(start))
	}
	return res.query, nil
}

// exactTranslationKey is what the translation cache key of query adds for the gate: under exact, a query that may
// hold a regexp of an inexact shape has its regexps written in the exact form (exactTranslation), not the text of a
// release with the fix. A query without such a regexp has the same text either way, and its key is left as it was.
func exactTranslationKey(exact bool, query string, reservedMappings bool) string {
	// Reserved aliases may use a stream matcher even when their raw name appears ordinary.
	if mayLowerInexactRegexp(query) && (reservedMappings || regexpExactResponseKeyVersion(query) != "") {
		return regexpTranslationModeKey(exact)
	}
	return ""
}

func regexpTranslationModeKey(exact bool) string {
	if exact {
		return "\x00rx-exact-v2"
	}
	return "\x00rx-newlines-v2"
}

// mayLowerInexactRegexp screens a LogQL query for a regexp the exact form rewrites: a regexp of such a shape in its
// text (logsql.MayHoldInexactRegexpLogQL), or a pattern line filter, which lowers to one. No allocation.
func mayLowerInexactRegexp(query string) bool {
	return strings.Contains(query, "|>") || strings.Contains(query, "!>") || logsql.MayHoldInexactRegexpLogQL(query)
}

// exactTranslation is, under exact (Caps.ExactRegexps), the string translator's text with each regexp filter of its VictoriaLogs query texts in the
// exact form (lower.GuardRegexps), as the lowering writes it under Caps.ExactRegexps: every key built from the text
// is built from the text sent. A text without such a regexp, the common case, is returned unread past a byte screen;
// one the codec does not read back is returned as it is, and the outbound guard (guardOutboundQuery) still sends its
// regexps exact.
func exactTranslation(text string, exact bool) string {
	if !logsql.MayHoldInexactRegexpText(text) {
		return text
	}
	op, err := translator.DecodePhysical(text)
	if err != nil {
		return text
	}
	guarded, changed := lower.GuardRegexpsChangedFor(op, exact)
	if !changed {
		return text
	}
	return physical.Encode(guarded)
}

// cacheTranslation finishes a translation: a query that starts with a pipe gets the "* " the VictoriaLogs query
// needs in front of it, and the result is cached for the translation cache's TTL. It returns the query the proxy
// sends. A translation made with a label translator a field-mapping reload has since replaced is not cached.
func (p *Proxy) cacheTranslation(configured *LabelTranslator, cacheKey, translated string) string {
	if trimmed := strings.TrimSpace(translated); strings.HasPrefix(trimmed, "|") {
		translated = "* " + trimmed
	}
	// Written under the read lock a reload's write lock waits for: the reload's invalidation runs after the write, or
	// the write sees the new translator and is skipped.
	p.configMu.RLock()
	if p.translationCache != nil && p.labelTranslator == configured {
		p.translationCache.SetWithTTL(cacheKey, []byte(translated), 5*time.Minute)
	}
	p.configMu.RUnlock()
	return translated
}

var (
	jsonParserStageRE    = regexp.MustCompile(`\|\s*json(?:\s+[^|]+)?`)
	logfmtParserStageRE  = regexp.MustCompile(`\|\s*logfmt(?:\s+[^|]+)?`)
	regexpParserStageRE  = regexp.MustCompile(`\|\s*regexp\b`)
	patternParserStageRE = regexp.MustCompile(`\|\s*pattern\b`)

	// logqlOffsetRE matches the "offset <duration>" clause that appears after a
	// range window bracket, e.g. "[5m] offset 1h". Capture group 1 is the
	// duration string. Supports negative offsets: "[5m] offset -30m".
	logqlOffsetRE = regexp.MustCompile(`\]\s*offset\s+(-?[\w.]+)`)

	// rangeVectorRE matches LogQL range-vector duration brackets such as [5m], [1h],
	// [500ms], [1.5m]. Leading \d anchors the match to numeric durations, avoiding
	// false positives from regex character classes in filter expressions (e.g. [a-z]).
	rangeVectorRE = regexp.MustCompile(`\[\d[\d.]*[smhdwy]\w*\]`)
)

func hasParserStage(query, parser string) bool {
	if parser == "logfmt" {
		return hasParserStageOf(query, false, true)
	}
	return hasParserStageOf(query, true, false)
}

// hasLabelParserStage reports whether query has a | json or | logfmt stage,
// the parsers whose extracted labels join the stream label set. It parses the
// query once instead of once per parser.
func hasLabelParserStage(query string) bool {
	return hasParserStageOf(query, true, true)
}

func hasParserStageOf(query string, jsonStage, logfmtStage bool) bool {
	lq, err := parsedLogQuery(query)
	if err != nil {
		return (jsonStage && jsonParserStageRE.MatchString(query)) ||
			(logfmtStage && logfmtParserStageRE.MatchString(query))
	}
	return pipelineHasParserStageOf(lq.Pipeline, jsonStage, logfmtStage)
}

func pipelineHasParserStageOf(pipeline []logqlpkg.Stage, jsonStage, logfmtStage bool) bool {
	for _, stage := range pipeline {
		ps, ok := stage.(*logqlpkg.ParserStage)
		if ok && ((jsonStage && ps.Type == logqlpkg.ParserJSON) || (logfmtStage && ps.Type == logqlpkg.ParserLogfmt)) {
			return true
		}
	}
	return false
}

// extractLogQLOffset finds a LogQL offset modifier (e.g. "[5m] offset 1h"),
// strips all occurrences from the query, and returns the offset duration.
//
// Errors when:
//   - multiple *different* offset values are present (Loki rejects such queries), or
//   - some range vectors carry an offset and others do not ("mixed" expression).
//     Mixed expressions cannot be handled by a global time shift: only the
//     offset vectors should look at historical data, while the unshifted ones
//     must evaluate at the original window — impossible with a single start/end
//     adjustment. Example: rate(a[5m] offset 1h) + rate(b[5m]) is rejected.
//
// Returns zero duration + unchanged query when no offset is found.
func extractLogQLOffset(logql string) (time.Duration, string, error) {
	matches := logqlOffsetRE.FindAllStringSubmatch(logql, -1)
	if len(matches) == 0 {
		return 0, logql, nil
	}

	// Detect mixed expressions: some range vectors have an offset, others do not.
	// rangeVectorRE counts all duration brackets ([5m], [1h], …); logqlOffsetRE
	// counts only those followed by an offset clause. If the counts differ, the
	// expression mixes offset and non-offset vectors.
	allVectors := rangeVectorRE.FindAllString(logql, -1)
	if len(allVectors) > len(matches) {
		return 0, logql, &offsetError{mixed: true, msg: fmt.Sprintf(
			"offset applied to %d of %d range vectors; loki-vl-proxy requires a uniform offset across all range vectors since it applies a global time shift — use a consistent offset or split into separate queries",
			len(matches), len(allVectors),
		)}
	}

	seen := map[string]time.Duration{}
	for _, m := range matches {
		durStr := m[1]
		if _, already := seen[durStr]; !already {
			seen[durStr] = parseLokiDuration(durStr)
		}
	}
	if len(seen) > 1 {
		return 0, logql, &offsetError{msg: fmt.Sprintf("found %d distinct offsets while expecting at most 1", len(seen))}
	}

	var offset time.Duration
	for _, d := range seen {
		offset = d
	}
	stripped := logqlOffsetRE.ReplaceAllString(logql, "]")
	return offset, strings.TrimSpace(stripped), nil
}

// operandsKeepTheirParsers reports a binary expression, or a vector
// aggregation over one, under any label transforms: its operands are
// evaluated through their own handlers, each probing its own query, and the
// binary reads them from the request, so each keeps its own parser as Loki
// evaluates it (a step evaluator per side). A wrapper over an ordered mixed parser
// metric also keeps its stages until its inner evaluator reads them.
// Dropping one parser from the whole query would take it from the operand
// that needs it.
func operandsKeepTheirParsers(logql string) bool {
	expr, err := parseLogQLExpr(noFlowCtx, stripLabelTransforms(logql))
	if err != nil {
		return false
	}
	_, _, aggregated := binaryAggregationChain(expr)
	return aggregated || isBinaryExpr(expr) || containsMixedParserMetric(expr)
}

func (p *Proxy) preferWorkingParser(ctx context.Context, logql, start, end string) string {
	opStart := time.Now()
	if !hasParserStage(logql, "json") || !hasParserStage(logql, "logfmt") || operandsKeepTheirParsers(logql) || p.parsesHeldLevel(logql) {
		p.observeInternalOperation(ctx, "prefer_working_parser", "bypass", time.Since(opStart))
		return logql
	}
	if p.planSkipsParsers(logql) && p.translationRunsNoParser(ctx, logql) {
		// The plan writes no parser for the query and the request's translation is that text: neither parser is
		// run, so there is nothing to choose.
		p.observeInternalOperation(ctx, "prefer_working_parser", "parsers_unread", time.Since(opStart))
		return logql
	}

	// Mixed metric requests retain logfmt flags until typed admission above.
	// The existing sampled fallback evaluates them as unflagged logfmt.
	logql = logqlpkg.StripParserFlags(logql)
	// One read of the query gives the log query the probe reads and where the stage the probe does not keep
	// stands; that stage is removed from the text where the parser read it, the rest of the query as written. A
	// text pattern used to remove a metric query's stage with everything up to the next `|`, so a stage that was
	// the last one before its range took the range and the closing parentheses with it (#1821), and read a
	// quantile_over_time's parameter into the probe's log query.
	stages := logqlpkg.ReadParserStages(logql)
	baseQuery := stages.LogQuery()
	if baseQuery == "" {
		baseQuery = parserProbeLogQuery(logql)
	}
	if baseQuery == "" {
		baseQuery = extractParserProbeQuery(logql)
	}
	if baseQuery == "" {
		baseQuery = logql
	}
	baseQuery = defaultFieldDetectionQuery(baseQuery)

	probeKey := baseQuery + "\x00" + start + "\x00" + end
	// Requests that need the same probe at the same moment share it, read under
	// the context of the one that started it. When that request went away, the
	// read was cancelled and gave no verdict: a request that only followed it and
	// is still alive probes again (twice at most) rather than take the missing
	// verdict as its own.
	var preferred string
	for attempt := 0; ; attempt++ {
		led := false
		v, err, _ := p.parserProbeGroup.Do(probeKey, func() (interface{}, error) {
			led = true
			return p.probePreferredParser(ctx, baseQuery, start, end), ctx.Err()
		})
		if err != nil && !led && attempt < 2 && ctx.Err() == nil {
			continue
		}
		preferred, _ = v.(string)
		break
	}

	switch preferred {
	case "json":
		p.observeInternalOperation(ctx, "prefer_working_parser", "prefer_json", time.Since(opStart))
		return stages.Drop(logqlpkg.ParserLogfmt)
	case "logfmt":
		p.observeInternalOperation(ctx, "prefer_working_parser", "prefer_logfmt", time.Since(opStart))
		return stages.Drop(logqlpkg.ParserJSON)
	default:
		p.observeInternalOperation(ctx, "prefer_working_parser", "no_parser_signal", time.Since(opStart))
		return logql
	}
}

// planSkipsParsers reports a query the typed lowering serves with no stage from its first parser on
// (lower.SkipsParsers: a sum that needs no label of a count or a rate over bare json and logfmt parsers, or over an
// unpack), also under a ranking, which translates the sum as a query of its own: Loki runs no parser for it, so the
// parser probe has nothing to choose (semantics/ungrouped-sum-skips-parsers). It reads the query's shared plan, and
// holds only where the lowering serves such a sum (the VectorAgg flip, -query-plan-lowering on, a text the
// translator's readers accept); everywhere else the probe runs as before.
func (p *Proxy) planSkipsParsers(query string) bool {
	if !p.queryPlanLowering || !slices.Contains(p.flippedConstructs, "VectorAgg") {
		return false
	}
	plan := resolvedPlan(strings.TrimSpace(query))
	if plan == nil {
		return false
	}
	if rank, ok := plan.Root.(*queryplan.Rank); ok {
		plan = &queryplan.Plan{Root: rank.In}
	}
	return (lower.SkipsParsers(plan) || lower.SkipsParsersWrapped(plan)) && writesTranslatorText(plan, lower.Profile{})
}

// translationRunsNoParser reports a query whose translation for this request, under its own profile (label mode,
// stream fields, capabilities, aliases), holds no unpack_json or unpack_logfmt pipe:
// the lowering served the sum with no parser. Where it did not (a profile the lowering turns away, a text it leaves
// to the string translator), the query keeps today's probe, so the probe is skipped only where no parser runs. The
// translation is cached, so the handler's own translation of the same text that follows is a cache hit.
func (p *Proxy) translationRunsNoParser(ctx context.Context, query string) bool {
	// Under rankings and label_replace calls the handlers translate the sum as a query of its own: its text is
	// the one to read.
	if expr, ok := sharedLogQLExpr(strings.TrimSpace(query)); ok {
		inner := underRankings(expr)
		if _, sum := inner.(*logqlpkg.VectorAggregation); !sum {
			return false
		}
		if inner != expr {
			query = logqlpkg.CanonicalSpelling(inner.String())
		}
	}
	text, err := p.translateQueryWithContext(ctx, query)
	if err != nil {
		return false
	}
	// The LogsQL the proxy is about to send, not the client's query: a pipe is always printed by its name, so a text
	// without either name holds no unpack pipe. A quoted value that holds a name only keeps the probe, today's path.
	return !strings.Contains(text, "unpack_json") && !strings.Contains(text, "unpack_logfmt")
}

// preferWorkingParserAt is preferWorkingParser for an instant query evaluated
// at rawTime (the request's time, already moved by a uniform offset; empty is
// now, as Loki reads it). The probe reads the window the query evaluates
// (instantParserProbeWindow), not the whole retention. A query without a range
// selector reads no lines (a log query, which Loki refuses at an instant), so
// no probe is sent and the query is left as it is.
func (p *Proxy) preferWorkingParserAt(ctx context.Context, logql, rawTime string) string {
	if !hasParserStage(logql, "json") || !hasParserStage(logql, "logfmt") {
		return p.preferWorkingParser(ctx, logql, "", "") // not probed: one parser at most
	}
	start, end, probe := instantParserProbeWindow(logql, rawTime, time.Now())
	if !probe {
		p.observeInternalOperation(ctx, "prefer_working_parser", "bypass", 0)
		return logql
	}
	return p.preferWorkingParser(ctx, logql, start, end)
}

// parserProbeFallbackWindow bounds the probe for a range selector whose length
// is not known (a literal the parser does not read as a duration).
const parserProbeFallbackWindow = 5 * time.Minute

// instantParserProbeWindow is the window an instant query evaluated at rawTime
// reads: the union of its range selectors' windows (t-offset-range, t-offset],
// in VictoriaLogs' [start, end) form as the instant stats read sends it
// (proxyStatsQuery), as Unix nanoseconds. A selector of unknown length reads
// parserProbeFallbackWindow. probe is false for a query without a range
// selector.
func instantParserProbeWindow(logql, rawTime string, now time.Time) (start, end string, probe bool) {
	at, ok := parseFlexibleUnixNanos(rawTime)
	if !ok {
		at = now.UnixNano()
	}
	var lo, hi int64
	found := false
	add := func(offset, length time.Duration) {
		if length <= 0 {
			length = parserProbeFallbackWindow
		}
		windowEnd := saturatingSub(at, int64(offset))
		if windowStart := saturatingSub(windowEnd, int64(length)); !found || windowStart < lo {
			lo = windowStart
		}
		if !found || windowEnd > hi {
			hi = windowEnd
		}
		found = true
	}
	var visit func(logqlpkg.Expr)
	visit = func(e logqlpkg.Expr) {
		switch n := e.(type) {
		case *logqlpkg.RangeAggregation:
			add(n.OffsetDuration, n.RangeDuration)
		case *logqlpkg.VectorAggregation:
			visit(n.Inner)
		case *logqlpkg.BinOpExpr:
			visit(n.Left)
			visit(n.Right)
		case *logqlpkg.OpaqueMetricExpr:
			if n.Typed && n.Inner != nil {
				visit(n.Inner)
				return
			}
			// A call kept as text: its range selectors, read from the text as
			// the max_query_range check reads them (maxQueryRangeError).
			matches := opaqueRangeSelectorRE.FindAllStringSubmatch(n.Raw, -1)
			for _, m := range matches {
				add(0, parseLokiDuration(m[1]))
			}
			if len(matches) == 0 {
				add(0, 0)
			}
		}
	}
	if expr, parsed := sharedLogQLExpr(logql); parsed {
		visit(expr)
	} else {
		add(0, 0)
	}
	// Bounds an int64 cannot hold (a time far past the epoch's range) give no
	// window: the query is left as it is, as for a probe that read no lines.
	if !found || hi == math.MaxInt64 || lo >= hi {
		return "", "", false
	}
	return strconv.FormatInt(lo+1, 10), strconv.FormatInt(hi+1, 10), true
}

// saturatingSub is a-b for b >= 0, held at math.MinInt64.
func saturatingSub(a, b int64) int64 {
	if a < math.MinInt64+b {
		return math.MinInt64
	}
	return a - b
}

// parserProbeLogQuery is the log query the parser probe reads for a query: the query itself when it is a log query,
// or the log query of its first range aggregation, read from the parsed tree (through vector aggregations, binary
// operands and a typed label_replace). The text pattern it replaces read a quantile_over_time's parameter into the
// log query (`0.9, {a="b"} | json ...`), and missed a range with an offset; the probe then read nothing useful.
// It is "" for a query that does not parse or holds no log query the tree reaches (a call kept as text).
func parserProbeLogQuery(logql string) string {
	expr, ok := sharedLogQLExpr(logql)
	if !ok {
		return ""
	}
	var find func(logqlpkg.Expr) *logqlpkg.LogQuery
	find = func(e logqlpkg.Expr) *logqlpkg.LogQuery {
		switch n := e.(type) {
		case *logqlpkg.LogQuery:
			return n
		case *logqlpkg.RangeAggregation:
			lq, _ := n.Inner.(*logqlpkg.LogQuery)
			return lq
		case *logqlpkg.VectorAggregation:
			return find(n.Inner)
		case *logqlpkg.BinOpExpr:
			if lq := find(n.Left); lq != nil {
				return lq
			}
			return find(n.Right)
		case *logqlpkg.OpaqueMetricExpr:
			if n.Typed && n.Inner != nil {
				return find(n.Inner)
			}
		}
		return nil
	}
	if _, isLog := expr.(*logqlpkg.LogQuery); isLog {
		return logql
	}
	if lq := find(expr); lq != nil {
		return lq.String()
	}
	return ""
}

var metricParserProbeRE = regexp.MustCompile(`(?s)(?:count_over_time|bytes_over_time|rate|bytes_rate|rate_counter|sum_over_time|avg_over_time|max_over_time|min_over_time|first_over_time|last_over_time|stddev_over_time|stdvar_over_time|quantile_over_time)\((.*?)\[[^][]+\]\)`)

func (p *Proxy) probePreferredParser(ctx context.Context, baseQuery, start, end string) string {
	logsqlQuery, err := p.translateQueryWithContext(ctx, baseQuery)
	if err != nil {
		return ""
	}

	params := url.Values{}
	params.Set("query", logsqlQuery+" "+logsql.PipeSort{By: []logsql.SortField{{Field: "_time", Desc: true}}}.String())
	params.Set("limit", "25")
	if start != "" {
		params.Set("start", formatVLTimestamp(start))
	}
	if end != "" {
		params.Set("end", formatVLTimestamp(end))
	}

	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()

	body, err := readBodyLimited(resp.Body, int64(p.limits().BufferedBackendBodyBytes))
	if err != nil || len(body) == 0 {
		return ""
	}

	jsonHits := 0
	logfmtHits := 0
	startIdx := 0
	for startIdx < len(body) {
		endIdx := startIdx
		for endIdx < len(body) && body[endIdx] != '\n' {
			endIdx++
		}
		line := strings.TrimSpace(string(body[startIdx:endIdx]))
		if endIdx < len(body) {
			startIdx = endIdx + 1
		} else {
			startIdx = len(body)
		}
		if line == "" {
			continue
		}

		var entry map[string]interface{}
		if err := stdjson.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		msg, _ := entry["_msg"].(string)
		if msg == "" {
			continue
		}

		var parsedJSON map[string]interface{}
		if stdjson.Unmarshal([]byte(msg), &parsedJSON) == nil && len(parsedJSON) > 0 {
			jsonHits++
		}
		if fields := parseLogfmtFields(msg); len(fields) > 0 {
			logfmtHits++
		}
	}

	switch {
	case jsonHits == 0 && logfmtHits == 0:
		return ""
	case jsonHits >= logfmtHits:
		return "json"
	default:
		return "logfmt"
	}
}

var (
	absentOverTimeCompatRE         = regexp.MustCompile(`(?s)^\s*absent_over_time\(\s*(.*)\[([^][]+)\]\s*\)\s*$`)
	bareParserMetricCompatRE       = regexp.MustCompile(`(?s)^\s*(count_over_time|bytes_over_time|rate|bytes_rate|rate_counter|sum_over_time|avg_over_time|max_over_time|min_over_time|first_over_time|last_over_time|stddev_over_time|stdvar_over_time)\((.*)\[([^][]+)\]\)\s*$`)
	bareParserQuantileCompatRE     = regexp.MustCompile(`(?s)^\s*quantile_over_time\(\s*([0-9.]+)\s*,\s*(.*)\[([^][]+)\]\)\s*$`)
	bareParserUnwrapFieldRE        = regexp.MustCompile(`\|\s*unwrap\s+(?:(?:duration_seconds|duration|bytes)\(([^)]+)\)|([A-Za-z0-9_.-]+))`)
	regexpExtractingParserStageRE  = regexp.MustCompile(`\|\s*regexp(?:\s+[^|]+)?`)
	patternExtractingParserStageRE = regexp.MustCompile(`\|\s*pattern(?:\s+[^|]+)?`)
	otherExtractingParserStageRE   = regexp.MustCompile(`\|\s*(?:unpack|extract|extract_regexp)(?:\s+[^|]+)?`)
)

func extractParserProbeQuery(logql string) string {
	unquote := func(s string) string {
		s = strings.TrimSpace(s)
		if len(s) < 2 {
			return s
		}
		if (s[0] == '"' && s[len(s)-1] == '"') || (s[0] == '\'' && s[len(s)-1] == '\'') {
			if unquoted, err := strconv.Unquote(s); err == nil {
				return strings.TrimSpace(unquoted)
			}
		}
		return s
	}

	matches := metricParserProbeRE.FindStringSubmatch(logql)
	if len(matches) == 2 {
		return unquote(matches[1])
	}
	return unquote(logql)
}

func hasExtractingParserStage(logql string) bool {
	for _, re := range []*regexp.Regexp{
		jsonParserStageRE,
		logfmtParserStageRE,
		regexpExtractingParserStageRE,
		patternExtractingParserStageRE,
		otherExtractingParserStageRE,
	} {
		if re.MatchString(logql) {
			return true
		}
	}
	return false
}

// parseBareParserMetricCompatSpec parses a bare (non-aggregated) LogQL metric
// expression that wraps a log pipeline containing at least one extracting parser
// stage (json, logfmt, regexp, pattern, etc.). When the logql AST can parse the
// query (no Grafana template windows like $__interval), it uses typed nodes for
// extraction. Template-window queries that the parser rejects fall back to the
// regex-based path so runtime behaviour is identical.
func parseBareParserMetricCompatSpec(query string) (bareParserMetricCompatSpec, bool) {
	if spec, ok := parseBareParserMetricCompatSpecAST(strings.TrimSpace(query)); ok {
		return spec, true
	}
	if expr, ok := sharedLogQLExpr(strings.TrimSpace(query)); ok {
		if _, isRange := expr.(*logqlpkg.RangeAggregation); !isRange {
			// A binary operation, a vector aggregation or label_replace is no bare
			// range aggregation: the text pattern would read an operand's selector
			// through the operator into the next operand.
			return bareParserMetricCompatSpec{}, false
		}
	}
	return parseBareParserMetricCompatSpecRegex(strings.TrimSpace(query))
}

// bareParserMetricSpec is parseBareParserMetricCompatSpec for the query and query_range handlers: a query whose
// series a keep before the unwrap decides (keepUnwrapIdentity) is translated by the typed lowering, whose stats
// group by the labels the keep leaves, and answered from VictoriaLogs' stats, not from raw rows.
func (p *Proxy) bareParserMetricSpec(lt *LabelTranslator, query string) (bareParserMetricCompatSpec, bool) {
	if _, kept := p.keepUnwrapIdentity(lt, query); kept {
		return bareParserMetricCompatSpec{}, false
	}
	if p.servesRejectedOnly(lt, query) {
		return bareParserMetricCompatSpec{}, false
	}
	return parseBareParserMetricCompatSpec(query)
}

// servesRejectedOnly reports a query the typed lowering serves for its filter after the unwrap that keeps only the
// samples the conversion rejects (rejectedOnlyConstruct): its read is the lowered text, whose gate the conversion
// check counts, not the base the bare parser routes write, which holds the filter ahead of the gate and so no row. A
// query without both words is not planned.
func (p *Proxy) servesRejectedOnly(lt *LabelTranslator, query string) bool {
	if !p.queryPlanLowering || !rejectedOnlyScreen(query) {
		return false
	}
	query = strings.TrimSpace(query)
	plan := resolvedPlan(query)
	if plan == nil || !lower.ServesUnwrapRejectedOnly(plan) {
		return false
	}
	p.configMu.RLock()
	streamFields := p.streamFieldsMap
	p.configMu.RUnlock()
	prof := p.loweringProfile(translate.WithStreamLabels(lt.ToVL, nil), streamFields, p.logsqlCapabilities(), false)
	prof = lt.withAliases(prof)
	_, err := lower.PlanQuery(logqlpkg.CanonicalizeLogRanges(query), plan, prof)
	return err == nil
}

// keepUnwrapIdentity is the series identity a keep before the unwrap of the query decides
// (lower.KeepUnwrapIdentity), read from the query's shared plan: the labels the keep leaves, as Loki names them. The
// typed lowering serves such a query (keepIdentityConstruct), and the handlers evaluate the windows of those series;
// with -query-plan-lowering=false, or for a query the lowering turns away (a spelling the text screen leaves to the
// string translator, a label it does not write), the string translator serves it and no handler reads the identity,
// so the handlers and the translation decide alike. A query without both words is not planned.
func (p *Proxy) keepUnwrapIdentity(lt *LabelTranslator, query string) (labels []string, ok bool) {
	if !p.queryPlanLowering || !strings.Contains(query, "keep") || !strings.Contains(query, "unwrap") {
		return nil, false
	}
	query = strings.TrimSpace(query)
	plan := resolvedPlan(query)
	if plan == nil {
		return nil, false
	}
	if labels, ok = lower.KeepUnwrapIdentity(plan); !ok {
		return nil, false
	}
	p.configMu.RLock()
	streamFields := p.streamFieldsMap
	p.configMu.RUnlock()
	prof := p.loweringProfile(translate.WithStreamLabels(lt.ToVL, nil), streamFields, p.logsqlCapabilities(), false)
	prof = lt.withAliases(prof)
	if _, err := lower.PlanQuery(logqlpkg.CanonicalizeLogRanges(query), plan, prof); err != nil {
		return nil, false
	}
	return labels, true
}

// parseBareParserMetricCompatSpecAST uses the logql typed AST. It returns
// (spec, false) on any parse or validation failure, signalling the caller to
// fall back to the regex implementation.
func parseBareParserMetricCompatSpecAST(query string) (bareParserMetricCompatSpec, bool) {
	expr, ok := sharedLogQLExpr(query)
	if !ok {
		return bareParserMetricCompatSpec{}, false
	}
	// Reject VectorAggregation wrappers (e.g. sum(count_over_time(...))) — the
	// outer aggregation means this is not a "bare" metric expression.
	if _, isVec := expr.(*logqlpkg.VectorAggregation); isVec {
		return bareParserMetricCompatSpec{}, false
	}
	ra, ok := expr.(*logqlpkg.RangeAggregation)
	if !ok {
		return bareParserMetricCompatSpec{}, false
	}
	// absent_over_time has no value to window over; it is answered from the
	// presence of samples (parseAbsentOverTimeCompatSpec).
	if ra.Op == logqlpkg.RangeAbsentOverTime {
		return bareParserMetricCompatSpec{}, false
	}
	// Reject expressions with an outer grouping clause such as `avg_over_time(...) by ()`.
	// Those are handled via the stats translation path (handleStatsCompatRange), not the
	// bare-parser-metric path. The regex implementation rejects them implicitly because
	// bareParserMetricCompatRE matches only up to the closing ')' before any trailing text.
	if ra.Grouping != nil {
		return bareParserMetricCompatSpec{}, false
	}
	lq, ok := ra.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return bareParserMetricCompatSpec{}, false
	}

	// Require at least one extracting parser stage in the pipeline.
	hasParser := false
	for _, s := range lq.Pipeline {
		if _, isParser := s.(*logqlpkg.ParserStage); isParser {
			hasParser = true
			break
		}
	}
	if !hasParser {
		return bareParserMetricCompatSpec{}, false
	}

	windowRaw := ra.Range
	window := ra.RangeDuration
	if window <= 0 {
		// A non-duration window would have caused a parse error already; guard anyway.
		return bareParserMetricCompatSpec{}, false
	}

	funcName := string(ra.Op)

	// Functions that require an unwrap stage.
	var unwrapField, unwrapConv string
	if ra.Op == logqlpkg.RangeRate {
		// rate over an unwrapped label is its sum per second.
		for _, s := range lq.Pipeline {
			if uw, isUW := s.(*logqlpkg.UnwrapStage); isUW {
				unwrapField, unwrapConv = uw.Label, translator.UnwrapConv(uw.Converter)
				break
			}
		}
	}
	switch ra.Op {
	case logqlpkg.RangeRateCounter,
		logqlpkg.RangeSumOverTime,
		logqlpkg.RangeAvgOverTime,
		logqlpkg.RangeMaxOverTime,
		logqlpkg.RangeMinOverTime,
		logqlpkg.RangeFirstOverTime,
		logqlpkg.RangeLastOverTime,
		logqlpkg.RangeStddevOverTime,
		logqlpkg.RangeStdvarOverTime:
		// Find the UnwrapStage in the pipeline.
		for _, s := range lq.Pipeline {
			if uw, isUW := s.(*logqlpkg.UnwrapStage); isUW {
				unwrapField = uw.Label
				unwrapConv = translator.UnwrapConv(uw.Converter)
				break
			}
		}
		if unwrapField == "" {
			return bareParserMetricCompatSpec{}, false
		}
	case logqlpkg.RangeQuantileOverTime:
		if !ra.HasParam || ra.Param < 0 || ra.Param > 1 {
			return bareParserMetricCompatSpec{}, false
		}
		for _, s := range lq.Pipeline {
			if uw, isUW := s.(*logqlpkg.UnwrapStage); isUW {
				unwrapField = uw.Label
				unwrapConv = translator.UnwrapConv(uw.Converter)
				break
			}
		}
		if unwrapField == "" {
			return bareParserMetricCompatSpec{}, false
		}
		return bareParserMetricCompatSpec{
			funcName:        funcName,
			baseQuery:       lq.String(),
			rangeWindow:     window,
			rangeWindowExpr: windowRaw,
			unwrapField:     unwrapField,
			unwrapConv:      unwrapConv,
			quantile:        ra.Param,
			guardedSelect:   guardedSelectBeforeUnwrap(lq),
		}, true
	}

	return bareParserMetricCompatSpec{
		funcName:        funcName,
		baseQuery:       lq.String(),
		rangeWindow:     window,
		rangeWindowExpr: windowRaw,
		unwrapField:     unwrapField,
		unwrapConv:      unwrapConv,
		guardedSelect:   guardedSelectBeforeUnwrap(lq),
	}, true
}

// guardedSelectBeforeUnwrap is the log query of lq without its unwrap when the unwrap is the pipeline's last stage
// and the plan writes a numeric, duration or size label filter of the rest after a parser in the guarded form
// (numericEqualityResponseKeyVersion): a log query with an unwrap is no query the plan serves, so the string
// translator would write the filter unguarded and a value Loki fails to convert would be dropped, not answered with
// Loki's error (semantics/label-filter-numeric-error-label). Empty otherwise.
func guardedSelectBeforeUnwrap(lq *logqlpkg.LogQuery) string {
	n := len(lq.Pipeline)
	if n < 2 {
		return ""
	}
	if _, ok := lq.Pipeline[n-1].(*logqlpkg.UnwrapStage); !ok {
		return ""
	}
	sel := *lq
	sel.Pipeline = lq.Pipeline[: n-1 : n-1]
	text := sel.String()
	if numericEqualityResponseKeyVersion(text) == "" {
		return ""
	}
	return text
}

// parseBareParserMetricCompatSpecRegex is the original regex-based fallback,
// used when the logql parser cannot handle the query (e.g. Grafana template
// windows like [$__interval] that are not valid duration literals).
func parseBareParserMetricCompatSpecRegex(query string) (bareParserMetricCompatSpec, bool) {
	if matches := bareParserQuantileCompatRE.FindStringSubmatch(query); len(matches) == 4 {
		baseQuery := strings.TrimSpace(matches[2])
		if baseQuery == "" || !hasExtractingParserStage(baseQuery) {
			return bareParserMetricCompatSpec{}, false
		}
		windowRaw := strings.TrimSpace(matches[3])
		window, ok := parsePositiveStepDuration(windowRaw)
		if !ok && !isGrafanaRangeTemplateSelector(windowRaw) {
			return bareParserMetricCompatSpec{}, false
		}
		phi, err := strconv.ParseFloat(matches[1], 64)
		if err != nil || phi < 0 || phi > 1 {
			return bareParserMetricCompatSpec{}, false
		}
		unwrapField, unwrapConv := extractBareParserUnwrapExpr(baseQuery)
		if unwrapField == "" {
			return bareParserMetricCompatSpec{}, false
		}
		return bareParserMetricCompatSpec{
			funcName:        "quantile_over_time",
			baseQuery:       baseQuery,
			rangeWindow:     window,
			rangeWindowExpr: windowRaw,
			unwrapField:     unwrapField,
			unwrapConv:      unwrapConv,
			quantile:        phi,
		}, true
	}

	matches := bareParserMetricCompatRE.FindStringSubmatch(query)
	if len(matches) != 4 {
		return bareParserMetricCompatSpec{}, false
	}
	baseQuery := strings.TrimSpace(matches[2])
	if baseQuery == "" || !hasExtractingParserStage(baseQuery) {
		return bareParserMetricCompatSpec{}, false
	}
	windowRaw := strings.TrimSpace(matches[3])
	window, ok := parsePositiveStepDuration(windowRaw)
	if !ok && !isGrafanaRangeTemplateSelector(windowRaw) {
		return bareParserMetricCompatSpec{}, false
	}
	unwrapField, unwrapConv := "", ""
	if matches[1] == "rate" {
		// rate over an unwrapped label is its sum per second; without unwrap it
		// counts lines.
		unwrapField, unwrapConv = extractBareParserUnwrapExpr(baseQuery)
	}
	switch matches[1] {
	case "rate_counter", "sum_over_time", "avg_over_time", "max_over_time", "min_over_time", "first_over_time", "last_over_time", "stddev_over_time", "stdvar_over_time":
		unwrapField, unwrapConv = extractBareParserUnwrapExpr(baseQuery)
		if unwrapField == "" {
			return bareParserMetricCompatSpec{}, false
		}
	}
	return bareParserMetricCompatSpec{
		funcName:        matches[1],
		baseQuery:       baseQuery,
		rangeWindow:     window,
		rangeWindowExpr: windowRaw,
		unwrapField:     unwrapField,
		unwrapConv:      unwrapConv,
	}, true
}

func isGrafanaRangeTemplateSelector(window string) bool {
	_, ok := canonicalGrafanaRangeToken(window)
	return ok
}

func resolveBareParserMetricRangeWindow(spec bareParserMetricCompatSpec, start, end, step string) (bareParserMetricCompatSpec, bool) {
	if spec.rangeWindow > 0 {
		return spec, true
	}
	if strings.TrimSpace(spec.rangeWindowExpr) == "" {
		return spec, false
	}
	duration, ok := resolveGrafanaTemplateTokenDuration(spec.rangeWindowExpr, start, end, step)
	if !ok || duration <= 0 {
		return spec, false
	}
	spec.rangeWindow = duration
	return spec, true
}

func extractBareParserUnwrapField(query string) string {
	field, _ := extractBareParserUnwrapExpr(query)
	return field
}

// extractBareParserUnwrapExpr returns (field, conv) from a | unwrap expression.
// conv is "duration" (duration() and duration_seconds()) or "bytes" when a unit-conversion wrapper is present;
// empty when the unwrap references a raw numeric field.
func extractBareParserUnwrapExpr(query string) (field, conv string) {
	matches := bareParserUnwrapFieldRE.FindStringSubmatch(query)
	if len(matches) != 3 {
		return "", ""
	}
	if f := strings.TrimSpace(matches[1]); f != "" {
		// matches[1] is non-empty only when the duration()/duration_seconds()/bytes() wrapper is present.
		return f, inferUnwrapConv(query)
	}
	return strings.TrimSpace(matches[2]), ""
}

func inferUnwrapConv(query string) string {
	if strings.Contains(query, "duration(") || strings.Contains(query, "duration_seconds(") {
		return "duration"
	}
	if strings.Contains(query, "bytes(") {
		return "bytes"
	}
	return ""
}

func formatMetricSampleValue(v float64) string {
	if smallFixedInteger(v) {
		return strconv.FormatInt(int64(v), 10)
	}
	return strconv.FormatFloat(v, 'f', -1, 64)
}

func metricWindowValue(funcName string, total float64, rangeWindow time.Duration) float64 {
	switch funcName {
	case "rate", "bytes_rate":
		if rangeWindow <= 0 {
			return 0
		}
		return total / rangeWindow.Seconds()
	default:
		return total
	}
}

// fetchBareParserMetricSeries fetches log series for bare-parser metric queries.
// Caching keyed by (query, start, end) would reduce redundant VL fetches within a single
// Grafana render cycle but requires a request-scoped cache — tracked as a separate concern.
// reportUnwrapRejectedEntry reports a bare-parser row whose unwrapped value is
// present but does not convert to the request's unwrap conversion check.
func reportUnwrapRejectedEntry(ctx context.Context, entry map[string]interface{}, logsqlQuery string, spec bareParserMetricCompatSpec, ts int64) {
	check := unwrapCheckFrom(ctx)
	if check == nil || spec.unwrapField == "" {
		return
	}
	check.rawRowRejected(logsqlQuery, ts, func(name string) string {
		value, _ := stringifyEntryValue(entry[name])
		return value
	})
}

// rawRowsOver reports a raw metric read past its row budget (manualMetricRowBudget): the raw evaluator's read and the
// bucket merge's read of the rows of keys Loki names alike (rootSameLineRows) stop there.
func rawRowsOver(rows, budget int) bool { return rows > budget }

func (p *Proxy) fetchBareParserMetricSeries(ctx context.Context, originalQuery string, spec bareParserMetricCompatSpec, start, end string) ([]bareParserMetricSeries, error) {
	lt := p.labelsFor(ctx)
	logsqlQuery, err := p.translateQueryWithContext(ctx, spec.readQuery())
	if err != nil {
		return nil, err
	}

	rowLimit, err := p.manualMetricRowBudget()
	if err != nil {
		return nil, err
	}
	// A metric checked for JSON parser errors marks the lines VictoriaLogs
	// cannot vouch for in the same read; the mark is taken off each row below.
	jsonCheck := jsonErrorCheckFrom(ctx)
	logsqlQuery = unwrapCheckFrom(ctx).legacyNumericSumRows(logsqlQuery)
	resp, err := p.vlPost(ctx, "/select/logsql/query", bareParserRawRowsParams(jsonCheck, logsqlQuery, rowLimit, start, end))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, p.redactedBackendStatusError("", resp.StatusCode, body)
	}

	limited := &io.LimitedReader{R: resp.Body, N: int64(p.limits().BufferedBackendBodyBytes) + 1}
	defer recordRawRead(ctx, int64(p.limits().BufferedBackendBodyBytes), limited)
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	seriesByKey := make(map[string]*bareParserMetricSeries, 16)
	rowLevels := p.newLogRowLevels()
	streamLabelCache := make(map[string]map[string]string, 16)
	streamDescriptorCache := make(map[string]cachedLogQueryStreamDescriptor, 16)
	exposureCache := make(map[string][]metadataFieldExposure, 16)
	exposure := p.bareParserMetricExposure(originalQuery, spec.baseQuery)

	smBuf := metadataMapPool.Get().(map[string]string)
	pfBuf := metadataMapPool.Get().(map[string]string)
	defer func() {
		clear(smBuf)
		clear(pfBuf)
		metadataMapPool.Put(smBuf)
		metadataMapPool.Put(pfBuf)
	}()

	// Include parsed fields in metric labels only when the base query has a
	// post-parser pipe stage (e.g. "| json | status >= 500"). Without such a
	// stage, grouping is by stream labels only — matching the native VL stats
	// behaviour that bare rate(| json) used before the __error__ slow-path guard
	// was added. With a post-parser filter, the extracted label values are part
	// of the series identity (as in Loki).
	includeParsedInMetric := hasPostParserPipeStage(spec.baseQuery) || p.exactParserSeriesIdentity
	// The labels a `| regexp` or `| pattern` stage extracts are named in the
	// query and are part of Loki's series identity even without a filter after
	// the parser, so they are kept whatever the pipeline looks like.
	captureLabels := logqlpkg.ParserCaptureLabels(spec.baseQuery)
	// The labels a label_format writes are part of the identity only with the other parsed labels.
	captureSets := withoutFormatSets(queryCaptureSets(spec.baseQuery), !includeParsedInMetric)
	alikeLogfmt, alikeLineOrder := p.rawLineOrderAlikeKeys(originalQuery, spec, includeParsedInMetric)

	rows, badRows := 0, 0
	for scanner.Scan() {
		if err := checkManualMetricRead(ctx, limited); err != nil {
			return nil, err
		}
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		rows++
		if rawRowsOver(rows, rowLimit) {
			return nil, manualRowLimitError(rowLimit)
		}

		entry := vlEntryPool.Get().(map[string]interface{})
		for key := range entry {
			delete(entry, key)
		}
		if err := stdjson.Unmarshal(line, &entry); err != nil {
			vlEntryPool.Put(entry)
			badRows++
			continue
		}

		tsNanos, ok := parseFlexibleUnixNanos(asString(entry["_time"]))
		if !ok {
			vlEntryPool.Put(entry)
			continue
		}
		if skip, err := p.takeMarkedEntry(ctx, jsonCheck, entry, tsNanos); err != nil || skip {
			vlEntryPool.Put(entry)
			if err != nil {
				return nil, err
			}
			continue // kept by the read for the JSON parser error check only
		}
		unwrapCheckFrom(ctx).takeNumericErrorEntry(logsqlQuery, tsNanos, entry)
		weight, ok := bareParserRawSampleWeight(entry, spec)
		if !ok {
			reportUnwrapRejectedEntry(ctx, entry, logsqlQuery, spec, tsNanos)
			vlEntryPool.Put(entry)
			continue
		}
		desc := p.logQueryStreamDescriptor(lt, asString(entry["_stream"]), asString(entry["level"]), streamLabelCache, streamDescriptorCache)
		metric := cloneStringMap(desc.translatedLabels)
		setBareParserMetricDetectedLevel(metric, entry, desc, &rowLevels)
		hideUnlistedBareParserMetricLevel(metric, entry, desc, exposure)
		var emptyLabels []string
		if alikeLineOrder {
			emptyLabels = lineOrderAlikeKeys(lt, entry, desc.rawLabels, alikeLogfmt)
		}
		p.addBareParserMetricFields(metric, entry, desc, spec.unwrapField, exposure, captureLabels, includeParsedInMetric, exposureCache, smBuf, pfBuf)
		if len(captureSets) > 0 {
			// A capture the regexp set to "" on this line: Loki's series carries it.
			setEmptyCaptures(captureSets, func(field string) string { return asString(entry[field]) },
				func(field string) bool { return asString(entry[field]) != "" }, nil, metric, desc.rawLabels, metric)
		}
		for _, label := range emptyLabels {
			metric[label] = "" // Loki's json parser keeps a first key's empty value
		}
		seriesKey := canonicalLabelsKey(metric)
		series, ok := seriesByKey[seriesKey]
		if !ok {
			if err := seriesLimitCollecting(ctx, len(seriesByKey), p.resolvedMaxStatsQuerySeries(ctx)); err != nil {
				vlEntryPool.Put(entry)
				return nil, err
			}
			series = &bareParserMetricSeries{
				metric:  metric,
				samples: make([]bareParserMetricSample, 0, 8),
			}
			seriesByKey[seriesKey] = series
		}
		series.samples = append(series.samples, bareParserMetricSample{tsNanos: tsNanos, value: weight})
		vlEntryPool.Put(entry)
	}
	if err := scanner.Err(); err != nil {
		return nil, err
	}
	if badRows > 0 {
		return nil, errVLBodyNotJSON
	}
	if err := checkManualMetricRead(ctx, limited); err != nil {
		return nil, err
	}
	if limit := p.resolvedMaxStatsQuerySeries(ctx); len(seriesByKey) > limit {
		// Logs Drilldown: the busiest series and Loki's warning.
		if err := seriesLimitReached(ctx, limit); err != nil {
			return nil, err
		}
		seriesByKey = busiestBareParserSeries(ctx, seriesByKey, limit)
	}

	return sortedBareParserSeries(ctx, seriesByKey)
}

// bareParserRawRowsParams are the form values of the raw-row read of fetchBareParserMetricSeries: the query with
// the JSON parser error mark and the row budget as its limit (the complete bounded input is streamed; sorting at
// VictoriaLogs retains every candidate row), and the window; the end is the instant after Loki's inclusive one.
func bareParserRawRowsParams(jsonCheck *jsonErrorCheck, logsqlQuery string, rowLimit int, start, end string) url.Values {
	params := url.Values{}
	params.Set("query", jsonCheck.rawRowsQuery(logsqlQuery)+" | limit "+strconv.Itoa(rowLimit+1))
	if start != "" {
		params.Set("start", formatVLTimestamp(start))
	}
	if end != "" {
		if endNanos, ok := parseFlexibleUnixNanos(end); ok {
			params.Set("end", time.Unix(0, endNanos).Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
		} else {
			params.Set("end", formatVLTimestamp(end))
		}
	}
	return params
}

// sortedBareParserSeries is the series of the raw evaluator's read in the order of their keys (canonicalLabelsKey of
// each series' labels), each with its samples in time order. The keys are sorted once: a key written per comparison
// was the read's largest allocation on a window of a series per line.
func sortedBareParserSeries(ctx context.Context, seriesByKey map[string]*bareParserMetricSeries) ([]bareParserMetricSeries, error) {
	keys := make([]string, 0, len(seriesByKey))
	for key := range seriesByKey {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	result := make([]bareParserMetricSeries, 0, len(seriesByKey))
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		series := seriesByKey[key]
		sort.Slice(series.samples, func(i, j int) bool { return series.samples[i].tsNanos < series.samples[j].tsNanos })
		result = append(result, *series)
	}
	return result, nil
}

// setBareParserMetricDetectedLevel names a raw-row metric series with the
// detected_level Loki gives the entry. A stream that already carries the label
// keeps its own value, which is what Loki's ingester wrote there. A
// detected_level stored with the line comes next (rule 1 of detected_level.go):
// the level the stream descriptor took from the row's level field is the
// line's own key once a parser stage wrote it into the row, and Loki keeps the
// stored value. Otherwise the level is derived from the row as log responses do.
func setBareParserMetricDetectedLevel(metric map[string]string, entry map[string]interface{}, desc cachedLogQueryStreamDescriptor, rowLevels *logRowLevels) {
	if stored := asString(entry[detectedLevelLabel]); stored != "" && desc.streamLabels[detectedLevelLabel] == "" {
		// normalizedDetectedLevel(stored).String() without keeping a copy of the bytes.
		if c := canonicalLevel([]byte(stored)); c != "" {
			stored = c
		}
		metric[detectedLevelLabel] = stored
		return
	}
	if metric[detectedLevelLabel] != "" {
		return
	}
	msg, _ := entry["_msg"].(string)
	levelKey := asString(entry["_stream"]) + "\x00" + asString(entry["level"])
	metric[detectedLevelLabel] = rowLevels.mapRow(entry, msg, rowLevels.streamLabels(levelKey, desc.rawLabels)).String()
}

func hideUnlistedBareParserMetricLevel(metric map[string]string, entry map[string]interface{}, desc cachedLogQueryStreamDescriptor, exposure *lineFieldExposure) {
	if exposure == nil {
		return
	}
	if _, streamLevel := desc.streamLabels["level"]; streamLevel {
		return
	}
	msg, ok := entry["_msg"].(string)
	if ok && exposure.hidesStoredLevelOf([]byte(msg)) && !exposure.storesFieldsBesideLine([]byte(msg), maps.Keys(entry), desc.streamLabels) {
		delete(metric, "level")
	}
}

func (p *Proxy) bareParserMetricExposure(originalQuery, baseQuery string) *lineFieldExposure {
	if exposure := p.lineFieldExposure(baseQuery); exposure != nil || !p.lokiCompatibleProfile() {
		return exposure
	}
	// ParseLogQuery rejects unwrap outside a range function. The bare parser
	// metric has that range function, so read its pipeline there.
	expr, err := parseLogQLExpr(noFlowCtx, originalQuery)
	if err != nil {
		return nil
	}
	rate, ok := expr.(*logqlpkg.RangeAggregation)
	if !ok {
		return nil
	}
	logs, ok := rate.Inner.(*logqlpkg.LogQuery)
	if !ok {
		return nil
	}
	exposure := pipelineAddsLabels(logs.Pipeline)
	p.declareStoredFields(&exposure)
	p.withPlaceholderLine(&exposure, logs.Pipeline)
	return &exposure
}

func (p *Proxy) addBareParserMetricFields(metric map[string]string, entry map[string]interface{}, desc cachedLogQueryStreamDescriptor, unwrapField string, exposure *lineFieldExposure, captureLabels []string, includeParsed bool, exposureCache map[string][]metadataFieldExposure, smBuf, pfBuf map[string]string) {
	if !includeParsed && len(captureLabels) == 0 {
		return
	}
	var parsedFields, metadataFields map[string]string
	if exposure != nil && len(exposure.extractions) > 0 {
		// A named extraction exposes only its requested line fields. The older
		// metadata classifier treats every stored VL field as parsed, turning
		// an unrelated per-line id into a metric series label.
		_, metadataFields, parsedFields, _ = p.classifyEntryFieldsWithFlags(entry, desc.rawLabels, true, exposure, exposureCache, smBuf, pfBuf)
	} else {
		_, parsedFields = p.classifyEntryMetadataFields(entry, desc.rawLabels, desc.streamLabels, desc.finalLabels(), exposure, true, exposureCache, smBuf, pfBuf)
	}
	addParsedSeriesLabels(metric, parsedFields, unwrapField, captureLabels, includeParsed)
	if includeParsed {
		for key, value := range metadataFields {
			if key != unwrapField {
				metric[key] = value
			}
		}
	}
}

// busiestBareParserSeries keeps the limit series a Drilldown partial answer keeps (seriesKeptForLimit): the highest
// summed sample value, the ranking capSeriesByTotalCount applies on the other paths, or in the Loki series-limit
// mode the first met.
func busiestBareParserSeries(ctx context.Context, series map[string]*bareParserMetricSeries, limit int) map[string]*bareParserMetricSeries {
	keys := make([]string, 0, len(series))
	for key := range series {
		keys = append(keys, key)
	}
	kept := seriesKeptForLimit(ctx, keys, func(key string) float64 {
		var total float64
		for _, sample := range series[key].samples {
			total += sample.value
		}
		return total
	}, func(key string, yield func(int64)) {
		scope := seriesLimitScopeFrom(ctx)
		for _, sample := range series[key].samples {
			scope.lineMet(sample.tsNanos, yield) // a line: met by every step its range reaches
		}
	}, limit)
	out := make(map[string]*bareParserMetricSeries, len(kept))
	for _, key := range kept {
		out[key] = series[key]
	}
	return out
}

// fetchBareParserMetricSeriesViaHits is the fast path for count_over_time / rate
// sliding windows when stream label fields are declared. Instead of fetching raw
// log entries, it calls VL's /select/logsql/hits endpoint, which returns line
// counts per bucket grouped by the declared fields — no log body transfer.
// Buckets use the anchored grid of slidingStatsBucket (hits accepts the same
// start, end, step and offset args as stats_query_range) and are labelled by
// their left edge, ready for buildHitsRangeMetricMatrix. ok is false when no
// bucket grid holds every evaluation window edge.
//
// evalStart, evalEnd, stepNs are in nanoseconds.
func (p *Proxy) fetchBareParserMetricSeriesViaHits(
	ctx context.Context,
	spec bareParserMetricCompatSpec,
	evalStart, evalEnd, stepNs int64,
) (series map[string]manualSeriesSamples, ok bool, err error) {
	bucket, ok := slidingStatsBucket(time.Duration(stepNs), spec.rangeWindow)
	if !ok {
		return nil, false, nil
	}
	logsqlQuery, err := p.translateQueryWithContext(ctx, spec.baseQuery)
	if err != nil {
		return nil, true, err
	}

	// The first evaluation window starts one range before evalStart.
	fetchStart := time.Unix(0, evalStart).Add(-spec.rangeWindow)
	params := url.Values{}
	params.Set("query", logsqlQuery)
	setSlidingStatsRangeParams(params, fetchStart, time.Unix(0, evalEnd), bucket)

	// Group by declared stream label fields so we get per-stream series.
	p.configMu.RLock()
	declared := p.declaredLabelFields
	lt := p.labelTranslator
	p.configMu.RUnlock()
	for _, f := range declared {
		params.Add("field", f)
	}

	resp, err := p.vlGet(ctx, "/select/logsql/hits", params)
	if err != nil {
		return nil, true, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, true, p.redactedBackendStatusError("hits: status", resp.StatusCode, body)
	}

	body, err := readBodyLimited(resp.Body, int64(p.limits().BufferedBackendBodyBytes))
	if err != nil {
		return nil, true, err
	}
	hits := parseHits(body)

	series = make(map[string]manualSeriesSamples, len(hits.Hits))
	for _, hit := range hits.Hits {
		// Translate VL field names to Loki label names.
		translated := make(map[string]string, len(hit.Fields))
		for k, v := range hit.Fields {
			// A declared field the stream lacks comes back as ""; Loki omits it.
			if v != "" {
				translated[lt.ToLokiStream(k)] = v
			}
		}
		key := canonicalLabelsKey(translated)
		entry, seen := series[key]
		if !seen {
			entry = manualSeriesSamples{Metric: translated, Samples: make([]rangeMetricSample, 0, len(hit.Timestamps))}
		}
		for i, ts := range hit.Timestamps {
			tsNanos, tsOK := parseFlexibleUnixNanos(string(ts))
			if !tsOK || i >= len(hit.Values) || hit.Values[i] == 0 {
				continue
			}
			entry.Samples = append(entry.Samples, rangeMetricSample{ts: snapSlidingBucketNanos(tsNanos, fetchStart, bucket), value: float64(hit.Values[i])})
		}
		series[key] = entry
	}
	// Loki's error above the series limit, or the busiest series with Loki's
	// warning for Logs Drilldown, as the stats bucket path does. The samples are
	// still labelled by their bucket's start.
	series, err = capBucketSeriesForRequest(ctx, series, p.resolvedMaxStatsQuerySeries(ctx))
	return series, true, err
}

// bareParserStatsGroup is the by() list of a bare parser's stats read: the stream, the captures the query names and,
// for a capture a regexp or pattern stage sets, its marker (translate.LabelsWithCaptureMarkers, from the query's typed
// capture sets); the groups that hold a marker carry the captures they have no value for as "" (setEmptyGroupCaptures).
func bareParserStatsGroup(captureLabels []string, captureSets []translate.CaptureSet) string {
	group := "_stream"
	for _, label := range captureLabels {
		group += ", " + quoteLogsQLIdent(label)
	}
	for _, marker := range translate.LabelsWithCaptureMarkers(captureSets, captureLabels)[len(captureLabels):] {
		group += ", " + quoteLogsQLIdent(marker)
	}
	return group
}

// fetchBareParserStatsBuckets fetches per-stream stats_query_range buckets for a
// bare parser range metric, avoiding the raw log fetch and its row limit on long
// ranges. statsAggFunc is the stats clause appended after "| stats by (_stream)",
// e.g. "count() as c", "sum_len(_msg) as c, count() as __sample_count" (byte
// sums with line presence) or "max(duration) as c". Buckets use the anchored grid
// of slidingStatsBucket and are labelled by their left edge, so the Loki window
// (t-range, t] is the union of the buckets labelled in [t-range, t). Series carry
// the stream labels. ok is false when no bucket grid holds every evaluation
// window edge; callers then use the raw evaluator.
//
// evalStart, evalEnd, stepNs are in nanoseconds.
func (p *Proxy) fetchBareParserStatsBuckets(
	ctx context.Context,
	spec bareParserMetricCompatSpec,
	statsAggFunc, pre string,
	evalStart, evalEnd, stepNs int64,
) (seriesMap map[string]manualSeriesSamples, ok bool, err error) {
	bucket, ok := slidingStatsBucket(time.Duration(stepNs), spec.rangeWindow)
	if !ok {
		return nil, false, nil
	}
	logsqlQuery, err := p.translateQueryWithContext(ctx, spec.baseQuery)
	if err != nil {
		return nil, true, err
	}

	// The first evaluation window starts one range before evalStart. Labels a
	// `| regexp` or `| pattern` stage extracts are part of Loki's series
	// identity, so VictoriaLogs groups by them next to the stream.
	fetchStart := time.Unix(0, evalStart).Add(-spec.rangeWindow)
	captureLabels := logqlpkg.ParserCaptureLabels(spec.baseQuery)
	captureSets := queryCaptureSets(spec.baseQuery)
	params := url.Values{}
	by := " | stats by (" + bareParserStatsGroup(captureLabels, captureSets) + ") "
	params.Set("query", logsqlQuery+pre+by+statsAggFunc+rowBucketPick(statsAggFunc, by))
	setSlidingStatsRangeParams(params, fetchStart, time.Unix(0, evalEnd), bucket)
	ctx = withExtremePickRead(ctx, statsAggFunc)
	params = p.levelLessFirstRead(ctx, "/select/logsql/stats_query_range", params)

	resp, err := p.vlPost(ctx, "/select/logsql/stats_query_range", params)
	if err != nil {
		return nil, true, err
	}
	defer resp.Body.Close()

	if resp.StatusCode >= http.StatusBadRequest {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, true, p.redactedBackendStatusError("stats_query_range", resp.StatusCode, body)
	}

	const maxBytes = 64 << 20
	body, err := readBodyLimited(resp.Body, maxBytes)
	if err != nil {
		return nil, true, err
	}
	// A stream without a level label is one series per level its lines carry.
	if body, err = p.withLevelLessStreams(ctx, "/select/logsql/stats_query_range", params, body, 0); err != nil {
		return nil, true, p.levelLessErr("stats_query_range", err)
	}

	v, err := fj.ParseBytes(body)
	if err != nil {
		return nil, true, fmt.Errorf("parse stats_query_range: %w", err)
	}
	if status := string(v.GetStringBytes("status")); status != "success" {
		return nil, true, fmt.Errorf("stats_query_range non-success status: %s", status)
	}

	p.configMu.RLock()
	lt := p.labelTranslator
	p.configMu.RUnlock()

	results := v.GetArray("data", "result")
	// More series than -max-stats-query-series: Loki's error, or for Logs
	// Drilldown the busiest series (by total value, not VictoriaLogs'
	// alphabetical order) and Loki's partial-result warning. Streams that
	// translate to one label set are one series, so the count is taken on the
	// merged series.
	limit := p.resolvedMaxStatsQuerySeries(ctx)
	withPresence := strings.Contains(statsAggFunc, "as __sample_count")
	seriesMap = make(map[string]manualSeriesSamples, len(results))
	streamLabelCache := make(map[string]map[string]string, len(results))

	for _, res := range results {
		metricObj := res.GetObject("metric")
		streamStr := string(metricObj.Get("_stream").GetStringBytes())

		baseLabels, cached := streamLabelCache[streamStr]
		if !cached {
			baseLabels = parseStreamLabels(streamStr)
			streamLabelCache[streamStr] = baseLabels
		}

		metric := make(map[string]string, len(baseLabels))
		for k, lv := range baseLabels {
			if lt != nil {
				metric[lt.ToLokiStream(k)] = lv
			} else {
				metric[k] = lv
			}
		}
		for _, label := range captureLabels {
			if value := string(metricObj.Get(label).GetStringBytes()); value != "" {
				metric[label] = value
			}
		}
		if len(captureSets) > 0 {
			setEmptyGroupCaptures(captureSets, fjObjMarkerValue(metricObj), captureLabels, metric)
		}
		// VictoriaLogs' derivation, for a stream without a level label (withLevelLessStreams).
		if value := string(metricObj.Get(detectedLevelLabel).GetStringBytes()); value != "" {
			metric[detectedLevelLabel] = value
		}
		ensureStreamDetectedLevel(metric, baseLabels)
		ensureSyntheticServiceName(metric)

		seriesKey := canonicalLabelsKey(metric)
		entry, seen := seriesMap[seriesKey]
		if !seen {
			if err := seriesLimitCollecting(ctx, len(seriesMap), limit); err != nil {
				return nil, true, err
			}
		}
		entry.Metric = metric
		merged := len(entry.Samples) > 0
		values := res.GetArray("values")
		if withPresence && string(metricObj.Get("__name__").GetStringBytes()) == "__sample_count" {
			addPresentBuckets(&entry, values, fetchStart, bucket)
			seriesMap[seriesKey] = entry
			continue
		}
		for _, pair := range values {
			arr := pair.GetArray()
			if len(arr) < 2 {
				continue
			}
			ts, tsOK := snapSlidingBucketTimestamp(arr[0], fetchStart, bucket)
			val, valErr := strconv.ParseFloat(string(arr[1].GetStringBytes()), 64)
			// An unwrapped value can be NaN or infinite, as Loki's (nan and inf convert):
			// the nan groups of the counting gate carry the NaN (unwrapNaN), and the
			// gate keeps the rows with an infinity, so the window sums carry both.
			if !tsOK || valErr != nil || (spec.unwrapField == "" && (math.IsNaN(val) || math.IsInf(val, 0))) {
				continue
			}
			entry.Samples = append(entry.Samples, rangeMetricSample{ts: ts, value: val})
		}
		if merged {
			// Streams that translate to one label set: keep time order for first/last.
			sort.Slice(entry.Samples, func(i, j int) bool { return entry.Samples[i].ts < entry.Samples[j].ts })
		}
		seriesMap[seriesKey] = entry
	}
	seriesMap, err = capBucketSeriesForRequest(ctx, seriesMap, limit) // samples labelled by their bucket's start
	return seriesMap, true, err
}

func bareParserMetricWindowValue(funcName string, window []bareParserMetricSample, spec bareParserMetricCompatSpec) float64 {
	if len(window) == 0 {
		return 0
	}
	switch funcName {
	case "count_over_time", "rate", "bytes_over_time", "bytes_rate", "sum_over_time":
		total := 0.0
		for _, sample := range window {
			total += sample.value
		}
		return metricWindowValue(funcName, total, spec.rangeWindow)
	case "rate_counter":
		if len(window) < 2 || spec.rangeWindow <= 0 {
			return 0
		}
		increase := 0.0
		prev := window[0].value
		for _, sample := range window[1:] {
			if sample.value >= prev {
				increase += sample.value - prev
			} else {
				// Counter reset: treat current value as the post-reset increase.
				increase += sample.value
			}
			prev = sample.value
		}
		return increase / spec.rangeWindow.Seconds()
	case "avg_over_time":
		var mean lokiMean
		for _, sample := range window {
			mean.add(sample.value)
		}
		return mean.mean
	case "max_over_time":
		maxValue := window[0].value
		for _, sample := range window[1:] {
			if sample.value > maxValue {
				maxValue = sample.value
			}
		}
		return maxValue
	case "min_over_time":
		minValue := window[0].value
		for _, sample := range window[1:] {
			if sample.value < minValue {
				minValue = sample.value
			}
		}
		return minValue
	case "first_over_time":
		return window[0].value
	case "last_over_time":
		return window[len(window)-1].value
	case "stddev_over_time", "stdvar_over_time":
		mean := 0.0
		for _, sample := range window {
			mean += sample.value
		}
		mean /= float64(len(window))
		variance := 0.0
		for _, sample := range window {
			delta := sample.value - mean
			variance += delta * delta
		}
		variance /= float64(len(window))
		if funcName == "stddev_over_time" {
			return math.Sqrt(variance)
		}
		return variance
	case "quantile_over_time":
		values := make([]float64, 0, len(window))
		for _, sample := range window {
			values = append(values, sample.value)
		}
		// Loki's interpolation (quantileFloat64), not lower + (upper-lower)*weight: the two differ in the last digits.
		return quantileFloat64(values, spec.quantile)
	default:
		return 0
	}
}

func buildBareParserMetricMatrix(series []bareParserMetricSeries, startNanos, endNanos, stepNanos int64, spec bareParserMetricCompatSpec) map[string]interface{} {
	result := make([]lokiMatrixResult, 0, len(series))
	windowNanos := int64(spec.rangeWindow)
	evaluations := stepCount(startNanos, endNanos, stepNanos)
	for _, seriesItem := range series {
		values := make([][]interface{}, 0, min64(evaluations, maxMetricEvalSamples))
		samples := seriesItem.samples
		left := 0
		right := 0
		for i := int64(0); i < evaluations; i++ {
			eval := startNanos + i*stepNanos
			lower := eval - windowNanos
			for right < len(samples) && samples[right].tsNanos <= eval {
				right++
			}
			for left < right && samples[left].tsNanos < lower {
				left++
			}
			window := samples[left:right]
			if len(window) == 0 {
				continue // no samples in window — match Loki's absent-point behaviour
			}
			values = append(values, []interface{}{lokiSampleSeconds(int64(eval)), formatMetricSampleValue(bareParserMetricWindowValue(spec.funcName, window, spec))})
		}
		result = append(result, lokiMatrixResult{Metric: seriesItem.metric, Values: values})
	}
	return map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": "matrix",
			"result":     result,
		},
	}
}

func buildBareParserMetricVector(series []bareParserMetricSeries, evalNanos int64, spec bareParserMetricCompatSpec) map[string]interface{} {
	result := make([]lokiVectorResult, 0, len(series))
	windowNanos := int64(spec.rangeWindow)
	for _, seriesItem := range series {
		lower := evalNanos - windowNanos
		window := make([]bareParserMetricSample, 0, len(seriesItem.samples))
		for _, sample := range seriesItem.samples {
			if sample.tsNanos >= lower && sample.tsNanos <= evalNanos {
				window = append(window, sample)
			}
		}
		result = append(result, lokiVectorResult{
			Metric: seriesItem.metric,
			Value:  []interface{}{lokiSampleSeconds(evalNanos), formatMetricSampleValue(bareParserMetricWindowValue(spec.funcName, window, spec))},
		})
	}
	return map[string]interface{}{
		"status": "success",
		"data": map[string]interface{}{
			"resultType": "vector",
			"result":     result,
		},
	}
}

// lastParserStageEnd returns the index in baseQuery just after the last
// extracting parser stage, or -1 if no parser stage is found.
func lastParserStageEnd(baseQuery string) int {
	lastEnd := -1
	for _, re := range []*regexp.Regexp{
		jsonParserStageRE,
		logfmtParserStageRE,
		regexpExtractingParserStageRE,
		patternExtractingParserStageRE,
		otherExtractingParserStageRE,
	} {
		for _, loc := range re.FindAllStringIndex(baseQuery, -1) {
			if loc[1] > lastEnd {
				lastEnd = loc[1]
			}
		}
	}
	return lastEnd
}

// addParsedSeriesLabels adds the parsed labels that belong to Loki's series
// identity: every one of them when the caller asks for the exact identity,
// otherwise the captures a `| regexp` or `| pattern` stage named. The unwrapped
// field is a value, not a label.
func addParsedSeriesLabels(metric, parsedFields map[string]string, unwrapField string, captureLabels []string, includeAll bool) {
	for key, value := range parsedFields {
		if unwrapField != "" && key == unwrapField {
			continue
		}
		if !includeAll && !containsString(captureLabels, key) {
			continue
		}
		metric[key] = value
	}
}

// hasDynamicKeyParserStage reports whether the query parses with `| json` or
// `| logfmt`, whose extracted keys are known only once a line is read, so their
// labels can only join the series identity by evaluating the query from rows.
func hasDynamicKeyParserStage(baseQuery string) bool {
	return strings.Contains(baseQuery, "| json") || strings.Contains(baseQuery, "|json") ||
		strings.Contains(baseQuery, "| logfmt") || strings.Contains(baseQuery, "|logfmt")
}

// hasPostParserPipeStage reports true when the base query has any pipe stage
// after the last extracting parser (e.g. "| json | status >= 400"). When false,
// the parser doesn't filter log lines and can be stripped for native VL stats.
func hasPostParserPipeStage(baseQuery string) bool {
	end := lastParserStageEnd(baseQuery)
	if end < 0 {
		return false
	}
	return strings.HasPrefix(strings.TrimSpace(baseQuery[end:]), "|")
}

// stripParserStages removes all extracting parser stages from a LogQL base query.
func stripParserStages(baseQuery string) string {
	result := baseQuery
	for _, re := range []*regexp.Regexp{
		jsonParserStageRE,
		logfmtParserStageRE,
		regexpExtractingParserStageRE,
		patternExtractingParserStageRE,
		otherExtractingParserStageRE,
	} {
		result = re.ReplaceAllString(result, "")
	}
	return strings.TrimSpace(result)
}

func (p *Proxy) proxyBareParserMetricQueryRange(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec) {
	startNanos, ok := parseFlexibleUnixNanos(r.FormValue("start"))
	if !ok {
		status := p.fail(w, r, timestampParamError("start", r.FormValue("start")))
		p.recordRangeRequest(r.Context(), "query_range", unwrapRecordedStatus(r.Context(), status), time.Since(start))
		return
	}
	endNanos, ok := parseFlexibleUnixNanos(r.FormValue("end"))
	if !ok || endNanos < startNanos {
		var err *lokierr.Error
		if !ok {
			err = timestampParamError("end", r.FormValue("end"))
		} else {
			err = lokierr.EndBeforeStart()
		}
		status := p.fail(w, r, err)
		p.recordRangeRequest(r.Context(), "query_range", unwrapRecordedStatus(r.Context(), status), time.Since(start))
		return
	}
	stepNanos, ok := parseStepToNanos(r.FormValue("step"))
	if !ok {
		status := p.fail(w, r, stepParamError(r.FormValue("step")))
		p.recordRangeRequest(r.Context(), "query_range", unwrapRecordedStatus(r.Context(), status), time.Since(start))
		return
	}

	// Bucket fast path for count_over_time, rate, bytes_over_time and bytes_rate
	// with range >= step and no post-parser filter stages (range == step also
	// accepts a lone "| drop __error__" stage). Buckets avoid the 1M-row raw log
	// fetch that exhausts memory on long ranges (e.g. 24h with $__auto range).
	//
	// VL counts all log lines including those that fail parsing (e.g. non-JSON for
	// | json), while Loki excludes such lines from metric aggregation. In practice
	// the difference is negligible and far preferable to the OOM failures of the
	// raw fetch. Queries with post-parser filter stages (e.g. | status >= 400)
	// bypass this fast path because their filter semantics cannot be replicated by
	// VL stats alone.
	// A log range function at the root over one bare `| logfmt`: Loki's series of every key the parser extracts
	// (logfmt_identity_route.go).
	if p.tryLogfmtIdentityBuckets(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos) {
		return
	}
	rangeNanos := spec.rangeWindow.Nanoseconds()
	if spec.unwrapField == "" && isLogRangeWindowFunc(spec.funcName) && rangeNanos >= stepNanos &&
		(!p.exactParserSeriesIdentity || !hasDynamicKeyParserStage(spec.baseQuery)) &&
		(!hasPostParserPipeStage(spec.baseQuery) || (rangeNanos == stepNanos && queryDropsOnlyErrorAfterParser(originalQuery))) {
		if p.tryBareParserLogRangeBuckets(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos) {
			return
		}
	}

	// Stats fast path for unwrap aggregations that compose correctly from
	// buckets: sum, max, min. The bucket query converts the value itself
	// (translator.UnwrapGateFor), duration() and bytes() included.
	// max and min over time at the root of a parser of every key name Loki's series (the bucket merge below); the stats
	// fast path names a series per stream.
	if !p.rootParserIdentity(originalQuery) && p.tryUnwrapViaStatsFastPath(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos) {
		return
	}

	// Loki's first evaluation includes the complete preceding range window.
	fetchStart := time.Unix(0, startNanos).Add(-spec.rangeWindow).UTC().Format(time.RFC3339Nano)
	rawMeter := &rawReadMeter{}
	rawRead := func(ctx context.Context) ([]bareParserMetricSeries, error) {
		return p.fetchBareParserMetricSeries(context.WithValue(ctx, rawReadMeterKey{}, rawMeter), originalQuery, spec, fetchStart, r.FormValue("end"))
	}
	// first, last, avg, stddev and stdvar over time merge from the buckets of each series (bare_root_bucket_merge.go).
	served, raw := p.tryBareRootBucketMerge(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos, rawRead)
	if served {
		return
	}
	// The merge declined: a query whose series the rows' stored fields leave unproven keeps the stats fast path it
	// had before the merge served it (rootListUnproven).
	if p.rootListUnproven(r.Context(), originalQuery, spec, startNanos, endNanos) {
		if raw != nil {
			raw.stop()
		}
		if p.tryUnwrapViaStatsFastPath(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos) {
			return
		}
		raw = nil
	}
	series, err := p.rawBareResult(r.Context(), raw, rawRead)
	if err != nil && rawMeter.over && p.serveRawChunks(w, r, start, originalQuery, spec, startNanos, endNanos, stepNanos) {
		// Oversized raw reads split at step boundaries (bare_raw_chunks.go).
		return
	}
	if err != nil {
		status := p.writeErr(w, r.Context(), err)
		p.recordRangeRequest(r.Context(), "query_range", unwrapRecordedStatus(r.Context(), status), time.Since(start))
		p.queryTracker.Record("query_range", originalQuery, time.Since(start), true)
		return
	}
	// The row evaluator answered: a root sum's settled steps are kept only for this route (queryStepsRootPrefix).
	markQueryStepsEvaluated(r.Context())
	markQueryStepsRoute(r.Context(), "bare-rows")
	p.writeBoundedBareParserMetric(w, r, start, originalQuery, series, startNanos, endNanos, stepNanos, spec, true)
}

// tryBareParserLogRangeBuckets answers a bare parser log-line range metric from
// anchored buckets: /hits for sliding count_over_time and rate when stream label
// fields are declared, otherwise stats_query_range by stream. Returns false,
// without writing, when no bucket grid holds every window edge or VL fails, so
// the caller falls through to the raw evaluator. A VL rejection counts as a
// failure too: these bucket queries are proxy rewrites, so only the raw
// evaluator decides whether the user's query is invalid.
func (p *Proxy) tryBareParserLogRangeBuckets(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64) bool {
	var (
		series map[string]manualSeriesSamples
		ok     bool
		err    error
	)
	p.configMu.RLock()
	hasDeclaredFields := len(p.declaredLabelFields) > 0
	p.configMu.RUnlock()
	// /hits groups by one field, so a pipeline whose captures are part of the
	// series identity goes to the stats path below.
	if hasDeclaredFields && (spec.funcName == "rate" || spec.funcName == "count_over_time") &&
		spec.rangeWindow.Nanoseconds() > stepNanos && !hasPostParserPipeStage(spec.baseQuery) &&
		len(logqlpkg.ParserCaptureLabels(spec.baseQuery)) == 0 {
		series, ok, err = p.fetchBareParserMetricSeriesViaHits(r.Context(), spec, startNanos, endNanos, stepNanos)
		if isSeriesLimitError(err) {
			p.writeBareParserSeriesLimitError(w, start, originalQuery, err)
			return true
		}
		if err != nil {
			slog.WarnContext(r.Context(), "hits-based metric path failed, falling back to stats",
				"err", err, "query", redactQuery(originalQuery, p.debugLogRawQueries))
		}
	}
	if !ok || err != nil {
		statsAggFunc := "count() as c"
		if spec.funcName == "bytes_over_time" || spec.funcName == "bytes_rate" {
			// A byte sum of zero cannot tell an absent bucket from empty lines.
			statsAggFunc = "sum_len(_msg) as c, count() as __sample_count"
		}
		series, ok, err = p.fetchBareParserStatsBuckets(r.Context(), spec, statsAggFunc, "", startNanos, endNanos, stepNanos)
		if !ok {
			return false
		}
		if isSeriesLimitError(err) {
			p.writeBareParserSeriesLimitError(w, start, originalQuery, err)
			return true
		}
		if err != nil {
			slog.WarnContext(r.Context(), "stats bucket path failed, falling back to full-fetch",
				"err", err, "query", redactQuery(originalQuery, p.debugLogRawQueries))
			return false
		}
	}
	status := p.writeHitsRangeMetricMatrix(w, spec.funcName, series, time.Unix(0, startNanos), time.Unix(0, endNanos), time.Duration(stepNanos), spec.rangeWindow)
	elapsed := time.Since(start)
	p.recordRangeRequest(r.Context(), "query_range", unwrapRecordedStatus(r.Context(), status), elapsed)
	p.queryTracker.Record("query_range", originalQuery, elapsed, status != http.StatusOK)
	return true
}

// writeBareParserSeriesLimitError answers a bucket fast path over the series
// limit with Loki's error. The raw evaluator would reach the same answer after
// reading every line, so it is not tried.
func (p *Proxy) writeBareParserSeriesLimitError(w http.ResponseWriter, start time.Time, originalQuery string, err error) {
	p.writeError(w, http.StatusBadRequest, err.Error())
	elapsed := time.Since(start)
	p.metrics.RecordRequest("query_range", http.StatusBadRequest, elapsed)
	p.queryTracker.Record("query_range", originalQuery, elapsed, true)
}

// tryUnwrapViaStatsFastPath attempts to satisfy an unwrap range aggregation using
// the VL stats endpoint (O(buckets) instead of O(log-entries)). Returns true if
// the response was written, false if the caller should fall through to the slow path.
func (p *Proxy) tryUnwrapViaStatsFastPath(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec, startNanos, endNanos, stepNanos int64) bool {
	if spec.unwrapField == "" {
		return false
	}
	vlField := p.labelsFor(r.Context()).ToVL(spec.unwrapField)
	// The bucket query reads only the rows that make a Loki sample, converted
	// by the math pipe: VictoriaLogs' own stats parse units (unwrap_samples.go).
	var statsAggFunc, aggFunc string
	switch spec.funcName {
	case "sum_over_time":
		statsAggFunc, aggFunc = "sum("+translator.UnwrapValueAlias+") as c", "sum"
	case "max_over_time":
		statsAggFunc, aggFunc = unwrapBucketAggOf("max", unwrapConvKeepsText(spec.unwrapConv)), "max"
	case "min_over_time":
		statsAggFunc, aggFunc = unwrapBucketAggOf("min", unwrapConvKeepsText(spec.unwrapConv)), "min"
	}
	// The other functions keep a partial aggregate per bucket that the windows merge from (unwrapBucketAgg); a
	// bare one over a parser is read by tryBareRootBucketMerge.
	if statsAggFunc == "" {
		return false
	}
	uwSeries, ok, uwErr := p.fetchBareParserStatsBuckets(r.Context(), spec, statsAggFunc, translator.UnwrapGateFor(vlField, spec.unwrapConv), startNanos, endNanos, stepNanos)
	if !ok {
		return false
	}
	if isSeriesLimitError(uwErr) {
		p.writeBareParserSeriesLimitError(w, start, originalQuery, uwErr)
		return true
	}
	if uwErr != nil {
		slog.WarnContext(r.Context(), "unwrap stats fast path failed, falling back to full-fetch",
			"err", uwErr, "query", redactQuery(originalQuery, p.debugLogRawQueries))
		return false
	}
	// The bucket (L, L+bucket] is labelled by its left edge L. Moving the label to
	// L+1ns puts it inside the inclusive evaluation interval [t-range, t] exactly
	// when the bucket lies inside Loki's window (t-range, t].
	for _, entry := range uwSeries {
		for i := range entry.Samples {
			entry.Samples[i].ts++
		}
	}
	startT := time.Unix(0, startNanos)
	endT := time.Unix(0, endNanos)
	stepD := time.Duration(stepNanos)
	// fetchBareParserStatsBuckets applied the series limit.
	if _, err := p.writeEvaluatedAnswer(r.Context(), w, func(stream *answerStream) ([]byte, error) {
		return buildManualRangeMetricMatrixStream(r.Context(), aggFunc, 0, uwSeries, startT, endT, stepD, spec.rangeWindow, p.resolvedMaxStatsQuerySeries(r.Context()), stream)
	}); err != nil {
		return true
	}
	elapsed := time.Since(start)
	p.recordRangeRequest(r.Context(), "query_range", unwrapRecordedStatus(r.Context(), http.StatusOK), elapsed)
	p.queryTracker.Record("query_range", originalQuery, elapsed, false)
	return true
}

func (p *Proxy) proxyBareParserMetricQuery(w http.ResponseWriter, r *http.Request, start time.Time, originalQuery string, spec bareParserMetricCompatSpec) {
	evalNanos, ok := parseFlexibleUnixNanos(r.FormValue("time"))
	if !ok {
		evalNanos = time.Now().UnixNano()
	}
	startWindow := strconv.FormatInt(evalNanos-int64(spec.rangeWindow), 10)
	endWindow := strconv.FormatInt(evalNanos, 10)
	rawRead := func(ctx context.Context) ([]bareParserMetricSeries, error) {
		return p.fetchBareParserMetricSeries(ctx, originalQuery, spec, startWindow, endWindow)
	}
	if p.tryLogfmtIdentityInstant(w, r, start, originalQuery, spec, evalNanos) {
		return
	}
	served, raw := p.tryBareRootBucketMergeInstant(w, r, start, originalQuery, spec, evalNanos, rawRead)
	if served {
		return
	}
	series, err := p.rawBareResult(r.Context(), raw, rawRead)
	if err != nil {
		status := p.writeErr(w, r.Context(), err)
		p.metrics.RecordRequest("query", unwrapRecordedStatus(r.Context(), status), time.Since(start))
		p.queryTracker.Record("query", originalQuery, time.Since(start), true)
		return
	}
	p.writeBoundedBareParserMetric(w, r, start, originalQuery, series, evalNanos, evalNanos, int64(time.Second), spec, false)
}

// dropEmptyLabelValues removes labels whose value is empty, the ones in keep aside, and reports whether any was
// removed. VictoriaLogs groups an absent by() field as "", which is no label in Loki (a parsed key the line does not
// hold); keep names the labels a stage of the query sets on every line, empty included (emptyLabelPlan), which Loki
// keeps as `name=""`.
func dropEmptyLabelValues(labels map[string]string, keep map[string]bool) bool {
	dropped := false
	for key, value := range labels {
		if value == "" && !keep[key] {
			delete(labels, key)
			dropped = true
		}
	}
	return dropped
}

// statsTranslateFJPool pools fastjson.Parser for translateStatsResponseLabels.
var statsTranslateFJPool fj.ParserPool

// levelGroupingRequest records which of level and detected_level a metric
// query's by() clauses name. known is false when no by() clause names either.
type levelGroupingRequest struct {
	known, level, detectedLevel bool
	// spelled are the labels a by() grouping of the typed query names, for a query that may name a stream label Loki
	// keeps as written (fieldName); nil for any other.
	spelled map[string]struct{}
	// keepEmpty are the labels an answer keeps with an empty value (emptyLabelPlan), and marked the capture sets
	// whose names a group keeps empty where it holds their marker (emptyLabelPlan).
	keepEmpty map[string]bool
	marked    []translate.CaptureSet
}

// fieldName is the Loki label a field of a stats answer is answered as (name is the translator's): the name a by()
// grouping of the query spells when that is the field's own (a stream label `a__b`, which Loki keeps as written, is
// grouped by as `a__b` and answered so), else the translator's name for the stored field.
func (req levelGroupingRequest) fieldName(field, name string) string {
	if name == field || req.spelled == nil {
		return name
	}
	if _, ok := req.spelled[field]; ok {
		return field
	}
	return name
}

// mayNameKeptLabel reports a query that holds a name the stored rule renames and a stream label keeps (a run of
// underscores, or one at the end): the only names spelledGroupLabels is read for.
func mayNameKeptLabel(logql string) bool {
	for i := 0; i < len(logql); i++ {
		if logql[i] != '_' {
			continue
		}
		if i+1 == len(logql) {
			return true
		}
		if c := logql[i+1]; c == '_' || (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') {
			return true
		}
	}
	return false
}

// spelledGroupLabels are the labels the by() groupings of the typed query name (a without() grouping and a label in a
// string are not read), nil when it names none.
func spelledGroupLabels(logql string) map[string]struct{} {
	expr, ok := sharedLogQLExpr(logql)
	if !ok {
		return nil
	}
	var out map[string]struct{}
	add := func(g *logqlpkg.Grouping) {
		if g == nil || g.Without {
			return
		}
		for _, label := range g.Labels {
			if out == nil {
				out = make(map[string]struct{}, len(g.Labels))
			}
			out[label] = struct{}{}
		}
	}
	var walk func(logqlpkg.Expr)
	walk = func(e logqlpkg.Expr) {
		switch e := e.(type) {
		case *logqlpkg.VectorAggregation:
			add(e.Grouping)
			walk(e.Inner)
		case *logqlpkg.RangeAggregation:
			add(e.Grouping)
		case *logqlpkg.BinOpExpr:
			walk(e.Left)
			walk(e.Right)
		}
	}
	walk(expr)
	return out
}

// emptyLabelsKept is the labels a stats group keeps with an empty value: keepEmpty, and the names of the marked sets
// whose marker the group holds (matched).
func (req levelGroupingRequest) emptyLabelsKept(matched map[string]bool) map[string]bool {
	return markedEmptyLabels(req.keepEmpty, req.marked, matched)
}

var byClauseRE = regexp.MustCompile(`\bby\s*\(([^)]*)\)`)

// apply sets detected_level and level on one stats result's labels. A raw
// stream metric (hadStream, stream its parsed _stream) keeps its level stream
// label and gains detected_level by the stream rule
// (ensureStreamDetectedLevel). An aggregated result keeps only the level
// labels the query grouped by: VictoriaLogs answers by (detected_level) with its level field,
// which becomes detected_level, while by (level) keeps level as Loki does.
// Without a by() clause naming either, level becomes detected_level.
func (req levelGroupingRequest) apply(labels, translated, stream map[string]string, hadStream bool) {
	hadLevel := labels["level"] != ""
	// A detected_level key VictoriaLogs returned, even an empty one, is its
	// derivation (the translator's chain) or a stage that removed the label: it
	// is not filled from level.
	_, derived := labels["detected_level"]
	switch {
	case derived:
	case hadStream:
		ensureStreamDetectedLevel(labels, stream)
	case !req.known || req.detectedLevel:
		ensureDetectedLevel(labels)
	}
	if hadLevel && !hadStream && labels["detected_level"] != "" && (!req.known || !req.level) {
		delete(labels, "level")
		delete(translated, "level")
	}
}

func requestedLevelGrouping(logql string) levelGroupingRequest {
	var req levelGroupingRequest
	if mayNameKeptLabel(logql) {
		req.spelled = spelledGroupLabels(logql)
	}
	req.keepEmpty, req.marked = emptyLabelPlan(logql)
	if !strings.Contains(logql, "level") {
		return req
	}
	for _, match := range byClauseRE.FindAllStringSubmatch(logql, -1) {
		for _, label := range strings.Split(match[1], ",") {
			switch strings.TrimSpace(label) {
			case "level":
				req.level, req.known = true, true
			case "detected_level":
				req.detectedLevel, req.known = true, true
			}
		}
	}
	return req
}

// translateStatsResponseLabelsWithContext remaps VL stats response label names to Loki conventions.
// Uses fastjson for in-place manipulation — lower allocation than encoding/json with typed structs.
//
//nolint:gocyclo // walks VL stats JSON shape variants and remaps field/label names to Loki conventions across many edge cases; branching is inherent to schema translation.
func (p *Proxy) translateStatsResponseLabelsWithContext(ctx context.Context, body []byte, originalQuery string) ([]byte, error) {
	start := time.Now()

	parser := statsTranslateFJPool.Get()
	defer releaseFJParser(&statsTranslateFJPool, parser, len(body))

	v, err := parser.ParseBytes(body)
	if err != nil {
		p.observeInternalOperation(ctx, "translate_stats_response_labels", "decode_error", time.Since(start))
		// Not one JSON document: the call failed, unless there is no body at all.
		if len(bytes.TrimSpace(body)) > 0 {
			return nil, errVLBodyNotJSON
		}
		return body, nil
	}

	// Locate all result arrays: data.result, result, results.
	type resultSlot struct {
		items  []*fj.Value
		key    string // "result" or "results"
		inData bool
	}
	var slots []resultSlot

	if data := v.Get("data"); data != nil {
		if r := data.Get("result"); r != nil && r.Type() == fj.TypeArray {
			if arr, _ := r.Array(); len(arr) > 0 {
				slots = append(slots, resultSlot{items: arr, key: "result", inData: true})
			}
		}
	}
	if r := v.Get("result"); r != nil && r.Type() == fj.TypeArray {
		if arr, _ := r.Array(); len(arr) > 0 {
			slots = append(slots, resultSlot{items: arr, key: "result", inData: false})
		}
	}
	if r := v.Get("results"); r != nil && r.Type() == fj.TypeArray {
		if arr, _ := r.Array(); len(arr) > 0 {
			slots = append(slots, resultSlot{items: arr, key: "results", inData: false})
		}
	}

	if len(slots) == 0 {
		p.observeInternalOperation(ctx, "translate_stats_response_labels", "no_results", time.Since(start))
		return body, nil
	}

	levelGrouping := requestedLevelGrouping(originalQuery)
	// A grouping by another name of a mapped field answers under that name.
	groupNames := p.requestedGroupNames(ctx, originalQuery)

	// Reuse maps across iterations (same pattern as original).
	translated := make(map[string]string, 8)
	syntheticLabels := make(map[string]string, 8)

	// changedMetrics[si][ii] holds the new translated label map for changed items; nil = unchanged.
	// Storing map[string]string instead of pre-serialized []byte avoids the appendJSONString
	// allocations in the first pass; the write pass serialises directly to the output buffer.
	changedMetrics := make([][]map[string]string, len(slots))
	for i, slot := range slots {
		changedMetrics[i] = make([]map[string]string, len(slot.items))
	}

	translatedCount := 0

	for si, slot := range slots {
		for ii, item := range slot.items {
			metricVal := item.Get("metric")
			if metricVal == nil || metricVal.Type() != fj.TypeObject {
				continue
			}

			for k := range translated {
				delete(translated, k)
			}
			changed := false
			hadStream := false
			var stream map[string]string
			var matched map[string]bool // the capture markers the group holds

			metricVal.GetObject().Visit(func(k []byte, vv *fj.Value) {
				key := string(k)
				val := string(vv.GetStringBytes())
				if translate.IsCaptureMarker(key) {
					// The proxy's own: tells the labels its stage set from the ones it did not, never answered.
					if val != "" {
						if matched == nil {
							matched = make(map[string]bool, 1)
						}
						matched[key] = true
					}
					changed = true
					return
				}
				switch key {
				case "__name__":
					changed = true
				case "_stream":
					hadStream = true
					stream = parseStreamLabels(val)
					for streamKey, streamValue := range stream {
						lokiKey := streamKey
						if !p.labelTranslator.IsPassthrough() {
							lokiKey = p.labelTranslator.ToLokiStream(streamKey)
						}
						// Coalesce: prefer non-empty when multiple source fields map
						// to the same Loki key (e.g. "service.name" and "service_name").
						if streamValue != "" || translated[lokiKey] == "" {
							translated[lokiKey] = streamValue
						}
					}
					changed = true
				default:
					lokiKey := key
					if name, ok := groupNames[key]; ok {
						lokiKey = name
					} else if !p.labelTranslator.IsPassthrough() {
						lokiKey = levelGrouping.fieldName(key, p.labelTranslator.ToLoki(key))
					}
					if lokiKey != key {
						changed = true
					}
					// Coalesce: prefer non-empty when multiple source fields map
					// to the same Loki key (e.g. "service.name" and "service_name").
					if val != "" || translated[lokiKey] == "" {
						translated[lokiKey] = val
					}
				}
			})

			for k := range syntheticLabels {
				delete(syntheticLabels, k)
			}
			for key, value := range translated {
				syntheticLabels[key] = value
			}
			serviceSignal := hasServiceSignal(syntheticLabels)
			beforeSyntheticCount := len(syntheticLabels)
			levelGrouping.apply(syntheticLabels, translated, stream, hadStream)
			// Only synthesize service_name for raw stream metrics (hadStream=true).
			// For aggregated results like "sum by (container)", the metric should only
			// contain the by() labels — adding service_name derived from container would
			// cause Drilldown include/exclude to fail because the extra label is unexpected.
			if hadStream {
				ensureSyntheticServiceName(syntheticLabels)
				if !serviceSignal && strings.TrimSpace(syntheticLabels["service_name"]) == unknownServiceName {
					delete(syntheticLabels, "service_name")
				}
			}
			if dropEmptyLabelValues(syntheticLabels, levelGrouping.emptyLabelsKept(matched)) {
				changed = true
			}
			if len(syntheticLabels) != beforeSyntheticCount {
				changed = true
			}
			for key, value := range syntheticLabels {
				if existing, ok := translated[key]; ok && existing == value {
					continue
				}
				translated[key] = value
				changed = true
			}

			if changed {
				translatedCount++
				changedMetrics[si][ii] = cloneStringMap(syntheticLabels)
			}
		}
	}

	if translatedCount == 0 {
		p.observeInternalOperation(ctx, "translate_stats_response_labels", "noop", time.Since(start))
		return body, nil
	}

	// Rebuild the response JSON, substituting changed metric objects.
	// Always write "status":"success" first so wrapAsLokiResponse fast path A matches
	// and returns the buffer zero-alloc instead of splicing a new []byte.
	buf := jsonBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer releaseJSONBuffer(buf)
	buf.Grow(len(body) + len(`{"status":"success",`))

	scratch := fjMarshalPool.Get().(*[]byte)
	defer releaseFJMarshalScratch(scratch)

	buf.WriteString(`{"status":"success"`)
	needsComma := true

	if data := v.Get("data"); data != nil {
		si := -1
		for i, s := range slots {
			if s.inData {
				si = i
				break
			}
		}
		buf.WriteString(`,"data":{`)
		if rt := data.Get("resultType"); rt != nil {
			buf.WriteString(`"resultType":`)
			marshalFJ(buf, rt, scratch)
			buf.WriteByte(',')
		}
		buf.WriteString(`"result":`)
		if si >= 0 {
			writeTranslatedStatsItemsFJ(buf, slots[si].items, changedMetrics[si], scratch)
		} else {
			if r := data.Get("result"); r != nil {
				marshalFJ(buf, r, scratch)
			} else {
				buf.WriteString(`[]`)
			}
		}
		if statsF := data.Get("stats"); statsF != nil {
			buf.WriteString(`,"stats":`)
			marshalFJ(buf, statsF, scratch)
		}
		buf.WriteByte('}')
		needsComma = true
	}

	for si, slot := range slots {
		if slot.inData {
			continue
		}
		if needsComma {
			buf.WriteByte(',')
		}
		buf.WriteByte('"')
		buf.WriteString(slot.key)
		buf.WriteString(`":`)
		writeTranslatedStatsItemsFJ(buf, slot.items, changedMetrics[si], scratch)
		needsComma = true
	}

	if errVal := v.Get("error"); errVal != nil {
		if needsComma {
			buf.WriteByte(',')
		}
		buf.WriteString(`"error":`)
		marshalFJ(buf, errVal, scratch)
	}

	buf.WriteByte('}')

	result := make([]byte, buf.Len())
	copy(result, buf.Bytes())
	p.observeInternalOperation(ctx, "translate_stats_response_labels", "translated", time.Since(start))
	return result, nil
}

// writeTranslatedStatsItemsFJ writes a JSON array of stats items, substituting
// changedMetrics[i] (translated label map) where non-nil; copies original bytes otherwise.
func writeTranslatedStatsItemsFJ(buf *bytes.Buffer, items []*fj.Value, changedMetrics []map[string]string, scratch *[]byte) {
	buf.WriteByte('[')
	for i, item := range items {
		if i > 0 {
			buf.WriteByte(',')
		}
		if changedMetrics[i] != nil {
			buf.WriteString(`{"metric":`)
			marshalStringMapJSONTo(buf, changedMetrics[i])
			if val := item.Get("value"); val != nil {
				buf.WriteString(`,"value":`)
				marshalFJ(buf, val, scratch)
			}
			if vals := item.Get("values"); vals != nil {
				buf.WriteString(`,"values":`)
				marshalFJ(buf, vals, scratch)
			}
			buf.WriteByte('}')
		} else {
			marshalFJ(buf, item, scratch)
		}
	}
	buf.WriteByte(']')
}
