package proxy

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/clientprofile"
)

type ctxKey int

const (
	orgIDKey ctxKey = iota
	origRequestKey
	requestTelemetryKey
	requestRouteMetaKey
	authFingerprintKey // memoized forwardedAuthFingerprint result; set by injectAuthFingerprint
)

type requestTelemetry struct {
	mu      sync.Mutex
	vlReads *vlReadTotals

	cacheResult       string
	upstreamCalls     int
	upstreamDuration  time.Duration
	upstreamLastCode  int
	upstreamErrorSeen bool
	// inventory is the bucket plan of the request's metadata inventory listings (metadata_inventory.go), in the
	// padding after the flag above.
	inventory flowInventory
	// callerResolved is set with callerAttrs (below), in the padding after the bucket plan.
	callerResolved         bool
	upstreamCallsByType    map[string]int
	upstreamDurationByType map[string]time.Duration
	internalOpsByType      map[string]int
	internalDurationByType map[string]time.Duration
	// flow is what the request caused (query_flow.go).
	flow flowCounters
	// plan is the request's planning budget, made when the request first plans (query_budget.go).
	plan *planBudget
	// failure is the failure the request answered through the error layer,
	// for the error cache (error_flights.go).
	failure flightFailure
	// stepAdapt is the step layer's view of the request's current attempt (step_adapt.go).
	stepAdapt *stepAttempt
	// predictedRefusal: a call of the request was answered by a predicted
	// VictoriaLogs refusal instead of being sent (vl_refusal.go).
	predictedRefusal bool
	// cacheReads counts the tier reads of the request's cache lookups
	// (query_flow.go). It sits in the padding after the flag above.
	cacheReads flowReads
	// callerAttrs are the caller's log fields, resolved by the first line that names the caller and shared by the
	// request's later lines (query_caller.go); callerResolved is set with them.
	callerAttrs []any
	// inventorySlow is the slowest inventory piece of each kind (query_flow.go), nil until the first one. It takes
	// the word that callerResolved, statsPrefixCapture and reuse used before they moved into padding, so the
	// telemetry keeps its allocation size class.
	inventorySlow *flowInventorySlow
	// statsSuffix holds the bytes the stats layer wrote after the point up to which the response cache captures the
	// gzip encoding of this answer (statsPrefixCapture, below).
	statsSuffix []byte
	// shared is the VictoriaLogs work the request received from calls it shared (vl_reuse.go), nil until it shares
	// one.
	shared *sharedWork
	// statsWriter fills the stats of a query or query_range answer while the
	// handler runs (query_stats.go).
	statsWriter *queryStatsWriter
	// statsTotals are the Loki-meaning totals derived for this answer
	// (query_stats_totals.go).
	statsTotals statsTotals
	// heavyAdmissionRejected memoizes a heavy-query queue rejection so later
	// heavy backend calls of the same request fail fast instead of queueing again.
	heavyAdmissionRejected error
	// rejectedCall is the request's first VictoriaLogs call answered with a
	// refusal status, for the log line of a plan defect (plan_defect.go).
	rejectedCall vlRejectedCall
	// answerRoot is the request's root writer, for a query_range request whose answer may stream; answerHold is
	// set while its top-level handler runs (answer_stream.go).
	answerRoot *statusCapture
	answerHold *answerStreamHold
	// answerUnbounded: the request's answer would stream but has no lifetime (answer_stream.go); refused past the
	// bound with the log line naming -http-write-timeout.
	answerUnbounded bool
	// joinedFlight: the request waited for an identical request in flight and now reads the answer that request
	// stored (serveFlight): a response cache hit it reads is the shared answer (setCacheResult). handlerDone: the
	// request's handler returned; clientGone: its client had gone away by then, so a cancellation of its work seen
	// later is still the client's (proxyCanceled). All sit in the padding after the flag above.
	joinedFlight, handlerDone, clientGone bool
	// Pack reuse beside the flags so the attempt count fits without growing the request.
	reuse flowReuse
	// sharedWait is the time the request waited for identical work in flight (a request flight or a coalesced
	// VictoriaLogs call): neither VictoriaLogs time of its own nor the proxy's (proxy.overhead_ms leaves it out).
	sharedWait time.Duration
	// cancelRoot is the context whose end means every client of the request went away: the client's request, or
	// for a flight's leader the context the flight's requests share (cancelOrigin).
	cancelRoot context.Context
	// heavyAdmissionDeadline bounds the total time one request spends waiting
	// for admission slots, however many heavy calls it makes.
	heavyAdmissionDeadline time.Time
	// clientDeadline is the end of the client's own time for the request (its context's deadline when it arrived,
	// narrowed by the tenant's query_timeout or a forwarding peer's budget): a heavy call that would wait past it
	// fails fast (admitBackendRequest). Zero when the client set none.
	clientDeadline time.Time
	// inventoryAdmissionDeadline bounds the total time one request's inventory
	// bucket scans wait for metadata-scan slots.
	inventoryAdmissionDeadline time.Time
	// The slow-query log's trace of the request (slow_query_log.go): kept when traceOn, from start, until
	// traceClosed (the request's log line).
	start       time.Time
	traceOn     bool
	traceClosed bool
	planChecked bool // the request's first VictoriaLogs call has been checked against its planning budget
	// traceCache is the cache steps kept, bounded by slowTraceMaxCacheSteps; a byte in the padding after the flags
	// above leaves room for shared without a larger allocation of the telemetry.
	traceCache uint8
	// statsPrefixCapture: the response cache captures the gzip encoding of
	// this answer up to its stats (query_stats_cache.go). It sits in
	// the padding after the trace flags above.
	statsPrefixCapture bool
	// Basic analytics counts all physical reads, including retries, without
	// retaining the detailed per-backend totals. A request can fan out.
	basicAttempts atomic.Int64
	trace         []slowTraceStep
	traceDropped  int
}

type requestTelemetrySnapshot struct {
	cacheResult       string
	upstreamCalls     int
	upstreamDuration  time.Duration
	upstreamLastCode  int
	upstreamErrorSeen bool
	// inventory is the bucket plan of the request's metadata inventory listings (metadata_inventory.go), in the
	// padding after the flag above.
	inventory              flowInventory
	upstreamCallsByType    map[string]int
	upstreamDurationByType map[string]time.Duration
	internalOpsByType      map[string]int
	internalDurationByType map[string]time.Duration
	flow                   flowCounters
	cacheReads             flowReads
	reuse                  flowReuse
	sharedWait             time.Duration
}

type requestRouteMeta struct {
	endpoint string
	route    string
	// req is the client request, read only when a line names its caller (query_caller.go).
	req *http.Request
}

type grafanaClientProfile struct {
	// client is the typed profile (clientprofile.Detect): surface, Grafana and Loki datasource versions, each a
	// closed set or a normalised version. The fields below are the earlier string profile the response cache key
	// and the Drilldown windowing read; version is client.Grafana's label ("" when unknown).
	client            clientprofile.Profile
	datasourceVersion string // client.Datasource's label, "" when unknown
	surface           string
	sourceTag         string
	version           string
	runtimeMajor      int
	runtimeFamily     string
	drilldownProfile  string
	datasourceProfile string
}

var upstreamRequestTypeByRoute = map[string]string{
	"/select/logsql/query":               "select_logsql_query",
	"/select/logsql/stats_query":         "select_logsql_stats_query",
	"/select/logsql/stats_query_range":   "select_logsql_stats_query_range",
	"/select/logsql/streams":             "select_logsql_streams",
	"/select/logsql/hits":                "select_logsql_hits",
	"/select/logsql/field_names":         "select_logsql_field_names",
	"/select/logsql/stream_field_names":  "select_logsql_stream_field_names",
	"/select/logsql/field_values":        "select_logsql_field_values",
	"/select/logsql/stream_field_values": "select_logsql_stream_field_values",
	"/delete/run_task":                   "delete_run_task",
	"/delete/stop_task":                  "delete_stop_task",
	"/delete/active_tasks":               "delete_active_tasks",
	"/select/logsql/tail":                "select_logsql_tail",
}

func newRequestTelemetry() *requestTelemetry {
	return &requestTelemetry{cacheResult: "bypass"}
}

func getRequestTelemetry(ctx context.Context) *requestTelemetry {
	rt, _ := ctx.Value(requestTelemetryKey).(*requestTelemetry)
	return rt
}

// The request line's cache.result values. cacheResultShared is a request answered by an identical request in
// flight (it joined it, or read the answer that request stored while it waited): no VictoriaLogs call and no cache
// reuse of an earlier answer, so it is neither a hit nor a miss.
const (
	cacheResultHit    = "hit"
	cacheResultShared = "shared"
)

func setCacheResult(ctx context.Context, result string) {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return
	}
	rt.mu.Lock()
	if rt.joinedFlight {
		// The first lookup of a request that waited for an identical request: a hit reads the answer that request
		// stored. A miss means it runs on its own, and later lookups are its own.
		if result == cacheResultHit {
			result = cacheResultShared
		}
		rt.joinedFlight = false
	} else if result == cacheResultHit && rt.cacheResult == cacheResultShared {
		result = cacheResultShared // a nested lookup of a request that got the shared answer
	}
	rt.cacheResult = result
	rt.mu.Unlock()
}

// proxyCanceled reports whether a cancellation of work of the request of ctx was the proxy's own: the request's
// clients still waited (the context whose end means they went away, cancelRoot, has not ended), the request was
// answered to a client still there (work cancelled after its handler returned), or the work belongs to no client
// request. A call cancelled because the client left can be seen after the handler returned: the handler answers the
// client's 499 as soon as it left, while the call ends on its own goroutine.
func proxyCanceled(ctx context.Context) bool {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return true
	}
	rt.mu.Lock()
	root, done, gone := rt.cancelRoot, rt.handlerDone, rt.clientGone
	rt.mu.Unlock()
	switch {
	case root == nil:
		return true
	case done:
		return !gone
	}
	return !errors.Is(root.Err(), context.Canceled)
}

// noteSharedWait adds d to the time the request of ctx waited for identical work in flight.
func noteSharedWait(ctx context.Context, d time.Duration) {
	rt := getRequestTelemetry(ctx)
	if rt == nil || d <= 0 {
		return
	}
	rt.mu.Lock()
	rt.sharedWait += d
	rt.mu.Unlock()
}

// setJoinedFlight marks (or unmarks) the request of ctx as reading the answer of an identical request it waited for.
func setJoinedFlight(ctx context.Context, joined bool) {
	if rt := getRequestTelemetry(ctx); rt != nil {
		rt.mu.Lock()
		rt.joinedFlight = joined
		rt.mu.Unlock()
	}
}

// cacheResultOf is the request's cache result so far ("bypass" outside a request).
func cacheResultOf(ctx context.Context) string {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return "bypass"
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.cacheResult
}

func splitHostPortValue(addr string) (string, int) {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return "", 0
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err == nil {
		port, _ := strconv.Atoi(portStr)
		return strings.TrimSpace(host), port
	}
	return addr, 0
}

func forwardedClientAddress(r *http.Request, trustProxyHeaders bool) string {
	if trustProxyHeaders {
		if fwd := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); fwd != "" {
			if idx := strings.IndexByte(fwd, ','); idx > 0 {
				return strings.TrimSpace(fwd[:idx])
			}
			return fwd
		}
	}
	host, _ := splitHostPortValue(r.RemoteAddr)
	return host
}

func upstreamBreakdownKey(system, requestType string) string {
	system = strings.TrimSpace(system)
	requestType = strings.TrimSpace(requestType)
	if requestType == "" {
		requestType = "unknown"
	}
	if system == "" {
		return requestType
	}
	return system + ":" + requestType
}

func internalOperationBreakdownKey(operation, outcome string) string {
	operation = strings.TrimSpace(operation)
	outcome = strings.TrimSpace(outcome)
	if operation == "" {
		operation = "unknown"
	}
	if outcome == "" {
		outcome = "unknown"
	}
	return operation + ":" + outcome
}

func recordUpstreamCall(ctx context.Context, system, requestType string, statusCode int, duration time.Duration, hadError bool) {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return
	}
	rt.mu.Lock()
	rt.upstreamCalls++
	rt.upstreamDuration += duration
	rt.upstreamLastCode = statusCode
	rt.upstreamErrorSeen = rt.upstreamErrorSeen || hadError
	if requestType != "" {
		key := upstreamBreakdownKey(system, requestType)
		if rt.upstreamCallsByType == nil {
			rt.upstreamCallsByType = make(map[string]int)
		}
		if rt.upstreamDurationByType == nil {
			rt.upstreamDurationByType = make(map[string]time.Duration)
		}
		rt.upstreamCallsByType[key]++
		rt.upstreamDurationByType[key] += duration
	}
	rt.mu.Unlock()
}

func recordInternalOperation(ctx context.Context, operation, outcome string, duration time.Duration) {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return
	}
	if duration < 0 {
		duration = 0
	}
	if operation != "backend_body_read" { // the upstream step carries the body read
		traceStep(ctx, slowTraceStep{kind: "operation", route: operation, outcome: outcome, duration: duration})
	}
	rt.mu.Lock()
	key := internalOperationBreakdownKey(operation, outcome)
	if rt.internalOpsByType == nil {
		rt.internalOpsByType = make(map[string]int)
	}
	if rt.internalDurationByType == nil {
		rt.internalDurationByType = make(map[string]time.Duration)
	}
	rt.internalOpsByType[key]++
	rt.internalDurationByType[key] += duration
	if operation == "translate_query" { // every outcome (translated, cache_hit, passthrough) is one translation
		rt.flow.translateCount++
		rt.flow.translateDur += duration
	}
	rt.mu.Unlock()
}

func snapshotTelemetry(ctx context.Context) requestTelemetrySnapshot {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return requestTelemetrySnapshot{cacheResult: "bypass"}
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	upstreamCallsByType := make(map[string]int, len(rt.upstreamCallsByType))
	for key, value := range rt.upstreamCallsByType {
		upstreamCallsByType[key] = value
	}
	upstreamDurationByType := make(map[string]time.Duration, len(rt.upstreamDurationByType))
	for key, value := range rt.upstreamDurationByType {
		upstreamDurationByType[key] = value
	}
	internalOpsByType := make(map[string]int, len(rt.internalOpsByType))
	for key, value := range rt.internalOpsByType {
		internalOpsByType[key] = value
	}
	internalDurationByType := make(map[string]time.Duration, len(rt.internalDurationByType))
	for key, value := range rt.internalDurationByType {
		internalDurationByType[key] = value
	}
	return requestTelemetrySnapshot{
		cacheResult:            rt.cacheResult,
		upstreamCalls:          rt.upstreamCalls,
		upstreamDuration:       rt.upstreamDuration,
		upstreamLastCode:       rt.upstreamLastCode,
		upstreamErrorSeen:      rt.upstreamErrorSeen,
		inventory:              rt.inventory,
		upstreamCallsByType:    upstreamCallsByType,
		upstreamDurationByType: upstreamDurationByType,
		internalOpsByType:      internalOpsByType,
		internalDurationByType: internalDurationByType,
		flow:                   rt.flow,
		cacheReads:             rt.cacheReads,
		reuse:                  rt.reuse,
		sharedWait:             rt.sharedWait,
	}
}

func requestRouteMetaFromContext(ctx context.Context) requestRouteMeta {
	meta, _ := ctx.Value(requestRouteMetaKey).(requestRouteMeta)
	return meta
}

func grafanaClientProfileFromContext(ctx context.Context) grafanaClientProfile {
	profile, _ := clientprofile.CarrierFrom(ctx).(grafanaClientProfile)
	return profile
}

// ClientProfile makes the request's Grafana profile the carrier of its typed client profile (clientprofile.From).
func (g grafanaClientProfile) ClientProfile() clientprofile.Profile { return g.client }

// withOrgID stores the X-Scope-OrgID and original request in the request context (request-scoped, no shared state).
func withOrgID(r *http.Request) *http.Request {
	ctx := r.Context()
	// Store original request for header forwarding in vlGet/vlPost
	ctx = context.WithValue(ctx, origRequestKey, r)
	orgID := r.Header.Get("X-Scope-OrgID")
	if orgID != "" {
		ctx = context.WithValue(ctx, orgIDKey, orgID)
	}
	return r.WithContext(ctx)
}

// getOrgID retrieves the org ID from context.
func getOrgID(ctx context.Context) string {
	if v, ok := ctx.Value(orgIDKey).(string); ok {
		return v
	}
	return ""
}

// noteClientDeadline records ctx's deadline as the client's own time for the request, the earliest one noted.
func (rt *requestTelemetry) noteClientDeadline(ctx context.Context) {
	end, ok := ctx.Deadline()
	if rt == nil || !ok {
		return
	}
	rt.mu.Lock()
	if rt.clientDeadline.IsZero() || end.Before(rt.clientDeadline) {
		rt.clientDeadline = end
	}
	rt.mu.Unlock()
}

// clientDeadlineOf is the client's deadline when ctx's own deadline is that one: not narrowed by a deadline the
// proxy set for part of the work, and not replaced by detached work's own.
func (rt *requestTelemetry) clientDeadlineOf(ctx context.Context) (time.Time, bool) {
	end, ok := ctx.Deadline()
	if rt == nil || !ok {
		return time.Time{}, false
	}
	rt.mu.Lock()
	client := rt.clientDeadline
	rt.mu.Unlock()
	return client, !client.IsZero() && end.Equal(client)
}
