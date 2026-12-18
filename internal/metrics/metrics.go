package metrics

import (
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// Metrics collects proxy metrics in Prometheus exposition format.
type Metrics struct {
	statsMemorySplits [17][2]atomic.Int64
	mu                sync.RWMutex

	// Request counters by system, direction, request type, normalized route, and status
	requestsTotal    map[string]*atomic.Int64 // "system<sep>direction<sep>endpoint<sep>route<sep>status" → count
	requestDurations map[string]*histogram    // "system<sep>direction<sep>endpoint<sep>route" → duration histogram

	// Per-tenant request counters
	tenantRequests  map[string]*atomic.Int64 // "tenant<sep>endpoint<sep>route<sep>status" → count
	tenantDurations map[string]*histogram    // "tenant<sep>endpoint<sep>route" → duration histogram
	tenantVLCost    map[string]*tenantVLCost // "tenant" → the VictoriaLogs work its requests caused

	// Cache stats (global)
	cacheHits   atomic.Int64
	cacheMisses atomic.Int64

	// Cache stats (per-endpoint + route)
	endpointCacheHits   map[string]*atomic.Int64 // "endpoint<sep>route" → hits
	endpointCacheMisses map[string]*atomic.Int64 // "endpoint<sep>route" → misses
	endpointCacheShared map[string]*atomic.Int64 // "endpoint<sep>route" → answers shared with an identical request in flight

	// Backend latency (VL response time, separate from total proxy latency)
	backendDurations map[string]*histogram // "endpoint<sep>route" → VL duration histogram

	// Upstream fanout per downstream request
	upstreamCallsPerRequest map[string]*histogram // "endpoint<sep>route" → upstream call count histogram

	// Proxy-side internal operation visibility
	internalOperationTotal     map[string]*atomic.Int64 // "operation<sep>outcome" → count
	internalOperationDurations map[string]*histogram    // "operation<sep>outcome" → duration histogram
	// internalOperationSeries finds both series of an operation and outcome without building their key, so a
	// recorded operation allocates nothing once its series exist.
	internalOperationSeries map[internalOperationKey]internalOperationSeries
	loweringShadowTotal     map[string]*atomic.Int64     // "result<sep>construct" → count
	planDefectsTotal        map[string]*atomic.Int64     // "endpoint<sep>plan_route" → count
	upstreamFailureOrigins  map[string]*atomic.Int64     // "system<sep>endpoint<sep>status<sep>origin" → count
	requestOutcomes         map[outcomeKey]*atomic.Int64 // keyed by its labels: a lookup builds no string
	limitHitsTotal          map[string]*atomic.Int64     // "limit<sep>outcome" → count
	queryComplexity         queryComplexityRejections

	// Per-request work and phase times, and per-lookup cache times (request_flow.go)
	flow *flowMetrics
	// savings is what the proxy saved VictoriaLogs and its clients (vl_savings.go).
	savings *savingsMetrics

	requestSignals requestSignals     // request_signals.go
	fleetFlight    fleetFlightSignals // fleet_flight.go

	// Singleflight coalescing stats
	coalescedTotal         atomic.Int64 // requests served from coalesced results
	coalescedSaved         atomic.Int64 // backend requests saved by coalescing
	coalescedStatsProvider func() CoalescerStats
	coalescedProviderMu    sync.RWMutex
	errorFlights           errorFlightProvider
	capability             capabilityProvider

	// Translation stats
	translationsTotal atomic.Int64
	translationErrors atomic.Int64

	// Patterns lifecycle stats
	patternsDetectedTotal             atomic.Int64
	patternsStoredTotal               atomic.Int64
	patternsRestoredFromDiskTotal     atomic.Int64
	patternsRestoredFromPeersTotal    atomic.Int64
	patternsRestoredDiskEntriesTotal  atomic.Int64
	patternsRestoredPeerEntriesTotal  atomic.Int64
	patternsDeduplicatedMemTotal      atomic.Int64
	patternsDeduplicatedDiskTotal     atomic.Int64
	patternsDeduplicatedPeerTotal     atomic.Int64
	patternsInMemory                  atomic.Int64
	patternsCacheKeys                 atomic.Int64
	patternsInMemoryBytes             atomic.Int64
	patternsLastResponsePatterns      atomic.Int64
	patternsLastResponseBytes         atomic.Int64
	patternsPersistedDiskEntries      atomic.Int64
	patternsPersistedDiskPatterns     atomic.Int64
	patternsPersistedDiskBytes        atomic.Int64
	patternsPersistWritesTotal        atomic.Int64
	patternsPersistWriteBytesTotal    atomic.Int64
	backendReadBytes                  [4]atomic.Int64
	backendAge                        backendAge
	queryBaseline                     atomic.Bool
	queryReads                        queryReadCounters
	patternsRestoredDiskBytesTotal    atomic.Int64
	patternsRestoredPeerBytesTotal    atomic.Int64
	patternsSourceLinesRequestedTotal atomic.Int64
	patternsSourceLinesScannedTotal   atomic.Int64
	patternsSourceLinesObservedTotal  atomic.Int64
	patternsWindowsAttemptedTotal     atomic.Int64
	patternsWindowsAcceptedTotal      atomic.Int64
	patternsWindowsCappedTotal        atomic.Int64
	patternsSecondPassWindowsTotal    atomic.Int64
	patternsMinedPreMergeTotal        atomic.Int64
	patternsMinedPostMergeTotal       atomic.Int64
	patternsSnapshotHitsTotal         atomic.Int64
	patternsSnapshotMissesTotal       atomic.Int64
	patternsSnapshotReusedTotal       atomic.Int64
	patternsLowCoverageResponsesTotal atomic.Int64

	// Tuple emission mode stats
	tupleModes map[string]*atomic.Int64 // "mode" -> count

	// Query-range windowing stats
	windowCacheHits               atomic.Int64
	windowCacheMisses             atomic.Int64
	windowFetch                   *histogram
	windowMerge                   *histogram
	windowCount                   *histogram
	windowPrefilterAttempts       atomic.Int64
	windowPrefilterErrors         atomic.Int64
	windowPrefilterKept           atomic.Int64
	windowPrefilterSkipped        atomic.Int64
	windowSpanReads               atomic.Int64
	windowSpanComplete            atomic.Int64
	windowSpanUnproven            atomic.Int64
	windowPrefilterHitRatioPpm    atomic.Int64
	windowRetries                 atomic.Int64
	windowDegradedBatches         atomic.Int64
	windowPartialResponses        atomic.Int64
	windowPrefilterDuration       *histogram
	durationBuckets               []float64    // bounds of every duration histogram, in seconds
	renderSize                    atomic.Int64 // bytes to reserve for the next /metrics answer
	windowAdaptiveParallelCurrent atomic.Int64
	windowAdaptiveLatencyEWMAms   atomic.Int64
	windowAdaptiveErrorEWMAppm    atomic.Int64

	// Client error tracking
	clientErrors map[string]*atomic.Int64 // "endpoint<sep>route<sep>reason" → count

	// Per-client identity metrics
	clientRequests     map[string]*atomic.Int64 // "client<sep>endpoint<sep>route" → count
	clientDurations    map[string]*histogram    // "client<sep>endpoint<sep>route" → duration histogram
	clientBytes        map[string]*atomic.Int64 // "client" → response bytes
	clientStatuses     map[string]*atomic.Int64 // "client<sep>endpoint<sep>route<sep>status" → count
	clientInflight     map[string]*atomic.Int64 // "client" → in-flight requests
	clientQueryLengths map[string]*histogram    // "client<sep>endpoint<sep>route" → query length histogram

	// loadRequests and loadNanos count the client requests completed and
	// their total time (tails left out): the peer bulk restore's pressure
	// signal (RequestLoad).
	loadRequests, loadNanos atomic.Int64
	loadLatency             cache.LatencyHist

	// Server-side request and connection visibility.
	activeRequests         atomic.Int64
	connectionStates       map[string]*atomic.Int64 // "state" -> current connections
	connectionTransitions  map[string]*atomic.Int64 // "state" -> transition count
	connectionRotations    map[string]*atomic.Int64 // "reason" -> rotation count
	parserMetricEvaluators map[string]*atomic.Int64 // "evaluator" -> parser-dependent range metric evaluations
	// stepAdjusted counts the answers the proxy gave at a raised step, by "endpoint|mode|reason"; stepFactor is the
	// histogram of effective step / requested step per endpoint (RecordStepAdjusted).
	stepAdjusted              map[string]*atomic.Int64
	stepFactor                map[string]*histogram
	slowRequests              map[string]*atomic.Int64 // "system<sep>route" -> requests at or over the slow threshold
	connectionLastStateByConn sync.Map                 // net.Conn -> state label

	// Caller authentication (-server.auth-users-file): exported only once
	// EnableAuthMetrics is called, so /metrics is unchanged with it off.
	authEnabled        atomic.Bool
	authFailures       [len(AuthFailureReasons)]atomic.Int64
	authReloadFailures atomic.Int64

	// Circuit breaker state function (injected)
	cbStateFunc func() string

	// System-level metrics (/proc)
	system *SystemMetrics

	// Startup time
	startTime time.Time

	maxTenantLabels                  int
	maxClientLabels                  int
	exportSensitiveLabels            bool
	knownTenants                     map[string]struct{}
	knownClients                     map[string]struct{}
	cacheStatsProvider               func() cache.StatsSnapshot
	cacheLayerStatsProvider          func() []CacheComponentStats
	cacheLayerCoalescerStatsProvider func() [cache.LayerCount]CoalescerStats
	cacheSignalStatsProvider         func() []CacheComponentSignals
	cacheTTLProvider                 func() []CacheTTL
	cacheSizingStatsProvider         func() []cache.SizingSnapshot
}

// CoalescerStats is a process-wide snapshot of duplicate backend work avoided.
type CoalescerStats struct {
	Total     int64
	Saved     int64
	WaitCount int64
	WaitNanos int64
}

type histogram struct {
	mu      sync.RWMutex
	sum     float64
	count   int64
	buckets []float64
	// counts holds each observation once, at the first bucket whose bound holds it; snapshot adds them up
	// into the cumulative counts of the exposition.
	counts []int64
}

// defaultBuckets bound the histograms that count something other than seconds (query length, windows per
// request). Duration histograms take the instance's duration buckets (newDurationHistogram).
var defaultBuckets = []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}
var countBuckets = []float64{1, 2, 4, 8, 16, 32, 64, 128}

const (
	defaultMaxTenantLabels = 256
	defaultMaxClientLabels = 256
	overflowMetricLabel    = "__overflow__"
	metricKeySep           = "\x1f"
	lokiSystemLabel        = "loki"
	vlSystemLabel          = "vl"
	downstreamDirection    = "downstream"
	upstreamDirection      = "upstream"
)

type routeSeed struct {
	endpoint string
	route    string
}

type requestSeed struct {
	histKey    string
	statusKeys map[int]string
}

var (
	defaultMetricSeedRoutes = []routeSeed{
		{endpoint: "query_range", route: "/loki/api/v1/query_range"},
		{endpoint: "query", route: "/loki/api/v1/query"},
		{endpoint: "series", route: "/loki/api/v1/series"},
		{endpoint: "labels", route: "/loki/api/v1/labels"},
		{endpoint: "label_values", route: "/loki/api/v1/label/{name}/values"},
		{endpoint: "detected_fields", route: "/loki/api/v1/detected_fields"},
		{endpoint: "detected_field_values", route: "/loki/api/v1/detected_field/{name}/values"},
		{endpoint: "index_stats", route: "/loki/api/v1/index/stats"},
		{endpoint: "volume", route: "/loki/api/v1/index/volume"},
		{endpoint: "volume_range", route: "/loki/api/v1/index/volume_range"},
		{endpoint: "patterns", route: "/loki/api/v1/patterns"},
		{endpoint: "tail", route: "/loki/api/v1/tail"},
		{endpoint: "format_query", route: "/loki/api/v1/format_query"},
		{endpoint: "detected_labels", route: "/loki/api/v1/detected_labels"},
		{endpoint: "drilldown_limits", route: "/loki/api/v1/drilldown-limits"},
		{endpoint: "delete", route: "/loki/api/v1/delete"},
		{endpoint: "rules", route: "/loki/api/v1/rules"},
		{endpoint: "rules_nested", route: "/loki/api/v1/rules/{namespace}"},
		{endpoint: "rules_prom", route: "/api/prom/rules"},
		{endpoint: "rules_prom_nested", route: "/api/prom/rules/{namespace}"},
		{endpoint: "rules_prometheus", route: "/prometheus/api/v1/rules"},
		{endpoint: "alerts", route: "/loki/api/v1/alerts"},
		{endpoint: "alerts_prom", route: "/api/prom/alerts"},
		{endpoint: "alerts_prometheus", route: "/prometheus/api/v1/alerts"},
	}
	defaultMetricSeedStatuses  = []int{200, 400, 404, 429, 500, 502, 503}
	defaultClientErrorReasons  = []string{"bad_request", "rate_limited", "not_found", "body_too_large", "timeout", "canceled"}
	defaultTupleModes          = []string{"default_2tuple", "categorize_labels_3tuple"}
	defaultConnGaugeStates     = []string{"new", "active", "idle"}
	defaultConnEventStates     = []string{"new", "active", "idle", "hijacked", "closed"}
	defaultConnRotationReasons = []string{"age", "request_limit", "overload"}
	defaultRouteByEndpoint     = map[string]string{
		"query_range":           "/loki/api/v1/query_range",
		"query":                 "/loki/api/v1/query",
		"series":                "/loki/api/v1/series",
		"labels":                "/loki/api/v1/labels",
		"label_values":          "/loki/api/v1/label/{name}/values",
		"detected_fields":       "/loki/api/v1/detected_fields",
		"detected_field_values": "/loki/api/v1/detected_field/{name}/values",
		"index_stats":           "/loki/api/v1/index/stats",
		"volume":                "/loki/api/v1/index/volume",
		"volume_range":          "/loki/api/v1/index/volume_range",
		"patterns":              "/loki/api/v1/patterns",
		"tail":                  "/loki/api/v1/tail",
		"format_query":          "/loki/api/v1/format_query",
		"detected_labels":       "/loki/api/v1/detected_labels",
		"drilldown_limits":      "/loki/api/v1/drilldown-limits",
		"delete":                "/loki/api/v1/delete",
		"rules":                 "/loki/api/v1/rules",
		"rules_nested":          "/loki/api/v1/rules/{namespace}",
		"rules_prom":            "/api/prom/rules",
		"rules_prom_nested":     "/api/prom/rules/{namespace}",
		"rules_prometheus":      "/prometheus/api/v1/rules",
		"alerts":                "/loki/api/v1/alerts",
		"alerts_prom":           "/api/prom/alerts",
		"alerts_prometheus":     "/prometheus/api/v1/alerts",
	}
	defaultRequestSeeds = func() map[string]requestSeed {
		seeds := make(map[string]requestSeed, len(defaultMetricSeedRoutes))
		for _, seed := range defaultMetricSeedRoutes {
			histKey := joinMetricKey(lokiSystemLabel, downstreamDirection, seed.endpoint, seed.route)
			statusKeys := make(map[int]string, len(defaultMetricSeedStatuses))
			for _, status := range defaultMetricSeedStatuses {
				statusKeys[status] = joinMetricKey(
					lokiSystemLabel,
					downstreamDirection,
					seed.endpoint,
					seed.route,
					strconv.Itoa(status),
				)
			}
			seeds[seed.endpoint] = requestSeed{
				histKey:    histKey,
				statusKeys: statusKeys,
			}
		}
		return seeds
	}()
)

func joinMetricKey(parts ...string) string {
	return strings.Join(parts, metricKeySep)
}

func splitMetricKey(key string, want int) []string {
	parts := strings.Split(key, metricKeySep)
	if len(parts) != want {
		return nil
	}
	return parts
}

func normalizeMetricRoute(route, endpoint string) string {
	route = strings.TrimSpace(route)
	if route != "" {
		return route
	}
	if mapped, ok := defaultRouteByEndpoint[endpoint]; ok {
		return mapped
	}
	if endpoint == "" {
		return "/unknown"
	}
	return endpoint
}

func normalizeMetricSystem(system string) string {
	switch strings.ToLower(strings.TrimSpace(system)) {
	case lokiSystemLabel:
		return lokiSystemLabel
	case vlSystemLabel:
		return vlSystemLabel
	default:
		return lokiSystemLabel
	}
}

func newHistogram() *histogram {
	return newHistogramWithBuckets(defaultBuckets)
}

func newHistogramWithBuckets(buckets []float64) *histogram {
	return &histogram{
		buckets: append([]float64(nil), buckets...),
		counts:  make([]int64, len(buckets)),
	}
}

func (m *Metrics) newDurationHistogram() *histogram {
	return newHistogramWithBuckets(m.durationBuckets)
}

func newCountHistogram() *histogram {
	return newHistogramWithBuckets(countBuckets)
}

// histogramSnapshot is a copy of a histogram with cumulative counts: counts[i] observations at or below
// buckets[i].
type histogramSnapshot struct {
	sum     float64
	count   int64
	buckets []float64
	counts  []int64
}

func (s histogramSnapshot) loadSum() float64 { return s.sum }
func (s histogramSnapshot) loadCount() int64 { return s.count }

func (h *histogram) snapshot() histogramSnapshot {
	h.mu.RLock()
	s := histogramSnapshot{
		sum:     h.sum,
		count:   h.count,
		buckets: h.buckets,
		counts:  append([]int64(nil), h.counts...),
	}
	h.mu.RUnlock()
	for i := 1; i < len(s.counts); i++ {
		s.counts[i] += s.counts[i-1]
	}
	return s
}

func (h *histogram) loadSum() float64 { return h.sum }
func (h *histogram) loadCount() int64 { return h.count }

func (h *histogram) observe(v float64) {
	h.mu.Lock()
	h.sum += v
	h.count++
	// The bounds ascend: search for the first one that holds v. A NaN fits none.
	first, end := 0, len(h.buckets)
	for first < end {
		if mid := int(uint(first+end) >> 1); v <= h.buckets[mid] {
			end = mid
		} else {
			first = mid + 1
		}
	}
	if first < len(h.counts) {
		h.counts[first]++
	}
	h.mu.Unlock()
}

func NewMetrics() *Metrics {
	return NewMetricsWithOptions(defaultMaxTenantLabels, defaultMaxClientLabels, true)
}

func NewMetricsWithLimits(maxTenantLabels, maxClientLabels int) *Metrics {
	return NewMetricsWithOptions(maxTenantLabels, maxClientLabels, true)
}

func NewMetricsWithOptions(maxTenantLabels, maxClientLabels int, exportSensitiveLabels bool) *Metrics {
	return NewMetricsWithDurationBuckets(maxTenantLabels, maxClientLabels, exportSensitiveLabels, nil)
}

// NewMetricsWithDurationBuckets is NewMetricsWithOptions with the bounds, in seconds, of the duration
// histograms (-metrics.duration-buckets, as ParseDurationBuckets returns them); none means the defaults.
func NewMetricsWithDurationBuckets(maxTenantLabels, maxClientLabels int, exportSensitiveLabels bool, durationBuckets []float64) *Metrics {
	if len(durationBuckets) == 0 {
		durationBuckets = defaultDurationBuckets
	}
	durationBuckets = append([]float64(nil), durationBuckets...)
	if maxTenantLabels <= 0 {
		maxTenantLabels = defaultMaxTenantLabels
	}
	if maxClientLabels <= 0 {
		maxClientLabels = defaultMaxClientLabels
	}
	m := &Metrics{
		requestsTotal:              make(map[string]*atomic.Int64),
		requestDurations:           make(map[string]*histogram),
		tenantRequests:             make(map[string]*atomic.Int64),
		tenantDurations:            make(map[string]*histogram),
		tenantVLCost:               make(map[string]*tenantVLCost),
		clientErrors:               make(map[string]*atomic.Int64),
		endpointCacheHits:          make(map[string]*atomic.Int64),
		endpointCacheMisses:        make(map[string]*atomic.Int64),
		endpointCacheShared:        make(map[string]*atomic.Int64),
		backendDurations:           make(map[string]*histogram),
		upstreamCallsPerRequest:    make(map[string]*histogram),
		internalOperationTotal:     make(map[string]*atomic.Int64),
		internalOperationDurations: make(map[string]*histogram),
		loweringShadowTotal:        make(map[string]*atomic.Int64),
		planDefectsTotal:           make(map[string]*atomic.Int64),
		upstreamFailureOrigins:     make(map[string]*atomic.Int64),
		requestOutcomes:            make(map[outcomeKey]*atomic.Int64),
		limitHitsTotal:             make(map[string]*atomic.Int64),
		flow:                       newFlowMetrics(durationBuckets),
		savings:                    newSavingsMetrics(durationBuckets),
		durationBuckets:            durationBuckets,
		tupleModes:                 make(map[string]*atomic.Int64),
		clientRequests:             make(map[string]*atomic.Int64),
		clientDurations:            make(map[string]*histogram),
		clientBytes:                make(map[string]*atomic.Int64),
		clientStatuses:             make(map[string]*atomic.Int64),
		clientInflight:             make(map[string]*atomic.Int64),
		clientQueryLengths:         make(map[string]*histogram),
		connectionStates:           make(map[string]*atomic.Int64),
		connectionTransitions:      make(map[string]*atomic.Int64),
		connectionRotations:        make(map[string]*atomic.Int64),
		parserMetricEvaluators:     make(map[string]*atomic.Int64),
		stepAdjusted:               make(map[string]*atomic.Int64),
		stepFactor:                 make(map[string]*histogram),
		slowRequests:               make(map[string]*atomic.Int64),
		windowFetch:                newHistogramWithBuckets(durationBuckets),
		windowMerge:                newHistogramWithBuckets(durationBuckets),
		windowCount:                newHistogram(),
		windowPrefilterDuration:    newHistogramWithBuckets(durationBuckets),
		system:                     NewSystemMetrics(),
		startTime:                  time.Now(),
		maxTenantLabels:            maxTenantLabels,
		maxClientLabels:            maxClientLabels,
		exportSensitiveLabels:      exportSensitiveLabels,
		knownTenants:               make(map[string]struct{}),
		knownClients:               make(map[string]struct{}),
	}
	m.preRegisterZeroSeries()
	return m
}

// SetCacheStatsProvider attaches an optional cache stats snapshot source so
// Prometheus and OTLP export can expose tiered cache visibility from the same
// source of truth.
func (m *Metrics) SetCacheStatsProvider(fn func() cache.StatsSnapshot) {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.cacheStatsProvider = fn
	m.mu.Unlock()
}

// SetCoalescerStatsProvider attaches the live request-coalescer counters.
func (m *Metrics) SetCoalescerStatsProvider(fn func() CoalescerStats) {
	if m == nil {
		return
	}
	m.coalescedProviderMu.Lock()
	m.coalescedStatsProvider = fn
	m.coalescedProviderMu.Unlock()
}

func (m *Metrics) coalescerStats() CoalescerStats {
	if m == nil {
		return CoalescerStats{}
	}
	m.coalescedProviderMu.RLock()
	fn := m.coalescedStatsProvider
	m.coalescedProviderMu.RUnlock()
	if fn != nil {
		return fn()
	}
	return CoalescerStats{Total: m.coalescedTotal.Load(), Saved: m.coalescedSaved.Load()}
}

func (m *Metrics) cacheStatsSnapshot() (cache.StatsSnapshot, bool) {
	if m == nil {
		return cache.StatsSnapshot{}, false
	}
	m.mu.RLock()
	fn := m.cacheStatsProvider
	m.mu.RUnlock()
	if fn == nil {
		return cache.StatsSnapshot{}, false
	}
	return fn(), true
}

func (m *Metrics) preRegisterZeroSeries() {
	for _, seed := range defaultMetricSeedRoutes {
		requestRouteKey := joinMetricKey(lokiSystemLabel, downstreamDirection, seed.endpoint, seed.route)
		if _, ok := m.requestDurations[requestRouteKey]; !ok {
			m.requestDurations[requestRouteKey] = m.newDurationHistogram()
		}
		routeKey := joinMetricKey(seed.endpoint, seed.route)
		if _, ok := m.backendDurations[routeKey]; !ok {
			m.backendDurations[routeKey] = m.newDurationHistogram()
		}
		if _, ok := m.upstreamCallsPerRequest[routeKey]; !ok {
			m.upstreamCallsPerRequest[routeKey] = newCountHistogram()
		}
		if _, ok := m.endpointCacheHits[routeKey]; !ok {
			m.endpointCacheHits[routeKey] = &atomic.Int64{}
		}
		if _, ok := m.endpointCacheMisses[routeKey]; !ok {
			m.endpointCacheMisses[routeKey] = &atomic.Int64{}
		}
		for _, status := range defaultMetricSeedStatuses {
			key := joinMetricKey(lokiSystemLabel, downstreamDirection, seed.endpoint, seed.route, strconv.Itoa(status))
			if _, ok := m.requestsTotal[key]; !ok {
				m.requestsTotal[key] = &atomic.Int64{}
			}
		}
		for _, reason := range defaultClientErrorReasons {
			key := joinMetricKey(seed.endpoint, seed.route, reason)
			if _, ok := m.clientErrors[key]; !ok {
				m.clientErrors[key] = &atomic.Int64{}
			}
		}
		if m.exportSensitiveLabels {
			for _, status := range defaultMetricSeedStatuses {
				tk := joinMetricKey("__none__", seed.endpoint, seed.route, strconv.Itoa(status))
				if _, ok := m.tenantRequests[tk]; !ok {
					m.tenantRequests[tk] = &atomic.Int64{}
				}
				ck := joinMetricKey("__none__", seed.endpoint, seed.route, strconv.Itoa(status))
				if _, ok := m.clientStatuses[ck]; !ok {
					m.clientStatuses[ck] = &atomic.Int64{}
				}
			}
			tdk := joinMetricKey("__none__", seed.endpoint, seed.route)
			if _, ok := m.tenantDurations[tdk]; !ok {
				m.tenantDurations[tdk] = m.newDurationHistogram()
			}
			cdk := joinMetricKey("__none__", seed.endpoint, seed.route)
			if _, ok := m.clientRequests[cdk]; !ok {
				m.clientRequests[cdk] = &atomic.Int64{}
			}
			if _, ok := m.clientDurations[cdk]; !ok {
				m.clientDurations[cdk] = m.newDurationHistogram()
			}
			if _, ok := m.clientQueryLengths[cdk]; !ok {
				m.clientQueryLengths[cdk] = newHistogram()
			}
		}
	}
	if m.exportSensitiveLabels {
		if _, ok := m.clientBytes["__none__"]; !ok {
			m.clientBytes["__none__"] = &atomic.Int64{}
		}
		if _, ok := m.clientInflight["__none__"]; !ok {
			m.clientInflight["__none__"] = &atomic.Int64{}
		}
	}
	for _, mode := range defaultTupleModes {
		if _, ok := m.tupleModes[mode]; !ok {
			m.tupleModes[mode] = &atomic.Int64{}
		}
	}
	for _, state := range defaultConnGaugeStates {
		if _, ok := m.connectionStates[state]; !ok {
			m.connectionStates[state] = &atomic.Int64{}
		}
	}
	for _, state := range defaultConnEventStates {
		if _, ok := m.connectionTransitions[state]; !ok {
			m.connectionTransitions[state] = &atomic.Int64{}
		}
	}
	for _, reason := range defaultConnRotationReasons {
		if _, ok := m.connectionRotations[reason]; !ok {
			m.connectionRotations[reason] = &atomic.Int64{}
		}
	}
}

func writeCacheTierMetrics(sb *strings.Builder, stats cache.StatsSnapshot) {
	sb.WriteString("# HELP loki_vl_proxy_cache_tier_requests_total Cache tier lookup attempts by tier. tier=l0 is the hot-key index sidecar (not a lookup tier — counts every cache request that touched it).\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_tier_requests_total counter\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_requests_total{tier=%q} %d\n", "l0", stats.L0.Requests)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_requests_total{tier=%q} %d\n", "l1_memory", stats.L1.Requests)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_requests_total{tier=%q} %d\n", "l2_disk", stats.L2.Requests)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_requests_total{tier=%q} %d\n", "l3_peer", stats.L3.Requests)

	sb.WriteString("# HELP loki_vl_proxy_cache_tier_hits_total Cache hits by tier. tier=l0 = cache requests where the key was already in the hot-key index (was hot before this request).\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_tier_hits_total counter\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_hits_total{tier=%q} %d\n", "l0", stats.L0.Hits)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_hits_total{tier=%q} %d\n", "l1_memory", stats.L1.Hits)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_hits_total{tier=%q} %d\n", "l2_disk", stats.L2.Hits)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_hits_total{tier=%q} %d\n", "l3_peer", stats.L3.Hits)

	sb.WriteString("# HELP loki_vl_proxy_cache_tier_misses_total Cache misses by tier. tier=l0 = cache requests for keys not yet in the hot index (first observation of that key).\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_tier_misses_total counter\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_misses_total{tier=%q} %d\n", "l0", stats.L0.Misses)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_misses_total{tier=%q} %d\n", "l1_memory", stats.L1.Misses)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_misses_total{tier=%q} %d\n", "l2_disk", stats.L2.Misses)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_misses_total{tier=%q} %d\n", "l3_peer", stats.L3.Misses)

	sb.WriteString("# HELP loki_vl_proxy_cache_tier_evictions_total Cache entries evicted or rejected by tier capacity/expiry policies.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_tier_evictions_total counter\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_evictions_total{tier=%q} %d\n", "l1_memory", stats.L1.Evictions)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_evictions_total{tier=%q} %d\n", "l2_disk", stats.L2.Evictions)

	sb.WriteString("# HELP loki_vl_proxy_cache_tier_stale_hits_total Stale responses served from local cache tiers.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_tier_stale_hits_total counter\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_stale_hits_total{tier=%q} %d\n", "l1_memory", stats.L1.StaleHits)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_stale_hits_total{tier=%q} %d\n", "l2_disk", stats.L2.StaleHits)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_tier_stale_hits_total{tier=%q} %d\n", "l3_peer", stats.L3.StaleHits)

	sb.WriteString("# HELP loki_vl_proxy_cache_backend_fallthrough_total Cache lookups that missed every tier and fell through to backend.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_backend_fallthrough_total counter\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_backend_fallthrough_total %d\n", stats.BackendFallthrough)

	sb.WriteString("# HELP loki_vl_proxy_cache_objects Current object count by cache tier. tier=l0 = current bounded population of the hot-key index.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_objects gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_objects{tier=%q} %d\n", "l0", stats.HotEntries)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_objects{tier=%q} %d\n", "l1_memory", stats.Entries)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_objects{tier=%q} %d\n", "l2_disk", stats.DiskEntries)

	sb.WriteString("# HELP loki_vl_proxy_cache_bytes Current stored bytes by cache tier.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_bytes gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_bytes{tier=%q} %d\n", "l1_memory", stats.Bytes)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_bytes{tier=%q} %d\n", "l2_disk", stats.DiskBytes)
	writeCacheRestartMetrics(sb, stats.Handover)
}

func boolGauge(v bool) int {
	if v {
		return 1
	}
	return 0
}

// writeCacheRestartMetrics writes the response cache's restart hand-over
// state: what the previous graceful shutdown left (read from its manifest at
// start, since a stopping process is not scraped), what the start-up warm-up
// restored, and the memory tier's lookups and hits in the first minutes.
func writeCacheRestartMetrics(sb *strings.Builder, h cache.HandoverStats) {
	sb.WriteString("# HELP loki_vl_proxy_cache_restart_previous_flush_records Records the previous graceful shutdown left in the restart hand-over, by kind: ranked = disk records with their memory recency, disk_write = disk records it wrote because the disk lacked them, memory = memory-only answers.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_restart_previous_flush_records gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_previous_flush_records{kind=%q} %d\n", "ranked", h.PreviousFlushRanked)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_previous_flush_records{kind=%q} %d\n", "disk_write", h.PreviousFlushDiskWrites)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_previous_flush_records{kind=%q} %d\n", "memory", h.PreviousFlushMemoryEntries)
	sb.WriteString("# HELP loki_vl_proxy_cache_restart_previous_flush_memory_bytes Memory-only answer bytes the previous graceful shutdown left in the restart hand-over.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_restart_previous_flush_memory_bytes gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_previous_flush_memory_bytes %d\n", h.PreviousFlushMemoryBytes)
	sb.WriteString("# HELP loki_vl_proxy_cache_restart_previous_flush_duration_seconds How long the previous graceful shutdown's hand-over flush took.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_restart_previous_flush_duration_seconds gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_previous_flush_duration_seconds %g\n", h.PreviousFlushDuration.Seconds())
	sb.WriteString("# HELP loki_vl_proxy_cache_restart_previous_flush_complete 1 when this process started from a valid hand-over whose flush finished within -cache-shutdown-flush-timeout, else 0.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_restart_previous_flush_complete gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_previous_flush_complete %d\n", boolGauge(h.PreviousFlushFound && h.PreviousFlushComplete))
	sb.WriteString("# HELP loki_vl_proxy_cache_restart_warm_entries Entries the start-up warm-up restored into the memory cache, by kind (disk, memory), and ranked entries it skipped (skipped).\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_restart_warm_entries gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_warm_entries{kind=%q} %d\n", "disk", h.WarmDiskEntries)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_warm_entries{kind=%q} %d\n", "memory", h.WarmMemoryEntries)
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_warm_entries{kind=%q} %d\n", "skipped", h.WarmSkipped)
	sb.WriteString("# HELP loki_vl_proxy_cache_restart_warm_bytes Bytes the start-up warm-up restored into the memory cache.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_restart_warm_bytes gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_warm_bytes %d\n", h.WarmBytes)
	sb.WriteString("# HELP loki_vl_proxy_cache_restart_warm_duration_seconds How long the start-up warm-up took.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_restart_warm_duration_seconds gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_warm_duration_seconds %g\n", h.WarmDuration.Seconds())
	sb.WriteString("# HELP loki_vl_proxy_cache_restart_warm_done 1 once the start-up warm-up finished (or found no hand-over), else 0.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_restart_warm_done gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_restart_warm_done %d\n", boolGauge(h.WarmDone))
	writeCacheRestoreProgress(sb, h)
	if !h.StartupTracked {
		return
	}
	sb.WriteString("# HELP loki_vl_proxy_cache_startup_l1_requests Memory cache lookups in the first 10 minutes after start (frozen after them); with loki_vl_proxy_cache_startup_l1_hits, the start-up hit ratio.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_startup_l1_requests gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_startup_l1_requests %d\n", h.StartupL1Requests)
	sb.WriteString("# HELP loki_vl_proxy_cache_startup_l1_hits Memory cache hits in the first 10 minutes after start (frozen after them).\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_startup_l1_hits gauge\n")
	fmt.Fprintf(sb, "loki_vl_proxy_cache_startup_l1_hits %d\n", h.StartupL1Hits)
	writeSinceStartRatios(sb, h)
}

// restoreMetric is one gauge of the warm-up's plan and progress; both
// exporters write the same list.
type restoreMetric struct {
	name, help, unit string
	value            float64
}

// restoreSources are the restores the metrics show, each under its source
// label: the disk warm-up always, the peer bulk restore once one ran.
func restoreSources(h cache.HandoverStats) []cache.RestoreProgress {
	disk, peer := h.Restore, h.PeerRestore
	disk.Source, peer.Source = cache.RestoreSource(restoreSourceOfDisk), cache.RestoreSource(restoreSourceOfPeer)
	if peer.Outcome == "" {
		return []cache.RestoreProgress{disk}
	}
	return []cache.RestoreProgress{disk, peer}
}

// restoreMetrics lists a restore's plan and progress and, for the disk
// warm-up, the disk index rebuild, as gauges updated after every batch.
func restoreMetrics(h cache.HandoverStats, p cache.RestoreProgress) []restoreMetric {
	remaining, _ := p.Remaining()
	out := make([]restoreMetric, 0, 14)
	out = append(out, []restoreMetric{
		{"loki_vl_proxy_cache_restart_warm_planned_entries", "Entries the restart warm-up found to restore.", "", float64(p.PlannedEntries)},
		{"loki_vl_proxy_cache_restart_warm_planned_bytes", "Bytes of the entries the restart warm-up found to restore: encoded disk bytes, and the decoded size of memory-only answers.", "By", float64(p.PlannedBytes)},
		{"loki_vl_proxy_cache_restart_warm_budget_bytes", "Most decoded bytes this warm-up may restore (-cache-startup-warm-bytes, at most half of -cache-max-bytes).", "By", float64(p.BudgetBytes)},
		{"loki_vl_proxy_cache_restart_warm_processed_entries", "Planned entries restored or skipped so far.", "", float64(p.ProcessedEntries)},
		{"loki_vl_proxy_cache_restart_warm_processed_bytes", "Stored bytes of the planned entries restored or skipped so far.", "By", float64(p.ProcessedBytes)},
		{"loki_vl_proxy_cache_restart_warm_restored_entries", "Planned entries restored into the memory cache so far; skipped entries are not in it.", "", float64(p.RestoredEntries)},
		{"loki_vl_proxy_cache_restart_warm_restored_bytes", "Bytes (key and decoded value) of the entries restored into the memory cache so far.", "By", float64(p.RestoredBytes)},
		{"loki_vl_proxy_cache_restart_warm_throughput_bytes_per_second", "Decoded bytes restored per second: so far while the warm-up runs, over the whole warm-up after it.", "By/s", p.BytesPerSecond()},
		{"loki_vl_proxy_cache_restart_warm_remaining_seconds", "Estimated seconds the running warm-up still needs, from its rate so far; 0 when none runs or nothing is measured yet.", "s", remaining.Seconds()},
		{"loki_vl_proxy_cache_restart_warm_timeout_seconds", "Time the warm-up was given (-cache-startup-warm-timeout).", "s", p.Timeout.Seconds()},
	}...)
	if p.Source != cache.RestoreSourceDisk {
		return out
	}
	return append(out,
		restoreMetric{"loki_vl_proxy_cache_restart_index_rebuild_duration_seconds", "How long the disk cache's index rebuild took at start, before the proxy listened.", "s", h.IndexRebuildDuration.Seconds()},
		restoreMetric{"loki_vl_proxy_cache_restart_index_rebuild_entries", "Records the disk cache's index held after the start-up rebuild.", "", float64(h.IndexRebuildEntries)},
	)
}

const (
	restoreSkippedName  = "loki_vl_proxy_cache_restart_warm_skipped_entries"
	restoreSkippedHelp  = "Planned entries the restart warm-up did not restore, by reason."
	restoreOutcomeName  = "loki_vl_proxy_cache_restart_warm_outcome"
	restoreOutcomeHelp  = "1 for the restart warm-up's state: running, or why it ended (done, deadline, purged, clock_behind_flush, none)."
	restoreSourceOfDisk = string(cache.RestoreSourceDisk)
	restoreSourceOfPeer = string(cache.RestoreSourcePeer)
)

func writeCacheRestoreProgress(sb *strings.Builder, h cache.HandoverStats) {
	sources := restoreSources(h)
	var per [2][]restoreMetric
	for s, p := range sources {
		per[s] = restoreMetrics(h, p)
	}
	// One HELP/TYPE per metric name, then its series of every source.
	for i, m := range per[0] {
		for _, part := range [...]string{"# HELP ", m.name, " ", m.help, "\n# TYPE ", m.name, " gauge\n"} {
			sb.WriteString(part)
		}
		for s, p := range sources {
			if i < len(per[s]) {
				fmt.Fprintf(sb, "%s{source=%q} %g\n", m.name, string(p.Source), per[s][i].value)
			}
		}
	}
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s gauge\n", restoreSkippedName, restoreSkippedHelp, restoreSkippedName)
	for _, p := range sources {
		for _, reason := range cache.RestoreSkipReasons() {
			fmt.Fprintf(sb, "%s{source=%q,reason=%q} %d\n", restoreSkippedName, string(p.Source), reason.String(), p.Skipped[reason])
		}
	}
	fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s gauge\n", restoreOutcomeName, restoreOutcomeHelp, restoreOutcomeName)
	for _, p := range sources {
		for _, outcome := range cache.RestoreOutcomes() {
			fmt.Fprintf(sb, "%s{source=%q,outcome=%q} %d\n", restoreOutcomeName, string(p.Source), outcome, boolGauge(p.Outcome == outcome))
		}
	}
}

// SetCircuitBreakerFunc sets the function to query CB state for metrics export.
func (m *Metrics) SetCircuitBreakerFunc(fn func() string) {
	m.cbStateFunc = fn
}

func (m *Metrics) ExportSensitiveLabels() bool {
	return m != nil && m.exportSensitiveLabels
}

func (m *Metrics) RecordRequest(endpoint string, statusCode int, duration time.Duration) {
	if m.recordSeededRequest(endpoint, statusCode, duration) {
		return
	}
	m.RecordRequestWithRoute(endpoint, "", statusCode, duration)
}

func (m *Metrics) RecordRequestWithRoute(endpoint, route string, statusCode int, duration time.Duration) {
	if route == "" && m.recordSeededRequest(endpoint, statusCode, duration) {
		return
	}
	m.recordRequestWithLabels(lokiSystemLabel, downstreamDirection, endpoint, route, statusCode, duration)
}

func (m *Metrics) RecordUpstreamRequest(system, endpoint, route string, statusCode int, duration time.Duration) {
	m.recordRequestWithLabels(system, upstreamDirection, endpoint, route, statusCode, duration)
}

func (m *Metrics) recordRequestWithLabels(system, direction, endpoint, route string, statusCode int, duration time.Duration) {
	system = normalizeMetricSystem(system)
	route = normalizeMetricRoute(route, endpoint)
	key := joinMetricKey(system, direction, endpoint, route, strconv.Itoa(statusCode))
	m.mu.RLock()
	counter, ok := m.requestsTotal[key]
	histKey := joinMetricKey(system, direction, endpoint, route)
	hist, hok := m.requestDurations[histKey]
	m.mu.RUnlock()

	if !ok {
		m.mu.Lock()
		counter, ok = m.requestsTotal[key]
		if !ok {
			counter = &atomic.Int64{}
			m.requestsTotal[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
	if direction == downstreamDirection {
		m.countLoad(endpoint, duration)
	}

	if !hok {
		m.mu.Lock()
		hist, hok = m.requestDurations[histKey]
		if !hok {
			hist = m.newDurationHistogram()
			m.requestDurations[histKey] = hist
		}
		m.mu.Unlock()
	}
	hist.observe(duration.Seconds())
}

func (m *Metrics) recordSeededRequest(endpoint string, statusCode int, duration time.Duration) bool {
	seed, ok := defaultRequestSeeds[endpoint]
	if !ok {
		return false
	}
	counterKey, ok := seed.statusKeys[statusCode]
	if !ok {
		return false
	}

	m.mu.RLock()
	counter := m.requestsTotal[counterKey]
	hist := m.requestDurations[seed.histKey]
	m.mu.RUnlock()
	if counter == nil || hist == nil {
		return false
	}

	counter.Add(1)
	hist.observe(duration.Seconds())
	m.countLoad(endpoint, duration)
	return true
}

func (m *Metrics) countLoad(endpoint string, duration time.Duration) {
	if endpoint != "tail" {
		m.loadRequests.Add(1)
		m.loadNanos.Add(int64(duration))
		m.loadLatency.Observe(duration)
	}
}

// RequestLoad returns the client requests completed so far, their total time
// and their latency histogram.
func (m *Metrics) RequestLoad() cache.BulkLoad {
	if m == nil {
		return cache.BulkLoad{}
	}
	return cache.BulkLoad{Requests: m.loadRequests.Load(), Nanos: m.loadNanos.Load(), Buckets: m.loadLatency.Snapshot()}
}

// RecordTenantRequest records a request for a specific tenant (X-Scope-OrgID).
// Empty tenant is recorded as "__none__".
func (m *Metrics) RecordTenantRequest(tenant, endpoint string, statusCode int, duration time.Duration) {
	m.RecordTenantRequestWithRoute(tenant, endpoint, "", statusCode, duration)
}

func (m *Metrics) RecordTenantRequestWithRoute(tenant, endpoint, route string, statusCode int, duration time.Duration) {
	if !m.exportSensitiveLabels {
		return
	}
	tenant = m.canonicalTenantLabel(tenant)
	route = normalizeMetricRoute(route, endpoint)
	key := joinMetricKey(tenant, endpoint, route, strconv.Itoa(statusCode))
	m.mu.RLock()
	counter, ok := m.tenantRequests[key]
	m.mu.RUnlock()

	if !ok {
		m.mu.Lock()
		counter, ok = m.tenantRequests[key]
		if !ok {
			counter = &atomic.Int64{}
			m.tenantRequests[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)

	durKey := joinMetricKey(tenant, endpoint, route)
	m.mu.RLock()
	hist, hok := m.tenantDurations[durKey]
	m.mu.RUnlock()
	if !hok {
		m.mu.Lock()
		hist, hok = m.tenantDurations[durKey]
		if !hok {
			hist = m.newDurationHistogram()
			m.tenantDurations[durKey] = hist
		}
		m.mu.Unlock()
	}
	hist.observe(duration.Seconds())
}

// tenantVLCost is the VictoriaLogs work a tenant's client requests caused.
type tenantVLCost struct {
	calls, nanos, bytes, rows atomic.Int64
}

// RecordTenantVLCost adds the VictoriaLogs calls, time, bytes and log rows one client request of tenant caused,
// for loki_vl_proxy_tenant_vl_*_total. Like the other tenant metrics it is exported only with
// -metrics.export-sensitive-labels and the tenant label is bounded by -metrics.max-tenants. A request served
// without a VictoriaLogs call adds nothing.
func (m *Metrics) RecordTenantVLCost(tenant string, calls int, duration time.Duration, bytes, rows int64) {
	if !m.exportSensitiveLabels || calls <= 0 {
		return
	}
	tenant = m.canonicalTenantLabel(tenant)
	m.mu.RLock()
	cost, ok := m.tenantVLCost[tenant]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		if cost, ok = m.tenantVLCost[tenant]; !ok {
			cost = &tenantVLCost{}
			m.tenantVLCost[tenant] = cost
		}
		m.mu.Unlock()
	}
	cost.calls.Add(int64(calls))
	cost.nanos.Add(max(duration.Nanoseconds(), 0))
	cost.bytes.Add(max(bytes, 0))
	cost.rows.Add(max(rows, 0))
}

// tenantVLCostMetrics are the loki_vl_proxy_tenant_vl_*_total families: name, help and the value of a tenant.
var tenantVLCostMetrics = []struct {
	name, help, unit string
	value            func(*tenantVLCost) float64
}{
	{"loki_vl_proxy_tenant_vl_calls_total", "VictoriaLogs calls made for the tenant's client requests.", "{call}", func(c *tenantVLCost) float64 { return float64(c.calls.Load()) }},
	{"loki_vl_proxy_tenant_vl_duration_seconds_total", "Time of the VictoriaLogs calls made for the tenant's client requests (calls in parallel add up).", "s", func(c *tenantVLCost) float64 { return float64(c.nanos.Load()) / 1e9 }},
	{"loki_vl_proxy_tenant_vl_response_bytes_total", "Bytes VictoriaLogs returned for the tenant's client requests.", "By", func(c *tenantVLCost) float64 { return float64(c.bytes.Load()) }},
	{"loki_vl_proxy_tenant_vl_rows_total", "Log rows read from VictoriaLogs for the tenant's client requests.", "{row}", func(c *tenantVLCost) float64 { return float64(c.rows.Load()) }},
}

// writeTenantVLCost writes the loki_vl_proxy_tenant_vl_*_total families from a snapshot.
func writeTenantVLCost(sb *strings.Builder, costs map[string]*tenantVLCost) {
	tenants := make([]string, 0, len(costs))
	for k := range costs {
		tenants = append(tenants, k)
	}
	sort.Strings(tenants)
	for _, family := range tenantVLCostMetrics {
		fmt.Fprintf(sb, "# HELP %s %s\n# TYPE %s counter\n", family.name, family.help, family.name)
		for _, tenant := range tenants {
			fmt.Fprintf(sb, "%s{tenant=%q} %g\n", family.name, tenant, family.value(costs[tenant]))
		}
	}
}

// RecordClientIdentity records a request for a specific client identity.
// Client is identified by trusted user header > tenant > client IP.
func (m *Metrics) RecordClientIdentity(clientID, endpoint string, duration time.Duration, responseBytes int64) {
	m.RecordClientIdentityWithRoute(clientID, endpoint, "", duration, responseBytes)
}

func (m *Metrics) RecordClientIdentityWithRoute(clientID, endpoint, route string, duration time.Duration, responseBytes int64) {
	if !m.exportSensitiveLabels {
		return
	}
	clientID = m.canonicalClientLabel(clientID)
	route = normalizeMetricRoute(route, endpoint)

	key := joinMetricKey(clientID, endpoint, route)
	m.mu.RLock()
	counter, ok := m.clientRequests[key]
	hist, hok := m.clientDurations[key]
	bytesCounter, bok := m.clientBytes[clientID]
	m.mu.RUnlock()

	if !ok {
		m.mu.Lock()
		counter, ok = m.clientRequests[key]
		if !ok {
			counter = &atomic.Int64{}
			m.clientRequests[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)

	if !hok {
		m.mu.Lock()
		hist, hok = m.clientDurations[key]
		if !hok {
			hist = m.newDurationHistogram()
			m.clientDurations[key] = hist
		}
		m.mu.Unlock()
	}
	hist.observe(duration.Seconds())

	if !bok {
		m.mu.Lock()
		bytesCounter, bok = m.clientBytes[clientID]
		if !bok {
			bytesCounter = &atomic.Int64{}
			m.clientBytes[clientID] = bytesCounter
		}
		m.mu.Unlock()
	}
	bytesCounter.Add(responseBytes)
}

// ResolveClientContext extracts the client identity from an HTTP request and describes its source.
// Priority with trusted proxy headers: Grafana/auth-proxy user headers > X-Scope-OrgID > X-Forwarded-For > remote IP.
// Priority without trusted proxy headers: X-Scope-OrgID > remote IP.
//
// Intentionally does not use datasource/basic-auth credentials as client identity.
// Those credentials authenticate backend access and should not be attributed as the
// end user in per-client telemetry.
func ResolveClientContext(r *http.Request, trustProxyHeaders bool) (string, string) {
	if trustProxyHeaders {
		type candidate struct {
			header string
			source string
		}
		for _, c := range []candidate{
			{header: "X-Grafana-User", source: "grafana_user"},
			{header: "X-Forwarded-User", source: "forwarded_user"},
			{header: "X-Webauth-User", source: "webauth_user"},
			{header: "X-Auth-Request-User", source: "auth_request_user"},
		} {
			if user := strings.TrimSpace(r.Header.Get(c.header)); user != "" {
				return user, c.source
			}
		}
	}
	// Tenant ID (X-Scope-OrgID, read under its canonical spelling so the lookup does not allocate)
	if tenant := strings.TrimSpace(r.Header.Get("X-Scope-Orgid")); tenant != "" {
		return tenant, "tenant"
	}
	// Forwarded client IP
	if trustProxyHeaders {
		if fwd := strings.TrimSpace(r.Header.Get("X-Forwarded-For")); fwd != "" {
			// Take first IP (original client)
			if idx := strings.IndexByte(fwd, ','); idx > 0 {
				return strings.TrimSpace(fwd[:idx]), "forwarded_for"
			}
			return strings.TrimSpace(fwd), "forwarded_for"
		}
	}
	// Remote address (IP:port → strip port)
	host, _, err := net.SplitHostPort(strings.TrimSpace(r.RemoteAddr))
	if err == nil && host != "" {
		return host, "remote_addr"
	}
	return strings.TrimSpace(r.RemoteAddr), "remote_addr"
}

// ResolveAuthContext extracts the request authentication principal (if available)
// and describes its source. This is intentionally separate from ResolveClientContext.
func ResolveAuthContext(r *http.Request) (string, string) {
	if user, _, ok := r.BasicAuth(); ok && strings.TrimSpace(user) != "" {
		return user, "basic_auth"
	}
	return "", ""
}

// ResolveClientID extracts the client identity from an HTTP request.
func ResolveClientID(r *http.Request, trustProxyHeaders bool) string {
	clientID, _ := ResolveClientContext(r, trustProxyHeaders)
	return clientID
}

func sanitizeMetricIdentity(v string, emptyFallback string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return emptyFallback
	}
	v = strings.ReplaceAll(v, ":", "_")
	if len(v) > 64 {
		v = v[:64]
	}
	return v
}

func (m *Metrics) canonicalTenantLabel(tenant string) string {
	tenant = sanitizeMetricIdentity(tenant, "__none__")
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.knownTenants[tenant]; ok {
		return tenant
	}
	if len(m.knownTenants) >= m.maxTenantLabels {
		return overflowMetricLabel
	}
	m.knownTenants[tenant] = struct{}{}
	return tenant
}

func (m *Metrics) canonicalClientLabel(clientID string) string {
	clientID = sanitizeMetricIdentity(clientID, "__anonymous__")
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.knownClients[clientID]; ok {
		return clientID
	}
	if len(m.knownClients) >= m.maxClientLabels {
		return overflowMetricLabel
	}
	m.knownClients[clientID] = struct{}{}
	return clientID
}

// AuthFailureReasons are the reason labels of loki_vl_proxy_auth_failures_total
// (internal/clientauth Reason names, in order).
var AuthFailureReasons = [...]string{"missing", "malformed", "invalid", "tenant_denied", "busy"}

// EnableAuthMetrics exports the caller authentication metrics, every reason
// at zero from the start.
func (m *Metrics) EnableAuthMetrics() { m.authEnabled.Store(true) }

// RecordAuthFailure counts a request refused by caller authentication. A
// reason outside AuthFailureReasons is not counted.
func (m *Metrics) RecordAuthFailure(reason string) {
	for i, r := range AuthFailureReasons {
		if r == reason {
			m.authFailures[i].Add(1)
			return
		}
	}
}

// RecordAuthReloadFailure counts a users file reload that kept the last good users.
func (m *Metrics) RecordAuthReloadFailure() { m.authReloadFailures.Add(1) }

// RecordClientError records a client-side error with a reason category.
func (m *Metrics) RecordClientError(endpoint, reason string) {
	m.RecordClientErrorWithRoute(endpoint, "", reason)
}

func (m *Metrics) RecordClientErrorWithRoute(endpoint, route, reason string) {
	route = normalizeMetricRoute(route, endpoint)
	key := joinMetricKey(endpoint, route, reason)
	m.mu.RLock()
	counter, ok := m.clientErrors[key]
	m.mu.RUnlock()

	if !ok {
		m.mu.Lock()
		counter, ok = m.clientErrors[key]
		if !ok {
			counter = &atomic.Int64{}
			m.clientErrors[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// RecordClientStatus records the final HTTP status observed for a client request.
func (m *Metrics) RecordClientStatus(clientID, endpoint string, statusCode int) {
	m.RecordClientStatusWithRoute(clientID, endpoint, "", statusCode)
}

func (m *Metrics) RecordClientStatusWithRoute(clientID, endpoint, route string, statusCode int) {
	if !m.exportSensitiveLabels {
		return
	}
	clientID = m.canonicalClientLabel(clientID)
	route = normalizeMetricRoute(route, endpoint)
	key := joinMetricKey(clientID, endpoint, route, strconv.Itoa(statusCode))
	m.mu.RLock()
	counter, ok := m.clientStatuses[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		counter, ok = m.clientStatuses[key]
		if !ok {
			counter = &atomic.Int64{}
			m.clientStatuses[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// RecordClientInflight tracks currently active requests for a client.
func (m *Metrics) RecordClientInflight(clientID string, delta int64) {
	if !m.exportSensitiveLabels {
		return
	}
	clientID = m.canonicalClientLabel(clientID)
	m.mu.RLock()
	gauge, ok := m.clientInflight[clientID]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		gauge, ok = m.clientInflight[clientID]
		if !ok {
			gauge = &atomic.Int64{}
			m.clientInflight[clientID] = gauge
		}
		m.mu.Unlock()
	}
	if gauge.Add(delta) < 0 {
		gauge.Store(0)
	}
}

// RecordClientQueryLength records the LogQL query length seen for a client and endpoint.
func (m *Metrics) RecordClientQueryLength(clientID, endpoint string, queryLength int) {
	m.RecordClientQueryLengthWithRoute(clientID, endpoint, "", queryLength)
}

func (m *Metrics) RecordClientQueryLengthWithRoute(clientID, endpoint, route string, queryLength int) {
	if !m.exportSensitiveLabels {
		return
	}
	clientID = m.canonicalClientLabel(clientID)
	route = normalizeMetricRoute(route, endpoint)
	key := joinMetricKey(clientID, endpoint, route)
	m.mu.RLock()
	hist, ok := m.clientQueryLengths[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		hist, ok = m.clientQueryLengths[key]
		if !ok {
			hist = newHistogram()
			m.clientQueryLengths[key] = hist
		}
		m.mu.Unlock()
	}
	hist.observe(float64(queryLength))
}

// RecordActiveRequest tracks the current number of in-flight HTTP requests.
func (m *Metrics) RecordActiveRequest(delta int64) {
	if m.activeRequests.Add(delta) < 0 {
		m.activeRequests.Store(0)
	}
}

// WrapHandler records in-flight HTTP requests around the provided handler.
func (m *Metrics) WrapHandler(next http.Handler) http.Handler {
	if m == nil || next == nil {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m.RecordActiveRequest(1)
		defer m.RecordActiveRequest(-1)
		next.ServeHTTP(w, r)
	})
}

// ConnStateHook exposes an http.Server ConnState callback for low-cardinality
// visibility into keepalive skew and reconnect churn.
func (m *Metrics) ConnStateHook() func(net.Conn, http.ConnState) {
	if m == nil {
		return nil
	}
	return m.recordConnectionState
}

func (m *Metrics) recordConnectionState(conn net.Conn, state http.ConnState) {
	stateLabel := connStateLabel(state)
	m.connectionTransitionCounter(stateLabel).Add(1)

	prevRaw, hadPrev := m.connectionLastStateByConn.Load(conn)
	prevLabel, _ := prevRaw.(string)
	if hadPrev && prevLabel != "" && prevLabel != stateLabel && isLiveConnState(prevLabel) {
		if m.connectionStateGauge(prevLabel).Add(-1) < 0 {
			m.connectionStateGauge(prevLabel).Store(0)
		}
	}

	if !isLiveConnState(stateLabel) {
		m.connectionLastStateByConn.Delete(conn)
		return
	}
	if hadPrev && prevLabel == stateLabel {
		return
	}
	m.connectionStateGauge(stateLabel).Add(1)
	m.connectionLastStateByConn.Store(conn, stateLabel)
}

func (m *Metrics) connectionStateGauge(state string) *atomic.Int64 {
	m.mu.RLock()
	gauge, ok := m.connectionStates[state]
	m.mu.RUnlock()
	if ok {
		return gauge
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	gauge, ok = m.connectionStates[state]
	if !ok {
		gauge = &atomic.Int64{}
		m.connectionStates[state] = gauge
	}
	return gauge
}

func (m *Metrics) connectionTransitionCounter(state string) *atomic.Int64 {
	m.mu.RLock()
	counter, ok := m.connectionTransitions[state]
	m.mu.RUnlock()
	if ok {
		return counter
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	counter, ok = m.connectionTransitions[state]
	if !ok {
		counter = &atomic.Int64{}
		m.connectionTransitions[state] = counter
	}
	return counter
}

func connStateLabel(state http.ConnState) string {
	switch state {
	case http.StateNew:
		return "new"
	case http.StateActive:
		return "active"
	case http.StateIdle:
		return "idle"
	case http.StateHijacked:
		return "hijacked"
	case http.StateClosed:
		return "closed"
	default:
		return "unknown"
	}
}

func isLiveConnState(state string) bool {
	switch state {
	case "new", "active", "idle":
		return true
	default:
		return false
	}
}

// RecordParserMetricEvaluator counts one parser-dependent metric query (a
// `| json` or `| logfmt` pipeline under a range function) by the evaluator
// that answered it (VictoriaLogs stats buckets, or the raw-row evaluator)
// and the reason it was chosen.
// RecordSlowRequest counts a request at or over its slow threshold: system "loki" for a client request
// (-slow-query-threshold), "vl" for one VictoriaLogs call (-slow-upstream-threshold).
func (m *Metrics) RecordSlowRequest(system, route string) {
	key := joinMetricKey(system, route)
	m.mu.RLock()
	counter, ok := m.slowRequests[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		if counter, ok = m.slowRequests[key]; !ok {
			counter = &atomic.Int64{}
			m.slowRequests[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

func (m *Metrics) RecordParserMetricEvaluator(evaluator, reason string) {
	evaluator, reason = strings.TrimSpace(evaluator), strings.TrimSpace(reason)
	if evaluator == "" {
		return
	}
	key := joinMetricKey(evaluator, reason)
	m.mu.RLock()
	counter, ok := m.parserMetricEvaluators[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		if counter, ok = m.parserMetricEvaluators[key]; !ok {
			counter = &atomic.Int64{}
			m.parserMetricEvaluators[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// stepFactorBuckets are the bounds of the step factor histogram: effective step / requested step.
var stepFactorBuckets = []float64{2, 4, 8, 16, 32, 64, 128, 256, 512, 1024}

// RecordStepAdjusted counts an answer at a raised step; factor is the effective step over the requested one.
func (m *Metrics) RecordStepAdjusted(endpoint, mode, reason string, factor float64) {
	if m == nil || endpoint == "" {
		return
	}
	key := joinMetricKey(endpoint, mode, reason)
	m.mu.RLock()
	counter, ok := m.stepAdjusted[key]
	hist := m.stepFactor[endpoint]
	m.mu.RUnlock()
	if !ok || hist == nil {
		m.mu.Lock()
		if counter, ok = m.stepAdjusted[key]; !ok {
			counter = &atomic.Int64{}
			m.stepAdjusted[key] = counter
		}
		if hist = m.stepFactor[endpoint]; hist == nil {
			hist = newHistogramWithBuckets(stepFactorBuckets)
			m.stepFactor[endpoint] = hist
		}
		m.mu.Unlock()
	}
	counter.Add(1)
	if factor > 1 {
		hist.observe(factor)
	}
}

// RecordHTTPConnectionRotation records a downstream connection rotation decision.
func (m *Metrics) RecordHTTPConnectionRotation(reason string) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return
	}
	m.connectionRotationCounter(reason).Add(1)
}

func (m *Metrics) connectionRotationCounter(reason string) *atomic.Int64 {
	m.mu.RLock()
	counter, ok := m.connectionRotations[reason]
	m.mu.RUnlock()
	if ok {
		return counter
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	counter, ok = m.connectionRotations[reason]
	if !ok {
		counter = &atomic.Int64{}
		m.connectionRotations[reason] = counter
	}
	return counter
}

func (m *Metrics) RecordCacheHit()         { m.cacheHits.Add(1) }
func (m *Metrics) RecordCacheMiss()        { m.cacheMisses.Add(1) }
func (m *Metrics) RecordTranslation()      { m.translationsTotal.Add(1) }
func (m *Metrics) RecordTranslationError() { m.translationErrors.Add(1) }
func (m *Metrics) RecordPatternsDetected(n int) {
	if n > 0 {
		m.patternsDetectedTotal.Add(int64(n))
	}
}
func (m *Metrics) RecordPatternsStored(n int) {
	if n > 0 {
		m.patternsStoredTotal.Add(int64(n))
	}
}
func (m *Metrics) RecordPatternsRestoredFromDisk(patternCount, entryCount int) {
	if patternCount > 0 {
		m.patternsRestoredFromDiskTotal.Add(int64(patternCount))
	}
	if entryCount > 0 {
		m.patternsRestoredDiskEntriesTotal.Add(int64(entryCount))
	}
}
func (m *Metrics) RecordPatternsRestoredFromPeers(patternCount, entryCount int) {
	if patternCount > 0 {
		m.patternsRestoredFromPeersTotal.Add(int64(patternCount))
	}
	if entryCount > 0 {
		m.patternsRestoredPeerEntriesTotal.Add(int64(entryCount))
	}
}
func (m *Metrics) RecordPatternsDeduplicated(source string, duplicateEntries int) {
	if duplicateEntries <= 0 {
		return
	}
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "disk":
		m.patternsDeduplicatedDiskTotal.Add(int64(duplicateEntries))
	case "peer":
		m.patternsDeduplicatedPeerTotal.Add(int64(duplicateEntries))
	default:
		m.patternsDeduplicatedMemTotal.Add(int64(duplicateEntries))
	}
}
func (m *Metrics) SetPatternsInMemory(patternCount, keyCount int, bytes int64) {
	if patternCount < 0 {
		patternCount = 0
	}
	if keyCount < 0 {
		keyCount = 0
	}
	if bytes < 0 {
		bytes = 0
	}
	m.patternsInMemory.Store(int64(patternCount))
	m.patternsCacheKeys.Store(int64(keyCount))
	m.patternsInMemoryBytes.Store(bytes)
}
func (m *Metrics) SetPatternsLastResponse(patternCount int, bytes int64) {
	if patternCount < 0 {
		patternCount = 0
	}
	if bytes < 0 {
		bytes = 0
	}
	m.patternsLastResponsePatterns.Store(int64(patternCount))
	m.patternsLastResponseBytes.Store(bytes)
}
func (m *Metrics) SetPatternsPersistedDiskState(patternCount, entryCount int, bytes int64) {
	if patternCount < 0 {
		patternCount = 0
	}
	if entryCount < 0 {
		entryCount = 0
	}
	if bytes < 0 {
		bytes = 0
	}
	m.patternsPersistedDiskPatterns.Store(int64(patternCount))
	m.patternsPersistedDiskEntries.Store(int64(entryCount))
	m.patternsPersistedDiskBytes.Store(bytes)
}
func (m *Metrics) SetPatternsPersistedDiskBytes(bytes int64) {
	m.SetPatternsPersistedDiskState(
		int(m.patternsPersistedDiskPatterns.Load()),
		int(m.patternsPersistedDiskEntries.Load()),
		bytes,
	)
}

func (m *Metrics) RecordPatternsPersistWrite(bytes int64) {
	if bytes <= 0 {
		return
	}
	m.patternsPersistWritesTotal.Add(1)
	m.patternsPersistWriteBytesTotal.Add(bytes)
}

func (m *Metrics) RecordPatternsRestoreBytes(source string, bytes int64) {
	if bytes <= 0 {
		return
	}
	switch strings.ToLower(strings.TrimSpace(source)) {
	case "peer":
		m.patternsRestoredPeerBytesTotal.Add(bytes)
	default:
		m.patternsRestoredDiskBytesTotal.Add(bytes)
	}
}

func (m *Metrics) RecordPatternsQuality(linesRequested, linesScanned, linesObserved, windowsAttempted, windowsAccepted, windowsCapped, secondPassWindows, minedPreMerge, minedPostMerge int, lowCoverage bool) {
	if linesRequested > 0 {
		m.patternsSourceLinesRequestedTotal.Add(int64(linesRequested))
	}
	if linesScanned > 0 {
		m.patternsSourceLinesScannedTotal.Add(int64(linesScanned))
	}
	if linesObserved > 0 {
		m.patternsSourceLinesObservedTotal.Add(int64(linesObserved))
	}
	if windowsAttempted > 0 {
		m.patternsWindowsAttemptedTotal.Add(int64(windowsAttempted))
	}
	if windowsAccepted > 0 {
		m.patternsWindowsAcceptedTotal.Add(int64(windowsAccepted))
	}
	if windowsCapped > 0 {
		m.patternsWindowsCappedTotal.Add(int64(windowsCapped))
	}
	if secondPassWindows > 0 {
		m.patternsSecondPassWindowsTotal.Add(int64(secondPassWindows))
	}
	if minedPreMerge > 0 {
		m.patternsMinedPreMergeTotal.Add(int64(minedPreMerge))
	}
	if minedPostMerge > 0 {
		m.patternsMinedPostMergeTotal.Add(int64(minedPostMerge))
	}
	if lowCoverage {
		m.patternsLowCoverageResponsesTotal.Add(1)
	}
}

func (m *Metrics) RecordPatternsSnapshotHit(reused bool) {
	m.patternsSnapshotHitsTotal.Add(1)
	if reused {
		m.patternsSnapshotReusedTotal.Add(1)
	}
}

func (m *Metrics) RecordPatternsSnapshotMiss() {
	m.patternsSnapshotMissesTotal.Add(1)
}

// RecordTupleMode records the emitted tuple mode for a log query response.
func (m *Metrics) RecordTupleMode(mode string) {
	mode = strings.TrimSpace(mode)
	if mode == "" {
		return
	}
	m.mu.RLock()
	counter, ok := m.tupleModes[mode]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		counter, ok = m.tupleModes[mode]
		if !ok {
			counter = &atomic.Int64{}
			m.tupleModes[mode] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// EndpointCacheCounters returns the counters of loki_vl_proxy_cache_hits_by_endpoint,
// loki_vl_proxy_cache_misses_by_endpoint and loki_vl_proxy_cache_shared_by_endpoint
// for endpoint and route, created once: a caller resolves them when it builds a
// route's handler and adds to them per request without a map lookup or an
// allocation. They count the Loki answer cache's outcome of each client request
// (shared: the answer of an identical request in flight, neither a hit nor a
// miss) and leave the totals of RecordCacheHit and RecordCacheMiss alone.
func (m *Metrics) EndpointCacheCounters(endpoint, route string) (hits, misses, shared *atomic.Int64) {
	key := joinMetricKey(endpoint, normalizeMetricRoute(route, endpoint))
	m.mu.Lock()
	defer m.mu.Unlock()
	hits, misses, shared = m.endpointCacheHits[key], m.endpointCacheMisses[key], m.endpointCacheShared[key]
	if hits == nil {
		hits = &atomic.Int64{}
		m.endpointCacheHits[key] = hits
	}
	if misses == nil {
		misses = &atomic.Int64{}
		m.endpointCacheMisses[key] = misses
	}
	if shared == nil {
		shared = &atomic.Int64{}
		m.endpointCacheShared[key] = shared
	}
	return hits, misses, shared
}

// RecordEndpointCacheHit records a cache hit for a specific endpoint.
func (m *Metrics) RecordEndpointCacheHit(endpoint string) {
	m.RecordEndpointCacheHitWithRoute(endpoint, "")
}

func (m *Metrics) RecordEndpointCacheHitWithRoute(endpoint, route string) {
	m.cacheHits.Add(1)
	route = normalizeMetricRoute(route, endpoint)
	key := joinMetricKey(endpoint, route)
	m.mu.RLock()
	counter, ok := m.endpointCacheHits[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		counter, ok = m.endpointCacheHits[key]
		if !ok {
			counter = &atomic.Int64{}
			m.endpointCacheHits[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// RecordEndpointCacheMiss records a cache miss for a specific endpoint.
func (m *Metrics) RecordEndpointCacheMiss(endpoint string) {
	m.RecordEndpointCacheMissWithRoute(endpoint, "")
}

func (m *Metrics) RecordEndpointCacheMissWithRoute(endpoint, route string) {
	m.cacheMisses.Add(1)
	route = normalizeMetricRoute(route, endpoint)
	key := joinMetricKey(endpoint, route)
	m.mu.RLock()
	counter, ok := m.endpointCacheMisses[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		counter, ok = m.endpointCacheMisses[key]
		if !ok {
			counter = &atomic.Int64{}
			m.endpointCacheMisses[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// RecordBackendDuration records VL backend response time for an endpoint.
func (m *Metrics) RecordBackendDuration(endpoint string, d time.Duration) {
	m.RecordBackendDurationWithRoute(endpoint, "", d)
}

func (m *Metrics) RecordBackendDurationWithRoute(endpoint, route string, d time.Duration) {
	route = normalizeMetricRoute(route, endpoint)
	key := joinMetricKey(endpoint, route)
	m.mu.RLock()
	h, ok := m.backendDurations[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		h, ok = m.backendDurations[key]
		if !ok {
			h = m.newDurationHistogram()
			m.backendDurations[key] = h
		}
		m.mu.Unlock()
	}
	h.observe(d.Seconds())
}

// RecordUpstreamCallsPerRequest records how many upstream calls were triggered by a downstream request.
func (m *Metrics) RecordUpstreamCallsPerRequest(endpoint string, calls int) {
	m.RecordUpstreamCallsPerRequestWithRoute(endpoint, "", calls)
}

func (m *Metrics) RecordUpstreamCallsPerRequestWithRoute(endpoint, route string, calls int) {
	route = normalizeMetricRoute(route, endpoint)
	key := joinMetricKey(endpoint, route)
	m.mu.RLock()
	h, ok := m.upstreamCallsPerRequest[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		h, ok = m.upstreamCallsPerRequest[key]
		if !ok {
			h = newCountHistogram()
			m.upstreamCallsPerRequest[key] = h
		}
		m.mu.Unlock()
	}
	if calls < 0 {
		calls = 0
	}
	h.observe(float64(calls))
}

// RecordLoweringShadow counts one outcome of the lowering shadow (-translate-shadow-sample), or a query translated
// by the lowering (flipped, -query-plan-lowering), by result and the
// construct at the top of the plan. The caller passes values from its fixed sets: the label values are never
// derived from a query.
func (m *Metrics) RecordLoweringShadow(result, construct string) {
	// The key is built in a stack buffer and looked up without a copy: a counter that exists costs no allocation,
	// which keeps the count of flipped queries off the translation path's allocation count.
	var buf [64]byte
	key := append(append(append(buf[:0], result...), metricKeySep...), construct...)
	m.mu.RLock()
	counter, ok := m.loweringShadowTotal[string(key)]
	m.mu.RUnlock()
	if !ok {
		name := string(key)
		m.mu.Lock()
		if counter, ok = m.loweringShadowTotal[name]; !ok {
			counter = &atomic.Int64{}
			m.loweringShadowTotal[name] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// writeEndpointCacheShared writes loki_vl_proxy_cache_shared_by_endpoint from a snapshot of its counters.
func writeEndpointCacheShared(sb *strings.Builder, sEndpointCacheShared map[string]*atomic.Int64) {
	sb.WriteString("# HELP loki_vl_proxy_cache_shared_by_endpoint Client requests per endpoint answered by an identical request in flight (neither a cache hit nor a miss).\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_shared_by_endpoint counter\n")
	cacheSharedKeys := make([]string, 0, len(sEndpointCacheShared))
	for k := range sEndpointCacheShared {
		cacheSharedKeys = append(cacheSharedKeys, k)
	}
	sort.Strings(cacheSharedKeys)
	for _, key := range cacheSharedKeys {
		parts := splitMetricKey(key, 2)
		if parts == nil {
			continue
		}
		fmt.Fprintf(sb, "loki_vl_proxy_cache_shared_by_endpoint{system=%q,direction=%q,endpoint=%q,route=%q} %d\n", lokiSystemLabel, downstreamDirection, parts[0], parts[1], sEndpointCacheShared[key].Load())
	}
}

// writeRequestOutcomes writes loki_vl_proxy_request_outcomes_total from a snapshot of its counters.
func writeRequestOutcomes(sb *strings.Builder, sRequestOutcomes map[outcomeKey]*atomic.Int64) {
	sb.WriteString("# HELP loki_vl_proxy_request_outcomes_total " + requestOutcomesHelp + "\n")
	sb.WriteString("# TYPE loki_vl_proxy_request_outcomes_total counter\n")
	for _, k := range sortedOutcomeKeys(sRequestOutcomes) {
		fmt.Fprintf(sb, "loki_vl_proxy_request_outcomes_total{system=%q,direction=%q,endpoint=%q,outcome=%q} %d\n", k.system, k.direction, k.endpoint, k.outcome, sRequestOutcomes[k].Load())
	}
}

// outcomeKey is the label set of one loki_vl_proxy_request_outcomes_total series.
type outcomeKey struct{ system, direction, endpoint, outcome string }

// sortedOutcomeKeys are the series of m in label order.
func sortedOutcomeKeys(m map[outcomeKey]*atomic.Int64) []outcomeKey {
	keys := make([]outcomeKey, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.system != b.system {
			return a.system < b.system
		}
		if a.direction != b.direction {
			return a.direction < b.direction
		}
		if a.endpoint != b.endpoint {
			return a.endpoint < b.endpoint
		}
		return a.outcome < b.outcome
	})
	return keys
}

// requestOutcomesHelp is the help text of loki_vl_proxy_request_outcomes_total, the same in the scrape and OTLP.
const requestOutcomesHelp = "Client requests (direction downstream, once each, where the answer is complete; the proxy's own requests to itself are not counted) and the proxy's calls to VictoriaLogs or the ruler (direction upstream), by endpoint and outcome: success, client_error (4xx but 499), client_canceled (499, the client went away), proxy_canceled (499, the proxy stopped work no client needed any more: not an error), server_error (5xx)."

// The outcomes of loki_vl_proxy_request_outcomes_total: a fixed set. A 499 is either side's cancellation: the
// client's (it went away) or the proxy's own (it stopped work no client needs any more, such as the slower read of
// two it raced, or the reads left of a request that already failed). Neither is an error of the proxy or of
// VictoriaLogs.
const (
	RequestOutcomeSuccess        = "success"         // status below 400
	RequestOutcomeClientError    = "client_error"    // a 4xx other than 499
	RequestOutcomeClientCanceled = "client_canceled" // 499: every client of the work went away
	RequestOutcomeProxyCanceled  = "proxy_canceled"  // 499: the proxy cancelled work while its client still waited
	RequestOutcomeServerError    = "server_error"    // 5xx
)

// RequestOutcome is the outcome of a request answered with status; proxyCanceled tells whose cancellation a 499 was.
func RequestOutcome(status int, proxyCanceled bool) string {
	switch {
	case status == 499 && proxyCanceled:
		return RequestOutcomeProxyCanceled
	case status == 499:
		return RequestOutcomeClientCanceled
	case status >= 500:
		return RequestOutcomeServerError
	case status >= 400:
		return RequestOutcomeClientError
	}
	return RequestOutcomeSuccess
}

// RecordDownstreamOutcome counts one client request by the endpoint it came to and its outcome (RequestOutcome). The
// caller counts each client request once, where its answer is complete: a request the proxy makes to itself (a
// binary operand, a window of a split range) is not a client request.
func (m *Metrics) RecordDownstreamOutcome(endpoint, outcome string) {
	m.recordOutcome(lokiSystemLabel, downstreamDirection, endpoint, outcome)
}

// RecordUpstreamOutcome counts one call the proxy made to system (vl, or loki for the ruler) by its request type
// and outcome (RequestOutcome).
func (m *Metrics) RecordUpstreamOutcome(system, requestType, outcome string) {
	m.recordOutcome(normalizeMetricSystem(system), upstreamDirection, requestType, outcome)
}

func (m *Metrics) recordOutcome(system, direction, endpoint, outcome string) {
	if m == nil {
		return
	}
	key := outcomeKey{system: system, direction: direction, endpoint: endpoint, outcome: outcome}
	m.mu.RLock()
	counter, ok := m.requestOutcomes[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		if counter, ok = m.requestOutcomes[key]; !ok {
			counter = &atomic.Int64{}
			m.requestOutcomes[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// RecordPlanDefect counts one request the proxy validated as Loki does and
// whose LogsQL (or a VictoriaLogs argument the proxy wrote) VictoriaLogs
// refused, answered with Loki's 500: endpoint is the client route's endpoint
// name and planRoute the VictoriaLogs path of the refused call ("unknown" when
// the request did not record it). Both come from the proxy's fixed route sets,
// never from a query.
func (m *Metrics) RecordPlanDefect(endpoint, planRoute string) {
	if m == nil {
		return
	}
	key := endpoint + metricKeySep + planRoute
	m.mu.RLock()
	counter, ok := m.planDefectsTotal[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		if counter, ok = m.planDefectsTotal[key]; !ok {
			counter = &atomic.Int64{}
			m.planDefectsTotal[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// upstreamFailureOriginsHelp is the help text of loki_vl_proxy_upstream_failures_by_origin_total, the same in the
// scrape and OTLP.
const upstreamFailureOriginsHelp = "Calls to VictoriaLogs or the ruler that ended with a 5xx status (a timeout the proxy answers itself is a 504), by system, endpoint, status and origin: client (made for a client request) or background (the proxy's own work: refreshes, warm-ups, inventory scans)."

// RecordUpstreamFailureOrigin counts one upstream call that ended with status (5xx) by origin, "client" or
// "background". The labels come from fixed sets, never from a request.
func (m *Metrics) RecordUpstreamFailureOrigin(system, endpoint string, status int, origin string) {
	if m == nil || status < 500 {
		return
	}
	key := joinMetricKey(normalizeMetricSystem(system), endpoint, strconv.Itoa(status), origin)
	m.mu.RLock()
	counter, ok := m.upstreamFailureOrigins[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		if counter, ok = m.upstreamFailureOrigins[key]; !ok {
			counter = &atomic.Int64{}
			m.upstreamFailureOrigins[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// RecordLimitHit counts one request that went over a bound of the limits registry: limit is the bound's flag without
// its dash, outcome how the request was answered ("answered": the bound's typed answer; "fallback": a lower-memory
// strategy served it). Both come from fixed sets, never from a request.
func (m *Metrics) RecordLimitHit(limit, outcome string) {
	if m == nil {
		return
	}
	key := limit + metricKeySep + outcome
	m.mu.RLock()
	counter, ok := m.limitHitsTotal[key]
	m.mu.RUnlock()
	if !ok {
		m.mu.Lock()
		if counter, ok = m.limitHitsTotal[key]; !ok {
			counter = &atomic.Int64{}
			m.limitHitsTotal[key] = counter
		}
		m.mu.Unlock()
	}
	counter.Add(1)
}

// RecordStatsMemorySplit counts one recovery attempt, including a failed one.
func (m *Metrics) RecordStatsMemorySplit(parts int, recovered bool) {
	if parts < 2 || parts >= len(m.statsMemorySplits) {
		return
	}
	outcome := 0
	if recovered {
		outcome = 1
	}
	m.statsMemorySplits[parts][outcome].Add(1)
}

const statsMemoryMetric = "loki_vl_proxy_stats_memory_split_total"
const statsMemoryHelp = "Stats reads split after a fixed memory refusal by planned parts and outcome."

func (m *Metrics) visitStatsMemorySplits(visit func(string, string, int64)) {
	for parts := 2; parts < len(m.statsMemorySplits); parts++ {
		for i, outcome := range [...]string{"failed", "recovered"} {
			if count := m.statsMemorySplits[parts][i].Load(); count > 0 {
				visit(strconv.Itoa(parts), outcome, count)
			}
		}
	}
}

// RecordInternalOperation records proxy-side work not performed by VL directly.
func (m *Metrics) RecordInternalOperation(operation, outcome string, d time.Duration) {
	operation = strings.TrimSpace(operation)
	outcome = strings.TrimSpace(outcome)
	if operation == "" {
		operation = "unknown"
	}
	if outcome == "" {
		outcome = "unknown"
	}
	if d < 0 {
		d = 0
	}
	m.mu.RLock()
	series, found := m.internalOperationSeries[internalOperationKey{operation, outcome}]
	m.mu.RUnlock()
	if found {
		series.counter.Add(1)
		series.hist.observe(d.Seconds())
		return
	}
	key := joinMetricKey(operation, outcome)
	m.mu.RLock()
	counter, cok := m.internalOperationTotal[key]
	hist, hok := m.internalOperationDurations[key]
	m.mu.RUnlock()
	if !cok || !hok {
		m.mu.Lock()
		if !cok {
			counter, cok = m.internalOperationTotal[key]
			if !cok {
				counter = &atomic.Int64{}
				m.internalOperationTotal[key] = counter
			}
		}
		if !hok {
			hist, hok = m.internalOperationDurations[key]
			if !hok {
				hist = m.newDurationHistogram()
				m.internalOperationDurations[key] = hist
			}
		}
		m.mu.Unlock()
	}
	m.mu.Lock()
	if m.internalOperationSeries == nil {
		m.internalOperationSeries = map[internalOperationKey]internalOperationSeries{}
	}
	m.internalOperationSeries[internalOperationKey{operation, outcome}] = internalOperationSeries{counter, hist}
	m.mu.Unlock()
	counter.Add(1)
	hist.observe(d.Seconds())
}

// internalOperationKey is an operation and outcome of loki_vl_proxy_internal_operation.
type internalOperationKey struct{ operation, outcome string }

// internalOperationSeries are the counter and histogram of one internalOperationKey.
type internalOperationSeries struct {
	counter *atomic.Int64
	hist    *histogram
}

// RecordCoalesced records a request that was served from a coalesced result.
func (m *Metrics) RecordCoalesced() { m.coalescedTotal.Add(1) }

// RecordCoalescedSaved records a backend request that was saved by coalescing.
func (m *Metrics) RecordCoalescedSaved() { m.coalescedSaved.Add(1) }

// RecordQueryRangeWindowCacheHit records a query_range window cache hit.
func (m *Metrics) RecordQueryRangeWindowCacheHit() { m.windowCacheHits.Add(1) }

// RecordQueryRangeWindowCacheMiss records a query_range window cache miss.
func (m *Metrics) RecordQueryRangeWindowCacheMiss() { m.windowCacheMisses.Add(1) }

// RecordQueryRangeWindowFetchDuration records backend fetch latency for one query_range window.
func (m *Metrics) RecordQueryRangeWindowFetchDuration(d time.Duration) {
	if m.windowFetch == nil {
		return
	}
	m.windowFetch.observe(d.Seconds())
}

// RecordQueryRangeWindowMergeDuration records merge latency for one windowed query_range response.
func (m *Metrics) RecordQueryRangeWindowMergeDuration(d time.Duration) {
	if m.windowMerge == nil {
		return
	}
	m.windowMerge.observe(d.Seconds())
}

// RecordQueryRangeWindowCount records how many windows were used for a query_range request.
func (m *Metrics) RecordQueryRangeWindowCount(n int) {
	if m.windowCount == nil || n <= 0 {
		return
	}
	m.windowCount.observe(float64(n))
}

// RecordQueryRangeWindowPrefilterAttempt records one query_range window prefilter attempt.
func (m *Metrics) RecordQueryRangeWindowPrefilterAttempt() {
	m.windowPrefilterAttempts.Add(1)
}

// RecordQueryRangeWindowPrefilterDuration records query_range window prefilter duration.
func (m *Metrics) RecordQueryRangeWindowPrefilterDuration(d time.Duration) {
	if m.windowPrefilterDuration == nil {
		return
	}
	m.windowPrefilterDuration.observe(d.Seconds())
}

// RecordQueryRangeWindowPrefilterError records one query_range window prefilter error.
func (m *Metrics) RecordQueryRangeWindowPrefilterError() {
	m.windowPrefilterErrors.Add(1)
}

// RecordQueryRangeSpanRead records one VictoriaLogs read covering several
// uncached query_range windows (-query-range-span-max).
func (m *Metrics) RecordQueryRangeSpanRead(windows int) {
	if windows > 0 {
		m.windowSpanReads.Add(1)
	}
}

// RecordQueryRangeSpanOutcome records the windows a span read proved complete
// (answered and kept in the window cache) and the ones it left to later reads.
func (m *Metrics) RecordQueryRangeSpanOutcome(complete, unproven int) {
	if complete > 0 {
		m.windowSpanComplete.Add(int64(complete))
	}
	if unproven > 0 {
		m.windowSpanUnproven.Add(int64(unproven))
	}
}

// RecordQueryRangeWindowPrefilterOutcome records kept/skipped windows after prefiltering.
func (m *Metrics) RecordQueryRangeWindowPrefilterOutcome(kept, skipped int) {
	if kept > 0 {
		m.windowPrefilterKept.Add(int64(kept))
	}
	if skipped > 0 {
		m.windowPrefilterSkipped.Add(int64(skipped))
	}
	total := kept + skipped
	if total > 0 {
		ratio := float64(kept) / float64(total)
		if ratio < 0 {
			ratio = 0
		}
		if ratio > 1 {
			ratio = 1
		}
		m.windowPrefilterHitRatioPpm.Store(int64(ratio * 1_000_000))
	}
}

// RecordQueryRangeWindowRetry records retry attempts for query_range window fetches.
func (m *Metrics) RecordQueryRangeWindowRetry() {
	m.windowRetries.Add(1)
}

// RecordQueryRangeWindowDegradedBatch records degraded batch execution events.
func (m *Metrics) RecordQueryRangeWindowDegradedBatch() {
	m.windowDegradedBatches.Add(1)
}

// RecordQueryRangeWindowPartialResponse records partial query_range responses.
func (m *Metrics) RecordQueryRangeWindowPartialResponse() {
	m.windowPartialResponses.Add(1)
}

// RecordQueryRangeAdaptiveState records adaptive query_range controller state.
func (m *Metrics) RecordQueryRangeAdaptiveState(currentParallel int, latencyEWMA time.Duration, errorEWMA float64) {
	if currentParallel < 0 {
		currentParallel = 0
	}
	if latencyEWMA < 0 {
		latencyEWMA = 0
	}
	if errorEWMA < 0 {
		errorEWMA = 0
	}
	if errorEWMA > 1 {
		errorEWMA = 1
	}
	m.windowAdaptiveParallelCurrent.Store(int64(currentParallel))
	m.windowAdaptiveLatencyEWMAms.Store(latencyEWMA.Milliseconds())
	m.windowAdaptiveErrorEWMAppm.Store(int64(errorEWMA * 1_000_000))
}

func snapshotAtomicMap(m map[string]*atomic.Int64) map[string]*atomic.Int64 {
	out := make(map[string]*atomic.Int64, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

func snapshotHistogramMap(m map[string]*histogram) map[string]histogramSnapshot {
	out := make(map[string]histogramSnapshot, len(m))
	for k, v := range m {
		out[k] = v.snapshot()
	}
	return out
}

// Handler serves Prometheus metrics at /metrics.
//
//nolint:gocyclo // serializes ~30 separate Prometheus metric families with per-family help/type/sort/iterate blocks; complexity is inherent to the exposition format.
func (m *Metrics) Handler(w http.ResponseWriter, r *http.Request) {
	var sb strings.Builder
	// The answer is hundreds of kilobytes: size the buffer from the last one instead of growing it by doubling.
	sb.Grow(int(m.renderSize.Load()))

	// Snapshot map pointers under the lock, then release immediately.
	// Values are *atomic.Int64 (read via .Load()) or *histogram (has its own mu),
	// so the shallow copy is safe for concurrent reads after lock release.
	m.mu.RLock()
	sRequestsTotal := snapshotAtomicMap(m.requestsTotal)
	sRequestDurations := snapshotHistogramMap(m.requestDurations)
	sTupleModes := snapshotAtomicMap(m.tupleModes)
	sConnectionStates := snapshotAtomicMap(m.connectionStates)
	sConnectionTransitions := snapshotAtomicMap(m.connectionTransitions)
	sConnectionRotations := snapshotAtomicMap(m.connectionRotations)
	sRangeMetricEvaluators := snapshotAtomicMap(m.parserMetricEvaluators)
	sSlowRequests := snapshotAtomicMap(m.slowRequests)
	sClientErrors := snapshotAtomicMap(m.clientErrors)
	sEndpointCacheHits := snapshotAtomicMap(m.endpointCacheHits)
	sEndpointCacheMisses := snapshotAtomicMap(m.endpointCacheMisses)
	sEndpointCacheShared := snapshotAtomicMap(m.endpointCacheShared)
	sBackendDurations := snapshotHistogramMap(m.backendDurations)
	sUpstreamCallsPerRequest := snapshotHistogramMap(m.upstreamCallsPerRequest)
	sInternalOperationTotal := snapshotAtomicMap(m.internalOperationTotal)
	sInternalOperationDurations := snapshotHistogramMap(m.internalOperationDurations)
	sLoweringShadow := snapshotAtomicMap(m.loweringShadowTotal)
	sPlanDefects := snapshotAtomicMap(m.planDefectsTotal)
	sUpstreamFailureOrigins := snapshotAtomicMap(m.upstreamFailureOrigins)
	sRequestOutcomes := maps.Clone(m.requestOutcomes)
	sLimitHits := snapshotAtomicMap(m.limitHitsTotal)
	sCacheStatsFn := m.cacheStatsProvider
	sCbStateFn := m.cbStateFunc
	sExportSensitive := m.exportSensitiveLabels
	var sTenantRequests map[string]*atomic.Int64
	var sTenantDurations map[string]histogramSnapshot
	var sTenantVLCost map[string]*tenantVLCost
	var sClientRequests map[string]*atomic.Int64
	var sClientBytes map[string]*atomic.Int64
	var sClientStatuses map[string]*atomic.Int64
	var sClientInflight map[string]*atomic.Int64
	var sClientDurations map[string]histogramSnapshot
	var sClientQueryLengths map[string]histogramSnapshot
	if sExportSensitive {
		sTenantRequests = snapshotAtomicMap(m.tenantRequests)
		sTenantDurations = snapshotHistogramMap(m.tenantDurations)
		sTenantVLCost = maps.Clone(m.tenantVLCost)
		sClientRequests = snapshotAtomicMap(m.clientRequests)
		sClientBytes = snapshotAtomicMap(m.clientBytes)
		sClientStatuses = snapshotAtomicMap(m.clientStatuses)
		sClientInflight = snapshotAtomicMap(m.clientInflight)
		sClientDurations = snapshotHistogramMap(m.clientDurations)
		sClientQueryLengths = snapshotHistogramMap(m.clientQueryLengths)
	}
	m.mu.RUnlock()

	sb.WriteString("# HELP loki_vl_proxy_requests_total Total number of proxied requests.\n")
	sb.WriteString("# TYPE loki_vl_proxy_requests_total counter\n")

	keys := make([]string, 0, len(sRequestsTotal))
	for k := range sRequestsTotal {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		parts := splitMetricKey(key, 5)
		if parts == nil {
			continue
		}
		count := sRequestsTotal[key].Load()
		fmt.Fprintf(&sb, "loki_vl_proxy_requests_total{system=%q,direction=%q,endpoint=%q,route=%q,status=%q} %d\n", parts[0], parts[1], parts[2], parts[3], parts[4], count)
	}

	sb.WriteString("# HELP loki_vl_proxy_request_duration_seconds Request duration histogram.\n")
	sb.WriteString("# TYPE loki_vl_proxy_request_duration_seconds histogram\n")
	endpoints := make([]string, 0, len(sRequestDurations))
	for ep := range sRequestDurations {
		endpoints = append(endpoints, ep)
	}
	sort.Strings(endpoints)
	for _, key := range endpoints {
		parts := splitMetricKey(key, 4)
		if parts == nil {
			continue
		}
		h := sRequestDurations[key]
		writeBucketLines(&sb, "loki_vl_proxy_request_duration_seconds",
			fmt.Sprintf(`system=%q,direction=%q,endpoint=%q,route=%q`, parts[0], parts[1], parts[2], parts[3]), h)
		fmt.Fprintf(&sb, "loki_vl_proxy_request_duration_seconds_sum{system=%q,direction=%q,endpoint=%q,route=%q} %g\n", parts[0], parts[1], parts[2], parts[3], h.loadSum())
		fmt.Fprintf(&sb, "loki_vl_proxy_request_duration_seconds_count{system=%q,direction=%q,endpoint=%q,route=%q} %d\n", parts[0], parts[1], parts[2], parts[3], h.loadCount())
	}

	sb.WriteString("# HELP loki_vl_proxy_cache_hits_total Cache hits.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_hits_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_cache_hits_total %d\n", m.cacheHits.Load())

	sb.WriteString("# HELP loki_vl_proxy_cache_misses_total Cache misses.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_misses_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_cache_misses_total %d\n", m.cacheMisses.Load())
	if sCacheStatsFn != nil {
		writeCacheTierMetrics(&sb, sCacheStatsFn())
	}
	m.writeCacheLayerMetrics(&sb)

	sb.WriteString("# HELP loki_vl_proxy_translations_total LogQL to LogsQL translations.\n")
	sb.WriteString("# TYPE loki_vl_proxy_translations_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_translations_total %d\n", m.translationsTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_translation_errors_total Failed translations.\n")
	sb.WriteString("# TYPE loki_vl_proxy_translation_errors_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_translation_errors_total %d\n", m.translationErrors.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_detected_total Unique patterns detected from pattern mining.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_detected_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_detected_total %d\n", m.patternsDetectedTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_stored_total Pattern entries stored in proxy cache/snapshot updates.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_stored_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_stored_total %d\n", m.patternsStoredTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_restored_from_disk_total Pattern entries restored from on-disk snapshots.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_restored_from_disk_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_restored_from_disk_total %d\n", m.patternsRestoredFromDiskTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_restored_from_peers_total Pattern entries restored from peer snapshots.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_restored_from_peers_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_restored_from_peers_total %d\n", m.patternsRestoredFromPeersTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_restored_disk_entries_total Snapshot cache keys restored from disk.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_restored_disk_entries_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_restored_disk_entries_total %d\n", m.patternsRestoredDiskEntriesTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_restored_peer_entries_total Snapshot cache keys restored from peers.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_restored_peer_entries_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_restored_peer_entries_total %d\n", m.patternsRestoredPeerEntriesTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_deduplicated_total Duplicate pattern snapshot entries removed by source.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_deduplicated_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_deduplicated_total{source=%q} %d\n", "mem", m.patternsDeduplicatedMemTotal.Load())
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_deduplicated_total{source=%q} %d\n", "disk", m.patternsDeduplicatedDiskTotal.Load())
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_deduplicated_total{source=%q} %d\n", "peer", m.patternsDeduplicatedPeerTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_in_memory Current number of patterns held in in-memory snapshot state.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_in_memory gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_in_memory %d\n", m.patternsInMemory.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_cache_keys Current number of pattern cache keys held in in-memory snapshot state.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_cache_keys gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_cache_keys %d\n", m.patternsCacheKeys.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_in_memory_bytes Current bytes used by in-memory pattern snapshot payloads.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_in_memory_bytes gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_in_memory_bytes %d\n", m.patternsInMemoryBytes.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_last_response_patterns Pattern entries returned in the last /patterns response.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_last_response_patterns gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_last_response_patterns %d\n", m.patternsLastResponsePatterns.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_last_response_bytes Encoded bytes returned in the last /patterns response.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_last_response_bytes gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_last_response_bytes %d\n", m.patternsLastResponseBytes.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_persisted_disk_entries Current number of pattern snapshot cache keys present in the last persisted disk snapshot.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_persisted_disk_entries gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_persisted_disk_entries %d\n", m.patternsPersistedDiskEntries.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_persisted_disk_patterns Current number of pattern entries present in the last persisted disk snapshot.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_persisted_disk_patterns gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_persisted_disk_patterns %d\n", m.patternsPersistedDiskPatterns.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_persisted_disk_bytes Last persisted pattern snapshot size on disk in bytes.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_persisted_disk_bytes gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_persisted_disk_bytes %d\n", m.patternsPersistedDiskBytes.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_persist_writes_total Pattern snapshot writes completed to disk.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_persist_writes_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_persist_writes_total %d\n", m.patternsPersistWritesTotal.Load())

	m.writeBackendReadMetrics(&sb)
	m.writeReadAge(&sb)
	m.writeQueryReads(&sb)
	sb.WriteString("# HELP loki_vl_proxy_patterns_persist_write_bytes_total Pattern snapshot bytes written to disk.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_persist_write_bytes_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_persist_write_bytes_total %d\n", m.patternsPersistWriteBytesTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_restored_disk_bytes_total Pattern snapshot bytes restored from disk.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_restored_disk_bytes_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_restored_disk_bytes_total %d\n", m.patternsRestoredDiskBytesTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_restored_peer_bytes_total Pattern snapshot bytes restored from peers.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_restored_peer_bytes_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_restored_peer_bytes_total %d\n", m.patternsRestoredPeerBytesTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_source_lines_requested_total Pattern source lines requested from backend pattern fetches.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_source_lines_requested_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_source_lines_requested_total %d\n", m.patternsSourceLinesRequestedTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_source_lines_scanned_total Pattern source lines scanned from backend responses.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_source_lines_scanned_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_source_lines_scanned_total %d\n", m.patternsSourceLinesScannedTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_source_lines_observed_total Pattern source lines accepted into the miner.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_source_lines_observed_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_source_lines_observed_total %d\n", m.patternsSourceLinesObservedTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_windows_attempted_total Pattern fetch windows attempted.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_windows_attempted_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_windows_attempted_total %d\n", m.patternsWindowsAttemptedTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_windows_accepted_total Pattern fetch windows accepted into the merged response.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_windows_accepted_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_windows_accepted_total %d\n", m.patternsWindowsAcceptedTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_windows_capped_total Pattern fetch windows that hit the per-window source line cap.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_windows_capped_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_windows_capped_total %d\n", m.patternsWindowsCappedTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_second_pass_windows_total Pattern fetch windows retried with a higher line limit.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_second_pass_windows_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_second_pass_windows_total %d\n", m.patternsSecondPassWindowsTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_mined_pre_merge_total Pattern entries mined before cross-window merge.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_mined_pre_merge_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_mined_pre_merge_total %d\n", m.patternsMinedPreMergeTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_mined_post_merge_total Pattern entries after cross-window merge.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_mined_post_merge_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_mined_post_merge_total %d\n", m.patternsMinedPostMergeTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_snapshot_hits_total Pattern snapshot fallback lookups that found a cached payload.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_snapshot_hits_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_snapshot_hits_total %d\n", m.patternsSnapshotHitsTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_snapshot_misses_total Pattern snapshot fallback lookups that missed.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_snapshot_misses_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_snapshot_misses_total %d\n", m.patternsSnapshotMissesTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_snapshot_reused_total Pattern responses served from snapshot fallback payloads.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_snapshot_reused_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_snapshot_reused_total %d\n", m.patternsSnapshotReusedTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_patterns_low_coverage_responses_total Pattern responses flagged as low coverage and likely degraded.\n")
	sb.WriteString("# TYPE loki_vl_proxy_patterns_low_coverage_responses_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_patterns_low_coverage_responses_total %d\n", m.patternsLowCoverageResponsesTotal.Load())

	sb.WriteString("# HELP loki_vl_proxy_response_tuple_mode_total Log response tuple mode emissions by client behavior.\n")
	sb.WriteString("# TYPE loki_vl_proxy_response_tuple_mode_total counter\n")
	tmKeys := make([]string, 0, len(sTupleModes))
	for mode := range sTupleModes {
		tmKeys = append(tmKeys, mode)
	}
	sort.Strings(tmKeys)
	for _, mode := range tmKeys {
		fmt.Fprintf(&sb, "loki_vl_proxy_response_tuple_mode_total{mode=%q} %d\n", mode, sTupleModes[mode].Load())
	}

	sb.WriteString("# HELP loki_vl_proxy_uptime_seconds Proxy uptime.\n")
	sb.WriteString("# TYPE loki_vl_proxy_uptime_seconds gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_uptime_seconds %g\n", time.Since(m.startTime).Seconds())

	sb.WriteString("# HELP loki_vl_proxy_active_requests Current in-flight requests.\n")
	sb.WriteString("# TYPE loki_vl_proxy_active_requests gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_active_requests %d\n", m.activeRequests.Load())

	sb.WriteString("# HELP loki_vl_proxy_http_connections Current HTTP server connections by state.\n")
	sb.WriteString("# TYPE loki_vl_proxy_http_connections gauge\n")
	connStates := make([]string, 0, len(sConnectionStates))
	for state := range sConnectionStates {
		connStates = append(connStates, state)
	}
	sort.Strings(connStates)
	for _, state := range connStates {
		fmt.Fprintf(&sb, "loki_vl_proxy_http_connections{state=%q} %d\n", state, sConnectionStates[state].Load())
	}

	sb.WriteString("# HELP loki_vl_proxy_http_connection_transitions_total HTTP server connection state transitions.\n")
	sb.WriteString("# TYPE loki_vl_proxy_http_connection_transitions_total counter\n")
	connEvents := make([]string, 0, len(sConnectionTransitions))
	for state := range sConnectionTransitions {
		connEvents = append(connEvents, state)
	}
	sort.Strings(connEvents)
	for _, state := range connEvents {
		fmt.Fprintf(&sb, "loki_vl_proxy_http_connection_transitions_total{state=%q} %d\n", state, sConnectionTransitions[state].Load())
	}

	sb.WriteString("# HELP loki_vl_proxy_http_connection_rotations_total Downstream HTTP/1.x connection rotations triggered by the proxy.\n")
	sb.WriteString("# TYPE loki_vl_proxy_http_connection_rotations_total counter\n")
	connRotationReasons := make([]string, 0, len(sConnectionRotations))
	for reason := range sConnectionRotations {
		connRotationReasons = append(connRotationReasons, reason)
	}
	sort.Strings(connRotationReasons)
	for _, reason := range connRotationReasons {
		fmt.Fprintf(&sb, "loki_vl_proxy_http_connection_rotations_total{reason=%q} %d\n", reason, sConnectionRotations[reason].Load())
	}

	if m.authEnabled.Load() {
		sb.WriteString("# HELP loki_vl_proxy_auth_failures_total Requests refused by caller authentication (-server.auth-users-file), by reason.\n")
		sb.WriteString("# TYPE loki_vl_proxy_auth_failures_total counter\n")
		for i, reason := range AuthFailureReasons {
			fmt.Fprintf(&sb, "loki_vl_proxy_auth_failures_total{reason=%q} %d\n", reason, m.authFailures[i].Load())
		}
		sb.WriteString("# HELP loki_vl_proxy_auth_users_reload_failures_total Users file reloads that failed and kept the last good users.\n")
		sb.WriteString("# TYPE loki_vl_proxy_auth_users_reload_failures_total counter\n")
		fmt.Fprintf(&sb, "loki_vl_proxy_auth_users_reload_failures_total %d\n", m.authReloadFailures.Load())
	}

	sb.WriteString("# HELP loki_vl_proxy_slow_requests_total Requests at or over their slow threshold (system loki: a client request over -slow-query-threshold; vl: one VictoriaLogs call, to the end of its body, over -slow-upstream-threshold), by route.\n")
	sb.WriteString("# TYPE loki_vl_proxy_slow_requests_total counter\n")
	slowKeys := make([]string, 0, len(sSlowRequests))
	for key := range sSlowRequests {
		slowKeys = append(slowKeys, key)
	}
	sort.Strings(slowKeys)
	for _, key := range slowKeys {
		parts := strings.SplitN(key, metricKeySep, 2)
		if len(parts) != 2 {
			continue
		}
		fmt.Fprintf(&sb, "loki_vl_proxy_slow_requests_total{system=%q,route=%q} %d\n", parts[0], parts[1], sSlowRequests[key].Load())
	}

	sb.WriteString("# HELP loki_vl_proxy_parser_metric_evaluations_total Metric queries over a | json or | logfmt pipeline by the evaluator that answered them (vl_stats_buckets: VictoriaLogs stats over unpacked fields; raw_rows: the exact row evaluator) and the reason (pushdown; probe: a line the two parsers read differently; ineligible: a pipeline the pushdown does not cover; grid: no bucket grid for the step and range).\n")
	sb.WriteString("# TYPE loki_vl_proxy_parser_metric_evaluations_total counter\n")
	parserMetricEvaluators := make([]string, 0, len(sRangeMetricEvaluators))
	for key := range sRangeMetricEvaluators {
		parserMetricEvaluators = append(parserMetricEvaluators, key)
	}
	sort.Strings(parserMetricEvaluators)
	for _, key := range parserMetricEvaluators {
		parts := strings.SplitN(key, metricKeySep, 2)
		if len(parts) != 2 {
			continue
		}
		fmt.Fprintf(&sb, "loki_vl_proxy_parser_metric_evaluations_total{evaluator=%q,reason=%q} %d\n", parts[0], parts[1], sRangeMetricEvaluators[key].Load())
	}

	m.writeStepAdjustedMetrics(&sb)

	// Go runtime / GC metrics
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	sb.WriteString("# HELP go_memstats_alloc_bytes Current heap allocation in bytes.\n")
	sb.WriteString("# TYPE go_memstats_alloc_bytes gauge\n")
	fmt.Fprintf(&sb, "go_memstats_alloc_bytes %d\n", memStats.Alloc)
	sb.WriteString("# HELP loki_vl_proxy_go_memstats_alloc_bytes Current heap allocation in bytes.\n")
	sb.WriteString("# TYPE loki_vl_proxy_go_memstats_alloc_bytes gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_go_memstats_alloc_bytes %d\n", memStats.Alloc)

	sb.WriteString("# HELP go_memstats_sys_bytes Total memory from OS in bytes.\n")
	sb.WriteString("# TYPE go_memstats_sys_bytes gauge\n")
	fmt.Fprintf(&sb, "go_memstats_sys_bytes %d\n", memStats.Sys)
	sb.WriteString("# HELP loki_vl_proxy_go_memstats_sys_bytes Total memory from OS in bytes.\n")
	sb.WriteString("# TYPE loki_vl_proxy_go_memstats_sys_bytes gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_go_memstats_sys_bytes %d\n", memStats.Sys)

	sb.WriteString("# HELP go_memstats_heap_inuse_bytes Heap in-use bytes.\n")
	sb.WriteString("# TYPE go_memstats_heap_inuse_bytes gauge\n")
	fmt.Fprintf(&sb, "go_memstats_heap_inuse_bytes %d\n", memStats.HeapInuse)
	sb.WriteString("# HELP loki_vl_proxy_go_memstats_heap_inuse_bytes Heap in-use bytes.\n")
	sb.WriteString("# TYPE loki_vl_proxy_go_memstats_heap_inuse_bytes gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_go_memstats_heap_inuse_bytes %d\n", memStats.HeapInuse)

	sb.WriteString("# HELP go_memstats_heap_idle_bytes Heap idle bytes.\n")
	sb.WriteString("# TYPE go_memstats_heap_idle_bytes gauge\n")
	fmt.Fprintf(&sb, "go_memstats_heap_idle_bytes %d\n", memStats.HeapIdle)
	sb.WriteString("# HELP loki_vl_proxy_go_memstats_heap_idle_bytes Heap idle bytes.\n")
	sb.WriteString("# TYPE loki_vl_proxy_go_memstats_heap_idle_bytes gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_go_memstats_heap_idle_bytes %d\n", memStats.HeapIdle)

	sb.WriteString("# HELP go_gc_duration_seconds GC pause duration summary.\n")
	sb.WriteString("# TYPE go_gc_duration_seconds summary\n")
	fmt.Fprintf(&sb, "go_gc_duration_seconds_count %d\n", memStats.NumGC)
	sb.WriteString("# HELP loki_vl_proxy_go_gc_duration_seconds GC pause duration summary.\n")
	sb.WriteString("# TYPE loki_vl_proxy_go_gc_duration_seconds summary\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_go_gc_duration_seconds_count %d\n", memStats.NumGC)

	sb.WriteString("# HELP go_goroutines Current number of goroutines.\n")
	sb.WriteString("# TYPE go_goroutines gauge\n")
	fmt.Fprintf(&sb, "go_goroutines %d\n", runtime.NumGoroutine())
	sb.WriteString("# HELP loki_vl_proxy_go_goroutines Current number of goroutines.\n")
	sb.WriteString("# TYPE loki_vl_proxy_go_goroutines gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_go_goroutines %d\n", runtime.NumGoroutine())

	sb.WriteString("# HELP go_gc_cycles_total Total GC cycles completed.\n")
	sb.WriteString("# TYPE go_gc_cycles_total counter\n")
	fmt.Fprintf(&sb, "go_gc_cycles_total %d\n", memStats.NumGC)
	sb.WriteString("# HELP loki_vl_proxy_go_gc_cycles_total Total GC cycles completed.\n")
	sb.WriteString("# TYPE loki_vl_proxy_go_gc_cycles_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_go_gc_cycles_total %d\n", memStats.NumGC)

	if sExportSensitive {
		// Per-tenant request counters
		sb.WriteString("# HELP loki_vl_proxy_tenant_requests_total Requests by tenant.\n")
		sb.WriteString("# TYPE loki_vl_proxy_tenant_requests_total counter\n")
		tenantKeys := make([]string, 0, len(sTenantRequests))
		for k := range sTenantRequests {
			tenantKeys = append(tenantKeys, k)
		}
		sort.Strings(tenantKeys)
		for _, key := range tenantKeys {
			parts := splitMetricKey(key, 4)
			if parts == nil {
				continue
			}
			count := sTenantRequests[key].Load()
			fmt.Fprintf(&sb, "loki_vl_proxy_tenant_requests_total{system=%q,direction=%q,tenant=%q,endpoint=%q,route=%q,status=%q} %d\n",
				lokiSystemLabel, downstreamDirection, parts[0], parts[1], parts[2], parts[3], count)
		}

		// Per-tenant latency histograms
		sb.WriteString("# HELP loki_vl_proxy_tenant_request_duration_seconds Per-tenant request duration.\n")
		sb.WriteString("# TYPE loki_vl_proxy_tenant_request_duration_seconds histogram\n")
		tenantDurKeys := make([]string, 0, len(sTenantDurations))
		for k := range sTenantDurations {
			tenantDurKeys = append(tenantDurKeys, k)
		}
		sort.Strings(tenantDurKeys)
		for _, key := range tenantDurKeys {
			parts := splitMetricKey(key, 3)
			if parts == nil {
				continue
			}
			tenant, endpoint, route := parts[0], parts[1], parts[2]
			h := sTenantDurations[key]
			writeBucketLines(&sb, "loki_vl_proxy_tenant_request_duration_seconds",
				fmt.Sprintf(`system=%q,direction=%q,tenant=%q,endpoint=%q,route=%q`, lokiSystemLabel, downstreamDirection, tenant, endpoint, route), h)
			fmt.Fprintf(&sb, "loki_vl_proxy_tenant_request_duration_seconds_sum{system=%q,direction=%q,tenant=%q,endpoint=%q,route=%q} %g\n",
				lokiSystemLabel, downstreamDirection, tenant, endpoint, route, h.loadSum())
			fmt.Fprintf(&sb, "loki_vl_proxy_tenant_request_duration_seconds_count{system=%q,direction=%q,tenant=%q,endpoint=%q,route=%q} %d\n",
				lokiSystemLabel, downstreamDirection, tenant, endpoint, route, h.loadCount())
		}
		writeTenantVLCost(&sb, sTenantVLCost)
	}

	// Client error breakdown
	sb.WriteString("# HELP loki_vl_proxy_client_errors_total Client errors by reason.\n")
	sb.WriteString("# TYPE loki_vl_proxy_client_errors_total counter\n")
	ceKeys := make([]string, 0, len(sClientErrors))
	for k := range sClientErrors {
		ceKeys = append(ceKeys, k)
	}
	sort.Strings(ceKeys)
	for _, key := range ceKeys {
		parts := splitMetricKey(key, 3)
		if parts == nil {
			continue
		}
		count := sClientErrors[key].Load()
		fmt.Fprintf(&sb, "loki_vl_proxy_client_errors_total{system=%q,direction=%q,endpoint=%q,route=%q,reason=%q} %d\n",
			lokiSystemLabel, downstreamDirection, parts[0], parts[1], parts[2], count)
	}
	// Per-endpoint cache stats
	sb.WriteString("# HELP loki_vl_proxy_cache_hits_by_endpoint Cache hits per endpoint.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_hits_by_endpoint counter\n")
	cacheHitKeys := make([]string, 0, len(sEndpointCacheHits))
	for k := range sEndpointCacheHits {
		cacheHitKeys = append(cacheHitKeys, k)
	}
	sort.Strings(cacheHitKeys)
	for _, key := range cacheHitKeys {
		parts := splitMetricKey(key, 2)
		if parts == nil {
			continue
		}
		fmt.Fprintf(&sb, "loki_vl_proxy_cache_hits_by_endpoint{system=%q,direction=%q,endpoint=%q,route=%q} %d\n", lokiSystemLabel, downstreamDirection, parts[0], parts[1], sEndpointCacheHits[key].Load())
	}
	sb.WriteString("# HELP loki_vl_proxy_cache_misses_by_endpoint Cache misses per endpoint.\n")
	sb.WriteString("# TYPE loki_vl_proxy_cache_misses_by_endpoint counter\n")
	cacheMissKeys := make([]string, 0, len(sEndpointCacheMisses))
	for k := range sEndpointCacheMisses {
		cacheMissKeys = append(cacheMissKeys, k)
	}
	sort.Strings(cacheMissKeys)
	for _, key := range cacheMissKeys {
		parts := splitMetricKey(key, 2)
		if parts == nil {
			continue
		}
		fmt.Fprintf(&sb, "loki_vl_proxy_cache_misses_by_endpoint{system=%q,direction=%q,endpoint=%q,route=%q} %d\n", lokiSystemLabel, downstreamDirection, parts[0], parts[1], sEndpointCacheMisses[key].Load())
	}

	writeEndpointCacheShared(&sb, sEndpointCacheShared)

	// Backend latency histogram
	sb.WriteString("# HELP loki_vl_proxy_backend_duration_seconds VL backend response time.\n")
	sb.WriteString("# TYPE loki_vl_proxy_backend_duration_seconds histogram\n")
	bdKeys := make([]string, 0, len(sBackendDurations))
	for k := range sBackendDurations {
		bdKeys = append(bdKeys, k)
	}
	sort.Strings(bdKeys)
	for _, key := range bdKeys {
		parts := splitMetricKey(key, 2)
		if parts == nil {
			continue
		}
		endpoint := parts[0]
		route := parts[1]
		h := sBackendDurations[key]
		writeBucketLines(&sb, "loki_vl_proxy_backend_duration_seconds",
			fmt.Sprintf(`system=%q,direction=%q,endpoint=%q,route=%q`, vlSystemLabel, upstreamDirection, endpoint, route), h)
		fmt.Fprintf(&sb, "loki_vl_proxy_backend_duration_seconds_sum{system=%q,direction=%q,endpoint=%q,route=%q} %g\n", vlSystemLabel, upstreamDirection, endpoint, route, h.loadSum())
		fmt.Fprintf(&sb, "loki_vl_proxy_backend_duration_seconds_count{system=%q,direction=%q,endpoint=%q,route=%q} %d\n", vlSystemLabel, upstreamDirection, endpoint, route, h.loadCount())
	}

	sb.WriteString("# HELP loki_vl_proxy_upstream_calls_per_request Upstream call count per downstream request.\n")
	sb.WriteString("# TYPE loki_vl_proxy_upstream_calls_per_request histogram\n")
	upstreamCallKeys := make([]string, 0, len(sUpstreamCallsPerRequest))
	for k := range sUpstreamCallsPerRequest {
		upstreamCallKeys = append(upstreamCallKeys, k)
	}
	sort.Strings(upstreamCallKeys)
	for _, key := range upstreamCallKeys {
		parts := splitMetricKey(key, 2)
		if parts == nil {
			continue
		}
		endpoint := parts[0]
		route := parts[1]
		h := sUpstreamCallsPerRequest[key]
		writeBucketLines(&sb, "loki_vl_proxy_upstream_calls_per_request",
			fmt.Sprintf(`system=%q,direction=%q,endpoint=%q,route=%q`, lokiSystemLabel, downstreamDirection, endpoint, route), h)
		fmt.Fprintf(&sb, "loki_vl_proxy_upstream_calls_per_request_sum{system=%q,direction=%q,endpoint=%q,route=%q} %g\n", lokiSystemLabel, downstreamDirection, endpoint, route, h.loadSum())
		fmt.Fprintf(&sb, "loki_vl_proxy_upstream_calls_per_request_count{system=%q,direction=%q,endpoint=%q,route=%q} %d\n", lokiSystemLabel, downstreamDirection, endpoint, route, h.loadCount())
	}

	sb.WriteString("# HELP " + statsMemoryMetric + " " + statsMemoryHelp + "\n# TYPE " + statsMemoryMetric + " counter\n")
	m.visitStatsMemorySplits(func(parts, outcome string, count int64) {
		fmt.Fprintf(&sb, statsMemoryMetric+"{parts=%q,outcome=%q} %d\n", parts, outcome, count)
	})

	sb.WriteString("# HELP loki_vl_proxy_internal_operation_total Proxy-side internal operations by operation and outcome.\n")
	sb.WriteString("# TYPE loki_vl_proxy_internal_operation_total counter\n")
	internalOpKeys := make([]string, 0, len(sInternalOperationTotal))
	for k := range sInternalOperationTotal {
		internalOpKeys = append(internalOpKeys, k)
	}
	sort.Strings(internalOpKeys)
	for _, key := range internalOpKeys {
		parts := splitMetricKey(key, 2)
		if parts == nil {
			continue
		}
		fmt.Fprintf(&sb, "loki_vl_proxy_internal_operation_total{operation=%q,outcome=%q} %d\n", parts[0], parts[1], sInternalOperationTotal[key].Load())
	}

	sb.WriteString("# HELP loki_vl_proxy_lowering_shadow_total Query-plan lowering outcomes (shadow comparisons with -translate-shadow-sample, and queries translated by the lowering with -query-plan-lowering) by result and plan construct.\n")
	sb.WriteString("# TYPE loki_vl_proxy_lowering_shadow_total counter\n")
	shadowKeys := make([]string, 0, len(sLoweringShadow))
	for k := range sLoweringShadow {
		shadowKeys = append(shadowKeys, k)
	}
	sort.Strings(shadowKeys)
	for _, key := range shadowKeys {
		parts := splitMetricKey(key, 2)
		if parts == nil {
			continue
		}
		fmt.Fprintf(&sb, "loki_vl_proxy_lowering_shadow_total{result=%q,construct=%q} %d\n", parts[0], parts[1], sLoweringShadow[key].Load())
	}

	writeRequestOutcomes(&sb, sRequestOutcomes)

	sb.WriteString("# HELP loki_vl_proxy_plan_defects_total Requests the proxy validated as Loki does whose LogsQL VictoriaLogs refused, answered with Loki's 500, by client endpoint and VictoriaLogs route.\n")
	sb.WriteString("# TYPE loki_vl_proxy_plan_defects_total counter\n")
	planDefectKeys := make([]string, 0, len(sPlanDefects))
	for k := range sPlanDefects {
		planDefectKeys = append(planDefectKeys, k)
	}
	sort.Strings(planDefectKeys)
	for _, key := range planDefectKeys {
		parts := splitMetricKey(key, 2)
		if parts == nil {
			continue
		}
		fmt.Fprintf(&sb, "loki_vl_proxy_plan_defects_total{endpoint=%q,plan_route=%q} %d\n", parts[0], parts[1], sPlanDefects[key].Load())
	}

	sb.WriteString("# HELP loki_vl_proxy_upstream_failures_by_origin_total " + upstreamFailureOriginsHelp + "\n")
	sb.WriteString("# TYPE loki_vl_proxy_upstream_failures_by_origin_total counter\n")
	originKeys := make([]string, 0, len(sUpstreamFailureOrigins))
	for k := range sUpstreamFailureOrigins {
		originKeys = append(originKeys, k)
	}
	sort.Strings(originKeys)
	for _, key := range originKeys {
		parts := splitMetricKey(key, 4)
		if parts == nil {
			continue
		}
		fmt.Fprintf(&sb, "loki_vl_proxy_upstream_failures_by_origin_total{system=%q,endpoint=%q,status=%q,origin=%q} %d\n", parts[0], parts[1], parts[2], parts[3], sUpstreamFailureOrigins[key].Load())
	}

	sb.WriteString("# HELP loki_vl_proxy_limit_hits_total Requests over a bound of the limits registry, by the bound's flag and how the request was answered (answered: the bound's typed answer; fallback: a lower-memory strategy served it).\n")
	sb.WriteString("# TYPE loki_vl_proxy_limit_hits_total counter\n")
	limitHitKeys := make([]string, 0, len(sLimitHits))
	for k := range sLimitHits {
		limitHitKeys = append(limitHitKeys, k)
	}
	sort.Strings(limitHitKeys)
	for _, key := range limitHitKeys {
		parts := splitMetricKey(key, 2)
		if parts == nil {
			continue
		}
		fmt.Fprintf(&sb, "loki_vl_proxy_limit_hits_total{limit=%q,outcome=%q} %d\n", parts[0], parts[1], sLimitHits[key].Load())
	}

	sb.WriteString("# HELP loki_vl_proxy_internal_operation_duration_seconds Proxy-side internal operation duration.\n")
	sb.WriteString("# TYPE loki_vl_proxy_internal_operation_duration_seconds histogram\n")
	internalDurationKeys := make([]string, 0, len(sInternalOperationDurations))
	for k := range sInternalOperationDurations {
		internalDurationKeys = append(internalDurationKeys, k)
	}
	sort.Strings(internalDurationKeys)
	for _, key := range internalDurationKeys {
		parts := splitMetricKey(key, 2)
		if parts == nil {
			continue
		}
		h := sInternalOperationDurations[key]
		writeBucketLines(&sb, "loki_vl_proxy_internal_operation_duration_seconds",
			fmt.Sprintf(`operation=%q,outcome=%q`, parts[0], parts[1]), h)
		fmt.Fprintf(&sb, "loki_vl_proxy_internal_operation_duration_seconds_sum{operation=%q,outcome=%q} %g\n", parts[0], parts[1], h.loadSum())
		fmt.Fprintf(&sb, "loki_vl_proxy_internal_operation_duration_seconds_count{operation=%q,outcome=%q} %d\n", parts[0], parts[1], h.loadCount())
	}

	m.writeRequestFlowMetrics(&sb)
	m.writeSavingsMetrics(&sb)

	// Singleflight coalescing stats
	sb.WriteString("# HELP loki_vl_proxy_coalesced_total Requests served from coalesced results.\n")
	sb.WriteString("# TYPE loki_vl_proxy_coalesced_total counter\n")
	coalesced := m.coalescerStats()
	fmt.Fprintf(&sb, "loki_vl_proxy_coalesced_total %d\n", coalesced.Total)
	sb.WriteString("# HELP loki_vl_proxy_coalesced_saved_total Backend requests saved by coalescing.\n")
	sb.WriteString("# TYPE loki_vl_proxy_coalesced_saved_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_coalesced_saved_total %d\n", coalesced.Saved)
	sb.WriteString("# HELP loki_vl_proxy_coalesced_wait_nanoseconds_total Total time duplicate requests waited for an in-flight backend response.\n")
	sb.WriteString("# TYPE loki_vl_proxy_coalesced_wait_nanoseconds_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_coalesced_wait_nanoseconds_total %d\n", coalesced.WaitNanos)
	sb.WriteString("# HELP loki_vl_proxy_coalesced_wait_count_total Number of duplicate requests that waited for an in-flight backend response.\n")
	sb.WriteString("# TYPE loki_vl_proxy_coalesced_wait_count_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_coalesced_wait_count_total %d\n", coalesced.WaitCount)

	m.writeErrorFlightMetrics(&sb)
	m.writeCapabilityMetrics(&sb)
	m.writeQueryComplexityMetrics(&sb)

	sb.WriteString("# HELP loki_vl_proxy_window_cache_hit_total Query-range window cache hits.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_cache_hit_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_cache_hit_total %d\n", m.windowCacheHits.Load())
	sb.WriteString("# HELP loki_vl_proxy_window_cache_miss_total Query-range window cache misses.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_cache_miss_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_cache_miss_total %d\n", m.windowCacheMisses.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_fetch_seconds Query-range window backend fetch duration.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_fetch_seconds histogram\n")
	if m.windowFetch != nil {
		writeHistogramSeries(&sb, "loki_vl_proxy_window_fetch_seconds", "", m.windowFetch.snapshot())
	}

	sb.WriteString("# HELP loki_vl_proxy_window_merge_seconds Query-range window merge duration.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_merge_seconds histogram\n")
	if m.windowMerge != nil {
		writeHistogramSeries(&sb, "loki_vl_proxy_window_merge_seconds", "", m.windowMerge.snapshot())
	}

	sb.WriteString("# HELP loki_vl_proxy_window_count Query-range window count per request.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_count histogram\n")
	if m.windowCount != nil {
		writeHistogramSeries(&sb, "loki_vl_proxy_window_count", "", m.windowCount.snapshot())
	}
	sb.WriteString("# HELP loki_vl_proxy_window_prefilter_attempt_total Query-range window prefilter attempts.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_prefilter_attempt_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_prefilter_attempt_total %d\n", m.windowPrefilterAttempts.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_prefilter_error_total Query-range window prefilter errors.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_prefilter_error_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_prefilter_error_total %d\n", m.windowPrefilterErrors.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_prefilter_kept_total Query-range windows kept after prefilter.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_prefilter_kept_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_prefilter_kept_total %d\n", m.windowPrefilterKept.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_prefilter_skipped_total Query-range windows skipped after prefilter.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_prefilter_skipped_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_prefilter_skipped_total %d\n", m.windowPrefilterSkipped.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_span_read_total Query-range VictoriaLogs reads covering several uncached windows of a log query.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_span_read_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_span_read_total %d\n", m.windowSpanReads.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_span_complete_total Query-range windows a span read answered in full (kept in the window cache).\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_span_complete_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_span_complete_total %d\n", m.windowSpanComplete.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_span_unproven_total Query-range windows of a span read past the row where it reached its limit.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_span_unproven_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_span_unproven_total %d\n", m.windowSpanUnproven.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_prefilter_hit_ratio Prefilter hit ratio (kept / total windows).\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_prefilter_hit_ratio gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_prefilter_hit_ratio %g\n", float64(m.windowPrefilterHitRatioPpm.Load())/1000000.0)

	sb.WriteString("# HELP loki_vl_proxy_window_retry_total Query-range window retry attempts.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_retry_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_retry_total %d\n", m.windowRetries.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_degraded_batch_total Query-range batches degraded to lower parallelism.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_degraded_batch_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_degraded_batch_total %d\n", m.windowDegradedBatches.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_partial_response_total Query-range partial responses due to retryable backend failures.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_partial_response_total counter\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_partial_response_total %d\n", m.windowPartialResponses.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_prefilter_duration_seconds Query-range window prefilter duration.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_prefilter_duration_seconds histogram\n")
	if m.windowPrefilterDuration != nil {
		writeHistogramSeries(&sb, "loki_vl_proxy_window_prefilter_duration_seconds", "", m.windowPrefilterDuration.snapshot())
	}
	sb.WriteString("# HELP loki_vl_proxy_window_adaptive_parallel_current Current adaptive query-range window parallelism.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_adaptive_parallel_current gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_adaptive_parallel_current %d\n", m.windowAdaptiveParallelCurrent.Load())

	sb.WriteString("# HELP loki_vl_proxy_window_adaptive_latency_ewma_seconds EWMA backend fetch latency for query-range windows.\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_adaptive_latency_ewma_seconds gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_adaptive_latency_ewma_seconds %g\n", float64(m.windowAdaptiveLatencyEWMAms.Load())/1000.0)

	sb.WriteString("# HELP loki_vl_proxy_window_adaptive_error_ewma Adaptive backend window fetch error EWMA ratio (0-1).\n")
	sb.WriteString("# TYPE loki_vl_proxy_window_adaptive_error_ewma gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_window_adaptive_error_ewma %g\n", float64(m.windowAdaptiveErrorEWMAppm.Load())/1000000.0)

	if sExportSensitive {
		// Per-client identity metrics
		sb.WriteString("# HELP loki_vl_proxy_client_requests_total Requests by client identity.\n")
		sb.WriteString("# TYPE loki_vl_proxy_client_requests_total counter\n")
		crKeys := make([]string, 0, len(sClientRequests))
		for k := range sClientRequests {
			crKeys = append(crKeys, k)
		}
		sort.Strings(crKeys)
		for _, key := range crKeys {
			parts := splitMetricKey(key, 3)
			if parts == nil {
				continue
			}
			fmt.Fprintf(&sb, "loki_vl_proxy_client_requests_total{system=%q,direction=%q,client=%q,endpoint=%q,route=%q} %d\n",
				lokiSystemLabel, downstreamDirection, parts[0], parts[1], parts[2], sClientRequests[key].Load())
		}

		sb.WriteString("# HELP loki_vl_proxy_client_response_bytes_total Response bytes by client.\n")
		sb.WriteString("# TYPE loki_vl_proxy_client_response_bytes_total counter\n")
		cbKeys := make([]string, 0, len(sClientBytes))
		for k := range sClientBytes {
			cbKeys = append(cbKeys, k)
		}
		sort.Strings(cbKeys)
		for _, client := range cbKeys {
			fmt.Fprintf(&sb, "loki_vl_proxy_client_response_bytes_total{client=%q} %d\n",
				client, sClientBytes[client].Load())
		}

		sb.WriteString("# HELP loki_vl_proxy_client_status_total Requests by client identity and final HTTP status.\n")
		sb.WriteString("# TYPE loki_vl_proxy_client_status_total counter\n")
		csKeys := make([]string, 0, len(sClientStatuses))
		for k := range sClientStatuses {
			csKeys = append(csKeys, k)
		}
		sort.Strings(csKeys)
		for _, key := range csKeys {
			parts := splitMetricKey(key, 4)
			if parts == nil {
				continue
			}
			fmt.Fprintf(&sb, "loki_vl_proxy_client_status_total{system=%q,direction=%q,client=%q,endpoint=%q,route=%q,status=%q} %d\n",
				lokiSystemLabel, downstreamDirection, parts[0], parts[1], parts[2], parts[3], sClientStatuses[key].Load())
		}

		sb.WriteString("# HELP loki_vl_proxy_client_inflight_requests In-flight requests by client identity.\n")
		sb.WriteString("# TYPE loki_vl_proxy_client_inflight_requests gauge\n")
		ciKeys := make([]string, 0, len(sClientInflight))
		for k := range sClientInflight {
			ciKeys = append(ciKeys, k)
		}
		sort.Strings(ciKeys)
		for _, client := range ciKeys {
			fmt.Fprintf(&sb, "loki_vl_proxy_client_inflight_requests{client=%q} %d\n",
				client, sClientInflight[client].Load())
		}

		sb.WriteString("# HELP loki_vl_proxy_client_request_duration_seconds Per-client request duration.\n")
		sb.WriteString("# TYPE loki_vl_proxy_client_request_duration_seconds histogram\n")
		cdKeys := make([]string, 0, len(sClientDurations))
		for k := range sClientDurations {
			cdKeys = append(cdKeys, k)
		}
		sort.Strings(cdKeys)
		for _, key := range cdKeys {
			parts := splitMetricKey(key, 3)
			if parts == nil {
				continue
			}
			client, endpoint, route := parts[0], parts[1], parts[2]
			h := sClientDurations[key]
			writeBucketLines(&sb, "loki_vl_proxy_client_request_duration_seconds",
				fmt.Sprintf(`system=%q,direction=%q,client=%q,endpoint=%q,route=%q`, lokiSystemLabel, downstreamDirection, client, endpoint, route), h)
			fmt.Fprintf(&sb, "loki_vl_proxy_client_request_duration_seconds_sum{system=%q,direction=%q,client=%q,endpoint=%q,route=%q} %g\n",
				lokiSystemLabel, downstreamDirection, client, endpoint, route, h.loadSum())
			fmt.Fprintf(&sb, "loki_vl_proxy_client_request_duration_seconds_count{system=%q,direction=%q,client=%q,endpoint=%q,route=%q} %d\n",
				lokiSystemLabel, downstreamDirection, client, endpoint, route, h.loadCount())
		}

		sb.WriteString("# HELP loki_vl_proxy_client_query_length_chars LogQL query length by client identity.\n")
		sb.WriteString("# TYPE loki_vl_proxy_client_query_length_chars histogram\n")
		cqKeys := make([]string, 0, len(sClientQueryLengths))
		for k := range sClientQueryLengths {
			cqKeys = append(cqKeys, k)
		}
		sort.Strings(cqKeys)
		for _, key := range cqKeys {
			parts := splitMetricKey(key, 3)
			if parts == nil {
				continue
			}
			client, endpoint, route := parts[0], parts[1], parts[2]
			h := sClientQueryLengths[key]
			writeBucketLines(&sb, "loki_vl_proxy_client_query_length_chars",
				fmt.Sprintf(`system=%q,direction=%q,client=%q,endpoint=%q,route=%q`, lokiSystemLabel, downstreamDirection, client, endpoint, route), h)
			fmt.Fprintf(&sb, "loki_vl_proxy_client_query_length_chars_sum{system=%q,direction=%q,client=%q,endpoint=%q,route=%q} %g\n",
				lokiSystemLabel, downstreamDirection, client, endpoint, route, h.loadSum())
			fmt.Fprintf(&sb, "loki_vl_proxy_client_query_length_chars_count{system=%q,direction=%q,client=%q,endpoint=%q,route=%q} %d\n",
				lokiSystemLabel, downstreamDirection, client, endpoint, route, h.loadCount())
		}
	}

	// Circuit breaker state (export a default closed=0 value when callback is unavailable).
	cbState := "closed"
	if sCbStateFn != nil {
		cbState = sCbStateFn()
	}
	cbVal := 0
	switch cbState {
	case "closed":
		cbVal = 0
	case "open":
		cbVal = 1
	case "half_open", "half-open":
		cbVal = 2
	}
	sb.WriteString("# HELP loki_vl_proxy_circuit_breaker_state Circuit breaker state (0=closed, 1=open, 2=half-open).\n")
	sb.WriteString("# TYPE loki_vl_proxy_circuit_breaker_state gauge\n")
	fmt.Fprintf(&sb, "loki_vl_proxy_circuit_breaker_state %d\n", cbVal)

	// System-level metrics (/proc on Linux)
	m.system.WritePrometheus(&sb)

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	m.renderSize.Store(int64(sb.Len() + sb.Len()/16))
	_, _ = io.WriteString(w, sb.String())
}

// writeStepAdjustedMetrics writes the step layer's counters and factor histogram.
func (m *Metrics) writeStepAdjustedMetrics(sb *strings.Builder) {
	m.mu.RLock()
	keys := make([]string, 0, len(m.stepAdjusted))
	counts := make(map[string]int64, len(m.stepAdjusted))
	for key, c := range m.stepAdjusted {
		keys = append(keys, key)
		counts[key] = c.Load()
	}
	endpoints := make([]string, 0, len(m.stepFactor))
	hists := make(map[string]histogramSnapshot, len(m.stepFactor))
	for endpoint, h := range m.stepFactor {
		endpoints = append(endpoints, endpoint)
		hists[endpoint] = h.snapshot()
	}
	m.mu.RUnlock()
	sort.Strings(keys)
	sort.Strings(endpoints)
	sb.WriteString("# HELP loki_vl_proxy_step_adjusted_total Range metric answers the proxy gave at a raised step (-range-metric-step-mode), by endpoint, mode and reason: the flag of the read bound the requested step passed, or range-metric-min-step for the floor.\n")
	sb.WriteString("# TYPE loki_vl_proxy_step_adjusted_total counter\n")
	for _, key := range keys {
		parts := strings.SplitN(key, metricKeySep, 3)
		if len(parts) != 3 {
			continue
		}
		fmt.Fprintf(sb, "loki_vl_proxy_step_adjusted_total{endpoint=%q,mode=%q,reason=%q} %d\n", parts[0], parts[1], parts[2], counts[key])
	}
	sb.WriteString("# HELP loki_vl_proxy_step_adjust_factor Effective step divided by the requested step of the answers given at a raised step.\n")
	sb.WriteString("# TYPE loki_vl_proxy_step_adjust_factor histogram\n")
	for _, endpoint := range endpoints {
		writeHistogramSeries(sb, "loki_vl_proxy_step_adjust_factor", fmt.Sprintf("endpoint=%q", endpoint), hists[endpoint])
	}
}
