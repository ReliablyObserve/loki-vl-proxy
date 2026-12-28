package proxy

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	_ "net/http/pprof"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/capability"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/clientauth"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/observability"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/singleflight"
)

// jsonBufPool pools bytes.Buffer for JSON encoding to reduce allocations.
// Capped at 64KB before returning to prevent pool bloat from large responses.
const maxPooledBufSize = 64 * 1024

// compat cache capture buffers are pooled separately because large query_range
// misses can otherwise spend most heap growth on append churn before the entry
// is even admitted to cache.
const (
	maxPooledCompatCaptureBufSize = 64 * 1024
	defaultCompatCaptureBufSize   = 32 * 1024
)

const (
	patternDedupSourceMemory = "mem"
	patternDedupSourceDisk   = "disk"
	patternDedupSourcePeer   = "peer"
)

var jsonBufPool = sync.Pool{
	New: func() interface{} {
		return bytes.NewBuffer(make([]byte, 0, 4096))
	},
}

type pooledCompatCaptureBuf struct {
	data []byte
}

var compatCaptureBufPool = sync.Pool{
	New: func() interface{} {
		return &pooledCompatCaptureBuf{data: make([]byte, 0, defaultCompatCaptureBufSize)}
	},
}

// v3: a keep with matchers, several keeps, and a keep ahead of a parser answer Loki's labels and entries
// (semantics/keep-names-and-matchers).
const keepMetadataProjectionResponseVersion = "@keep-metadata-projection-v3:"

// jsonLineErrorLabelsResponseVersion fences the answers of a log query whose | json stage marks the lines it cannot
// parse with Loki's __error__ and __error_details__ (log_parse_error_labels.go).
const jsonLineErrorLabelsResponseVersion = "@json-line-error-labels-v1:"

// keepMetadataProjectionResponseKeyVersion fences pre-fix keep replies in
// local and peer-fed response caches and in the log window fragments
// (newLogQueryShape). The projection can affect any mapped field name, so the
// namespace covers all keep stages. v2: a name_extracted label the keep does
// not name is left out, and a range aggregation over a keep is grouped by the
// kept labels.
//
// The screen reads a `|`, then blanks or comments, then keep in any case (and U+212A for the k), then a blank or a
// comment: every spelling the parser reads as a keep stage with arguments (`| KEEP a`, `|keep#c` + line break + `a`),
// and a quoted text that looks like one.
func keepMetadataProjectionResponseKeyVersion(query string) string {
	if keepStageIn(query) {
		return keepMetadataProjectionResponseVersion
	}
	return ""
}

const ipLabelFilterResponseVersion = "@ip-label-filter-v5:"

// ipLabelFilterResponseKeyVersion fences the replies cached before an ip()
// label filter answered like Loki in local and peer-fed response caches: v1
// before an absent label matched neither operator, v2 before the `| json` and
// `| logfmt` metric plans compared the label with the text ip(...) and so
// answered no series, v3 before an IPv4 pattern read a value with an address
// inside other text ("1.2.3.4:443"), v4 before an IPv4 address after a run
// of dots that a digit or a dot precedes ("0..1.2.3.4") stopped matching, in
// label and line filters alike, and v5 before an IPv4 address was found where
// Loki's scan finds it after hex digits and colons ("X0:1.2.3.0" matches,
// "1:a1.2.3.0" does not).
//
// Every query and query_range request builds this key: a query without the
// text ip in any case skips the scan. ip is read in any case (`IP(`, `Ip (`, and U+0130 for the i): the parser
// lower cases a function word before it looks it up.
func ipLabelFilterResponseKeyVersion(query string) string {
	if ipFilterIn(query, spelledOtherwise(query)) {
		return ipLabelFilterResponseVersion
	}
	return ""
}

const repeatedLabelFilterResponseVersion = "@repeated-label-filters-v1:"

// repeatedLabelFilterResponseKeyVersion fences the replies cached before every label filter of a query applied
// where it stands: a later filter on a label replaced the earlier one, so a query with two label filter stages
// answered other lines than Loki does. A query with fewer than two stages cannot repeat a filter.
func repeatedLabelFilterResponseKeyVersion(query string) string {
	if repeatedLabelFilterStages(query) {
		return repeatedLabelFilterResponseVersion
	}
	return ""
}

// marshalJSON encodes v to JSON using a pooled buffer, then writes to w.
// Reduces allocations vs json.NewEncoder(w).Encode() by reusing buffers.
func marshalJSON(w http.ResponseWriter, v interface{}) {
	buf := jsonBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer releaseJSONBuffer(buf)

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(buf).Encode(v); err != nil {
		// Fallback: encode directly (shouldn't happen for our types)
		json.NewEncoder(w).Encode(v)
	} else {
		w.Write(buf.Bytes())
	}
}

// TenantMapping maps a string org ID to VL's numeric AccountID and ProjectID.
type TenantMapping struct {
	AccountID string `json:"account_id" yaml:"account_id"`
	ProjectID string `json:"project_id" yaml:"project_id"`
}

type TailMode string

const (
	TailModeAuto      TailMode = "auto"
	TailModeNative    TailMode = "native"
	TailModeSynthetic TailMode = "synthetic"
)

type Config struct {
	BackendURL       string
	RulerBackendURL  string
	AlertsBackendURL string
	Cache            *cache.Cache
	CompatCache      *cache.Cache
	// IndexStore is the index layer's store (index_store.go), nil when off.
	IndexStore *cache.Cache
	// LogOrderIndexField selects an existing numeric VL field for shadow observations only.
	LogOrderIndexField      string
	LogOrderSourceField     string
	LogOrderArchive         string
	LogOrderArchiveSHA256   string
	LogOrderJSONField       string
	LogOrderMetricSince     string
	LogOrderMetadata        bool
	LogOrderHistory         bool
	LogOrderHistoryMaxPages int
	// IndexStoreTenantMaxBytes caps the index store bytes one tenant may
	// take on a replica (DefaultIndexStoreTenantMaxBytes when 0).
	IndexStoreTenantMaxBytes int64
	// IndexStoreUnavailable reports an index store whose disk file could not
	// be opened (loki_vl_proxy_index_store_unavailable 1); the store is off.
	IndexStoreUnavailable bool
	LogLevel              string
	MaxConcurrent         int           // max concurrent backend queries (0=unlimited)
	RatePerSecond         float64       // per-client rate limit (0=unlimited)
	RateBurst             int           // per-client burst size
	CBFailThreshold       int           // circuit breaker: failures within window before opening
	CBOpenDuration        time.Duration // circuit breaker: how long to stay open before probing
	CBWindowDuration      time.Duration // circuit breaker: sliding window for failure counting (default 30s)
	CoalescerDisabled     bool          // disable singleflight coalescing; every request makes its own backend call
	// ErrorCache configures request flights and the error cache (error_flights.go).
	ErrorCache ErrorCacheConfig
	// VLRefusalPredictionDisabled sends every call, even one the detected
	// VictoriaLogs release refuses before reading data (vl_refusal.go).
	VLRefusalPredictionDisabled bool
	// BuildVersion names the proxy build; peers share held VictoriaLogs
	// refusals only between replicas of the same build.
	BuildVersion string
	TenantMap    map[string]TenantMapping // string org ID → VL account/project
	// TenantMapFile is the -tenant-map-file path. A configured file keeps the
	// proxy routing on X-Scope-OrgID even while the file holds no entry (see
	// tenantHeaderIgnored).
	TenantMapFile       string
	TenantLabel         string // VL field name for label-based tenant routing (alternative to AccountID/ProjectID headers)
	AuthEnabled         bool
	RequireTenantHeader bool
	AllowGlobalTenant   bool
	// StrictTenantRouting serves only tenants listed in TenantMap in native mode
	// (-tenant.numeric-passthrough=false). The zero value keeps Loki-style routing.
	StrictTenantRouting bool
	ForwardTenantHeader bool // forward per-tenant X-Scope-OrgID to upstream (safe for VL, needed for Victoria Lakehouse)

	// Grafana datasource compatibility
	MaxLines int // entries of a log query that sends no limit (0 = DefaultMaxLines, Loki's 100)
	// RangeMetricRowLimit caps the number of log rows fetched per collectRangeMetricSamples
	// call used by manual range-metric compatibility (rate, count_over_time, etc.).
	// 0 means use the built-in default of 1,000,000. Lower values bound memory at the cost
	// of potential result truncation for very high-cardinality queries.
	RangeMetricRowLimit int
	// OrderedJSONMetricMaxBytes caps the raw rows response read and the response
	// built by the ordered JSON metric evaluator. 0 means 1 GiB.
	OrderedJSONMetricMaxBytes int64
	// OrderedJSONMetricMaxSamples caps the samples a proxy-evaluated metric answer holds. 0 means 10,000,000;
	// the effective cap is also bounded by the runtime memory limit (see effectiveMetricSampleLimit).
	OrderedJSONMetricMaxSamples int64
	// LabelFilterRefillMaxPages is how many more pages of rows a log query
	// reads when a Loki label filter dropped rows VictoriaLogs matched
	// (-label-filter-refill-max-pages). 0 reads none: such a page can come
	// back with fewer lines than the limit.
	LabelFilterRefillMaxPages int
	ForwardHeaders            []string          // HTTP headers to forward from client to VL backend
	ForwardCookies            []string          // Cookie names to forward from client to VL backend
	BackendHeaders            map[string]string // static headers to add to all VL requests
	BackendBasicAuth          string            // "user:password" for VL backend basic auth
	BackendCompression        string            // upstream HTTP compression preference: auto, gzip, zstd, none
	// ClientResponseCompression controls downstream client-facing response
	// compression policy used by the compatibility cache hit path.
	ClientResponseCompression string
	// ClientResponseCompressionMinBytes is the downstream compression threshold
	// before the proxy spends CPU compressing a response.
	ClientResponseCompressionMinBytes int
	BackendTimeout                    time.Duration // bounded timeout for non-streaming backend requests
	BackendTLSSkip                    bool          // skip TLS verification for VL backend
	// BackendReadBufferSize is the per-connection read buffer size for VL HTTP responses.
	// Default 65536 (64 KB) — larger buffers reduce syscall count for multi-KB responses.
	// Set to 0 to use the Go default (4096).
	BackendReadBufferSize int `yaml:"backend_read_buffer_size"`
	// BackendWriteBufferSize is the per-connection write buffer size for VL HTTP requests.
	// Default 65536 (64 KB).
	// Set to 0 to use the Go default (4096).
	BackendWriteBufferSize int `yaml:"backend_write_buffer_size"`
	// BackendMinVersion defines the minimum VictoriaLogs version considered
	// fully supported at startup compatibility check time.
	BackendMinVersion string
	// BackendAllowUnsupportedVersion allows startup to continue when detected
	// backend version is lower than BackendMinVersion. Use at your own risk.
	BackendAllowUnsupportedVersion bool
	// BackendVersionURL is a VictoriaLogs /metrics URL the release is read from instead of the backend's (behind
	// vmauth the backend's is vmauth's own); BackendVersionBasicAuth ("user:password") is sent to that URL only.
	BackendVersionURL       string
	BackendVersionBasicAuth string
	// BackendVersion is the release the operator declares; it enables only the gates a feature probe confirms.
	BackendVersion string
	// BackendVersionCheckTimeout bounds startup backend version checks.
	BackendVersionCheckTimeout time.Duration
	// BackendVersionReprobeInterval is how often the capability loop reads the VictoriaLogs release and probes the
	// gates again (StartBackendCapabilityLoop); zero starts no loop. A release not yet known is retried on traffic
	// every five minutes whatever this is.
	BackendVersionReprobeInterval time.Duration
	// BackendFeatureProbesDisabled turns the gates' feature probes off: the gates are decided from the release alone.
	BackendFeatureProbesDisabled bool
	// FlagScreenAskAfter asks the unflagged answer of a flag screen after the screen's count, and the handlers' answer
	// of a without aggregation over a bare logfmt after its line count, never beside them, and reads a wrapped flagged
	// range query's first window before its screen, not beside it: the VictoriaLogs requests a request sends then do
	// not depend on scheduling (replays of recorded requests).
	FlagScreenAskAfter bool
	// StoresOnRequestPath runs every cache store that would run beside a request on the request's own path, as when
	// every store slot is busy: whether a later part of the request (the second operand of a binary operation) reads
	// the steps an earlier one stored then does not depend on scheduling (replays of recorded requests).
	StoresOnRequestPath bool
	// StoresHeldUntilWait keeps every such store from running until WaitOffRequestPathStores: a later part of a
	// request never reads what an earlier one has yet to store (the other order of StoresOnRequestPath, for replays).
	StoresHeldUntilWait bool
	// BackendVersionStrict, when true, promotes /health unreachability, non-2xx
	// responses, and missing/sub-min backend semver to a hard startup error
	// from ValidateBackendVersionCompatibility. Default false preserves the
	// historical soft (warn-and-continue) behavior.
	BackendVersionStrict bool
	DerivedFields        []DerivedField // derived fields for trace/link extraction
	StreamResponse       bool           // stream responses via chunked transfer (default: false)
	// BackendDefaultMsgValue is the VictoriaLogs -defaultMsgValue when it is not
	// the built-in "missing _msg field; ..." text. Rows whose _msg is empty or
	// this placeholder have their log line rebuilt from the row's fields.
	BackendDefaultMsgValue string
	// JSONLineFieldsAsLineKeys reads every stored field of a row whose _msg is
	// VictoriaLogs' missing-message placeholder as a key of the row's JSON line
	// (-json-line-fields-as-line-keys): a JSON line pushed to VictoriaLogs' Loki
	// push route without disable_message_parsing=1. Off by default: it hides
	// structured metadata pushed beside such a line.
	JSONLineFieldsAsLineKeys bool
	// EmitStructuredMetadata enables Loki 3-tuple stream values [ts, line, metadata].
	// Disabled by default for conservative datasource compatibility.
	EmitStructuredMetadata bool
	// DisableDetectedLevelBodyScan limits detected_level to stored level fields
	// (stream fields, level-like fields, severity_number) with an "unknown"
	// fallback, skipping the per-row scan of the line body. Zero value keeps
	// Loki's full derivation.
	DisableDetectedLevelBodyScan bool
	// ServiceNameStreamLabelOnly is the operator's statement that VictoriaLogs stores service_name only as a stream
	// label (if at all) and service.name never as a regular field of a row whose stream has a service.name label:
	// a positive service_name selector matcher then also sends the stream filter of the streams that can hold its
	// rows (translate.ServiceNameStreamFilter). Zero value: the derivation's filter alone.
	ServiceNameStreamLabelOnly bool
	// StructuredMetadataSeriesIdentity is the operator's statement that every stored field of a row that is not a
	// stream field is its structured metadata: a metric query's series are then Loki's, a series per stream and
	// structured-metadata set (metadata_series.go). Zero value: a series per stream.
	StructuredMetadataSeriesIdentity bool
	// StreamedAnswerWriteTimeout is the lifetime of a streamed answer from the request's start, and with
	// -backend-max-buffered-response-bytes its minimum pace (answer_stream.go); the binary sets it to
	// -http-write-timeout. Zero, with no request deadline: no answer streams.
	StreamedAnswerWriteTimeout time.Duration
	// MetadataSeriesMaxReadRows bounds the rows of one VictoriaLogs read that takes the identity: a read
	// over it is sent in slices of its buckets (metadata_series.go). Zero: the default, 250000; negative: no slices.
	MetadataSeriesMaxReadRows int
	// ServiceNameStreamRoute turns on the automatic service_name stream filter (service_name_route.go): a log query
	// read narrowed to the streams that can hold its service, kept only when a VictoriaLogs read beside it finds no
	// row the narrowing leaves out. -service-name-stream-route, off by default (as the zero value).
	ServiceNameStreamRoute bool
	// ServiceNameStreamRouteMinWindow is the shortest read window the automatic route narrows (0: every window).
	ServiceNameStreamRouteMinWindow time.Duration
	// ServiceNameStreamRouteViolationTTL is how long a found row the narrowing leaves out keeps a tenant's service on
	// the derived filter alone (0: not remembered).
	ServiceNameStreamRouteViolationTTL time.Duration
	// TranslateShadowSample is the share (0-1) of the string translator's cache misses that the typed lowering
	// also translates in the background to be compared with it (see lowering_shadow.go). 0 turns it off.
	TranslateShadowSample float64
	// DisableQueryPlanLowering turns off serving the queries the typed lowering covers natively (log queries with a
	// stream selector, line, pattern and label filters, no parser) from it: they are then translated by the string
	// translator, as before. Zero value serves them from the lowering (see query_lowering.go).
	DisableQueryPlanLowering bool
	// QueryStatsMode chooses the accounting of the data.stats object of query, query_range and volume answers:
	// "loki" (the default, also for "") emulates Loki's numbers, "victorialogs" reports what the proxy measured
	// (query_stats_loki.go).
	QueryStatsMode string
	// QueryStatsExactMetricBytes makes a metric query's totalBytesProcessed exact: the line bytes of its stream
	// selector over its window, read from VictoriaLogs with a volume request next to the query (about six times the
	// VictoriaLogs time of a count). Off by default: the bytes are estimated from the selector's mean line size.
	QueryStatsExactMetricBytes bool
	// QueryStatsExactLogLines makes a log query's totalLinesProcessed exact in Loki's accounting: when the panel's
	// count answer is not held and the query fills its limit or filters lines, the lines of its stream selector over
	// the pieces Loki reads are counted by VictoriaLogs (one timestamp-only count request per log query cache
	// miss). Off by default: the lines are estimated from the answer.
	QueryStatsExactLogLines bool
	// PatternsEnabled controls /loki/api/v1/patterns availability.
	// Nil defaults to true for backward compatibility.
	PatternsEnabled *bool
	// DeleteAPIEnabled registers /loki/api/v1/delete, which forwards to
	// VictoriaLogs. False (the zero value) leaves the path unregistered, so it
	// answers 404 like Loki with deletion disabled. True requires
	// DeleteAPIAuthToken: every delete request must carry it (New refuses the
	// configuration without one).
	DeleteAPIEnabled bool
	// DeleteAPIAuthToken is the delete API's own credential (X-Delete-Token or
	// Authorization: Bearer); it plays no part on the admin routes.
	DeleteAPIAuthToken string
	// DeleteTombstones hides the rows of a running VictoriaLogs delete task from
	// the tenant's reads, as Loki filters them out of its reads while the
	// request is pending (delete_tombstones.go). It needs DeleteAPIEnabled.
	DeleteTombstones bool
	// DeleteTombstoneSyncInterval is how often a replica reads VictoriaLogs'
	// active delete tasks: 0 (unset) is DefaultDeleteTombstoneSyncInterval,
	// a negative value never (deleteTombstoneSyncIntervalOf).
	DeleteTombstoneSyncInterval time.Duration
	// DeleteTombstoneMaxAge bounds a tombstone whose task is never seen to end.
	DeleteTombstoneMaxAge time.Duration
	// PatternsAutodetectFromQueries passively extracts patterns from successful
	// log query/query_range responses and warms /patterns cache entries.
	PatternsAutodetectFromQueries bool
	// PatternsCounts answers /patterns from VictoriaLogs' counts of every line in the range (patternsFromCounts)
	// rather than from a sample of lines.
	PatternsCounts bool
	// PatternsExactMaxLines is the most lines of a request's range /patterns reads from VictoriaLogs to mine Loki's
	// patterns exactly (patternsFromLines); a range with more lines is counted (PatternsCounts). 0 turns it off.
	PatternsExactMaxLines int
	// PatternsStateMaxBytes is the memory the /patterns state of all tenants may hold (patternStateStore); 0 turns
	// the state off. PatternsStateStreamIdle is how long a stream may read no line before its clusters are kept as
	// their patterns and samples alone.
	PatternsStateMaxBytes   int64
	PatternsStateStreamIdle time.Duration
	// PatternsStateMaxBuildLines is the most lines over the retention a selector's state is built from in the
	// background when they are more than PatternsExactMaxLines; 0 builds none.
	PatternsStateMaxBuildLines int
	// PatternsOwnerForwardTimeout is how long a peer waits for the state owner's answer to a forwarded /patterns
	// request (0: DefaultPatternsOwnerForwardTimeout); PatternsOwnerForwardMargin is the part of a request's
	// deadline kept for answering locally (patternsForwardBudget).
	PatternsOwnerForwardTimeout time.Duration
	PatternsOwnerForwardMargin  time.Duration
	// FleetFlight configures the fleet single flight for cold query and query_range keys (fleet_flight.go).
	FleetFlight FleetFlightConfig
	// PatternsFullRange answers a /patterns range longer than Loki's pattern retention (3h) over all of it: the
	// patterns the state answers, their samples before the state's counted from VictoriaLogs (addPatternHistory).
	// Off, such a range has the retention's samples alone, as Loki's.
	PatternsFullRange bool
	// PatternsTrainHorizon is how far back a selector's pattern state starts training (-patterns-train-horizon);
	// at least Loki's retention (3h), 0 uses DefaultPatternsTrainHorizon.
	PatternsTrainHorizon time.Duration
	// PatternsLokiRetainFor and PatternsLokiMaxChunkAge mirror Loki's pattern_ingester retain_for and max_chunk_age
	// (-patterns-loki-retain-for, -patterns-loki-max-chunk-age); 0 is Loki's default (3h, 1h).
	PatternsLokiRetainFor   time.Duration
	PatternsLokiMaxChunkAge time.Duration
	// PatternsSelectorScope mines a selector's /patterns lines with one miner per level across all its streams,
	// rather than Loki's one per stream and level: streams that each hold a few lines (a stream label that changes
	// per line, a short-lived pod) then share patterns. Off is Loki's answer.
	PatternsSelectorScope bool

	// ExactParserSeriesIdentity names the series of a metric over a
	// dynamic-key parser (`| json`, `| logfmt`) with the labels that parser
	// extracted, as Loki does, at the cost of evaluating the query from rows.
	// Captures of `| regexp` and `| pattern` are always part of the identity.
	ExactParserSeriesIdentity bool
	// AlignQueriesWithStep moves the bounds of a metric query_range request
	// down to multiples of its step, as Loki's step-align middleware does
	// under query_range.align_queries_with_step (alignToStepMiddleware). The
	// -align-queries-with-step flag defaults to true.
	AlignQueriesWithStep bool
	// RangeMetricStepMode is -range-metric-step-mode: adaptive (the default, also ""), floor or off
	// (step_adapt.go). RangeMetricMinStep and RangeMetricMaxStep are -range-metric-min-step and
	// -range-metric-max-step (0: none); RangeMetricStepBudgetBytes is -range-metric-step-budget-bytes (0: half of
	// -backend-max-buffered-response-bytes); RangeMetricMaxPointsPerSeries is -range-metric-max-points-per-series
	// (0: 11,000, the bucket bound of a read).
	RangeMetricStepMode           string
	RangeMetricMinStep            time.Duration
	RangeMetricMaxStep            time.Duration
	RangeMetricStepBudgetBytes    int64
	RangeMetricMaxPointsPerSeries int
	// PatternsCustom is a static list of patterns always prepended to
	// /loki/api/v1/patterns responses.
	PatternsCustom []string
	// Query range windowing/cache options.
	// When enabled, eligible log query_range requests are split into time windows,
	// fetched with bounded parallelism, and merged in Loki-compatible direction order.
	QueryRangeWindowingEnabled      bool
	QueryRangeSplitInterval         time.Duration
	QueryRangeMaxParallel           int
	QueryRangeAdaptiveParallel      bool
	QueryRangeParallelMin           int
	QueryRangeParallelMax           int
	QueryRangeLatencyTarget         time.Duration
	QueryRangeLatencyBackoff        time.Duration
	QueryRangeAdaptiveCooldown      time.Duration
	QueryRangeErrorBackoffThreshold float64
	QueryRangeFreshness             time.Duration
	QueryRangeRecentCacheTTL        time.Duration
	QueryRangeHistoryCacheTTL       time.Duration
	QueryRangePrefilterIndexStats   bool
	QueryRangePrefilterMinWindows   int
	// QueryRangeSpanMax is the longest time range one VictoriaLogs read covers
	// for several uncached windows of a sparse windowed log query (one read
	// instead of one per window, and no /hits prefilter). 0 reads every window
	// on its own as before.
	QueryRangeSpanMax               time.Duration
	QueryRangeStreamAwareBatching   bool
	QueryRangeExpensiveHitThreshold int64
	QueryRangeExpensiveMaxParallel  int
	QueryRangeAlignWindows          bool
	// QueryRangeExtentCache answers the stats_query_range calls of metric
	// query_range requests from buckets read before (stats_extent_cache.go).
	QueryRangeExtentCache bool
	// QueryRangeExtentCacheTTL is how long kept buckets are reused, from
	// their oldest read; 0 keeps none.
	QueryRangeExtentCacheTTL time.Duration
	// ParseRiskProbeCacheTTL is how long a window found free of parse-risk
	// lines (and a window's level-presence mask) is remembered, from the
	// check of its oldest part; 0 selects the default (1h), a negative value
	// remembers nothing.
	ParseRiskProbeCacheTTL time.Duration
	// ParseRiskProbeSettle is the age under which a part of a window is
	// never remembered and is probed on every request; 0 selects the default
	// (5m), a negative value remembers every part.
	ParseRiskProbeSettle               time.Duration
	QueryRangeWindowTimeout            time.Duration
	QueryRangePartialResponses         bool
	QueryRangeBackgroundWarm           bool
	QueryRangeBackgroundWarmMaxWindows int
	// RecentTailRefreshEnabled enables near-now cache freshness bypass for selected endpoints.
	// When enabled, stale cache hits near current time are bypassed so the proxy refetches
	// latest data while still caching historical ranges.
	RecentTailRefreshEnabled bool
	// RecentTailRefreshWindow defines how close query end time must be to "now" to be
	// considered near-now for freshness bypass.
	RecentTailRefreshWindow time.Duration
	// RecentTailRefreshMaxStaleness defines max acceptable cache age for near-now requests.
	// Older cache hits are bypassed and recomputed.
	RecentTailRefreshMaxStaleness time.Duration

	// Label cache
	// LabelCacheTTL overrides the default TTL for /labels and /label/{name}/values
	// cache entries. Defaults to 5 minutes when unset. Keep-warm interval and skip
	// threshold are derived automatically from this value.
	LabelCacheTTL time.Duration
	// AnswerCacheTTLs shortens the built-in TTL of Loki answer classes
	// (AnswerCacheTTLClasses, keyed by class): 0 or a missing class keeps the
	// built-in TTL; a value longer than the built-in TTL, a negative value or
	// an unknown class makes New fail. A shortened class's shared-tier keys
	// carry its TTL (answerTTLKeyFence).
	AnswerCacheTTLs map[string]time.Duration
	// AnswerCacheSettledTTLs lengthens the TTL of a Loki answer class's
	// settled answers: those of a request whose window ended more than the
	// class's freshness boundary before now (answerSettledBoundary). 0, a
	// missing class or a value equal to the near-now TTL keeps today's
	// behaviour. A negative value, one shorter than the near-now TTL or one
	// above AnswerCacheSettledTTLCeiling makes New fail. Settled entries are
	// stored under keys that carry the TTL, the boundary, the delete quiet
	// period, the tenant's delete epoch and the routing scope
	// (settledAnswerFence).
	AnswerCacheSettledTTLs map[string]time.Duration
	// AnswerCacheSettledDeleteQuiet is how long after a delete request a
	// tenant's answers are cached as near-now answers (0 uses
	// DefaultAnswerSettledDeleteQuiet). A value outside
	// AnswerSettledDeleteQuietMin to AnswerSettledDeleteQuietMax makes New fail.
	AnswerCacheSettledDeleteQuiet time.Duration
	// WarmupMaxJitter is the upper bound of the random delay added before the
	// startup label cache warmup begins. Spreading the delay across a fleet of
	// proxies (all restarting at once) prevents a thundering-herd of concurrent
	// wide-range stream_field_names queries hitting VL simultaneously.
	// Default 0 (no jitter). Recommended: 5–15s for fleets of ≥3 instances.
	WarmupMaxJitter time.Duration
	// DisableLabelsCacheWarm turns off the startup warm-up and the background
	// keep-warm refresh of the labels cache (-labels-cache-warm=false). Label
	// requests are still cached and served; only the proactive scans stop.
	DisableLabelsCacheWarm bool
	// CacheShutdownFlushTimeout bounds the restart hand-over a graceful
	// Shutdown writes to the response cache's disk tier: the memory tier's
	// recency order and hit counts, the records the disk lacks, and the
	// restorable memory-only answers (up to CacheStartupWarmBytes). 0 (the
	// default) writes none.
	CacheShutdownFlushTimeout time.Duration
	// CacheStartupWarmBytes is the most bytes Init's warm-up loads into the
	// memory tier from the hand-over a previous graceful shutdown left; /ready
	// answers 503 until it finishes or CacheStartupWarmTimeout passes. 0 (the
	// default) loads none.
	CacheStartupWarmBytes   int64
	CacheStartupWarmTimeout time.Duration
	// CacheHandoverScope returns the build and configuration identity:
	// memory-only answers are restored only by a process with the same scope.
	// It is called at most once, by the warm-up or the flush (off the start-up
	// path, as computing it can read the executable); nil or "" restores none.
	CacheHandoverScope func() string
	// CacheStartupPeerRestore lets the start-up warm-up pull the entries this
	// replica owns or replicates from its peers when it has nothing local to
	// warm from (no hand-over, an empty or no disk tier): within
	// CacheStartupWarmBytes and CacheStartupWarmTimeout, so only when the
	// warm-up is on (cache_handover.go). CacheStartupPeerRestoreConcurrency
	// is the peers streamed from at once (0: the default).
	CacheStartupPeerRestore            bool
	CacheStartupPeerRestoreConcurrency int
	// CacheStartupPeerRestoreMaxBytesPS caps the bytes per second the peer
	// restore reads from all its streams (0: none).
	CacheStartupPeerRestoreMaxBytesPS int64

	// LogQLDottedNames is -logql-dotted-names: "auto" (default: reject in the
	// Loki-compatible profile, accept otherwise), "reject" (Loki's parse error
	// for a dotted name in LogQL) or "accept" (translate it to the dotted
	// VictoriaLogs field). It also picks the detected_fields name of a dotted
	// JSON key: Loki's sanitized name when rejected, the stored name otherwise.
	LogQLDottedNames string
	// LabelBrowseExtensions is -label-browse-extensions: "auto" (default: on
	// outside the Loki-compatible profile or with LabelValuesIndexedCache),
	// "on" or "off" for limit/offset/search on the label endpoints.
	LabelBrowseExtensions string
	// DisableErrorMessageField is -error-response-message-field=false. It is
	// ignored: error bodies are Loki's text/plain message, with no JSON
	// envelope to carry a message field. It stays so configurations that set
	// the flag keep starting.
	DisableErrorMessageField bool

	// Label translation
	LabelStyle        LabelStyle        // how to translate VL field names to Loki labels
	MetadataFieldMode MetadataFieldMode // how to expose non-label VL fields through field-oriented APIs
	// FieldMappingLabelMode selects the names of mapped fields that label
	// listings show: original (default, also empty), alias or both.
	FieldMappingLabelMode FieldMappingLabelMode
	FieldMappings         []FieldMapping // custom VL↔Loki field name mappings
	// FieldValueTranslation is the JSON table of -field-value-translation: for a field, the canonical value of each
	// alias, applied to the values of the queries (see field_value_translation.go). Empty: no translation.
	FieldValueTranslation string
	TranslateOTel         *bool

	// Stream optimization
	StreamFields []string // VL _stream_fields labels — use native stream selectors for these (faster)
	// ExtraLabelFields extends the auto-discovered label surface with explicit VL field names.
	// Values may be dotted or underscore aliases; they are normalized to VL-native names.
	ExtraLabelFields []string
	// LabelValuesIndexedCache enables indexed browsing for /label/{name}/values.
	// When enabled, empty-query browsing can return a hot subset first, with optional offset/limit/search.
	LabelValuesIndexedCache bool
	// LabelValuesHotLimit is the default number of values returned for empty-query browsing
	// when LabelValuesIndexedCache is enabled and request limit is not provided.
	LabelValuesHotLimit int
	// LabelValuesIndexMaxEntries caps in-memory indexed values per tenant+label.
	LabelValuesIndexMaxEntries int
	// LabelValuesIndexPersistPath enables periodic/final persistence of label-values index snapshots.
	// Empty disables disk persistence.
	LabelValuesIndexPersistPath string
	// LabelValuesIndexPersistInterval controls periodic snapshot persistence interval.
	LabelValuesIndexPersistInterval time.Duration
	// LabelValuesIndexStartupStale marks on-disk snapshots older than this threshold as stale.
	// Stale snapshots trigger peer warm fallback before serving.
	LabelValuesIndexStartupStale time.Duration
	// LabelValuesIndexPeerWarmTimeout bounds startup peer warm attempts when disk is stale/missing.
	LabelValuesIndexPeerWarmTimeout time.Duration
	// PatternsPersistPath enables periodic/final persistence of generated /patterns cache snapshots.
	// Empty disables disk persistence.
	PatternsPersistPath string
	// PatternsPersistInterval controls periodic snapshot persistence interval.
	PatternsPersistInterval time.Duration
	// PatternsStartupStale marks on-disk pattern snapshots older than this threshold as stale.
	// Stale snapshots trigger peer warm fallback before serving.
	PatternsStartupStale time.Duration
	// PatternsPeerWarmTimeout bounds startup peer warm attempts when disk is stale/missing.
	PatternsPeerWarmTimeout time.Duration

	// Peer cache (fleet distribution)
	PeerCache     *cache.PeerCache // optional peer cache for distributed fleet
	PeerAuthToken string
	// CacheKeySecret (-cache-key-secret) keys the digests of credentials in
	// cache keys (credential_digest.go). Empty: a key derived from
	// PeerAuthToken, else a random key per process.
	CacheKeySecret string
	// PeerInsecureIPAllowlist, when true, falls back to source-IP membership
	// check on /_cache/* endpoints if no token is provided. Default false:
	// requests without a valid X-Peer-Token are rejected with 401. Operators
	// who want the legacy IP-only behavior must opt in explicitly via
	// --peer-insecure-ip-allowlist=true.
	PeerInsecureIPAllowlist bool

	// Cold storage backend (Victoria Lakehouse)
	ColdBackend ColdBackendConfig

	// Admin/debug endpoints
	RegisterInstrumentation *bool
	EnablePprof             bool
	EnableQueryAnalytics    bool // Detailed counters and protected query history.
	BasicQueryAnalytics     bool // Aggregate counters only.
	Tracing                 TraceConfig
	AdminAuthToken          string

	// Tail/WebSocket hardening
	TailAllowedOrigins []string
	TailMode           TailMode
	// TailBackendRetryWindow (-tail.backend-retry-window) is how long a live
	// tail keeps its client connected while VictoriaLogs fails for a reason a
	// retry can fix, reopening the stream or polling again with a backoff.
	// Zero (the library default; the flag defaults to 30s) closes the tail
	// with Loki's 1011 on the first failed call.
	TailBackendRetryWindow time.Duration
	// TailSettleDelay (-tail.settle-delay) is how far behind now a live tail
	// reads (tailSettleDelay); 0 selects the default (5s), a negative value
	// reads up to now.
	TailSettleDelay time.Duration
	// StatsMemoryMaxParts caps the number of bucket ranges after a fixed memory refusal. Zero disables splitting.
	StatsMemoryMaxParts int

	// BackendRetryAttempts (-backend-retry-attempts) is how many times a
	// VictoriaLogs read that failed for a reason a retry can fix (a refused or
	// reset connection, a 429, 502, 503 or 504 answer) is sent again before
	// its answer is returned. Zero (the library default; the flag defaults to
	// 2) sends every read once. BackendRetryMaxWait bounds the time one call
	// spends waiting between tries; BackendRetryBudgetRatio is the retries a
	// replica earns per call (a sustained failure is retried for at most that
	// fraction of the calls).
	BackendRetryAttempts    int
	BackendRetryMaxWait     time.Duration
	BackendRetryBudgetRatio float64

	// ClientAuth authenticates callers (-server.auth-users-file); nil leaves
	// the read API open, as without it. WithClientAuth puts it in front of a
	// listener's mux.
	ClientAuth *clientauth.Authenticator

	// Metrics/export hardening
	MetricsMaxTenants            int
	MetricsMaxClients            int
	MetricsTrustProxyHeaders     bool
	MetricsExportSensitiveLabels bool
	MetricsMaxConcurrency        int
	// MetricsDurationBuckets are the bounds, in seconds, of the duration histograms
	// (-metrics.duration-buckets); empty means metrics.DefaultDurationBuckets.
	MetricsDurationBuckets []float64

	// LogRequestSampleRate controls per-request access log sampling for successful (2xx)
	// requests. 0 or 1 logs every request (default). N > 1 logs 1 in every N requests,
	// skipping the expensive log-attribute assembly for the rest.
	// 4xx/5xx requests are always logged regardless of this setting.
	LogRequestSampleRate int

	LogStatsInterval time.Duration
	LogRateThreshold int

	// Tenant limits runtime exposure.
	// TenantLimitsAllowPublish controls which fields are exposed by
	// /config/tenant/v1/limits and /loki/api/v1/drilldown-limits.
	// If empty, default Loki-compatible allowlist is used.
	TenantLimitsAllowPublish []string
	// TenantDefaultLimits overrides Loki limits for every tenant. The query
	// limits it sets (max_query_series, max_entries_limit_per_query,
	// max_query_length, max_query_lookback, max_query_range, query_timeout)
	// are enforced as well as published.
	TenantDefaultLimits map[string]any
	// TenantLimits overrides Loki limits per tenant, keyed by X-Scope-OrgID,
	// above TenantDefaultLimits; enforced like TenantDefaultLimits.
	TenantLimits map[string]map[string]any
	// MaxEntriesLimitCap lowers a log query limit above
	// max_entries_limit_per_query to that value instead of rejecting it with
	// Loki's 400 (the proxy's behaviour before per-tenant limits).
	MaxEntriesLimitCap bool
	// NumericFilterGuardMaxQueryBytes bounds the text of a log query written with the guarded numeric form
	// (-numeric-filter-guard-max-query-bytes, 0 = lower.DefaultNumericGuardMaxQueryBytes).
	NumericFilterGuardMaxQueryBytes int
	// The first-slice probe of a numeric filter's conversion errors (numeric_first_slice.go, 0 = the default):
	// the window split into NumericFilterProbeSlices (-numeric-filter-probe-slices), the newest one read, between
	// NumericFilterProbeMinSlice and NumericFilterProbeMaxSlice long; a window shorter than
	// NumericFilterProbeMinWindow is not probed; a clean probe is not sent again for NumericFilterProbeCleanTTL, and
	// NumericFilterProbeMemoEntries clean probes are remembered.
	NumericFilterProbeSlices      int
	NumericFilterProbeMinSlice    time.Duration
	NumericFilterProbeMaxSlice    time.Duration
	NumericFilterProbeMinWindow   time.Duration
	NumericFilterProbeCleanTTL    time.Duration
	NumericFilterProbeMemoEntries int
	// DefaultMaxQueryLength is the default maximum allowed query time range enforced
	// for all tenants unless overridden by per-tenant limits. 0 means unlimited.
	DefaultMaxQueryLength time.Duration
	// MaxStatsQuerySeries caps the number of series returned by stats_query_range
	// (count_over_time, rate, bytes_rate with explicit by()). Matches Loki's
	// max_query_series behaviour. 0 means use the built-in default (1000).
	MaxStatsQuerySeries int
	// DrilldownSeriesLimitMode is how a Logs Drilldown range answer over the series limit is cut: "loki" (the
	// default, also for ""): the first series met, ending at the step where the first series past the limit
	// appears, as Loki answers; "busiest": the busiest series over the whole range.
	DrilldownSeriesLimitMode string
	// DrilldownSeriesLimitSplitInterval mirrors Loki's split_queries_by_interval for the Loki series-limit mode:
	// Loki's query frontend splits a range request at the multiples of the interval and cuts each split's answer
	// on its own. 0 cuts the request as one split.
	DrilldownSeriesLimitSplitInterval time.Duration
	// DrilldownSeriesLimitInstantSplitInterval mirrors Loki's split_instant_metric_queries_by_interval: a Drilldown
	// instant answer over the limit whose range is longer than it carries no partial-result warning, as deployed
	// Loki's split instant answer does not. 0 always warns.
	DrilldownSeriesLimitInstantSplitInterval time.Duration
	// ExecutionLimits bounds per-request work and the bytes a request may pull
	// out of VictoriaLogs. Zero values select the built-in defaults.
	ExecutionLimits ExecutionLimitsConfig
	// StatsQueryRangeConcurrency limits the number of concurrent
	// stats_query_range calls the proxy makes to VL. Each Drilldown Fields
	// page load fires ~30 such calls simultaneously; without a cap they all
	// hit VL at once, causing a CPU storm. 0 means use the built-in default (6).
	StatsQueryRangeConcurrency int
	// BackendStatsSplitMaxParts is the most parallel parts a heavy native scan of the presence class is read in
	// (presence_scan_split.go); 0 or 1 reads every scan as one call.
	BackendStatsSplitMaxParts int
	// BackendMaxConcurrentHeavyQueries bounds concurrent heavy VictoriaLogs
	// calls (raw-row metric fetches, long-range or fine-grained stats and hits)
	// per replica. 0 disables the limiter.
	BackendMaxConcurrentHeavyQueries int
	// BackendHeavyQueryQueueWait is how long a heavy call waits for a slot
	// before the request fails with 429 "too many outstanding requests".
	// 0 rejects immediately when all slots are busy.
	BackendHeavyQueryQueueWait time.Duration
	// BackendHeavyQueryMinRange is the time range from which stats, hits and
	// unbounded raw calls count as heavy. 0 uses the built-in default (6h).
	BackendHeavyQueryMinRange time.Duration
	// BackendMaxConcurrentMetadataScans is the ceiling of the adaptive limit
	// on concurrent long-range metadata listings (stream field names and
	// values, field names and values, stream listings spanning at least
	// BackendHeavyQueryMinRange) per replica. They queue for
	// BackendHeavyQueryQueueWait like heavy calls but on their own limiter.
	// 0 disables the limiter.
	BackendMaxConcurrentMetadataScans int
	// BackendMinConcurrentMetadataScans is the floor of that adaptive limit.
	// 0 uses the built-in default (1).
	BackendMinConcurrentMetadataScans int
	// BackendMetadataScanMemoryHeadroom is the fraction of the memory
	// available to VictoriaLogs that long-range scans must leave free, read
	// from its /metrics. 0 disables the memory gate; a negative value uses the
	// built-in default (0.4).
	BackendMetadataScanMemoryHeadroom float64
	// BackendMetadataScanLatencyTolerance is how many times its no-load
	// baseline a concurrent scan may take before the adaptive limit shrinks.
	// 0 uses the built-in default (1.5).
	BackendMetadataScanLatencyTolerance float64
	// MetadataInventoryParallelism is how many time-bucket listings one
	// /labels, /label/{name}/values or field listing may have in flight while
	// it is assembled from the bucketed metadata inventory. 0 uses the
	// built-in default (4); a negative value turns the inventory off, so every
	// listing is one VictoriaLogs call over the whole range.
	MetadataInventoryParallelism int
	// MetadataInventoryPrefetch (-metadata-inventory-prefetch) reads, in the
	// background after a /labels listing, the inventory buckets a moved
	// window of it needs to be answered from memory: the hours of its ends,
	// the hour before it (and the hour two before it when the listing found a
	// bucket it needed still being read) and the sealed UTC days it only
	// partly covers, at most the window's own width per listing.
	MetadataInventoryPrefetch bool
	// MetadataInventoryMaxConcurrentReads (-metadata-inventory-max-concurrent-reads)
	// bounds the inventory's VictoriaLogs listing reads in flight per replica,
	// shared fairly by tenant; requests wait for a slot, background work is
	// skipped without one (metadata_inventory_reads.go). 0 removes the bound.
	MetadataInventoryMaxConcurrentReads int
	// MetadataInventoryWarmHorizon (-metadata-inventory-warm-horizon) keeps,
	// in the keep-warm loop, the sealed hour and day buckets of the last H
	// (rounded up to whole hours) warm for the tenants that recently listed
	// labels with no forwarded identity (metadata_inventory_warm.go). 0, the
	// zero value, turns it off; the flag defaults to 24h.
	MetadataInventoryWarmHorizon time.Duration
	// MetadataInventoryWarmTenants (-metadata-inventory-warm-tenants) caps
	// the tenants the warm horizon keeps; 0 uses the default (100).
	MetadataInventoryWarmTenants int
	// MetadataInventoryWarmLabelValues (-metadata-inventory-warm-label-values)
	// is how many label names per tenant, its most requested through unscoped
	// value listings, also get their values listings warmed; 0, the zero
	// value, warms names only; the flag defaults to 8.
	MetadataInventoryWarmLabelValues int
	// MetadataInventoryWarmHighCard
	// (-metadata-inventory-warm-high-cardinality) is how many stream label
	// names per tenant, chosen by their distinct values over the last sealed
	// hour, the values warm also keeps warm without waiting for an ask (index
	// store on); 0, the zero value, turns it off; the flag defaults to 2.
	MetadataInventoryWarmHighCard int
	// DrilldownBurstWindowMs is the time window in milliseconds during which
	// concurrent per-field count_over_time queries from Grafana Drilldown Fields
	// are coalesced into a single fused VL conditional-stats call.
	// 0 disables the burst coalescer. Default when enabled: 50.
	DrilldownBurstWindowMs int
	// DrilldownBurstMaxFields caps the number of fields per coalesced VL call.
	// Excess fields form a second call. Default: 30.
	DrilldownBurstMaxFields int
	// DrilldownFieldBatchWindowMs is the accumulation window in milliseconds for
	// the multi-field stats batcher. Concurrent per-field stats_query_range calls
	// arriving within this window are folded into one multi-field VL query whose
	// result is marginalized back into per-field responses. 0 disables batching.
	// Default when enabled: 25.
	DrilldownFieldBatchWindowMs int
	// DrilldownFieldBatchMaxFields caps fields per batched VL call. When the batch
	// window closes with more than this many fields, the excess form a second batch.
	// Default: 6.
	DrilldownFieldBatchMaxFields int
	// StatsQueryRangeInterQueryDelayMs is the minimum pause in milliseconds between
	// consecutive VL stats_query_range calls on the individual (non-batched) path.
	// After each call the semaphore slot is held for this duration before release,
	// spreading the query burst over time and giving VL CPU headroom. 0 disables.
	// Default: 200.
	StatsQueryRangeInterQueryDelayMs int

	// DebugLogRawQueries, when true, disables redaction of LogQL/LogsQL and
	// backend query params in debug-level logs. Intended for local development
	// only. Default is false (redacted).
	DebugLogRawQueries bool
	// DebugVLCallsHeader adds X-Loki-VL-Backend-Calls and
	// X-Loki-VL-Cache-Result to every read response (vl_calls_header.go).
	// Off by default: Loki sends neither header.
	DebugVLCallsHeader bool
	// SlowQueryThreshold is the duration at or over which a client request is slow: counted and logged with
	// its LogQL and trace (slow_query_log.go). 0 turns it off.
	SlowQueryThreshold time.Duration
	// SlowUpstreamThreshold is the duration (to the end of its body) at or over which one VictoriaLogs call is
	// slow: counted and logged with its LogsQL. 0 turns it off.
	SlowUpstreamThreshold time.Duration
	// SlowQueryLogRawQueries puts the queries' text in slow lines; false puts their sha256 and length.
	SlowQueryLogRawQueries bool
	// LogCompact writes fewer log lines for the same facts (-log-compact): one line for a slow request that succeeds,
	// one WARN line for a background call that ended by cancel or timeout, DEBUG for a routine upstream_request.
	LogCompact bool
	// LogFieldSchema is -log-field-schema: legacy (the default, today's keys), both (today's keys and the schema's
	// keys) or otel (experimental: the schema's keys in place of the old keys they replace).
	LogFieldSchema string
	// LogBodyFormat is -log-body-format: event (the default, the body is the event name) or logfmt (the body is the
	// event name followed by the operational keys as logfmt pairs).
	LogBodyFormat string
	// SlowQueryLogLevel is the level slow lines are logged at: warn (also when empty), info, debug, or off, which
	// logs none and still counts the slow requests (ParseSlowQueryLogLevel).
	SlowQueryLogLevel string
	// LogUserHeader names the header that names the end user in the request and slow lines and /debug/queries
	// (X-Grafana-User with Grafana's send_user_header). It never labels a metric, reaches VictoriaLogs or splits a
	// cache key. Empty: the user is the tenant, or the trusted headers of MetricsTrustProxyHeaders.
	LogUserHeader string
	// LogUserHeaderTrustedCIDRs (comma-separated CIDRs or addresses) limits LogUserHeader to requests whose TCP
	// peer is in one of them; empty trusts it from any peer.
	LogUserHeaderTrustedCIDRs string

	// MetadataCacheFreshness is Loki's max_metadata_cache_freshness: a /labels,
	// /label/{name}/values or /series request ending within it of now does not
	// reuse a cached answer older than RecentTailRefreshMaxStaleness, so streams
	// written in the window are listed as Loki lists them. 0 disables.
	MetadataCacheFreshness time.Duration

	// MaxStatsCacheFreshness is Loki's max_stats_cache_freshness: the
	// segments of an instant /index/volume that end within it of now are read
	// from VictoriaLogs on every request; older segments are kept in the read
	// cache. 0 keeps every segment but the newest minute.
	MaxStatsCacheFreshness time.Duration

	// MetadataMaxStaleness (-metadata-max-staleness) bounds how old an answer
	// a near-now /labels or /label/{name}/values request may get while its
	// edge refresh runs in the background: measured from the start of the
	// VictoriaLogs read behind the answer. 0 (the zero value) disables it:
	// every such request waits for VictoriaLogs.
	MetadataMaxStaleness time.Duration
	// MetadataEdgeRefreshBudget (-metadata-edge-refresh-budget) is how long
	// such a request waits for its edge refresh before it is answered from
	// the last answer within MetadataMaxStaleness.
	MetadataEdgeRefreshBudget time.Duration
	// DrilldownMaxStaleness (-drilldown-max-staleness) bounds how old the last
	// answer of a moved Logs Drilldown window may be when it answers a request
	// whose read from VictoriaLogs runs past DrilldownAnswerBudget (labels,
	// label values, detected labels and fields, volume, index stats);
	// measured from the start of the VictoriaLogs read behind it. Per tenant
	// as drilldown_max_staleness. 0 (the zero value) disables it.
	DrilldownMaxStaleness time.Duration
	// DrilldownAnswerBudget (-drilldown-answer-budget) is how long such a
	// request waits for its read before it gets the last answer.
	DrilldownAnswerBudget time.Duration
	// DrilldownMaxBackgroundRefreshes (-drilldown-max-background-refreshes)
	// bounds the detached reads such requests leave running, per replica
	// (half of it per tenant). 0 means no bound.
	DrilldownMaxBackgroundRefreshes int
	// DrilldownChartMaxBytes (-drilldown-chart-max-bytes) is the largest
	// Drilldown chart answer kept in the chart's record for splicing its
	// newest points into a later cut answer. 0 keeps no body.
	DrilldownChartMaxBytes int

	// MetadataDefaultLookback is the default time window applied to /labels,
	// /label/{name}/values, and /series when the client omits both start and
	// end. 0 disables (unbounded scan, prior behavior).
	MetadataDefaultLookback time.Duration

	// DrilldownScanTimeout caps the time a single detected_fields /
	// detected_field_values request will spend in the slow log-scan
	// fallback path (parser pipeline + high-cardinality field). 0 disables.
	DrilldownScanTimeout time.Duration
}

// DerivedField extracts a value from log lines and creates a link (e.g., to a trace backend).
// Matches Grafana Loki datasource "Derived fields" config.
type DerivedField struct {
	Name            string `json:"name" yaml:"name"`                       // field name (e.g., "traceID")
	MatcherRegex    string `json:"matcherRegex" yaml:"matcherRegex"`       // regex to extract value from log line
	URL             string `json:"url" yaml:"url"`                         // link template (e.g., "http://tempo:3200/trace/${__value.raw}")
	URLDisplayLabel string `json:"urlDisplayLabel" yaml:"urlDisplayLabel"` // display text for the link
	DatasourceUID   string `json:"datasourceUid" yaml:"datasourceUid"`     // Grafana datasource UID for internal link
}

const (
	// These are the built-in defaults of the execution-limit flags; see
	// execution_limits.go and docs/reference/limits-registry.md. Tests that
	// exercise a limit use the resolved value on the proxy instead.
	maxQueryLength                   = DefaultMaxQueryLengthBytes
	maxLimitValue                    = DefaultMaxEntriesLimitPerQuery
	maxPatternSecondPassWindows      = DefaultPatternsSecondPassMaxWindows
	maxMultiTenantFanout             = DefaultMultiTenantMaxFanout
	maxUserDrivenSlicePrealloc       = 512
	tailWriteTimeout                 = 2 * time.Second
	maxSyntheticTailSeenEntries      = 4096
	maxPatternsPeerSnapshotBytes     = 8 << 20
	maxLabelValuesPeerSnapshotBytes  = 8 << 20
	maxUpstreamErrorBodyBytes        = 4 << 10
	labelValuesIndexSnapshotCacheKey = "__label_values_index_snapshot:v2"
	patternsSnapshotCacheKey         = "__patterns_snapshot:v3" // patternsSnapshotVersion
	// Keep pattern cache entries effectively permanent; updates replace by cache key.
	patternsCacheRetention = 100 * 365 * 24 * time.Hour
)

// CacheTTLs defines per-endpoint cache TTLs. "labels" and "label_values" default
// to 5 minutes but can be overridden per-Proxy via Config.LabelCacheTTL;
// read p.cacheTTLLabels / p.cacheTTLLabelValues directly for those two keys.
var CacheTTLs = map[string]time.Duration{
	"labels":          5 * time.Minute,
	"label_values":    5 * time.Minute,
	"label_inventory": 5 * time.Minute,
	"series":          30 * time.Second,
	// Drilldown field/label inventory TTL. Kept at 90s to honor the
	// freshness contract asserted by TestDrilldown_GrafanaResourceContracts/
	// parsed_only_fields_refresh_after_new_logs_arrive (new fields must surface
	// within ~120s of ingest). A longer TTL (tried 5m) starves that refresh —
	// background refresh fires at half-TTL, so 5m delays a new field to ~2.5m,
	// past the contract window. The real Drilldown speedups on this branch come
	// from the column-indexed level filter + window-sampled /hits, not this TTL.
	"detected_fields":       90 * time.Second,
	"detected_field_values": 90 * time.Second,
	"detected_labels":       90 * time.Second,
	"patterns":              patternsCacheRetention,
	"query_range":           10 * time.Second,
	"query":                 10 * time.Second,
	"index_stats":           10 * time.Second,
	"volume":                10 * time.Second,
	"volume_range":          10 * time.Second,
	// The bucket merge's verdicts of a window near now (bare_root_bucket_merge.go, rootVerdictSet), kept in one
	// replica's memory: a probe verdict (a stored field the series value cannot hold, or too many series) for a minute,
	// the refreshes of one panel, since rows still arrive in such a window; a selector's pass through the probes, which
	// only starts the next window's stats read beside its probes, for ten minutes, a dashboard's session of moved
	// windows. A settled window's verdicts take the history TTL of query_range windows instead.
	"bare_root_probe":   time.Minute,
	"bare_root_proceed": 10 * time.Minute,
}

type Proxy struct {
	// identityWithoutLeadOff keeps the identity route's answer of a without aggregation from being asked beside the window's count
	// (logfmt_identity_without.go): the control of the test that holds the lead to the answer and the cache entries without it.
	identityWithoutLeadOff bool
	// rateCounterKeyCache is the logfmt keys of a rate_counter's lines read lately (rate_counter_singletons.go).
	rateCounterKeyCache rateCounterKeys
	// numericSlices remembers the number filter first-slice probes that found nothing, numericProbe holds the probe's
	// bounds (numeric_first_slice.go), and numericGuardMaxQueryBytes the guarded form's text bound.
	numericSlices             numericSliceMemo
	numericProbe              numericProbeBounds
	numericGuardMaxQueryBytes int

	backend       *url.URL
	rulerBackend  *url.URL
	alertsBackend *url.URL
	client        *http.Client
	backendBudget chan struct{}
	tailClient    *http.Client
	cache         *cache.Cache
	compatCache   *cache.Cache
	indexStore    *indexStore
	logOrder      *logOrderIndex
	// indexStoreUnavailable: the store's disk file could not be opened.
	indexStoreUnavailable bool
	log                   *slog.Logger
	metrics               *metrics.Metrics
	queryTracker          *metrics.QueryTracker
	coalescer             *mw.Coalescer
	errorFlights          *cache.ErrorFlights
	// buildCosts is the VictoriaLogs work measured while each cached answer was built (vl_reuse.go); nil without a
	// cache.
	buildCosts *buildCostLedger
	// flightShares maps a request flight (*cache.Flight) its leader runs to the
	// shared context the leader's handler runs on (leadFlight): a follower joins
	// it, so the run ends only when the last of its requests went away.
	flightShares           sync.Map
	errorFlightCounters    errorFlightCounters
	windowFreeHeldUntil    atomic.Int64 // latest expiry of a failure held for every window
	windowFreeSeenUntil    atomic.Int64 // until when requests join a window-free probe
	errorCacheDisabled     bool
	errorCacheTransientTTL time.Duration
	errorCacheDataTTL      time.Duration
	errorEpoch             atomic.Uint64
	errorPrefix            atomic.Pointer[string]
	errorCacheRefusalTTL   time.Duration
	errorCacheMaxEntries   int
	errorCachePeerSync     bool
	vlRefusalPrediction    bool
	buildVersion           string
	vlMaxQueryLen          atomic.Pointer[vlQueryLen]
	refusalQueries         refusalQuerySet
	refusalSeenUntil       atomic.Int64
	vlRefusalCounters
	limiter                           *mw.RateLimiter
	admissionLog                      logGate // paces the log line of a request the limiter rejects
	breaker                           *mw.CircuitBreaker
	routingNamespace                  string       // immutable digest, replaced under configMu on reload
	configMu                          sync.RWMutex // protects tenantMap and labelTranslator
	tenantMap                         map[string]TenantMapping
	tenantLabel                       string
	authEnabled                       bool
	requireTenantHeader               bool
	allowGlobalTenant                 bool
	strictTenantRouting               bool
	tenantRefusals                    tenantRefusalLog
	forwardTenantHeader               bool
	maxLines                          int
	forwardHeaders                    []string          // headers to copy from client request to VL
	forwardCookies                    map[string]bool   // cookie names to copy from client request to VL
	backendHeaders                    map[string]string // static headers on all VL requests
	backendHeadersInKeys              map[string]string // backendHeaders with keyed digests for values, for the routing namespace
	credentialDigest                  *credentialDigest // keys credential digests in cache keys
	backendKeyText                    string            // urlInKeys(backend): the backend URL as cache keys spell it
	backendCompression                string
	backendLoopback                   bool // true when backend host resolves to a loopback address
	clientResponseCompression         string
	clientResponseCompressionMinBytes int
	backendMinVersion                 string
	backendAllowUnsupportedVersion    bool
	backendVersionCheckTimeout        time.Duration
	backendVersionStrict              bool
	derivedFields                     []DerivedField
	streamResponse                    bool
	emitStructuredMetadata            bool
	backendDefaultMsgValue            string
	jsonLineFieldsAsLineKeys          bool
	detectedLevelBodyScan             bool
	serviceNameStreamLabelOnly        bool
	structuredMetadataSeries          bool
	streamedAnswerWriteTimeout        time.Duration
	seriesSpecs                       seriesSpecCache
	serviceNameStreamRoute            bool
	serviceNameRouteMinWindow         time.Duration
	serviceNameRouteViolationTTL      time.Duration
	patternsEnabled                   bool
	deleteAPIEnabled                  bool
	deleteAPIAuthToken                string
	deleteTombstones                  *deleteTombstones // nil: a running delete task hides nothing until it ends
	deleteTombstoneSyncInterval       time.Duration
	deleteSyncStarted                 atomic.Bool
	clientAuth                        *clientauth.Authenticator // nil: caller authentication off
	forwardsAuthorization             bool                      // Authorization is in forwardHeaders
	tenantMapFileSet                  bool
	loweringShadow                    *loweringShadow // nil unless -translate-shadow-sample is set
	queryPlanLowering                 bool            // serve the constructs the typed lowering covers from it
	flippedConstructs                 []string        // QueryPlanFlippedConstructs, read once by New
	flippedLogStages                  lower.LogStages // QueryPlanFlippedLogStages, read once by New
	queryStatsVictoriaLogsMode        bool            // -query-stats-mode=victorialogs: measured stats, not Loki's accounting
	queryStatsExactMetricBytes        bool            // -query-stats-exact-metric-bytes
	queryStatsExactLogLines           bool            // -query-stats-exact-log-lines
	meanLines                         meanLineTable   // the mean line size of log answers, for metric bytes (query_stats_totals.go)
	patternsAutodetectFromQueries     bool
	patternsCounts                    bool
	patternsExactMaxLines             int
	patternProbeHolds                 patternProbeHolds
	patternState                      *patternStateStore
	// patternSnapshotPart is the most bytes of a pattern state snapshot cached under one key; 0 is the default.
	patternSnapshotPart         int
	patternsOwnerForwardTimeout time.Duration
	patternsOwnerForwardMargin  time.Duration
	// fleetFlight is the fleet single flight for cold keys (fleet_flight.go).
	fleetFlight               fleetFlight
	patternsFullRange         bool
	patternsTrainHorizon      time.Duration
	patternsModel             patternModel
	patternsSelectorScope     bool
	exactParserSeriesIdentity bool
	alignQueriesWithStep      bool
	// The step layer's settings (step_adapt.go) and the steps it learned.
	stepMode                              stepMode
	stepFloor                             time.Duration
	stepCeiling                           time.Duration
	stepBudgetBytes                       int64
	stepMaxPoints                         int
	stepVerdicts                          *stepVerdicts
	patternsCustom                        []string
	labelTranslator                       *LabelTranslator
	fieldValues                           *fieldValueTranslation // -field-value-translation, nil when unset
	fieldValueMemo                        sync.Map               // query as sent -> fieldValueMemoEntry, bounded (translateFieldValues)
	fieldValueMemoSize                    atomic.Int32
	metadataFieldMode                     MetadataFieldMode
	rejectDottedNames                     bool                  // -logql-dotted-names resolved; see loki_profile.go
	labelBrowse                           bool                  // -label-browse-extensions resolved
	streamFieldsMap                       map[string]bool       // known _stream_fields for VL stream selector optimization
	streamLabelNames                      streamLabelNamesState // last known stream label names per tenant, refreshed in the background
	metadataEdges                         metadataEdgeState     // last VictoriaLogs read per near-now label answer, and its background refreshes
	metadataMaxStaleness                  time.Duration         // -metadata-max-staleness
	metadataEdgeRefreshBudget             time.Duration         // -metadata-edge-refresh-budget
	drilldownMaxStaleness                 time.Duration         // -drilldown-max-staleness
	drilldownAnswerBudget                 time.Duration         // -drilldown-answer-budget
	drilldownMaxBackgroundRefreshes       int                   // -drilldown-max-background-refreshes
	drilldownChartMaxBytes                int                   // -drilldown-chart-max-bytes
	declaredLabelFields                   []string              // configured VL-native label fields (stream_fields + extras)
	declaredLabelNames                    []string              // the same declarations as the operator spelled them
	peerCache                             *cache.PeerCache      // L3 fleet peer cache
	peerAuthToken                         string
	peerInsecureIPAllowlist               bool // gate the legacy IP-allowlist fallback (default false: token required)
	coldRouter                            *ColdRouter
	registerInstrumentation               bool
	enablePprof                           bool
	enableQueryAnalytics                  bool
	basicQueryAnalytics                   bool
	adminAuthToken                        string
	metricsConcurrencyLimiter             chan struct{}
	rangeMetricRowLimit                   int           // max rows fetched per collectRangeMetricSamples call (0=1_000_000)
	orderedJSONMaxBytes                   int64         // ordered JSON metric byte cap (0=1 GiB)
	orderedJSONMaxSamples                 int64         // proxy-evaluated metric sample cap (0=10,000,000)
	labelFilterRefillMaxPages             int           // extra pages read to fill a filtered log page (0=none)
	maxStatsQuerySeries                   int           // max series returned by collectRangeMetricHits (0=1000)
	drilldownSeriesLimitMode              string        // -drilldown-series-limit-mode: loki (default) or busiest
	drilldownSeriesLimitSplit             time.Duration // -drilldown-series-limit-split-interval: Loki's split_queries_by_interval; 0 = one split
	drilldownSeriesLimitInstantSplit      time.Duration // -drilldown-series-limit-instant-split-interval: Loki's split_instant_metric_queries_by_interval; 0 = always warn
	statsSplitMaxParts                    int           // -backend-stats-split-max-parts
	statsSplitStreams                     *presenceSplitStreamCache
	statsSplitActive                      atomic.Bool   // a split scan of this replica is in flight
	logfmtIdentityEarlyActive             atomic.Bool   // a line read started before its verdict is in flight on this replica
	statsQueryRangeSem                    chan struct{} // limits concurrent VL stats_query_range calls (nil=unlimited)
	heavyQueryLimiter                     *heavyQueryLimiter
	metadataScanLimiter                   *metadataScanLimiter
	statsMemoryMaxParts                   int
	backendRetry                          *backendRetryPolicy
	labelWarmBackoff                      *labelWarmBackoff  // per preset window retry delay after a failed warm
	metadataInventoryParallelism          int                // bucket listings in flight per request; 0 = inventory off
	streamLabelProofOff                   bool               // tests of the stream_field_values path only (label_values_stream_proof.go)
	metadataInventoryPrefetch             bool               // -metadata-inventory-prefetch
	inventoryBackgroundRunning            atomic.Int64       // background inventory reads running (runInventoryBackground)
	inventoryInflight                     sync.Map           // bucket key -> chan closed when its background read ends
	inventoryListingOK                    atomic.Int64       // cache-clock ns of the last listing read VictoriaLogs answered; 0 after a failure
	inventoryGroup                        singleflight.Group // one fill per inventory bucket
	inventoryCountGroup                   singleflight.Group // one row count per tenant, query and range at a time
	inventoryScanTimes                    inventoryScanTimes // last bucket listing time per scope and tenant (budgetedInventoryCount)
	selectCallsInFlight                   atomic.Int64       // VictoriaLogs select calls this replica has in flight
	execLimits                            executionLimits
	validationGroup                       singleflight.Group
	planValidations                       atomic.Int64
	planClock                             func() time.Time
	planValidationHook                    func()
	jsonEarlyTimer                        func(time.Duration, func()) func() bool // tests: the early oldest-row read's timer (nil: time.AfterFunc); returns its stop
	backendHeavyQueryMinRange             time.Duration
	unwrapRecentErrors                    unwrapRecent  // queries that met an unwrap conversion or JSON parser error lately
	statsQueryRangeInterQueryDelay        time.Duration // min pause between consecutive individual VL stats calls
	drilldownCoalescer                    *DrilldownBurstCoalescer
	tailAllowedOrigins                    map[string]struct{}
	tailMode                              TailMode
	tailBackendRetryWindow                time.Duration // -tail.backend-retry-window; 0 = no retry
	tailRetryInitialBackoff               time.Duration // first wait between retries (tests shorten it)
	tailRetryMaxBackoff                   time.Duration // longest wait between retries
	tailSettle                            time.Duration // -tail.settle-delay: how far behind now the tail reads (tailSettleDelay)
	metricsTrustProxyHeaders              bool
	tenantLimitsAllowPublish              []string
	tenantDefaultLimits                   map[string]any
	tenantLimits                          map[string]map[string]any
	tenantBoundOverrides                  bool          // a tenant override of a limit resolver bound is set (requestExecutionLimits)
	defaultMaxQueryLength                 time.Duration // 0 = unlimited
	maxEntriesLimitCap                    bool          // cap, rather than reject, a log limit above max_entries_limit_per_query
	translationCache                      *cache.Cache
	queryRangeWindowing                   bool
	queryRangeSplitInterval               time.Duration
	queryRangeMaxParallel                 int
	queryRangeAdaptiveParallel            bool
	queryRangeParallelMin                 int
	queryRangeParallelMax                 int
	queryRangeLatencyTarget               time.Duration
	queryRangeLatencyBackoff              time.Duration
	queryRangeAdaptiveCooldown            time.Duration
	queryRangeErrorBackoffThreshold       float64
	queryRangeAdaptiveMu                  sync.Mutex
	queryRangeParallelCurrent             int
	queryRangeLatencyEWMA                 time.Duration
	queryRangeErrorEWMA                   float64
	queryRangeAdaptiveLastAdjust          time.Time
	queryRangeFreshness                   time.Duration
	queryRangeRecentCacheTTL              time.Duration
	queryRangeHistoryCacheTTL             time.Duration
	queryRangePrefilterIndexStats         bool
	queryRangePrefilterMinWindows         int
	queryRangeSpanMax                     time.Duration
	queryRangeStreamAwareBatching         bool
	queryRangeExpensiveWindowHitThreshold int64
	queryRangeExpensiveWindowMaxParallel  int
	queryRangeAlignWindows                bool
	queryRangeExtentCache                 bool
	queryRangeExtentCacheTTL              time.Duration
	// statsExtentStores bounds and tracks the extent
	// cache stores running off the request path (stats_extent_cache.go).
	statsExtentStores *statsExtentStoreGroup
	// queryStepsHeld is the oversize budget in use (queryStepsReserve).
	queryStepsHeld atomic.Int64
	// statsExtentPending holds the extent stores in progress per extent key,
	// which a lookup of the same key waits for (stats_extent_cache.go).
	statsExtentPending                 statsExtentPendingStores
	parseRiskProbeCacheTTL             time.Duration
	levelLessBases                     levelLessMemory // per-stream reads lately seen holding a stream without a level label
	parseRiskProbeSettle               time.Duration
	levelPresenceAhead                 levelPresenceRefreshes // presence probes moved off a read's path (detected_level_presence.go)
	queryRangeWindowTimeout            time.Duration
	queryRangePartialResponses         bool
	queryRangeBackgroundWarm           bool
	queryRangeBackgroundWarmMaxWindows int
	recentTailRefreshEnabled           bool
	recentTailRefreshWindow            time.Duration
	recentTailRefreshMaxStaleness      time.Duration
	warmupMaxJitter                    time.Duration
	labelsCacheWarm                    bool
	labelRefreshGroup                  singleflight.Group
	parserProbeGroup                   singleflight.Group
	translationGroup                   singleflight.Group
	streamFieldNamesCache              *cache.Cache  // short-lived internal cache for stream_field_names routing decisions
	mixedCertificates                  mixedCertMemo // derived mixed-parser certificates, re-checked by a fresh field-name listing after every scan
	labelValuesIndexedCache            bool
	labelValuesHotLimit                int
	// streamGroupedClean holds the settled windows the stream grouped sum checks found clean (stream_grouped_parsers.go).
	streamGroupedClean                 streamGroupedCleanMemo
	labelValuesIndexMaxEntries         int
	labelValuesIndexPersistPath        string
	labelValuesIndexPersistInterval    time.Duration
	labelValuesIndexStartupStale       time.Duration
	labelValuesIndexPeerWarmTimeout    time.Duration
	patternsPersistPath                string
	patternsPersistInterval            time.Duration
	patternsStartupStale               time.Duration
	patternsPeerWarmTimeout            time.Duration
	patternsWarmReady                  atomic.Bool
	patternsPersistStarted             atomic.Bool
	patternsPersistDirty               atomic.Bool
	patternsPersistStop                chan struct{}
	patternsPersistDone                chan struct{}
	patternsSnapshotMu                 sync.RWMutex
	patternsSnapshotEntries            map[string]patternSnapshotEntry
	patternsSnapshotPatternCount       int64
	patternsSnapshotPayloadBytes       int64
	patternsPersistDigest              [sha256.Size]byte
	patternsPersistDigestReady         bool
	caps                               *capability.Layer // every gate: the VictoriaLogs release(s), probes, client profile
	backendReprobeInterval             time.Duration
	backendFeatureProbesDisabled       bool
	flagScreenAskAfter                 bool
	storesOnRequestPath                bool
	storesHeldUntilWait                bool
	backendVersionProbedAt             atomic.Int64   // Unix ns of the last probe round a traffic trigger started
	versionSource                      *versionSource // -backend-version-url; nil reads the backend's /metrics
	versionLogMu                       sync.Mutex
	versionLogged                      versionLog
	capProbing                         atomic.Bool // a probe round is running
	capLoopStarted                     atomic.Bool
	labelValuesIndexWarmReady          atomic.Bool
	cacheHandover                      *cacheHandoverState
	labelValuesIndexPersistStarted     atomic.Bool
	labelValuesIndexPersistDirty       atomic.Bool
	labelValuesIndexPersistStop        chan struct{}
	labelValuesIndexPersistDone        chan struct{}
	keepWarmStop                       chan struct{}
	keepWarmMu                         sync.Mutex // guards keepWarmClosed against the wait group's Add (joinKeepWarm)
	keepWarmClosed                     bool
	keepWarmWG                         sync.WaitGroup // startup warm-up and keep-warm loop; Shutdown waits for them
	labelValuesIndexMu                 sync.RWMutex
	labelValuesIndex                   map[string]*labelValuesIndexState
	labelValuesIndexPersistDigest      [sha256.Size]byte
	labelValuesIndexPersistDigestReady bool
	readCacheKeyMemoMu                 sync.RWMutex
	readCacheKeyMemo                   map[canonicalReadCacheMemoKey]string
	answerCacheTTLs                    map[string]time.Duration
	answerSettledTTLs                  map[string]answerSettledClass
	answerEpochs                       *answerEpochs
	answerSettledDeleteQuiet           time.Duration
	logSampleN                         uint64 // 0 = log all; N>1 = log 1 in N successful requests
	logSampleCount                     atomic.Uint64
	requestSampler                     *observability.RequestSampler
	cacheTTLLabels                     time.Duration // per-instance TTL for labels endpoint (from Config.LabelCacheTTL)
	cacheTTLLabelValues                time.Duration // per-instance TTL for label_values endpoint
	metadataNegativeCacheTTL           time.Duration // TTL for empty label lists; see effectiveMetadataNegativeTTL
	debugLogRawQueries                 bool          // when true, debug logs include raw LogQL/LogsQL and backend params
	debugVLCallsHeader                 bool          // when true, read responses carry the request's VictoriaLogs calls (vl_calls_header.go)
	slowQueryThreshold                 time.Duration
	slowUpstreamThreshold              time.Duration
	slowQueryLogRawQueries             bool
	logCompact                         bool
	traces                             *traceExporter
	logSchema                          logSchema // -log-field-schema
	logBody                            logBody   // -log-body-format
	slowLogLevel                       slog.Level
	slowLogOff                         bool
	logUser                            logUserHeader // -log-user-header and its trusted peers
	metadataCacheFreshness             time.Duration // Loki max_metadata_cache_freshness: labels/label_values/series ending within it of now skip stale cache hits; 0 disables
	maxStatsCacheFreshness             time.Duration // Loki max_stats_cache_freshness: instant volume segments ending within it of now are read live
	metadataDefaultLookback            time.Duration // default lookback for /labels, /label/{name}/values, /series when client omits start+end; 0 disables
	// drilldownScanTimeout caps the time a single detected_fields /
	// detected_field_values request will spend scanning logs with a parser
	// filter. VL has no internal timeout, so without this cap a Drilldown
	// request fanned across 20+ panels can each block for 15s+ on slow
	// combos (parser pipeline + high-cardinality field), freezing the UI.
	// On timeout the proxy returns an empty result, which (thanks to the
	// empty-cache guard) is not persisted — the next request retries with
	// a fresh budget.
	drilldownScanTimeout time.Duration
	// handler is the decomposed view of this Proxy's deps + config + state.
	// Populated alongside the existing fields during the Task 9 migration.
	handler *Handler
	// inventoryReads bounds the inventory's listing reads per replica
	// (-metadata-inventory-max-concurrent-reads); nil when unbounded.
	inventoryReads *heavyQueryLimiter
	// inventoryWarm is the warm horizon's tenant registry
	// (-metadata-inventory-warm-horizon); nil when it is off.
	inventoryWarm *inventoryWarmRegistry
	// inventoryWarmHighCard is -metadata-inventory-warm-high-cardinality
	// (metadata_inventory_warm_cardinality.go).
	inventoryWarmHighCard int
	// inventoryWarmPersist* track the last write of the learned tenants.
	inventoryWarmPersistMu     sync.Mutex
	inventoryWarmPersistDigest string
	inventoryWarmPersistAt     time.Time
	// inventoryWarmRestored is set once the stored learned tenants were found.
	inventoryWarmRestored atomic.Bool
}

const maxReadCacheKeyMemoEntries = 16384

type canonicalReadCacheMemoKey struct {
	endpoint  string
	orgID     string
	extra     string
	rawQuery  string
	authScope string
}

var defaultTenantLimitsAllowPublish = []string{
	"discover_log_levels",
	"discover_service_name",
	"log_level_fields",
	"max_entries_limit_per_query",
	"max_line_size_truncate",
	"max_query_bytes_read",
	"max_query_length",
	"max_query_lookback",
	"max_query_range",
	"max_query_series",
	"metric_aggregation_enabled",
	"otlp_config",
	"pattern_persistence_enabled",
	"query_timeout",
	"retention_period",
	"retention_stream",
	"volume_enabled",
	"volume_max_series",
}

type labelValueIndexEntry struct {
	SeenCount uint32 `json:"seen_count"`
	LastSeen  int64  `json:"last_seen_unix_nano"`
}

type labelValuesIndexState struct {
	entries map[string]labelValueIndexEntry
	dirty   bool
	ordered []string
}

type labelValuesIndexSnapshot struct {
	Version         int                                        `json:"version"`
	SavedAtUnixNano int64                                      `json:"saved_at_unix_nano"`
	StatesByKey     map[string]map[string]labelValueIndexEntry `json:"states_by_key"`
}

type patternSnapshotEntry struct {
	Value             []byte `json:"value"`
	UpdatedAtUnixNano int64  `json:"updated_at_unix_nano"`
	PatternCount      int    `json:"pattern_count,omitempty"`
	// RequestKeys are the /patterns cache keys (query, start, end, step,
	// level setting, auth) this value answered, so a replica that restores
	// the snapshot answers those requests from it.
	RequestKeys []string `json:"request_keys,omitempty"`
}

// patternsSnapshotVersion is the version of the pattern snapshot (the
// -patterns-persist-path file and its peer copy, patternsSnapshotCacheKey).
// Version 2: a snapshot entry is found by its tenant and query alone, so an
// answer a build before it saved, which may have been translated with another
// tenant's learned field aliases, is not restored (label_alias_scopes.go).
// Version 3 excludes counts that split a single Loki sample across steps.
const patternsSnapshotVersion = 3

type patternsSnapshot struct {
	Version         int                             `json:"version"`
	SavedAtUnixNano int64                           `json:"saved_at_unix_nano"`
	EntriesByKey    map[string]patternSnapshotEntry `json:"entries_by_key"`
}

type tailConn interface {
	SetWriteDeadline(time.Time) error
	WriteMessage(int, []byte) error
	WriteControl(int, []byte, time.Time) error
}

type syntheticTailSeen struct {
	seen  map[string]struct{}
	order []string
	limit int
}

func cloneStringAnyMap(in map[string]any) map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]any, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneTenantLimitsMap(in map[string]map[string]any) map[string]map[string]any {
	if len(in) == 0 {
		return nil
	}
	out := make(map[string]map[string]any, len(in))
	for tenant, limits := range in {
		out[tenant] = cloneStringAnyMap(limits)
	}
	return out
}

func mergeStringAnyMap(dst, src map[string]any) {
	for k, v := range src {
		dst[k] = v
	}
}

func filterPublishedLimits(limits map[string]any, allowlist []string) map[string]any {
	if len(allowlist) == 0 {
		return limits
	}
	allow := make(map[string]struct{}, len(allowlist))
	for _, key := range allowlist {
		key = strings.TrimSpace(key)
		if key == "" {
			continue
		}
		allow[key] = struct{}{}
	}
	filtered := make(map[string]any, len(allow))
	for key, value := range limits {
		if _, ok := allow[key]; ok {
			filtered[key] = value
		}
	}
	return filtered
}

func newCoalescer(disabled bool) *mw.Coalescer {
	if disabled {
		return mw.NewCoalescerDisabled()
	}
	return mw.NewCoalescer()
}

//nolint:gocyclo // constructor wires many optional config knobs (URLs, levels, multi-tenant, caches, ruler/alerts, telemetry); complexity is inherent to top-level assembly.
func New(cfg Config) (*Proxy, error) {
	var order *logOrderIndex
	if name := cfg.LogOrderIndexField; name != "" {
		if !logOrderKeyFits(name) || strings.HasPrefix(name, "_") || !isValidLabelName(name) {
			return nil, errors.New("log-order-index-field must be a non-reserved field name")
		}
		order = &logOrderIndex{field: name}
	}
	if name := cfg.LogOrderSourceField; name != "" && (!cfg.LogOrderHistory || !logOrderKeyFits(name) || strings.HasPrefix(name, "_") || !isValidLabelName(name)) {
		return nil, errors.New("log-order-source-field requires log-order-history and a non-reserved field name")
	}
	if cfg.LogOrderMetadata || cfg.LogOrderHistory {
		if order == nil {
			order = &logOrderIndex{}
		}
		order.metadata = true
		order.history = cfg.LogOrderHistory
		order.source = cfg.LogOrderSourceField
		order.historyPages = cfg.LogOrderHistoryMaxPages
	}
	if cfg.LogOrderArchive != "" || cfg.LogOrderArchiveSHA256 != "" || cfg.LogOrderJSONField != "" || cfg.LogOrderMetricSince != "" {
		evidence, err := loadOrderEvidence(cfg)
		if err != nil {
			return nil, err
		}
		order.evidence = evidence
	}
	if cfg.BasicQueryAnalytics && cfg.EnableQueryAnalytics {
		return nil, errors.New("basic and detailed query analytics are mutually exclusive")
	}
	if n := cfg.StatsMemoryMaxParts; n != 0 && (n < 2 || n > 16) {
		return nil, fmt.Errorf("invalid -stats-memory-max-parts: %d (must be 0 or 2 to 16)", n)
	}
	switch cfg.DrilldownSeriesLimitMode {
	case "", drilldownSeriesLimitLoki, drilldownSeriesLimitBusiest:
	default:
		return nil, fmt.Errorf("invalid -drilldown-series-limit-mode: %q (must be %q or %q)", cfg.DrilldownSeriesLimitMode, drilldownSeriesLimitLoki, drilldownSeriesLimitBusiest)
	}
	if cfg.DrilldownSeriesLimitSplitInterval < 0 || cfg.DrilldownSeriesLimitInstantSplitInterval < 0 {
		return nil, fmt.Errorf("invalid -drilldown-series-limit-split-interval=%s / -drilldown-series-limit-instant-split-interval=%s (must be >= 0; 0 does not split)",
			cfg.DrilldownSeriesLimitSplitInterval, cfg.DrilldownSeriesLimitInstantSplitInterval)
	}

	if err := validateDeleteAPIConfig(cfg.DeleteAPIEnabled, cfg.DeleteAPIAuthToken); err != nil {
		return nil, err
	}
	stepMode, stepModeOK := parseStepMode(cfg.RangeMetricStepMode)
	if !stepModeOK {
		return nil, ValidateRangeMetricStepMode(cfg.RangeMetricStepMode)
	}
	if cfg.RangeMetricMinStep < 0 || cfg.RangeMetricMaxStep < 0 || cfg.RangeMetricStepBudgetBytes < 0 || cfg.RangeMetricMaxPointsPerSeries < 0 {
		return nil, fmt.Errorf("invalid -range-metric-min-step=%s / -range-metric-max-step=%s / -range-metric-step-budget-bytes=%d / -range-metric-max-points-per-series=%d (must be >= 0)",
			cfg.RangeMetricMinStep, cfg.RangeMetricMaxStep, cfg.RangeMetricStepBudgetBytes, cfg.RangeMetricMaxPointsPerSeries)
	}
	if cfg.RangeMetricMaxStep > 0 && cfg.RangeMetricMinStep > cfg.RangeMetricMaxStep {
		return nil, fmt.Errorf("invalid -range-metric-min-step=%s above -range-metric-max-step=%s", cfg.RangeMetricMinStep, cfg.RangeMetricMaxStep)
	}
	u, err := url.Parse(cfg.BackendURL)
	if err != nil {
		return nil, fmt.Errorf("invalid backend URL: %w", err)
	}
	var rulerURL *url.URL
	if strings.TrimSpace(cfg.RulerBackendURL) != "" {
		rulerURL, err = url.Parse(cfg.RulerBackendURL)
		if err != nil {
			return nil, fmt.Errorf("invalid ruler backend URL: %w", err)
		}
	}
	slowLogLevel, slowLogOff, err := ParseSlowQueryLogLevel(cfg.SlowQueryLogLevel)
	if err != nil {
		return nil, err
	}
	logUser, err := parseLogUserHeader(cfg.LogUserHeader, cfg.LogUserHeaderTrustedCIDRs)
	if err != nil {
		return nil, err
	}
	var alertsURL *url.URL
	if strings.TrimSpace(cfg.AlertsBackendURL) != "" {
		alertsURL, err = url.Parse(cfg.AlertsBackendURL)
		if err != nil {
			return nil, fmt.Errorf("invalid alerts backend URL: %w", err)
		}
	}

	level := slog.LevelInfo
	switch strings.ToLower(cfg.LogLevel) {
	case "debug":
		level = slog.LevelDebug
	case "warn":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	}

	baseLogger := slog.Default()
	if baseLogger == nil {
		baseLogger = slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: level}))
	}
	schema, err := ParseLogFieldSchema(cfg.LogFieldSchema)
	if err != nil {
		return nil, err
	}
	body, err := ParseLogBodyFormat(cfg.LogBodyFormat)
	if err != nil {
		return nil, err
	}
	if err := cfg.Tracing.Validate(); err != nil {
		return nil, err
	}
	logHandler := newSchemaHandler(&levelFilterHandler{
		inner: baseLogger.Handler(),
		min:   level,
	}, schema)
	if schema == logSchemaLegacy && cfg.Tracing.Endpoint != "" {
		logHandler = &schemaHandler{inner: logHandler, mode: schema}
	}
	logger := slog.New(NewRedactingHandler(newBodyHandler(logHandler, body))).With("component", "proxy")

	maxConcurrent := cfg.MaxConcurrent
	if maxConcurrent < 0 {
		maxConcurrent = 0
	}
	ratePerSec := cfg.RatePerSecond
	if ratePerSec < 0 {
		ratePerSec = 0
	}
	rateBurst := cfg.RateBurst
	if rateBurst < 0 {
		rateBurst = 0
	}
	cbFail := cfg.CBFailThreshold
	if cbFail == 0 {
		cbFail = 5
	}
	cbOpen := cfg.CBOpenDuration
	if cbOpen == 0 {
		// 2 s is short enough that users barely notice a trip while still damping
		// burst storms. Coalescing and caching protect the backend between probes.
		cbOpen = 2 * time.Second
	}
	cbWindow := cfg.CBWindowDuration
	if cbWindow <= 0 {
		cbWindow = 30 * time.Second
	}

	// Build HTTP client optimized for high-concurrency single-backend proxying.
	// Go defaults (MaxIdleConnsPerHost=2) cause ephemeral port exhaustion under load.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.MaxIdleConns = 256                 // total idle connections across all hosts
	transport.MaxIdleConnsPerHost = 256          // VL is the only backend — all slots for it
	transport.MaxConnsPerHost = 0                // unlimited concurrent connections to VL
	transport.IdleConnTimeout = 90 * time.Second // reuse connections for 90s
	backendTimeout := cfg.BackendTimeout
	if backendTimeout <= 0 {
		backendTimeout = 120 * time.Second
	}
	backendMinVersion := normalizeSemverString(cfg.BackendMinVersion)
	if backendMinVersion == "" {
		backendMinVersion = "v1.49.0"
	}
	if _, _, _, ok := parseSemverTriplet(backendMinVersion); !ok {
		return nil, fmt.Errorf("invalid backend minimum version %q", backendMinVersion)
	}
	backendVersionCheckTimeout := cfg.BackendVersionCheckTimeout
	if backendVersionCheckTimeout <= 0 {
		backendVersionCheckTimeout = 5 * time.Second
	}
	transport.ResponseHeaderTimeout = backendTimeout
	transport.DisableCompression = true // proxy owns Accept-Encoding via applyBackendHeaders
	if cfg.BackendTLSSkip {
		transport.TLSClientConfig = &tls.Config{InsecureSkipVerify: true} // #nosec G402 -- intentional, opt-in via BackendTLSSkip; nosemgrep: problem-based-packs.insecure-transport.go-stdlib.bypass-tls-verification,go.lang.security.audit.crypto.missing-ssl-minversion.missing-ssl-minversion
	}
	readBuf := cfg.BackendReadBufferSize
	if readBuf <= 0 {
		readBuf = 64 * 1024
	}
	writeBuf := cfg.BackendWriteBufferSize
	if writeBuf <= 0 {
		writeBuf = 64 * 1024
	}
	transport.ReadBufferSize = readBuf
	transport.WriteBufferSize = writeBuf
	tailTransport := transport.Clone()
	// Use a short ResponseHeaderTimeout so that openNativeTailStream fails fast when
	// VL's tail endpoint is unavailable or slow to send headers (triggering synthetic
	// fallback). Unlike a request-context timeout, ResponseHeaderTimeout only guards
	// the header phase; subsequent body reads (NDJSON streaming) are not affected, so
	// the forwarded WebSocket session can live as long as the client remains connected.
	tailTransport.ResponseHeaderTimeout = 5 * time.Second
	versionFrom, declaredRelease, err := newVersionSource(cfg, transport)
	if err != nil {
		return nil, err
	}

	maxLines := cfg.MaxLines
	if maxLines <= 0 {
		maxLines = DefaultMaxLines
	}

	credDigest := newCredentialDigest(cfg.CacheKeySecret, cfg.PeerAuthToken)
	backendHeaders := maps.Clone(cfg.BackendHeaders)
	if backendHeaders == nil {
		backendHeaders = make(map[string]string)
	}
	if cfg.BackendBasicAuth != "" {
		encoded := base64Encode(cfg.BackendBasicAuth)
		backendHeaders["Authorization"] = "Basic " + encoded
	}
	registerInstrumentation := true
	if cfg.RegisterInstrumentation != nil {
		registerInstrumentation = *cfg.RegisterInstrumentation
	}
	forwardCookies := make(map[string]bool, len(cfg.ForwardCookies))
	for _, cookieName := range cfg.ForwardCookies {
		cookieName = strings.TrimSpace(cookieName)
		if cookieName == "" {
			continue
		}
		forwardCookies[cookieName] = true
	}
	tailAllowedOrigins := make(map[string]struct{}, len(cfg.TailAllowedOrigins))
	for _, origin := range cfg.TailAllowedOrigins {
		origin = strings.TrimSpace(origin)
		if origin == "" {
			continue
		}
		tailAllowedOrigins[origin] = struct{}{}
	}
	metadataFieldMode := normalizeMetadataFieldMode(cfg.MetadataFieldMode)
	rejectDottedNames, err := resolveDottedNames(cfg.LogQLDottedNames, cfg.LabelStyle, metadataFieldMode)
	if err != nil {
		return nil, err
	}
	labelBrowse, err := resolveLabelBrowse(cfg.LabelBrowseExtensions, cfg.LabelStyle, metadataFieldMode, cfg.LabelValuesIndexedCache)
	if err != nil {
		return nil, err
	}
	queryRangeMaxParallel := cfg.QueryRangeMaxParallel
	if queryRangeMaxParallel <= 0 {
		queryRangeMaxParallel = 2
	}
	queryRangeParallelMax := cfg.QueryRangeParallelMax
	if queryRangeParallelMax <= 0 {
		queryRangeParallelMax = queryRangeMaxParallel
	}
	queryRangeParallelMin := cfg.QueryRangeParallelMin
	if queryRangeParallelMin <= 0 {
		queryRangeParallelMin = 2
	}
	if queryRangeParallelMax < 1 {
		queryRangeParallelMax = 1
	}
	if queryRangeParallelMin > queryRangeParallelMax {
		queryRangeParallelMin = queryRangeParallelMax
	}
	if queryRangeParallelMin < 1 {
		queryRangeParallelMin = 1
	}
	queryRangeLatencyTarget := cfg.QueryRangeLatencyTarget
	if queryRangeLatencyTarget <= 0 {
		queryRangeLatencyTarget = 1500 * time.Millisecond
	}
	queryRangeLatencyBackoff := cfg.QueryRangeLatencyBackoff
	if queryRangeLatencyBackoff <= 0 {
		queryRangeLatencyBackoff = 3 * time.Second
	}
	if queryRangeLatencyBackoff < queryRangeLatencyTarget {
		queryRangeLatencyBackoff = queryRangeLatencyTarget * 2
	}
	queryRangeAdaptiveCooldown := cfg.QueryRangeAdaptiveCooldown
	if queryRangeAdaptiveCooldown <= 0 {
		queryRangeAdaptiveCooldown = 30 * time.Second
	}
	queryRangeErrorBackoffThreshold := cfg.QueryRangeErrorBackoffThreshold
	if queryRangeErrorBackoffThreshold <= 0 || queryRangeErrorBackoffThreshold > 1 {
		queryRangeErrorBackoffThreshold = 0.02
	}
	queryRangeFreshness := cfg.QueryRangeFreshness
	if queryRangeFreshness <= 0 {
		queryRangeFreshness = 10 * time.Minute
	}
	queryRangeRecentCacheTTL := cfg.QueryRangeRecentCacheTTL
	if queryRangeRecentCacheTTL < 0 {
		queryRangeRecentCacheTTL = 0
	}
	queryRangeHistoryCacheTTL := cfg.QueryRangeHistoryCacheTTL
	if queryRangeHistoryCacheTTL < 0 {
		queryRangeHistoryCacheTTL = 0
	}
	queryRangePrefilterMinWindows := cfg.QueryRangePrefilterMinWindows
	if queryRangePrefilterMinWindows <= 0 {
		queryRangePrefilterMinWindows = 8
	}
	queryRangeExpensiveHitThreshold := cfg.QueryRangeExpensiveHitThreshold
	if queryRangeExpensiveHitThreshold <= 0 {
		queryRangeExpensiveHitThreshold = 2000
	}
	queryRangeExpensiveMaxParallel := cfg.QueryRangeExpensiveMaxParallel
	if queryRangeExpensiveMaxParallel <= 0 {
		queryRangeExpensiveMaxParallel = 1
	}
	if queryRangeExpensiveMaxParallel > queryRangeParallelMax {
		queryRangeExpensiveMaxParallel = queryRangeParallelMax
	}
	queryRangeWindowTimeout := cfg.QueryRangeWindowTimeout
	if queryRangeWindowTimeout < 0 {
		queryRangeWindowTimeout = 0
	}
	queryRangeBackgroundWarmMaxWindows := cfg.QueryRangeBackgroundWarmMaxWindows
	if queryRangeBackgroundWarmMaxWindows <= 0 {
		queryRangeBackgroundWarmMaxWindows = 24
	}
	recentTailRefreshWindow := cfg.RecentTailRefreshWindow
	if recentTailRefreshWindow <= 0 {
		recentTailRefreshWindow = 2 * time.Minute
	}
	recentTailRefreshMaxStaleness := cfg.RecentTailRefreshMaxStaleness
	if recentTailRefreshMaxStaleness <= 0 {
		recentTailRefreshMaxStaleness = 15 * time.Second
	}
	warmupMaxJitter := cfg.WarmupMaxJitter
	if warmupMaxJitter < 0 {
		warmupMaxJitter = 0
	}
	tailMode := cfg.TailMode
	if tailMode == "" {
		tailMode = TailModeAuto
	}
	switch tailMode {
	case TailModeAuto, TailModeNative, TailModeSynthetic:
	default:
		return nil, fmt.Errorf("invalid tail mode %q", tailMode)
	}
	labelValuesHotLimit := cfg.LabelValuesHotLimit
	if labelValuesHotLimit <= 0 {
		labelValuesHotLimit = 200
	}
	labelValuesIndexMaxEntries := cfg.LabelValuesIndexMaxEntries
	if labelValuesIndexMaxEntries <= 0 {
		labelValuesIndexMaxEntries = 200000
	}
	if labelValuesIndexMaxEntries < labelValuesHotLimit {
		labelValuesIndexMaxEntries = labelValuesHotLimit
	}
	labelValuesIndexPersistInterval := cfg.LabelValuesIndexPersistInterval
	if labelValuesIndexPersistInterval <= 0 {
		labelValuesIndexPersistInterval = 30 * time.Second
	}
	labelValuesIndexStartupStale := cfg.LabelValuesIndexStartupStale
	if labelValuesIndexStartupStale <= 0 {
		labelValuesIndexStartupStale = 60 * time.Second
	}
	labelValuesIndexPeerWarmTimeout := cfg.LabelValuesIndexPeerWarmTimeout
	if labelValuesIndexPeerWarmTimeout <= 0 {
		labelValuesIndexPeerWarmTimeout = 5 * time.Second
	}
	labelValuesPersistPath := strings.TrimSpace(cfg.LabelValuesIndexPersistPath)
	if err := ensureWritableSnapshotPath(labelValuesPersistPath); err != nil {
		return nil, fmt.Errorf("label-values index persistence path %q is not writable: %w", labelValuesPersistPath, err)
	}
	patternsPersistInterval := cfg.PatternsPersistInterval
	if patternsPersistInterval <= 0 {
		patternsPersistInterval = 30 * time.Second
	}
	patternsStartupStale := cfg.PatternsStartupStale
	if patternsStartupStale <= 0 {
		patternsStartupStale = 60 * time.Second
	}
	patternsPeerWarmTimeout := cfg.PatternsPeerWarmTimeout
	if patternsPeerWarmTimeout <= 0 {
		patternsPeerWarmTimeout = 5 * time.Second
	}
	patternsPersistPath := strings.TrimSpace(cfg.PatternsPersistPath)
	if err := ensureWritableSnapshotPath(patternsPersistPath); err != nil {
		return nil, fmt.Errorf("patterns persistence path %q is not writable: %w", patternsPersistPath, err)
	}

	answerCacheTTLs, err := newAnswerCacheTTLs(cfg.AnswerCacheTTLs)
	if err != nil {
		return nil, err
	}
	answerSettledTTLs, err := newAnswerSettledTTLs(cfg.AnswerCacheSettledTTLs, cfg.AnswerCacheTTLs)
	if err != nil {
		return nil, err
	}
	answerSettledDeleteQuiet := cfg.AnswerCacheSettledDeleteQuiet
	if answerSettledDeleteQuiet == 0 {
		answerSettledDeleteQuiet = DefaultAnswerSettledDeleteQuiet
	}
	if err := ValidateAnswerCacheSettledDeleteQuiet(answerSettledDeleteQuiet); err != nil {
		return nil, err
	}
	labelCacheTTL := CacheTTLs["labels"]
	if cfg.LabelCacheTTL > 0 {
		labelCacheTTL = cfg.LabelCacheTTL
	}

	labelTranslator := NewLabelTranslator(cfg.LabelStyle, cfg.FieldMappings)
	if cfg.TranslateOTel != nil {
		labelTranslator.SetTranslateOTel(*cfg.TranslateOTel)
	}
	labelMode, err := ParseFieldMappingLabelMode(string(cfg.FieldMappingLabelMode))
	if err != nil {
		return nil, err
	}
	labelTranslator.SetFieldMappingLabelMode(labelMode)
	fieldValues, err := parseFieldValueTranslation(cfg.FieldValueTranslation)
	if err != nil {
		return nil, err
	}
	// After the mode: a declared base name of a mapped field is a query name of
	// that field in the alias and both modes.
	declaredLabelFields := buildDeclaredLabelFields(cfg.StreamFields, cfg.ExtraLabelFields, labelTranslator)
	patternsEnabled := true
	if cfg.PatternsEnabled != nil {
		patternsEnabled = *cfg.PatternsEnabled
	}
	tenantLimitsAllowPublish := append([]string(nil), cfg.TenantLimitsAllowPublish...)
	if len(tenantLimitsAllowPublish) == 0 {
		tenantLimitsAllowPublish = append([]string(nil), defaultTenantLimitsAllowPublish...)
	}
	tenantDefaultLimits := cloneStringAnyMap(cfg.TenantDefaultLimits)
	tenantLimits := cloneTenantLimitsMap(cfg.TenantLimits)
	if err := validateTenantLimitOverrides(tenantDefaultLimits, tenantLimits, backendTimeout); err != nil {
		return nil, err
	}
	patternsCustom := normalizeCustomPatterns(cfg.PatternsCustom)
	proxyMetrics := metrics.NewMetricsWithDurationBuckets(cfg.MetricsMaxTenants, cfg.MetricsMaxClients, cfg.MetricsExportSensitiveLabels, cfg.MetricsDurationBuckets)
	if cfg.Cache != nil {
		proxyMetrics.SetCacheStatsProvider(cfg.Cache.Stats)
	}

	coldRouter, err := NewColdRouter(cfg.ColdBackend, logger)
	if err != nil {
		return nil, fmt.Errorf("cold backend: %w", err)
	}

	p := &Proxy{
		versionSource: versionFrom,
		backend:       u,
		rulerBackend:  rulerURL,
		alertsBackend: alertsURL,
		client: &http.Client{
			Timeout:   backendTimeout,
			Transport: transport,
		},
		tailClient: &http.Client{
			Transport: tailTransport,
		},
		cache:                                 cfg.Cache,
		compatCache:                           cfg.CompatCache,
		logOrder:                              order,
		indexStore:                            newIndexStore(cfg.IndexStore, cfg.IndexStoreTenantMaxBytes),
		indexStoreUnavailable:                 cfg.IndexStoreUnavailable,
		log:                                   logger,
		metrics:                               proxyMetrics,
		queryTracker:                          &metrics.QueryTracker{},
		coalescer:                             newCoalescer(cfg.CoalescerDisabled),
		errorFlights:                          newErrorFlights(cfg),
		errorCacheDisabled:                    cfg.ErrorCache.Disabled,
		errorCacheTransientTTL:                max(cfg.ErrorCache.TransientTTL, 0),
		errorCacheDataTTL:                     max(cfg.ErrorCache.DataTTL, 0),
		errorCacheRefusalTTL:                  max(cfg.ErrorCache.RefusalTTL, 0),
		errorCacheMaxEntries:                  cfg.ErrorCache.MaxEntries,
		errorCachePeerSync:                    !cfg.ErrorCache.PeerSyncDisabled,
		vlRefusalPrediction:                   !cfg.VLRefusalPredictionDisabled,
		buildVersion:                          cmp.Or(cfg.BuildVersion, "dev"),
		limiter:                               mw.NewRateLimiter(maxConcurrent, ratePerSec, rateBurst),
		backendBudget:                         newBackendBudget(maxConcurrent),
		breaker:                               mw.NewCircuitBreaker(cbFail, 3, cbOpen, cbWindow),
		tenantMap:                             maps.Clone(cfg.TenantMap),
		tenantLabel:                           cfg.TenantLabel,
		authEnabled:                           cfg.AuthEnabled,
		requireTenantHeader:                   cfg.RequireTenantHeader,
		allowGlobalTenant:                     cfg.AllowGlobalTenant,
		strictTenantRouting:                   cfg.StrictTenantRouting,
		forwardTenantHeader:                   cfg.ForwardTenantHeader,
		maxLines:                              maxLines,
		rangeMetricRowLimit:                   cfg.RangeMetricRowLimit,
		orderedJSONMaxBytes:                   cfg.OrderedJSONMetricMaxBytes,
		orderedJSONMaxSamples:                 cfg.OrderedJSONMetricMaxSamples,
		labelFilterRefillMaxPages:             max(cfg.LabelFilterRefillMaxPages, 0),
		maxStatsQuerySeries:                   cfg.MaxStatsQuerySeries,
		drilldownSeriesLimitMode:              cfg.DrilldownSeriesLimitMode,
		drilldownSeriesLimitSplit:             cfg.DrilldownSeriesLimitSplitInterval,
		drilldownSeriesLimitInstantSplit:      cfg.DrilldownSeriesLimitInstantSplitInterval,
		statsQueryRangeSem:                    makeStatsQueryRangeSem(cfg.StatsQueryRangeConcurrency),
		heavyQueryLimiter:                     newHeavyQueryLimiter(cfg.BackendMaxConcurrentHeavyQueries, cfg.BackendHeavyQueryQueueWait),
		statsSplitMaxParts:                    cfg.BackendStatsSplitMaxParts,
		statsSplitStreams:                     newPresenceSplitStreamCache(),
		labelWarmBackoff:                      newLabelWarmBackoff(),
		execLimits:                            withMetadataSeriesReadRows(resolveExecutionLimits(cfg.ExecutionLimits), cfg.MetadataSeriesMaxReadRows),
		backendHeavyQueryMinRange:             resolveHeavyQueryMinRange(cfg.BackendHeavyQueryMinRange),
		statsQueryRangeInterQueryDelay:        time.Duration(cfg.StatsQueryRangeInterQueryDelayMs) * time.Millisecond,
		drilldownCoalescer:                    makeDrilldownBurstCoalescer(cfg.DrilldownBurstWindowMs, cfg.DrilldownBurstMaxFields),
		forwardHeaders:                        append([]string(nil), cfg.ForwardHeaders...),
		forwardCookies:                        forwardCookies,
		backendHeaders:                        backendHeaders,
		credentialDigest:                      credDigest,
		backendHeadersInKeys:                  credDigest.headerValues(backendHeaders),
		backendCompression:                    normalizeBackendCompression(cfg.BackendCompression),
		backendLoopback:                       computeBackendLoopback(u),
		clientResponseCompression:             cfg.ClientResponseCompression,
		clientResponseCompressionMinBytes:     cfg.ClientResponseCompressionMinBytes,
		backendMinVersion:                     backendMinVersion,
		backendAllowUnsupportedVersion:        cfg.BackendAllowUnsupportedVersion,
		backendVersionCheckTimeout:            backendVersionCheckTimeout,
		backendVersionStrict:                  cfg.BackendVersionStrict,
		derivedFields:                         cfg.DerivedFields,
		streamResponse:                        cfg.StreamResponse,
		emitStructuredMetadata:                cfg.EmitStructuredMetadata,
		backendDefaultMsgValue:                cfg.BackendDefaultMsgValue,
		jsonLineFieldsAsLineKeys:              cfg.JSONLineFieldsAsLineKeys,
		detectedLevelBodyScan:                 !cfg.DisableDetectedLevelBodyScan,
		serviceNameStreamLabelOnly:            cfg.ServiceNameStreamLabelOnly,
		structuredMetadataSeries:              cfg.StructuredMetadataSeriesIdentity,
		streamedAnswerWriteTimeout:            cfg.StreamedAnswerWriteTimeout,
		serviceNameStreamRoute:                cfg.ServiceNameStreamRoute,
		serviceNameRouteMinWindow:             cfg.ServiceNameStreamRouteMinWindow,
		serviceNameRouteViolationTTL:          cfg.ServiceNameStreamRouteViolationTTL,
		loweringShadow:                        newLoweringShadow(cfg.TranslateShadowSample),
		queryPlanLowering:                     !cfg.DisableQueryPlanLowering,
		flippedConstructs:                     QueryPlanFlippedConstructs,
		flippedLogStages:                      lower.LogStagesOf(QueryPlanFlippedLogStages),
		queryStatsVictoriaLogsMode:            cfg.QueryStatsMode == QueryStatsModeVictoriaLogs,
		queryStatsExactMetricBytes:            cfg.QueryStatsExactMetricBytes,
		queryStatsExactLogLines:               cfg.QueryStatsExactLogLines,
		patternsEnabled:                       patternsEnabled,
		deleteAPIEnabled:                      cfg.DeleteAPIEnabled,
		deleteAPIAuthToken:                    cfg.DeleteAPIAuthToken,
		deleteTombstones:                      newDeleteTombstonesFor(cfg),
		deleteTombstoneSyncInterval:           deleteTombstoneSyncIntervalOf(cfg),
		clientAuth:                            cfg.ClientAuth,
		forwardsAuthorization:                 forwardsAuthorizationHeader(cfg.ForwardHeaders),
		tenantMapFileSet:                      cfg.TenantMapFile != "",
		patternsAutodetectFromQueries:         cfg.PatternsAutodetectFromQueries,
		patternsCounts:                        cfg.PatternsCounts,
		patternsExactMaxLines:                 cfg.PatternsExactMaxLines,
		patternState:                          newPatternStateStoreFor(cfg.PatternsStateMaxBytes, cfg.PatternsStateStreamIdle, cfg.PatternsStateMaxBuildLines),
		patternsOwnerForwardTimeout:           cfg.PatternsOwnerForwardTimeout,
		patternsOwnerForwardMargin:            cfg.PatternsOwnerForwardMargin,
		fleetFlight:                           newFleetFlight(cfg.FleetFlight),
		patternsFullRange:                     cfg.PatternsFullRange,
		patternsTrainHorizon:                  patternsTrainHorizon(cfg.PatternsTrainHorizon, patternModel{retain: cfg.PatternsLokiRetainFor, chunkAge: cfg.PatternsLokiMaxChunkAge}),
		patternsModel:                         patternModel{retain: cfg.PatternsLokiRetainFor, chunkAge: cfg.PatternsLokiMaxChunkAge},
		patternsSelectorScope:                 cfg.PatternsSelectorScope,
		exactParserSeriesIdentity:             cfg.ExactParserSeriesIdentity,
		alignQueriesWithStep:                  cfg.AlignQueriesWithStep,
		stepMode:                              stepMode,
		stepFloor:                             cfg.RangeMetricMinStep,
		stepCeiling:                           cfg.RangeMetricMaxStep,
		stepBudgetBytes:                       cfg.RangeMetricStepBudgetBytes,
		stepMaxPoints:                         cfg.RangeMetricMaxPointsPerSeries,
		stepVerdicts:                          newStepVerdicts(),
		patternsCustom:                        patternsCustom,
		labelTranslator:                       labelTranslator,
		fieldValues:                           fieldValues,
		metadataFieldMode:                     metadataFieldMode,
		rejectDottedNames:                     rejectDottedNames,
		labelBrowse:                           labelBrowse,
		streamFieldsMap:                       buildStreamFieldsMap(cfg.StreamFields),
		declaredLabelFields:                   declaredLabelFields,
		declaredLabelNames:                    declaredLabelNamesOf(cfg.StreamFields, cfg.ExtraLabelFields),
		peerCache:                             cfg.PeerCache,
		peerAuthToken:                         cfg.PeerAuthToken,
		peerInsecureIPAllowlist:               cfg.PeerInsecureIPAllowlist,
		registerInstrumentation:               registerInstrumentation,
		enablePprof:                           cfg.EnablePprof,
		enableQueryAnalytics:                  cfg.EnableQueryAnalytics,
		basicQueryAnalytics:                   cfg.BasicQueryAnalytics,
		adminAuthToken:                        cfg.AdminAuthToken,
		metricsConcurrencyLimiter:             buildConcurrencyLimiter(cfg.MetricsMaxConcurrency),
		tailAllowedOrigins:                    tailAllowedOrigins,
		tailMode:                              tailMode,
		tailBackendRetryWindow:                max(cfg.TailBackendRetryWindow, 0),
		tailRetryInitialBackoff:               tailRetryInitialBackoff,
		tailRetryMaxBackoff:                   tailRetryMaxBackoff,
		tailSettle:                            parseRiskProbeDuration(cfg.TailSettleDelay, tailSettleDelay),
		metricsTrustProxyHeaders:              cfg.MetricsTrustProxyHeaders,
		tenantLimitsAllowPublish:              tenantLimitsAllowPublish,
		tenantDefaultLimits:                   tenantDefaultLimits,
		tenantLimits:                          tenantLimits,
		tenantBoundOverrides:                  hasTenantBoundOverrides(tenantDefaultLimits, tenantLimits),
		defaultMaxQueryLength:                 cfg.DefaultMaxQueryLength,
		numericProbe:                          numericProbeBoundsOf(cfg),
		numericGuardMaxQueryBytes:             cfg.NumericFilterGuardMaxQueryBytes,
		maxEntriesLimitCap:                    cfg.MaxEntriesLimitCap,
		translationCache:                      cache.NewForLayer(5*time.Minute, 5000, cache.LayerLoki),
		streamFieldNamesCache:                 cache.NewForLayer(30*time.Second, 500, cache.LayerVL),
		queryRangeWindowing:                   cfg.QueryRangeWindowingEnabled && cfg.QueryRangeSplitInterval > 0,
		queryRangeSplitInterval:               cfg.QueryRangeSplitInterval,
		queryRangeMaxParallel:                 queryRangeMaxParallel,
		queryRangeAdaptiveParallel:            cfg.QueryRangeAdaptiveParallel,
		queryRangeParallelMin:                 queryRangeParallelMin,
		queryRangeParallelMax:                 queryRangeParallelMax,
		queryRangeLatencyTarget:               queryRangeLatencyTarget,
		queryRangeLatencyBackoff:              queryRangeLatencyBackoff,
		queryRangeAdaptiveCooldown:            queryRangeAdaptiveCooldown,
		queryRangeErrorBackoffThreshold:       queryRangeErrorBackoffThreshold,
		queryRangeParallelCurrent:             queryRangeParallelMin,
		queryRangeFreshness:                   queryRangeFreshness,
		queryRangeRecentCacheTTL:              queryRangeRecentCacheTTL,
		queryRangeHistoryCacheTTL:             queryRangeHistoryCacheTTL,
		queryRangePrefilterIndexStats:         cfg.QueryRangePrefilterIndexStats,
		queryRangePrefilterMinWindows:         queryRangePrefilterMinWindows,
		queryRangeSpanMax:                     max(cfg.QueryRangeSpanMax, 0),
		queryRangeStreamAwareBatching:         cfg.QueryRangeStreamAwareBatching,
		queryRangeExpensiveWindowHitThreshold: queryRangeExpensiveHitThreshold,
		queryRangeExpensiveWindowMaxParallel:  queryRangeExpensiveMaxParallel,
		queryRangeAlignWindows:                cfg.QueryRangeAlignWindows,
		queryRangeExtentCache:                 cfg.QueryRangeExtentCache,
		queryRangeExtentCacheTTL:              max(cfg.QueryRangeExtentCacheTTL, 0),
		statsExtentStores:                     newStatsExtentStoreGroup(statsExtentStoreSlots),
		parseRiskProbeCacheTTL:                parseRiskProbeDuration(cfg.ParseRiskProbeCacheTTL, defaultParseRiskProbeCacheTTL),
		parseRiskProbeSettle:                  parseRiskProbeDuration(cfg.ParseRiskProbeSettle, defaultParseRiskProbeSettle),
		queryRangeWindowTimeout:               queryRangeWindowTimeout,
		queryRangePartialResponses:            cfg.QueryRangePartialResponses,
		queryRangeBackgroundWarm:              cfg.QueryRangeBackgroundWarm,
		queryRangeBackgroundWarmMaxWindows:    queryRangeBackgroundWarmMaxWindows,
		recentTailRefreshEnabled:              cfg.RecentTailRefreshEnabled,
		recentTailRefreshWindow:               recentTailRefreshWindow,
		recentTailRefreshMaxStaleness:         recentTailRefreshMaxStaleness,
		warmupMaxJitter:                       warmupMaxJitter,
		labelsCacheWarm:                       !cfg.DisableLabelsCacheWarm,
		labelValuesIndexedCache:               cfg.LabelValuesIndexedCache,
		cacheHandover:                         newCacheHandoverState(cfg),
		labelValuesHotLimit:                   labelValuesHotLimit,
		labelValuesIndexMaxEntries:            labelValuesIndexMaxEntries,
		labelValuesIndexPersistPath:           labelValuesPersistPath,
		labelValuesIndexPersistInterval:       labelValuesIndexPersistInterval,
		labelValuesIndexStartupStale:          labelValuesIndexStartupStale,
		labelValuesIndexPeerWarmTimeout:       labelValuesIndexPeerWarmTimeout,
		patternsPersistPath:                   patternsPersistPath,
		patternsPersistInterval:               patternsPersistInterval,
		patternsStartupStale:                  patternsStartupStale,
		patternsPeerWarmTimeout:               patternsPeerWarmTimeout,
		patternsPersistStop:                   make(chan struct{}),
		patternsPersistDone:                   make(chan struct{}),
		patternsSnapshotEntries:               make(map[string]patternSnapshotEntry),
		labelValuesIndexPersistStop:           make(chan struct{}),
		labelValuesIndexPersistDone:           make(chan struct{}),
		keepWarmStop:                          make(chan struct{}),
		caps:                                  capability.New(capability.Options{}),
		backendReprobeInterval:                max(cfg.BackendVersionReprobeInterval, 0),
		backendFeatureProbesDisabled:          cfg.BackendFeatureProbesDisabled,
		flagScreenAskAfter:                    cfg.FlagScreenAskAfter,
		storesOnRequestPath:                   cfg.StoresOnRequestPath,
		storesHeldUntilWait:                   cfg.StoresHeldUntilWait,
		labelValuesIndex:                      make(map[string]*labelValuesIndexState),
		readCacheKeyMemo:                      make(map[canonicalReadCacheMemoKey]string, 2048),
		coldRouter:                            coldRouter,
		cacheTTLLabels:                        labelCacheTTL,
		cacheTTLLabelValues:                   labelCacheTTL,
		answerCacheTTLs:                       answerCacheTTLs,
		answerEpochs:                          newAnswerEpochs(cfg.Cache),
		answerSettledDeleteQuiet:              answerSettledDeleteQuiet,
		metadataNegativeCacheTTL:              effectiveMetadataNegativeTTL(cfg.Cache.DiskMinTTL(), cfg.PeerCache.WriteThroughMinTTL()),
		debugLogRawQueries:                    cfg.DebugLogRawQueries,
		debugVLCallsHeader:                    cfg.DebugVLCallsHeader,
		slowQueryThreshold:                    cfg.SlowQueryThreshold,
		slowUpstreamThreshold:                 cfg.SlowUpstreamThreshold,
		slowQueryLogRawQueries:                cfg.SlowQueryLogRawQueries,
		logCompact:                            cfg.LogCompact,
		logSchema:                             schema,
		logBody:                               body,
		slowLogLevel:                          slowLogLevel,
		slowLogOff:                            slowLogOff,
		logUser:                               logUser,
		metadataDefaultLookback:               cfg.MetadataDefaultLookback,
		metadataCacheFreshness:                max(cfg.MetadataCacheFreshness, 0),
		maxStatsCacheFreshness:                max(cfg.MaxStatsCacheFreshness, 0),
		metadataMaxStaleness:                  max(cfg.MetadataMaxStaleness, 0),
		metadataEdgeRefreshBudget:             max(cfg.MetadataEdgeRefreshBudget, 0),
		drilldownMaxStaleness:                 max(cfg.DrilldownMaxStaleness, 0),
		drilldownAnswerBudget:                 max(cfg.DrilldownAnswerBudget, 0),
		drilldownMaxBackgroundRefreshes:       max(cfg.DrilldownMaxBackgroundRefreshes, 0),
		drilldownChartMaxBytes:                max(cfg.DrilldownChartMaxBytes, 0),
		drilldownScanTimeout:                  cfg.DrilldownScanTimeout,
	}
	if p.patternState != nil {
		p.patternState.model = p.patternsModel
	}
	p.observeLearnedAliases(p.labelTranslator)
	if p.enableQueryAnalytics {
		p.queryTracker = metrics.NewQueryTracker(10000)
	}
	if p.observeQueryCosts() {
		p.observeVLReads()
	}
	if p.debugVLCallsHeader {
		p.countVLCalls()
	}
	p.metrics.SetCacheLayerStatsProvider(p.cacheLayerStats)
	p.metrics.SetCacheSignalStatsProvider(p.cacheSignalStats)
	p.metrics.SetCacheTTLProvider(p.cacheTTLs)
	p.metrics.SetCacheSizingStatsProvider(p.cacheSizingStats)
	if p.heavyQueryLimiter != nil {
		p.metrics.SetHeavyQueryStatsProvider(p.heavyQueryLimiter.stats)
	}
	coalescerStats := func() metrics.CoalescerStats {
		return metrics.CoalescerStats{
			Total:     p.coalescer.CoalescedTotal.Load(),
			Saved:     p.coalescer.CoalescedSaved.Load(),
			WaitCount: p.coalescer.WaitCount.Load(),
			WaitNanos: p.coalescer.WaitNanos.Load(),
		}
	}
	p.metrics.SetCoalescerStatsProvider(coalescerStats)
	if _, _, on := cfg.Cache.Tiers(); on || cfg.CompatCache != nil {
		p.buildCosts = newBuildCostLedger(cfg.Cache.MaxEntries() + cfg.CompatCache.MaxEntries())
	}
	p.coalescer.OnShare = p.coalescedCallShared
	if p.drilldownCoalescer != nil {
		p.drilldownCoalescer.onJoined = func(ctx context.Context) { p.noteSharedWork(ctx, metrics.ReuseBurst, metrics.VLWork{}, false) }
	}
	p.metrics.SetErrorFlightStatsProvider(p.errorFlightStats)
	// A release leaves the capability window six re-probe intervals (and a probe round) after it was last seen: behind a
	// load balancer each read reaches one random member, and a window this wide keeps the chance that an older member
	// is missed by every read of it small. With no periodic round the layer's default window stands.
	if p.backendReprobeInterval > 0 {
		p.caps.SetWindow(capabilityWindowIntervals*p.backendReprobeInterval + p.probeRoundTimeout())
	}
	p.caps.Subscribe(p.onCapabilityChange)
	p.caps.Declare(declaredRelease)
	p.metrics.SetCapabilityStatsProvider(p.capabilityStats)
	p.metrics.SetCacheLayerCoalescerStatsProvider(func() [cache.LayerCount]metrics.CoalescerStats {
		// This coalescer's integrated call sites wrap raw VL HTTP operations;
		// it does not represent resident Loki response-cache entries.
		var layers [cache.LayerCount]metrics.CoalescerStats
		layers[cache.LayerVL] = coalescerStats()
		return layers
	})
	p.metadataScanLimiter = newMetadataScanLimiter(cfg.BackendMaxConcurrentMetadataScans, resolveMetadataScanFloor(cfg.BackendMinConcurrentMetadataScans),
		cfg.BackendHeavyQueryQueueWait, resolveMetadataScanHeadroom(cfg.BackendMetadataScanMemoryHeadroom),
		resolveMetadataScanTolerance(cfg.BackendMetadataScanLatencyTolerance), p.sampleBackendSignals)
	if p.metadataScanLimiter != nil {
		p.metadataScanLimiter.localCalls = func() int { return int(p.selectCallsInFlight.Load()) }
	}
	p.statsMemoryMaxParts = cfg.StatsMemoryMaxParts
	p.backendRetry = newBackendRetryPolicy(cfg.BackendRetryAttempts, cfg.BackendRetryMaxWait, cfg.BackendRetryBudgetRatio)
	p.metadataInventoryParallelism = resolveMetadataInventoryParallelism(cfg.MetadataInventoryParallelism)
	p.metadataInventoryPrefetch = cfg.MetadataInventoryPrefetch
	p.inventoryReads = newInventoryReadLimiter(cfg.MetadataInventoryMaxConcurrentReads)
	p.inventoryWarm = newInventoryWarmRegistry(cfg.MetadataInventoryWarmHorizon, cfg.MetadataInventoryWarmTenants, cfg.MetadataInventoryWarmLabelValues)
	p.inventoryWarmHighCard = cfg.MetadataInventoryWarmHighCard
	if cfg.LogRequestSampleRate > 1 {
		p.logSampleN = uint64(cfg.LogRequestSampleRate)
	}
	p.requestSampler = observability.NewRequestSampler()
	if cfg.LogStatsInterval > 0 {
		p.requestSampler.DigestInterval = cfg.LogStatsInterval
	}
	if cfg.LogRateThreshold > 0 {
		p.requestSampler.QuietThreshold = int64(cfg.LogRateThreshold)
	}

	// Wire the decomposed Handler: copy deps (shared pointers), immutable config, and
	// initialise a fresh State.  The Proxy struct still holds the live mutable fields;
	// State on the Handler is the canonical home for those fields once receiver
	// migration completes in a follow-on PR.
	// The startup compatibility check probes the version; later probes run only
	// while it stays unknown (see maybeReprobeBackendVersion).
	p.backendVersionProbedAt.Store(time.Now().UnixNano())
	p.handler = &Handler{
		Deps: Deps{
			backend:               p.backend,
			rulerBackend:          p.rulerBackend,
			alertsBackend:         p.alertsBackend,
			client:                p.client,
			tailClient:            p.tailClient,
			cache:                 p.cache,
			compatCache:           p.compatCache,
			translationCache:      p.translationCache,
			streamFieldNamesCache: p.streamFieldNamesCache,
			peerCache:             p.peerCache,
			log:                   p.log,
			metrics:               p.metrics,
			queryTracker:          p.queryTracker,
			coalescer:             p.coalescer,
			limiter:               p.limiter,
			breaker:               p.breaker,
		},
		Cfg: &HandlerConfig{
			tenantLabel:                           p.tenantLabel,
			authEnabled:                           p.authEnabled,
			requireTenantHeader:                   p.requireTenantHeader,
			allowGlobalTenant:                     p.allowGlobalTenant,
			strictTenantRouting:                   p.strictTenantRouting,
			forwardTenantHeader:                   p.forwardTenantHeader,
			maxLines:                              p.maxLines,
			forwardHeaders:                        p.forwardHeaders,
			forwardCookies:                        p.forwardCookies,
			backendHeaders:                        p.backendHeaders,
			backendCompression:                    p.backendCompression,
			backendLoopback:                       p.backendLoopback,
			clientResponseCompression:             p.clientResponseCompression,
			clientResponseCompressionMinBytes:     p.clientResponseCompressionMinBytes,
			backendMinVersion:                     p.backendMinVersion,
			backendAllowUnsupportedVersion:        p.backendAllowUnsupportedVersion,
			backendVersionCheckTimeout:            p.backendVersionCheckTimeout,
			derivedFields:                         p.derivedFields,
			streamResponse:                        p.streamResponse,
			emitStructuredMetadata:                p.emitStructuredMetadata,
			detectedLevelBodyScan:                 p.detectedLevelBodyScan,
			patternsEnabled:                       p.patternsEnabled,
			patternsAutodetectFromQueries:         p.patternsAutodetectFromQueries,
			patternsCustom:                        p.patternsCustom,
			metadataFieldMode:                     p.metadataFieldMode,
			rejectDottedNames:                     p.rejectDottedNames,
			labelBrowse:                           p.labelBrowse,
			streamFieldsMap:                       p.streamFieldsMap,
			declaredLabelFields:                   p.declaredLabelFields,
			registerInstrumentation:               p.registerInstrumentation,
			enablePprof:                           p.enablePprof,
			enableQueryAnalytics:                  p.enableQueryAnalytics,
			adminAuthToken:                        p.adminAuthToken,
			rangeMetricRowLimit:                   p.rangeMetricRowLimit,
			orderedJSONMaxBytes:                   p.orderedJSONMaxBytes,
			orderedJSONMaxSamples:                 p.orderedJSONMaxSamples,
			tailAllowedOrigins:                    p.tailAllowedOrigins,
			tailMode:                              p.tailMode,
			metricsTrustProxyHeaders:              p.metricsTrustProxyHeaders,
			tenantLimitsAllowPublish:              p.tenantLimitsAllowPublish,
			tenantDefaultLimits:                   p.tenantDefaultLimits,
			tenantLimits:                          p.tenantLimits,
			defaultMaxQueryLength:                 p.defaultMaxQueryLength,
			queryRangeWindowing:                   p.queryRangeWindowing,
			queryRangeSplitInterval:               p.queryRangeSplitInterval,
			queryRangeMaxParallel:                 p.queryRangeMaxParallel,
			queryRangeAdaptiveParallel:            p.queryRangeAdaptiveParallel,
			queryRangeParallelMin:                 p.queryRangeParallelMin,
			queryRangeParallelMax:                 p.queryRangeParallelMax,
			queryRangeLatencyTarget:               p.queryRangeLatencyTarget,
			queryRangeLatencyBackoff:              p.queryRangeLatencyBackoff,
			queryRangeAdaptiveCooldown:            p.queryRangeAdaptiveCooldown,
			queryRangeErrorBackoffThreshold:       p.queryRangeErrorBackoffThreshold,
			queryRangeFreshness:                   p.queryRangeFreshness,
			queryRangeRecentCacheTTL:              p.queryRangeRecentCacheTTL,
			queryRangeHistoryCacheTTL:             p.queryRangeHistoryCacheTTL,
			queryRangePrefilterIndexStats:         p.queryRangePrefilterIndexStats,
			queryRangePrefilterMinWindows:         p.queryRangePrefilterMinWindows,
			queryRangeSpanMax:                     p.queryRangeSpanMax,
			queryRangeStreamAwareBatching:         p.queryRangeStreamAwareBatching,
			queryRangeExpensiveWindowHitThreshold: p.queryRangeExpensiveWindowHitThreshold,
			queryRangeExpensiveWindowMaxParallel:  p.queryRangeExpensiveWindowMaxParallel,
			queryRangeAlignWindows:                p.queryRangeAlignWindows,
			queryRangeExtentCache:                 p.queryRangeExtentCache,
			queryRangeExtentCacheTTL:              p.queryRangeExtentCacheTTL,
			parseRiskProbeCacheTTL:                p.parseRiskProbeCacheTTL,
			parseRiskProbeSettle:                  p.parseRiskProbeSettle,
			queryRangeWindowTimeout:               p.queryRangeWindowTimeout,
			queryRangePartialResponses:            p.queryRangePartialResponses,
			queryRangeBackgroundWarm:              p.queryRangeBackgroundWarm,
			queryRangeBackgroundWarmMaxWindows:    p.queryRangeBackgroundWarmMaxWindows,
			recentTailRefreshEnabled:              p.recentTailRefreshEnabled,
			recentTailRefreshWindow:               p.recentTailRefreshWindow,
			recentTailRefreshMaxStaleness:         p.recentTailRefreshMaxStaleness,
			warmupMaxJitter:                       p.warmupMaxJitter,
			labelsCacheWarm:                       p.labelsCacheWarm,
			labelValuesIndexedCache:               p.labelValuesIndexedCache,
			labelValuesHotLimit:                   p.labelValuesHotLimit,
			labelValuesIndexMaxEntries:            p.labelValuesIndexMaxEntries,
			labelValuesIndexPersistPath:           p.labelValuesIndexPersistPath,
			labelValuesIndexPersistInterval:       p.labelValuesIndexPersistInterval,
			labelValuesIndexStartupStale:          p.labelValuesIndexStartupStale,
			labelValuesIndexPeerWarmTimeout:       p.labelValuesIndexPeerWarmTimeout,
			patternsPersistPath:                   p.patternsPersistPath,
			patternsPersistInterval:               p.patternsPersistInterval,
			patternsStartupStale:                  p.patternsStartupStale,
			patternsPeerWarmTimeout:               p.patternsPeerWarmTimeout,
			peerAuthToken:                         p.peerAuthToken,
			cacheTTLLabels:                        p.cacheTTLLabels,
			cacheTTLLabelValues:                   p.cacheTTLLabelValues,
			metadataNegativeCacheTTL:              p.metadataNegativeCacheTTL,
			logSampleN:                            p.logSampleN,
		},
		// State shares the exact same mutex instances and map/channel references as
		// Proxy so that Handler.State and Proxy never diverge.  Mutex fields are held
		// by pointer (required: sync.Mutex/sync.RWMutex must not be copied); atomic
		// fields are similarly held by pointer.  Map and channel fields are reference
		// types in Go and are shared directly.
		State: &State{
			configMu:                           &p.configMu,
			tenantMap:                          p.tenantMap,
			labelTranslator:                    p.labelTranslator,
			queryRangeAdaptiveMu:               &p.queryRangeAdaptiveMu,
			queryRangeParallelCurrent:          &p.queryRangeParallelCurrent,
			queryRangeLatencyEWMA:              &p.queryRangeLatencyEWMA,
			queryRangeErrorEWMA:                &p.queryRangeErrorEWMA,
			queryRangeAdaptiveLastAdjust:       &p.queryRangeAdaptiveLastAdjust,
			patternsSnapshotMu:                 &p.patternsSnapshotMu,
			patternsSnapshotEntries:            p.patternsSnapshotEntries,
			patternsSnapshotPatternCount:       &p.patternsSnapshotPatternCount,
			patternsSnapshotPayloadBytes:       &p.patternsSnapshotPayloadBytes,
			patternsPersistDigest:              &p.patternsPersistDigest,
			patternsPersistDigestReady:         &p.patternsPersistDigestReady,
			patternsWarmReady:                  &p.patternsWarmReady,
			patternsPersistStarted:             &p.patternsPersistStarted,
			patternsPersistDirty:               &p.patternsPersistDirty,
			patternsPersistStop:                p.patternsPersistStop,
			patternsPersistDone:                p.patternsPersistDone,
			capabilities:                       p.caps,
			labelValuesIndexMu:                 &p.labelValuesIndexMu,
			labelValuesIndex:                   p.labelValuesIndex,
			labelValuesIndexPersistDigest:      &p.labelValuesIndexPersistDigest,
			labelValuesIndexPersistDigestReady: &p.labelValuesIndexPersistDigestReady,
			labelValuesIndexWarmReady:          &p.labelValuesIndexWarmReady,
			labelValuesIndexPersistStarted:     &p.labelValuesIndexPersistStarted,
			labelValuesIndexPersistDirty:       &p.labelValuesIndexPersistDirty,
			labelValuesIndexPersistStop:        p.labelValuesIndexPersistStop,
			labelValuesIndexPersistDone:        p.labelValuesIndexPersistDone,
			keepWarmStop:                       p.keepWarmStop,
			readCacheKeyMemoMu:                 &p.readCacheKeyMemoMu,
			readCacheKeyMemo:                   p.readCacheKeyMemo,
			labelRefreshGroup:                  &p.labelRefreshGroup,
			logSampleCount:                     &p.logSampleCount,
			metricsConcurrencyLimiter:          p.metricsConcurrencyLimiter,
			coldRouter:                         p.coldRouter,
		},
	}

	p.backendKeyText = p.urlInKeys(p.backend)
	p.routingNamespace = p.buildRoutingNamespace(requestRouting{tenants: p.tenantMap, label: p.tenantLabel, translator: p.labelTranslator})
	if credDigest.source == credentialKeyEphemeral && (len(p.backendHeaders) > 0 || len(p.forwardHeaders) > 0 || len(p.forwardCookies) > 0) {
		p.log.Warn("cache keys digest credentials under a per-process key: entries scoped by credentials are not reused after a restart or by other replicas; set -cache-key-secret (or -peer-auth-token) to the same value on every replica to keep them")
	}
	if p.peerCache != nil {
		// Entries computed with a user's forwarded credentials stay on the
		// replica that computed them.
		p.peerCache.SetPushFilter(peerPushAllowed)
		// Memory-only answers go to a restoring peer of the same scope only.
		p.peerCache.SetBulkScope(p.cacheHandover.scope)
		// Held VictoriaLogs refusals (vl_refusal.go) and service_name route violations (service_name_route.go)
		// pushed by peers.
		p.peerCache.HandleEverywhere(p.receiveEverywhere)
	}
	if p.clientAuth != nil {
		p.metrics.EnableAuthMetrics()
		if p.clientAuth.Users().Pins() > 0 && p.tenantHeaderIgnored(p.routingForContext(context.Background())) && p.log != nil {
			// The pin is still enforced on the header, but with tenancy off
			// every request reads the backend default tenant anyway.
			p.log.Warn("auth users file pins tenants but tenancy is off (Loki's single-tenant mode): every user reads the backend default tenant; turn tenancy on to separate them")
		}
	}
	// Each settled class's boundary reads the freshness settings set above.
	p.answerSettledTTLs = p.settleAnswerClasses(answerSettledTTLs)
	p.bindJSONMarkMemo()
	p.traces = newTraceExporter(cfg.Tracing, logger)
	return p, nil
}

// computeBackendLoopback returns true when u's host is a loopback address or
// the hostname "localhost". The result is computed once at startup and cached in
// Proxy.backendLoopback so that applyBackendHeaders never parses URLs per-request.
// defaultStatsQueryRangeConcurrency is the built-in -stats-query-range-concurrency.
// Six: a Drilldown Fields tab of up to six fields answers every chart at once, as
// Loki does, while the slots still bound what one replica asks of VictoriaLogs.
const defaultStatsQueryRangeConcurrency = 6

func makeStatsQueryRangeSem(concurrency int) chan struct{} {
	const defaultConcurrency = defaultStatsQueryRangeConcurrency
	if concurrency <= 0 {
		concurrency = defaultConcurrency
	}
	sem := make(chan struct{}, concurrency)
	for range concurrency {
		sem <- struct{}{}
	}
	return sem
}

// makeDrilldownBurstCoalescer creates a DrilldownBurstCoalescer if windowMs > 0.
// Returns nil when windowMs == 0 (disabled); callers must nil-check before use.
func makeDrilldownBurstCoalescer(windowMs, maxFields int) *DrilldownBurstCoalescer {
	if windowMs == 0 {
		return nil
	}
	return newDrilldownBurstCoalescer(windowMs, maxFields)
}

func computeBackendLoopback(u *url.URL) bool {
	if u == nil {
		return false
	}
	host := u.Hostname() // strips port
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// isBackendLoopback reports whether the primary VictoriaLogs backend is
// co-located (loopback address). Used by applyBackendHeaders to pick the
// best default Accept-Encoding when backendCompression is "auto".
func (p *Proxy) isBackendLoopback() bool {
	return p.backendLoopback
}

func buildStreamFieldsMap(fields []string) map[string]bool {
	if len(fields) == 0 {
		return nil
	}
	m := make(map[string]bool, len(fields))
	for _, f := range fields {
		key := strings.TrimSpace(f)
		if key == "" {
			continue
		}
		m[key] = true
	}
	if len(m) == 0 {
		return nil
	}
	return m
}

func ensureWritableSnapshotPath(path string) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil
	}
	dir := filepath.Dir(path)
	if dir == "" || dir == "." {
		dir = "."
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	return f.Close()
}

func buildDeclaredLabelFields(streamFields, extraLabelFields []string, lt *LabelTranslator) []string {
	if len(streamFields) == 0 && len(extraLabelFields) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(streamFields)+len(extraLabelFields))
	out := make([]string, 0, len(streamFields)+len(extraLabelFields))
	addField := func(raw string) {
		name := strings.TrimSpace(raw)
		if name == "" {
			return
		}
		if lt != nil {
			mapped := strings.TrimSpace(lt.ToVL(name))
			if mapped != "" {
				name = mapped
			}
		}
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		out = append(out, name)
	}
	for _, field := range streamFields {
		addField(field)
	}
	for _, field := range extraLabelFields {
		addField(field)
	}
	if len(out) == 0 {
		return nil
	}
	sort.Strings(out)
	return out
}

func normalizeCustomPatterns(patterns []string) []string {
	if len(patterns) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(patterns))
	out := make([]string, 0, len(patterns))
	for _, pattern := range patterns {
		pattern = strings.TrimSpace(pattern)
		if pattern == "" {
			continue
		}
		if _, ok := seen[pattern]; ok {
			continue
		}
		seen[pattern] = struct{}{}
		out = append(out, pattern)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// Init wires cross-component dependencies after construction.
func (p *Proxy) Init() {
	p.metrics.SetCircuitBreakerFunc(p.breaker.State)
	p.labelValuesIndexWarmReady.Store(true)
	p.patternsWarmReady.Store(true)
	p.startResponseCacheWarm()
	if p.labelValuesIndexedCache {
		p.warmLabelValuesIndexOnStartup()
		p.startLabelValuesIndexPersistenceLoop()
	}
	p.warmPatternsOnStartup()
	p.startPatternsPersistenceLoop()
	// Without an org the warm-up scans carry no tenant to filter on, so in label
	// mode and in strict tenant routing (which refuses an absent org) they would
	// only run unfiltered under allow-global.
	if p.presetLabelWarmAllowed() {
		p.warmMetadataCacheOnStartup()
	}
	// The warm horizon reads as each tenant's own header-free request, so it
	// runs in label mode and under strict tenant routing too.
	if p.presetLabelWarmAllowed() || p.inventoryWarm != nil {
		p.startLabelCacheKeepWarmLoop()
	}
	if p.coldRouter != nil {
		p.coldRouter.Start(context.Background())
		p.log.Info("cold storage routing enabled",
			"backend", p.coldRouter.coldBackend.String(),
			"boundary", p.coldRouter.boundary,
		)
	}
}

// ColdRouter returns the cold storage router for testing.
func (p *Proxy) ColdRouter() *ColdRouter { return p.coldRouter }

// rejectAdmission answers a request the admission limiter turned away: Loki's
// queue-full error through the error layer, so the body shape, the status and
// the log line (with the limit's flag) are the layer's.
//
// A flood of rejected requests is what the limiter exists to absorb, so the
// log line is written at most once a second: the other rejections get the same
// answer without a line, and the limiter counts every one.
func (p *Proxy) rejectAdmission(w http.ResponseWriter, r *http.Request, err *lokierr.Error) {
	if p.admissionLog.allow(time.Now()) {
		p.fail(w, r, err)
		return
	}
	routeErrorShape(r)(w, err.Status(), err.Text())
}

// Shutdown flushes in-memory caches that should survive rolling restarts.
func (p *Proxy) Shutdown(ctx context.Context) error {
	if p.traces != nil {
		defer p.traces.shutdown(ctx)
	}
	// The start-up warm-up stops first: nothing loads while the flush runs.
	p.stopResponseCacheWarm()
	if c := p.fleetFlight.client; c != nil {
		c.CloseIdleConnections() // the fleet flight's pooled connections to owners (fleet_flight.go)
	}
	p.loweringShadow.close(ctx)
	p.statsExtentStores.close()
	p.keepWarmMu.Lock()
	p.keepWarmClosed = true // after this no goroutine joins the wait group (joinKeepWarm)
	if p.keepWarmStop != nil {
		select {
		case <-p.keepWarmStop:
		default:
			close(p.keepWarmStop)
		}
	}
	p.keepWarmMu.Unlock()
	waitKeepWarm(ctx, &p.keepWarmWG)
	p.stopStreamLabelNames()
	p.stopMetadataEdgeRefreshes(ctx)
	p.stopLevelPresenceRefreshes(ctx)
	if p.limiter != nil {
		p.limiter.Stop()
	}
	if p.peerCache != nil {
		p.peerCache.Close()
	}
	if p.coldRouter != nil {
		p.coldRouter.Stop(ctx)
	}
	p.stopPatternsPersistenceLoop(ctx)
	p.patternState.close(ctx)
	p.stopLabelValuesIndexPersistenceLoop(ctx)
	// The proxy creates these two caches itself, so it stops their background
	// goroutines. The caches handed in through Config belong to the caller.
	if p.translationCache != nil {
		p.translationCache.Close()
	}
	if p.streamFieldNamesCache != nil {
		p.streamFieldNamesCache.Close()
	}
	// Each idle keep-alive connection of the proxy's own backend clients keeps
	// two goroutines; in-flight requests are not affected.
	if p.client != nil {
		p.client.CloseIdleConnections()
	}
	if p.tailClient != nil {
		p.tailClient.CloseIdleConnections()
	}
	// After every background writer stopped: the hand-over the next start
	// warms from (the disk tier's Close writes its manifest last).
	p.flushResponseCacheHandover()
	if err := p.persistPatternsNow("shutdown"); err != nil {
		return err
	}
	return p.persistLabelValuesIndexNow("shutdown")
}

// ReloadTenantMap hot-reloads tenant mappings (called on SIGHUP).
func (p *Proxy) ReloadTenantMap(m map[string]TenantMapping) {
	p.configMu.Lock()
	p.tenantMap = maps.Clone(m)
	p.routingNamespace = p.buildRoutingNamespace(requestRouting{tenants: p.tenantMap, label: p.tenantLabel, translator: p.labelTranslator})
	if p.compatCache != nil {
		p.compatCache.InvalidatePrefix("")
	}
	p.clearHeldErrors()
	p.configMu.Unlock()
	p.streamLabelNames.forgetTenants() // listed under the earlier routing of each tenant
	p.labelValuesIndexMu.Lock()
	p.labelValuesIndex = make(map[string]*labelValuesIndexState)
	p.labelValuesIndexMu.Unlock()
	p.labelValuesIndexPersistDirty.Store(true)
}

// ReloadFieldMappings hot-reloads field mappings and rebuilds the label translator.
func (p *Proxy) ReloadFieldMappings(mappings []FieldMapping) {
	p.configMu.Lock()
	prevTranslateOTel := p.labelTranslator.translateOTel
	prevLabelMode := p.labelTranslator.labelMode
	p.labelTranslator = NewLabelTranslator(p.labelTranslator.style, mappings)
	p.labelTranslator.SetTranslateOTel(prevTranslateOTel)
	p.labelTranslator.SetFieldMappingLabelMode(prevLabelMode)
	p.observeLearnedAliases(p.labelTranslator)
	p.routingNamespace = p.buildRoutingNamespace(requestRouting{tenants: p.tenantMap, label: p.tenantLabel, translator: p.labelTranslator})
	if p.translationCache != nil {
		p.translationCache.InvalidatePrefix("")
	}
	if p.compatCache != nil {
		p.compatCache.InvalidatePrefix("")
	}
	p.clearHeldErrors()
	p.fieldValueMemo.Clear() // a translation depends on the names the label translator resolves
	p.fieldValueMemoSize.Store(0)
	p.configMu.Unlock()
	p.streamLabelNames.forgetGroupings() // the names a grouping keeps depend on the names the translator resolves
	p.labelValuesIndexMu.Lock()
	p.labelValuesIndex = make(map[string]*labelValuesIndexState)
	p.labelValuesIndexMu.Unlock()
	p.labelValuesIndexPersistDirty.Store(true)
}

// GetMetrics returns the proxy's metrics instance for external telemetry exporters.
func (p *Proxy) GetMetrics() *metrics.Metrics { return p.metrics }

// GetQueryTracker returns the query analytics tracker.
func (p *Proxy) GetQueryTracker() *metrics.QueryTracker { return p.queryTracker }

// routeHandler wraps h with the standard per-route middleware chain:
// Loki's router checks (method, path shape, URL and form decoding) → security
// headers → tenant auth → rate limiter → request logger → query stats →
// compat cache.
func (p *Proxy) routeHandler(endpoint, route string, h http.HandlerFunc) http.Handler {
	return p.routeGate(endpoint, route, querycorpus.Handler(securityHeaders(
		p.tenantMiddleware(
			p.limiter.Middleware(
				p.requestLogger(endpoint, route, p.routeCore(endpoint, route, h)), p.rejectAdmission)))))
}

// routeCore is the part of a route's chain that reads the request's parameters and answers it: query stats →
// keyword rewrite → parameter validation → tenant limits → step alignment → Drilldown chart layer → label names →
// compat cache → the handler. A peer's fleet flight request on the key's owner runs through it too
// (fleetOwnerHandler), so both compute the same response key.
func (p *Proxy) routeCore(endpoint, route string, h http.HandlerFunc) http.HandlerFunc {
	inner := p.requestTimeBounds(endpoint, h)
	if endpoint == "query_range" {
		// The step layer (step_adapt.go) serves an effective request through the compatibility cache of its own key.
		inner = p.rangeStepLayer(inner, p.compatCacheMiddleware(endpoint, route, inner))
	}
	return p.queryStatsLayer(endpoint, p.lowercaseQueryKeywords(p.lokiQueryParamValidation(endpoint,
		p.tenantLimitsMiddleware(endpoint,
			p.alignToStepMiddleware(endpoint, p.drilldownChartLayer(endpoint, route,
				p.bothNamesLayer(endpoint, p.compatCacheMiddleware(endpoint, route,
					inner))))))))
}

// RegisterRoutes wires every proxy, admin, debug, and metrics route onto the
// supplied mux. Use this when running a single HTTP listener; for split-listener
// deployments (loopback admin / dedicated metrics port) call the more granular
// RegisterProxyRoutes / RegisterAdminRoutes / RegisterMetricsRoute helpers
// instead.
func (p *Proxy) RegisterRoutes(mux RouteMux) {
	p.RegisterProxyRoutes(mux)
	if p.registerInstrumentation {
		p.RegisterMetricsRoute(mux)
		p.RegisterAdminRoutes(mux)
	} else if p.enableQueryAnalytics {
		// /debug/queries is admin-tier but gated independently of
		// registerInstrumentation; expose it on the same mux for back-compat.
		p.RegisterAdminRoutes(mux)
	}
}

// RegisterProxyRoutes registers Loki-compatible proxy routes, health endpoints,
// and the internal peer-cache endpoints. It deliberately omits /metrics,
// /admin/*, and /debug/* so callers can host those on dedicated listeners.
func (p *Proxy) RegisterProxyRoutes(mux RouteMux) {
	rlNoTenant := func(endpoint, route string, h http.HandlerFunc) http.Handler {
		return securityHeaders(p.limiter.Middleware(p.requestLogger(endpoint, route, h), p.rejectAdmission))
	}

	// Loki API endpoints — data queries are rate-limited
	mux.Handle("/loki/api/v1/query_range", p.routeHandler("query_range", "/loki/api/v1/query_range", p.handleQueryRange))
	mux.Handle("/loki/api/v1/query", p.routeHandler("query", "/loki/api/v1/query", p.handleQuery))
	mux.Handle("/loki/api/v1/series", p.routeHandler("series", "/loki/api/v1/series", p.handleSeries))

	// Metadata endpoints — rate-limited but cached
	mux.Handle("/loki/api/v1/labels", p.routeHandler("labels", "/loki/api/v1/labels", p.handleLabels))
	mux.Handle("/loki/api/v1/label", p.routeHandler("labels", "/loki/api/v1/label", p.handleLabels))
	mux.Handle("/loki/api/v1/label/{name}/values", p.routeHandler("label_values", "/loki/api/v1/label/{name}/values", p.handleLabelValues))
	mux.Handle("/loki/api/v1/detected_fields", p.routeHandler("detected_fields", "/loki/api/v1/detected_fields", p.handleDetectedFields))
	mux.Handle("/loki/api/v1/detected_field/{name}/values", p.routeHandler("detected_field_values", "/loki/api/v1/detected_field/{name}/values", p.handleDetectedFieldValues))

	// Lighter endpoints — still rate-limited
	mux.Handle("/loki/api/v1/index/stats", p.routeHandler("index_stats", "/loki/api/v1/index/stats", p.handleIndexStats))
	mux.Handle("/loki/api/v1/index/volume", p.routeHandler("volume", "/loki/api/v1/index/volume", p.handleVolume))
	mux.Handle("/loki/api/v1/index/volume_range", p.routeHandler("volume_range", "/loki/api/v1/index/volume_range", p.handleVolumeRange))
	mux.Handle("/loki/api/v1/patterns", p.routeHandler("patterns", "/loki/api/v1/patterns", p.handlePatterns))
	mux.Handle("/loki/api/v1/tail", p.routeHandler("tail", "/loki/api/v1/tail", p.handleTail))

	// Read-only API additions
	mux.Handle("/loki/api/v1/format_query", p.routeHandler("format_query", "/loki/api/v1/format_query", p.handleFormatQuery))
	mux.Handle("/loki/api/v1/detected_labels", p.routeHandler("detected_labels", "/loki/api/v1/detected_labels", p.handleDetectedLabels))
	mux.Handle("/loki/api/v1/drilldown-limits", rlNoTenant("drilldown_limits", "/loki/api/v1/drilldown-limits", p.handleDrilldownLimits))
	mux.Handle("/config/tenant/v1/limits", rlNoTenant("tenant_limits", "/config/tenant/v1/limits", p.handleTenantLimitsConfig))

	// Write endpoints — blocked (this is a read-only proxy)
	mux.HandleFunc("/loki/api/v1/push", p.handleWriteBlocked)

	// Delete endpoint — opt-in exception to read-only with strict safeguards.
	// Unregistered by default: Loki registers it only with compactor retention
	// enabled and otherwise answers 404 before any auth, which the mux's
	// not-found answer matches.
	// Every request must carry the delete token, checked before the tenant,
	// rate limit or parameters, so an unauthenticated caller learns nothing
	// about the route (deleteAuthMiddleware).
	if p.deleteAPIEnabled {
		mux.Handle("/loki/api/v1/delete", securityHeaders(p.deleteAuthMiddleware(p.routeHandler("delete", "/loki/api/v1/delete", p.handleDelete))))
	}

	// Alerting / ruler read endpoints
	alertRead := func(endpoint, route string, h http.HandlerFunc) http.Handler {
		return p.routeGate(endpoint, route, securityHeaders(p.tenantMiddleware(p.limiter.Middleware(p.requestLogger(endpoint, route, h), p.rejectAdmission))))
	}
	mux.Handle("/loki/api/v1/rules", alertRead("rules", "/loki/api/v1/rules", p.handleRules))
	mux.Handle("/loki/api/v1/rules/", alertRead("rules_nested", "/loki/api/v1/rules/{namespace}", p.handleRules))
	mux.Handle("/api/prom/rules", alertRead("rules_prom", "/api/prom/rules", p.handleRules))
	mux.Handle("/api/prom/rules/", alertRead("rules_prom_nested", "/api/prom/rules/{namespace}", p.handleRules))
	mux.Handle("/prometheus/api/v1/rules", alertRead("rules_prometheus", "/prometheus/api/v1/rules", p.handleRules))
	mux.Handle("/loki/api/v1/alerts", alertRead("alerts", "/loki/api/v1/alerts", p.handleAlerts))
	mux.Handle("/api/prom/alerts", alertRead("alerts_prom", "/api/prom/alerts", p.handleAlerts))
	mux.Handle("/prometheus/api/v1/alerts", alertRead("alerts_prometheus", "/prometheus/api/v1/alerts", p.handleAlerts))
	mux.HandleFunc("/config", p.handleConfigStub)

	// Health / readiness — NOT rate-limited
	mux.HandleFunc("/alive", p.handleAlive)
	mux.HandleFunc("/livez", p.handleAlive)
	mux.HandleFunc("/health", p.handleHealth)
	mux.HandleFunc("/healthz", p.handleHealth)
	mux.HandleFunc("/ready", p.handleReady)
	mux.HandleFunc("/loki/api/v1/status/buildinfo", p.handleBuildInfo)

	// Peer cache endpoint — internal, for sharded fleet cache. Stays on the
	// main proxy listener because peer-to-peer traffic must be reachable from
	// other proxy pods, not constrained to the loopback admin listener.
	if p.peerCache != nil {
		peerCacheHandler := securityHeaders(p.peerCacheMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			p.peerCache.ServeHTTP(w, r, p.peerServedCache(r))
		})))
		mux.Handle("/_cache/get", peerCacheHandler)
		mux.Handle("/_cache/set", peerCacheHandler)
		mux.Handle("/_cache/hot", peerCacheHandler)
		mux.Handle("/_cache/has", peerCacheHandler)
		mux.Handle("/_cache/peers", peerCacheHandler)
		// Peer bulk restore streams (internal/cache/peer_bulk_serve.go).
		mux.Handle("/_cache/bulk", peerCacheHandler)
		// Peer-side cache purge (fanout target of /admin/cache/flush?peers=1).
		// Same shared-token gate; purges this node's caches only (no re-fanout).
		mux.Handle("/_cache/purge", securityHeaders(p.peerCacheMiddleware(http.HandlerFunc(p.handlePeerCachePurge))))
		// The fleet single flight's owner route (fleet_flight.go): same shared-token gate. With -fleet-flight=false it
		// serves no peer's request.
		if p.fleetFlight.on {
			p.fleetFlight.handlers = map[string]http.Handler{
				"query":       p.fleetOwnerHandler("query", "/loki/api/v1/query", p.handleQuery),
				"query_range": p.fleetOwnerHandler("query_range", "/loki/api/v1/query_range", p.handleQueryRange),
			}
		}
		mux.Handle(fleetFlightPath, securityHeaders(p.fleetFlightMiddleware(http.HandlerFunc(p.handleFleetFlight))))
	}
}

// RegisterMetricsRoute registers only the Prometheus /metrics endpoint. Use
// with a dedicated metrics listener (--metrics-listen) when you want scrapers
// to hit a separate port from proxy traffic.
//
// No-op when registerInstrumentation is false on the Proxy config.
func (p *Proxy) RegisterMetricsRoute(mux RouteMux) {
	if !p.registerInstrumentation {
		return
	}
	// Prometheus metrics endpoint — security headers plus bounded scrape concurrency.
	mux.Handle("/metrics", securityHeaders(http.HandlerFunc(p.handleMetrics)))
}

// RegisterAdminRoutes registers /admin/*, /debug/pprof/*, and /debug/queries
// routes. Intended for a dedicated admin listener (--admin-listen) when no
// -server.admin-auth-token is configured, so the binary boots safely with
// admin surfaces only reachable from loopback. Honors registerInstrumentation
// (cache flush + pprof) and enableQueryAnalytics independently.
func (p *Proxy) RegisterAdminRoutes(mux RouteMux) {
	if p.registerInstrumentation {
		if p.enablePprof {
			mux.Handle("/debug/pprof/cmdline", p.adminMiddleware(http.NotFoundHandler()))
			mux.Handle("/debug/pprof/", p.adminMiddleware(http.DefaultServeMux))
		}
		// Cache flush — POST /admin/cache/flush clears all in-memory cache entries.
		// Useful for benchmarking (ensures each run starts cold) and debugging.
		// Protected by the admin auth token.
		mux.Handle("/admin/cache/flush", p.adminMiddleware(http.HandlerFunc(p.handleCacheFlush)))
		// Capability status — GET /admin/capabilities: the VictoriaLogs releases seen, the gates and what decided them.
		mux.Handle("/admin/capabilities", securityHeaders(p.adminMiddleware(http.HandlerFunc(p.handleCapabilities))))
	}
	if p.enableQueryAnalytics {
		mux.Handle("/debug/queries", securityHeaders(p.adminMiddleware(http.HandlerFunc(p.queryTracker.Handler))))
	}
}

// purgeLocalCaches clears this instance's cache tiers: L0 hot-key index,
// L1 in-memory, and L2 on-disk (the disk store is backed by p.cache). Shared by
// the admin flush endpoint and the peer-side purge endpoint.
func (p *Proxy) purgeLocalCaches() {
	if p.cache != nil {
		p.cache.PurgeAll()
	}
	if p.compatCache != nil {
		p.compatCache.PurgeAll()
	}
	p.indexStore.purge()
	p.streamGroupedClean.purge()
}

func (p *Proxy) handleCacheFlush(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	p.purgeLocalCaches()

	resp := map[string]any{
		"status": "ok",
		"local":  "purged (L0 hot index + L1 memory + L2 disk)",
	}
	// Ring-wide fanout: POST /admin/cache/flush?peers=1 (or bare ?peers) also
	// purges every peer in the L3 ring, authenticated with the shared
	// X-Peer-Token (the same auth the peer cache uses for get/set/has). The
	// operator clears the whole fleet by hitting one admin-token-protected
	// instance. Peers purge LOCAL only — they never re-fan-out — so there is no
	// broadcast storm. Without ?peers, behavior is unchanged (local only). Down
	// peers are reported, not fatal.
	if q := r.URL.Query(); q.Has("peers") && !isFalsyFlag(q.Get("peers")) {
		resp["peers"] = p.purgePeerCaches(r.Context())
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(resp)
}

// isFalsyFlag reports whether a query-param value explicitly disables a flag
// (0/false/no/off, case-insensitive). A bare `?peers` (empty value) is truthy.
func isFalsyFlag(v string) bool {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "0", "false", "no", "off":
		return true
	default:
		return false
	}
}

// purgePeerCaches fans out a cache purge to every peer in the ring concurrently
// and returns a per-peer result map (addr -> "purged" or "error: ..."). A peer
// being unreachable must not block clearing the rest of the ring, so failures
// are collected, not propagated.
func (p *Proxy) purgePeerCaches(ctx context.Context) map[string]string {
	results := map[string]string{}
	if p.peerCache == nil {
		results["_note"] = "peer cache disabled; purged local instance only"
		return results
	}
	peers := p.peerCache.Peers()
	self := p.peerCache.SelfAddr()

	// Cap concurrent peer purges so a large discovered ring doesn't burst one
	// HTTP request to every peer at once. errgroup.SetLimit bounds the number of
	// in-flight goroutines; results are collected over a buffered channel (a peer
	// being unreachable is reported, never fatal).
	type peerResult struct{ addr, status string }
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(peerPurgeMaxConcurrency)
	ch := make(chan peerResult, len(peers))
	dispatched := 0
	for _, peerAddr := range peers {
		addr := strings.TrimSpace(peerAddr)
		if addr == "" || addr == self {
			continue // already purged locally; skip the redundant self round-trip
		}
		dispatched++
		g.Go(func() error {
			pctx, cancel := context.WithTimeout(gctx, 5*time.Second)
			defer cancel()
			ch <- peerResult{addr: addr, status: p.purgeOnePeer(pctx, addr)}
			return nil
		})
	}
	if dispatched == 0 {
		results["_note"] = "no peers configured; purged local instance only"
		return results
	}
	go func() { _ = g.Wait(); close(ch) }()
	for pr := range ch {
		results[pr.addr] = pr.status
	}
	return results
}

// peerPurgeMaxConcurrency bounds the cache-purge fanout so a large peer ring
// cannot make one admin purge open a request to every peer simultaneously.
const peerPurgeMaxConcurrency = 16

// purgeOnePeer POSTs a token-authenticated purge to a single peer's
// /_cache/purge endpoint and returns a short status string.
func (p *Proxy) purgeOnePeer(ctx context.Context, addr string) string {
	endpoint := fmt.Sprintf("http://%s/_cache/purge", addr)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return "error: " + err.Error()
	}
	if p.peerAuthToken != "" {
		req.Header.Set("X-Peer-Token", p.peerAuthToken)
	}
	resp, err := p.client.Do(req)
	if err != nil {
		return "error: " + err.Error()
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode == http.StatusOK {
		return "purged"
	}
	return fmt.Sprintf("error: HTTP %d", resp.StatusCode)
}

// handlePeerCachePurge is the peer-side endpoint hit by purgePeerCaches. Gated by
// peerCacheMiddleware (shared X-Peer-Token), it purges THIS node's caches only —
// it never fans out, preventing recursion across the ring.
// peerServedCache is the cache a peer request reads or writes: the index
// store for its keys (index_store.go), the read cache otherwise. A request
// names one key (get, set) or a list whose first key decides (has).
func (p *Proxy) peerServedCache(r *http.Request) *cache.Cache {
	if p.indexStore == nil {
		return p.cache
	}
	q := r.URL.Query()
	key := q.Get("key")
	if key == "" {
		key, _, _ = strings.Cut(q.Get("keys"), ",")
	}
	if ownsIndexKey(key) {
		return p.indexStore.c
	}
	return p.cache
}

func (p *Proxy) handlePeerCachePurge(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	p.purgeLocalCaches()
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok","message":"peer cache purged (L0 hot index + L1 memory + L2 disk)"}`))
}

func (p *Proxy) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if limiter := p.metricsConcurrencyLimiter; limiter != nil {
		select {
		case limiter <- struct{}{}:
			defer func() { <-limiter }()
		default:
			w.Header().Set("Retry-After", "1")
			http.Error(w, "metrics scrape already in progress", http.StatusTooManyRequests)
			return
		}
	}
	p.metrics.Handler(w, r)
	_, _ = io.WriteString(w, p.indexStore.metricsText())
	p.logOrder.writeMetrics(w)
	if p.indexStoreUnavailable {
		_, _ = io.WriteString(w, "# HELP loki_vl_proxy_index_store_unavailable 1 when the index store's disk file could not be opened and the store is off.\n"+
			"# TYPE loki_vl_proxy_index_store_unavailable gauge\nloki_vl_proxy_index_store_unavailable 1\n")
	}
	if p.peerCache != nil {
		_, _ = io.WriteString(w, p.peerCacheMetrics())
	}
}

func (p *Proxy) peerCacheMetrics() string {
	stats := p.peerCache.Stats()
	remotePeers, _ := stats["peers"].(int)
	hits, _ := stats["peer_hits"].(int64)
	misses, _ := stats["peer_misses"].(int64)
	errors, _ := stats["peer_errors"].(int64)
	errorReasons, _ := stats["peer_error_reasons"].(map[string]int64)
	wtPushes, _ := stats["wt_pushes"].(int64)
	wtErrors, _ := stats["wt_errors"].(int64)
	backupHits, _ := stats["backup_hits"].(int64)
	pushTooLarge, _ := stats["push_too_large"].(int64)
	pushPeerNotUp, _ := stats["push_peer_not_up"].(int64)
	pushThrottled, _ := stats["push_throttled"].(int64)
	peerNotUp, _ := stats["peer_not_up"].(int64)
	replication, _ := stats["replication_factor"].(int)
	raHotRequests, _ := stats["ra_hot_requests"].(int64)
	raHotErrors, _ := stats["ra_hot_errors"].(int64)
	raPrefetches, _ := stats["ra_prefetches"].(int64)
	raPrefetchBytes, _ := stats["ra_prefetch_bytes"].(int64)
	raBudgetDrops, _ := stats["ra_budget_drops"].(int64)
	raTenantSkips, _ := stats["ra_tenant_skips"].(int64)
	clusterMembers := len(p.peerCache.Peers())
	var reasonLines strings.Builder
	if len(errorReasons) > 0 {
		reasons := make([]string, 0, len(errorReasons))
		for reason := range errorReasons {
			reasons = append(reasons, reason)
		}
		sort.Strings(reasons)
		reasonLines.WriteString("# HELP loki_vl_proxy_peer_cache_error_reason_total Peer-cache fetch errors by reason.\n")
		reasonLines.WriteString("# TYPE loki_vl_proxy_peer_cache_error_reason_total counter\n")
		for _, reason := range reasons {
			fmt.Fprintf(&reasonLines, "loki_vl_proxy_peer_cache_error_reason_total{reason=%q} %d\n", reason, errorReasons[reason])
		}
	}

	return fmt.Sprintf(
		"# HELP loki_vl_proxy_peer_cache_peers Number of remote peers currently in the fleet cache ring.\n"+
			"# TYPE loki_vl_proxy_peer_cache_peers gauge\n"+
			"loki_vl_proxy_peer_cache_peers %d\n"+
			"# HELP loki_vl_proxy_peer_cache_cluster_members Number of total cache ring members including this proxy instance.\n"+
			"# TYPE loki_vl_proxy_peer_cache_cluster_members gauge\n"+
			"loki_vl_proxy_peer_cache_cluster_members %d\n"+
			"# HELP loki_vl_proxy_peer_cache_replication_factor Replicas of every peer-cache key, owner included.\n"+
			"# TYPE loki_vl_proxy_peer_cache_replication_factor gauge\n"+
			"loki_vl_proxy_peer_cache_replication_factor %d\n"+
			"# HELP loki_vl_proxy_peer_cache_hits_total Successful peer-cache fetches.\n"+
			"# TYPE loki_vl_proxy_peer_cache_hits_total counter\n"+
			"loki_vl_proxy_peer_cache_hits_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_backup_hits_total Peer-cache fetches served by a replica other than the key's owner (included in hits).\n"+
			"# TYPE loki_vl_proxy_peer_cache_backup_hits_total counter\n"+
			"loki_vl_proxy_peer_cache_backup_hits_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_misses_total Peer-cache lookups that missed on every replica asked.\n"+
			"# TYPE loki_vl_proxy_peer_cache_misses_total counter\n"+
			"loki_vl_proxy_peer_cache_misses_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_errors_total Peer-cache fetch errors.\n"+
			"# TYPE loki_vl_proxy_peer_cache_errors_total counter\n"+
			"loki_vl_proxy_peer_cache_errors_total %d\n"+
			"%s"+
			"# HELP loki_vl_proxy_peer_cache_peer_not_up_total Refused connections to peers that had not answered yet since this process started (peers still starting: skipped briefly, not counted as failures).\n"+
			"# TYPE loki_vl_proxy_peer_cache_peer_not_up_total counter\n"+
			"loki_vl_proxy_peer_cache_peer_not_up_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_push_peer_not_up_total Buffered pushes to a peer that had not answered since this process started that were dropped (buffer full, TTL ran out, buffering off); the others are sent once it answers.\n"+
			"# TYPE loki_vl_proxy_peer_cache_push_peer_not_up_total counter\n"+
			"loki_vl_proxy_peer_cache_push_peer_not_up_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_push_throttled_total Pushes dropped because the push queue was full (4096 pushes or 64 MiB waiting behind 64 running) while the push buffer is off; with it on they are buffered.\n"+
			"# TYPE loki_vl_proxy_peer_cache_push_throttled_total counter\n"+
			"loki_vl_proxy_peer_cache_push_throttled_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_push_too_large_total Peer pushes skipped because the value is above the peers' accepted body size.\n"+
			"# TYPE loki_vl_proxy_peer_cache_push_too_large_total counter\n"+
			"loki_vl_proxy_peer_cache_push_too_large_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_write_through_pushes_total Successful write-through pushes to a key's replicas.\n"+
			"# TYPE loki_vl_proxy_peer_cache_write_through_pushes_total counter\n"+
			"loki_vl_proxy_peer_cache_write_through_pushes_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_write_through_errors_total Owner write-through push errors.\n"+
			"# TYPE loki_vl_proxy_peer_cache_write_through_errors_total counter\n"+
			"loki_vl_proxy_peer_cache_write_through_errors_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_hot_index_requests_total Peer hot-index requests.\n"+
			"# TYPE loki_vl_proxy_peer_cache_hot_index_requests_total counter\n"+
			"loki_vl_proxy_peer_cache_hot_index_requests_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_hot_index_errors_total Peer hot-index request errors.\n"+
			"# TYPE loki_vl_proxy_peer_cache_hot_index_errors_total counter\n"+
			"loki_vl_proxy_peer_cache_hot_index_errors_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_read_ahead_prefetches_total Successful hot read-ahead prefetches.\n"+
			"# TYPE loki_vl_proxy_peer_cache_read_ahead_prefetches_total counter\n"+
			"loki_vl_proxy_peer_cache_read_ahead_prefetches_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_read_ahead_prefetch_bytes_total Bytes prefetched by hot read-ahead.\n"+
			"# TYPE loki_vl_proxy_peer_cache_read_ahead_prefetch_bytes_total counter\n"+
			"loki_vl_proxy_peer_cache_read_ahead_prefetch_bytes_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_read_ahead_budget_drops_total Hot read-ahead candidates dropped by budget/size filters.\n"+
			"# TYPE loki_vl_proxy_peer_cache_read_ahead_budget_drops_total counter\n"+
			"loki_vl_proxy_peer_cache_read_ahead_budget_drops_total %d\n"+
			"# HELP loki_vl_proxy_peer_cache_read_ahead_tenant_skips_total Hot read-ahead candidates skipped by tenant fairness pass.\n"+
			"# TYPE loki_vl_proxy_peer_cache_read_ahead_tenant_skips_total counter\n"+
			"loki_vl_proxy_peer_cache_read_ahead_tenant_skips_total %d\n",
		remotePeers, clusterMembers, replication, hits, backupHits, misses, errors, reasonLines.String(), peerNotUp, pushPeerNotUp, pushThrottled, pushTooLarge, wtPushes, wtErrors, raHotRequests, raHotErrors, raPrefetches, raPrefetchBytes, raBudgetDrops, raTenantSkips,
	) + peerPushBufferMetrics(stats) + p.peerCache.FetchDurationText()
}

// peerPushBufferMetrics renders the push buffer's counters and gauges: pushes
// a peer could not take, buffered by reason, coalesced, replayed once the peer
// answered, and dropped by reason.
func peerPushBufferMetrics(stats map[string]interface{}) string {
	var b strings.Builder
	labelled := func(name, help string, counts map[string]int64) {
		reasons := make([]string, 0, len(counts))
		for reason := range counts {
			reasons = append(reasons, reason)
		}
		sort.Strings(reasons)
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n", name, help, name)
		for _, reason := range reasons {
			fmt.Fprintf(&b, "%s{reason=%q} %d\n", name, reason, counts[reason])
		}
	}
	plain := func(name, kind, help string, value int64) {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s %s\n%s %d\n", name, help, name, kind, name, value)
	}
	buffered, _ := stats["push_buffered"].(map[string]int64)
	dropped, _ := stats["push_buffer_dropped"].(map[string]int64)
	coalesced, _ := stats["push_coalesced"].(int64)
	replayed, _ := stats["push_replayed"].(int64)
	entries, _ := stats["push_buffer_entries"].(int)
	bytes, _ := stats["push_buffer_bytes"].(int64)
	labelled("loki_vl_proxy_peer_cache_push_buffered_total", "Pushes a peer could not take, kept in the push buffer to be replayed, by reason (peer_unavailable, peer_not_up, queue_full, push_failed, backlog).", buffered)
	plain("loki_vl_proxy_peer_cache_push_buffer_coalesced_total", "counter", "Buffered pushes that met a buffered value of the same key (the newer value is kept).", coalesced)
	plain("loki_vl_proxy_peer_cache_push_replayed_total", "counter", "Buffered pushes delivered once their peer answered again.", replayed)
	labelled("loki_vl_proxy_peer_cache_push_buffer_dropped_total", "Buffered pushes given up, by reason (full, expired, peer_removed, not_replica, rejected, closed, disabled).", dropped)
	plain("loki_vl_proxy_peer_cache_push_buffer_entries", "gauge", "Pushes waiting in the push buffer, all peers together.", int64(entries))
	plain("loki_vl_proxy_peer_cache_push_buffer_bytes", "gauge", "Bytes of the values waiting in the push buffer, all peers together.", bytes)
	pending, _ := stats["push_pending"].(int64)
	plain("loki_vl_proxy_peer_cache_push_pending", "gauge", "Pushes to peers queued or being sent (replayed ones included); pushes in the push buffer are counted by loki_vl_proxy_peer_cache_push_buffer_entries.", pending)
	return b.String()
}

// handleQueryRange translates Loki range queries.
// lokiMaxPointsPerSeries and errLokiStepTooSmall mirror Loki's query_range
// resolution limit (pkg/loghttp.ParseRangeQuery): (end-start)/step, as integer
// duration division, may not exceed 11000.
const (
	lokiMaxPointsPerSeries = 11000
	errLokiStepTooSmall    = "exceeded maximum resolution of 11,000 points per time series. Try increasing the value of the step parameter"
	// errLokiStepBelowMillisecond is Loki's answer to a step that is positive
	// but shorter than a millisecond: its query frontend keeps the step in
	// whole milliseconds (0), and splitting the metric query by interval takes
	// the range modulo that step (queryrange/splitters.go alignStartEnd), a
	// division by zero its recovery middleware turns into this 500
	// (util/server/recovery.go onPanic).
	errLokiStepBelowMillisecond = "error while processing request: runtime error: integer divide by zero"
)

// exceedsLokiRangeResolution reports whether Loki would reject the request's
// range parameters for exceeding lokiMaxPointsPerSeries. It applies Loki's
// defaults (lokiRangeBounds). A missing step uses Loki's range/250 default,
// which never exceeds the limit; unparseable or inverted parameters are left
// to the handlers that already report them.
func exceedsLokiRangeResolution(r *http.Request, now time.Time) bool {
	step, ok := parsePositiveStepDuration(r.FormValue("step"))
	if !ok {
		return false
	}
	start, end, ok := lokiRangeBounds(r, now)
	return ok && end.After(start) && end.Sub(start)/step > lokiMaxPointsPerSeries
}

// lokiRangeBounds is the window Loki reads a range request for
// (registry semantics/request-time-bounds): end defaults to now, start to
// min(end, now) minus since, and since to one hour; start and
// end are decoded as Loki decodes them (lokiBoundUnixNano). ok is false when a
// given start, end or since does not parse.
func lokiRangeBounds(r *http.Request, now time.Time) (start, end time.Time, ok bool) {
	end = now
	if raw := strings.TrimSpace(r.FormValue("end")); raw != "" {
		ns, ok := lokiBoundUnixNano(raw)
		if !ok {
			return start, end, false
		}
		end = time.Unix(0, ns)
	}
	if raw := strings.TrimSpace(r.FormValue("start")); raw != "" {
		ns, ok := lokiBoundUnixNano(raw)
		if !ok {
			return start, end, false
		}
		return time.Unix(0, ns), end, true
	}
	since := time.Hour
	if raw := strings.TrimSpace(r.FormValue("since")); raw != "" {
		if since, ok = parsePositiveStepDuration(raw); !ok {
			return start, end, false
		}
	}
	endOrNow := end
	if end.After(now) {
		endOrNow = now
	}
	return endOrNow.Add(-since), end, true
}

// requestRangeWindowNs is the window [start, end] of a range request in
// nanoseconds, with the defaults Loki gives a bound that is not sent (lokiRangeBounds):
// the stats layer reports what that window held, whether the client named it
// or sent a since.
func requestRangeWindowNs(r *http.Request) (start, end int64, ok bool) {
	s, e, ok := lokiRangeBounds(r, time.Now())
	if !ok {
		return 0, 0, false
	}
	return s.UnixNano(), e.UnixNano(), true
}

// queryRangeResponseCacheTTL is shared by full-response admission and freshness
// checks; the endpoint's short backend TTL is not the age of these entries.
const queryRangeResponseCacheTTL = 5 * time.Minute

// Loki: GET /loki/api/v1/query_range?query={...}&start=...&end=...&limit=...&step=...
// VL stats: POST /select/logsql/stats_query_range with query, start, end, step
// VL logs:  POST /select/logsql/query with query, start, end, limit
//
//nolint:gocyclo // dispatches across cache, multi-tenant fanout, windowing, stats vs logs, streaming and tuple modes; branching is inherent to Loki query_range parity.
func (p *Proxy) handleQueryRange(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("X-Content-Type-Options", "nosniff")
	start := time.Now()
	// Loki validates the range parameters before it parses the query, on the
	// bounds the client sent: a request moved onto the step grid was checked
	// before it was moved (alignToStepMiddleware).
	if !requestStepAligned(r) && exceedsLokiRangeResolution(r, start) {
		status := p.fail(w, r, lokierr.TooManyPoints())
		p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
		return
	}
	// Loki evaluates a range query on its step in whole milliseconds, after the
	// checks above ran on the step as sent. Every later reader of the step
	// (the evaluation grid, the VictoriaLogs bucket size, the cache key) then
	// sees the step Loki uses.
	if wholeMs, subMs := lokiWholeMillisecondStep(r); subMs {
		if wholeMs == 0 {
			p.writeErrorCtx(r.Context(), w, http.StatusInternalServerError, errLokiStepBelowMillisecond)
			p.recordRangeRequest(r.Context(), "query_range", http.StatusInternalServerError, time.Since(start))
			return
		}
		r = withLokiStep(r, wholeMs)
	}
	logqlQuery := r.FormValue("query")
	querycorpus.RecordRequest(r, logqlQuery)
	// Strip incomplete | unwrap stubs (no field name) that Grafana's metric builder
	// emits while the unwrap field picker is open. These are syntactically invalid
	// and would return 400, leaving the field picker empty.
	logqlQuery = stripIncompleteUnwrapStubs(logqlQuery)
	logqlQuery, ok := p.validateQueryCtx(r.Context(), w, logqlQuery, "query_range")
	if !ok {
		return
	}
	if p.answerEmptyResult(w, r, "query_range", logqlQuery, start) {
		return
	}
	// A multi-tenant request is answered per tenant (handleMultiTenantFanout, below): each tenant's request takes the
	// routes of its own, whose nested requests are then single-tenant.
	if !multiTenantRequest(r) {
		// Vector aggregations over a label_replace call: the call is asked alone, then aggregated.
		if status, served := p.serveAggregatedLabelReplace(w, r, logqlQuery, false); served {
			p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
			return
		}
		// A vector aggregation, a ranking or label_replace over one flagged `| logfmt` leaf of the identity's class
		// (--strict, --keep-empty): the stage runs on each entry, as Loki runs it (logfmt_identity_route.go).
		if status, served := p.serveWrappedFlaggedLogfmt(w, r, logqlQuery, false); served {
			p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
			return
		}
		// A vector aggregation with a `without` clause over one bare `| logfmt` range function of the identity's class:
		// the range function through the identity route, aggregated here (logfmt_identity_without.go).
		if status, served := p.serveLogfmtIdentityWithout(w, r, logqlQuery, false, identityWithoutBeforeSteps); served {
			p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
			return
		}
		// A nested request of an operand (the binary evaluator's) keeps its parent's decision.
		if err := p.templateRootRefusal(r.Context(), logqlQuery, false); err != nil {
			status, served := p.serveTemplatePipeline(w, r, logqlQuery, false)
			if served || err != errLabelFormatSeries {
				if !served {
					status = p.fail(w, r, err)
				}
				p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
				return
			}
		}
		r = r.WithContext(withTemplatesChecked(r.Context()))
	}
	logqlQuery = applyKeepSeriesGrouping(r, logqlQuery, true)
	r = p.withPlaceholderExclusion(r, logqlQuery)
	// Loki's structured-metadata series for the stats reads of a series per stream (metadata_series.go).
	r = r.WithContext(p.withMetadataSeries(r.Context(), logqlQuery))
	// The window evaluator notes the step and bucket grid it reads, for the error log line (read_budget.go).
	r = r.WithContext(withReadGridNote(r.Context()))

	// Suppress the Grafana querySplitting RESIDUAL chunk (see isQuerySplitResidual)
	// for METRIC (matrix) range queries. This MUST run here, at the entry, while
	// r.URL still carries start/end/step and the ORIGINAL logqlQuery still parses as
	// a metric expression: downstream, withOrgID/injectAuthFingerprint reset r.Form
	// and the URL/query are rewritten for VL, so the deeper stats/hits guards see an
	// empty range and silently no-op. A sub-step (range < step) by() residual yields
	// a single-bucket, multi-series frame that Grafana's mergeFrames collapses onto
	// ONE edge of the merged chart (a right-edge spike, or a left-edge "all data at
	// the beginning" cluster). Scoped to metric exprs via the AST so a log query
	// (streams, not a matrix) is never blanked.
	if isQuerySplitResidual(r) {
		if parsed, perr := parseLogQLExpr(r.Context(), logqlQuery); perr == nil {
			switch parsed.(type) {
			case *logqlpkg.RangeAggregation, *logqlpkg.VectorAggregation, *logqlpkg.BinOpExpr, *logqlpkg.OpaqueMetricExpr, *logqlpkg.LiteralExpr:
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("X-Proxy-Drilldown-Path", "hits-leftover-suppressed")
				_, _ = w.Write(emptyLokiMatrix)
				p.recordRangeRequest(r.Context(), "query_range", http.StatusOK, time.Since(start))
				return
			}
		}
	}

	categorizedLabels := requestWantsCategorizedLabels(r)
	emitStructuredMetadata := p.shouldEmitStructuredMetadata(r)
	tupleMode := tupleModeForRequest(categorizedLabels, emitStructuredMetadata)
	if p.handleMultiTenantFanout(w, r, "query_range") {
		return
	}
	cacheKey := ""
	// A range the settled steps cache evaluates (serveQueryRangeSteps) is part
	// of a request: the request is cached, counted and recorded as a whole.
	stepsRun := queryStepsRunFor(r)
	// Skip inner p.cache when compatCacheMiddleware is active — it handles the
	// outer response capture and store, making a nested inner cache redundant.
	cacheable := !p.streamResponse && !compatCacheIsActive(r.Context()) && stepsRun == nil && !queryCallsNow(logqlQuery)
	if cacheable {
		cacheKey = p.queryRangeCacheKey(r, logqlQuery)
		if cached, remaining, age, ok := p.cacheGetWithAge(r.Context(), p.cache, cacheKey); ok {
			if !p.shouldBypassStaleEntry("query_range", queryRangeResponseCacheTTL, remaining, age, r) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(cached)
				elapsed := time.Since(start)
				p.recordRangeRequest(r.Context(), "query_range", http.StatusOK, elapsed)
				p.metrics.RecordTupleMode(tupleMode)
				p.metrics.RecordCacheHit()
				p.queryTracker.Record("query_range", logqlQuery, elapsed, false)
				return
			}
			p.noteFreshnessBypass("query_range", cacheKey)
		}
		p.metrics.RecordCacheMiss()
	}
	if p.log.Enabled(r.Context(), slog.LevelDebug) {
		p.log.Debug("query_range request", "logql", redactQuery(logqlQuery, p.debugLogRawQueries))
	}

	// withOrgID must precede any vlGet/vlPost call (preferWorkingParser, bare-parser
	// paths, post-agg paths) so that the tenant context and forwarded auth headers
	// are available for all upstream requests made on this request's behalf.
	r = p.withRequestScope(r)
	r = p.injectAuthFingerprint(r)
	r = p.withStatsExtentCache(r)
	if stepsRun == nil {
		served, stepsW, stepsR, after := p.serveQueryRangeSteps(w, r, logqlQuery, cacheKey, start)
		if served {
			return
		}
		w, r = stepsW, stepsR
		if after != nil {
			stepsRun = queryStepsRunFor(r)
			defer after()
		}
	}
	// A vector aggregation with a `without` clause over one bare `| logfmt` range function of the identity's class,
	// inside the settled steps' evaluation: its folded steps are kept (logfmt_identity_without.go).
	if !multiTenantRequest(r) {
		if status, served := p.serveLogfmtIdentityWithout(w, r, logqlQuery, false, identityWithoutAfterSteps); served {
			if stepsRun == nil || !stepsRun.inner {
				p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
			}
			return
		}
	}
	// The row evaluator of a single logfmt alias or a list that omits the unwrapped label answers after the response
	// cache and the settled steps (listedLogfmtUnwrapRoute): a repeat is a hit and a moved window reads only the steps
	// it does not hold.
	if !multiTenantRequest(r) {
		if plan := p.listedLogfmtUnwrapRoute(r.Context(), logqlQuery); plan != nil {
			status := p.serveTemplatePlan(w, r, plan, false)
			if stepsRun == nil || !stepsRun.inner {
				p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
			}
			return
		}
		if listedLogfmtLabelReplace(logqlQuery) {
			if status, ok := p.serveTemplateLabelReplace(w, r, logqlQuery, false); ok {
				p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
				return
			}
		}
	}

	// A range request may leave start or end out: Loki reads it with end now and start an hour (or since) before.
	// Every read below, the parser probe's too, uses that window (a log query is not moved by the step alignment).
	r = withLokiRangeBounds(r, time.Now())

	logqlQuery = resolveGrafanaRangeTemplateTokens(logqlQuery, r.FormValue("start"), r.FormValue("end"), r.FormValue("step"))

	// Extract and apply LogQL offset: strip the offset clause and shift start/end
	// backward so preferWorkingParser probes the historical window where the offset
	// data actually lives. All downstream dispatch paths see the shifted times.
	//
	// Exception: a query the proxy evaluates side by side (evaluatesSidesApart: a binary
	// operation, an aggregation over one, a ranking, sort, stddev or stdvar of one) whose
	// range vectors carry an offset on some sides only, or different offsets. Loki
	// evaluates each range vector with its own offset and answers; the binary route
	// sends each side as a query of its own, which applies that side's offset.
	var rangeOffset time.Duration
	{
		offsetDur, strippedQuery, offsetErr := extractLogQLOffset(logqlQuery)
		if offsetErr != nil {
			parsedForOffset, _ := parseLogQLExpr(r.Context(), logqlQuery)
			if !evaluatesSidesApart(parsedForOffset) {
				status := p.fail(w, r, offsetRefusal(offsetErr))
				p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
				return
			}
			// Evaluated side by side: no time shift of the whole query.
		} else {
			logqlQuery = strippedQuery
			if offsetDur != 0 {
				// r.ParseForm() allocates a new map on the post-WithContext shallow copy —
				// it does not alias the map captured by withOrgID's origRequestKey reference.
				_ = r.ParseForm()
				if startNs, ok := parseLokiTimeToUnixNano(r.FormValue("start")); ok {
					r.Form.Set("start", movedBound(startNs, offsetDur))
				}
				if endNs, ok := parseLokiTimeToUnixNano(r.FormValue("end")); ok {
					r.Form.Set("end", movedBound(endNs, offsetDur))
				}
				// Samples are evaluated in the shifted range and stamped at Loki's
				// evaluation times (metricResponseRewriter); the inner cache would
				// keep the unshifted body.
				rangeOffset = offsetDur
				cacheable, cacheKey = false, ""
			}
		}
	}
	r, seriesScope := p.withSeriesLimitScope(r)
	// Only sample responses are rewritten: buffering a log query here would
	// defeat -stream-response.
	var rangeRewriter *metricResponseRewriter
	if logQLProducesSamples(logqlQuery) && (rangeOffset != 0 || seriesScope.drilldown) {
		rangeRewriter = &metricResponseRewriter{ResponseWriter: w, shift: rangeOffset, scope: seriesScope, partial: p.drilldownPartialCounter(r.Context())}
		w = rangeRewriter
		defer rangeRewriter.finish()
	}
	// The response cache keeps the answer as sent (the rewriter's, after the Loki cut), so a repeat is the cold
	// answer byte for byte.
	storeRangeAnswer := func(body []byte) {
		rangeRewriter.storeAnswer(body, seriesScope, func(answer []byte) {
			p.setLocalReadCacheWithTTL(cacheKey, answer, queryRangeResponseCacheTTL)
		})
	}

	// Enforce max query length AFTER offset is applied (start/end reflect shifted range).
	// Loki checks it before its step alignment only (the limits middleware,
	// tenantLimitsMiddleware here), so moved bounds are not checked again.
	if startNs, okS := parseLokiTimeToUnixNano(r.FormValue("start")); okS && !requestStepAligned(r) {
		if endNs, okE := parseLokiTimeToUnixNano(r.FormValue("end")); okE {
			if errMsg := p.checkQueryRangeLength(r.Context(), startNs, endNs); errMsg != "" {
				p.writeErrorCtx(r.Context(), w, http.StatusBadRequest, errMsg)
				p.recordRangeRequest(r.Context(), "query_range", http.StatusBadRequest, time.Since(start))
				return
			}
		}
	}

	// Loki fails a metric whose unwrap meets a value its conversion rejects:
	// the metric's own VictoriaLogs queries count such values, and its answer
	// waits for the decision.
	r, unwrapLookup := p.startUnwrapConversionCheck(w, r, logqlQuery, true)
	if unwrapLookup != nil {
		w = unwrapLookup
		defer unwrapLookup.finish("query_range", logqlQuery, start)
	}

	// Ordered JSON metrics return before the normal response-cache write below.
	// Keep their complete replies under the same bounded, local-only policy.
	orderedWriter := w
	var orderedCapture *compatCacheCaptureWriter
	if cacheable && (stepsRun == nil || !stepsRun.inner) {
		orderedCapture = newCompatCacheCaptureWriter(w, p.cache.MaxEntrySizeBytes())
		orderedWriter = orderedCapture
	}
	orderedHandled := p.handleUngroupedOrderMetric(orderedWriter, r, start, logqlQuery, true) || p.handleOrderedJSONMetric(orderedWriter, r, start, logqlQuery, true)
	if orderedCapture != nil {
		if orderedHandled && r.Context().Err() == nil && !unwrapAnswerFailed(r.Context(), unwrapLookup) && !unwrapAnswerUncertain(r.Context(), unwrapLookup) && compatCacheCaptureAllowed(orderedCapture.code, orderedCapture.flushed, orderedCapture.Header()) {
			if body := orderedCapture.CapturedBody(); len(body) > 0 {
				storeRangeAnswer(body)
			}
		}
		orderedCapture.Release()
	}
	if orderedHandled {
		return
	}
	// Loki fails a metric whose JSON parser rejects a line its samples carry,
	// under any function: the metric's own VictoriaLogs queries mark such lines.
	if checked, jsonLookup := p.startJSONParserErrorCheck(w, r, logqlQuery, true); jsonLookup != nil {
		r, w, unwrapLookup = checked, jsonLookup, jsonLookup
		defer jsonLookup.finish("query_range", logqlQuery, start)
	} else {
		r = checked
	}

	logqlQuery = p.preferWorkingParser(r.Context(), logqlQuery, r.FormValue("start"), r.FormValue("end"))
	unwrapLookup.setQuery(logqlQuery)

	if spec, ok := p.bareParserMetricSpec(p.labelsFor(r.Context()), logqlQuery); ok {
		// The bucket merge's answer of a window of a series per line streams past the buffered bound
		// (bare_root_chunks.go): armed here, before the route writes it.
		if finish := p.armAnswerStream(r.Context(), w, r.Header.Get("X-Scope-OrgID"), logqlQuery); finish != nil {
			defer finish()
		}
		resolvedSpec, resolved := resolveBareParserMetricRangeWindow(spec, r.FormValue("start"), r.FormValue("end"), r.FormValue("step"))
		if !resolved {
			status := p.fail(w, r, unplacedSyntaxError(errors.New("unresolved range selector "+strconv.Quote(spec.rangeWindowExpr))))
			p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
			return
		}
		if stepsRun != nil && stepsRun.root && stepsRun.owns(r) {
			stepsRun.arm()
		}
		p.proxyBareParserMetricQueryRange(w, r, start, logqlQuery, resolvedSpec)
		return
	}

	if spec, ok := parseAbsentOverTimeCompatSpec(logqlQuery); ok {
		p.proxyAbsentOverTimeQueryRange(w, r, start, logqlQuery, spec)
		return
	}

	// A parser's dynamic identity over a range longer than the step keeps the stream's series (dynamicIdentityWindows).
	r = p.dynamicIdentityWindows(r, logqlQuery)

	if postAgg, ok := parseInstantMetricPostAggQuery(logqlQuery); ok {
		if postAgg.name == "topk" || postAgg.name == "bottomk" || postAgg.name == "stddev" || postAgg.name == "stdvar" || postAgg.name == "sort" || postAgg.name == "sort_desc" {
			stepsRun.arm() // ranked per step (applyTopKToMatrix)
		}
		// A ranked answer is kept in the response cache as every other range answer is: an exact repeat reads nothing.
		rankedWriter := w
		var rankedCapture *compatCacheCaptureWriter
		if cacheable && (stepsRun == nil || !stepsRun.inner) {
			rankedCapture = newCompatCacheCaptureWriter(w, p.cache.MaxEntrySizeBytes())
			rankedWriter = rankedCapture
		}
		p.handleRangeMetricPostAggregation(rankedWriter, withQueryStepsSilent(r, stepsRun), start, logqlQuery, postAgg)
		if rankedCapture != nil {
			if r.Context().Err() == nil && !unwrapAnswerFailed(r.Context(), unwrapLookup) && !unwrapAnswerUncertain(r.Context(), unwrapLookup) && compatCacheCaptureAllowed(rankedCapture.code, rankedCapture.flushed, rankedCapture.Header()) {
				if body := rankedCapture.CapturedBody(); len(body) > 0 {
					storeRangeAnswer(body)
				}
			}
			rankedCapture.Release()
		}
		return
	}
	logsqlQuery, err := p.translateLogResponseQuery(r.Context(), logqlQuery)
	if err != nil {
		status := p.fail(w, r, queryRefusal(err))
		p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
		return
	}
	// Extract without() labels and label_replace markers for post-processing.
	logsqlQuery, markerOp, withoutLabels, labelReplaced := splitPostProcessing(logsqlQuery)
	var labelReplaceSpecs []translator.LabelReplaceSpec
	if labelReplaced {
		labelReplaceSpecs = planLabelReplaces(logqlQuery)
	}
	withoutOp, foldWithout := withoutFoldOp(markerOp, logqlQuery)
	for _, spec := range labelReplaceSpecs {
		if _, err := regexp.Compile("^(?:" + spec.Regex + ")$"); err != nil {
			status := p.fail(w, r, labelReplaceRegexError(err))
			p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
			return
		}
	}
	logsqlQuery = preserveMetricStreamIdentity(logqlQuery, logsqlQuery, withoutLabels)
	if foldWithout && len(withoutLabels) > 0 {
		if pushed, ok := p.pushDownWithoutFold(r, logqlQuery, logsqlQuery); ok {
			logsqlQuery, withoutLabels, foldWithout = pushed, nil, false
		}
	}
	stats, isStats := translator.DecodeStats(logsqlQuery)
	bareMetricRefused := isBareMetricFunctionQuery(strings.TrimSpace(stripLabelTransforms(logqlQuery))) && !isStats
	if p.log.Enabled(r.Context(), slog.LevelDebug) {
		p.log.Debug("translated query", "logsql", redactQuery(logsqlQuery, p.debugLogRawQueries), "without", withoutLabels)
	}

	// Route using the original LogQL AST — more reliable than re-parsing translated markers.
	// A label_replace around a binary expression routes by that
	// expression: its operands are evaluated, then the transform is applied below.
	routedQuery := logqlQuery
	if len(labelReplaceSpecs) > 0 {
		routedQuery = stripLabelTransforms(logqlQuery)
	}
	if routedQuery != logqlQuery {
		// From the request's own query: logqlQuery may have lost a parser stage
		// that one operand needs (preferWorkingParser).
		r = cloneMetricQueryRequest(r, stripLabelTransforms(binaryRequestQuery(r)))
	}
	parsedForRouting, _ := parseLogQLExpr(r.Context(), routedQuery)
	if bareMetricRefused {
		// A bare metric function carries no label transform, so the routed query is the query itself.
		status := p.fail(w, r, bareMetricRefusal(parsedForRouting))
		p.recordRangeRequest(r.Context(), "query_range", status, time.Since(start))
		return
	}
	if _, _, aggregated := binaryAggregationChain(parsedForRouting); routedQuery == logqlQuery && (aggregated || isBinaryExpr(parsedForRouting)) {
		// The label transforms belong to an operand, which applies its own.
		labelReplaceSpecs = nil
	}
	binOp, isBinary := parsedForRouting.(*logqlpkg.BinOpExpr)
	// A top-level answer past the buffered bound streams (answer_stream.go); a binary expression's operands are
	// answers read back.
	if _, _, aggregated := binaryAggregationChain(parsedForRouting); !isBinary && !aggregated {
		if finish := p.armAnswerStream(r.Context(), w, r.Header.Get("X-Scope-OrgID"), logqlQuery); finish != nil {
			defer finish()
		}
	}
	if isBinary {
		// A binary expression evaluates its operands through this handler, which
		// folds each by its own `without` and applies the series limit to it; what
		// is left to do here is combining their answers.
		withoutLabels = nil
	}

	needsCapture := len(withoutLabels) > 0 || len(labelReplaceSpecs) > 0
	foldWithout = foldWithout && len(withoutLabels) > 0
	if foldWithout {
		r = p.withWithoutFold(r)
	}
	// With Loki's structured-metadata series, the bucket matrix builder folds the `without` (matrix_fold_sink.go).
	var builtWithout *matrixFold
	if foldWithout && !isBinary && len(labelReplaceSpecs) == 0 {
		r, builtWithout = p.withWithoutBuilderFold(r, logqlQuery, withoutLabels, withoutOp)
	}
	var (
		sc          = &statusCapture{ResponseWriter: w, code: 200}
		capture     *bufferedResponseWriter
		foldCapture *foldStreamCapture
		cacheTap    *compatCacheCaptureWriter
	)
	if needsCapture {
		capture = &bufferedResponseWriter{header: make(http.Header)}
		sc = &statusCapture{ResponseWriter: capture, code: 200}
		if builtWithout != nil {
			// A folded answer past the buffered bound streams through the capture; any other answer is read back.
			foldCapture = &foldStreamCapture{buffered: capture, parent: w}
			sc = &statusCapture{ResponseWriter: foldCapture, code: 200}
		}
	} else if cacheable {
		cacheTap = newCompatCacheCaptureWriter(w, p.cache.MaxEntrySizeBytes())
		sc = &statusCapture{ResponseWriter: cacheTap, code: 200}
	}

	if isBinary {
		// Binary metric expression: sum(rate(...)) / sum(rate(...))
		// translateBinOpSide handles scalar literals (e.g. * 100) without translation.
		left, right := p.binaryOperandSides(r, binOp)
		leftLogsql, leftErr := p.translateBinOpSideText(left.ctx, binOp.Left, left.text)
		rightLogsql, rightErr := p.translateBinOpSideText(right.ctx, binOp.Right, right.text)
		if leftErr != nil {
			p.writeErr(sc, r.Context(), queryRefusal(leftErr))
		} else if rightErr != nil {
			p.writeErr(sc, r.Context(), queryRefusal(rightErr))
		} else {
			p.proxyBinaryMetricQueryRangeVM(sc, r, binOp.Op, leftLogsql, rightLogsql, binOpExprToVMInfo(binOp))
		}
	} else if lr := p.rootLabelReplaceOperand(r, len(labelReplaceSpecs), parsedForRouting); lr != nil {
		// A sum over time with the root dynamic identity under label_replace: the sum is a query of its own, which names
		// Loki's series; the transforms are applied to its answer below.
		p.serveOperandAsQuery(sc, lr, parsedForRouting, "matrix")
	} else if p.proxyBinaryAggregation(sc, r, parsedForRouting, "matrix") {
		withoutLabels = nil // folded by the aggregation itself
	} else if translatedBin, isBin := binaryOfStats(stats, isStats); isBin {
		if scalarStats, ok := scalarStatsBinaryOf(translatedBin); ok {
			stepsRun.arm()
			p.proxyScalarStatsBinary(sc, r, scalarStats, "matrix")
		} else {
			p.writeErr(sc, r.Context(), notServed("binary-marker", nil))
		}
	} else if isStats {
		stepsRun.arm()
		p.proxyStatsQueryRange(sc, r, stats)
	} else {
		// A log query of one service reads the streams that can hold it when VictoriaLogs shows, beside each read,
		// that the narrowing leaves out no row (service_name_route.go).
		r = p.withServiceNameRoute(r, parsedForRouting)
		if !p.proxyLogQueryWindowed(sc, r, logsqlQuery) {
			if p.coldRouter != nil {
				p.proxyLogQueryWithCold(sc, r, logsqlQuery)
			} else {
				p.proxyLogQuery(sc, r, logsqlQuery)
			}
		}
	}

	if unwrapAnswerFailed(r.Context(), unwrapLookup) || unwrapAnswerUncertain(r.Context(), unwrapLookup) {
		cacheable = false // the answer sent is Loki's error, not this body, or its marks were not all confirmed
	}
	if foldCapture != nil && foldCapture.streamed {
		// The folded answer streamed to the client (its series limit was decided before the headers); nothing of it
		// is kept.
		cacheable = false
	} else if capture != nil {
		cacheOut := capture.body
		if len(withoutLabels) > 0 && (builtWithout == nil || !builtWithout.folded) {
			cacheOut = applyWithoutChain(cacheOut, withoutLabels, logqlQuery, withoutOp)
		}
		for _, spec := range labelReplaceSpecs {
			cacheOut = applyLabelReplace(cacheOut, spec)
		}
		if len(labelReplaceSpecs) > 0 {
			cacheOut = sortSeriesByLabels(cacheOut, false)
		}
		var capErr error
		if foldWithout && sc.code == http.StatusOK {
			if cacheOut, capErr = p.capWithoutFold(r.Context(), cacheOut); capErr != nil {
				sc.code, cacheable = http.StatusBadRequest, false
			}
		}
		copyBackendHeaders(w.Header(), capture.Header())
		if w.Header().Get("Content-Type") == "" {
			w.Header().Set("Content-Type", "application/json")
		}
		if capErr != nil {
			sc.code = p.writeErr(w, r.Context(), capErr)
		} else if sc.code != http.StatusOK {
			// The handler answered through the error layer already (Loki's
			// status and text, no VictoriaLogs text): send it as written.
			setReplayContentType(w, sc.code)
			w.WriteHeader(sc.code)
			_, _ = w.Write(capture.body)
		} else {
			_, _ = w.Write(cacheOut)
		}
		if cacheable && sc.code == http.StatusOK {
			storeRangeAnswer(cacheOut)
		}
	} else if cacheTap != nil {
		if cacheable && sc.code == http.StatusOK {
			if body := cacheTap.CapturedBody(); len(body) > 0 {
				storeRangeAnswer(body)
			}
		}
		cacheTap.Release()
	}

	elapsed := time.Since(start)
	code := unwrapRecordedStatus(r.Context(), sc.code)
	if stepsRun != nil && stepsRun.inner {
		return // serveQueryRangeSteps records the request
	}
	p.recordRangeRequest(r.Context(), "query_range", code, elapsed)
	p.queryTracker.Record("query_range", logqlQuery, elapsed, code >= 400)
}

func (p *Proxy) queryRangeCacheKey(r *http.Request, logqlQuery string) string {
	return p.queryRangeCacheKeyNamed(r, logqlQuery, true)
}

// queryRangeCacheKeyNamed is queryRangeCacheKey, without the stream label names the query is translated with when
// named is false: for what is kept under a key that names its upstream read (identity_fold_hours).
func (p *Proxy) queryRangeCacheKeyNamed(r *http.Request, logqlQuery string, named bool) string {
	var key strings.Builder
	key.Grow(len(logqlQuery) + 256)
	key.WriteString("query_range:v3:" + logLineCacheKeyVersion + ":")
	key.WriteString(responseKeyFencesForMode(r, logqlQuery, responseKeyInnerQueryRange, p.queryPlanLowering))
	writePart := func(value string) {
		var digits [20]byte
		key.Write(strconv.AppendInt(digits[:0], int64(len(value)), 10))
		key.WriteByte(':')
		key.WriteString(value)
	}
	writePart(logqlQuery)
	for _, name := range []string{"start", "end", "step", "limit", "direction", "interval", "since", "time"} {
		writePart(r.FormValue(name))
	}
	var profileBuf [256]byte
	profile := p.appendResponseProfileCacheKey(profileBuf[:0], r, "query_range")
	var digits [20]byte
	key.Write(strconv.AppendInt(digits[:0], int64(len(profile)), 10))
	key.WriteByte(':')
	key.Write(profile)
	writePart(p.fingerprintFromCtx(r.Context(), r))
	if named {
		writePart(p.responseNamesCacheKey(r, logqlQuery))
	}
	return key.String()
}

// responseProfileCacheKey covers negotiated tuple shape, the detected_level
// derivation, effective metric series limit and Grafana dispatch profile. Content
// compression varies independently.
func (p *Proxy) responseProfileCacheKey(r *http.Request, endpoint string) string {
	var buf [256]byte
	return string(p.appendResponseProfileCacheKey(buf[:0], r, endpoint))
}

// appendResponseProfileCacheKey lets response-key builders write the profile
// without allocating an intermediate string on every RAM or SSD hit.
func (p *Proxy) appendResponseProfileCacheKey(dst []byte, r *http.Request, endpoint string) []byte {
	profile := grafanaRuntimeProfile(r, "", r.URL.Path)
	parts := [...]string{p.tupleModeCacheKey(r), p.detectedLevelCacheKey(), profile.surface, profile.runtimeFamily, profile.drilldownProfile}
	for i, part := range parts {
		if i != 0 {
			dst = append(dst, '/')
		}
		dst = append(dst, part...)
	}
	query := endpoint == "query" || endpoint == "query_range"
	if query && p.logOrder != nil && p.logOrder.metadata {
		dst = append(dst, "/meta-order-v1"...)
		if p.logOrder.history {
			dst = append(dst, "/history-v3-"...)
			dst = strconv.AppendInt(dst, int64(p.logOrder.historyPages), 10)
			if e := p.logOrder.evidence; e != nil {
				dst = append(dst, e.profile...)
				if e.groups == nil && e.field != "" {
					dst = append(dst, "/pick-position-v3"...)
				}
				if len(e.hints) > 0 && endpoint == "query_range" {
					dst = append(dst, "/pick-grid-v2"...)
				}
			}
			if p.logOrder.source != "" {
				dst = append(dst, "/source-v1-"...)
				dst = append(dst, p.logOrder.source...)
			}
		}
	}
	// The profile already classified the Source tag; do not parse it twice.
	drilldown := profile.surface == "grafana_drilldown"
	var mode string
	if drilldown {
		mode = p.drilldownSeriesLimitModeOrDefault()
		dst = append(dst, "/sl-"...)
		dst = append(dst, mode...)
	}
	if query || mode == drilldownSeriesLimitLoki {
		limits := p.queryLimitsFor(r.Header.Get("X-Scope-Orgid"))
		if mode == drilldownSeriesLimitLoki {
			// The partial answer also depends on the tenant's split intervals.
			dst = append(dst, '-')
			dst = append(dst, limits.SplitQueriesByInterval.String()...)
			dst = append(dst, '-')
			dst = append(dst, limits.SplitInstantMetricQueriesByInterval.String()...)
		}
		if query {
			// Only Loki answers depend on this limit. VL buckets remain reusable
			// when the operator raises or lowers the global or tenant limit.
			dst = append(dst, "/ms-"...)
			dst = strconv.AppendInt(dst, int64(limits.MaxQuerySeries), 10)
		}
	}
	// An answer read through the service_name stream filter (-service-name-stream-label-only) is kept apart from
	// one read without it, so turning the flag off never serves an answer the operator's statement decided. Every
	// query with a service_name matcher spells these bytes; other queries, and every query while the flag is off,
	// keep their keys.
	if p.serviceNameStreamLabelOnly && strings.Contains(r.FormValue("query"), "service_name") {
		dst = append(dst, "/sn-stream"...)
	}
	// A metric answer read with Loki's structured-metadata series (-structured-metadata-series-identity) is kept apart
	// from one read without it; every key stays as it was while the flag is off, and for the queries the split cannot
	// change (metadataSplitChanges), which read as without it. Version 2: a build before it answered a request whose
	// answer the evaluator of rows built with a series per stream (reads of rows did not take the identity), so no
	// answer kept by such a build on disk or on a peer is served.
	if p.structuredMetadataSeries && query && metadataSplitChanges(r.FormValue("query")) {
		dst = append(dst, metadataSeriesKeyPart...)
	}
	return dst
}

// drilldownPartialCounter counts a Drilldown answer cut by the series limit, by the mode that cut it.
func (p *Proxy) drilldownPartialCounter(ctx context.Context) func(string) {
	return func(mode string) { p.observeInternalOperation(ctx, "drilldown_series_limit", mode, 0) }
}

// drilldownSeriesLimitModeOrDefault is -drilldown-series-limit-mode, "" read as the default (loki).
func (p *Proxy) drilldownSeriesLimitModeOrDefault() string {
	if p.drilldownSeriesLimitMode == "" {
		return drilldownSeriesLimitLoki
	}
	return p.drilldownSeriesLimitMode
}

// detectedLevelCacheKey versions cached log responses by the detected_level
// derivation, so entries written before it, or with the other body-scan
// setting, are never served. dl2: a stored log.level field is no level field.
func (p *Proxy) detectedLevelCacheKey() string {
	if p.detectedLevelBodyScan {
		return "dl2"
	}
	return "dl2-stored"
}

// lokiInstantLogQueryError is Loki's rejection of a log query sent to the
// instant query endpoint.
const lokiInstantLogQueryError = "log queries are not supported as an instant query type, please change your query to a range query type"

// handleQuery translates Loki instant queries.
//
//nolint:gocyclo // dispatches across cache, multi-tenant fanout, stats vs logs, binary metric, and streaming modes; branching is inherent to Loki instant query parity.
func (p *Proxy) handleQuery(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	logqlQuery := r.FormValue("query")
	querycorpus.RecordRequest(r, logqlQuery)
	logqlQuery, ok := p.validateQueryCtx(r.Context(), w, logqlQuery, "query")
	if !ok {
		return
	}
	if p.answerEmptyResult(w, r, "query", logqlQuery, start) {
		return
	}
	// A multi-tenant request is answered per tenant (handleMultiTenantFanout, below): each tenant's request takes the
	// routes of its own, whose nested requests are then single-tenant.
	if !multiTenantRequest(r) {
		// Vector aggregations over a label_replace call: the call is asked alone, then aggregated.
		if status, served := p.serveAggregatedLabelReplace(w, r, logqlQuery, true); served {
			p.metrics.RecordRequest("query", status, time.Since(start))
			return
		}
		// A vector aggregation, a ranking or label_replace over one flagged `| logfmt` leaf of the identity's class
		// (--strict, --keep-empty): the stage runs on each entry, as Loki runs it (logfmt_identity_route.go).
		if status, served := p.serveWrappedFlaggedLogfmt(w, r, logqlQuery, true); served {
			p.metrics.RecordRequest("query", status, time.Since(start))
			return
		}
		// A vector aggregation with a `without` clause over one bare `| logfmt` range function of the identity's class:
		// the range function through the identity route, aggregated here (logfmt_identity_without.go).
		if status, served := p.serveLogfmtIdentityWithout(w, r, logqlQuery, true, identityWithoutInstant); served {
			p.metrics.RecordRequest("query", status, time.Since(start))
			return
		}
		// A nested request of an operand (the binary evaluator's) keeps its parent's decision.
		if err := p.templateRootRefusal(r.Context(), logqlQuery, true); err != nil {
			status, served := p.serveTemplatePipeline(w, r, logqlQuery, true)
			if served || err != errLabelFormatSeries {
				if !served {
					status = p.fail(w, r, err)
				}
				p.metrics.RecordRequest("query", status, time.Since(start))
				return
			}
		}
		if plan := p.listedLogfmtUnwrapRoute(r.Context(), logqlQuery); plan != nil {
			status := p.serveTemplatePlan(w, r, plan, true)
			p.metrics.RecordRequest("query", status, time.Since(start))
			return
		}
		if listedLogfmtLabelReplace(logqlQuery) {
			if status, ok := p.serveTemplateLabelReplace(w, r, logqlQuery, true); ok {
				p.metrics.RecordRequest("query", status, time.Since(start))
				return
			}
		}
		r = r.WithContext(withTemplatesChecked(r.Context()))
	}
	logqlQuery = applyKeepSeriesGrouping(r, logqlQuery, false)
	r = p.withPlaceholderExclusion(r, logqlQuery)
	// Loki's structured-metadata series for the stats reads of a series per stream (metadata_series.go).
	r = r.WithContext(p.withMetadataSeries(r.Context(), logqlQuery))
	if p.log.Enabled(r.Context(), slog.LevelDebug) {
		p.log.Debug("query request", "logql", redactQuery(logqlQuery, p.debugLogRawQueries))
	}

	if body, ok := evaluateConstantInstantQuery(logqlQuery, r.FormValue("time")); ok {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
		elapsed := time.Since(start)
		p.metrics.RecordRequest("query", http.StatusOK, elapsed)
		p.queryTracker.Record("query", logqlQuery, elapsed, false)
		return
	}
	if p.handleMultiTenantFanout(w, r, "query") {
		return
	}

	// withOrgID must precede any vlGet/vlPost call (preferWorkingParser and all
	// early-return compat paths) so that tenant context is set for upstream requests.
	r = p.withRequestScope(r)
	r = p.injectAuthFingerprint(r)

	logqlQuery = resolveGrafanaRangeTemplateTokens(logqlQuery, r.FormValue("start"), r.FormValue("end"), r.FormValue("step"))

	if p.handleEmptySumWithout(w, r, logqlQuery) {
		return
	}

	// Extract and apply LogQL offset: strip the offset clause and shift the eval
	// time backward so preferWorkingParser probes the historical window where the
	// offset data actually lives. All downstream dispatch paths see the shifted time.
	//
	// A query evaluated side by side is treated the same as in query_range above.
	var instantOffset time.Duration
	{
		offsetDur, strippedQuery, offsetErr := extractLogQLOffset(logqlQuery)
		if offsetErr != nil {
			parsedForOffset, _ := parseLogQLExpr(r.Context(), logqlQuery)
			if !evaluatesSidesApart(parsedForOffset) {
				status := p.fail(w, r, offsetRefusal(offsetErr))
				p.metrics.RecordRequest("query", status, time.Since(start))
				return
			}
		} else {
			logqlQuery = strippedQuery
			if offsetDur != 0 {
				// r.ParseForm() allocates a new map on the post-WithContext shallow copy —
				// it does not alias the map captured by withOrgID's origRequestKey reference.
				_ = r.ParseForm()
				rawTime := r.FormValue("time")
				if rawTime == "" {
					// Loki allows omitting "time"; it defaults to now.
					// We must materialise that default here so the offset shift is applied.
					rawTime = strconv.FormatInt(time.Now().UnixNano(), 10)
				}
				if timeNs, ok := parseLokiTimeToUnixNano(rawTime); ok {
					r.Form.Set("time", movedBound(timeNs, offsetDur))
					instantOffset = offsetDur // the sample is stamped at the requested time
				}
			}
		}
	}
	// The series limit applies to instant queries too, so Drilldown gets its
	// partial-result warning and every other client Loki's error.
	r, instantScope := p.withSeriesLimitScope(r)
	if logQLProducesSamples(logqlQuery) && (instantOffset != 0 || instantScope.drilldown) {
		rewriter := &metricResponseRewriter{ResponseWriter: w, shift: instantOffset, scope: instantScope, partial: p.drilldownPartialCounter(r.Context())}
		w = rewriter
		defer rewriter.finish()
	}

	r, unwrapLookup := p.startUnwrapConversionCheck(w, r, logqlQuery, false)
	if unwrapLookup != nil {
		w = unwrapLookup
		defer unwrapLookup.finish("query", logqlQuery, start)
	}

	if p.handleUngroupedOrderMetric(w, r, start, logqlQuery, false) || p.handleOrderedJSONMetric(w, r, start, logqlQuery, false) {
		return
	}
	if checked, jsonLookup := p.startJSONParserErrorCheck(w, r, logqlQuery, false); jsonLookup != nil {
		r, w, unwrapLookup = checked, jsonLookup, jsonLookup
		defer jsonLookup.finish("query", logqlQuery, start)
	} else {
		r = checked
	}

	// An instant query carries time, not start and end: the probe reads the
	// window the query evaluates at that time.
	probed := p.preferWorkingParserAt(r.Context(), logqlQuery, r.FormValue("time"))
	if probed != logqlQuery && unwrapLookup == nil && hasParserStage(probed, "json") != hasParserStage(probed, "logfmt") &&
		p.handleOrderedJSONMetric(w, r, start, probed, false) {
		// The probe kept one parser (a query it gave no verdict keeps both, its flags aside): the query it left is
		// answered by the route that answers that query sent as it
		// is (the ordered JSON evaluator answers `sum(count_over_time({…} | json [r]))` from VictoriaLogs stats),
		// which the query naming both parsers was not offered before the probe.
		return
	}
	logqlQuery = probed
	unwrapLookup.setQuery(logqlQuery)

	if spec, ok := p.bareParserMetricSpec(p.labelsFor(r.Context()), logqlQuery); ok {
		resolvedSpec, resolved := resolveBareParserMetricRangeWindow(spec, r.FormValue("start"), r.FormValue("end"), r.FormValue("step"))
		if !resolved {
			status := p.fail(w, r, unplacedSyntaxError(errors.New("unresolved range selector "+strconv.Quote(spec.rangeWindowExpr))))
			p.metrics.RecordRequest("query", status, time.Since(start))
			return
		}
		p.proxyBareParserMetricQuery(w, r, start, logqlQuery, resolvedSpec)
		return
	}
	if spec, ok := parseAbsentOverTimeCompatSpec(logqlQuery); ok {
		p.proxyAbsentOverTimeQuery(w, r, start, logqlQuery, spec)
		return
	}

	if postAgg, ok := parseInstantMetricPostAggQuery(logqlQuery); ok {
		p.handleInstantMetricPostAggregation(w, r, start, logqlQuery, postAgg)
		return
	}

	logsqlQuery, err := p.translateLogResponseQuery(r.Context(), logqlQuery)
	if err != nil {
		status := p.fail(w, r, queryRefusal(err))
		p.metrics.RecordRequest("query", status, time.Since(start))
		return
	}

	// Extract without() labels and label_replace markers for post-processing.
	logsqlQuery, markerOp, withoutLabels, labelReplaced := splitPostProcessing(logsqlQuery)
	var labelReplaceSpecs []translator.LabelReplaceSpec
	if labelReplaced {
		labelReplaceSpecs = planLabelReplaces(logqlQuery)
	}
	withoutOp, foldWithout := withoutFoldOp(markerOp, logqlQuery)
	for _, spec := range labelReplaceSpecs {
		if _, err := regexp.Compile("^(?:" + spec.Regex + ")$"); err != nil {
			status := p.fail(w, r, labelReplaceRegexError(err))
			p.metrics.RecordRequest("query", status, time.Since(start))
			return
		}
	}
	logsqlQuery = preserveMetricStreamIdentity(logqlQuery, logsqlQuery, withoutLabels)
	stats, isStats := translator.DecodeStats(logsqlQuery)
	bareMetricRefused := isBareMetricFunctionQuery(strings.TrimSpace(stripLabelTransforms(logqlQuery))) && !isStats

	// Wrap writer to capture actual status code for metrics
	sc := &statusCapture{ResponseWriter: w, code: 200}

	// Route using the original LogQL AST — more reliable than re-parsing translated markers.
	// A label_replace around a binary expression routes by that
	// expression: its operands are evaluated, then the transform is applied below.
	routedQuery := logqlQuery
	if len(labelReplaceSpecs) > 0 {
		routedQuery = stripLabelTransforms(logqlQuery)
	}
	if routedQuery != logqlQuery {
		// From the request's own query: logqlQuery may have lost a parser stage
		// that one operand needs (preferWorkingParser).
		r = cloneMetricQueryRequest(r, stripLabelTransforms(binaryRequestQuery(r)))
	}
	parsedForRoutingQ, _ := parseLogQLExpr(r.Context(), routedQuery)
	if bareMetricRefused {
		// A bare metric function carries no label transform, so the routed query is the query itself.
		status := p.fail(w, r, bareMetricRefusal(parsedForRoutingQ))
		p.metrics.RecordRequest("query", status, time.Since(start))
		return
	}
	if _, _, aggregated := binaryAggregationChain(parsedForRoutingQ); routedQuery == logqlQuery && (aggregated || isBinaryExpr(parsedForRoutingQ)) {
		// The label transforms belong to an operand, which applies its own.
		labelReplaceSpecs = nil
	}
	binOp, isBinary := parsedForRoutingQ.(*logqlpkg.BinOpExpr)
	if isBinary {
		// The operands of a binary expression fold and are limited on their own
		// (see handleQueryRange); this handler only combines their answers.
		withoutLabels = nil
	}

	needsCapture := len(withoutLabels) > 0 || len(labelReplaceSpecs) > 0
	foldWithout = foldWithout && len(withoutLabels) > 0
	if foldWithout {
		r = p.withWithoutFold(r)
	}
	var bw *bufferedResponseWriter
	if needsCapture {
		bw = &bufferedResponseWriter{header: w.Header()}
		sc = &statusCapture{ResponseWriter: bw, code: 200}
	}

	if isBinary {
		leftLogsql, leftErr := p.translateBinOpSide(r.Context(), binOp.Left)
		rightLogsql, rightErr := p.translateBinOpSide(r.Context(), binOp.Right)
		if leftErr != nil {
			p.writeErr(sc, r.Context(), queryRefusal(leftErr))
		} else if rightErr != nil {
			p.writeErr(sc, r.Context(), queryRefusal(rightErr))
		} else {
			p.proxyBinaryMetricQueryVM(sc, r, binOp.Op, leftLogsql, rightLogsql, binOpExprToVMInfo(binOp))
		}
	} else if lr := p.rootLabelReplaceOperand(r, len(labelReplaceSpecs), parsedForRoutingQ); lr != nil {
		p.serveOperandAsQuery(sc, lr, parsedForRoutingQ, "vector")
	} else if p.proxyBinaryAggregation(sc, r, parsedForRoutingQ, "vector") {
		withoutLabels = nil // folded by the aggregation itself
	} else if translatedBin, isBin := binaryOfStats(stats, isStats); isBin {
		if scalarStats, ok := scalarStatsBinaryOf(translatedBin); ok {
			p.proxyScalarStatsBinary(sc, r, scalarStats, "vector")
		} else {
			p.writeErr(sc, r.Context(), notServed("binary-marker", nil))
		}
	} else if isStats {
		p.proxyStatsQuery(sc, r, stats)
	} else {
		p.writeErr(sc, r.Context(), lokierr.InstantLogQuery())
	}

	if bw != nil && needsCapture && sc.code != http.StatusOK {
		// A failed answer is no sample to post-process: send it with its own
		// status, as query_range does. Sent with 200 it is an error body under
		// a success status, with no resultType for the client to decode. The
		// handler answered through the error layer already: send it as written.
		setReplayContentType(w, sc.code)
		w.WriteHeader(sc.code)
		_, _ = w.Write(bw.body)
	} else if bw != nil && needsCapture {
		result := bw.body
		if len(withoutLabels) > 0 {
			result = applyWithoutChain(result, withoutLabels, logqlQuery, withoutOp)
		}
		for _, spec := range labelReplaceSpecs {
			result = applyLabelReplace(result, spec)
		}
		if len(labelReplaceSpecs) > 0 {
			result = sortSeriesByLabels(result, queryIsSortable(logqlQuery))
		}
		var capErr error
		if foldWithout {
			result, capErr = p.capWithoutFold(r.Context(), result)
		}
		if capErr != nil {
			sc.code = p.writeErr(w, r.Context(), capErr)
		} else {
			w.Header().Set("Content-Type", "application/json")
			w.Write(result)
		}
	}

	elapsed := time.Since(start)
	code := unwrapRecordedStatus(r.Context(), sc.code)
	p.metrics.RecordRequest("query", code, elapsed)
	p.queryTracker.Record("query", logqlQuery, elapsed, code >= 400)
}

// waitKeepWarm waits for the warm-up goroutines to return, bounded by ctx: a
// warm request still in flight would otherwise hand its connection back to the
// idle pool after Shutdown closed it.
func waitKeepWarm(ctx context.Context, wg *sync.WaitGroup) {
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	if ctx == nil {
		<-done
		return
	}
	select {
	case <-done:
	case <-ctx.Done():
	}
}

// newDeleteTombstonesFor is the tombstone set of a configuration: one when
// the delete API and tombstones are on, else nil.
func newDeleteTombstonesFor(cfg Config) *deleteTombstones {
	if !cfg.DeleteAPIEnabled || !cfg.DeleteTombstones {
		return nil
	}
	return newDeleteTombstones(cfg.Cache, cfg.DeleteTombstoneMaxAge)
}

// deleteTombstoneSyncIntervalOf is the sync interval of a configuration: the
// default when unset, 0 when set below zero (never).
func deleteTombstoneSyncIntervalOf(cfg Config) time.Duration {
	switch {
	case cfg.DeleteTombstoneSyncInterval == 0:
		return DefaultDeleteTombstoneSyncInterval
	case cfg.DeleteTombstoneSyncInterval < 0:
		return 0
	}
	return cfg.DeleteTombstoneSyncInterval
}
