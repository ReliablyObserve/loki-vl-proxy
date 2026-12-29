package proxy

import "time"

// HandlerConfig holds immutable startup configuration derived from Config.
// Fields are set once during New; never written after that.
// These mirror the corresponding fields in Proxy and are extracted here
// to support future decomposition of the Proxy struct.
//
// Note: Config (the public constructor input type) already exists in proxy.go.
// HandlerConfig represents the post-parse, normalised view stored on Proxy.
type HandlerConfig struct {
	tenantLabel                           string
	authEnabled                           bool
	requireTenantHeader                   bool
	allowGlobalTenant                     bool
	strictTenantRouting                   bool
	forwardTenantHeader                   bool
	maxLines                              int
	forwardHeaders                        []string
	forwardCookies                        map[string]bool
	backendHeaders                        map[string]string
	backendCompression                    string
	backendLoopback                       bool
	clientResponseCompression             string
	clientResponseCompressionMinBytes     int
	backendMinVersion                     string
	backendAllowUnsupportedVersion        bool
	backendVersionCheckTimeout            time.Duration
	derivedFields                         []DerivedField
	streamResponse                        bool
	emitStructuredMetadata                bool
	detectedLevelBodyScan                 bool
	patternsEnabled                       bool
	patternsAutodetectFromQueries         bool
	patternsCustom                        []string
	metadataFieldMode                     MetadataFieldMode
	rejectDottedNames                     bool
	labelBrowse                           bool
	streamFieldsMap                       map[string]bool
	declaredLabelFields                   []string
	registerInstrumentation               bool
	enablePprof                           bool
	enableQueryAnalytics                  bool
	adminAuthToken                        string
	rangeMetricRowLimit                   int
	orderedJSONMaxBytes                   int64 // ordered JSON metric byte cap (0=1 GiB)
	orderedJSONMaxSamples                 int64 // proxy-evaluated metric sample cap (0=10,000,000)
	tailAllowedOrigins                    map[string]struct{}
	tailMode                              TailMode
	metricsTrustProxyHeaders              bool
	tenantLimitsAllowPublish              []string
	tenantDefaultLimits                   map[string]any            // snapshot at construction — not hot-reloadable via HandlerConfig
	tenantLimits                          map[string]map[string]any // snapshot at construction — not hot-reloadable via HandlerConfig
	defaultMaxQueryLength                 time.Duration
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
	parseRiskProbeCacheTTL                time.Duration
	parseRiskProbeSettle                  time.Duration
	queryRangeWindowTimeout               time.Duration
	queryRangePartialResponses            bool
	queryRangeBackgroundWarm              bool
	queryRangeBackgroundWarmMaxWindows    int
	recentTailRefreshEnabled              bool
	recentTailRefreshWindow               time.Duration
	recentTailRefreshMaxStaleness         time.Duration
	warmupMaxJitter                       time.Duration
	labelsCacheWarm                       bool
	labelNamesActiveIndex                 bool
	labelValuesIndexedCache               bool
	labelValuesHotLimit                   int
	labelValuesIndexMaxEntries            int
	labelValuesIndexPersistPath           string
	labelValuesIndexPersistInterval       time.Duration
	labelValuesIndexStartupStale          time.Duration
	labelValuesIndexPeerWarmTimeout       time.Duration
	patternsPersistPath                   string
	patternsPersistInterval               time.Duration
	patternsStartupStale                  time.Duration
	patternsPeerWarmTimeout               time.Duration
	peerAuthToken                         string
	cacheTTLLabels                        time.Duration
	cacheTTLLabelValues                   time.Duration
	metadataNegativeCacheTTL              time.Duration
	logSampleN                            uint64
}
