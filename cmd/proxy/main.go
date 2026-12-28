package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"net/http"
	_ "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"gopkg.in/yaml.v3"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/clientauth"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/memlimit"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/observability"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

var (
	version   = "dev"
	revision  = "unknown"
	buildTime = "unknown"
)

type envConfig struct {
	listenAddr        string
	backendURL        string
	rulerBackendURL   string
	alertsBackendURL  string
	procRoot          string
	hostProcRoot      string
	tenantMapJSON     string
	tenantMapFile     string
	tenantLimitsAllow string
	tenantDefaultJSON string
	tenantLimitsJSON  string
	otlpEndpoint      string
	otlpCompression   string
	otlpHeaders       string
	labelStyle        string
	fieldMappingJSON  string
	fieldValueJSON    string
	labelMappingMode  string
	metadataFieldMode string
	translateOTel     *bool
	extraLabelFields  string
	serviceName       string
	serviceNamespace  string
	serviceInstanceID string
	deploymentEnv     string
}

type proxyRuntimeConfig struct {
	backendURL                          string
	rulerBackendURL                     string
	alertsBackendURL                    string
	cache                               *cache.Cache
	compatCache                         *cache.Cache
	indexStore                          *cache.Cache
	indexStoreTenantMaxBytes            int64
	indexStoreUnavailable               bool
	logLevel                            string
	maxConcurrent                       int
	ratePerSecond                       float64
	rateBurst                           int
	tenantMapJSON                       string
	tenantMapFile                       string
	tenantMapReloadInterval             time.Duration
	tenantLabel                         string
	forwardTenantHeader                 bool
	tenantLimitsAllowPublish            string
	tenantDefaultLimitsJSON             string
	tenantLimitsJSON                    string
	maxLines                            int
	rangeMetricRowLimit                 int
	orderedJSONMetricMaxBytes           int64
	orderedJSONMetricMaxSamples         int64
	labelFilterRefillMaxPages           int
	backendTimeout                      time.Duration
	cbFailThreshold                     int
	cbOpenDuration                      time.Duration
	cbWindowDuration                    time.Duration
	backendMinVersion                   string
	backendAllowUnsupportedVersion      bool
	backendVersionCheckTimeout          time.Duration
	backendVersionStrict                bool
	backendVersionURL                   string
	backendVersionBasicAuth             string
	backendVersion                      string
	backendVersionReprobeInterval       time.Duration
	backendFeatureProbes                bool
	backendBasicAuth                    string
	backendCompression                  string
	clientResponseCompression           string
	clientResponseCompressionMinBytes   int
	backendTLSSkip                      bool
	forwardHeaders                      string
	forwardAuthorization                bool
	forwardCookies                      string
	derivedFieldsJSON                   string
	streamResponse                      bool
	emitStructuredMetadata              bool
	backendDefaultMsgValue              string
	jsonLineFieldsAsLineKeys            bool
	detectedLevelBodyScan               bool
	serviceNameStreamLabelOnly          bool
	structuredMetadataSeries            bool
	streamedAnswerWriteTimeout          time.Duration
	smSeriesReadRows                    int
	serviceNameStreamRoute              bool
	serviceNameRouteMinWindow           time.Duration
	serviceNameRouteViolationTTL        time.Duration
	translateShadowSample               float64
	queryPlanLowering                   bool
	queryStatsMode                      string
	queryStatsExactMetricBytes          bool
	queryStatsExactLogLines             bool
	patternsEnabled                     bool
	deleteAPIEnabled                    bool
	deleteAPIAuthToken                  string
	deleteTombstones                    bool
	deleteTombstoneSyncInterval         time.Duration
	deleteTombstoneMaxAge               time.Duration
	patternsAutodetectFromQueries       bool
	patternsCounts                      bool
	patternsExactMaxLines               int
	patternsStateMaxBytes               int64
	patternsStateStreamIdle             time.Duration
	patternsStateMaxBuildLines          int
	patternsOwnerForwardTimeout         time.Duration
	patternsOwnerForwardMargin          time.Duration
	fleetFlight                         bool
	fleetFlightOwnerTimeout             time.Duration
	fleetFlightMaxJoiners               int
	fleetFlightSourceCheck              bool
	fleetFlightPeerRate                 int
	patternsFullRange                   bool
	patternsTrainHorizon                time.Duration
	patternsLokiRetainFor               time.Duration
	patternsLokiMaxChunkAge             time.Duration
	patternsSelectorScope               bool
	exactParserSeriesIdentity           bool
	alignQueriesWithStep                bool
	rangeMetricStepMode                 string
	rangeMetricMinStep                  time.Duration
	rangeMetricMaxStep                  time.Duration
	rangeMetricStepBudgetBytes          int64
	rangeMetricMaxPointsPerSeries       int
	patternsCustomRaw                   string
	patternsCustomFile                  string
	queryRangeWindowing                 bool
	queryRangeSplitInterval             time.Duration
	queryRangeMaxParallel               int
	queryRangeAdaptiveParallel          bool
	queryRangeParallelMin               int
	queryRangeParallelMax               int
	queryRangeLatencyTarget             time.Duration
	queryRangeLatencyBackoff            time.Duration
	queryRangeAdaptiveCooldown          time.Duration
	queryRangeErrorBackoffThreshold     float64
	queryRangeFreshness                 time.Duration
	queryRangeRecentCacheTTL            time.Duration
	queryRangeHistoryTTL                time.Duration
	queryRangePrefilterIndexStats       bool
	queryRangePrefilterMinWindows       int
	queryRangeSpanMax                   time.Duration
	queryRangeStreamAwareBatching       bool
	queryRangeExpensiveHitThreshold     int64
	queryRangeExpensiveMaxParallel      int
	queryRangeAlignWindows              bool
	queryRangeExtentCache               bool
	queryRangeExtentCacheTTL            time.Duration
	parseRiskProbeCacheTTL              time.Duration
	parseRiskProbeSettle                time.Duration
	queryRangeWindowTimeout             time.Duration
	queryRangePartialResponses          bool
	queryRangeBackgroundWarm            bool
	queryRangeBackgroundWarmMaxWindows  int
	recentTailRefreshEnabled            bool
	recentTailRefreshWindow             time.Duration
	recentTailRefreshMaxStaleness       time.Duration
	authEnabled                         bool
	requireTenantHeader                 bool
	allowGlobalTenant                   bool
	strictTenantRouting                 bool
	registerInstrumentation             *bool
	enablePprof                         bool
	enableQueryAnalytics                bool
	basicQueryAnalytics                 bool
	tracing                             proxy.TraceConfig
	adminAuthToken                      string
	tailAllowedOrigins                  string
	tailMode                            string
	tailBackendRetryWindow              time.Duration
	tailSettleDelay                     time.Duration
	statsMemoryMaxParts                 int
	backendRetryAttempts                int
	backendRetryMaxWait                 time.Duration
	backendRetryBudgetRatio             float64
	metricsMaxTenants                   int
	metricsMaxClients                   int
	metricsTrustProxyHeaders            bool
	metricsExportSensitiveLabels        bool
	metricsMaxConcurrency               int
	metricsDurationBuckets              string
	logRequestSampleRate                int
	logBuffered                         bool
	logStatsInterval                    time.Duration
	logRateThreshold                    int
	labelCacheTTL                       time.Duration
	answerCacheTTLs                     map[string]time.Duration
	answerCacheSettledTTLs              map[string]time.Duration
	answerCacheSettledDeleteQuiet       time.Duration
	labelsCacheWarm                     bool
	logqlDottedNames                    string
	labelBrowseExtensions               string
	errorResponseMessageField           bool
	warmupMaxJitter                     time.Duration
	cacheShutdownFlushTimeout           time.Duration
	cacheStartupWarmBytes               int64
	cacheStartupWarmTimeout             time.Duration
	cacheHandoverScope                  func() string
	cacheStartupPeerRestore             bool
	cacheStartupPeerRestoreConcurrency  int
	peerBulkServeMaxStreams             int
	peerBulkServeMaxBytesPerSecond      int64
	peerBulkServeMaxPause               time.Duration
	cacheStartupPeerRestoreMaxBytesPS   int64
	labelStyle                          string
	metadataFieldMode                   string
	translateOTel                       *bool
	fieldMappingJSON                    string
	fieldValueTranslation               string
	fieldMappingLabelMode               string
	streamFieldsCSV                     string
	extraLabelFieldsCSV                 string
	logOrderIndexField                  string
	logOrderSourceField                 string
	logOrderArchive                     string
	logOrderArchiveSHA256               string
	logOrderJSONField                   string
	logOrderMetricSince                 string
	logOrderMetadata                    bool
	logOrderHistory                     bool
	logOrderHistoryMaxPages             int
	labelValuesIndexedCache             bool
	labelValuesHotLimit                 int
	labelValuesIndexMaxEntries          int
	labelValuesIndexPersistPath         string
	labelValuesIndexPersistInterval     time.Duration
	labelValuesIndexStartupStale        time.Duration
	labelValuesIndexPeerWarmTimeout     time.Duration
	patternsPersistPath                 string
	patternsPersistInterval             time.Duration
	patternsStartupStale                time.Duration
	patternsPeerWarmTimeout             time.Duration
	peerSelf                            string
	peerSelfAZ                          string
	peerDiscovery                       string
	peerDNS                             string
	peerSRV                             string
	peerHTTPURL                         string
	peerStatic                          string
	peerTimeout                         time.Duration
	peerReadHedgeMaxDelay               time.Duration
	peerAuthToken                       string
	cacheKeySecret                      string
	peerWriteThrough                    bool
	peerWriteThroughMinTTL              time.Duration
	peerReplicationFactor               int
	peerPushBufferMaxEntries            int
	peerPushBufferMaxBytes              int64
	peerHotReadAheadEnabled             bool
	peerHotReadAheadInterval            time.Duration
	peerHotReadAheadJitter              time.Duration
	peerHotReadAheadTopN                int
	peerHotReadAheadMaxKeysPerInterval  int
	peerHotReadAheadMaxBytesPerInterval int64
	peerHotReadAheadMaxConcurrency      int
	peerHotReadAheadMinTTL              time.Duration
	peerHotReadAheadMaxObjectBytes      int
	peerHotReadAheadTenantFairShare     int
	peerHotReadAheadErrorBackoff        time.Duration
	coalescerDisabled                   bool
	errorCacheEnabled                   bool
	errorCacheTransientTTL              time.Duration
	errorCacheDataTTL                   time.Duration
	errorCacheMaxEntries                int
	errorCacheMaxBytes                  int
	errorCacheVLRefusalTTL              time.Duration
	errorCachePeerSync                  bool
	vlRefusalPrediction                 bool
	coldBackendURL                      string
	coldBackendBoundary                 time.Duration
	coldBackendOverlap                  time.Duration
	coldBackendEnabled                  bool
	coldBackendManifestRefresh          time.Duration
	coldBackendTimeout                  time.Duration
	defaultMaxQueryLength               time.Duration
	maxStatsQuerySeries                 int
	drilldownSeriesLimitMode            string
	drilldownSeriesLimitSplit           time.Duration
	drilldownSeriesLimitInstantSplit    time.Duration
	statsQueryRangeConcurrency          int
	backendStatsSplitMaxParts           int
	backendMaxConcurrentHeavyQueries    int
	backendMaxBufferedResponseBytes     int
	queryRangeStepsOversizeBytes        int
	backendMaxDecodedResponseBytes      int
	binaryMetricMaxOperandBytes         int
	binaryMetricMaxArrays               int
	binaryMetricMaxEvaluations          int
	binaryMetricMaxDepth                int
	maxDeleteTasksPerTenant             int
	binaryMetricMaxOperandSamples       int
	binaryMetricMaxOutputSamples        int
	metricEvalMaxPoints                 int
	templateFunctionMaxBytes            int
	templateRegexpMaxWork               int
	jsonErrorCheckMaxProbes             int
	jsonErrorCheckMaxProbeDepth         int
	jsonErrorCheckMaxHits               int
	jsonErrorCheckMaxLookups            int
	jsonErrorCheckLookupRows            int
	jsonErrorCheckCensusRows            int
	jsonErrorCheckMemoMaxEntries        int
	jsonErrorCheckMemoMaxBytes          int
	jsonErrorCheckMemoMaxTextBytes      int
	multiTenantMaxFanout                int
	multiTenantMaxMergedResponseBytes   int
	maxEntriesLimitPerQuery             int
	maxEntriesLimitPerQueryCap          bool
	numericGuardMaxQueryBytes           int
	numericProbeSlices                  int
	numericProbeMinSlice                time.Duration
	numericProbeMaxSlice                time.Duration
	numericProbeMinWindow               time.Duration
	numericProbeCleanTTL                time.Duration
	numericProbeMemoEntries             int
	detectedFieldsMaxScanLines          int
	patternsMaxBackendRows              int
	patternsSecondPassMaxRows           int
	patternsSecondPassMaxWindows        int
	patternsMaxCountsRows               int
	detectedLabelsMaxStreams            int
	drilldownMaxStatsBuckets            int
	maxZeroFillBuckets                  int
	maxQueryLengthBytes                 int
	maxQueryASTNodes                    int
	maxQueryNestingDepth                int
	maxQueryPlanTime                    time.Duration
	ownLimitStatus                      int
	inventoryCountBudget                time.Duration
	inventoryCountSlowFor               time.Duration
	labelValuesMaxResponseBytes         int
	seriesMaxResponseBytes              int
	backendHeavyQueryQueueWait          time.Duration
	backendHeavyQueryMinRange           time.Duration
	backendMaxConcurrentMetadataScans   int
	backendMinConcurrentMetadataScans   int
	backendMetadataScanMemoryHeadroom   float64
	backendMetadataScanLatencyTolerance float64
	metadataInventoryParallelism        int
	metadataInventoryPrefetch           bool
	metadataInventoryMaxConcurrentReads int
	metadataInventoryWarmHorizon        time.Duration
	metadataInventoryWarmTenants        int
	metadataInventoryWarmLabelValues    int
	metadataInventoryWarmHighCard       int
	drilldownBurstWindowMs              int
	drilldownBurstMaxFields             int
	drilldownFieldBatchWindowMs         int
	drilldownFieldBatchMaxFields        int
	statsQueryRangeInterQueryDelayMs    int
	debugLogRawQueries                  bool
	debugVLCallsHeader                  bool
	slowQueryThreshold                  time.Duration
	slowUpstreamThreshold               time.Duration
	slowQueryLogRawQueries              bool
	logCompact                          bool
	logFieldSchema                      string
	logBodyFormat                       string
	slowQueryLogLevel                   string
	logUserHeader                       string
	logUserHeaderTrustedCIDRs           string
	metadataDefaultLookback             time.Duration
	metadataCacheFreshness              time.Duration
	maxStatsCacheFreshness              time.Duration
	metadataMaxStaleness                time.Duration
	metadataEdgeRefreshBudget           time.Duration
	drilldownMaxStaleness               time.Duration
	drilldownAnswerBudget               time.Duration
	drilldownMaxBackgroundRefreshes     int
	drilldownChartMaxBytes              int
	drilldownScanTimeout                time.Duration
	peerInsecureIPAllowlist             bool
	authUsersFile                       string
	authCacheTTL                        time.Duration
	authMaxConcurrentVerifications      int
}

type otlpRuntimeConfig struct {
	endpoint              string
	interval              time.Duration
	headers               string
	compression           string
	timeout               time.Duration
	tlsSkipVerify         bool
	serviceName           string
	serviceNamespace      string
	serviceVersion        string
	serviceInstanceID     string
	deploymentEnvironment string
}

type serverRuntimeOptions struct {
	listenAddr           string
	handler              http.Handler
	readTimeout          time.Duration
	readHeaderTimeout    time.Duration
	writeTimeout         time.Duration
	idleTimeout          time.Duration
	maxHeaderBytes       int
	tlsClientCAFile      string
	tlsRequireClientCert bool
	connContext          func(context.Context, net.Conn) context.Context
	connRotation         httpConnRotationConfig
}

type httpServer interface {
	ListenAndServe() error
	ListenAndServeTLS(certFile, keyFile string) error
	Shutdown(ctx context.Context) error
}

type otlpMetricsPusher interface {
	Start()
	Stop()
}

type otlpPusherFactory func(metrics.OTLPConfig, *metrics.Metrics) otlpMetricsPusher

type serverLoopOptions struct {
	listenAddr  string
	backendURL  string
	tlsCertFile string
	tlsKeyFile  string
}

type loggerConfig struct {
	level                 string
	serviceName           string
	serviceNamespace      string
	serviceVersion        string
	serviceInstanceID     string
	deploymentEnvironment string
	buffered              bool
}

type loggerResult struct {
	logger       *slog.Logger
	asyncHandler *observability.AsyncHandler
}

type reloadableProxy interface {
	ReloadTenantMap(map[string]proxy.TenantMapping)
	ReloadFieldMappings([]proxy.FieldMapping)
}

type signalNotifier func(chan<- os.Signal, ...os.Signal)
type runtimeBuilder func(runtimeOptions, *slog.Logger, signalNotifier, otlpPusherFactory) (*runtimeState, error)
type serverRunner func(httpServer, serverLoopOptions, *slog.Logger, func(string, ...any))
type shutdownHandlerFunc func(<-chan os.Signal, httpServer, time.Duration, *slog.Logger)
type exitFunc func(int)

type runtimeOptions struct {
	cacheTTL                    time.Duration
	cacheMax                    int
	cacheMaxBytes               int
	cacheDisabled               bool
	cacheRetention              cache.RetentionPolicy
	cacheSizingSignals          bool
	compatCacheEnabled          bool
	compatCacheMaxPercent       int
	diskCfg                     cache.DiskCacheConfig
	indexStoreMaxDiskBytes      int64
	indexStoreMemoryBytes       int
	indexStoreTenantMaxBytes    int64
	proxyCfg                    proxyRuntimeConfig
	otlpCfg                     otlpRuntimeConfig
	maxBodyBytes                int64
	responseCompression         string
	responseCompressionMinBytes int
	serverOpts                  serverRuntimeOptions
	// adminListenAddr, when non-empty AND distinct from serverOpts.listenAddr,
	// requests a dedicated admin/debug listener (see resolveAdminTarget).
	adminListenAddr string
	// metricsListenAddr, when non-empty, requests a dedicated /metrics
	// listener so the main proxy port carries no observability surface.
	// The combination metricsListenAddr != "" AND registerInstrumentation
	// == false is rejected at startup by validateMetricsListen — a metrics
	// listener with instrumentation disabled would bind a dead port that
	// only serves 404s. buildRuntime mirrors that contract: it only spawns
	// the aux listener when BOTH flags agree.
	metricsListenAddr       string
	registerInstrumentation bool
}

type runtimeState struct {
	proxy        *proxy.Proxy
	server       httpServer
	cacheCleanup func()
	stopOTLP     func()
	reloadCh     chan os.Signal
	shutdownCh   chan os.Signal
	// auxServers are auxiliary HTTP servers (loopback admin, dedicated
	// metrics) started alongside the main server. They share the shutdown
	// channel: handleShutdown stops them as part of the main shutdown flow.
	auxServers []auxListener
}

// auxListener wraps a secondary http.Server with its bound address and a
// human-readable role string for startup/shutdown logs.
type auxListener struct {
	role string // "admin" | "metrics"
	addr string
	srv  *http.Server
}

const (
	defaultCacheMaxBytes               = 256 * 1024 * 1024
	defaultCompatCachePercent          = 10
	maxCompatCachePercent              = 50
	defaultResponseCompressionMinBytes = 1024
)

func main() {
	runMain(
		os.Args[1:],
		os.Getenv,
		os.Stdout,
		os.Stderr,
		signal.Notify,
		os.Exit,
		func(cfg metrics.OTLPConfig, m *metrics.Metrics) otlpMetricsPusher {
			return metrics.NewOTLPPusher(cfg, m)
		},
		buildRuntime,
		runServerLoop,
		handleShutdown,
	)
}

func runMain(
	args []string,
	getenv func(string) string,
	stdout io.Writer,
	stderr io.Writer,
	notify signalNotifier,
	exit exitFunc,
	newPusher otlpPusherFactory,
	buildRuntimeFn runtimeBuilder,
	runServerLoopFn serverRunner,
	handleShutdownFn shutdownHandlerFunc,
) {
	if err := run(args, getenv, stdout, notify, newPusher, buildRuntimeFn, runServerLoopFn, handleShutdownFn); err != nil {
		fmt.Fprintln(stderr, err)
		exit(1)
	}
}

func run(
	args []string,
	getenv func(string) string,
	logWriter io.Writer,
	notify signalNotifier,
	newPusher otlpPusherFactory,
	buildRuntimeFn runtimeBuilder,
	runServerLoopFn serverRunner,
	handleShutdownFn shutdownHandlerFunc,
) error {
	fs := flag.NewFlagSet("loki-vl-proxy", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	// Server flags
	listenAddr := fs.String("listen", ":3100", "Address to listen on (Loki-compatible frontend)")
	adminListen := fs.String("admin-listen", "127.0.0.1:3101", "Address for admin/debug endpoints (/admin/*, /debug/*) when --server.admin-auth-token is empty. Loopback by default so the binary boots safely with no flags. Ignored when --server.admin-auth-token is set — admin endpoints then ride the main --listen address.")
	metricsListen := fs.String("metrics-listen", "", "Optional dedicated address for the /metrics endpoint. When empty AND --server.register-instrumentation=true, /metrics is served on --listen (back-compat). When non-empty AND --server.register-instrumentation=true, /metrics is served on this dedicated listener.")
	backendURL := fs.String("backend", "http://localhost:9428", "VictoriaLogs backend URL; a path is kept as a prefix of every request (for example https://o11y.example.com/logs behind a reverse proxy)")
	rulerBackendURL := fs.String("ruler-backend", "", "Optional alert/ruler backend URL for /rules passthrough (for example vmalert); a path is kept as a prefix")
	alertsBackendURL := fs.String("alerts-backend", "", "Optional alert backend URL for /alerts passthrough (defaults to -ruler-backend when unset); a path is kept as a prefix")
	logLevel := fs.String("log-level", "info", "Log level: debug, info, warn, error")
	logRequestSampleRate := fs.Int("log-request-sample-rate", 0, "Sample rate for per-request access logs on successful (2xx) responses. 0 or 1 logs every request. N>1 logs 1 in every N requests. 4xx/5xx are always logged.")
	logBuffered := fs.Bool("log-buffered", true, "Write logs in the background to avoid slowing down requests under high load")
	logStatsInterval := fs.Duration("log-stats-interval", 10*time.Second, "How often to print a request statistics summary (total, errors, latency, cache rate)")
	logRateThreshold := fs.Int("log-rate-threshold", 10, "When traffic exceeds this rate (req/s), replace per-request logs with periodic summaries. Errors are always logged.")
	debugLogRawQueries := fs.Bool("debug-log-raw-queries", false, "When true, debug logs include raw LogQL/LogsQL and backend params verbatim. Default false (redacted to sha256+len).")
	debugVLCallsHeader := fs.Bool("debug-vl-calls-header", false, "When true, every Loki read response carries X-Loki-VL-Backend-Calls, the VictoriaLogs calls the request started before its response headers were written (a lower bound for a streamed answer; background work is not counted), and X-Loki-VL-Cache-Result, the response cache result (hit, miss, shared when an identical request in flight answered it, or bypass when none was consulted), so a cache reuse check can attribute VictoriaLogs calls to one request. Default false: Loki sends neither header, and the count describes backend work.")
	slowQueryThreshold := fs.Duration("slow-query-threshold", proxy.DefaultSlowQueryThreshold, "A client request taking at least this long is slow: counted in loki_vl_proxy_slow_requests_total{system=\"loki\"} and logged at WARN (slow_request, whatever the request-log sampling) with its LogQL and its steps: every VictoriaLogs call with its LogsQL, window, status, bytes and time, every proxy-side operation and route decision, every rewrite of the LogQL, each with its offset from the request's start. Live tail is exempt. 0 turns it off")
	slowUpstreamThreshold := fs.Duration("slow-upstream-threshold", proxy.DefaultSlowUpstreamThreshold, "One VictoriaLogs call taking at least this long to the end of its body is slow: counted in loki_vl_proxy_slow_requests_total{system=\"vl\"} and logged at WARN (slow_upstream_request) with its LogsQL, window, bytes and the client route it served. 0 turns it off")
	slowQueryLogLevel := fs.String("slow-query-log-level", "warn", "Level the slow_request and slow_upstream_request lines are logged at: warn, info or debug (logged only when the logger level lets them through), or off: no slow lines and no per-request trace; loki_vl_proxy_slow_requests_total still counts slow requests")
	logUserHeader := fs.String("log-user-header", "", "Header naming the end user who ran a query (X-Grafana-User with Grafana's [dataproxy] send_user_header=true), logged as enduser.id on the request, upstream_request, slow_request and slow_upstream_request lines and shown in /debug/queries. Logs and the admin view only: never a metric label, never sent to VictoriaLogs, never part of a cache key. The header is client-sent and spoofable: restrict it with -log-user-header-trusted-cidrs. A header that carries credentials (Authorization, Cookie, or a name with token, secret, password, key, session or credential) is refused at startup. Empty: the user is the tenant (or the -metrics.trust-proxy-headers identity)")
	logUserHeaderTrustedCIDRs := fs.String("log-user-header-trusted-cidrs", "", "Comma-separated CIDRs or addresses of the TCP peers (Grafana, or the load balancer in front of the proxy) allowed to name the user through -log-user-header; a request from any other peer is logged under its tenant. Matches the connection's address, never X-Forwarded-For. Empty trusts every peer")
	logCompact := fs.Bool("log-compact", false, "Write fewer log lines for the same facts (default false: every line as before). true: a slow request that succeeds writes one slow_request line holding every field of its request line, not a request line too; a background VictoriaLogs call that ends by cancel or timeout is logged at WARN (not ERROR) on its one upstream_request line, with the slow fields, and no slow_upstream_request line; the upstream_request line of a call VictoriaLogs answered below 400 is logged at DEBUG. Failed requests and failed calls keep their lines and levels.")
	logFieldSchema := fs.String("log-field-schema", "legacy", "Keys of a log line. legacy (default): the keys of earlier releases, byte for byte. both: those keys and, beside them, the standard keys (event.name, error.type and exception.message on a failure, trace_id and span_id from an incoming W3C traceparent), a per-request id (loki_vl_proxy.request_id) and loki_vl_proxy.* companions of the operational keys, with durations in milliseconds. otel (experimental): as both, and an old key that has a companion with the same information is left out.")
	logBodyFormat := fs.String("log-body-format", "event", "What the body of a client request, upstream call and error line says. event (default): the event name, as in earlier releases. logfmt: the event name followed by the operational keys as logfmt key=value pairs (http.route, http.response.status_code, error.type, durations in ms, loki_vl_proxy.request_id, ...), for consumers that parse logfmt at query time. The pairs carry no query text, client address, user agent, user, tenant or credential, and the body is at most 1 KiB. The JSON keys of the line do not change in any mode.")
	slowQueryLogRawQueries := fs.Bool("slow-query-log-raw-queries", true, "Slow lines carry the LogQL and LogsQL text (capped at 8 KB each); false carries their sha256 and length instead, as debug logs do without -debug-log-raw-queries")
	metadataCacheFreshness := fs.Duration("max-metadata-cache-freshness", 24*time.Hour, "Loki max_metadata_cache_freshness, applied to all tenants: a /labels, /label/{name}/values or /series request that ends within this window of now does not reuse a cached answer older than -recent-tail-refresh-max-staleness, so streams written in the window appear like in Loki. Sealed inventory buckets come from the cache; the newest minute, buckets due for revalidation and a row count over each run of counted buckets (every empty bucket, and hour and day buckets that ended an hour ago; stream and field filters only; cheap for * and stream filters, but with a field filter it reads the filtered column of every row in the run's range; reused for -recent-tail-refresh-max-staleness) are read live, and a bucket whose rows changed is rescanned, so rows backfilled into a cached bucket appear on the next request. A non-empty 5m or 1m bucket (no row count) and a bucket with rows from the last hour follow the normal schedule. 0 keeps the previous caching for every range.")
	maxStatsCacheFreshness := fs.Duration("max-stats-cache-freshness", proxy.DefaultMaxStatsCacheFreshness, "Loki max_stats_cache_freshness, applied to all tenants. An instant /index/volume over at least 10 minutes is summed from UTC-aligned day, hour, 5-minute and minute segments kept in the read cache (memory, disk and peers), so a window moved by seconds reads only its edges from VictoriaLogs; segments that end within this window of now are read from VictoriaLogs on every request, like Loki, which does not cache a volume ending within it. 0 caches every segment but the newest minute. -metadata-inventory-parallelism=0 turns the segments off.")
	metadataMaxStaleness := fs.Duration("metadata-max-staleness", 10*time.Second, "Longest a near-now /labels or /label/{name}/values answer may lag VictoriaLogs while its edge refresh runs in the background, measured from the start of the VictoriaLogs read behind it. A request ending within -max-metadata-cache-freshness of now whose cached answer is older than -recent-tail-refresh-max-staleness waits -metadata-edge-refresh-budget for the refresh, then gets the last answer if this replica read it within this bound (marked X-Proxy-Stale-Response); past it, the request waits for VictoriaLogs. The same bound lets /labels answer a window from the label inventory's buckets in memory, with no VictoriaLogs call, when every bucket it uses was read or confirmed within it (pieces at the window's ends come from the bucket of the same UTC day that holds them, Loki's granularity), and reads the buckets such answers need in the background. Loki reads its index and never lags; 0 keeps that exactness at the cost of waiting for VictoriaLogs under load.")
	metadataEdgeRefreshBudget := fs.Duration("metadata-edge-refresh-budget", 100*time.Millisecond, "How long a near-now /labels or /label/{name}/values request waits for its edge refresh from VictoriaLogs before it is answered from the last answer within -metadata-max-staleness. An idle VictoriaLogs answers the edge in 5-40 ms (exact answers); under heavy load it took 0.35-2.6 s (bounded-stale answers). 0 answers from the last answer at once whenever one is within the bound.")
	drilldownMaxStaleness := fs.Duration("drilldown-max-staleness", 5*time.Minute, "Longest a Logs Drilldown request's answer may lag VictoriaLogs when it is answered from the last answer of its moved window (labels, label values, detected labels, detected fields, instant volume, index stats), measured from the start of the VictoriaLogs read behind it. Drilldown asks for windows relative to now, so each visit and refresh misses the response cache: such a request reads VictoriaLogs detached and waits -drilldown-answer-budget for it; in time it gets the exact answer, otherwise the last answer of the same tenant, auth scope, query, parameters and window length whose window ends at most this much earlier (marked X-Proxy-Stale-Response), while the read completes in the background for the next request. A list request (labels, label values, detected labels and fields) of a window length with no such answer gets the last answer of a shorter range of the same view inside its window instead, with Loki's warnings field (it lists part of the window), when this replica's recent reads of the endpoint take at least half the budget or it has not read it yet. A Drilldown chart (metric query_range) instead gets the exact answer of its window cut at the newest step its previous exact answer left settled (that read's start or end, whichever is earlier, minus -query-range-freshness), without calling VictoriaLogs, followed by the previous answer's own points up to its end (-drilldown-chart-max-bytes), and Loki's warning \"still loading, refresh to see more\". Without such an answer the request waits for VictoriaLogs. An empty answer is never served stale, nor one read before a delete request of the tenant. Per tenant as drilldown_max_staleness in -tenant-limits and -tenant-default-limits. Other clients are unaffected. 0 disables it: every answer is exact (as Loki's).")
	drilldownAnswerBudget := fs.Duration("drilldown-answer-budget", time.Second, "How long a Logs Drilldown request with a last answer within -drilldown-max-staleness waits for its read from VictoriaLogs before it gets that answer. A read that finishes in time is the answer. 0 serves the last answer at once whenever one is within the bound. /detected_labels does not wait: its whole-window answer is never shared by a moved window, so it gets that answer at once and the read runs behind.")
	drilldownMaxBackgroundRefreshes := fs.Int("drilldown-max-background-refreshes", 16, "Most detached VictoriaLogs reads Logs Drilldown requests answered from their last answer leave running on one replica (one per response cache key; one tenant may hold half of them, rounded up). A Drilldown chart that finds no room is answered at once from the caches (its cut window plus its previous answer's points, marked stale) and its read waits in a queue for the next free slot (one entry per view, newest first, at most this many entries, dropped once older than the tenant's -drilldown-max-staleness, emptied at shutdown); any other request that finds no room waits for VictoriaLogs as without -drilldown-max-staleness. 0 means no bound.")
	drilldownChartMaxBytes := fs.Int("drilldown-chart-max-bytes", 256*1024, "Largest answer of a Logs Drilldown chart (metric query_range) kept as the chart's previous answer for -drilldown-max-staleness, in bytes of uncompressed JSON. A chart answered after -drilldown-answer-budget gets the exact answer of its window cut at the newest settled step plus this answer's points from the cut to its end, marked stale with the warning \"still loading, refresh to see more\". A larger answer keeps only its read start and window: such a chart is answered up to the cut alone. 0 keeps no answer body.")
	metadataDefaultLookback := fs.Duration("metadata-default-lookback", 12*time.Hour, "Default time window for /labels, /label/{name}/values, and /series when the client omits start/end. 0 disables (unbounded scan).")
	drilldownScanTimeout := fs.Duration("drilldown-scan-timeout", 5*time.Second, "Per-request timeout for the detected_fields / detected_field_values log scan path. Caps the time a single Drilldown panel can spend scanning logs with a parser filter. When it runs out, detected_fields answers the earlier complete answer of the window or the Drilldown last answer of the view, served stale, else what the scan found with Loki's warnings field, kept by no cache. 0 disables the cap (use VL's natural response time).")

	// Cache flags
	cacheTTL := fs.Duration("cache-ttl", 60*time.Second, "Cache TTL for label/metadata queries")
	labelsCacheTTL := fs.Duration("labels-cache-ttl", 0, "Cache TTL for /labels and /label/{name}/values responses (default 5m). Keep-warm interval is derived automatically. 0 uses the default.")
	fs.Duration("cache-answer-ttl-query-range", 0, "Shortens the cache TTL of /query_range answers in the Loki answer cache (their multi-tenant merge keeps the shorter of this and its 10s; the window and extent caches keep their own TTLs). Built-in 5m, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-query-range. Env CACHE_ANSWER_TTL_QUERY_RANGE")
	fs.Duration("cache-answer-ttl-query", 0, "Shortens the cache TTL of instant /query answers in the Loki answer cache (their multi-tenant merge keeps the shorter of this and its 10s). Built-in 5m, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-query. Env CACHE_ANSWER_TTL_QUERY")
	fs.Duration("cache-answer-ttl-labels", 0, "Shortens the cache TTL of /labels answers in the Loki answer cache and their multi-tenant merge (the label handler cache keeps -labels-cache-ttl). Built-in 5m, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-labels. Env CACHE_ANSWER_TTL_LABELS")
	fs.Duration("cache-answer-ttl-label-values", 0, "Shortens the cache TTL of /label/{name}/values answers in the Loki answer cache and their multi-tenant merge (the label handler cache keeps -labels-cache-ttl). Built-in 5m, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-label-values. Env CACHE_ANSWER_TTL_LABEL_VALUES")
	fs.Duration("cache-answer-ttl-series", 0, "Shortens the cache TTL of /series answers in the Loki answer cache and their multi-tenant merge. Built-in 30s, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-series. Env CACHE_ANSWER_TTL_SERIES")
	fs.Duration("cache-answer-ttl-detected-fields", 0, "Shortens the cache TTL of /detected_fields answers in the Loki answer cache, the read cache (still scaled with the request window, from this base) and the field detection cache. Built-in 90s, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-detected-fields. Env CACHE_ANSWER_TTL_DETECTED_FIELDS")
	fs.Duration("cache-answer-ttl-detected-field-values", 0, "Shortens the cache TTL of /detected_field/{name}/values answers in the Loki answer cache and the read cache (still scaled with the request window, from this base). Built-in 90s, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-detected-field-values. Env CACHE_ANSWER_TTL_DETECTED_FIELD_VALUES")
	fs.Duration("cache-answer-ttl-detected-labels", 0, "Shortens the cache TTL of /detected_labels answers in the Loki answer cache, the read cache (still scaled with the request window, from this base) and the label detection cache (30s, or this when shorter). Built-in 90s, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-detected-labels. Env CACHE_ANSWER_TTL_DETECTED_LABELS")
	fs.Duration("cache-answer-ttl-index-stats", 0, "Shortens the cache TTL of /index/stats answers in the Loki answer cache and the read cache. Built-in 10s, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-index-stats. Env CACHE_ANSWER_TTL_INDEX_STATS")
	fs.Duration("cache-answer-ttl-volume", 0, "Shortens the cache TTL of /index/volume answers in the Loki answer cache and the read cache. Built-in 10s, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-volume. Env CACHE_ANSWER_TTL_VOLUME")
	fs.Duration("cache-answer-ttl-volume-range", 0, "Shortens the cache TTL of /index/volume_range answers in the Loki answer cache and the read cache. Built-in 10s, also the longest value accepted: a longer one is refused at start, so answers never become staler. 0 keeps the built-in TTL. A shortened TTL is part of the cache keys in memory, on disk and on peers, so replicas with different settings never serve each other's entries. A longer TTL for answers of settled windows: -cache-answer-settled-ttl-volume-range. Env CACHE_ANSWER_TTL_VOLUME_RANGE")
	fs.Duration("cache-answer-settled-ttl-query-range", 0, "Cache TTL of settled /query_range answers in the Loki answer cache (the window and extent caches keep their own TTLs). A request is settled when its window ended more than -query-range-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-query-range) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_QUERY_RANGE")
	fs.Duration("cache-answer-settled-ttl-query", 0, "Cache TTL of settled instant /query answers in the Loki answer cache (an instant query is settled by its time parameter). A request is settled when its window ended more than -query-range-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-query) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_QUERY")
	fs.Duration("cache-answer-settled-ttl-labels", 0, "Cache TTL of settled /labels answers in the Loki answer cache (the label handler cache keeps -labels-cache-ttl). A request is settled when its window ended more than -max-metadata-cache-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-labels) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_LABELS")
	fs.Duration("cache-answer-settled-ttl-label-values", 0, "Cache TTL of settled /label/{name}/values answers in the Loki answer cache (the label handler cache keeps -labels-cache-ttl). A request is settled when its window ended more than -max-metadata-cache-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-label-values) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_LABEL_VALUES")
	fs.Duration("cache-answer-settled-ttl-series", 0, "Cache TTL of settled /series answers in the Loki answer cache. A request is settled when its window ended more than -max-metadata-cache-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-series) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_SERIES")
	fs.Duration("cache-answer-settled-ttl-detected-fields", 0, "Cache TTL of settled /detected_fields answers in the Loki answer cache and the read cache (the longer of this and the window-scaled TTL). A request is settled when its window ended more than -query-range-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-detected-fields) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_DETECTED_FIELDS")
	fs.Duration("cache-answer-settled-ttl-detected-field-values", 0, "Cache TTL of settled /detected_field/{name}/values answers in the Loki answer cache and the read cache (the longer of this and the window-scaled TTL). A request is settled when its window ended more than -query-range-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-detected-field-values) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_DETECTED_FIELD_VALUES")
	fs.Duration("cache-answer-settled-ttl-detected-labels", 0, "Cache TTL of settled /detected_labels answers in the Loki answer cache and the read cache (the longer of this and the window-scaled TTL). A request is settled when its window ended more than -query-range-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-detected-labels) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_DETECTED_LABELS")
	fs.Duration("cache-answer-settled-ttl-index-stats", 0, "Cache TTL of settled /index/stats answers in the Loki answer cache and the read cache. A request is settled when its window ended more than -max-stats-cache-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-index-stats) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_INDEX_STATS")
	fs.Duration("cache-answer-settled-ttl-volume", 0, "Cache TTL of settled /index/volume answers in the Loki answer cache and the read cache. A request is settled when its window ended more than -max-stats-cache-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-volume) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_VOLUME")
	fs.Duration("cache-answer-settled-ttl-volume-range", 0, "Cache TTL of settled /index/volume_range answers in the Loki answer cache and the read cache. A request is settled when its window ended more than -max-stats-cache-freshness (at least 10m, and never inside the near-now window) before now, and no delete request for its tenant came through the proxy in the last hour. Its answer is kept for this TTL, at least the near-now TTL (-cache-answer-ttl-volume-range) and at most 168h (VictoriaLogs' default retention: keep it at or below the retention of the VictoriaLogs the proxy reads). Rows that arrive later than the boundary into such a window appear only after the TTL. 0 keeps the near-now TTL. A settled entry's keys carry this TTL, the boundary, the tenant's delete epoch and the routing scope, so replicas with other settings never serve it, and a delete or a tenant map change through the proxy makes it unreachable. Env CACHE_ANSWER_SETTLED_TTL_VOLUME_RANGE")
	fs.Duration("cache-answer-settled-delete-quiet-period", proxy.DefaultAnswerSettledDeleteQuiet, "How long after a delete request through the proxy (/loki/api/v1/delete) the tenant's answers are cached as near-now answers instead of settled ones. VictoriaLogs runs a delete task in the background, so an answer read while the task runs can still hold rows the task removes later: the period must cover the time a delete task runs. A shorter period can keep such rows for a settled TTL. Accepted from 1m (the interval at which replicas read a tenant's delete epoch again) to 168h (the settled TTL ceiling). The period is part of the settled cache keys, so replicas with another value never serve each other's settled entries. Only used while a -cache-answer-settled-ttl-* setting is on. Env CACHE_ANSWER_SETTLED_DELETE_QUIET_PERIOD")
	logqlDottedNames := fs.String("logql-dotted-names", "auto", `Dotted names in LogQL (k8s.namespace.name in a stream matcher, label filter, by/without list, keep/drop, label_format, json/logfmt parameters, unwrap):
  auto   - reject in the Loki-compatible profile (-label-style=underscores -metadata-field-mode=translated), accept otherwise (default)
  reject - answer Loki's 400 parse error, as Loki does; detected_fields names dotted JSON keys by Loki's sanitized name with the key in jsonPath
  accept - translate them to the dotted VictoriaLogs field (a proxy extension); detected_fields keeps dotted JSON keys`)
	labelBrowseExtensions := fs.String("label-browse-extensions", "auto", `limit, offset and search/q on /labels and /label/{name}/values (a proxy extension; Loki ignores them):
  auto - on outside the Loki-compatible profile or with -label-values-indexed-cache, off otherwise (default)
  on   - honour them
  off  - ignore them, as Loki does`)
	errorResponseMessageField := fs.Bool("error-response-message-field", true, "Deprecated and ignored. Error bodies are Loki's own: text/plain with the message alone (and Prometheus JSON on the rules and alerts API), so there is no JSON envelope to add a message field to. The flag is still accepted so existing deployments start.")
	labelsCacheWarm := fs.Bool("labels-cache-warm", true, "Warm the labels cache for the 1h/6h/24h/7d time-picker presets at startup and keep them warm in the background (every 75% of -labels-cache-ttl). Each refresh is a label-name scan of up to 7 days in VictoriaLogs; disable it on replicas that serve no interactive label pickers.")
	warmupMaxJitter := fs.Duration("warmup-max-jitter", 0, "Maximum random delay before label cache warmup starts. Spread this across a fleet (e.g. 10s for ≥3 instances) to prevent all proxies hammering VL simultaneously on restart.")
	cacheMax := fs.Int("cache-max", 10000, "Maximum cache entries")
	cacheMaxBytes := fs.Int("cache-max-bytes", defaultCacheMaxBytes, "Maximum in-memory L1 cache size in bytes")
	cacheDisabled := fs.Bool("cache-disabled", false, "Disable the in-memory cache entirely (all requests pass through to the backend; useful for testing and cold-path measurement)")
	cacheReuseProtectionPercent := fs.Int("cache-reuse-protection-percent", 0, "Share (percent, 0-90) of the memory caches' entry and byte budgets kept for entries read again since they were stored: under capacity pressure an entry stored but not read again is evicted first, so a one-time flood does not push out reused answers. Never changes a TTL or which answer is served; expiry evictions are unaffected. 0 (default) is plain LRU; 20 is the measured recommendation where capacity evictions of reused entries or one-time floods are seen")
	cacheSizingSignals := fs.Bool("cache-sizing-signals", false, "Export the cache sizing signals of the primary cache: ghost hits (would twice the memory or disk budget, or twice the TTL, have answered a miss), the working set over 5m/1h/24h, the reuse interval between two lookups of a key, hit and requested bytes per answer class (byte hit ratio), and why lookups missed (first seen, expired, evicted, not a replica, not stored, freshness bypass). Costs about 50 ns per lookup (a key hash and two shared counters) and a bounded sample of at most 16384 keys per ghost and window; never changes what is cached or served")
	cacheDemoteOnEvict := fs.Bool("cache-demote-on-evict", false, "When a capacity eviction removes an entry read at least once from memory, keep its disk copy newest in the disk cache's recency order, or write it to the disk cache with the TTL it has left when the disk holds none (never a longer TTL; never memory-only, patterns or non-owner shadow entries). Needs -disk-cache-path")
	coalescerDisabled := fs.Bool("coalescer-disabled", false, "Disable request coalescing (singleflight); every concurrent request makes its own backend call — useful with -cache-disabled to measure raw translation overhead. It also turns off the request-level join: identical read requests in flight then run each on their own (held failures are still answered, see -error-cache-enabled)")
	errorCacheEnabled := fs.Bool("error-cache-enabled", true, "Hold failed read answers for a short, class-dependent time so identical requests (refresh loops, dashboards, retries) answer the held failure byte for byte instead of asking VictoriaLogs again; failures caused by the client (its cancellation or deadline), by the proxy's own queue or load shedding, by credentials, or by a proxy defect are never held, except VictoriaLogs' refusal of the query the proxy wrote, which the same release always gives (see -error-cache-vl-refusal-ttl). Identical requests in flight share one run either way (see -coalescer-disabled)")
	errorCacheTransientTTL := fs.Duration("error-cache-transient-ttl", proxy.DefaultErrorCacheTransientTTL, "How long a backend failure (VictoriaLogs 5xx, 429 or queue timeout, a refused or reset connection) is held per request; 0 holds none. A timeout or an aborted body is never held. Each replica asks VictoriaLogs at most once per this TTL per failing request, and the first request after VictoriaLogs recovers answers within it")
	errorCacheDataTTL := fs.Duration("error-cache-data-ttl", proxy.DefaultErrorCacheDataTTL, "How long a failure read from the data in the request's window (Loki's series limit, a line or response size limit, a JSON parser or unwrap conversion error under a metric) is held per request; 0 holds none. The same window fails the same way until new lines arrive")
	errorCacheMaxEntries := fs.Int("error-cache-max-entries", proxy.DefaultErrorCacheMaxEntries, "Most failed answers held per replica (oldest evicted first); 0 uses the default")
	errorCacheMaxBytes := fs.Int("error-cache-max-bytes", proxy.DefaultErrorCacheMaxBytes, "Most bytes of failed answers held per replica (oldest evicted first; a single answer above 64 KiB is never held); 0 uses the default")
	errorCacheVLRefusalTTL := fs.Duration("error-cache-vl-refusal-ttl", proxy.DefaultErrorCacheVLRefusalTTL, "How long a VictoriaLogs refusal of the query the proxy wrote (a parse error, a stats shape VictoriaLogs does not run, a query over its -search.maxQueryLen) is held per request, a parse or stats shape refusal for every window of the query; keyed by the VictoriaLogs release and the configuration, so a release change or a reload asks again. 0 holds none. At 30s or more a refusal VictoriaLogs answered is pushed to every peer (see -error-cache-peer-sync)")
	errorCachePeerSync := fs.Bool("error-cache-peer-sync", true, "Push a VictoriaLogs refusal held for 30s or more to every peer of the peer cache, so the fleet asks VictoriaLogs about once per hold; a peer holds it only when it runs the same build against the same VictoriaLogs release with the same routing configuration, and an answer computed with forwarded credentials stays on its replica")
	vlRefusalPrediction := fs.Bool("vl-refusal-prediction", true, "Answer a VictoriaLogs call that the detected VictoriaLogs release refuses before reading data (a pipe it lacks, a stats shape it refuses, a query over the -search.maxQueryLen its last refusal named, a query its handler would crash on) without sending it, as VictoriaLogs' refusal would be answered; nothing is predicted before the release is detected")
	compatCacheEnabled := fs.Bool("compat-cache-enabled", true, "Enable the safe Tier0 compatibility-edge response cache for cacheable GET read endpoints")
	compatCacheMaxPercent := fs.Int("compat-cache-max-percent", defaultCompatCachePercent, "Additional Tier0 compatibility-edge cache budget as a percent of -cache-max-bytes (0 disables, max 50); does not reduce primary L1. One entry holds at most a tenth of this budget: a larger query, query_range or series answer is kept in primary L1 memory instead (up to a tenth of -cache-max-bytes), where it shares L1 with the other cached answers; such an answer stays on the replica that computed it (not on disk, not pushed to peers)")

	// Disk cache flags
	diskCachePath := fs.String("disk-cache-path", "", "Path to L2 disk cache (bbolt). Empty disables.")
	diskCacheCompress := fs.Bool("disk-cache-compress", true, "Compress disk cache values using -disk-cache-codec; false writes raw records")
	diskCacheCodec := fs.String("disk-cache-codec", "s2", "Disk cache codec: s2, zstd, gzip or raw; new records identify their own codec")
	diskCacheFlushBytes := fs.Int64("disk-cache-flush-bytes", 4<<20, "Flush after this many queued bytes, including keys and queue overhead")
	diskCacheMaxBufferBytes := fs.Int64("disk-cache-max-buffer-bytes", 16<<20, "Maximum pending and flushing bytes combined, including queue overhead")
	diskCacheMaxEntries := fs.Int("disk-cache-max-entries", 100000, "Maximum persisted L2 entries; least recently used entries are evicted")
	diskCacheMaxIndexBytes := fs.Int64("disk-cache-max-index-bytes", 16<<20, "Maximum estimated L2 recency-index bytes (128 plus key length per entry)")
	diskCacheFlushSize := fs.Int("disk-cache-flush-size", 1000, "Flush write buffer after N entries")
	diskCacheFlushInterval := fs.Duration("disk-cache-flush-interval", 5*time.Second, "Write buffer flush interval")
	diskCacheMinTTL := fs.Duration("disk-cache-min-ttl", 30*time.Second, "Minimum entry TTL eligible for L2 disk cache writes (shorter TTL entries stay in-memory only). Empty label and label-value answers are cached for max(30s, this, -peer-write-through-min-ttl) so they replace older non-empty copies")
	diskCacheRebuildReadahead := fs.Bool("disk-cache-rebuild-readahead", true, "While the start-up index rebuild runs, read the disk cache file in file order into the page cache (eight 512 KiB positioned reads at a time, stopped when the rebuild ends, before the listener opens), so a cold disk serves large sequential reads instead of one random read per record")
	indexStoreMaxDiskBytes := fs.Int64("index-store-max-disk-bytes", 1073741824, "Disk budget of the proxy's index store, kept in its own file <-disk-cache-path>.index with the disk cache's codec and file mode; it holds label value buckets too large for the read cache (high-cardinality names such as pods) as sealed hour segments; 0 or an empty -disk-cache-path turns it off, and those listings then take the read cache's path")
	indexStoreMemoryBytes := fs.Int("index-store-memory-bytes", 67108864, "Memory budget of the index store's in-memory tier; one segment holds at most a tenth of it")
	indexStoreTenantMaxBytes := fs.Int64("index-store-tenant-max-bytes", 67108864, "Index store bytes one tenant may take on a replica; a segment past it is not kept (its listing then reads VictoriaLogs as without the store)")
	diskCacheMaxBytes := fs.Int64("disk-cache-max-bytes", 0, "Maximum logical L2 record and key bytes; LRU eviction (0 = no byte cap); bbolt file may retain free pages")
	cacheShutdownFlushTimeout := fs.Duration("cache-shutdown-flush-timeout", 0, "Time budget for the restart hand-over a graceful shutdown (SIGTERM) writes to the disk cache after the HTTP server drained: the memory cache's recency order and hit counts, the disk records it lacks, and memory-only answers up to -cache-startup-warm-bytes; the next start warms from it. Needs -disk-cache-path. 0 (default) writes none. Keep it inside the pod's terminationGracePeriodSeconds")
	cacheStartupWarmBytes := fs.Int64("cache-startup-warm-bytes", 0, "Most bytes the start-up warm-up loads into the memory cache from the restart hand-over the previous graceful shutdown left (at most half of -cache-max-bytes; it never evicts what live requests stored); also the most memory-only answer bytes that shutdown keeps. Memory-only answers are restored only by the same build and configuration. 0 (default) loads none")
	cacheStartupPeerRestore := fs.Bool("cache-startup-peer-restore", true, "With nothing local to warm from (no restart hand-over, and a disk cache that held no record at start, for example a new volume, or no disk cache), the start-up warm-up pulls the entries this replica owns or replicates from its peers in one streamed, checksummed transfer per peer before /ready answers 200: within -cache-startup-warm-bytes and -cache-startup-warm-timeout, so only when -cache-startup-warm-bytes is set and a peer cache is configured. Peers of an older build, or that do not answer, are skipped at once. false never restores from peers")
	cacheStartupPeerRestoreMaxBytesPS := fs.Int64("cache-startup-peer-restore-max-bytes-per-second", 64<<20, "Most bytes per second the start-up peer restore reads from all its streams together (-cache-startup-peer-restore), so it leaves the network of its node to the replicas and other pods beside it. 0 sets no cap")
	cacheStartupPeerRestoreConcurrency := fs.Int("cache-startup-peer-restore-concurrency", cache.DefaultPeerRestoreConcurrency, "Peers the start-up peer restore streams from at once (-cache-startup-peer-restore). Each stream holds at most one batch (256 entries or about 4 MiB) in memory")
	cacheStartupWarmTimeout := fs.Duration("cache-startup-warm-timeout", 120*time.Second, "Longest /ready answers 503 (response cache warming) while the start-up warm-up runs: the replica reports ready when the warm-up finishes, or after this timeout, whichever comes first; the warm-up stops at this deadline with the hottest entries restored")
	// Tenant mapping
	tenantMapJSON := fs.String("tenant-map", "", `JSON tenant mapping: {"org-name":{"account_id":"1","project_id":"0"}}`)
	tenantMapFile := fs.String("tenant-map-file", "", "Path to YAML or JSON file containing the tenant map. Hot-reloaded on SIGHUP and automatically when the file changes (see -tenant-map-reload-interval). Supports Kubernetes ConfigMap volumes.")
	tenantMapReloadInterval := fs.Duration("tenant-map-reload-interval", 30*time.Second, "How often to poll -tenant-map-file for mtime changes. Set to 0 to disable polling.")
	tenantLabel := fs.String("tenant-label", "", "VL field name for label-based tenant routing. When set, X-Scope-OrgID values are injected as {<tenant-label>=\"<orgID>\"} into VL queries instead of AccountID/ProjectID headers. Use when all data is under VL default tenant (0:0). Explicit -tenant-map entries take priority. The default aliases 0, fake and default and an empty org carry no tenant to filter on, so in this mode they are refused with 403 like \"*\" unless -tenant.allow-global is set; a tenant-map entry for an alias admits it, but no entry admits an empty org. Env: TENANT_LABEL")
	forwardTenantHeader := fs.Bool("forward-tenant-header", true, "Forward the per-tenant X-Scope-OrgID header to the upstream backend. Safe for VictoriaLogs (ignores it). Required for Victoria Lakehouse native tenant routing.")
	tenantLimitsAllowPublish := fs.String("tenant-limits-allow-publish", "", "Comma-separated limit fields published on /config/tenant/v1/limits and /loki/api/v1/drilldown-limits")
	tenantDefaultLimitsJSON := fs.String("tenant-default-limits", "", `JSON map of Loki limits for every tenant, enforced and published (for example {"query_timeout":"2m","max_query_series":1000}); max_query_series, max_entries_limit_per_query, max_query_length, max_query_lookback, max_query_range and query_timeout are enforced`)
	tenantLimitsJSON := fs.String("tenant-limits", "", "JSON map of per-tenant Loki limits keyed by X-Scope-OrgID, above -tenant-default-limits; enforced and published like it. Requires tenancy (-tenant.numeric-passthrough=true, -tenant-map, -tenant-map-file, -tenant-label, -auth.enabled or -require-tenant-header): with tenancy off the proxy refuses to start, since the header is ignored")

	// OTLP telemetry flags
	traceEndpoint := fs.String("otlp-traces-endpoint", "", "Full OTLP/HTTP JSON URL for request traces, including /v1/traces (empty disables tracing)")
	traceRate := fs.Int("otlp-traces-rate", 10, "Maximum sampled requests per second, including remote parents (0-1000, zero logs IDs only when tracing is enabled)")
	otlpEndpoint := fs.String("otlp-endpoint", "", "OTLP HTTP endpoint (e.g., http://otel-collector:4318/v1/metrics)")
	otlpInterval := fs.Duration("otlp-interval", 30*time.Second, "OTLP push interval")
	otlpCompression := fs.String("otlp-compression", "none", "OTLP compression: none, gzip, zstd")
	otlpTimeout := fs.Duration("otlp-timeout", 10*time.Second, "OTLP HTTP request timeout")
	otlpTLSSkipVerify := fs.Bool("otlp-tls-skip-verify", false, "Skip TLS verification for OTLP endpoint")
	otlpHeaders := fs.String("otlp-headers", "", "Comma-separated OTLP HTTP headers in key=value form")
	otelServiceName := fs.String("otel-service-name", "loki-vl-proxy", "OpenTelemetry service.name for logs and OTLP metrics")
	otelServiceNamespace := fs.String("otel-service-namespace", "", "OpenTelemetry service.namespace for logs and OTLP metrics")
	otelServiceInstanceID := fs.String("otel-service-instance-id", "", "OpenTelemetry service.instance.id for logs and OTLP metrics")
	deploymentEnvironment := fs.String("deployment-environment", "", "OpenTelemetry deployment.environment.name for logs and OTLP metrics")
	procRoot := fs.String("proc-root", "/proc", "Filesystem root for self/container-scope /proc reads (self/status, self/io, self/stat, self/fd, net/dev). Back-compat: if --host-proc-root is left at its default, this value also seeds the host-scope root.")
	hostProcRoot := fs.String("host-proc-root", "/proc", "Filesystem root for host-scope /proc reads (stat, meminfo, pressure/{cpu,memory,io}). Set to /host/proc when running with the chart's surgical hostPath mounts. Defaults to /proc.")

	// HTTP server hardening
	readTimeout := fs.Duration("http-read-timeout", 30*time.Second, "HTTP server read timeout")
	readHeaderTimeout := fs.Duration("http-read-header-timeout", 10*time.Second, "HTTP server read header timeout")
	writeTimeout := fs.Duration("http-write-timeout", 120*time.Second, "HTTP server write timeout; with -structured-metadata-series-identity, and for the bare range functions the bucket merge serves, it is also the lifetime of a streamed answer (a range metric answer past -backend-max-buffered-response-bytes): written by this long after the request started, at a minimum pace of -backend-max-buffered-response-bytes per this duration with an eighth of it as slack, or cut off; 0 (with no request deadline) streams no answer")
	idleTimeout := fs.Duration("http-idle-timeout", 120*time.Second, "HTTP server idle timeout")
	maxHeaderBytes := fs.Int("http-max-header-bytes", 1<<20, "HTTP max header size (default: 1MB)")
	maxBodyBytes := fs.Int64("http-max-body-bytes", 10<<20, "HTTP max request body size (default: 10MB)")
	maxConcurrent := fs.Int("max-concurrent", 100, "Maximum concurrent requests allowed through the proxy (0 disables)")
	rateLimitPerSecond := fs.Float64("rate-limit-per-second", 50, "Per-client request rate limit in requests per second (0 disables)")
	rateLimitBurst := fs.Int("rate-limit-burst", 100, "Per-client burst size for request rate limiting (0 disables burst bucket)")
	httpConnMaxAge := fs.Duration("http-conn-max-age", 10*time.Minute, "Maximum lifetime for downstream HTTP/1.x keepalive connections before responding with Connection: close (0 disables)")
	httpConnMaxAgeJitter := fs.Duration("http-conn-max-age-jitter", 2*time.Minute, "Jitter applied to downstream HTTP/1.x connection age rotation to avoid synchronized reconnects")
	httpConnMaxRequests := fs.Int("http-conn-max-requests", 256, "Maximum downstream HTTP/1.x requests served on one keepalive connection before responding with Connection: close (0 disables)")
	httpConnOverloadMaxAge := fs.Duration("http-conn-overload-max-age", 90*time.Second, "Shorter downstream HTTP/1.x connection lifetime applied while query_range backpressure is active (0 disables overload shedding)")

	// TLS server
	tlsCertFile := fs.String("tls-cert-file", "", "TLS certificate file for HTTPS server")
	tlsKeyFile := fs.String("tls-key-file", "", "TLS private key file for HTTPS server")
	tlsClientCAFile := fs.String("tls-client-ca-file", "", "CA certificate file used to verify HTTPS client certificates")
	tlsRequireClientCert := fs.Bool("tls-require-client-cert", false, "Require and verify HTTPS client certificates")

	// Response compression
	enableGzip := fs.Bool("response-gzip", true, "Deprecated: enable compressed responses for clients that accept them; prefer -response-compression")
	responseCompression := fs.String("response-compression", "", "Response compression codec: auto, gzip, none (default: auto)")
	responseCompressionMinBytes := fs.Int("response-compression-min-bytes", defaultResponseCompressionMinBytes, "Minimum response size before frontend compression starts (0 compresses any size)")

	// Grafana datasource compatibility
	maxLines := fs.Int("max-lines", proxy.DefaultMaxLines, "Entries of a log query (query_range) that sends no limit; Loki's default is 100")
	orderedJSONMetricMaxBytes := fs.Int64("ordered-json-metric-max-bytes", 1<<30, "Bytes one VictoriaLogs raw rows read of the proxy-side ordered JSON metric evaluator takes, and the largest response it builds (0 = default 1 GiB, no upper bound). It bounds one read, not the request: where the evaluator answers on its own step grid, a read past it is read again in time chunks, so only a single nanosecond whose rows pass it rejects the query (no partial results). Grafana logs volume shapes are computed from VictoriaLogs stats buckets and do not read raw rows.")
	orderedJSONMetricMaxSamples := fs.Int64("ordered-json-metric-max-samples", 10_000_000, "Safety cap on the samples (points of all series) a proxy-evaluated metric answer holds (0 = default 10,000,000). The effective cap is also bounded by a quarter of GOMEMLIMIT at about 96 bytes per sample, and is never below 1,000,000. Exceeding it rejects the query with Loki's response-too-large answer instead of returning partial results; the request error log line names this flag.")
	labelFilterRefillMaxPages := fs.Int("label-filter-refill-max-pages", proxy.DefaultLabelFilterRefillMaxPages, "Loki-compatible profile: more pages of at most limit rows a log query reads when a Loki label filter on a log line key no earlier stage exposes dropped rows VictoriaLogs matched, so the page still holds limit lines. A response reads at most (1 + N) x limit rows; 0 reads no further page, and such a page can return fewer lines than the limit.")
	rangeMetricRowLimit := fs.Int("manual-range-metric-row-limit", proxy.DefaultManualRangeMetricRowLimit, "Maximum log rows one manual range-metric read fetches (rate, count_over_time, etc.). Where the raw-row evaluator answers on its own step grid it bounds one read, not the request: a read past it is read again in time chunks. Lower values make the reads smaller and more numerous.")
	backendTimeout := fs.Duration("backend-timeout", 120*time.Second, "Timeout for non-streaming requests to the VictoriaLogs backend. The remaining budget is also passed to VictoriaLogs as its per-query timeout argument, so VictoriaLogs stops work the proxy has given up on")
	backendMaxConcurrentHeavyQueries := fs.Int("backend-max-concurrent-heavy-queries", proxy.DefaultBackendMaxConcurrentHeavyQueries, "Maximum concurrent heavy VictoriaLogs calls per replica: raw-row metric fetches (any /select/logsql/query bound above 10000 rows, which includes a log query whose limit is higher), and stats or hits calls spanning at least -backend-heavy-query-min-range or finer than 11000 buckets. Further heavy calls queue for -backend-heavy-query-queue-wait, then fail with 429 \"too many outstanding requests\". VictoriaLogs lets each stats pipe use up to 40% of its allowed memory, so the default of 2 keeps concurrent stats state within its memory budget. 0 disables the limiter")
	backendStatsSplitMaxParts := fs.Int("backend-stats-split-max-parts", proxy.DefaultBackendStatsSplitMaxParts, "Most parallel parts the native scan of an ungrouped `| json | logfmt` presence sum (the presence class) over at least 1h is read in: its stats_query_range call is cut on its bucket grid and the parts run side by side under one -backend-max-concurrent-heavy-queries slot (the one a heavy scan holds; a shorter scan splits only when a slot is free at once). A request splits only while this replica runs no other heavy call and no other split scan, VictoriaLogs' /metrics shows its select gauges with no select for other clients and two free select slots per part (the parts are lowered to fit; the metadata-scan limiter reads it, so -backend-max-concurrent-metadata-scans=0 or a /metrics without the gauges keeps one call), the selector holds fewer than 64 streams over the window (VictoriaLogs already spreads a many-stream scan over its cores) and the adaptive query_range parallelism allows it. The raw-row read of a `| json` or `| logfmt` metric over at least 1h is read in up to as many time parts side by side under the same checks (parts of at least 15m). 0 or 1 reads every scan and raw-row read as one call.")
	backendHeavyQueryQueueWait := fs.Duration("backend-heavy-query-queue-wait", proxy.DefaultBackendHeavyQueryQueueWait, "How long the heavy VictoriaLogs calls of one request wait, together, for -backend-max-concurrent-heavy-queries slots, and how long each long-range metadata scan waits for a -backend-max-concurrent-metadata-scans slot, before the request fails with 429. 0 rejects immediately when all slots are busy")
	backendMaxBufferedResponseBytes := fs.Int("backend-max-buffered-response-bytes", proxy.DefaultBackendMaxBufferedResponseBytes, "Maximum bytes the proxy reads from one VictoriaLogs response it buffers (stats, volume and binary-operand responses, the encoded metric result, the Drilldown field, stream and label-filter listings, and the cold backend's backward chunks). A gzip or zstd response may also decode to the larger of -backend-max-decoded-response-bytes (256 MiB by default) and this value. Exceeding it returns HTTP 502 naming this flag instead of a truncated result. Proxy memory grows with this value times the concurrent requests that buffer a response. 0 uses the built-in default of 64 MiB")
	backendMaxDecodedResponseBytes := fs.Int("backend-max-decoded-response-bytes", proxy.DefaultBackendMaxDecodedResponseBytes, "Least decoded size of one gzip or zstd VictoriaLogs response, whichever route reads it (a raw rows read of a proxy-evaluated metric, a listing, a log query). The decoded limit is the larger of this value and -backend-max-buffered-response-bytes; a response above it fails with Loki's message-size error (HTTP 500) instead of a truncated result. Proxy memory grows with this value times the concurrent requests that read a large response, and a raw rows read is also bounded by -ordered-json-metric-max-bytes and -manual-range-metric-row-limit. 0 uses the built-in default of 256 MiB")
	queryRangeStepsOversizeBytes := fs.Int("query-range-steps-oversize-bytes", proxy.DefaultQueryRangeStepsOversizeBytes, "Answer bytes above -backend-max-buffered-response-bytes that the settled steps of -query-range-extent-cache may hold at once on this replica, as the copy of an answer being stored or a merged answer being written. An answer is kept up to that limit plus this value, if the budget has room when it arrives. 0 = built-in default of 128 MiB; 1 keeps no answer above the buffered limit (the earlier behaviour). Out of budget, the answer is written as always and its steps are not kept (query_steps_admission outcome budget).")
	binaryMetricMaxOperandBytes := fs.Int("binary-metric-max-operand-bytes", proxy.DefaultBinaryMetricMaxOperandBytes, "Maximum bytes of operand responses one binary metric expression may capture. 0 uses the built-in default of 256 MiB")
	binaryMetricMaxArrays := fs.Int("binary-metric-max-arrays", proxy.DefaultBinaryMetricMaxArrays, "Maximum JSON arrays one binary metric expression may allocate while joining operands. 0 uses the built-in default of 2000000")
	binaryMetricMaxEvaluations := fs.Int("binary-metric-max-evaluations", proxy.DefaultBinaryMetricMaxEvaluations, "Maximum operand evaluations of the binary metric expressions of one request; more returns HTTP 400 \"limit reached while evaluating the query\" (Loki has no such limit). 0 uses the built-in default of 1024")
	binaryMetricMaxDepth := fs.Int("binary-metric-max-depth", proxy.DefaultBinaryMetricMaxDepth, "Maximum nesting depth of the binary metric expressions of one request; deeper returns HTTP 400 \"limit reached while evaluating the query\" (Loki has no such limit). 0 uses the built-in default of 64")
	binaryMetricMaxOperandSamples := fs.Int("binary-metric-max-operand-samples", proxy.DefaultBinaryMetricMaxOperandSamples, "Maximum samples of one binary metric operand the join reads. An operand over it is read again keeping only the series the join matches; still over it returns HTTP 400 \"limit reached while evaluating the query\" (Loki has no such limit). Per tenant through -tenant-limits and -tenant-default-limits. 0 uses the built-in default of 1000000")
	binaryMetricMaxOutputSamples := fs.Int("binary-metric-max-output-samples", proxy.DefaultBinaryMetricMaxOutputSamples, "Maximum samples of the answers the proxy evaluates for one request (binary metric expressions, and range metrics the proxy evaluates itself); more returns HTTP 400 \"limit reached while evaluating the query\" (Loki has no such limit). Per tenant through -tenant-limits and -tenant-default-limits. When omitted or 0, the default is 5500000. A top-level parser bucket matrix above this default can stream within the series and per-series point limits. A positive flag or tenant value always caps the answer")
	jsonErrorCheckMaxProbes := fs.Int("json-error-check-max-probes", proxy.DefaultJSONErrorCheckMaxProbes, "Maximum range aggregations of one metric query whose JSON parser errors the proxy checks (Loki fails the query on a JSON parser error under any function). Later ones are not checked. 0 uses the built-in default of 16")
	jsonErrorCheckMaxProbeDepth := fs.Int("json-error-check-max-probe-depth", proxy.DefaultJSONErrorCheckMaxProbeDepth, "Maximum nesting depth of a metric query the JSON parser error check walks for range aggregations; deeper ones are not checked. 0 uses the built-in default of 64")
	jsonErrorCheckMaxHits := fs.Int("json-error-check-max-hits", proxy.DefaultJSONErrorCheckMaxHits, "Maximum spans of data time one request records as holding a line the JSON parser error check must confirm; later spans are not recorded. 0 uses the built-in default of 256")
	jsonErrorCheckMaxLookups := fs.Int("json-error-check-max-lookups", proxy.DefaultJSONErrorCheckMaxLookups, "Maximum VictoriaLogs lookups one request spends confirming JSON parser error marks; past it the marks stay unconfirmed and the answer is not cached. 0 uses the built-in default of 8")
	jsonErrorCheckLookupRows := fs.Int("json-error-check-lookup-rows", proxy.DefaultJSONErrorCheckLookupRows, "Maximum marked rows one JSON parser error lookup reads from VictoriaLogs. 0 uses the built-in default of 8")
	jsonErrorCheckCensusRows := fs.Int("json-error-check-census-rows", proxy.DefaultJSONErrorCheckCensusRows, "Maximum groups and rows one census of the JSON parser error check reads from VictoriaLogs: the read that decides whether any failing line reaches the sample once a lookup read none the pipeline keeps. Past it the check answers as before the census and counts a fallback limit hit (Loki has no such limit). 0 uses the built-in default of 1000")
	jsonErrorCheckMemoMaxEntries := fs.Int("json-error-check-memo-max-entries", proxy.DefaultJSONErrorCheckMemoMaxEntries, "Maximum marked query texts the JSON parser error check remembers per process; a full memo is cleared. 0 uses the built-in default of 4096")
	jsonErrorCheckMemoMaxBytes := fs.Int("json-error-check-memo-max-bytes", proxy.DefaultJSONErrorCheckMemoMaxBytes, "Maximum bytes of marked query texts the JSON parser error check remembers per process; a full memo is cleared. 0 uses the built-in default of 16777216 (16 MiB)")
	jsonErrorCheckMemoMaxTextBytes := fs.Int("json-error-check-memo-max-text-bytes", proxy.DefaultJSONErrorCheckMemoMaxTextBytes, "Maximum length of a query text the JSON parser error check remembers; a longer text is marked on every read. 0 uses the built-in default of 65536 (64 KiB)")
	templateFunctionMaxBytes := fs.Int("template-function-max-bytes", proxy.DefaultTemplateFunctionMaxBytes, "Maximum bytes one call of a line_format or label_format template function (repeat, indent, alignLeft, regexReplaceAll, b64enc, ...) may return; more returns HTTP 400 \"limit reached while evaluating the query\". 0 uses the built-in default of 65536")
	templateRegexpMaxWork := fs.Int("template-regexp-max-work", proxy.DefaultTemplateRegexpMaxWork, "Maximum work of the regular-expression template functions (count, regexReplaceAll, regexReplaceAllLiteral) in one template run: pattern length on compile, and text length plus one times program size on each scan, charged before the scan; more returns HTTP 400 \"limit reached while evaluating the query\". 0 uses the built-in default of 1073741824")
	metricEvalMaxPoints := fs.Int("metric-eval-max-points", proxy.DefaultMetricEvalMaxPoints, "Maximum evaluation points of one metric window the proxy evaluates itself (a scalar operand, a range metric over raw rows); more returns HTTP 400 \"limit reached while evaluating the query\". The request validation (Loki's 11,000 points per series) rejects every client request above it first unless it is set below 11001. Per tenant through -tenant-limits and -tenant-default-limits. 0 uses the built-in default of 1000000")
	multiTenantMaxFanout := fs.Int("multi-tenant-max-fanout", proxy.DefaultMultiTenantMaxFanout, "Maximum tenants one multi-tenant request may fan out to; more returns HTTP 400 naming this flag. 0 uses the built-in default of 64")
	multiTenantMaxMergedResponseBytes := fs.Int("multi-tenant-max-merged-response-bytes", proxy.DefaultMultiTenantMaxMergedResponseBytes, "Maximum bytes of a merged multi-tenant response; more returns HTTP 413 naming this flag. 0 uses the built-in default of 32 MiB")
	maxEntriesLimitPerQuery := fs.Int("max-entries-limit-per-query", proxy.DefaultMaxEntriesLimitPerQuery, "Loki's max_entries_limit_per_query: a log query asking for more lines fails with Loki's 400 (see -max-entries-limit-per-query-cap); label values requests above it are capped. Per tenant through -tenant-limits and -tenant-default-limits. 0 uses the built-in default of 10000")
	maxEntriesLimitPerQueryCap := fs.Bool("max-entries-limit-per-query-cap", false, "Lower a log query limit above max_entries_limit_per_query to that value instead of rejecting it with Loki's 400 (the proxy's behaviour before 1.93; Loki rejects)")
	numericGuardMaxQueryBytes := fs.Int("numeric-filter-guard-max-query-bytes", lower.DefaultNumericGuardMaxQueryBytes, "Maximum bytes of a log query written with the exact form of a number or size label filter after a json or logfmt parser; a longer query is written without it and answers 200 where Loki fails a value it cannot convert. 0 uses the built-in default of 8192 (VictoriaLogs refuses queries over its -search.maxQueryLen, 16384 by default)")
	numericProbeSlices := fs.Int("numeric-filter-probe-slices", proxy.DefaultNumericFilterProbeSlices, "A metric query with a number or size label filter after a parser probes the newest 1/N of its window for a value Loki fails to convert, beside its counting read. 0 uses the built-in default of 64")
	numericProbeMinSlice := fs.Duration("numeric-filter-probe-min-slice", proxy.DefaultNumericFilterProbeMinSlice, "Shortest slice the numeric filter probe reads. 0 uses the built-in default of 15s")
	numericProbeMaxSlice := fs.Duration("numeric-filter-probe-max-slice", proxy.DefaultNumericFilterProbeMaxSlice, "Longest slice the numeric filter probe reads. 0 uses the built-in default of 1m")
	numericProbeMinWindow := fs.Duration("numeric-filter-probe-min-window", proxy.DefaultNumericFilterProbeMinWindow, "Shortest window the numeric filter probe runs for; a shorter one is decided by its counting read alone. 0 uses the built-in default of 4m")
	numericProbeCleanTTL := fs.Duration("numeric-filter-probe-clean-ttl", proxy.DefaultNumericFilterProbeCleanTTL, "How long a numeric filter probe that found no value Loki fails to convert is not sent again for the same tenant and query text. 0 uses the built-in default of 1m")
	numericProbeMemoEntries := fs.Int("numeric-filter-probe-memo-entries", proxy.DefaultNumericFilterProbeMemoEntries, "Clean numeric filter probes remembered per replica (-numeric-filter-probe-clean-ttl). 0 uses the built-in default of 4096")
	detectedFieldsMaxScanLines := fs.Int("detected-fields-max-scan-lines", proxy.DefaultDetectedFieldsMaxScanLines, "Maximum log lines the detected_fields / detected_field values scan reads per request. 0 uses the built-in default of 2000")
	patternsMaxBackendRows := fs.Int("patterns-max-backend-rows", proxy.DefaultPatternsMaxBackendRows, "Maximum log lines /patterns reads from VictoriaLogs for one request. 0 uses the built-in default of 20000")
	patternsSecondPassMaxRows := fs.Int("patterns-second-pass-max-rows", proxy.DefaultPatternsSecondPassMaxRows, "Maximum log lines the /patterns second pass reads when the first pass mined too few patterns. 0 uses the built-in default of 8000")
	patternsSecondPassMaxWindows := fs.Int("patterns-second-pass-max-windows", proxy.DefaultPatternsSecondPassMaxWindows, "Maximum windows the /patterns second pass re-reads. 0 uses the built-in default of 8")
	patternsMaxCountsRows := fs.Int("patterns-max-counts-rows", proxy.DefaultPatternsMaxCountsRows, "Maximum rows (distinct step, level and collapsed message groups) the /patterns counts query may return; past it the request samples lines instead. 0 uses the built-in default of 250000")
	detectedLabelsMaxStreams := fs.Int("detected-labels-max-streams", proxy.DefaultDetectedLabelsMaxStreams, "Maximum streams one detected_labels /streams listing reads over the whole window on VictoriaLogs v1.50+; a query with more streams is read per label (stream_field_names, then field_values per name), never with an uncapped listing. 0 uses the built-in default of 50000")
	drilldownMaxStatsBuckets := fs.Int("drilldown-max-stats-buckets", proxy.DefaultDrilldownMaxStatsBuckets, "Deprecated, no effect: Logs Drilldown breakdowns are answered on the requested step, as Loki answers them. Accepted so existing command lines keep working")
	maxZeroFillBuckets := fs.Int("max-zero-fill-buckets", proxy.DefaultMaxZeroFillBuckets, "Maximum buckets the proxy zero-fills in a metric response. 0 uses the built-in default of 32768")
	labelValuesMaxResponseBytes := fs.Int("label-values-max-response-bytes", proxy.DefaultLabelValuesMaxResponseBytes, "Maximum bytes of the VictoriaLogs answer to a /loki/api/v1/label/{name}/values request: one response, or the size the merged listing would have as one response when the metadata inventory lists it from time buckets. Above it the request fails like Loki's querier above grpc_server_max_send_msg_size: HTTP 500 `rpc error: code = ResourceExhausted desc = grpc: trying to send message larger than max (N vs. LIMIT)` naming this flag, and nothing is cached. Per tenant as label_values_max_response_bytes in -tenant-limits and -tenant-default-limits. 0 uses the built-in default of 64 MiB")
	seriesMaxResponseBytes := fs.Int("series-max-response-bytes", proxy.DefaultSeriesMaxResponseBytes, "Maximum bytes of a /loki/api/v1/series answer, the union of every match[] selector. Above it the request fails like Loki's ingester path above grpc_server_max_send_msg_size: HTTP 500 `rpc error: code = ResourceExhausted desc = trying to send message larger than max (N vs. LIMIT)`, and nothing is cached. Loki bounds the answer by series count (about 4.8 bytes per series per byte of its limit), so 1 GiB is where Loki with a 64 MiB message limit stops; set it lower to protect replica memory. 0 uses the built-in default of 1 GiB")
	maxQueryLengthBytes := fs.Int("max-query-length-bytes", proxy.DefaultMaxQueryLengthBytes, "Maximum LogQL query string length in bytes. The default matches Loki's syntax.maxInputSize (131072), so the proxy rejects only what Loki rejects; lower it to reject long queries earlier. 0 uses the built-in default")
	maxQueryASTNodes := fs.Int("max-query-ast-nodes", 0, "Maximum number of nodes a parsed LogQL query may have: every expression node, pipeline stage and stream selector matcher. A longer query is refused, after it has been parsed and ahead of the response cache, with HTTP 400 `query too complex: too many nodes`; the request log line names this flag and the numbers. Loki has no such limit below its input size limit. 0 derives the limit from -max-query-length-bytes: a query never has more nodes than bytes, so the default refuses nothing the length limit accepts; set a lower value to refuse complex queries")
	maxQueryNestingDepth := fs.Int("max-query-nesting-depth", 0, "Maximum nesting depth of a parsed LogQL query: the longest chain of nested expressions (parentheses add none). A deeper query is refused, after it has been parsed and ahead of the response cache, with HTTP 400 `query too complex: nesting too deep`; the request log line names this flag and the numbers. Loki has no such limit below its input size limit. 0 derives the limit from -max-query-length-bytes, so the default refuses nothing the length limit accepts; set a lower value to refuse deeply nested queries")
	maxQueryPlanTime := fs.Duration("max-query-plan-time", proxy.DefaultMaxQueryPlanTime, "Budget for the proxy's own work on a request before it asks VictoriaLogs: the validation misses of its query and its translation, not admission waits, cache reads or VictoriaLogs calls. It is checked while the query is validated (the parser and its semantic pass, every 256 tokens or nodes after the first 1,024: a syntax error is still answered with Loki's error, the checks over the tree stop; the walk of the tree checks, every 256 nodes), after the validation, at every node of the lowering, right after the string translator returns and before the first VictoriaLogs call. A request over it is refused with HTTP 400 `query planning took longer than the limit`; the request log line names this flag. 0 turns the budget off")
	ownLimitStatus := fs.Int("own-limit-status", 0, "HTTP status for a limit of the proxy's own evaluation, which Loki has no counterpart for: -manual-range-metric-row-limit, -binary-metric-max-arrays, -binary-metric-max-operand-bytes, -multi-tenant-max-fanout, -max-query-ast-nodes, -max-query-nesting-depth and -max-query-plan-time. 0 (default) answers them as Loki answers a query over one of its limits: 400 with that class's text. A gateway that keeps Loki behind the proxy and retries a server error there can set 500, so a query only the proxy refuses is answered by Loki instead of failing; the text and the request log line (with the limit's flag) are unchanged, and the answer carries the header X-Loki-VL-Own-Limit: true whatever this is set to, for a gateway that would rather act on the header than on the status (the log line, not the header, names the flag). Loki's own limits (max_query_series, max_query_length, max_query_lookback, the message size) keep Loki's status whatever this is set to. Any 4xx or 5xx status is accepted")
	inventoryCountBudget := fs.Duration("inventory-count-budget", proxy.DefaultInventoryCountBudget, "How long a label listing waits for one row count that validates a cached metadata inventory bucket (the count taken before a bucket is listed, its revalidation count and the batched hour counts) beyond the time a listing of the same scope takes: a count is cut only once it runs longer than the listing it replaces (the scope's last listing time, else the tenant's, else a listing already running; with none, this budget alone). Past it the count is stopped (internal_operation backend_call_abandoned, limit_hits_total{limit=\"inventory-count-budget\",outcome=\"fallback\"}), the bucket is listed without a count, and the scope (tenant, auth scope, query) starts no count for -inventory-count-slow-for. The answer is the same; a count is only a cheaper way to confirm a cached bucket. 0 waits for every count")
	inventoryCountSlowFor := fs.Duration("inventory-count-slow-for", proxy.DefaultInventoryCountSlowFor, "How long a scope whose row count ran past -inventory-count-budget lists without counting. While no count confirms them, cached buckets inside -max-metadata-cache-freshness are listed again once their last read is this old, so a stream backfilled into such a bucket appears within this time instead of on the next request. 0 marks no scope slow (every count is still cut at the budget)")
	backendMaxConcurrentMetadataScans := fs.Int("backend-max-concurrent-metadata-scans", proxy.DefaultBackendMaxConcurrentMetadataScans, "Ceiling of the adaptive limit on concurrent long-range VictoriaLogs metadata scans per replica: stream_field_names, stream_field_values, field_names, field_values and streams calls spanning at least -backend-heavy-query-min-range or without a time range, and the day bucket scans of the label inventory for such listings. Selects VictoriaLogs runs for others (read from its /metrics) count against the limit; it starts at 2, grows while scans that used it stay within -backend-metadata-scan-latency-tolerance of their no-load duration, shrinks on slow scans or backend failures, and no scan starts while VictoriaLogs lacks -backend-metadata-scan-memory-headroom. Each scan waits at most -backend-heavy-query-queue-wait, then the request fails with 429; background inventory refreshes skip instead of waiting. 0 disables the limiter")
	backendMinConcurrentMetadataScans := fs.Int("backend-min-concurrent-metadata-scans", proxy.DefaultBackendMinConcurrentMetadataScans, "Floor of the adaptive limit on concurrent long-range VictoriaLogs metadata scans per replica: latency and failure feedback never shrink the limit below it, and below it a replica may start a scan while others' long work uses up to a quarter of VictoriaLogs' select slots. VictoriaLogs' full select slots, memory headroom and a silent /metrics still hold scans back. Must be <= -backend-max-concurrent-metadata-scans; 0 uses the default")
	backendMetadataScanMemoryHeadroom := fs.Float64("backend-metadata-scan-memory-headroom", proxy.DefaultBackendMetadataScanMemoryHeadroom, "Fraction of the memory available to VictoriaLogs (vm_available_memory_bytes on its /metrics) that long-range metadata scans must leave free: a scan is admitted only while the memory VictoriaLogs has in use, plus the estimated cost of in-flight scans, of the selects it runs for others and of this one, stays below 1 minus this fraction. Costs are learned per endpoint, range and tenant from the memory growth while scans ran; a listing never measured runs alone. 0 disables the memory gate (latency and failure feedback remain)")
	backendMetadataScanLatencyTolerance := fs.Float64("backend-metadata-scan-latency-tolerance", proxy.DefaultBackendMetadataScanLatencyTolerance, "How many times its no-load duration (per row when the rows are known) a long-range metadata scan that ran beside others may take before the adaptive limit shrinks by 20%. Must be >= 1; 0 uses the default")
	metadataInventoryPrefetch := fs.Bool("metadata-inventory-prefetch", true, "After a /labels listing, read in the background the label inventory buckets that let a moved window of it be answered from memory (with -metadata-max-staleness above 0): the hour buckets holding the window's start and end and the hour before its start and, when the listing found a bucket it needed still being read by an earlier listing, the hour two before it, at most three and at most the window's own width of hours per listing (a window of 6h or more: up to three hours; 1h: one; under an hour: none). Each read is one row count and one listing, cached and shared by every later listing and peer, run in the background inventory lane (skipped when the metadata-scan limiter is closed). false keeps the memory answers to buckets the requests themselves read.")
	metadataInventoryMaxConcurrentReads := fs.Int("metadata-inventory-max-concurrent-reads", proxy.DefaultMetadataInventoryMaxConcurrentReads, "Most VictoriaLogs bucket scans (of /labels, /label/{name}/values and field-name listings) the label inventory has in flight per replica, across all requests and tenants: a freed slot goes to the waiting tenant holding the fewest. A request waits for a slot within its own deadline and is never refused; background work (refreshes, prefetch, confirmations, warm-up) takes one only when one is free and is skipped otherwise. Row counts and the unaligned edges of near-now windows take no slot. 0 removes the bound.")
	metadataInventoryWarmHorizon := fs.Duration("metadata-inventory-warm-horizon", proxy.DefaultMetadataInventoryWarmHorizon, "Keep the sealed hour and day buckets of the label inventory warm in the background for the last H (rounded up to whole hours) for each tenant that recently listed labels, so the first /labels of a new window within H reads only its live pieces from VictoriaLogs (the row count that confirms the last 24h, the unaligned edges and the open hour) instead of every hour. The warm runs in the keep-warm loop as each tenant's own header-free request (a tenant is recorded only from a /labels or /label/{name}/values answer that was not empty and forwarded no user identity), one bucket at a time in the background inventory lane after this replica's VictoriaLogs calls drained, skipped while VictoriaLogs is short of memory or select slots, and shared through the peer cache. About one row count and one hour listing per hour of horizon on a tenant's first warm, then one new hour per hour and the buckets' revalidation counts. 0 turns it off.")
	metadataInventoryWarmTenants := fs.Int("metadata-inventory-warm-tenants", proxy.DefaultMetadataInventoryWarmTenants, "Most tenants -metadata-inventory-warm-horizon keeps warm per replica; the least recently seen leaves first, and a tenant not seen for the horizon leaves too. At most four new tenants get their first warm per keep-warm tick. 0 uses the default.")
	metadataInventoryWarmLabelValues := fs.Int("metadata-inventory-warm-label-values", proxy.DefaultMetadataInventoryWarmLabelValues, "With -metadata-inventory-warm-horizon, also keep warm the unscoped /label/{name}/values buckets of up to this many label names per tenant, its most requested through unscoped /label/{name}/values (one ask a minute at most, halved every horizon; a tie keeps the name already warmed, and a name not asked for the horizon leaves). At most eight names per keep-warm interval get their first warm. Each name adds about one value listing per hour of horizon on its first warm, then one per new hour. 0 warms label names only.")
	metadataInventoryWarmHighCard := fs.Int("metadata-inventory-warm-high-cardinality", proxy.DefaultMetadataInventoryWarmHighCardinality, "With -metadata-inventory-warm-label-values and the index store, also keep warm the unscoped values of each learned tenant's N stream label names with the most distinct values (over 64) in one VictoriaLogs streams listing of its last sealed hour, without waiting for an ask; seeded names take only warm-set places no asked name holds; 0 turns it off")
	metadataInventoryParallelism := fs.Int("metadata-inventory-parallelism", proxy.DefaultMetadataInventoryParallelism, "Label names and values (/labels, /label/{name}/values, detected field names) are listed from a time-bucketed inventory: day, hour, 5-minute and minute buckets cached in the read cache (memory, disk and peers) and merged, so a window moved by seconds reads only its edges from VictoriaLogs. This is how many hour and day bucket listings one request may have in flight (its 5-minute and minute buckets and edges too, then all at once once a read of the listing succeeded, within -metadata-inventory-max-concurrent-reads), and how many segment reads an instant /index/volume may have in flight (-max-stats-cache-freshness). 0 turns the inventory and the volume segments off, making every listing and volume one VictoriaLogs call over the whole range")
	backendHeavyQueryMinRange := fs.Duration("backend-heavy-query-min-range", proxy.DefaultBackendHeavyQueryMinRange, "Time range from which VictoriaLogs stats, hits and unbounded raw calls count as heavy for -backend-max-concurrent-heavy-queries, and metadata listings count as long-range for -backend-max-concurrent-metadata-scans. Must be > 0")
	cbFailThreshold := fs.Int("cb-fail-threshold", 5, "Circuit breaker: failures within -cb-window-duration before opening")
	cbOpenDuration := fs.Duration("cb-open-duration", 10*time.Second, "Circuit breaker: how long to stay open before allowing probe requests")
	cbWindowDuration := fs.Duration("cb-window-duration", 30*time.Second, "Circuit breaker: sliding window for failure counting; failures older than this are discarded")
	backendMinVersion := fs.String("backend-min-version", "v1.49.0", "Minimum VictoriaLogs version considered fully supported at startup (v1.49.0, the latest v1.4x release; every v1.5x release is supported)")
	backendAllowUnsupportedVersion := fs.Bool("backend-allow-unsupported-version", false, "Allow startup with backend versions lower than -backend-min-version (at your own risk). Ignored when --backend-version-strict=true.")
	backendVersionCheckTimeout := fs.Duration("backend-version-check-timeout", 5*time.Second, "Timeout for startup backend version compatibility check")
	backendVersionReprobeInterval := fs.Duration("backend-version-reprobe-interval", proxy.DefaultBackendVersionReprobeInterval, "How often the proxy reads the VictoriaLogs release again (/metrics) and probes the feature gates (-backend-feature-probes), jittered by 10%, one round at a time per replica, so an upgrade or a rollback of VictoriaLogs changes the gates without a proxy restart. A release leaves the lowest-release window after six intervals without being seen (behind a load balancer each read reaches one random member). 0 disables the periodic round (the release is still read at startup and, while unknown, retried on traffic every 5 minutes); a non-zero value below 10s is raised to 10s. GET /admin/capabilities shows the result")
	backendFeatureProbes := fs.Bool("backend-feature-probes", true, "Probe VictoriaLogs for the features the proxy's gates depend on (a few tiny read-only queries over an empty one-second window at startup and every -backend-version-reprobe-interval, sent with the proxy's own backend auth and never counted as client requests). A probe decides a gate when no release is readable (behind vmauth without a /metrics route) and cross-checks it when one is: a gate the observed behaviour contradicts is turned by the behaviour and reported. false decides the gates from the release alone; an unreadable release then holds the v1.49.0 floor")
	backendVersionURL := fs.String("backend-version-url", "", "VictoriaLogs /metrics URL to read the release from instead of the backend's, for example http://vlselect:9471/metrics: behind vmauth the backend's /metrics is vmauth's own, so the gates that need the release stay off. Name the same VictoriaLogs the proxy queries (vlselect in a cluster); it is read at startup and every -backend-version-reprobe-interval, the lowest release read in the window decides, a feature probe that contradicts the release discards it, and the release enables only the gates a probe confirms (so none newer than every probed feature, such as vl.extra_filters_len). No backend auth, header or tenant is sent to it, redirects are not followed, at most 2 MiB of the answer are read within -backend-version-check-timeout, and credentials in the URL are refused (-backend-version-basic-auth). Needs -backend-feature-probes=true")
	backendVersionBasicAuth := fs.String("backend-version-basic-auth", "", "Basic auth (user:password) sent to -backend-version-url and nowhere else. When neither this flag nor -backend-version-basic-auth-file is given, read from the BACKEND_VERSION_BASIC_AUTH environment variable. A flag value is readable in the process command line")
	backendVersionBasicAuthFile := fs.String("backend-version-basic-auth-file", "", "File holding the -backend-version-basic-auth value, read once at startup")
	backendVersion := fs.String("backend-version", "", "VictoriaLogs release behind the proxy, for example v1.54.0, when no endpoint reports it. A claim, not a reading: it enables only the gates a feature probe confirms (a gate newer than every probed feature, such as vl.extra_filters_len, stays off), it is discarded when a probe contradicts it, and against a release read from the backend or -backend-version-url the lower one decides. Prefer -backend-version-url, and update this on every VictoriaLogs upgrade. Needs -backend-feature-probes=true")
	backendVersionStrict := fs.Bool("backend-version-strict", false, "When true, /health failure, non-2xx response, or missing/sub-min backend semver causes startup to fail. Default false (warn only). Overrides --backend-allow-unsupported-version when both are set.")
	backendBasicAuth := fs.String("backend-basic-auth", "", "Basic auth for VL backend (user:password). When neither this flag nor -backend-basic-auth-file is given, read from the BACKEND_BASIC_AUTH environment variable. A flag value is readable in the process command line")
	backendBasicAuthFile := fs.String("backend-basic-auth-file", "", "File holding the -backend-basic-auth value, read once at startup")
	backendCompression := fs.String("backend-compression", "auto", "Backend HTTP compression preference: auto, gzip, zstd, none")
	backendTLSSkip := fs.Bool("backend-tls-skip-verify", false, "Skip TLS verification for VL backend")
	forwardHeaders := fs.String("forward-headers", "", "Comma-separated list of HTTP headers to forward to VL backend")
	forwardAuthorization := fs.Bool("forward-authorization", false, "Forward Authorization header to VL backend (equivalent to including Authorization in -forward-headers)")
	forwardCookies := fs.String("forward-cookies", "", "Comma-separated list of cookie names to forward to VL backend")
	derivedFieldsJSON := fs.String("derived-fields", "", `JSON derived fields: [{"name":"traceID","matcherRegex":"trace_id=([a-f0-9]+)","url":"http://tempo/trace/${__value.raw}"}]`)
	streamResponse := fs.Bool("stream-response", false, "Stream log responses via chunked transfer encoding")
	emitStructuredMetadata := fs.Bool("emit-structured-metadata", true, "Include Loki 3-tuple stream values [timestamp, line, metadata] in query responses")
	backendDefaultMsgValue := fs.String("backend-default-msg-value", "", "VictoriaLogs -defaultMsgValue when it is customized. Rows whose _msg is empty, starts with VictoriaLogs' default \"missing _msg field\" text, or equals this value get their log line rebuilt as a JSON object of the row's non-stream fields")
	jsonLineFieldsAsLineKeys := fs.Bool("json-line-fields-as-line-keys", false, "Read every stored field of a row whose _msg is VictoriaLogs' missing-message placeholder (its -defaultMsgValue, or -backend-default-msg-value) as a key of the row's JSON line, as Loki holds a JSON line pushed to VictoriaLogs' Loki push route without disable_message_parsing=1: the fields are no labels until `| json` (structured metadata without a parser, parsed labels after `| logfmt` otherwise), and a query that reads a label no stage can give such a line (an unwrap or a label filter after `| logfmt` or without a parser) leaves those rows out, in VictoriaLogs. VictoriaLogs cannot tell such a line's keys from structured metadata pushed beside it, so with this on that structured metadata is hidden too, and so are the fields of any other row stored without a message (jsonline rows and OpenTelemetry map bodies without one, attributes included): leave it off when such rows carry structured metadata or attributes, and prefer pushing with disable_message_parsing=1, which keeps the line and needs no flag. Acts in the Loki-compatible profile only (-label-style=underscores with -metadata-field-mode=translated, the defaults) and needs a non-empty VictoriaLogs -defaultMsgValue")
	serviceNameStreamLabelOnly := fs.Bool("service-name-stream-label-only", false, "Declare that VictoriaLogs stores service_name only as a stream label (or not at all) and service.name never as a regular field of a row whose stream has a service.name label (no structured metadata, log attribute or JSON key named service_name, none named service.name beside a service.name resource attribute or stream field). A {service_name=\"x\"} selector then also sends a stream filter, so VictoriaLogs reads only the streams whose service_name or service.name stream label can give x (with service.name as a stream field, the streams of that service). Answers stay the same while the declaration holds; a row it does not hold for can be missed. Off: the derived service_name filter alone, which VictoriaLogs evaluates over every stream of the window")
	structuredMetadataSeries := fs.Bool("structured-metadata-series-identity", false, "Declare that every field VictoriaLogs stores for a row, other than its stream fields, is the row's Loki structured metadata (rows reach VictoriaLogs through the Loki push API or OTLP with the line stored as sent: no JSON or logfmt parsing at ingest, such as /insert/loki/api/v1/push?disable_message_parsing=1, and no jsonline or other writer adding fields). Metric queries then name their series as Loki does, by the stream labels and the line's structured metadata (Loki's names: sanitized, _extracted beside a stream label of the same name), so count, avg, min, max, stddev, stdvar, topk, bottomk, sort, quantile, without, binary operations and bare range functions read one value per Loki series: VictoriaLogs lists the fields of each read's window (field_names and stream_field_names, cached per hour) and rebuilds every row's _stream from them, in stats reads and in the reads of rows the proxy evaluates a metric from; a read whose fields cannot be listed fails the request. Sums by labels read as before. A line with a per-line trace_id is a series of its own, on both sides: series counts, VictoriaLogs work and proxy memory grow with the lines of such streams, and a query past the series limit answers Loki's limit error. A top-level query_range answer past -backend-max-buffered-response-bytes is streamed (within its lifetime, -http-write-timeout, at a minimum pace; kept in no cache) instead of refused; answers read back (without fold, binary operands, multi-tenant merge) stay buffered. An answer that is not folded whose stats read passes the stats body bound is read in time chunks merged per series, held to the tenant series limit. Where the declaration is false, a field parsed out of the line at ingest splits series Loki would not split. In the Loki-compatible profile a log query reads the declaration too: a label filter before any parser reads the stored field (no row is dropped for a key of the JSON line of the same name) and such a field is structured metadata until a parser exposes the key. Off: a series per stream, and a stored field named like a key of the line is content of the line until a parser exposes it")
	smSeriesReadRows := fs.Int("structured-metadata-series-max-read-rows", 250000, "With -structured-metadata-series-identity: the rows one VictoriaLogs stats read that takes the identity may group. A read whose filter matches more rows in its window (one count per read) is sent in slices of its step buckets, one after another, each about half this many rows, and the answers are joined (exact: every bucket depends only on its own rows); a read over it whose buckets cannot be read apart answers Loki's limit error. It bounds VictoriaLogs' memory, which holds a stats group per series and bucket: a day of the bench generator's per-line trace_id in one read ran a 4 GiB VictoriaLogs out of memory, the sliced reads peaked at 0.9 GiB. Lower it for a smaller VictoriaLogs; 0 or less sends every read whole")
	serviceNameStreamRoute := fs.Bool("service-name-stream-route", false, "Off by default; opt in. Read a log query of one service ({service_name=\"x\"}, a positive matcher with a value, no declared -stream-fields matcher) from the streams that can hold that service, through VictoriaLogs' stream index, when a VictoriaLogs read sent beside it over the same window and tenant finds no row the narrowing leaves out; otherwise the read is sent again with the derived service_name filter alone, so answers are always the derived filter's. Each narrowed log read costs one more VictoriaLogs read, which reads the other streams of the window: VictoriaLogs reads 1.2x to 1.5x the bytes and, measured under concurrent load, throughput fell 24% to 48%. Opt in only for a large, mostly idle VictoriaLogs with long log reads of a service and parser pipes; where VictoriaLogs stores service_name only as a stream label, prefer -service-name-stream-label-only. Metric and instant queries, other endpoints and reads shorter than -service-name-stream-route-min-window keep the derived filter alone; outcomes are counted in loki_vl_proxy_internal_operation_total{operation=\"service_name_stream_route\"}. -service-name-stream-label-only, when set, replaces it")
	serviceNameRouteMinWindow := fs.Duration("service-name-stream-route-min-window", 30*time.Minute, "Shortest log read window -service-name-stream-route narrows; a shorter read gains nothing on a first read (the read beside it costs what the derived filter costs). 0 narrows every window")
	serviceNameRouteViolationTTL := fs.Duration("service-name-stream-route-violation-ttl", time.Hour, "How long a row -service-name-stream-route found the narrowing leaves out keeps that tenant's service on the derived service_name filter alone, with no read beside it (kept in memory and pushed to the peers). 0 remembers nothing: every log read of the service is narrowed and proven again")
	detectedLevelBodyScan := fs.Bool("detected-level-body-scan", true, "Derive detected_level from the log line (JSON, logfmt, keywords) when a row has no stored level field, as Loki does; false uses stored level fields only with an unknown fallback")
	patternsEnabled := fs.Bool("patterns-enabled", true, "Enable /loki/api/v1/patterns endpoint (Grafana Logs Drilldown patterns)")
	deleteAPIAuthToken := fs.String("delete-api-auth-token", "", "Token every /loki/api/v1/delete request must carry, in X-Delete-Token or Authorization: Bearer (constant-time compare); required by -delete-api-enabled. It is the delete API's own credential: the admin token and the admin listener are unaffected. Prefer the Helm value deleteAuth.existingSecret, which keeps it out of the pod spec. When neither this flag nor -delete-api-auth-token-file is given, read from the DELETE_API_AUTH_TOKEN environment variable. A flag value is readable in the process command line")
	deleteAPIAuthTokenFile := fs.String("delete-api-auth-token-file", "", "File holding the -delete-api-auth-token value, read once at startup")
	deleteAPIEnabled := fs.Bool("delete-api-enabled", false, "Register /loki/api/v1/delete and run Loki's delete requests as VictoriaLogs delete tasks (VictoriaLogs needs -delete.enable). Requires -delete-api-auth-token: every delete request must carry it in X-Delete-Token or Authorization: Bearer, and the proxy refuses to start without one. When false, the path answers 404 like Loki with deletion disabled (the default when compactor retention is off)")
	deleteTombstones := fs.Bool("delete-tombstones", true, "With -delete-api-enabled, hide the rows of a running VictoriaLogs delete task from the tenant's reads at once, as Loki filters them out of its reads while the request is pending (from at once to its querier's cache refresh, five minutes by default): every read of rows of a query, query_range or tail request carries the task's filter negated in extra_filters until the task has ended on every vlstorage node (the row scans and field listings of detected fields and detected field values carry them too; index volume, index stats, patterns and detected labels, which Loki answers without its delete requests, carry none) (VictoriaLogs' /delete/active_tasks no longer lists it). A delete request through the proxy is hidden here at once and on every peer of the peer cache within a push; the task list is read every -delete-tombstone-sync-interval, so a replica that missed the push, a restarted one, and a task submitted to VictoriaLogs directly follow. The tenant's cached answers from before the delete are not read again.")
	deleteTombstoneSyncInterval := fs.Duration("delete-tombstone-sync-interval", proxy.DefaultDeleteTombstoneSyncInterval, "How often a replica reads VictoriaLogs' active delete tasks (GET /delete/active_tasks) to add the tasks it does not hold and retire the ones that ended; also once at startup, which readiness waits up to 30s for. Below zero: never (a tombstone then ends with a cancel through this replica or -delete-tombstone-max-age).")
	deleteTombstoneMaxAge := fs.Duration("delete-tombstone-max-age", proxy.DefaultDeleteTombstoneMaxAge, "How long a delete tombstone is kept when its task is never seen to end (the task list could not be read for that long): a safety net, not the normal end, which is the task leaving VictoriaLogs' list. At least 1h.")
	maxDeleteTasksPerTenant := fs.Int("max-delete-tasks-per-tenant", proxy.DefaultMaxDeleteTasksPerTenant, "Maximum running VictoriaLogs delete tasks of one tenant a delete request through the proxy may add to (with -delete-api-enabled and -delete-tombstones): the tenant's tombstones this replica holds, the new task included; each is one extra_filters value on every read of rows of the tenant's query, query_range and tail requests while it runs. 0 (the default) is no bound, as Loki accepts any number of delete requests; past a set bound a request answers HTTP 400 \"limit reached while evaluating the query\" and starts no task; tasks VictoriaLogs lists are held whatever their number; with -delete-tombstones=false there is no bound.")
	exactParserSeriesIdentity := fs.Bool("exact-parser-series-identity", false, "Name the series of a metric over `| json` or `| logfmt` with the labels those parsers extracted, as Loki does, instead of the stream. Every such query is then evaluated from rows (bounded by -manual-metric-row-budget) rather than pushed down to VictoriaLogs stats, so it costs far more on wide ranges; `| regexp` and `| pattern` captures are always part of the identity because the query names them")
	alignQueriesWithStep := fs.Bool("align-queries-with-step", true, "Move the start and end of a metric query_range request down to a multiple of its step before evaluating it, as Loki's query frontend does with query_range.align_queries_with_step (-querier.align-querier-with-step; false in Loki's flag defaults, true in its example configuration and Helm chart). On by default: answers share that Loki's evaluation grid, and a refresh that moves the window by less than a step maps onto the same request and is served from the caches. Log queries, instant queries, step-less requests, /loki/api/v1/patterns and Grafana Logs Drilldown query-split residual chunks are not changed. Set false to skip frontend alignment. Direct JSON first_over_time and last_over_time picks with explicit bounds and a lookback at least one step still use the metric splitter grid (start down, end up)")
	rangeMetricStepMode := fs.String("range-metric-step-mode", "adaptive", "How a range metric query_range request gets its step when a read at the requested step would pass a bound the proxy sets itself (-backend-max-buffered-response-bytes, -manual-range-metric-row-limit, -ordered-json-metric-max-bytes, -ordered-json-metric-max-samples, -binary-metric-max-operand-bytes, -multi-tenant-max-merged-response-bytes). adaptive (default): the request is served as sent; only when its answer is such a limit error is it served again at the closest step that fits: the smallest whole multiple of its step whose reads fit, or the finest fitting step when that multiple is more than twice coarser, anchored as Loki anchors a request at that step, with Loki's warnings field naming both steps; Loki's own limits and errors (series limit, 11,000 points, parse errors, backend failures, timeouts) are answered as before. floor: a step below -range-metric-min-step is raised to the smallest multiple of it at or above the floor before any read. off: the step the client sent, as before. Per tenant as range_metric_step_mode in -tenant-limits and -tenant-default-limits")
	rangeMetricMinStep := fs.Duration("range-metric-min-step", 0, "Smallest step of a range metric query_range request in floor and adaptive modes (-range-metric-step-mode): a smaller step is raised to the smallest multiple of it at or above this value, with Loki's warning. 0 (default) sets no floor. Per tenant as range_metric_min_step")
	rangeMetricMaxStep := fs.Duration("range-metric-max-step", 0, "Largest step the adaptive mode raises a range metric query_range request to (-range-metric-step-mode); a request that needs more answers its limit error as before. 0 (default): at most the request's range, two points at least. Per tenant as range_metric_max_step")
	rangeMetricStepBudgetBytes := fs.Int64("range-metric-step-budget-bytes", 0, "Target bytes of one read after a read at the requested step passed -backend-max-buffered-response-bytes within its bucket bound: the adaptive mode picks a step whose read holds at most this share of the failed read's buckets. 0 (default): half of -backend-max-buffered-response-bytes, the margin the estimate needs")
	rangeMetricMaxPointsPerSeries := fs.Int("range-metric-max-points-per-series", 0, "Buckets per series the adaptive mode (-range-metric-step-mode) aims a read at when a read at the requested step was past the bucket bound of the stats reads and read raw rows instead. 0 (default): 11,000, the bound itself; lower values pick coarser steps")
	translateShadowSample := fs.Float64("translate-shadow-sample", 0, "Share (0-1) of the queries the string translator translates (cache misses) that the typed query-plan lowering also translates, in the background, to compare the two translations: counted in loki_vl_proxy_lowering_shadow_total by result and construct, a mismatch logged (the query redacted), at most 1 line per second. At most 2 comparisons run at once, each within 100 ms; the answer, the caches and the VictoriaLogs requests are never affected. 0 turns it off")
	queryPlanLowering := fs.Bool("query-plan-lowering", true, "Translate the queries the typed query-plan lowering covers natively with it instead of the string translator: log queries with a stream selector, line filters, pattern filters (|> and !>) and label filters, no parser stage. The lowering writes the same VictoriaLogs query, byte for byte, under every translator option (held by the corpus shadow in CI), so answers, caches and VictoriaLogs requests do not change, except that a label called not, in, options, and, or, contains_all, contains_any, contains_common_case or equals_common_case is written quoted, which VictoriaLogs needs and the string translator leaves out; also a range function over an unwrapped label whose series a keep before the unwrap decides, which the lowering groups by the labels the keep leaves, as Loki does, where the string translator groups by the stream; also sum, max, min or avg over a range function taken per series of an unwrapped label after a json or logfmt parser with no keep, which the lowering groups by the stream and a hash of each line's parsed labels, Loki's series, where the string translator groups by the stream and each line; also first, last, avg, stddev, stdvar, max, min or sum over time of an unwrapped label after a json or logfmt parser with no aggregation around it, which the proxy reads as one VictoriaLogs stats bucket per series (the stream, its level fields and the parsed labels) where the raw read took every line, and answers the raw read when the series cannot be named that way; every other query, and any query the lowering cannot translate, goes to the string translator. Counted as result=flipped in loki_vl_proxy_lowering_shadow_total. false is the rollback: every query is translated by the string translator. The rollback answers are the string translator's, which differ from Loki's on the shapes the lowering exists for: the series of a range function over an unwrapped label after a line filter, an error filter, a keep or a parser, and rate_counter or quantile over such a read (each a registry case, for example semantics/unwrap-per-series-identity-raw-rows); the string translator is frozen and those differences are removed with it")
	queryStatsMode := fs.String("query-stats-mode", "loki", "Accounting of the data.stats object of query, query_range, volume and volume_range answers (the Stats of Grafana's query inspector and the Logs Drilldown footer). loki (the default) emulates Loki's numbers: the lines and bytes of the pieces Loki would have read (a log query that fills its limit stops after the piece holding its last entry; lines estimated from the answer's entries when no volume answer of the panel is known; bytes as lines times the mean line size), Loki's splits and shards (1h pieces), cache hits as Loki reports them (log and instant answers replay the computation; metric query_range hits are results-cache hits). victorialogs reports what the proxy measured: the rows VictoriaLogs returned and their line bytes, a metric answer's own counts, VictoriaLogs calls as splits, nothing processed on a cache hit")
	queryStatsExactMetricBytes := fs.Bool("query-stats-exact-metric-bytes", false, "With -query-stats-mode=loki, read a metric query's totalBytesProcessed from VictoriaLogs: the line bytes of its stream selector over its window, with a volume request sent next to the query (about six times the VictoriaLogs time of a count over the same window; cached like volume answers). Off by default: the bytes are estimated as the lines counted times the selector's mean line size, taken from its log answers")
	queryStatsExactLogLines := fs.Bool("query-stats-exact-log-lines", false, "With -query-stats-mode=loki, count a log query's totalLinesProcessed with VictoriaLogs when its answer cannot give it (it filled its limit, or it filters lines) and the panel's count answer is not held: one timestamp-only count of its stream selector over the 1h pieces Loki reads, per log query cache miss. Off by default: the lines are estimated from the answer, capped at its entries times the pieces read. Loki's own figure for a limit-filled query depends on its chunk layout; this reports the pieces read, whole")
	patternsAutodetectFromQueries := fs.Bool("patterns-autodetect-from-queries", false, "Warm /loki/api/v1/patterns cache from successful query/query_range log responses (opt-in global autodetect)")
	patternsExactMaxLines := fs.Int("patterns-exact-max-lines", proxy.DefaultPatternsExactMaxLines, "Read at most this many lines from VictoriaLogs to answer /loki/api/v1/patterns for a stream selector with the patterns Loki mines from them: each stream and level mined apart, oldest line first, with Loki's cluster limits. A range with more lines is answered from VictoriaLogs' counts (-patterns-counts) instead, which mines the lines of a level's streams together. Reading costs about 200 bytes per line of transfer and a sort in VictoriaLogs' memory; 0 turns the exact reading off")
	patternsStateMaxBytes := fs.Int64("patterns-state-max-bytes", proxy.DefaultPatternsStateMaxBytes, "Memory the /loki/api/v1/patterns state of all tenants may hold: each stream's clusters at each level trained on every line read since the state was built from Loki's pattern retention (3h), as Loki's pattern ingester keeps them, so a refresh reads only the lines after what was read and templates come from every line; past it the least recently used tenant's state is dropped. A selector whose lines over the retention exceed -patterns-exact-max-lines is answered without the state; 0 turns the state off")
	patternsStateStreamIdle := fs.Duration("patterns-state-stream-idle", proxy.DefaultPatternsStateStreamIdle, "How long a stream may read no line before the /patterns state keeps its clusters as their patterns and samples alone, freeing the rest; a stream that writes again after it starts new clusters")
	patternsStateMaxBuildLines := fs.Int("patterns-state-max-build-lines", proxy.DefaultPatternsStateMaxBuildLines, "Build the /loki/api/v1/patterns state in the background for a selector whose lines over Loki's pattern retention (3h) are more than -patterns-exact-max-lines and at most this many: an hour of lines at a time, sorted by stream and time, while the selector's requests are answered from VictoriaLogs' counts until the state is built; one build runs at a time. 0 builds none")
	patternsOwnerForwardTimeout := fs.Duration("patterns-owner-forward-timeout", proxy.DefaultPatternsOwnerForwardTimeout, "Longest a replica waits for the /loki/api/v1/patterns answer of the peer that holds the selector's pattern state (the key's owner in the peer ring, which may build the state on the request) before answering the request itself; one peer is asked per request, and the owner stops its work for the request at the same time. An owner whose state cannot answer the request replies so at once. A complete local range also caps the wait at -peer-timeout. 0 uses the built-in default of 5s")
	patternsOwnerForwardMargin := fs.Duration("patterns-owner-forward-margin", proxy.DefaultPatternsOwnerForwardMargin, "Part of a /loki/api/v1/patterns request's deadline kept for answering locally: a forward to the state's owner waits at most the time left before the deadline minus this (and at most -patterns-owner-forward-timeout), and is skipped when nothing is left. Applies only to requests that carry a deadline; a client's /patterns request carries none today, so the forward is bounded by -patterns-owner-forward-timeout and, for a complete local range, -peer-timeout")
	fleetFlight := fs.Bool("fleet-flight", false, "Fleet single flight for cold query and query_range keys: a replica whose request misses every cache tier asks the key's owner in the peer ring (-peer-self, -peer-discovery) to run or join the VictoriaLogs call, and stores and serves the owner's answer; the replica makes its own call when the owner is down, busy, slow to accept or has no answer to share. Needs the peer cache. Off by default: every replica reads its cold keys itself; true turns it on (set it on every replica; the route needs -peer-auth-token)")
	fleetFlightOwnerTimeout := fs.Duration("fleet-flight-owner-timeout", proxy.DefaultFleetFlightOwnerTimeout, "Longest a replica waits for a key's owner to accept a fleet flight request (connect and send its acceptance, before any VictoriaLogs work), before it answers the request with its own call; once accepted, the replica waits for the owner's answer while the owner sends heartbeats. 0 uses the built-in default of 200ms")
	fleetFlightSourceCheck := fs.Bool("fleet-flight-source-check", true, "Require a fleet flight request's source address to be a discovered or static peer, besides the peer token (the route runs queries for the peer). Turn it off only behind a proxy, service mesh or load balancer that rewrites the source address; the token then is the only guard. A replica discovered after the last discovery round may be refused until the next one and its peers' owner answers by their own call")
	fleetFlightPeerRate := fs.Int("fleet-flight-peer-rate", proxy.DefaultFleetFlightPeerRate, "Most fleet flight requests per second one peer source address may send to a replica as the owner of their keys (burst twice that); a request beyond it is answered by the peer with its own call. 0 uses the built-in default of 200")
	fleetFlightMaxJoiners := fs.Int("fleet-flight-max-joiners", proxy.DefaultFleetFlightMaxJoiners, "Most peers' fleet flight requests one replica serves at once as the owner of their keys (at most half of -max-concurrent when that is set); a peer's request beyond it is turned away at once and answered by that peer with its own call. 0 uses the built-in default of 256")
	patternsFullRange := fs.Bool("patterns-full-range", false, "Opt-in: answer a /loki/api/v1/patterns range longer than Loki's pattern retention (3h) over all of it, which Loki does not (default false: the retention's samples alone, as Loki answers it): the patterns the state answers (Loki's), their samples before the state's counted from VictoriaLogs a window at a time, each line counted in the pattern it matches as Drilldown's pattern filter (|>) matches it; settled windows are cached and shared with peers. with the default false such a range is answered with the retention's samples alone, as Loki does")
	patternsTrainHorizon := fs.Duration("patterns-train-horizon", proxy.DefaultPatternsTrainHorizon, "How far back a selector's /loki/api/v1/patterns state starts training its clusters (at least Loki's 3h retention, from the hour boundary): Loki's pattern chunks start at each cluster's first sample, so the hours before the retention decide which samples its retention edge keeps. A selector whose lines over the horizon exceed the state's build bounds (-patterns-exact-max-lines, -patterns-state-max-build-lines) is answered without the state. A longer horizon reads and holds more lines per selector")
	patternsLokiRetainFor := fs.Duration("patterns-loki-retain-for", 0, "Loki's pattern_ingester retain_for the /loki/api/v1/patterns answers follow: a chunk of a cluster's samples is gone once its last sample is older than this (0, the default, is Loki's 3h). Set it to what the Loki the proxy answers like runs with; an answer is only as exact as the two match. A longer value makes the pattern state train further back (-patterns-train-horizon is at least this)")
	patternsLokiMaxChunkAge := fs.Duration("patterns-loki-max-chunk-age", 0, "Loki's pattern_ingester max_chunk_age the /loki/api/v1/patterns answers follow: the span of one chunk of a cluster's samples (0, the default, is Loki's 1h; at most -patterns-loki-retain-for)")
	patternsScope := fs.String("patterns-scope", "stream", "How /loki/api/v1/patterns mines a selector's lines: stream (Loki's pattern ingester: one miner per stream and level, so a pattern needs 30 lines in one stream's clusters) or selector (one miner per level for all the selector's streams, so streams that each hold a few lines, such as a stream label that changes per line or short-lived pods, share patterns, and a JSON line whose message is under Loki's 4 tokens is mined as the whole line; not Loki's answer)")
	patternsCounts := fs.Bool("patterns-counts", true, "Answer /loki/api/v1/patterns for a stream selector from VictoriaLogs' counts of every line in the range (one stats query over the whole range), as Loki counts every line it ingested. A request it cannot answer that way (more groups than -patterns-max-counts-rows, rows without a message) falls back to sampling lines. Set false to always sample lines")
	patternsCustomRaw := fs.String("patterns-custom", "", `JSON array (or newline-separated text) of custom Drilldown patterns always prepended to /loki/api/v1/patterns responses`)
	patternsCustomFile := fs.String("patterns-custom-file", "", "Path to custom Drilldown patterns file (JSON array or newline-separated text) loaded on startup")
	queryRangeWindowing := fs.Bool("query-range-windowing", true, "Enable query_range window splitting and window-level cache reuse for log queries")
	queryRangeSplitInterval := fs.Duration("query-range-split-interval", time.Hour, "Time window size used for query_range split/merge (for example 15m, 1h, 24h)")
	queryRangeMaxParallel := fs.Int("query-range-max-parallel", 2, "Maximum number of query_range windows fetched in parallel when adaptive parallelism is disabled")
	queryRangeAdaptiveParallel := fs.Bool("query-range-adaptive-parallel", true, "Enable adaptive query_range window parallelism based on backend latency/error feedback")
	queryRangeParallelMin := fs.Int("query-range-adaptive-min-parallel", 2, "Minimum adaptive query_range window parallelism")
	queryRangeParallelMax := fs.Int("query-range-adaptive-max-parallel", 8, "Maximum adaptive query_range window parallelism")
	queryRangeLatencyTarget := fs.Duration("query-range-latency-target", 1500*time.Millisecond, "Adaptive target backend fetch latency per window")
	queryRangeLatencyBackoff := fs.Duration("query-range-latency-backoff", 3*time.Second, "Adaptive backoff threshold: reduce parallelism when backend fetch latency exceeds this value")
	queryRangeAdaptiveCooldown := fs.Duration("query-range-adaptive-cooldown", 30*time.Second, "Minimum time between adaptive query_range parallelism adjustments")
	queryRangeErrorBackoffThreshold := fs.Float64("query-range-error-backoff-threshold", 0.02, "Adaptive backoff threshold for backend fetch errors (0-1 ratio)")
	queryRangeFreshness := fs.Duration("query-range-freshness", 10*time.Minute, "Near-now freshness boundary; windows newer than now-freshness use recent cache TTL")
	queryRangeRecentCacheTTL := fs.Duration("query-range-recent-cache-ttl", 0, "Cache TTL for near-now query_range windows (0 disables near-now result caching)")
	queryRangeHistoryTTL := fs.Duration("query-range-history-cache-ttl", 24*time.Hour, "Cache TTL for historical query_range windows older than -query-range-freshness")
	queryRangePrefilterIndexStats := fs.Bool("query-range-prefilter-index-stats", true, "Use /select/logsql/hits preflight to skip empty query_range windows before log fanout. With -query-range-span-max above the split interval (the default), span reads take its place; it runs with -query-range-span-max=0 and for log queries whose label filter refills rows per window")
	queryRangePrefilterMinWindows := fs.Int("query-range-prefilter-min-windows", 8, "Minimum split windows required before enabling query_range prefilter")
	queryRangeSpanMax := fs.Duration("query-range-span-max", 24*time.Hour, "Longest time range one VictoriaLogs read covers for several uncached query_range windows of a sparse log query. Where the /hits prefilter would run (-query-range-prefilter-index-stats, at least -query-range-prefilter-min-windows windows) and the lines the first window held show the limit needs more windows than one parallel batch reads, the next uncached windows are read with one /select/logsql/query (limit = the lines still missing) instead of one call per window, the /hits prefilter is skipped, and every window the read proves complete is kept in the window cache as if read on its own. Answers are the same and a request never makes more VictoriaLogs calls than with the prefilter; calls drop from one per window to one per span, which matters most when each call is slow (a federated or remote select). Larger values save more calls and round trips on long ranges; smaller values bound how much one read scans (a span gets -query-range-window-timeout; one that fails makes the rest of the request read window by window). 0 reads every window on its own and keeps the /hits prefilter")
	queryRangeStreamAwareBatching := fs.Bool("query-range-stream-aware-batching", true, "Reduce query_range batch parallelism for expensive windows estimated from prefilter hits. In span mode (-query-range-span-max), which reads no hits estimates, window-by-window batches always use -query-range-expensive-max-parallel")
	queryRangeExpensiveHitThreshold := fs.Int64("query-range-expensive-hit-threshold", 2000, "Prefilter hit threshold above which a query_range window is treated as expensive")
	queryRangeExpensiveMaxParallel := fs.Int("query-range-expensive-max-parallel", 1, "Maximum window parallelism for expensive query_range windows")
	queryRangeAlignWindows := fs.Bool("query-range-align-windows", true, "Align query_range split windows to fixed interval boundaries for overlap cache reuse")
	queryRangeExtentCache := fs.Bool("query-range-extent-cache", true, "Answer the VictoriaLogs stats_query_range calls of metric query_range requests from buckets already read, asking VictoriaLogs only for missing and recent buckets (like Loki's results cache extents); buckets newer than -query-range-freshness are always read, older ones are kept in the response cache tiers for -query-range-extent-cache-ttl. The window evaluator's answers are kept per evaluation time the same way (settled steps), so a moved window evaluates only the steps it lacks")
	parseRiskProbeCacheTTL := fs.Duration("parse-risk-probe-cache-ttl", time.Hour, "How long a window found free of parse-risk lines (and the level-presence mask of a window) is remembered, counted from the check of its oldest part, so a long-running dashboard probes only what is new (default matches -query-range-extent-cache-ttl); a line that turns risky (a JSON line with a colliding key, a partial parse) written later than -parse-risk-probe-settle after its timestamp into a remembered window is seen once the entry expires. The row a `| json` metric's lookup of a line Loki's parser rejects found (at most 64 KiB) is remembered as long, so a later window holding it skips the stats query and the parse checks. Kept in memory only. 0 remembers nothing (every request probes its whole window)")
	parseRiskProbeSettle := fs.Duration("parse-risk-probe-settle", 5*time.Minute, "The part of a window newer than now minus this is never remembered by -parse-risk-probe-cache-ttl and is probed on every request, so lines that arrive late for recent timestamps are still seen")
	queryRangeExtentCacheTTL := fs.Duration("query-range-extent-cache-ttl", time.Hour, "How long buckets and settled steps kept by -query-range-extent-cache are reused, counted from their oldest read (Loki's results cache default validity, 1h); a row written later than -query-range-freshness after its timestamp shows once they expire. 0 keeps none")
	queryRangeWindowTimeout := fs.Duration("query-range-window-timeout", 20*time.Second, "Per-window backend timeout budget for query_range window fetches (0 disables)")
	queryRangePartialResponses := fs.Bool("query-range-partial-responses", false, "Allow partial query_range responses on retryable backend failures")
	queryRangeBackgroundWarm := fs.Bool("query-range-background-warm", true, "Warm failed query_range windows in background after partial response")
	queryRangeBackgroundWarmMaxWindows := fs.Int("query-range-background-warm-max-windows", 24, "Maximum query_range windows warmed in background after partial response")
	recentTailRefreshEnabled := fs.Bool("recent-tail-refresh-enabled", true, "Bypass stale near-now cache hits and fetch latest backend data while preserving historical cache")
	recentTailRefreshWindow := fs.Duration("recent-tail-refresh-window", 2*time.Minute, "How close request end must be to now to enable near-now cache freshness bypass")
	recentTailRefreshMaxStaleness := fs.Duration("recent-tail-refresh-max-staleness", 2*time.Second, "Maximum acceptable cache age for near-now (live-tail) requests before the response cache is bypassed and fresh data is fetched. Lower = fresher live tail, more backend load; raise to coalesce rapid refreshes.")
	defaultMaxQueryLength := fs.Duration("default-max-query-length", proxy.DefaultMaxQueryLength, "Loki's max_query_length for every tenant without a per-tenant limit: a query_range, series, labels, label values, detected labels, detected fields, detected field values, index stats or volume request whose range is longer fails with Loki's 400. The default is Loki's (721h, published as 30d1h); 0 turns the limit off")
	maxStatsQuerySeries := fs.Int("max-stats-query-series", 0, "Maximum number of series returned by stats metric queries (count_over_time, rate, bytes_rate). 0 = built-in default of 1000, above Loki's own max_query_series default of 500 because the proxy answers faster than Loki; set 500 to match Loki. Above it a plain client gets Loki's HTTP 400 and Logs Drilldown gets a partial result with Loki's warning (-drilldown-series-limit-mode). High-cardinality fields (trace_id, *_id, churn-heavy pod naming), where each value appears only 1-2× in the window, are what the cap bounds. Raise -backend-max-buffered-response-bytes with a higher cap. Per tenant as max_query_series in -tenant-limits and -tenant-default-limits.")
	drilldownSeriesLimitMode := fs.String("drilldown-series-limit-mode", "loki", "How a Logs Drilldown range answer over -max-stats-query-series (or the tenant's max_query_series) is cut, with Loki's partial-result warning either way: loki (default) answers as deployed Loki does, per split of -drilldown-series-limit-split-interval (Loki's split_queries_by_interval), with the series met first in each split, every one ending at the step where the series met so far pass the limit (a breakdown whose series all start at once shows one step per split); busiest keeps the busiest series over the whole range. Instant answers keep the busiest series in both modes.")
	drilldownSeriesLimitSplit := fs.Duration("drilldown-series-limit-split-interval", time.Hour, "In -drilldown-series-limit-mode=loki, the split interval of Loki's query frontend (Loki's split_queries_by_interval, default 1h) a Logs Drilldown range answer over the series limit is cut by: Loki splits a range request at the multiples of the interval inside it and cuts each split's answer on its own, at the step where the series met so far in the split pass the limit. 0 cuts the request as one split. Per tenant: split_queries_by_interval in -tenant-limits")
	drilldownSeriesLimitInstantSplit := fs.Duration("drilldown-series-limit-instant-split-interval", time.Hour, "In -drilldown-series-limit-mode=loki, Loki's split_instant_metric_queries_by_interval (default 1h): a Logs Drilldown instant answer over the series limit whose range is longer than it keeps the series without the partial-result warning, as deployed Loki's split instant answer does. 0 always warns. Per tenant: split_instant_metric_queries_by_interval in -tenant-limits")
	statsQueryRangeConcurrency := fs.Int("stats-query-range-concurrency", 0, "Maximum concurrent stats_query_range calls to VictoriaLogs. Drilldown Fields fires ~30 in parallel; capping prevents CPU storms. 0 = built-in default of 6.")
	drilldownBurstWindowMs := fs.Int("drilldown-burst-window-ms", 50,
		"time window in ms for coalescing concurrent Drilldown Fields per-field count queries "+
			"into a single fused VL conditional-stats call (0 disables the coalescer)")
	drilldownBurstMaxFields := fs.Int("drilldown-burst-max-fields", 30,
		"maximum fields per coalesced VL burst call; fields beyond this cap form a second call")
	drilldownFieldBatchWindowMs := fs.Int("drilldown-field-batch-window-ms", 100,
		"Deprecated, no effect: Logs Drilldown field breakdowns are answered exactly, one "+
			"stats_query_range call each. Accepted so existing command lines keep working")
	drilldownFieldBatchMaxFields := fs.Int("drilldown-field-batch-max-fields", 6,
		"Deprecated, no effect: see -drilldown-field-batch-window-ms. Accepted so existing command lines keep working")
	statsQueryRangeInterQueryDelayMs := fs.Int("stats-query-range-inter-query-delay-ms", 200,
		"minimum pause in ms between consecutive individual VL stats_query_range calls: "+
			"the semaphore slot is held for this duration after each call completes, "+
			"spreading the drilldown burst over time and reducing VL CPU spikes (0 disables)")

	// Go runtime tuning
	goMemLimitBytes := fs.Int64("go-mem-limit", 0, "Explicit GOMEMLIMIT in bytes. Overrides -go-mem-limit-percent. 0 = use percentage or GOMEMLIMIT env var.")
	goMemLimitPercent := fs.Int("go-mem-limit-percent", 85, "Percentage of the detected container memory limit (cgroups) to set as GOMEMLIMIT. 0 disables auto-detection. Ignored when GOMEMLIMIT env var or -go-mem-limit is set.")
	gcPercent := fs.Int("go-gc-percent", 200, "GOGC target percentage. Higher values reduce GC frequency at the cost of higher peak RSS. Set to -1 to use Go runtime default (100). Ignored when GOGC env var is already set.")

	// Loki-style auth / instrumentation controls
	authEnabled := fs.Bool("auth.enabled", false, "Require X-Scope-OrgID on query requests. When false, requests without a tenant header use the backend default tenant. With tenancy turned off (-tenant.numeric-passthrough=false and no -auth.enabled, -require-tenant-header, -tenant-map, -tenant-map-file or -tenant-label) the header is ignored and every request reads the backend default tenant, as in Loki's single-tenant mode (auth_enabled: false).")
	requireTenantHeader := fs.Bool("require-tenant-header", false, "Reject requests missing X-Scope-OrgID with HTTP 401. Independent of -auth.enabled; use when you want tenant enforcement without full auth.")
	registerInstrumentation := fs.Bool("server.register-instrumentation", false, "Register instrumentation handlers such as /metrics. Default false (BREAKING in v1.56.0; was true). Set true and optionally pair with --metrics-listen for a dedicated scrape port. The Helm chart sets this to true automatically so ServiceMonitor scrapes keep working without operator action.")
	enablePprof := fs.Bool("server.enable-pprof", false, "Expose /debug/pprof/* handlers")
	enableQueryAnalytics := fs.Bool("server.enable-query-analytics", false, "Enable detailed query analytics and /debug/queries (legacy alias)")
	queryAnalyticsMode := fs.String("server.query-analytics-mode", "off", "Query analytics: off, basic (aggregate counters only), detailed (also keep query history and expose /debug/queries)")
	adminAuthToken := fs.String("server.admin-auth-token", "", "Bearer token required for admin/debug endpoints when set. When neither this flag nor -server.admin-auth-token-file is given, read from the ADMIN_AUTH_TOKEN environment variable. A flag value is readable in the process command line")
	adminAuthTokenFile := fs.String("server.admin-auth-token-file", "", "File holding the -server.admin-auth-token value, read once at startup")
	authUsersFile := fs.String("server.auth-users-file", "", "Caller authentication: path of a YAML users file (users: [{name, password_hash (bcrypt) or token_sha256 (hex SHA-256 of a bearer token), tenant (optional pin)}]). Set, every route on every listener except /ready, /health, /healthz, /alive, /livez, /metrics and the /_cache/* peer routes (-peer-auth-token) needs Authorization: Basic or Bearer, and a missing or wrong credential gets 401 with WWW-Authenticate (a difference from Loki, which has no caller authentication). A missing, empty or invalid file stops the start; the file is re-read every -server.auth-users-reload-interval and a bad version keeps the last good users. A user with a tenant may only send that X-Scope-OrgID (none sends it for them). The credential is removed before VictoriaLogs unless -forward-authorization is set; admin and delete tokens then go in X-Admin-Token and X-Delete-Token. Empty: no caller authentication")
	authUsersReloadInterval := fs.Duration("server.auth-users-reload-interval", 30*time.Second, "How often -server.auth-users-file is re-read; a changed file that parses replaces the users (verified credentials are verified again), one that does not keeps the last good users and is reported (log, loki_vl_proxy_auth_users_reload_failures_total). 0 reads it at start only")
	authCacheTTL := fs.Duration("server.auth-cache-ttl", 5*time.Minute, "How long a verified Basic credential skips bcrypt (keyed by an HMAC with a per-process random key, so no password is kept); a refused one is refused without bcrypt for at most a minute. Grafana sends the same credential on every request, so this keeps bcrypt off the request path. 0 verifies every request with bcrypt")
	authMaxConcurrentVerifications := fs.Int("server.auth-max-concurrent-verifications", 4, "Most bcrypt password verifications in flight at once, so a flood of wrong passwords costs at most this many cores; cached credentials never wait for a slot. A request that waits a second for a slot gets 429 too many outstanding requests")
	tailAllowedOrigins := fs.String("tail.allowed-origins", "", "Comma-separated WebSocket Origin allowlist for /loki/api/v1/tail. Empty denies browser origins.")
	tailMode := fs.String("tail.mode", "auto", "Tail streaming mode: auto (native with synthetic fallback), native, or synthetic")
	tailBackendRetryWindow := fs.Duration("tail.backend-retry-window", 30*time.Second, "How long a live tail keeps its websocket open while VictoriaLogs fails for a reason a retry can fix (connection refused or reset, a timeout, a stream that ends or breaks, a 429 or 5xx answer): the proxy reopens the stream, or polls again, with a jittered backoff from 250 ms up to 5 s, and resumes from the last line sent without repeating or skipping one. Past the window, and at once for a failure no retry fixes (a malformed or oversize row, a 4xx VictoriaLogs answer), the tail closes with 1011 and Loki's text. 0 closes on the first failure.")
	tailSettleDelay := fs.Duration("tail.settle-delay", 5*time.Second, "How far behind now a live tail reads, so a line VictoriaLogs makes searchable out of order is still delivered: the native and auto tails send it as VictoriaLogs' tail offset (lines arrive about this long after they are written), and the polled tail reads this span again on every poll and drops the lines it already sent. VictoriaLogs makes a row searchable when its rows-buffer shard flushes (about 1 s on a single node) and its live tail skips a row older than the newest of its stream already sent, so a shorter delay can lose lines: 1-2 s covers one single-node buffer flush, not client batching or a cluster vlinsert hop. 0 reads up to now.")
	statsMemoryMaxParts := fs.Int("stats-memory-max-parts", 0, "Maximum bucket ranges per stats read after a gateway reports a fixed VictoriaLogs pipe memory limit. 0 disables recovery. 2 to 16 reads smaller ranges sequentially without changing the step, with at most twice the limit minus two additional reads before transport retries")
	backendRetryAttempts := fs.Int("backend-retry-attempts", proxy.DefaultBackendRetryAttempts, "How many times a VictoriaLogs read that fails for a reason a retry can fix is sent again before the client gets an error: a connection refused or reset, or closed before any answer, and a 429, 502, 503 or 504 answer (a full select queue, a node restarting, a proxy in front that lost its backend). A 502 reporting a fixed pipe memory limit is not retried. The wait doubles from 200 ms to 2 s with jitter and honours Retry-After; nothing is repeated once an answer body was read, after a timeout, a client cancel, with the circuit breaker not closed, or past the request deadline. The error a client gets after the last try is the one it gets without retries. 0 sends every read once")
	backendRetryMaxWait := fs.Duration("backend-retry-max-wait", proxy.DefaultBackendRetryMaxWait, "The longest one VictoriaLogs call waits, in total, between its tries (-backend-retry-attempts); a try that would not fit, or a Retry-After beyond it, ends the retries and returns the last answer. 0 disables retries")
	backendRetryBudgetRatio := fs.Float64("backend-retry-budget-ratio", proxy.DefaultBackendRetryBudgetRatio, "Retries a replica earns per VictoriaLogs call, so a sustained failure is retried for at most that fraction of the calls (plus a burst of 20 for a quiet replica) and retries cannot multiply the load on an overloaded VictoriaLogs. Must be between 0 and 1; 0 leaves only the burst")
	metricsMaxTenants := fs.Int("metrics.max-tenants", 256, "Maximum unique tenant labels retained in exported metrics before collapsing into __overflow__")
	metricsMaxClients := fs.Int("metrics.max-clients", 256, "Maximum unique client labels retained in exported metrics before collapsing into __overflow__")
	metricsTrustProxyHeaders := fs.Bool("metrics.trust-proxy-headers", false, "Trust X-Grafana-User and X-Forwarded-For when deriving per-client metrics labels")
	metricsExportSensitiveLabels := fs.Bool("metrics.export-sensitive-labels", false, "Export per-tenant and per-client identity metrics on /metrics and OTLP")
	metricsDurationBuckets := fs.String("metrics.duration-buckets", "", "Comma-separated upper bounds, in seconds, of the duration histograms on /metrics and OTLP (request, backend, tenant and client request duration, request phase, internal operation and query_range window durations): finite numbers above zero in ascending order, at most 32; +Inf is added. Empty uses 0.001,0.005,0.01,0.025,0.05,0.1,0.25,0.5,1,2.5,5,10,15,20,30,45,60,90,120. Each bound adds one series to every duration histogram series")
	metricsMaxConcurrency := fs.Int("server.metrics-max-concurrency", 1, "Maximum concurrent /metrics scrapes served at once (0 disables the cap)")

	// Label translation
	labelStyle := fs.String("label-style", "underscores", `Label name translation mode:
  passthrough  - no translation, pass VL field names as-is (use when VL stores underscores)
  underscores  - convert dots to underscores (use when VL stores OTel-style dotted names like service.name)`)
	metadataFieldMode := fs.String("metadata-field-mode", "translated", `Field exposure mode for detected_fields and structured metadata:
  native      - expose VictoriaLogs field names as-is
  translated  - expose only Loki-compatible translated aliases
  hybrid      - expose both native VL field names and translated aliases when they differ`)
	translateOTel := fs.Bool("translate-otel-attributes", true, "Translate known OTel semantic convention labels from underscore to dotted form in upstream queries (set false to preserve client label names)")
	fieldMappingJSON := fs.String("field-mapping", "", `JSON custom field mappings: [{"vl_field":"service.name","loki_label":"service_name"}]`)
	fieldValueTranslation := fs.String("field-value-translation", "", `JSON table of field value translations: for a VictoriaLogs field, the canonical value of each alias, applied to the values of the stream selector matchers and early label filters of a query before any handler reads it: [{"vl_field":"deployment.environment","classes":[{"canonical":"prod","aliases":["production","prd"]}]}]. An alias becomes its canonical value (one value in, one value out; the match is never widened); a canonical value or a value in no class is left as sent. = and != translate by value, =~ and !~ only a plain alternation of literals (production|staging). Stored data is not changed: normalize at ingest where you can, and use this for clients that still send the old spelling. Empty (default): no translation`)
	fieldMappingLabelMode := fs.String("field-mapping-label-mode", "", "Names of -field-mapping fields in label listings, stream and series labels, structured metadata and detected fields. Empty (default): one name per field, the loki_label of its last mapping. original: the field's own name, formatted by -label-style and -metadata-field-mode, no alias. alias: the aliases only (the loki_labels that differ from the -label-style name; a field without one under its own name). both: the own names and the aliases. Queries and /label/{name}/values accept every name in every mode")
	streamFieldsCSV := fs.String("stream-fields", "", `Comma-separated VL _stream_fields labels for stream selector optimization (e.g., "app,env,namespace")`)
	extraLabelFieldsCSV := fs.String("extra-label-fields", "", `Comma-separated additional VL field names exposed on /labels and eligible for alias resolution (for example "host.id,custom.stage.name")`)
	logOrderMetadata := fs.Bool("log-order-metadata", false, "Order complete categorized ties by their distinct full labels and cache validated permutations")
	logOrderHistoryMaxPages := fs.Int("log-order-history-max-pages", 16, "Maximum page equivalents in one historical verification read (defaults to 65 for archive or JSON positions, subject to row and tenant caps, 0 or 1 disables the read)")
	logOrderHistory := fs.Bool("log-order-history", false, "Select a deterministic page from verified complete historical log ties (implies log-order-metadata)")
	logOrderArchive := fs.String("log-order-archive", "", "Read-only ordered JSONL export for verified historical groups")
	logOrderArchiveSHA256 := fs.String("log-order-archive-sha256", "", "Required SHA-256 from the sender manifest when using -log-order-archive")
	logOrderJSONField := fs.String("log-order-json-field", "", "Trusted position key in historical JSON log messages")
	logOrderMetricSince := fs.String("log-order-metric-since", "", "Earliest possible event time of JSON positions for first/last metric probes (RFC3339, inclusive)")
	logOrderSourceField := fs.String("log-order-source-field", "", "Trusted source position in structured metadata for historical page membership (requires log-order-history)")
	logOrderIndexField := fs.String("log-order-index-field", "", "Observe numeric log order for complete ties in the index store without changing responses")
	labelValuesIndexedCache := fs.Bool("label-values-indexed-cache", false, "Enable indexed browse cache for /loki/api/v1/label/{name}/values (hot subset first for empty-query requests)")
	labelValuesHotLimit := fs.Int("label-values-hot-limit", 200, "Default number of label values returned for empty-query browse requests when indexed cache is enabled")
	labelValuesIndexMaxEntries := fs.Int("label-values-index-max-entries", 200000, "Maximum indexed values retained per tenant+label when indexed label-values cache is enabled")
	labelValuesIndexPersistPath := fs.String("label-values-index-persist-path", "", "Path to persisted label-values index snapshot JSON file. Empty disables persistence.")
	labelValuesIndexPersistInterval := fs.Duration("label-values-index-persist-interval", 30*time.Second, "How often to persist the in-memory label-values index snapshot to disk")
	labelValuesIndexStartupStale := fs.Duration("label-values-index-startup-stale-threshold", 60*time.Second, "Treat on-disk label-values index snapshot older than this as stale and warm from peers before serving")
	labelValuesIndexPeerWarmTimeout := fs.Duration("label-values-index-startup-peer-warm-timeout", 5*time.Second, "Maximum time to wait for startup label-values index warm from peers when disk snapshot is stale or missing")
	patternsPersistPath := fs.String("patterns-persist-path", "", "Path to persisted patterns snapshot JSON file. Empty disables persistence.")
	patternsPersistInterval := fs.Duration("patterns-persist-interval", 30*time.Second, "How often to persist in-memory patterns snapshots to disk")
	patternsStartupStale := fs.Duration("patterns-startup-stale-threshold", 60*time.Second, "Treat on-disk patterns snapshot older than this as stale and warm from peers before serving")
	patternsPeerWarmTimeout := fs.Duration("patterns-startup-peer-warm-timeout", 5*time.Second, "Maximum time to wait for startup patterns snapshot warm from peers")
	allowGlobalTenant := fs.Bool("tenant.allow-global", false, "Allow X-Scope-OrgID \"*\" to bypass AccountID/ProjectID scoping and use the backend default tenant. With -tenant-label or with -tenant.numeric-passthrough=false it also admits the default aliases 0, fake and default and a missing org without a tenant filter or tenant map entry")
	tenantNumericPassthrough := fs.Bool("tenant.numeric-passthrough", false, "Route an X-Scope-OrgID that is a canonical decimal number (digits only, no sign, no leading zeros, at most 4294967295) to the VictoriaLogs account of that number. A number spelled any other way (007, 00, +7, -1) or above 4294967295 is refused with 403 unknown tenant unless -tenant-map lists it exactly, because Loki keeps 007 and 7 as different tenants. Tenancy is off by default: with this flag unset and none of -auth.enabled, -require-tenant-header, -tenant-map, -tenant-map-file or -tenant-label (or their TENANT_MAP, TENANT_MAP_FILE, TENANT_LABEL environment forms), X-Scope-OrgID is ignored and every request reads the backend default tenant, as in Loki's single-tenant mode (auth_enabled: false). Set true to route numeric org IDs with no other tenant setting. Left unset next to another tenant setting, it stays on as before. Set false explicitly for strict routing: only orgs listed in -tenant-map are routed and every other numeric org gets 403; the default aliases 0, fake and default and a missing X-Scope-OrgID are then refused like the wildcard unless -tenant.allow-global is set or the tenant map lists them (no entry admits a missing org). Has no effect with -tenant-label")

	// Cold storage backend (Victoria Lakehouse)
	coldBackendURL := fs.String("cold-backend", "", "Cold storage backend URL (Victoria Lakehouse); a path is kept as a prefix. Empty disables cold routing.")
	coldBackendBoundary := fs.Duration("cold-boundary", 7*24*time.Hour, "Data older than this boundary routes to cold backend")
	coldBackendOverlap := fs.Duration("cold-overlap", time.Hour, "Overlap window around cold boundary where both hot and cold are queried")
	coldBackendEnabled := fs.Bool("cold-enabled", false, "Enable cold storage backend routing")
	coldBackendManifestRefresh := fs.Duration("cold-manifest-refresh", 5*time.Minute, "How often to refresh cold backend manifest range")
	coldBackendTimeout := fs.Duration("cold-timeout", 30*time.Second, "Timeout for cold backend requests")

	// Peer cache (fleet distribution)
	peerSelf := fs.String("peer-self", "", `This instance's address for peer cache (e.g., "10.0.0.1:3100"). Empty disables peer cache.`)
	peerSelfAZ := fs.String("peer-self-az", "", `This instance's availability zone (e.g., "us-east-1a"). When set, same-AZ peers are preferred for cache fetches to minimise cross-AZ traffic.`)
	peerDiscovery := fs.String("peer-discovery", "", `Peer discovery mode: "dns" (headless A-record), "srv" (DNS SRV), "http" (JSON endpoint), or "static" (comma-separated list)`)
	peerDNS := fs.String("peer-dns", "", `Headless service DNS name for "dns" discovery (e.g., "proxy-headless.ns.svc.cluster.local")`)
	peerSRV := fs.String("peer-srv", "", `Full SRV record name for "srv" discovery (e.g., "_loki-vl-proxy._tcp.proxy-headless.ns.svc.cluster.local")`)
	peerHTTPURL := fs.String("peer-http-url", "", `URL returning a JSON peer list for "http" discovery. Supported formats: simple array, {"peers":[...]}, Prometheus HTTP SD, Consul catalog API`)
	peerStatic := fs.String("peer-static", "", `Static peer list for "static" discovery (e.g., "10.0.0.1:3100,10.0.0.2:3100")`)
	peerTimeout := fs.Duration("peer-timeout", 2*time.Second, "Timeout for peer-cache fetch requests to owner peers")
	peerReadHedgeMaxDelay := fs.Duration("peer-read-hedge-max-delay", 200*time.Millisecond, "Longest a peer-cache read waits on one replica's response headers before it also asks the key's next replica or, with none left, goes on as a miss (VictoriaLogs or a local compute) while that call finishes in the background, where its -peer-timeout still suspends a paused peer. The delay used is twice the p99 of the measured peer header latencies, at least 5ms and at most this value and half of -peer-timeout. 0 turns hedging off: a read waits up to -peer-timeout on each replica.")
	peerBulkServeMaxStreams := fs.Int("peer-bulk-serve-max-streams", cache.DefaultPeerBulkServeMaxStreams, "Peer bulk restore streams (a replica that starts with an empty disk pulling its entries, -cache-startup-peer-restore) this replica serves at once; a request beyond them is answered 429 at once and the requester asks again. 0 serves none: restoring peers skip this replica")
	peerBulkServeMaxBytesPerSecond := fs.Int64("peer-bulk-serve-max-bytes-per-second", cache.DefaultPeerBulkServeMaxBytesPerSecond, "Ceiling of the bytes per second all peer bulk restore streams this replica serves send together (records as stored, compressed when the disk cache compresses). The streams run at a lower priority than every query and peer read: they start at 2 MiB/s, grow while the replica shows no pressure (scheduler latency, CPU, GC, memory, query, peer and disk latency, network) and halve or pause when it does. 0 sets no ceiling")
	peerBulkServeMaxPause := fs.Duration("peer-bulk-serve-max-pause", cache.DefaultPeerBulkServeMaxPause, "Longest a peer bulk restore stream this replica serves stays paused under severe pressure before it ends (outcome throttled); the restoring replica keeps what it received")
	peerAuthToken := fs.String("peer-auth-token", "", "Shared token required on /_cache/get and /_cache/set peer-cache requests when set. When neither this flag nor -peer-auth-token-file is given, read from the PEER_AUTH_TOKEN environment variable. A flag value is readable in the process command line")
	peerAuthTokenFile := fs.String("peer-auth-token-file", "", "File holding the -peer-auth-token value, read once at startup")
	cacheKeySecret := fs.String("cache-key-secret", "", "Secret keying the digests of credentials in cache keys (forwarded Authorization headers and cookies, -backend-basic-auth), so cache keys stored on disk, in snapshots or on peers cannot be used to test credential guesses. Set the same value on every replica to share credential-scoped cache entries across replicas and restarts. Empty: a key derived from -peer-auth-token, else a random key per process (credential-scoped entries are then not reused after a restart or by other replicas). When neither this flag nor -cache-key-secret-file is given, read from the CACHE_KEY_SECRET environment variable. A flag value is readable in the process command line")
	cacheKeySecretFile := fs.String("cache-key-secret-file", "", "File holding the -cache-key-secret value, read once at startup")
	peerInsecureIPAllowlist := fs.Bool("peer-insecure-ip-allowlist", false, "When true, allow peer cache requests based on source IP membership alone (legacy behavior). Default false: a shared --peer-auth-token is required when peer discovery is configured.")
	peerWriteThrough := fs.Bool("peer-write-through", true, "Push cache writes from non-owner peers to owner peers for warmer distributed cache under skewed traffic")
	peerReplicationFactor := fs.Int("peer-replication-factor", 2, "Replicas of every peer-cache key, owner included: the key's owner on the peer ring and the next distinct peers clockwise (1-5). Write-through writes are pushed to every replica, which keeps the copy in memory and on disk and never pushes it on; a lookup that misses memory and disk asks the replicas in ring order, so a replica that lost its disk, or whose owner is down, gets the key from another replica instead of recomputing it. Each extra replica adds one push per write-through write and the copies' memory and disk on the peers. 1 keeps one copy on the owner.")
	peerPushBufferMaxEntries := fs.Int("peer-push-buffer-max-entries", 8192, "Pushes to replicas kept per proxy, across all peers, while a peer cannot take them (its breaker is open, it is still starting, the push queue is full or the push failed); they are replayed once the peer answers, slowly first, the newest value per key. Above the bound the oldest push of the largest backlog is dropped and counted. 0 turns buffering off: such pushes are dropped.")
	peerPushBufferMaxBytes := fs.Int64("peer-push-buffer-max-bytes", 32<<20, "Bytes of the values in the peer push buffer (-peer-push-buffer-max-entries), across all peers. 0 turns buffering off.")
	peerWriteThroughMinTTL := fs.Duration("peer-write-through-min-ttl", 30*time.Second, "Minimum TTL eligible for peer owner write-through pushes. Empty label and label-value answers are cached for max(30s, this, -disk-cache-min-ttl) so they replace older non-empty copies")
	peerHotReadAheadEnabled := fs.Bool("peer-hot-read-ahead-enabled", false, "Enable bounded hot read-ahead from peer hot index to prewarm local shadows")
	peerHotReadAheadInterval := fs.Duration("peer-hot-read-ahead-interval", 30*time.Second, "Base interval for periodic peer hot read-ahead pulls")
	peerHotReadAheadJitter := fs.Duration("peer-hot-read-ahead-jitter", 5*time.Second, "Random jitter added to peer hot read-ahead interval")
	peerHotReadAheadTopN := fs.Int("peer-hot-read-ahead-top-n", 256, "Number of top hot keys requested from each peer hot index")
	peerHotReadAheadMaxKeysPerInterval := fs.Int("peer-hot-read-ahead-max-keys-per-interval", 64, "Maximum number of hot keys prefetched per interval")
	peerHotReadAheadMaxBytesPerInterval := fs.Int64("peer-hot-read-ahead-max-bytes-per-interval", 8<<20, "Maximum bytes prefetched per interval")
	peerHotReadAheadMaxConcurrency := fs.Int("peer-hot-read-ahead-max-concurrency", 4, "Maximum concurrent hot-index and prefetch peer operations")
	peerHotReadAheadMinTTL := fs.Duration("peer-hot-read-ahead-min-ttl", 30*time.Second, "Minimum remaining TTL required for hot read-ahead candidates")
	peerHotReadAheadMaxObjectBytes := fs.Int("peer-hot-read-ahead-max-object-bytes", 256<<10, "Maximum object size eligible for hot read-ahead")
	peerHotReadAheadTenantFairShare := fs.Int("peer-hot-read-ahead-tenant-fair-share", 50, "Maximum per-tenant share (percent) of key budget in fairness pass")
	peerHotReadAheadErrorBackoff := fs.Duration("peer-hot-read-ahead-error-backoff", 15*time.Second, "Base read-ahead cooldown applied after peer/index errors")

	// Secrets and the answer cache TTLs are resolved here, before any check
	// or component reads them.
	explicitFlags, answerTTLs, err := parseFlagsSecretsAndAnswerTTLs(fs, args, getenv, []secretFlag{
		{name: "peer-auth-token", value: peerAuthToken, file: peerAuthTokenFile, env: "PEER_AUTH_TOKEN"},
		{name: "cache-key-secret", value: cacheKeySecret, file: cacheKeySecretFile, env: "CACHE_KEY_SECRET"},
		{name: "server.admin-auth-token", value: adminAuthToken, file: adminAuthTokenFile, env: "ADMIN_AUTH_TOKEN"},
		{name: "delete-api-auth-token", value: deleteAPIAuthToken, file: deleteAPIAuthTokenFile, env: "DELETE_API_AUTH_TOKEN"},
		{name: "backend-basic-auth", value: backendBasicAuth, file: backendBasicAuthFile, env: "BACKEND_BASIC_AUTH"},
		{name: "backend-version-basic-auth", value: backendVersionBasicAuth, file: backendVersionBasicAuthFile, env: "BACKEND_VERSION_BASIC_AUTH"},
	})
	if err != nil {
		return err
	}

	*logOrderHistoryMaxPages = resolveLogOrderPages(*logOrderHistoryMaxPages, explicitFlags["log-order-history-max-pages"], *logOrderArchive, *logOrderJSONField)

	resolvedResponseCompression, err := resolveResponseCompression(*responseCompression, *enableGzip)
	if err != nil {
		return err
	}
	if *responseCompressionMinBytes < 0 {
		return fmt.Errorf("invalid -response-compression-min-bytes: must be >= 0")
	}
	if err := validateCacheHandoverFlags(*cacheShutdownFlushTimeout, *cacheStartupWarmBytes, *cacheStartupWarmTimeout); err != nil {
		return err
	}
	if *patternsScope != "stream" && *patternsScope != "selector" {
		return fmt.Errorf("invalid -patterns-scope: %q (must be 'stream' or 'selector')", *patternsScope)
	}
	resolvedBackendCompression, err := normalizeCompressionSetting(*backendCompression)
	if err != nil {
		return fmt.Errorf("invalid -backend-compression: %w", err)
	}

	envCfg := applyEnvOverrides(envConfig{
		listenAddr:        *listenAddr,
		backendURL:        *backendURL,
		rulerBackendURL:   *rulerBackendURL,
		alertsBackendURL:  *alertsBackendURL,
		procRoot:          *procRoot,
		hostProcRoot:      *hostProcRoot,
		tenantMapJSON:     *tenantMapJSON,
		tenantMapFile:     *tenantMapFile,
		tenantLimitsAllow: *tenantLimitsAllowPublish,
		tenantDefaultJSON: *tenantDefaultLimitsJSON,
		tenantLimitsJSON:  *tenantLimitsJSON,
		otlpEndpoint:      *otlpEndpoint,
		otlpCompression:   *otlpCompression,
		otlpHeaders:       *otlpHeaders,
		labelStyle:        *labelStyle,
		fieldMappingJSON:  *fieldMappingJSON,
		fieldValueJSON:    *fieldValueTranslation,
		labelMappingMode:  *fieldMappingLabelMode,
		metadataFieldMode: *metadataFieldMode,
		translateOTel:     translateOTel,
		extraLabelFields:  *extraLabelFieldsCSV,
		serviceName:       *otelServiceName,
		serviceNamespace:  *otelServiceNamespace,
		serviceInstanceID: *otelServiceInstanceID,
		deploymentEnv:     *deploymentEnvironment,
	}, getenv)

	if v := getenv("FORWARD_TENANT_HEADER"); v != "" {
		b, err := strconv.ParseBool(v)
		if err == nil {
			*forwardTenantHeader = b
		}
	}
	if v := getenv("TENANT_LABEL"); v != "" && *tenantLabel == "" {
		*tenantLabel = v
	}
	numericPassthrough, err := resolveTenancy(tenancySettings{
		numericPassthrough: *tenantNumericPassthrough, numericPassthroughExplicit: explicitFlags["tenant.numeric-passthrough"],
		authEnabled: *authEnabled, requireTenantHeader: *requireTenantHeader,
		tenantMapJSON: envCfg.tenantMapJSON, tenantMapFile: envCfg.tenantMapFile, tenantLabel: *tenantLabel,
		tenantLimitsJSON: envCfg.tenantLimitsJSON,
	})
	if err != nil {
		return err
	}

	detailedAnalytics, analyticsErr := resolveQueryAnalytics(*queryAnalyticsMode, *enableQueryAnalytics, explicitFlags)
	adminTarget := resolveAdminTarget(envCfg.listenAddr, *adminListen, *adminAuthToken)
	tracing := proxy.TraceConfig{Endpoint: *traceEndpoint, Rate: *traceRate, ServiceName: envCfg.serviceName}
	if err := errors.Join(
		analyticsErr,
		validateAdminExposure(adminTarget, *registerInstrumentation, *enablePprof, detailedAnalytics, *adminAuthToken),
		tracing.Validate(),
	); err != nil {
		return err
	}
	if err := validatePeerAuth(*peerDiscovery, *peerStatic, *peerAuthToken, *peerInsecureIPAllowlist); err != nil {
		return err
	}
	if err := validateDeleteFlags(*deleteAPIEnabled, *deleteAPIAuthToken, *deleteTombstoneSyncInterval, *deleteTombstoneMaxAge); err != nil {
		return err
	}
	if err := validateMetricsListen(*metricsListen, *registerInstrumentation); err != nil {
		return err
	}
	if err := validateServerTLS(*tlsCertFile, *tlsKeyFile, *tlsClientCAFile, *tlsRequireClientCert); err != nil {
		return err
	}

	logResult := buildLogger(logWriter, loggerConfig{
		level:                 *logLevel,
		serviceName:           envCfg.serviceName,
		serviceNamespace:      envCfg.serviceNamespace,
		serviceVersion:        version,
		serviceInstanceID:     envCfg.serviceInstanceID,
		deploymentEnvironment: envCfg.deploymentEnv,
		buffered:              *logBuffered,
	})
	logger := logResult.logger
	memlimit.Apply(*goMemLimitBytes, *goMemLimitPercent, *gcPercent, logger)
	if *enablePprof {
		runtime.SetMutexProfileFraction(5)
		runtime.SetBlockProfileRate(1000)
	}
	// Wire host-scope /proc root. When the operator explicitly passes
	// --host-proc-root on the command line (tracked via fs.Visit above), its
	// value wins verbatim — including an explicit --host-proc-root=/proc that
	// must override any legacy --proc-root=/host/proc. Otherwise, if the
	// legacy --proc-root flag was set to a non-default value (e.g.
	// /host/proc), use it as a back-compat seed so existing chart configs
	// that only pass --proc-root keep working.
	resolvedHostProcRoot := resolveHostProcRoot(envCfg.hostProcRoot, envCfg.procRoot, explicitFlags["host-proc-root"])
	metrics.SetHostProcRoot(resolvedHostProcRoot)
	logSystemMetricsStartup(logger)

	fatal := func(msg string, args ...any) {
		logger.Error(msg, args...)
		os.Exit(1)
	}

	runtime, err := buildRuntimeFn(runtimeOptions{
		cacheTTL:                 *cacheTTL,
		cacheMax:                 *cacheMax,
		cacheMaxBytes:            *cacheMaxBytes,
		cacheDisabled:            *cacheDisabled,
		cacheRetention:           cache.RetentionPolicy{ProtectPercent: *cacheReuseProtectionPercent, DemoteOnEvict: *cacheDemoteOnEvict},
		cacheSizingSignals:       *cacheSizingSignals,
		compatCacheEnabled:       *compatCacheEnabled && !*cacheDisabled,
		compatCacheMaxPercent:    *compatCacheMaxPercent,
		indexStoreMaxDiskBytes:   *indexStoreMaxDiskBytes,
		indexStoreMemoryBytes:    *indexStoreMemoryBytes,
		indexStoreTenantMaxBytes: *indexStoreTenantMaxBytes,
		diskCfg: cache.DiskCacheConfig{
			Path:           *diskCachePath,
			Compression:    *diskCacheCompress,
			Codec:          *diskCacheCodec,
			FlushBytes:     *diskCacheFlushBytes,
			MaxBufferBytes: *diskCacheMaxBufferBytes,
			MaxEntries:     *diskCacheMaxEntries,
			MaxIndexBytes:  *diskCacheMaxIndexBytes,
			FlushSize:      *diskCacheFlushSize,
			FlushInterval:  *diskCacheFlushInterval,
			MinTTL:         *diskCacheMinTTL,
			MaxBytes:       *diskCacheMaxBytes,

			RebuildReadahead: *diskCacheRebuildReadahead,
		},
		proxyCfg: proxyRuntimeConfig{
			backendURL:                          envCfg.backendURL,
			rulerBackendURL:                     envCfg.rulerBackendURL,
			alertsBackendURL:                    envCfg.alertsBackendURL,
			logLevel:                            *logLevel,
			maxConcurrent:                       *maxConcurrent,
			ratePerSecond:                       *rateLimitPerSecond,
			rateBurst:                           *rateLimitBurst,
			tenantMapJSON:                       envCfg.tenantMapJSON,
			tenantMapFile:                       envCfg.tenantMapFile,
			tenantMapReloadInterval:             *tenantMapReloadInterval,
			tenantLabel:                         *tenantLabel,
			forwardTenantHeader:                 *forwardTenantHeader,
			tenantLimitsAllowPublish:            envCfg.tenantLimitsAllow,
			tenantDefaultLimitsJSON:             envCfg.tenantDefaultJSON,
			tenantLimitsJSON:                    envCfg.tenantLimitsJSON,
			maxLines:                            *maxLines,
			rangeMetricRowLimit:                 *rangeMetricRowLimit,
			orderedJSONMetricMaxBytes:           *orderedJSONMetricMaxBytes,
			orderedJSONMetricMaxSamples:         *orderedJSONMetricMaxSamples,
			labelFilterRefillMaxPages:           *labelFilterRefillMaxPages,
			backendTimeout:                      *backendTimeout,
			cbFailThreshold:                     *cbFailThreshold,
			cbOpenDuration:                      *cbOpenDuration,
			cbWindowDuration:                    *cbWindowDuration,
			backendMinVersion:                   *backendMinVersion,
			backendAllowUnsupportedVersion:      *backendAllowUnsupportedVersion,
			backendVersionCheckTimeout:          *backendVersionCheckTimeout,
			backendVersionStrict:                *backendVersionStrict,
			backendVersionURL:                   *backendVersionURL,
			backendVersionBasicAuth:             *backendVersionBasicAuth,
			backendVersion:                      *backendVersion,
			backendVersionReprobeInterval:       *backendVersionReprobeInterval,
			backendFeatureProbes:                *backendFeatureProbes,
			backendBasicAuth:                    *backendBasicAuth,
			backendCompression:                  resolvedBackendCompression,
			clientResponseCompression:           resolvedResponseCompression,
			clientResponseCompressionMinBytes:   *responseCompressionMinBytes,
			backendTLSSkip:                      *backendTLSSkip,
			forwardHeaders:                      *forwardHeaders,
			forwardAuthorization:                *forwardAuthorization,
			forwardCookies:                      *forwardCookies,
			derivedFieldsJSON:                   *derivedFieldsJSON,
			streamResponse:                      *streamResponse,
			emitStructuredMetadata:              *emitStructuredMetadata,
			backendDefaultMsgValue:              *backendDefaultMsgValue,
			jsonLineFieldsAsLineKeys:            *jsonLineFieldsAsLineKeys,
			detectedLevelBodyScan:               *detectedLevelBodyScan,
			serviceNameStreamLabelOnly:          *serviceNameStreamLabelOnly,
			structuredMetadataSeries:            *structuredMetadataSeries,
			streamedAnswerWriteTimeout:          *writeTimeout,
			smSeriesReadRows:                    *smSeriesReadRows,
			serviceNameStreamRoute:              *serviceNameStreamRoute,
			serviceNameRouteMinWindow:           *serviceNameRouteMinWindow,
			serviceNameRouteViolationTTL:        *serviceNameRouteViolationTTL,
			translateShadowSample:               *translateShadowSample,
			queryPlanLowering:                   *queryPlanLowering,
			queryStatsMode:                      *queryStatsMode,
			queryStatsExactMetricBytes:          *queryStatsExactMetricBytes,
			queryStatsExactLogLines:             *queryStatsExactLogLines,
			patternsEnabled:                     *patternsEnabled,
			deleteAPIEnabled:                    *deleteAPIEnabled,
			deleteAPIAuthToken:                  *deleteAPIAuthToken,
			deleteTombstones:                    *deleteTombstones,
			deleteTombstoneSyncInterval:         *deleteTombstoneSyncInterval,
			deleteTombstoneMaxAge:               *deleteTombstoneMaxAge,
			patternsAutodetectFromQueries:       *patternsAutodetectFromQueries,
			patternsCounts:                      *patternsCounts,
			patternsExactMaxLines:               *patternsExactMaxLines,
			patternsStateMaxBytes:               *patternsStateMaxBytes,
			patternsStateStreamIdle:             *patternsStateStreamIdle,
			patternsStateMaxBuildLines:          *patternsStateMaxBuildLines,
			patternsOwnerForwardTimeout:         *patternsOwnerForwardTimeout,
			patternsOwnerForwardMargin:          *patternsOwnerForwardMargin,
			fleetFlight:                         *fleetFlight,
			fleetFlightOwnerTimeout:             *fleetFlightOwnerTimeout,
			fleetFlightMaxJoiners:               *fleetFlightMaxJoiners,
			fleetFlightSourceCheck:              *fleetFlightSourceCheck,
			fleetFlightPeerRate:                 *fleetFlightPeerRate,
			patternsFullRange:                   *patternsFullRange,
			patternsTrainHorizon:                *patternsTrainHorizon,
			patternsLokiRetainFor:               *patternsLokiRetainFor,
			patternsLokiMaxChunkAge:             *patternsLokiMaxChunkAge,
			patternsSelectorScope:               *patternsScope == "selector",
			exactParserSeriesIdentity:           *exactParserSeriesIdentity,
			alignQueriesWithStep:                *alignQueriesWithStep,
			rangeMetricStepMode:                 *rangeMetricStepMode,
			rangeMetricMinStep:                  *rangeMetricMinStep,
			rangeMetricMaxStep:                  *rangeMetricMaxStep,
			rangeMetricStepBudgetBytes:          *rangeMetricStepBudgetBytes,
			rangeMetricMaxPointsPerSeries:       *rangeMetricMaxPointsPerSeries,
			patternsCustomRaw:                   *patternsCustomRaw,
			patternsCustomFile:                  *patternsCustomFile,
			queryRangeWindowing:                 *queryRangeWindowing,
			queryRangeSplitInterval:             *queryRangeSplitInterval,
			queryRangeMaxParallel:               *queryRangeMaxParallel,
			queryRangeAdaptiveParallel:          *queryRangeAdaptiveParallel,
			queryRangeParallelMin:               *queryRangeParallelMin,
			queryRangeParallelMax:               *queryRangeParallelMax,
			queryRangeLatencyTarget:             *queryRangeLatencyTarget,
			queryRangeLatencyBackoff:            *queryRangeLatencyBackoff,
			queryRangeAdaptiveCooldown:          *queryRangeAdaptiveCooldown,
			queryRangeErrorBackoffThreshold:     *queryRangeErrorBackoffThreshold,
			queryRangeFreshness:                 *queryRangeFreshness,
			queryRangeRecentCacheTTL:            *queryRangeRecentCacheTTL,
			queryRangeHistoryTTL:                *queryRangeHistoryTTL,
			queryRangePrefilterIndexStats:       *queryRangePrefilterIndexStats,
			queryRangePrefilterMinWindows:       *queryRangePrefilterMinWindows,
			queryRangeSpanMax:                   *queryRangeSpanMax,
			queryRangeStreamAwareBatching:       *queryRangeStreamAwareBatching,
			queryRangeExpensiveHitThreshold:     *queryRangeExpensiveHitThreshold,
			queryRangeExpensiveMaxParallel:      *queryRangeExpensiveMaxParallel,
			queryRangeAlignWindows:              *queryRangeAlignWindows,
			queryRangeExtentCache:               *queryRangeExtentCache,
			queryRangeExtentCacheTTL:            *queryRangeExtentCacheTTL,
			parseRiskProbeCacheTTL:              *parseRiskProbeCacheTTL,
			parseRiskProbeSettle:                *parseRiskProbeSettle,
			queryRangeWindowTimeout:             *queryRangeWindowTimeout,
			queryRangePartialResponses:          *queryRangePartialResponses,
			queryRangeBackgroundWarm:            *queryRangeBackgroundWarm,
			queryRangeBackgroundWarmMaxWindows:  *queryRangeBackgroundWarmMaxWindows,
			recentTailRefreshEnabled:            *recentTailRefreshEnabled,
			recentTailRefreshWindow:             *recentTailRefreshWindow,
			recentTailRefreshMaxStaleness:       *recentTailRefreshMaxStaleness,
			authEnabled:                         *authEnabled,
			requireTenantHeader:                 *requireTenantHeader,
			allowGlobalTenant:                   *allowGlobalTenant,
			strictTenantRouting:                 !numericPassthrough,
			registerInstrumentation:             registerInstrumentation,
			enablePprof:                         *enablePprof,
			enableQueryAnalytics:                detailedAnalytics,
			basicQueryAnalytics:                 *queryAnalyticsMode == "basic",
			tracing:                             tracing,
			adminAuthToken:                      *adminAuthToken,
			tailAllowedOrigins:                  *tailAllowedOrigins,
			tailMode:                            *tailMode,
			tailBackendRetryWindow:              *tailBackendRetryWindow,
			tailSettleDelay:                     *tailSettleDelay,
			statsMemoryMaxParts:                 *statsMemoryMaxParts,
			backendRetryAttempts:                *backendRetryAttempts,
			backendRetryMaxWait:                 *backendRetryMaxWait,
			backendRetryBudgetRatio:             *backendRetryBudgetRatio,
			metricsMaxTenants:                   *metricsMaxTenants,
			metricsMaxClients:                   *metricsMaxClients,
			metricsTrustProxyHeaders:            *metricsTrustProxyHeaders,
			metricsExportSensitiveLabels:        *metricsExportSensitiveLabels,
			metricsMaxConcurrency:               *metricsMaxConcurrency,
			metricsDurationBuckets:              *metricsDurationBuckets,
			logRequestSampleRate:                *logRequestSampleRate,
			logBuffered:                         *logBuffered,
			logStatsInterval:                    *logStatsInterval,
			logRateThreshold:                    *logRateThreshold,
			labelCacheTTL:                       *labelsCacheTTL,
			answerCacheTTLs:                     answerTTLs.ttls,
			answerCacheSettledTTLs:              answerTTLs.settled,
			answerCacheSettledDeleteQuiet:       answerTTLs.deleteQuiet,
			labelsCacheWarm:                     *labelsCacheWarm,
			logqlDottedNames:                    *logqlDottedNames,
			labelBrowseExtensions:               *labelBrowseExtensions,
			errorResponseMessageField:           *errorResponseMessageField,
			warmupMaxJitter:                     *warmupMaxJitter,
			cacheShutdownFlushTimeout:           *cacheShutdownFlushTimeout,
			cacheStartupWarmBytes:               *cacheStartupWarmBytes,
			cacheStartupWarmTimeout:             *cacheStartupWarmTimeout,
			cacheHandoverScope:                  lazyCacheHandoverScope(fs, envCfg, *cacheShutdownFlushTimeout, *cacheStartupWarmBytes),
			cacheStartupPeerRestore:             *cacheStartupPeerRestore,
			cacheStartupPeerRestoreConcurrency:  *cacheStartupPeerRestoreConcurrency,
			peerBulkServeMaxStreams:             *peerBulkServeMaxStreams,
			peerBulkServeMaxBytesPerSecond:      *peerBulkServeMaxBytesPerSecond,
			peerBulkServeMaxPause:               *peerBulkServeMaxPause,
			cacheStartupPeerRestoreMaxBytesPS:   *cacheStartupPeerRestoreMaxBytesPS,
			labelStyle:                          envCfg.labelStyle,
			metadataFieldMode:                   envCfg.metadataFieldMode,
			translateOTel:                       envCfg.translateOTel,
			fieldMappingJSON:                    envCfg.fieldMappingJSON,
			fieldValueTranslation:               envCfg.fieldValueJSON,
			fieldMappingLabelMode:               envCfg.labelMappingMode,
			streamFieldsCSV:                     *streamFieldsCSV,
			extraLabelFieldsCSV:                 envCfg.extraLabelFields,
			logOrderIndexField:                  *logOrderIndexField,
			logOrderSourceField:                 *logOrderSourceField,
			logOrderArchive:                     *logOrderArchive,
			logOrderArchiveSHA256:               *logOrderArchiveSHA256,
			logOrderJSONField:                   *logOrderJSONField,
			logOrderMetricSince:                 *logOrderMetricSince,
			logOrderMetadata:                    *logOrderMetadata,
			logOrderHistory:                     *logOrderHistory,
			logOrderHistoryMaxPages:             *logOrderHistoryMaxPages,
			labelValuesIndexedCache:             *labelValuesIndexedCache,
			labelValuesHotLimit:                 *labelValuesHotLimit,
			labelValuesIndexMaxEntries:          *labelValuesIndexMaxEntries,
			labelValuesIndexPersistPath:         *labelValuesIndexPersistPath,
			labelValuesIndexPersistInterval:     *labelValuesIndexPersistInterval,
			labelValuesIndexStartupStale:        *labelValuesIndexStartupStale,
			labelValuesIndexPeerWarmTimeout:     *labelValuesIndexPeerWarmTimeout,
			patternsPersistPath:                 *patternsPersistPath,
			patternsPersistInterval:             *patternsPersistInterval,
			patternsStartupStale:                *patternsStartupStale,
			patternsPeerWarmTimeout:             *patternsPeerWarmTimeout,
			peerSelf:                            *peerSelf,
			peerSelfAZ:                          *peerSelfAZ,
			peerDiscovery:                       *peerDiscovery,
			peerDNS:                             *peerDNS,
			peerSRV:                             *peerSRV,
			peerHTTPURL:                         *peerHTTPURL,
			peerStatic:                          *peerStatic,
			peerTimeout:                         *peerTimeout,
			peerReadHedgeMaxDelay:               *peerReadHedgeMaxDelay,
			peerAuthToken:                       *peerAuthToken,
			cacheKeySecret:                      *cacheKeySecret,
			peerInsecureIPAllowlist:             *peerInsecureIPAllowlist,
			peerWriteThrough:                    *peerWriteThrough,
			peerWriteThroughMinTTL:              *peerWriteThroughMinTTL,
			peerReplicationFactor:               *peerReplicationFactor,
			peerPushBufferMaxEntries:            *peerPushBufferMaxEntries,
			peerPushBufferMaxBytes:              *peerPushBufferMaxBytes,
			peerHotReadAheadEnabled:             *peerHotReadAheadEnabled,
			peerHotReadAheadInterval:            *peerHotReadAheadInterval,
			peerHotReadAheadJitter:              *peerHotReadAheadJitter,
			peerHotReadAheadTopN:                *peerHotReadAheadTopN,
			peerHotReadAheadMaxKeysPerInterval:  *peerHotReadAheadMaxKeysPerInterval,
			peerHotReadAheadMaxBytesPerInterval: *peerHotReadAheadMaxBytesPerInterval,
			peerHotReadAheadMaxConcurrency:      *peerHotReadAheadMaxConcurrency,
			peerHotReadAheadMinTTL:              *peerHotReadAheadMinTTL,
			peerHotReadAheadMaxObjectBytes:      *peerHotReadAheadMaxObjectBytes,
			peerHotReadAheadTenantFairShare:     *peerHotReadAheadTenantFairShare,
			peerHotReadAheadErrorBackoff:        *peerHotReadAheadErrorBackoff,
			coalescerDisabled:                   *coalescerDisabled,
			errorCacheEnabled:                   *errorCacheEnabled,
			errorCacheTransientTTL:              *errorCacheTransientTTL,
			errorCacheDataTTL:                   *errorCacheDataTTL,
			errorCacheMaxEntries:                *errorCacheMaxEntries,
			errorCacheMaxBytes:                  *errorCacheMaxBytes,
			errorCacheVLRefusalTTL:              *errorCacheVLRefusalTTL,
			errorCachePeerSync:                  *errorCachePeerSync,
			vlRefusalPrediction:                 *vlRefusalPrediction,
			coldBackendURL:                      *coldBackendURL,
			coldBackendBoundary:                 *coldBackendBoundary,
			coldBackendOverlap:                  *coldBackendOverlap,
			coldBackendEnabled:                  *coldBackendEnabled,
			coldBackendManifestRefresh:          *coldBackendManifestRefresh,
			coldBackendTimeout:                  *coldBackendTimeout,
			defaultMaxQueryLength:               *defaultMaxQueryLength,
			maxStatsQuerySeries:                 *maxStatsQuerySeries,
			drilldownSeriesLimitMode:            *drilldownSeriesLimitMode,
			drilldownSeriesLimitSplit:           *drilldownSeriesLimitSplit,
			drilldownSeriesLimitInstantSplit:    *drilldownSeriesLimitInstantSplit,
			statsQueryRangeConcurrency:          *statsQueryRangeConcurrency,
			backendMaxConcurrentHeavyQueries:    *backendMaxConcurrentHeavyQueries,
			backendStatsSplitMaxParts:           *backendStatsSplitMaxParts,
			backendMaxBufferedResponseBytes:     *backendMaxBufferedResponseBytes,
			queryRangeStepsOversizeBytes:        *queryRangeStepsOversizeBytes,
			backendMaxDecodedResponseBytes:      *backendMaxDecodedResponseBytes,
			binaryMetricMaxOperandBytes:         *binaryMetricMaxOperandBytes,
			binaryMetricMaxArrays:               *binaryMetricMaxArrays,
			binaryMetricMaxEvaluations:          *binaryMetricMaxEvaluations,
			binaryMetricMaxDepth:                *binaryMetricMaxDepth,
			maxDeleteTasksPerTenant:             *maxDeleteTasksPerTenant,
			binaryMetricMaxOperandSamples:       *binaryMetricMaxOperandSamples,
			binaryMetricMaxOutputSamples:        configuredOutputSamples(*binaryMetricMaxOutputSamples, explicitFlags["binary-metric-max-output-samples"]),
			metricEvalMaxPoints:                 *metricEvalMaxPoints,
			templateFunctionMaxBytes:            *templateFunctionMaxBytes,
			templateRegexpMaxWork:               *templateRegexpMaxWork,
			jsonErrorCheckMaxProbes:             *jsonErrorCheckMaxProbes,
			jsonErrorCheckMaxProbeDepth:         *jsonErrorCheckMaxProbeDepth,
			jsonErrorCheckMaxHits:               *jsonErrorCheckMaxHits,
			jsonErrorCheckMaxLookups:            *jsonErrorCheckMaxLookups,
			jsonErrorCheckLookupRows:            *jsonErrorCheckLookupRows,
			jsonErrorCheckCensusRows:            *jsonErrorCheckCensusRows,
			jsonErrorCheckMemoMaxEntries:        *jsonErrorCheckMemoMaxEntries,
			jsonErrorCheckMemoMaxBytes:          *jsonErrorCheckMemoMaxBytes,
			jsonErrorCheckMemoMaxTextBytes:      *jsonErrorCheckMemoMaxTextBytes,
			multiTenantMaxFanout:                *multiTenantMaxFanout,
			multiTenantMaxMergedResponseBytes:   *multiTenantMaxMergedResponseBytes,
			maxEntriesLimitPerQuery:             *maxEntriesLimitPerQuery,
			maxEntriesLimitPerQueryCap:          *maxEntriesLimitPerQueryCap,
			detectedFieldsMaxScanLines:          *detectedFieldsMaxScanLines,
			numericGuardMaxQueryBytes:           *numericGuardMaxQueryBytes,
			numericProbeSlices:                  *numericProbeSlices,
			numericProbeMinSlice:                *numericProbeMinSlice,
			numericProbeMaxSlice:                *numericProbeMaxSlice,
			numericProbeMinWindow:               *numericProbeMinWindow,
			numericProbeCleanTTL:                *numericProbeCleanTTL,
			numericProbeMemoEntries:             *numericProbeMemoEntries,
			patternsMaxBackendRows:              *patternsMaxBackendRows,
			patternsSecondPassMaxRows:           *patternsSecondPassMaxRows,
			patternsSecondPassMaxWindows:        *patternsSecondPassMaxWindows,
			patternsMaxCountsRows:               *patternsMaxCountsRows,
			detectedLabelsMaxStreams:            *detectedLabelsMaxStreams,
			drilldownMaxStatsBuckets:            *drilldownMaxStatsBuckets,
			maxZeroFillBuckets:                  *maxZeroFillBuckets,
			maxQueryLengthBytes:                 *maxQueryLengthBytes,
			maxQueryASTNodes:                    *maxQueryASTNodes,
			maxQueryNestingDepth:                *maxQueryNestingDepth,
			maxQueryPlanTime:                    *maxQueryPlanTime,
			ownLimitStatus:                      *ownLimitStatus,
			inventoryCountBudget:                *inventoryCountBudget,
			inventoryCountSlowFor:               *inventoryCountSlowFor,
			labelValuesMaxResponseBytes:         *labelValuesMaxResponseBytes,
			seriesMaxResponseBytes:              *seriesMaxResponseBytes,
			backendHeavyQueryQueueWait:          *backendHeavyQueryQueueWait,
			backendHeavyQueryMinRange:           *backendHeavyQueryMinRange,
			backendMaxConcurrentMetadataScans:   *backendMaxConcurrentMetadataScans,
			backendMinConcurrentMetadataScans:   *backendMinConcurrentMetadataScans,
			backendMetadataScanMemoryHeadroom:   *backendMetadataScanMemoryHeadroom,
			backendMetadataScanLatencyTolerance: *backendMetadataScanLatencyTolerance,
			metadataInventoryParallelism:        *metadataInventoryParallelism,
			metadataInventoryPrefetch:           *metadataInventoryPrefetch,
			metadataInventoryMaxConcurrentReads: *metadataInventoryMaxConcurrentReads,
			metadataInventoryWarmHorizon:        *metadataInventoryWarmHorizon,
			metadataInventoryWarmTenants:        *metadataInventoryWarmTenants,
			metadataInventoryWarmLabelValues:    *metadataInventoryWarmLabelValues,
			metadataInventoryWarmHighCard:       *metadataInventoryWarmHighCard,
			drilldownBurstWindowMs:              *drilldownBurstWindowMs,
			drilldownBurstMaxFields:             *drilldownBurstMaxFields,
			drilldownFieldBatchWindowMs:         *drilldownFieldBatchWindowMs,
			drilldownFieldBatchMaxFields:        *drilldownFieldBatchMaxFields,
			statsQueryRangeInterQueryDelayMs:    *statsQueryRangeInterQueryDelayMs,
			debugLogRawQueries:                  *debugLogRawQueries,
			debugVLCallsHeader:                  *debugVLCallsHeader,
			slowQueryThreshold:                  *slowQueryThreshold,
			slowUpstreamThreshold:               *slowUpstreamThreshold,
			slowQueryLogRawQueries:              *slowQueryLogRawQueries,
			logCompact:                          *logCompact,
			logFieldSchema:                      *logFieldSchema,
			logBodyFormat:                       *logBodyFormat,
			slowQueryLogLevel:                   *slowQueryLogLevel,
			logUserHeader:                       *logUserHeader,
			logUserHeaderTrustedCIDRs:           *logUserHeaderTrustedCIDRs,
			metadataDefaultLookback:             *metadataDefaultLookback,
			metadataCacheFreshness:              *metadataCacheFreshness,
			maxStatsCacheFreshness:              *maxStatsCacheFreshness,
			metadataMaxStaleness:                *metadataMaxStaleness,
			metadataEdgeRefreshBudget:           *metadataEdgeRefreshBudget,
			drilldownMaxStaleness:               *drilldownMaxStaleness,
			drilldownAnswerBudget:               *drilldownAnswerBudget,
			drilldownMaxBackgroundRefreshes:     *drilldownMaxBackgroundRefreshes,
			drilldownChartMaxBytes:              *drilldownChartMaxBytes,
			drilldownScanTimeout:                *drilldownScanTimeout,
			authUsersFile:                       *authUsersFile,
			authCacheTTL:                        *authCacheTTL,
			authMaxConcurrentVerifications:      *authMaxConcurrentVerifications,
		},
		otlpCfg: otlpRuntimeConfig{
			endpoint:              envCfg.otlpEndpoint,
			interval:              *otlpInterval,
			headers:               envCfg.otlpHeaders,
			compression:           envCfg.otlpCompression,
			timeout:               *otlpTimeout,
			tlsSkipVerify:         *otlpTLSSkipVerify,
			serviceName:           envCfg.serviceName,
			serviceNamespace:      envCfg.serviceNamespace,
			serviceVersion:        version,
			serviceInstanceID:     envCfg.serviceInstanceID,
			deploymentEnvironment: envCfg.deploymentEnv,
		},
		maxBodyBytes:                *maxBodyBytes,
		responseCompression:         resolvedResponseCompression,
		responseCompressionMinBytes: *responseCompressionMinBytes,
		serverOpts: serverRuntimeOptions{
			listenAddr:           envCfg.listenAddr,
			readTimeout:          *readTimeout,
			readHeaderTimeout:    *readHeaderTimeout,
			writeTimeout:         *writeTimeout,
			idleTimeout:          *idleTimeout,
			maxHeaderBytes:       *maxHeaderBytes,
			tlsClientCAFile:      *tlsClientCAFile,
			tlsRequireClientCert: *tlsRequireClientCert,
			connRotation: httpConnRotationConfig{
				maxAge:         *httpConnMaxAge,
				maxAgeJitter:   *httpConnMaxAgeJitter,
				maxRequests:    int64(*httpConnMaxRequests),
				overloadMaxAge: *httpConnOverloadMaxAge,
			},
		},
		adminListenAddr:         adminTarget,
		metricsListenAddr:       *metricsListen,
		registerInstrumentation: *registerInstrumentation,
	}, logger, notify, newPusher)
	if err != nil {
		return fmt.Errorf("failed to initialize runtime: %w", err)
	}
	defer runtime.cacheCleanup()
	defer runtime.stopOTLP()

	ctx, cancelCtx := context.WithCancel(context.Background())
	defer cancelCtx()

	go watchReloadSignals(runtime.reloadCh, runtime.proxy, getenv, envCfg.tenantMapFile, logger)
	if *tenantMapFile != "" && *tenantMapReloadInterval > 0 {
		go watchTenantMapFile(ctx, *tenantMapFile, *tenantMapReloadInterval, runtime.proxy, logger)
	}
	startClientAuthWatcher(ctx, runtime.proxy, *authUsersFile, *authUsersReloadInterval, logger)
	go runServerLoopFn(runtime.server, serverLoopOptions{
		listenAddr:  envCfg.listenAddr,
		backendURL:  envCfg.backendURL,
		tlsCertFile: *tlsCertFile,
		tlsKeyFile:  *tlsKeyFile,
	}, logger, fatal)
	for _, aux := range runtime.auxServers {
		aux := aux
		logger.Info("aux listener starting", "role", aux.role, "address", aux.addr)
		go func() {
			if err := aux.srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				fatal("aux server failed", "role", aux.role, "address", aux.addr, "error", err)
			}
		}()
	}
	handleShutdownFn(runtime.shutdownCh, runtime.server, 30*time.Second, logger)
	// Shut down aux listeners in parallel with a per-aux 30s budget. handleShutdown
	// already returned synchronously above, so a hung aux handler cannot starve
	// main shutdown; what we need to bound is *total* aux shutdown time so the
	// process exits within Kubernetes' default terminationGracePeriodSeconds=30
	// rather than N*30s for N aux servers.
	var auxWG sync.WaitGroup
	for _, aux := range runtime.auxServers {
		aux := aux
		auxWG.Add(1)
		go func() {
			defer auxWG.Done()
			shutCtx, cancelShut := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancelShut()
			if err := aux.srv.Shutdown(shutCtx); err != nil {
				logger.Error("aux server shutdown error", "role", aux.role, "address", aux.addr, "error", err)
			} else {
				logger.Info("aux listener stopped", "role", aux.role, "address", aux.addr)
			}
		}()
	}
	auxWG.Wait()
	if err := runtime.proxy.Shutdown(context.Background()); err != nil {
		logger.Error("proxy shutdown hook failed", "error", err)
	}
	if logResult.asyncHandler != nil {
		logResult.asyncHandler.Stop()
	}
	return nil
}

func buildCacheLayer(ttl time.Duration, maxEntries, maxBytes int, disabled bool, diskCfg cache.DiskCacheConfig, logger *slog.Logger) (*cache.Cache, func(), error) {
	if disabled {
		c := cache.NewDisabled()
		return c, func() {}, nil
	}
	if maxEntries <= 0 {
		return nil, nil, fmt.Errorf("cache-max must be greater than 0")
	}
	if maxBytes <= 0 {
		return nil, nil, fmt.Errorf("cache-max-bytes must be greater than 0")
	}

	c := cache.NewWithMaxBytes(ttl, maxEntries, maxBytes)
	c.TrackStartupWindow()
	if diskCfg.Path == "" {
		return c, func() { c.Close() }, nil
	}

	// L2 cannot admit a value larger than the L1 single-entry budget.
	// Bound decompression before allocating even when the stored header is damaged.
	if limit := maxBytes / 10; diskCfg.MaxEntryBytes <= 0 || diskCfg.MaxEntryBytes > limit {
		diskCfg.MaxEntryBytes = limit
	}
	dc, err := cache.NewDiskCache(diskCfg)
	if err != nil {
		c.Close()
		return nil, nil, err
	}
	c.SetL2(dc)
	logger.Info("disk cache enabled",
		"path", diskCfg.Path,
		"compress", diskCfg.Compression,
		"codec", diskCfg.Codec,
		"rebuild_readahead", diskCfg.RebuildReadahead,
		"max_bytes", diskCfg.MaxBytes,
		"max_entries", diskCfg.MaxEntries,
		"max_index_bytes", diskCfg.MaxIndexBytes,
		"max_buffer_bytes", diskCfg.MaxBufferBytes,
		"flush_bytes", diskCfg.FlushBytes,
		"flush_size", diskCfg.FlushSize,
		"flush_interval", diskCfg.FlushInterval.String(),
		"min_ttl", diskCfg.MinTTL.String(),
	)
	return c, func() {
		c.Close()
		_ = dc.Close()
	}, nil
}

// buildIndexStoreLayer opens the index store (internal/proxy/index_store.go):
// its own memory tier over its own disk file next to the disk cache's, built
// by the same constructor (codec, file mode). It is off without the disk
// cache, with the cache disabled, or with a zero disk budget.
//
// A disk file that cannot be opened (a full or read-only disk, a damaged or
// foreign file) turns the store off with a warning and
// loki_vl_proxy_index_store_unavailable 1: the proxy starts and serves as
// without the store (unavailable reports it), and the disk cache is
// unchanged.
func buildIndexStoreLayer(opts runtimeOptions, logger *slog.Logger) (c *cache.Cache, cleanup func(), unavailable bool) {
	if opts.cacheDisabled || opts.diskCfg.Path == "" || opts.indexStoreMaxDiskBytes <= 0 || opts.indexStoreMemoryBytes <= 0 {
		return nil, func() {}, false
	}
	c = cache.NewWithMaxBytes(proxy.MetadataInventoryEntryTTL, 100000, opts.indexStoreMemoryBytes)
	diskCfg := opts.diskCfg
	diskCfg.Path += ".index"
	diskCfg.MaxBytes = opts.indexStoreMaxDiskBytes
	diskCfg.MaxEntryBytes = opts.indexStoreMemoryBytes / 10
	diskCfg.RebuildReadahead = false
	dc, err := cache.NewDiskCache(diskCfg)
	if err != nil {
		c.Close()
		logger.Warn("index store disabled: its disk file cannot be opened; listings take the read cache's path",
			"path", diskCfg.Path, "error", err)
		return nil, func() {}, true
	}
	c.SetL2(dc)
	logger.Info("index store enabled",
		"path", diskCfg.Path,
		"max_disk_bytes", diskCfg.MaxBytes,
		"memory_bytes", opts.indexStoreMemoryBytes,
		"tenant_max_bytes", opts.indexStoreTenantMaxBytes,
	)
	return c, func() {
		c.Close()
		_ = dc.Close()
	}, false
}

func buildCompatCacheLayer(ttl time.Duration, maxEntries, primaryMaxBytes int, enabled bool, percent int, logger *slog.Logger) (*cache.Cache, func(), error) {
	if !enabled || percent <= 0 {
		return nil, func() {}, nil
	}
	if percent > maxCompatCachePercent {
		return nil, nil, fmt.Errorf("compat-cache-max-percent must be between 0 and %d", maxCompatCachePercent)
	}
	if maxEntries <= 0 {
		return nil, nil, fmt.Errorf("cache-max must be greater than 0 when compat cache is enabled")
	}
	if primaryMaxBytes <= 0 {
		return nil, nil, fmt.Errorf("cache-max-bytes must be greater than 0 when compat cache is enabled")
	}

	compatMaxBytes := primaryMaxBytes * percent / 100
	if compatMaxBytes <= 0 {
		return nil, nil, fmt.Errorf("compat-cache-max-percent=%d yields zero bytes; increase cache-max-bytes or percent", percent)
	}
	compatMaxEntries := maxEntries * percent / 100
	if compatMaxEntries <= 0 {
		compatMaxEntries = 1
	}

	c := cache.NewWithMaxBytes(ttl, compatMaxEntries, compatMaxBytes)
	logger.Info("compatibility edge cache enabled",
		"tier", "tier0",
		"max_entries", compatMaxEntries,
		"max_bytes", compatMaxBytes,
		"share_of_l1_percent", percent,
	)
	return c, func() { c.Close() }, nil
}

func buildRuntime(opts runtimeOptions, logger *slog.Logger, notify signalNotifier, newPusher otlpPusherFactory) (*runtimeState, error) {
	cacheLayer, cacheCleanup, err := buildCacheLayer(opts.cacheTTL, opts.cacheMax, opts.cacheMaxBytes, opts.cacheDisabled, opts.diskCfg, logger)
	if err != nil {
		return nil, fmt.Errorf("open disk cache: %w", err)
	}
	compatCacheLayer, compatCleanup, err := buildCompatCacheLayer(opts.cacheTTL, opts.cacheMax, opts.cacheMaxBytes, opts.compatCacheEnabled, opts.compatCacheMaxPercent, logger)
	if err != nil {
		cacheCleanup()
		return nil, fmt.Errorf("build compatibility cache: %w", err)
	}
	// Both memory caches are empty here; the compatibility cache has no disk,
	// so demotion applies to the primary cache only.
	for _, c := range []*cache.Cache{cacheLayer, compatCacheLayer} {
		if err := c.SetRetention(opts.cacheRetention); err != nil {
			cacheCleanup()
			compatCleanup()
			return nil, fmt.Errorf("cache retention: %w", err)
		}
	}
	if opts.cacheSizingSignals {
		// After SetL2, so the disk ghosts take the disk's budgets.
		cacheLayer.EnableSizingSignals()
	}
	if !opts.cacheDisabled {
		logger.Info("cache retention policy",
			"reuse_protection_percent", opts.cacheRetention.ProtectPercent,
			"demote_on_evict", opts.cacheRetention.DemoteOnEvict && opts.diskCfg.Path != "",
			"sizing_signals", cacheLayer.SizingStats().Enabled,
		)
	}

	indexLayer, indexCleanup, indexUnavailable := buildIndexStoreLayer(opts, logger)
	if closeCompat := compatCleanup; indexLayer != nil {
		compatCleanup = func() {
			closeCompat()
			indexCleanup()
		}
	}
	proxyCfg := opts.proxyCfg
	proxyCfg.cache = cacheLayer
	proxyCfg.compatCache = compatCacheLayer
	proxyCfg.indexStore = indexLayer
	proxyCfg.indexStoreTenantMaxBytes = opts.indexStoreTenantMaxBytes
	proxyCfg.indexStoreUnavailable = indexUnavailable
	builtProxyCfg, err := buildProxyConfig(proxyCfg)
	if err != nil {
		cacheCleanup()
		compatCleanup()
		return nil, fmt.Errorf("build proxy config: %w", err)
	}
	logProxyStartup(logger, builtProxyCfg, proxyCfg.peerSelf, proxyCfg.peerDiscovery, cacheLayer, compatCacheLayer)

	p, err := proxy.New(builtProxyCfg)
	if err != nil {
		cacheCleanup()
		compatCleanup()
		return nil, fmt.Errorf("create proxy: %w", err)
	}
	if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
		cacheCleanup()
		compatCleanup()
		return nil, fmt.Errorf("backend compatibility gate: %w", err)
	}
	p.Init()
	p.StartBackendCapabilityLoop() // stops with p.Shutdown
	p.StartDeleteTombstoneSync()   // stops with p.Shutdown

	stopOTLP := startOTLPMetricsPusher(opts.otlpCfg, p.GetMetrics(), logger, newPusher)

	// Decide listener topology. The default (no flags) gives us a dedicated
	// loopback admin listener on opts.adminListenAddr; operators with an admin
	// token keep everything on the main listener (back-compat). Metrics moves
	// to its own listener when opts.metricsListenAddr is set.
	mainAddr := opts.serverOpts.listenAddr
	adminAddr := opts.adminListenAddr
	metricsAddr := strings.TrimSpace(opts.metricsListenAddr)
	splitAdmin := adminAddr != "" && adminAddr != mainAddr
	splitMetrics := metricsAddr != "" && opts.registerInstrumentation

	mux := http.NewServeMux()
	if !splitAdmin && !splitMetrics {
		// Monolithic — single listener serves everything (current behavior).
		p.RegisterRoutes(mux)
	} else {
		// Multi-listener — main listener gets proxy + peer-cache routes only.
		// Admin and metrics route registration moves to the aux muxes below.
		p.RegisterProxyRoutes(mux)
		if !splitMetrics {
			// Back-compat: keep /metrics on main listener when no dedicated
			// metrics port is requested but instrumentation is enabled.
			p.RegisterMetricsRoute(mux)
		}
		if !splitAdmin {
			// Token-protected admin endpoints stay on the main listener.
			p.RegisterAdminRoutes(mux)
		}
	}

	serverOpts := opts.serverOpts
	rotator := newHTTPConnRotator(serverOpts.connRotation, p.GetMetrics(), p.DownstreamConnectionPressure)
	serverOpts.connContext = nil
	if rotator != nil {
		serverOpts.connContext = rotator.ConnContextHook()
	}
	serverOpts.handler = wrapHandler(p.WithClientAuth(mux), opts.maxBodyBytes, opts.responseCompression, opts.responseCompressionMinBytes, rotator, p.GetMetrics())
	srv, err := buildHTTPServer(serverOpts)
	if err != nil {
		stopOTLP()
		cacheCleanup()
		compatCleanup()
		return nil, fmt.Errorf("build http server: %w", err)
	}
	srv.ConnState = p.GetMetrics().ConnStateHook()
	// Peer bulk restore streams end when the drain starts instead of holding it.
	srv.RegisterOnShutdown(p.StopPeerBulkStreams)
	// Query latency is one of the bulk governor's pressure signals.
	p.SetPeerBulkLoad(p.GetMetrics().RequestLoad)

	// Build any auxiliary listeners requested by the topology decision above.
	// Each aux server uses the same hardening timeouts as the main listener
	// (read/write/idle/header) but DOES NOT inherit TLS or connection-rotation
	// hooks — admin and metrics are plaintext loopback / cluster-internal
	// endpoints, not user-facing TLS surfaces.
	var auxServers []auxListener
	buildAux := func(addr, role string, h http.Handler) auxListener {
		return auxListener{
			role: role,
			addr: addr,
			srv: &http.Server{
				Addr:              addr,
				Handler:           h,
				ReadTimeout:       opts.serverOpts.readTimeout,
				ReadHeaderTimeout: opts.serverOpts.readHeaderTimeout,
				WriteTimeout:      opts.serverOpts.writeTimeout,
				IdleTimeout:       opts.serverOpts.idleTimeout,
				MaxHeaderBytes:    opts.serverOpts.maxHeaderBytes,
			},
		}
	}
	if splitAdmin {
		adminMux := http.NewServeMux()
		p.RegisterAdminRoutes(adminMux)
		auxServers = append(auxServers, buildAux(adminAddr, "admin", p.WithClientAuth(adminMux)))
	}
	if splitMetrics {
		metricsMux := http.NewServeMux()
		p.RegisterMetricsRoute(metricsMux)
		auxServers = append(auxServers, buildAux(metricsAddr, "metrics", p.WithClientAuth(metricsMux)))
	}

	reloadCh, shutdownCh := buildSignalChannels(notify)
	return &runtimeState{
		proxy:  p,
		server: srv,
		cacheCleanup: func() {
			cacheCleanup()
			compatCleanup()
		},
		stopOTLP:   stopOTLP,
		reloadCh:   reloadCh,
		shutdownCh: shutdownCh,
		auxServers: auxServers,
	}, nil
}

func buildLogger(w io.Writer, cfg loggerConfig) loggerResult {
	res := observability.NewLoggerWithAsync(w, observability.LoggerConfig{
		Level:                 cfg.level,
		ServiceName:           cfg.serviceName,
		ServiceNamespace:      cfg.serviceNamespace,
		ServiceVersion:        cfg.serviceVersion,
		ServiceInstanceID:     cfg.serviceInstanceID,
		DeploymentEnvironment: cfg.deploymentEnvironment,
	}, cfg.buffered)
	slog.SetDefault(res.Logger)
	return loggerResult{
		logger:       res.Logger,
		asyncHandler: res.AsyncHandler,
	}
}

func buildSignalChannels(notify signalNotifier) (chan os.Signal, chan os.Signal) {
	reloadCh := make(chan os.Signal, 1)
	notify(reloadCh, syscall.SIGHUP)
	shutdownCh := make(chan os.Signal, 1)
	notify(shutdownCh, syscall.SIGTERM, syscall.SIGINT)
	return reloadCh, shutdownCh
}

func handleShutdown(shutdownCh <-chan os.Signal, srv httpServer, timeout time.Duration, logger *slog.Logger) {
	sig := <-shutdownCh
	logger.Info("shutdown requested", "signal", sig.String())

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()

	if err := srv.Shutdown(ctx); err != nil {
		logger.Error("http shutdown error", "error", err)
	}
	logger.Info("shutdown complete")
}

func watchReloadSignals(reloadCh <-chan os.Signal, p reloadableProxy, getenv func(string) string, tenantMapFile string, logger *slog.Logger) {
	for range reloadCh {
		logger.Info("received sighup, reloading configuration")
		reloadDynamicConfig(p, getenv, tenantMapFile, logger)
	}
}

// maxBodyHandler limits the request body size to prevent resource exhaustion.
func maxBodyHandler(maxBytes int64, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Body != nil {
			r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
		}
		next.ServeHTTP(w, r)
	})
}

func wrapHandler(next http.Handler, maxBodyBytes int64, responseCompression string, responseCompressionMinBytes int, rotator *httpConnRotator, mm ...*metrics.Metrics) http.Handler {
	handler := maxBodyHandler(maxBodyBytes, next)
	handler = mw.CompressionHandlerWithOptions(handler, mw.CompressionOptions{
		Mode:     responseCompression,
		MinBytes: responseCompressionMinBytes,
	})
	if rotator != nil {
		handler = rotator.Wrap(handler)
	}
	var m *metrics.Metrics
	if len(mm) > 0 {
		m = mm[0]
	}
	if m != nil {
		handler = m.WrapHandler(handler)
	}
	handler = withSecurityHeaders(handler)
	return handler
}

func withSecurityHeaders(next http.Handler) http.Handler {
	return proxy.SecurityHeadersMiddleware(next)
}

func resolveResponseCompression(explicit string, legacyEnabled bool) (string, error) {
	if strings.TrimSpace(explicit) == "" {
		if legacyEnabled {
			return "auto", nil
		}
		return "none", nil
	}
	mode, err := normalizeFrontendCompressionSetting(explicit)
	if err != nil {
		return "", fmt.Errorf("invalid -response-compression: %w", err)
	}
	return mode, nil
}

func normalizeFrontendCompressionSetting(mode string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "auto":
		return "auto", nil
	case "none", "gzip":
		return strings.ToLower(strings.TrimSpace(mode)), nil
	case "zstd":
		// Keep older deployments starting cleanly, but collapse the public
		// client-facing surface to the gzip path we actually support and tune.
		return "gzip", nil
	default:
		return "", fmt.Errorf("%q (must be auto, gzip, or none)", mode)
	}
}

// validatePeerAuth refuses to start when the peer cache is configured but no
// shared --peer-auth-token is set, unless the operator has explicitly opted
// into the legacy IP-allowlist-only behavior with
// --peer-insecure-ip-allowlist=true.
//
// Peer cache is considered "configured" when either --peer-discovery or
// --peer-static is non-empty — a half-configured CLI invocation
// (e.g. --peer-static set without --peer-discovery) still counts so it cannot
// slip past the validator with the IP-allowlist fallback silently engaged.
//
// The error message names both the required flag and the explicit opt-out so
// operators can choose without grepping docs.
func validatePeerAuth(discovery, peers, token string, insecureAllowlist bool) error {
	enabled := strings.TrimSpace(discovery) != "" || strings.TrimSpace(peers) != ""
	if !enabled {
		return nil
	}
	if strings.TrimSpace(token) != "" {
		return nil
	}
	if insecureAllowlist {
		return nil
	}
	return fmt.Errorf("peer cache is configured (discovery=%q, peers=%q) but --peer-auth-token is empty. "+
		"Set --peer-auth-token to a shared secret, or pass --peer-insecure-ip-allowlist=true to keep the legacy IP-only behavior",
		discovery, peers)
}

// An omitted flag delegates the streaming decision to the resolver. An
// explicit positive limit applies even when it equals the displayed default.
func configuredOutputSamples(value int, explicit bool) int {
	if !explicit {
		return 0
	}
	return value
}

// resolveNumericPassthrough is the effective -tenant.numeric-passthrough.
// Tenancy is off by default, as Loki's single-tenant mode: with the flag unset
// and no other tenant setting, passthrough is off and the proxy (strict routing
// with nothing to route) ignores X-Scope-OrgID. An explicit value wins; left
// unset next to another tenant setting (-auth.enabled, -require-tenant-header,
// a tenant map or map file, -tenant-label, in flag or environment form) it
// stays on, as before the default changed.
func resolveNumericPassthrough(flagValue, explicit, authEnabled, requireTenantHeader bool, tenantMapJSON, tenantMapFile, tenantLabel string) bool {
	if explicit {
		return flagValue
	}
	return authEnabled || requireTenantHeader || strings.TrimSpace(tenantMapJSON) != "" ||
		strings.TrimSpace(tenantMapFile) != "" || strings.TrimSpace(tenantLabel) != ""
}

// tenancySettings are the flags (after environment overrides) that decide
// whether tenancy is on.
type tenancySettings struct {
	numericPassthrough, numericPassthroughExplicit bool
	authEnabled, requireTenantHeader               bool
	tenantMapJSON, tenantMapFile, tenantLabel      string
	tenantLimitsJSON                               string
}

// resolveTenancy returns the effective -tenant.numeric-passthrough
// (resolveNumericPassthrough) and refuses per-tenant limits while tenancy is
// off (validateTenantLimitsNeedTenancy).
func resolveTenancy(t tenancySettings) (numericPassthrough bool, err error) {
	numericPassthrough = resolveNumericPassthrough(t.numericPassthrough, t.numericPassthroughExplicit,
		t.authEnabled, t.requireTenantHeader, t.tenantMapJSON, t.tenantMapFile, t.tenantLabel)
	tenancyOn := numericPassthrough || t.authEnabled || t.requireTenantHeader || strings.TrimSpace(t.tenantMapJSON) != "" ||
		strings.TrimSpace(t.tenantMapFile) != "" || strings.TrimSpace(t.tenantLabel) != ""
	return numericPassthrough, validateTenantLimitsNeedTenancy(t.tenantLimitsJSON, tenancyOn)
}

// validateTenantLimitsNeedTenancy refuses startup when per-tenant limits
// (-tenant-limits, TENANT_LIMITS) are set while tenancy is off: the header is
// then ignored, so limits keyed by X-Scope-OrgID would never apply.
// -tenant-default-limits applies to every request and stays allowed.
func validateTenantLimitsNeedTenancy(tenantLimitsJSON string, tenancyOn bool) error {
	if tenancyOn || strings.TrimSpace(tenantLimitsJSON) == "" {
		return nil
	}
	return fmt.Errorf("-tenant-limits (TENANT_LIMITS) is keyed by X-Scope-OrgID, but tenancy is off, so the header is ignored and the limits would never apply. " +
		"Turn tenancy on with -tenant.numeric-passthrough=true, -tenant-map, -tenant-map-file, -tenant-label, -auth.enabled or -require-tenant-header, " +
		"or move the limits to -tenant-default-limits, which applies to every request")
}

// validateDeleteFlags checks the delete API flags and the delete tombstone
// flags together (one branch in run, which is at the cyclomatic bound).
func validateDeleteFlags(apiEnabled bool, apiToken string, syncInterval, maxAge time.Duration) error {
	if err := validateDeleteAPI(apiEnabled, apiToken); err != nil {
		return err
	}
	return validateDeleteTombstones(syncInterval, maxAge)
}

// validateDeleteTombstones refuses a tombstone max age under an hour; the
// sync interval may be negative (never).
func validateDeleteTombstones(syncInterval, maxAge time.Duration) error {
	if maxAge < time.Hour {
		return fmt.Errorf("-delete-tombstone-max-age must be at least 1h, got %s", maxAge)
	}
	if syncInterval > 0 && syncInterval < time.Second {
		return fmt.Errorf("-delete-tombstone-sync-interval must be at least 1s or negative (never), got %s", syncInterval)
	}
	return nil
}

// validateDeleteAPI refuses startup when the delete API is enabled with no
// -delete-api-auth-token: every delete request must carry that token, so the
// route would otherwise be open to anyone who can reach the proxy. The token is
// the delete API's own; the admin token and the admin listener are unaffected.
func validateDeleteAPI(enabled bool, deleteAPIAuthToken string) error {
	if !enabled || strings.TrimSpace(deleteAPIAuthToken) != "" {
		return nil
	}
	return fmt.Errorf("-delete-api-enabled=true requires -delete-api-auth-token (Helm: deleteAuth.existingSecret): " +
		"every delete request must carry the token in X-Delete-Token or Authorization: Bearer. " +
		"Set the token, or remove -delete-api-enabled")
}

// validateMetricsListen refuses startup when --metrics-listen is set but
// -server.register-instrumentation=false. The dedicated metrics listener
// only serves the /metrics handler, which is itself gated by the
// register-instrumentation flag — booting it without instrumentation would
// bind a port that only returns 404s, silently mis-leading operators (and
// any ServiceMonitor / Prometheus scrape pointed at it).
//
// Mirrors validatePeerAuth/validateAdminExposure: clear error naming both
// flags so operators can choose without grepping docs.
func validateMetricsListen(metricsListen string, registerInstrumentation bool) error {
	if strings.TrimSpace(metricsListen) == "" {
		return nil
	}
	if !registerInstrumentation {
		return fmt.Errorf("--metrics-listen=%q requires -server.register-instrumentation=true; remove --metrics-listen or enable instrumentation", metricsListen)
	}
	return nil
}

// resolveAdminTarget picks the listener address that hosts admin/debug
// endpoints. When -server.admin-auth-token is non-empty (trimmed), admin
// endpoints ride the main proxy listener — operators who set a token already
// accept the prior public-exposure semantics. When the token is empty, admin
// endpoints move to the dedicated --admin-listen address (loopback by default)
// so the binary boots safely with no flags and admin surfaces are unreachable
// from off-host.
func resolveAdminTarget(mainListen, adminListen, adminAuthToken string) string {
	if strings.TrimSpace(adminAuthToken) != "" {
		return mainListen
	}
	return adminListen
}

// resolveQueryAnalytics resolves the history switch before admin exposure checks.
// The legacy boolean cannot express counters without history.
func resolveQueryAnalytics(mode string, legacy bool, explicit map[string]bool) (bool, error) {
	if !explicit["server.query-analytics-mode"] {
		return legacy, nil
	}
	switch mode {
	case "off", "basic", "detailed":
	default:
		return false, errors.New("invalid -server.query-analytics-mode: expected off, basic or detailed")
	}
	detailed := mode == "detailed"
	if explicit["server.enable-query-analytics"] && (legacy != detailed || mode == "basic") {
		return false, errors.New("conflicting -server.enable-query-analytics and -server.query-analytics-mode settings")
	}
	return detailed, nil
}

// validateAdminExposure refuses startup when admin/debug endpoints are about
// to be wired onto a non-loopback address with no -server.admin-auth-token.
// adminTarget is the address that will actually host the admin/debug surfaces
// (resolved by resolveAdminTarget) — main listener if a token is set, dedicated
// --admin-listen address otherwise.
func validateAdminExposure(adminTarget string, registerInstrumentation, enablePprof, enableQueryAnalytics bool, adminAuthToken string) error {
	if strings.TrimSpace(adminAuthToken) != "" {
		return nil
	}
	// /admin/cache/flush is registered whenever instrumentation is on; treat it like
	// any other state-changing admin endpoint and require a token on non-loopback addresses.
	if !registerInstrumentation && !enablePprof && !enableQueryAnalytics {
		return nil
	}
	if isLoopbackListenAddr(adminTarget) {
		return nil
	}
	return fmt.Errorf("server.admin-auth-token is required when admin/debug endpoints are enabled on non-loopback address %q", adminTarget)
}

func isLoopbackListenAddr(listenAddr string) bool {
	listenAddr = strings.TrimSpace(listenAddr)
	if listenAddr == "" {
		return false
	}
	host := listenAddr
	if strings.HasPrefix(host, "[") && strings.Contains(host, "]:") {
		parsedHost, _, err := net.SplitHostPort(host)
		if err == nil {
			host = parsedHost
		}
	} else if strings.Contains(host, ":") {
		if parsedHost, _, err := net.SplitHostPort(host); err == nil {
			host = parsedHost
		}
	}
	host = strings.Trim(host, "[]")
	switch host {
	case "localhost", "127.0.0.1", "::1":
		return true
	case "":
		return false
	}
	if ip := net.ParseIP(host); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

func normalizeCompressionSetting(mode string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(mode)) {
	case "", "auto":
		return "auto", nil
	case "none", "gzip", "zstd":
		return strings.ToLower(strings.TrimSpace(mode)), nil
	default:
		return "", fmt.Errorf("%q (must be auto, gzip, zstd, or none)", mode)
	}
}

func parseCSV(s string) []string {
	if s == "" {
		return nil
	}
	var result []string
	for _, f := range strings.Split(s, ",") {
		f = strings.TrimSpace(f)
		if f != "" {
			result = append(result, f)
		}
	}
	return result
}

func parseForwardHeaders(csv string, includeAuthorization bool) []string {
	headers := parseCSV(csv)
	if includeAuthorization {
		headers = append(headers, "Authorization")
	}
	if len(headers) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(headers))
	out := make([]string, 0, len(headers))
	for _, h := range headers {
		h = strings.TrimSpace(h)
		if h == "" {
			continue
		}
		key := strings.ToLower(h)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, h)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// resolveHostProcRoot picks the effective host-scope /proc root from the
// host-proc-root flag value, the legacy proc-root flag value, and whether the
// operator explicitly passed --host-proc-root on the command line.
//
// Precedence:
//  1. If --host-proc-root was explicitly set (any value, including "/proc"),
//     that value wins verbatim.
//  2. Otherwise, if the legacy --proc-root flag was set to a non-default
//     value (anything other than "/proc"), use it for back-compat with
//     existing chart configs that only pass --proc-root.
//  3. Otherwise return the default --host-proc-root value ("/proc").
func resolveHostProcRoot(hostProcRoot, procRoot string, hostProcRootExplicit bool) string {
	if hostProcRootExplicit {
		return hostProcRoot
	}
	if procRoot != "" && procRoot != "/proc" {
		return procRoot
	}
	return hostProcRoot
}

//nolint:gocyclo // applies ~40 distinct environment-variable overrides onto the config struct; the long if-chain is the simplest correct shape.
func applyEnvOverrides(cfg envConfig, getenv func(string) string) envConfig {
	if v := getenv("LISTEN_ADDR"); v != "" {
		cfg.listenAddr = v
	}
	if v := getenv("VL_BACKEND_URL"); v != "" {
		cfg.backendURL = v
	}
	if v := getenv("RULER_BACKEND_URL"); v != "" && cfg.rulerBackendURL == "" {
		cfg.rulerBackendURL = v
	}
	if v := getenv("ALERTS_BACKEND_URL"); v != "" && cfg.alertsBackendURL == "" {
		cfg.alertsBackendURL = v
	}
	if v := getenv("PROC_ROOT"); v != "" && cfg.procRoot == "/proc" {
		cfg.procRoot = v
	}
	if v := getenv("HOST_PROC_ROOT"); v != "" && cfg.hostProcRoot == "/proc" {
		cfg.hostProcRoot = v
	}
	if v := getenv("TENANT_MAP"); v != "" && cfg.tenantMapJSON == "" {
		cfg.tenantMapJSON = v
	}
	if v := getenv("TENANT_MAP_FILE"); v != "" && cfg.tenantMapFile == "" {
		cfg.tenantMapFile = v
	}
	if v := getenv("TENANT_LIMITS_ALLOW_PUBLISH"); v != "" && cfg.tenantLimitsAllow == "" {
		cfg.tenantLimitsAllow = v
	}
	if v := getenv("TENANT_DEFAULT_LIMITS"); v != "" && cfg.tenantDefaultJSON == "" {
		cfg.tenantDefaultJSON = v
	}
	if v := getenv("TENANT_LIMITS"); v != "" && cfg.tenantLimitsJSON == "" {
		cfg.tenantLimitsJSON = v
	}
	if v := getenv("OTLP_ENDPOINT"); v != "" && cfg.otlpEndpoint == "" {
		cfg.otlpEndpoint = v
	}
	if v := getenv("OTLP_COMPRESSION"); v != "" && cfg.otlpCompression == "none" {
		cfg.otlpCompression = v
	}
	if v := getenv("OTLP_HEADERS"); v != "" && cfg.otlpHeaders == "" {
		cfg.otlpHeaders = v
	}
	if v := getenv("LABEL_STYLE"); v != "" && cfg.labelStyle == "passthrough" {
		cfg.labelStyle = v
	}
	if v := getenv("FIELD_MAPPING"); v != "" && cfg.fieldMappingJSON == "" {
		cfg.fieldMappingJSON = v
	}
	if v := getenv("FIELD_VALUE_TRANSLATION"); v != "" && cfg.fieldValueJSON == "" {
		cfg.fieldValueJSON = v
	}
	if v := getenv("FIELD_MAPPING_LABEL_MODE"); v != "" && cfg.labelMappingMode == "" {
		cfg.labelMappingMode = v
	}
	if v := getenv("METADATA_FIELD_MODE"); v != "" && cfg.metadataFieldMode == "hybrid" {
		cfg.metadataFieldMode = v
	}
	if v := getenv("TRANSLATE_OTEL_ATTRIBUTES"); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			cfg.translateOTel = &b
		}
	}
	if v := getenv("EXTRA_LABEL_FIELDS"); v != "" && cfg.extraLabelFields == "" {
		cfg.extraLabelFields = v
	}
	if v := getenv("OTEL_SERVICE_NAME"); v != "" && (cfg.serviceName == "" || cfg.serviceName == "loki-vl-proxy") {
		cfg.serviceName = v
	}
	if v := getenv("OTEL_SERVICE_NAMESPACE"); v != "" && cfg.serviceNamespace == "" {
		cfg.serviceNamespace = v
	}
	if v := getenv("OTEL_SERVICE_INSTANCE_ID"); v != "" && cfg.serviceInstanceID == "" {
		cfg.serviceInstanceID = v
	}
	if v := getenv("DEPLOYMENT_ENVIRONMENT"); v != "" && cfg.deploymentEnv == "" {
		cfg.deploymentEnv = v
	}
	return cfg
}

// validateTenantMap ensures every mapping has non-empty AccountID and ProjectID
// that are parseable as non-negative integers fitting in a uint32 (VictoriaLogs
// HTTP header values). Rejects at load time rather than forwarding arbitrary
// strings as upstream headers.
func validateTenantMap(m map[string]proxy.TenantMapping) error {
	for orgID, mapping := range m {
		if _, err := strconv.ParseUint(mapping.AccountID, 10, 32); err != nil {
			return fmt.Errorf("tenant %q: account_id %q is not a valid uint32 integer: %w", orgID, mapping.AccountID, err)
		}
		if _, err := strconv.ParseUint(mapping.ProjectID, 10, 32); err != nil {
			return fmt.Errorf("tenant %q: project_id %q is not a valid uint32 integer: %w", orgID, mapping.ProjectID, err)
		}
	}
	return nil
}

func parseTenantMapJSON(raw string) (map[string]proxy.TenantMapping, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var tenantMap map[string]proxy.TenantMapping
	if err := json.Unmarshal([]byte(raw), &tenantMap); err != nil {
		return nil, err
	}
	if err := validateTenantMap(tenantMap); err != nil {
		return nil, err
	}
	return tenantMap, nil
}

func loadTenantMapFile(path string) (map[string]proxy.TenantMapping, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read tenant-map-file %q: %w", path, err)
	}
	var m map[string]proxy.TenantMapping
	if strings.ToLower(filepath.Ext(path)) == ".json" {
		if err := json.Unmarshal(data, &m); err != nil {
			return nil, fmt.Errorf("parse tenant-map-file %q (JSON): %w", path, err)
		}
	} else {
		if err := yaml.Unmarshal(data, &m); err != nil {
			return nil, fmt.Errorf("parse tenant-map-file %q (YAML): %w", path, err)
		}
	}
	if err := validateTenantMap(m); err != nil {
		return nil, fmt.Errorf("validate tenant-map-file %q: %w", path, err)
	}
	return m, nil
}

// watchTenantMapFile polls path every interval for mtime changes and calls
// p.ReloadTenantMap when the file is updated. Exits when ctx is cancelled.
// Works with Kubernetes ConfigMap volumes: K8s atomically replaces the ..data
// symlink on ConfigMap update; os.Stat follows the symlink and returns the new mtime.
func watchTenantMapFile(ctx context.Context, path string, interval time.Duration, p reloadableProxy, logger *slog.Logger) {
	var lastMod time.Time
	if fi, err := os.Stat(path); err == nil {
		lastMod = fi.ModTime()
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			fi, err := os.Stat(path)
			if err != nil {
				logger.Warn("tenant-map-file: stat failed", "path", path, "error", err)
				continue
			}
			if fi.ModTime().Equal(lastMod) {
				continue
			}
			lastMod = fi.ModTime()
			m, err := loadTenantMapFile(path)
			if err != nil {
				logger.Error("tenant-map-file: reload failed after mtime change", "path", path, "error", err)
				continue
			}
			p.ReloadTenantMap(m)
			logger.Info("tenant-map-file: reloaded after change detected", "path", path, "count", len(m))
		}
	}
}

func parseTenantDefaultLimitsJSON(raw string) (map[string]any, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var limits map[string]any
	if err := json.Unmarshal([]byte(raw), &limits); err != nil {
		return nil, err
	}
	return limits, nil
}

func parseTenantLimitsJSON(raw string) (map[string]map[string]any, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var limits map[string]map[string]any
	if err := json.Unmarshal([]byte(raw), &limits); err != nil {
		return nil, err
	}
	return limits, nil
}

func parseFieldMappingsJSON(raw string) ([]proxy.FieldMapping, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var fieldMappings []proxy.FieldMapping
	if err := json.Unmarshal([]byte(raw), &fieldMappings); err != nil {
		return nil, err
	}
	return fieldMappings, nil
}

// parseFieldMappingFlags reads -field-mapping and -field-mapping-label-mode.
func parseFieldMappingFlags(rawMappings, rawMode string) ([]proxy.FieldMapping, proxy.FieldMappingLabelMode, error) {
	mappings, err := parseFieldMappingsJSON(rawMappings)
	if err != nil {
		return nil, "", fmt.Errorf("parse field mappings: %w", err)
	}
	mode, err := proxy.ParseFieldMappingLabelMode(rawMode)
	if err != nil {
		return nil, "", err
	}
	return mappings, mode, nil
}

func parseDerivedFieldsJSON(raw string) ([]proxy.DerivedField, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	var derivedFields []proxy.DerivedField
	if err := json.Unmarshal([]byte(raw), &derivedFields); err != nil {
		return nil, err
	}
	return derivedFields, nil
}

func parseCustomPatternsSource(raw string) ([]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}

	normalize := func(values []string) []string {
		if len(values) == 0 {
			return nil
		}
		seen := make(map[string]struct{}, len(values))
		out := make([]string, 0, len(values))
		for _, v := range values {
			v = strings.TrimSpace(v)
			if v == "" {
				continue
			}
			if _, ok := seen[v]; ok {
				continue
			}
			seen[v] = struct{}{}
			out = append(out, v)
		}
		if len(out) == 0 {
			return nil
		}
		return out
	}

	var fromJSON []string
	if err := json.Unmarshal([]byte(raw), &fromJSON); err == nil {
		return normalize(fromJSON), nil
	}
	if strings.HasPrefix(raw, "[") {
		return nil, fmt.Errorf("expected valid JSON string array")
	}

	lines := strings.Split(raw, "\n")
	parsed := make([]string, 0, len(lines))
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		parsed = append(parsed, line)
	}
	return normalize(parsed), nil
}

func parseCustomPatterns(inlineRaw, filePath string) ([]string, error) {
	inlinePatterns, err := parseCustomPatternsSource(inlineRaw)
	if err != nil {
		return nil, fmt.Errorf("parse -patterns-custom: %w", err)
	}

	var filePatterns []string
	filePath = strings.TrimSpace(filePath)
	if filePath != "" {
		data, readErr := os.ReadFile(filePath)
		if readErr != nil {
			return nil, fmt.Errorf("read -patterns-custom-file %q: %w", filePath, readErr)
		}
		filePatterns, err = parseCustomPatternsSource(string(data))
		if err != nil {
			return nil, fmt.Errorf("parse -patterns-custom-file %q: %w", filePath, err)
		}
	}

	combined := make([]string, 0, len(inlinePatterns)+len(filePatterns))
	combined = append(combined, inlinePatterns...)
	combined = append(combined, filePatterns...)
	return parseCustomPatternsSource(strings.Join(combined, "\n"))
}

func parseLabelModes(labelStyle, metadataFieldMode string) (proxy.LabelStyle, proxy.MetadataFieldMode, error) {
	ls := proxy.LabelStyle(labelStyle)
	switch ls {
	case proxy.LabelStylePassthrough, proxy.LabelStyleUnderscores:
	default:
		return "", "", fmt.Errorf("invalid -label-style: %q (must be 'passthrough' or 'underscores')", labelStyle)
	}
	mfm := proxy.MetadataFieldMode(metadataFieldMode)
	switch mfm {
	case proxy.MetadataFieldModeNative, proxy.MetadataFieldModeTranslated, proxy.MetadataFieldModeHybrid:
	default:
		return "", "", fmt.Errorf("invalid -metadata-field-mode: %q (must be 'native', 'translated', or 'hybrid')", metadataFieldMode)
	}
	return ls, mfm, nil
}

func parseHeaderMapCSV(s string) map[string]string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	headers := make(map[string]string)
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if k == "" || v == "" {
			continue
		}
		headers[k] = v
	}
	if len(headers) == 0 {
		return nil
	}
	return headers
}

// explicitDuration hands a flag's duration to proxy.Config, where the zero
// value selects the default: a flag's 0 (or a negative value) becomes the
// negative value that means an explicit zero.
func explicitDuration(v time.Duration) time.Duration {
	if v <= 0 {
		return -1
	}
	return v
}

func boolPointer(v bool) *bool {
	return &v
}

func buildOTLPConfig(cfg otlpRuntimeConfig) metrics.OTLPConfig {
	return metrics.OTLPConfig{
		Endpoint:              cfg.endpoint,
		Interval:              cfg.interval,
		Headers:               parseHeaderMapCSV(cfg.headers),
		Compression:           metrics.OTLPCompression(cfg.compression),
		Timeout:               cfg.timeout,
		TLSSkipVerify:         cfg.tlsSkipVerify,
		ServiceName:           cfg.serviceName,
		ServiceNamespace:      cfg.serviceNamespace,
		ServiceVersion:        cfg.serviceVersion,
		ServiceInstanceID:     cfg.serviceInstanceID,
		DeploymentEnvironment: cfg.deploymentEnvironment,
	}
}

func startOTLPMetricsPusher(cfg otlpRuntimeConfig, m *metrics.Metrics, logger *slog.Logger, newPusher otlpPusherFactory) func() {
	if strings.TrimSpace(cfg.endpoint) == "" {
		return func() {}
	}
	pusher := newPusher(buildOTLPConfig(cfg), m)
	pusher.Start()
	logger.Info("otlp metrics push enabled",
		"endpoint", cfg.endpoint,
		"interval", cfg.interval.String(),
		"compression", cfg.compression,
	)
	return pusher.Stop
}

// fleetFlightChecksSources reports whether the fleet flight's source check reads the peers' addresses, so the peer cache
// resolves the names it lists: only with the flight on and the check on.
func fleetFlightChecksSources(cfg proxyRuntimeConfig) bool {
	return cfg.fleetFlight && cfg.fleetFlightSourceCheck
}

func buildProxyConfig(cfg proxyRuntimeConfig) (proxy.Config, error) {
	clientAuth, err := buildClientAuth(cfg.authUsersFile, cfg.authCacheTTL, cfg.authMaxConcurrentVerifications)
	if err != nil {
		return proxy.Config{}, err
	}
	alertsBackendURL := cfg.alertsBackendURL
	if alertsBackendURL == "" {
		alertsBackendURL = cfg.rulerBackendURL
	}
	tenantMap, err := parseTenantMapJSON(cfg.tenantMapJSON)
	if err != nil {
		return proxy.Config{}, fmt.Errorf("parse -tenant-map: %w", err)
	}
	if cfg.tenantMapFile != "" {
		fileMap, err := loadTenantMapFile(cfg.tenantMapFile)
		if err != nil {
			return proxy.Config{}, fmt.Errorf("load -tenant-map-file: %w", err)
		}
		if tenantMap == nil {
			tenantMap = fileMap
		} else {
			for k, v := range fileMap {
				tenantMap[k] = v
			}
		}
	}
	tenantDefaultLimits, err := parseTenantDefaultLimitsJSON(cfg.tenantDefaultLimitsJSON)
	if err != nil {
		return proxy.Config{}, fmt.Errorf("parse default tenant limits: %w", err)
	}
	tenantLimits, err := parseTenantLimitsJSON(cfg.tenantLimitsJSON)
	if err != nil {
		return proxy.Config{}, fmt.Errorf("parse tenant limits: %w", err)
	}
	fieldMappings, labelMappingMode, err := parseFieldMappingFlags(cfg.fieldMappingJSON, cfg.fieldMappingLabelMode)
	if err != nil {
		return proxy.Config{}, err
	}
	ls, mfm, err := parseLabelModes(cfg.labelStyle, cfg.metadataFieldMode)
	if err != nil {
		return proxy.Config{}, err
	}
	durationBuckets, err := metrics.ParseDurationBuckets(cfg.metricsDurationBuckets)
	if err != nil {
		return proxy.Config{}, fmt.Errorf("parse -metrics.duration-buckets: %w", err)
	}
	if cfg.queryStatsMode != "" && cfg.queryStatsMode != proxy.QueryStatsModeLoki && cfg.queryStatsMode != proxy.QueryStatsModeVictoriaLogs {
		return proxy.Config{}, fmt.Errorf("invalid -query-stats-mode: %q (must be 'loki' or 'victorialogs')", cfg.queryStatsMode)
	}
	derivedFields, err := parseDerivedFieldsJSON(cfg.derivedFieldsJSON)
	if err != nil {
		return proxy.Config{}, fmt.Errorf("parse derived fields: %w", err)
	}
	customPatterns, err := parseCustomPatterns(cfg.patternsCustomRaw, cfg.patternsCustomFile)
	if err != nil {
		return proxy.Config{}, err
	}
	tailMode := proxy.TailMode(cfg.tailMode)
	switch tailMode {
	case "", proxy.TailModeAuto:
		tailMode = proxy.TailModeAuto
	case proxy.TailModeNative, proxy.TailModeSynthetic:
	default:
		return proxy.Config{}, fmt.Errorf("invalid -tail.mode: %q (must be 'auto', 'native', or 'synthetic')", cfg.tailMode)
	}
	if cfg.tailBackendRetryWindow < 0 {
		return proxy.Config{}, fmt.Errorf("invalid -tail.backend-retry-window: %s (must be >= 0; 0 closes a tail on the first failed VictoriaLogs call)", cfg.tailBackendRetryWindow)
	}
	if cfg.tailSettleDelay < 0 {
		return proxy.Config{}, fmt.Errorf("invalid -tail.settle-delay: %s (must be >= 0; 0 reads up to now)", cfg.tailSettleDelay)
	}
	if cfg.backendRetryAttempts < 0 {
		return proxy.Config{}, fmt.Errorf("invalid -backend-retry-attempts: %d (must be >= 0; 0 sends every VictoriaLogs read once)", cfg.backendRetryAttempts)
	}
	if cfg.backendRetryMaxWait < 0 {
		return proxy.Config{}, fmt.Errorf("invalid -backend-retry-max-wait: %s (must be >= 0; 0 disables retries)", cfg.backendRetryMaxWait)
	}
	if cfg.backendRetryBudgetRatio < 0 || cfg.backendRetryBudgetRatio > 1 {
		return proxy.Config{}, fmt.Errorf("invalid -backend-retry-budget-ratio: %g (must be between 0 and 1)", cfg.backendRetryBudgetRatio)
	}
	if err := validateHeavyQueryLimits(cfg); err != nil {
		return proxy.Config{}, err
	}
	if err := validateExecutionLimits(cfg); err != nil {
		return proxy.Config{}, err
	}

	var peerCache *cache.PeerCache
	if cfg.peerSelf != "" && cfg.peerDiscovery != "" {
		peerCache = cache.NewPeerCache(cache.PeerConfig{
			SelfAddr:                 cfg.peerSelf,
			ResolvePeerAddrs:         fleetFlightChecksSources(cfg),
			SelfAZ:                   cfg.peerSelfAZ,
			DiscoveryType:            cfg.peerDiscovery,
			DNSName:                  cfg.peerDNS,
			SRVName:                  cfg.peerSRV,
			HTTPPeersURL:             cfg.peerHTTPURL,
			StaticPeers:              cfg.peerStatic,
			Port:                     3100,
			Timeout:                  cfg.peerTimeout,
			ReadHedgeMaxDelay:        peerReadHedgeBound(cfg.peerReadHedgeMaxDelay),
			AuthToken:                cfg.peerAuthToken,
			WriteThrough:             cfg.peerWriteThrough,
			WriteThroughMinTTL:       cfg.peerWriteThroughMinTTL,
			ReplicationFactor:        cfg.peerReplicationFactor,
			PushBufferMaxEntries:     peerPushBufferBound(cfg.peerPushBufferMaxEntries),
			PushBufferMaxBytes:       peerPushBufferBound(cfg.peerPushBufferMaxBytes),
			ReadAheadEnabled:         cfg.peerHotReadAheadEnabled,
			ReadAheadInterval:        cfg.peerHotReadAheadInterval,
			ReadAheadJitter:          cfg.peerHotReadAheadJitter,
			ReadAheadTopN:            cfg.peerHotReadAheadTopN,
			ReadAheadMaxKeys:         cfg.peerHotReadAheadMaxKeysPerInterval,
			ReadAheadMaxBytes:        cfg.peerHotReadAheadMaxBytesPerInterval,
			ReadAheadMaxConcurrency:  cfg.peerHotReadAheadMaxConcurrency,
			ReadAheadMinTTL:          cfg.peerHotReadAheadMinTTL,
			ReadAheadMaxObjectBytes:  cfg.peerHotReadAheadMaxObjectBytes,
			ReadAheadTenantFairShare: cfg.peerHotReadAheadTenantFairShare,
			ReadAheadErrorBackoff:    cfg.peerHotReadAheadErrorBackoff,

			// Peer bulk restore streams this replica serves: 0 serves none or
			// sets no rate, a negative value there.
			BulkServeMaxStreams:        peerPushBufferBound(cfg.peerBulkServeMaxStreams),
			BulkServeMaxBytesPerSecond: peerPushBufferBound(cfg.peerBulkServeMaxBytesPerSecond),
			BulkServeMaxPause:          cfg.peerBulkServeMaxPause,
		})
	}

	return proxy.Config{
		BackendURL:                  cfg.backendURL,
		RulerBackendURL:             cfg.rulerBackendURL,
		AlertsBackendURL:            alertsBackendURL,
		Cache:                       cfg.cache,
		CompatCache:                 cfg.compatCache,
		IndexStore:                  cfg.indexStore,
		IndexStoreTenantMaxBytes:    cfg.indexStoreTenantMaxBytes,
		IndexStoreUnavailable:       cfg.indexStoreUnavailable,
		LogLevel:                    cfg.logLevel,
		MaxConcurrent:               cfg.maxConcurrent,
		RatePerSecond:               cfg.ratePerSecond,
		RateBurst:                   cfg.rateBurst,
		TenantMap:                   tenantMap,
		TenantMapFile:               cfg.tenantMapFile,
		TenantLabel:                 cfg.tenantLabel,
		TenantLimitsAllowPublish:    parseCSV(cfg.tenantLimitsAllowPublish),
		TenantDefaultLimits:         tenantDefaultLimits,
		TenantLimits:                tenantLimits,
		MaxLines:                    cfg.maxLines,
		RangeMetricRowLimit:         cfg.rangeMetricRowLimit,
		OrderedJSONMetricMaxBytes:   cfg.orderedJSONMetricMaxBytes,
		OrderedJSONMetricMaxSamples: cfg.orderedJSONMetricMaxSamples,
		LabelFilterRefillMaxPages:   cfg.labelFilterRefillMaxPages,
		BackendTimeout:              cfg.backendTimeout,
		CBFailThreshold:             cfg.cbFailThreshold,
		CBOpenDuration:              cfg.cbOpenDuration,
		CBWindowDuration:            cfg.cbWindowDuration,
		CoalescerDisabled:           cfg.coalescerDisabled,
		ErrorCache: proxy.ErrorCacheConfig{
			Disabled:     !cfg.errorCacheEnabled,
			TransientTTL: cfg.errorCacheTransientTTL,
			DataTTL:      cfg.errorCacheDataTTL,
			MaxEntries:   cfg.errorCacheMaxEntries,
			MaxBytes:     cfg.errorCacheMaxBytes,
			RefusalTTL:   cfg.errorCacheVLRefusalTTL,
			// A refusal synced to peers needs the peer cache to reach them.
			PeerSyncDisabled: !cfg.errorCachePeerSync,
		},
		VLRefusalPredictionDisabled:        !cfg.vlRefusalPrediction,
		BuildVersion:                       version + "+" + revision,
		BackendMinVersion:                  cfg.backendMinVersion,
		BackendAllowUnsupportedVersion:     cfg.backendAllowUnsupportedVersion,
		BackendVersionCheckTimeout:         cfg.backendVersionCheckTimeout,
		BackendVersionStrict:               cfg.backendVersionStrict,
		BackendVersionURL:                  cfg.backendVersionURL,
		BackendVersionBasicAuth:            cfg.backendVersionBasicAuth,
		BackendVersion:                     cfg.backendVersion,
		BackendVersionReprobeInterval:      cfg.backendVersionReprobeInterval,
		BackendFeatureProbesDisabled:       !cfg.backendFeatureProbes,
		BackendBasicAuth:                   cfg.backendBasicAuth,
		BackendCompression:                 cfg.backendCompression,
		ClientResponseCompression:          cfg.clientResponseCompression,
		ClientResponseCompressionMinBytes:  cfg.clientResponseCompressionMinBytes,
		BackendTLSSkip:                     cfg.backendTLSSkip,
		ForwardHeaders:                     parseForwardHeaders(cfg.forwardHeaders, cfg.forwardAuthorization),
		ForwardCookies:                     parseCSV(cfg.forwardCookies),
		DerivedFields:                      derivedFields,
		StreamResponse:                     cfg.streamResponse,
		EmitStructuredMetadata:             cfg.emitStructuredMetadata,
		BackendDefaultMsgValue:             cfg.backendDefaultMsgValue,
		JSONLineFieldsAsLineKeys:           cfg.jsonLineFieldsAsLineKeys,
		DisableDetectedLevelBodyScan:       !cfg.detectedLevelBodyScan,
		ServiceNameStreamLabelOnly:         cfg.serviceNameStreamLabelOnly,
		StructuredMetadataSeriesIdentity:   cfg.structuredMetadataSeries,
		StreamedAnswerWriteTimeout:         cfg.streamedAnswerWriteTimeout,
		MetadataSeriesMaxReadRows:          seriesReadRowsConfig(cfg.smSeriesReadRows),
		ServiceNameStreamRoute:             cfg.serviceNameStreamRoute,
		ServiceNameStreamRouteMinWindow:    cfg.serviceNameRouteMinWindow,
		ServiceNameStreamRouteViolationTTL: cfg.serviceNameRouteViolationTTL,
		TranslateShadowSample:              cfg.translateShadowSample,
		DisableQueryPlanLowering:           !cfg.queryPlanLowering,
		QueryStatsMode:                     cfg.queryStatsMode,
		QueryStatsExactMetricBytes:         cfg.queryStatsExactMetricBytes,
		QueryStatsExactLogLines:            cfg.queryStatsExactLogLines,
		PatternsEnabled:                    boolPointer(cfg.patternsEnabled),
		DeleteAPIEnabled:                   cfg.deleteAPIEnabled,
		DeleteAPIAuthToken:                 cfg.deleteAPIAuthToken,
		DeleteTombstones:                   cfg.deleteTombstones,
		DeleteTombstoneSyncInterval:        cfg.deleteTombstoneSyncInterval,
		DeleteTombstoneMaxAge:              cfg.deleteTombstoneMaxAge,
		PatternsAutodetectFromQueries:      cfg.patternsAutodetectFromQueries,
		PatternsCounts:                     cfg.patternsCounts,
		PatternsExactMaxLines:              cfg.patternsExactMaxLines,
		PatternsStateMaxBytes:              cfg.patternsStateMaxBytes,
		PatternsStateStreamIdle:            cfg.patternsStateStreamIdle,
		PatternsStateMaxBuildLines:         cfg.patternsStateMaxBuildLines,
		PatternsOwnerForwardTimeout:        cfg.patternsOwnerForwardTimeout,
		PatternsOwnerForwardMargin:         cfg.patternsOwnerForwardMargin,
		FleetFlight: proxy.FleetFlightConfig{
			Disabled:       !cfg.fleetFlight,
			OwnerTimeout:   cfg.fleetFlightOwnerTimeout,
			MaxJoiners:     cfg.fleetFlightMaxJoiners,
			SourceCheckOff: !cfg.fleetFlightSourceCheck,
			PeerRate:       cfg.fleetFlightPeerRate,
		},
		PatternsFullRange:                  cfg.patternsFullRange,
		PatternsTrainHorizon:               cfg.patternsTrainHorizon,
		PatternsLokiRetainFor:              cfg.patternsLokiRetainFor,
		PatternsLokiMaxChunkAge:            cfg.patternsLokiMaxChunkAge,
		PatternsSelectorScope:              cfg.patternsSelectorScope,
		ExactParserSeriesIdentity:          cfg.exactParserSeriesIdentity,
		AlignQueriesWithStep:               cfg.alignQueriesWithStep,
		RangeMetricStepMode:                cfg.rangeMetricStepMode,
		RangeMetricMinStep:                 cfg.rangeMetricMinStep,
		RangeMetricMaxStep:                 cfg.rangeMetricMaxStep,
		RangeMetricStepBudgetBytes:         cfg.rangeMetricStepBudgetBytes,
		RangeMetricMaxPointsPerSeries:      cfg.rangeMetricMaxPointsPerSeries,
		PatternsCustom:                     customPatterns,
		QueryRangeWindowingEnabled:         cfg.queryRangeWindowing,
		QueryRangeSplitInterval:            cfg.queryRangeSplitInterval,
		QueryRangeMaxParallel:              cfg.queryRangeMaxParallel,
		QueryRangeAdaptiveParallel:         cfg.queryRangeAdaptiveParallel,
		QueryRangeParallelMin:              cfg.queryRangeParallelMin,
		QueryRangeParallelMax:              cfg.queryRangeParallelMax,
		QueryRangeLatencyTarget:            cfg.queryRangeLatencyTarget,
		QueryRangeLatencyBackoff:           cfg.queryRangeLatencyBackoff,
		QueryRangeAdaptiveCooldown:         cfg.queryRangeAdaptiveCooldown,
		QueryRangeErrorBackoffThreshold:    cfg.queryRangeErrorBackoffThreshold,
		QueryRangeFreshness:                cfg.queryRangeFreshness,
		QueryRangeRecentCacheTTL:           cfg.queryRangeRecentCacheTTL,
		QueryRangeHistoryCacheTTL:          cfg.queryRangeHistoryTTL,
		QueryRangePrefilterIndexStats:      cfg.queryRangePrefilterIndexStats,
		QueryRangePrefilterMinWindows:      cfg.queryRangePrefilterMinWindows,
		QueryRangeSpanMax:                  cfg.queryRangeSpanMax,
		QueryRangeStreamAwareBatching:      cfg.queryRangeStreamAwareBatching,
		QueryRangeExpensiveHitThreshold:    cfg.queryRangeExpensiveHitThreshold,
		QueryRangeExpensiveMaxParallel:     cfg.queryRangeExpensiveMaxParallel,
		QueryRangeAlignWindows:             cfg.queryRangeAlignWindows,
		QueryRangeExtentCache:              cfg.queryRangeExtentCache,
		QueryRangeExtentCacheTTL:           cfg.queryRangeExtentCacheTTL,
		ParseRiskProbeCacheTTL:             explicitDuration(cfg.parseRiskProbeCacheTTL),
		ParseRiskProbeSettle:               explicitDuration(cfg.parseRiskProbeSettle),
		QueryRangeWindowTimeout:            cfg.queryRangeWindowTimeout,
		QueryRangePartialResponses:         cfg.queryRangePartialResponses,
		QueryRangeBackgroundWarm:           cfg.queryRangeBackgroundWarm,
		QueryRangeBackgroundWarmMaxWindows: cfg.queryRangeBackgroundWarmMaxWindows,
		RecentTailRefreshEnabled:           cfg.recentTailRefreshEnabled,
		RecentTailRefreshWindow:            cfg.recentTailRefreshWindow,
		RecentTailRefreshMaxStaleness:      cfg.recentTailRefreshMaxStaleness,
		AuthEnabled:                        cfg.authEnabled,
		RequireTenantHeader:                cfg.requireTenantHeader,
		AllowGlobalTenant:                  cfg.allowGlobalTenant,
		StrictTenantRouting:                cfg.strictTenantRouting,
		ForwardTenantHeader:                cfg.forwardTenantHeader,
		RegisterInstrumentation:            cfg.registerInstrumentation,
		EnablePprof:                        cfg.enablePprof,
		EnableQueryAnalytics:               cfg.enableQueryAnalytics,
		BasicQueryAnalytics:                cfg.basicQueryAnalytics,
		Tracing:                            cfg.tracing,
		AdminAuthToken:                     cfg.adminAuthToken,
		ClientAuth:                         clientAuth,
		TailAllowedOrigins:                 parseCSV(cfg.tailAllowedOrigins),
		TailMode:                           tailMode,
		TailBackendRetryWindow:             cfg.tailBackendRetryWindow,
		TailSettleDelay:                    explicitDuration(cfg.tailSettleDelay),
		StatsMemoryMaxParts:                cfg.statsMemoryMaxParts,
		BackendRetryAttempts:               cfg.backendRetryAttempts,
		BackendRetryMaxWait:                cfg.backendRetryMaxWait,
		BackendRetryBudgetRatio:            cfg.backendRetryBudgetRatio,
		MetricsMaxTenants:                  cfg.metricsMaxTenants,
		MetricsMaxClients:                  cfg.metricsMaxClients,
		MetricsTrustProxyHeaders:           cfg.metricsTrustProxyHeaders,
		LogRequestSampleRate:               cfg.logRequestSampleRate,
		LogStatsInterval:                   cfg.logStatsInterval,
		LogRateThreshold:                   cfg.logRateThreshold,
		MetricsExportSensitiveLabels:       cfg.metricsExportSensitiveLabels,
		MetricsMaxConcurrency:              cfg.metricsMaxConcurrency,
		MetricsDurationBuckets:             durationBuckets,
		LabelCacheTTL:                      cfg.labelCacheTTL,
		AnswerCacheTTLs:                    cfg.answerCacheTTLs,
		AnswerCacheSettledTTLs:             cfg.answerCacheSettledTTLs,
		AnswerCacheSettledDeleteQuiet:      cfg.answerCacheSettledDeleteQuiet,
		WarmupMaxJitter:                    cfg.warmupMaxJitter,
		CacheShutdownFlushTimeout:          cfg.cacheShutdownFlushTimeout,
		CacheStartupWarmBytes:              cfg.cacheStartupWarmBytes,
		CacheStartupWarmTimeout:            cfg.cacheStartupWarmTimeout,
		CacheHandoverScope:                 cfg.cacheHandoverScope,
		CacheStartupPeerRestore:            cfg.cacheStartupPeerRestore,
		CacheStartupPeerRestoreConcurrency: cfg.cacheStartupPeerRestoreConcurrency,
		CacheStartupPeerRestoreMaxBytesPS:  cfg.cacheStartupPeerRestoreMaxBytesPS,
		DisableLabelsCacheWarm:             !cfg.labelsCacheWarm,
		LogQLDottedNames:                   cfg.logqlDottedNames,
		LabelBrowseExtensions:              cfg.labelBrowseExtensions,
		DisableErrorMessageField:           !cfg.errorResponseMessageField,
		LabelStyle:                         ls,
		MetadataFieldMode:                  mfm,
		TranslateOTel:                      cfg.translateOTel,
		FieldMappings:                      fieldMappings,
		FieldValueTranslation:              cfg.fieldValueTranslation,
		FieldMappingLabelMode:              labelMappingMode,
		StreamFields:                       parseCSV(cfg.streamFieldsCSV),
		ExtraLabelFields:                   parseCSV(cfg.extraLabelFieldsCSV),
		LogOrderIndexField:                 cfg.logOrderIndexField,
		LogOrderSourceField:                cfg.logOrderSourceField,
		LogOrderArchive:                    cfg.logOrderArchive,
		LogOrderArchiveSHA256:              cfg.logOrderArchiveSHA256,
		LogOrderJSONField:                  cfg.logOrderJSONField,
		LogOrderMetricSince:                cfg.logOrderMetricSince,
		LogOrderMetadata:                   cfg.logOrderMetadata,
		LogOrderHistory:                    cfg.logOrderHistory,
		LogOrderHistoryMaxPages:            cfg.logOrderHistoryMaxPages,
		LabelValuesIndexedCache:            cfg.labelValuesIndexedCache,
		LabelValuesHotLimit:                cfg.labelValuesHotLimit,
		LabelValuesIndexMaxEntries:         cfg.labelValuesIndexMaxEntries,
		LabelValuesIndexPersistPath:        cfg.labelValuesIndexPersistPath,
		LabelValuesIndexPersistInterval:    cfg.labelValuesIndexPersistInterval,
		LabelValuesIndexStartupStale:       cfg.labelValuesIndexStartupStale,
		LabelValuesIndexPeerWarmTimeout:    cfg.labelValuesIndexPeerWarmTimeout,
		PatternsPersistPath:                cfg.patternsPersistPath,
		PatternsPersistInterval:            cfg.patternsPersistInterval,
		PatternsStartupStale:               cfg.patternsStartupStale,
		PatternsPeerWarmTimeout:            cfg.patternsPeerWarmTimeout,
		PeerCache:                          peerCache,
		PeerAuthToken:                      cfg.peerAuthToken,
		CacheKeySecret:                     cfg.cacheKeySecret,
		PeerInsecureIPAllowlist:            cfg.peerInsecureIPAllowlist,
		ColdBackend: proxy.ColdBackendConfig{
			URL:             cfg.coldBackendURL,
			Boundary:        cfg.coldBackendBoundary,
			Overlap:         cfg.coldBackendOverlap,
			Enabled:         cfg.coldBackendEnabled,
			ManifestRefresh: cfg.coldBackendManifestRefresh,
			Timeout:         cfg.coldBackendTimeout,
		},
		DefaultMaxQueryLength:                    cfg.defaultMaxQueryLength,
		MaxEntriesLimitCap:                       cfg.maxEntriesLimitPerQueryCap,
		NumericFilterGuardMaxQueryBytes:          cfg.numericGuardMaxQueryBytes,
		NumericFilterProbeSlices:                 cfg.numericProbeSlices,
		NumericFilterProbeMinSlice:               cfg.numericProbeMinSlice,
		NumericFilterProbeMaxSlice:               cfg.numericProbeMaxSlice,
		NumericFilterProbeMinWindow:              cfg.numericProbeMinWindow,
		NumericFilterProbeCleanTTL:               cfg.numericProbeCleanTTL,
		NumericFilterProbeMemoEntries:            cfg.numericProbeMemoEntries,
		MaxStatsQuerySeries:                      cfg.maxStatsQuerySeries,
		DrilldownSeriesLimitMode:                 cfg.drilldownSeriesLimitMode,
		DrilldownSeriesLimitSplitInterval:        cfg.drilldownSeriesLimitSplit,
		DrilldownSeriesLimitInstantSplitInterval: cfg.drilldownSeriesLimitInstantSplit,
		StatsQueryRangeConcurrency:               cfg.statsQueryRangeConcurrency,
		BackendMaxConcurrentHeavyQueries:         cfg.backendMaxConcurrentHeavyQueries,
		BackendStatsSplitMaxParts:                cfg.backendStatsSplitMaxParts,
		ExecutionLimits: proxy.ExecutionLimitsConfig{
			BackendMaxBufferedResponseBytes:   cfg.backendMaxBufferedResponseBytes,
			QueryRangeStepsOversizeBytes:      cfg.queryRangeStepsOversizeBytes,
			BackendMaxDecodedResponseBytes:    cfg.backendMaxDecodedResponseBytes,
			BinaryMetricMaxOperandBytes:       cfg.binaryMetricMaxOperandBytes,
			BinaryMetricMaxArrays:             cfg.binaryMetricMaxArrays,
			MultiTenantMaxFanout:              cfg.multiTenantMaxFanout,
			MultiTenantMaxMergedResponseBytes: cfg.multiTenantMaxMergedResponseBytes,
			MaxEntriesLimitPerQuery:           cfg.maxEntriesLimitPerQuery,
			DetectedFieldsMaxScanLines:        cfg.detectedFieldsMaxScanLines,
			PatternsMaxBackendRows:            cfg.patternsMaxBackendRows,
			PatternsSecondPassMaxRows:         cfg.patternsSecondPassMaxRows,
			PatternsSecondPassMaxWindows:      cfg.patternsSecondPassMaxWindows,
			PatternsMaxCountsRows:             cfg.patternsMaxCountsRows,
			DetectedLabelsMaxStreams:          cfg.detectedLabelsMaxStreams,
			DrilldownMaxStatsBuckets:          cfg.drilldownMaxStatsBuckets,
			MaxZeroFillBuckets:                cfg.maxZeroFillBuckets,
			MaxQueryLengthBytes:               cfg.maxQueryLengthBytes,
			MaxQueryASTNodes:                  cfg.maxQueryASTNodes,
			MaxQueryNestingDepth:              cfg.maxQueryNestingDepth,
			MaxQueryPlanTime:                  explicitDuration(cfg.maxQueryPlanTime),
			OwnLimitStatus:                    cfg.ownLimitStatus,
			InventoryCountBudget:              explicitDuration(cfg.inventoryCountBudget),
			InventoryCountSlowFor:             explicitDuration(cfg.inventoryCountSlowFor),
			LabelValuesMaxResponseBytes:       cfg.labelValuesMaxResponseBytes,
			BinaryMetricMaxEvaluations:        cfg.binaryMetricMaxEvaluations,
			BinaryMetricMaxDepth:              cfg.binaryMetricMaxDepth,
			MaxDeleteTasksPerTenant:           cfg.maxDeleteTasksPerTenant,
			BinaryMetricMaxOperandSamples:     cfg.binaryMetricMaxOperandSamples,
			BinaryMetricMaxOutputSamples:      cfg.binaryMetricMaxOutputSamples,
			MetricEvalMaxPoints:               cfg.metricEvalMaxPoints,
			TemplateFunctionMaxBytes:          cfg.templateFunctionMaxBytes,
			TemplateRegexpMaxWork:             cfg.templateRegexpMaxWork,
			JSONErrorCheckMaxProbes:           cfg.jsonErrorCheckMaxProbes,
			JSONErrorCheckMaxProbeDepth:       cfg.jsonErrorCheckMaxProbeDepth,
			JSONErrorCheckMaxHits:             cfg.jsonErrorCheckMaxHits,
			JSONErrorCheckMaxLookups:          cfg.jsonErrorCheckMaxLookups,
			JSONErrorCheckLookupRows:          cfg.jsonErrorCheckLookupRows,
			JSONErrorCheckCensusRows:          cfg.jsonErrorCheckCensusRows,
			JSONErrorCheckMemoMaxEntries:      cfg.jsonErrorCheckMemoMaxEntries,
			JSONErrorCheckMemoMaxBytes:        cfg.jsonErrorCheckMemoMaxBytes,
			JSONErrorCheckMemoMaxTextBytes:    cfg.jsonErrorCheckMemoMaxTextBytes,
			SeriesMaxResponseBytes:            cfg.seriesMaxResponseBytes,
		},
		BackendHeavyQueryQueueWait:          cfg.backendHeavyQueryQueueWait,
		BackendHeavyQueryMinRange:           cfg.backendHeavyQueryMinRange,
		BackendMaxConcurrentMetadataScans:   cfg.backendMaxConcurrentMetadataScans,
		BackendMinConcurrentMetadataScans:   cfg.backendMinConcurrentMetadataScans,
		BackendMetadataScanMemoryHeadroom:   cfg.backendMetadataScanMemoryHeadroom,
		BackendMetadataScanLatencyTolerance: cfg.backendMetadataScanLatencyTolerance,
		MetadataInventoryParallelism:        inventoryParallelismConfig(cfg.metadataInventoryParallelism),
		MetadataInventoryPrefetch:           cfg.metadataInventoryPrefetch,
		MetadataInventoryMaxConcurrentReads: cfg.metadataInventoryMaxConcurrentReads,
		MetadataInventoryWarmHorizon:        cfg.metadataInventoryWarmHorizon,
		MetadataInventoryWarmTenants:        cfg.metadataInventoryWarmTenants,
		MetadataInventoryWarmLabelValues:    cfg.metadataInventoryWarmLabelValues,
		MetadataInventoryWarmHighCard:       cfg.metadataInventoryWarmHighCard,
		DrilldownBurstWindowMs:              cfg.drilldownBurstWindowMs,
		DrilldownBurstMaxFields:             cfg.drilldownBurstMaxFields,
		DrilldownFieldBatchWindowMs:         cfg.drilldownFieldBatchWindowMs,
		DrilldownFieldBatchMaxFields:        cfg.drilldownFieldBatchMaxFields,
		StatsQueryRangeInterQueryDelayMs:    cfg.statsQueryRangeInterQueryDelayMs,
		DebugLogRawQueries:                  cfg.debugLogRawQueries,
		DebugVLCallsHeader:                  cfg.debugVLCallsHeader,
		SlowQueryThreshold:                  cfg.slowQueryThreshold,
		SlowUpstreamThreshold:               cfg.slowUpstreamThreshold,
		SlowQueryLogRawQueries:              cfg.slowQueryLogRawQueries,
		LogCompact:                          cfg.logCompact,
		LogFieldSchema:                      cfg.logFieldSchema,
		LogBodyFormat:                       cfg.logBodyFormat,
		SlowQueryLogLevel:                   cfg.slowQueryLogLevel,
		LogUserHeader:                       cfg.logUserHeader,
		LogUserHeaderTrustedCIDRs:           cfg.logUserHeaderTrustedCIDRs,
		MetadataDefaultLookback:             cfg.metadataDefaultLookback,
		MetadataCacheFreshness:              cfg.metadataCacheFreshness,
		MaxStatsCacheFreshness:              cfg.maxStatsCacheFreshness,
		MetadataMaxStaleness:                cfg.metadataMaxStaleness,
		MetadataEdgeRefreshBudget:           cfg.metadataEdgeRefreshBudget,
		DrilldownMaxStaleness:               cfg.drilldownMaxStaleness,
		DrilldownAnswerBudget:               cfg.drilldownAnswerBudget,
		DrilldownMaxBackgroundRefreshes:     cfg.drilldownMaxBackgroundRefreshes,
		DrilldownChartMaxBytes:              cfg.drilldownChartMaxBytes,
		DrilldownScanTimeout:                cfg.drilldownScanTimeout,
	}, nil
}

// validateExecutionLimits rejects negative limits; 0 selects the built-in
// default of each flag, and any positive value is accepted so operators can
// raise a limit as well as lower it.
// peerPushBufferBound maps a push buffer flag to cache.PeerConfig, where 0
// means the default and a negative value turns buffering off.
func peerPushBufferBound[T int | int64](flag T) T {
	if flag == 0 {
		return -1
	}
	return flag
}

// peerReadHedgeBound maps -peer-read-hedge-max-delay to the peer cache's
// setting: 0 (hedging off) is a negative value there, where 0 is the default.
func peerReadHedgeBound(flag time.Duration) time.Duration {
	if flag == 0 {
		return -1
	}
	return flag
}

// validateOwnLimitStatus checks -own-limit-status: 0 (Loki's status for the
// class) or an HTTP error status.
func validateOwnLimitStatus(cfg proxyRuntimeConfig) error {
	if s := cfg.ownLimitStatus; s != 0 && (s < 400 || s > 599) {
		return fmt.Errorf("invalid -own-limit-status=%d (must be 0, Loki's status for the class, or a 4xx or 5xx status)", s)
	}
	return nil
}

// validatePatternsLokiModel checks the flags that set the retention and chunk age of Loki's pattern ingester and the
// horizon the pattern state trains over.
func validatePatternsLokiModel(cfg proxyRuntimeConfig) error {
	if cfg.patternsLokiRetainFor < 0 || cfg.patternsLokiRetainFor > 7*24*time.Hour {
		return fmt.Errorf("invalid -patterns-loki-retain-for: %s (must be between 0, Loki's 3h, and 168h)", cfg.patternsLokiRetainFor)
	}
	if cfg.patternsLokiMaxChunkAge < 0 || cfg.patternsLokiMaxChunkAge > 24*time.Hour ||
		cfg.patternsLokiMaxChunkAge != 0 && cfg.patternsLokiRetainFor != 0 && cfg.patternsLokiMaxChunkAge > cfg.patternsLokiRetainFor ||
		cfg.patternsLokiMaxChunkAge != 0 && cfg.patternsLokiRetainFor == 0 && cfg.patternsLokiMaxChunkAge > 3*time.Hour {
		return fmt.Errorf("invalid -patterns-loki-max-chunk-age: %s (must be between 0, Loki's 1h, and 24h, and at most -patterns-loki-retain-for)", cfg.patternsLokiMaxChunkAge)
	}
	if cfg.patternsTrainHorizon < 0 || cfg.patternsTrainHorizon > 7*24*time.Hour {
		return fmt.Errorf("invalid -patterns-train-horizon: %s (must be between 0, the default, and 168h; a value under 3h trains from Loki's retention)", cfg.patternsTrainHorizon)
	}
	return nil
}

func validateExecutionLimits(cfg proxyRuntimeConfig) error {
	for _, limit := range []struct {
		flag  string
		value int
	}{
		{"-backend-max-buffered-response-bytes", cfg.backendMaxBufferedResponseBytes},
		{"-query-range-steps-oversize-bytes", cfg.queryRangeStepsOversizeBytes},
		{"-backend-max-decoded-response-bytes", cfg.backendMaxDecodedResponseBytes},
		{"-binary-metric-max-operand-bytes", cfg.binaryMetricMaxOperandBytes},
		{"-binary-metric-max-arrays", cfg.binaryMetricMaxArrays},
		{"-binary-metric-max-evaluations", cfg.binaryMetricMaxEvaluations},
		{"-binary-metric-max-depth", cfg.binaryMetricMaxDepth},
		{"-max-delete-tasks-per-tenant", cfg.maxDeleteTasksPerTenant},
		{"-binary-metric-max-operand-samples", cfg.binaryMetricMaxOperandSamples},
		{"-binary-metric-max-output-samples", cfg.binaryMetricMaxOutputSamples},
		{"-metric-eval-max-points", cfg.metricEvalMaxPoints},
		{"-template-function-max-bytes", cfg.templateFunctionMaxBytes},
		{"-template-regexp-max-work", cfg.templateRegexpMaxWork},
		{"-json-error-check-max-probes", cfg.jsonErrorCheckMaxProbes},
		{"-json-error-check-max-probe-depth", cfg.jsonErrorCheckMaxProbeDepth},
		{"-json-error-check-max-hits", cfg.jsonErrorCheckMaxHits},
		{"-json-error-check-max-lookups", cfg.jsonErrorCheckMaxLookups},
		{"-json-error-check-lookup-rows", cfg.jsonErrorCheckLookupRows},
		{"-json-error-check-census-rows", cfg.jsonErrorCheckCensusRows},
		{"-json-error-check-memo-max-entries", cfg.jsonErrorCheckMemoMaxEntries},
		{"-json-error-check-memo-max-bytes", cfg.jsonErrorCheckMemoMaxBytes},
		{"-json-error-check-memo-max-text-bytes", cfg.jsonErrorCheckMemoMaxTextBytes},
		{"-multi-tenant-max-fanout", cfg.multiTenantMaxFanout},
		{"-multi-tenant-max-merged-response-bytes", cfg.multiTenantMaxMergedResponseBytes},
		{"-max-entries-limit-per-query", cfg.maxEntriesLimitPerQuery},
		{"-detected-fields-max-scan-lines", cfg.detectedFieldsMaxScanLines},
		{"-patterns-max-backend-rows", cfg.patternsMaxBackendRows},
		{"-patterns-second-pass-max-rows", cfg.patternsSecondPassMaxRows},
		{"-patterns-second-pass-max-windows", cfg.patternsSecondPassMaxWindows},
		{"-patterns-max-counts-rows", cfg.patternsMaxCountsRows},
		{"-detected-labels-max-streams", cfg.detectedLabelsMaxStreams},
		{"-drilldown-max-stats-buckets", cfg.drilldownMaxStatsBuckets},
		{"-max-zero-fill-buckets", cfg.maxZeroFillBuckets},
		{"-max-query-length-bytes", cfg.maxQueryLengthBytes},
		{"-max-query-ast-nodes", cfg.maxQueryASTNodes},
		{"-max-query-nesting-depth", cfg.maxQueryNestingDepth},
		{"-label-values-max-response-bytes", cfg.labelValuesMaxResponseBytes},
		{"-series-max-response-bytes", cfg.seriesMaxResponseBytes},
		{"-error-cache-max-entries", cfg.errorCacheMaxEntries},
		{"-error-cache-max-bytes", cfg.errorCacheMaxBytes},
		{"-numeric-filter-guard-max-query-bytes", cfg.numericGuardMaxQueryBytes},
		{"-numeric-filter-probe-slices", cfg.numericProbeSlices},
		{"-numeric-filter-probe-memo-entries", cfg.numericProbeMemoEntries},
	} {
		if limit.value < 0 {
			return fmt.Errorf("invalid %s: %d (must be >= 0; 0 uses the built-in default)", limit.flag, limit.value)
		}
	}
	for _, d := range []struct {
		flag  string
		value time.Duration
	}{
		{"-numeric-filter-probe-min-slice", cfg.numericProbeMinSlice},
		{"-numeric-filter-probe-max-slice", cfg.numericProbeMaxSlice},
		{"-numeric-filter-probe-min-window", cfg.numericProbeMinWindow},
		{"-numeric-filter-probe-clean-ttl", cfg.numericProbeCleanTTL},
	} {
		if d.value < 0 {
			return fmt.Errorf("invalid %s: %s (must be >= 0; 0 uses the built-in default)", d.flag, d.value)
		}
	}
	if cfg.maxQueryPlanTime < 0 {
		return fmt.Errorf("invalid -max-query-plan-time=%s (must be >= 0; 0 turns the planning budget off)", cfg.maxQueryPlanTime)
	}
	if cfg.inventoryCountBudget < 0 || cfg.inventoryCountSlowFor < 0 {
		return fmt.Errorf("invalid -inventory-count-budget=%s / -inventory-count-slow-for=%s (must be >= 0; 0 turns each off)", cfg.inventoryCountBudget, cfg.inventoryCountSlowFor)
	}
	if cfg.errorCacheTransientTTL < 0 || cfg.errorCacheDataTTL < 0 || cfg.errorCacheVLRefusalTTL < 0 {
		return fmt.Errorf("invalid -error-cache-transient-ttl=%s / -error-cache-data-ttl=%s / -error-cache-vl-refusal-ttl=%s (must be >= 0; 0 holds no failure of that class)", cfg.errorCacheTransientTTL, cfg.errorCacheDataTTL, cfg.errorCacheVLRefusalTTL)
	}
	if cfg.peerReadHedgeMaxDelay < 0 {
		return fmt.Errorf("invalid -peer-read-hedge-max-delay=%s (must be >= 0; 0 turns hedged peer reads off)", cfg.peerReadHedgeMaxDelay)
	}
	if cfg.cacheStartupPeerRestoreConcurrency < 0 || cfg.peerBulkServeMaxStreams < 0 || cfg.peerBulkServeMaxBytesPerSecond < 0 || cfg.peerBulkServeMaxPause < 0 || cfg.cacheStartupPeerRestoreMaxBytesPS < 0 {
		return fmt.Errorf("invalid -cache-startup-peer-restore-concurrency=%d / -peer-bulk-serve-max-streams=%d / -peer-bulk-serve-max-bytes-per-second=%d (must be >= 0)", cfg.cacheStartupPeerRestoreConcurrency, cfg.peerBulkServeMaxStreams, cfg.peerBulkServeMaxBytesPerSecond)
	}
	if cfg.peerPushBufferMaxEntries < 0 || cfg.peerPushBufferMaxBytes < 0 {
		return fmt.Errorf("invalid -peer-push-buffer-max-entries=%d / -peer-push-buffer-max-bytes=%d (must be >= 0; 0 turns the peer push buffer off)", cfg.peerPushBufferMaxEntries, cfg.peerPushBufferMaxBytes)
	}
	if cfg.patternsExactMaxLines < 0 {
		return fmt.Errorf("invalid -patterns-exact-max-lines: %d (must be >= 0; 0 turns the exact reading off)", cfg.patternsExactMaxLines)
	}
	if cfg.patternsStateMaxBytes < 0 {
		return fmt.Errorf("invalid -patterns-state-max-bytes: %d (must be >= 0; 0 turns the pattern state off)", cfg.patternsStateMaxBytes)
	}
	if cfg.patternsStateMaxBuildLines < 0 {
		return fmt.Errorf("invalid -patterns-state-max-build-lines: %d (must be >= 0; 0 builds no state in the background)", cfg.patternsStateMaxBuildLines)
	}
	if cfg.patternsOwnerForwardTimeout < 0 {
		return fmt.Errorf("invalid -patterns-owner-forward-timeout: %s (must be >= 0; 0 uses the default)", cfg.patternsOwnerForwardTimeout)
	}
	if cfg.patternsOwnerForwardMargin < 0 {
		return fmt.Errorf("invalid -patterns-owner-forward-margin: %s (must be >= 0)", cfg.patternsOwnerForwardMargin)
	}
	if cfg.fleetFlightOwnerTimeout < 0 {
		return fmt.Errorf("invalid -fleet-flight-owner-timeout: %s (must be >= 0; 0 uses the default)", cfg.fleetFlightOwnerTimeout)
	}
	if cfg.fleetFlightPeerRate < 0 {
		return fmt.Errorf("invalid -fleet-flight-peer-rate: %d (must be >= 0; 0 uses the default)", cfg.fleetFlightPeerRate)
	}
	if cfg.fleetFlightMaxJoiners < 0 {
		return fmt.Errorf("invalid -fleet-flight-max-joiners: %d (must be >= 0; 0 uses the default)", cfg.fleetFlightMaxJoiners)
	}
	if err := validatePatternsLokiModel(cfg); err != nil {
		return err
	}
	if cfg.patternsStateStreamIdle < 0 {
		return fmt.Errorf("invalid -patterns-state-stream-idle: %s (must be > 0)", cfg.patternsStateStreamIdle)
	}
	// The tail call keeps this function under the complexity bound.
	return validateOwnLimitStatus(cfg)
}

// inventoryParallelismConfig maps the flag (0 = off) to proxy.Config, where 0
// selects the default and a negative value turns the inventory off.
func inventoryParallelismConfig(flagValue int) int {
	if flagValue == 0 {
		return -1
	}
	return flagValue
}

func resolveLogOrderPages(pages int, explicit bool, archive, field string) int {
	if !explicit && (archive != "" || field != "") {
		return proxy.LogOrderVerificationPages()
	}
	return pages
}

func validateHeavyQueryLimits(cfg proxyRuntimeConfig) error {
	if cfg.logOrderHistoryMaxPages < 0 {
		return fmt.Errorf("invalid -log-order-history-max-pages: %d (must be >= 0)", cfg.logOrderHistoryMaxPages)
	}
	if cfg.labelFilterRefillMaxPages < 0 {
		return fmt.Errorf("invalid -label-filter-refill-max-pages: %d (must be >= 0; 0 reads no further page)", cfg.labelFilterRefillMaxPages)
	}
	if cfg.backendStatsSplitMaxParts < 0 || cfg.backendStatsSplitMaxParts > proxy.MaxBackendStatsSplitParts {
		return fmt.Errorf("invalid -backend-stats-split-max-parts: %d (must be between 0 and %d; 0 or 1 reads every scan as one call)", cfg.backendStatsSplitMaxParts, proxy.MaxBackendStatsSplitParts)
	}
	if cfg.backendMaxConcurrentHeavyQueries < 0 {
		return fmt.Errorf("invalid -backend-max-concurrent-heavy-queries: %d (must be >= 0; 0 disables the limiter)", cfg.backendMaxConcurrentHeavyQueries)
	}
	if cfg.orderedJSONMetricMaxSamples < 0 {
		return fmt.Errorf("invalid -ordered-json-metric-max-samples: %d (must be >= 0; 0 uses the default)", cfg.orderedJSONMetricMaxSamples)
	}
	if cfg.backendHeavyQueryQueueWait < 0 {
		return fmt.Errorf("invalid -backend-heavy-query-queue-wait: %s (must be >= 0)", cfg.backendHeavyQueryQueueWait)
	}
	if cfg.backendMaxConcurrentMetadataScans < 0 {
		return fmt.Errorf("invalid -backend-max-concurrent-metadata-scans: %d (must be >= 0; 0 disables the limiter)", cfg.backendMaxConcurrentMetadataScans)
	}
	// 0 means "built-in default" for the floor and the tolerance, as for the
	// other adaptive knobs; only explicit nonsense is refused.
	if cfg.backendMinConcurrentMetadataScans < 0 {
		return fmt.Errorf("invalid -backend-min-concurrent-metadata-scans: %d (must be >= 1; 0 uses the default)", cfg.backendMinConcurrentMetadataScans)
	}
	if cfg.backendMaxConcurrentMetadataScans > 0 && cfg.backendMinConcurrentMetadataScans > cfg.backendMaxConcurrentMetadataScans {
		return fmt.Errorf("invalid -backend-min-concurrent-metadata-scans: %d (must be <= -backend-max-concurrent-metadata-scans=%d)", cfg.backendMinConcurrentMetadataScans, cfg.backendMaxConcurrentMetadataScans)
	}
	if cfg.backendMetadataScanMemoryHeadroom < 0 || cfg.backendMetadataScanMemoryHeadroom >= 1 {
		return fmt.Errorf("invalid -backend-metadata-scan-memory-headroom: %g (must be >= 0 and < 1; 0 disables the memory gate)", cfg.backendMetadataScanMemoryHeadroom)
	}
	if cfg.backendVersionReprobeInterval < 0 {
		return fmt.Errorf("invalid -backend-version-reprobe-interval: %s (must be >= 0; 0 disables the periodic round)", cfg.backendVersionReprobeInterval)
	}
	if cfg.maxStatsCacheFreshness < 0 {
		return fmt.Errorf("invalid -max-stats-cache-freshness: %s (must be >= 0)", cfg.maxStatsCacheFreshness)
	}
	if cfg.metadataInventoryParallelism < 0 {
		return fmt.Errorf("invalid -metadata-inventory-parallelism: %d (must be >= 0; 0 turns the inventory off)", cfg.metadataInventoryParallelism)
	}
	if t := cfg.backendMetadataScanLatencyTolerance; t < 0 || (t > 0 && t < 1) {
		return fmt.Errorf("invalid -backend-metadata-scan-latency-tolerance: %g (must be >= 1; 0 uses the default)", cfg.backendMetadataScanLatencyTolerance)
	}
	if s := cfg.translateShadowSample; s < 0 || s > 1 || math.IsNaN(s) {
		return fmt.Errorf("invalid -translate-shadow-sample: %g (must be between 0 and 1; 0 turns it off)", s)
	}
	if (cfg.backendMaxConcurrentHeavyQueries > 0 || cfg.backendMaxConcurrentMetadataScans > 0) && cfg.backendHeavyQueryMinRange <= 0 {
		return fmt.Errorf("invalid -backend-heavy-query-min-range: %s (must be > 0)", cfg.backendHeavyQueryMinRange)
	}
	return nil
}

// validateServerTLS refuses listener settings that would quietly leave the
// listener on plain HTTP. The server serves HTTPS only when both
// -tls-cert-file and -tls-key-file are set, so one without the other, or a
// client CA or required client certificates without them, would start a
// plain HTTP listener that checks no client certificate.
func validateServerTLS(certFile, keyFile, clientCAFile string, requireClientCert bool) error {
	hasCert, hasKey := strings.TrimSpace(certFile) != "", strings.TrimSpace(keyFile) != ""
	if hasCert != hasKey {
		return errors.New("-tls-cert-file and -tls-key-file must be set together; with only one of them the listener would serve plain HTTP")
	}
	if !hasCert && (strings.TrimSpace(clientCAFile) != "" || requireClientCert) {
		return errors.New("-tls-client-ca-file and -tls-require-client-cert need -tls-cert-file and -tls-key-file; without them the listener would serve plain HTTP and check no client certificate")
	}
	return nil
}

func buildServerTLSConfig(clientCAFile string, requireClientCert bool) (*tls.Config, error) {
	if clientCAFile == "" {
		if requireClientCert {
			return nil, fmt.Errorf("tls-client-ca-file is required when tls-require-client-cert is enabled")
		}
		return nil, nil
	}

	caPEM, err := os.ReadFile(clientCAFile)
	if err != nil {
		return nil, fmt.Errorf("read client CA file: %w", err)
	}

	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("failed to parse client CA PEM")
	}

	clientAuth := tls.VerifyClientCertIfGiven
	if requireClientCert {
		clientAuth = tls.RequireAndVerifyClientCert
	}

	return &tls.Config{
		MinVersion: tls.VersionTLS12,
		ClientCAs:  pool,
		ClientAuth: clientAuth,
	}, nil
}

func buildHTTPServer(opts serverRuntimeOptions) (*http.Server, error) {
	srv := &http.Server{
		Addr:              opts.listenAddr,
		Handler:           opts.handler,
		ReadTimeout:       opts.readTimeout,
		ReadHeaderTimeout: opts.readHeaderTimeout,
		WriteTimeout:      opts.writeTimeout,
		IdleTimeout:       opts.idleTimeout,
		MaxHeaderBytes:    opts.maxHeaderBytes,
		ConnContext:       opts.connContext,
	}
	if opts.tlsClientCAFile != "" || opts.tlsRequireClientCert {
		tlsCfg, err := buildServerTLSConfig(opts.tlsClientCAFile, opts.tlsRequireClientCert)
		if err != nil {
			return nil, err
		}
		srv.TLSConfig = tlsCfg
	}
	return srv, nil
}

func runServerLoop(srv httpServer, opts serverLoopOptions, logger *slog.Logger, fatal func(string, ...any)) {
	if opts.tlsCertFile != "" && opts.tlsKeyFile != "" {
		logger.Info(
			"proxy listening",
			"listen_address", opts.listenAddr,
			"backend_url", opts.backendURL,
			"tls", true,
			"version", version,
			"revision", revision,
			"build_time", buildTime,
			"go_version", runtime.Version(),
		)
		if err := srv.ListenAndServeTLS(opts.tlsCertFile, opts.tlsKeyFile); err != nil && err != http.ErrServerClosed {
			fatal("tls server failed", "error", err)
		}
		return
	}

	logger.Info(
		"proxy listening",
		"listen_address", opts.listenAddr,
		"backend_url", opts.backendURL,
		"tls", false,
		"version", version,
		"revision", revision,
		"build_time", buildTime,
		"go_version", runtime.Version(),
	)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		fatal("server failed", "error", err)
	}
}

func reloadDynamicConfig(p reloadableProxy, getenv func(string) string, tenantMapFile string, logger *slog.Logger) {
	if tenantMapFile != "" {
		m, err := loadTenantMapFile(tenantMapFile)
		if err != nil {
			logger.Error("SIGHUP: failed to reload tenant-map-file", "path", tenantMapFile, "error", err)
		} else {
			p.ReloadTenantMap(m)
			logger.Info("SIGHUP: reloaded tenant mappings from file", "path", tenantMapFile, "count", len(m))
		}
	} else if v := getenv("TENANT_MAP"); v != "" {
		newTenantMap, err := parseTenantMapJSON(v)
		if err != nil {
			logger.Error("failed to reload tenant map", "error", err)
		} else {
			p.ReloadTenantMap(newTenantMap)
			logger.Info("reloaded tenant mappings", "count", len(newTenantMap))
		}
	}
	if v := getenv("FIELD_MAPPING"); v != "" {
		var newMappings []proxy.FieldMapping
		if err := json.Unmarshal([]byte(v), &newMappings); err != nil {
			logger.Error("failed to reload field mappings", "error", err)
		} else {
			p.ReloadFieldMappings(newMappings)
			logger.Info("reloaded field mappings", "count", len(newMappings))
		}
	}
}

func logProxyStartup(logger *slog.Logger, proxyCfg proxy.Config, peerSelf, peerDiscovery string, c, compat *cache.Cache) {
	logger.Info(
		"proxy build info",
		"version", version,
		"revision", revision,
		"build_time", buildTime,
		"go_version", runtime.Version(),
	)
	logTenantRouting(logger, proxyCfg)
	if proxyCfg.LogOrderHistory || proxyCfg.LogOrderMetadata || proxyCfg.LogOrderIndexField != "" {
		logger.Info("log order settings",
			"observe", proxyCfg.LogOrderIndexField != "", "metadata", proxyCfg.LogOrderMetadata || proxyCfg.LogOrderHistory,
			"history", proxyCfg.LogOrderHistory, "max_pages", proxyCfg.LogOrderHistoryMaxPages,
			"archive", proxyCfg.LogOrderArchive != "", "json_position", proxyCfg.LogOrderJSONField != "", "metric_since", proxyCfg.LogOrderMetricSince, "metadata_position", proxyCfg.LogOrderSourceField != "",
			"buffered", !proxyCfg.StreamResponse, "emit_metadata", proxyCfg.EmitStructuredMetadata,
			"guide", "docs/log-order-archives.md")
	}
	if proxyCfg.TenantMap != nil {
		logger.Info("loaded tenant mappings", "count", len(proxyCfg.TenantMap))
	}
	if proxyCfg.FieldMappings != nil {
		logger.Info("loaded field mappings", "count", len(proxyCfg.FieldMappings))
	}
	if len(proxyCfg.TenantLimitsAllowPublish) > 0 || len(proxyCfg.TenantDefaultLimits) > 0 || len(proxyCfg.TenantLimits) > 0 {
		logger.Info(
			"loaded published tenant limits config",
			"allowlist_fields", len(proxyCfg.TenantLimitsAllowPublish),
			"default_overrides", len(proxyCfg.TenantDefaultLimits),
			"tenant_overrides", len(proxyCfg.TenantLimits),
		)
	}
	if proxyCfg.PatternsEnabled != nil && !*proxyCfg.PatternsEnabled {
		logger.Info("patterns endpoint disabled", "flag", "patterns-enabled")
	}
	if proxyCfg.LabelStyle == proxy.LabelStyleUnderscores {
		logger.Info("label translation enabled", "label_style", "underscores", "metadata_field_mode", string(proxyCfg.MetadataFieldMode))
	}
	if proxyCfg.LabelValuesIndexedCache {
		estimatedRAMPerLabelBytes := int64(proxyCfg.LabelValuesIndexMaxEntries) * 96
		estimatedDiskPerLabelBytes := int64(float64(estimatedRAMPerLabelBytes) * 0.6)
		logger.Info(
			"label values indexed cache enabled",
			"hot_limit", proxyCfg.LabelValuesHotLimit,
			"max_entries_per_label", proxyCfg.LabelValuesIndexMaxEntries,
			"persist_path", proxyCfg.LabelValuesIndexPersistPath,
			"persist_interval", proxyCfg.LabelValuesIndexPersistInterval,
			"startup_stale_threshold", proxyCfg.LabelValuesIndexStartupStale,
			"startup_peer_warm_timeout", proxyCfg.LabelValuesIndexPeerWarmTimeout,
			"estimated_ram_per_label_bytes", estimatedRAMPerLabelBytes,
			"estimated_disk_per_label_bytes", estimatedDiskPerLabelBytes,
		)
	}
	if strings.TrimSpace(proxyCfg.PatternsPersistPath) != "" {
		logger.Info(
			"patterns snapshot persistence enabled",
			"persist_path", proxyCfg.PatternsPersistPath,
			"persist_interval", proxyCfg.PatternsPersistInterval,
			"startup_stale_threshold", proxyCfg.PatternsStartupStale,
			"startup_peer_warm_timeout", proxyCfg.PatternsPeerWarmTimeout,
		)
	} else {
		patternsEnabled := proxyCfg.PatternsEnabled == nil || *proxyCfg.PatternsEnabled
		if patternsEnabled {
			logger.Info(
				"patterns snapshot persistence disabled",
				"hint", "set -patterns-persist-path and use StatefulSet + PVC for restart-safe patterns cache",
			)
		}
	}
	if len(proxyCfg.PatternsCustom) > 0 {
		logger.Info("custom drilldown patterns enabled", "count", len(proxyCfg.PatternsCustom))
	}
	if proxyCfg.DerivedFields != nil {
		logger.Info("loaded derived fields", "count", len(proxyCfg.DerivedFields))
	}
	if proxyCfg.QueryRangeWindowingEnabled {
		fullQueryRangeAttrs := []any{
			"split_interval", proxyCfg.QueryRangeSplitInterval,
			"adaptive_parallel", proxyCfg.QueryRangeAdaptiveParallel,
			"parallel_min", proxyCfg.QueryRangeParallelMin,
			"parallel_max", proxyCfg.QueryRangeParallelMax,
			"freshness", proxyCfg.QueryRangeFreshness,
			"recent_cache_ttl", proxyCfg.QueryRangeRecentCacheTTL,
			"history_cache_ttl", proxyCfg.QueryRangeHistoryCacheTTL,
			"prefilter_index_stats", proxyCfg.QueryRangePrefilterIndexStats,
			"prefilter_min_windows", proxyCfg.QueryRangePrefilterMinWindows,
			"span_max", proxyCfg.QueryRangeSpanMax.String(),
			"stream_aware_batching", proxyCfg.QueryRangeStreamAwareBatching,
			"expensive_hit_threshold", proxyCfg.QueryRangeExpensiveHitThreshold,
			"expensive_max_parallel", proxyCfg.QueryRangeExpensiveMaxParallel,
			"align_windows", proxyCfg.QueryRangeAlignWindows,
			"window_timeout", proxyCfg.QueryRangeWindowTimeout,
			"partial_responses", proxyCfg.QueryRangePartialResponses,
			"background_warm", proxyCfg.QueryRangeBackgroundWarm,
			"background_warm_max_windows", proxyCfg.QueryRangeBackgroundWarmMaxWindows,
		}
		logger.Info(
			"query_range window cache enabled",
			"split_interval", proxyCfg.QueryRangeSplitInterval,
			"adaptive_parallel", proxyCfg.QueryRangeAdaptiveParallel,
			"parallel_min", proxyCfg.QueryRangeParallelMin,
			"parallel_max", proxyCfg.QueryRangeParallelMax,
			"history_cache_ttl", proxyCfg.QueryRangeHistoryCacheTTL,
			"partial_responses", proxyCfg.QueryRangePartialResponses,
			"background_warm", proxyCfg.QueryRangeBackgroundWarm,
		)
		if logger.Enabled(context.Background(), slog.LevelDebug) {
			logger.Debug("query_range window cache config", fullQueryRangeAttrs...)
		}
	}
	if proxyCfg.PeerCache != nil {
		c.SetL3(proxyCfg.PeerCache)
		if proxyCfg.IndexStore != nil {
			proxyCfg.IndexStore.SetL3(proxyCfg.PeerCache)
		}
		logger.Info("peer cache enabled", "self", peerSelf, "discovery", peerDiscovery)
		if strings.TrimSpace(proxyCfg.PeerAuthToken) == "" {
			// Reaching this branch implies the startup validator allowed the
			// missing-token configuration, which it only does when the operator
			// has explicitly set --peer-insecure-ip-allowlist=true. Surface that
			// fact and tell them how to harden.
			logger.Warn(
				"running in insecure IP-allowlist mode (--peer-insecure-ip-allowlist=true)",
				"auth_mode", "peer_membership_only",
				"hint", "set --peer-auth-token (shared across the fleet) and remove --peer-insecure-ip-allowlist to harden",
			)
		} else {
			logger.Info("peer cache shared token enabled", "auth_mode", "shared_token")
		}
	}
	if compat != nil {
		logger.Info("compatibility edge cache active", "tier", "tier0")
	}
}

func logSystemMetricsStartup(logger *slog.Logger) {
	check := metrics.InspectSystemStartup()
	if check.GOOS != "linux" {
		logger.Info("system metrics startup check",
			"goos", check.GOOS,
			"proc_root", check.ProcRoot,
			"scope", check.Scope,
			"note", "linux /proc metric families are unavailable on this platform",
		)
		return
	}

	missing := check.MissingFamilies()
	if len(missing) == 0 {
		logger.Info("system metrics startup check passed",
			"proc_root", check.ProcRoot,
			"scope", check.Scope,
		)
	} else {
		logger.Warn("system metrics startup check incomplete",
			"proc_root", check.ProcRoot,
			"scope", check.Scope,
			"missing_families", strings.Join(missing, ","),
			"issues", strings.Join(check.IssueList(), "; "),
		)
	}
	for _, rec := range check.Recommendations {
		logger.Info("system metrics startup recommendation", "message", rec)
	}
}

// logTenantRouting states, once at startup, how X-Scope-OrgID reaches VictoriaLogs.
func logTenantRouting(logger *slog.Logger, cfg proxy.Config) {
	switch {
	case cfg.TenantLabel != "":
		logger.Info("tenant routing", "mode", "tenant-label", "tenant_label", cfg.TenantLabel, "numeric_passthrough", "not used",
			"detail", "every org is confined to its tenant-label value; numeric orgs are not mapped to accounts")
	case cfg.StrictTenantRouting:
		logger.Info("tenant routing", "mode", "strict", "numeric_passthrough", false,
			"detail", "only orgs listed in the tenant map are routed; any other org is refused with 403 unknown tenant")
	default:
		logger.Info("tenant routing", "mode", "default", "numeric_passthrough", true,
			"detail", "a canonical decimal org (7, not 007) routes to the VictoriaLogs account of that number; non-canonical numbers are refused with 403 unless listed in the tenant map")
	}
}

// buildClientAuth loads -server.auth-users-file; nil when it is not set. A
// file that is missing, empty or invalid stops the start: with authentication
// asked for, the proxy never opens without it.
func buildClientAuth(path string, cacheTTL time.Duration, maxVerifications int) (*clientauth.Authenticator, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	if maxVerifications <= 0 {
		return nil, fmt.Errorf("-server.auth-max-concurrent-verifications must be at least 1, got %d", maxVerifications)
	}
	if cacheTTL < 0 {
		return nil, fmt.Errorf("-server.auth-cache-ttl must not be negative, got %s", cacheTTL)
	}
	users, err := clientauth.LoadFile(path, proxy.ValidateTenantPin)
	if err != nil {
		return nil, fmt.Errorf("-server.auth-users-file: %w", err)
	}
	return clientauth.New(users, clientauth.Options{
		MaxConcurrentVerifications: maxVerifications,
		CacheTTL:                   cacheTTL,
		VerifyWait:                 clientauth.DefaultVerifyWait,
	})
}

// startClientAuthWatcher reports the users caller authentication starts with
// and re-reads the users file every interval until ctx is done.
func startClientAuthWatcher(ctx context.Context, p *proxy.Proxy, path string, interval time.Duration, logger *slog.Logger) {
	a := p.ClientAuth()
	if a == nil {
		return
	}
	logClientAuthUsers(logger, "caller authentication on", path, a.Users())
	if interval <= 0 {
		return
	}
	w := clientauth.NewWatcher(a, path, proxy.ValidateTenantPin, func(res clientauth.ReloadResult) {
		if res.Err != nil {
			p.GetMetrics().RecordAuthReloadFailure()
			logger.Error("auth users file reload failed; keeping the last good users", "path", path, "error", res.Err, "users", res.Users.Len())
			return
		}
		logClientAuthUsers(logger, "auth users file reloaded", path, res.Users)
	})
	go w.Run(ctx, interval)
}

// logClientAuthUsers says what the users file holds: counts only, never a
// name, hash or token.
func logClientAuthUsers(logger *slog.Logger, msg, path string, u *clientauth.Users) {
	logger.Info(msg, "path", path, "users", u.Len(), "basic", u.HasBasic(), "bearer", u.HasBearer(), "tenant_pins", u.Pins())
	if u.MixedCosts() {
		logger.Warn("auth users file mixes bcrypt costs: a wrong password answers faster for a cheaper hash, which tells a caller the cost class of a known user; hash every password at one cost", "path", path)
	}
	if c := u.LowestCost(); c > 0 && c < 10 {
		logger.Warn("auth users file holds bcrypt hashes below cost 10, cheap to brute-force if the file leaks; rehash them, for example with htpasswd -nbBC 12", "path", path, "lowest_cost", c)
	}
}

// seriesReadRowsConfig maps -structured-metadata-series-max-read-rows to the proxy's setting: 0 or less sends every
// read whole (the proxy reads a negative value so), any other value is the bound.
func seriesReadRowsConfig(n int) int {
	if n <= 0 {
		return -1
	}
	return n
}
