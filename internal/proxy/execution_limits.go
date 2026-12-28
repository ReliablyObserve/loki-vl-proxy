package proxy

import (
	"context"
	"time"
)

// Execution limits bound the work a single request may do in the proxy and the
// bytes it may pull out of VictoriaLogs. Every one of them is an operator flag
// with a Helm value; the defaults here are the built-in values used when a flag
// is left at 0. Hitting a limit is an error naming its flag, never a truncated
// result. See docs/reference/limits-registry.md.
const (
	DefaultBackendMaxBufferedResponseBytes   = 64 << 20  // -backend-max-buffered-response-bytes
	DefaultBackendMaxDecodedResponseBytes    = 256 << 20 // -backend-max-decoded-response-bytes
	DefaultQueryRangeStepsOversizeBytes      = 128 << 20 // -query-range-steps-oversize-bytes
	DefaultBinaryMetricMaxOperandBytes       = 256 << 20 // -binary-metric-max-operand-bytes
	DefaultBinaryMetricMaxArrays             = 2_000_000 // -binary-metric-max-arrays
	DefaultMultiTenantMaxFanout              = 64        // -multi-tenant-max-fanout
	DefaultMultiTenantMaxMergedResponseBytes = 32 << 20  // -multi-tenant-max-merged-response-bytes
	DefaultMaxEntriesLimitPerQuery           = 10_000    // -max-entries-limit-per-query
	DefaultMaxLines                          = 100       // -max-lines: Loki's default limit
	DefaultDetectedFieldsMaxScanLines        = 2_000     // -detected-fields-max-scan-lines
	DefaultPatternsMaxBackendRows            = 20_000    // -patterns-max-backend-rows
	DefaultPatternsSecondPassMaxRows         = 8_000     // -patterns-second-pass-max-rows
	DefaultPatternsSecondPassMaxWindows      = 8         // -patterns-second-pass-max-windows
	DefaultPatternsMaxCountsRows             = 250_000   // -patterns-max-counts-rows
	DefaultDetectedLabelsMaxStreams          = 50_000    // -detected-labels-max-streams
	DefaultDrilldownMaxStatsBuckets          = 120       // -drilldown-max-stats-buckets
	DefaultMaxZeroFillBuckets                = 32_768    // -max-zero-fill-buckets
	DefaultManualRangeMetricRowLimit         = 1_000_000 // -manual-range-metric-row-limit
	// The bounds of a binary metric expression and of a proxy-evaluated metric window. Loki has none of them: the
	// defaults are the values the proxy held before they were flags.
	DefaultBinaryMetricMaxEvaluations    = 1024      // -binary-metric-max-evaluations
	DefaultBinaryMetricMaxDepth          = 64        // -binary-metric-max-depth
	DefaultBinaryMetricMaxOperandSamples = 1_000_000 // -binary-metric-max-operand-samples
	DefaultBinaryMetricMaxOutputSamples  = 5_500_000 // -binary-metric-max-output-samples: Loki's largest answer, 500 series x 11,000 points
	DefaultMetricEvalMaxPoints           = 1_000_000 // -metric-eval-max-points
	DefaultTemplateFunctionMaxBytes      = 64 << 10  // -template-function-max-bytes
	DefaultTemplateRegexpMaxWork         = 1 << 30   // -template-regexp-max-work
	// DefaultMaxDeleteTasksPerTenant (-max-delete-tasks-per-tenant): the running delete tasks of one tenant a delete
	// request through the proxy may add to; each is one extra_filters value on every read of the tenant's rows. 0 is
	// no bound, as Loki accepts any number of delete requests; an operator sets one to cap the filters per read.
	DefaultMaxDeleteTasksPerTenant = 0
	// The bounds of the JSON parser error check (json_parser_error_check.go): the values the proxy held before they were flags.
	DefaultJSONErrorCheckMaxProbes        = 16       // -json-error-check-max-probes
	DefaultJSONErrorCheckMaxProbeDepth    = 64       // -json-error-check-max-probe-depth
	DefaultJSONErrorCheckMaxHits          = 256      // -json-error-check-max-hits
	DefaultJSONErrorCheckMaxLookups       = 8        // -json-error-check-max-lookups
	DefaultJSONErrorCheckLookupRows       = 8        // -json-error-check-lookup-rows
	DefaultJSONErrorCheckMemoMaxEntries   = 4096     // -json-error-check-memo-max-entries
	DefaultJSONErrorCheckMemoMaxBytes     = 16777216 // -json-error-check-memo-max-bytes
	DefaultJSONErrorCheckMemoMaxTextBytes = 65536    // -json-error-check-memo-max-text-bytes
	DefaultJSONErrorCheckCensusRows       = 1000     // -json-error-check-census-rows
	// DefaultLabelValuesMaxResponseBytes matches the per-response budget of
	// -backend-max-buffered-response-bytes: 16x Loki's default gRPC message
	// limit (4 MiB), about 1.4 million values of a high-churn pod label.
	DefaultLabelValuesMaxResponseBytes = 64 << 20 // -label-values-max-response-bytes
	// DefaultSeriesMaxResponseBytes: Loki 3.7.10 fails a /series answer only when the message its ingester path sends
	// passes grpc_server_max_send_msg_size, about 4.8 bytes per series (1 MiB: 218,000 series, 16 MB of JSON), so with
	// the 64 MiB of the e2e stack about 14 million series, 1 GiB of JSON. The default is that size.
	DefaultSeriesMaxResponseBytes = 1 << 30 // -series-max-response-bytes
	// DefaultInventoryCountBudget (-inventory-count-budget) is longer than a bucket listing takes on a large tenant
	// (0.1 to 1.8 s), so only a count that costs more than the listing it validates is cut.
	DefaultInventoryCountBudget = 2 * time.Second
	// DefaultInventoryCountSlowFor (-inventory-count-slow-for) bounds how long a bucket listed without its count may
	// stay unconfirmed inside -max-metadata-cache-freshness (metadata_inventory_count_budget.go).
	DefaultInventoryCountSlowFor = 5 * time.Minute
	// DefaultMaxQueryLengthBytes is Loki's syntax.maxInputSize: Loki parses any
	// shorter query, so the proxy must not reject one either.
	DefaultMaxQueryLengthBytes = 128 << 10 // -max-query-length-bytes
	// DefaultMaxQueryPlanTime is -max-query-plan-time. The slowest planning work measured (as of 2026-11-18, commit
	// 8e80a32b7; registry decision query-complexity-limits) is the string translator on 26,000 nested sum( calls:
	// 3.3 s on a quiet host, 6.2 s under load, 5.0 s under -race; the slowest plan corpus row takes 0.4 ms. The default
	// is above that and comes down once nested vector aggregations are translated by the query plan.
	DefaultMaxQueryPlanTime = 10 * time.Second // -max-query-plan-time
)

// executionLimits carries the resolved limits of one proxy instance.
type executionLimits struct {
	BufferedBackendBodyBytes int
	// DecodedBackendBodyBytes is the least a decoded (gunzipped or unzstd-ed) VictoriaLogs response may hold; the
	// decoded limit is the larger of it and BufferedBackendBodyBytes (decodedBodyLimit).
	DecodedBackendBodyBytes int
	// QueryStepsOversizeBytes is the answer bytes above BufferedBackendBodyBytes the settled steps hold at once (queryStepsReserve).
	QueryStepsOversizeBytes   int
	BinaryOperandBytes        int
	BinaryArrays              int
	MultiTenantFanout         int
	MultiTenantMergedBytes    int
	EntriesPerQuery           int
	DetectedScanLines         int
	PatternsBackendRows       int
	PatternsSecondPassRows    int
	PatternsSecondPassWindows int
	PatternsCountsRows        int
	DetectedLabelsStreams     int
	DrilldownStatsBuckets     int
	ZeroFillBuckets           int
	QueryLengthBytes          int
	LabelValuesResponseBytes  int
	SeriesResponseBytes       int
	// QueryASTNodes and QueryNestingDepth are the operator limits on the size of a parsed query
	// (-max-query-ast-nodes, -max-query-nesting-depth); unset they are QueryLengthBytes, which no query that passed the
	// length limit can exceed (logql.Complexity). QueryPlanTime is -max-query-plan-time; 0 turns the budget off.
	QueryASTNodes     int
	QueryNestingDepth int
	QueryPlanTime     time.Duration
	// OwnLimitStatus is -own-limit-status: the status answered for a limit of the proxy's own evaluation
	// (lokierr.Error.OwnLimit); 0 answers Loki's status for the class (400).
	OwnLimitStatus int
	// The bounds of a binary metric expression and of a proxy-evaluated metric window (limit_resolver.go).
	BinaryEvaluations              int
	BinaryDepth                    int
	BinaryOperandSamples           int
	BinaryOutputSamples            int
	outputSamplesConfigured        bool
	MetricEvalPoints               int
	JSONErrorCheckMaxProbes        int
	JSONErrorCheckMaxProbeDepth    int
	JSONErrorCheckMaxHits          int
	JSONErrorCheckMaxLookups       int
	JSONErrorCheckLookupRows       int
	JSONErrorCheckMemoMaxEntries   int
	JSONErrorCheckMemoMaxBytes     int
	JSONErrorCheckMemoMaxTextBytes int
	JSONErrorCheckCensusRows       int
	// MetadataSeriesReadRows is -structured-metadata-series-max-read-rows: 0 sends every read whole.
	MetadataSeriesReadRows int
	// TemplateFunctionBytes is -template-function-max-bytes.
	TemplateFunctionBytes int
	// TemplateRegexpWork is -template-regexp-max-work.
	TemplateRegexpWork int
	// DeleteTasksPerTenant is -max-delete-tasks-per-tenant (delete_api.go); no bound with -delete-tombstones=false.
	DeleteTasksPerTenant int
	// InventoryCountBudget is -inventory-count-budget and InventoryCountSlowFor -inventory-count-slow-for
	// (metadata_inventory_count_budget.go); 0 turns each off.
	InventoryCountBudget  time.Duration
	InventoryCountSlowFor time.Duration
}

// ExecutionLimitsConfig holds the configured values; 0 selects the default.
type ExecutionLimitsConfig struct {
	BackendMaxBufferedResponseBytes   int
	BackendMaxDecodedResponseBytes    int
	QueryRangeStepsOversizeBytes      int
	BinaryMetricMaxOperandBytes       int
	BinaryMetricMaxArrays             int
	MultiTenantMaxFanout              int
	MultiTenantMaxMergedResponseBytes int
	MaxEntriesLimitPerQuery           int
	DetectedFieldsMaxScanLines        int
	PatternsMaxBackendRows            int
	PatternsSecondPassMaxRows         int
	PatternsSecondPassMaxWindows      int
	PatternsMaxCountsRows             int
	DetectedLabelsMaxStreams          int
	DrilldownMaxStatsBuckets          int
	MaxZeroFillBuckets                int
	MaxQueryLengthBytes               int
	LabelValuesMaxResponseBytes       int
	SeriesMaxResponseBytes            int
	// MaxQueryASTNodes and MaxQueryNestingDepth: 0 derives the limit from MaxQueryLengthBytes.
	MaxQueryASTNodes     int
	MaxQueryNestingDepth int
	// MaxQueryPlanTime: 0 selects the default, a negative value turns the budget off.
	MaxQueryPlanTime time.Duration
	// OwnLimitStatus: 0 answers Loki's status (400) for a limit only the proxy has; 400-599 answers that status.
	OwnLimitStatus                 int
	BinaryMetricMaxEvaluations     int
	BinaryMetricMaxDepth           int
	BinaryMetricMaxOperandSamples  int
	BinaryMetricMaxOutputSamples   int
	MetricEvalMaxPoints            int
	TemplateFunctionMaxBytes       int
	TemplateRegexpMaxWork          int
	MaxDeleteTasksPerTenant        int
	JSONErrorCheckMaxProbes        int
	JSONErrorCheckMaxProbeDepth    int
	JSONErrorCheckMaxHits          int
	JSONErrorCheckMaxLookups       int
	JSONErrorCheckLookupRows       int
	JSONErrorCheckMemoMaxEntries   int
	JSONErrorCheckMemoMaxBytes     int
	JSONErrorCheckMemoMaxTextBytes int
	JSONErrorCheckCensusRows       int
	// InventoryCountBudget and InventoryCountSlowFor: 0 selects the default, a negative value turns it off.
	InventoryCountBudget  time.Duration
	InventoryCountSlowFor time.Duration
}

func defaultExecutionLimits() executionLimits {
	return executionLimits{
		BufferedBackendBodyBytes:       DefaultBackendMaxBufferedResponseBytes,
		QueryStepsOversizeBytes:        DefaultQueryRangeStepsOversizeBytes,
		DecodedBackendBodyBytes:        DefaultBackendMaxDecodedResponseBytes,
		BinaryOperandBytes:             DefaultBinaryMetricMaxOperandBytes,
		BinaryArrays:                   DefaultBinaryMetricMaxArrays,
		MultiTenantFanout:              DefaultMultiTenantMaxFanout,
		MultiTenantMergedBytes:         DefaultMultiTenantMaxMergedResponseBytes,
		EntriesPerQuery:                DefaultMaxEntriesLimitPerQuery,
		DetectedScanLines:              DefaultDetectedFieldsMaxScanLines,
		PatternsBackendRows:            DefaultPatternsMaxBackendRows,
		PatternsSecondPassRows:         DefaultPatternsSecondPassMaxRows,
		PatternsSecondPassWindows:      DefaultPatternsSecondPassMaxWindows,
		PatternsCountsRows:             DefaultPatternsMaxCountsRows,
		DetectedLabelsStreams:          DefaultDetectedLabelsMaxStreams,
		DrilldownStatsBuckets:          DefaultDrilldownMaxStatsBuckets,
		ZeroFillBuckets:                DefaultMaxZeroFillBuckets,
		QueryLengthBytes:               DefaultMaxQueryLengthBytes,
		LabelValuesResponseBytes:       DefaultLabelValuesMaxResponseBytes,
		SeriesResponseBytes:            DefaultSeriesMaxResponseBytes,
		QueryASTNodes:                  DefaultMaxQueryLengthBytes,
		QueryNestingDepth:              DefaultMaxQueryLengthBytes,
		QueryPlanTime:                  DefaultMaxQueryPlanTime,
		BinaryEvaluations:              DefaultBinaryMetricMaxEvaluations,
		BinaryDepth:                    DefaultBinaryMetricMaxDepth,
		BinaryOperandSamples:           DefaultBinaryMetricMaxOperandSamples,
		BinaryOutputSamples:            DefaultBinaryMetricMaxOutputSamples,
		MetricEvalPoints:               DefaultMetricEvalMaxPoints,
		JSONErrorCheckMaxProbes:        DefaultJSONErrorCheckMaxProbes,
		JSONErrorCheckMaxProbeDepth:    DefaultJSONErrorCheckMaxProbeDepth,
		JSONErrorCheckMaxHits:          DefaultJSONErrorCheckMaxHits,
		JSONErrorCheckMaxLookups:       DefaultJSONErrorCheckMaxLookups,
		JSONErrorCheckLookupRows:       DefaultJSONErrorCheckLookupRows,
		JSONErrorCheckMemoMaxEntries:   DefaultJSONErrorCheckMemoMaxEntries,
		JSONErrorCheckMemoMaxBytes:     DefaultJSONErrorCheckMemoMaxBytes,
		JSONErrorCheckMemoMaxTextBytes: DefaultJSONErrorCheckMemoMaxTextBytes,
		JSONErrorCheckCensusRows:       DefaultJSONErrorCheckCensusRows,
		MetadataSeriesReadRows:         defaultSeriesMetadataMaxReadRows,
		TemplateFunctionBytes:          DefaultTemplateFunctionMaxBytes,
		TemplateRegexpWork:             DefaultTemplateRegexpMaxWork,
		DeleteTasksPerTenant:           DefaultMaxDeleteTasksPerTenant,
		InventoryCountBudget:           DefaultInventoryCountBudget,
		InventoryCountSlowFor:          DefaultInventoryCountSlowFor,
	}
}

func resolveExecutionLimits(cfg ExecutionLimitsConfig) executionLimits {
	limits := defaultExecutionLimits()
	set := func(dst *int, configured int) {
		if configured > 0 {
			*dst = configured
		}
	}
	set(&limits.BufferedBackendBodyBytes, cfg.BackendMaxBufferedResponseBytes)
	set(&limits.DecodedBackendBodyBytes, cfg.BackendMaxDecodedResponseBytes)
	set(&limits.QueryStepsOversizeBytes, cfg.QueryRangeStepsOversizeBytes)
	set(&limits.BinaryOperandBytes, cfg.BinaryMetricMaxOperandBytes)
	set(&limits.BinaryArrays, cfg.BinaryMetricMaxArrays)
	set(&limits.MultiTenantFanout, cfg.MultiTenantMaxFanout)
	set(&limits.MultiTenantMergedBytes, cfg.MultiTenantMaxMergedResponseBytes)
	set(&limits.EntriesPerQuery, cfg.MaxEntriesLimitPerQuery)
	set(&limits.DetectedScanLines, cfg.DetectedFieldsMaxScanLines)
	set(&limits.PatternsBackendRows, cfg.PatternsMaxBackendRows)
	set(&limits.PatternsSecondPassRows, cfg.PatternsSecondPassMaxRows)
	set(&limits.PatternsSecondPassWindows, cfg.PatternsSecondPassMaxWindows)
	set(&limits.PatternsCountsRows, cfg.PatternsMaxCountsRows)
	set(&limits.DetectedLabelsStreams, cfg.DetectedLabelsMaxStreams)
	set(&limits.DrilldownStatsBuckets, cfg.DrilldownMaxStatsBuckets)
	set(&limits.ZeroFillBuckets, cfg.MaxZeroFillBuckets)
	set(&limits.QueryLengthBytes, cfg.MaxQueryLengthBytes)
	set(&limits.LabelValuesResponseBytes, cfg.LabelValuesMaxResponseBytes)
	set(&limits.BinaryEvaluations, cfg.BinaryMetricMaxEvaluations)
	set(&limits.BinaryDepth, cfg.BinaryMetricMaxDepth)
	set(&limits.BinaryOperandSamples, cfg.BinaryMetricMaxOperandSamples)
	set(&limits.BinaryOutputSamples, cfg.BinaryMetricMaxOutputSamples)
	limits.outputSamplesConfigured = cfg.BinaryMetricMaxOutputSamples > 0
	set(&limits.MetricEvalPoints, cfg.MetricEvalMaxPoints)
	set(&limits.TemplateFunctionBytes, cfg.TemplateFunctionMaxBytes)
	set(&limits.TemplateRegexpWork, cfg.TemplateRegexpMaxWork)
	set(&limits.DeleteTasksPerTenant, cfg.MaxDeleteTasksPerTenant)
	set(&limits.JSONErrorCheckMaxProbes, cfg.JSONErrorCheckMaxProbes)
	set(&limits.JSONErrorCheckMaxProbeDepth, cfg.JSONErrorCheckMaxProbeDepth)
	set(&limits.JSONErrorCheckMaxHits, cfg.JSONErrorCheckMaxHits)
	set(&limits.JSONErrorCheckMaxLookups, cfg.JSONErrorCheckMaxLookups)
	set(&limits.JSONErrorCheckLookupRows, cfg.JSONErrorCheckLookupRows)
	set(&limits.JSONErrorCheckMemoMaxEntries, cfg.JSONErrorCheckMemoMaxEntries)
	set(&limits.JSONErrorCheckMemoMaxBytes, cfg.JSONErrorCheckMemoMaxBytes)
	set(&limits.JSONErrorCheckMemoMaxTextBytes, cfg.JSONErrorCheckMemoMaxTextBytes)
	set(&limits.JSONErrorCheckCensusRows, cfg.JSONErrorCheckCensusRows)
	set(&limits.SeriesResponseBytes, cfg.SeriesMaxResponseBytes)
	// Unset, the node and depth limits are the query length limit in effect: a query is at most that many bytes and
	// has at most as many nodes and levels as bytes (logql.Complexity), so the derived limits never refuse a query.
	limits.QueryASTNodes, limits.QueryNestingDepth = limits.QueryLengthBytes, limits.QueryLengthBytes
	set(&limits.QueryASTNodes, cfg.MaxQueryASTNodes)
	set(&limits.QueryNestingDepth, cfg.MaxQueryNestingDepth)
	switch {
	case cfg.MaxQueryPlanTime > 0:
		limits.QueryPlanTime = cfg.MaxQueryPlanTime
	case cfg.MaxQueryPlanTime < 0:
		limits.QueryPlanTime = 0
	}
	set(&limits.OwnLimitStatus, cfg.OwnLimitStatus)
	setDuration := func(dst *time.Duration, configured time.Duration) {
		switch {
		case configured > 0:
			*dst = configured
		case configured < 0:
			*dst = 0
		}
	}
	setDuration(&limits.InventoryCountBudget, cfg.InventoryCountBudget)
	setDuration(&limits.InventoryCountSlowFor, cfg.InventoryCountSlowFor)
	return limits
}

// limits returns this proxy's resolved limits. Proxy values built directly in
// tests, without New, fall back to the built-in defaults.
func (p *Proxy) limits() executionLimits {
	return *p.limitsRef()
}

// builtinExecutionLimits is what a Proxy built without limits resolves to. Read only.
var builtinExecutionLimits = defaultExecutionLimits()

// limitsRef is limits without the copy of the struct, for a hot path that reads a field or two. The caller never
// writes through it.
func (p *Proxy) limitsRef() *executionLimits {
	if p == nil || p.execLimits.EntriesPerQuery <= 0 {
		return &builtinExecutionLimits
	}
	return &p.execLimits
}

type executionLimitsKey struct{}

// withExecutionLimits attaches the instance limits to a request context so
// evaluation helpers that take only a context stay bounded by the same values.
func withExecutionLimits(ctx context.Context, limits executionLimits) context.Context {
	return context.WithValue(ctx, executionLimitsKey{}, limits)
}

// executionLimitsFrom returns the limits of the request's proxy instance, or
// the built-in defaults for contexts created outside a request.
func executionLimitsFrom(ctx context.Context) executionLimits {
	if ctx != nil {
		if limits, ok := ctx.Value(executionLimitsKey{}).(executionLimits); ok {
			return limits
		}
	}
	return defaultExecutionLimits()
}
