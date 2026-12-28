package proxy

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// The limit resolver: the one place that holds a request to a bound of the limits registry and answers it when the
// request goes over. A check site measures and asks; the resolver knows the bound's value for the request (the flag,
// or the tenant's override, resolved once per request into the request's execution limits) and its answer.
//
// Answers (registry decision limits-group-d-resolver):
//   - a bound Loki has no counterpart of (Loki answers 200) answers Loki's 400 `limit reached while evaluating the
//     query` as a last resort, after any lower-memory strategy of the operation (a binary operand over its sample
//     bound is read again through the join's key filter first); the flag and value go to the request error log line;
//   - Loki's own bound of 11,000 points per series answers Loki's text, and so does Loki's max_query_series
//     (QuerySeries: `maximum number of series (N) reached for a single query`).
//
// Every answer is counted in loki_vl_proxy_limit_hits_total{limit,outcome} where the error layer writes it
// (writeFailure), and every lower-memory strategy that served a request over a bound where it ran.

// Flags of the resolver's bounds, as an operator types them.
const (
	flagBinaryMetricMaxEvaluations    = "-binary-metric-max-evaluations"
	flagBinaryMetricMaxDepth          = "-binary-metric-max-depth"
	flagBinaryMetricMaxOperandSamples = "-binary-metric-max-operand-samples"
	flagBinaryMetricMaxOutputSamples  = "-binary-metric-max-output-samples"
	flagMetricEvalMaxPoints           = "-metric-eval-max-points"

	flagJSONErrorCheckMaxProbes        = "-json-error-check-max-probes"
	flagJSONErrorCheckMaxProbeDepth    = "-json-error-check-max-probe-depth"
	flagJSONErrorCheckMaxHits          = "-json-error-check-max-hits"
	flagJSONErrorCheckMaxLookups       = "-json-error-check-max-lookups"
	flagJSONErrorCheckLookupRows       = "-json-error-check-lookup-rows"
	flagJSONErrorCheckMemoMaxEntries   = "-json-error-check-memo-max-entries"
	flagJSONErrorCheckMemoMaxBytes     = "-json-error-check-memo-max-bytes"
	flagJSONErrorCheckMemoMaxTextBytes = "-json-error-check-memo-max-text-bytes"
	flagJSONErrorCheckCensusRows       = "-json-error-check-census-rows"

	flagMetadataSeriesMaxReadRows = "-structured-metadata-series-max-read-rows"
	flagTemplateFunctionMaxBytes  = "-template-function-max-bytes"
	flagTemplateRegexpMaxWork     = "-template-regexp-max-work"

	flagInventoryCountBudget    = "-inventory-count-budget"
	flagInventoryCountSlowFor   = "-inventory-count-slow-for"
	flagMaxDeleteTasksPerTenant = "-max-delete-tasks-per-tenant"
)

var boundFlags = [limitspec.Count]string{
	limitspec.BinaryEvaluations:      flagBinaryMetricMaxEvaluations,
	limitspec.BinaryDepth:            flagBinaryMetricMaxDepth,
	limitspec.BinaryOperandSamples:   flagBinaryMetricMaxOperandSamples,
	limitspec.BinaryOutputSamples:    flagBinaryMetricMaxOutputSamples,
	limitspec.MetricEvalPoints:       flagMetricEvalMaxPoints,
	limitspec.JSONErrorProbes:        flagJSONErrorCheckMaxProbes,
	limitspec.JSONErrorProbeDepth:    flagJSONErrorCheckMaxProbeDepth,
	limitspec.JSONErrorHits:          flagJSONErrorCheckMaxHits,
	limitspec.JSONErrorLookups:       flagJSONErrorCheckMaxLookups,
	limitspec.JSONErrorLookupRows:    flagJSONErrorCheckLookupRows,
	limitspec.JSONErrorMemoEntries:   flagJSONErrorCheckMemoMaxEntries,
	limitspec.JSONErrorMemoBytes:     flagJSONErrorCheckMemoMaxBytes,
	limitspec.JSONErrorMemoTextBytes: flagJSONErrorCheckMemoMaxTextBytes,
	limitspec.JSONErrorCensusRows:    flagJSONErrorCheckCensusRows,
	limitspec.MetadataSeriesReadRows: flagMetadataSeriesMaxReadRows,
	limitspec.QuerySeries:            flagMaxStatsQuerySeries,
	limitspec.TemplateFunctionBytes:  flagTemplateFunctionMaxBytes,
	limitspec.TemplateRegexpWork:     flagTemplateRegexpMaxWork,
	limitspec.InventoryCountBudget:   flagInventoryCountBudget,
	limitspec.InventoryCountSlowFor:  flagInventoryCountSlowFor,
	limitspec.DeleteTasksPerTenant:   flagMaxDeleteTasksPerTenant,
}

// boundWhat names what each bound counts, for the request error log line.
var boundWhat = [limitspec.Count]string{
	limitspec.BinaryEvaluations:      "binary expression operand evaluations",
	limitspec.BinaryDepth:            "binary expression nesting depth",
	limitspec.BinaryOperandSamples:   "binary operand samples",
	limitspec.BinaryOutputSamples:    "metric answer samples",
	limitspec.MetricEvalPoints:       "metric evaluation points",
	limitspec.JSONErrorProbes:        "range aggregations checked for JSON parser errors",
	limitspec.JSONErrorProbeDepth:    "query depth walked for JSON parser error checks",
	limitspec.JSONErrorHits:          "spans recorded for JSON parser error confirmation",
	limitspec.JSONErrorLookups:       "JSON parser error confirmation lookups",
	limitspec.JSONErrorLookupRows:    "marked rows read by one JSON parser error lookup",
	limitspec.JSONErrorMemoEntries:   "marked query texts remembered",
	limitspec.JSONErrorMemoBytes:     "bytes of marked query texts remembered",
	limitspec.JSONErrorMemoTextBytes: "bytes of the longest query text remembered",
	limitspec.JSONErrorCensusRows:    "groups and rows one JSON parser error census reads",
	limitspec.MetadataSeriesReadRows: "rows of one VictoriaLogs read with the structured-metadata series identity",
	limitspec.QuerySeries:            "series of one metric answer",
	limitspec.TemplateFunctionBytes:  "bytes one template function call returns",
	limitspec.TemplateRegexpWork:     "regular-expression steps of one template run",
	limitspec.InventoryCountBudget:   "wait for one label inventory row count",
	limitspec.InventoryCountSlowFor:  "time a scope with a slow row count lists without counting",
	limitspec.DeleteTasksPerTenant:   "running delete tasks of the tenant",
}

// requestBounds are the values of the resolver's bounds for one request.
type requestBounds struct{ values [limitspec.Count]int64 }

// boundsOf reads the resolver's bounds from a request's execution limits.
func boundsOf(l executionLimits) requestBounds {
	var b requestBounds
	b.values[limitspec.BinaryEvaluations] = int64(l.BinaryEvaluations)
	b.values[limitspec.BinaryDepth] = int64(l.BinaryDepth)
	b.values[limitspec.BinaryOperandSamples] = int64(l.BinaryOperandSamples)
	b.values[limitspec.BinaryOutputSamples] = int64(l.BinaryOutputSamples)
	b.values[limitspec.MetricEvalPoints] = int64(l.MetricEvalPoints)
	b.values[limitspec.LokiPointsPerSeries] = lokiMaxPointsPerSeries
	b.values[limitspec.JSONErrorProbes] = int64(l.JSONErrorCheckMaxProbes)
	b.values[limitspec.JSONErrorProbeDepth] = int64(l.JSONErrorCheckMaxProbeDepth)
	b.values[limitspec.JSONErrorHits] = int64(l.JSONErrorCheckMaxHits)
	b.values[limitspec.JSONErrorLookups] = int64(l.JSONErrorCheckMaxLookups)
	b.values[limitspec.JSONErrorLookupRows] = int64(l.JSONErrorCheckLookupRows)
	b.values[limitspec.JSONErrorMemoEntries] = int64(l.JSONErrorCheckMemoMaxEntries)
	b.values[limitspec.JSONErrorMemoBytes] = int64(l.JSONErrorCheckMemoMaxBytes)
	b.values[limitspec.JSONErrorMemoTextBytes] = int64(l.JSONErrorCheckMemoMaxTextBytes)
	b.values[limitspec.JSONErrorCensusRows] = int64(l.JSONErrorCheckCensusRows)
	b.values[limitspec.MetadataSeriesReadRows] = int64(l.MetadataSeriesReadRows)
	b.values[limitspec.TemplateFunctionBytes] = int64(l.TemplateFunctionBytes)
	b.values[limitspec.TemplateRegexpWork] = int64(l.TemplateRegexpWork)
	b.values[limitspec.InventoryCountBudget] = int64(l.InventoryCountBudget)
	b.values[limitspec.InventoryCountSlowFor] = int64(l.InventoryCountSlowFor)
	b.values[limitspec.LogOrderRows] = 64
	b.values[limitspec.LogOrderKeyBytes] = 128
	b.values[limitspec.DeleteTasksPerTenant] = int64(l.DeleteTasksPerTenant)
	return b
}

// requestBoundsFrom is the bounds of the request ctx belongs to (the built-in defaults outside a request).
func requestBoundsFrom(ctx context.Context) requestBounds {
	return boundsOf(executionLimitsFrom(ctx))
}

// requestBounds is requestBoundsFrom(ctx) with the request's series bound (QuerySeries): -max-stats-query-series, or
// the tenant's own max_query_series, as every metric route of the request reads it (resolvedMaxStatsQuerySeries).
func (p *Proxy) requestBounds(ctx context.Context) requestBounds {
	b := requestBoundsFrom(ctx)
	b.values[limitspec.QuerySeries] = int64(p.resolvedMaxStatsQuerySeries(ctx))
	return b
}

// rootStreamBounds checks the two dimensions of a matrix written one series
// at a time. Only the implicit sample budget can yield to these bounds. An
// operator-supplied limit (including one equal to the default) is absolute.
func (p *Proxy) rootStreamBounds(ctx context.Context, series, steps int64, sampleErr error) error {
	l := executionLimitsFrom(ctx)
	if l.outputSamplesConfigured || l.BinaryOutputSamples != DefaultBinaryMetricMaxOutputSamples {
		return sampleErr
	}
	b := p.requestBounds(ctx)
	if b.Value(limitspec.QuerySeries) <= 0 {
		return sampleErr
	}
	if err := b.Check(limitspec.QuerySeries, series); err != nil {
		return err
	}
	return b.Check(limitspec.LokiPointsPerSeries, steps)
}

// Value is id's bound: the most the request may measure.
func (b requestBounds) Value(id limitspec.ID) int64 { return b.values[id] }

// Check is nil when measured is within id's bound, or the bound's answer when it is over.
func (b requestBounds) Check(id limitspec.ID, measured int64) error {
	if limit := b.values[id]; limit <= 0 || measured <= limit {
		return nil
	}
	return limitExceeded(id, b.values[id], measured)
}

// limitExceeded is the answer to a request that measured more than limit on id's bound. A check site whose
// measure runs per sample keeps its own counter and calls it only on the failing branch.
func limitExceeded(id limitspec.ID, limit, measured int64) error {
	switch id {
	case limitspec.LokiPointsPerSeries:
		return lokierr.TooManyPoints()
	case limitspec.QuerySeries:
		// Loki's own text; the typed cause tells the series limit apart for the routes that degrade on it.
		return lokierr.SeriesLimitOf(flagMaxStatsQuerySeries, int(limit), seriesLimitCause)
	}
	return limitExceededBy(id, limit, &boundCause{id: id, limit: limit, measured: measured})
}

// limitExceededBy is limitExceeded for a check site whose callers read what the bound counted from its own typed
// cause (a read over the structured-metadata series bound is read again in smaller chunks): the same answer and
// the same flag and limit on the request error log line.
func limitExceededBy(id limitspec.ID, limit int64, cause error) error {
	return lokierr.LimitReached(boundFlags[id], limit, cause)
}

// boundCause is what a bound counted, for the request error log line only.
type boundCause struct {
	id              limitspec.ID
	limit, measured int64
}

func (c *boundCause) Error() string {
	return boundWhat[c.id] + " " + strconv.FormatInt(c.measured, 10) + " exceed " + boundFlags[c.id] + "=" +
		strconv.FormatInt(c.limit, 10) + "; narrow the query or increase it"
}

// boundOf reports the resolver bound behind err, if err is a resolver answer.
func boundOf(err error) (limitspec.ID, bool) {
	if c, ok := asType[*boundCause](err); ok {
		return c.id, true
	}
	return limitspec.None, false
}

// tenantBounds are the resolver bounds an operator may set per tenant (-tenant-limits, -tenant-default-limits, under
// the bound's Name): the sample and point bounds. The nesting depth and the evaluations guard proxy CPU and stay
// instance-wide.
var tenantBounds = [...]limitspec.ID{limitspec.BinaryOperandSamples, limitspec.BinaryOutputSamples, limitspec.MetricEvalPoints}

// requestExecutionLimits are this proxy's limits for a request of orgID: the instance limits, with each per-tenant
// bound resolved as the tenant's override, then -tenant-default-limits, then the flag. A multi-tenant request is held
// to the smallest value of its tenants.
func (p *Proxy) requestExecutionLimits(orgID string) executionLimits {
	limits := p.execLimits
	if !p.tenantBoundOverrides {
		return limits
	}
	orgID = strings.TrimSpace(orgID)
	tenants := []string{orgID}
	if hasMultiTenantOrgID(orgID) {
		tenants = splitMultiTenantOrgIDs(orgID)
	}
	for _, id := range tenantBounds {
		field := boundField(&limits, id)
		value := 0
		for _, tenant := range tenants {
			override := p.tenantBoundValue(tenant, id)
			if override == 0 {
				override = *field
			} else if id == limitspec.BinaryOutputSamples {
				limits.outputSamplesConfigured = true
			}
			value = smallestNonZero(value, override)
		}
		if value > 0 {
			*field = value
		}
	}
	return limits
}

// hasTenantBoundOverrides reports whether the tenant overrides set any per-tenant resolver bound. The overrides are
// set once, when the proxy is built, so a proxy without one resolves no tenant bound per request.
func hasTenantBoundOverrides(defaults map[string]any, tenants map[string]map[string]any) bool {
	for _, id := range tenantBounds {
		if _, ok := defaults[id.Name()]; ok {
			return true
		}
		for _, overrides := range tenants {
			if _, ok := overrides[id.Name()]; ok {
				return true
			}
		}
	}
	return false
}

// tenantBoundValue returns the tenant or default override, or zero when neither is set.
func (p *Proxy) tenantBoundValue(tenant string, id limitspec.ID) int {
	p.configMu.RLock()
	v, ok := p.tenantLimits[tenant][id.Name()]
	if !ok {
		v, ok = p.tenantDefaultLimits[id.Name()]
	}
	p.configMu.RUnlock()
	if ok {
		// Validated at startup (validateTenantLimitOverrides).
		if n, err := tenantLimitInt(v); err == nil && n > 0 {
			return n
		}
	}
	return 0
}

// boundField is the execution limit that holds a per-tenant bound.
func boundField(l *executionLimits, id limitspec.ID) *int {
	switch id {
	case limitspec.BinaryOperandSamples:
		return &l.BinaryOperandSamples
	case limitspec.BinaryOutputSamples:
		return &l.BinaryOutputSamples
	default:
		return &l.MetricEvalPoints
	}
}

// answeredLimitFlag is the flag of the limits registry bound behind a failure a client is answered with, the one name
// the error layer and the step layer count it under (noteFailureAnswered, stepFixableReason), decided by the error's
// type, never its text: a typed limit answer's own flag, or the bound of an untyped body or row bound error; "" for
// any other failure.
func answeredLimitFlag(err error, typed *lokierr.Error) string {
	if typed != nil {
		if flag, _, ok := typed.Limit(); ok {
			return flag
		}
		return ""
	}
	if errors.Is(err, errBodyTooLarge) {
		return flagBackendMaxBufferedResponseBytes
	}
	if _, ok := asType[*rowLimitError](err); ok {
		return flagManualRangeMetricRowLimit
	}
	return ""
}

// recordBoundFallback counts a request that one of the JSON parser error check's internal bounds held back: the
// request is served, with the work the bound cut left undone (loki_vl_proxy_limit_hits_total{outcome="fallback"}).
func (p *Proxy) recordBoundFallback(id limitspec.ID) {
	p.metrics.RecordLimitHit(strings.TrimPrefix(boundFlags[id], "-"), limitspec.Fallback.String())
}

// bindJSONMarkMemo sets the per-process memo of marked query texts to this proxy's bounds.
func (p *Proxy) bindJSONMarkMemo() { jsonMarkedTexts.setBounds(boundsOf(p.execLimits)) }

// statsBodyOverBound is the answer to a VictoriaLogs read that passed -backend-max-buffered-response-bytes, or that
// the structured-metadata series identity predicts would: the answer of the backend body bound (newBackendBodyTooLarge).
func statsBodyOverBound(bound int64) error { return newBackendBodyTooLarge(bound) }

// answerOverBound is the answer to an encoded answer that passed -backend-max-buffered-response-bytes: Loki's
// message-size error, or, when the answer would stream but cannot be given its lifetime, the same error with the
// log line naming -http-write-timeout.
func answerOverBound(bound int64, streamUnbounded bool) error {
	if streamUnbounded {
		return newStreamedAnswerUnbounded(bound)
	}
	return newManualMetricResponseTooLarge(bound)
}
