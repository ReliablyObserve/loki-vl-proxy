// Package limitspec names the bounds the proxy holds one request to, so the code that checks a bound, the limit
// resolver that answers it and the limits registry that documents it speak of the same limit. It holds names only:
// the values live in the flags and the registry (internal/config), the client texts in internal/lokierr.
//
// The package imports only the standard library, so the query plan packages can carry a bound by its ID.
package limitspec

// ID is one bound of the limits registry that the limit resolver checks.
type ID uint8

const (
	// None is no bound.
	None ID = iota
	// BinaryEvaluations bounds the operand evaluations of one binary metric expression (-binary-metric-max-evaluations).
	BinaryEvaluations
	// BinaryDepth bounds how deep binary metric expressions nest in one request (-binary-metric-max-depth).
	BinaryDepth
	// BinaryOperandSamples bounds the samples of one binary operand the join reads (-binary-metric-max-operand-samples).
	BinaryOperandSamples
	// BinaryOutputSamples bounds the samples a binary or proxy-evaluated metric answer holds
	// (-binary-metric-max-output-samples).
	BinaryOutputSamples
	// MetricEvalPoints bounds the evaluation points of one proxy-evaluated metric window (-metric-eval-max-points).
	MetricEvalPoints
	// LokiPointsPerSeries is Loki's own bound of 11,000 points per series: no flag, Loki's text.
	LokiPointsPerSeries
	// The bounds of the JSON parser error check (-json-error-check-*): internal safety bounds of the work one metric
	// query may start to confirm Loki's JSONParserErr; none answers an error, each leaves the answer as before.
	JSONErrorProbes
	JSONErrorProbeDepth
	JSONErrorHits
	JSONErrorLookups
	JSONErrorLookupRows
	JSONErrorMemoEntries
	JSONErrorMemoBytes
	JSONErrorMemoTextBytes
	// JSONErrorCensusRows bounds the groups and rows one census of the JSON parser error check reads (-json-error-check-
	// census-rows): the read that decides whether any failing line reaches the sample once a lookup page held none.
	// Unlike the other bounds of the check it answers Loki's limit error: its answer is the request's status.
	JSONErrorCensusRows
	// MetadataSeriesReadRows bounds the rows one VictoriaLogs read that takes Loki's structured-metadata series identity
	// may group (-structured-metadata-series-max-read-rows): a larger read is sent in slices, one that cannot be sliced
	// answers Loki's limit error.
	MetadataSeriesReadRows
	// QuerySeries is Loki's max_query_series: the series one metric answer may hold (-max-stats-query-series, or the
	// tenant's own max_query_series). Loki's text; a Logs Drilldown request keeps the first series with a warning.
	QuerySeries
	// TemplateFunctionBytes bounds the bytes one call of a line_format or label_format template function may return
	// (-template-function-max-bytes): repeat, indent, the align functions, the regular-expression replacements and the
	// other functions whose value can outgrow their input.
	TemplateFunctionBytes
	// TemplateRegexpWork bounds the work the regular-expression template functions (count, regexReplaceAll,
	// regexReplaceAllLiteral) may spend in one template run (-template-regexp-max-work): each pattern's length when it
	// is compiled, and each scan's text length plus one times the pattern's program size, charged before the scan.
	TemplateRegexpWork
	// InventoryCountBudget bounds the wait for one validation row count of the label inventory
	// (-inventory-count-budget); past it the bucket is listed without the count. InventoryCountSlowFor is how long a
	// scope whose count ran past the budget lists without counting (-inventory-count-slow-for). Neither answers an
	// error; both are durations in nanoseconds.
	InventoryCountBudget
	InventoryCountSlowFor
	// DeleteTasksPerTenant bounds the running VictoriaLogs delete tasks of one tenant a delete request through the
	// proxy may add to (-max-delete-tasks-per-tenant): every read of the tenant's rows carries one extra_filters value
	// per task while it runs (delete tombstones). Tasks VictoriaLogs lists are held whatever their number.
	DeleteTasksPerTenant

	// LogOrderRows and LogOrderKeyBytes bound optional observations per response and identity component.
	LogOrderRows
	LogOrderKeyBytes

	// Count is the number of IDs, None included.
	Count
)

// Unit is what a bound counts.
type Unit uint8

const (
	UnitNone Unit = iota
	UnitEvaluations
	UnitDepth
	UnitSamples
	UnitPoints
	UnitProbes
	UnitSpans
	UnitLookups
	UnitRows
	UnitEntries
	UnitBytes
	UnitSeries
	UnitSteps
	// UnitDuration is a time.Duration in nanoseconds.
	UnitDuration
	UnitTasks
)

// Outcome is how the proxy answered a request that reached a bound.
type Outcome uint8

const (
	// Answered: the request got the bound's typed answer.
	Answered Outcome = iota
	// Fallback: a lower-memory strategy served the request after all.
	Fallback
)

var specs = [Count]struct {
	name string
	unit Unit
}{
	None:                   {"none", UnitNone},
	BinaryEvaluations:      {"binary_metric_max_evaluations", UnitEvaluations},
	BinaryDepth:            {"binary_metric_max_depth", UnitDepth},
	BinaryOperandSamples:   {"binary_metric_max_operand_samples", UnitSamples},
	BinaryOutputSamples:    {"binary_metric_max_output_samples", UnitSamples},
	MetricEvalPoints:       {"metric_eval_max_points", UnitPoints},
	LokiPointsPerSeries:    {"loki_max_points_per_series", UnitPoints},
	JSONErrorProbes:        {"json_error_check_max_probes", UnitProbes},
	JSONErrorProbeDepth:    {"json_error_check_max_probe_depth", UnitDepth},
	JSONErrorHits:          {"json_error_check_max_hits", UnitSpans},
	JSONErrorLookups:       {"json_error_check_max_lookups", UnitLookups},
	JSONErrorLookupRows:    {"json_error_check_lookup_rows", UnitRows},
	JSONErrorMemoEntries:   {"json_error_check_memo_max_entries", UnitEntries},
	JSONErrorMemoBytes:     {"json_error_check_memo_max_bytes", UnitBytes},
	JSONErrorMemoTextBytes: {"json_error_check_memo_max_text_bytes", UnitBytes},
	JSONErrorCensusRows:    {"json_error_check_census_rows", UnitRows},
	MetadataSeriesReadRows: {"structured_metadata_series_max_read_rows", UnitRows},
	QuerySeries:            {"max_stats_query_series", UnitSeries},
	TemplateFunctionBytes:  {"template_function_max_bytes", UnitBytes},
	TemplateRegexpWork:     {"template_regexp_max_work", UnitSteps},
	InventoryCountBudget:   {"inventory_count_budget", UnitDuration},
	InventoryCountSlowFor:  {"inventory_count_slow_for", UnitDuration},
	LogOrderRows:           {"log_order_rows", UnitRows},
	LogOrderKeyBytes:       {"log_order_key_bytes", UnitBytes},
	DeleteTasksPerTenant:   {"max_delete_tasks_per_tenant", UnitTasks},
}

// Name is the bound's metric label and, for a bound settable per tenant, its -tenant-limits key.
func (id ID) Name() string {
	if id >= Count {
		return "unknown"
	}
	return specs[id].name
}

// Unit is what the bound counts.
func (id ID) Unit() Unit {
	if id >= Count {
		return UnitNone
	}
	return specs[id].unit
}

// String is the outcome's metric label.
func (o Outcome) String() string {
	if o == Fallback {
		return "fallback"
	}
	return "answered"
}
