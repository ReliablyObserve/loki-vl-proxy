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
	None:                 {"none", UnitNone},
	BinaryEvaluations:    {"binary_metric_max_evaluations", UnitEvaluations},
	BinaryDepth:          {"binary_metric_max_depth", UnitDepth},
	BinaryOperandSamples: {"binary_metric_max_operand_samples", UnitSamples},
	BinaryOutputSamples:  {"binary_metric_max_output_samples", UnitSamples},
	MetricEvalPoints:     {"metric_eval_max_points", UnitPoints},
	LokiPointsPerSeries:  {"loki_max_points_per_series", UnitPoints},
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
