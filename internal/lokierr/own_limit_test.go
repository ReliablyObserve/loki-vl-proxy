package lokierr

import (
	"testing"
	"time"
)

// OwnLimit names the limits only the proxy has, the ones a gateway may want
// answered as a server error so Loki answers the query instead; every limit
// Loki has itself stays outside the set.
func TestOwnLimit(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  *Error
		want bool
	}{
		{"row limit and binary budgets", LimitReached("-manual-range-metric-row-limit", 3, nil), true},
		{"planning budget", PlanTimeExceeded("-max-query-plan-time", 1, nil), true},
		{"query size", QueryTooComplex(false, 1, "-max-query-ast-nodes", nil), true},
		{"Loki's series limit", SeriesLimit(500), false},
		{"the proxy's own series flag is still Loki's limit", SeriesLimitOf("-max-query-series", 500, nil), false},
		{"Loki's query length", QueryLength(time.Hour, time.Minute), false},
		{"Loki's lookback", Lookback(time.Hour), false},
		{"message size, Loki's 500 already", ResponseTooLarge("-backend-max-buffered-response-bytes", 2, 1, nil), false},
		{"index series limit", IndexSeriesLimit(500), false},
	} {
		if got := tc.err.OwnLimit(); got != tc.want {
			t.Errorf("%s: OwnLimit()=%v want %v (status %d, text %q)", tc.name, got, tc.want, tc.err.Status(), tc.err.Text())
		}
	}
}
