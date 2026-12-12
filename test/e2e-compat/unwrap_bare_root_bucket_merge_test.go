//go:build e2e

package e2e_compat

import (
	"testing"
	"time"
)

// first, last, avg, stddev and stdvar over time at the root (no aggregation around them) over a json or logfmt parser
// are answered from per-series buckets of VictoriaLogs' stats (semantics/unwrap-bare-root-series-bucket-merge). Each
// line of the first/last fixture carries its own `id` label, so a series is a line: the series, their labels and every
// value must be Loki's, at an instant and on query_range with the step under, at and over the range.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-sum-series, loki_api_v1_query_range, loki_api_v1_query
func TestCompat_UnwrapBareRootBucketMerge(t *testing.T) {
	fx := ensureFirstLastFixtures(t)
	ufx := &unwrapSumFixtures{selLogfmt: fx.logfmt, selJSON: fx.json, s0: fx.s0}
	ufx.waitForLoki(t)
	for _, g := range []struct{ name, selector, parser string }{{"logfmt", fx.logfmt, "logfmt"}, {"json", fx.json, "json"}} {
		for _, function := range []string{"first_over_time", "last_over_time", "avg_over_time", "stddev_over_time", "stdvar_over_time", "sum_over_time"} {
			for _, shape := range []unwrapSumShape{
				{"instant", "5m", 0, 0, 20 * time.Minute},
				{"sliding", "5m", time.Minute, 6 * time.Minute, 26 * time.Minute},
				{"tumbling", "5m", 5 * time.Minute, 5 * time.Minute, 25 * time.Minute},
			} {
				query := function + "(" + g.selector + " | " + g.parser + " | unwrap amount [" + shape.window + "])"
				t.Run(g.name+"/"+function+"/"+shape.name, func(t *testing.T) {
					loki := shape.run(t, ufx, lokiURL, query)
					proxy := shape.run(t, ufx, proxyURL, query)
					compareUnwrapSumSeries(t, query, loki, proxy)
				})
			}
		}
	}
}
