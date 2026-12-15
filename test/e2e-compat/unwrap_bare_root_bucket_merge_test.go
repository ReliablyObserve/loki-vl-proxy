//go:build e2e

package e2e_compat

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
)

// first, last, avg, stddev, stdvar and sum over time at the root (no aggregation around them) over a json or logfmt parser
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

const rootSumMatrixPrefix = "root_sum_"

// The root-sum variants share the original api-gateway rows and the first/last
// fixture line builder; only their isolated selector and evaluation grid differ.
func pushQuerySemanticsRootSumFixture(t *testing.T, evaluation time.Time, tenant string) time.Time {
	t.Helper()
	evaluation = evaluation.Truncate(15 * time.Minute)
	for _, stream := range rootSumReproducerStreams() {
		stream.Labels["app"] = "matrix-root-sum-json"
		stream.Labels["query_semantics_run_id"] = tenant
		pushStreamForTenant(t, evaluation.Add(-2*time.Minute), stream, tenant)
	}
	for k, source := range []string{"a", "b", "c"} {
		var lines []string
		for i := 0; i < 12; i++ {
			lines = append(lines, firstLastFixtureLine("lf", k, i))
		}
		pushStreamForTenant(t, evaluation.Add(-2*time.Minute).Add(time.Duration(3+2*k)*time.Second), streamDef{
			Labels: map[string]string{"app": "matrix-root-sum-logfmt", "service_name": "matrix-root-sum-logfmt", "source": source, "query_semantics_run_id": tenant},
			Lines:  lines, Interval: 10 * time.Second, StructuredMetadata: map[string]string{"detected_level": "unknown"},
		}, tenant)
	}
	// One rejected value is inside the first [5m] evaluation window of the
	// one-minute request, so the complete error series is deterministic.
	pushStreamForTenant(t, evaluation.Add(-90*time.Second), streamDef{
		Labels: map[string]string{"app": "matrix-root-sum-first-error", "service_name": "matrix-root-sum-first-error", "query_semantics_run_id": tenant},
		Lines:  []string{`amount=abc id=only-invalid`}, StructuredMetadata: map[string]string{"detected_level": "error"},
	}, tenant)
	return evaluation
}

func waitQuerySemanticsRootSumFixture(t *testing.T, evaluation time.Time, tenant string) {
	t.Helper()
	for _, fixture := range []struct {
		app  string
		rows int
	}{{"matrix-root-sum-json", 10}, {"matrix-root-sum-logfmt", 36}, {"matrix-root-sum-first-error", 1}} {
		selector := fmt.Sprintf(`{app=%q,query_semantics_run_id=%q}`, fixture.app, tenant)
		waitForFixtureRawRowsOnBothBackends(t, fmt.Sprintf(`app:=%q query_semantics_run_id:=%q`, fixture.app, tenant), selector, evaluation.Add(-5*time.Minute), evaluation, fixture.rows, tenant)
	}
}

// conformance: semantics/unwrap-bare-root-sum-series, semantics/unwrap-conversion-error, loki_api_v1_query, loki_api_v1_query_range
func TestQuerySemanticsMatrixRootSum(t *testing.T) { runQuerySemanticsRootSum(t) }

// conformance: semantics/unwrap-bare-root-sum-series, semantics/unwrap-conversion-error
func TestVLCapability_UnwrapRootSum(t *testing.T) { runQuerySemanticsRootSum(t) }

func runQuerySemanticsRootSum(t *testing.T) {
	t.Helper()
	waitForReady(t, lokiURL+"/ready", 30*time.Second)
	tenant := isolatedNumericTenantID(t)
	// The bucket merge runs on the Loki-compatible translated profile.
	_, proxyBaseURL := newQuerySemanticsProfileProxy(t, tenant, false, proxy.LabelStyleUnderscores, proxy.MetadataFieldModeTranslated)
	evaluation := time.Now().Add(-time.Minute).Truncate(time.Minute)
	for _, stream := range rootSumReproducerStreams() {
		stream.Labels["query_semantics_run_id"] = tenant
		pushStreamForTenant(t, evaluation.Add(-2*time.Minute), stream, tenant)
	}
	rootEvaluation := pushQuerySemanticsRootSumFixture(t, evaluation, tenant)
	waitForFixtureRawRowsOnBothBackends(t, fmt.Sprintf(`app:="api-gateway" env:="production" query_semantics_run_id:=%q`, tenant), fmt.Sprintf(`{app="api-gateway",env="production",query_semantics_run_id=%q}`, tenant), evaluation.Add(-5*time.Minute), evaluation, 10, tenant)
	waitQuerySemanticsRootSumFixture(t, rootEvaluation, tenant)
	count := 0
	for _, tc := range loadQuerySemanticsMatrix(t).Cases {
		if tc.ID != "sum_over_time_unwrap" && !strings.HasPrefix(tc.ID, rootSumMatrixPrefix) {
			continue
		}
		count++
		at := rootEvaluation
		if tc.ID == "sum_over_time_unwrap" {
			at = evaluation
		}
		t.Run(tc.ID, func(t *testing.T) { runQuerySemanticsStrictCase(t, proxyBaseURL, tc, at, tenant) })
	}
	if count != 17 {
		t.Fatalf("found %d strict root-sum cases, want 17", count)
	}
}
