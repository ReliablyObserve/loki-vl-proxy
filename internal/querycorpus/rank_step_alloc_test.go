package querycorpus_test

import (
	"sort"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	translatepkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// rankStreamLabels is the tenant's stream labels of the allocation test and the benchmarks.
var rankStreamLabels = translatepkg.WithStreamLabels(nil, []string{"app", "namespace", "service_name", "env", "cluster", "pod"})

// routeAllocTranslator translates the operand the handler selects. Measure the
// original translation alone and with the same regexp guard as exactTranslation.
func routeAllocTranslator(label func(string) string, guarded bool) func(string) (string, error) {
	return func(q string) (string, error) {
		text, err := translator.TranslateLogQLWithLabels(logql.CanonicalizeLogRanges(q), label)
		if err != nil || !guarded {
			return text, err
		}
		return guardTranslation(text, false), nil
	}
}

// rankRouteAllocs is what the proxy does for a ranking, stddev or stdvar before it asks VictoriaLogs: the route
// decision on the routed query text, and the translation of the operand it slices (the canonical form of its ranges,
// as translateQueryWithContext reads it, then the translator alone: the proxy's translation cache and singleflight
// come on top, so this is the least the route costs).
//
// A stddev or stdvar by labels of an operand with a parser is translated as the route does it (the max by form, then
// the cut: proxy.PostAggregationOperand), every other root as the operand alone.
func rankRouteAllocs(rq string, label func(string) string, guarded bool) float64 {
	translate := routeAllocTranslator(label, guarded)
	if _, rewritten, _, _ := proxy.PostAggregationOperand(rq, translate); rewritten {
		return testing.AllocsPerRun(5, func() { _, _, _, _ = proxy.PostAggregationOperand(rq, translate) })
	}
	return testing.AllocsPerRun(5, func() {
		if inner, routed := proxy.PostAggregationRoute(rq); routed {
			_, _ = translate(inner)
		}
	})
}

// rankLoweredAllocs is what the typed plan does for the same ranking: Parse, Build, Resolve, the text screen and Plan.
func rankLoweredAllocs(q string, label func(string) string, guarded bool) float64 {
	return testing.AllocsPerRun(5, func() {
		expr, _ := logql.Parse(logql.CanonicalizeLogRanges(q))
		pl, _ := queryplan.Build(expr, queryplan.Inputs{})
		queryplan.Resolve(pl)
		if guarded {
			_, _ = lower.PlanQuery(q, pl, lower.Profile{Label: label})
		} else {
			_ = lower.ScreenRoute(q, pl)
			_, _ = lower.Plan(pl, lower.Profile{Label: label})
		}
	})
}

// A ranking, stddev or stdvar the lowering answers allocates no more than the proxy's route does for it (the decision
// and the operand's translation), with and without the tenant's stream labels. The comparator is the proxy's current
// route, not the string translator's text for the whole query, which the proxy never translates on that route; a shape
// where the lowering allocates more is left to the translator under a named construct. The shapes the proxy sends as
// the translator's text but still routes (a ranking over a stddev, a stddev over a ranking) are held to the same
// route: it is what the proxy does for them today. The shapes nothing routes (an aggregation over a stddev, a
// label_replace around one) have no route; they are measured against the translator's text for the whole query and
// reported (their allocation baseline is the owner's call: the translator reads some of them as a phrase).
// conformance: architecture-syntax-package-layering
func TestRankLoweringAllocatesNoMoreThanTheProxyRoute(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	if raceDetectorEnabled {
		t.Skip("allocation counts differ under the race detector")
	}
	seen := map[string]bool{}
	var qs []string
	for _, q := range append(append(append(planCorpus(t), rankGrid()...), rankStepGrid()...), seriesAggGrid()...) {
		if !seen[q] {
			seen[q] = true
			qs = append(qs, q)
		}
	}
	checked, viaRoute, rewritten, worst := 0, 0, 0, map[string]float64{}
	untaken, untakenAbove, untakenWorst, untakenQuery := 0, 0, 0.0, ""
	for _, label := range []func(string) string{nil, rankStreamLabels} {
		for _, q := range qs {
			expr, err := logql.Parse(logql.CanonicalizeLogRanges(q))
			if err != nil {
				continue
			}
			plan, err := queryplan.Build(expr, queryplan.Inputs{})
			if err != nil {
				continue
			}
			queryplan.Resolve(plan)
			routed, divergence := evaluatedRoot(plan)
			if _, nest := lower.NestedEvaluated(plan.Root); nest {
				// A nest the proxy serves level by level does not run the lowering: measured as the shapes the route
				// does not take as one evaluation.
				routed, divergence = false, knownNestedEvaluation
			}
			if !routed && divergence == "" {
				continue
			}
			rq := routedQuery(q)
			if _, err := lower.PlanQuery(rq, plan, lower.Profile{Label: label}); err != nil {
				continue
			}
			lowered := rankLoweredAllocs(rq, label, true)
			if _, proxyRoutes := proxy.PostAggregationRoute(rq); !routed && !proxyRoutes {
				// Nothing routes it: the proxy sends the translator's text for the whole query.
				translate := routeAllocTranslator(label, true)
				legacy := testing.AllocsPerRun(5, func() { _, _ = translate(rq) })
				untaken++
				if lowered > legacy {
					untakenAbove++
				}
				if legacy > 0 && lowered/legacy > untakenWorst {
					untakenWorst, untakenQuery = lowered/legacy, q
				}
				continue
			}
			raw, rawRoute := rankLoweredAllocs(rq, label, false), rankRouteAllocs(rq, label, false)
			if raw > rawRoute {
				t.Errorf("label=%v: %s: before guard lowered %.0f allocs, the proxy's route %.0f", label != nil, q, raw, rawRoute)
			}
			route := rankRouteAllocs(rq, label, true)
			checked++
			if _, rw, _, _ := proxy.PostAggregationOperand(rq, func(string) (string, error) { return "", nil }); rw {
				rewritten++
			}
			if !routed {
				viaRoute++
			}
			if lowered > route {
				t.Errorf("label=%v: %s: lowered %.0f allocs, the proxy's route %.0f", label != nil, q, lowered, route)
			}
			if key := lower.Construct(plan.Root); route > 0 && lowered/route > worst[key] {
				worst[key] = lowered / route
			}
		}
	}
	if checked < 4000 || viaRoute == 0 || untaken == 0 || rewritten < 1000 {
		t.Fatalf("only %d lowered shapes checked against the route (%d of them nested, %d parsed-label rewrites), %d against the translator", checked, viaRoute, rewritten, untaken)
	}
	t.Logf("%d parsed-label stddev and stdvar shapes held to the route's rewrite", rewritten)
	var keys []string
	for k := range worst {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		t.Logf("%s roots: the lowering allocates at most %.2f of the route (%d lowered shapes checked, %d of them nested shapes the proxy routes)", k, worst[k], checked, viaRoute)
	}
	t.Logf("%d lowered shapes nothing routes (sent as the translator's text): %d allocate more than the translator, at most %.2f of it (%s)", untaken, untakenAbove, untakenWorst, untakenQuery)
}
