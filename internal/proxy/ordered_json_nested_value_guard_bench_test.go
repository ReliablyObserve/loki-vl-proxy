package proxy

import (
	"context"
	"testing"
)

const nestedValueGuardBenchQuery = `sum by (level, detected_level) (count_over_time({app="ngv"} | json | error_name="ErrX" | drop __error__, __error_details__ [1m]))`

// BenchmarkNestedValueGuardVolumeTexts builds the LogsQL a cold Explore volume of `| json | error_name="v"` sends
// first: the plan, the stats pipes and the key-spelling probe. With the race, this first round is the same as
// without the guard.
func BenchmarkNestedValueGuardVolumeTexts(b *testing.B) {
	stored := map[string]string{}
	b.ReportAllocs()
	for b.Loop() {
		plan, ok := compileOrderedJSONMetric(nestedValueGuardBenchQuery)
		if !ok {
			b.Fatal("no plan")
		}
		plain, allKeys, _, _ := splitPushdownKeys(plan.unpackKeys())
		_ = (&Proxy{}).orderedJSONStatsPipeline(plan, `{app="ngv"}`, true, allKeys, nil, stored, nil)
		_ = orderedJSONKeySpellingQuery(context.Background(), `{app="ngv"}`, plain, stored, true)
	}
}

// BenchmarkNestedValueGuardRaceTexts builds the texts of the race's guarded side (a window the first round
// flagged): the guards, the guarded stats pipes and the guarded probe, from the memoised guard texts.
func BenchmarkNestedValueGuardRaceTexts(b *testing.B) {
	stored := map[string]string{}
	plan, ok := compileOrderedJSONMetric(nestedValueGuardBenchQuery)
	if !ok {
		b.Fatal("no plan")
	}
	plain, allKeys, _, _ := splitPushdownKeys(plan.unpackKeys())
	p := &Proxy{}
	b.ReportAllocs()
	for b.Loop() {
		guards := p.nestedValueGuards(plan, stored)
		_ = p.orderedJSONStatsPipeline(plan, `{app="ngv"}`, true, allKeys, nil, stored, guards)
		_ = orderedJSONKeySpellingQuery(withNestedValueGuards(context.Background(), guards), `{app="ngv"}`, plain, stored, true)
	}
}
