package querycorpus_test

import (
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/capturemarkers"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// sameModuloMarkers reports whether the lowering of a plan with a regexp or pattern stage sent with its capture
// markers (lower.WritesParsedEmptyLabels) reads as the translator's text legacy apart from those pipes: each query
// text of the operators, in order, the same once the pair is written (capturemarkers.Stages.Compared), and the
// operators around the texts equal. A plan with no such stage, or a text the translator's reader rejects, is not.
func sameModuloMarkers(plan *queryplan.Plan, got physical.Op, legacy string) bool {
	stages := capturemarkers.Of(plan)
	if !stages.Any() {
		return false
	}
	want, err := translator.DecodePhysical(legacy)
	if err != nil {
		return false
	}
	wantTexts, gotTexts := queryTexts(want), queryTexts(got)
	if len(wantTexts) == 0 || len(wantTexts) != len(gotTexts) {
		return false
	}
	for i := range wantTexts {
		if !stages.Same(wantTexts[i], gotTexts[i]) {
			return false
		}
	}
	blank := func(string) string { return "" }
	return physical.Equal(mapQueryTexts(want, blank), mapQueryTexts(got, blank))
}

// queryTexts are the texts of the queries under op, in operator order.
func queryTexts(op physical.Op) []string {
	var out []string
	mapQueryTexts(op, func(s string) string {
		out = append(out, s)
		return s
	})
	return out
}

// mapQueryTexts is op with each query's text mapped by f, in operator order.
func mapQueryTexts(op physical.Op, f func(string) string) physical.Op {
	switch v := op.(type) {
	case physical.VLQuery:
		v.Text = f(v.Text)
		return v
	case physical.Fold:
		v.In = mapQueryTexts(v.In, f)
		return v
	case physical.LabelMap:
		v.In = mapQueryTexts(v.In, f)
		return v
	case physical.RankStep:
		v.In = mapQueryTexts(v.In, f)
		return v
	case physical.SeriesAgg:
		v.In = mapQueryTexts(v.In, f)
		return v
	case physical.Verbatim:
		v.In = mapQueryTexts(v.In, f)
		return v
	case physical.Binary:
		v.L = mapQueryTexts(v.L, f)
		v.R = mapQueryTexts(v.R, f)
		return v
	}
	return op
}
