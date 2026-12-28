package proxy

import (
	"fmt"
	"testing"
	"time"
)

// BenchmarkIdentityFoldFragment builds a split's kept buckets from the held groups of a busy window: 50,000 groups of
// one or two buckets, each under a label-order key of ten labels.
func BenchmarkIdentityFoldFragment(b *testing.B) {
	step := int64(time.Minute)
	h := &identityFoldHours{req: &statsExtentRequest{step: step}}
	series := make(map[string]manualSeriesSamples, 50000)
	for g := range 50000 {
		labels := map[string]string{"app": "payments", "tx_id": fmt.Sprintf("tx-%08x", g), "amount": fmt.Sprint(g % 997)}
		for l := range 7 {
			labels[fmt.Sprintf("label_%d", l)] = "value"
		}
		key, _ := appendLabelOrderKey(nil, nil, labels)
		s := manualSeriesSamples{}
		for i := range 1 + g%2 {
			s.Samples = append(s.Samples, rangeMetricSample{ts: int64(g%60+i) * step, value: float64(g)})
		}
		series[string(key)] = s
	}
	b.ReportAllocs()
	for b.Loop() {
		if f := h.fragment(series, 0, 100, 0); len(f.series) != len(series) {
			b.Fatalf("%d series", len(f.series))
		}
	}
}
