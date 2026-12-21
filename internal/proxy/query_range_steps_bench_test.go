package proxy

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"
)

// BenchmarkQueryStepsAssemble merges and orders the kept pieces of a repeated window of many series, the work a
// repeated or moved window of a query with tens of thousands of series does on every request.
func BenchmarkQueryStepsAssemble(b *testing.B) {
	for _, n := range []int{2000, 32000} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			var pieces []*statsExtentFragment
			for k := 0; k < 4; k++ {
				f := &statsExtentFragment{from: int64(k * 360), to: int64(k*360 + 359), names: []string{"a", "b", "c"}}
				for i := 0; i < n; i++ {
					m := fmt.Sprintf(`{"app":"payment-service","level":"info","msg":"m-%d","pod":"pod-%d","service_name":"payment-service"}`, i%97, i)
					s := &statsExtentSeries{metric: []byte(m)}
					for j := 0; j < 3; j++ {
						s.points = append(s.points, statsExtentPoint{k: int64(k*360 + j*100 + i%50), raw: []byte(`[1700000000,"1"]`)})
					}
					f.series = append(f.series, s)
				}
				pieces = append(pieces, f)
			}
			p := newExtentTestProxy(b, "http://127.0.0.1:1", true, 256<<20)
			ctx := context.Background()
			p.cache.SetWithTTL("k:order", []byte(strconv.Itoa(1)), time.Hour)
			p.cache.SetWithTTL("k:order-labels", []byte(strconv.Itoa(4)), time.Hour)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				_, order, keys, ok := mergeQuerySteps(pieces)
				if !ok {
					b.Fatal("merge")
				}
				if _, ok := p.orderQuerySteps(ctx, "k", order, keys, nil); !ok {
					b.Fatal("order")
				}
			}
		})
	}
}
