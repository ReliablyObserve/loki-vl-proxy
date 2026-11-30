package proxy

import (
	"context"
	"fmt"
	"strings"
	"testing"
)

// limitBenchOperand is a matrix answer of series × points samples.
func limitBenchOperand(series, points int) []byte {
	var b strings.Builder
	b.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
	for s := 0; s < series; s++ {
		if s > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"metric":{"pod":"p%d"},"values":[`, s)
		for p := 0; p < points; p++ {
			if p > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `[%d,"%d"]`, 1700000000+60*p, p+1)
		}
		b.WriteString(`]}`)
	}
	b.WriteString(`]}}`)
	return []byte(b.String())
}

// BenchmarkLimitBinaryJoin joins two operands of 50 series × 200 points: every operand sample, output sample and
// encoded sample passes a bound of the limit resolver.
func BenchmarkLimitBinaryJoin(b *testing.B) {
	body := limitBenchOperand(50, 200)
	b.ReportAllocs()
	for b.Loop() {
		ctx := binaryEvaluationContext(withExecutionLimits(context.Background(), defaultExecutionLimits()))
		if _, err := matchBinaryMetricResultsContext(ctx, body, body, "/", "matrix", nil, false); err != nil {
			b.Fatal(err)
		}
	}
}
