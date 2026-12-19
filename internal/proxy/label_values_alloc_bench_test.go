package proxy

import (
	"strconv"
	"testing"
)

func benchPodValues(n int) []string {
	values := make([]string, n)
	for i := range values {
		values[i] = "svc-" + strconv.Itoa(i%40) + "-deploy-7f9c" + strconv.Itoa(100000+i) + "-x" + strconv.Itoa(i%9999)
	}
	return values
}

// BenchmarkLokiLabelsResponse encodes a label values answer: an empty answer,
// a small label (10 values) and a day of pods (324,000 values).
func BenchmarkLokiLabelsResponse(b *testing.B) {
	for _, n := range []int{0, 10, 324000} {
		values := benchPodValues(n)
		b.Run("values="+strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if len(lokiLabelsResponse(values)) == 0 {
					b.Fatal("empty")
				}
			}
		})
	}
}

// BenchmarkVLListingEncodedSize is the size the response cap reads for a
// merged listing of 10 and of 324,000 values.
func BenchmarkVLListingEncodedSize(b *testing.B) {
	for _, n := range []int{10, 324000} {
		items := make([]vlValueHits, n)
		for i, v := range benchPodValues(n) {
			items[i] = vlValueHits{Value: v, Hits: int64(i%13 + 1)}
		}
		b.Run("values="+strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if vlListingEncodedSize(items) == 0 {
					b.Fatal("zero")
				}
			}
		})
	}
}
