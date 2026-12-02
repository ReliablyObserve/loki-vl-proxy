package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"runtime/metrics"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkDetectedLabelsStreamListing is the proxy's cost of one detected_labels
// /streams listing over a window, by the streams the service has: the bytes and
// allocations one request takes to read and count a listing of that size, which
// sizes -detected-labels-max-streams (registry decision
// drilldown/detected-labels-sampled-cardinality). Each stream carries the six
// labels of a Kubernetes pod stream. B/op is what a request allocates;
// peak-heap-B is how far the live heap rose above its level before the request
// (sampled every 100 µs, the garbage collector running as usual), the memory
// the request holds at once.
func BenchmarkDetectedLabelsStreamListing(b *testing.B) {
	for _, streams := range []int{10_000, 30_000, 50_000, 100_000} {
		b.Run(fmt.Sprintf("streams=%d", streams), func(b *testing.B) {
			items := make([]string, streams)
			for i := range items {
				items[i] = fmt.Sprintf(`{"value":"{cluster=\"c1\",container=\"app\",namespace=\"ns-hc\",node=\"node-%03d\",pod=\"svc-hc-%06d\",service_name=\"svc-hc\"}","hits":2}`, i%200, i)
			}
			body := []byte(`{"values":[` + strings.Join(items, ",") + `]}`)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/select/logsql/streams" {
					_, _ = w.Write(body)
					return
				}
				w.WriteHeader(http.StatusOK)
			}))
			b.Cleanup(srv.Close)
			c := cache.New(time.Minute, 100)
			b.Cleanup(c.Close)
			p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", BackendTimeout: 30 * time.Second,
				ExecutionLimits: ExecutionLimitsConfig{DetectedLabelsMaxStreams: max(streams+1, DefaultDetectedLabelsMaxStreams)}})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			p.setReleaseForTest("v1.50.0")
			b.ReportMetric(float64(len(body))/float64(streams), "body-B/stream")
			var peak uint64
			b.ResetTimer()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				// A window of its own per iteration: no coalesced or cached read.
				end := 1705318200 + i
				b.StopTimer()
				runtime.GC()
				base := liveHeapBytes()
				done, rose := make(chan struct{}), make(chan uint64)
				go func() {
					var high uint64
					tick := time.NewTicker(100 * time.Microsecond)
					defer tick.Stop()
					for {
						if h := liveHeapBytes(); h > high {
							high = h
						}
						select {
						case <-done:
							rose <- high
							return
						case <-tick.C:
						}
					}
				}()
				b.StartTimer()
				summaries, err := p.detectNativeLabels(context.Background(), `{service_name="svc-hc"}`, fmt.Sprint(end-604800), fmt.Sprint(end))
				b.StopTimer()
				close(done)
				if high := <-rose; high > base {
					peak += high - base
				}
				if err != nil {
					b.Fatal(err)
				}
				if got := len(summaries["pod"].values); got != streams {
					b.Fatalf("pod cardinality %d, want %d", got, streams)
				}
				b.StartTimer()
			}
			b.ReportMetric(float64(peak)/float64(b.N), "peak-heap-B")
			b.ReportMetric(float64(peak)/float64(b.N)/float64(streams), "peak-heap-B/stream")
		})
	}
}

// liveHeapBytes is the bytes of live and not yet swept heap objects.
func liveHeapBytes() uint64 {
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	metrics.Read(sample)
	return sample[0].Value.Uint64()
}
