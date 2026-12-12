package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"runtime"
	"runtime/metrics"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// The memory of a proxy-evaluated metric answer at Loki's largest answer: 500 series at Loki's 11,000 points
// (5,500,000 samples) and at 1,000,000 samples, written by the raw evaluator (quantile_over_time at the root of a
// parser, step 1 s).

// metricAnswerSeries is the series count of an answer of samples samples at 11,000 points a series.
func metricAnswerSeries(samples int) int { return max(1, samples/11_000) }

// metricAnswerInput is the raw evaluator's input of an answer of samples samples: a sample every 30 s of each series
// over 11,000 steps of 1 s, so every step's 1m window holds a sample.
func metricAnswerInput(samples int) (series []bareParserMetricSeries, start, end, step int64) {
	start, step = int64(1_800_000_000)*1e9, int64(time.Second)
	end = start + 10_999*step
	n := metricAnswerSeries(samples)
	for i := 0; i < n; i++ {
		s := bareParserMetricSeries{metric: map[string]string{"app": "memory", "route": "/r" + strconv.Itoa(i)}}
		for ts := start - int64(time.Minute) + int64(i%30)*1e9; ts <= end; ts += 30 * 1e9 {
			s.samples = append(s.samples, bareParserMetricSample{tsNanos: ts, value: float64((ts/1e9)%977) / 7})
		}
		series = append(series, s)
	}
	return series, start, end, step
}

// The raw evaluator's encoding of a Loki-sized answer: B/op and allocs/op of the whole answer, and the bytes a
// sample costs (B/op over samples).
func BenchmarkMetricAnswerEncode(b *testing.B) {
	spec := bareParserMetricCompatSpec{funcName: "quantile_over_time", quantile: 0.9, unwrapField: "amount", rangeWindow: time.Minute}
	for _, samples := range []int{100_000, 1_000_000, 5_500_000} {
		b.Run(fmt.Sprintf("samples=%d", samples), func(b *testing.B) {
			series, start, end, step := metricAnswerInput(samples)
			limits := defaultExecutionLimits()
			limits.BinaryOutputSamples, limits.BufferedBackendBodyBytes = 6_000_000, 1<<30
			ctx := withExecutionLimits(context.Background(), limits)
			b.ReportAllocs()
			b.ResetTimer()
			var size int
			for i := 0; i < b.N; i++ {
				body, err := buildBoundedBareParserMetric(ctx, series, start, end, step, spec, true)
				if err != nil {
					b.Fatal(err)
				}
				size = len(body)
			}
			b.ReportMetric(float64(size)/float64(metricAnswerSeries(samples)*11_000), "encoded-B/sample")
		})
	}
}

// metricAnswerRows is the VictoriaLogs rows of metricAnswerInput: a JSON line per sample.
func metricAnswerRows(samples int) (rows []vlemu.Row, start, end int64) {
	series, start, end, _ := metricAnswerInput(samples)
	for i, s := range series {
		for _, sample := range s.samples {
			rows = append(rows, dynWindowRow(sample.tsNanos, "p"+strconv.Itoa(i%3), "json", map[string]string{"route": s.metric["route"]}, sample.value))
		}
	}
	return rows, start, end
}

// maxRSSBytes is the process's peak resident memory: ru_maxrss counts bytes on macOS and KiB on Linux.
func maxRSSBytes(ru syscall.Rusage) int64 {
	if runtime.GOOS == "darwin" {
		return int64(ru.Maxrss)
	}
	return int64(ru.Maxrss) << 10
}

// heapPeak samples the Go heap's object bytes until stop is closed, and reports the highest value seen.
func heapPeak(stop <-chan struct{}) <-chan uint64 {
	out := make(chan uint64, 1)
	go func() {
		sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
		var peak uint64
		tick := time.NewTicker(time.Millisecond)
		defer tick.Stop()
		for {
			metrics.Read(sample)
			if v := sample[0].Value.Uint64(); v > peak {
				peak = v
			}
			select {
			case <-stop:
				out <- peak
				return
			case <-tick.C:
			}
		}
	}()
	return out
}

// TestMetricAnswerPeakMemory serves LVP_METRIC_ANSWER_SAMPLES samples (quantile_over_time over a raw read, step 1 s)
// to LVP_METRIC_ANSWER_CLIENTS clients at once over HTTP and reports the Go heap's peak above the heap before the
// requests, the bytes allocated, and the process's peak RSS. LVP_METRIC_ANSWER_LIMITS=raised gives the request the
// room main needs to answer (output samples 6,000,000, buffered bound 1 GiB). Run one measurement a process.
func TestMetricAnswerPeakMemory(t *testing.T) {
	samples, _ := strconv.Atoi(os.Getenv("LVP_METRIC_ANSWER_SAMPLES"))
	if samples <= 0 {
		t.Skip("set LVP_METRIC_ANSWER_SAMPLES")
	}
	clients, _ := strconv.Atoi(os.Getenv("LVP_METRIC_ANSWER_CLIENTS"))
	clients = max(clients, 1)
	rows, start, end := metricAnswerRows(samples)
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}
	backend := httptest.NewServer(emu.Handler())
	defer backend.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 1000}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	cfg.StreamedAnswerWriteTimeout = 5 * time.Minute
	if os.Getenv("LVP_METRIC_ANSWER_LIMITS") == "raised" {
		cfg.ExecutionLimits.BinaryMetricMaxOutputSamples, cfg.ExecutionLimits.BackendMaxBufferedResponseBytes = 6_000_000, 1<<30
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	srv := httptest.NewServer(mux)
	defer srv.Close()
	target := func(c int) string {
		// Distinct clients ask distinct quantiles (answers of one size that neither the response cache nor the flight
		// join share); otherwise every client asks the same request.
		q := "0.9"
		if os.Getenv("LVP_METRIC_ANSWER_DISTINCT") != "" {
			q = "0.9" + strconv.Itoa(c)
		}
		query := `quantile_over_time(` + q + `, {app="dw"} | json | unwrap amount [1m])`
		return srv.URL + "/loki/api/v1/query_range?" + url.Values{"query": {query}, "start": {strconv.FormatInt(start/1e9, 10)},
			"end": {strconv.FormatInt(end/1e9, 10)}, "step": {"1"}}.Encode()
	}
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	stop := make(chan struct{})
	peak := heapPeak(stop)
	began := time.Now()
	var wg sync.WaitGroup
	var bytesRead atomic.Int64
	codes := make([]int, clients)
	for c := 0; c < clients; c++ {
		wg.Add(1)
		go func(c int) {
			defer wg.Done()
			req, _ := http.NewRequest(http.MethodGet, target(c), nil)
			req.Header.Set("X-Scope-OrgID", "0")
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			defer res.Body.Close()
			n, err := io.Copy(io.Discard, res.Body)
			if err != nil {
				t.Errorf("client %d: body after %d bytes: %v", c, n, err)
			}
			codes[c] = res.StatusCode
			bytesRead.Add(n)
		}(c)
	}
	wg.Wait()
	elapsed := time.Since(began)
	close(stop)
	heap := <-peak
	var after runtime.MemStats
	runtime.ReadMemStats(&after)
	var ru syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
	answer := metricAnswerSeries(samples) * 11_000
	t.Logf("METRIC_ANSWER samples=%d clients=%d codes=%v bytes=%d elapsed=%s heap_before=%dMiB heap_peak=%dMiB heap_peak_above=%dMiB alloc=%dMiB alloc_per_sample=%.1f maxrss=%dMiB",
		answer, clients, codes, bytesRead.Load()/int64(clients), elapsed.Round(time.Millisecond), base.HeapAlloc>>20, heap>>20,
		heapAbove(heap, base.HeapAlloc)>>20, (after.TotalAlloc-base.TotalAlloc)>>20,
		float64(after.TotalAlloc-base.TotalAlloc)/float64(answer*clients), maxRSSBytes(ru)>>20)
}

// heapAbove is how far heap is above base, 0 when it is not.
func heapAbove(heap, base uint64) uint64 {
	if heap < base {
		return 0
	}
	return heap - base
}
