package proxy

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
)

// BenchmarkBackendCallRetryOn is BenchmarkBackendCall with the shared retry on
// (the flag defaults): the happy path pays the wrapper's checks and one budget
// load, nothing else.
func BenchmarkBackendCallRetryOn(b *testing.B) {
	for _, method := range []string{"GET", "POST"} {
		b.Run(method, func(b *testing.B) {
			p := benchBackendProxy(b, retryConfig())
			params := url.Values{"query": {`{app="api"} | limit 7`}}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				var resp *http.Response
				var err error
				if method == "GET" {
					resp, err = p.vlGet(context.Background(), "/select/logsql/query", params)
				} else {
					resp, err = p.vlPost(context.Background(), "/select/logsql/query", params)
				}
				if err != nil {
					b.Fatal(err)
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}
		})
	}
}

// BenchmarkBackendMemoryRefusal measures the failed read without network
// latency or backoff. Each iteration starts with a full retry budget.
func BenchmarkBackendMemoryRefusal(b *testing.B) {
	p := benchBackendProxy(b, retryConfig())
	p.log = slog.New(slog.DiscardHandler)
	p.backendRetry.initial = 0
	var calls int
	p.client.Transport = benchRoundTrip(func(req *http.Request) (*http.Response, error) {
		calls++
		return statusAnswer(req, http.StatusBadGateway, "cannot calculate [stats_proxy by (_time:5000000000, service.name) count(*)], since it requires more than 128MB of memory"), nil
	})
	params := url.Values{"query": {`* | stats by (_time:5s, service.name) count(*)`}}
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		p.backendRetry.budget.milli.Store(p.backendRetry.budget.capMilli)
		resp, err := p.vlPost(context.Background(), "/select/logsql/stats_query_range", params)
		if err != nil {
			b.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}
	b.ReportMetric(float64(calls)/float64(b.N), "calls/op")
}

// BenchmarkBackendMemoryAnswer covers classification and the client writer
// after the backend body has been read, with logging disabled.
func BenchmarkBackendMemoryAnswer(b *testing.B) {
	p := benchBackendProxy(b, retryConfig())
	p.log = slog.New(slog.DiscardHandler)
	body := []byte("cannot calculate [stats_proxy by (_time:5000000000, service.name) count(*)], since it requires more than 128MB of memory")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		err := p.redactedBackendStatusError("backend", http.StatusBadGateway, body)
		p.fail(httptest.NewRecorder(), req, err)
	}
}
