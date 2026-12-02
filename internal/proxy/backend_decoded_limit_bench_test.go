package proxy

import (
	"context"
	"io"
	"net/url"
	"strings"
	"testing"
	"time"
)

// BenchmarkDecodedBodyLimit is the cost of the decoded size limit every VictoriaLogs call reads
// (-backend-max-decoded-response-bytes and -backend-max-buffered-response-bytes).
func BenchmarkDecodedBodyLimit(b *testing.B) {
	p := newGuardTestProxy(b, Config{BackendURL: "http://127.0.0.1:1"})
	b.ReportAllocs()
	b.ResetTimer()
	var sink int64
	for i := 0; i < b.N; i++ {
		sink += p.decodedBodyLimit()
	}
	if sink == 0 {
		b.Fatal("no limit")
	}
}

// BenchmarkGuardBackendBody is the cost of wrapping one VictoriaLogs response body, which reads the decoded limit.
func BenchmarkGuardBackendBody(b *testing.B) {
	p := newGuardTestProxy(b, Config{BackendURL: "http://127.0.0.1:1"})
	ctx := context.Background()
	params := url.Values{"query": {"*"}}
	start := time.Now()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		body := p.guardBackendBody(ctx, io.NopCloser(strings.NewReader("x")), "/select/logsql/query", params, start)
		_ = body.Close()
	}
}
