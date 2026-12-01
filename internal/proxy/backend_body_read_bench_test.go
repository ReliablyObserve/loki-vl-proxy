package proxy

import (
	"context"
	"io"
	"net/url"
	"strings"
	"testing"
	"time"
)

// BenchmarkObservedBackendBodyRead reads a 64 KiB VictoriaLogs body through
// the observation wrapper in 4 KiB chunks and closes it.
func BenchmarkObservedBackendBodyRead(b *testing.B) {
	p, err := New(Config{BackendURL: "http://unused", LogLevel: "error"})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	payload := strings.Repeat("x", 64<<10)
	buf := make([]byte, 4<<10)
	params := url.Values{}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		body := p.observeBackendBody(ctx, io.NopCloser(strings.NewReader(payload)), "/select/logsql/stats_query_range", params, 200, time.Now())
		for {
			if _, err := body.Read(buf); err != nil {
				break
			}
		}
		_ = body.Close()
	}
}
