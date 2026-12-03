package proxy

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

func benchStreamsBody(n int) []byte {
	var sb strings.Builder
	for i := 0; i < n; i++ {
		fmt.Fprintf(&sb, "{\"_stream\":\"{app=\\\"huge\\\",env=\\\"production\\\",pod=\\\"pod-%05d\\\"}\"}\n", i)
	}
	return []byte(sb.String())
}

func benchSeries(b *testing.B, n int) {
	p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(60*time.Second, 1000), LogLevel: "error"})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	body := benchStreamsBody(n)
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := p.buildSeriesAnswer(context.Background(), bytes.NewReader(body), 0); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkBuildSeriesAnswer80k(b *testing.B)  { benchSeries(b, 80000) }
func BenchmarkBuildSeriesAnswer200k(b *testing.B) { benchSeries(b, 200000) }
