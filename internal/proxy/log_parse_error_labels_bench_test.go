package proxy

import (
	"bytes"
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// BenchmarkJSONLineErrorLabelsRows converts 1000 rows of a `| json` log query, JSON objects only and half of them
// logfmt lines the parser rejects, in the default and the categorized encoding: the cost of reading each line
// for Loki's parse error labels.
//
// conformance: semantics/json-error-labels-on-log-rows
func BenchmarkJSONLineErrorLabelsRows(b *testing.B) {
	p, err := New(Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 10), LogLevel: "error"})
	if err != nil {
		b.Fatal(err)
	}
	defer p.cache.Close()
	for _, mix := range []struct {
		name   string
		logfmt bool
	}{{"json", false}, {"half-logfmt", true}} {
		var body bytes.Buffer
		for i := 0; i < 1000; i++ {
			msg := fmt.Sprintf(`{\"level\":\"info\",\"msg\":\"request %d done\",\"latency_ms\":%d,\"http\":{\"status\":200,\"path\":\"/api/v1/items\"}}`, i, i%97)
			fields := fmt.Sprintf(`,"level_extracted":"info","msg":"request %d done","latency_ms":"%d","http_status":"200","http_path":"/api/v1/items"`, i, i%97)
			if mix.logfmt && i%2 == 1 {
				msg, fields = fmt.Sprintf(`level=info msg=\"request %d done\" latency_ms=%d`, i, i%97), ""
			}
			fmt.Fprintf(&body, `{"_time":"2026-01-01T00:00:%02d.%03dZ","_msg":"%s","_stream":"{app=\"api\",level=\"info\"}","app":"api","level":"info"%s}`+"\n", i%60, i, msg, fields)
		}
		for _, categorized := range []bool{false, true} {
			b.Run(fmt.Sprintf("%s/categorized=%v", mix.name, categorized), func(b *testing.B) {
				b.ReportAllocs()
				for i := 0; i < b.N; i++ {
					if _, _, err := p.vlReaderToLokiStreams(context.Background(), bytes.NewReader(body.Bytes()), `{app="api"} | json`, "", categorized, categorized, false); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
