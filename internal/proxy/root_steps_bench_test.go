package proxy

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// BenchmarkRootStepsRefresh advances a settled dashboard by one minute
// per request. Include background stores in the cost of each refresh.
func BenchmarkRootStepsRefresh(b *testing.B) {
	for _, tc := range []struct {
		name       string
		span, step time.Duration
	}{
		{"6h", 6 * time.Hour, 10 * time.Second}, {"24h", 24 * time.Hour, time.Minute},
	} {
		b.Run(tc.name, func(b *testing.B) {
			start := time.Unix(1_700_000_000, 0).UTC().Truncate(time.Hour)
			var rows []vlemu.Row
			for i := -30; i <= int(tc.span/(10*time.Second))+6*b.N; i++ {
				rows = append(rows, dynWindowRow(start.Add(time.Duration(i)*10*time.Second).UnixNano(), "a", "json", map[string]string{"route": []string{"a", "b"}[(i+30)%2]}, float64((i+30)%17)))
			}
			backend := httptest.NewServer((&vlemu.Emulator{T: b, Rows: rows, Field: "amount", Version: "v1.54.0"}).Handler())
			b.Cleanup(backend.Close)
			p := newExtentTestProxy(b, backend.URL, true, 256<<20)
			p.metadataFieldMode = MetadataFieldModeTranslated
			refresh := func(at time.Time) {
				code, body, _ := queryStepsGet(b, p, `min_over_time({app="dw"} | json | unwrap amount [5m])`, extentWindow{at, at.Add(tc.span), tc.step})
				if code != http.StatusOK || !bytes.Contains(body, []byte(`"values":[[`)) {
					b.Fatalf("%d %.100s", code, body)
				}
			}
			refresh(start)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				refresh(start.Add(time.Duration(i+1) * time.Minute))
			}
		})
	}
}
