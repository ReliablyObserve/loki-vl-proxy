package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// BenchmarkPatternHistoryCachedWindows is a 24h Drilldown patterns request's history read when every window is
// cached: 10 settled windows of 2h, each record about 4 MB of JSON (2,000 groups, 60 steps), as the window records
// of a busy service are. Decoding the records is most of its time.
func BenchmarkPatternHistoryCachedWindows(b *testing.B) {
	var calls atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	b.Cleanup(backend.Close)
	t := &testing.T{}
	p := newPatternCountsProxy(t, backend.URL, 0)
	p.queryRangeHistoryCacheTTL = time.Hour
	now := time.Now().UTC().Add(-48 * time.Hour).Truncate(2 * time.Hour)
	end := now.Add(-lokiPatternRetention)
	start := now.Add(-24 * time.Hour) // on a window boundary: no window is cut
	filter, _ := p.patternSelectorFilter(p.labelTranslator, `{app="api"}`)
	step, _ := patternCountsStep(start.UnixNano(), now.UnixNano(), "")
	scope := patternQueryScope{filter: filter, startNs: start.UnixNano(), endNs: end.UnixNano(), step: step}
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns", nil).WithContext(context.Background())
	windows := patternCountsWindows(scope.startNs, scope.endNs)
	size := 0
	for _, w := range windows {
		var in patternWindowInputs
		for g := 0; g < 2000; g++ {
			key := fmt.Sprintf("%016x", uint64(g)*0x9e3779b97f4a7c15)
			in.Keys = append(in.Keys, key)
			msg := fmt.Sprintf(`{"level":"info","method":"GET","path":"/api/v1/orders/%d","status":200,"duration_ms":%d,"msg":"handled request"}`, g, g%900)
			in.Groups = append(in.Groups, patternGroupInput{Key: key, Level: "info", Lo: msg, Hi: msg + " ", Count: 100 + g, FirstNs: w.startNs + int64(g)})
			for s := int64(0); s < 60; s++ {
				in.Timeline = append(in.Timeline, patternTimelineInput{Group: g, Bucket: w.startNs/int64(time.Second) + s*120, Count: 1 + g%7})
			}
		}
		encoded, err := json.Marshal(in)
		if err != nil {
			b.Fatal(err)
		}
		size += len(encoded)
		p.cache.SetWithTTL(p.patternHistoryWindowKey(r, scope.filter, scope.step, w), encoded, time.Hour)
	}
	b.ReportMetric(float64(size)/float64(len(windows))/1e6, "MB/window")
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := p.patternHistoryInputs(r, scope); err != nil {
			b.Fatal("history read failed")
		}
	}
	b.StopTimer()
	if n := calls.Load(); n != 0 {
		b.Fatalf("%d VictoriaLogs calls: the windows were not all cached (%d windows)", n, len(windows))
	}
}
