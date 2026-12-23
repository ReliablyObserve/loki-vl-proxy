package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// conformance: quality/drilldown-tail-after-append
func TestDrilldownTailAfterAppend(t *testing.T) {
	end := time.Now().Truncate(time.Second)
	window := fmt.Sprintf("?query=%s&start=%d&end=%d", url.QueryEscape(`{app=~".+"}`), end.Add(-time.Hour).UnixNano(), end.UnixNano())
	for _, path := range []string{"index/stats", "detected_fields", "detected_field/user/values", "detected_labels"} {
		t.Run(path, func(t *testing.T) {
			initial := tenantLeakRows()
			rows := initial["1:0"]
			for i := range rows {
				rows[i].TS = end.Add(time.Duration(i-10) * time.Second).UnixNano()
			}
			before := (&vlemu.Tenants{Rows: initial}).Handler()
			after := (&vlemu.Tenants{Rows: map[string][]vlemu.Row{"1:0": append(rows, vlemu.Row{TS: end.Add(-time.Second).UnixNano(), Stream: rows[0].Stream, Msg: `{"new_field":"new"}`, Labels: map[string]string{"user": "later", "new_field": "new"}})}}).Handler()
			var published atomic.Bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if published.Load() {
					after.ServeHTTP(w, r)
					return
				}
				before.ServeHTTP(w, r)
			}))
			defer srv.Close()
			p := settledTTLProxy(t, srv.URL, nil, nil)
			target := "/loki/api/v1/" + path + window
			first := settledGet(t, p, target, "team-a")
			disabled := settledTTLProxy(t, srv.URL, nil, nil, func(c *Config) { c.RecentTailRefreshEnabled = false })
			control := settledGet(t, disabled, target, "team-a")
			published.Store(true)
			hit := settledGet(t, p, target, "team-a")
			if first.code != 200 || first.calls == 0 || hit.calls != 0 || hit.body != first.body {
				t.Fatalf("first %+v hit %+v", first, hit)
			}
			restore := cache.AdvanceClockForTesting(3 * time.Second)
			defer restore()
			if same := settledGet(t, disabled, target, "team-a"); same.code != 200 || same.calls != 0 || same.body != control.body {
				t.Fatalf("disabled refresh: %+v", same)
			}
			got := settledGet(t, p, target, "team-a")
			repeat := settledGet(t, p, target, "team-a")
			if repeat.calls != 0 || repeat.code != 200 || repeat.body != got.body {
				t.Fatalf("repeat %+v expected cached %+v", repeat, got)
			}
			fresh := settledGet(t, settledTTLProxy(t, srv.URL, nil, nil), target, "team-a")
			if got.code != 200 || fresh.code != 200 || got.calls == 0 || got.body != fresh.body || (path != "detected_labels" && fresh.body == first.body) {
				t.Fatalf("before %+v refreshed %+v fresh %+v", first, got, fresh)
			}
		})
	}
}
