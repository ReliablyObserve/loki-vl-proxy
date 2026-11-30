package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// readEndLog records, for every VictoriaLogs call, how far its end lies past
// the moment the call arrived.
type readEndLog struct {
	inner http.Handler
	mu    sync.Mutex
	ahead []time.Duration
}

func (l *readEndLog) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	if end, err := strconv.ParseInt(r.Form.Get("end"), 10, 64); err == nil {
		l.mu.Lock()
		l.ahead = append(l.ahead, time.Duration(end-time.Now().UnixNano()))
		l.mu.Unlock()
	}
	l.inner.ServeHTTP(w, r)
}

// The preset keep-warm (startup and keep-warm loop) keys each window by its
// bucketed bounds, whose end is rounded up: up to five minutes ahead for the
// 1h and 6h presets, an hour for 24h and six hours for 7d. It read
// VictoriaLogs up to that rounded end, so the 7-day preset asked for up to six
// hours after now and listed the names of rows stamped in that future (a
// shipper with a fast clock), which a user's request ending now does not list
// (Loki lists none either). It now reads up to the moment of the read, under
// the same key, with the bucket inventory on and off.
//
// conformance: quality/label-cache-warm, semantics/label-inventory-exact-and-incremental, loki_api_v1_labels
func TestLabelsCacheWarm_ReadsNoTimeAfterNow(t *testing.T) {
	for _, parallelism := range []int{4, -1} {
		t.Run("inventory parallelism "+strconv.Itoa(parallelism), func(t *testing.T) {
			now := time.Now()
			vl := &fakeVictoriaLogs{}
			seedStableLabels(vl, now)
			// A row stamped inside the 7-day preset's rounded-up end, when that end is
			// far enough ahead for the row to stay in the future during the test.
			_, end7d := bucketMetadataTime(now.Add(-7*24*time.Hour).UnixNano(), now.UnixNano())
			future := time.Duration(end7d-now.UnixNano()) > 20*time.Second
			if future {
				vl.add(fakeVLRow{ts: now.Add(10 * time.Second).UnixNano(), stream: map[string]string{"app": "api", "skewed_clock": "1"}})
			}
			log := &readEndLog{inner: vl}
			p := newInventoryTestProxy(t, log, parallelism)
			p.warmLabelWindows(context.Background(), 0, time.Minute, false, 0)
			settleBackground(t, p)
			log.mu.Lock()
			ahead := append([]time.Duration(nil), log.ahead...)
			log.mu.Unlock()
			if len(ahead) < 4 {
				t.Fatalf("the warm made %d VictoriaLogs calls, want one per preset at least", len(ahead))
			}
			for _, d := range ahead {
				// lokiLabelEndToVL moves the end to the next millisecond.
				if d > 2*time.Millisecond {
					t.Fatalf("a warm call read %s after now (all: %v)", d, ahead)
				}
			}
			if !future {
				t.Logf("the 7-day preset's end is %s ahead: the future row is not seeded", time.Duration(end7d-now.UnixNano()))
				return
			}
			for _, window := range labelWarmupWindows {
				_, body := warmLabelsRequest(t, p, "", "", now.Add(-window), now)
				if strings.Contains(body, "skewed_clock") {
					t.Fatalf("the %s preset lists a name only rows after now hold: %s", window, body)
				}
				if !strings.Contains(body, "pod") {
					t.Fatalf("the %s preset lists none of the seeded names: %s", window, body)
				}
			}
		})
	}
}

// -labels-cache-warm=false stops the startup warm-up and the keep-warm loop:
// no label-name scan reaches VictoriaLogs until a client asks for labels.
// With the default (true) the startup warm-up scans the preset windows.
//
// conformance: quality/label-cache-warm, tenant-label-isolation, tenant-numeric-routing
func TestLabelsCacheWarm_FlagControlsBackgroundScans(t *testing.T) {
	for _, tc := range []struct {
		name        string
		disable     bool
		label       string
		allowGlobal bool
		strict      bool
		wantScans   bool
	}{
		{"default warms", false, "", false, false, true},
		{"disabled stays idle", true, "", false, false, false},
		// A tenant-label scan without an org has no tenant to filter on, so it
		// only runs where allow-global admits it.
		{"tenant-label mode stays idle", false, "org_id", false, false, false},
		{"tenant-label mode with allow-global warms", false, "org_id", true, false, true},
		// Strict tenant routing refuses an absent org, so the warm-up has no
		// tenant to scan as unless allow-global admits it.
		{"strict routing stays idle", false, "", false, true, false},
		{"strict routing with allow-global warms", false, "", true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var scans atomic.Int64
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/health" {
					w.WriteHeader(http.StatusOK)
					return
				}
				scans.Add(1)
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
			}))
			defer backend.Close()
			p, err := New(Config{
				BackendURL:             backend.URL,
				Cache:                  cache.New(60*time.Second, 1000),
				LogLevel:               "error",
				DisableLabelsCacheWarm: tc.disable,
				TenantLabel:            tc.label,
				AllowGlobalTenant:      tc.allowGlobal,
				StrictTenantRouting:    tc.strict,
			})
			if err != nil {
				t.Fatal(err)
			}
			p.Init()
			defer func() { _ = p.Shutdown(context.Background()) }()

			deadline := time.Now().Add(3 * time.Second)
			for time.Now().Before(deadline) && scans.Load() == 0 {
				time.Sleep(20 * time.Millisecond)
			}
			if got := scans.Load() > 0; got != tc.wantScans {
				t.Fatalf("background label scans = %d, want scans=%v", scans.Load(), tc.wantScans)
			}
		})
	}
}
