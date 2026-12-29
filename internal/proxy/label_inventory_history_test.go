package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// The response is the first 15m Explore unpack sum count capture on
// Loki 3.7.10, 2026-12-29 14:37 to 14:52 UTC. Reproduce the two sparse
// streams outside the browser window on the same UTC day. An earlier
// listing of the hour must not decide which of their labels Explore sees.
//
// conformance: semantics/short-label-inventory-history, semantics/label-inventory-exact-and-incremental, loki_api_v1_labels
func TestLabelsInventoryShortWindowHistory(t *testing.T) {
	oracle, err := os.ReadFile("testdata/labels_explore_15m_loki.json")
	if err != nil {
		t.Fatal(err)
	}
	type response struct {
		Status string
		Data   []string
	}
	var recorded response
	if err := json.Unmarshal(oracle, &recorded); err != nil || len(recorded.Data) != 25 {
		t.Fatalf("invalid capture %s: %v", oracle, err)
	}
	want := recorded.Data
	hour := shortListingHour()
	for _, minute := range []int{16, 52} {
		t.Run(strconv.Itoa(minute), func(t *testing.T) {
			end := hour.Add(time.Duration(minute) * time.Minute)
			start := end.Add(-15 * time.Minute)
			vl := &fakeVictoriaLogs{}
			common := map[string]string{}
			for _, name := range []string{"app", "case", "cluster", "component", "container", "db", "db_name", "detected_level", "env", "gpu", "instrumentation", "level", "namespace", "pod", "role", "service_name", "version"} {
				common[name] = "yes"
			}
			for i := range 15 {
				vl.add(fakeVLRow{ts: start.Add(time.Duration(i)*time.Minute + time.Second).UnixNano(), stream: common})
			}
			vl.add(fakeVLRow{ts: end.Add(-21 * time.Minute).UnixNano(), stream: map[string]string{"job": "x", "Ab__C": "y", "a__b": "x", "a_": "x", "a_b": "x", "__x": "x", "_x": "x"}})
			vl.add(fakeVLRow{ts: end.Add(-20 * time.Minute).UnixNano(), stream: map[string]string{"pipeline": "x"}})
			vl.add(fakeVLRow{ts: end.Add(-time.Hour - time.Second).UnixNano(), stream: map[string]string{"outside": "x"}})
			p := newMemoryInventoryProxy(t, vl, 10*time.Second)
			check := func(stage string, delta time.Duration) {
				t.Helper()
				got, n := namesOnlyListingCalls(t, p, start.Add(delta), end.Add(delta+time.Millisecond))
				_, spans := vl.reset()
				var total time.Duration
				for _, s := range spans {
					total += s
				}
				t.Logf("%s names=%d upstream=%d range=%s", stage, len(got), n, total)
				if stage == "cold" && n > 17 {
					t.Errorf("cold request used %d calls, want at most 17", n)
				}
				if total > time.Hour+time.Millisecond || stage != "cold" && total > time.Minute+time.Millisecond {
					t.Errorf("%s read %v over %s", stage, spans, total)
				}
				if !slices.Equal(got, want) {
					t.Errorf("%s got %v, want %v", stage, got, want)
				}
			}
			check("cold", 0)
			check("repeat", 0)
			_ = namesOnlyListing(t, p, end.Truncate(time.Hour), end.Truncate(time.Hour).Add(time.Hour))
			settleBackground(t, p)
			vl.reset()
			check("holding hour", 0)
			check("shifted", time.Minute)
			params := url.Values{"query": {"*"}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
			exact, err := p.fetchVLListing(context.Background(), "/select/logsql/stream_field_names", params)
			if err != nil || len(exact) != 17 {
				t.Fatalf("exact listing %v, %v", exact, err)
			}
			params.Set("query", "{job=\"x\"}")
			scoped, err := p.fetchVLListing(withNamesOnlyListing(context.Background()), "/select/logsql/stream_field_names", params)
			if err != nil || len(scoped) != 0 {
				t.Fatalf("filtered listing %v, %v", scoped, err)
			}
			first := labelsAnswer(t, p, start, end)
			var got response
			if err := json.Unmarshal([]byte(first), &got); err != nil || got.Status != recorded.Status || !slices.Equal(got.Data, want) {
				t.Fatalf("HTTP response %s, expected %s, error %v", first, oracle, err)
			}
			vl.reset()
			if repeat := labelsAnswer(t, p, start, end); repeat != first {
				t.Fatalf("HTTP repeat %s, want %s", repeat, first)
			}
			if calls, _ := vl.reset(); len(calls) != 0 {
				t.Fatalf("HTTP repeat read %v", calls)
			}
			p.configMu.Lock()
			p.tenantLimits = map[string]map[string]any{
				"short":  {limitMaxQueryLength: "15m"},
				"recent": {limitMaxQueryLookback: "15m"},
			}
			p.configMu.Unlock()
			params.Set("query", "*")
			for _, org := range []string{"short", "recent"} {
				ctx := context.WithValue(withNamesOnlyListing(context.Background()), orgIDKey, org)
				items, err := p.fetchVLListing(ctx, "/select/logsql/stream_field_names", params)
				if err != nil || len(items) != 17 {
					t.Fatalf("tenant %s: %v, %v", org, items, err)
				}
				if strings.Contains(p.canonicalReadCacheKey("labels", org, httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels?"+params.Encode(), nil)), shortLabelKeyVersion) {
					t.Fatalf("tenant %s shares the extended discovery scope", org)
				}
			}
			vl.add(fakeVLRow{ts: end.Add(-25 * time.Minute).UnixNano(), stream: map[string]string{"late": "yes"}})
			defer cache.AdvanceClockForTesting(2 * time.Hour)()
			if got := namesOnlyListing(t, p, start, end.Add(time.Millisecond)); !slices.Contains(got, "late") {
				t.Fatalf("missing backfill %v", got)
			}
		})
	}
}

// A holding hour with a sparse stream is not evidence that the requested
// part of that UTC day has data.
//
// conformance: semantics/label-inventory-exact-and-incremental, loki_api_v1_labels
func TestLabelsInventoryShortWindowMidnight(t *testing.T) {
	midnight := time.Now().UTC().Truncate(24 * time.Hour)
	start, end := midnight.Add(-8*time.Minute), midnight.Add(7*time.Minute)
	for _, tc := range []struct {
		name             string
		yesterday, today bool
		want             []string
	}{
		{"empty", false, false, nil},
		{"new day only", false, true, []string{"today"}},
		{"previous day only", true, false, []string{"before", "yesterday"}},
		{"both", true, true, []string{"before", "today", "yesterday"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vl := &fakeVictoriaLogs{}
			add := func(at time.Time, label string) {
				vl.add(fakeVLRow{ts: at.UnixNano(), stream: map[string]string{label: "x"}})
			}
			add(midnight.Add(-25*time.Minute), "before")
			if tc.yesterday {
				add(midnight.Add(-time.Minute), "yesterday")
			}
			if tc.today {
				add(end, "today")
			}
			p := newMemoryInventoryProxy(t, vl, 10*time.Second)
			_ = namesOnlyListing(t, p, midnight.Add(-time.Hour), midnight)
			settleBackground(t, p)
			vl.reset()
			a, b := start.UnixNano(), end.Add(time.Millisecond).UnixNano()
			for range 2 {
				items, err := p.shortLabelNames(withNamesOnlyListing(context.Background()), "/select/logsql/stream_field_names", url.Values{"query": {"*"}}, end.Add(30*time.Minute), a, b)
				got := listingValues(items)
				slices.Sort(got)
				if err != nil || !slices.Equal(got, tc.want) {
					t.Fatalf("names %v, error %v, want %v", got, err, tc.want)
				}
				_, spans := vl.reset()
				for _, s := range spans {
					if !tc.yesterday && s > 8*time.Minute {
						t.Fatalf("read outside inactive day: %v", spans)
					}
				}
			}
		})
	}
}

// conformance: semantics/label-inventory-exact-and-incremental, loki_api_v1_labels
func TestLabelsInventoryShortWindowKeys(t *testing.T) {
	p := newMemoryInventoryProxy(t, &fakeVictoriaLogs{}, 10*time.Second)
	request := func(offset time.Duration) *http.Request {
		start := time.Now().Truncate(time.Hour).Add(-time.Hour + time.Minute + offset)
		return httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels?start="+strconv.FormatInt(start.UnixNano(), 10)+"&end="+strconv.FormatInt(start.Add(15*time.Minute).UnixNano(), 10), nil)
	}
	r, moved := request(0), request(time.Second)
	k := p.canonicalReadCacheKey("labels", "org", r)
	if !strings.Contains(k, shortLabelKeyVersion) || k == p.canonicalReadCacheKey("labels", "org", moved) || k == p.canonicalReadCacheKey("labels", "other", r) {
		t.Fatalf("bad short label key %q", k)
	}
	if v := p.canonicalReadCacheKey("label_values", "org", r, "pod"); strings.Contains(v, shortLabelKeyVersion) {
		t.Fatalf("changed values key %q", v)
	}
}

// conformance: semantics/label-inventory-exact-and-incremental, loki_api_v1_labels
func TestLabelsInventoryShortWindowExpiry(t *testing.T) {
	ddWarmGlobals()
	synctest.Test(t, func(t *testing.T) {
		time.Sleep(time.Until(ddEpoch.Add(12 * time.Hour)))
		c := cache.New(time.Hour, 1000)
		defer c.Close()
		p, err := New(Config{BackendURL: "http://victorialogs.invalid", Cache: c, LogLevel: "error", MetadataInventoryParallelism: 4})
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = p.Shutdown(context.Background()) }()
		end := time.Now().Add(-labelIngesterWindow + time.Second)
		start := end.Add(-15 * time.Minute)
		vl := &fakeVictoriaLogs{}
		vl.add(fakeVLRow{ts: end.Add(-time.Minute).UnixNano(), stream: map[string]string{"app": "x"}})
		vl.add(fakeVLRow{ts: end.Add(-20 * time.Minute).UnixNano(), stream: map[string]string{"earlier": "x"}})
		p.client.Transport = &ddLatencyTransport{vl: vl}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels?start="+strconv.FormatInt(start.UnixNano(), 10)+"&end="+strconv.FormatInt(end.UnixNano(), 10), nil)
		key := p.canonicalReadCacheKey("labels", "0", req)
		compat := p.responseKey("labels", req, req.URL.RawQuery)
		if got := labelsAnswer(t, p, start, end); !strings.Contains(got, "earlier") {
			t.Fatalf("recent window %s", got)
		}
		time.Sleep(2 * time.Second)
		if key == p.canonicalReadCacheKey("labels", "0", req) || compat == p.responseKey("labels", req, req.URL.RawQuery) {
			t.Fatal("cache scope survived the ingester horizon")
		}
		if got := labelsAnswer(t, p, start, end); strings.Contains(got, "earlier") || !strings.Contains(got, "app") {
			t.Fatalf("older window %s", got)
		}
	})
}

// Keep the preceding hour in the same UTC day and the window sealed.
func shortListingHour() time.Time {
	hour := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	if hour.Hour() == 0 {
		return hour.Add(time.Hour)
	}
	return hour
}

// conformance: semantics/label-inventory-exact-and-incremental, loki_api_v1_labels
func TestLabelsInventoryShortWindowSparseStart(t *testing.T) {
	end := shortListingHour().Add(52 * time.Minute)
	start := end.Add(-15 * time.Minute)
	boundary := start.Add(3 * time.Minute)
	for _, at := range []time.Time{start.Add(-time.Millisecond), start, boundary.Add(-time.Millisecond), boundary, end, end.Add(time.Millisecond)} {
		t.Run(at.Format("150405.000"), func(t *testing.T) {
			vl := &fakeVictoriaLogs{}
			vl.add(fakeVLRow{ts: start.Add(-5 * time.Minute).UnixNano(), stream: map[string]string{"earlier": "x"}})
			vl.add(fakeVLRow{ts: at.UnixNano(), stream: map[string]string{"app": "y"}})
			p := newMemoryInventoryProxy(t, vl, 10*time.Second)
			want := []string{"app", "earlier"}
			if at.Before(start) || at.After(end) {
				want = nil
			}
			for range 2 {
				got := namesOnlyListing(t, p, start, end.Add(time.Millisecond))
				if !slices.Equal(got, want) {
					t.Fatalf("got %v, want %v", got, want)
				}
				_, spans := vl.reset()
				var total time.Duration
				for _, span := range spans {
					total += span
				}
				if want == nil && total > 15*time.Minute+time.Millisecond {
					t.Fatalf("an empty request read %v", spans)
				}
			}
		})
	}
}

// conformance: semantics/label-inventory-exact-and-incremental, loki_api_v1_labels
func TestLabelsInventoryShortWindowAuth(t *testing.T) {
	end := shortListingHour().Add(52 * time.Minute)
	start := end.Add(-15 * time.Minute)
	data := map[string]*fakeVictoriaLogs{}
	for _, token := range []string{"east", "west"} {
		vl := &fakeVictoriaLogs{}
		vl.add(fakeVLRow{ts: start.Add(time.Minute).UnixNano(), stream: map[string]string{"app": "yes"}})
		vl.add(fakeVLRow{ts: start.Add(-5 * time.Minute).UnixNano(), stream: map[string]string{token: "yes"}})
		data[token] = vl
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/health" {
			w.WriteHeader(http.StatusOK)
			return
		}
		vl := data[r.Header.Get("X-Auth-Token")]
		if vl == nil {
			http.Error(w, "missing scope", http.StatusUnauthorized)
			return
		}
		vl.ServeHTTP(w, r)
	}))
	defer srv.Close()
	_, h := newFlightProxy(t, srv.URL, func(c *Config) {
		c.ForwardHeaders = []string{"X-Auth-Token"}
		c.MetadataMaxStaleness = 10 * time.Second
	})
	for _, token := range []string{"east", "west", "east"} {
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels?start="+strconv.FormatInt(start.UnixNano(), 10)+"&end="+strconv.FormatInt(end.UnixNano(), 10), nil)
		req.Header.Set("X-Scope-OrgID", "team-a")
		req.Header.Set("X-Auth-Token", token)
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		var got struct{ Data []string }
		want := []string{"app", token, "service_name"}
		slices.Sort(want)
		if w.Code != http.StatusOK || json.Unmarshal(w.Body.Bytes(), &got) != nil || !slices.Equal(got.Data, want) {
			t.Fatalf("scope %s: %d %s", token, w.Code, w.Body.String())
		}
	}
}

// A 15-minute window moves one minute at a time across bucket and hour
// boundaries. Count inventory work below the HTTP response cache.
//
// conformance: semantics/label-inventory-exact-and-incremental, loki_api_v1_labels
func TestLabelsInventoryShortWindowWalk(t *testing.T) {
	end := shortListingHour().Add(52 * time.Minute)
	if end.Hour() == 23 || time.Since(end) < 12*time.Minute {
		end = end.Add(-10 * time.Minute)
	}
	vl := &fakeVictoriaLogs{}
	for i := -60; i <= 10; i++ {
		vl.add(fakeVLRow{ts: end.Add(time.Duration(i) * time.Minute).UnixNano(), stream: map[string]string{"app": "yes"}})
	}
	vl.add(fakeVLRow{ts: end.Add(-20 * time.Minute).UnixNano(), stream: map[string]string{"pipeline": "yes"}})
	p := newMemoryInventoryProxy(t, vl, 10*time.Second)
	var reads time.Duration
	var calls int
	for n := range 11 {
		until := end.Add(time.Duration(n) * time.Minute)
		names, count := namesOnlyListingCalls(t, p, until.Add(-15*time.Minute), until.Add(time.Millisecond))
		if !slices.Equal(names, []string{"app", "pipeline"}) {
			t.Fatalf("step %d: %v", n, names)
		}
		_, spans := vl.reset()
		if n > 0 {
			calls += count
			for _, s := range spans {
				reads += s
			}
		}
	}
	t.Logf("ten moves: %d calls, %v read", calls, reads)
	if calls > 28 || reads > 26*time.Minute+10*time.Millisecond {
		t.Fatalf("ten moves: %d calls, %v read", calls, reads)
	}
}

// conformance: semantics/short-label-inventory-history, limits/label-values-response-cap
func TestLabelsInventoryShortWindowMergedCap(t *testing.T) {
	end := shortListingHour().Add(52 * time.Minute)
	start := end.Add(-15 * time.Minute)
	vl := &fakeVictoriaLogs{}
	for i, age := range []time.Duration{25 * time.Minute, 5 * time.Minute} {
		name := strings.Repeat("x", 120) + strconv.Itoa(i)
		vl.add(fakeVLRow{ts: end.Add(-age).UnixNano(), stream: map[string]string{name: "v"}})
	}
	p := newMemoryInventoryProxy(t, vl, 10*time.Second)
	read := func(limit int) ([]vlValueHits, error) {
		ctx := withLabelValuesResponseCap(withNamesOnlyListing(context.Background()), limit)
		return p.fetchVLListing(ctx, "/select/logsql/stream_field_names", url.Values{
			"query": {"*"}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.Add(time.Millisecond).UnixNano(), 10)},
		})
	}
	items, err := read(0)
	if err != nil || len(items) != 2 {
		t.Fatalf("uncapped: %v, %v", items, err)
	}
	size := int(vlListingEncodedSize(items))
	if got, err := read(size); err != nil || len(got) != 2 {
		t.Fatalf("at cap %d: %v, %v", size, got, err)
	}
	if got, err := read(size - 1); !isLabelValuesResponseTooLarge(err) || len(got) != 0 {
		t.Fatalf("cached union at cap %d: %d names, error %v", size-1, len(got), err)
	}
}
