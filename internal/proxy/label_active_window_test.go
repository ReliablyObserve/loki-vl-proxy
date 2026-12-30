package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// conformance: semantics/short-label-inventory-history, loki_api_v1_labels
func TestLabelsActiveStreamsOnShortWindows(t *testing.T) {
	var want struct {
		Status string
		Data   []string
	}
	raw, err := os.ReadFile("testdata/labels_explore_15m_loki.json")
	if err != nil || json.Unmarshal(raw, &want) != nil || len(want.Data) != 25 {
		t.Fatal("missing label capture", err)
	}
	end := time.Now().UTC().Truncate(time.Minute).Add(-time.Minute)
	for _, active := range []bool{false, true} {
		for _, preload := range []bool{false, true} {
			vl := &fakeVictoriaLogs{}
			common := map[string]string{}
			rare := map[string]string{}
			for _, name := range want.Data {
				switch name {
				case "job", "Ab__C", "__x", "_x", "a_", "a__b", "a_b":
					rare[name] = "yes"
				case "pipeline":
				default:
					common[name] = "yes"
				}
			}
			for i := range 15 {
				vl.add(fakeVLRow{ts: end.Add(-time.Duration(i+1)*time.Minute + time.Second).UnixNano(), stream: common})
			}
			vl.add(fakeVLRow{ts: end.Add(-21 * time.Minute).UnixNano(), stream: rare})
			vl.add(fakeVLRow{ts: end.Add(-20 * time.Minute).UnixNano(), stream: map[string]string{"pipeline": "yes"}})
			p := newMemoryInventoryProxy(t, vl, 10*time.Second)
			p.labelNamesActiveIndex = active
			if preload {
				_ = labelsAnswer(t, p, end.Add(-time.Hour), end)
			}
			for _, tc := range []struct{ age, width int }{{0, 15}, {45, 15}, {0, 60}, {16, 30}, {16, 60}, {5, 1}, {91, 15}, {1440, 15}} {
				b := end.Add(-time.Duration(tc.age) * time.Minute)
				a := b.Add(-time.Duration(tc.width) * time.Minute)
				body := labelsAnswer(t, p, a, b)
				var got struct {
					Status string
					Data   []string
				}
				if json.Unmarshal([]byte(body), &got) != nil || got.Status != want.Status {
					t.Fatalf("invalid response %s", body)
				}
				if tc.age == 1440 || !active && tc.age >= 45 {
					if body != `{"status":"success"}`+"\n" {
						t.Errorf("historical empty: %s", body)
					}
				} else if !slices.Equal(got.Data, want.Data) {
					t.Errorf("preload=%t age=%dm width=%dm got %d names, want 25", preload, tc.age, tc.width, len(got.Data))
				}
				if repeat := labelsAnswer(t, p, a, b); repeat != body {
					t.Errorf("different repeat %s", repeat)
				}
			}
		}
	}
}

// conformance: semantics/short-label-inventory-history, loki_api_v1_labels
func TestRecentLabelNamesAuth(t *testing.T) {
	end := time.Now().Add(-time.Minute)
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

// conformance: semantics/short-label-inventory-history, loki_api_v1_labels
func TestRecentLabelNamesOverlapAndScope(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Minute)
	first, last := now.Add(-26*time.Minute), now.Add(-5*time.Minute)
	vl := &fakeVictoriaLogs{}
	vl.add(fakeVLRow{ts: first.UnixNano(), stream: map[string]string{"Pod": "one"}})
	vl.add(fakeVLRow{ts: last.UnixNano(), stream: map[string]string{"pod": "two"}})
	vl.add(fakeVLRow{ts: now.Add(-4 * time.Hour).UnixNano(), stream: map[string]string{"old": "bad"}})
	p := newMemoryInventoryProxy(t, vl, 10*time.Second)
	check := func(start, end time.Time, visible bool) {
		t.Helper()
		body := labelsAnswer(t, p, start, end)
		var got struct{ Data []string }
		if err := json.Unmarshal([]byte(body), &got); err != nil {
			t.Fatal(err)
		}
		if visible {
			if !slices.Contains(got.Data, "pod") || !slices.Contains(got.Data, "Pod") || slices.Contains(got.Data, "old") {
				t.Fatalf("%v %v %s", start, end, body)
			}
		} else if strings.Contains(body, `"data"`) {
			t.Fatalf("expected empty window, got %s", body)
		}
	}
	check(first.Add(-time.Minute), first, false)
	check(first.Add(-time.Minute), first.Add(time.Millisecond), true)
	check(first.Add(time.Minute), last.Add(-time.Minute), true)
	check(last, last.Add(time.Minute), true)
	check(last.Add(time.Millisecond), last.Add(time.Minute), false)
	p.labelNamesActiveIndex = true
	check(first.Add(-time.Minute), first, true)
	check(last.Add(time.Millisecond), last.Add(time.Minute), true)
	p.labelNamesActiveIndex = false
	check(first.Add(-time.Minute), first, false)
	p.configMu.Lock()
	p.tenantLimits = map[string]map[string]any{"0": {limitMaxQueryLookback: "15m"}}
	p.configMu.Unlock()
	check(first.Add(time.Minute), last.Add(-time.Minute), false)
}

// conformance: semantics/short-label-inventory-history, loki_api_v1_labels
func TestRecentLabelNamesGenericFallbackKeepsRequestedBounds(t *testing.T) {
	end := time.Now().Truncate(time.Minute)
	vl := &fakeVictoriaLogs{}
	vl.add(fakeVLRow{ts: end.Add(-time.Minute).UnixNano(), stream: map[string]string{"newname": "yes"}})
	vl.add(fakeVLRow{ts: end.Add(-24 * time.Minute).UnixNano(), stream: map[string]string{"oldername": "yes"}})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/select/logsql/stream_field_names" {
			http.NotFound(w, r)
			return
		}
		vl.ServeHTTP(w, r)
	}))
	defer srv.Close()
	p, _ := newFlightProxy(t, srv.URL, func(c *Config) {
		c.LabelNamesActiveIndex = true
		c.MetadataMaxStaleness = 10 * time.Second
	})
	for _, tc := range []struct {
		age          time.Duration
		want, absent string
	}{{0, "newname", "oldername"}, {20 * time.Minute, "oldername", "newname"}, {0, "newname", "oldername"}} {
		b := end.Add(-tc.age)
		got := labelsAnswer(t, p, b.Add(-10*time.Minute), b)
		if !strings.Contains(got, tc.want) || strings.Contains(got, tc.absent) {
			t.Fatalf("age %v: got %s", tc.age, got)
		}
	}
}

// conformance: semantics/short-label-inventory-history, loki_api_v1_labels
func TestRecentLabelNamesGuard(t *testing.T) {
	now := time.Now().Truncate(time.Millisecond)
	p := newMemoryInventoryProxy(t, &fakeVictoriaLogs{}, 10*time.Second)
	p.labelBrowse = true
	for _, tc := range []struct {
		name, extra   string
		age, width    time.Duration
		bounded, live bool
	}{
		{"short", "", 0, 15 * time.Minute, true, true},
		{"warm preset", "", 0, time.Hour, false, true},
		{"shifted hour", "", metadataInventorySealLag, time.Hour, true, true},
		{"wide", "", 0, time.Hour + time.Millisecond, false, false},
		{"at horizon", "", 2 * time.Hour, time.Hour, true, true},
		{"outside", "", 2*time.Hour + time.Millisecond, time.Hour, false, false},
		{"future", "", -time.Millisecond, time.Minute, false, false},
		{"point", "", 0, 0, false, false},
		{"reversed", "", time.Minute, -time.Minute, false, false},
		{"selector", "&query=%7Bapp%3D%22api%22%7D", 0, time.Minute, false, false},
		{"search", "&search=app", 0, time.Minute, false, false},
		{"query extension", "&q=app", 0, time.Minute, false, false},
	} {
		end := now.Add(-tc.age)
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels?start="+strconv.FormatInt(end.Add(-tc.width).UnixNano(), 10)+"&end="+strconv.FormatInt(end.UnixNano(), 10)+tc.extra, nil)
		for _, active := range []bool{false, true} {
			p.labelNamesActiveIndex = active
			want := tc.bounded
			if active {
				want = tc.live
			}
			if got := p.activeLabelWindow(req, now); got != want {
				t.Errorf("%s active=%t: got %t, want %t", tc.name, active, got, want)
			}
		}
	}
}

// conformance: semantics/short-label-inventory-history, quality/metadata-bounded-staleness
func TestRecentLabelNamesShiftRequiresOverlapProof(t *testing.T) {
	end := time.Now().Truncate(time.Minute)
	vl := &fakeVictoriaLogs{}
	vl.add(fakeVLRow{ts: end.Add(-20 * time.Minute).UnixNano(), stream: map[string]string{"job": "yes"}})
	vl.add(fakeVLRow{ts: end.Add(-2 * time.Minute).UnixNano(), stream: map[string]string{"app": "yes"}})
	p := newMemoryInventoryProxy(t, vl, 10*time.Second)
	p.metadataInventoryPrefetch = false
	first := labelsAnswer(t, p, end.Add(-15*time.Minute), end)
	if !strings.Contains(first, "job") || !strings.Contains(first, "app") {
		t.Fatal(first)
	}
	vl.reset()
	shifted := labelsAnswer(t, p, end.Add(-16*time.Minute), end.Add(-time.Minute))
	if _, spans := vl.reset(); shifted != first || len(spans) != 0 {
		t.Fatalf("shift %s after %s, reads %v", shifted, first, spans)
	}
	empty := labelsAnswer(t, p, end.Add(-time.Hour), end.Add(-45*time.Minute))
	if _, spans := vl.reset(); strings.Contains(empty, "data") || len(spans) == 0 {
		t.Fatalf("outside proof %s reads %v", empty, spans)
	}
	vl.add(fakeVLRow{ts: end.Add(-4 * time.Minute).UnixNano(), stream: map[string]string{"late": "yes"}})
	p.cache.PurgeAll()
	refreshed := labelsAnswer(t, p, end.Add(-17*time.Minute), end.Add(-2*time.Minute))
	if !strings.Contains(refreshed, "late") {
		t.Fatalf("after invalidation %s", refreshed)
	}
}

// conformance: semantics/short-label-inventory-history, loki_api_v1_labels
func TestRecentLabelNamesCacheTelemetry(t *testing.T) {
	end := time.Now().Add(-5 * time.Minute)
	for _, active := range []bool{false, true} {
		for _, empty := range []bool{true, false} {
			vl := &fakeVictoriaLogs{}
			if !empty {
				vl.add(fakeVLRow{ts: end.Add(-30 * time.Second).UnixNano(), stream: map[string]string{"app": "yes"}})
			}
			srv := httptest.NewServer(vl)
			t.Cleanup(srv.Close)
			_, h := newFlightProxy(t, srv.URL, func(c *Config) {
				c.DebugVLCallsHeader = true
				c.LabelNamesActiveIndex = active
				c.MetadataMaxStaleness = 10 * time.Second
			})
			path := "/loki/api/v1/labels?start=" + strconv.FormatInt(end.Add(-time.Minute).UnixNano(), 10) + "&end=" + strconv.FormatInt(end.UnixNano(), 10)
			for _, want := range []string{"miss", "hit"} {
				w := httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
				calls, err := strconv.Atoi(w.Header().Get(vlBackendCallsHeader))
				got := w.Header().Get(vlCacheResultHeader)
				if w.Code != http.StatusOK || err != nil || got != want || (calls == 0) != (want == "hit") {
					t.Errorf("active=%v empty=%v want %s, got HTTP %d cache=%q calls=%d err=%v", active, empty, want, w.Code, got, calls, err)
				}
			}
		}
	}
}

// conformance: semantics/short-label-inventory-history, quality/metadata-bounded-staleness
func TestRecentLabelNamesBracketedWindows(t *testing.T) {
	end := time.Now().UTC().Truncate(time.Minute).Add(-25 * time.Minute)
	start := end.Add(-15 * time.Minute)
	for _, middle := range []bool{false, true} {
		vl := &fakeVictoriaLogs{}
		vl.add(fakeVLRow{ts: start.Add(-time.Nanosecond).UnixNano(), stream: map[string]string{"Pod": "one"}})
		vl.add(fakeVLRow{ts: end.UnixNano(), stream: map[string]string{"pod": "two"}})
		if middle {
			vl.add(fakeVLRow{ts: start.Add(time.Minute).UnixNano(), stream: map[string]string{"app": "three"}})
		}
		p := newMemoryInventoryProxy(t, vl, 10*time.Second)
		p.metadataInventoryPrefetch = false
		initial := labelsAnswer(t, p, start, end)
		if !strings.Contains(initial, `"pod"`) || !strings.Contains(initial, `"Pod"`) || strings.Contains(initial, `"app"`) != middle {
			t.Fatal(initial)
		}
		vl.reset()
		for _, window := range [][2]time.Time{
			{start.Add(time.Minute), end.Add(time.Minute)},
			{start.Add(5 * time.Minute), end.Add(-5 * time.Minute)},
			{end, end.Add(time.Minute)},
			{start.Add(-time.Minute), start},
		} {
			if got := labelsAnswer(t, p, window[0], window[1]); got != initial {
				t.Fatalf("%v: %s vs %s", window, got, initial)
			}
		}
		if calls, spans := vl.reset(); len(spans) > 0 || calls["/select/logsql/query"] > 0 {
			t.Fatalf("bracketed requests read VL: %v %v", calls, spans)
		}
		for _, window := range [][2]time.Time{
			{start.Add(-time.Minute), start.Add(-time.Millisecond)},
			{end.Add(time.Millisecond), end.Add(time.Minute)},
		} {
			if got := labelsAnswer(t, p, window[0], window[1]); got != "{\"status\":\"success\"}\n" {
				t.Fatalf("outside %v: %s", window, got)
			}
			if _, spans := vl.reset(); len(spans) == 0 {
				t.Fatalf("outside %v reused proof", window)
			}
		}
	}
}

// conformance: semantics/short-label-inventory-history, quality/metadata-bounded-staleness
func TestRecentLabelNamesConcurrentWindows(t *testing.T) {
	for _, tc := range []struct {
		name      string
		later     bool
		early     bool
		wantCalls int
	}{
		{"bracketed", true, false, 3},
		{"unproven", false, false, 6},
		{"one-sided", false, true, 3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := time.Now().UTC().Truncate(time.Minute).Add(-5 * time.Minute)
			start := end.Add(-15 * time.Minute)
			vl := &fakeVictoriaLogs{}
			vl.add(fakeVLRow{ts: start.Add(-time.Minute).UnixNano(), stream: map[string]string{"app": "yes"}})
			vl.add(fakeVLRow{ts: start.UnixNano(), stream: map[string]string{"pod": "yes"}})
			if tc.later {
				vl.add(fakeVLRow{ts: end.Add(time.Minute).UnixNano(), stream: map[string]string{"job": "yes"}})
			}
			entered := make(chan struct{}, 3)
			release := make(chan struct{})
			open := sync.OnceFunc(func() { close(release) })
			p := newInventoryTestProxy(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/select/logsql/stream_field_names" {
					select {
					case entered <- struct{}{}:
					default:
					}
					<-release
				}
				vl.ServeHTTP(w, r)
			}), 4)
			defer open()
			p.metadataInventoryPrefetch = false
			p.metadataMaxStaleness = 10 * time.Second
			p.metadataEdgeRefreshBudget = 5 * time.Second
			read := func(ctx context.Context, shift time.Duration) *httptest.ResponseRecorder {
				a, b := start.Add(shift).UnixNano(), end.Add(shift).UnixNano()
				req := httptest.NewRequestWithContext(ctx, http.MethodGet, "/loki/api/v1/labels?start="+strconv.FormatInt(a, 10)+"&end="+strconv.FormatInt(b, 10), nil)
				req.Header.Set("X-Scope-OrgID", "0")
				w := httptest.NewRecorder()
				p.handleLabels(w, req)
				return w
			}
			first, second := make(chan *httptest.ResponseRecorder, 1), make(chan *httptest.ResponseRecorder, 1)
			go func() { first <- read(t.Context(), 0) }()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("leader did not start")
			}
			follow := &mixedStatsNotifyingContext{Context: t.Context(), entered: make(chan struct{})}
			shift := time.Minute
			if tc.early {
				shift = -shift
			}
			go func() { second <- read(follow, shift) }()
			select {
			case <-follow.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("second request did not wait")
			}
			open()
			a, b := <-first, <-second
			if a.Code != http.StatusOK || b.Code != http.StatusOK || !strings.Contains(a.Body.String(), `"pod"`) {
				t.Fatalf("first %d %s, second %d %s", a.Code, a.Body, b.Code, b.Body)
			}
			want := a.Body.String()
			if tc.wantCalls == 6 {
				want = "{\"status\":\"success\"}\n"
			}
			if b.Body.String() != want {
				t.Fatalf("shifted %q, want %q", b.Body.String(), want)
			}
			if calls, _ := vl.reset(); calls["/select/logsql/stream_field_names"] != tc.wantCalls {
				t.Fatalf("VL calls %v, want %d", calls, tc.wantCalls)
			}
			if len(p.metadataEdges.labelReads) != 0 {
				t.Fatal("retained a completed read")
			}
		})
	}
}

// conformance: semantics/short-label-inventory-history, quality/metadata-bounded-staleness
func TestRecentLabelObservationLimits(t *testing.T) {
	p := newMemoryInventoryProxy(t, &fakeVictoriaLogs{}, 10*time.Second)
	end := time.Now().Truncate(time.Second)
	bound := func(minutes int) string {
		return strconv.FormatInt(end.Add(time.Duration(minutes)*time.Minute).UnixNano(), 10)
	}
	finish, _ := p.observeLabelWindow(t.Context(), "a", bound(-15), bound(0))
	if finish == nil {
		t.Fatal("missing initial read")
	}
	defer finish()
	other, _ := p.observeLabelWindow(t.Context(), "b", bound(-14), bound(1))
	if other == nil {
		t.Fatal("different scope waited")
	}
	other()
	for _, window := range [][2]int{{-15, 0}, {-30, -15}, {0, 10}, {-59, 1}} {
		ctx := &mixedStatsNotifyingContext{Context: t.Context(), entered: make(chan struct{})}
		release, body := p.observeLabelWindow(ctx, "a", bound(window[0]), bound(window[1]))
		if release != nil || body != nil {
			t.Fatal("unexpected observation", window)
		}
		select {
		case <-ctx.entered:
			t.Fatal("unexpected wait", window)
		default:
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if done, body := p.observeLabelWindow(ctx, "a", bound(-14), bound(1)); done != nil || body != nil {
		t.Fatal("cancelled wait reused data")
	}
	for _, budget := range []time.Duration{0, time.Millisecond} {
		p.metadataEdgeRefreshBudget = budget
		if done, body := p.observeLabelWindow(t.Context(), "a", bound(-14), bound(1)); done != nil || body != nil {
			t.Fatal("budget exhaustion reused data")
		}
	}
}

// conformance: semantics/short-label-inventory-history, quality/metadata-bounded-staleness
func TestRecentLabelObservationWithoutProof(t *testing.T) {
	for _, tc := range []string{"failure", "expired", "empty"} {
		t.Run(tc, func(t *testing.T) {
			p := newMemoryInventoryProxy(t, &fakeVictoriaLogs{}, 10*time.Second)
			p.metadataEdgeRefreshBudget = 5 * time.Second
			end := time.Now().Truncate(time.Second)
			start := end.Add(-15 * time.Minute)
			a, b := strconv.FormatInt(start.UnixNano(), 10), strconv.FormatInt(end.UnixNano(), 10)
			finish, _ := p.observeLabelWindow(t.Context(), "scope", a, b)
			if finish == nil {
				t.Fatal("missing initial read")
			}
			release := sync.OnceFunc(finish)
			defer release()
			ctx := &mixedStatsNotifyingContext{Context: t.Context(), entered: make(chan struct{})}
			result := make(chan []byte, 1)
			go func() {
				_, body := p.observeLabelWindow(ctx, "scope", a, strconv.FormatInt(end.Add(-time.Minute).UnixNano(), 10))
				result <- body
			}()
			select {
			case <-ctx.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("no waiter")
			}
			span := &activeLabelListing{at: time.Now(), left: start.UnixNano(), right: end.UnixNano()}
			switch tc {
			case "expired":
				span.at = span.at.Add(-time.Hour)
				p.storeRecentLabelProof("scope", span, lokiLabelsResponse([]string{"pod"}), time.Minute)
			case "empty":
				p.storeRecentLabelProof("scope", span, lokiLabelsResponse(nil), time.Minute)
			}
			release()
			if body := <-result; body != nil {
				t.Fatalf("reused %q", body)
			}
		})
	}
}
