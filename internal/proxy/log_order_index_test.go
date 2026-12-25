package proxy

import (
	"context"
	stdjson "encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

const orderSelector = `{app="api"}`

func orderFixture(seq, msg string) string {
	return fmt.Sprintf(`{"_time":"2026-12-24T05:30:00.000000001Z","_stream":"{app=\"api\"}","_stream_id":"stream-1","_msg":%q,"offset":%q}`, msg, seq) + "\n"
}

// conformance: log-order-observation
func TestLogOrderObservation(t *testing.T) {
	a, b := orderFixture("100", "z"), orderFixture("101", "a")
	var payload atomic.Value
	payload.Store(a + b)
	var calls atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		_, _ = io.WriteString(w, payload.Load().(string))
	}))
	defer backend.Close()
	path := filepath.Join(t.TempDir(), "index")
	c, closeDisk := openTestIndexCacheClosable(t, path)
	cfg := Config{BackendURL: backend.URL, IndexStore: c, LogOrderIndexField: "offset"}
	p := newGuardTestProxy(t, cfg)
	control := newGuardTestProxy(t, Config{BackendURL: backend.URL})
	run := func(proxy *Proxy, tenant, auth string, limit int) string {
		v := url.Values{"query": {orderSelector}, "limit": {fmt.Sprint(limit)}}
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+v.Encode(), nil)
		ctx := context.WithValue(req.Context(), orgIDKey, tenant)
		req = req.WithContext(context.WithValue(ctx, authFingerprintKey, auth))
		w := httptest.NewRecorder()
		before := calls.Load()
		proxy.proxyLogQuery(w, req, orderSelector)
		if calls.Load() != before+1 || w.Code != 200 {
			t.Fatalf("calls=%d code=%d body=%.120s", calls.Load()-before, w.Code, w.Body.String())
		}
		return w.Body.String()
	}
	for _, raw := range []string{a + b, b + a, orderFixture("101", "z") + orderFixture("100", "a")} {
		payload.Store(raw)
		got := run(p, "one", "auth", 3)
		want := run(control, "one", "auth", 3)
		var x, y any
		if stdjson.Unmarshal([]byte(got), &x) != nil || stdjson.Unmarshal([]byte(want), &y) != nil || !reflect.DeepEqual(x, y) || !strings.Contains(got, `[["1798090200000000001","a"],["1798090200000000001","z"]]`) {
			t.Fatalf("shadow changed response: %.320s vs %.320s", got, want)
		}
	}
	idx := p.logOrder
	if idx.stored.Load() != 1 || idx.matched.Load() != 1 || idx.conflict.Load() != 1 {
		t.Fatalf("counts: %d %d %d", idx.stored.Load(), idx.matched.Load(), idx.conflict.Load())
	}
	payload.Store(a + b)
	run(p, "two", "auth", 3)
	run(p, "one", "other", 3)
	if idx.stored.Load() != 3 {
		t.Fatal("tenant or auth collision")
	}
	closeDisk()
	cfg.IndexStore = openTestIndexCache(t, path)
	p = newGuardTestProxy(t, cfg)
	run(p, "one", "auth", 3)
	if p.logOrder.matched.Load() != 1 {
		t.Fatal("restart did not match persisted order")
	}
	p.indexStore.dropTenantScopes("one")
	run(p, "one", "auth", 3)
	if p.logOrder.stored.Load() != 1 {
		t.Fatal("did not fence delete")
	}
	run(p, "one", "auth", 2)
	for _, raw := range []string{a + a, a + orderFixture("01", "a"), a + orderFixture("", "a"), a + strings.Replace(b, "stream-1", "stream-2", 1), a + strings.Replace(b, "000000001", "000000002", 1), a + orderFixture("18446744073709551616", "x")} {
		payload.Store(raw)
		run(p, "one", "auth", 3)
	}
	if p.logOrder.bypass.Load() != 7 || p.logOrder.matched.Load() != 1 || p.logOrder.stored.Load() != 1 {
		t.Fatal("accepted ambiguous or saturated group")
	}
	if p.orderObservation(orderSelector+" | json", 10) != nil || control.orderObservation(orderSelector, 10) != nil {
		t.Fatal("unexpected observation")
	}
	var metrics strings.Builder
	p.logOrder.writeMetrics(&metrics)
	if strings.Contains(metrics.String(), "stream-1") || strings.Count(metrics.String(), "result=") != 5 {
		t.Fatal(metrics.String())
	}
}

// conformance: log-order-observation
func TestLogOrderObservationBound(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://localhost:9428", IndexStore: openTestIndexCache(t, filepath.Join(t.TempDir(), "index")), LogOrderIndexField: "offset"})
	if !logOrderKeyFits(strings.Repeat("a", 128)) || logOrderKeyFits(strings.Repeat("a", 129)) {
		t.Fatal("field length bound")
	}
	var payload strings.Builder
	for i := 0; i < 65; i++ {
		payload.WriteString(orderFixture(fmt.Sprint(i), "duplicate"))
		if i < 63 {
			continue
		}
		o := p.orderObservation(orderSelector, 100)
		_, _, err := p.readStreamsWithOrder(o, context.Background(), strings.NewReader(payload.String()), orderSelector, "", false, false, false)
		if err != nil || o.invalid != (i == 64) || len(o.rows) != 64 {
			t.Fatalf("rows=%d invalid=%v err=%v", len(o.rows), o.invalid, err)
		}
	}
}

func BenchmarkLogOrderDecode(b *testing.B) {
	p := newGuardTestProxy(b, Config{BackendURL: "http://localhost:9428", LogOrderIndexField: "offset"})
	var body strings.Builder
	for i := 0; i < 12; i++ {
		body.WriteString(orderFixture(fmt.Sprint(i), "line"))
	}
	for _, on := range []bool{false, true} {
		b.Run(fmt.Sprintf("enabled=%t", on), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				var o *logOrderObservation
				if on {
					o = &logOrderObservation{index: p.logOrder, limit: 100, rowsAllowed: 64, keyBytes: 128}
				}
				_, _, err := p.readStreamsWithOrder(o, context.Background(), strings.NewReader(body.String()), orderSelector, "", false, false, false)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// conformance: log-order-observation
func TestLogOrderMetadataPeer(t *testing.T) {
	pair := indexPeerPair(t, "http://localhost:9428", true)
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
	r = r.WithContext(context.WithValue(r.Context(), orgIDKey, "team"))
	// Start on the owner so the other replica has to fetch the key. A
	// non-owner first fill would race its asynchronous write-through.
	probe := &logOrderObservation{stream: "stored", stamp: "1"}
	key := pair[0].indexStore.key(metadataOrderKind, "team", probe.metadataKey(pair[0], r))
	if !pair[0].peerCache.IsOwner(key) {
		pair[0], pair[1] = pair[1], pair[0]
	}
	if !pair[0].peerCache.IsOwner(key) || pair[1].peerCache.IsOwner(key) {
		t.Fatal("inconsistent peer ownership")
	}
	run := func(p *Proxy, second string, limit int) string {
		o := p.orderObservation(orderSelector, limit)
		o.count, o.stream, o.stamp = 3, "stored", "1"
		value := func(msg, key string) any {
			return buildStreamValue("1", msg, map[string]string{"other": key}, nil, true, true)
		}
		streams := []map[string]any{{"stream": map[string]string{"app": "api"}, "values": []any{value("a", "2"), value("b", second), value("c", "1")}}}
		o.applyMetadata(p, r, streams)
		var s string
		for _, v := range streams[0]["values"].([]any) {
			s += v.([]any)[1].(string)
		}
		return s
	}
	for i := range 2 {
		if run(pair[0], "10", 3) != "cba" || pair[0].logOrder.reused.Load() != 0 {
			t.Fatalf("partial permutation reused on attempt %d", i+1)
		}
	}
	if run(pair[0], "10", 10) != "cba" || run(pair[1], "10", 10) != "cba" || pair[1].logOrder.reused.Load() != 1 {
		t.Fatal("second replica did not validate the first replica's permutation")
	}
	if run(pair[1], "3", 10) != "cab" || run(pair[1], "2", 10) != "cab" || pair[1].logOrder.reused.Load() != 1 || pair[1].logOrder.unresolved.Load() != 1 {
		t.Fatal("stale permutation changed a replacement or tie")
	}
	keys := []string{"2", "10", "1"}
	for _, bad := range [][]byte{{1}, {2, 2, 0}, {2, 0, 1}, {255, 0, 2}} {
		if validMetadataOrder(keys, bad) {
			t.Fatalf("invalid order %v", bad)
		}
	}
}

// conformance: log-order-observation
func TestLogOrderExactDuplicateRows(t *testing.T) {
	a := orderFixture("1", "same")
	b := orderFixture("2", "same")
	c := orderFixture("1", "different")
	p := newGuardTestProxy(t, Config{BackendURL: "http://localhost:9428", LogOrderMetadata: true})
	for _, tc := range []struct {
		name, rows  string
		limit, want int
		categorized bool
	}{
		{"three batches", strings.Repeat(a, 12), 50, 1, true},
		{"mixed", a + b + a + c + b, 50, 3, true},
		{"different metadata", a + b, 50, 2, true},
		{"different messages", a + c, 50, 2, true},
		{"different stored streams", a + strings.Replace(a, "stream-1", "stream-2", 1), 50, 2, true},
		{"different timestamps", a + strings.Replace(a, "000000001", "000000002", 1), 50, 2, true},
		{"at limit", a + a, 2, 2, true},
		{"flat", a + a, 50, 2, false},
		{"over budget", strings.Repeat(a, 65), 66, 65, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := p.orderObservation(orderSelector, tc.limit)
			got, _, err := p.readStreamsWithOrder(o, context.Background(), strings.NewReader(tc.rows), orderSelector, "", tc.categorized, true, false)
			if err != nil {
				t.Fatal(err)
			}
			var n int
			for _, s := range got {
				n += len(s["values"].([]any))
			}
			if n != tc.want {
				t.Fatalf("got %d entries, want %d", n, tc.want)
			}
		})
	}
}

// conformance: log-order-observation
func TestLogOrderPageBoundary(t *testing.T) {
	a, b, c := orderFixture("2", "a"), orderFixture("10", "z"), orderFixture("1", "y")
	for _, tc := range []struct {
		name, first, extra string
		pages, calls       int
		want               string
	}{
		{"partial", a + a, a + b + c, 2, 2, "aa"},
		{"complete", a + a, a + a + b, 2, 2, "za"},
		{"replacement", a + a, b + c, 2, 2, "aa"},
		{"cut again", a + a, a + b + c + c, 2, 2, "aa"},
		{"first group only", a + a, a + b + strings.Replace(c, "000000001", "000000002", 1), 2, 2, "aa"},
		{"duplicate", a + a, a + a + a, 2, 2, "a"},
		{"indistinguishable", a + orderFixture("2", "z"), "", 2, 1, "az"},
		{"disabled", a + b, "", 0, 1, "az"},
		{"unavailable", a + a, "", 2, 2, "aa"},
		{"distinct page", a + b, "", 2, 1, "za"},
		{"already sorted", c + b, "", 2, 1, "yz"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				n := calls.Add(1)
				if n == 1 {
					if r.FormValue("limit") != "2" {
						t.Error("wrong initial limit")
					}
					_, _ = io.WriteString(w, tc.first)
					return
				}
				if r.FormValue("limit") != "4" {
					t.Error("refill exceeded budget")
				}
				if tc.extra == "" {
					http.Error(w, "unavailable", http.StatusBadRequest)
					return
				}
				_, _ = io.WriteString(w, tc.extra)
			}))
			defer srv.Close()
			p := newGuardTestProxy(t, Config{BackendURL: srv.URL, EmitStructuredMetadata: true, LogOrderMetadata: true, LabelFilterRefillMaxPages: tc.pages})
			w := httptest.NewRecorder()
			r := httptest.NewRequest("GET", "/loki/api/v1/query_range?limit=2&query="+url.QueryEscape(orderSelector), nil)
			r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
			p.proxyLogQuery(w, r, orderSelector)
			result := pageMessages(t, w)
			if p.logOrder.refills.Load() != uint64(tc.calls-1) || (p.logOrder.completed.Load() == 1) != (tc.name == "complete" || tc.name == "duplicate") {
				t.Error("unexpected refill metrics")
			}
			if result != tc.want || int(calls.Load()) != tc.calls || w.Code != 200 {
				t.Fatalf("calls=%d result=%q status=%d body=%.280s", calls.Load(), result, w.Code, w.Body.String())
			}
		})
	}
}

// conformance: log-order-observation
func TestLogOrderMixedCopiesAtPageBoundary(t *testing.T) {
	a, b := orderFixture("1", "a"), orderFixture("1", "b")
	distinct := orderFixture("2", "d")
	for _, direction := range []string{"forward", "backward"} {
		for _, tc := range []struct{ name, first, extra, want string }{
			{"complete", b + a + b, b + a + b + a, "ab"},
			{"exact fit", b + a + b, b + a + b + orderFixture("1", "c"), "abc"},
			{"replacement", b + a + b, a + a + a + a, "abb"},
			{"incomplete", b + a + b, b + a + b + a + b + a, "abb"},
			// Even a complete reread with every copy and unique metadata after
			// deduplication cannot prove which three entries passed the source limit.
			{"more distinct than fit", a + distinct + distinct, distinct + a + orderFixture("0", "c") + orderFixture("3", "e") + distinct, "add"},
		} {
			t.Run(direction+"/"+tc.name, func(t *testing.T) {
				var calls atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					switch calls.Add(1) {
					case 1:
						if r.FormValue("limit") != "3" {
							t.Error("wrong first limit")
						}
						_, _ = io.WriteString(w, tc.first)
					case 2:
						if r.FormValue("limit") != "6" {
							t.Error("wrong verification limit")
						}
						_, _ = io.WriteString(w, tc.extra)
					default:
						t.Error("unexpected request")
					}
				}))
				defer srv.Close()
				p := newGuardTestProxy(t, Config{BackendURL: srv.URL, EmitStructuredMetadata: true, LogOrderMetadata: true, LabelFilterRefillMaxPages: 2})
				w := httptest.NewRecorder()
				r := httptest.NewRequest("GET", "/loki/api/v1/query_range?limit=3&direction="+direction+"&query="+url.QueryEscape(orderSelector), nil)
				r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
				p.proxyLogQuery(w, r, orderSelector)
				result := pageMessages(t, w)
				if result != tc.want || calls.Load() != 2 || w.Code != 200 {
					t.Fatalf("calls=%d result=%q status=%d", calls.Load(), result, w.Code)
				}
			})
		}
	}
}

func pageMessages(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	var answer struct {
		Data struct{ Result []struct{ Values [][]any } }
	}
	if err := stdjson.Unmarshal(w.Body.Bytes(), &answer); err != nil {
		t.Fatal(err)
	}
	if len(answer.Data.Result) != 1 {
		t.Fatalf("expected one stream: %.280s", w.Body.String())
	}
	var result strings.Builder
	for _, v := range answer.Data.Result[0].Values {
		if len(v) != 3 {
			t.Fatalf("expected a categorized tuple: %v", v)
		}
		result.WriteString(v[1].(string))
	}
	return result.String()
}

// conformance: log-order-observation
func TestLogOrderEqualKeysStayStableWithinGroups(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://unused", LogOrderMetadata: true})
	for _, direction := range []string{"forward", "backward"} {
		for _, limit := range []int{4, 5} {
			r := httptest.NewRequest("GET", "/loki/api/v1/query_range?direction="+direction, nil)
			o := p.orderObservation(orderSelector, limit)
			o.count, o.stamp = 4, "1"
			row := func(key, msg string) any {
				return buildStreamValue("1", msg, map[string]string{"key": key}, nil, true, true)
			}
			a, b, c, d := row("2", "z"), row("10", "🙂"), row("2", "a"), row("10", "a")
			streams := []map[string]any{{"stream": map[string]string{"app": "api"}, "values": []any{a, b, c, d}}}
			o.applyMetadata(p, r, streams)
			if !reflect.DeepEqual(streams[0]["values"], []any{b, d, a, c}) {
				t.Fatalf("%s limit %d: %v", direction, limit, streams)
			}
		}
	}
	if p.logOrder.unresolved.Load() != 4 || p.logOrder.sorted.Load() != 0 || p.logOrder.reused.Load() != 0 {
		t.Fatal("reported inferred order within equal keys")
	}
}

func BenchmarkLogOrderMetadataGroups(b *testing.B) {
	p := newGuardTestProxy(b, Config{BackendURL: "http://unused", LogOrderMetadata: true})
	r := httptest.NewRequest("GET", "/loki/api/v1/query_range", nil)
	for _, groups := range []int{1, 2, 64} {
		b.Run(fmt.Sprintf("groups=%d", groups), func(b *testing.B) {
			o := p.orderObservation(orderSelector, 65)
			o.stamp, o.count = "1", 64
			values := make([]any, o.count)
			for i := range values {
				values[i] = buildStreamValue(o.stamp, fmt.Sprint(i), map[string]string{"key": fmt.Sprint(i % groups)}, nil, true, true)
			}
			streams := []map[string]any{{"stream": map[string]string{"app": "api"}}}
			b.ReportAllocs()
			for b.Loop() {
				streams[0]["values"] = values
				o.applyMetadata(p, r, streams)
			}
		})
	}
}

// conformance: log-order-observation
func TestLogOrderMetadataKeyReuse(t *testing.T) {
	base := map[string]string{"app": "api"}
	row := func(name, value string) any {
		return buildStreamValue("1", "m", map[string]string{name: value}, nil, true, true)
	}
	a, b, c := row("a", "1"), row("b", "2"), row("c", "3")
	input := []any{a, b, a, a, c, b}
	keys, repeated := fullOrderKeys(base, input, "1", 8)
	if !repeated || len(keys) != len(input) {
		t.Fatalf("keys=%v repeated=%t", keys, repeated)
	}
	for i, k := range []string{"a", "b", "a", "a", "c", "b"} {
		want := templateStreamOrderKey(map[string]string{"app": "api", k: map[string]string{"a": "1", "b": "2", "c": "3"}[k]})
		if keys[i] != want {
			t.Fatalf("row %d: %s vs %s", i, keys[i], want)
		}
	}
	if len(base) != 1 || base["app"] != "api" {
		t.Fatal("mutated stream")
	}
	for _, bad := range []any{row("app", "x"), row("", "1"), row("aa", "1"), row("2", "1")} {
		if keys, _ := fullOrderKeys(base, []any{a, b, a, bad}, "1", 8); keys != nil {
			t.Fatalf("accepted unsafe key %v", bad)
		}
	}
}

// conformance: log-order-observation
func TestLogOrderHistoricalPage(t *testing.T) {
	a, b, c, d := orderFixture("1", "a"), orderFixture("1", "b"), orderFixture("2", "c"), orderFixture("0", "d")
	for _, direction := range []string{"forward", "backward"} {
		for _, tc := range []struct {
			name, first, full, want string
			pages, calls            int
		}{
			{"missing prefix", c + b, d + c + b + a, "da", 3, 2},
			{"different layout", b + a, a + b + c + d, "da", 3, 2},
			{"copies", c + c, c + b + c + d + a, "da", 3, 2},
			{"changed stream contents", c + b, d + c + a, "bc", 3, 2},
			{"at bound", c + b, d + c + b + a, "bc", 2, 2},
			{"budget", c + b, d + c + b + a, "bc", 1, 1},
			{"different timestamp", c + b, c + b + strings.Replace(d, "000000001", "000000002", 1), "bc", 3, 2},
		} {
			t.Run(direction+"/"+tc.name, func(t *testing.T) {
				var calls atomic.Int32
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if calls.Add(1) == 1 {
						_, _ = io.WriteString(w, tc.first)
						return
					}
					if r.FormValue("limit") != fmt.Sprint(tc.pages*2) {
						t.Error("wrong refill limit")
					}
					_, _ = io.WriteString(w, tc.full)
				}))
				defer server.Close()
				p := newGuardTestProxy(t, Config{BackendURL: server.URL, LogOrderHistory: true, EmitStructuredMetadata: true, LogOrderHistoryMaxPages: tc.pages})
				w := httptest.NewRecorder()
				r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?limit=2&direction="+direction+"&query="+url.QueryEscape(orderSelector), nil)
				r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
				p.proxyLogQuery(w, r, orderSelector)
				if got := pageMessages(t, w); got != tc.want || int(calls.Load()) != tc.calls || w.Code != 200 {
					t.Fatalf("got %q status %d calls %d", got, w.Code, calls.Load())
				}
			})
		}
	}
}

// conformance: log-order-observation
func TestLogOrderHistoryBudgetAndCache(t *testing.T) {
	var calls atomic.Int32
	a, b := orderFixture("0", "a"), orderFixture("1", "b")
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.FormValue("limit") {
		case "1":
			_, _ = io.WriteString(w, b)
		case "3":
			_, _ = io.WriteString(w, b+a)
		default:
			t.Error("read escaped the three-row cap")
		}
	}))
	defer backend.Close()
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?limit=1&query="+url.QueryEscape(orderSelector), nil)
	r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
	profiles := map[string]bool{}
	for _, cfg := range []Config{{}, {LogOrderMetadata: true}, {LogOrderHistory: true}, {LogOrderHistory: true, LogOrderHistoryMaxPages: 1}, {LogOrderHistory: true, LogOrderHistoryMaxPages: 16}} {
		cfg.BackendURL = backend.URL
		cfg.EmitStructuredMetadata = true
		cfg.ExecutionLimits.MaxEntriesLimitPerQuery = 3
		cfg.LabelFilterRefillMaxPages = 8
		p := newGuardTestProxy(t, cfg)
		key := p.queryRangeCacheKey(r, orderSelector)
		if profiles[key] {
			t.Fatal("shared response key across order modes")
		}
		profiles[key] = true
		calls.Store(0)
		w := httptest.NewRecorder()
		p.proxyLogQuery(w, r, orderSelector)
		want, reads := "b", int32(1)
		if cfg.LogOrderHistory && cfg.LogOrderHistoryMaxPages > 1 {
			want, reads = "a", 2
			if p.logOrder.historical.Load() != 1 {
				t.Error("missing deterministic selection")
			}
		}
		if got := pageMessages(t, w); got != want || calls.Load() != reads || w.Code != 200 {
			t.Fatalf("mode %t got %q calls %d status %d", cfg.LogOrderHistory, got, calls.Load(), w.Code)
		}
	}
}

// conformance: log-order-observation
func TestLogOrderHistoryWindowBoundary(t *testing.T) {
	ts := time.Date(2026, 12, 24, 5, 30, 0, 1, time.UTC).UnixNano()
	for _, direction := range []string{"forward", "backward"} {
		t.Run(direction, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				start, end, ok := parseLokiTimeRangeToUnixNano(r.FormValue("start"), r.FormValue("end"))
				if !ok {
					t.Error("missing range")
					return
				}
				if start <= ts && ts < end {
					_, _ = io.WriteString(w, strings.Repeat(orderFixture("0", "a"), 3))
				}
			}))
			defer srv.Close()
			p := newGuardTestProxy(t, Config{BackendURL: srv.URL, LogOrderHistory: true, LogOrderHistoryMaxPages: 16, EmitStructuredMetadata: true, QueryRangeWindowingEnabled: true, QueryRangeSplitInterval: time.Minute, QueryRangeAlignWindows: true})
			for _, shift := range []int64{0, int64(time.Second)} {
				calls.Store(0)
				r := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/loki/api/v1/query_range?start=%d&end=%d&limit=5&direction=%s&query=%s", ts-int64(time.Second)+shift, ts+int64(time.Second)+shift, direction, url.QueryEscape(orderSelector)), nil)
				r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
				w := httptest.NewRecorder()
				if !p.proxyLogQueryWindowed(w, r, "*") {
					p.proxyLogQuery(w, r, "*")
				}
				if got := pageMessages(t, w); got != "a" || calls.Load() != 1 || w.Code != 200 {
					t.Fatalf("shift %d: got %q with %d calls status %d", shift, got, calls.Load(), w.Code)
				}
			}
		})
	}
}

// conformance: log-order-observation
func TestLogOrderHistoryKeepsOtherWindowRoutes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	for _, tc := range []struct {
		name, query          string
		limit                int
		span                 time.Duration
		history, categorized bool
	}{
		{"metadata only", orderSelector, 5, time.Second, false, true},
		{"flat", orderSelector, 5, time.Second, true, false},
		{"pipeline", orderSelector + " | json", 5, time.Second, true, true},
		{"large", orderSelector, 65, time.Second, true, true},
		{"long", orderSelector, 5, time.Minute + 1, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := newGuardTestProxy(t, Config{BackendURL: srv.URL, LogOrderMetadata: true, LogOrderHistory: tc.history, LogOrderHistoryMaxPages: 16, EmitStructuredMetadata: true, QueryRangeWindowingEnabled: true, QueryRangeSplitInterval: time.Minute, QueryRangeAlignWindows: true})
			start := time.Date(2026, 12, 24, 5, 29, 59, 1, time.UTC).UnixNano()
			r := httptest.NewRequest(http.MethodGet, fmt.Sprintf("/loki/api/v1/query_range?start=%d&end=%d&limit=%d&query=%s", start, start+int64(tc.span), tc.limit, url.QueryEscape(tc.query)), nil)
			if tc.categorized {
				r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
			}
			w := httptest.NewRecorder()
			if !p.proxyLogQueryWindowed(w, r, "*") || w.Code != http.StatusOK {
				t.Fatalf("expected windowed HTTP 200, got %d %s", w.Code, w.Body.String())
			}
		})
	}
}

// conformance: log-order-observation
func TestLogOrderSourcePage(t *testing.T) {
	for _, tc := range []struct{ name, dir, mid, want string }{
		{"forward", "forward", "2", "bc"},
		{"backward", "backward", "2", "ac"},
		{"duplicate", "forward", "1", "bc"},
		{"malformed", "forward", "02", "cb"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b, c := orderFixture("10", "a"), orderFixture("1", "b"), orderFixture(tc.mid, "c")
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.FormValue("limit") == "2" {
					_, _ = io.WriteString(w, a+b)
					return
				}
				_, _ = io.WriteString(w, a+c+b)
			}))
			defer srv.Close()
			p := newGuardTestProxy(t, Config{BackendURL: srv.URL, LogOrderHistory: true, LogOrderHistoryMaxPages: 16, EmitStructuredMetadata: true, LogOrderSourceField: "offset"})
			r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?limit=2&direction="+tc.dir+"&query="+url.QueryEscape(orderSelector), nil)
			r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
			w := httptest.NewRecorder()
			p.proxyLogQuery(w, r, orderSelector)
			if got := pageMessages(t, w); got != tc.want {
				t.Fatalf("got %q want %q", got, tc.want)
			}
		})
	}
}

// conformance: log-order-observation
func TestLogOrderSourceProfiles(t *testing.T) {
	for _, cfg := range []Config{{LogOrderSourceField: "offset"}, {LogOrderHistory: true, LogOrderSourceField: "_stream_id"}, {LogOrderHistory: true, LogOrderSourceField: "a.b"}} {
		if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "log-order-source-field") {
			t.Fatalf("invalid source accepted: %v", err)
		}
	}
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?limit=1&query="+url.QueryEscape(orderSelector), nil)
	r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
	profiles := map[string]bool{}
	for _, name := range []string{"", "offset", "event_seq"} {
		p := newGuardTestProxy(t, Config{BackendURL: "http://unused", LogOrderSourceField: name, LogOrderHistory: true, LogOrderHistoryMaxPages: 16, EmitStructuredMetadata: true})
		key := p.queryRangeCacheKey(r, orderSelector)
		if profiles[key] {
			t.Fatal("shared response key across source fields")
		}
		profiles[key] = true
	}
}

// conformance: log-order-observation
func TestLogOrderSourceLimits(t *testing.T) {
	o := logOrderObservation{index: &logOrderIndex{source: "offset"}}
	row := func(pos string) any {
		return []any{"1", "line", map[string]any{"structuredMetadata": map[string]string{"offset": pos}}}
	}
	for _, bad := range []string{"", "01", "-1", "+1", "1", "18446744073709551616"} {
		if o.sourcePage([]any{row("1"), row(bad)}, 1, false) != nil {
			t.Fatalf("accepted %q", bad)
		}
	}
	values := []any{row("18446744073709551615"), row("0"), row("9007199254740993")}
	if !reflect.DeepEqual(o.sourcePage(values, 2, true), []any{values[0], values[2]}) {
		t.Fatal("lost 64 bit position or display order")
	}
	o.sourceMissing = true
	if o.sourcePage(values, 2, true) != nil {
		t.Fatal("used unverified metadata")
	}
}

func BenchmarkLogOrderSourcePage(b *testing.B) {
	o := logOrderObservation{index: &logOrderIndex{source: "offset"}}
	for _, size := range []int{12, 64} {
		values := make([]any, size)
		for i := range values {
			values[i] = []any{"1", "line", map[string]any{"structuredMetadata": map[string]string{"offset": fmt.Sprint(i)}}}
		}
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if len(o.sourcePage(values, 5, true)) != 5 {
					b.Fatal("incomplete page")
				}
			}
		})
	}
}
