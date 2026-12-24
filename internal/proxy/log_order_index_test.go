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
	run := func(p *Proxy, second string) string {
		o := p.orderObservation(orderSelector, 10)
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
	if run(pair[0], "10") != "cba" || run(pair[1], "10") != "cba" || pair[1].logOrder.reused.Load() != 1 {
		t.Fatal("second replica did not validate the first replica's permutation")
	}
	if run(pair[1], "3") != "cab" || run(pair[1], "2") != "abc" {
		t.Fatal("stale permutation changed a replacement or tie")
	}
	keys := []string{"2", "10", "1"}
	for _, bad := range [][]byte{{1}, {2, 2, 0}, {2, 0, 1}, {255, 0, 2}} {
		if validMetadataOrder(keys, bad) {
			t.Fatalf("invalid order %v", bad)
		}
	}
}
