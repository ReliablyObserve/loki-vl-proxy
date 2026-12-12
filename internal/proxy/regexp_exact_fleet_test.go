package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// regexpExactBackend is a VictoriaLogs that counts rows as the matcher of a release before v1.56.0 does: a stats
// read over the inexact regexp error\b counts 5 rows a bucket, over the exact form .*(?:error\b) the 6 rows RE2
// counts, and over any other query 7. It counts the calls it was sent and keeps their texts.
type regexpExactBackend struct {
	calls atomic.Int64
	mu    sync.Mutex
	sent  []string
}

func (b *regexpExactBackend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	q := r.Form.Get("query")
	b.calls.Add(1)
	b.mu.Lock()
	b.sent = append(b.sent, r.URL.Path+" "+q)
	b.mu.Unlock()
	count := "7"
	switch {
	case strings.Contains(q, `.*(?:error\\b)`):
		count = "6"
	case strings.Contains(q, `error\\b`):
		count = "5"
	}
	if !strings.HasSuffix(r.URL.Path, "/stats_query_range") {
		w.Header().Set("Content-Type", "application/x-ndjson")
		return
	}
	start, _ := parseVLStatsTime(r.Form.Get("start"))
	end, _ := parseVLStatsTime(r.Form.Get("end"))
	step, ok := parseVLWholeDuration(r.Form.Get("step"))
	if !ok || step <= 0 {
		step = int64(time.Minute)
	}
	var values [][2]any
	for ts := start; ts < end; ts += step {
		values = append(values, [2]any{ts / int64(time.Second), count})
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{
		"resultType": "matrix", "result": []any{map[string]any{"metric": map[string]string{"__name__": "c"}, "values": values}}}})
}

// Replicas that send a regexp in different forms share no VictoriaLogs answer for it. One replica sends the inexact
// regexp (its release, v1.56.0, has the gate on; this VictoriaLogs counts the inexact text as a release before the
// fix does, as it answered a build without the guard), one sends the exact form (v1.55.0, the release before the fix: no other gate differs), and they share their
// caches (the peer and disk tiers, here one cache). A metric over the affected regexp at windows the first replica
// did not ask, answered from the same stats buckets, is answered on the second from VictoriaLogs with the exact
// text, as a replica with a cache of its own answers it, never from the buckets the first stored; an unaffected
// metric is still shared between them. The Loki-facing keys of a build without the guard lack the fence
// @regexp-re2-exact-v1: (TestRegexpExactResponseKeyFence).
//
// conformance: semantics/regexp-line-filter-exact-below-vl-1-56
func TestRegexpExactEntriesNotSharedAcrossSentForms(t *testing.T) {
	shared, compat := cache.New(time.Hour, 10000), cache.New(time.Hour, 1000)
	t.Cleanup(func() { shared.Close(); compat.Close() })
	// One VictoriaLogs behind every replica, as in a fleet: the requests are made one at a time, so the calls a request
	// makes are the count's growth over it.
	vl := &regexpExactBackend{}
	srv, _ := newExtentShim(t, vl) // stats buckets as VictoriaLogs answers them, so the extent cache keeps them
	newReplica := func(release string, c, cc *cache.Cache) *Proxy {
		p, err := New(Config{BackendURL: srv.URL, Cache: c, CompatCache: cc, LogLevel: "error", QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		p.setReleaseForTest(release)
		return p
	}
	ownCache, ownCompat := cache.New(time.Hour, 10000), cache.New(time.Hour, 1000)
	t.Cleanup(func() { ownCache.Close(); ownCompat.Close() })
	writer := newReplica("v1.56.0", shared, compat)
	reader := newReplica("v1.55.0", shared, compat)
	fresh := newReplica("v1.55.0", ownCache, ownCompat)

	end := time.Now().Add(-2 * time.Hour).Truncate(time.Hour)
	ask := func(p *Proxy, query string) string {
		target := "/loki/api/v1/query_range?" + url.Values{"query": {query}, "start": {fmt.Sprint(end.Add(-time.Hour).Unix())},
			"end": {fmt.Sprint(end.Unix())}, "step": {"60"}}.Encode()
		rec := doCompatProxyRequest(p, target, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", query, rec.Code, rec.Body.String())
		}
		return rec.Body.String()
	}
	wrong := ask(writer, `sum(count_over_time({app="a"} |~ "error\\b" [5m]))`)
	for _, window := range []string{"4m", "3m"} {
		affected := `sum(count_over_time({app="a"} |~ "error\\b" [` + window + `]))`
		before := vl.calls.Load()
		got := ask(reader, affected)
		if window == "4m" && vl.calls.Load() == before {
			// The first read of the exact text; the [3m] window then reads the buckets it stored.
			t.Errorf("%s: answered from the shared cache with no VictoriaLogs call", affected)
		}
		if want := ask(fresh, affected); got != want {
			t.Errorf("%s: the replica that sends the exact form answers\n%s\nwhere alone it answers\n%s", affected, got, want)
		}
		if strings.Contains(got, `"25"`) || strings.Contains(got, `"20"`) || strings.Contains(got, `"15"`) {
			t.Errorf("%s: answers counts of the inexact text's buckets: %s", affected, got)
		}
	}
	if !strings.Contains(wrong, `"25"`) {
		t.Fatalf("the inexact replica's answer is not the inexact count: %s", wrong)
	}
	unaffected := `sum(count_over_time({app="a"} |= "error" [5m]))`
	_ = ask(writer, unaffected)
	before := vl.calls.Load()
	_ = ask(reader, unaffected)
	if n := vl.calls.Load() - before; n != 0 {
		t.Errorf("%s: %d VictoriaLogs calls, want the entry the other replica wrote", unaffected, n)
	}
	vl.mu.Lock()
	defer vl.mu.Unlock()
	inexact, exact := 0, 0
	for _, s := range vl.sent {
		switch {
		case strings.Contains(s, `.*(?:error\\b)`):
			exact++
		case strings.Contains(s, `error\\b`):
			inexact++
		}
	}
	if inexact == 0 || exact == 0 {
		t.Errorf("VictoriaLogs got %d inexact and %d exact texts, want both forms: %q", inexact, exact, vl.sent)
	}
}
