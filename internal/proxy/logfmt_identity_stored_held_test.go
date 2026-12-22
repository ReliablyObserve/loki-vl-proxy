package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// A moved window of the identity route asks VictoriaLogs for the stored-fields proof of its selection only when the
// proof it holds does not cover it: the proof (every stored field is one the canonical value holds) is read over the
// window widened to the proof grid and kept in memory of this replica alone for identityStoredHeldTTL, so a window
// moved within a grid cell reads neither listing again. A window in another cell, a selection of another tenant and
// an expired proof read them.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityStoredFieldsProofKeptAcrossMovedWindows(t *testing.T) {
	const q = `count_over_time({app="a"} | logfmt [1m])`
	inner, _ := flaggedWindowBackend(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%12) }, 12, time.Minute, 0)
	defer inner.Close()
	iu, _ := url.Parse(inner.URL)
	rp := httputil.NewSingleHostReverseProxy(iu)
	var mu sync.Mutex
	paths := map[string]int{}
	counting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths[strings.TrimPrefix(r.URL.Path, "/select/logsql/")]++
		mu.Unlock()
		rp.ServeHTTP(w, r)
	}))
	defer counting.Close()
	total := func() int {
		mu.Lock()
		defer mu.Unlock()
		n := 0
		for _, c := range paths {
			n += c
		}
		return n
	}
	listings := func() int {
		mu.Lock()
		defer mu.Unlock()
		return paths["field_names"] + paths["stream_field_names"]
	}
	p, err := New(Config{BackendURL: counting.URL, Cache: cache.New(time.Hour, 100000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100,
		QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour, QueryRangeFreshness: 10 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	// A window ending a minute into a grid cell: moved on by a minute (a refresh) it stays in the cell.
	end := time.Now().Add(-3 * time.Hour).Truncate(identityStoredHeldGrid).Add(1 * time.Minute)
	ask := func(end time.Time) {
		t.Helper()
		params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.lowercaseQueryKeywords(p.handleQueryRange)(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"id":"`) {
			t.Fatalf("%d %.300s", rec.Code, rec.Body.String())
		}
	}
	ask(end)
	cold := listings()
	if cold == 0 {
		t.Fatalf("the cold window read no listing: the proof is not read at all")
	}
	// An exact repeat is answered from what the first request kept: no read of VictoriaLogs (the kept steps are stored
	// as the answer is written, so the first repeats may still meet the store).
	repeated := false
	for i := 0; i < 40 && !repeated; i++ {
		n := total()
		ask(end)
		repeated = total() == n
		if !repeated {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if !repeated {
		t.Fatalf("an exact repeat still read VictoriaLogs")
	}
	cold = listings()
	movedFrom := total()
	mu.Lock()
	snap := map[string]int{}
	for k, v := range paths {
		snap[k] = v
	}
	mu.Unlock()
	ask(end.Add(time.Minute))
	// The pre-change route answered such a moved window with its handlers' three reads; the identity route's are the
	// window's bound count and its line read.
	t.Logf("listings after the cold window %d, requests of the moved window %d", cold, total()-movedFrom)
	if got := total() - movedFrom; got > 3 {
		mu.Lock()
		defer mu.Unlock()
		diff := map[string]int{}
		for k, v := range paths {
			diff[k] = v - snap[k]
		}
		t.Fatalf("a moved window read VictoriaLogs %d times (%v), want at most 3 (the handlers' reads of the base)", got, diff)
	}
	if got := listings() - cold; got != 0 {
		t.Fatalf("a window moved within the grid cell read %d listings, want none (the proof it holds covers it)", got)
	}
	// Another cell is another proof.
	before := listings()
	ask(end.Add(-2 * identityStoredHeldGrid))
	if listings() == before {
		t.Fatalf("a window two cells back read no listing")
	}
}

// The kept proof ages out, covers only the windows it holds, and two proofs that meet are one proof of their union that
// ages from the older piece.
func TestLogfmtIdentityStoredHeldProofAgesAndUnites(t *testing.T) {
	var mu sync.Mutex
	listings := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		listings++
		mu.Unlock()
		if strings.HasSuffix(r.URL.Path, "/stream_field_names") {
			_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1}]}`))
			return
		}
		_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":100},{"value":"app","hits":100}]}`))
	}))
	defer srv.Close()
	p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(time.Hour, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	ctx := t.Context()
	base := time.Now().Add(-3 * time.Hour).Truncate(identityStoredHeldGrid)
	const sel = `app:="a"`
	reads := func(f func()) int {
		mu.Lock()
		n := listings
		mu.Unlock()
		f()
		mu.Lock()
		defer mu.Unlock()
		return listings - n
	}
	if n := reads(func() {
		if !p.identityStoredFieldsHeld(ctx, sel, base, base.Add(time.Minute)) {
			t.Fatal("a selection of stream fields and _msg holds")
		}
	}); n != 2 {
		t.Fatalf("first proof read %d listings, want 2", n)
	}
	if n := reads(func() { p.identityStoredFieldsHeld(ctx, sel, base.Add(time.Minute), base.Add(2*time.Minute)) }); n != 0 {
		t.Fatalf("a window the proof covers read %d listings", n)
	}
	// A window that meets the proof's is read and united with it: the union is covered after.
	next := base.Add(identityStoredHeldGrid)
	if n := reads(func() { p.identityStoredFieldsHeld(ctx, sel, next, next.Add(time.Minute)) }); n != 2 {
		t.Fatalf("the next cell read %d listings, want 2", n)
	}
	if n := reads(func() { p.identityStoredFieldsHeld(ctx, sel, base, next.Add(time.Minute)) }); n != 0 {
		t.Fatalf("the united windows read %d listings, want none", n)
	}
	// Another selection holds its own proof.
	if n := reads(func() { p.identityStoredFieldsHeld(ctx, `app:="b"`, base, base.Add(time.Minute)) }); n != 2 {
		t.Fatalf("another selection read %d listings, want 2", n)
	}
	// An expired proof is read again: age the kept one past the limit.
	key := p.metadataFieldNamesCacheKey(ctx, "identity_stored_held:v2:", url.Values{"query": {sel}})
	v, ok := p.cache.Peek(key)
	h, dec := decodeIdentityStoredHeld(v)
	if !ok || !dec {
		t.Fatalf("no kept proof under %q", key)
	}
	h.at = time.Now().Add(-identityStoredHeldTTL - time.Second).UnixNano()
	p.cache.SetLocalOnlyWithTTL(key, h.encode(), time.Hour)
	// (the stream-field listing is also kept by the listing cache of seriesMetadataListing, as before this proof)
	if n := reads(func() { p.identityStoredFieldsHeld(ctx, sel, base, base.Add(time.Minute)) }); n < 1 {
		t.Fatalf("an expired proof read %d listings, want the field listing again", n)
	}
}
