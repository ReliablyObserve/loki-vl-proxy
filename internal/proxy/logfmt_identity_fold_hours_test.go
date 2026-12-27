package proxy

import (
	"bytes"
	"fmt"
	"io"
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

// foldHoursFixture is a busy service behind a front that notes the span of every line read, and proxies on it.
type foldHoursFixture struct {
	t     *testing.T
	front *httptest.Server
	mu    sync.Mutex
	reads []string
}

func newFoldHoursFixture(t *testing.T, line func(k int64) string, distinct int64) *foldHoursFixture {
	t.Helper()
	f := &foldHoursFixture{t: t}
	srv, _ := flaggedWindowBackend(t, line, distinct, time.Minute, 0)
	t.Cleanup(srv.Close)
	target, _ := url.Parse(srv.URL)
	forward := httputil.NewSingleHostReverseProxy(target)
	f.front = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		form, _ := url.ParseQuery(string(body))
		if r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(form.Get("query"), "_msg) count() as c") {
			from, _ := parseVLStatsTime(form.Get("start"))
			to, _ := parseVLStatsTime(form.Get("end"))
			f.mu.Lock()
			f.reads = append(f.reads, fmt.Sprintf("%s..%s", time.Unix(0, from).UTC().Format("15:04"), time.Unix(0, to).UTC().Format("15:04")))
			f.mu.Unlock()
		}
		forward.ServeHTTP(w, r)
	}))
	t.Cleanup(f.front.Close)
	return f
}

// proxy is a proxy on the front, its extent cache (and so the kept buckets) on or off.
func (f *foldHoursFixture) proxy(extents bool) *Proxy {
	f.t.Helper()
	p, err := New(Config{BackendURL: f.front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100,
		QueryRangeFreshness: 10 * time.Minute, QueryRangeHistoryCacheTTL: 24 * time.Hour,
		QueryRangeExtentCache: extents, QueryRangeExtentCacheTTL: time.Hour})
	if err != nil {
		f.t.Fatal(err)
	}
	f.t.Cleanup(func() { closeTestProxy(p) })
	return p
}

// ask answers q over the hour ending at end as tenant, and returns the answer and the line reads it sent.
func (f *foldHoursFixture) ask(p *Proxy, q, tenant string, end time.Time) (int, string, []string) {
	f.t.Helper()
	f.mu.Lock()
	f.reads = nil
	f.mu.Unlock()
	params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	if tenant != "" {
		req.Header.Set("X-Scope-OrgID", tenant)
	}
	rec := httptest.NewRecorder()
	p.lowercaseQueryKeywords(p.handleQueryRange)(rec, req)
	p.WaitOffRequestPathStores()
	f.mu.Lock()
	defer f.mu.Unlock()
	body := rec.Body.String()
	if rec.Code == http.StatusOK {
		body = withoutResultOf(f.t, body)
	}
	return rec.Code, body, append([]string(nil), f.reads...)
}

// A busy sum without keeps its settled buckets: a repeated window sends no line read, a window moved forward or back
// reads only the minutes no earlier read holds, and every answer is the one a proxy without kept buckets gives the
// same window, for a count and for a byte rate (whose buckets of empty lines are kept too). Another tenant reads its
// own window whole.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutKeepsSettledBuckets(t *testing.T) {
	distinct := int64(identityWithoutLineCeiling + 5)
	line := func(k int64) string {
		if k%7 == 0 {
			return "" // an empty line: a bucket of no bytes the byte rate still counts as present
		}
		return fmt.Sprintf("id=%d path=/x", k%distinct)
	}
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	for _, q := range []string{
		`sum without (app) (count_over_time({app="a"} | logfmt [5m]))`,
		`sum without (app) (bytes_rate({app="a"} | logfmt [5m]))`,
	} {
		t.Run(q, func(t *testing.T) {
			f := newFoldHoursFixture(t, line, distinct)
			kept := f.proxy(true)
			alone := func(at time.Time) string {
				code, body, _ := f.ask(f.proxy(false), q, "", at)
				if code != http.StatusOK || !strings.Contains(body, `"id":"`) {
					t.Fatalf("asked alone at %v: %d %.300s", at, code, body)
				}
				return body
			}
			for _, step := range []struct {
				name  string
				at    time.Time
				reads int
			}{
				{"cold", end, 1},
				{"repeat", end, 0},
				{"moved forward", end.Add(3 * time.Minute), 1},
				{"moved back", end.Add(-2 * time.Minute), 1},
				{"repeat moved", end.Add(3 * time.Minute), 0},
			} {
				code, body, reads := f.ask(kept, q, "", step.at)
				if code != http.StatusOK || body != alone(step.at) {
					t.Fatalf("%s: %d\n%.400s\nasked alone:\n%.400s", step.name, code, body, alone(step.at))
				}
				if len(reads) != step.reads {
					t.Fatalf("%s: line reads %v, want %d", step.name, reads, step.reads)
				}
				if step.name == "moved forward" && !strings.HasPrefix(reads[0], end.UTC().Format("15:04")+"..") {
					t.Fatalf("%s read %v, want the minutes from the earlier window's end alone", step.name, reads)
				}
			}
			if _, _, reads := f.ask(kept, q, "other", end); len(reads) != 1 {
				t.Fatalf("another tenant: line reads %v, want its own whole read", reads)
			}
		})
	}
}

// A window whose line read names a line with __error__ answers Loki's pipeline error and keeps none of its buckets: its
// repeat reads the buckets no clean read kept again and answers the same error.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutKeepsNoBucketsOfAnError(t *testing.T) {
	distinct := int64(identityWithoutLineCeiling + 5)
	line := func(k int64) string {
		if k%50 == 3 {
			return "__error__=x id=1"
		}
		return fmt.Sprintf("id=%d path=/x", k%distinct)
	}
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [5m]))`
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	f := newFoldHoursFixture(t, line, distinct)
	kept := f.proxy(true)
	code, first, reads := f.ask(kept, q, "", end)
	_, alone, _ := f.ask(f.proxy(false), q, "", end)
	if code != http.StatusBadRequest || first != alone || len(reads) == 0 {
		t.Fatalf("first: %d %.300s, asked alone %.300s, reads %v", code, first, alone, reads)
	}
	if code2, again, again2 := f.ask(kept, q, "", end); code2 != code || again != first || len(again2) == 0 {
		t.Fatalf("repeat: %d %.300s, reads %v: want the same answer read again as the first read %v", code2, again, again2, reads)
	}
}
