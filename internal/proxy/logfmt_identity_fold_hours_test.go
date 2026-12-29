package proxy

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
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
	all   int      // every request VictoriaLogs answered
	sent  []string // every request's path and the span it reads
	// aligned asks through Loki's step alignment (-align-queries-with-step, on by default), as the route does.
	aligned bool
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
		f.mu.Lock()
		f.all++
		q := form.Get("query")
		if i := strings.Index(q, "|"); i >= 0 {
			q = q[i:min(len(q), i+60)]
		}
		f.sent = append(f.sent, fmt.Sprintf("%s %s %s..%s", strings.TrimPrefix(r.URL.Path, "/select/logsql/"), q, form.Get("start"), form.Get("end")))
		f.mu.Unlock()
		if q := form.Get("query"); r.URL.Path == "/select/logsql/query" && strings.Contains(q, `_msg:~"="`) && strings.Contains(q, " limit 1 ") {
			// The key witness, answered as VictoriaLogs does: a line with "=" and the times of the rows it found, so the
			// verdict is kept and a repeat does not ask it again (every line of these fixtures but the empty ones has one).
			from, _ := parseVLStatsTime(form.Get("start"))
			to, _ := parseVLStatsTime(form.Get("end"))
			fmt.Fprintf(w, `{"n":"1","t":%q,"t0":%q}`+"\n", time.Unix(0, to-1).UTC().Format(time.RFC3339Nano), time.Unix(0, from).UTC().Format(time.RFC3339Nano))
			return
		}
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

// proxy is a proxy on the front, its extent cache (and so the kept buckets) on or off; a buffered bound above zero
// streams an answer past it (one neither the response cache nor the settled steps keep).
func (f *foldHoursFixture) proxy(extents bool, buffered int) *Proxy {
	f.t.Helper()
	p, err := New(Config{BackendURL: f.front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100,
		QueryRangeFreshness: 10 * time.Minute, QueryRangeHistoryCacheTTL: 24 * time.Hour,
		QueryRangeExtentCache: extents, QueryRangeExtentCacheTTL: time.Hour,
		ExecutionLimits: ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: buffered}})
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
	f.reads, f.all, f.sent = nil, 0, nil
	f.mu.Unlock()
	params := url.Values{"query": {q}, "start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}, "step": {"60"}}
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	if tenant != "" {
		req.Header.Set("X-Scope-OrgID", tenant)
	}
	rec := httptest.NewRecorder()
	handler := p.lowercaseQueryKeywords(p.handleQueryRange)
	if f.aligned {
		handler = p.alignToStepMiddleware("query_range", handler)
	}
	handler(rec, req)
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
// same window, for a count and for a byte rate (whose buckets of empty lines are kept too), its answer held or
// streamed. A repeat once the stored-fields proof is gone asks VictoriaLogs nothing; streamed, it is answered from the
// kept buckets. Another tenant reads its own window whole.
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
	for _, c := range []struct {
		q        string
		buffered int
	}{
		{`sum without (app) (count_over_time({app="a"} | logfmt [5m]))`, 0},
		{`sum without (app) (bytes_rate({app="a"} | logfmt [5m]))`, 0},
		{`sum without (app) (count_over_time({app="a"} | logfmt [5m]))`, 64 << 10},
		{`sum without (app) (bytes_rate({app="a"} | logfmt [5m]))`, 64 << 10},
	} {
		q := c.q
		t.Run(fmt.Sprintf("%s buffered %d", q, c.buffered), func(t *testing.T) {
			f := newFoldHoursFixture(t, line, distinct)
			kept := f.proxy(true, c.buffered)
			alone := func(at time.Time) string {
				code, body, _ := f.ask(f.proxy(false, c.buffered), q, "", at)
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
				{"repeat without the stored-fields proof", end, 0},
				{"repeat", end, 0},
				{"moved forward", end.Add(3 * time.Minute), 1},
				{"moved back", end.Add(-2 * time.Minute), 1},
				{"repeat moved", end.Add(3 * time.Minute), 0},
			} {
				hits := internalOperationCount(kept, "identity_fold_hours", "hit")
				if step.name == "repeat without the stored-fields proof" {
					// The proof lives two minutes; a repeat once it is gone still asks VictoriaLogs nothing.
					kept.cache.InvalidatePrefix("identity_stored_held:")
				}
				code, body, reads := f.ask(kept, q, "", step.at)
				sent := f.all
				if strings.HasPrefix(step.name, "moved") && sent > 5 {
					// The new minutes' line read, its bound and hour count, and their stored-fields listing; the kept
					// steps' missing steps are not evaluated apart (route_pinned).
					t.Fatalf("%s: %d requests to VictoriaLogs, want at most 5\n  %s", step.name, sent, strings.Join(f.sent, "\n  "))
				}
				if step.reads == 0 && sent != 0 {
					t.Fatalf("%s: %d requests to VictoriaLogs, want none", step.name, sent)
				}
				if got := internalOperationCount(kept, "identity_fold_hours", "hit"); step.name == "repeat without the stored-fields proof" && got != hits+1 {
					t.Fatalf("%s: identity_fold_hours hits %v -> %v, want the answer from the kept buckets", step.name, hits, got)
				}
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
	kept := f.proxy(true, 0)
	code, first, reads := f.ask(kept, q, "", end)
	_, alone, _ := f.ask(f.proxy(false, 0), q, "", end)
	if code != http.StatusBadRequest || first != alone || len(reads) == 0 {
		t.Fatalf("first: %d %.300s, asked alone %.300s, reads %v", code, first, alone, reads)
	}
	if code2, again, again2 := f.ask(kept, q, "", end); code2 != code || again != first || len(again2) == 0 {
		t.Fatalf("repeat: %d %.300s, reads %v: want the same answer read again as the first read %v", code2, again, again2, reads)
	}
}

// A busy sum whose groups pass identityFoldRunBytes writes them as sorted runs and answers from their merge: every
// window, cold, repeated, moved and streamed, answers to the byte as the groups held whole do, and its kept buckets,
// stored from the runs, answer the repeats with no line read. The series limit holds on the runs' distinct groups.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutRunsAnswerAsHeldGroups(t *testing.T) {
	distinct := int64(identityWithoutLineCeiling + 5)
	line := func(k int64) string {
		if k%7 == 0 {
			return ""
		}
		return fmt.Sprintf("id=%d path=/x", k%distinct)
	}
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	held := identityFoldRunBytes
	t.Cleanup(func() { identityFoldRunBytes = held })
	for _, q := range []string{
		`sum without (app) (count_over_time({app="a"} | logfmt [5m]))`,
		`sum without (app) (bytes_rate({app="a"} | logfmt [5m]))`,
	} {
		for _, buffered := range []int{0, 64 << 10} {
			t.Run(fmt.Sprintf("%s buffered %d", q, buffered), func(t *testing.T) {
				windows := []time.Time{end, end, end.Add(3 * time.Minute), end.Add(-2 * time.Minute), end.Add(3 * time.Minute)}
				answers := func(runBytes int) ([]string, float64, []int) {
					identityFoldRunBytes = runBytes
					f := newFoldHoursFixture(t, line, distinct)
					p := f.proxy(true, buffered)
					var out []string
					var reads []int
					for _, at := range windows {
						code, body, r := f.ask(p, q, "", at)
						if code != http.StatusOK || !strings.Contains(body, `"id":"`) {
							t.Fatalf("runs of %d bytes at %v: %d %.300s", runBytes, at, code, body)
						}
						out = append(out, body)
						reads = append(reads, len(r))
					}
					return out, internalOperationCount(p, "identity_fold_runs", "written"), reads
				}
				whole, wroteWhole, readsWhole := answers(held)
				inRuns, wrote, reads := answers(4 << 10)
				if wroteWhole != 0 || wrote == 0 {
					t.Fatalf("runs written: %v with the default bound (want none), %v with 4 KiB (want some)", wroteWhole, wrote)
				}
				for i := range windows {
					if inRuns[i] != whole[i] {
						t.Fatalf("window %d: answered from runs\n%.400s\nheld whole:\n%.400s", i, inRuns[i], whole[i])
					}
				}
				if fmt.Sprint(reads) != fmt.Sprint(readsWhole) || reads[1] != 0 || reads[4] != 0 {
					t.Fatalf("line reads %v from runs, %v held whole: want the same, none on a repeat", reads, readsWhole)
				}
			})
		}
	}
	t.Run("series limit", func(t *testing.T) {
		// An hour holds about 65 groups: past a limit of 20, from runs as held whole, the same Loki error to the byte.
		const q = `sum without (app) (count_over_time({app="a"} | logfmt [5m]))`
		f := newFoldHoursFixture(t, line, distinct)
		limited := func() *Proxy {
			p, err := New(Config{BackendURL: f.front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
				LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 20,
				QueryRangeFreshness: 10 * time.Minute, QueryRangeHistoryCacheTTL: 24 * time.Hour,
				QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { closeTestProxy(p) })
			return p
		}
		identityFoldRunBytes = 4 << 10
		code, body, _ := f.ask(limited(), q, "", end)
		identityFoldRunBytes = held
		code2, whole, _ := f.ask(limited(), q, "", end)
		if code != http.StatusBadRequest || code2 != code || body != whole || !strings.Contains(body, "maximum") {
			t.Fatalf("over the series limit from runs: %d %.300s\nheld whole: %d %.300s", code, body, code2, whole)
		}
	})
}

// An aggregation over a busy sum (identityLeafFold.outer) folds the sum's groups again as the answer is built: from
// runs as from the groups held whole, to the byte, each answer series named by the labels its groups hold, and the
// series limit held on the answer's own series, not on the sum's groups.
//
// conformance: semantics/logfmt-identity-without-busy-nested-range
func TestLogfmtIdentityNestedFoldRunsAnswerAsHeldGroups(t *testing.T) {
	distinct := int64(identityWithoutLineCeiling + 5)
	line := func(k int64) string {
		if k%7 == 0 {
			return ""
		}
		return fmt.Sprintf("id=%d path=/p%d", k%distinct, k%3)
	}
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	held := identityFoldRunBytes
	t.Cleanup(func() { identityFoldRunBytes = held })
	limited := func(f *foldHoursFixture, limit int) *Proxy {
		p, err := New(Config{BackendURL: f.front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
			LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: limit,
			QueryRangeFreshness: 10 * time.Minute, QueryRangeHistoryCacheTTL: 24 * time.Hour,
			QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { closeTestProxy(p) })
		return p
	}
	for _, q := range []string{
		`count by (path) (sum without (app) (count_over_time({app="a"} | logfmt [5m])))`,
		`max by (path) (sum without (app) (bytes_rate({app="a"} | logfmt [5m])))`,
	} {
		t.Run(q, func(t *testing.T) {
			windows := []time.Time{end, end, end.Add(3 * time.Minute)}
			// A limit of 20 is below the sum's groups (about 65 an hour) and above the answer's 4 series.
			answers := func(runBytes int) ([]string, float64) {
				identityFoldRunBytes = runBytes
				f := newFoldHoursFixture(t, line, distinct)
				p := limited(f, 20)
				var out []string
				for _, at := range windows {
					code, body, _ := f.ask(p, q, "", at)
					if code != http.StatusOK || !strings.Contains(body, `"path":"/p2"`) || strings.Contains(body, `"id":"`) {
						t.Fatalf("runs of %d bytes at %v: %d %.300s", runBytes, at, code, body)
					}
					out = append(out, body)
				}
				return out, internalOperationCount(p, "identity_fold_runs", "written")
			}
			whole, wroteWhole := answers(held)
			inRuns, wrote := answers(4 << 10)
			if wroteWhole != 0 || wrote == 0 {
				t.Fatalf("runs written: %v with the default bound (want none), %v with 4 KiB (want some)", wroteWhole, wrote)
			}
			for i := range windows {
				if inRuns[i] != whole[i] {
					t.Fatalf("window %d: answered from runs\n%.400s\nheld whole:\n%.400s", i, inRuns[i], whole[i])
				}
			}
		})
	}
	t.Run("series limit on the answer's series", func(t *testing.T) {
		const q = `count by (path, id) (sum without (app) (count_over_time({app="a"} | logfmt [5m])))`
		f := newFoldHoursFixture(t, line, distinct)
		identityFoldRunBytes = 4 << 10
		code, body, _ := f.ask(limited(f, 20), q, "", end)
		identityFoldRunBytes = held
		code2, whole, _ := f.ask(limited(f, 20), q, "", end)
		if code != http.StatusBadRequest || code2 != code || body != whole || !strings.Contains(body, "maximum") {
			t.Fatalf("over the series limit from runs: %d %.300s\nheld whole: %d %.300s", code, body, code2, whole)
		}
	})
}

// The runs merge a group named in several runs into one, its buckets added in time order.
func TestIdentityFoldRunsMergeGroups(t *testing.T) {
	r := &identityFoldRuns{bytesFunc: true}
	s := func(pairs ...int64) manualSeriesSamples {
		var out manualSeriesSamples
		for i := 0; i < len(pairs); i += 2 {
			out.Samples = append(out.Samples, rangeMetricSample{ts: pairs[i], value: float64(pairs[i+1])})
		}
		return out
	}
	for _, run := range []map[string]manualSeriesSamples{
		{"b": s(30, 1, 10, 2), "a": s(10, 5)},
		{"b": s(20, 4, 10, 3), "c": s(40, 1)},
		{"b": s(50, 6)},
	} {
		if err := r.writeRun(run); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	if err := r.merge(func(key []byte, e manualSeriesSamples) error {
		got = append(got, fmt.Sprintf("%s%v%v", key, e.Samples, e.PresentBuckets))
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := []string{"a[{10 5}][10]", "b[{10 5} {20 4} {30 1} {50 6}][10 20 30 50]", "c[{40 1}][40]"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("merged %v, want %v", got, want)
	}
	if n, err := r.count(); err != nil || n != 3 {
		t.Fatalf("count %d %v, want 3", n, err)
	}
	r.runs = append(r.runs, []byte("not s2"))
	if err := r.merge(func([]byte, manualSeriesSamples) error { return nil }); err == nil {
		t.Fatal("a corrupt run merged without an error")
	}
}

// A busy sum's window ending now, refreshed one step later and then off its grid (both moved onto the step grid by
// Loki's step alignment, as served), reads only the minutes past the kept buckets: one line read from the freshness
// horizon on, and the same few requests whatever the window's length. Without the alignment an off-grid window is a
// window of its own: its steps' windows cross the kept buckets, so it is read whole.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLogfmtIdentityWithoutLiveRefreshReadsTheFreshPart(t *testing.T) {
	distinct := int64(identityWithoutLineCeiling + 5)
	line := func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%distinct) }
	const q = `sum without (app) (count_over_time({app="a"} | logfmt [5m]))`
	now := time.Now().Truncate(time.Minute)
	f := newFoldHoursFixture(t, line, distinct)
	f.aligned = true
	p, err := New(Config{BackendURL: f.front.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: 100000,
		QueryRangeFreshness: 10 * time.Minute, QueryRangeHistoryCacheTTL: 24 * time.Hour,
		QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour, AlignQueriesWithStep: true})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestProxy(p) })
	f.ask(p, q, "", now)
	for _, step := range []struct {
		name string
		at   time.Time
	}{
		{"one step later", now.Add(time.Minute)},
		{"off the grid", now.Add(time.Minute + 3*time.Second)},
		{"one step later again", now.Add(2 * time.Minute)},
	} {
		code, _, reads := f.ask(p, q, "", step.at)
		horizon := step.at.Truncate(time.Minute).Add(-10*time.Minute - 2*time.Minute).UTC().Format("15:04")
		// At most 6 requests: the line read, its bound and hour counts and the stored-fields listing. Where the
		// window's settled steps are kept (an answer under the buffered bound), the fresh steps are not evaluated
		// apart: a tail of few lines takes the stats route, whose steps the line route's do not merge with.
		if code != http.StatusOK || len(reads) > 1 || len(reads) == 1 && reads[0][:5] < horizon || f.all > 6 {
			t.Fatalf("%s: %d, %d requests, line reads %v (want at most one, from %s on)\n  %s", step.name, code, f.all, reads, horizon, strings.Join(f.sent, "\n  "))
		}
	}
}

// Once the groups are written as runs, the series limit is held on every group named so far, written or held: the
// read stops at the group past the limit, not at the end, and a group a run holds already counts once.
func TestIdentityFoldRunsHoldTheSeriesLimitAcrossRuns(t *testing.T) {
	held := identityFoldRunBytes
	t.Cleanup(func() { identityFoldRunBytes = held })
	identityFoldRunBytes = 1 // every group is written as a run of its own
	level := withoutFoldLevel([]string{"pod"}, "sum")
	c := &logfmtIdentityLineCollector{ctx: context.Background(), limit: 5, prefold: &level, runsTo: &identityLeafFold{},
		buckets: []rangeMetricSample{{ts: 60, value: 1}}}
	add := func(id int) error {
		return c.addPrefolded(map[string]string{"id": strconv.Itoa(id), "pod": "p" + strconv.Itoa(id)}, 1)
	}
	for id := range 5 {
		if err := add(id); err != nil {
			t.Fatalf("group %d of 5: %v", id, err)
		}
	}
	if c.runs == nil || len(c.runs.runs) < 4 {
		t.Fatalf("runs written: %v, want one per group", c.runs)
	}
	if err := add(0); err != nil {
		t.Fatalf("a group a run holds named again: %v", err)
	}
	if err := add(5); err == nil || !strings.Contains(err.Error(), "maximum") {
		t.Fatalf("the sixth group under a limit of 5: %v, want the series limit error", err)
	}
}

// A counted verdict of a window's lines is read by every replica: a replica that never saw the query answers a moved
// window with no more reads of its lines than the one that did. A verdict no count gave (a leaf that
// failed) stays on its replica, and a value that names no verdict is none.
//
// conformance: semantics/logfmt-identity-without-busy-service, peer-cache-fleet-recovery
func TestLogfmtIdentityWithoutVerdictReachesPeers(t *testing.T) {
	distinct := int64(identityWithoutLineCeiling + 5)
	f := newFoldHoursFixture(t, func(k int64) string { return fmt.Sprintf("id=%d path=/x", k%distinct) }, distinct)
	owner := cache.New(time.Minute, 1000)
	t.Cleanup(owner.Close)
	server := cache.NewPeerCache(cache.PeerConfig{})
	t.Cleanup(server.Close)
	var pushes atomic.Int64
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			pushes.Add(1)
		}
		server.ServeHTTP(w, r, owner)
	}))
	t.Cleanup(peer.Close)
	replica := func(name string) *Proxy {
		pc := cache.NewPeerCache(cache.PeerConfig{SelfAddr: name + ":3100", DiscoveryType: "static", StaticPeers: strings.TrimPrefix(peer.URL, "http://"),
			Timeout: 5 * time.Second, WriteThrough: true, WriteThroughMinTTL: time.Second})
		t.Cleanup(pc.Close)
		p := f.proxy(true, 0)
		p.cache.SetL3(pc)
		return p
	}
	a, b := replica("a"), replica("b")
	q := `sum without (app) (count_over_time({app="a"} | logfmt [5m]))`
	end := time.Now().Add(-3 * time.Hour).Truncate(time.Hour)
	// The requests that read lines: the stored fields' listings (a proof each replica keeps for itself,
	// identityStoredHeldTTL) and the tenant's stream label names are listed apart.
	ask := func(p *Proxy, at time.Time) (string, int, string) {
		t.Helper()
		code, body, _ := f.ask(p, q, "", at)
		if code != http.StatusOK {
			t.Fatalf("%d %.300s", code, body)
		}
		read := 0
		for _, s := range f.sent {
			if !strings.Contains(s, "field_names ") {
				read++
			}
		}
		return body, read, strings.Join(f.sent, "\n  ")
	}
	ask(a, end)
	settle := func() { // until the owner took no push for a while
		t.Helper()
		last, since := int64(-1), time.Now()
		for deadline := time.Now().Add(10 * time.Second); last < 1 || time.Since(since) < 300*time.Millisecond; time.Sleep(10 * time.Millisecond) {
			if n := pushes.Load(); n != last {
				last, since = n, time.Now()
			}
			if time.Now().After(deadline) {
				t.Fatalf("the owner took %d pushes and never settled", last)
			}
		}
	}
	settle()
	_, own, _ := ask(a, end.Add(time.Minute))
	settle()
	body, made, sent := ask(b, end.Add(2*time.Minute))
	if made > own {
		t.Errorf("a replica that never saw the query read lines %d times for a window moved one step, the one that did %d:\n  %s", made, own, sent)
	}
	if alone, _, _ := ask(f.proxy(false, 0), end.Add(2*time.Minute)); body != alone {
		t.Errorf("answer from the peers' entries:\n%.300s\nasked alone:\n%.300s", body, alone)
	}

	ctx := context.Background()
	a.rememberIdentityWithoutHere("local", identityWithoutPast)
	a.rememberIdentityWithout(ctx, "shared", identityWithoutWithin)
	for deadline := time.Now().Add(5 * time.Second); b.identityWithoutVerdict(ctx, "shared") != identityWithoutWithin; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("a counted verdict did not reach the other replica")
		}
	}
	if got := b.identityWithoutVerdict(ctx, "local"); got != identityWithoutUnknown {
		t.Errorf("a verdict no count gave reached another replica: %d", got)
	}
	for _, v := range [][]byte{{0}, {3}, {}, {1, 2}} {
		b.cache.SetLocalOnlyWithTTL("bad", v, time.Minute)
		if got := b.identityWithoutVerdict(ctx, "bad"); got != identityWithoutUnknown {
			t.Errorf("value %v read as verdict %d", v, got)
		}
	}
}
