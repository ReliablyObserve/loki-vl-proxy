package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricExtremaRejects(t *testing.T) {
	now := time.Unix(1798412405, 0)
	m := orderMetric{from: now, to: now, window: time.Hour, source: "app", value: "test", group: "tag", field: "ms", fn: "first"}
	base := metricExtremaRow{Time: "2026-12-27T23:00:00Z", Stream: `{app="test"}`, ID: "id", G: "Łódź", N: "65", Dup: "1", Invalid: "0", Lo: `{"_lvp_v":"42"}`, Hi: `{"_lvp_v":"2"}`}
	encode := func(rows ...metricExtremaRow) []byte {
		var b []byte
		for _, row := range rows {
			line, err := json.Marshal(row)
			if err != nil {
				t.Fatal(err)
			}
			b = append(append(b, line...), '\n')
		}
		return b
	}
	for fn, want := range map[string]float64{"first": 42, "last": 2} {
		m.fn = fn
		got := m.decodeExtrema(encode(base), 65, 64, 256)
		if got == nil || len(got.series) != 1 {
			t.Fatal("valid reduction rejected")
		}
		for _, series := range got.series {
			if series.Samples[0].value != want {
				t.Fatal(fn, series)
			}
		}
	}
	for name, change := range map[string]func(*metricExtremaRow){
		"partial":   func(r *metricExtremaRow) { r.N = "64" },
		"duplicate": func(r *metricExtremaRow) { r.Dup = "2" },
		"invalid":   func(r *metricExtremaRow) { r.Invalid = "1" },
		"source":    func(r *metricExtremaRow) { r.Stream = `{app="other"}` },
		"collision": func(r *metricExtremaRow) { r.Stream = `{app="test",tag="x"}` },
		"boundary":  func(r *metricExtremaRow) { r.Time = now.Add(-time.Hour).UTC().Format(time.RFC3339Nano) },
		"bad first": func(r *metricExtremaRow) { r.Lo = `{"_lvp_v":"-1"}` },
		"bad last":  func(r *metricExtremaRow) { r.Hi = "{}" },
	} {
		row := base
		change(&row)
		if m.decodeExtrema(encode(row), 65, 64, 256) != nil {
			t.Error(name)
		}
	}
	near := base
	near.Time = "2026-12-27T23:00:00.000000001Z"
	if m.decodeExtrema(encode(base, near), 130, 64, 256) != nil || m.decodeExtrema(encode(base), 65, 64, 1) != nil || m.extremaQuery("*", "seq", 4097, 64) != "" {
		t.Fatal("unsafe reduction")
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricExtremaAggregation(t *testing.T) {
	m := orderMetric{source: "app", field: "ms"}
	for _, group := range []string{"app", "tag"} {
		m.group = group
		q := m.extremaQuery(`{app="test"}`, "seq", 1024, 64)
		if strings.Count(q, "| extract_regexp ") != 1 || strings.Contains(q, "unpack_json") {
			t.Fatalf("expected one flat projection: %s", q)
		}
		for _, name := range []string{"seq", "ms", "tag"} {
			want := name != "tag" || group == "tag"
			for _, prefix := range []string{"p_", "_lvp_alt_"} {
				if strings.Contains(q, "(?P<"+prefix+name+">") != want {
					t.Fatalf("wrong capture for %s%s: %s", prefix, name, q)
				}
			}
		}
		if !strings.Contains(q, "NOT _lvp_valid:*") {
			t.Fatalf("missing bounded validation: %s", q)
		}
		if !strings.Contains(q, logsqlTwiceFilter([]string{`"seq":`})) || strings.Contains(q, "_msg:~") {
			t.Fatalf("expected literal duplicate checks: %s", q)
		}
		if group == "app" {
			if strings.Count(q, "| stats by") != 1 || !strings.Contains(q, "count_uniq(p_seq)") || m.validPositions(metricExtremaRow{N: "65", Positions: "64"}) {
				t.Fatalf("expected one exact distinct check: %s", q)
			}
		} else if strings.Count(q, "| stats by") != 1 || !strings.Contains(q, "| running_stats by (_time,p_seq) count() as _lvp_seen") || !strings.Contains(q, "max(_lvp_seen) as dup") || !strings.Contains(q, "count() if (_lvp_bad:*) as invalid") {
			t.Fatalf("must check across projected labels: %s", q)
		}
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricSharedExtrema(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 129, EmitStructuredMetadata: true})
	p.backendHeavyQueryMinRange = time.Minute
	synctest.Test(t, func(t *testing.T) {
		var counts, reads atomic.Int32
		var first atomic.Int32
		p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			text := r.FormValue("query")
			body := `{"rows":"130","newest":"2026-12-24T08:10:00Z"}`
			if strings.Contains(text, "count() as rows") {
				counts.Add(1)
			} else {
				reads.Add(1)
				at := time.Unix(1798090259, 0).UTC().Format(time.RFC3339Nano)
				row := metricExtremaRow{Time: at, Stream: `{app="api"}`, ID: "id", N: "130", Positions: "130", Invalid: "0", Lo: fmt.Sprintf(`{"_lvp_v":"%d"}`, first.Load()), Hi: `{"_lvp_v":"9"}`}
				if strings.Contains(text, "p_tag") {
					row.G = "x"
					row.Dup = "1"
					row.Positions = ""
				}
				b, _ := json.Marshal(row)
				body = string(b)
			}
			time.Sleep(time.Second)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
		})
		run := func(value int32, split string, wantCounts, wantReads int32) {
			first.Store(value)
			counts.Store(0)
			reads.Store(0)
			done := make(chan string, 2)
			for _, fn := range []string{"first", "last"} {
				go func() {
					r := tiedMetricRequest(fn)
					query := r.FormValue("query")
					if split == "tenant" {
						r.Header.Set("X-Scope-OrgID", fn)
						r = withOrgID(r)
					}
					if split == "tag" || split == "groups" && fn == "last" {
						query = strings.Replace(query, "by (app)", "by (tag)", 1)
					}
					w := httptest.NewRecorder()
					want := value
					if fn == "last" {
						want = 9
					}
					if !p.serveOrderMetric(w, r, query, true) || w.Code != 200 || !strings.Contains(w.Body.String(), fmt.Sprintf(`[1798090260,"%d"]`, want)) {
						done <- fn + " " + w.Body.String()
						return
					}
					done <- ""
				}()
			}
			a, b := <-done, <-done
			if a != "" || b != "" || counts.Load() != wantCounts || reads.Load() != wantReads {
				t.Fatalf("%s replies %q %q counts %d reads %d", split, a, b, counts.Load(), reads.Load())
			}
		}
		run(1, "app", 1, 1)
		run(4, "app", 1, 1)
		run(2, "tag", 1, 1)
		run(3, "groups", 1, 2)
		run(5, "tenant", 2, 2)
	})
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricExtremaReplacement(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 129, EmitStructuredMetadata: true})
	p.backendHeavyQueryMinRange = time.Minute
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		var reads atomic.Int32
		p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			body := `{"rows":"130"}`
			if !strings.Contains(r.FormValue("query"), "count() as rows") {
				n := reads.Add(1)
				if n == 1 {
					<-gate
				}
				row := metricExtremaRow{Time: time.Unix(1798090259, 0).UTC().Format(time.RFC3339Nano), Stream: `{app="api"}`, ID: "id", N: "130", Positions: "130", Invalid: "0", Lo: fmt.Sprintf(`{"_lvp_v":"%d"}`, n), Hi: `{"_lvp_v":"9"}`}
				b, _ := json.Marshal(row)
				body = string(b)
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
		})
		run := func() <-chan string {
			done := make(chan string, 1)
			go func() {
				r := tiedMetricRequest("first")
				w := httptest.NewRecorder()
				p.serveOrderMetric(w, r, r.FormValue("query"), true)
				done <- w.Body.String()
			}()
			synctest.Wait()
			return done
		}
		old := run()
		fresh := run()
		close(gate)
		a, b := <-old, <-fresh
		if reads.Load() != 2 || !strings.Contains(a, `[1798090260,"1"]`) || !strings.Contains(b, `[1798090260,"2"]`) {
			t.Fatalf("reused an earlier admission: %d reads, %q %q", reads.Load(), a, b)
		}
	})
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricExtremaWaiters(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 129, EmitStructuredMetadata: true})
	p.execLimits.BufferedBackendBodyBytes = 64
	synctest.Test(t, func(t *testing.T) {
		gate := make(chan struct{})
		var calls atomic.Int32
		input := strings.NewReader(strings.Repeat("x", 1024))
		p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
			calls.Add(1)
			select {
			case <-gate:
			case <-r.Context().Done():
				return nil, r.Context().Err()
			}
			return &http.Response{StatusCode: 200, Body: io.NopCloser(input), Header: make(http.Header)}, nil
		})
		batch := newExtremaBatch(130)
		run := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() {
				r := tiedMetricRequest("first").WithContext(ctx)
				m, ok := p.eligibleOrderMetric(r, r.FormValue("query"), true)
				if !ok {
					done <- errors.New("not eligible")
					return
				}
				_, err := m.reduceExtrema(p, r, url.Values{"query": {`{app="api"}`}}, p.orderObservation(m.selector, 65), batch)
				done <- err
			}()
			synctest.Wait()
			return done
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		leader := run(ctx)
		waiter := run(t.Context())
		cancel()
		if err := <-leader; !errors.Is(err, context.Canceled) {
			t.Fatalf("leader %v", err)
		}
		close(gate)
		if err := <-waiter; !errors.Is(err, errBodyTooLarge) {
			t.Fatalf("waiter %v", err)
		}
		if calls.Load() != 1 || input.Len() != 1024-65 {
			t.Fatalf("calls=%d bytes=%d", calls.Load(), 1024-input.Len())
		}
	})
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricOverflowHint(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 129, EmitStructuredMetadata: true, CompatCache: cache.New(time.Minute, 128)})
	p.backendHeavyQueryMinRange = time.Minute
	const stamp = "2026-12-24T05:30:00.000000001Z"
	var raw, counts, aggregates atomic.Int32
	var replacement atomic.Bool
	p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		q := r.FormValue("query")
		var b strings.Builder
		switch {
		case strings.Contains(q, "count() as rows"):
			counts.Add(1)
			fmt.Fprintf(&b, `{"rows":"66","newest":"%s"}`, stamp)
		case strings.Contains(q, "row_min("):
			v := aggregates.Add(1)
			n := "66"
			if replacement.Load() {
				n = "64"
			}
			row := metricExtremaRow{Time: stamp, Stream: `{app="api"}`, ID: "id", N: n, Positions: n, Invalid: "0", Lo: fmt.Sprintf(`{"_lvp_v":"%d"}`, v), Hi: `{"_lvp_v":"9"}`}
			if err := json.NewEncoder(&b).Encode(row); err != nil {
				return nil, err
			}
			if replacement.Load() {
				row.Time = "2026-12-24T05:29:00Z"
				row.N, row.Positions = "2", "2"
				if err := json.NewEncoder(&b).Encode(row); err != nil {
					return nil, err
				}
			}
		default:
			raw.Add(1)
			for i := range 66 {
				line := orderFixture("fixed", fmt.Sprintf(`{"ms":%d,"seq":%d}`, i+11, i+1))
				if replacement.Load() && i < 2 {
					line = strings.Replace(line, stamp, "2026-12-24T05:29:00Z", 1)
				}
				b.WriteString(line)
			}
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(b.String()))}, nil
	})
	check := func(tenant, control string, want, reads int32) {
		t.Helper()
		r := tiedMetricRequest("first")
		r.Header.Set("X-Scope-OrgID", tenant)
		r.Header.Set("Cache-Control", control)
		r = withOrgID(r)
		w := httptest.NewRecorder()
		before := raw.Load()
		if !p.serveOrderMetric(w, r, r.FormValue("query"), true) || w.Code != 200 || !strings.Contains(w.Body.String(), fmt.Sprintf(`[1798090260,"%d"]`, want)) || raw.Load()-before != reads {
			t.Fatalf("want %d raw=%d, got %s raw=%d count=%d aggregate=%d", want, reads, w.Body.String(), raw.Load()-before, counts.Load(), aggregates.Load())
		}
	}
	check("a", "", 1, 1)
	check("a", "", 2, 0)
	check("a", "no-cache", 3, 1)
	check("b", "", 4, 1)
	p.answerEpochs.bump("a")
	check("a", "", 5, 1)
	restore := cache.AdvanceClockForTesting(2 * time.Second)
	defer restore()
	check("a", "", 6, 1)
	replacement.Store(true)
	check("a", "", 11, 1)
	if counts.Load() != 7 || aggregates.Load() != 7 {
		t.Fatalf("counts=%d aggregates=%d", counts.Load(), aggregates.Load())
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricBoundedRecount(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://backend", LogOrderHistory: true, LogOrderJSONField: "seq", LogOrderHistoryMaxPages: 129, EmitStructuredMetadata: true, CompatCache: cache.New(time.Minute, 128)})
	p.backendHeavyQueryMinRange = time.Minute
	const stamp = "2026-12-24T05:30:00.000000001Z"
	p.rangeMetricRowLimit = 135
	var calls int
	var seen, n string
	p.client.Transport = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls++
		text := r.FormValue("query")
		var b strings.Builder
		switch {
		case strings.Contains(text, "count() as rows"):
			fmt.Fprintf(&b, `{"rows":"%s","newest":"%s"}`, n, stamp)
		case strings.Contains(text, "row_min("):
			v := calls
			total := ""
			if strings.Contains(text, "total_stats") {
				if !strings.Contains(text, " | limit 131 |") {
					return nil, fmt.Errorf("unbounded query %s", text)
				}
				total = seen
				if total != "130" {
					v = 999
				}
			}
			fmt.Fprintf(&b, `{"_time":"%s","_stream":"{app=\"api\"}","_stream_id":"id","n":"%s","positions":"%s","invalid":"0","lo":"{\"_lvp_v\":\"%d\"}","hi":"{\"_lvp_v\":\"9\"}","seen":"%s"}`, stamp, n, n, v, total)
		default:
			return nil, fmt.Errorf("unexpected raw read %s", text)
		}
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(b.String()))}, nil
	})
	check := func(total, rows, control string, want int) {
		t.Helper()
		n, seen, calls = rows, total, 0
		r := tiedMetricRequest("first")
		r.Header.Set("Cache-Control", control)
		w := httptest.NewRecorder()
		if !p.serveOrderMetric(w, r, r.FormValue("query"), true) || w.Code != 200 || calls != want || !strings.Contains(w.Body.String(), fmt.Sprintf(`[1798090260,"%d"]`, want)) {
			t.Fatalf("rows %s reported %s calls %d want %d response %s", rows, total, calls, want, w.Body)
		}
	}
	check("", "130", "", 2)
	check("130", "130", "", 1)
	check("", "130", "no-cache", 2)
	check("", "130", "", 3)
	check("131", "130", "", 3)
	// Even if VL reports the previous total, the decoded sum must
	// independently agree. Including the sentinel forces normal admission.
	check("130", "131", "", 3)
	p.answerEpochs.bump("")
	check("", "130", "", 2)
	check("131", "131", "", 3)
	p.answerEpochs.bump("")
	check("", "130", "", 2)
	restore := cache.AdvanceClockForTesting(2 * time.Second)
	defer restore()
	check("", "130", "", 2)
	// A late burst exceeds admission. The bounded aggregate cannot
	// supply the exact refusal count, so compare with a cold read.
	n, seen = "160", "131"
	var body string
	for _, want := range []int{2, 1, 1} {
		calls = 0
		r := tiedMetricRequest("first")
		w := httptest.NewRecorder()
		if !p.serveOrderMetric(w, r, r.FormValue("query"), true) || w.Code != 400 || calls != want || w.Body.Len() == 0 || body != "" && body != w.Body.String() {
			t.Fatalf("refusal %d calls %d want %d: %s vs %s", w.Code, calls, want, w.Body, body)
		}
		if body != "" {
			p.answerEpochs.bump("")
		}
		body = w.Body.String()
	}
}
