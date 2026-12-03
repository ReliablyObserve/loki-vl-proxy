package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// firstStepRow is a line the `| json` parser rejects (not a JSON object), of
// the stream pod=<pod>.
type firstStepRow struct {
	at  time.Time
	pod string
}

// firstStepStub is a fake VictoriaLogs for the unparsed-line lookups: `| limit
// 1` answers the row of the window pick chooses (VictoriaLogs returns the first
// row it reaches, any row of the window), `| first 1 by (_time)` the earliest.
// Every line is one the parser rejects.
type firstStepStub struct {
	rows []firstStepRow
	pick func(n int) int
	// fail, when set, answers 503 to the requests it returns true for (by
	// request index, from 0).
	fail func(i int) bool
	mu   sync.Mutex
	seen []string
}

func (s *firstStepStub) server(t testing.TB) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		query := r.Form.Get("query")
		start, err1 := time.Parse(time.RFC3339Nano, r.Form.Get("start"))
		end, err2 := time.Parse(time.RFC3339Nano, r.Form.Get("end"))
		if r.URL.Path != "/select/logsql/query" || err1 != nil || err2 != nil {
			t.Errorf("unexpected request %s %q", r.URL.Path, r.Form.Encode())
			http.Error(w, "unexpected", http.StatusBadRequest)
			return
		}
		earliest := strings.HasSuffix(query, " | first 1 by (_time)")
		if !earliest && !strings.HasSuffix(query, " | limit 1") {
			t.Errorf("unexpected lookup %q", query)
		}
		s.mu.Lock()
		index := len(s.seen)
		s.seen = append(s.seen, fmt.Sprintf("%s %s %s", query[strings.LastIndex(query, "|")+2:], r.Form.Get("start"), r.Form.Get("end")))
		s.mu.Unlock()
		if s.fail != nil && s.fail(index) {
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
			return
		}
		var in []firstStepRow
		for _, row := range s.rows {
			if !row.at.Before(start) && row.at.Before(end) {
				in = append(in, row)
			}
		}
		if len(in) == 0 {
			return
		}
		chosen := in[s.pick(len(in))]
		if earliest {
			chosen = in[0]
			for _, row := range in {
				if row.at.Before(chosen.at) {
					chosen = row
				}
			}
		}
		line, _ := json.Marshal(map[string]string{
			"_time": chosen.at.UTC().Format(time.RFC3339Nano), "_stream": `{app="a",pod="` + chosen.pod + `"}`,
			"_msg": "level=info msg=plain", "app": "a", "pod": chosen.pod,
		})
		w.Header().Set("Content-Type", "application/x-ndjson")
		_, _ = w.Write(append(line, '\n'))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func (s *firstStepStub) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.seen
	s.seen = nil
	return out
}

var firstStepPodRE = regexp.MustCompile(`pod="([^"]*)"`)

// firstStepError runs the row evaluator's unparsed-line check of rate(... | json [window]) over [start, end] and
// returns the pod its pipeline error names ("" for no error).
func firstStepError(t testing.TB, p *Proxy, start, end time.Time, step, window time.Duration) string {
	t.Helper()
	plan, ok := compileOrderedJSONMetric(fmt.Sprintf(`sum by (level) (rate({app="a"} | json [%ds]))`, int(window/time.Second)))
	if !ok {
		t.Fatal("the query does not compile to an ordered JSON plan")
	}
	ctx := context.WithValue(context.Background(), orgIDKey, "team-a")
	base, err := p.translateQueryWithContext(ctx, plan.statsQuery())
	if err != nil {
		t.Fatal(err)
	}
	pipelineErr, err := p.unparsedLinePipelineError(ctx, plan, base+plan.levelRestriction(), start, end, step)
	if err != nil {
		t.Fatal(err)
	}
	if pipelineErr == nil {
		return ""
	}
	text := pipelineErr.Error()
	if !strings.HasPrefix(text, "pipeline error: 'JSONParserErr' for series: '{") || !strings.Contains(text, `__error__="JSONParserErr"`) {
		t.Fatalf("not Loki's JSON parser error: %q", text)
	}
	m := firstStepPodRE.FindStringSubmatch(text)
	if m == nil {
		t.Fatalf("no pod in %q", text)
	}
	return m[1]
}

// lokiFirstStepPods is what LogQL's range evaluation means for these rows: the
// steps start, start+step, ... up to end each read the lines of (t-window, t];
// the query fails at the first step that reads a line the parser rejects and
// names one series of that step (which one is Loki's random choice:
// quality/pipeline-error-series-chosen-at-random). Returns that step's pods, nil
// when no step reads a line.
func lokiFirstStepPods(rows []firstStepRow, start, end time.Time, step, window time.Duration) map[string]bool {
	for at := start; !at.After(end); at = at.Add(step) {
		pods := map[string]bool{}
		for _, row := range rows {
			if row.at.After(at.Add(-window)) && !row.at.After(at) {
				pods[row.pod] = true
			}
		}
		if len(pods) > 0 {
			return pods
		}
	}
	return nil
}

// Loki names a series of its first failing step. VictoriaLogs' `limit 1` row
// is any row of the window; when it lies after the first step's window, the
// error names a row of the first step's window, or else the earliest row up to
// the found one, and that row is remembered: a repeat asks nothing.
//
// conformance: quality/pipeline-error-series-chosen-at-random, json-metric-unparsed-line-lookup-once
func TestOrderedJSONUnparsedLine_ErrorNamesTheFirstFailingStep(t *testing.T) {
	quietProxyLog(t)
	start := time.Date(2026, 12, 3, 15, 0, 0, 0, time.UTC)
	end, step, window := start.Add(time.Hour), 5*time.Second, 5*time.Minute
	rows := []firstStepRow{
		{start.Add(-4 * time.Minute), "first"},
		{start.Add(30 * time.Minute), "later"},
		{start.Add(50 * time.Minute), "last"},
	}
	lastRow := func(n int) int { return n - 1 }
	stub := &firstStepStub{rows: rows, pick: lastRow}
	p := newCompatTestProxy(t, stub.server(t).URL)
	if got := firstStepError(t, p, start, end, step, window); got != "first" {
		t.Fatalf("the error names %q, want the first failing step's series %q", got, "first")
	}
	got := stub.take()
	from := start.Add(-window).Add(time.Nanosecond).Format(time.RFC3339Nano)
	want := []string{
		"limit 1 " + from + " " + end.Add(time.Nanosecond).Format(time.RFC3339Nano),
		"limit 1 " + from + " " + start.Add(time.Nanosecond).Format(time.RFC3339Nano),
	}
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("requests:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got := firstStepError(t, p, start, end, step, window); got != "first" {
		t.Fatalf("the repeat names %q", got)
	}
	if got := stub.take(); len(got) != 0 {
		t.Fatalf("the repeat asked VictoriaLogs again: %q", got)
	}

	// No row in the first step's window: the earliest row up to the found one, which lies in the first step that
	// holds one.
	late := []firstStepRow{{start.Add(10*time.Minute + time.Second), "first"}, {start.Add(12 * time.Minute), "second"}, {start.Add(50 * time.Minute), "last"}}
	stub = &firstStepStub{rows: late, pick: lastRow}
	p = newCompatTestProxy(t, stub.server(t).URL)
	if got := firstStepError(t, p, start, end, step, window); got != "first" {
		t.Fatalf("the error names %q, want %q", got, "first")
	}
	want = append(want, "first 1 by (_time) "+from+" "+late[2].at.Add(time.Nanosecond).Format(time.RFC3339Nano))
	if got := stub.take(); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("requests:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	if got := firstStepError(t, p, start, end, step, window); got != "first" || len(stub.take()) != 0 {
		t.Fatalf("the repeat names %q or asks VictoriaLogs again", got)
	}

	// A row of the first step's window needs no second lookup.
	stub = &firstStepStub{rows: rows, pick: func(int) int { return 0 }}
	p = newCompatTestProxy(t, stub.server(t).URL)
	if got := firstStepError(t, p, start, end, step, window); got != "first" {
		t.Fatalf("the error names %q", got)
	}
	if got := stub.take(); len(got) != 1 || !strings.HasPrefix(got[0], "limit 1 ") {
		t.Fatalf("a row of the first window sent %q, want the one lookup", got)
	}

	// No line in the evaluated window: no error, one lookup.
	stub = &firstStepStub{rows: []firstStepRow{{end.Add(time.Minute), "after"}}, pick: lastRow}
	p = newCompatTestProxy(t, stub.server(t).URL)
	if got := firstStepError(t, p, start, end, step, window); got != "" {
		t.Fatalf("a window without such a line names %q", got)
	}
	if got := stub.take(); len(got) != 1 {
		t.Fatalf("a clean window sent %q, want the one lookup", got)
	}
}

// FuzzUnparsedLineErrorNamesFirstStepSeries holds the named series to LogQL's
// meaning over random rows, windows, steps and `limit 1` choices: it is always a
// series of the first step that reads a rejected line, and there is an error
// exactly when some step reads one.
//
// conformance: quality/pipeline-error-series-chosen-at-random
func FuzzUnparsedLineErrorNamesFirstStepSeries(f *testing.F) {
	f.Add(int64(1), uint8(12), uint8(5), uint8(60), uint16(3600))
	f.Add(int64(2), uint8(3), uint8(60), uint8(60), uint16(600))
	f.Add(int64(3), uint8(40), uint8(1), uint8(5), uint16(120))
	f.Add(int64(4), uint8(1), uint8(30), uint8(20), uint16(900))
	f.Add(int64(5), uint8(0), uint8(10), uint8(10), uint16(60))
	f.Fuzz(func(t *testing.T, seed int64, n uint8, stepS uint8, windowS uint8, spanS uint16) {
		if stepS == 0 || windowS == 0 || n > 64 {
			t.Skip()
		}
		quietProxyLog(t)
		rnd := rand.New(rand.NewSource(seed)) // #nosec G404 -- test data
		start := time.Date(2026, 12, 3, 15, 0, 0, 0, time.UTC)
		span, step, window := time.Duration(spanS)*time.Second, time.Duration(stepS)*time.Second, time.Duration(windowS)*time.Second
		end := start.Add(span)
		rows := make([]firstStepRow, 0, n)
		for i := 0; i < int(n); i++ {
			// From before the first window to after the end, on whole and odd nanoseconds.
			at := start.Add(-window - time.Minute + time.Duration(rnd.Int63n(int64(span+window+2*time.Minute)+1)))
			if rnd.Intn(3) == 0 {
				at = at.Truncate(time.Second)
			}
			rows = append(rows, firstStepRow{at, fmt.Sprintf("p%d", i)})
		}
		stub := &firstStepStub{rows: rows, pick: func(k int) int { return rnd.Intn(k) }}
		p := newCompatTestProxy(t, stub.server(t).URL)
		got := firstStepError(t, p, start, end, step, window)
		if step > window {
			// The lookup does not answer such a grid (lines may fall between windows).
			if got != "" {
				t.Fatalf("step wider than the window answered %q", got)
			}
			return
		}
		want := lokiFirstStepPods(rows, start, end, step, window)
		if (got == "") != (want == nil) || got != "" && !want[got] {
			t.Fatalf("named %q, Loki's first failing step holds %v", got, want)
		}
	})
}

// BenchmarkUnparsedLinePipelineError times the row evaluator's unparsed-line check against a local fake: a cold
// window each time (no remembered row), the found row in the first step's window (one lookup) or after it (the
// earliest-row lookup on top), and a repeat of one window (the remembered row).
func BenchmarkUnparsedLinePipelineError(b *testing.B) {
	start := time.Date(2026, 12, 3, 15, 0, 0, 0, time.UTC)
	step, window := 5*time.Second, 5*time.Minute
	var rows []firstStepRow
	for at := start.Add(-window); at.Before(start.Add(2 * time.Hour)); at = at.Add(10 * time.Second) {
		rows = append(rows, firstStepRow{at.Add(time.Nanosecond), "p" + at.Format("150405")})
	}
	for _, bc := range []struct {
		name   string
		pick   func(int) int
		repeat bool
	}{
		{"cold/row-in-first-window", func(int) int { return 0 }, false},
		{"cold/row-after-first-window", func(n int) int { return n - 1 }, false},
		{"repeat/row-after-first-window", func(n int) int { return n - 1 }, true},
	} {
		b.Run(bc.name, func(b *testing.B) {
			stub := &firstStepStub{rows: rows, pick: bc.pick}
			p, err := New(Config{BackendURL: stub.server(b).URL, Cache: cache.New(time.Minute, 1000), LogLevel: "error"})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				s := start
				if !bc.repeat {
					s = start.Add(time.Duration(i%600) * time.Second)
				}
				if firstStepError(b, p, s, s.Add(time.Hour), step, window) == "" {
					b.Fatal("no error")
				}
			}
		})
	}
}

// A failed first-window or earliest lookup fails the evaluation and leaves
// nothing remembered in the found row's place: the next request asks again
// and names a series of the first failing step.
func TestOrderedJSONUnparsedLine_FailedFirstStepLookupRemembersNothing(t *testing.T) {
	quietProxyLog(t)
	start := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	end := start.Add(time.Hour)
	step, window := time.Minute, 5*time.Minute
	for _, tc := range []struct {
		name string
		rows []firstStepRow
		fail int
	}{
		{"first-window probe", []firstStepRow{{start.Add(-time.Minute), "first"}, {start.Add(50 * time.Minute), "last"}}, 1},
		{"earliest lookup", []firstStepRow{{start.Add(10 * time.Minute), "first"}, {start.Add(50 * time.Minute), "last"}}, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failing := true
			stub := &firstStepStub{rows: tc.rows, pick: func(n int) int { return n - 1 }, fail: func(i int) bool { return failing && i == tc.fail }}
			p := newCompatTestProxy(t, stub.server(t).URL)
			plan, ok := compileOrderedJSONMetric(`sum by (level) (rate({app="a"} | json [300s]))`)
			if !ok {
				t.Fatal("the query does not compile to an ordered JSON plan")
			}
			ctx := context.WithValue(context.Background(), orgIDKey, "team-a")
			base, err := p.translateQueryWithContext(ctx, plan.statsQuery())
			if err != nil {
				t.Fatal(err)
			}
			if pipelineErr, err := p.unparsedLinePipelineError(ctx, plan, base+plan.levelRestriction(), start, end, step); err == nil {
				t.Fatalf("a failed lookup answered %v, want its error", pipelineErr)
			}
			if got := len(stub.take()); got != tc.fail+1 {
				t.Fatalf("%d requests, want %d", got, tc.fail+1)
			}
			failing = false
			if got := firstStepError(t, p, start, end, step, window); got != "first" {
				t.Fatalf("after the failure the error names %q, want %q", got, "first")
			}
		})
	}
}
