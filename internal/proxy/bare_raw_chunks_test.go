package proxy

import (
	"context"
	stdjson "encoding/json"
	"errors"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// quantile_over_time and rate_counter of a window whose raw read passes the buffered bound are read in time chunks:
// the answer is the raw evaluator's with room for every row, for series of many samples and for a series per line,
// also when the first chunk passes the bound and is read again smaller; past the series limit the answer is the raw
// evaluator's series-limit error; a step whose window alone passes the bound keeps the raw read's answer.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestBareRawChunks(t *testing.T) {
	rnd := rand.New(rand.NewSource(37))
	s := generateDynWindowScenario(rnd, "", "", "quantile_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, time.Minute
	s.start -= s.start % int64(s.step)
	s.end = s.start + int64(time.Hour)
	from, span := s.start-int64(s.window), s.end-s.start+int64(s.window)
	spread := func(n int, label func(i int) map[string]string) []vlemu.Row {
		var rows []vlemu.Row
		for i := 0; i < n; i++ {
			rows = append(rows, dynWindowRow(from+int64(i)*span/int64(n)+1, "a", "json", label(i), float64((i*7919)%101)))
		}
		return rows
	}
	fewSeries := spread(1500, func(i int) map[string]string { return map[string]string{"route": []string{"/x", "/y", "/z"}[i%3]} })
	perLine := spread(1200, func(i int) map[string]string { return map[string]string{"req": "r" + strconv.Itoa(i)} })
	target := func(q string) string {
		return "/loki/api/v1/query_range?" + url.Values{"query": {q}, "start": {strconv.FormatInt(s.start/1e9, 10)},
			"end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {"20"}}.Encode()
	}
	quantile := `quantile_over_time(0.9, {app="dw"} | json | unwrap amount [1m])`
	counter := `rate_counter({app="dw"} | json | unwrap amount [1m])`
	bound := func(n int) func(*Config) {
		return func(c *Config) {
			// A bounded write lets an answer past the buffered bound stream (answer_stream.go).
			c.ExecutionLimits.BackendMaxBufferedResponseBytes, c.StreamedAnswerWriteTimeout = n, 30*time.Second
		}
	}
	plain := func(h http.Handler) http.Handler { return h }
	for _, tc := range []struct {
		name  string
		rows  []vlemu.Row
		query string
		bound int
		limit int
		count string
	}{
		{"quantile, few series", fewSeries, quantile, 96 << 10, 1_000_000, "flipped " + rawChunked},
		{"rate_counter, few series", fewSeries, counter, 96 << 10, 1_000_000, "flipped " + rawChunked},
		// One point a series (range = step): the answer stays under the bound the raw rows pass.
		{"quantile, a series per line", perLine, strings.Replace(quantile, "[1m]", "[20s]", 1), 200 << 10, 1_000_000, "flipped " + rawChunked},
		{"first chunk past the bound", fewSeries, quantile, 24 << 10, 1_000_000, "flipped " + rawChunked},
		{"over the series limit", perLine, quantile, 160 << 10, 1_000, "flipped " + rawChunked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantCode, want, _ := rootRunWith(t, tc.rows, true, tc.limit, plain, target(tc.query), nil)
			gotCode, got, counts := rootRunWith(t, tc.rows, true, tc.limit, plain, target(tc.query), bound(tc.bound))
			if diff := raceAnswerDiff(got, want, "$"); gotCode != wantCode || diff != "" {
				t.Fatalf("answer %d, want (room for every row) %d: %s", gotCode, wantCode, diff)
			}
			if counts[tc.count] == 0 {
				t.Fatalf("not counted as %q: %v", tc.count, counts)
			}
		})
	}
	// A line Loki fails on in a late chunk (a value that is not a number, a line that is not JSON): the error answer the
	// raw evaluator gives with room for every row, status and text.
	late := func(row vlemu.Row) []vlemu.Row {
		rows := append([]vlemu.Row(nil), fewSeries...)
		row.TS, row.Stream = s.end-int64(5*time.Minute)+3, rows[0].Stream
		return append(rows, row)
	}
	for _, tc := range []struct {
		name string
		rows []vlemu.Row
	}{
		{"a value that is not a number", late(vlemu.Row{Labels: map[string]string{"route": "/x"}, Raw: "abc", Msg: `{"route":"/x","amount":"abc"}`})},
		{"a line that is not JSON", late(vlemu.Row{Labels: map[string]string{"route": "/x"}, Value: 1, Msg: `amount=1 route=/x`})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wantCode, want := rootRunBody(t, tc.rows, 1_000_000, target(quantile), nil)
			gotCode, got := rootRunBody(t, tc.rows, 1_000_000, target(quantile), bound(96<<10))
			if wantCode == http.StatusOK && gotCode == http.StatusOK {
				// Data answers compare as JSON (the encoders order the top-level keys differently); errors as text.
				var w, g any
				_ = stdjson.Unmarshal([]byte(want[strings.IndexByte(want, '\n')+1:]), &w)
				_ = stdjson.Unmarshal([]byte(got[strings.IndexByte(got, '\n')+1:]), &g)
				sortMatrix(w)
				sortMatrix(g)
				if diff := raceAnswerDiff(g, w, "$"); diff != "" {
					t.Fatalf("answer differs from the raw evaluator's: %s", diff)
				}
				return
			}
			if gotCode != wantCode || got != want {
				t.Fatalf("answer %d %.300s, want (room for every row) %d %.300s", gotCode, got, wantCode, want)
			}
			t.Logf("answer %d %.200s", gotCode, got)
		})
	}
	t.Run("series-limit text", func(t *testing.T) {
		wantCode, want := rootRunBody(t, perLine, 1_000, target(quantile), nil)
		gotCode, got := rootRunBody(t, perLine, 1_000, target(quantile), bound(160<<10))
		if gotCode != http.StatusBadRequest || gotCode != wantCode || got != want {
			t.Fatalf("answer %d %.300s, want (room for every row) %d %.300s", gotCode, got, wantCode, want)
		}
	})
	t.Run("a step past the bound", func(t *testing.T) {
		code, _, counts := rootRunWith(t, fewSeries, true, 1_000_000, plain, target(quantile), bound(2<<10))
		if code != http.StatusInternalServerError {
			t.Fatalf("answer %d, want the raw read's 500", code)
		}
		if counts["flipped "+rawChunked] != 0 {
			t.Fatalf("counted as served from chunks: %v", counts)
		}
	})
}

// The chunked read's own decisions: a read past the bound is read again a quarter as long, one step past it keeps
// the raw read's answer, a chunk's own error is the answer, and the next chunk fills half the bound.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRawChunksDecisions(t *testing.T) {
	tooLarge := errors.New("past the bound")
	other := errors.New("backend failed")
	for _, tc := range []struct {
		res         rawChunkResult
		verdict     string
		again, kept bool
	}{
		{rawChunkResult{first: 0, last: 3}, "", false, false},
		{rawChunkResult{first: 0, last: 3, err: tooLarge, over: true}, "", true, false},
		{rawChunkResult{first: 2, last: 2, err: tooLarge, over: true}, "too_large", false, false},
		{rawChunkResult{first: 0, last: 3, err: other}, "error", false, true},
	} {
		ch := &rawChunks{}
		verdict, again := ch.outcome(tc.res)
		if verdict != tc.verdict || again != tc.again || (ch.answerErr != nil) != tc.kept {
			t.Errorf("outcome(%v) = %q, %v (answer %v), want %q, %v", tc.res.err, verdict, again, ch.answerErr, tc.verdict, tc.again)
		}
	}
	ch := &rawChunks{n: 1000, bound: 1 << 20}
	if got := ch.nextSize(10, 1<<18); got != 20 {
		t.Errorf("nextSize after a quarter of the bound = %d, want 20", got)
	}
	if got := ch.nextSize(10, 0); got != 20 {
		t.Errorf("nextSize after an empty read = %d, want 20", got)
	}
	if got := ch.nextSize(900, 1); got != 1000 {
		t.Errorf("nextSize is not capped at the steps: %d", got)
	}
	// A request that keeps its first series (Logs Drilldown), a range of one step and another function are not chunked.
	p := &Proxy{}
	r := (&http.Request{}).WithContext(context.Background())
	if p.serveRawChunks(nil, r, time.Now(), "", bareParserMetricCompatSpec{funcName: "quantile_over_time"}, 0, 0, 1) {
		t.Error("a range of one step was chunked")
	}
	if p.serveRawChunks(nil, r, time.Now(), "", bareParserMetricCompatSpec{funcName: "avg_over_time"}, 0, 10, 1) {
		t.Error("avg_over_time was chunked")
	}
}

// rootRunBody is rootRunWith's request with the merge on, answering the status and the
// body as text (an error answer is text, not JSON).
func rootRunBody(t *testing.T, rows []vlemu.Row, seriesLimit int, target string, edit func(*Config)) (int, string) {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}
	backend := httptest.NewServer(emu.Handler())
	defer backend.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: seriesLimit}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	if edit != nil {
		edit(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	res := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "0"})
	return res.Code, res.Header().Get("Content-Type") + "\n" + res.Body.String()
}

// The merged chunks of an answer past the buffered bound stream the bytes the buffered encoder writes; an answer that
// fits is written whole; an error before the headers is answered as any error.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestWriteRawChunksStreams(t *testing.T) {
	merged := map[string]*rawChunkSeries{}
	for i := 0; i < 3000; i++ {
		m := map[string]string{"app": "a", "trace_id": "t" + strconv.Itoa(i)}
		merged[canonicalLabelsKey(m)] = &rawChunkSeries{metric: m, points: []rawChunkPoint{{tNS: int64(1_700_000_000+60*i) * 1e9, value: float64(i) / 7}}}
	}
	want, err := rawChunksMatrix(context.Background(), merged, math.MaxInt, nil)
	if err != nil {
		t.Fatal(err)
	}
	p := answerStreamProxy(t, true, 64<<10, Config{})
	rec := httptest.NewRecorder()
	ctx, w, finish := answerStreamRequest(p, &deadlineWriter{ResponseRecorder: rec}, nil)
	before := answerStreamsStarted.Load()
	status := p.writeRawChunks(ctx, w, merged)
	finish()
	if status != http.StatusOK || answerStreamsStarted.Load() != before+1 || rec.Body.String() != string(want) {
		t.Fatalf("status %d, streamed %d, %d bytes against %d", status, answerStreamsStarted.Load()-before, rec.Body.Len(), len(want))
	}
	small := map[string]*rawChunkSeries{"{}": {metric: map[string]string{}, points: []rawChunkPoint{{tNS: 1e9, value: 1}}}}
	rec = httptest.NewRecorder()
	if status := p.writeRawChunks(context.Background(), rec, small); status != http.StatusOK || !strings.Contains(rec.Body.String(), `"1"`) {
		t.Fatalf("small answer: %d %s", status, rec.Body.String())
	}
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	rec = httptest.NewRecorder()
	if status := p.writeRawChunks(canceled, rec, merged); status == http.StatusOK {
		t.Fatalf("a cancelled write answered %d", status)
	}
	// Past the bound without a stream (not armed): Loki's message-size answer.
	rec = httptest.NewRecorder()
	if status := p.writeRawChunks(context.Background(), rec, merged); status != http.StatusInternalServerError {
		t.Fatalf("an answer past the bound without a stream answered %d", status)
	}
}
