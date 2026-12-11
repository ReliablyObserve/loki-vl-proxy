package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// A vector aggregation the proxy folds over the series of a range function (count, min, max or avg by labels over a
// range function of a parser's labels, foldVectorAggregations) answers past -backend-max-buffered-response-bytes by
// streaming the folded groups, as Loki answers it: never a coarser step (the step layer's retry answered half of
// Loki's points at 3h and a 1 s step, issue #2131). The streamed answer is the bytes of the buffered one, the series
// limit is decided before the headers (Loki's error for a plain client; Logs Drilldown keeps its cap and warning,
// buffered), and an answer some code reads back (label_replace, a binary operand) stays buffered as before.
//
// Each row asks a proxy whose buffered bound the answer passes and one whose bound it fits under, over the same
// emulated lines; the second answer is the reference (the buffered fold, held to Loki by the recorded differentials).

const (
	foldStreamRoutes = 20
	foldStreamStart  = int64(1_799_989_081) // off the step grid of every step below
	foldStreamSpan   = int64(900)
	foldStreamBound  = 256 << 10
	foldStreamSel    = `{app="samples"} | logfmt`
)

// foldStreamRows: one stream, foldStreamRoutes routes in a logfmt line, a line per route every 20 s (each route at its
// own second), values of up to 17 significant digits.
func foldStreamRows() []vlemu.Row {
	var rows []vlemu.Row
	i := 0
	for at := foldStreamStart - 300; at < foldStreamStart+foldStreamSpan+60; at += 20 {
		for r := 0; r < foldStreamRoutes; r++ {
			ts := (at+int64(r%20))*int64(time.Second) + int64(r)
			route := fmt.Sprintf("/r%02d", r)
			v := strconv.FormatFloat(float64((i*7919)%100003)/7, 'f', -1, 64)
			i++
			value, _ := strconv.ParseFloat(v, 64)
			line := "route=" + route + " env=e" + strconv.Itoa(r%3) + " v=" + v
			rows = append(rows, vlemu.Row{TS: ts, Stream: `{app="samples",env="bench",service_name="samples"}`, Labels: map[string]string{"route": route, "env": "e" + strconv.Itoa(r%3)}, Value: value, Msg: line})
		}
	}
	return rows
}

type foldStreamAnswer struct {
	status   int
	body     []byte
	adjusted string
	streamed bool
}

// foldStreamAsk serves one request through a fresh proxy (bound: its buffered bound; limit: its series limit) in front
// of rows, as a client reads it.
func foldStreamAsk(t *testing.T, rows []vlemu.Row, bound, limit int, path string, form url.Values, headers map[string]string) foldStreamAnswer {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "v", Version: "v1.54.0"}
	backend := httptest.NewServer(emu.Handler())
	defer backend.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: limit}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	cfg.StreamedAnswerWriteTimeout = 60 * time.Second
	cfg.ExecutionLimits.BackendMaxBufferedResponseBytes = bound
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	front := httptest.NewServer(mux)
	defer front.Close()
	req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, front.URL+path+"?"+form.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "0")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	before := answerStreamsStarted.Load()
	resp, err := front.Client().Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	return foldStreamAnswer{status: resp.StatusCode, body: body, adjusted: resp.Header.Get(stepAdjustedHeader), streamed: answerStreamsStarted.Load() > before}
}

// conformance: semantics/max-by-unwrap-range-missing-points, loki_api_v1_query_range
func TestVectorAggregationFoldStreamsPastTheBound(t *testing.T) {
	rows := foldStreamRows()
	unwrap := func(fn string) string { return fn + "(" + foldStreamSel + " | unwrap v [1m])" }
	drilldown := map[string]string{"X-Query-Tags": "Source=grafana-lokiexplore-app"}
	type want uint8
	const (
		streams  want = iota + 1 // passes the bound, streamed, the reference's bytes
		buffered                 // not streamed, the reference's answer (an error or a capped answer)
		readBack                 // an answer code reads back: never streamed
	)
	for _, c := range []struct {
		name    string
		query   string
		step    string // "" an instant query
		limit   int
		headers map[string]string
		want    want
	}{
		{"max by min", "max by (route) (" + unwrap("min_over_time") + ")", "1", 0, nil, streams},
		{"min by max", "min by (route) (" + unwrap("max_over_time") + ")", "1", 0, nil, streams},
		{"avg by min", "avg by (route) (" + unwrap("min_over_time") + ")", "1", 0, nil, streams},
		{"count by max", "count by (route) (" + unwrap("max_over_time") + ")", "1", 0, nil, streams},
		{"max by count", "max by (route) (count_over_time(" + foldStreamSel + " [1m]))", "1", 0, nil, streams},
		{"max by avg", "max by (route) (" + unwrap("avg_over_time") + ")", "1", 0, nil, streams},
		{"max by two labels", "max by (route, env) (" + unwrap("min_over_time") + ")", "1", 0, nil, streams},
		{"two levels", "max by (route) (min by (route, env) (" + unwrap("min_over_time") + "))", "1", 0, nil, streams},
		{"step 2s", "max by (route) (" + unwrap("min_over_time") + ")", "2", 0, nil, streams},
		{"by none", "max (" + unwrap("min_over_time") + ")", "1", 0, nil, buffered},
		{"by env", "max by (env) (" + unwrap("min_over_time") + ")", "1", 0, nil, buffered},
		{"instant", "max by (route) (" + unwrap("min_over_time") + ")", "", 0, nil, buffered},
		{"series limit at", "max by (route) (" + unwrap("min_over_time") + ")", "1", foldStreamRoutes, nil, streams},
		{"series limit over", "max by (route) (" + unwrap("min_over_time") + ")", "1", foldStreamRoutes - 1, nil, buffered},
		// Logs Drilldown's answer is read back by its own writers (its series cap and warning, the chart cut), so it
		// never streams; past the bound it keeps the step layer's answer, as before.
		{"drilldown over limit", "max by (route) (" + unwrap("min_over_time") + ")", "1", foldStreamRoutes - 1, drilldown, readBack},
		{"drilldown under limit", "max by (route) (" + unwrap("min_over_time") + ")", "1", 0, drilldown, readBack},
		{"label_replace", `label_replace(max by (route) (` + unwrap("min_over_time") + `), "r2", "$1", "route", "/(.*)")`, "1", 0, nil, readBack},
		{"binary operand", "max by (route) (" + unwrap("min_over_time") + ") > 100", "1", 0, nil, readBack},
	} {
		t.Run(c.name, func(t *testing.T) {
			path, form := "/loki/api/v1/query_range", url.Values{"query": {c.query}}
			end := foldStreamStart + foldStreamSpan
			if c.step == "" {
				path = "/loki/api/v1/query"
				form.Set("time", strconv.FormatInt(end*int64(time.Second), 10))
			} else {
				form.Set("start", strconv.FormatInt(foldStreamStart*int64(time.Second), 10))
				form.Set("end", strconv.FormatInt(end*int64(time.Second), 10))
				form.Set("step", c.step)
			}
			ref := foldStreamAsk(t, rows, 64<<20, c.limit, path, form, c.headers)
			got := foldStreamAsk(t, rows, foldStreamBound, c.limit, path, form, c.headers)
			if ref.streamed || ref.adjusted != "" {
				t.Fatalf("the reference streamed (%v) or moved its step (%q)", ref.streamed, ref.adjusted)
			}
			if c.want == readBack {
				if got.streamed {
					t.Fatalf("an answer read back streamed (status %d)", got.status)
				}
				return
			}
			if got.adjusted != "" {
				t.Fatalf("answered at another step (%q): %.300s", got.adjusted, got.body)
			}
			if got.status != ref.status || !foldStreamSameAnswer(got.body, ref.body) {
				t.Fatalf("status %d, %d bytes; the buffered answer %d, %d bytes\n got %.300s\nwant %.300s", got.status, len(got.body), ref.status, len(ref.body), got.body, ref.body)
			}
			switch {
			case c.want == streams && (!got.streamed || len(got.body) <= foldStreamBound):
				t.Fatalf("an answer of %d bytes past the bound of %d was not streamed (streamed %v)", len(got.body), foldStreamBound, got.streamed)
			case c.want == buffered && got.streamed:
				t.Fatalf("an answer the series limit or its size keeps buffered streamed (status %d)", got.status)
			}
		})
	}
}

// foldStreamSameAnswer reports two answers with the same result (its bytes), result type, warnings and error; the
// query statistics (their timings) are not compared.
func foldStreamSameAnswer(a, b []byte) bool {
	type answer struct {
		Status   string   `json:"status"`
		Error    string   `json:"error"`
		Warnings []string `json:"warnings"`
		Data     struct {
			ResultType string          `json:"resultType"`
			Result     json.RawMessage `json:"result"`
		} `json:"data"`
	}
	var x, y answer
	if json.Unmarshal(a, &x) != nil || json.Unmarshal(b, &y) != nil {
		return bytes.Equal(a, b)
	}
	return x.Status == y.Status && x.Error == y.Error && slices.Equal(x.Warnings, y.Warnings) &&
		x.Data.ResultType == y.Data.ResultType && bytes.Equal(x.Data.Result, y.Data.Result)
}

// The streamed fold answers what the buffered fold answers over random windows, steps, functions, groupings and
// series limits (seeded): the same status, result and warnings, never a step adjustment, and streamed whenever the
// answer passes the bound and the series limit lets it.
//
// conformance: semantics/max-by-unwrap-range-missing-points
func TestVectorAggregationFoldStreamMatchesBufferedOnRandomWindows(t *testing.T) {
	rows := foldStreamRows()
	rng := rand.New(rand.NewSource(2131))
	outer := []string{"max", "min", "avg", "count"}
	inner := []string{"min_over_time", "max_over_time", "avg_over_time", "sum_over_time"}
	groupings := []string{"route", "route", "route, env", "env", ""}
	// A lower bound than the table's: more of the answers pass it, and the reads are chunked under it too.
	const bound = 64 << 10
	streamed := 0
	for i := 0; i < 24; i++ {
		query := fmt.Sprintf("%s by (%s) (%s(%s | unwrap v [%ds]))", outer[rng.Intn(len(outer))], groupings[rng.Intn(len(groupings))],
			inner[rng.Intn(len(inner))], foldStreamSel, 20+rng.Intn(100))
		start := foldStreamStart + int64(rng.Intn(120))
		end := start + 300 + int64(rng.Intn(int(foldStreamSpan-300)))
		step := 1 + rng.Intn(4)
		limit := 0
		if rng.Intn(3) == 0 {
			limit = foldStreamRoutes - 2 + rng.Intn(4)
		}
		form := url.Values{"query": {query}, "start": {strconv.FormatInt(start*int64(time.Second), 10)},
			"end": {strconv.FormatInt(end*int64(time.Second), 10)}, "step": {strconv.Itoa(step)}}
		t.Run(strconv.Itoa(i), func(t *testing.T) {
			ref := foldStreamAsk(t, rows, 64<<20, limit, "/loki/api/v1/query_range", form, nil)
			got := foldStreamAsk(t, rows, bound, limit, "/loki/api/v1/query_range", form, nil)
			if got.adjusted != "" || ref.adjusted != "" || ref.streamed {
				t.Fatalf("%s step %d: step adjusted %q/%q, reference streamed %v", query, step, got.adjusted, ref.adjusted, ref.streamed)
			}
			if got.status != ref.status || !foldStreamSameAnswer(got.body, ref.body) {
				t.Fatalf("%s [%d, %d] step %d limit %d: status %d, the buffered answer %d\n got %.300s\nwant %.300s", query, start, end, step, limit, got.status, ref.status, got.body, ref.body)
			}
			if over := len(ref.body) > bound && ref.status == http.StatusOK; over != got.streamed {
				t.Fatalf("%s: answer of %d bytes (bound %d) streamed %v", query, len(ref.body), bound, got.streamed)
			}
			if got.streamed {
				streamed++
			}
		})
	}
	if streamed == 0 {
		t.Fatal("no random answer passed the bound")
	}
	t.Logf("%d of 24 answers streamed", streamed)
}

// A folded answer under the bound is kept as before: the same request again reads nothing from VictoriaLogs (the
// arming the chunk writer now does changes no cached answer). One past the bound streams and is not kept, as no
// streamed answer is: the request again reads VictoriaLogs and answers the same bytes.
//
// conformance: semantics/max-by-unwrap-range-missing-points
func TestVectorAggregationFoldRepeatReads(t *testing.T) {
	rows := foldStreamRows()
	for _, c := range []struct {
		name, query string
		step        int
		kept        bool
	}{
		{"max by min, under the bound", "max by (route) (min_over_time(" + foldStreamSel + " | unwrap v [1m]))", 15, true},
		{"sum without, under the bound", "sum without (env) (max_over_time(" + foldStreamSel + " | unwrap v [1m]))", 15, true},
		{"max by two levels, under the bound", "max by (env) (max by (route, env) (min_over_time(" + foldStreamSel + " | unwrap v [1m])))", 15, true},
		{"max by min, past the bound", "max by (route) (min_over_time(" + foldStreamSel + " | unwrap v [1m]))", 1, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			emu := &vlemu.Emulator{T: t, Rows: rows, Field: "v", Version: "v1.54.0"}
			backend := httptest.NewServer(emu.Handler())
			defer backend.Close()
			cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
			cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
			cfg.StreamedAnswerWriteTimeout = 60 * time.Second
			cfg.ExecutionLimits.BackendMaxBufferedResponseBytes = foldStreamBound
			cfg.Cache = cache.New(time.Minute, 10000)
			defer cfg.Cache.Close()
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
				t.Fatal(err)
			}
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			front := httptest.NewServer(mux)
			defer front.Close()
			form := url.Values{"query": {c.query}, "start": {strconv.FormatInt(foldStreamStart*int64(time.Second), 10)},
				"end": {strconv.FormatInt((foldStreamStart+foldStreamSpan)*int64(time.Second), 10)}, "step": {strconv.Itoa(c.step)}}
			ask := func() ([]byte, int) {
				emu.Mu.Lock()
				from := len(emu.Calls)
				emu.Mu.Unlock()
				req, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, front.URL+"/loki/api/v1/query_range?"+form.Encode(), nil)
				req.Header.Set("X-Scope-OrgID", "0")
				resp, err := front.Client().Do(req)
				if err != nil {
					t.Fatal(err)
				}
				body, _ := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK || resp.Header.Get(stepAdjustedHeader) != "" {
					t.Fatalf("%d, step adjusted %q: %.300s", resp.StatusCode, resp.Header.Get(stepAdjustedHeader), body)
				}
				p.statsExtentStores.wait()
				return body, knownDiffReads(emu, from)
			}
			first, cold := ask()
			second, again := ask()
			if cold == 0 || !foldStreamSameAnswer(second, first) {
				t.Fatalf("cold reads %d; the repeat answered differently", cold)
			}
			if over := len(first) > foldStreamBound; over == c.kept {
				t.Fatalf("answer of %d bytes, bound %d: the row expects kept=%v", len(first), foldStreamBound, c.kept)
			}
			if c.kept && again != 0 || !c.kept && again == 0 {
				t.Fatalf("repeat read VictoriaLogs %d times (cold %d); kept=%v", again, cold, c.kept)
			}
		})
	}
}
