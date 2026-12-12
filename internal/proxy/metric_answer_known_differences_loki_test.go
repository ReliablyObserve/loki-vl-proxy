package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Known differences from Loki of large unwrap metric answers, held as recorded rows so that CI notices when one moves.
// The lines are those of a stack session: one stream {app="samples", env="bench"}, 250 routes in a logfmt line
// (`route=/rNNN v=<value>`), a line per route every 20 s, each route at its own second of the 20 s period. Loki's
// answers come from its engine (test/oracle/loki engine; LVP_RUN_ORACLES=1 records them again), kept as digests in
// testdata/loki_engine/metric_answer_known_differences.json. The proxy runs in front of the VictoriaLogs emulator.
//
// Each case is either equal to Loki (a control: the test fails when it differs) or a known difference, pinned to the
// proxy's answer today: the test fails when the proxy's answer changes, and says so when it now equals Loki (close the
// case named by the row).

const (
	knownDiffRecorded = "metric_answer_known_differences.json"
	knownDiffRoutes   = 250
	knownDiffStart    = int64(1_799_989_081)
	// 3 hours at a 1 s step: 10,800 points a series, under Loki's 11,000.
	knownDiffSpan3h  = int64(10_799)
	knownDiffSpan1h  = int64(3_600)
	knownDiffSpan15m = int64(900)
	knownDiffSel     = `{app="samples"} | logfmt`
)

// knownDiffDigest is what a row records of an answer: the label names of its series besides the digest of its points,
// and the start of an error text.
type knownDiffDigest struct {
	samples2072Digest
	Labels []string `json:"label_names,omitempty"`
	Error  string   `json:"error,omitempty"`
}

type knownDiffCase struct {
	id      string
	query   string
	span    int64 // 0: an instant query at the end of the 15m window
	cases   string
	known   *knownDiffDigest // nil: the proxy answers as Loki does
	because string
	// reads, when above 0, is how many reads of the lines (stats and row queries) a control makes: the request is
	// answered at its own step from one read, never read again at a coarser one.
	reads int
}

// knownDiffCases are the rows. A known row names its registry case and the proxy's answer today (status, series,
// samples, the SHA-256 of the points, the label names, the error text).
func knownDiffCases() []knownDiffCase {
	inner := "min_over_time(" + knownDiffSel + " | unwrap v [1m])"
	maxRange := "max_over_time(" + knownDiffSel + " | unwrap v [1m])"
	const seriesLimit = "maximum number of series (1000) reached for a single query; consider reducing qu"
	lineLabels := []string{"_msg", "app", "detected_level", "env", "service_name"}
	return []knownDiffCase{
		{id: "max-by-min-1h", query: "max by (route) (" + inner + ")", span: knownDiffSpan1h, cases: "control"},
		// Issue #2131: the folded answer (about 85 MB) passes -backend-max-buffered-response-bytes, so it streams; it was
		// answered at a 2 s step instead, half of Loki's points (semantics/max-by-unwrap-range-missing-points).
		{id: "max-by-min-3h", query: "max by (route) (" + inner + ")", span: knownDiffSpan3h, cases: "control", reads: 1},
		{id: "min-by-route-1h", query: inner + " by (route)", span: knownDiffSpan1h, cases: "control"},
		// The stack session answered this one 400 (the operand bound) where Loki answers 200; in front of the emulator
		// the proxy streams Loki's answer, so the row holds that and the stack's answer stays open in
		// semantics/max-by-unwrap-range-missing-points.
		{id: "min-by-route-3h", query: inner + " by (route)", span: knownDiffSpan3h, cases: "control", reads: 1},
		{id: "topk-15m", query: "topk(5, " + maxRange + ")", span: knownDiffSpan15m, cases: "semantics/unwrap-wrapper-line-series-identity-logfmt",
			because: "series named by the line (_msg): the series limit answers 400 where Loki answers 109 series",
			known:   &knownDiffDigest{samples2072Digest: samples2072Digest{Status: 400}, Error: seriesLimit}},
		{id: "topk-instant", query: "topk(5, " + maxRange + ")", cases: "semantics/unwrap-wrapper-line-series-identity-logfmt",
			because: "the five series are named by the line (_msg) where Loki names them by the route",
			known: &knownDiffDigest{samples2072Digest: samples2072Digest{Status: 200, Series: 5, Samples: 5,
				SHA256: "ea5789e550cd5fe060e90f4acca7dbfe230ee3f1f9cee3c16f00e2c595a5a136"}, Labels: lineLabels}},
		{id: "sort-desc-instant", query: "sort_desc(" + maxRange + ")", cases: "semantics/unwrap-wrapper-line-series-identity-logfmt",
			because: "a series per line (_msg), 750, where Loki answers a series per route, 250",
			known: &knownDiffDigest{samples2072Digest: samples2072Digest{Status: 200, Series: 750, Samples: 750,
				SHA256: "485f6ecbd52bf2ef95cd7a121ca747175d8b31f78597e00ba45a1bc42f277618"}, Labels: lineLabels}},
		{id: "label-replace-15m", query: `label_replace(` + inner + `, "r2", "$1", "route", "/(.*)")`, span: knownDiffSpan15m, cases: "semantics/unwrap-wrapper-line-series-identity-logfmt",
			because: "series named by the line (_msg): the series limit answers 400 where Loki answers 250 series",
			known:   &knownDiffDigest{samples2072Digest: samples2072Digest{Status: 400}, Error: seriesLimit}},
		{id: "sum-by-quantile-15m", query: "sum by (route) (quantile_over_time(0.5, " + knownDiffSel + " | unwrap v [1m]))", span: knownDiffSpan15m, cases: "semantics/unwrap-quantile-sum-by-group-quantile",
			because: "one series without the route (the quantile of all the lines) where Loki answers a series per route, 250",
			known: &knownDiffDigest{samples2072Digest: samples2072Digest{Status: 200, Series: 1, Samples: 901,
				SHA256: "df9d02d7368f054ea85909745d0591b85bffee5be4758da1ab1ffca23f8cccb7"}}},
	}
}

// knownDiffValue is the value of line i, the stack session's: sevenths, up to 17 significant digits, so the answers
// are as large as the stack's (no arithmetic is done on them: the rows pick, rank and copy values).
func knownDiffValue(i int) string {
	return strconv.FormatFloat(float64((i*7919)%100003)/7, 'f', -1, 64)
}

// knownDiffSet is the lines, over 4 hours ending 2 minutes after the 3h window (the stack session's geometry: its
// requests ended 2 minutes before the newest line), and the requests.
func knownDiffSet() (oraclerun.EngineDataSet, []vlemu.Row) {
	stream := oraclerun.EngineStream{Labels: map[string]string{"app": "samples", "env": "bench", "service_name": "samples", "detected_level": "unknown"}}
	var rows []vlemu.Row
	i := 0
	for at := knownDiffStart + knownDiffSpan3h + 120 - 4*3600; at < knownDiffStart+knownDiffSpan3h+120; at += 20 {
		for r := 0; r < knownDiffRoutes; r++ {
			ts := (at+int64(r%20))*int64(time.Second) + int64(r)
			route := fmt.Sprintf("/r%03d", r)
			v := knownDiffValue(i)
			i++
			line := "route=" + route + " v=" + v
			stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts, Line: line})
			value, _ := strconv.ParseFloat(v, 64)
			rows = append(rows, vlemu.Row{TS: ts, Stream: `{app="samples",env="bench",service_name="samples"}`, Labels: map[string]string{"route": route}, Value: value, Msg: line})
		}
	}
	sort.SliceStable(stream.Entries, func(a, b int) bool { return stream.Entries[a].TS < stream.Entries[b].TS })
	sort.SliceStable(rows, func(a, b int) bool { return rows[a].TS < rows[b].TS })
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{stream}}
	for _, c := range knownDiffCases() {
		set.Requests = append(set.Requests, knownDiffRequest(c))
	}
	return set, rows
}

func knownDiffRequest(c knownDiffCase) oraclerun.EngineRequest {
	end := (knownDiffStart + knownDiffSpan15m) * int64(time.Second)
	if c.span == 0 {
		return lokiMetricRequest(c.id, c.query, 0, end, 0)
	}
	start := knownDiffStart * int64(time.Second)
	return lokiMetricRequest(c.id, c.query, start, start+c.span*int64(time.Second), time.Second)
}

// digestKnownDiff is an answer's digest with its label names and the start of its error text.
func digestKnownDiff(t *testing.T, key string, status int, body []byte) knownDiffDigest {
	t.Helper()
	d := knownDiffDigest{samples2072Digest: digestSamples2072(t, key, status, body)}
	if status != http.StatusOK {
		var e struct {
			Error   string `json:"error"`
			Message string `json:"message"`
		}
		_ = json.Unmarshal(body, &e)
		text := e.Error
		if text == "" {
			text = e.Message
		}
		if text == "" {
			text = strings.TrimSpace(string(body))
		}
		if len(text) > 80 {
			text = text[:80]
		}
		d.Error = text
		return d
	}
	series, err := decodeLokiSeries(body)
	if err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for _, ls := range series.Labels {
		for n := range ls {
			names[n] = true
		}
	}
	for n := range names {
		d.Labels = append(d.Labels, n)
	}
	sort.Strings(d.Labels)
	return d
}

// knownDiffLoki is the recorded digest of Loki's answer to every request, recorded first with LVP_RUN_ORACLES=1.
func knownDiffLoki(t *testing.T, set oraclerun.EngineDataSet) map[string]knownDiffDigest {
	t.Helper()
	path := filepath.Join(lokiEngineDir(), knownDiffRecorded)
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]knownDiffDigest{}
		for _, req := range set.Requests {
			a := answers[req.ID]
			if a.Status != http.StatusOK {
				t.Fatalf("%s: Loki answered %d %s", req.ID, a.Status, a.Error)
			}
			out[req.ID] = digestKnownDiff(t, lokiEngineKey(set, req), a.Status, a.Body)
		}
		b, _ := json.MarshalIndent(out, "", "  ")
		if err := os.WriteFile(path, append(b, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v: record Loki's answers with LVP_RUN_ORACLES=1", err)
	}
	var out map[string]knownDiffDigest
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	for _, req := range set.Requests {
		if out[req.ID].Key != lokiEngineKey(set, req) {
			t.Fatalf("%s: %s was recorded for other lines or another request: record again with LVP_RUN_ORACLES=1", path, req.ID)
		}
	}
	return out
}

// TestMetricAnswerKnownDifferencesMatchRecorded holds every row: a control equals Loki's recorded answer, a known
// difference equals the proxy answer it names (and fails, naming the case to close, once it equals Loki's).
//
// conformance: semantics/max-by-unwrap-range-missing-points, semantics/unwrap-wrapper-line-series-identity-logfmt, semantics/unwrap-quantile-sum-by-group-quantile
func TestMetricAnswerKnownDifferencesMatchRecorded(t *testing.T) {
	// Two answers of 2.7 million points: about 12 s and 3 GB peak plain, 170 s and 6.5 GB under the race detector, so the
	// race shards skip it and CI's test collection (the report job, no race detector) runs it.
	if testing.Short() || raceDetectorEnabled {
		t.Skip("about 2.7 million samples")
	}
	set, rows := knownDiffSet()
	loki := knownDiffLoki(t, set)
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "v", Version: "v1.54.0"}
	backend := httptest.NewServer(emu.Handler())
	defer backend.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	// -http-write-timeout's default, the lifetime of a streamed answer.
	cfg.StreamedAnswerWriteTimeout = 120 * time.Second
	for i, c := range knownDiffCases() {
		t.Run(c.id, func(t *testing.T) {
			// A fresh proxy per row: no row answers from another's cache.
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
				t.Fatal(err)
			}
			req := set.Requests[i]
			path := "/loki/api/v1/query_range?"
			if req.Instant {
				path = "/loki/api/v1/query?"
			}
			// A served request: a streamed answer needs the connection's write deadline.
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			front := httptest.NewServer(mux)
			defer front.Close()
			hreq, _ := http.NewRequestWithContext(t.Context(), http.MethodGet, front.URL+path+req.Form, nil)
			hreq.Header.Set("X-Scope-OrgID", "0")
			emu.Mu.Lock()
			callsBefore := len(emu.Calls)
			emu.Mu.Unlock()
			resp, err := front.Client().Do(hreq)
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil {
				t.Fatal(err)
			}
			want := loki[c.id]
			got := digestKnownDiff(t, want.Key, resp.StatusCode, body)
			equal := got.samples2072Digest == want.samples2072Digest
			if c.known == nil {
				if !equal {
					t.Fatalf("proxy %+v, Loki %+v", got, want)
				}
				// Loki's answer as it is: no step raised, no warning.
				if adjusted := resp.Header.Get(stepAdjustedHeader); adjusted != "" || bytes.Contains(body, []byte(`"warnings"`)) {
					t.Fatalf("answered with a step adjustment %q or a warning: %.200s", adjusted, body)
				}
				if c.reads > 0 {
					if n := knownDiffReads(emu, callsBefore); n != c.reads {
						t.Fatalf("%d reads of the lines, want %d", n, c.reads)
					}
				}
				return
			}
			known := *c.known
			known.Key = want.Key
			switch {
			case equal:
				t.Fatalf("now equals Loki's answer (%d series, %d samples): close %s and make the row a control", want.Series, want.Samples, c.cases)
			case !knownDiffSame(got, known):
				t.Fatalf("the known difference (%s, %s) changed:\n got %+v\nwas %+v\nLoki %+v", c.cases, c.because, got, known, want)
			}
		})
	}
}

// knownDiffReads counts the reads of the lines (stats and row queries) the emulator received from call from on.
func knownDiffReads(emu *vlemu.Emulator, from int) int {
	emu.Mu.Lock()
	defer emu.Mu.Unlock()
	n := 0
	for _, c := range emu.Calls[from:] {
		switch c.Path {
		case "/select/logsql/query", "/select/logsql/stats_query", "/select/logsql/stats_query_range":
			n++
		}
	}
	return n
}

func knownDiffSame(a, b knownDiffDigest) bool {
	return a.samples2072Digest == b.samples2072Digest && strings.Join(a.Labels, ",") == strings.Join(b.Labels, ",") && a.Error == b.Error
}
