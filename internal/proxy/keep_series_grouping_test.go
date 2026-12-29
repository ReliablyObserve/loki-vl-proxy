package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// The rewrite of a range aggregation whose pipeline ends in a bare | keep:
// the shapes it groups by the kept labels and the ones it leaves alone.
// conformance: semantics/keep-leaves-labels-loki-drops
func TestKeepSeriesGrouping_Rewrite(t *testing.T) {
	for _, tc := range []struct{ in, want string }{
		// The case of the 2026-11-04 run: one series, count 1.
		{`count(rate({service_name="api-gateway"} | json | keep foo [5m]))`,
			`count(sum by (foo) (rate({service_name="api-gateway"} | json | keep foo[5m])))`},
		{`rate({app="x"} | keep namespace [5m])`, `sum by (namespace) (rate({app="x"} | keep namespace[5m]))`},
		{`count_over_time({app="x"} | logfmt | keep level, msg [1m])`, `sum by (level, msg) (count_over_time({app="x"} | logfmt | keep level, msg[1m]))`},
		{`bytes_over_time({app="x"} | keep a [1m])`, `sum by (a) (bytes_over_time({app="x"} | keep a[1m]))`},
		{`bytes_rate({app="x"} | keep a [1m])`, `sum by (a) (bytes_rate({app="x"} | keep a[1m]))`},
		// Stages after the keep that leave the labels alone.
		{`rate({app="x"} | json | keep a |= "x" | a="1" | line_format "{{.a}}" | decolorize [1m])`,
			`sum by (a) (rate({app="x"} | json | keep a |= "x" | a="1" | line_format "{{.a}}" | decolorize[1m]))`},
		// The last keep decides; an earlier one already removed its labels in the pipeline.
		{`rate({app="x"} | keep a, b | keep b [1m])`, `sum by (b) (rate({app="x"} | keep a, b | keep b[1m]))`},
		// Matcher keeps: the series are the labels every keep stage may leave, whose rejected values the plan blanks.
		{`rate({app="x"} | keep level="error" [1m])`, `sum by (level) (rate({app="x"} | keep level="error"[1m]))`},
		{`rate({app="x"} | keep level="error", a [1m])`, `sum by (a, level) (rate({app="x"} | keep level="error", a[1m]))`},
		{`rate({app="x"} | keep level="error", a | keep a [1m])`, `sum by (a) (rate({app="x"} | keep level="error", a | keep a[1m]))`},
		// Matchers on the labels derived on read group the series too: the plan blanks the derived fields.
		{`rate({app="x"} | keep service_name="a" [1m])`, `sum by (service_name) (rate({app="x"} | keep service_name="a"[1m]))`},
		{`rate({app="x"} | keep a, detected_level!="e" [1m])`, `sum by (a, detected_level) (rate({app="x"} | keep a, detected_level!="e"[1m]))`},
		// A label filter after a matcher keep adds no label.
		{`rate({app="x"} | keep level="error", a | a="1" [1m])`, `sum by (a, level) (rate({app="x"} | keep level="error", a | a="1"[1m]))`},
		// Both sides of a binary operation.
		{`rate({app="x"} | keep a [1m]) / rate({app="y"} | keep a [1m])`,
			`sum by (a) (rate({app="x"} | keep a[1m])) / sum by (a) (rate({app="y"} | keep a[1m]))`},
		// A ranking around it: handed on in the request's canonical spelling, which the translation reads (the tree
		// prints `sort (`, which it read as a phrase).
		{`sort(rate({app="x"} | json | keep a [1m]))`, `sort(sum by (a) (rate({app="x"} | json | keep a[1m])))`},
		{`topk(2, sum by (a) (rate({app="x"} | json | keep a, b [1m])))`,
			`topk(2,sum by (a) (sum by (a, b) (rate({app="x"} | json | keep a, b[1m]))))`},
	} {
		got, changed := keepSeriesGrouping(tc.in)
		if !changed || got != tc.want {
			t.Errorf("%s\n got: %s (changed=%v)\nwant: %s", tc.in, got, changed, tc.want)
		}
		// A child request of a rewritten query is not rewritten again.
		if again, changed := keepSeriesGrouping(got); changed {
			t.Errorf("%s: rewritten twice: %s", tc.in, again)
		}
	}
	for _, q := range []string{
		`{app="x"} | json | keep level`,                                 // a log query
		`rate({app="x"} | json [1m])`,                                   // no keep
		`rate({app="x"} | keep level="error" | json [1m])`,              // a parser after a conditional keep
		`rate({app="x"} | logfmt | keep level="e", a | a="1" [1m])`,     // a filter behind a parser and a matcher keep
		`rate({app="x"} | keep level="e", a | detected_level="e" [1m])`, // a filter on a derived label
		`rate({app="x"} | keep level="e", a | service_name="e" [1m])`,
		`rate({app="x"} | keep level="e", a | a>5 [1m])`, // a numeric filter may add __error__
		`sum(rate({app="x"} | keep level="e" [1m]))`,     // the total of every series
		`sum(rate({app="x"} | keep service_name="e" |= "a"[1m]))`,
		`rate({app="x"} | keep a | json [1m])`,                          // a parser after the keep adds labels
		`rate({app="x"} | keep a | label_format b="c" [1m])`,            // label_format adds one
		`rate({app="x"} | keep a | drop a [1m])`,                        // drop removes one
		`max_over_time({app="x"} | logfmt | keep a, n | unwrap n [1m])`, // an unwrap: its series also drop the unwrapped label
		`rate({app="x"} | logfmt | keep a, n | unwrap n [1m])`,
		`absent_over_time({app="x"} | keep a [1m])`, // labels from the selector
		// An error label the query reads: keep never removes it, so a
		// grouping by the kept labels would fold the markers into one series.
		`sum by(__error__)(rate({app="x"} | json | keep __error__ [5m]))`,
		`rate({app="x"} | json | keep level, __error__, __error_details__ [1m])`,
		`rate({app="x"} | json | keep __error__ [1m])`,
		`sum by (__error__) (rate({app="x"} | json | keep kind [5m]))`,
		`rate({app="x"} | json | keep foo | __error__!="" [5m])`,
		`rate({app="x"} | json | keep foo | drop __preserve_error__ [5m])`,
		`not a query (`,
		// A sum with no label of a count or a rate over an unpack adds up every series, at any depth.
		`sum(rate({app="x"} | unpack | keep a [1m]))`,
		`sort(sum(rate({app="x"} | unpack | keep a [1m])))`,
		`topk(1, sum by () (count_over_time({app="x"} | unpack | keep a [1m])))`,
		`sum(rate({app="x"} | unpack | keep a [1m])) * 2`,
	} {
		if got, changed := keepSeriesGrouping(q); changed || got != q {
			t.Errorf("%s: rewritten to %s", q, got)
		}
	}
}

// keepRows draws rows of three pods, half with a level stream label, whose
// lines are JSON or logfmt holding foo, level (colliding with the stream
// label or not) and other keys in random combinations.
func keepRows(rng *rand.Rand, s0 time.Time, n int, logfmt bool) []pushdownRow {
	rows := make([]pushdownRow, 0, n)
	pick := func(vs ...string) string { return vs[rng.Intn(len(vs))] }
	for i := 0; i < n; i++ {
		row := pushdownRow{ts: s0.Add(time.Duration(i) * 3 * time.Second), stream: map[string]string{"app": "api", "pod": pick("p1", "p2", "p3")}}
		// Under | logfmt the proxy reads a stream label a line's key shadows
		// from _stream with the tenant's stream label names
		// (plainStreamLabelNames), which it lists in the background; in this
		// emulation the proxy did not request that listing, so only JSON rows
		// carry the collision here.
		if !logfmt && rng.Intn(2) == 0 {
			row.stream["level"] = pick("info", "warn")
		}
		keys := map[string]string{"n": strconv.Itoa(i)}
		if rng.Intn(2) == 0 {
			keys["foo"] = pick("a", "b")
		}
		if rng.Intn(3) > 0 {
			keys["level"] = pick("info", "error")
		}
		names := make([]string, 0, len(keys))
		for k := range keys {
			names = append(names, k)
		}
		// Sorted before the shuffle, so a seed gives the same lines in every run (Loki's recorded answers are
		// keyed by the data).
		sort.Strings(names)
		rng.Shuffle(len(names), func(i, j int) { names[i], names[j] = names[j], names[i] })
		parts := make([]string, 0, len(names))
		for _, k := range names {
			if logfmt {
				parts = append(parts, k+"="+keys[k])
			} else {
				parts = append(parts, strconv.Quote(k)+":"+strconv.Quote(keys[k]))
			}
		}
		if logfmt {
			row.msg = strings.Join(parts, " ")
		} else {
			row.msg = "{" + strings.Join(parts, ",") + "}"
		}
		rows = append(rows, row)
	}
	return rows
}

// sameMatrixValues compares two decoded matrices, the values to the last bits
// a different summation order changes.
func sameMatrixValues(got, want map[string]map[int64]string) bool {
	if len(got) != len(want) {
		return false
	}
	for key, points := range want {
		if len(got[key]) != len(points) {
			return false
		}
		for ts, w := range points {
			g, ok := got[key][ts]
			if !ok {
				return false
			}
			gv, gerr := strconv.ParseFloat(g, 64)
			wv, werr := strconv.ParseFloat(w, 64)
			if gerr != nil || werr != nil || math.Abs(gv-wv) > 1e-9*math.Max(1, math.Abs(wv)) {
				return false
			}
		}
	}
	return true
}

// keepFakeVL serves the rows with VictoriaLogs semantics: the pipes before
// the first stats pipe as pushdownFakeVL runs them (unpack_json,
// unpack_logfmt, fields, extract_regexp from _stream, ...), the stats, math
// and stats pipes after it as vlemu.Emulator does, and every other request
// (raw rows, probes, field listings) by pushdownFakeVL. It counts the stats
// and raw-row requests.
type keepFakeVL struct {
	stats, raw atomic.Int32
	// span is the time range of the last stats request, in nanoseconds.
	span atomic.Int64
}

func newKeepFakeVL(t *testing.T, rows []pushdownRow) (*httptest.Server, *pushdownFakeVL, *keepFakeVL) {
	t.Helper()
	inner, fake := newPushdownFakeVL(t, rows, nil)
	t.Cleanup(inner.Close)
	target, _ := url.Parse(inner.URL)
	rest := httputil.NewSingleHostReverseProxy(target)
	counts := &keepFakeVL{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/stats_query_range", "/select/logsql/stats_query":
			counts.stats.Add(1)
			_ = r.ParseForm()
			if from, to, ok := fakeVLRequestRange(r); ok {
				counts.span.Store(to - from)
			}
			if testing.Verbose() {
				t.Logf("fake VL stats: %s", r.Form.Get("query"))
			}
			if strings.Contains(r.Form.Get("query"), ") if (") {
				// A split's conditional stats (a strict | json count): pushdownFakeVL
				// runs those as the split tests read them.
				body := r.PostForm.Encode()
				r.Body, r.ContentLength = io.NopCloser(strings.NewReader(body)), int64(len(body))
				rest.ServeHTTP(w, r)
				return
			}
			before, _, found := strings.Cut(r.Form.Get("query"), " | stats ")
			if !found {
				t.Errorf("fake VL: no stats pipe in %s", r.Form.Get("query"))
				return
			}
			emu := &vlemu.Emulator{T: t}
			for _, row := range rows {
				if values, kept := fake.applyPipes(t, before, row); kept {
					msg := values["_msg"]
					if msg == "" {
						msg = row.msg
					}
					emu.Rows = append(emu.Rows, vlemu.Row{TS: row.ts.UnixNano(), Stream: "", Labels: values, Msg: msg})
				}
			}
			emu.ServeStats(w, r)
		case "/select/logsql/query":
			counts.raw.Add(1)
			forwardWithBufferedBody(rest, w, r)
		default:
			forwardWithBufferedBody(rest, w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, fake, counts
}

// forwardWithBufferedBody hands r to next with its body read into memory first. Go's HTTP/1 server closes a
// request body once its handler starts the response, and the transport reads a forwarded body once more after
// its last byte (its EOF check). Under load that read can come after the backend behind next has answered: it
// fails, the transport closes the backend connection mid-answer, the reverse proxy aborts and the proxy under
// test reads a cut body (a 500 the test did not cause).
func forwardWithBufferedBody(next http.Handler, w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	r.Body, r.ContentLength = io.NopCloser(bytes.NewReader(body)), int64(len(body))
	next.ServeHTTP(w, r)
}

// fakeVLRequestRange is the start and end of a VictoriaLogs request.
func fakeVLRequestRange(r *http.Request) (int64, int64, bool) {
	parse := func(v string) (int64, bool) {
		if ts, err := time.Parse(time.RFC3339Nano, v); err == nil {
			return ts.UnixNano(), true
		}
		n, err := strconv.ParseInt(v, 10, 64)
		return n, err == nil
	}
	from, ok1 := parse(r.Form.Get("start"))
	to, ok2 := parse(r.Form.Get("end"))
	return from, to, ok1 && ok2
}

// A differential run of range aggregations over a pipeline ending in | keep:
// random rows (stream level or not, a body level colliding with it or not,
// foo present or absent) and random keep lists, parsers, functions and outer
// aggregations; every answer equals the Loki-semantics reference, in which
// the streams that keep the same labels are one series.
// conformance: semantics/keep-leaves-labels-loki-drops, loki_api_v1_query_range
func TestKeepSeriesGrouping_Differential(t *testing.T) {
	seeds, perSeed := 30, 10
	if testing.Short() {
		seeds = 8
	}
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(2*time.Minute), s0.Add(10*time.Minute)
	keeps := [][]string{{"foo"}, {"pod"}, {"level"}, {"foo", "pod"}, {"level", "foo"}, {"zzz"}, {"level_extracted"}, {"service_name"}}
	checked := 0
	for seed := int64(1); seed <= int64(seeds); seed++ {
		rng := rand.New(rand.NewSource(seed))
		parser := []string{"json", "logfmt", ""}[rng.Intn(3)]
		rows := keepRows(rng, s0, 220, parser == "logfmt")
		srv, fake, _ := newKeepFakeVL(t, rows)
		p := newFilterPushdownProxy(t, srv.URL)
		fake.stored = p.labelTranslator.ToVL
		seen := map[string]bool{}
		for q := 0; q < perSeed; q++ {
			keep := keeps[rng.Intn(len(keeps))]
			// Without a parser no line key is a label; logfmt rows hold no
			// collision, so level_extracted only has a meaning for JSON rows.
			if (parser == "" && keep[0] == "foo") || (parser != "json" && keep[0] == "level_extracted") {
				keep = []string{"pod"}
			}
			fn := []string{"count_over_time", "rate", "bytes_over_time"}[rng.Intn(3)]
			outer := []string{"", "sum", "count"}[rng.Intn(3)]
			if parser == "json" && outer != "" && slices.Contains(keep, "level") {
				// Under an outer fold a JSON keep is grouped in VictoriaLogs'
				// stats by the kept field, which holds the line's level where
				// a stream label of that name is shadowed
				// (semantics/stream-label-shadowed-after-json-parser).
				keep = []string{"foo", "pod"}
			}
			pipeline := ""
			if parser != "" {
				pipeline = " | " + parser
			}
			query := fmt.Sprintf(`%s({app="api"}%s | keep %s [1m])`, fn, pipeline, strings.Join(keep, ", "))
			if outer != "" {
				query = outer + "(" + query + ")"
			}
			if seen[query] {
				continue
			}
			seen[query] = true
			want := lokiPushdownMatrix(t, "keep_series_grouping", rows, query, start, end, time.Minute)
			params := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {"60"}}
			rec := httptest.NewRecorder()
			p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
			if rec.Code != http.StatusOK {
				t.Errorf("seed %d: %s: status %d: %s", seed, query, rec.Code, rec.Body)
				continue
			}
			if got := decodeExtractedMatrix(t, rec.Body.Bytes()); !sameMatrixValues(got, want) {
				t.Errorf("seed %d: %s\n got: %v\nwant: %v", seed, query, got, want)
			}
			checked++
		}
	}
	t.Logf("queries checked: %d", checked)
}

// The instant form of the 2026-11-04 case: count over a keep is the number of
// label sets the keep leaves (Loki 1 for a label no line has), on the query
// route too.
// conformance: semantics/keep-leaves-labels-loki-drops, loki_api_v1_query
func TestKeepSeriesGrouping_InstantCount(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	rows := keepRows(rand.New(rand.NewSource(3)), s0, 220, false)
	srv, fake, _ := newKeepFakeVL(t, rows)
	p := newFilterPushdownProxy(t, srv.URL)
	fake.stored = p.labelTranslator.ToVL
	at := s0.Add(6 * time.Minute)
	for _, keep := range []string{"zzz", "foo", "pod", "foo, pod"} {
		query := fmt.Sprintf(`count(rate({app="api"} | json | keep %s [5m]))`, keep)
		want := lokiPushdownMatrix(t, "keep_series_grouping_instant", rows, query, at, at, time.Minute)
		params := url.Values{"query": {query}, "time": {strconv.FormatInt(at.UnixNano(), 10)}}
		rec := httptest.NewRecorder()
		p.handleQuery(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query?"+params.Encode(), nil))
		var resp struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
					Value  []any             `json:"value"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil || rec.Code != http.StatusOK || len(resp.Data.Result) != 1 {
			t.Fatalf("%s: %d %s", query, rec.Code, rec.Body)
		}
		if got, w := resp.Data.Result[0].Value[1], want[canonicalLabelsKey(nil)][at.Unix()]; got != w || len(resp.Data.Result[0].Metric) != 0 {
			t.Errorf("%s: %v %v, want {} %s", query, resp.Data.Result[0].Metric, got, w)
		}
	}
}

// The answers of a keep query cached before the fix (level_extracted kept,
// one series per stream) are not served after it: the response keys and the
// log window fragments of a keep query carry the v3 namespace.
// conformance: semantics/keep-leaves-labels-loki-drops
func TestKeepSeriesGrouping_CacheKeysFenced(t *testing.T) {
	const query = `{namespace="prod"} | json | keep level`
	if got := keepMetadataProjectionResponseKeyVersion(query); got != "@keep-metadata-projection-v3:" {
		t.Fatalf("response key version %q", got)
	}
	lq, err := logqlpkg.ParseLogQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	stages := make([]string, 0, len(lq.Pipeline))
	for _, stage := range lq.Pipeline {
		stages = append(stages, stage.String())
	}
	if newLogQueryShape(query).fingerprint == logQueryShapeFingerprint(strings.Join(stages, "\n")) {
		t.Fatal("the window fragments of a keep query share the pre-fix fingerprint")
	}
	// Both pipelines carry the log cutoff fence. Only the keep pipeline
	// also needs the metadata projection fence, ahead of the common one.
	const plain = `{namespace="prod"} | logfmt`
	const cutoff = "@log-cutoff-v1:"
	if got, want := newLogQueryShape(plain).fingerprint, logQueryShapeFingerprint(cutoff+"| logfmt"); got != want {
		t.Fatalf("plain logfmt window fingerprint %q, want %q", got, want)
	}
	withKeep := plain + " | keep pod"
	want := logQueryShapeFingerprint("@keep-metadata-projection-v3:" + cutoff + "| logfmt\n| keep pod")
	if got := newLogQueryShape(withKeep).fingerprint; got != want {
		t.Fatalf("logfmt with keep window fingerprint %q, want %q", got, want)
	}
}

// FuzzKeepSeriesGrouping: any query either stays as it is or is rewritten to
// a query that parses and is not rewritten again.
func FuzzKeepSeriesGrouping(f *testing.F) {
	for _, seed := range []string{
		`count(rate({service_name="api-gateway"} | json | keep foo [5m]))`,
		`rate({app="x"} | keep a, b | keep b [1m]) / rate({app="y"} | keep a [1m])`,
		`sum by (a) (count_over_time({app="x"} | keep a [1m]))`,
		`rate({app="x"} | keep level="error" [1m])`,
		`{app="x"} | json | keep level`,
		`topk(2, bytes_rate({app="x"} | json | keep __error__ [1m]))`,
		`rate({app="x"} | keep a | a .b, c [1m])`,
		`rate({app="x"} | keep a | a .b "v" [1m])`,
		`rate({app="x"} | keep a | a .b c [1m])`,
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, query string) {
		out, changed := keepSeriesGrouping(query)
		if !changed {
			if out != query {
				t.Fatalf("unchanged query returned as %q", out)
			}
			return
		}
		if _, err := logqlpkg.Parse(out); err != nil {
			t.Fatalf("%q rewritten to %q, which does not parse: %v", query, out, err)
		}
		if again, changed := keepSeriesGrouping(out); changed {
			t.Fatalf("%q rewritten twice: %q then %q", query, out, again)
		}
	})
}

// White space around numbers, dots and names in the label filters after a keep: a query Loki rejects (a stage name
// followed by more of the stage, the fuzz input `| A, A | A .0000!`) is not parsed and so not rewritten, and a query
// Loki accepts, or the proxy keeps (a spaced dotted name), is rewritten to a query whose stages keep their tokens.
// conformance: semantics/stage-name-followed-by-more-of-stage, semantics/keep-leaves-labels-loki-drops
func TestKeepSeriesGrouping_StageSpacing(t *testing.T) {
	for _, q := range []string{
		"rAte({A=\"\"}|keep  A, A |A, A | A .0000![0y])   ",
		`rate({app="x"} | keep a | a, b [1m])`,
		`rate({app="x"} | keep a | a .5 [1m])`,
		`rate({app="x"} | keep a | a .0000! [1m])`,
		`rate({app="x"} | keep a | a :b [1m])`,
		`rate({app="x"} | keep a | a "v" [1m])`,
		`bytes_rate({app="x"} | keep a .5 [1m])`,
		`rate({app="x"} | drop b | keep a, b .c [1m])`,
	} {
		if _, err := logqlpkg.Parse(q); err == nil {
			t.Errorf("%q parses; Loki rejects it", q)
		}
		if out, changed := keepSeriesGrouping(q); changed || out != q {
			t.Errorf("%q rewritten to %q", q, out)
		}
	}
	for _, tc := range []struct{ in, want string }{
		{`rate({app="x"} | keep a | a > .5 [1m])`, `sum by (a) (rate({app="x"} | keep a | a>.5[1m]))`},
		{`rate({app="x"} | keep a , b | a > - .5 or b < .5KB [1m])`, `sum by (a, b) (rate({app="x"} | keep a, b | a>-.5 or b<.5KB[1m]))`},
		{`rate({app="x"} | keep a | a >= .5 , a <= 1 [1m])`, `sum by (a) (rate({app="x"} | keep a | a>=.5, a<=1[1m]))`},
		{`bytes_rate({app="x"} | drop b | keep a | a == .0000 [5m])`, `sum by (a) (bytes_rate({app="x"} | drop b | keep a | a==.0000[5m]))`},
		{`count_over_time({app="x"} | keep a | a = "v" , a != "w" [1m])`, `sum by (a) (count_over_time({app="x"} | keep a | a="v", a!="w"[1m]))`},
		// A dot after a stage name, spaced, is the proxy's dotted name (Loki rejects it): the dot keeps its space.
		{`rate({app="x"} | keep a | a .b, c [1m])`, `sum by (a) (rate({app="x"} | keep a | a .b, c[1m]))`},
		{`rate({app="x"} | keep a | a .b "v" [1m])`, `sum by (a) (rate({app="x"} | keep a | a .b"v"[1m]))`},
		{`rate({app="x"} | keep a | a .b .5 [1m])`, `sum by (a) (rate({app="x"} | keep a | a .b .5[1m]))`},
		{"rate({app=\"x\"} | keep a | custom . `p.q.` = `v` [1m])", "sum by (a) (rate({app=\"x\"} | keep a | custom .`p.q.`=`v`[1m]))"},
		// Operator characters that stand apart stay apart: `! >` written as `!>` read the pattern filter operator, and
		// the rewrite did not parse (the fuzz input `rAte({}|keep A|A .A! >[0])`).
		{`rAte({}|keep A|A .A! >[0])`, `sum by (A) (rate({} | keep A | A .A! >[0]))`},
		{`rate({app="x"} | keep A | A .A! > [1m])`, `sum by (A) (rate({app="x"} | keep A | A .A! >[1m]))`},
		{`rate({app="x"} | keep A | A .A! = "v" [1m])`, `sum by (A) (rate({app="x"} | keep A | A .A! ="v"[1m]))`},
		{`rate({app="x"} | keep A | A .A < = 1 [1m])`, `sum by (A) (rate({app="x"} | keep A | A .A< =1[1m]))`},
	} {
		got, changed := keepSeriesGrouping(tc.in)
		if !changed || got != tc.want {
			t.Errorf("%s\n got: %s (changed=%v)\nwant: %s", tc.in, got, changed, tc.want)
			continue
		}
		e, err := logqlpkg.Parse(got)
		if err != nil || e.String() != got {
			t.Errorf("%s: the rewrite %s does not read back: %v", tc.in, got, err)
		}
	}
}

// A Grafana range that moves keeps the settled-steps cache for a count over
// a JSON keep (bench/ab K3 `count(rate({...} | json | keep foo [5m]))`): the
// first request reads its window from VictoriaLogs stats, a repeat one step
// later reads only the new step, and both answer like Loki. Grouping it as
// `count(sum by (foo) (...))` sent it to the ordered JSON fold, which
// re-reads every row of the window on each repeat.
// conformance: semantics/keep-leaves-labels-loki-drops, loki_api_v1_query_range
func TestKeepSeriesGrouping_JSONFoldKeepsSettledSteps(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	rows := keepRows(rand.New(rand.NewSource(9)), s0, 600, false)
	srv, fake, counts := newKeepFakeVL(t, rows)
	c := cache.NewWithMaxBytes(time.Minute, 100000, 64<<20)
	t.Cleanup(c.Close)
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error", LabelStyle: LabelStyleUnderscores,
		QueryRangeExtentCache: true, QueryRangeExtentCacheTTL: time.Hour, QueryRangeFreshness: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	p.storeBackendVersion("v1.50.0", "v1.50.0")
	fake.stored = p.labelTranslator.ToVL
	const query = `count(rate({app="api"} | json | keep foo [5m]))`
	for i, shift := range []time.Duration{0, time.Minute, 2 * time.Minute} {
		start, end := s0.Add(6*time.Minute+shift), s0.Add(26*time.Minute+shift)
		want := lokiPushdownMatrix(t, "keep_series_grouping_settled", rows, query, start, end, time.Minute)
		stats, raw := counts.stats.Load(), counts.raw.Load()
		params := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {"60"}}
		rec := httptest.NewRecorder()
		p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("request %d: %d %s", i, rec.Code, rec.Body)
		}
		if got := decodeExtractedMatrix(t, rec.Body.Bytes()); !sameMatrixValues(got, want) {
			t.Errorf("request %d\n got: %v\nwant: %v", i, got, want)
		}
		dStats, dRaw := counts.stats.Load()-stats, counts.raw.Load()-raw
		span := time.Duration(counts.span.Load())
		t.Logf("request %d: %d stats over %s, %d raw-row requests", i, dStats, span, dRaw)
		if dRaw != 0 || dStats != 1 {
			t.Errorf("request %d read %d stats and %d raw-row requests; want one stats call and no raw rows", i, dStats, dRaw)
		}
		if i > 0 && span > 10*time.Minute {
			t.Errorf("request %d read %s of stats; a repeat one step later reads the new step and its range, not the window", i, span)
		}
		// The answer's buckets are stored off the request path: wait for the store, as a client's next refresh
		// does by arriving later, before the next request looks them up.
		p.statsExtentStores.wait()
	}
}

// BenchmarkKeepSeriesGrouping runs the keep series grouping rewrite on a query it rewrites, one it leaves alone, the
// fuzz input it rewrote into a query that did not parse, and a keep that lists only a blank.
func BenchmarkKeepSeriesGrouping(b *testing.B) {
	for _, bc := range []struct{ name, query string }{
		{"rewritten", `rate({app="x"} | keep a , b | a > - .5 or b < .5KB [1m])`},
		{"no_keep", `sum by (app) (rate({app="x"} | json | a > .5 [1m]))`},
		{"fuzz_input", `rate({A="x"}|keep  A, A |A, A | A .0000![0y])`},
		{"blank_keep", "count_over_time({app=\"x\"} | json | keep\v [1m])"},
	} {
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				_, _ = keepSeriesGrouping(bc.query)
			}
		})
	}
}
