package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// withoutMergeStreams are the streams as VictoriaLogs stores them: two pushed with service_name and two without it.
// Loki derives service_name from app at ingest, so its copies of the streams carry service_name="uw" on all four
// (and detected_level, which Loki stores with every line: unknown for these lines).
var withoutMergeStreams = []map[string]string{
	{"app": "uw", "pod": "a", "zone": "x"},
	{"app": "uw", "pod": "b", "service_name": "uw", "zone": "x"},
	{"app": "uw", "pod": "c", "service_name": "uw", "zone": "x"},
	{"app": "uw", "pod": "d", "zone": "y"},
	{"app": "uw", "pod": "e", "service_name": "uw", "zone": "y"},
}

// withoutMergeSet is the data set and one query_range request per query: a minute step and range (the tumbling read
// VictoriaLogs folds), four steps.
func withoutMergeSet(queries []string) (oraclerun.EngineDataSet, []vlemu.Row) {
	const start = int64(1_800_000_000)
	var set oraclerun.EngineDataSet
	var rows []vlemu.Row
	for i, labels := range withoutMergeStreams {
		names := make([]string, 0, len(labels))
		for name := range labels {
			names = append(names, name)
		}
		sort.Strings(names)
		pairs := make([]string, len(names))
		loki := map[string]string{"service_name": "uw", "detected_level": "unknown"}
		for j, name := range names {
			pairs[j] = name + `="` + labels[name] + `"`
			loki[name] = labels[name]
		}
		stream := oraclerun.EngineStream{Labels: loki}
		// Counts and line lengths differ per stream and step; stream b has no line in the third step.
		for step := int64(0); step < 4; step++ {
			if i == 1 && step == 2 {
				continue
			}
			for k := int64(0); k <= (int64(i)+step)%3; k++ {
				ts := (start-60+step*60+7+k*11+int64(i))*1e9 + 123
				line := fmt.Sprintf("x=%d%s", k, strings.Repeat("y", i))
				stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts, Line: line})
				rows = append(rows, vlemu.Row{TS: ts, Stream: "{" + strings.Join(pairs, ",") + "}", Labels: map[string]string{}, Msg: line})
			}
		}
		set.Streams = append(set.Streams, stream)
	}
	for i, q := range queries {
		set.Requests = append(set.Requests, lokiMetricRequest(fmt.Sprintf("q%d", i), q, start, start+180, time.Minute))
	}
	return set, rows
}

// The 2026-12-30 daily report's case (quality/stats-tumbling-relabel-one-parse) over streams whose stored labels
// differ only in service_name, which Loki derives from app: a single `sum`, `count`, `max` or `min without` level folded
// in VictoriaLogs answers Loki's series, labels and every value as Loki's engine writes it (recorded with the engine
// oracle; LVP_RUN_ORACLES=1 records again), on the oldest and the newest supported VictoriaLogs. A sum, max or min of
// rates holds Loki's series and times; its last digits are the open semantics/sum-of-rate-divides-the-summed-count-once.
//
// conformance: semantics/without-pushdown-derived-label-merge, quality/stats-tumbling-relabel-one-parse, metric-series-identity
func TestWithoutPushedMergeMatchesRecordedLoki(t *testing.T) {
	var queries []string
	for _, op := range []string{"sum", "count", "max", "min"} {
		for _, fn := range []string{"count_over_time", "rate", "bytes_over_time"} {
			for _, excluded := range []string{"pod", "pod, zone"} {
				queries = append(queries, fmt.Sprintf(`%s without (%s) (%s({app="uw"}[1m]))`, op, excluded, fn))
			}
		}
	}
	set, rows := withoutMergeSet(queries)
	answers := lokiEngineAnswers(t, "without_pushed_merge", []oraclerun.EngineDataSet{set})
	for _, version := range []string{"v1.49.0", "v1.54.0"} {
		emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: version}
		backend := httptest.NewServer(emu.Handler())
		p := newVersionedEngineProxy(t, backend.URL)
		for i, req := range set.Requests {
			want, err := decodeLokiSeries(answers[req.ID].Body)
			if err != nil || answers[req.ID].Status != 200 {
				t.Fatalf("%s: Loki answered %d %s", queries[i], answers[req.ID].Status, answers[req.ID].Error)
			}
			calls := len(emu.EndpointCalls("/select/logsql/stats_query_range"))
			res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+req.Form, map[string]string{"X-Scope-OrgID": "0"})
			if res.Code != 200 {
				t.Fatalf("%s %s: %d %.300s", version, queries[i], res.Code, res.Body)
			}
			got, err := decodeLokiSeries(res.Body.Bytes())
			if err != nil {
				t.Fatalf("%s %s: %v\n%s", version, queries[i], err, res.Body)
			}
			if strings.Contains(queries[i], "rate(") && !strings.HasPrefix(queries[i], "count") {
				// A rate's values: the groups VictoriaLogs folds add their quotients, where Loki divides the summed
				// count once (semantics/sum-of-rate-divides-the-summed-count-once, open on main with no derived
				// label as well). The series, their labels and times are Loki's.
				got.Points, want.Points = pointTimes(got.Points), pointTimes(want.Points)
			}
			if fmt.Sprint(got.Points) != fmt.Sprint(want.Points) || len(got.Points) != len(want.Points) {
				t.Errorf("%s %s:\nproxy %v\nLoki  %v", version, queries[i], got.Points, want.Points)
			}
			// One stats read, folded by VictoriaLogs: the merge reads no more.
			pushed := emu.EndpointCalls("/select/logsql/stats_query_range")[calls:]
			if len(pushed) != 1 || !strings.Contains(pushed[0], "replace_regexp") {
				t.Errorf("%s %s: stats reads %v", version, queries[i], pushed)
			}
		}
		backend.Close()
	}
}

// pointTimes is points with every value blanked: the series and their times.
func pointTimes(points map[string]map[int64]string) map[string]map[int64]string {
	out := make(map[string]map[int64]string, len(points))
	for key, series := range points {
		out[key] = make(map[int64]string, len(series))
		for ts := range series {
			out[key][ts] = ""
		}
	}
	return out
}

// newVersionedEngineProxy is a proxy over backendURL that has read the backend's release (the stats offset argument
// of the tumbling read depends on it).
func newVersionedEngineProxy(t *testing.T, backendURL string) *Proxy {
	t.Helper()
	cfg := Config{BackendURL: backendURL, LogLevel: "error", BackendMinVersion: "v1.49.0", BackendVersionCheckTimeout: time.Second}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { closeTestProxy(p) })
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	return p
}

// BenchmarkMergePushedFoldSeries is the merge's cost on SW1's 24h answer (27 series, 1441 buckets): with no two
// groups of one label set (the answer is scanned for its metrics and returned as it is) and with two that are one
// series (rewritten).
func BenchmarkMergePushedFoldSeries(b *testing.B) {
	p := newExtentTestProxy(b, "http://unused", false, 1<<20)
	const query = `sum without (pod) (count_over_time({env="production"}[1m]))`
	clean := sumWithoutBody(27, 1441, 1_800_000_000, 60, "")
	twin := []byte(strings.Replace(string(clean), `{"metric":{"__name__":"count(*)","_stream":"{app=\"app-01\",env=\"production\",namespace=\"prod\"}"`,
		`{"metric":{"__name__":"count(*)","_stream":"{app=\"app-00\",env=\"production\",namespace=\"prod\",service_name=\"app-00\"}"`, 1))
	for _, bc := range []struct {
		name string
		body []byte
	}{{"no_collision", clean}, {"collision", twin}} {
		b.Run(bc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.SetBytes(int64(len(bc.body)))
			for i := 0; i < b.N; i++ {
				_ = p.mergePushedFoldSeries(bc.body, lower.FoldMerge{Op: logqlpkg.VectorSum}, query)
			}
		})
	}
}

// The merge of two groups of one label set keeps the first group's place and metric, adds the values of a time both
// hold, keeps the other times' values as written, and leaves an answer with no such groups untouched.
//
// conformance: semantics/without-pushdown-derived-label-merge
func TestMergePushedFoldSeries(t *testing.T) {
	p := newTestProxy(t, "http://unused")
	const query = `sum without (pod) (count_over_time({env="production"}[1m]))`
	clean := sumWithoutBody(3, 3, 1_800_000_000, 60, "")
	if got := p.mergePushedFoldSeries(clean, lower.FoldMerge{Op: logqlpkg.VectorSum}, query); string(got) != string(clean) {
		t.Fatalf("no collision: rewritten\n%s", got)
	}
	twin := []byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"_stream":"{app=\"a\"}","level":"info"},"values":[[1800000000,"1"],[1800000060,"2.5"]]},` +
		`{"metric":{"_stream":"{app=\"b\"}","level":"info"},"values":[[1800000000,"7"]]},` +
		`{"metric":{"_stream":"{app=\"a\",service_name=\"a\"}","level":"info"},"values":[[1800000000,"3"],[1800000120,"4"]]}]}}`)
	for op, want := range map[string]string{
		"sum": `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"_stream":"{app=\"a\"}","level":"info"},"values":[[1800000000,"4"],[1800000060,"2.5"],[1800000120,"4"]]},{"metric":{"_stream":"{app=\"b\"}","level":"info"},"values":[[1800000000,"7"]]}]}}`,
		"max": `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"_stream":"{app=\"a\"}","level":"info"},"values":[[1800000000,"3"],[1800000060,"2.5"],[1800000120,"4"]]},{"metric":{"_stream":"{app=\"b\"}","level":"info"},"values":[[1800000000,"7"]]}]}}`,
		"min": `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"_stream":"{app=\"a\"}","level":"info"},"values":[[1800000000,"1"],[1800000060,"2.5"],[1800000120,"4"]]},{"metric":{"_stream":"{app=\"b\"}","level":"info"},"values":[[1800000000,"7"]]}]}}`,
	} {
		if got := p.mergePushedFoldSeries(twin, lower.FoldMerge{Op: logqlpkg.VectorOp(op)}, query); string(got) != want {
			t.Errorf("%s:\n got %s\nwant %s", op, got, want)
		}
	}
	// Rates over a minute: the counts 2 and 3 (as VictoriaLogs writes their quotients) are added, then divided once.
	rates := []byte(`{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"_stream":"{app=\"a\"}"},"values":[[1800000000,"0.03333333333333333"],[1800000060,"0.016666666666666666"]]},` +
		`{"metric":{"_stream":"{app=\"a\",service_name=\"a\"}"},"values":[[1800000000,"0.05000000000000001"]]}]}}`)
	want := `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"_stream":"{app=\"a\"}"},"values":[[1800000000,"0.08333333333333333"],[1800000060,"0.016666666666666666"]]}]}}`
	if got := p.mergePushedFoldSeries(rates, lower.FoldMerge{Op: logqlpkg.VectorSum, Per: time.Minute}, query); string(got) != want {
		t.Errorf("rate:\n got %s\nwant %s", got, want)
	}
}

// The merge reads the answer the stats read assembles, after the bucket cache: a cold request reads its window
// once, the same request again reads nothing, and a window moved forward a step reads only the new buckets; every
// answer is the one a proxy with no bucket cache writes, one series for the two groups of one label set.
//
// conformance: semantics/without-pushdown-derived-label-merge
func TestWithoutPushedMergeReadsOnlyTheDelta(t *testing.T) {
	const query = `sum without (pod) (count_over_time({app="uw"}[1m]))`
	type window struct{ start, end int64 }
	var reads []window
	// VictoriaLogs' answer to the folded read: the cut stream text with and without service_name.
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/select/logsql/stats_query_range" || r.Form.Get("step") != "60s" {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
			return
		}
		step := int64(time.Minute)
		off, _ := time.ParseDuration(r.Form.Get("offset"))
		start := vlTruncate(parseFakeVLTime(t, r.Form.Get("start")), step, int64(off))
		end := vlTruncate(parseFakeVLTime(t, r.Form.Get("end"))-1, step, int64(off)) + step
		reads = append(reads, window{start, end})
		var b strings.Builder
		b.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
		for s, stream := range []string{`{app=\"uw\",service_name=\"uw\",zone=\"x\"}`, `{app=\"uw\",zone=\"x\"}`} {
			if s > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `{"metric":{"__name__":"sum(__lvp_inner)","_stream":"%s","level":"info"},"values":[`, stream)
			for k, ts := 0, start; ts < end; k, ts = k+1, ts+step {
				if k > 0 {
					b.WriteByte(',')
				}
				fmt.Fprintf(&b, `[%s,"%d"]`, strconv.FormatFloat(float64(ts)/1e9, 'f', -1, 64), 1+(int(ts/step)+s)%5)
			}
			b.WriteString("]}")
		}
		b.WriteString("]}}")
		_, _ = w.Write([]byte(b.String()))
	}))
	defer backend.Close()
	cached := newExtentTestProxy(t, backend.URL, true, 64<<20)
	fresh := newExtentTestProxy(t, backend.URL, false, 64<<20)
	end := time.Unix(1_790_000_000, 0).UTC().Truncate(time.Hour).Add(7 * time.Hour)
	for _, step := range []struct {
		name  string
		end   time.Time
		reads int
		span  time.Duration
	}{
		{"cold", end, 1, 6 * time.Hour},
		{"repeat", end, 0, 0},
		{"moved", end.Add(time.Minute), 1, 2 * time.Minute},
	} {
		before := len(reads)
		code, got := extentQueryRange(t, cached, query, step.end.Add(-6*time.Hour), step.end, time.Minute, nil)
		if code != 200 {
			t.Fatalf("%s: %d %.300s", step.name, code, got)
		}
		after := len(reads)
		if after-before != step.reads {
			t.Fatalf("%s: %d stats reads, want %d", step.name, after-before, step.reads)
		}
		for _, w := range reads[before:after] {
			if span := time.Duration(w.end - w.start); span > step.span+time.Minute {
				t.Errorf("%s: read %v, want at most %v", step.name, span, step.span)
			}
		}
		code, want := extentQueryRange(t, fresh, query, step.end.Add(-6*time.Hour), step.end, time.Minute, nil)
		if code != 200 {
			t.Fatalf("%s uncached: %d %.300s", step.name, code, want)
		}
		gotSeries, err := decodeLokiSeries(got)
		if err != nil {
			t.Fatalf("%s: %v", step.name, err)
		}
		wantSeries, err := decodeLokiSeries(want)
		if err != nil {
			t.Fatalf("%s uncached: %v", step.name, err)
		}
		if fmt.Sprint(gotSeries.Points) != fmt.Sprint(wantSeries.Points) || len(gotSeries.Points) != 1 {
			t.Errorf("%s:\ncached %v\nfresh  %v", step.name, gotSeries.Points, wantSeries.Points)
		}
	}
}
