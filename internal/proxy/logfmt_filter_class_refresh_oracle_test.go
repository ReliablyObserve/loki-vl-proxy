package proxy

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// unstoredLevelMissLines are the stream of TestUnstoredLevelProbeMissMatchesLoki: lines that store their level
// (the level field) and one, at unstoredLevelMissAt, that does not (its level is the line's).
func unstoredLevelMissLines() (rows []oraclerun.ServeRow, entries []oraclerun.EngineEntry) {
	stream := [][2]string{{"app", "ulm"}, {"service_name", "ulm"}}
	for i := range oracleLines {
		line, level, stored := "caller=a.go:1 level=info msg=one", "info", true
		switch {
		case i == unstoredLevelMissAt:
			line, level, stored = "caller=a.go:1 level=warn msg=late", "warn", false
		case i%3 == 1:
			line, level = "caller=b.go:2 level=error msg=two", "error"
		case i%3 == 2:
			line, level = "caller=b.go:2 level=info msg=three", "info"
		}
		md := map[string]string{"detected_level": level}
		fields := [][2]string{{"_msg", line}}
		if stored {
			md["level"] = level
			fields = [][2]string{{"level", level}, {"_msg", line}}
		}
		entries = append(entries, oraclerun.EngineEntry{TS: oracleLineTS(i), Line: line, Metadata: md})
		rows = append(rows, oraclerun.ServeRow{TS: oracleLineTS(i), Stream: stream, Fields: fields})
	}
	return rows, entries
}

const unstoredLevelMissAt = 40

// unstoredLevelMissFront forwards to VictoriaLogs and answers the unstored-level probe with no row while hide is
// set: the row it would find arrived after the check (a late row in a remembered part). It counts the probes.
type unstoredLevelMissFront struct {
	next   http.Handler
	mu     sync.Mutex
	hide   bool
	probes int
}

func (f *unstoredLevelMissFront) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/select/logsql/query" {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		form, _ := url.ParseQuery(string(body))
		if strings.Contains(form.Get("query"), `level:"" OR detected_level:*`) {
			f.mu.Lock()
			f.probes++
			hide := f.hide
			f.mu.Unlock()
			if hide {
				return
			}
		}
	}
	f.next.ServeHTTP(w, r)
}

func (f *unstoredLevelMissFront) take(hide bool) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.probes
	f.probes, f.hide = 0, hide
	return n
}

// unstoredLevelMissAnswer is an answer's status and its series, each its labels and every point, in one order.
func unstoredLevelMissAnswer(status int, body []byte) string {
	var series []string
	for _, s := range oracleSeriesOf(body) {
		var labels []string
		for k, v := range s.Metric {
			labels = append(labels, k+"="+v)
		}
		sort.Strings(labels)
		series = append(series, "{"+strings.Join(labels, ",")+"} "+fmt.Sprint(s.Values))
	}
	sort.Strings(series)
	return fmt.Sprintf("%d %s", status, strings.Join(series, " | "))
}

// TestUnstoredLevelProbeMissMatchesLoki: a window remembered as holding no row without a stored level
// (probeUnstoredLevel) that holds one after all (a row that arrived after the check) still answers Loki's counts.
// The first request, whose filter does not count that row, finds the window clean (the front hides the row from
// the check) and remembers it; the second, whose filter counts it, asks no check for the remembered window, and its
// stored-level read finds the row and reads the level from the line. Fresh proxies answer both requests first, as a
// control. Loki's engine and VictoriaLogs v1.49.0 and v1.57.0 answer; LVP_RUN_ORACLES=1 runs them.
//
// conformance: semantics/logfmt-filter-native-guards
func TestUnstoredLevelProbeMissMatchesLoki(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("LVP_RUN_ORACLES=1 runs Loki's engine and VictoriaLogs")
	}
	t.Cleanup(querycorpus.PauseRecording())
	rows, entries := unstoredLevelMissLines()
	queries := []string{
		`sum by (detected_level) (count_over_time({app="ulm"} | logfmt | caller="b.go:2" [1m]))`,
		`sum by (detected_level) (count_over_time({app="ulm"} | logfmt | caller="a.go:1" [1m]))`,
	}
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{{Labels: map[string]string{"app": "ulm", "service_name": "ulm"}, Entries: entries}}}
	for i, q := range queries {
		set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: fmt.Sprint(i), Form: oracleForm(q, "60").Encode(), QueryTags: drilldownQueryTags})
	}
	answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
	if err != nil {
		t.Fatal(err)
	}
	loki := make([]string, len(queries))
	for i := range queries {
		a := answers[fmt.Sprint(i)]
		loki[i] = unstoredLevelMissAnswer(a.Status, a.Body)
		if a.Status != http.StatusOK || !strings.Contains(loki[i], "detected_level=") {
			t.Fatalf("Loki answers %q with %s", queries[i], loki[i])
		}
	}
	if !strings.Contains(loki[1], "detected_level=warn") {
		t.Fatalf("Loki's answer to %q has no series of the row without a stored level: %s", queries[1], loki[1])
	}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.57.0", ""}} {
		t.Run(v.version, func(t *testing.T) {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{{Rows: rows}})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(srv.Stop)
			front := &unstoredLevelMissFront{next: levelSweepVLFront(v.version, srv.URL)}
			backend := httptest.NewServer(front)
			t.Cleanup(backend.Close)
			newProxy := func() *Proxy {
				p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 10000), LogLevel: "error", BackendMinVersion: "v1.40.0",
					BackendVersionCheckTimeout: time.Second, LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
					EmitStructuredMetadata: true, ParseRiskProbeCacheTTL: time.Hour, ParseRiskProbeSettle: 5 * time.Minute})
				if err != nil {
					t.Fatal(err)
				}
				if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
				return p
			}
			ask := func(p *Proxy, i int) string {
				res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+oracleForm(queries[i], "60").Encode(),
					map[string]string{"X-Scope-OrgID": "0", "X-Query-Tags": drilldownQueryTags})
				return unstoredLevelMissAnswer(res.Code, res.Body.Bytes())
			}
			// The control: a fresh proxy per request, every check answered.
			front.take(false)
			for i := range queries {
				if got := ask(newProxy(), i); got != loki[i] {
					t.Errorf("fresh proxy, %s:\n got %s\nLoki %s", queries[i], got, loki[i])
				}
			}
			if n := front.take(true); n != len(queries) {
				t.Fatalf("fresh proxies sent %d unstored-level checks, want one per request (%d): the check is not on this route", n, len(queries))
			}
			// The miss: the first request remembers the window clean, the second reads it with the row present.
			p := newProxy()
			if got := ask(p, 0); got != loki[0] {
				t.Errorf("first request, %s:\n got %s\nLoki %s", queries[0], got, loki[0])
			}
			if n := front.take(false); n != 1 {
				t.Fatalf("the first request sent %d unstored-level checks, want 1", n)
			}
			if got := ask(p, 1); got != loki[1] {
				t.Errorf("request over the remembered window, %s:\n got %s\nLoki %s", queries[1], got, loki[1])
			}
			if n := front.take(false); n != 0 {
				t.Errorf("the request over the remembered window sent %d unstored-level checks, want none (the window is remembered)", n)
			}
		})
	}
}

// slowLegacyProbeFront forwards to VictoriaLogs and holds the logfmt class's full parse-risk probe (the regexp read
// of the key's line spellings) past logfmtLegacyProbeGrace, as a large window does. It counts those probes.
type slowLegacyProbeFront struct {
	next   http.Handler
	marker string
	mu     sync.Mutex
	probes int
}

func (f *slowLegacyProbeFront) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/select/logsql/query" {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(strings.NewReader(string(body)))
		form, _ := url.ParseQuery(string(body))
		if q := form.Get("query") + r.URL.Query().Get("query"); strings.Contains(q, f.marker) {
			f.mu.Lock()
			f.probes++
			f.mu.Unlock()
			select {
			case <-time.After(logfmtLegacyProbeGrace + 50*time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
	}
	f.next.ServeHTTP(w, r)
}

func (f *slowLegacyProbeFront) take() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := f.probes
	f.probes = 0
	return n
}

// TestSlowLegacyProbeIsNotRepeatedAndMatchesLoki: a Logs Drilldown request of the logfmt class sends no full
// parse-risk probe; an Explore request sends it, and one its grace ends is not sent again for a window as long. The
// answers, over lines the two parsers read differently (a repeated key, a quote that never closes, an empty value),
// equal Loki's whether the probe ran or not. Loki's engine and VictoriaLogs v1.49.0 and v1.57.0 answer;
// LVP_RUN_ORACLES=1 runs them.
//
// conformance: semantics/logfmt-filter-native-guards
func TestSlowLegacyProbeIsNotRepeatedAndMatchesLoki(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("LVP_RUN_ORACLES=1 runs Loki's engine and VictoriaLogs")
	}
	t.Cleanup(querycorpus.PauseRecording())
	lines := []struct{ line, level string }{
		{"caller=a.go:1 level=info msg=ok", "info"},
		{"caller=b.go:2 level=error msg=ok", "error"},
		{"caller=a.go:1 caller=z.go:9 level=warn msg=dup", "warn"},
		{`caller="a.go:1 level=error msg=open`, "error"},
		{"caller= level=info msg=empty", "info"},
		{"level=debug msg=nocaller", "debug"},
	}
	stream := [][2]string{{"app", "ulg"}, {"service_name", "ulg"}}
	var rows oraclerun.ServeDataSet
	es := oraclerun.EngineStream{Labels: map[string]string{"app": "ulg", "service_name": "ulg"}}
	// A line every two minutes over 6.5 h: the 6 h window is longer than logfmtShortWindow, so Explore's probe runs
	// alone first for its head (logfmtLegacyProbeHeadFor), held past its grace by slowLegacyProbeFront.
	for i := range 195 {
		l := lines[i%len(lines)]
		ts := oracleBase*1e9 - int64(i)*120e9 - 3e8
		es.Entries = append(es.Entries, oraclerun.EngineEntry{TS: ts, Line: l.line, Metadata: map[string]string{"detected_level": l.level}})
		rows.Rows = append(rows.Rows, oraclerun.ServeRow{TS: ts, Stream: stream, Fields: [][2]string{{"_msg", l.line}}})
	}
	queries := []string{
		`sum by (detected_level) (count_over_time({app="ulg"} | logfmt | caller="a.go:1" [5m]))`,
		`sum by (detected_level) (count_over_time({app="ulg"} | logfmt | caller!="" [5m]))`,
	}
	form := func(q string) url.Values {
		return url.Values{"query": {q}, "start": {fmt.Sprint(oracleBase - 6*3600)}, "end": {fmt.Sprint(oracleBase)}, "step": {"300"}}
	}
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{es}}
	for i, q := range queries {
		set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: fmt.Sprint(i), Form: form(q).Encode()})
	}
	answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
	if err != nil {
		t.Fatal(err)
	}
	loki := make([]string, len(queries))
	for i := range queries {
		a := answers[fmt.Sprint(i)]
		if loki[i] = unstoredLevelMissAnswer(a.Status, a.Body); a.Status != http.StatusOK || !strings.Contains(loki[i], "detected_level=") {
			t.Fatalf("Loki answers %q with %s", queries[i], loki[i])
		}
	}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.57.0", ""}} {
		t.Run(v.version, func(t *testing.T) {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{rows})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(srv.Stop)
			front := &slowLegacyProbeFront{next: levelSweepVLFront(v.version, srv.URL), marker: `_msg:~"caller=" (-_msg:~`}
			backend := httptest.NewServer(front)
			t.Cleanup(backend.Close)
			p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 10000), LogLevel: "error", BackendMinVersion: "v1.40.0",
				BackendVersionCheckTimeout: time.Second, LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
				EmitStructuredMetadata: true, ParseRiskProbeCacheTTL: time.Hour, ParseRiskProbeSettle: 5 * time.Minute})
			if err != nil {
				t.Fatal(err)
			}
			if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			ask := func(i int, drilldown bool) (string, time.Duration) {
				began := time.Now()
				headers := map[string]string{"X-Scope-OrgID": "0"}
				if drilldown {
					headers["X-Query-Tags"] = drilldownQueryTags
				}
				res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+form(queries[i]).Encode(), headers)
				return unstoredLevelMissAnswer(res.Code, res.Body.Bytes()), time.Since(began)
			}
			// Drilldown first, on a proxy that remembers nothing: no probe, Loki's answers.
			for i := range queries {
				got, took := ask(i, true)
				if got != loki[i] {
					t.Errorf("Drilldown, %s:\n got %s\nLoki %s", queries[i], got, loki[i])
				}
				if n := front.take(); n != 0 {
					t.Errorf("Drilldown, %s sent %d full parse-risk probes, want none", queries[i], n)
				}
				t.Logf("Drilldown %s: %s", queries[i], took)
			}
			got, took := ask(0, false)
			if got != loki[0] {
				t.Errorf("first Explore request, %s:\n got %s\nLoki %s", queries[0], got, loki[0])
			}
			if n := front.take(); n == 0 {
				t.Fatalf("the first Explore request sent no full parse-risk probe: the check is not on this route")
			}
			t.Logf("first Explore request (probe held past the grace): %s", took)
			for round := range 2 {
				for i := range queries {
					got, took := ask(i, false)
					if got != loki[i] {
						t.Errorf("round %d, %s:\n got %s\nLoki %s", round, queries[i], got, loki[i])
					}
					if n := front.take(); n != 0 {
						t.Errorf("round %d, %s sent %d full parse-risk probes, want none (remembered undecided)", round, queries[i], n)
					}
					t.Logf("round %d %s: %s", round, queries[i], took)
				}
			}
		})
	}
}
