package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// storedSpellingData is two streams of plain and json lines whose entries store svc_tier and svc_node_zone: structured
// metadata on Loki, the dotted fields svc.tier and svc.node.zone on VictoriaLogs. Every fifth entry stores neither.
func storedSpellingData(s0 time.Time) ([]oraclerun.EngineStream, oraclerun.ServeDataSet) {
	var streams []oraclerun.EngineStream
	var store oraclerun.ServeDataSet
	for _, kind := range []string{"plain", "json"} {
		stream := oraclerun.EngineStream{Labels: map[string]string{"app": "spell", "kind": kind}}
		for i := 0; i < 48; i++ {
			ts := s0.Add(time.Duration(i) * 5 * time.Second)
			line := fmt.Sprintf("handled request %d", i)
			if kind == "json" {
				line = fmt.Sprintf(`{"msg":"handled","n":%d}`, i)
			}
			entry := oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line}
			row := oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "spell"}, {"kind", kind}}, Fields: [][2]string{{"_msg", line}}}
			if i%5 != 4 {
				tier, zone := []string{"gold", "silver", "gold-edge"}[i%3], fmt.Sprintf("z%d", i%4)
				entry.Metadata = map[string]string{"svc_tier": tier, "svc_node_zone": zone}
				row.Fields = append(row.Fields, [2]string{"svc.tier", tier}, [2]string{"svc.node.zone", zone})
			}
			stream.Entries = append(stream.Entries, entry)
			store.Rows = append(store.Rows, row)
		}
		streams = append(streams, stream)
	}
	return streams, store
}

var storedSpellingFilters = []string{
	`svc_tier="gold"`, `svc_tier!="gold"`, `svc_tier=~"(?i).*GOLD.*"`, `svc_tier!~"gold.*"`, `svc_tier=""`, `svc_tier!=""`,
	`svc_node_zone="z1"`, `svc_tier="gold" and svc_node_zone!="z0"`,
}

// The metric queries: a filter with no parser, the volume query Grafana sends beside the log list, and a json parser
// over plain lines without the drop (Loki's pipeline error).
var storedSpellingQueries = func() []string {
	var out []string
	for _, f := range storedSpellingFilters {
		out = append(out,
			`sum(count_over_time({app="spell",kind="plain"} | `+f+` [1m]))`,
			`sum by (kind) (count_over_time({app="spell",kind="json"} | json | `+f+` | drop __error__, __error_details__ [1m]))`,
			`sum(count_over_time({app="spell",kind="plain"} | json | `+f+` | drop __error__, __error_details__ [1m]))`,
		)
	}
	return append(out, `sum(count_over_time({app="spell",kind="plain"} | json | svc_tier="gold" [1m]))`,
		`sum by (kind) (count_over_time({app="spell"} | logfmt | svc_tier="gold" | drop __error__, __error_details__ [1m]))`)
}()

var storedSpellingLogQueries = func() []string {
	var out []string
	for _, f := range storedSpellingFilters {
		out = append(out, `{app="spell",kind="plain"} | `+f, `{app="spell",kind="json"} | json | `+f)
	}
	return out
}()

// TestStoredSpellingFilterMatchesLoki: a filter on the underscore name of a stored dotted field with no
// -field-mapping pair answers what Loki answers for its label of that name (recorded with the engine and pipeline
// oracles), through the HTTP route over the fake VictoriaLogs every run and over VictoriaLogs v1.49.0 and v1.54.0
// with LVP_RUN_ORACLES=1. The proxy has learned nothing about the fields.
//
// conformance: semantics/underscore-label-filter-on-stored-dotted-field
func TestStoredSpellingFilterMatchesLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	streams, store := storedSpellingData(s0)
	set := oraclerun.EngineDataSet{Streams: streams}
	for i, q := range storedSpellingQueries {
		set.Requests = append(set.Requests, lokiMetricRequest(fmt.Sprintf("spell/%d", i), q, s0.Add(time.Minute).UnixNano(), s0.Add(4*time.Minute).UnixNano(), time.Minute))
	}
	answers := lokiEngineAnswers(t, "stored_spelling_filter", []oraclerun.EngineDataSet{set})
	var lineCases []oraclerun.ProcessCase
	for _, q := range storedSpellingLogQueries {
		for _, stream := range streams {
			for _, entry := range stream.Entries {
				lineCases = append(lineCases, oraclerun.ProcessCase{Query: q, Labels: stream.Labels, Line: entry.Line, Metadata: entry.Metadata})
			}
		}
	}
	kept := lokiProcessAnswers(t, "stored_spelling_filter_lines", lineCases)
	wantLines := make([][]string, len(storedSpellingLogQueries))
	for i, c := range lineCases {
		if kept[i].Error != "" {
			t.Fatalf("%s over %q: Loki %s", c.Query, c.Line, kept[i].Error)
		}
		if kept[i].Selected && kept[i].Keep {
			at := slices.Index(storedSpellingLogQueries, c.Query)
			wantLines[at] = append(wantLines[at], c.Line)
		}
	}
	check := func(t *testing.T, p *Proxy) {
		t.Helper()
		p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
		for i, q := range storedSpellingLogQueries {
			form := url.Values{"query": {q}, "start": {strconv.FormatInt(s0.UnixNano(), 10)}, "end": {strconv.FormatInt(s0.Add(5*time.Minute).UnixNano(), 10)},
				"limit": {"1000"}, "direction": {"forward"}}
			got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+form.Encode(), nil)
			if got.Code != 200 {
				t.Errorf("%s: status %d %s", q, got.Code, got.Body.String())
				continue
			}
			want := slices.Sorted(slices.Values(wantLines[i]))
			if g := otelAnswerLines(t, got.Body.Bytes()); !slices.Equal(g, want) {
				t.Errorf("%s: %d lines, Loki %d", q, len(g), len(want))
			}
		}
		for i, request := range set.Requests {
			got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+request.Form, nil)
			want := answers[request.ID]
			reference := recordedParserCase{Status: want.Status, Response: want.Body}
			if want.Status == http.StatusBadRequest {
				reference.Response, _ = json.Marshal(want.Error) // an engine error is recorded apart from the body
			}
			if err := recordedParserDifference(reference, got.Code, got.Body.Bytes()); err != nil {
				t.Errorf("%s %s: %v", request.ID, storedSpellingQueries[i], err)
			}
		}
	}
	t.Run("fake", func(t *testing.T) {
		var rows []pushdownRow
		for _, row := range store.Rows {
			pr := pushdownRow{ts: time.Unix(0, row.TS).UTC(), stream: map[string]string{}, vl: map[string]string{}}
			for _, kv := range row.Stream {
				pr.stream[kv[0]] = kv[1]
			}
			for _, kv := range row.Fields {
				if kv[0] == "_msg" {
					pr.msg = kv[1]
				} else {
					pr.vl[kv[0]] = kv[1]
				}
			}
			rows = append(rows, pr)
		}
		srv, _ := newPushdownFakeVL(t, rows, nil)
		p, err := New(Config{BackendURL: srv.URL, Cache: cache.NewDisabled(), LogLevel: "error", MetadataInventoryParallelism: -1})
		if err != nil {
			t.Fatal(err)
		}
		p.storeBackendVersion("v1.54.0", "v1.54.0")
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		check(t, p)
	})
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		return
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, []oraclerun.ServeDataSet{store})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			p, err := New(Config{BackendURL: backend.URL, Cache: cache.NewDisabled(), LogLevel: "error", MetadataInventoryParallelism: -1})
			if err != nil {
				t.Fatal(err)
			}
			p.storeBackendVersion(version.name, version.name)
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			check(t, p)
		})
	}
}

// The stats pushdown copies a stored spelling to the filtered name only where VictoriaLogs holds one in the window: a
// pipe ahead of its filters keeps VictoriaLogs from skipping blocks by them, so a window without one keeps its
// requests, after one limit 1 read.
//
// conformance: semantics/underscore-label-filter-on-stored-dotted-field
func TestStoredSpellingCopiesOnlyWhereStored(t *testing.T) {
	for _, held := range []bool{false, true} {
		var mu sync.Mutex
		var probes, copies int
		var sent []string
		vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			q := r.Form.Get("query")
			mu.Lock()
			defer mu.Unlock()
			sent = append(sent, r.URL.Path+" "+q)
			if strings.Contains(q, "| format if") {
				copies++
			}
			if strings.HasSuffix(q, `| filter "svc.tier":* OR "svc-tier":* | limit 1`) {
				probes++
				if held {
					_, _ = w.Write([]byte(`{"_msg":"x"}` + "\n"))
				}
				return
			}
			if strings.Contains(r.URL.Path, "stats_query") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
			}
		}))
		p := newTestProxy(t, vl.URL)
		p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
		params := url.Values{"query": {`sum by (level, detected_level) (count_over_time({app="a"} | json | svc_tier="gold" | drop __error__, __error_details__ [1m]))`}, "start": {"1767225600"}, "end": {"1767229200"}, "step": {"60"}}
		rec := httptest.NewRecorder()
		for range 2 { // the second asks nothing again: the verdict covers the window
			rec = httptest.NewRecorder()
			p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil))
		}
		vl.Close()
		if rec.Code != http.StatusOK || probes != 1 || (copies > 0) != held {
			t.Errorf("stored=%v: status %d, %d probes, %d requests with copies: %s\n%s", held, rec.Code, probes, copies, rec.Body, strings.Join(sent, "\n"))
		}
	}
}

// The stored spelling verdict remembers a found row like no row found: once a row was found, a window shifted back
// (a Grafana refresh, the next view of a panel) reads nothing again, since the copy pipes are exact on any window.
// With no row found, only the part of a window the entry does not cover is read.
//
// conformance: semantics/underscore-label-filter-on-stored-dotted-field
func TestStoredSpellingVerdictRemembersAFoundRow(t *testing.T) {
	const filter = `| filter "svc.tier":* OR "svc-tier":* | limit 1`
	end := time.Date(2026, 1, 1, 12, 20, 0, 0, time.UTC)
	stored := logsqlAnyOfFields("svc.tier", "svc-tier")
	for _, held := range []bool{false, true} {
		var mu sync.Mutex
		var reads [][2]string
		vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			if !strings.HasSuffix(r.Form.Get("query"), filter) {
				t.Errorf("unexpected request %s", r.Form.Get("query"))
				return
			}
			mu.Lock()
			reads = append(reads, [2]string{r.Form.Get("start"), r.Form.Get("end")})
			mu.Unlock()
			if held {
				_, _ = w.Write([]byte(`{"_msg":"x"}` + "\n"))
			}
		}))
		p := newTestProxy(t, vl.URL)
		ctx := context.WithValue(context.Background(), orgIDKey, "t1")
		ask := func(start, end time.Time) [][2]string {
			t.Helper()
			mu.Lock()
			before := len(reads)
			mu.Unlock()
			found, err := p.storedSpellingHeld(ctx, `app:="a"`, stored, start, end, true)
			if err != nil || found != held {
				t.Fatalf("held=%v: storedSpellingHeld(%s, %s) = %v, %v", held, start, end, found, err)
			}
			mu.Lock()
			defer mu.Unlock()
			return slices.Clone(reads[before:])
		}
		if got := ask(end.Add(-6*time.Hour), end); len(got) != 1 || got[0] != [2]string{"2026-01-01T06:20:00Z", "2026-01-01T12:20:00.000000001Z"} {
			t.Fatalf("held=%v: the first window read %v, want the window once", held, got)
		}
		for shift := time.Minute; shift <= 5*time.Minute; shift += time.Minute {
			got := ask(end.Add(-6*time.Hour-shift), end.Add(-shift))
			from := end.Add(-6*time.Hour - shift).Format(time.RFC3339)
			switch {
			case held && len(got) != 0:
				t.Errorf("held: a window shifted back %s read %v, want nothing (a row was found)", shift, got)
			case !held && (len(got) != 1 || got[0][0] != from):
				t.Errorf("not held: a window shifted back %s read %v, want only the minute from %s", shift, got, from)
			}
		}
		vl.Close()
	}
}

func logsqlAnyOfFields(names ...string) logsql.AnyOf {
	var out logsql.AnyOf
	for _, name := range names {
		out = append(out, logsql.FieldFilter{Field: logsql.QuoteFieldName(name), Op: logsql.FieldOpAny})
	}
	return out
}

// storedSpellingReuseData is one stream of json lines: the first half stores svc_tier as the dotted field svc.tier
// (structured metadata on Loki), the second half holds svc_tier in the line's JSON and stores no field.
func storedSpellingReuseData(s0 time.Time) (oraclerun.EngineStream, []pushdownRow) {
	stream := oraclerun.EngineStream{Labels: map[string]string{"app": "spell-reuse"}}
	var rows []pushdownRow
	for i := 0; i < 48; i++ {
		ts := s0.Add(time.Duration(i) * 5 * time.Second)
		tier := []string{"gold", "silver", "gold-edge"}[i%3]
		line := fmt.Sprintf(`{"msg":"handled","n":%d}`, i)
		entry := oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line}
		row := pushdownRow{ts: ts, stream: map[string]string{"app": "spell-reuse"}, vl: map[string]string{}, msg: line}
		if i < 24 {
			entry.Metadata = map[string]string{"svc_tier": tier}
			row.vl["svc.tier"] = tier
		} else {
			line = fmt.Sprintf(`{"msg":"handled","n":%d,"svc_tier":%q}`, i, tier)
			entry.Line, row.msg = line, line
		}
		stream.Entries = append(stream.Entries, entry)
		rows = append(rows, row)
	}
	return stream, rows
}

// A found stored spelling is remembered with its window and reused for a later window of the same selector, whose
// lines store no other spelling: the copy pipes are then written where no line needs them, and the answer is still
// Loki's (recorded with the engine oracle). The first request reads the window that holds the dotted field; the
// second, a different function over the same selector (its own answer, no response cache entry to reuse), reads the
// second half, where the label comes from the line's JSON alone.
//
// conformance: semantics/underscore-label-filter-on-stored-dotted-field
func TestStoredSpellingFoundVerdictReusedMatchesLoki(t *testing.T) {
	s0 := time.Unix(1700001000, 0).UTC()
	stream, rows := storedSpellingReuseData(s0)
	const (
		first  = `sum by (app) (count_over_time({app="spell-reuse"} | json | svc_tier="gold" | drop __error__, __error_details__ [1m]))`
		second = `sum by (app) (bytes_over_time({app="spell-reuse"} | json | svc_tier="gold" | drop __error__, __error_details__ [1m]))`
	)
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{stream}, Requests: []oraclerun.EngineRequest{
		lokiMetricRequest("reuse/first", first, s0.Add(time.Minute).UnixNano(), s0.Add(3*time.Minute).UnixNano(), time.Minute),
		lokiMetricRequest("reuse/second", second, s0.Add(3*time.Minute).UnixNano(), s0.Add(4*time.Minute).UnixNano(), time.Minute),
		lokiMetricRequest("reuse/second-alone", second, s0.Add(3*time.Minute).UnixNano(), s0.Add(4*time.Minute).UnixNano(), time.Minute),
	}}
	answers := lokiEngineAnswers(t, "stored_spelling_verdict_reuse", []oraclerun.EngineDataSet{set})
	for _, reuse := range []bool{true, false} {
		srv, fake := newPushdownFakeVL(t, rows, nil)
		p, err := New(Config{BackendURL: srv.URL, Cache: cache.New(time.Minute, 1000), LogLevel: "error", MetadataInventoryParallelism: -1})
		if err != nil {
			t.Fatal(err)
		}
		p.storeBackendVersion("v1.54.0", "v1.54.0")
		p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		requests := set.Requests[2:]
		if reuse {
			requests = set.Requests[:2]
		}
		for _, request := range requests {
			fake.mu.Lock()
			before := len(fake.stats)
			fake.mu.Unlock()
			got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+request.Form, nil)
			want := answers[request.ID]
			if err := recordedParserDifference(recordedParserCase{Status: want.Status, Response: want.Body}, got.Code, got.Body.Bytes()); err != nil {
				t.Errorf("%s: %v", request.ID, err)
			}
			fake.mu.Lock()
			copied := slices.ContainsFunc(fake.stats[before:], func(q string) bool { return strings.Contains(q, "| format if") })
			fake.mu.Unlock()
			// The second request reads no line that stores svc.tier: alone it writes no copy pipe, after the first it
			// reuses the found verdict and writes them.
			if wantCopies := request.ID != "reuse/second-alone"; copied != wantCopies {
				t.Errorf("%s: copy pipes written %v, want %v", request.ID, copied, wantCopies)
			}
		}
	}
}

// The limit 1 read that decides the stored spelling copies runs beside the stats pushdown without them, so a window
// with no such row costs no extra round trip: here the read answers only once the stats query arrived, which a read
// sent first would never see (the request would time out). A row found discards that attempt and asks again with the
// copy pipes. A request marked by deterministicProbes reads first.
//
// conformance: semantics/underscore-label-filter-on-stored-dotted-field
func TestStoredSpellingReadRunsBesideTheStats(t *testing.T) {
	const read = `| filter "svc.tier":* OR "svc-tier":* | limit 1`
	params := url.Values{"query": {`sum by (level, detected_level) (count_over_time({app="a"} | json | svc_tier="gold" | drop __error__, __error_details__ [1m]))`}, "start": {"1767225600"}, "end": {"1767229200"}, "step": {"60"}}
	for _, tc := range []struct {
		held, deterministic bool
	}{{false, false}, {true, false}, {false, true}, {true, true}} {
		var mu sync.Mutex
		var sent []string
		statsSeen := make(chan struct{})
		var once sync.Once
		vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			q := r.Form.Get("query")
			stats := strings.Contains(r.URL.Path, "stats_query")
			mu.Lock()
			switch {
			case strings.HasSuffix(q, read):
				sent = append(sent, "read")
			case stats && strings.Contains(q, "| format if"):
				sent = append(sent, "stats copies")
			case stats:
				sent = append(sent, "stats")
			}
			mu.Unlock()
			if stats {
				once.Do(func() { close(statsSeen) })
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
				return
			}
			if strings.HasSuffix(q, read) {
				if !tc.deterministic {
					select {
					case <-statsSeen:
					case <-time.After(10 * time.Second):
						t.Errorf("held=%v: the read waited for a stats query that never came", tc.held)
					}
				}
				if tc.held {
					_, _ = w.Write([]byte(`{"_msg":"x"}` + "\n"))
				}
			}
		}))
		p := newTestProxy(t, vl.URL)
		p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
		if tc.deterministic {
			req = req.WithContext(context.WithValue(req.Context(), deterministicProbesKey{}, true))
		}
		rec := httptest.NewRecorder()
		p.handleQueryRange(rec, req)
		vl.Close()
		mu.Lock()
		got := slices.Clone(sent)
		mu.Unlock()
		want := []string{"read", "stats"}
		switch {
		case tc.held && tc.deterministic:
			want = []string{"read", "stats copies"}
		case tc.held:
			want = []string{"read", "stats", "stats copies"}
		}
		if !tc.deterministic {
			// The read and the first stats query run beside each other: their order is not fixed.
			slices.Sort(got)
		}
		if rec.Code != http.StatusOK || !slices.Equal(got, want) {
			t.Errorf("held=%v deterministic=%v: status %d, calls %q, want %q: %s", tc.held, tc.deterministic, rec.Code, got, want, rec.Body)
		}
	}
}

// A failed stored spelling read fails the request as when it was read first, whether it ran beside the stats or
// before them: the stats answer without the copies is not served in its place.
//
// conformance: semantics/underscore-label-filter-on-stored-dotted-field
func TestStoredSpellingReadErrorFailsTheRequest(t *testing.T) {
	params := url.Values{"query": {`sum by (level, detected_level) (count_over_time({app="a"} | json | svc_tier="gold" | drop __error__, __error_details__ [1m]))`}, "start": {"1767225600"}, "end": {"1767229200"}, "step": {"60"}}
	codes := map[bool]int{}
	for _, deterministic := range []bool{false, true} {
		vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			if strings.HasSuffix(r.Form.Get("query"), `| filter "svc.tier":* OR "svc-tier":* | limit 1`) {
				http.Error(w, "storage unavailable", http.StatusServiceUnavailable)
				return
			}
			if strings.Contains(r.URL.Path, "stats_query") {
				_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`))
			}
		}))
		p := newTestProxy(t, vl.URL)
		p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
		req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
		if deterministic {
			req = req.WithContext(context.WithValue(req.Context(), deterministicProbesKey{}, true))
		}
		rec := httptest.NewRecorder()
		p.handleQueryRange(rec, req)
		vl.Close()
		codes[deterministic] = rec.Code
		if rec.Code == http.StatusOK {
			t.Errorf("deterministic=%v: a failed read answered 200: %s", deterministic, rec.Body)
		}
	}
	if codes[false] != codes[true] {
		t.Errorf("status beside the stats %d, read first %d", codes[false], codes[true])
	}
}
