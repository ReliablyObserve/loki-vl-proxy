package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Under -structured-metadata-series-identity every stored field beside the stream fields is the row's Loki
// structured metadata, and a label filter before any parser reads it as Loki reads metadata pushed beside the line:
// `{app="pay"} | action="refund"` keeps the entries whose metadata action is refund, whatever key the JSON line
// carries under that name. Without the declaration such a field is content of the line no stage exposed
// (profiles/label-filter-on-line-field) and every row VictoriaLogs matched was dropped.

// storedFieldsMetadataStream is the stream the entries are pushed to on both sides.
const storedFieldsMetadataStream = `{app="pay"}`

// storedFieldsMetadataData is two streams (one per pod) of JSON lines that repeat action as a key of the line, each
// entry stored with metadata action (Loki) or the field action (VictoriaLogs) beside the line, and a metadata region
// on every entry. The kinds cycle: metadata refund with line key sale, metadata sale with line key refund, both
// refund, no metadata with line key sale, and no metadata with no key. A filter on action before a parser reads
// the metadata on Loki, so the kinds with and without it decide what each filter keeps. Loki's ingest adds
// detected_level to every entry's structured metadata (unknown: no line carries a level) and the engine oracle has
// no ingest, so the Loki entries carry it explicitly; the proxy derives it from the VictoriaLogs row.
func storedFieldsMetadataData(s0 time.Time) ([]oraclerun.EngineStream, oraclerun.ServeDataSet, []pushdownRow) {
	var streams []oraclerun.EngineStream
	var store oraclerun.ServeDataSet
	var rows []pushdownRow
	for p, pod := range []string{"p1", "p2"} {
		stream := oraclerun.EngineStream{Labels: map[string]string{"app": "pay", "pod": pod}}
		for i := 0; i < 30; i++ {
			ts := s0.Add(time.Duration(i*10+p*5) * time.Second)
			region := []string{"eu", "us"}[i%2]
			n := strconv.Itoa(i)
			var line, stored string
			switch i % 5 {
			case 0:
				line, stored = `{"action":"sale","n":`+n+`,"msg":"ok"}`, "refund"
			case 1:
				line, stored = `{"action":"refund","n":`+n+`,"msg":"ok"}`, "sale"
			case 2:
				line, stored = `{"action":"refund","n":`+n+`,"msg":"ok"}`, "refund"
			case 3:
				line, stored = `{"action":"sale","n":`+n+`,"msg":"ok"}`, ""
			default:
				line, stored = `{"n":`+n+`,"msg":"no key"}`, ""
			}
			storedFields := map[string]string{"region": region}
			fields := [][2]string{{"_msg", line}, {"region", region}}
			if stored != "" {
				storedFields["action"] = stored
				fields = append(fields, [2]string{"action", stored})
			}
			lokiMetadata := map[string]string{detectedLevelLabel: "unknown"}
			for k, v := range storedFields {
				lokiMetadata[k] = v
			}
			stream.Entries = append(stream.Entries, oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line, Metadata: lokiMetadata})
			store.Rows = append(store.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "pay"}, {"pod", pod}}, Fields: fields})
			rows = append(rows, pushdownRow{ts: ts, stream: map[string]string{"app": "pay", "pod": pod}, vl: storedFields, loki: lokiMetadata, msg: line})
		}
		streams = append(streams, stream)
	}
	return streams, store, rows
}

// storedFieldsMetadataFilters are the label filters before a parser on the stored field: equality, a regexp, the
// negations, the empty value.
var storedFieldsMetadataFilters = []string{`action="refund"`, `action=~"ref.*"`, `action!="refund"`, `action!=""`, `action=""`}

// storedFieldsMetadataMetricQueries are metrics over the same filters: summed, grouped by a stream label and by the
// metadata label itself.
var storedFieldsMetadataMetricQueries = func() []string {
	var out []string
	for _, filter := range storedFieldsMetadataFilters {
		out = append(out,
			`sum(count_over_time(`+storedFieldsMetadataStream+` | `+filter+` [1m]))`,
			`sum by (pod) (count_over_time(`+storedFieldsMetadataStream+` | `+filter+` [1m]))`,
		)
	}
	out = append(out, `sum by (action) (count_over_time(`+storedFieldsMetadataStream+` | action!="" [1m]))`)
	return out
}()

// storedFieldsMetadataEntry is one kept entry as both sides answer it with categorize-labels: the line and its
// structured metadata.
func storedFieldsMetadataEntry(line string, metadata map[string]string) string {
	return line + " " + canonicalLabelText(metadata)
}

// storedFieldsMetadataAnswerEntries reads a categorize-labels streams answer as sorted storedFieldsMetadataEntry
// texts.
func storedFieldsMetadataAnswerEntries(t *testing.T, body []byte) []string {
	t.Helper()
	var resp struct {
		Data struct {
			Result []struct {
				Values [][]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	var out []string
	for _, s := range resp.Data.Result {
		for _, v := range s.Values {
			var line string
			var categories struct {
				StructuredMetadata map[string]string `json:"structuredMetadata"`
			}
			if len(v) < 2 || json.Unmarshal(v[1], &line) != nil {
				t.Fatalf("entry %s", v)
			}
			if len(v) > 2 {
				_ = json.Unmarshal(v[2], &categories)
			}
			out = append(out, storedFieldsMetadataEntry(line, categories.StructuredMetadata))
		}
	}
	slices.Sort(out)
	return out
}

// TestStoredFieldsStructuredMetadataMatchesLoki: with -structured-metadata-series-identity, a label filter before a
// parser on a stored field named like a key of the JSON line answers what Loki answers for metadata pushed beside
// the line: the kept entries with action among their structured metadata (recorded with the pipeline oracle) and
// the metrics over the same filters (recorded with the engine oracle), through the full HTTP route over the fake
// VictoriaLogs every run and over VictoriaLogs v1.49.0 and v1.54.0 themselves (test/oracle/vl serve) with
// LVP_RUN_ORACLES=1. Without the declaration the log queries answer no entry (profiles/label-filter-on-line-field).
//
// conformance: profiles/stored-fields-structured-metadata, loki_api_v1_query_range
func TestStoredFieldsStructuredMetadataMatchesLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	streams, store, rows := storedFieldsMetadataData(s0)
	set := oraclerun.EngineDataSet{Streams: streams}
	for i, q := range storedFieldsMetadataMetricQueries {
		set.Requests = append(set.Requests, lokiMetricRequest(fmt.Sprintf("sm/%d", i), q, s0.Add(time.Minute).UnixNano(), s0.Add(4*time.Minute).UnixNano(), time.Minute))
	}
	answers := lokiEngineAnswers(t, "stored_fields_structured_metadata", []oraclerun.EngineDataSet{set})
	// The log queries: the entries Loki's pipeline keeps and the categories of their labels.
	logQueries := make([]string, len(storedFieldsMetadataFilters))
	for i, filter := range storedFieldsMetadataFilters {
		logQueries[i] = storedFieldsMetadataStream + " | " + filter
	}
	var lineCases []oraclerun.ProcessCase
	for _, q := range logQueries {
		for _, stream := range streams {
			for _, entry := range stream.Entries {
				lineCases = append(lineCases, oraclerun.ProcessCase{Query: q, Labels: stream.Labels, Line: entry.Line, Metadata: entry.Metadata, WithCategories: true})
			}
		}
	}
	kept := lokiProcessAnswers(t, "stored_fields_structured_metadata_lines", lineCases)
	wantEntries := make([][]string, len(logQueries))
	for i, c := range lineCases {
		if kept[i].Error != "" {
			t.Fatalf("%s over %q: Loki %s", c.Query, c.Line, kept[i].Error)
		}
		if kept[i].Selected && kept[i].Keep {
			at := slices.Index(logQueries, c.Query)
			wantEntries[at] = append(wantEntries[at], storedFieldsMetadataEntry(kept[i].Line, kept[i].StructuredMetadata))
		}
	}
	for _, want := range wantEntries {
		slices.Sort(want)
	}
	check := func(t *testing.T, p *Proxy) {
		t.Helper()
		for i, q := range logQueries {
			form := url.Values{"query": {q}, "start": {strconv.FormatInt(s0.UnixNano(), 10)}, "end": {strconv.FormatInt(s0.Add(6*time.Minute).UnixNano(), 10)},
				"limit": {"1000"}, "direction": {"forward"}}
			got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+form.Encode(), map[string]string{"X-Loki-Response-Encoding-Flags": "categorize-labels"})
			if got.Code != 200 {
				t.Errorf("%s: status %d %s", q, got.Code, got.Body.String())
				continue
			}
			if g := storedFieldsMetadataAnswerEntries(t, got.Body.Bytes()); !slices.Equal(g, wantEntries[i]) {
				t.Errorf("%s: %d entries, Loki %d\n proxy %s\n Loki  %s", q, len(g), len(wantEntries[i]), strings.Join(g, "\n       "), strings.Join(wantEntries[i], "\n       "))
			}
		}
		for i, request := range set.Requests {
			got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+request.Form, nil)
			want := answers[request.ID]
			if err := recordedParserDifference(recordedParserCase{Status: want.Status, Response: want.Body}, got.Code, got.Body.Bytes()); err != nil {
				t.Errorf("%s %s: %v", request.ID, storedFieldsMetadataMetricQueries[i], err)
			}
		}
	}
	newProxy := func(t *testing.T, backendURL, version string) *Proxy {
		t.Helper()
		p, err := New(Config{BackendURL: backendURL, Cache: cache.NewDisabled(), LogLevel: "error", MetadataInventoryParallelism: -1,
			EmitStructuredMetadata: true, LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
			LabelFilterRefillMaxPages: DefaultLabelFilterRefillMaxPages, StructuredMetadataSeriesIdentity: true})
		if err != nil {
			t.Fatal(err)
		}
		p.storeBackendVersion(version, version)
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		return p
	}
	// The fake VictoriaLogs every run (its filters on the stored field over the same rows).
	t.Run("fake", func(t *testing.T) {
		srv, _ := newPushdownFakeVL(t, rows, nil)
		check(t, newProxy(t, srv.URL, "v1.54.0"))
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
			check(t, newProxy(t, backend.URL, version.name))
		})
	}
}
