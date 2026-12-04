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
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// A label filter after `| json` or `| logfmt` on a label the label translation reads from a stored OpenTelemetry
// field (host_id is host.id, k8s_pod_name k8s.pod.name under the default -label-style=underscores): Loki's label is
// the stored value where the entry holds it (structured metadata or a stream label; the parser's key of that name is
// then name_extracted) and the parser's key otherwise. The query plan wrote a filter on the stored field alone, so a
// line that holds the key while the entry stores no such field was dropped: `| logfmt | host_id!=""` answered no
// series where Loki answered one per host.

// otelParsedLabelData is two streams, logfmt and json, whose lines hold host_id and k8s_pod_name (also spelled
// host.id), some entries storing host_id as an OpenTelemetry field (structured metadata host_id on Loki, the field
// host.id on VictoriaLogs) beside or instead of the line's key.
func otelParsedLabelData(s0 time.Time) ([]oraclerun.EngineStream, oraclerun.ServeDataSet) {
	var streams []oraclerun.EngineStream
	var store oraclerun.ServeDataSet
	for _, kind := range []string{"logfmt", "json", "logfmt-keys"} {
		stream := oraclerun.EngineStream{Labels: map[string]string{"app": "otel", "kind": kind}}
		for i := 0; i < 48; i++ {
			ts := s0.Add(time.Duration(i) * 5 * time.Second)
			host, pod := fmt.Sprintf("h-%d", i%3), fmt.Sprintf("pod-%d", i%4)
			var line string
			switch {
			case kind == "logfmt-keys": // the issue's data: the keys on the line only
				line = fmt.Sprintf(`level=info host_id=%s k8s_pod_name=%s msg=plain`, host, pod)
			case i%6 == 4: // the key spelled with a dot
				line = fmt.Sprintf(`level=info host.id=%s k8s.pod.name=%s msg=dotted`, host, pod)
				if kind == "json" {
					line = fmt.Sprintf(`{"level":"info","host":{"id":%q},"k8s":{"pod":{"name":%q}},"msg":"dotted"}`, host, pod)
				}
			case i%6 == 5: // no key on the line
				line = `level=warn msg=nokey`
				if kind == "json" {
					line = `{"level":"warn","msg":"nokey"}`
				}
			default:
				line = fmt.Sprintf(`level=info host_id=%s k8s_pod_name=%s msg=plain`, host, pod)
				if kind == "json" {
					line = fmt.Sprintf(`{"level":"info","host_id":%q,"k8s_pod_name":%q,"msg":"plain"}`, host, pod)
				}
			}
			entry := oraclerun.EngineEntry{TS: ts.UnixNano(), Line: line}
			row := oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", "otel"}, {"kind", kind}}, Fields: [][2]string{{"_msg", line}}}
			if i%4 == 1 && kind != "logfmt-keys" { // an OpenTelemetry attribute stored beside (or instead of) the line's key
				stored := fmt.Sprintf("stored-%d", i%2)
				entry.Metadata = map[string]string{"host_id": stored}
				row.Fields = append(row.Fields, [2]string{"host.id", stored})
			}
			stream.Entries = append(stream.Entries, entry)
			store.Rows = append(store.Rows, row)
		}
		streams = append(streams, stream)
	}
	return streams, store
}

// otelParsedLabelQueries are the Drilldown field breakdowns of the issue (shape o) and the filters around them, after
// both parsers: existence, equality with a parsed and a stored value, inequality, regexp, the empty value. The logfmt
// grouping reads lines that hold the keys only: a grouping over entries that also store the field or spell the key
// with a dot is an open difference of its own (semantics/otel-label-grouping-after-parser).
var otelParsedLabelQueries = func() []string {
	out := []string{
		// The issue's shape o and its k8s_pod_name twin, over lines that hold the keys.
		`sum by (host_id) (count_over_time({app="otel",kind="logfmt-keys"} | logfmt | drop __error__, __error_details__ | host_id!="" [1m]))`,
		`sum by (k8s_pod_name) (count_over_time({app="otel",kind="logfmt-keys"} | logfmt | drop __error__, __error_details__ | k8s_pod_name!="" [1m]))`,
		`sum by (k8s_pod_name) (count_over_time({app="otel",kind="logfmt-keys"} | logfmt | k8s_pod_name=~"pod-[12]" [1m]))`,
		// The JSON twin, also over stored and dotted spellings (its grouping is the ordered JSON route's).
		`sum by (host_id) (count_over_time({app="otel",kind="json"} | json | drop __error__, __error_details__ | host_id!="" [1m]))`,
	}
	for _, kind := range []string{"logfmt", "json"} {
		sel := `{app="otel",kind="` + kind + `"} | ` + kind
		out = append(out,
			`sum(count_over_time(`+sel+` | host_id!="" [1m]))`,
			`sum(count_over_time(`+sel+` | k8s_pod_name!="" [1m]))`,
			`sum(count_over_time(`+sel+` | host_id="h-1" [1m]))`,
			`sum(count_over_time(`+sel+` | host_id="stored-1" [1m]))`,
			`sum(count_over_time(`+sel+` | host_id!="h-1" [1m]))`,
			`sum(count_over_time(`+sel+` | host_id=~"h-[01]" [1m]))`,
			`sum(count_over_time(`+sel+` | host_id!~"stored.*" [1m]))`,
			`sum(count_over_time(`+sel+` | host_id="" [1m]))`,
			`sum(count_over_time(`+sel+` | k8s_pod_name=~"pod-[12]" [1m]))`,
		)
	}
	return out
}()

// TestOTelParsedLabelFilterMatchesLoki: the filters on an OpenTelemetry-named label after a parser answer what Loki
// answers (recorded with the engine oracle for the metrics and the pipeline oracle for the lines a log query keeps),
// through the full HTTP route over the fake VictoriaLogs every run and over VictoriaLogs v1.49.0 and v1.54.0
// themselves (test/oracle/vl serve) with LVP_RUN_ORACLES=1.
//
// conformance: semantics/otel-name-label-filter-after-parser
func TestOTelParsedLabelFilterMatchesLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	streams, store := otelParsedLabelData(s0)
	set := oraclerun.EngineDataSet{Streams: streams}
	for i, q := range otelParsedLabelQueries {
		set.Requests = append(set.Requests, lokiMetricRequest(fmt.Sprintf("otel/%d", i), q, s0.Add(time.Minute).UnixNano(), s0.Add(4*time.Minute).UnixNano(), time.Minute))
	}
	answers := lokiEngineAnswers(t, "otel_parsed_label_filter", []oraclerun.EngineDataSet{set})
	// The log queries of the same filters: the lines Loki's pipeline keeps (recorded with the pipeline oracle).
	var lineCases []oraclerun.ProcessCase
	for _, q := range otelParsedLabelLogQueries {
		for _, stream := range streams {
			for _, entry := range stream.Entries {
				lineCases = append(lineCases, oraclerun.ProcessCase{Query: q, Labels: stream.Labels, Line: entry.Line, Metadata: entry.Metadata})
			}
		}
	}
	kept := lokiProcessAnswers(t, "otel_parsed_label_filter_lines", lineCases)
	wantLines := make([][]string, len(otelParsedLabelLogQueries))
	for i, c := range lineCases {
		if kept[i].Error != "" {
			t.Fatalf("%s over %q: Loki %s", c.Query, c.Line, kept[i].Error)
		}
		if kept[i].Selected && kept[i].Keep {
			at := slices.Index(otelParsedLabelLogQueries, c.Query)
			wantLines[at] = append(wantLines[at], c.Line)
		}
	}
	check := func(t *testing.T, p *Proxy) {
		t.Helper()
		p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil) // the default -label-style
		for i, q := range otelParsedLabelLogQueries {
			form := url.Values{"query": {q}, "start": {strconv.FormatInt(s0.UnixNano(), 10)}, "end": {strconv.FormatInt(s0.Add(5*time.Minute).UnixNano(), 10)},
				"limit": {"1000"}, "direction": {"forward"}}
			got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+form.Encode(), nil)
			if got.Code != 200 {
				t.Errorf("%s: status %d %s", q, got.Code, got.Body.String())
				continue
			}
			want := slices.Sorted(slices.Values(wantLines[i]))
			if g := otelAnswerLines(t, got.Body.Bytes()); !slices.Equal(g, want) {
				t.Errorf("%s: %d lines, Loki %d\n proxy %q\n Loki  %q", q, len(g), len(want), g, want)
			}
		}
		for i, request := range set.Requests {
			got := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+request.Form, nil)
			want := answers[request.ID]
			if err := recordedParserDifference(recordedParserCase{Status: want.Status, Response: want.Body}, got.Code, got.Body.Bytes()); err != nil {
				t.Errorf("%s %s: %v", request.ID, otelParsedLabelQueries[i], err)
			}
		}
	}
	// The fake VictoriaLogs every run (its filters, unpack and stats over the same rows).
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

// otelParsedLabelLogQueries are log queries with the filters of otelParsedLabelQueries.
var otelParsedLabelLogQueries = func() []string {
	var out []string
	for _, kind := range []string{"logfmt", "json"} {
		sel := `{app="otel",kind="` + kind + `"} | ` + kind
		for _, filter := range []string{`host_id="h-1"`, `host_id="stored-1"`, `host_id!=""`, `k8s_pod_name=~"pod-[12]"`, `host_id=""`} {
			out = append(out, sel+" | "+filter)
		}
	}
	return out
}()

// otelAnswerLines is the sorted lines of a streams answer.
func otelAnswerLines(t *testing.T, body []byte) []string {
	t.Helper()
	var resp struct {
		Data struct {
			Result []struct {
				Values [][2]string `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	var lines []string
	for _, s := range resp.Data.Result {
		for _, v := range s.Values {
			lines = append(lines, v[1])
		}
	}
	slices.Sort(lines)
	return lines
}

// An answer cached before the filter read the parsed key is not served after it: the response keys of a filter after
// a parser on an OpenTelemetry name carry the fence, on the log window site too, and other queries keep their keys.
//
// conformance: semantics/otel-name-label-filter-after-parser, cache-response-key-versions
func TestOTelLabelAfterParserFence(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  bool
	}{
		{`sum by (host_id) (count_over_time({app="a"} | logfmt | drop __error__, __error_details__ | host_id!="" [1m]))`, true},
		{`{app="a"} | json | k8s_pod_name="p"`, true},
		{`{app="a"} | logfmt | host_id="h" | line_format "{{.msg}}"`, true},
		{`{app="a"} | host_id="h" | logfmt`, false},
		{`{app="a"} | logfmt | caller="c"`, false},
		{`sum by (host_id) (count_over_time({app="a"} | logfmt [1m]))`, false},
	} {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+url.Values{"query": {tc.query}, "start": {"1"}, "end": {"2"}, "step": {"1"}}.Encode(), nil)
		for _, site := range []responseKeySite{responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange, responseKeyLogWindowShape} {
			if got := strings.Contains(responseKeyFences(r, tc.query, site), otelLabelAfterParserResponseVersion); got != tc.want {
				t.Errorf("%s (site %d): fenced %v, want %v", tc.query, site, got, tc.want)
			}
		}
	}
}
