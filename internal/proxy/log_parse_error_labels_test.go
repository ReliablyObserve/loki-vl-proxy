package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

type recordedJSONLineError struct {
	Query   string `json:"q"`
	Line    string `json:"line"`
	Keep    bool   `json:"keep"`
	Error   string `json:"error"`
	Details string `json:"details"`
}

func readRecordedJSONLineErrors(t *testing.T) []recordedJSONLineError {
	t.Helper()
	b, err := os.ReadFile("testdata/json_line_errors_loki.json")
	if err != nil {
		t.Fatal(err)
	}
	var rows []recordedJSONLineError
	if err := json.Unmarshal(b, &rows); err != nil {
		t.Fatal(err)
	}
	if len(rows) < 500 {
		t.Fatalf("%d recorded rows: record them again (internal/querycorpus TestRecordJSONLineErrors)", len(rows))
	}
	return rows
}

// vlRowOf is a VictoriaLogs row of stream {app="s"} holding line, as a log query answers it.
func vlRowOf(line string) string {
	msg, _ := json.Marshal(line)
	return fmt.Sprintf(`{"_time":"2026-01-01T00:00:01Z","_msg":%s,"_stream":"{app=\"s\"}","app":"s"}`+"\n", msg)
}

// A log query's answer carries the error labels Loki's pipeline sets on the line, for every recorded line and stage
// form, in both encodings: the labels of the stream by default, the parsed metadata of the entry with
// categorize-labels. A form whose pipeline reads an error label by name, or rewrites the line before the parser,
// keeps its answer without the labels (the follow-up of semantics/parse-error-labels-on-log-lines).
//
// conformance: semantics/json-error-labels-on-log-rows
func TestJSONLineErrorLabelsMatchRecordedLoki(t *testing.T) {
	p := newTestProxy(t, "http://127.0.0.1:1")
	leftAsBefore := map[string]bool{
		`{app="s"} | drop __error__ | json`:       true,
		`{app="s"} | json | __error__=""`:         true,
		`{app="s"} | json | __error__!=""`:        true,
		`{app="s"} | line_format "{{.a}}" | json`: true,
	}
	forms := map[string]bool{}
	for _, row := range readRecordedJSONLineErrors(t) {
		forms[row.Query] = true
		kind := logQueryJSONLineErrors(row.Query)
		if leftAsBefore[row.Query] {
			if kind.kind != jsonLineErrorNone {
				t.Fatalf("%s: marks lines (%v), want the answer as before", row.Query, kind)
			}
			continue
		}
		if kind.kind == jsonLineErrorNone {
			t.Fatalf("%s: marks no line", row.Query)
		}
		for _, categorized := range []bool{false, true} {
			streams, _, err := p.vlReaderToLokiStreams(context.Background(), strings.NewReader(vlRowOf(row.Line)), row.Query, "", categorized, categorized, false)
			if err != nil {
				t.Fatalf("%s %q: %v", row.Query, row.Line, err)
			}
			if len(streams) != 1 {
				t.Fatalf("%s %q: %d streams", row.Query, row.Line, len(streams))
			}
			labels := streams[0]["stream"].(map[string]string)
			if categorized {
				labels = entryParsedLabels(t, streams[0])
			}
			if labels["__error__"] != row.Error || labels["__error_details__"] != row.Details {
				t.Errorf("%s %q (categorized %v): __error__=%q __error_details__=%q, Loki %q %q", row.Query, row.Line,
					categorized, labels["__error__"], labels["__error_details__"], row.Error, row.Details)
			}
			// The windowed converter: the stream labels, or the entry's parsed labels with categorize-labels.
			entries := p.vlLogsToLokiWindowEntries(context.Background(), []byte(vlRowOf(row.Line)), row.Query, categorized, categorized)
			if len(entries) != 1 {
				t.Fatalf("%s %q: %d window entries", row.Query, row.Line, len(entries))
			}
			labels = entries[0].Stream
			if categorized {
				labels = entries[0].Parsed
			}
			if labels["__error__"] != row.Error || labels["__error_details__"] != row.Details {
				t.Errorf("%s %q (window, categorized %v): __error__=%q __error_details__=%q, Loki %q %q", row.Query, row.Line,
					categorized, labels["__error__"], labels["__error_details__"], row.Error, row.Details)
			}
		}
	}
	if len(forms) < 20 {
		t.Fatalf("%d recorded forms", len(forms))
	}
}

// entryParsedLabels is the parsed metadata of a categorized stream's single entry.
func entryParsedLabels(t *testing.T, stream map[string]interface{}) map[string]string {
	t.Helper()
	values := stream["values"].([]interface{})
	if len(values) != 1 {
		t.Fatalf("%d entries", len(values))
	}
	entry := values[0].([]interface{})
	out := map[string]string{}
	if len(entry) < 3 {
		return out
	}
	b, err := json.Marshal(entry[2])
	if err != nil {
		t.Fatal(err)
	}
	var meta struct {
		Parsed map[string]string `json:"parsed"`
	}
	if err := json.Unmarshal(b, &meta); err != nil {
		t.Fatal(err)
	}
	for k, v := range meta.Parsed {
		out[k] = v
	}
	return out
}

// The windowed log path sets the same labels as the single request path.
//
// conformance: semantics/json-error-labels-on-log-rows
func TestJSONLineErrorLabelsWindowShape(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  jsonLineErrorKind
	}{
		{`{app="s"} | json`, jsonLineErrorFull},
		{`{app="s"} | json a, b="c"`, jsonLineErrorExpressions},
		{`{app="s"} | json | keep level`, jsonLineErrorFull},
		{`{app="s"} | json | __error__=""`, jsonLineErrorNone},
		{`{app="s"} | json | status >= 400 or __error_details__ != ""`, jsonLineErrorNone},
		{`{app="s"} | json | label_format e="{{.__error__}}"`, jsonLineErrorNone},
		{`{app="s"} | json | label_format __error__=a`, jsonLineErrorNone},
		{`{app="s"} | json | label_format x="{{.a}}"`, jsonLineErrorFull},
		{`{app="s"} | decolorize | json`, jsonLineErrorNone},
		{`{app="s"} | unpack | json`, jsonLineErrorNone},
		{`{app="s"} | json | unpack`, jsonLineErrorNone},
		{`{app="s"} | json | logfmt --strict`, jsonLineErrorNone},
		{`{app="s"} | json | json`, jsonLineErrorNone},
		{`{app="s"} | logfmt`, jsonLineErrorNone},
		{`{app="s"} | json | drop __error_details__=~"x.*"`, jsonLineErrorNone},
		{`{app="s"} | json | drop __error__=~"JSON.*"`, jsonLineErrorNone},
		{`{app="s"} | json | keep __error__="JSONParserErr"`, jsonLineErrorNone},
		{`{app="s"} | json | drop __error__="LogfmtParserErr"`, jsonLineErrorFull},
		{`{app="s"} | json a="[x"`, jsonLineErrorNone},
		{`{app="s"}`, jsonLineErrorNone},
		{`sum(count_over_time({app="s"} | json [5m]))`, jsonLineErrorNone},
	} {
		if got := newLogQueryShape(tc.query).jsonLineErrors.kind; got != tc.want {
			t.Errorf("%s: window shape %d, want %d", tc.query, got, tc.want)
		}
		if got := logQueryJSONLineErrors(tc.query).kind; got != tc.want {
			t.Errorf("%s: %d, want %d", tc.query, got, tc.want)
		}
	}
}

// A query whose lines are marked gets a cache key of its own, so an answer cached before the marking is never served;
// a query that marks no line keeps its key.
//
// conformance: semantics/json-error-labels-on-log-rows
func TestJSONLineErrorLabelsFenceTheCacheKeys(t *testing.T) {
	for _, site := range []responseKeySite{responseKeyCompatQuery, responseKeyCompatQueryRange, responseKeyInnerQueryRange, responseKeyLogWindowShape} {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?start=1&end=2&step=1", nil)
		if site == responseKeyLogWindowShape {
			r = nil
		}
		if got := responseKeyFences(r, `{app="s"} | json`, site); !strings.Contains(got, jsonLineErrorLabelsResponseVersion) {
			t.Errorf("site %d: %q holds no json line error fence", site, got)
		}
		for _, q := range []string{`{app="s"} | logfmt`, `{app="s"} | json | __error__=""`, `sum(count_over_time({app="s"} | json [5m]))`} {
			if got := responseKeyFences(r, q, site); strings.Contains(got, jsonLineErrorLabelsResponseVersion) {
				t.Errorf("site %d %s: %q holds the json line error fence", site, q, got)
			}
		}
	}
}

// FuzzJSONLineError holds the reading to its contract on any line: a valid JSON object of objects sets no error,
// and a line that opens with anything but JSON whitespace and a brace sets one.
//
// conformance: semantics/json-error-labels-on-log-rows
func FuzzJSONLineError(f *testing.F) {
	for _, s := range []string{``, `{}`, `{"a":"1"}`, `{"a":"1"`, `[1]`, `x`, `{"a":{"b":}}`, `level=info`} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, line string) {
		_, err := jsonLineError(line)
		trimmed := strings.TrimLeft(line, " \t\r\n")
		if trimmed == "" || trimmed[0] != '{' {
			if err == nil {
				t.Fatalf("%q: no error", line)
			}
			return
		}
		var v map[string]interface{}
		if json.Unmarshal([]byte(line), &v) == nil && err != nil && !strings.Contains(line, `\`) {
			t.Fatalf("%q: valid object, error %v", line, err)
		}
	})
}

// A row VictoriaLogs unpacked at ingest (a JSON line pushed without disable_message_parsing: no stored line, its keys
// as fields) was a JSON object VictoriaLogs read, which Loki's parser reads too: it gets no error label, whatever line
// the proxy rebuilds from its fields, in both converters, both encodings and with -json-line-fields-as-line-keys on
// and off. (A row with no stored line and no field is an empty line, which Loki rejects: the recorded answers.)
//
// conformance: semantics/json-error-labels-on-log-rows
func TestJSONLineErrorLabelsLeaveUnpackedRowsAlone(t *testing.T) {
	rows := `{"_time":"2026-01-01T00:00:01Z","_msg":"missing _msg field; see https://docs.victoriametrics.com/victorialogs/keyconcepts/#message-field","_stream":"{app=\"s\"}","app":"s","level":"info","a":"1"}` + "\n" +
		`{"_time":"2026-01-01T00:00:02Z","_stream":"{app=\"s\"}","app":"s","b":"x y"}` + "\n"
	for _, lineKeys := range []bool{false, true} {
		p, err := New(Config{BackendURL: "http://127.0.0.1:1", Cache: cache.New(time.Minute, 10), LogLevel: "error",
			JSONLineFieldsAsLineKeys: lineKeys})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		for _, q := range []string{`{app="s"} | json`, `{app="s"} | json a`} {
			for _, categorized := range []bool{false, true} {
				streams, _, err := p.vlReaderToLokiStreams(context.Background(), strings.NewReader(rows), q, "", categorized, categorized, false)
				if err != nil {
					t.Fatal(err)
				}
				for _, s := range streams {
					labels := s["stream"].(map[string]string)
					if _, ok := labels["__error__"]; ok {
						t.Errorf("line keys %v %s categorized %v: stream %v", lineKeys, q, categorized, labels)
					}
					for _, v := range s["values"].([]interface{}) {
						if strings.Contains(fmt.Sprint(v), "JSONParserErr") {
							t.Errorf("line keys %v %s categorized %v: entry %v", lineKeys, q, categorized, v)
						}
					}
				}
				for _, e := range p.vlLogsToLokiWindowEntries(context.Background(), []byte(rows), q, categorized, categorized) {
					if e.Stream["__error__"] != "" || e.Parsed["__error__"] != "" {
						t.Errorf("window: line keys %v %s categorized %v: %v %v", lineKeys, q, categorized, e.Stream, e.Parsed)
					}
				}
			}
		}
	}
}
