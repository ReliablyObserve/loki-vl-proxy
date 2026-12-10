package proxy

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	fj "github.com/valyala/fastjson"
)

// Rows of a JSON line holding a level key beside a stored level field:
//   - record: a pipeline stores the record's attributes (attr.itemID,
//     code.line.number) and its level beside the line, the way Loki holds a
//     line with structured metadata; Loki shows level;
//   - projected: only the level is copied from the line (Loki holds the line
//     alone and shows no level);
//   - copied: every key of the line is copied into fields (likewise).
const (
	besideLineRecordRow = `{"_time":"2026-10-01T17:21:14Z","_msg":"{\"level\":\"warn\",\"msg\":\"request accepted\",\"seq\":\"7\"}",` +
		`"_stream":"{app=\"rec\"}","app":"rec","level":"warn","attr.itemID":"it-07","code.line.number":"101"}`
	besideLineProjectedRow = `{"_time":"2026-10-01T17:21:14Z","_msg":"{\"level\":\"warn\",\"msg\":\"request accepted\"}",` +
		`"_stream":"{app=\"proj\"}","app":"proj","level":"warn"}`
	besideLineCopiedRow = `{"_time":"2026-10-01T17:21:14Z","_msg":"{\"level\":\"warn\",\"msg\":\"request accepted\"}",` +
		`"_stream":"{app=\"copy\"}","app":"copy","level":"warn","msg":"request accepted"}`
)

func besideLineBackend(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.Form.Get("query")
		row := besideLineCopiedRow
		switch {
		case strings.Contains(q, `"rec"`):
			row = besideLineRecordRow
		case strings.Contains(q, `"proj"`):
			row = besideLineProjectedRow
		}
		if r.URL.Path == "/select/logsql/query" {
			_, _ = w.Write([]byte(row + "\n"))
			return
		}
		_, _ = w.Write([]byte(`{"values":[]}`))
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// A stored level beside a JSON line that holds a level key is the record's
// structured metadata when the row also stores fields that are no keys of the
// line (a pipeline writing the record's attributes beside the line): it shows
// in the log answer, with and without categorize-labels, on the buffered,
// streamed and windowed routes, and a filter on it keeps the line, as Loki
// answers the same record pushed as the line plus structured metadata. A level
// copied from the line alone, or with every other key of the line, stays
// hidden, as Loki holding the line alone shows no level.
//
// conformance: semantics/stored-level-hidden-beside-json-level-key, profiles/json-extraction-list-exposes-only-listed, loki_api_v1_query_range
func TestStoredLevelBesideJSONLevelKey(t *testing.T) {
	backend := besideLineBackend(t)
	for _, route := range []string{"buffered", "streamed", "windowed"} {
		p := lineFieldsProxy(t, backend, route)
		for _, tc := range []struct {
			app       string
			wantLevel bool
		}{
			{"rec", true},
			{"proj", false},
			{"copy", false},
		} {
			for _, categorize := range []bool{false, true} {
				rows := stageRows(t, p, `{app="`+tc.app+`"}`, categorize)
				if len(rows) != 1 {
					t.Fatalf("%s %s categorize=%v: %d rows", route, tc.app, categorize, len(rows))
				}
				shown := slices.Contains(rows[0].stream, "level") || slices.Contains(rows[0].sm, "level")
				if shown != tc.wantLevel {
					t.Errorf("%s %s categorize=%v: level shown %v, want %v: %+v", route, tc.app, categorize, shown, tc.wantLevel, rows[0])
				}
				if categorize && tc.wantLevel && !slices.Contains(rows[0].sm, "level") {
					t.Errorf("%s %s: level is not structured metadata: %+v", route, tc.app, rows[0])
				}
			}
			// A filter on the stored level keeps the line exactly when Loki shows the level.
			kept := len(stageRows(t, p, `{app="`+tc.app+`"} | level="warn"`, false))
			if want := map[bool]int{true: 1, false: 0}[tc.wantLevel]; kept != want {
				t.Errorf("%s %s | level=\"warn\": %d lines, want %d", route, tc.app, kept, want)
			}
		}
	}
}

// storesFieldsBesideLine reads only fields that are no keys of the line, no
// stream fields, no internal or level fields and no names the stages write.
//
// conformance: semantics/stored-level-hidden-beside-json-level-key
func TestStoresFieldsBesideLine(t *testing.T) {
	line := []byte(`{"level":"warn","msg":"m","obj":{"a":"b"},"o.k":"v"}`)
	stream := map[string]string{"app": "x"}
	keys := func(names ...string) func(func(string) bool) { return slices.Values(names) }
	e := &lineFieldExposure{}
	for _, tc := range []struct {
		fields []string
		want   bool
	}{
		{[]string{"_time", "_msg", "_stream", "app", "level", "detected_level", "msg"}, false},
		{[]string{"obj.a", "o.k"}, false},
		{[]string{"msg", "attr.itemID"}, true},
		{[]string{"code.line.number"}, true},
		{[]string{"attr"}, true},
	} {
		if got := e.storesFieldsBesideLine(line, keys(tc.fields...), stream); got != tc.want {
			t.Errorf("fields %v: %v, want %v", tc.fields, got, tc.want)
		}
	}
	if e.storesFieldsBesideLine([]byte("plain text"), keys("attr.x"), stream) {
		t.Error("a line that is no JSON object stores no field beside it")
	}
	if (*lineFieldExposure)(nil).storesFieldsBesideLine(line, keys("attr.x"), stream) {
		t.Error("no exposure reads no field")
	}
	declared := &lineFieldExposure{storedFieldsAreMetadata: true}
	if !declared.storesFieldsBesideLine(line, keys("msg"), stream) {
		t.Error("a declared structured-metadata store keeps the stored level as metadata whatever else the row holds")
	}
	if declared.storesFieldsBesideLine([]byte("plain text"), keys("attr.x"), stream) {
		t.Error("a line that is no JSON object stores no field beside it, declared or not")
	}
	written := &lineFieldExposure{names: exposedNames{namePos: map[string]int{"captured": 0}, n: 1}}
	if written.storesFieldsBesideLine(line, keys("captured"), stream) {
		t.Error("a name the stages write is no stored field")
	}
	// rowLineKeys drops level from a record row's line keys only.
	if keys := e.rowLineKeys(line, keys("attr.x"), stream); keys["msg"] || len(keys) != 3 {
		t.Errorf("record row line keys %v", keys)
	} else if _, ok := keys["level"]; ok {
		t.Errorf("record row keeps level: %v", keys)
	}
	if keys := e.rowLineKeys(line, keys("msg"), stream); len(keys) != 4 {
		t.Errorf("copied row line keys %v", keys)
	}
	// fjFieldNames stops when the consumer stops.
	var p fj.Parser
	row, err := p.Parse(`{"a":"1","b":"2","c":"3"}`)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for name := range fjFieldNames(row) {
		got = append(got, name)
		if len(got) == 2 {
			break
		}
	}
	if len(got) != 2 {
		t.Errorf("fjFieldNames yielded %v", got)
	}
	text, _ := p.Parse(`"text"`)
	if n := len(slices.Collect(fjFieldNames(text))); n != 0 {
		t.Errorf("a non-object row yielded %d names", n)
	}
}

// A bare-parser metric over a record row keeps the stored level as a series
// label, as Loki's series carry structured metadata; a row that copied the
// level from its line alone still leaves it out (the pinned projected rows).
//
// conformance: semantics/stored-level-hidden-beside-json-level-key, profiles/json-extraction-list-exposes-only-listed, loki_api_v1_query_range
func TestBareParserMetric_StoredLevelBesideLine(t *testing.T) {
	for _, tc := range []struct {
		name      string
		fields    map[string]string
		parser    string
		wantLevel string
	}{
		{"record, extraction list", map[string]string{"attr.itemID": "it-07"}, `json msg="msg"`, "info"},
		{"record, bare json", map[string]string{"attr.itemID": "it-07", "app": "projection"}, `json`, "info"},
		{"projected, extraction list", nil, `json msg="msg"`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fields := map[string]string{"_time": "1704067200000000000", "_stream": `{app="projection"}`,
				"_msg": `{"level":"info","msg":"hello"}`, "level": "info"}
			for k, v := range tc.fields {
				fields[k] = v
			}
			row, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			line := append(row, '\n')
			backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write(line)
			}))
			defer backend.Close()
			p := lineFieldsProxy(t, backend.URL, "buffered")
			baseQuery := `{app="projection"} | ` + tc.parser + ` | drop __error__`
			series, err := p.fetchBareParserMetricSeries(t.Context(),
				`count_over_time(`+baseQuery+` [1m])`,
				bareParserMetricCompatSpec{funcName: "count_over_time", baseQuery: baseQuery, rangeWindow: time.Minute},
				"1704067140000000000", "1704067260000000000")
			if err != nil || len(series) != 1 {
				t.Fatalf("series %+v %v", series, err)
			}
			if got := series[0].metric["level"]; got != tc.wantLevel {
				t.Errorf("level = %q, want %q: %+v", got, tc.wantLevel, series[0].metric)
			}
		})
	}
}

// hidesMetricRowLevel hides a range-metric row's stored level only when the
// line holds the key, no stream level exists and the row stores nothing
// beside its line.
//
// conformance: semantics/stored-level-hidden-beside-json-level-key
func TestHidesMetricRowLevel(t *testing.T) {
	e := &lineFieldExposure{}
	var p fj.Parser
	row := func(extra string) *fj.Value {
		v, err := p.Parse(`{"_msg":"{\"level\":\"warn\",\"msg\":\"m\"}","level":"warn"` + extra + `}`)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	for _, tc := range []struct {
		extra, level, stream string
		want                 bool
	}{
		{``, "warn", `{app="a"}`, true},
		{`,"attr.x":"1"`, "warn", `{app="a"}`, false},
		{``, "warn", `{app="a",level="warn"}`, false},
		{``, "", `{app="a"}`, false},
	} {
		if got := e.hidesMetricRowLevel(row(tc.extra), tc.level, tc.stream); got != tc.want {
			t.Errorf("extra %q level %q stream %s: %v, want %v", tc.extra, tc.level, tc.stream, got, tc.want)
		}
	}
	if (*lineFieldExposure)(nil).hidesMetricRowLevel(row(``), "warn", `{app="a"}`) {
		t.Error("no exposure hides no level")
	}
}
