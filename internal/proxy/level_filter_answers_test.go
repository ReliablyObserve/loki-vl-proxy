package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"
)

// levelFilterRow is a stored entry: Loki attaches detected_level at ingest (stored here as the row's level
// from the stored level), whatever key the line holds.
type levelFilterRow struct {
	tag, stored, line string
}

var (
	// The line holds a detected_level key that differs from the ingest level.
	levelRowA = levelFilterRow{"A", "error", `{"detected_level":"warn","tag":"A"}`}
	levelRowB = levelFilterRow{"B", "info", `{"detected_level":"error","tag":"B"}`}
	// The line holds no such key.
	levelRowC = levelFilterRow{"C", "warn", `{"tag":"C"}`}
	// A logfmt line with a different detected_level key.
	levelRowD = levelFilterRow{"D", "error", `detected_level=warn tag=D`}
)

// levelFilterBackend answers like VictoriaLogs after it applied Loki's filter: the rows a query selects are written in
// the cases by hand from Loki's reading (the filter on detected_level reads the value attached at ingest, never a key
// of the line). It does not evaluate anything.
func levelFilterBackend(rows []levelFilterRow) *httptest.Server {
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// 17:10 on 2026-10-01: inside the one window the request spans.
		base := time.Date(2026, 10, 1, 17, 10, 0, 0, time.UTC)
		for i, row := range rows {
			body, _ := json.Marshal(map[string]string{
				"_time": base.Add(time.Duration(i) * time.Second).Format(time.RFC3339Nano), "_stream": `{app="a"}`,
				"_msg": row.line, "level": row.stored, "app": "a",
			})
			_, _ = w.Write(append(body, '\n'))
		}
	}))
}

// A filter on detected_level behind a stage that exposes no line key (decolorize, a line filter, a regexp parser) keeps
// the entries VictoriaLogs selected: the proxy does not drop one for a detected_level key of its line, which Loki's
// filter never reads (Loki attached the label at ingest). The expected entries are written by
// hand from Loki's reading of each query, not computed by the code under test.
//
// conformance: semantics/level-filter-after-stage, loki_api_v1_query_range
func TestLogQueryKeepsEntriesOfALevelFilterAfterAStage(t *testing.T) {
	for _, c := range []struct {
		name, query string
		selected    []levelFilterRow
	}{
		// Ingest level error: A, whose line key says warn.
		{"decolorize, level error", `{app="a"} | decolorize | detected_level="error"`, []levelFilterRow{levelRowA}},
		// B's key says error, its ingest level is info.
		{"line filter, level info", `{app="a"} |= "tag" | detected_level="info"`, []levelFilterRow{levelRowB}},
		{"regexp, level info", `{app="a"} | regexp "(?P<t>tag)" | detected_level="info"`, []levelFilterRow{levelRowB}},
		{"decolorize, not info", `{app="a"} | decolorize | detected_level!="info"`, []levelFilterRow{levelRowA, levelRowC}},
		// A and D (a logfmt line with a key that says warn) have ingest level error.
		{"line filter, level error", `{app="a"} |= "tag" | detected_level="error"`, []levelFilterRow{levelRowA, levelRowD}},
	} {
		want := make([]string, len(c.selected))
		for i, row := range c.selected {
			want[i] = row.tag
		}
		for _, path := range []string{"buffered", "streamed", "windowed"} {
			t.Run(c.name+" "+path, func(t *testing.T) {
				srv := levelFilterBackend(c.selected)
				defer srv.Close()
				p := lineFieldsProxy(t, srv.URL, path)
				q := url.Values{"query": {c.query}, "limit": {"100"}, "direction": {"forward"},
					"start": {"1790874360000000000"}, "end": {"1790874840000000000"}}
				w := httptest.NewRecorder()
				p.handleQueryRange(w, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+q.Encode(), nil).WithContext(context.Background()))
				if w.Code != http.StatusOK {
					t.Fatalf("status %d: %.300s", w.Code, w.Body.String())
				}
				var resp struct {
					Data struct {
						Result []struct {
							Values [][]string `json:"values"`
						} `json:"result"`
					} `json:"data"`
				}
				if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
					t.Fatal(err)
				}
				var got []string
				for _, s := range resp.Data.Result {
					for _, v := range s.Values {
						var line struct{ Tag string }
						if json.Unmarshal([]byte(v[1]), &line) == nil && line.Tag != "" {
							got = append(got, line.Tag)
						} else if i := strings.Index(v[1], "tag="); i >= 0 {
							got = append(got, v[1][i+4:])
						}
					}
				}
				slices.Sort(got)
				if !slices.Equal(got, want) {
					t.Errorf("%s (%s): entries %v, want %v", c.query, path, got, want)
				}
			})
		}
	}
}
