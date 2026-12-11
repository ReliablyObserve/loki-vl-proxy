package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

// tailTemplateBackend answers VictoriaLogs log reads over rows (history) and a tail that streams live after the
// tail opens, then waits; queries records what each route was asked.
type tailTemplateBackend struct {
	*httptest.Server
	mu      sync.Mutex
	rows    []templateBackendRow
	live    []templateBackendRow
	queries map[string][]string
}

func newTailTemplateBackend(t *testing.T, rows, live []templateBackendRow) *tailTemplateBackend {
	t.Helper()
	b := &tailTemplateBackend{rows: rows, live: live, queries: map[string][]string{}}
	write := func(w http.ResponseWriter, out []templateBackendRow) {
		var body bytes.Buffer
		for _, row := range out {
			ts := time.Unix(0, row.ns).UTC().Format(time.RFC3339Nano)
			fmt.Fprintf(&body, `{"_time":%q,"_msg":%q,"_stream":"{app=\"%s\"}","app":%q}`+"\n", ts, row.msg, row.app, row.app)
		}
		_, _ = w.Write(body.Bytes())
	}
	b.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		b.mu.Lock()
		b.queries[r.URL.Path] = append(b.queries[r.URL.Path], r.Form.Get("query"))
		b.mu.Unlock()
		switch r.URL.Path {
		case "/select/logsql/query":
			from, to := templateBackendTime(r.Form.Get("start"), math.MinInt64), templateBackendTime(r.Form.Get("end"), math.MaxInt64)
			var out []templateBackendRow
			for _, row := range b.rows {
				if row.ns >= from && row.ns <= to {
					out = append(out, row)
				}
			}
			desc := strings.Contains(r.Form.Get("query"), "_time desc")
			sort.SliceStable(out, func(i, j int) bool { return (out[i].ns > out[j].ns) == desc })
			var limit int
			if _, err := fmt.Sscan(r.Form.Get("limit"), &limit); err == nil && limit > 0 && len(out) > limit {
				out = out[:limit]
			}
			w.Header().Set("Content-Type", "application/x-ndjson")
			write(w, out)
		case "/select/logsql/tail":
			w.Header().Set("Content-Type", "application/x-ndjson")
			w.WriteHeader(http.StatusOK)
			write(w, b.live)
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			<-r.Context().Done()
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}
	}))
	t.Cleanup(b.Close)
	return b
}

// tailTemplateLines opens a tail of query and reads the lines of its frames until want lines or a quiet second.
func tailTemplateLines(t *testing.T, p *Proxy, params url.Values, categorize bool, want int) ([]string, []json.RawMessage) {
	t.Helper()
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	front := httptest.NewServer(mux)
	t.Cleanup(front.Close)
	headers := http.Header{"X-Scope-OrgID": {"0"}}
	if categorize {
		headers.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
	}
	conn, resp, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(front.URL, "http")+"/loki/api/v1/tail?"+params.Encode(), headers)
	if err != nil {
		status := 0
		if resp != nil {
			status = resp.StatusCode
		}
		t.Fatalf("tail refused: %d %v", status, err)
	}
	defer func() { _ = conn.Close() }()
	var lines []string
	var frames []json.RawMessage
	for len(lines) < want {
		_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
		_, msg, err := conn.ReadMessage()
		if err != nil {
			break
		}
		frames = append(frames, msg)
		var frame struct {
			Streams []struct {
				Values [][]json.RawMessage `json:"values"`
			} `json:"streams"`
		}
		if err := json.Unmarshal(msg, &frame); err != nil {
			t.Fatal(err)
		}
		for _, s := range frame.Streams {
			for _, v := range s.Values {
				var line string
				_ = json.Unmarshal(v[1], &line)
				lines = append(lines, line)
			}
		}
	}
	return lines, frames
}

// A live tail with a stage after a template that calls a function runs the stages on the proxy: VictoriaLogs tails
// the prefix (no template text reaches it), the history is the newest limit entries the stages keep, oldest first
// (read on past entries they drop), and each live entry goes through the same stages.
//
// conformance: semantics/template-function-stages-the-proxy-does-not-run
func TestTailRunsTheTemplatePipeline(t *testing.T) {
	now := time.Now()
	var rows []templateBackendRow
	for i := 0; i < 30; i++ {
		msg := fmt.Sprintf("post %02d", i)
		if i%5 == 0 {
			msg = fmt.Sprintf("get %02d", i)
		}
		rows = append(rows, templateBackendRow{ns: now.Add(-time.Duration(30-i) * time.Second).UnixNano(), msg: msg, app: "web"})
	}
	live := []templateBackendRow{
		{ns: now.Add(time.Second).UnixNano(), msg: "post live", app: "web"},
		{ns: now.Add(2 * time.Second).UnixNano(), msg: "get live", app: "web"},
	}
	backend := newTailTemplateBackend(t, rows, live)
	p := templateTestProxy(t, backend.URL, func(c *Config) { c.TailMode = TailModeNative })
	params := url.Values{"query": {`{app="web"} | line_format "{{ __line__ | upper }}" |= "GET"`}, "limit": {"3"}}
	lines, frames := tailTemplateLines(t, p, params, false, 4)
	if got := strings.Join(lines, ","); got != "GET 15,GET 20,GET 25,GET LIVE" {
		t.Fatalf("lines %s (frames %s)", got, frames)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	for path, qs := range backend.queries {
		for _, q := range qs {
			if strings.Contains(q, "{{") {
				t.Errorf("%s was asked the template's text: %s", path, q)
			}
		}
	}
	if len(backend.queries["/select/logsql/tail"]) == 0 {
		t.Error("VictoriaLogs was never asked the tail")
	}
}

// The synthetic tail (polling) and categorize-labels run the same stages: the poll reads the prefix after the
// history, and a categorized frame carries the client's encoding flag with each entry's metadata and parsed labels.
//
// conformance: semantics/template-function-stages-the-proxy-does-not-run
func TestTailTemplatePipelineModes(t *testing.T) {
	now := time.Now()
	rows := []templateBackendRow{
		{ns: now.Add(-20 * time.Second).UnixNano(), msg: "get old", app: "web"},
		{ns: now.Add(-10 * time.Second).UnixNano(), msg: "post old", app: "web"},
		{ns: now.Add(500 * time.Millisecond).UnixNano(), msg: "get new", app: "web"},
	}
	backend := newTailTemplateBackend(t, rows, nil)
	p := templateTestProxy(t, backend.URL, func(c *Config) { c.TailMode = TailModeSynthetic; c.EmitStructuredMetadata = true })
	params := url.Values{"query": {`{app="web"} | label_format verb="{{ __line__ | trunc 3 | upper }}" | verb="GET" | line_format "{{ .verb }} {{ __line__ }}"`}}
	lines, frames := tailTemplateLines(t, p, params, true, 2)
	if got := strings.Join(lines, ","); got != "GET get old,GET get new" {
		t.Fatalf("lines %s (frames %s)", got, frames)
	}
	for _, frame := range frames {
		var f struct {
			Streams []struct {
				Stream map[string]string   `json:"stream"`
				Values [][]json.RawMessage `json:"values"`
			} `json:"streams"`
			Flags []string `json:"encodingFlags"`
		}
		if err := json.Unmarshal(frame, &f); err != nil || len(f.Flags) != 1 || f.Flags[0] != "categorize-labels" {
			t.Fatalf("frame %s: %v", frame, err)
		}
		for _, s := range f.Streams {
			if _, ok := s.Stream["verb"]; ok {
				t.Errorf("a label_format label in the stream labels of a categorized frame: %s", frame)
			}
			for _, v := range s.Values {
				if len(v) != 3 || !strings.Contains(string(v[2]), `"verb":"GET"`) {
					t.Errorf("entry %s: want verb among its parsed labels", v)
				}
			}
		}
	}
	// A template that adds no label: Loki's frame leaves the empty parsed category out (TestTailTemplatePipelineLikeLoki).
	params = url.Values{"query": {`{app="web"} | line_format "{{ __line__ | upper }}" |= "GET"`}}
	lines, frames = tailTemplateLines(t, p, params, true, 2)
	if got := strings.Join(lines, ","); got != "GET OLD,GET NEW" {
		t.Fatalf("lines %s (frames %s)", got, frames)
	}
	for _, frame := range frames {
		if bytes.Contains(frame, []byte(`"parsed":{}`)) || !bytes.Contains(frame, []byte(`{"structuredMetadata":{"detected_level":"unknown"}}`)) {
			t.Errorf("frame %s: want each entry's structured metadata alone, no empty parsed category", frame)
		}
	}
}

// Each shape the tail answered as main did before (its VictoriaLogs translation, or a 400 for a name main's tail
// check did not know) runs on the proxy: VictoriaLogs tails the selector, and the lines are the stages' output.
//
// conformance: semantics/template-function-stages-the-proxy-does-not-run
func TestTailTemplatePipelineShapes(t *testing.T) {
	now := time.Now()
	rows := []templateBackendRow{
		{ns: now.Add(-3 * time.Second).UnixNano(), msg: "get x", app: "web"},
		{ns: now.Add(-2 * time.Second).UnixNano(), msg: "post y", app: "web"},
	}
	for _, c := range []struct{ query, want string }{
		{`{app="web"} | line_format "{{ __line__ | upper }}" |= "X"`, "GET X"},
		{`{app="web"} | line_format "{{ __line__ | lower }}" |= "post"`, "post y"},
		{`{app="web"} | line_format "{{ .app | upper }}" |= "W"`, "WEB,WEB"},
		{`{app="web"} | line_format "{{ .app | ToUpper }} {{ __line__ }}" |= "y"`, "WEB post y"},
		{`{app="web"} | label_format x="{{ .app | upper }}" | x="WEB" | line_format "{{ .x }}"`, "WEB,WEB"},
	} {
		t.Run(c.query, func(t *testing.T) {
			backend := newTailTemplateBackend(t, rows, nil)
			p := templateTestProxy(t, backend.URL, func(c *Config) { c.TailMode = TailModeNative })
			lines, frames := tailTemplateLines(t, p, url.Values{"query": {c.query}}, false, len(strings.Split(c.want, ",")))
			if got := strings.Join(lines, ","); got != c.want {
				t.Fatalf("lines %s, want %s (frames %s)", got, c.want, frames)
			}
			backend.mu.Lock()
			defer backend.mu.Unlock()
			for path, qs := range backend.queries {
				for _, q := range qs {
					if strings.Contains(q, "{{") {
						t.Errorf("%s was asked the template's text: %s", path, q)
					}
				}
			}
		})
	}
}

// A tail entry read back after the evaluator writes it keeps its time, line and labels in each category: the frames
// of a tail carry what the stages left, and an entry that is not a tuple fails its batch instead of panicking.
func FuzzTailTemplateEntry(f *testing.F) {
	f.Add("1700000000000000000", "get x", "web", "info", "GET", true)
	f.Add("1", "", "", "", "", false)
	f.Fuzz(func(t *testing.T, ts, line, app, level, verb string, categorized bool) {
		e := templatePipelineEntry{ts: ts, line: line, labels: map[string]templateLabel{
			"app": {value: app}, "level": {value: level, category: categoryMetadata}, "verb": {value: verb, category: categoryParsed}}}
		tt := &tailTemplate{categorized: categorized}
		te := tt.encode(&e)
		back, err := tailTemplateEntry(te)
		if _, perr := strconv.ParseInt(ts, 10, 64); perr != nil {
			if err == nil {
				t.Fatalf("time %q read back", ts)
			}
			return
		}
		// A frame is JSON: a byte that is not UTF-8 reads back as U+FFFD, as in every answer.
		jsonText := func(v string) string {
			raw, _ := json.Marshal(v)
			var out string
			_ = json.Unmarshal(raw, &out)
			return out
		}
		if err != nil || back.ts != ts || back.line != jsonText(line) {
			t.Fatalf("%v: %q %q, want %q %q", err, back.ts, back.line, ts, line)
		}
		for name, l := range e.labels {
			got := back.labels[name]
			// The stream labels are written as JSON with the frame; the entry's tuple is read back through JSON here.
			want := l
			if categorized && l.category != categoryStream {
				want.value = jsonText(l.value)
			}
			if !categorized {
				want.category = categoryStream
			}
			if got != want {
				t.Fatalf("%s: %+v, want %+v", name, got, want)
			}
		}
		if _, err := tailTemplateEntry(tailEntry{value: map[string]string{"x": line}}); err == nil {
			t.Fatal("an entry that is not a tuple was read")
		}
	})
}
