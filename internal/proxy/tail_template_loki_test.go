package proxy

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// tailTemplateLokiLines are the (time, line) pairs of a recorded Loki streams answer, in its order.
func tailTemplateLokiLines(t *testing.T, a lokiEngineAnswer) []string {
	t.Helper()
	if a.Status != http.StatusOK {
		t.Fatalf("Loki answered %d: %s", a.Status, a.Error)
	}
	var answer struct {
		Data struct {
			Result []struct {
				Values [][2]string `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(a.Body, &answer); err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, s := range answer.Data.Result {
		for _, v := range s.Values {
			out = append(out, v[0]+" "+v[1])
		}
	}
	return out
}

// tailTemplateEntryText is an entry as a comparison reads it: time, line, stream labels and the metadata element.
// The detected_level Loki derives at ingest, which its engine oracle does not, is left out (as in
// TestTemplatePipelineMatchesLoki).
func tailTemplateEntryText(stream map[string]string, value []json.RawMessage) string {
	stream = cloneStringMap(stream)
	delete(stream, "detected_level")
	labels, _ := json.Marshal(stream) // map keys sorted
	var ts, line string
	_ = json.Unmarshal(value[0], &ts)
	_ = json.Unmarshal(value[1], &line)
	meta := ""
	if len(value) > 2 {
		var v map[string]map[string]string
		_ = json.Unmarshal(value[2], &v)
		delete(v["structuredMetadata"], "detected_level")
		for k, m := range v {
			if len(m) == 0 {
				delete(v, k)
			}
		}
		raw, _ := json.Marshal(v)
		meta = string(raw)
	}
	return ts + " " + line + " " + string(labels) + " " + meta
}

// tailTemplateLokiEntries are the entries of a recorded Loki streams answer, oldest first.
func tailTemplateLokiEntries(t *testing.T, a lokiEngineAnswer) []string {
	t.Helper()
	var answer struct {
		Data struct {
			Result []struct {
				Stream map[string]string   `json:"stream"`
				Values [][]json.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if a.Status != http.StatusOK || json.Unmarshal(a.Body, &answer) != nil {
		t.Fatalf("Loki answered %d: %s", a.Status, a.Error)
	}
	var out []string
	for _, s := range answer.Data.Result {
		for _, v := range s.Values {
			out = append(out, tailTemplateEntryText(s.Stream, v))
		}
	}
	sort.Strings(out)
	return out
}

// tailTemplateFrameEntries are the entries of tail frames, sorted (by time first).
func tailTemplateFrameEntries(t *testing.T, frames []json.RawMessage) []string {
	t.Helper()
	var out []string
	for _, msg := range frames {
		var frame struct {
			Streams []struct {
				Stream map[string]string   `json:"stream"`
				Values [][]json.RawMessage `json:"values"`
			} `json:"streams"`
		}
		if err := json.Unmarshal(msg, &frame); err != nil {
			t.Fatal(err)
		}
		for _, s := range frame.Streams {
			for _, v := range s.Values {
				out = append(out, tailTemplateEntryText(s.Stream, v))
			}
		}
	}
	sort.Strings(out)
	return out
}

// tailTemplateFrameLines are the (time, line) pairs of tail frames, in frame order.
func tailTemplateFrameLines(t *testing.T, frames []json.RawMessage) []string {
	t.Helper()
	var out []string
	for _, msg := range frames {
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
				var ts, line string
				_ = json.Unmarshal(v[0], &ts)
				_ = json.Unmarshal(v[1], &line)
				out = append(out, ts+" "+line)
			}
		}
	}
	return out
}

// A live tail with a stage after a template that calls a function sends what Loki 3.7.10's engine keeps over the
// same lines (recorded with the engine oracle): the history is Loki's backward read from start up to the limit,
// oldest first (Loki reads a tail's history through its query path), and the live entries are what Loki's pipeline
// keeps of them in time order (Loki's tailer runs the pipeline on every pushed entry).
//
// conformance: semantics/template-function-stages-the-proxy-does-not-run
func TestTailTemplatePipelineMatchesLoki(t *testing.T) {
	base := time.Unix(1767225600, 0)
	var history, live []templateBackendRow
	var entries []oraclerun.EngineEntry
	for i := 0; i < 60; i++ {
		verb := "post"
		if i%4 == 0 {
			verb = "get"
		}
		row := templateBackendRow{ns: base.Add(time.Duration(i) * time.Second).UnixNano(), msg: fmt.Sprintf("%s /item/%02d status=%d", verb, i, 200+i%3), app: "web"}
		if i < 40 {
			history = append(history, row)
		} else {
			live = append(live, row)
		}
		entries = append(entries, oraclerun.EngineEntry{TS: row.ns, Line: row.msg})
	}
	queries := []string{
		`{app="web"} | line_format "{{ __line__ | upper }}" |= "GET"`,
		`{app="web"} | label_format verb="{{ __line__ | trunc 4 | trimAll \" \" }}" | verb="get"`,
		`{app="web"} | line_format "{{ __line__ | replace \"status=\" \"code=\" }}" | logfmt | code="201"`,
	}
	start, historyEnd := base.Add(-time.Minute), base.Add(39*time.Second+time.Millisecond)
	liveStart, liveEnd := base.Add(40*time.Second), base.Add(time.Hour)
	set := oraclerun.EngineDataSet{Streams: []oraclerun.EngineStream{{Labels: map[string]string{"app": "web", "service_name": "web"}, Entries: entries}}}
	ns := func(t time.Time) string { return strconv.FormatInt(t.UnixNano(), 10) }
	for i, q := range queries {
		set.Requests = append(set.Requests,
			oraclerun.EngineRequest{ID: fmt.Sprintf("history-%d", i), Unaligned: true, Form: url.Values{"query": {q}, "start": {ns(start)},
				"end": {ns(historyEnd)}, "limit": {"4"}, "direction": {"backward"}}.Encode()},
			oraclerun.EngineRequest{ID: fmt.Sprintf("history-categorized-%d", i), Unaligned: true, EncodingFlags: "categorize-labels",
				Form: url.Values{"query": {q}, "start": {ns(start)}, "end": {ns(historyEnd)}, "limit": {"4"}, "direction": {"backward"}}.Encode()},
			oraclerun.EngineRequest{ID: fmt.Sprintf("live-%d", i), Unaligned: true, Form: url.Values{"query": {q}, "start": {ns(liveStart)},
				"end": {ns(liveEnd)}, "limit": {"1000"}, "direction": {"forward"}}.Encode()})
	}
	loki := lokiEngineAnswers(t, "tail_template_pipeline", []oraclerun.EngineDataSet{set})
	for i, q := range queries {
		t.Run(q, func(t *testing.T) {
			want := tailTemplateLokiLines(t, loki[fmt.Sprintf("history-%d", i)])
			for l, r := 0, len(want)-1; l < r; l, r = l+1, r-1 {
				want[l], want[r] = want[r], want[l] // the tail sends its history oldest first
			}
			wantLive := tailTemplateLokiLines(t, loki[fmt.Sprintf("live-%d", i)])
			if len(want) == 0 || len(wantLive) == 0 {
				t.Fatalf("Loki kept no entry: history %v live %v", want, wantLive)
			}
			backend := newTailTemplateBackend(t, history, live)
			p := templateTestProxy(t, backend.URL, func(c *Config) { c.TailMode = TailModeNative; c.EmitStructuredMetadata = true })
			params := url.Values{"query": {q}, "limit": {"4"}, "start": {ns(start)}}
			_, frames := tailTemplateLines(t, p, params, false, len(want)+len(wantLive))
			got := tailTemplateFrameLines(t, frames)
			if strings.Join(got, "\n") != strings.Join(append(want, wantLive...), "\n") {
				t.Errorf("proxy:\n%s\nLoki (history, then live):\n%s", strings.Join(got, "\n"), strings.Join(append(want, wantLive...), "\n"))
			}
			// Categorized, the history's entries carry Loki's stream labels, structured metadata and parsed labels.
			_, catFrames := tailTemplateLines(t, p, params, true, len(want))
			gotCat := tailTemplateFrameEntries(t, catFrames[:min(len(catFrames), 1)])
			wantCat := tailTemplateLokiEntries(t, loki[fmt.Sprintf("history-categorized-%d", i)])
			if strings.Join(gotCat, "\n") != strings.Join(wantCat, "\n") {
				t.Errorf("categorized history, proxy:\n%s\nLoki:\n%s", strings.Join(gotCat, "\n"), strings.Join(wantCat, "\n"))
			}
		})
	}
}
