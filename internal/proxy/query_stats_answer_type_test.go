package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// statsLayerServer serves h through the stats layer of endpoint on a real
// net/http server, so the client sees the type net/http sends (it picks one
// from the first bytes of an answer that has none).
func statsLayerServer(t testing.TB, endpoint string, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	layer := (&Proxy{}).queryStatsLayer(endpoint, h)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rt := newRequestTelemetry()
		rt.start = time.Now()
		layer(w, r.WithContext(context.WithValue(r.Context(), requestTelemetryKey, rt)))
	}))
	t.Cleanup(srv.Close)
	return srv
}

// statsLayerGet asks srv once, with no transparent decompression, and returns
// the status, the header and the body as sent.
func statsLayerGet(t testing.TB, srv *httptest.Server) (int, http.Header, []byte) {
	t.Helper()
	client := &http.Client{Transport: &http.Transport{DisableCompression: true}}
	resp, err := client.Get(srv.URL + "/")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, resp.Header, body
}

// TestQueryStatsLayer_UntypedBodyIsNotSniffedAsHTML: a body a handler sends
// through the stats layer with no Content-Type is sent as text, never with the
// type net/http would sniff from bytes that look like a page. Without the
// layer's type, the client gets text/html for this body.
// conformance: query-stats-envelope
func TestQueryStatsLayer_UntypedBodyIsNotSniffedAsHTML(t *testing.T) {
	for _, endpoint := range []string{"query", "query_range", "volume", "volume_range"} {
		for _, body := range []string{"<script>alert(1)</script>", "  <html><body>x</body></html>", "<!DOCTYPE html><p>x"} {
			srv := statsLayerServer(t, endpoint, func(w http.ResponseWriter, _ *http.Request) {
				_, _ = io.WriteString(w, body)
			})
			code, h, got := statsLayerGet(t, srv)
			if ct := h.Get("Content-Type"); code != http.StatusOK || ct != "text/plain; charset=utf-8" || string(got) != body {
				t.Errorf("%s %q: HTTP %d %q %q, want 200 text/plain; charset=utf-8 and the body unchanged", endpoint, body, code, ct, got)
			}
		}
	}
}

// TestQueryStatsLayer_StatsAnswerIsJSON: an answer the layer fills is sent as
// Loki's JSON with nosniff, whether the handler starts it with a write or
// with its status.
// conformance: query-stats-envelope
func TestQueryStatsLayer_StatsAnswerIsJSON(t *testing.T) {
	answer := `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"x":"<script>"},"values":[[1,"2"]]}]}}`
	for _, explicit := range []bool{false, true} {
		srv := statsLayerServer(t, "query_range", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			if explicit {
				w.WriteHeader(http.StatusOK)
			}
			_, _ = io.WriteString(w, answer)
		})
		code, h, got := statsLayerGet(t, srv)
		if code != http.StatusOK || h.Get("Content-Type") != lokiJSONUTF8 || h.Get("X-Content-Type-Options") != "nosniff" {
			t.Errorf("explicit=%v: HTTP %d %q nosniff=%q", explicit, code, h.Get("Content-Type"), h.Get("X-Content-Type-Options"))
		}
		if !bytes.Contains(got, []byte(`"stats":{`)) {
			t.Errorf("explicit=%v: no stats in %q", explicit, got)
		}
	}
}

// statsAnswerCase is one way a handler answers through the stats layer.
type statsAnswerCase struct {
	name string
	h    http.HandlerFunc
}

func statsAnswerCases() []statsAnswerCase {
	streams := `{"status":"success","data":{"resultType":"streams","result":[{"stream":{"app":"api"},"values":[["1794232419000000000","GET /a <b> 200"],["1794232419000000001","x"]]}],"stats":{}}}`
	matrix := `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"api"},"values":[[1794232419,"7"],[1794232479,"8"]]}]}}`
	vector := `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"app":"api"},"value":[1794232419,"7"]}]}}`
	sorted := `{"data":{"result":[{"metric":{},"value":[1794232419,"1"]}],"resultType":"vector","stats":{}},"status":"success"}`
	// An encoded answer the layer passes through: fixed bytes under a gzip
	// header, nothing decodes them.
	gzipped := []byte("\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\xff<html>\x00\x01\x02")
	write := func(ct, body string, chunk int) http.HandlerFunc {
		return func(w http.ResponseWriter, _ *http.Request) {
			if ct != "" {
				w.Header().Set("Content-Type", ct)
			}
			for i := 0; i < len(body); i += chunk {
				_, _ = io.WriteString(w, body[i:min(i+chunk, len(body))])
			}
		}
	}
	return []statsAnswerCase{
		{"streams one write", write("application/json", streams, len(streams))},
		{"streams split writes", write("application/json", streams, 7)},
		{"matrix loki type", write(lokiJSONUTF8, matrix, 64)},
		{"vector one-byte writes", write("application/json", vector, 1)},
		{"sorted envelope", write("application/json", sorted, 5)},
		{"status first", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = io.WriteString(w, matrix)
		}},
		{"flushed mid answer", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = io.WriteString(w, streams[:40])
			w.(http.Flusher).Flush()
			_, _ = io.WriteString(w, streams[40:])
		}},
		{"error text", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, "parse error at line 1, col 1: syntax error: unexpected <script>\n")
		}},
		{"error json", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, `{"status":"error","errorType":"internal","error":"<b>"}`)
		}},
		{"pre-encoded gzip", func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", lokiJSONUTF8)
			w.Header().Set("Content-Encoding", "gzip")
			_, _ = w.Write(gzipped)
		}},
		{"untyped text", write("", matrix, 9)},
		{"untyped after status", func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, "too many outstanding requests\n")
		}},
		{"untyped empty first write", func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write(nil)
			_, _ = io.WriteString(w, "x")
		}},
		{"other type", write("application/x-protobuf", "\x00\x01<p>", 3)},
		{"bodyless", func(w http.ResponseWriter, _ *http.Request) { writeBodylessError(w, http.StatusMethodNotAllowed) }},
		{"no answer", func(http.ResponseWriter, *http.Request) {}},
	}
}

// statsAnswerRecord is a recorded answer: the status, every header but Date,
// and the body with the stats object's value cut out (it holds timings),
// as base64 so a compressed body is kept byte for byte.
type statsAnswerRecord struct {
	Name   string              `json:"name"`
	Status int                 `json:"status"`
	Header map[string][]string `json:"header"`
	Body   []byte              `json:"body"`
}

// maskStats replaces the value of the last "stats" object of body with {...}.
func maskStats(body []byte) []byte {
	i := bytes.LastIndex(body, []byte(`"stats":{`))
	if i < 0 {
		return body
	}
	start := i + len(`"stats":`)
	depth, inString, escaped := 0, false, false
	for j := start; j < len(body); j++ {
		c := body[j]
		switch {
		case escaped:
			escaped = false
		case inString && c == '\\':
			escaped = true
		case c == '"':
			inString = !inString
		case inString:
		case c == '{':
			depth++
		case c == '}':
			depth--
			if depth == 0 {
				return slices.Concat(body[:start], []byte("{...}"), body[j+1:])
			}
		}
	}
	return body
}

// TestQueryStatsLayer_AnswerBytesUnchanged holds the status, headers and body
// of every way a handler answers through the stats layer, on every route of
// the layer, to the answers recorded before the layer set the answer's type
// where it writes the body (testdata/query_stats_answer_bytes.json;
// LVP_QUERY_STATS_BYTES_UPDATE=1 records them).
// conformance: query-stats-envelope
func TestQueryStatsLayer_AnswerBytesUnchanged(t *testing.T) {
	var got []statsAnswerRecord
	for _, endpoint := range []string{"query", "query_range", "volume"} {
		for _, tc := range statsAnswerCases() {
			srv := statsLayerServer(t, endpoint, tc.h)
			code, h, body := statsLayerGet(t, srv)
			h.Del("Date")
			got = append(got, statsAnswerRecord{Name: endpoint + "/" + tc.name, Status: code, Header: h, Body: maskStats(body)})
		}
	}
	path := filepath.Join("testdata", "query_stats_answer_bytes.json")
	if os.Getenv("LVP_QUERY_STATS_BYTES_UPDATE") == "1" {
		out, err := json.MarshalIndent(got, "", "  ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, append(out, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var want []statsAnswerRecord
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if len(got) != len(want) {
		t.Fatalf("%d answers, recorded %d", len(got), len(want))
	}
	for i := range want {
		g, _ := json.Marshal(got[i])
		w, _ := json.Marshal(want[i])
		if !bytes.Equal(g, w) {
			t.Errorf("answer changed:\n got  %s\n want %s", g, w)
		}
	}
}

// TestQueryRoutes_EveryAnswerIsTyped drives query, query_range, volume and
// volume_range through the registered route chain with page-like text in
// every parameter and a VictoriaLogs that fails with a page: every answer
// names a JSON or text type itself (an explicit status is sent with the
// handler's headers, so the type must be set before it), never HTML, with
// nosniff.
// conformance: query-stats-envelope
func TestQueryRoutes_EveryAnswerIsTyped(t *testing.T) {
	const page = `<script>alert(1)</script>`
	for _, vlFails := range []bool{false, true} {
		vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if vlFails {
				w.Header().Set("Content-Type", "text/html")
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = io.WriteString(w, "<html>"+page+"</html>")
				return
			}
			w.Header().Set("Content-Type", "application/json")
			switch r.URL.Path {
			case "/select/logsql/query":
				_, _ = fmt.Fprintf(w, `{"_time":"2026-12-01T00:00:00Z","_stream":"{app=\"api\"}","_msg":%q,"app":"api"}`+"\n", page)
			case "/select/logsql/stats_query_range":
				_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"`+page+`"},"values":[[1795996800,"7"]]}]}}`)
			case "/select/logsql/stats_query":
				_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"app":"`+page+`"},"value":[1795996800,"7"]}]}}`)
			case "/select/logsql/hits":
				_, _ = io.WriteString(w, `{"hits":[]}`)
			default:
				_, _ = io.WriteString(w, `{"values":[]}`)
			}
		}))
		t.Cleanup(vl.Close)
		p := newTestProxy(t, vl.URL)
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		base := url.Values{"start": {"1795996000"}, "end": {"1795997000"}, "step": {"60"}, "time": {"1795997000"}}
		queries := []string{`{app="api"}`, `sum by (app) (count_over_time({app="api"}[1m]))`, page, `{app="` + page + `"}`, `{app="api"} |= "` + page + `"`}
		var params []url.Values
		for _, q := range queries {
			v := url.Values{"query": {q}}
			for k, vals := range base {
				v[k] = vals
			}
			params = append(params, v)
		}
		for _, k := range []string{"start", "end", "step", "time", "limit", "direction", "targetLabels", "aggregateBy"} {
			v := url.Values{"query": {`{app="api"}`}}
			for bk, vals := range base {
				v[bk] = vals
			}
			v.Set(k, page)
			params = append(params, v)
		}
		checked, empty := 0, 0
		for _, endpoint := range []string{"query", "query_range", "index/volume", "index/volume_range"} {
			for _, v := range params {
				for _, method := range []string{http.MethodGet, http.MethodPost} {
					var req *http.Request
					if method == http.MethodGet {
						req = httptest.NewRequest(method, "/loki/api/v1/"+endpoint+"?"+v.Encode(), nil)
					} else {
						req = httptest.NewRequest(method, "/loki/api/v1/"+endpoint, strings.NewReader(v.Encode()))
						req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
					}
					req.Header.Set("X-Scope-OrgID", "0")
					rec := httptest.NewRecorder()
					mux.ServeHTTP(rec, req)
					resp := rec.Result()
					body, _ := io.ReadAll(resp.Body)
					_ = resp.Body.Close()
					ct := resp.Header.Get("Content-Type")
					typed := ct == lokiJSONUTF8 || ct == "application/json" || ct == "text/plain; charset=utf-8"
					if len(body) == 0 {
						empty++
						continue
					}
					checked++
					if !typed || strings.Contains(strings.ToLower(ct), "html") || resp.Header.Get("X-Content-Type-Options") != "nosniff" {
						t.Errorf("vlFails=%v %s %s %s: HTTP %d type %q nosniff %q body %.120q", vlFails, method, endpoint, v.Encode(), resp.StatusCode, ct, resp.Header.Get("X-Content-Type-Options"), body)
					}
				}
			}
		}
		if empty != 0 || checked != 4*len(params)*2 {
			t.Errorf("vlFails=%v: %d answers checked, %d without a body", vlFails, checked, empty)
		}
	}
}

// BenchmarkQueryStatsWriterLarge is a log answer of 50000 entries (about
// 4 MiB) written in 32 KiB writes.
func BenchmarkQueryStatsWriterLarge(b *testing.B) { benchmarkStatsWriterSized(b, 50000, 32<<10, true) }

// BenchmarkQueryStatsWriterSmallWrites is BenchmarkQueryStatsWriter's log
// answer written in 256-byte writes.
func BenchmarkQueryStatsWriterSmallWrites(b *testing.B) {
	benchmarkStatsWriterSized(b, 1000, 256, true)
}

// BenchmarkQueryStatsWriterPassthrough is the same answer under a type the
// layer does not fill, so every write passes through.
func BenchmarkQueryStatsWriterPassthrough(b *testing.B) {
	benchmarkStatsWriterSized(b, 1000, 32<<10, false)
}

func benchmarkStatsWriterSized(b *testing.B, entries, chunk int, fill bool) {
	var body bytes.Buffer
	body.WriteString(`{"status":"success","data":{"resultType":"streams","result":[{"stream":{"app":"api"},"values":[`)
	for i := 0; i < entries; i++ {
		if i > 0 {
			body.WriteByte(',')
		}
		fmt.Fprintf(&body, `["%d","GET /api/v1/items/%d 200 12ms user=alice region=us-east-1"]`, 1794232419000000000+i, i)
	}
	body.WriteString(`]}],"stats":{}}}`)
	raw := body.Bytes()
	ct := "application/json"
	if !fill {
		ct = "text/plain; charset=utf-8"
	}
	rt := newRequestTelemetry()
	rt.start = time.Now()
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec := discardResponseWriter{h: http.Header{"Content-Type": {ct}}}
		w := queryStatsWriterPool.Get().(*queryStatsWriter)
		w.reset(&rec, rt)
		for off := 0; off < len(raw); off += chunk {
			_, _ = w.Write(raw[off:min(off+chunk, len(raw))])
		}
		w.finish()
		queryStatsWriterPool.Put(w)
	}
}

// FuzzQueryStatsWriterAnswerType: whatever bytes a handler writes, cut into
// any writes, under any type it sets (none included) and either start, the
// stats layer never sends the answer as HTML, and changes no byte of an
// answer it does not fill.
// conformance: query-stats-envelope
func FuzzQueryStatsWriterAnswerType(f *testing.F) {
	f.Add([]byte(`<script>alert(1)</script>`), uint8(0), uint8(96), false)
	f.Add([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`), uint8(1), uint8(7), false)
	f.Add([]byte(`parse error <b>`), uint8(3), uint8(64), true)
	f.Add([]byte(" \t<html>"), uint8(0), uint8(1), true)
	types := []string{"", "application/json", lokiJSONUTF8, "text/plain; charset=utf-8", "application/x-protobuf"}
	f.Fuzz(func(t *testing.T, body []byte, typ, chunk uint8, explicit bool) {
		ct := types[int(typ)%len(types)]
		size := int(chunk)%97 + 1
		rec := httptest.NewRecorder()
		if ct != "" {
			rec.Header().Set("Content-Type", ct)
		}
		w := new(queryStatsWriter)
		w.reset(rec, newRequestTelemetry())
		if explicit {
			w.WriteHeader(http.StatusOK)
		}
		for i := 0; i < len(body); i += size {
			if _, err := w.Write(body[i:min(i+size, len(body))]); err != nil {
				t.Fatal(err)
			}
		}
		w.finish()
		got := rec.Result().Header.Get("Content-Type")
		if strings.Contains(strings.ToLower(got), "html") && (!explicit || ct != "") {
			t.Fatalf("type %q explicit=%v body %q sent as %q", ct, explicit, body, got)
		}
		if !w.patch && !bytes.Equal(rec.Body.Bytes(), body) {
			t.Fatalf("unfilled answer changed: %q -> %q", body, rec.Body.Bytes())
		}
	})
}
