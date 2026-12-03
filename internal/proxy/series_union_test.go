package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"unicode/utf8"
)

// seriesStreamsBody renders the VictoriaLogs JSON-lines body of the listing (`| uniq by (_stream)`) for streams.
func seriesStreamsBody(streams ...string) string {
	var sb strings.Builder
	for _, s := range streams {
		v, _ := json.Marshal(s)
		fmt.Fprintf(&sb, "{\"_stream\":%s}\n", v)
	}
	return sb.String()
}

func newSeriesCapProxy(t *testing.T, backend string, limit int) *Proxy {
	t.Helper()
	return newTestProxyWithOptions(t, withBackendURL(backend), func(cfg *Config) {
		cfg.ExecutionLimits.SeriesMaxResponseBytes = limit
	})
}

type seriesStreamsCall struct {
	query, start, end, extra string
}

// seriesStreamsBackend answers the listing call (/select/logsql/query) with body and records the calls.
func seriesStreamsBackend(t *testing.T, body string, calls *[]seriesStreamsCall, mu *sync.Mutex) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/query" {
			http.NotFound(w, r)
			return
		}
		_ = r.ParseForm()
		mu.Lock()
		*calls = append(*calls, seriesStreamsCall{strings.TrimSuffix(r.Form.Get("query"), " | uniq by (_stream)"), r.Form.Get("start"), r.Form.Get("end"), r.Form.Get("extra_stream_filters")})
		mu.Unlock()
		_, _ = io.WriteString(w, body)
	}))
}

// conformance: loki_api_v1_series
func TestSeriesUnion_OneStreamsCallForEveryMatch(t *testing.T) {
	var (
		calls []seriesStreamsCall
		mu    sync.Mutex
	)
	vl := seriesStreamsBackend(t, seriesStreamsBody(`{app="a",pod="p1"}`, `{app="b",pod="p2"}`), &calls, &mu)
	defer vl.Close()
	p := newTestProxy(t, vl.URL)

	q := url.Values{"start": {"1700000000"}, "end": {"1700003600"}}
	q["match[]"] = []string{`{app="a"}`, `{app="b"}`, `{app="a"}`}
	q["match"] = []string{`{pod="p3"}`}
	w := doCompatProxyRequest(p, "/loki/api/v1/series?"+q.Encode(), map[string]string{"X-Scope-OrgID": "0"})
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	if len(calls) != 1 {
		t.Fatalf("%d streams calls, want one for the union of the selectors: %+v", len(calls), calls)
	}
	// Each selector once, in parentheses, joined with or: the union VictoriaLogs finds each stream for once.
	if got := calls[0].query; strings.Count(got, " or ") != 2 || strings.Count(got, "(") < 3 {
		t.Fatalf("union query %q", got)
	}
	// Every selector is in the query, translated as a log query's selector is.
	for _, want := range []string{`(app:="a")`, `(app:="b")`, `(pod:="p3")`} {
		if !strings.Contains(calls[0].query, want) {
			t.Fatalf("selector %s is not in the union query %q", want, calls[0].query)
		}
	}
	// The repeated selector is read once.
	if strings.Count(calls[0].query, `app:="a"`) != 1 {
		t.Fatalf("a selector given twice is in the query twice: %q", calls[0].query)
	}
	var got struct {
		Status string              `json:"status"`
		Data   []map[string]string `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
		t.Fatalf("answer %s: %v", w.Body, err)
	}
	if got.Status != "success" || len(got.Data) != 2 || got.Data[0]["app"] != "a" || got.Data[1]["pod"] != "p2" {
		t.Fatalf("answer %s", w.Body)
	}
}

// conformance: loki_api_v1_series
func TestSeriesUnion_SingleAndAllSelectors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		params url.Values
		want   string // "" = any text that is not "*"; "*" exact
	}{
		{"no match", url.Values{}, "*"},
		{"empty braces", url.Values{"match[]": {`{}`}}, "*"},
		{"empty braces twice", url.Values{"match[]": {`{}`, `{}`}}, "*"},
		{"one selector", url.Values{"match[]": {`{app="a"}`}}, ""},
		{"same selector as match and match[]", url.Values{"match[]": {`{app="a"}`}, "match": {`{app="a"}`}}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var (
				calls []seriesStreamsCall
				mu    sync.Mutex
			)
			vl := seriesStreamsBackend(t, seriesStreamsBody(), &calls, &mu)
			defer vl.Close()
			p := newTestProxy(t, vl.URL)
			tc.params.Set("start", "1700000000")
			tc.params.Set("end", "1700003600")
			w := doCompatProxyRequest(p, "/loki/api/v1/series?"+tc.params.Encode(), map[string]string{"X-Scope-OrgID": "0"})
			if w.Code != http.StatusOK || w.Body.String() != `{"status":"success","data":[]}` {
				t.Fatalf("status %d: %s", w.Code, w.Body)
			}
			if len(calls) != 1 {
				t.Fatalf("%d streams calls", len(calls))
			}
			q := calls[0].query
			switch {
			case tc.want == "*" && q != "*":
				t.Fatalf("query %q, want *", q)
			case tc.want == "" && (q == "*" || strings.Contains(q, " or ")):
				t.Fatalf("query %q, want one selector", q)
			}
		})
	}
}

// conformance: loki_api_v1_series
func TestSeriesUnion_TenantFilterCoversEverySelector(t *testing.T) {
	var (
		calls []seriesStreamsCall
		mu    sync.Mutex
	)
	vl := seriesStreamsBackend(t, seriesStreamsBody(`{app="a"}`), &calls, &mu)
	defer vl.Close()
	p := newTestProxyWithOptions(t, withBackendURL(vl.URL), withTenantLabel("org"))
	q := url.Values{"start": {"1700000000"}, "end": {"1700003600"}, "match[]": {`{app="a"}`, `{org="other"}`}}
	w := doCompatProxyRequest(p, "/loki/api/v1/series?"+q.Encode(), map[string]string{"X-Scope-OrgID": "tenant-a"})
	if w.Code != http.StatusOK {
		t.Fatalf("status %d: %s", w.Code, w.Body)
	}
	if len(calls) != 1 || !strings.Contains(calls[0].extra, `"org":"tenant-a"`) {
		t.Fatalf("the union read carries no tenant constraint: %+v", calls)
	}
	// The constraint is its own parameter: no selector, in any spelling, can reach past it.
	if strings.Contains(calls[0].query, "tenant-a") {
		t.Fatalf("tenant spelled inside the selector query: %q", calls[0].query)
	}
}

// conformance: loki_api_v1_series
func TestSeriesUnion_AnswerBoundIsLokisMessageSizeError(t *testing.T) {
	streams := make([]string, 0, 200)
	for i := 0; i < 200; i++ {
		streams = append(streams, fmt.Sprintf(`{app="app-%03d",pod="pod-%03d"}`, i, i))
	}
	var (
		calls []seriesStreamsCall
		mu    sync.Mutex
	)
	vl := seriesStreamsBackend(t, seriesStreamsBody(streams...), &calls, &mu)
	defer vl.Close()

	full := func(limit int) *httptest.ResponseRecorder {
		p := newSeriesCapProxy(t, vl.URL, limit)
		q := url.Values{"start": {"1700000000"}, "end": {"1700003600"}, "match[]": {`{app=~"app-.+"}`}}
		return doCompatProxyRequest(p, "/loki/api/v1/series?"+q.Encode(), map[string]string{"X-Scope-OrgID": "0"})
	}
	ok := full(0)
	if ok.Code != http.StatusOK {
		t.Fatalf("unbounded: %d %s", ok.Code, ok.Body)
	}
	size := ok.Body.Len()

	if w := full(size); w.Code != http.StatusOK || w.Body.Len() != size {
		t.Fatalf("answer exactly at the bound: %d %d bytes", w.Code, w.Body.Len())
	}
	w := full(size - 1)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("one byte over the bound: status %d, want 500: %s", w.Code, w.Body)
	}
	want := fmt.Sprintf("rpc error: code = ResourceExhausted desc = trying to send message larger than max (%d vs. %d)", size, size-1)
	if e := readErrorRec(t, w); e.Error != want {
		t.Fatalf("error text %q, want %q", e.Error, want)
	}
	if strings.Contains(w.Body.String(), "series-max-response-bytes") {
		t.Fatalf("the flag is for the log line only: %s", w.Body)
	}
}

// A body far past the bound is not read to its end: the build stops at the
// bound, so the proxy holds at most the bound and one read chunk of it.
// conformance: loki_api_v1_series
func TestSeriesUnion_StopsReadingPastTheBound(t *testing.T) {
	var sent atomic.Int64
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < 2_000_000; i++ { // about 150 MB
			n, err := fmt.Fprintf(w, "{\"_stream\":\"{app=\\\"app-xxxxxxxxxxxxxxxxxxxx\\\",pod=\\\"pod-%09d-yyyyyyyy\\\"}\"}\n", i)
			sent.Add(int64(n))
			if err != nil {
				return
			}
		}
	}))
	defer vl.Close()
	p := newSeriesCapProxy(t, vl.URL, 1<<20)
	q := url.Values{"start": {"1700000000"}, "end": {"1700003600"}, "match[]": {`{app=~".+"}`}}
	w := doCompatProxyRequest(p, "/loki/api/v1/series?"+q.Encode(), map[string]string{"X-Scope-OrgID": "0"})
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("status %d: %.200s", w.Code, w.Body)
	}
	if e := readErrorRec(t, w); !strings.HasPrefix(e.Error, "rpc error: code = ResourceExhausted desc = trying to send message larger than max (") || !strings.HasSuffix(e.Error, " vs. 1048576)") {
		t.Fatalf("error text %q", e.Error)
	}
	// 150 MB are on offer; the read stops near the bound (socket buffers hold the rest).
	if got := sent.Load(); got > 32<<20 {
		t.Fatalf("the backend wrote %d bytes before the read stopped", got)
	}
}

// conformance: loki_api_v1_series
func TestSeriesUnion_BackendErrorKeepsItsStatus(t *testing.T) {
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "boom", http.StatusBadRequest)
	}))
	defer vl.Close()
	p := newTestProxy(t, vl.URL)
	q := url.Values{"start": {"1700000000"}, "end": {"1700003600"}, "match[]": {`{app="a"}`}}
	w := doCompatProxyRequest(p, "/loki/api/v1/series?"+q.Encode(), map[string]string{"X-Scope-OrgID": "0"})
	if w.Code < 400 {
		t.Fatalf("a failed streams call answered %d: %s", w.Code, w.Body)
	}
}

// conformance: loki_api_v1_series
func TestSeriesUnion_NotJSONBodyIsAFailedCall(t *testing.T) {
	for _, body := range []string{"<html>nope</html>", "{\"_stream\":\"{app=\\\"a\\\"}\"}\n{\"_stream\":", "{\"_stream\":\"{app=\\\"a\\\"}\"}\nsentinel", "[1,2]"} {
		vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = io.WriteString(w, body) }))
		p := newTestProxy(t, vl.URL)
		q := url.Values{"start": {"1700000000"}, "end": {"1700003600"}, "match[]": {`{app="a"}`}}
		w := doCompatProxyRequest(p, "/loki/api/v1/series?"+q.Encode(), map[string]string{"X-Scope-OrgID": "0"})
		vl.Close()
		if w.Code < 500 {
			t.Fatalf("body %q answered %d: %s", body, w.Code, w.Body)
		}
	}
	// An empty body is no streams.
	vl := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	defer vl.Close()
	p := newTestProxy(t, vl.URL)
	q := url.Values{"start": {"1700000000"}, "end": {"1700003600"}, "match[]": {`{app="a"}`}}
	w := doCompatProxyRequest(p, "/loki/api/v1/series?"+q.Encode(), map[string]string{"X-Scope-OrgID": "0"})
	if w.Code != http.StatusOK || w.Body.String() != `{"status":"success","data":[]}` {
		t.Fatalf("empty body: %d %s", w.Code, w.Body)
	}
}

// The line reader yields the `_stream` text encoding/json yields for every line, however the body is cut into reads
// and however long a line is.
// conformance: loki_api_v1_series
func TestEachVLStreamLine_MatchesEncodingJSON(t *testing.T) {
	long := strings.Repeat(`{a=\"`+strings.Repeat("x", 100)+`\"},`, 2000) // a line longer than the read buffer
	bodies := []string{
		"",
		"\n\n",
		`{"_stream":"{a=\"1\"}"}` + "\n",
		`{"_stream":"{a=\"1\"}"}`, // no final newline
		`{"_stream":"{a=\"x}\\\"]{\"}"}` + "\n" + `{"_stream":"{b=\"[\"}"}` + "\n",
		"{\"_stream\" : \"{a=\\\"é世\\\"}\" }\r\n{\"_stream\":\"{}\"}\n",
		`{"_stream":"` + long + `"}` + "\n" + `{"_stream":"{c=\"d\"}"}` + "\n",
	}
	for _, body := range bodies {
		var want []string
		for _, line := range strings.Split(body, "\n") {
			if strings.TrimSpace(line) == "" {
				continue
			}
			var l struct {
				Stream string `json:"_stream"`
			}
			if err := json.Unmarshal([]byte(line), &l); err != nil {
				t.Fatalf("reference %q: %v", line, err)
			}
			want = append(want, l.Stream)
		}
		for _, mk := range []func(string) io.Reader{
			func(s string) io.Reader { return strings.NewReader(s) },
			func(s string) io.Reader { return iotest.OneByteReader(strings.NewReader(s)) },
			func(s string) io.Reader { return iotest.DataErrReader(strings.NewReader(s)) },
			func(s string) io.Reader { return iotest.HalfReader(strings.NewReader(s)) },
		} {
			var got []string
			if err := eachVLStreamLine(mk(body), func(e []byte) error { got = append(got, string(e)); return nil }); err != nil {
				t.Fatalf("%.80q: %v", body, err)
			}
			if fmt.Sprint(got) != fmt.Sprint(want) {
				t.Fatalf("%.80q: got %d lines %.100v, want %d", body, len(got), got, len(want))
			}
		}
	}
}

func FuzzEachVLStreamLine(f *testing.F) {
	f.Add("{\"_stream\":\"{a=\\\"1\\\"}\"}\n")
	f.Add("{\"_stream\":")
	f.Add("x\n")
	f.Fuzz(func(t *testing.T, body string) {
		var want []string
		// VictoriaLogs writes valid UTF-8; encoding/json would rewrite a bad byte to U+FFFD, the reader keeps it.
		valid := utf8.ValidString(body)
		for _, line := range strings.Split(body, "\n") {
			if !valid {
				break
			}
			if strings.TrimSpace(line) == "" {
				continue
			}
			// The key is matched exactly: encoding/json's struct decoding also matches "_streAm".
			var l map[string]json.RawMessage
			if json.Unmarshal([]byte(strings.TrimSpace(line)), &l) != nil {
				valid = false
				break
			}
			var stream string
			if raw, ok := l["_stream"]; ok && json.Unmarshal(raw, &stream) != nil {
				valid = false
				break
			}
			want = append(want, stream)
		}
		var got []string
		err := eachVLStreamLine(iotest.OneByteReader(strings.NewReader(body)), func(e []byte) error { got = append(got, string(e)); return nil })
		if !valid {
			return // not JSON lines: any outcome is allowed, the reader must not panic
		}
		if err != nil {
			t.Fatalf("valid body %q: %v", body, err)
		}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%q: got %q, want %q", body, got, want)
		}
	})
}

// The answer of the streaming builder is the answer of decoding the whole
// body with encoding/json and writing every stream's labels, for random
// streams (escapes, unicode, empty sets) read in any chunking.
// conformance: loki_api_v1_series
func TestSeriesUnion_StreamingBuilderMatchesWholeBodyReference(t *testing.T) {
	p := newTestProxy(t, "http://unused")
	rng := rand.New(rand.NewSource(7))
	alphabet := []string{"a", "b-c", "x.y", `q"uote`, `back\slash`, "é世", "{brace}", "]]", ","}
	for round := 0; round < 200; round++ {
		n := rng.Intn(40)
		streams := make([]string, 0, n)
		for i := 0; i < n; i++ {
			var sb strings.Builder
			sb.WriteByte('{')
			for k := 0; k <= rng.Intn(4); k++ {
				if k > 0 {
					sb.WriteByte(',')
				}
				v := alphabet[rng.Intn(len(alphabet))] + alphabet[rng.Intn(len(alphabet))]
				fmt.Fprintf(&sb, `l%d=%s`, k, strconv.Quote(v))
			}
			sb.WriteByte('}')
			streams = append(streams, sb.String())
		}
		body := seriesStreamsBody(streams...)

		var refStreams []string
		refStreams = append(refStreams, streams...)
		lt := p.labelsFor(context.Background())
		var want []map[string]string
		wantSeen := map[string]bool{}
		for _, v := range refStreams {
			labels := lt.TranslateLabelsMap(parseStreamLabelsUncached(v))
			if len(labels) == 0 {
				continue
			}
			ensureSyntheticServiceName(labels)
			if k := fmt.Sprint(labels); !wantSeen[k] { // Loki lists a label set once
				wantSeen[k] = true
				want = append(want, labels)
			}
		}

		for _, rd := range []io.Reader{strings.NewReader(body), iotest.OneByteReader(strings.NewReader(body)), iotest.HalfReader(strings.NewReader(body))} {
			out, err := p.buildSeriesAnswer(context.Background(), rd, 0)
			if err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
			var got struct {
				Status string              `json:"status"`
				Data   []map[string]string `json:"data"`
			}
			if err := json.Unmarshal(out, &got); err != nil {
				t.Fatalf("round %d: %s: %v", round, out, err)
			}
			if got.Status != "success" || len(got.Data) != len(want) {
				t.Fatalf("round %d: %d series, want %d: %s", round, len(got.Data), len(want), out)
			}
			for i := range want {
				if fmt.Sprint(got.Data[i]) != fmt.Sprint(want[i]) {
					t.Fatalf("round %d series %d: %v, want %v", round, i, got.Data[i], want[i])
				}
			}
		}
	}
}

// The union joins each translated selector with `or`: a selector that
// translated to a pipe would break the query, so every shape a selector can
// take translates to a filter with no pipe outside a quoted string.
// conformance: loki_api_v1_series
func TestSeriesUnion_TranslatedSelectorsHaveNoPipe(t *testing.T) {
	p := newTestProxy(t, "http://unused")
	selectors := []string{
		`{app="a"}`, `{app=~"a|b"}`, `{app!="a", pod=~".+"}`, `{app!~"a|b",pod="x"}`, `{app=~"a.*|b"}`, `{app=~"(?i)a"}`,
		`{service_name="x"}`, `{service_name=~"x|y"}`, `{service_name!="x"}`, `{service.name="x"}`, `{k8s.pod.name="p"}`,
		`{app="", pod="p"}`, `{app=~".+"}`, `{detected_level="error"}`, `{app="a|b"}`, `{app=~"a\\|b"}`,
	}
	for _, sel := range selectors {
		q, err := p.translateQueryWithContext(context.Background(), sel)
		if err != nil {
			t.Fatalf("%s: %v", sel, err)
		}
		if unquotedPipe(q) {
			t.Fatalf("%s translated to %q, which has a pipe", sel, q)
		}
		both, err := p.seriesUnionQuery(context.Background(), []string{sel, `{pod="z"}`})
		if err != nil || !strings.Contains(both, "("+q+")") || unquotedPipe(both) {
			t.Fatalf("%s: union %q, err %v", sel, both, err)
		}
	}
}

// unquotedPipe reports a `|` outside a double-quoted string of a LogsQL text.
func unquotedPipe(q string) bool {
	inString := false
	for i := 0; i < len(q); i++ {
		switch c := q[i]; {
		case inString && c == '\\':
			i++
		case c == '"':
			inString = !inString
		case c == '|' && !inString:
			return true
		}
	}
	return false
}

// series_max_response_bytes in -tenant-limits overrides the flag for that
// tenant only; a multi-tenant request is held to the smallest value, and the
// key is enforced but not published (Loki has no such tenant limit).
// conformance: loki_api_v1_series, operator-configurable-limits
func TestSeriesUnion_PerTenantBound(t *testing.T) {
	streams := make([]string, 0, 100)
	for i := 0; i < 100; i++ {
		streams = append(streams, fmt.Sprintf(`{app="app-%03d"}`, i))
	}
	var (
		calls []seriesStreamsCall
		mu    sync.Mutex
	)
	vl := seriesStreamsBackend(t, seriesStreamsBody(streams...), &calls, &mu)
	defer vl.Close()
	p := newGuardTestProxy(t, Config{
		BackendURL:   vl.URL,
		TenantLimits: map[string]map[string]any{"5": {limitSeriesMaxResponseBytes: 512}},
	})
	get := func(org string) *httptest.ResponseRecorder {
		q := url.Values{"start": {"1700000000"}, "end": {"1700003600"}, "match[]": {`{app=~".+"}`}}
		return doCompatProxyRequest(p, "/loki/api/v1/series?"+q.Encode(), map[string]string{"X-Scope-OrgID": org})
	}
	if w := get("5"); w.Code != http.StatusInternalServerError || !strings.HasSuffix(readErrorRec(t, w).Error, " vs. 512)") {
		t.Fatalf("tenant 5: %d %.200s", w.Code, w.Body)
	}
	if w := get("6"); w.Code != http.StatusOK {
		t.Fatalf("tenant 6: %d %.200s", w.Code, w.Body)
	}
	// A multi-tenant request reads each tenant under its own bound; a tenant over it fails the request with Loki's text.
	if w := get("5|6"); w.Code != http.StatusInternalServerError || !strings.Contains(readErrorRec(t, w).Error, "trying to send message larger than max (") {
		t.Fatalf("multi-tenant 5|6: %d %.200s", w.Code, w.Body)
	}
	if got := p.seriesMaxResponseBytes("6|5"); got != 512 {
		t.Fatalf("multi-tenant bound %d, want the smallest (512)", got)
	}
	if got := p.seriesMaxResponseBytes("6"); got != DefaultSeriesMaxResponseBytes {
		t.Fatalf("default bound %d, want %d", got, DefaultSeriesMaxResponseBytes)
	}
	if published := p.publishedTenantLimitsForOrgID("5"); published[limitSeriesMaxResponseBytes] != nil {
		t.Fatalf("published limits carry %s; it is not a Loki limit", limitSeriesMaxResponseBytes)
	}
	for _, bad := range []any{0, -1, "lots"} {
		err := validateTenantLimitOverrides(nil, map[string]map[string]any{"t": {limitSeriesMaxResponseBytes: bad}}, 0)
		if err == nil || !strings.Contains(err.Error(), limitSeriesMaxResponseBytes) {
			t.Fatalf("override %v: err = %v, want a startup error naming the key", bad, err)
		}
	}
}

// Streams that read as one label set (a stream that already holds the service_name the proxy derives for the
// other) are one series, as in Loki, wherever they sit in the listing.
// conformance: loki_api_v1_series
func TestSeriesUnion_StreamsWithOneLabelSetAreOneSeries(t *testing.T) {
	var (
		calls []seriesStreamsCall
		mu    sync.Mutex
	)
	vl := seriesStreamsBackend(t, seriesStreamsBody(
		`{app="y"}`, `{service_name="x",env="p"}`, `{app="y",service_name="y"}`, `{app="z"}`, `{service_name="x",env="p"}`), &calls, &mu)
	defer vl.Close()
	p := newTestProxy(t, vl.URL)
	q := url.Values{"start": {"1700000000"}, "end": {"1700003600"}, "match[]": {`{env=~".+"}`}}
	w := doCompatProxyRequest(p, "/loki/api/v1/series?"+q.Encode(), map[string]string{"X-Scope-OrgID": "0"})
	var got struct {
		Data []map[string]string `json:"data"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 200 {
		t.Fatalf("%d %s", w.Code, w.Body)
	}
	seen := map[string]int{}
	for _, l := range got.Data {
		b, _ := json.Marshal(l)
		seen[string(b)]++
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("series %s listed %d times in %s", k, n, w.Body)
		}
	}
	if len(got.Data) != 3 {
		t.Fatalf("%d series, want 3 (y, x/p, z): %s", len(got.Data), w.Body)
	}
}

// seriesListingShim lets a VictoriaLogs mock that answers /select/logsql/streams serve the /series listing too: a
// `| uniq by (_stream)` log query is answered as the streams call of the same query, one JSON line per stream.
func seriesListingShim(next http.Handler) http.Handler {
	const suffix = " | uniq by (_stream)"
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		q := r.Form.Get("query")
		if r.URL.Path != "/select/logsql/query" || !strings.HasSuffix(q, suffix) {
			next.ServeHTTP(w, r)
			return
		}
		form := r.Form
		form.Set("query", strings.TrimSuffix(q, suffix))
		r2 := r.Clone(r.Context())
		r2.URL.Path = "/select/logsql/streams"
		r2.URL.RawQuery = form.Encode()
		r2.Form, r2.PostForm = nil, nil
		rec := httptest.NewRecorder()
		next.ServeHTTP(rec, r2)
		if rec.Code != http.StatusOK {
			w.WriteHeader(rec.Code)
			_, _ = w.Write(rec.Body.Bytes())
			return
		}
		var body struct {
			Values []struct {
				Value string `json:"value"`
			} `json:"values"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		for _, v := range body.Values {
			b, _ := json.Marshal(v.Value)
			fmt.Fprintf(w, "{\"_stream\":%s}\n", b)
		}
	})
}
