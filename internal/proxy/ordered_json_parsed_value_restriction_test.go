package proxy

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// restrictionBackend is the pushdown fake VictoriaLogs behind a front that
// gzips every answer (so the decoded-body cap applies, as it does for a
// compressing VictoriaLogs), counts the decoded bytes of each raw-row read and
// answers /select/logsql/field_names from the rows.
type restrictionBackend struct {
	fake *pushdownFakeVL
	url  string

	mu        sync.Mutex
	rawBytes  int64
	rawReads  int
	listings  []string
	callPaths []string
	// fieldNames, when set, answers field_names in place of the rows' names.
	fieldNames func(w http.ResponseWriter)
	// refuse, when set, answers a restricted read with VictoriaLogs' query length refusal.
	refuse bool
}

type countingGzipWriter struct {
	http.ResponseWriter
	gz    *gzip.Writer
	bytes int64
}

func (w *countingGzipWriter) Write(b []byte) (int, error) {
	w.bytes += int64(len(b))
	return w.gz.Write(b)
}

func newRestrictionBackend(t testing.TB, rows []pushdownRow) *restrictionBackend {
	t.Helper()
	inner, fake := newPushdownFakeVL(t, rows, nil)
	b := &restrictionBackend{fake: fake}
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		b.mu.Lock()
		b.callPaths = append(b.callPaths, r.URL.Path)
		b.mu.Unlock()
		if r.URL.Path == "/select/logsql/field_names" && b.fieldNames != nil {
			b.mu.Lock()
			b.listings = append(b.listings, r.Form.Get("query"))
			b.mu.Unlock()
			b.fieldNames(w)
			return
		}
		if r.URL.Path == "/select/logsql/field_names" {
			b.serveFieldNames(t, w, r)
			return
		}
		query := r.Form.Get("query")
		raw := r.URL.Path == "/select/logsql/query" && !strings.HasSuffix(query, " | limit 1") && !isLevelPresenceQuery(query)
		if raw && b.refuse && strings.Contains(query, ` | filter ~"`) {
			b.mu.Lock()
			b.rawReads++
			b.mu.Unlock()
			http.Error(w, "the `query` arg length cannot exceed -search.maxQueryLen=64 bytes; the current query length is "+strconv.Itoa(len(query))+" bytes", http.StatusBadRequest)
			return
		}
		if raw {
			// Counted before the answer is written: a read whose client stops early (a size bound) may finish writing
			// after the proxy has answered and the next case has reset the counts.
			b.mu.Lock()
			b.rawReads++
			b.mu.Unlock()
		}
		w.Header().Set("Content-Encoding", "gzip")
		cw := &countingGzipWriter{ResponseWriter: w, gz: gzip.NewWriter(w)}
		inner.Config.Handler.ServeHTTP(cw, r)
		_ = cw.gz.Close()
		if raw {
			b.mu.Lock()
			b.rawBytes += cw.bytes
			b.mu.Unlock()
		}
	}))
	t.Cleanup(front.Close)
	b.url = front.URL
	return b
}

// serveFieldNames lists the stored field names of the rows the query's filter
// selects in the time range, as VictoriaLogs' field_names does.
func (b *restrictionBackend) serveFieldNames(t testing.TB, w http.ResponseWriter, r *http.Request) {
	query := r.Form.Get("query")
	b.mu.Lock()
	b.listings = append(b.listings, query)
	b.mu.Unlock()
	start, end := parseFakeVLTime(t, r.Form.Get("start")), parseFakeVLTime(t, r.Form.Get("end"))
	names := map[string]int{}
	for _, row := range b.fake.rows {
		if ts := row.ts.UnixNano(); ts < start || ts >= end {
			continue
		}
		values := b.fake.values(row)
		if !fakeLogsQLMatch(t, splitLogsQLPipes(query)[0], values) {
			continue
		}
		names["_time"]++
		for name, value := range values {
			if value != "" {
				names[name]++
			}
		}
	}
	keys := make([]string, 0, len(names))
	for name := range names {
		keys = append(keys, name)
	}
	sort.Strings(keys)
	items := make([]string, len(keys))
	for i, name := range keys {
		items[i] = `{"value":` + strconv.Quote(name) + `,"hits":` + strconv.Itoa(names[name]) + `}`
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"values":[` + strings.Join(items, ",") + `]}`))
}

// rawReadCount is the raw reads counted so far, read under the backend's lock: a read the proxy cancelled may still
// reach the backend while a test reads the count.
func (b *restrictionBackend) rawReadCount() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rawReads
}

func (b *restrictionBackend) reset() {
	b.mu.Lock()
	b.rawBytes, b.rawReads, b.listings, b.callPaths = 0, 0, nil, nil
	b.mu.Unlock()
	b.fake.mu.Lock()
	b.fake.raw, b.fake.rawQueries, b.fake.stats, b.fake.guards, b.fake.candidates = 0, nil, nil, nil, nil
	b.fake.mu.Unlock()
}

// newRestrictionProxy is a proxy whose decoded backend bodies are capped at
// limit bytes (0 keeps the defaults), with the underscore label style.
func newRestrictionProxy(t testing.TB, backendURL string, limit int) *Proxy {
	t.Helper()
	if limit > 0 {
		decodedBackendBodyFloorOverride.Store(int64(limit))
		t.Cleanup(func() { decodedBackendBodyFloorOverride.Store(0) })
	}
	p, err := New(Config{
		BackendURL: backendURL, Cache: cache.NewDisabled(), LogLevel: "error", BackendCompression: "gzip",
		MetadataInventoryParallelism: -1,
		ExecutionLimits:              ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: limit},
	})
	if err != nil {
		t.Fatal(err)
	}
	p.storeBackendVersion("v1.50.0", "v1.50.0")
	p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
	return p
}

// restrictionRows is a selector whose rows hold logfmt lines VictoriaLogs and
// Loki read differently (an escaped quote), so the logs volume shapes go to the
// raw-row evaluator; one line in forty holds ID=vvv.
func restrictionRows(s0 time.Time, n int, format string) []pushdownRow {
	rows := make([]pushdownRow, 0, n)
	for i := 0; i < n; i++ {
		id := "other" + strconv.Itoa(i%7)
		if i%40 == 0 {
			id = "vvv"
		}
		level := []string{"info", "warn", "error"}[i%3]
		var msg string
		if format == "json" {
			msg = fmt.Sprintf(`{"level":%q,"ID":%q,"msg":"hello \"q\" %d","pad":%q}`, level, id, i, strings.Repeat("x", 120))
		} else {
			msg = fmt.Sprintf(`level=%s ID=%s msg="hello \"q\" %d" pad=%s`, level, id, i, strings.Repeat("x", 120))
		}
		rows = append(rows, pushdownRow{ts: s0.Add(time.Duration(i) * 200 * time.Millisecond), stream: map[string]string{"app": "a"}, msg: msg})
	}
	return rows
}

// fullReadSeries is collectOrderedJSONMetric without the restriction: the read every raw-row answer took before it.
func fullReadSeries(t *testing.T, p *Proxy, plan *orderedJSONMetricPlan, start, end time.Time, step time.Duration) (map[string]manualSeriesSamples, error) {
	t.Helper()
	ctx := context.Background()
	base, err := p.translateQueryWithContext(ctx, plan.statsQuery())
	if err != nil {
		return nil, err
	}
	query := base + plan.levelRestriction()
	if pipelineErr, err := p.unparsedLinePipelineError(ctx, plan, query, start, end, step); err != nil || pipelineErr != nil {
		if err != nil {
			return nil, err
		}
		return nil, pipelineErr
	}
	reader, err := p.newOrderedJSONRowReader()
	if err != nil {
		return nil, err
	}
	if err := p.readOrderedJSONMetricRows(ctx, plan, reader, query+p.orderedJSONRowProjection(p.labelTranslator, plan), start.Add(-plan.window), end, start, end, step); err != nil {
		return nil, err
	}
	return reader.series, nil
}

func seriesBody(t *testing.T, plan *orderedJSONMetricPlan, series map[string]manualSeriesSamples, err error, start, end time.Time, step time.Duration) string {
	t.Helper()
	if err != nil {
		status, _, text := lokiClientError(context.Background(), err)
		return fmt.Sprintf("error %d %s", status, text)
	}
	body, err := buildOrderedJSONMetric(context.Background(), plan, series, start, end, step, true, 1<<30)
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	return string(body)
}

// restrictionShapes are the logs volume shapes of the issue (Grafana Explore adds `by (level, detected_level)` to a
// query's volume) and the user forms beside them, over a logfmt or a JSON stream.
func restrictionShapes(parser string) []string {
	return []string{
		`sum by (level, detected_level) (count_over_time({app="a"} | ` + parser + ` | ID="vvv" | drop __error__, __error_details__ [1m]))`,
		`sum by (detected_level) (count_over_time({app="a"} | ` + parser + ` | ID="vvv" [1m]))`,
		`sum by (detected_level) (rate({app="a"} | ` + parser + ` | drop __error__, __error_details__ | ID="vvv" [1m]))`,
		`sum by (detected_level) (bytes_over_time({app="a"} |= "hello" | ` + parser + ` | ID="vvv" | level!="debug" [1m]))`,
	}
}

// The issue's shapes over a selector whose rows exceed the decoded-body cap: main read every row of the selector and
// answered Loki's 500 ResourceExhausted; the restricted read answers, equal to the proxy's raw evaluator run over
// every row (lokiPushdownReference, the full read's answer), and sends the expected VictoriaLogs text.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionAnswersLargeSelector(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	const limit = 32 << 10
	wantRaw := map[string]string{
		"logfmt": `app:="a" | filter ~"vvv" OR ~"ID[\\x{85}\\p{Z}]*=" AND (~"\\\\[^\"\\\\/A-Za-z]" OR ~"\\\\[ABCDEFGHIJKLMNOPQRSTUVWXYZacdeghijklmopqsuvwxyz]") OR ID:* | limit 1000001`,
	}
	for _, parser := range []string{"logfmt", "json"} {
		rows := restrictionRows(s0, 2000, parser)
		for _, query := range restrictionShapes(parser) {
			t.Run(parser+"/"+query, func(t *testing.T) {
				b := newRestrictionBackend(t, rows)
				p := newRestrictionProxy(t, b.url, limit)
				plan, ok := compileOrderedJSONMetric(query)
				if !ok {
					t.Fatal("not an ordered metric plan")
				}
				want := lokiPushdownReference(t, plan, rows, start, end, time.Minute)
				code, got, body := runSplitQuery(t, p, query, start, end, time.Minute)
				if code != http.StatusOK {
					t.Fatalf("status %d: %s", code, body)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("answer differs from the full read's evaluator\n got: %v\nwant: %v", got, want)
				}
				b.fake.mu.Lock()
				raws := append([]fakeRawQuery(nil), b.fake.rawQueries...)
				b.fake.mu.Unlock()
				if len(raws) == 0 {
					return // answered from stats buckets: no raw read to restrict
				}
				for _, raw := range raws {
					if !strings.Contains(raw.query, " | filter ~\"vvv\" OR ") {
						t.Fatalf("raw read %q is not restricted", raw.query)
					}
				}
				if w, ok := wantRaw[parser]; ok && strings.HasPrefix(query, "sum by (detected_level) (count_over_time") && raws[0].query != w {
					t.Fatalf("raw read text\n got: %s\nwant: %s", raws[0].query, w)
				}
				if b.rawBytes > limit {
					t.Fatalf("restricted read decoded %d bytes, above the %d cap", b.rawBytes, limit)
				}
				if len(b.listings) != 1 {
					t.Fatalf("field name listings %d, want 1 after the read", len(b.listings))
				}
				t.Logf("raw reads %d, decoded bytes %d", b.rawReads, b.rawBytes)
			})
		}
	}
}

// restrictionTargets are the filter values of the differential grid: a plain word, values holding the characters an
// escape decodes to (a quote, a slash, a backslash, the letters of \n \t \b \f \r, with and without a backslash),
// digits a JSON number spells, and non-ASCII text.
var restrictionTargets = []string{"vvv", `a"b`, "a/b", `a\b`, "tenant-9", "0xbf", "1000", "zé€", "x=y", "\tz", "a b", "nrtbf", `n\t`}

// restrictionGridLines returns lines of one format that spell, in many ways, a value of the key ID, and lines that
// hold the value elsewhere or not at all.
func restrictionGridLines(parser, v string) []string {
	jsonQ := func(s string) string { b, _ := json.Marshal(s); return string(b) }
	var out []string
	escapes := []string{}
	for c := byte(' '); c < 0x7f; c++ {
		escapes = append(escapes, `\`+string(c))
	}
	u := func(s string) string { // every character as a \u escape
		var b strings.Builder
		for _, r := range s {
			if r > 0xffff {
				b.WriteRune(r)
				continue
			}
			fmt.Fprintf(&b, `\u%04x`, r)
		}
		return b.String()
	}
	if parser == "json" {
		out = append(out,
			`{"ID":`+jsonQ(v)+`,"level":"info"}`,
			`{"ID":"`+u(v)+`","level":"warn"}`,
			`{"ID":`+jsonQ(v)+`,"ID":"other"}`,
			`{"ID":"other","ID":`+jsonQ(v)+`}`,
			`{"I":{"D":`+jsonQ(v)+`}}`,
			`{"ID":{"x":`+jsonQ(v)+`}}`,
			`{"msg":`+jsonQ(v)+`}`,
			`{"ID":"`+v[:len(v)/2]+"\xff"+v[len(v)/2:]+`"}`,
			`{"ID":"`+v[:len(v)/2]+"�"+v[len(v)/2:]+`"}`,
			`{"ID":1000}`, `{"ID":1e3}`, `{"ID":1.0e3}`, `{"ID":1000.0}`, `{"ID":-0}`, `{"ID":true}`, `{"ID":null}`,
			`{"ID":`+jsonQ(v),
			`{"ID":`+jsonQ(v)+`}`,
			`not json `+v,
			`{"ID":""}`,
			`{"ID":"`+strings.ReplaceAll(v, " ", "\xff")+`"}`,
			`{"ID":"`+strings.ReplaceAll(v, " ", "\uFFFD")+`"}`,
		)
		for _, e := range escapes {
			out = append(out, `{"ID":"`+v+e+`"}`, `{"ID":"`+e[1:]+v+`"}`)
		}
		return out
	}
	quoted := strconv.Quote(v)
	out = append(out,
		`level=info ID=`+v,
		`level=warn ID=`+quoted,
		`ID="`+u(v)+`"`,
		`ID=other ID=`+v,
		`ID=`+v+` ID=other`,
		"ID="+v+"\tlevel=error",
		`I.D=`+v,
		`msg=`+quoted,
		`ID="`+v[:len(v)/2]+"\xff"+v[len(v)/2:]+`"`,
		`ID="`+v[:len(v)/2]+"�"+v[len(v)/2:]+`"`,
		`ID="`+v+` broken`,
		`ID=`+v+`"x`,
		`ID=1e3`, `ID=1000.0`,
		`ID=`, `ID`,
		`plain `+v+` text`,
		`ID="`+strings.ReplaceAll(v, " ", "\xff")+`"`,
	)
	for _, e := range escapes {
		out = append(out, `ID="`+v+e+`"`, `ID="`+e+v+`"`, `x="`+e+`" ID=`+v)
	}
	// A key that ends in a Unicode space (logfmtKeyTrimmed) or a format character before '=', the value escaped.
	for _, end := range []string{" ", " ", "　", "\u0085", " ", "  ", "\u200b"} {
		out = append(out, `ID`+end+`="`+u(v)+`"`)
	}
	return out
}

// restrictionGridRows spreads the lines over 6 minutes, some in a stream labelled ID (a stream label wins over the
// parsed key, which becomes ID_extracted), some with structured metadata ID, and one in five without a match at all.
func restrictionGridRows(s0 time.Time, parser, v string) []pushdownRow {
	var rows []pushdownRow
	for i, line := range restrictionGridLines(parser, v) {
		row := pushdownRow{ts: s0.Add(time.Duration(i%360) * time.Second).Add(time.Duration(i) * time.Microsecond), stream: map[string]string{"app": "a"}, msg: line}
		switch i % 9 {
		case 3:
			row.stream["ID"] = v
		case 5:
			row.vl, row.loki = map[string]string{"ID": v}, map[string]string{"ID": v}
		case 7:
			row.stream["ID"] = "other"
		}
		rows = append(rows, row)
	}
	return rows
}

func restrictionGridQueries(parser, v string) []string {
	f := strconv.Quote(v)
	return []string{
		`sum by (detected_level) (count_over_time({app="a"} | ` + parser + ` | ID=` + f + ` [1m]))`,
		`sum by (level, detected_level) (count_over_time({app="a"} | ` + parser + ` | ID=` + f + ` | drop __error__, __error_details__ [1m]))`,
		`sum by (detected_level) (bytes_over_time({app="a"} | ` + parser + ` | drop __error__, __error_details__ | ID=` + f + ` | level!="debug" [1m]))`,
		`sum by (detected_level) (rate({app="a"} | ` + parser + ` | ID=` + f + ` | ID_extracted="" | drop __error__ [1m]))`,
		`sum by (detected_level, ID) (count_over_time({app="a"} | ` + parser + ` | drop __error__, __error_details__ | ID=` + f + ` [1m]))`,
		`sum (count_over_time({app="a"} | ` + parser + ` | drop __error__, __error_details__ | ID=` + f + ` [1m]))`,
	}
}

// The evaluator keeps a line of the grid where Loki's pipeline keeps it, with Loki's ID, ID_extracted and parser
// error, for each distinct pipeline of the grid's queries (both parsers, every target value; the lines with invalid
// UTF-8 as VictoriaLogs stores them). The restriction tests above hold the restricted read to this full read, so a
// grid answer equals Loki's line by line. Before #2032 a line `ID="vvv\'"` in a stream labelled ID set no
// ID_extracted under `| logfmt`, so `| ID_extracted=""` kept it where Loki drops it.
// conformance: semantics/parsed-value-restriction, semantics/logfmt-quoted-apostrophe-escape
func TestParsedValueRestrictionGridKeepsLikeLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	type evaluated struct {
		plan *orderedJSONMetricPlan
		row  pushdownRow
	}
	var cases []oraclerun.ProcessCase
	var evals []evaluated
	for _, parser := range []string{"logfmt", "json"} {
		for _, v := range restrictionTargets {
			rows := restrictionGridRows(s0, parser, v)
			pipes := map[string]bool{}
			for _, query := range restrictionGridQueries(parser, v) {
				lo, hi := strings.Index(query, `{app="a"}`), strings.LastIndex(query, " [1m]")
				pipe := query[lo:hi]
				if pipes[pipe] {
					continue
				}
				pipes[pipe] = true
				plan, ok := compileOrderedJSONMetric(query)
				if !ok {
					t.Fatalf("no ordered plan: %s", query)
				}
				for _, row := range rows {
					row.msg = strings.ToValidUTF8(row.msg, "�")
					cases = append(cases, oraclerun.ProcessCase{ID: fmt.Sprint(len(cases)), Query: pipe, Labels: row.stream, Metadata: row.loki, Line: row.msg})
					evals = append(evals, evaluated{plan: plan, row: row})
				}
			}
		}
	}
	answers := lokiProcessAnswers(t, "restriction_grid_keep", cases)
	compared := 0
	for i, c := range cases {
		e, loki := evals[i], answers[i]
		base := cloneStringMap(e.row.stream)
		for k, val := range e.row.loki {
			base[k] = val
		}
		labels, keep, err := e.plan.processWithStreamLabels(c.Line, base, e.row.stream)
		if err != nil {
			t.Fatalf("%s %q: %v", c.Query, c.Line, err)
		}
		if keep != loki.Keep {
			t.Errorf("%s %q (stream %v, metadata %v): evaluator keeps %v, Loki %v (Loki labels %v)", c.Query, c.Line, c.Labels, c.Metadata, keep, loki.Keep, loki.Labels)
			continue
		}
		if !keep {
			continue
		}
		compared++
		for _, name := range []string{"ID", "ID_extracted"} {
			// The evaluator reads only the labels the query names.
			if strings.Contains(c.Query, "| "+name+"=") && labels[name] != loki.Labels[name] {
				t.Errorf("%s %q (stream %v, metadata %v): %s %q, Loki %q", c.Query, c.Line, c.Labels, c.Metadata, name, labels[name], loki.Labels[name])
			}
		}
		if (labels[errorLabel] == "") != (loki.Labels[errorLabel] == "") {
			t.Errorf("%s %q: __error__ %q, Loki %q", c.Query, c.Line, labels[errorLabel], loki.Labels[errorLabel])
		}
	}
	if compared == 0 {
		t.Fatal("no line kept")
	}
	t.Logf("%d lines, %d kept by both", len(cases), compared)
}

// The restricted read answers every query of the grid exactly as the full read, over lines that spell the value in
// every escape, number and duplicate form, with invalid UTF-8, U+FFFD, parser errors and the key as a stream label
// or structured metadata; and every row the plan lets through matches the restriction (the superset the proof
// claims), whatever the route.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionMatchesFullRead(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	var compared, restricted, passing, plans int
	for _, parser := range []string{"logfmt", "json"} {
		for _, v := range restrictionTargets {
			rows := restrictionGridRows(s0, parser, v)
			b := newRestrictionBackend(t, rows)
			p := newRestrictionProxy(t, b.url, 0)
			b.fake.stored = p.labelTranslator.ToVL
			for _, query := range restrictionGridQueries(parser, v) {
				plan, ok := compileOrderedJSONMetric(query)
				if !ok {
					continue
				}
				plans++
				r := p.parsedValueRestriction(p.labelTranslator, plan)
				if r == nil {
					if !strings.Contains(v, " ") {
						t.Fatalf("%s: no restriction for an eligible value", query)
					}
					continue
				}
				filter := strings.TrimPrefix(r.pipe, " | filter ")
				for _, row := range rows {
					base := cloneStringMap(row.stream)
					for k, val := range row.loki {
						base[k] = val
					}
					if plan.derivesLevel {
						referenceDerivedLevel(base, row)
					}
					_, keep, err := plan.processWithStreamLabels(row.msg, base, row.stream)
					if err != nil || !keep {
						continue
					}
					passing++
					if !fakeLogsQLMatch(t, filter, b.fake.values(row)) {
						t.Fatalf("%s: row %q (stream %v, metadata %v) passes the plan but not the restriction %s", query, row.msg, row.stream, row.vl, filter)
					}
				}
				for _, step := range []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute} {
					start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
					b.reset()
					got, gotErr := p.collectOrderedJSONMetric(context.Background(), plan, start, end, step)
					gotBody := seriesBody(t, plan, got, gotErr, start, end, step)
					b.fake.mu.Lock()
					for _, raw := range b.fake.rawQueries {
						if strings.Contains(raw.query, r.pipe) {
							restricted++
							break
						}
					}
					b.fake.mu.Unlock()
					want, wantErr := fullReadSeries(t, p, plan, start, end, step)
					if wantBody := seriesBody(t, plan, want, wantErr, start, end, step); gotBody != wantBody {
						t.Fatalf("%s step %s: restricted read differs from the full read\n got: %s\nwant: %s", query, step, gotBody, wantBody)
					}
					compared++
				}
			}
		}
	}
	if plans == 0 || restricted == 0 || passing == 0 {
		t.Fatalf("grid exercised nothing: plans %d, restricted runs %d, passing rows %d", plans, restricted, passing)
	}
	t.Logf("plans %d, runs compared %d, runs restricted %d, passing rows checked against the restriction %d", plans, compared, restricted, passing)
}

// A stored field the restriction does not name but the label translation exposes as the filtered label (a field
// `ID.` the underscore style names ID_, as Loki renames it at ingest) is found by the field names listed after the read, and the request
// reads the full rows: the answer keeps that row. A custom mapping names its field in the restriction itself, and the
// passthrough style needs no listing.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionStoredFields(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	planOf := func(label string) *orderedJSONMetricPlan {
		plan, ok := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | ` + label + `="vvv" [1m]))`)
		if !ok {
			t.Fatal("not an ordered metric plan")
		}
		return plan
	}
	rowsOf := func(field, label string) []pushdownRow {
		out := restrictionRows(s0, 200, "logfmt")
		for i := 5; i < len(out); i += 50 {
			out[i].msg = `level=error other=1 msg="x \"q\""` // no vvv in the line: only the stored field holds it
			out[i].vl, out[i].loki = map[string]string{field: "vvv"}, map[string]string{label: "vvv"}
		}
		return out
	}
	for _, tc := range []struct {
		name      string
		field     string
		label     string // the filtered label ("": ID)
		translate func(p *Proxy)
		reads     int // raw reads: 2 when the listing sends the request to the full read
		listings  int
	}{
		{name: "sanitized spelling", field: "ID.", label: "ID_", reads: 2, listings: 1},
		{name: "spelling of another label", field: "ID.", reads: 1, listings: 1},
		{name: "stored as the label", field: "ID", reads: 1, listings: 1},
		{name: "custom mapping", field: "id.x", reads: 1, listings: 1, translate: func(p *Proxy) {
			p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, []FieldMapping{{VLField: "id.x", LokiLabel: "ID"}})
		}},
		{name: "both names of a mapping", field: "id.x", reads: 1, listings: 1, translate: func(p *Proxy) {
			p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, []FieldMapping{{VLField: "id.x", LokiLabel: "ID"}})
			p.labelTranslator.SetFieldMappingLabelMode(FieldMappingLabelModeBoth)
		}},
		{name: "passthrough", field: "ID", reads: 1, listings: 0, translate: func(p *Proxy) {
			p.labelTranslator = NewLabelTranslator(LabelStylePassthrough, nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			label := cmp.Or(tc.label, "ID")
			plan := planOf(label)
			data := rowsOf(tc.field, label)
			b := newRestrictionBackend(t, data)
			p := newRestrictionProxy(t, b.url, 0)
			if tc.translate != nil {
				tc.translate(p)
			}
			want, wantErr := fullReadSeries(t, p, plan, start, end, time.Minute)
			b.reset()
			got, gotErr := p.collectOrderedJSONMetric(context.Background(), plan, start, end, time.Minute)
			if g, w := seriesBody(t, plan, got, gotErr, start, end, time.Minute), seriesBody(t, plan, want, wantErr, start, end, time.Minute); g != w {
				t.Fatalf("restricted read differs from the full read\n got: %s\nwant: %s", g, w)
			}
			if b.rawReads != tc.reads || len(b.listings) != tc.listings {
				t.Fatalf("raw reads %d, listings %d; want %d, %d", b.rawReads, len(b.listings), tc.reads, tc.listings)
			}
			// The rows held by the stored field count: without them the answer would be smaller.
			if r := p.parsedValueRestriction(p.labelTranslator, plan); r == nil || (tc.reads == 1 && p.exposesLabel(p.labelTranslator, tc.field, label) && !strings.Contains(r.pipe, quoteLogsQLIdent(tc.field)+":*")) {
				t.Fatalf("restriction %+v does not keep the rows of %s", r, tc.field)
			}
		})
	}
	// Mutant: a restriction that skips the listing loses the rows of the sanitized spelling.
	plan := planOf("ID_")
	b := newRestrictionBackend(t, rowsOf("ID.", "ID_"))
	p := newRestrictionProxy(t, b.url, 0)
	r := p.parsedValueRestriction(p.labelTranslator, plan)
	r.verify = false
	ctx := context.Background()
	base, _ := p.translateQueryWithContext(ctx, plan.statsQuery())
	reader, _ := p.newOrderedJSONRowReader()
	got, _, err := p.readRestrictedOrderedJSONRows(ctx, plan, r, reader, base, base, start.Add(-plan.window), start, end, time.Minute)
	want, wantErr := fullReadSeries(t, p, plan, start, end, time.Minute)
	if seriesBody(t, plan, got, err, start, end, time.Minute) == seriesBody(t, plan, want, wantErr, start, end, time.Minute) {
		t.Fatal("the fixture does not need the listing: a row held only by the field ID. must change the answer of ID_")
	}
}

// Only exact (or literal regexp), non-empty filters after a parser, on a label read from the row, restrict the read.
func TestParsedValueRestrictionEligibility(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  []parsedValueFilter
	}{
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="v" [1m]))`, []parsedValueFilter{{"ID", "v"}}},
		{`sum by (detected_level) (count_over_time({app="a"} | json | ID="v" | k="w" | ID="v" [1m]))`, []parsedValueFilter{{"ID", "v"}, {"k", "w"}}},
		{`sum by (detected_level) (count_over_time({app="a"} | ID="v" | logfmt [1m]))`, nil}, // before the parser: already in the fetch query
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID!="v" [1m]))`, nil},
		// A regexp that spells a literal is the exact filter Loki anchors it to (lower.LiteralRegexpMatcher); others are not.
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID=~"v" [1m]))`, []parsedValueFilter{{"ID", "v"}}},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID=~"v.*" [1m]))`, nil},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="" [1m]))`, nil},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="a b" [1m]))`, nil},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="a` + "\uFFFD" + `" [1m]))`, nil},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID=ip("10.0.0.1") [1m]))`, nil},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | level="error" [1m]))`, nil},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | detected_level="error" [1m]))`, nil},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | service_name="x" [1m]))`, nil},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | __error__="x" [1m]))`, nil},
		{`sum by (ID) (count_over_time({app="a"} | json | logfmt | drop __error__, __error_details__ | ID="v" [1m]))`, nil}, // mixed parsers: #1877
	} {
		plan, ok := compileOrderedJSONMetric(tc.query)
		if !ok {
			if tc.want != nil {
				t.Fatalf("%s: no plan", tc.query)
			}
			continue
		}
		if got := plan.parsedValueFilters(); !reflect.DeepEqual(got, tc.want) {
			t.Fatalf("%s: filters %v, want %v", tc.query, got, tc.want)
		}
	}
	// A long value has no bound of its own: the restricted query's length is held to VictoriaLogs' limit
	// (TestParsedValueRestrictionTooLongReadsFullRows).
	long := strings.Repeat("x", 4096)
	if f, ok := parsedValueFilterOf(mustLabelFilterCondition(t, "ID", "=", long)); !ok || f.value != long {
		t.Fatal("a long value does not restrict the read")
	}
	if _, ok := parsedValueFilterOf(mustLabelFilterCondition(t, "ID", "=", "\xff")); ok {
		t.Fatal("an invalid UTF-8 value restricts the read")
	}
	// A placeholder line built from fields (-json-line-fields-as-line-keys) restricts the read. After `| json` only,
	// the restriction keeps the placeholder rows a listed name gives the value; after `| logfmt`, or for a label
	// named name_extracted, it keeps every placeholder row (TestParsedValueRestrictionLineKeysMatchesFullRead).
	p := newRestrictionProxy(t, "http://127.0.0.1:1", 0)
	p.metadataFieldMode = MetadataFieldModeTranslated
	p.jsonLineFieldsAsLineKeys = true
	if !p.jsonLineKeysActive() {
		t.Fatal("line keys are not active")
	}
	placeholder := `_msg:="` + vlDefaultMsgValue + `"`
	for _, c := range []struct {
		query string
		keeps bool
		text  string
	}{
		{`sum by (detected_level) (count_over_time({app="a"} | json | ID="v" [1m]))`, false, placeholder + ` AND ID:="v"`},
		{`sum by (detected_level) (count_over_time({app="a"} | json | ID="v" | json | n="1" [1m]))`, false, placeholder + ` AND n:="1"`},
		{`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="v" [1m]))`, true, ` OR ` + placeholder},
		{`sum by (detected_level) (count_over_time({app="a"} | json | ID_extracted="v" [1m]))`, true, ` OR ` + placeholder},
	} {
		plan, ok := compileOrderedJSONMetric(c.query)
		if !ok {
			t.Fatalf("%s: not an ordered metric plan", c.query)
		}
		r := p.parsedValueRestriction(p.labelTranslator, plan)
		if r == nil || r.keepsPlaceholders != c.keeps || !strings.Contains(r.pipe, c.text) {
			t.Fatalf("%s: restriction %+v, want keepsPlaceholders %v and %q in the pipe", c.query, r, c.keeps, c.text)
		}
		if _, err := logsql.ParseFilter(strings.TrimPrefix(r.pipe, " | filter ")); err != nil {
			t.Fatalf("%s: restriction %q does not parse: %v", c.query, r.pipe, err)
		}
	}
	// Without the flag nothing about placeholder rows is added.
	p.jsonLineFieldsAsLineKeys = false
	plan, _ := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | json | ID="v" [1m]))`)
	if r := p.parsedValueRestriction(p.labelTranslator, plan); r == nil || r.keepsPlaceholders || r.placeholderKeys != nil || strings.Contains(r.pipe, "_msg:=") {
		t.Fatalf("restriction %+v without the flag reads placeholder rows apart", r)
	}
}

func mustLabelFilterCondition(t *testing.T, field, op, value string) translator.DropCondition {
	t.Helper()
	c, err := translator.NewLabelFilterCondition(field, op, value)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// The restriction is typed LogsQL: a value with quotes, backslashes, backticks, pipes or LogsQL words stays one
// quoted regexp, and the filter parses back to the same text.
func TestParsedValueRestrictionPipeText(t *testing.T) {
	p := newRestrictionProxy(t, "http://127.0.0.1:1", 0)
	for _, tc := range []struct{ value, want string }{
		{"vvv", ` | filter ~"vvv" OR ~"ID[\\x{85}\\p{Z}]*=" AND (~"\\\\[^\"\\\\/A-Za-z]" OR ~"\\\\[ABCDEFGHIJKLMNOPQRSTUVWXYZacdeghijklmopqsuvwxyz]") OR ID:*`},
		{`a"b`, ` | filter ~"a\"b" OR ~"ID[\\x{85}\\p{Z}]*=" AND (~"\\\\[^\\\\/A-Za-z]" OR ~"\\\\[ABCDEFGHIJKLMNOPQRSTUVWXYZacdeghijklmopqsuvwxyz]") OR ID:*`},
		// A letter of an escape in the value without a backslash: the escape decodes to a character the value does
		// not hold, or keeps its backslash (escapeHazardFilters), so the stack trace escapes \n and \t are no hazard.
		{"payment-service", ` | filter ~"payment-service" OR ~"ID[\\x{85}\\p{Z}]*=" AND (~"\\\\[^\"\\\\/A-Za-z]" OR ~"\\\\[ABCDEFGHIJKLMNOPQRSTUVWXYZacdeghijklmopqsuvwxyz]") OR ID:*`},
		// With a backslash in the value, the escape of a letter the value holds stays a hazard.
		{`a\nb`, ` | filter ~"a\\\\nb" OR ~"ID[\\x{85}\\p{Z}]*=" AND (~"\\\\[^\"/A-Za-z]" OR ~"\\\\[ABCDEFGHIJKLMNOPQRSTUVWXYZabcdeghijklmnopqsuvwxyz]") OR ID:*`},
		{"tenant", ` | filter ~"tenant" OR ~"ID[\\x{85}\\p{Z}]*=" AND (~"\\\\[^\"\\\\/A-Za-z]" OR ~"\\\\[ABCDEFGHIJKLMNOPQRSTUVWXYZacdeghijklmopqsuvwxyz]") OR ID:*`},
		{"x | delete _msg", ""}, // a space: no restriction
		{"x|delete`_msg`)OR(*", ` | filter ~"x\\|delete` + "`" + `_msg` + "`" + `\\)OR\\(\\*" OR ~"ID[\\x{85}\\p{Z}]*=" AND (~"\\\\[^\"\\\\/A-Za-z]" OR ~"\\\\[ABCDEFGHIJKLMNOPQRSTUVWXYZacdeghijklmopqsuvwxyz]") OR ID:*`},
	} {
		plan, ok := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID=` + strconv.Quote(tc.value) + ` [1m]))`)
		if !ok {
			t.Fatalf("%q: no plan", tc.value)
		}
		r := p.parsedValueRestriction(p.labelTranslator, plan)
		got := ""
		if r != nil {
			got = r.pipe
		}
		if got != tc.want {
			t.Fatalf("%q:\n got: %s\nwant: %s", tc.value, got, tc.want)
		}
		if r != nil {
			assertRestrictionParses(t, r.pipe)
		}
	}
}

func assertRestrictionParses(t testing.TB, pipe string) {
	t.Helper()
	filter, err := logsql.ParseFilter(strings.TrimPrefix(pipe, " | filter "))
	if err != nil {
		t.Fatalf("restriction %q does not parse: %v", pipe, err)
	}
	if _, ok := filter.(logsql.OrExpr); !ok {
		t.Fatalf("restriction %q parses as %T, not one OR chain", pipe, filter)
	}
	q, err := logsql.Parse(`app:="a"` + pipe)
	if err != nil || len(q.Pipes) != 1 {
		t.Fatalf("restriction %q adds pipes: %v %v", pipe, q, err)
	}
}

// FuzzParsedValueRestriction: for any filter value and any JSON or logfmt line, a line the plan lets through matches
// the restriction, and the restriction is one filter pipe.
func FuzzParsedValueRestriction(f *testing.F) {
	for _, seed := range [][3]string{
		{"vvv", `ID=vvv`, "logfmt"}, {"vvv", `ID="\u0076vv"`, "logfmt"}, {`a"b`, `ID="a\"b"`, "logfmt"},
		{"vvv", `{"ID":"\u0076vv"}`, "json"}, {"1000", `{"ID":1000}`, "json"}, {"a b", "{\"ID\":\"a\xffb\"}", "json"},
		{"x`y", "ID=x`y", "logfmt"}, {`a\b`, `{"ID":"a\\b"}`, "json"},
		// A value holding the letter of an escape: decoded (quoted logfmt, JSON) or kept as written (unquoted logfmt).
		{"anb", `ID="a\nb"`, "logfmt"}, {"anb", `ID=a\nb`, "logfmt"}, {`a\nb`, `ID=a\nb`, "logfmt"}, {`a\nb`, `ID="a\\nb"`, "logfmt"},
		{"payment", `{"ID":"pay\nment","stack":"x\n\tat y"}`, "json"}, {`a\tb`, `{"ID":"a\\tb"}`, "json"},
		// An escape outside the key (logfmtKeyPattern): the line needs the key, and an escape under the key keeps it.
		{"vvv", `msg="a\u001b" other=1`, "logfmt"}, {"0x5a", `ID="\u0030x5a"`, "logfmt"}, {"a<b", `ID="a\u003cb"`, "logfmt"},
		{"vvv", "x=1\tID=\"\\u0076vv\"", "logfmt"}, {"vvv", `I.D="\u0076vv"`, "logfmt"}, {"vvv", `msg="\x1b" ID="v\u0076v"`, "logfmt"},
		// A key that ends in a space the label name trims (U+0085, the Z classes), and one it keeps (U+200B).
		{"vvv", "ID\u00a0=\"\\u0076vv\"", "logfmt"}, {"vvv", "ID\u2003=\"v\\u0076v\" x=1", "logfmt"},
		{"vvv", "ID\u0085=\"\\u0076vv\"", "logfmt"}, {"vvv", "ID\u3000\u00a0=\"\\u0076vv\"", "logfmt"},
		{"vvv", "ID\u200b=\"\\u0076vv\"", "logfmt"},
	} {
		f.Add(seed[0], seed[1], seed[2] == "json")
	}
	p := &Proxy{labelTranslator: NewLabelTranslator(LabelStyleUnderscores, nil)}
	f.Fuzz(func(t *testing.T, value, line string, jsonParser bool) {
		if len(value) > 64 || len(line) > 512 || strings.ContainsAny(value, "\n\r") {
			return
		}
		parser := "logfmt"
		if jsonParser {
			parser = "json"
		}
		plan, ok := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | ` + parser + ` | ID=` + strconv.Quote(value) + ` [1m]))`)
		if !ok {
			return
		}
		r := p.parsedValueRestriction(p.labelTranslator, plan)
		if r == nil {
			return
		}
		assertRestrictionParses(t, r.pipe)
		base := map[string]string{"app": "a"}
		referenceDerivedLevel(base, pushdownRow{stream: map[string]string{"app": "a"}, msg: line})
		if _, keep, err := plan.processWithStreamLabels(line, base, map[string]string{"app": "a"}); err != nil || !keep {
			return
		}
		fake := &pushdownFakeVL{}
		if !fakeLogsQLMatch(t, strings.TrimPrefix(r.pipe, " | filter "), fake.values(pushdownRow{stream: map[string]string{"app": "a"}, msg: line})) {
			t.Fatalf("line %q passes ID=%q but not the restriction %s", line, value, r.pipe)
		}
	})
}

// A field names listing that fails, cannot be read or holds no time field (an answer that is not a listing of the
// window's rows) sends the request to the full read: the restricted answer is only kept when the listing proves it.
func TestParsedValueRestrictionListingFailureReadsFullRows(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	plan, _ := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="vvv" [1m]))`)
	for name, answer := range map[string]func(w http.ResponseWriter){
		"status":        func(w http.ResponseWriter) { http.Error(w, "unavailable", http.StatusServiceUnavailable) },
		"not a listing": func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{}`)) },
		"no time field": func(w http.ResponseWriter) {
			_, _ = w.Write([]byte(`{"values":[{"value":"_msg","hits":1},{"value":"app","hits":1}]}`))
		},
		"invalid": func(w http.ResponseWriter) { _, _ = w.Write([]byte(`{"values":`)) },
	} {
		t.Run(name, func(t *testing.T) {
			b := newRestrictionBackend(t, restrictionRows(s0, 200, "logfmt"))
			b.fieldNames = answer
			p := newRestrictionProxy(t, b.url, 0)
			want, wantErr := fullReadSeries(t, p, plan, start, end, time.Minute)
			b.reset()
			got, gotErr := p.collectOrderedJSONMetric(context.Background(), plan, start, end, time.Minute)
			if g, w := seriesBody(t, plan, got, gotErr, start, end, time.Minute), seriesBody(t, plan, want, wantErr, start, end, time.Minute); g != w {
				t.Fatalf("answer differs from the full read\n got: %s\nwant: %s", g, w)
			}
			if b.rawReads != 2 || len(b.listings) != 1 {
				t.Fatalf("raw reads %d, listings %d; want the restricted read, the listing, then the full read", b.rawReads, len(b.listings))
			}
		})
	}
}

// A restricted read that passes the decoded-body cap is read again in time chunks (time_chunks_rows.go): the request
// answers what an uncapped proxy answers, as Loki does, from restricted reads only.
// conformance: semantics/parsed-value-restriction, semantics/bounded-raw-row-evaluator
func TestParsedValueRestrictionOverCapReadsInChunks(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	rows := restrictionRows(s0, 2000, "logfmt")
	query := `sum by (level, detected_level) (count_over_time({app="a"} | logfmt | pad="` + strings.Repeat("x", 120) + `" | drop __error__, __error_details__ [1m]))`
	b := newRestrictionBackend(t, rows)
	wantCode, want, wantBody := runSplitQuery(t, newRestrictionProxy(t, b.url, 0), query, start, end, time.Minute)
	if wantCode != http.StatusOK || len(want) == 0 {
		t.Fatalf("uncapped: %d %s", wantCode, wantBody)
	}
	b.reset()
	p := newRestrictionProxy(t, b.url, 32<<10)
	code, got, body := runSplitQuery(t, p, query, start, end, time.Minute)
	if code != http.StatusOK || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %d %v %s, want the uncapped answer %v", code, got, body, want)
	}
	b.fake.mu.Lock()
	defer b.fake.mu.Unlock()
	if len(b.fake.rawQueries) < 3 {
		t.Fatalf("raw reads %d, want the capped read and its chunks", len(b.fake.rawQueries))
	}
	for _, q := range b.fake.rawQueries {
		if !strings.Contains(q.query, " | filter ~\"") {
			t.Fatalf("an unrestricted raw read %q", q.query)
		}
	}
}

func TestParsedValueRestrictionExposures(t *testing.T) {
	p := newRestrictionProxy(t, "http://127.0.0.1:1", 0)
	for name, want := range map[string]bool{"ID": true, "ID.": false, "ID..": false, "I.D": false, "IDx": false, "_msg": false} {
		if got := p.exposesLabel(p.labelTranslator, name, "ID"); got != want {
			t.Fatalf("underscore style: field %q exposes ID %v, want %v", name, got, want)
		}
	}
	// Loki renames a stored ID., ID.. or ID__ to ID_ at ingest: each exposes the label ID_.
	for name, want := range map[string]bool{"ID_": true, "ID.": true, "ID..": true, "ID__": true, "ID-": true, "ID": false, "I.D": false} {
		if got := p.exposesLabel(p.labelTranslator, name, "ID_"); got != want {
			t.Fatalf("underscore style: field %q exposes ID_ %v, want %v", name, got, want)
		}
	}
	p.labelTranslator = NewLabelTranslator(LabelStylePassthrough, nil)
	if p.exposesLabel(p.labelTranslator, "ID.", "ID") || !p.exposesLabel(p.labelTranslator, "ID", "ID") {
		t.Fatal("passthrough style: only the label's own name exposes it")
	}
	p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, []FieldMapping{{VLField: "id.x", LokiLabel: "ID"}})
	p.labelTranslator.SetFieldMappingLabelMode(FieldMappingLabelModeBoth)
	if !p.exposesLabel(p.labelTranslator, "id.x", "ID") {
		t.Fatal("both mode: the mapped field exposes its label")
	}
	if got := p.parsedValueStoredNames(p.labelTranslator, "ID"); !reflect.DeepEqual(got, []string{"ID", "id.x"}) {
		t.Fatalf("stored names %v", got)
	}
	p.labelTranslator = nil
	if got := p.parsedValueStoredNames(p.labelTranslator, "ID"); !reflect.DeepEqual(got, []string{"ID"}) || p.exposesLabel(p.labelTranslator, "ID.", "ID") {
		t.Fatalf("no translator: stored names %v", got)
	}
	// An unpack split plan keeps the full read.
	if plan, ok := compileOrderedMetric(`sum by (detected_level) (count_over_time({app="a"} | unpack | ID="v" [1m]))`, true); ok && plan.parsedValueFilters() != nil {
		t.Fatal("an unpack plan is restricted")
	}
	plan := &orderedJSONMetricPlan{stages: []orderedJSONStage{{parser: true, jsonField: "ID"}, {filter: &translator.DropCondition{Field: "ID", Op: "=", Value: "v"}}}}
	if plan.parsedValueFilters() != nil {
		t.Fatal("a projected JSON key is restricted")
	}
}

// Loki's own labels, recorded: over the lines of TestUnwrapParsersMatchRecordedLoki (keys sanitized from dots,
// dashes, digits and non-ASCII letters; values with quotes, \u escapes, spaces, U+FFFD, invalid UTF-8, `=`, arrays,
// nulls, nested objects, broken JSON and unclosed quotes) every label Loki's `| logfmt` or `| json` gives a line, with
// a value a restriction covers, is a label whose filter's restriction keeps the line.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionKeepsRecordedLokiLabels(t *testing.T) {
	r := rand.New(rand.NewSource(20261116))
	stream := map[string]string{"app": "x"}
	var cases []oraclerun.ProcessCase
	for _, parser := range []string{"logfmt", "json", "unpack", `regexp "v=(?P<v>[^ ]*)"`} {
		kind := strings.Fields(parser)[0]
		for i, line := range unwrapParserLines(kind, r, 150) {
			c := oraclerun.ProcessCase{ID: fmt.Sprintf("%s/%d", kind, i), Query: `{app="x"} | ` + parser, Labels: stream, Line: line}
			if i%3 == 0 {
				c.Metadata = map[string]string{"meta": "m", "v": "7"}
			}
			cases = append(cases, c)
		}
	}
	answers := lokiProcessAnswers(t, "unwrap_parsers", cases)
	p := newRestrictionProxy(t, "http://127.0.0.1:1", 0)
	checked := map[string]int{}
	for i, c := range cases {
		parser := strings.TrimPrefix(c.Query, `{app="x"} | `)
		if parser != "logfmt" && parser != "json" {
			continue
		}
		values := map[string]string{"_msg": c.Line, "app": "x", "_stream": `{app="x"}`}
		for k, v := range c.Metadata {
			values[k] = v
		}
		for label, value := range answers[i].Labels {
			plan, ok := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="x"} | ` + parser + ` | ` + label + `=` + strconv.Quote(value) + ` [1m]))`)
			if !ok {
				continue
			}
			restriction := p.parsedValueRestriction(p.labelTranslator, plan)
			if restriction == nil {
				continue
			}
			checked[parser]++
			if !fakeLogsQLMatch(t, strings.TrimPrefix(restriction.pipe, " | filter "), values) {
				t.Fatalf("%s: Loki gives %q the label %s=%q, which the restriction %s leaves out", c.ID, c.Line, label, value, restriction.pipe)
			}
		}
	}
	if checked["logfmt"] < 50 || checked["json"] < 50 {
		t.Fatalf("too few recorded labels checked: %v", checked)
	}
	t.Logf("recorded Loki labels checked against their restriction: %v", checked)
}

// A restricted query longer than VictoriaLogs' query length limit is not sent: the request reads the full rows.
func TestParsedValueRestrictionTooLongReadsFullRows(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	b := newRestrictionBackend(t, restrictionRows(s0, 100, "logfmt"))
	p := newRestrictionProxy(t, b.url, 0)
	plan, _ := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="vvv" [1m]))`)
	r := p.parsedValueRestriction(p.labelTranslator, plan)
	long := strings.Repeat("x", vlDefaultMaxQueryLen)
	reader, _ := p.newOrderedJSONRowReader()
	if _, done, err := p.readRestrictedOrderedJSONRows(context.Background(), plan, r, reader, long, long, start.Add(-plan.window), start, end, time.Minute); done || err != nil {
		t.Fatalf("done %v err %v, want the full read", done, err)
	}
	if b.rawReads != 0 {
		t.Fatalf("a query over the length limit was sent")
	}
}

// The row limit and the byte limit bound one read, not the evaluation (time_chunks_rows.go): when the restricted read
// is not proven (the window holds a stored spelling of the label that it does not cover) the request reads the full
// rows after it, each read within the budget, and answers what the full read alone answers. A budget below the full
// read splits it into time chunks, with the same answer.
// conformance: semantics/parsed-value-restriction, semantics/bounded-raw-row-evaluator
func TestParsedValueRestrictionFallbackKeepsReadBudgetPerRead(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	plan, _ := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID_="vvv" [1m]))`)
	rows := restrictionRows(s0, 200, "logfmt")
	for i := 5; i < len(rows); i += 50 {
		rows[i].vl, rows[i].loki = map[string]string{"ID.": "vvv"}, map[string]string{"ID_": "vvv"}
	}
	answer := func(p *Proxy) []byte {
		t.Helper()
		series, err := p.collectOrderedJSONMetric(context.Background(), plan, start, end, time.Minute)
		if err != nil {
			t.Fatalf("collect: %v", err)
		}
		body, err := buildOrderedJSONMetric(context.Background(), plan, series, start, end, time.Minute, true, 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		return body
	}
	for _, budget := range []string{"rows", "bytes"} {
		for _, share := range []int{1, 3} {
			t.Run(budget+"/"+strconv.Itoa(share), func(t *testing.T) {
				b := newRestrictionBackend(t, rows)
				p := newRestrictionProxy(t, b.url, 0)
				full, err := fullReadSeries(t, p, plan, start, end, time.Minute)
				if err != nil || b.rawReads != 1 {
					t.Fatalf("full read: %v, reads %d", err, b.rawReads)
				}
				want, err := buildOrderedJSONMetric(context.Background(), plan, full, start, end, time.Minute, true, 1<<30)
				if err != nil {
					t.Fatal(err)
				}
				// The budget the full read alone takes, or a third of it.
				switch budget {
				case "rows":
					p.rangeMetricRowLimit = len(rows) / share
				case "bytes":
					p.orderedJSONMaxBytes = b.rawBytes / int64(share)
				}
				b.reset()
				if got := answer(p); !bytes.Equal(got, want) {
					t.Fatalf("answer %s, want %s", got, want)
				}
				if b.rawReads < 2 || share > 1 && b.rawReads < 4 {
					t.Fatalf("raw reads %d, want the restricted read, then the full read (in chunks below its budget)", b.rawReads)
				}
			})
		}
	}
}

// A restriction that was not proven for a selector and its labels is remembered (the field names cache's TTL, per
// tenant and auth scope): the next request over the same selector reads the full rows at once, with no restricted
// read and no listing, whatever its window or value. A stored spelling the listing teaches as an alias of the label
// (LearnFieldAliases) joins the restriction's stored names, so the request after it is restricted again, and proven.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionRemembersUnproven(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	type request struct {
		value           string
		start           time.Time
		reads, listings int
		outcome         string
	}
	for _, tc := range []struct {
		name       string
		fieldNames func(w http.ResponseWriter)
		requests   []request
	}{
		{"listing fails", func(w http.ResponseWriter) { http.Error(w, "unavailable", http.StatusServiceUnavailable) }, []request{
			{"vvv", start, 2, 1, "uncovered"}, // the restricted read, the failed listing, the full read
			{"vvv", start, 1, 0, "unproven_cached"},
			{"other1", start.Add(time.Minute), 1, 0, "unproven_cached"},
		}},
		{"sanitized spelling learned", nil, []request{
			{"vvv", start, 2, 1, "uncovered"},  // the listing finds ID., not covered: the full read
			{"vvv", start, 1, 0, "restricted"}, // ID. is now an alias of ID_: restricted, proven by the cached listing
			{"other1", start.Add(time.Minute), 1, 1, "restricted"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := restrictionRows(s0, 2000, "logfmt")
			for i := 5; i < len(rows); i += 50 {
				rows[i].vl, rows[i].loki = map[string]string{"ID.": "vvv"}, map[string]string{"ID_": "vvv"}
			}
			b := newRestrictionBackend(t, rows)
			b.fieldNames = tc.fieldNames
			p := newRestrictionProxy(t, b.url, 0)
			for i, rq := range tc.requests {
				// Loki renames a stored ID. to ID_ at ingest: the filter on ID_ reads it.
				plan, _ := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID_="` + rq.value + `" [1m]))`)
				want, wantErr := fullReadSeries(t, p, plan, rq.start, end, time.Minute)
				b.reset()
				got, outcome, err := collectRestricted(t, p, plan, rq.start, end)
				if g, w := seriesBody(t, plan, got, err, rq.start, end, time.Minute), seriesBody(t, plan, want, wantErr, rq.start, end, time.Minute); g != w {
					t.Fatalf("request %d: answer differs from the full read\n got: %s\nwant: %s", i, g, w)
				}
				if b.rawReads != rq.reads || len(b.listings) != rq.listings || outcome != rq.outcome {
					t.Fatalf("request %d: raw reads %d, listings %d, outcome %q; want %d, %d, %q", i, b.rawReads, len(b.listings), outcome, rq.reads, rq.listings, rq.outcome)
				}
			}
		})
	}
}

// The listing that proves a restriction is the label routes' cached field names listing: a second request over the
// same selector and settled window (another value, another aggregation) lists nothing, while a window that reaches
// the inventory's unsealed edge is listed again after its read.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionReusesCachedListing(t *testing.T) {
	for _, tc := range []struct {
		name     string
		s0       time.Time
		listings int // listings of the second request
	}{
		{"settled window", time.Unix(1700000400, 0).UTC(), 0},
		{"window at the unsealed edge", time.Now().Add(-5 * time.Minute).Truncate(time.Second).UTC(), 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start, end := tc.s0.Add(time.Minute), tc.s0.Add(5*time.Minute)
			b := newRestrictionBackend(t, restrictionRows(tc.s0, 200, "logfmt"))
			p := newRestrictionProxy(t, b.url, 0)
			for i, query := range []string{
				`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="vvv" [1m]))`,
				`sum by (level, detected_level) (count_over_time({app="a"} | logfmt | ID="other3" | drop __error__, __error_details__ [1m]))`,
			} {
				plan, _ := compileOrderedJSONMetric(query)
				want, wantErr := fullReadSeries(t, p, plan, start, end, time.Minute)
				b.reset()
				got, err := p.collectOrderedJSONMetric(context.Background(), plan, start, end, time.Minute)
				if g, w := seriesBody(t, plan, got, err, start, end, time.Minute), seriesBody(t, plan, want, wantErr, start, end, time.Minute); g != w {
					t.Fatalf("request %d: answer differs from the full read\n got: %s\nwant: %s", i, g, w)
				}
				listings := 1
				if i == 1 {
					listings = tc.listings
				}
				if b.rawReads != 1 || len(b.listings) != listings {
					t.Fatalf("request %d: raw reads %d, listings %d; want 1, %d", i, b.rawReads, len(b.listings), listings)
				}
			}
		})
	}
}

// A restricted text VictoriaLogs refuses (its query length limit, lower than the default) is read as without the
// restriction, with the same answer; the limit the refusal names is learned, so the next request does not send a
// restricted text over it.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionRefusalReadsFullRows(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	b := newRestrictionBackend(t, restrictionRows(s0, 200, "logfmt"))
	b.refuse = true
	p := newRestrictionProxy(t, b.url, 0)
	p.vlRefusalPrediction = true
	for i, value := range []string{"vvv", "other2"} {
		plan, _ := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="` + value + `" [1m]))`)
		b.refuse = false
		want, wantErr := fullReadSeries(t, p, plan, start, end, time.Minute)
		b.refuse = true
		b.reset()
		got, outcome, err := collectRestricted(t, p, plan, start, end)
		if g, w := seriesBody(t, plan, got, err, start, end, time.Minute), seriesBody(t, plan, want, wantErr, start, end, time.Minute); g != w {
			t.Fatalf("request %d: answer differs from the full read\n got: %s\nwant: %s", i, g, w)
		}
		if reads, o := []int{2, 1}[i], []string{"refused", "too_long"}[i]; b.rawReads != reads || len(b.listings) != 0 || outcome != o {
			t.Fatalf("request %d: raw reads %d, listings %d, outcome %q; want %d, 0, %q", i, b.rawReads, len(b.listings), outcome, reads, o)
		}
	}
	if p.vlQueryLenLimit() != 64 {
		t.Fatalf("learned query length limit %d, want 64", p.vlQueryLenLimit())
	}
}

// restrictionOutcomes are the outcomes noteRestriction records.
var restrictionOutcomes = []string{"restricted", "placeholders_kept", "uncovered", "refused", "too_long", "unproven_cached", "failed"}

// collectRestricted runs collectOrderedJSONMetric with a request telemetry and returns its series, the outcome its
// parsed value restriction recorded (noteRestriction; "" when none) and its error.
func collectRestricted(t *testing.T, p *Proxy, plan *orderedJSONMetricPlan, start, end time.Time) (map[string]manualSeriesSamples, string, error) {
	t.Helper()
	rt := newRequestTelemetry()
	ctx := context.WithValue(context.Background(), requestTelemetryKey, rt)
	series, err := p.collectOrderedJSONMetric(ctx, plan, start, end, time.Minute)
	rt.mu.Lock()
	defer rt.mu.Unlock()
	outcome := ""
	for _, o := range restrictionOutcomes {
		if n := rt.internalOpsByType[internalOperationBreakdownKey("parsed_value_restriction", o)]; n > 0 {
			if outcome != "" || n != 1 {
				t.Fatalf("more than one restriction outcome: %s, %s x%d", outcome, o, n)
			}
			outcome = o
		}
	}
	return series, outcome, err
}

// The VictoriaLogs calls of the listing that proves a restriction, with the metadata inventory on (the default): one
// field_names call per window, never one per inventory bucket. A settled window's listing is cached (another value or
// aggregation over the same selector and window lists nothing); a window that reaches the unsealed edge is listed
// after every read.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionListingCalls(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	for _, window := range []time.Duration{time.Hour, 6 * time.Hour, 24 * time.Hour} {
		t.Run(window.String(), func(t *testing.T) {
			s0 := now.Add(-window - 10*time.Minute)
			var rows []pushdownRow
			for i, at := 0, s0; at.Before(now); i, at = i+1, at.Add(window/400) {
				rows = append(rows, pushdownRow{ts: at, stream: map[string]string{"app": "a"}, msg: fmt.Sprintf(`level=info ID=%s msg="q \"x\" %d"`, []string{"vvv", "other"}[i%2], i)})
			}
			b := newRestrictionBackend(t, rows)
			p, err := New(Config{BackendURL: b.url, Cache: cache.New(time.Hour, 100000), LogLevel: "error", BackendCompression: "gzip"})
			if err != nil {
				t.Fatal(err)
			}
			if !p.metadataInventoryEnabled() {
				t.Fatal("the metadata inventory is off")
			}
			p.storeBackendVersion("v1.50.0", "v1.50.0")
			p.labelTranslator = NewLabelTranslator(LabelStyleUnderscores, nil)
			// The adaptive metadata-scan limiter (-backend-metadata-scan-*), reading an idle VictoriaLogs.
			p.metadataScanLimiter = newMetadataScanLimiter(2, 1, time.Second, 0.4, 1.5, func(context.Context) backendSignals {
				return backendSignals{inUse: gib, available: 8 * gib, memOK: true, selectCapacity: 8, concOK: true, at: time.Now()}
			})
			var jitterMu sync.Mutex
			jitters := 0
			p.metadataScanLimiter.jitter = func() time.Duration {
				jitterMu.Lock()
				defer jitterMu.Unlock()
				jitters++
				return 0
			}
			listings := func(value string, start, end time.Time) int {
				t.Helper()
				plan, _ := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | logfmt | ID="` + value + `" [1m]))`)
				b.reset()
				if _, outcome, err := collectRestricted(t, p, plan, start, end); err != nil || outcome != "restricted" {
					t.Fatalf("%v %q", err, outcome)
				}
				return len(b.listings)
			}
			settledEnd := now.Add(-5 * time.Minute)
			for _, step := range []struct {
				name       string
				value      string
				start, end time.Time
				want       int
			}{
				{"settled, cold", "vvv", settledEnd.Add(-window), settledEnd, 1},
				{"settled, another value", "other", settledEnd.Add(-window), settledEnd, 0},
				{"unsealed edge", "vvv", now.Add(-window), now, 1},
				{"unsealed edge, repeat", "other", now.Add(-window), now, 1},
			} {
				if got := listings(step.value, step.start, step.end); got != step.want {
					t.Fatalf("%s: field_names calls %d, want %d", step.name, got, step.want)
				}
			}
			// The listing is bounded by its caller (one selector, the request's window): admitted at once, never
			// after the admission jitter of a listing class nobody has measured (up to 250 ms on a fresh replica).
			jitterMu.Lock()
			defer jitterMu.Unlock()
			if jitters != 0 {
				t.Fatalf("the restriction's listings waited for the admission jitter %d times", jitters)
			}
		})
	}
}

// A row the restriction leaves out is one the filter drops: a JSON line longer than the evaluator reads (1 MiB,
// errOrderedJSONComplexity) failed the full read with the proxy's own error, where Loki parses the line, finds no
// ID="vvv" and answers; the restricted read never reads that row and answers what Loki does.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionSkipsRowsOverEvaluatorBounds(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
	rows := restrictionRows(s0, 200, "json")
	rows[17].msg = `{"level":"info","pad":"` + strings.Repeat("x", 1<<20) + `"}`
	b := newRestrictionBackend(t, rows)
	p := newRestrictionProxy(t, b.url, 0)
	plan, _ := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="a"} | json | ID="vvv" [1m]))`)
	_, fullErr := fullReadSeries(t, p, plan, start, end, time.Minute)
	if !errors.Is(fullErr, errOrderedJSONComplexity) {
		t.Fatalf("the full read must fail on the deep line: %v", fullErr)
	}
	status, _, text := lokiClientError(context.Background(), fullErr)
	got, outcome, err := collectRestricted(t, p, plan, start, end)
	if err != nil || outcome != "restricted" || len(got) == 0 {
		t.Fatalf("restricted read: %v %q %d series", err, outcome, len(got))
	}
	t.Logf("full read: %d %s; restricted read: 200 with %d series", status, text, len(got))
}
