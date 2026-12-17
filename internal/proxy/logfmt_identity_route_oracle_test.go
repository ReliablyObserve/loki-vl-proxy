package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// logfmtRouteStream is one stream of the identity route's oracle: its app label and its lines, each with the
// detected_level Loki's ingest stores beside it ("" leaves the row without one on both sides: Loki's series then has
// none, and VictoriaLogs' level chain derives it).
type logfmtRouteStream struct {
	app   string
	lines []logfmtRouteLine
}

type logfmtRouteLine struct {
	ts    int64
	line  string
	level string
}

// logfmtRouteStreams are the oracle's data: lines the screen leaves clean and lines it marks, written into the same
// series; lines on the bucket edges of every step; a key named __error__ (Loki's pipeline error); and more distinct
// key sets than Loki's series limit, and more groups the proxy marks than one exact read names.
func logfmtRouteStreams() []logfmtRouteStream {
	mixed := []string{
		`level=info a=1 b=2`, `level=info a=1  b=2`, `level=error a=1 b=2 a=3`, `level=error a=1 b=2`,
		`msg="x y" k=v=w`, `app=other x=1`, `detected_level=bad c=1`, `hello world`, `u="http://h/p?a=1" n=1`,
		`level=info msg="say \"hi\"" a=1`, `level=warn 1k=2 a.b=3`, `a=1 a=`, "level=info\ta=1 b=2",
	}
	levels := []string{"info", "info", "error", "error", "unknown", "unknown", "unknown", "unknown", "unknown", "info", "warn", "unknown", "info"}
	var a logfmtRouteStream
	a.app = "lfa"
	for i := range oracleLines {
		a.lines = append(a.lines, logfmtRouteLine{ts: oracleLineTS(i), line: mixed[i%len(mixed)], level: levels[i%len(levels)]})
	}
	// Lines exactly on the edges of the 60 s and 300 s steps, and one nanosecond either side.
	g := logfmtRouteStream{app: "lfg"}
	for k := int64(0); k < 15; k++ {
		edge := (oracleBase - k*60) * 1e9
		g.lines = append(g.lines,
			logfmtRouteLine{ts: edge, line: "k=edge n=" + strconv.FormatInt(k%3, 10), level: "info"},
			logfmtRouteLine{ts: edge - 1, line: "k=before  n=1", level: "info"},
			logfmtRouteLine{ts: edge + 1, line: "k=after n=1", level: "info"})
	}
	e := logfmtRouteStream{app: "lfe"}
	for i := range 20 {
		line := "a=1 b=2"
		if i == 7 {
			line = "__error__=boom a=1"
		}
		e.lines = append(e.lines, logfmtRouteLine{ts: oracleLineTS(i), line: line, level: "info"})
	}
	m := logfmtRouteStream{app: "lfm"}
	for i := range 600 {
		m.lines = append(m.lines, logfmtRouteLine{ts: oracleBase*1e9 - int64(i)*1e9 - 5e8, line: "id=" + strconv.Itoa(i) + " x=1", level: "info"})
	}
	// More groups the proxy marks (two keys Loki names alike) than the capped exact reads name: one read of the window.
	b := logfmtRouteStream{app: "lfb"}
	for i := range 300 {
		b.lines = append(b.lines, logfmtRouteLine{ts: oracleBase*1e9 - int64(i)*2e9 - 7e8, line: "id=" + strconv.Itoa(i) + " a.b=1 a_b=2", level: "info"})
	}
	// Marked groups of long lines (keys Loki names alike, a message of 17 KB): a value too long for the read's filter is
	// read by a prefix the three values share; and one group of clean and screen-marked lines (two spaces) read after
	// the first read.
	long := strings.Repeat("lorem ipsum ", 1400)
	l := logfmtRouteStream{app: "lfl"}
	for i, line := range []string{
		`a.b=1 a_b=2 msg="` + long + `one"`, `a.b=1 a_b=2 msg="` + long + `two"`, `a.b=1 a_b=2 msg="` + long + `three"`,
		`a.b=1 a_b=2 msg="` + long + `one"`, `a.b=1 a_b=2 n=1`, `a.b=1  a_b=2 n=1`, `a.b=1 a_b=2 n=1`, `a.b=1 a_b=2 msg=short`,
	} {
		l.lines = append(l.lines, logfmtRouteLine{ts: oracleLineTS(i * 3), line: line, level: "info"})
	}
	// Screen-marked lines (two spaces) with a key of their own on every line: under the series limit, and over it.
	d := logfmtRouteStream{app: "lfd"}
	for i := range 300 {
		d.lines = append(d.lines, logfmtRouteLine{ts: oracleBase*1e9 - int64(i)*1e9 - 3e8, line: "id=" + strconv.Itoa(i) + "  a=1", level: "info"})
	}
	x := logfmtRouteStream{app: "lfx"}
	for i := range 700 {
		x.lines = append(x.lines, logfmtRouteLine{ts: oracleBase*1e9 - int64(i)*1e9 - 4e8, line: "id=" + strconv.Itoa(i) + "  a=1", level: "info"})
	}
	// The screen's boundaries: lines it reads as clean (`=` inside quoted values, runs of spaces between pairs, trailing
	// spaces) and lines it still marks (`=` in a bare value, a repeated key across two spaces, two spaces inside a
	// quoted value, a quote inside a bare value), in one series.
	q := logfmtRouteStream{app: "lfq"}
	for i, line := range []string{
		`level=info msg="GET /x?a=1&b=2" status=200`, `level=info msg="GET /x?a=1&b=2" status=200 `,
		`level=info  msg="GET /x?a=1&b=2"   status=200`, `level=info msg="k=v=w" status=200`,
		`level=info msg="GET /x?a=1&b=2" status=c=d`, `level=info msg="GET /x?a=1&b=2"  level=warn`,
		`level=info msg="GET  /x?a=1&b=2" status=200`, `level=info msg="GET /x?a=1&b=2" status=2"0`,
		` level=info msg="GET /x?a=1&b=2" status=200`, `level=info msg="x" b=c=d`,
	} {
		for k := range 3 {
			q.lines = append(q.lines, logfmtRouteLine{ts: oracleLineTS(i*3 + k), line: line, level: "info"})
		}
	}
	// Text without pairs: one series, a distinct line each, more distinct lines than the series limit (the line read's
	// bound sends the window to the screened read), and lines that are not UTF-8 (named and counted as Loki reads them).
	pl := logfmtRouteStream{app: "lfp"}
	for i := range 1200 {
		pl.lines = append(pl.lines, logfmtRouteLine{ts: oracleBase*1e9 - int64(i)*1e9 - 6e8, line: "connection " + strconv.Itoa(i*7919%100003) + " closed", level: "info"})
	}
	u := logfmtRouteStream{app: "lfu"}
	for i, line := range []string{"a=\xff b=1", "k\xff=1 c=2", "msg=\"\xfe\xff\" x=1", "a=\xef\xbf\xbd b=2", "a=1 \xc3", "plain \xff text"} {
		for k := range 4 {
			u.lines = append(u.lines, logfmtRouteLine{ts: oracleLineTS(i*4 + k), line: line, level: "info"})
		}
	}
	return []logfmtRouteStream{a, g, e, m, b, l, d, x, q, pl, u}
}

var logfmtRouteQueries = []string{
	`count_over_time({app="lfa"} | logfmt [5m])`,
	`rate({app="lfa"} | logfmt [1m])`,
	`bytes_over_time({app="lfa"} | logfmt [5m])`,
	`bytes_rate({app="lfa"} | logfmt [2m])`,
	`count_over_time({app="lfg"} | logfmt [1m])`,
	`bytes_over_time({app="lfg"} | logfmt [5m])`,
	`count_over_time({app="lfe"} | logfmt [5m])`,
	`count_over_time({app="lfm"} | logfmt [5m])`,
	`count_over_time({app="lfb"} | logfmt [10m])`,
	`count_over_time({app="lfl"} | logfmt [5m])`,
	`bytes_over_time({app="lfl"} | logfmt [5m])`,
	`count_over_time({app="lfa"} | logfmt [5m] offset 2m)`,
	`count_over_time({app="lfd"} | logfmt [5m])`,
	`count_over_time({app="lfq"} | logfmt [5m])`,
	`bytes_over_time({app="lfq"} | logfmt [5m])`,
	`count_over_time({app="lfx"} | logfmt [10m])`,
	`count_over_time({app="lfp"} | logfmt [5m])`,
	`bytes_over_time({app="lfp"} | logfmt [5m])`,
	`count_over_time({app="lfu"} | logfmt [5m])`,
	`bytes_over_time({app="lfu"} | logfmt [5m])`,
	// The json parser over logfmt lines: not the identity's query.
	`count_over_time({app="lfg"} | json [5m])`,
	// The logfmt flags, which the handler text leaves out: --strict answers Loki's pipeline error at the first step
	// that reads a pair it rejects, --keep-empty names a key without a value.
	`count_over_time({app="lfa"} | logfmt --strict [5m])`,
	`count_over_time({app="lfa"} | logfmt --keep-empty [5m])`,
	`bytes_rate({app="lfa"} | logfmt --strict --keep-empty [2m])`,
	`rate({app="lfg"} | logfmt --strict [1m])`,
	`count_over_time({app="lfq"} | logfmt --keep-empty [5m])`,
	`bytes_over_time({app="lfq"} | logfmt --strict [5m])`,
	`count_over_time({app="lfu"} | logfmt --strict [5m])`,
	`count_over_time({app="lfu"} | logfmt --keep-empty [5m])`,
	`count_over_time({app="lfp"} | logfmt --keep-empty [5m])`,
	`count_over_time({app="lfp"} | logfmt --strict [5m])`,
}

// reduceLogfmtRoute is the whole answer: the status and error text, or every series' labels and points (values to
// nine significant digits: the order of a float sum is not the same in two engines).
func reduceLogfmtRoute(status int, body []byte, errText string) string {
	if status != http.StatusOK {
		return oracleError(status, errText)
	}
	var out []string
	for _, s := range oracleSeriesOf(body) {
		names := make([]string, 0, len(s.Metric))
		for k := range s.Metric {
			names = append(names, k)
		}
		sort.Strings(names)
		var b strings.Builder
		for _, k := range names {
			fmt.Fprintf(&b, "%s=%q,", k, s.Metric[k])
		}
		b.WriteString(" =>")
		pts := s.Values
		if s.Value != nil {
			pts = [][]any{s.Value}
		}
		for _, pt := range pts {
			if len(pt) != 2 {
				continue
			}
			v, _ := strconv.ParseFloat(fmt.Sprint(pt[1]), 64)
			if math.Abs(v) < 1e-12 {
				v = 0
			}
			fmt.Fprintf(&b, " %v:%s", pt[0], strconv.FormatFloat(v, 'g', 9, 64))
		}
		out = append(out, b.String())
	}
	sort.Strings(out)
	return "200 " + strings.Join(out, "\n")
}

// TestLogfmtIdentityRouteMatchesLoki holds the identity route (logfmt_identity_route.go) to Loki's engine over the
// same rows on VictoriaLogs v1.49.0 and v1.56.0, instant and at steps under, equal to and above the range: the whole
// answer, with clean and marked lines of one series summed, lines on the bucket edges, a key named __error__ (Loki's
// pipeline error), more key sets than the series limit (Loki's 400), more marked groups than one exact read names,
// more marked groups than the capped reads name (one read of the whole window), marked groups of lines too long for a
// read's filter, screen-marked lines with a key of their own under and over the series limit, lines on both sides
// of the screen's quote and space boundaries, an offset, and a json
// parser over the same lines (not the
// identity's query, answered by the routes after it).
//
// conformance: semantics/ungrouped-logfmt-count-drops-parsed-labels, semantics/logfmt-flags-bare-metric-identity, semantics/logfmt-flags-bare-metric-past-line-bound
func TestLogfmtIdentityRouteMatchesLoki(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("LVP_RUN_ORACLES=1 runs Loki's engine and VictoriaLogs")
	}
	t.Cleanup(querycorpus.PauseRecording())
	set := oraclerun.EngineDataSet{}
	var rows oraclerun.ServeDataSet
	for _, st := range logfmtRouteStreams() {
		es := oraclerun.EngineStream{Labels: map[string]string{"app": st.app, "service_name": st.app}}
		stream := [][2]string{{"app", st.app}, {"service_name", st.app}}
		for _, l := range st.lines {
			entry := oraclerun.EngineEntry{TS: l.ts, Line: l.line}
			fields := [][2]string{{"_msg", l.line}}
			if l.level != "" {
				entry.Metadata = map[string]string{detectedLevelLabel: l.level}
				fields = append(fields, [2]string{detectedLevelLabel, l.level})
			}
			es.Entries = append(es.Entries, entry)
			rows.Rows = append(rows.Rows, oraclerun.ServeRow{TS: l.ts, Stream: stream, Fields: fields})
		}
		sort.Slice(es.Entries, func(i, j int) bool { return es.Entries[i].TS < es.Entries[j].TS })
		set.Streams = append(set.Streams, es)
	}
	modes := []string{"instant", "60", "300", "900"}
	id := func(qi int, mode string) string { return strconv.Itoa(qi) + "|" + mode }
	for qi, q := range logfmtRouteQueries {
		for _, mode := range modes {
			set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: id(qi, mode), Instant: mode == "instant", Form: oracleForm(q, mode).Encode()})
		}
	}
	answers, err := oraclerun.LokiEngine(filepath.Join("..", "..", "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
	if err != nil {
		t.Fatal(err)
	}
	strictLines := logfmtRouteStrictLines(t)
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		t.Run(v.version, func(t *testing.T) {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{rows})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Stop()
			front := httptest.NewServer(levelSweepVLFront(v.version, srv.URL))
			defer front.Close()
			same := 0
			reads := map[string]int{}
			for qi, q := range logfmtRouteQueries {
				for _, mode := range modes {
					a := answers[id(qi, mode)]
					want := reduceLogfmtRoute(a.Status, a.Body, a.Error)
					got, read := logfmtRouteProxyRead(t, front.URL, q, mode)
					reads[read]++
					if wantRead := logfmtRouteWantRead(q, mode); read != wantRead {
						t.Errorf("%s %s: read %q, want %q", mode, q, read, wantRead)
					}
					if got != want && !logfmtRouteSameError(got, want, logfmtRouteFirstErrorSeries(q, mode, strictLines)) {
						if reason := logfmtRouteOpen(q, mode); reason != "" {
							t.Logf("%s %s: open (%s)", mode, q, reason)
							continue
						}
						t.Errorf("%s %s:\n got %s\nLoki %s", mode, q, got, want)
						continue
					}
					if reason := logfmtRouteOpen(q, mode); reason != "" {
						t.Errorf("%s %s is listed open (%s) but matches Loki: drop it from logfmtRouteOpen", mode, q, reason)
					}
					same++
				}
			}
			t.Logf("%d of %d answers equal to Loki's; reads %v", same, len(logfmtRouteQueries)*len(modes), reads)
		})
	}
}

// logfmtRouteStrictLine is a line of a stream the oracle reads with --strict, with the labels Loki's pipeline gives it
// (test/oracle/loki process): the stream's, the line's detected_level, the parsed keys, __error__ when it rejects one.
type logfmtRouteStrictLine struct {
	app    string
	ts     int64
	labels map[string]string
}

// logfmtRouteStrictLines reads every line of the oracle's streams with each --strict query's parser stage.
func logfmtRouteStrictLines(t *testing.T) map[string][]logfmtRouteStrictLine {
	t.Helper()
	type at struct {
		stage string
		app   string
		ts    int64
	}
	var cases []oraclerun.ProcessCase
	var where []at
	for _, q := range logfmtRouteQueries {
		if !strings.Contains(q, "--strict") {
			continue
		}
		stage := logfmtRouteStage(q)
		for _, st := range logfmtRouteStreams() {
			if !strings.Contains(q, `"`+st.app+`"`) {
				continue
			}
			for _, l := range st.lines {
				meta := map[string]string{}
				if l.level != "" {
					meta[detectedLevelLabel] = l.level
				}
				cases = append(cases, oraclerun.ProcessCase{ID: strconv.Itoa(len(cases)), Query: `{app="` + st.app + `"} ` + stage,
					Labels: map[string]string{"app": st.app, "service_name": st.app}, Line: l.line, Metadata: meta})
				where = append(where, at{stage, st.app, l.ts})
			}
		}
	}
	answers, err := oraclerun.LokiProcess(filepath.Join("..", "..", "test", "oracle", "loki"), cases)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string][]logfmtRouteStrictLine{}
	for i, a := range answers {
		labels := map[string]string{}
		for k, v := range cases[i].Metadata {
			labels[k] = v
		}
		for k, v := range a.Labels {
			labels[k] = v
		}
		out[where[i].stage] = append(out[where[i].stage], logfmtRouteStrictLine{app: where[i].app, ts: where[i].ts, labels: labels})
	}
	return out
}

// logfmtRouteStage is the parser stage of an oracle query, flags included.
func logfmtRouteStage(q string) string {
	from := strings.Index(q, "| logfmt")
	return q[from:strings.LastIndex(q, " [")]
}

// logfmtRouteFirstErrorSeries is the series Loki may name in the pipeline error of a --strict query in mode: the
// labels of every line its parser rejects that the first step reading such a line reads (Loki fails at that step,
// naming any one of them: the order it reads a step's series in is not fixed). nil for a query without --strict.
func logfmtRouteFirstErrorSeries(q, mode string, lines map[string][]logfmtRouteStrictLine) []map[string]string {
	if !strings.Contains(q, "--strict") {
		return nil
	}
	open := strings.LastIndex(q, "[")
	rng, err := time.ParseDuration(q[open+1 : strings.Index(q[open:], "]")+open])
	if err != nil {
		return nil
	}
	steps := []int64{oracleBase}
	if mode != "instant" {
		step, _ := strconv.ParseInt(mode, 10, 64)
		steps = nil
		for ts := oracleBase - 900; ts <= oracleBase; ts += step {
			steps = append(steps, ts)
		}
	}
	for _, step := range steps {
		end := step * 1e9
		var set []map[string]string
		for _, l := range lines[logfmtRouteStage(q)] {
			if strings.Contains(q, `"`+l.app+`"`) && l.labels[errorLabel] != "" && l.ts > end-int64(rng) && l.ts <= end {
				set = append(set, l.labels)
			}
		}
		if set != nil {
			return set
		}
	}
	return nil
}

// logfmtRouteSameError reports two pipeline error answers of a --strict query that read alike but for the series they
// name, each a series of set (logfmtRouteFirstErrorSeries).
func logfmtRouteSameError(got, want string, set []map[string]string) bool {
	const prefix = "pipeline error: 'LogfmtParserErr' for series: '"
	if set == nil || !strings.Contains(got, prefix) || !strings.Contains(want, prefix) {
		return false
	}
	split := func(answer string) (string, map[string]string) {
		at := strings.Index(answer, prefix) + len(prefix)
		end := strings.Index(answer[at:], "}'") + at + 1
		return answer[:at] + answer[end:], parseLogfmtRouteLabels(answer[at:end])
	}
	in := func(m map[string]string) bool {
		for _, s := range set {
			if fmt.Sprint(s) == fmt.Sprint(m) {
				return true
			}
		}
		return false
	}
	gotText, gotSeries := split(got)
	wantText, wantSeries := split(want)
	return gotText == wantText && in(gotSeries) && in(wantSeries)
}

// parseLogfmtRouteLabels reads a series as Loki writes it in an error, `{a="x", b="y"}`.
func parseLogfmtRouteLabels(text string) map[string]string {
	out := map[string]string{}
	text = strings.TrimSuffix(strings.TrimPrefix(text, "{"), "}")
	for text != "" {
		eq := strings.Index(text, "=")
		if eq < 0 {
			break
		}
		name := strings.TrimSpace(text[:eq])
		rest := text[eq+1:]
		end := 1
		for end < len(rest) && rest[end] != '"' {
			if rest[end] == '\\' {
				end++
			}
			end++
		}
		value, err := strconv.Unquote(rest[:end+1])
		if err != nil {
			value = rest[1:end]
		}
		out[name] = value
		text = strings.TrimPrefix(strings.TrimPrefix(rest[min(end+1, len(rest)):], ","), " ")
	}
	return out
}

// logfmtRouteOpen is the reason a run of the oracle is held open, "" for a run that must equal Loki. A query written
// with logfmt flags over a window with more distinct lines than the series limit is not the identity route's (only
// the line read reads the flags), and the routes after it read the line without them.
func logfmtRouteOpen(q, mode string) string {
	if strings.Contains(q, `"lfp"`) && strings.Contains(q, "--keep-empty") && (mode == "60" || mode == "300") {
		return "semantics/logfmt-flags-bare-metric-past-line-bound"
	}
	return ""
}

// logfmtRouteWantRead is the identity read that answers q in mode: the line read takes every window of the identity's
// streams but those that hold more distinct lines than the series limit, which the screened read answers: the 1200
// lines of text without pairs read whole by the 60 s and 300 s steps (a 5 m instant window and the 900 s step's read
// hold fewer). The json parser is not the identity's query.
func logfmtRouteWantRead(q, mode string) string {
	switch {
	case strings.Contains(q, "| json"):
		return ""
	case strings.Contains(q, `"lfp"`) && (mode == "60" || mode == "300"):
		return "screened"
	}
	return "line"
}

// logfmtRouteProxyRead is oracleProxyAnswer on the Loki-compatible profile (underscore labels, translated metadata),
// where the identity route serves, with the identity's read that answered: "line" (the line read), "screened" (the
// bound sent the window to the screened read), "" (neither decided: another route answered).
func logfmtRouteProxyRead(t *testing.T, backend, q, mode string) (string, string) {
	t.Helper()
	p, err := New(Config{BackendURL: backend, Cache: cache.New(60*time.Second, 1000), LogLevel: "error", BackendMinVersion: "v1.40.0",
		BackendVersionCheckTimeout: time.Second, LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
		AlignQueriesWithStep: true}) // the deployed default, as Loki's engine aligns
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ValidateBackendVersionCompatibility(context.Background()); err != nil {
		t.Fatal(err)
	}
	target := "/loki/api/v1/query_range?"
	if mode == "instant" {
		target = "/loki/api/v1/query?"
	}
	res := doCompatProxyRequest(p, target+oracleForm(q, mode).Encode(), map[string]string{"X-Scope-OrgID": "0"})
	errText := ""
	if res.Code != http.StatusOK {
		var e struct {
			Error   string `json:"error"`
			Message string `json:"message"`
		}
		if json.Unmarshal(res.Body.Bytes(), &e) == nil {
			errText = e.Error + e.Message
		} else {
			errText = res.Body.String()
		}
	}
	read := ""
	for _, outcome := range []string{"line", "screened", "bound_failed", "unbounded"} {
		if internalOperationCount(p, logfmtIdentityLineOp, outcome) > 0 {
			if read != "" {
				read += "+"
			}
			read += outcome
		}
	}
	return reduceLogfmtRoute(res.Code, res.Body.Bytes(), errText), read
}
