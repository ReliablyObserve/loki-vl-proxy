package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// The parsed value restriction with -json-line-fields-as-line-keys (ordered_json_value_restriction.go). The flag
// runs in the Loki-compatible profile (label style underscores, translated metadata fields). Before the fix the
// restriction did not apply with the flag on: a logs volume of a large selector read every row of the selector
// and failed at the decoded-body cap with Loki's ResourceExhausted error.

// volumeID is an invented value of the shape of a 32-byte hex identifier: 66 characters, 0x first.
const volumeID = "0x5a17c0de4b9e2f8137a6d0c4e95b28f7a3c1d6e04f9b72a8c5d3e1f60b4a9c27"

// volumeShapes are the logs volume query Grafana Explore sends for a `| logfmt | ID = `v“ query (a backtick
// string, spaces around =, the range equal to the step) and the form with the error labels dropped.
func volumeShapes(step time.Duration) []string {
	r := strconv.Itoa(int(step.Seconds())) + "s"
	return []string{
		"sum by (level, detected_level) (count_over_time({k8s_cluster_name=\"cluster-a\"} | logfmt | ID = `" + volumeID + "` [" + r + "]))",
		"sum by (level, detected_level) (count_over_time({k8s_cluster_name=\"cluster-a\"} | logfmt | ID = `" + volumeID + "` | drop __error__, __error_details__ [" + r + "]))",
	}
}

var volumeSteps = []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute}

// volumeRows are 3h20m of logfmt lines, one every 10 s, in one stream stored as k8s.cluster.name. One line in forty
// holds ID=volumeID, the others another hex value. Every line holds an escaped quote, which Loki and VictoriaLogs
// read differently, so the volume goes to the raw-row evaluator. lokiNames spells the stream label as Loki holds it
// and adds detected_level as structured metadata, as Loki stores it at ingestion.
func volumeRows(s0 time.Time, lokiNames bool) []pushdownRow {
	const n = 1200
	rows := make([]pushdownRow, 0, n)
	for i := 0; i < n; i++ {
		id := "0x" + strings.Repeat(strconv.Itoa(i%7), 64)
		if i%40 == 0 {
			id = volumeID
		}
		level := []string{"info", "warn", "error"}[i%3]
		row := pushdownRow{
			ts:     s0.Add(time.Duration(i) * 10 * time.Second),
			stream: map[string]string{"k8s.cluster.name": "cluster-a"},
			msg:    fmt.Sprintf(`level=%s ID=%s msg="request \"q\" %d" pad=%s`, level, id, i, strings.Repeat("x", 120)),
		}
		if lokiNames {
			row.stream = map[string]string{"k8s_cluster_name": "cluster-a"}
			row.loki = map[string]string{"detected_level": level}
		}
		rows = append(rows, row)
	}
	return rows
}

// newVolumeProxy is the proxy of the volume tests: decoded backend bodies capped at limit bytes (0 keeps the
// defaults), label style underscores, translated metadata fields, the field mapping k8s.cluster.name ->
// k8s_cluster_name, 1h query range windows and -json-line-fields-as-line-keys as lineKeys.
func newVolumeProxy(t testing.TB, backendURL string, limit int, lineKeys bool) *Proxy {
	t.Helper()
	if limit > 0 {
		decodedBackendBodyFloorOverride.Store(int64(limit))
		t.Cleanup(func() { decodedBackendBodyFloorOverride.Store(0) })
	}
	p, err := New(Config{
		BackendURL: backendURL, Cache: cache.NewDisabled(), LogLevel: "error", BackendCompression: "gzip",
		MetadataInventoryParallelism: -1,
		LabelStyle:                   LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
		FieldMappings:              []FieldMapping{{VLField: "k8s.cluster.name", LokiLabel: "k8s_cluster_name"}},
		QueryRangeWindowingEnabled: true, QueryRangeSplitInterval: time.Hour,
		JSONLineFieldsAsLineKeys: lineKeys,
		ExecutionLimits:          ExecutionLimitsConfig{BackendMaxBufferedResponseBytes: limit},
	})
	if err != nil {
		t.Fatal(err)
	}
	p.storeBackendVersion("v1.54.0", "v1.54.0")
	if p.jsonLineKeysActive() != lineKeys {
		t.Fatalf("line keys active %v, want %v", p.jsonLineKeysActive(), lineKeys)
	}
	return p
}

// runVolumeQuery sends a query_range request through handleQueryRange and returns its status, its matrix (nil when
// it failed), its body when it failed, and the outcome its parsed value restriction recorded ("" when none).
func runVolumeQuery(t *testing.T, p *Proxy, query string, start, end time.Time, step time.Duration) (int, map[string]map[int64]string, string, string) {
	t.Helper()
	params := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {strconv.FormatFloat(step.Seconds(), 'f', -1, 64)}}
	rt := newRequestTelemetry()
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+params.Encode(), nil)
	req = req.WithContext(context.WithValue(req.Context(), requestTelemetryKey, rt))
	rec := httptest.NewRecorder()
	p.handleQueryRange(rec, req)
	rt.mu.Lock()
	outcome := ""
	for _, o := range restrictionOutcomes {
		if rt.internalOpsByType[internalOperationBreakdownKey("parsed_value_restriction", o)] > 0 {
			outcome += o
		}
	}
	rt.mu.Unlock()
	if rec.Code != http.StatusOK {
		return rec.Code, nil, rec.Body.String(), outcome
	}
	return rec.Code, decodeExtractedMatrix(t, rec.Body.Bytes()), "", outcome
}

// rowsLetThrough returns the indexes of the rows a raw read's text selects, with the fake VictoriaLogs' semantics:
// its selector and its filter pipe. It reads what the restriction keeps, not how the text spells it.
func rowsLetThrough(t *testing.T, b *restrictionBackend, query string, rows []pushdownRow) []int {
	t.Helper()
	parts := splitLogsQLPipes(query)
	filter := ""
	for _, part := range parts[1:] {
		if f, ok := strings.CutPrefix(part, "filter "); ok {
			filter = f
		}
	}
	if filter == "" {
		t.Fatalf("raw read %q has no filter pipe", query)
	}
	var kept []int
	for i, row := range rows {
		values := b.fake.values(row)
		if fakeLogsQLMatch(t, parts[0], values) && fakeLogsQLMatch(t, filter, values) {
			kept = append(kept, i)
		}
	}
	return kept
}

// A logs volume over a selector whose rows exceed the decoded-body cap, with -json-line-fields-as-line-keys on:
// before the fix the restriction did not apply, the raw read took every row of the selector and the request failed
// with Loki's 500 ResourceExhausted. Now the read is restricted to the rows that hold the value, it stays under the
// cap, a placeholder row still passes the filter (after `| logfmt` the restriction keeps every placeholder row, so
// the outcome is placeholders_kept), and the answer equals the proxy's raw evaluator over every row. The test reads
// which rows the filter lets through, not its text, so a narrower escape clause keeps it green.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionLineKeysLargeSelector(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(10*time.Minute), s0.Add(10*time.Minute+3*time.Hour)
	const limit = 32 << 10
	rows := volumeRows(s0, false)
	var wantKept []int
	for i := range rows {
		if i%40 == 0 {
			wantKept = append(wantKept, i)
		}
	}
	probe := []pushdownRow{{ts: s0, stream: map[string]string{"k8s.cluster.name": "cluster-a"}, msg: vlDefaultMsgValue, vl: map[string]string{"note": "x"}}}
	for _, step := range volumeSteps {
		for _, query := range volumeShapes(step) {
			t.Run(step.String()+"/"+query, func(t *testing.T) {
				b := newRestrictionBackend(t, rows)
				p := newVolumeProxy(t, b.url, limit, true)
				plan, ok := compileOrderedJSONMetric(query)
				if !ok {
					t.Fatal("not an ordered metric plan")
				}
				want := lokiPushdownReference(t, plan, rows, start.Truncate(step), end.Truncate(step), step)
				code, got, body, outcome := runVolumeQuery(t, p, query, start.Truncate(step), end.Truncate(step), step)
				if code != http.StatusOK {
					t.Fatalf("status %d: %s (restriction outcome %q)", code, body, outcome)
				}
				if outcome != "placeholders_kept" {
					t.Fatalf("restriction outcome %q, want placeholders_kept (`| logfmt` keeps every placeholder row)", outcome)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("answer differs from the full read's evaluator\n got: %v\nwant: %v", got, want)
				}
				b.fake.mu.Lock()
				raws := append([]fakeRawQuery(nil), b.fake.rawQueries...)
				b.fake.mu.Unlock()
				if len(raws) != 1 {
					t.Fatalf("raw reads %d, want 1", len(raws))
				}
				if kept := rowsLetThrough(t, b, raws[0].query, rows); !slices.Equal(kept, wantKept) {
					t.Fatalf("raw read %s lets %d rows through, want the %d rows that hold the value", raws[0].query, len(kept), len(wantKept))
				}
				if kept := rowsLetThrough(t, b, raws[0].query, probe); len(kept) != 1 {
					t.Fatalf("raw read %s leaves a placeholder row out after `| logfmt`", raws[0].query)
				}
				if b.rawBytes > limit {
					t.Fatalf("restricted read decoded %d bytes, above the %d cap", b.rawBytes, limit)
				}
			})
		}
	}
}

// placeholderVolumeRows are 3h20m of rows, one every 10 s, in one stream stored as k8s.cluster.name, stored as a
// JSON line pushed without its line: _msg is VictoriaLogs' placeholder and the keys are fields. One row in forty
// holds error_name=value. One row in share (0: none) has a stored _msg instead, a JSON line holding the same keys.
func placeholderVolumeRows(s0 time.Time, value string, share int) []pushdownRow {
	const n = 1200
	rows := make([]pushdownRow, 0, n)
	for i := 0; i < n; i++ {
		name := "OtherError" + strconv.Itoa(i%7)
		if i%40 == 0 {
			name = value
		}
		fields := map[string]string{"level": []string{"info", "warn", "error"}[i%3], "error_name": name, "msg": "request " + strconv.Itoa(i), "pad": strings.Repeat("x", 120)}
		row := pushdownRow{ts: s0.Add(time.Duration(i) * 10 * time.Second), stream: map[string]string{"k8s.cluster.name": "cluster-a"}, msg: vlDefaultMsgValue, vl: fields}
		if share > 0 && i%share == 5 {
			row.msg, row.vl = fmt.Sprintf(`{"error":{"name":%q},"level":%q,"msg":%q,"pad":%q}`, fields["error_name"], fields["level"], fields["msg"], fields["pad"]), nil
		}
		rows = append(rows, row)
	}
	return rows
}

// A logs volume of `| json | error_name="v"` over a selector of placeholder rows (all of them, or nine in ten), with
// -json-line-fields-as-line-keys on and a decoded-body cap the full read passes: the restriction keeps only the
// placeholder rows whose field error_name is v, so the read stays under the cap, the outcome is restricted, and the
// answer equals the full read's.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionLineKeysPlaceholderVolume(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(10*time.Minute), s0.Add(10*time.Minute+3*time.Hour)
	const limit = 32 << 10
	const value = "TimeoutError"
	for _, share := range []int{0, 10} {
		rows := placeholderVolumeRows(s0, value, share)
		for _, query := range []string{
			`sum by (level, detected_level) (count_over_time({k8s_cluster_name="cluster-a"} | json | error_name="` + value + `" [60s]))`,
			`sum by (level, detected_level) (count_over_time({k8s_cluster_name="cluster-a"} | json | error_name="` + value + `" | drop __error__, __error_details__ [60s]))`,
		} {
			t.Run(fmt.Sprintf("share=%d/%s", share, query), func(t *testing.T) {
				b := newRestrictionBackend(t, rows)
				p := newVolumeProxy(t, b.url, limit, true)
				code, _, body, outcome := runVolumeQuery(t, p, query, start, end, time.Minute)
				if code != http.StatusOK {
					t.Fatalf("status %d: %s (restriction outcome %q)", code, body, outcome)
				}
				b.fake.mu.Lock()
				rawReads := len(b.fake.rawQueries)
				b.fake.mu.Unlock()
				if outcome == "" && rawReads == 0 {
					return // answered from stats buckets: no raw read to restrict
				}
				if outcome != "restricted" {
					t.Fatalf("restriction outcome %q, want restricted", outcome)
				}
				if b.rawBytes > limit {
					t.Fatalf("restricted read decoded %d bytes, above the %d cap", b.rawBytes, limit)
				}
				b.fake.mu.Lock()
				raws := append([]fakeRawQuery(nil), b.fake.rawQueries...)
				b.fake.mu.Unlock()
				if len(raws) != 1 {
					t.Fatalf("raw reads %d, want 1", len(raws))
				}
				for _, i := range rowsLetThrough(t, b, raws[0].query, rows) {
					if rows[i].msg == vlDefaultMsgValue && rows[i].vl["error_name"] != value {
						t.Fatalf("raw read %s keeps placeholder row %d, whose error_name is %q", raws[0].query, i, rows[i].vl["error_name"])
					}
				}
				// The answer equals the full read's, over a proxy of the same settings without the cap.
				plan, ok := compileOrderedJSONMetric(query)
				if !ok {
					t.Fatal("not an ordered metric plan")
				}
				decodedBackendBodyFloorOverride.Store(0)
				p = newVolumeProxy(t, b.url, 0, true)
				b.reset()
				got, gotOutcome, gotErr := collectRestricted(t, p, plan, start, end)
				if gotOutcome != "restricted" {
					t.Fatalf("restriction outcome %q (error %v), want restricted", gotOutcome, gotErr)
				}
				want, wantErr := fullReadSeries(t, p, plan, start, end, time.Minute)
				if g, w := seriesBody(t, plan, got, gotErr, start, end, time.Minute), seriesBody(t, plan, want, wantErr, start, end, time.Minute); g != w {
					t.Fatalf("restricted read differs from the full read\n got: %s\nwant: %s", g, w)
				}
			})
		}
	}
}

// placeholderGridRows are rows whose _msg is VictoriaLogs' placeholder (the built-in one, or custom when custom is
// set): the evaluator reads them against a line rebuilt from their fields when the flag is on. Some fields hold the
// value under the key ID, some hold it as text, some under another key, empty or with spaces around it, and some do
// not hold it; one holds ID as a stream label, one a stream label ID that hides the field ID. sanitized adds a row
// whose key ` ID` the json parser reads as ID, a name the restriction does not list.
func placeholderGridRows(s0 time.Time, v, custom string, sanitized bool) []pushdownRow {
	msg := vlDefaultMsgValue
	if custom != "" {
		msg = custom
	}
	type spec struct {
		fields map[string]string
		stream map[string]string
	}
	specs := []spec{
		{fields: map[string]string{"ID": v, "level": "info"}},
		{fields: map[string]string{"ID": v}},
		{fields: map[string]string{"msg": "ID=" + v}},
		{fields: map[string]string{"note": "x ID=" + v + " y", "level": "warn"}},
		{fields: map[string]string{"payload": `{"ID":` + strconv.Quote(v) + `}`}},
		{fields: map[string]string{"I.D": v}},
		{fields: map[string]string{"ID": "other", "level": "error"}},
		{fields: map[string]string{"level": "warn"}},
		{fields: map[string]string{"ID": " " + v + " "}},
		{fields: map[string]string{"ID": ""}},
		{fields: map[string]string{"level": "info"}, stream: map[string]string{"app": "a", "ID": v}},
		{fields: map[string]string{"ID": v}, stream: map[string]string{"app": "a", "ID": "other"}},
	}
	if sanitized {
		specs = append(specs, spec{fields: map[string]string{" ID": v}})
	}
	var rows []pushdownRow
	for i, s := range specs {
		stream := s.stream
		if stream == nil {
			stream = map[string]string{"app": "a"}
		}
		for j := 0; j < 3; j++ {
			rows = append(rows, pushdownRow{ts: s0.Add(time.Duration(30+i*25+j*7) * time.Second), stream: stream, msg: msg, vl: s.fields})
		}
	}
	return rows
}

// With the flag on, the restricted read answers every query of the grid exactly as the full read, over the grid's
// lines and over placeholder rows whose rebuilt line holds the value or does not. After `| json` the restriction
// leaves out the placeholder rows no listed name gives the value (outcome restricted); after `| logfmt` it keeps every
// placeholder row (outcome placeholders_kept). A key the json parser reads as the label and the restriction does not
// list sends the request to the full read (outcome uncovered).
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionLineKeysMatchesFullRead(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	var compared, restricted, kept, uncovered, placeholderAnswers, placeholdersLeftOut int
	for _, sanitized := range []bool{false, true} {
		for _, custom := range []string{"", "-"} {
			for _, parser := range []string{"logfmt", "json"} {
				for _, v := range []string{"vvv", `a"b`, "tenant-9", volumeID, "x=y"} {
					placeholders := placeholderGridRows(s0, v, custom, sanitized)
					rows := append(restrictionGridRows(s0, parser, v), placeholders...)
					b := newRestrictionBackend(t, rows)
					p := newRestrictionProxy(t, b.url, 0)
					p.metadataFieldMode = MetadataFieldModeTranslated
					p.jsonLineFieldsAsLineKeys = true
					p.backendDefaultMsgValue = custom
					if !p.jsonLineKeysActive() {
						t.Fatal("line keys are not active")
					}
					b.fake.stored = p.labelTranslator.ToVL
					queries := restrictionGridQueries(parser, v)
					queries = append(queries, `sum by (detected_level) (count_over_time({app="a"} | `+parser+` | I_D=`+strconv.Quote(v)+` [1m]))`)
					for _, query := range queries {
						plan, ok := compileOrderedJSONMetric(query)
						if !ok {
							continue
						}
						r := p.parsedValueRestriction(p.labelTranslator, plan)
						if r == nil {
							t.Fatalf("%s: no restriction with the flag on", query)
						}
						if !strings.Contains(r.pipe, `_msg:="`+vlDefaultMsgValue+`"`) || custom != "" && !strings.Contains(r.pipe, `_msg:="`+custom+`"`) {
							t.Fatalf("%s: restriction %s does not read the placeholder rows apart", query, r.pipe)
						}
						if r.keepsPlaceholders != (parser == "logfmt") {
							t.Fatalf("%s: keepsPlaceholders %v", query, r.keepsPlaceholders)
						}
						assertRestrictionParses(t, r.pipe)
						if parser == "json" {
							filter := strings.TrimPrefix(r.pipe, " | filter ")
							for _, row := range placeholders {
								if !fakeLogsQLMatch(t, filter, b.fake.values(row)) {
									placeholdersLeftOut++
								}
							}
						}
						start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
						b.reset()
						got, outcome, gotErr := collectRestricted(t, p, plan, start, end)
						switch {
						case outcome == "uncovered" || outcome == "unproven_cached":
							uncovered++
						case gotErr != nil:
						case parser == "json" && outcome == "restricted":
							restricted++
						case parser == "logfmt" && outcome == "placeholders_kept":
							kept++
						default:
							t.Fatalf("%s: restriction outcome %q", query, outcome)
						}
						gotBody := seriesBody(t, plan, got, gotErr, start, end, time.Minute)
						want, wantErr := fullReadSeries(t, p, plan, start, end, time.Minute)
						wantBody := seriesBody(t, plan, want, wantErr, start, end, time.Minute)
						if gotBody != wantBody {
							t.Fatalf("%s: restricted read differs from the full read\n got: %s\nwant: %s", query, gotBody, wantBody)
						}
						// The answer without the placeholder rows: a row they hold changes it.
						b.fake.rows = rows[:len(rows)-len(placeholders)]
						bare, bareErr := fullReadSeries(t, p, plan, start, end, time.Minute)
						b.fake.rows = rows
						if seriesBody(t, plan, bare, bareErr, start, end, time.Minute) != wantBody {
							placeholderAnswers++
						}
						compared++
					}
				}
			}
		}
	}
	if compared == 0 || restricted == 0 || kept == 0 || uncovered == 0 || placeholderAnswers == 0 || placeholdersLeftOut == 0 {
		t.Fatalf("grid exercised too little: runs compared %d, restricted %d, placeholders kept %d, uncovered %d, answers a placeholder row changes %d, placeholder rows left out %d",
			compared, restricted, kept, uncovered, placeholderAnswers, placeholdersLeftOut)
	}
	t.Logf("runs compared %d, restricted %d, placeholders kept %d, uncovered %d, answers a placeholder row changes %d, placeholder rows left out %d",
		compared, restricted, kept, uncovered, placeholderAnswers, placeholdersLeftOut)
}

// The logs volume shapes over the volume rows answer what Loki answers, recorded (lokiPushdownMatrix), with the flag
// off and on. Loki's data set holds the stream label as Loki spells it and detected_level as structured metadata,
// as Loki stores it at ingestion. The proxy reads the rows as VictoriaLogs stores them.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionVolumeMatchesRecordedLoki(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(10*time.Minute), s0.Add(10*time.Minute+3*time.Hour)
	rows, lokiRows := volumeRows(s0, false), volumeRows(s0, true)
	for _, step := range volumeSteps {
		for _, query := range volumeShapes(step) {
			want := lokiPushdownMatrix(t, "parsed_value_restriction_volume", lokiRows, query, start.Truncate(step), end.Truncate(step), step)
			for _, lineKeys := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/line-keys=%v/%s", step, lineKeys, query), func(t *testing.T) {
					b := newRestrictionBackend(t, rows)
					p := newVolumeProxy(t, b.url, 32<<10, lineKeys)
					code, got, body, outcome := runVolumeQuery(t, p, query, start.Truncate(step), end.Truncate(step), step)
					if code != http.StatusOK {
						t.Fatalf("status %d: %s (restriction outcome %q)", code, body, outcome)
					}
					if !reflect.DeepEqual(got, want) {
						t.Fatalf("answer differs from Loki's\n got: %v\nwant: %v", got, want)
					}
				})
			}
		}
	}
}

// A window that holds a stored field whose name can also give the label (error.name for error_name) sends the request
// to the full read after the restricted read. With -json-line-fields-as-line-keys on, that request answers what the full
// read alone answers at every -ordered-json-metric-max-bytes: 200 and the same series wherever the full read fits the
// cap (including a cap smaller than the two reads together), the same error where it does not. Before, the restricted
// read's bytes stayed charged and the request answered 500 ResourceExhausted for a cap between the two.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionLineKeysUncoveredWindowAnswersAtEveryCap(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(10*time.Minute), s0.Add(10*time.Minute+3*time.Hour)
	const value = "TimeoutError"
	rows := placeholderVolumeRows(s0, value, 10)
	for i := 3; i < len(rows); i += 100 {
		if rows[i].vl != nil {
			rows[i].vl["error.name"] = "stored"
		}
	}
	query := `sum by (level, detected_level) (count_over_time({k8s_cluster_name="cluster-a"} | json | error_name="` + value + `" [60s]))`
	b := newRestrictionBackend(t, rows)
	// A listing that fails proves nothing: the restricted read is not proven (uncovered), the full read follows, and the
	// memo of the unproven restriction makes a second request read the full rows alone.
	b.fieldNames = func(w http.ResponseWriter) { http.Error(w, "unavailable", http.StatusServiceUnavailable) }
	run := func(limit int64) (code int, series map[string]map[int64]string, body, outcome string, bytes int64) {
		p := newVolumeProxy(t, b.url, 0, true)
		p.orderedJSONMaxBytes = limit
		b.reset()
		code, series, body, outcome = runVolumeQuery(t, p, query, start, end, time.Minute)
		bytes = b.rawBytes
		b.reset()
		code2, series2, body2, outcome2 := runVolumeQuery(t, p, query, start, end, time.Minute)
		if outcome2 != "unproven_cached" {
			t.Fatalf("second request outcome %q, want the memo (unproven_cached)", outcome2)
		}
		if code != code2 || body != body2 || !reflect.DeepEqual(series, series2) {
			t.Fatalf("limit %d: the request answered %d %q, the full read alone %d %q", limit, code, body, code2, body2)
		}
		return code, series, body, outcome, bytes
	}
	code, want, body, outcome, total := run(0)
	if code != http.StatusOK || outcome != "uncovered" {
		t.Fatalf("uncapped: status %d (%s), outcome %q, want 200 and uncovered", code, body, outcome)
	}
	b.reset()
	p := newVolumeProxy(t, b.url, 0, true)
	runVolumeQuery(t, p, query, start, end, time.Minute)
	b.reset()
	runVolumeQuery(t, p, query, start, end, time.Minute) // the memo: the full read alone
	full := b.rawBytes
	if !(full > 0 && total > full) {
		t.Fatalf("restricted plus full read %d bytes, full read alone %d: the shape does not fall back", total, full)
	}
	t.Logf("full read alone %d bytes, restricted read plus full read %d bytes", full, total)
	for _, limit := range []int64{full, full + 1, (full + total) / 2, total - 1, total, 2 * total} {
		code, got, body, _, _ := run(limit)
		if code != http.StatusOK || !reflect.DeepEqual(got, want) {
			t.Fatalf("limit %d (full read %d, both reads %d): status %d %s, want 200 and the uncapped series", limit, full, total, code, body)
		}
	}
	// A cap the full read passes: the request answers the error the full read alone answers.
	if code, _, body, _, _ := run(full - 1); code == http.StatusOK {
		t.Fatalf("limit %d, one under the full read: 200, want the limit error", full-1)
	} else if !strings.Contains(body, "ResourceExhausted") {
		t.Fatalf("limit %d: %d %s, want Loki's ResourceExhausted text", full-1, code, body)
	}
}
