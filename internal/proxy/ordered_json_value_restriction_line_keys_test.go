package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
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
	for _, o := range []string{"restricted", "uncovered", "refused", "too_long", "unproven_cached"} {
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

// A logs volume over a selector whose rows exceed the decoded-body cap, with -json-line-fields-as-line-keys on:
// before the fix the restriction did not apply, the raw read took every row of the selector and the request failed
// with Loki's 500 ResourceExhausted. Now the read is restricted, it stays under the cap, it also keeps the rows whose
// _msg is VictoriaLogs' placeholder, and the answer equals the proxy's raw evaluator over every row.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionLineKeysLargeSelector(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	start, end := s0.Add(10*time.Minute), s0.Add(10*time.Minute+3*time.Hour)
	const limit = 32 << 10
	rows := volumeRows(s0, false)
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
				if outcome != "restricted" {
					t.Fatalf("restriction outcome %q, want restricted", outcome)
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
				wantText := `"k8s.cluster.name":="cluster-a" | filter ~"` + volumeID + `" OR ~"\\\\[^\"\\\\/A-Za-z]" OR ~"\\\\[ABCDEFGHIJKLMNOPQRSTUVWXYZacdeghijklmopqsuvwxyz]" OR ID:* OR _msg:=` + strconv.Quote(vlDefaultMsgValue) + ` | limit 1000001`
				if raws[0].query != wantText {
					t.Fatalf("raw read text\n got: %s\nwant: %s", raws[0].query, wantText)
				}
				if b.rawBytes > limit {
					t.Fatalf("restricted read decoded %d bytes, above the %d cap", b.rawBytes, limit)
				}
			})
		}
	}
}

// placeholderGridRows are rows whose _msg is VictoriaLogs' placeholder (the built-in one, or custom when custom is
// set): the evaluator reads them against a line rebuilt from their fields when the flag is on. Some fields hold the
// value under the key ID, some hold it as text, and some do not hold it.
func placeholderGridRows(s0 time.Time, v, custom string) []pushdownRow {
	msg := vlDefaultMsgValue
	if custom != "" {
		msg = custom
	}
	fields := []map[string]string{
		{"ID": v, "level": "info"},
		{"ID": v},
		{"msg": "ID=" + v},
		{"note": "x ID=" + v + " y", "level": "warn"},
		{"payload": `{"ID":` + strconv.Quote(v) + `}`},
		{"I.D": v},
		{"ID": "other", "level": "error"},
		{"level": "warn"},
	}
	var rows []pushdownRow
	for i, f := range fields {
		for j := 0; j < 3; j++ {
			rows = append(rows, pushdownRow{ts: s0.Add(time.Duration(30+i*40+j*7) * time.Second), stream: map[string]string{"app": "a"}, msg: msg, vl: f})
		}
	}
	return rows
}

// With the flag on, the restricted read answers every query of the grid exactly as the full read, over the grid's
// lines and over placeholder rows whose rebuilt line holds the value. The restriction applies to every such plan.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionLineKeysMatchesFullRead(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	var compared, restricted, placeholderAnswers int
	for _, custom := range []string{"", "-"} {
		for _, parser := range []string{"logfmt", "json"} {
			for _, v := range []string{"vvv", `a"b`, "tenant-9", volumeID, "x=y"} {
				rows := append(restrictionGridRows(s0, parser, v), placeholderGridRows(s0, v, custom)...)
				b := newRestrictionBackend(t, rows)
				p := newRestrictionProxy(t, b.url, 0)
				p.metadataFieldMode = MetadataFieldModeTranslated
				p.jsonLineFieldsAsLineKeys = true
				p.backendDefaultMsgValue = custom
				if !p.jsonLineKeysActive() {
					t.Fatal("line keys are not active")
				}
				b.fake.stored = p.labelTranslator.ToVL
				for _, query := range restrictionGridQueries(parser, v) {
					plan, ok := compileOrderedJSONMetric(query)
					if !ok {
						continue
					}
					r := p.parsedValueRestriction(p.labelTranslator, plan)
					if r == nil {
						t.Fatalf("%s: no restriction with the flag on", query)
					}
					if !strings.Contains(r.pipe, ` OR _msg:="`+vlDefaultMsgValue+`"`) || custom != "" && !strings.Contains(r.pipe, `_msg:="`+custom+`"`) {
						t.Fatalf("%s: restriction %s does not keep the placeholder rows", query, r.pipe)
					}
					assertRestrictionParses(t, r.pipe)
					{
						start, end := s0.Add(time.Minute), s0.Add(6*time.Minute)
						b.reset()
						got, outcome, gotErr := collectRestricted(t, p, plan, start, end)
						if outcome != "restricted" && outcome != "uncovered" && gotErr == nil {
							t.Fatalf("%s: restriction outcome %q", query, outcome)
						}
						if outcome == "restricted" {
							restricted++
						}
						gotBody := seriesBody(t, plan, got, gotErr, start, end, time.Minute)
						want, wantErr := fullReadSeries(t, p, plan, start, end, time.Minute)
						wantBody := seriesBody(t, plan, want, wantErr, start, end, time.Minute)
						if gotBody != wantBody {
							t.Fatalf("%s: restricted read differs from the full read\n got: %s\nwant: %s", query, gotBody, wantBody)
						}
						// The answer without the placeholder rows: a row they hold changes it.
						withoutPlaceholders := rows[:len(rows)-len(placeholderGridRows(s0, v, custom))]
						b.fake.rows = withoutPlaceholders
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
	if compared == 0 || restricted == 0 || placeholderAnswers == 0 {
		t.Fatalf("grid exercised nothing: runs compared %d, restricted %d, answers a placeholder row changes %d", compared, restricted, placeholderAnswers)
	}
	t.Logf("runs compared %d, restricted %d, answers a placeholder row changes %d", compared, restricted, placeholderAnswers)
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
