//go:build e2e

package e2e_compat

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

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/recordshapes"
)

// recordShapeKnown are the queries whose proxy answer is known to differ
// from Loki's on the record shapes, each with its registry case. A known
// query that answers as Loki fails the test: remove it here and propose the
// case for closing.
var recordShapeKnown = map[string]string{
	// A JSON line that holds level beside a stored level field: the proxy
	// reads the stored field as a key VictoriaLogs took from the line and
	// leaves it out of the answer (and a filter on it keeps no line); Loki
	// keeps it as structured metadata.
	"json/plain":         storedLevelHidden,
	"json/plain-cat":     storedLevelHidden,
	"json/contains":      storedLevelHidden,
	"json/stored-filter": storedLevelHidden,
	"json/unpack":        storedLevelHidden,
	"json/unpack-msg":    storedLevelHidden,
	// The same, and after | json Loki renames the parsed level
	// level_extracted beside the stored one; an empty value (err) is a label
	// in Loki and missing in the proxy.
	"json/json":         storedLevelHidden + ", " + parsedKeyLikeMetadata + ", " + emptyValueLabel,
	"json/json-cat":     storedLevelHidden + ", " + parsedKeyLikeMetadata + ", " + emptyValueLabel,
	"json/json-epoch":   storedLevelHidden + ", " + parsedKeyLikeMetadata + ", " + emptyValueLabel,
	"json/json-msg":     storedLevelHidden + ", " + parsedKeyLikeMetadata + ", " + emptyValueLabel,
	"json/json-msg-cat": storedLevelHidden + ", " + parsedKeyLikeMetadata + ", " + emptyValueLabel,
	"json/json-stored":  storedLevelHidden + ", " + parsedKeyLikeMetadata + ", " + emptyValueLabel,
	// An empty JSON value (err) is a parsed label in Loki.
	"podjson/json":         emptyValueLabel,
	"podjson/json-cat":     emptyValueLabel,
	"podjson/json-epoch":   emptyValueLabel,
	"podjson/json-msg":     emptyValueLabel,
	"podjson/json-msg-cat": emptyValueLabel,
	"both-json":            emptyValueLabel,
	"both-json-cat":        emptyValueLabel,
	"both-json-filter":     emptyValueLabel,
	// | unpack sets __error__ on a line that is no JSON object in Loki.
	"text/unpack":     "semantics/translator-writes-unpack-as-unpack-json",
	"text/unpack-msg": "semantics/translator-writes-unpack-as-unpack-json",
	// Loki splits a stream's series per structured-metadata set.
	"text/count": "metric-identity/structured-metadata-splits-series",
	"json/count": "metric-identity/structured-metadata-splits-series",
	// detected_labels lists stored fields and labels of one value.
	"text/detected-labels":    "drilldown/detected-labels-lists-stored-field",
	"json/detected-labels":    "drilldown/detected-labels-lists-stored-field",
	"podjson/detected-labels": "drilldown/detected-labels-lists-stored-field",
	// detected_fields reports stored metadata with the json parser, lists a
	// stream label and leaves out a key with an empty value.
	"text/detected-fields":         detectedFieldsMetadata,
	"text/detected-fields-json":    detectedFieldsMetadata,
	"json/detected-fields":         detectedFieldsMetadata + ", " + emptyValueLabel,
	"json/detected-fields-json":    detectedFieldsMetadata + ", " + emptyValueLabel,
	"podjson/detected-fields":      detectedFieldsMetadata + ", " + emptyValueLabel,
	"podjson/detected-fields-json": detectedFieldsMetadata + ", " + emptyValueLabel,
}

const (
	storedLevelHidden      = "semantics/stored-level-hidden-beside-json-level-key"
	parsedKeyLikeMetadata  = "semantics/parsed-key-named-like-structured-metadata"
	emptyValueLabel        = "semantics/json-empty-value-label-series"
	detectedFieldsMetadata = "drilldown/detected-fields-metadata-reported-as-json"
)

// recordShapeQuery is one request of the matrix.
type recordShapeQuery struct {
	name, path, query string
	categorize        bool
}

func recordShapeQueries(selector string) []recordShapeQuery {
	return []recordShapeQuery{
		{"plain", "query_range", selector, false},
		{"plain-cat", "query_range", selector, true},
		{"json", "query_range", selector + ` | json`, false},
		{"json-cat", "query_range", selector + ` | json`, true},
		{"json-epoch", "query_range", selector + ` | json | epoch="1235141"`, false},
		{"json-msg", "query_range", selector + ` | json | line_format "{{.msg}}"`, false},
		{"json-msg-cat", "query_range", selector + ` | json | line_format "{{.msg}}"`, true},
		{"json-stored", "query_range", selector + ` | json | code_line_number="101"`, false},
		{"contains", "query_range", selector + ` |= "request accepted"`, false},
		{"anchored", "query_range", selector + ` |~ "^request accepted"`, false},
		{"unpack", "query_range", selector + ` | unpack`, false},
		{"unpack-msg", "query_range", selector + ` | unpack | line_format "{{.msg}}"`, false},
		{"stored-filter", "query_range", selector + ` | level="warn"`, false},
		{"json-level-by", "query", `sum by (level, logger) (count_over_time(` + selector + ` | json | __error__="" [10m]))`, false},
		{"count", "query", `count_over_time(` + selector + ` [10m])`, false},
		{"sum", "query", `sum(count_over_time(` + selector + ` |= "accepted" [10m]))`, false},
	}
}

// recordShapeAnswer reads an answer into comparable rows: per log line its
// time, line and labels (stream, structured metadata, parsed), per series its
// labels and value.
func recordShapeAnswer(t *testing.T, base string, q recordShapeQuery, start, end time.Time) (int, []string) {
	t.Helper()
	params := url.Values{
		"query": {q.query}, "limit": {"100"},
		"start": {strconv.FormatInt(start.UnixNano(), 10)},
		"end":   {strconv.FormatInt(end.UnixNano(), 10)},
		"time":  {strconv.FormatInt(end.UnixNano(), 10)},
	}
	headers := map[string]string{}
	if q.categorize {
		headers["X-Loki-Response-Encoding-Flags"] = "categorize-labels"
	}
	status, body := rejectedQueryGet(t, base, "/loki/api/v1/"+q.path, params, "0", headers)
	if status != http.StatusOK {
		return status, []string{string(body)}
	}
	var resp struct {
		Data struct {
			Result []struct {
				Stream map[string]string   `json:"stream"`
				Metric map[string]string   `json:"metric"`
				Values [][]json.RawMessage `json:"values"`
				Value  []json.RawMessage   `json:"value"`
			} `json:"result"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("%s %s: %v %.300s", base, q.query, err, body)
	}
	var rows []string
	for _, r := range resp.Data.Result {
		if r.Metric != nil || r.Value != nil {
			labels, _ := json.Marshal(r.Metric)
			value := ""
			if len(r.Value) == 2 {
				value = string(r.Value[1])
			}
			rows = append(rows, string(labels)+" "+value)
			continue
		}
		labels, _ := json.Marshal(r.Stream)
		for _, v := range r.Values {
			meta := "{}"
			if len(v) > 2 {
				var m map[string]map[string]string
				_ = json.Unmarshal(v[2], &m)
				b, _ := json.Marshal(m)
				meta = string(b)
			}
			rows = append(rows, string(v[0])+" "+string(v[1])+" "+string(labels)+" "+meta)
		}
	}
	sort.Strings(rows)
	return status, rows
}

// recordShapeDiff describes how two answers differ: per row key (the time
// of a log line, the labels of a series) the line and every label that only
// one side has or that the sides give different values.
func recordShapeDiff(loki, proxyRows []string) string {
	parse := func(rows []string) map[string]map[string]string {
		out := map[string]map[string]string{}
		for _, row := range rows {
			dec := json.NewDecoder(strings.NewReader(row))
			var parts []json.RawMessage
			for dec.More() {
				var v json.RawMessage
				if dec.Decode(&v) != nil {
					break
				}
				parts = append(parts, v)
			}
			flat := map[string]string{}
			key := row
			if len(parts) == 4 { // time, line, stream labels, metadata
				key = string(parts[0])
				flat["(line)"] = string(parts[1])
				var stream map[string]string
				_ = json.Unmarshal(parts[2], &stream)
				for k, v := range stream {
					flat[k] = v
				}
				var meta map[string]map[string]string
				_ = json.Unmarshal(parts[3], &meta)
				for kind, m := range meta {
					for k, v := range m {
						flat[kind+"."+k] = v
					}
				}
			}
			out[key] = flat
		}
		return out
	}
	l, p := parse(loki), parse(proxyRows)
	var b strings.Builder
	for i := 0; i < len(loki) && i < len(proxyRows); i++ {
		if loki[i] != proxyRows[i] {
			j := 0
			for j < len(loki[i]) && j < len(proxyRows[i]) && loki[i][j] == proxyRows[i][j] {
				j++
			}
			from := max(0, j-40)
			fmt.Fprintf(&b, "  first byte difference at %d: Loki %q proxy %q\n", j, loki[i][from:min(len(loki[i]), j+40)], proxyRows[i][from:min(len(proxyRows[i]), j+40)])
			break
		}
	}
	keys := map[string]bool{}
	for k := range l {
		keys[k] = true
	}
	for k := range p {
		keys[k] = true
	}
	sorted := make([]string, 0, len(keys))
	for k := range keys {
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)
	for _, k := range sorted {
		lr, lok := l[k]
		pr, pok := p[k]
		switch {
		case !lok:
			fmt.Fprintf(&b, "  %s: only the proxy answers it\n", k)
		case !pok:
			fmt.Fprintf(&b, "  %s: only Loki answers it\n", k)
		default:
			names := map[string]bool{}
			for n := range lr {
				names[n] = true
			}
			for n := range pr {
				names[n] = true
			}
			var diffs []string
			for n := range names {
				lv, lin := lr[n]
				pv, pin := pr[n]
				if lv != pv || lin != pin {
					diffs = append(diffs, fmt.Sprintf("%s: Loki %s proxy %s", n, presentValue(lv, lin), presentValue(pv, pin)))
				}
			}
			sort.Strings(diffs)
			if len(diffs) > 0 {
				fmt.Fprintf(&b, "  %s: %s\n", k, strings.Join(diffs, "; "))
			}
		}
	}
	return b.String()
}

func presentValue(v string, ok bool) string {
	if !ok {
		return "(none)"
	}
	return strconv.Quote(v)
}

// recordShapeNames reads a metadata answer into comparable rows: the label
// sets of /series, the label names of detected_labels, and the name, type
// and parsers of each detected field.
func recordShapeNames(t *testing.T, base, path string, params url.Values) (int, []string) {
	t.Helper()
	status, body := rejectedQueryGet(t, base, path, params, "0", nil)
	if status != http.StatusOK {
		return status, []string{string(body)}
	}
	var resp struct {
		Data           []map[string]any `json:"data"`
		DetectedLabels []struct {
			Label       string `json:"label"`
			Cardinality int    `json:"cardinality"`
		} `json:"detectedLabels"`
		Fields []struct {
			Label   string   `json:"label"`
			Type    string   `json:"type"`
			Parsers []string `json:"parsers"`
		} `json:"fields"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		t.Fatalf("%s %s: %v %.300s", base, path, err, body)
	}
	var rows []string
	for _, m := range resp.Data {
		b, _ := json.Marshal(m)
		rows = append(rows, string(b))
	}
	for _, l := range resp.DetectedLabels {
		rows = append(rows, fmt.Sprintf("%s %d", l.Label, l.Cardinality))
	}
	for _, f := range resp.Fields {
		rows = append(rows, fmt.Sprintf("%s %s %v", f.Label, f.Type, f.Parsers))
	}
	sort.Strings(rows)
	return status, rows
}

// recordShapeFixture ingests the three record shapes of one app into
// VictoriaLogs (jsonline, the pipeline's API) and Loki (push with structured
// metadata) and returns the app and a window holding them.
func recordShapeFixture(t *testing.T) (string, time.Time, time.Time) {
	t.Helper()
	app := fmt.Sprintf("records-%d", time.Now().UnixNano())
	base := time.Now().Add(-2 * time.Minute).Truncate(time.Second)
	var rows []recordshapes.Row
	for i, shape := range []string{recordshapes.ShapeText, recordshapes.ShapeJSON, recordshapes.ShapePodJSON} {
		rows = append(rows, recordshapes.Rows(shape, app, base.Add(time.Duration(i)*20*time.Second), 6)...)
	}
	if err := recordshapes.Check(recordshapes.JSONLines(rows)); err != nil {
		t.Fatal(err)
	}
	target := vlURL + "/insert/jsonline?_msg_field=_msg&_time_field=_time&_stream_fields=" + url.QueryEscape(strings.Join(recordshapes.StreamFields, ","))
	if status, body := hardeningRequest(t, http.MethodPost, target, string(recordshapes.JSONLines(rows)), map[string]string{"Content-Type": "application/stream+json"}); status/100 != 2 {
		t.Fatalf("VictoriaLogs ingest: %d %s", status, body)
	}
	push, err := recordshapes.LokiPush(rows)
	if err != nil {
		t.Fatal(err)
	}
	if status, body := hardeningRequest(t, http.MethodPost, lokiURL+"/loki/api/v1/push", string(push), map[string]string{"Content-Type": "application/json", "X-Scope-OrgID": "0"}); status/100 != 2 {
		t.Fatalf("Loki push: %d %s", status, body)
	}
	forceVLFlush(t)
	return app, base.Add(-time.Minute), base.Add(2 * time.Minute)
}

// The record shapes an OpenTelemetry log pipeline writes (the message as
// text with the attributes stored beside it, the whole record as a flat JSON
// line with the same stored fields, and the JSON line of a pod with no stored
// field) answer through the proxy as through Loki fed the same records as
// lines with structured metadata: log lines with and without categorize-labels,
// | json and its filters, line_format, line filters, | unpack, stored field
// filters and metrics. Known differences are listed with their registry
// cases, and a known one that disappears fails the test.
//
// conformance: semantics/record-shapes-match-loki, semantics/field-mapping-both-parsed-key-one-name, loki_api_v1_query_range, loki_api_v1_query
func TestCompat_RecordShapes(t *testing.T) {
	app, start, end := recordShapeFixture(t)
	for _, shape := range []string{recordshapes.ShapeText, recordshapes.ShapeJSON, recordshapes.ShapePodJSON} {
		selector := fmt.Sprintf(`{service_name=%q, shape=%q}`, app, shape)
		// Wait until both sides list all six lines.
		deadline := time.Now().Add(60 * time.Second)
		for {
			_, l := recordShapeAnswer(t, lokiURL, recordShapeQuery{query: selector, path: "query_range"}, start, end)
			_, p := recordShapeAnswer(t, proxyURL, recordShapeQuery{query: selector, path: "query_range"}, start, end)
			if len(l) == 6 && len(p) == 6 {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s: Loki %d lines, proxy %d lines", shape, len(l), len(p))
			}
			time.Sleep(time.Second)
		}
		// A fresh Loki answers metric queries empty for a while.
		count := recordShapeQuery{query: `count_over_time(` + selector + ` [10m])`, path: "query"}
		for wait := time.Now().Add(90 * time.Second); ; time.Sleep(2 * time.Second) {
			if _, rows := recordShapeAnswer(t, lokiURL, count, start, end); len(rows) > 0 {
				break
			}
			if time.Now().After(wait) {
				t.Fatalf("%s: Loki answers no metric", shape)
			}
		}
		window := url.Values{"start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
		meta := func(path, key, value string) func(string) (int, []string) {
			return func(base string) (int, []string) {
				params := url.Values{key: {value}}
				for k, v := range window {
					params[k] = v
				}
				return recordShapeNames(t, base, path, params)
			}
		}
		type request struct {
			name, query string
			answer      func(string) (int, []string)
		}
		var requests []request
		for _, q := range recordShapeQueries(selector) {
			q := q
			requests = append(requests, request{q.name, q.query, func(base string) (int, []string) { return recordShapeAnswer(t, base, q, start, end) }})
		}
		requests = append(requests,
			request{"series", selector, meta("/loki/api/v1/series", "match[]", selector)},
			request{"detected-labels", selector, meta("/loki/api/v1/detected_labels", "query", selector)},
			request{"detected-fields", selector, meta("/loki/api/v1/detected_fields", "query", selector)},
			request{"detected-fields-json", selector + " | json", meta("/loki/api/v1/detected_fields", "query", selector+" | json")},
		)
		for _, q := range requests {
			name := shape + "/" + q.name
			ls, lrows := q.answer(lokiURL)
			ps, prows := q.answer(proxyURL)
			same := ls == ps && strings.Join(lrows, "\n") == strings.Join(prows, "\n")
			caseID, known := recordShapeKnown[name]
			switch {
			case same && known:
				t.Errorf("%s answers as Loki now: remove it from recordShapeKnown and propose %s for closing", name, caseID)
			case !same && !known:
				t.Errorf("%s: %s: Loki %d, proxy %d\n%s", name, q.query, ls, ps, recordShapeDiff(lrows, prows))
			case !same:
				t.Logf("%s differs from Loki as known (%s)", name, caseID)
			}
		}
	}

	recordShapeLineChecks(t, app, start, end)
	recordShapeBothMode(t, app, start, end)
}

// recordShapeLineChecks holds the proxy to what the record shapes are: an
// anchored line filter matches the message text only, never a JSON line, and
// | json on the pod's JSON line gives the record's keys with their values.
func recordShapeLineChecks(t *testing.T, app string, start, end time.Time) {
	t.Helper()
	// The anchored filter matches the message text only: no JSON line.
	for shape, want := range map[string]int{recordshapes.ShapeText: 2, recordshapes.ShapeJSON: 0, recordshapes.ShapePodJSON: 0} {
		q := recordShapeQuery{query: fmt.Sprintf(`{service_name=%q, shape=%q} |~ "^request accepted"`, app, shape), path: "query_range"}
		if _, rows := recordShapeAnswer(t, proxyURL, q, start, end); len(rows) != want {
			t.Errorf("%s: %d lines, want %d", q.query, len(rows), want)
		}
	}
	// | json on the pod's JSON line gives the record's keys with their values.
	rows := recordshapes.Rows(recordshapes.ShapePodJSON, app, time.Time{}, 1)
	var record map[string]string
	if err := json.Unmarshal([]byte(rows[0]["_msg"]), &record); err != nil {
		t.Fatal(err)
	}
	q := recordShapeQuery{query: fmt.Sprintf(`{service_name=%q, shape=%q} | json | epoch=%q`, app, recordshapes.ShapePodJSON, record["epoch"]), path: "query_range"}
	if _, got := recordShapeAnswer(t, proxyURL, q, start, end); len(got) != 1 {
		t.Errorf("%s: %v", q.query, got)
	} else {
		// A key named like a stream label is renamed, the stream label keeps its value.
		if !strings.Contains(got[0], `"job_extracted":"worker"`) || !strings.Contains(got[0], fmt.Sprintf(`"job":%q`, "records/"+app)) {
			t.Errorf("%s: want job_extracted=worker beside the job stream label: %s", q.query, got[0])
		}
		for _, key := range []string{"leader", "epoch", "round", "oid", "logger", "caller", "msg", "jobID", "contractID", "configDigest"} {
			if !strings.Contains(got[0], fmt.Sprintf("%q:%q", key, record[key])) {
				t.Errorf("%s: no %s=%q in %s", q.query, key, record[key], got[0])
			}
		}
	}

}

// recordShapeBothMode holds a -field-mapping-label-mode both proxy to Loki on
// the pod's JSON line: a key | json extracts under an alias's name, on a
// stream that stores no such field, keeps its one name.
func recordShapeBothMode(t *testing.T, app string, start, end time.Time) {
	t.Helper()
	// -field-mapping-label-mode both with an alias of a stored payload field:
	// a key | json extracts under the alias's name on the pod's JSON line,
	// whose stream stores no such field, keeps its one name, as in Loki.
	server := labelModeServer(t, func(cfg *proxy.Config) {
		cfg.TenantLabel = ""
		cfg.LabelStyle = proxy.LabelStyleUnderscores
		cfg.MetadataFieldMode = proxy.MetadataFieldModeTranslated
		cfg.EmitStructuredMetadata = true
		cfg.FieldMappingLabelMode = proxy.FieldMappingLabelModeBoth
		cfg.FieldMappings = []proxy.FieldMapping{
			{VLField: "payload.contractID", LokiLabel: "contractID"},
			{VLField: "payload.jobName", LokiLabel: "jobName"},
			{VLField: "payload.contractID", LokiLabel: "payload_contractID"},
			{VLField: "payload.jobName", LokiLabel: "payload_jobName"},
		}
	})
	selector := fmt.Sprintf(`{service_name=%q, shape=%q}`, app, recordshapes.ShapePodJSON)
	for _, q := range []recordShapeQuery{
		{"both-json", "query_range", selector + ` | json`, false},
		{"both-json-cat", "query_range", selector + ` | json`, true},
		{"both-json-filter", "query_range", selector + ` |= "request accepted" | json`, false},
	} {
		ls, lrows := recordShapeAnswer(t, lokiURL, q, start, end)
		ps, prows := recordShapeAnswer(t, server.URL, q, start, end)
		same := ls == ps && strings.Join(lrows, "\n") == strings.Join(prows, "\n")
		if caseID, known := recordShapeKnown[q.name]; same && known {
			t.Errorf("%s answers as Loki now: remove it from recordShapeKnown and propose %s for closing", q.name, caseID)
		} else if !same && !known {
			t.Errorf("%s: %s: Loki %d, proxy (both mode) %d\n%s", q.name, q.query, ls, ps, recordShapeDiff(lrows, prows))
		}
		for _, row := range prows {
			if strings.Contains(row, `"payload_contractID"`) || strings.Contains(row, `"payload_jobName"`) {
				t.Errorf("%s: a parsed key gained an alias name: %s", q.name, row)
			}
		}
	}
}
