package proxy

import (
	"strconv"
	"testing"
	"time"
)

// storedLevelBesideLineVLAnswers holds what VictoriaLogs answered the proxy for each request of
// TestStoredLevelBesideJSONLevelKeyMatchesLoki, by version (recorded with LVP_RUN_ORACLES=1 from the serve oracle).
const storedLevelBesideLineVLAnswers = "testdata/stored_level_beside_line_vl_answers.json.gz"

// storedLevelBesideLineRows are three streams of JSON lines that each hold a level key, over ten minutes:
//   - rec: a pipeline stored the record's level and an attribute beside the line; Loki holds them as structured
//     metadata of the line;
//   - recd: the record shape with an item_id of its own per row (streams that differ by structured metadata);
//   - proj: only the level is copied from the line into a field; Loki holds the line alone;
//   - copy: every key of the line is copied into a field; Loki holds the line alone.
//
// Loki adds detected_level at ingest to every entry as structured metadata, read from a structured metadata level
// or from the JSON line's level key (the rows sm/level/* and json/key-level/* of detected_level_golden_loki.json,
// recorded from a real Loki); the engine oracle has no ingest, so the rows carry it on Loki's side. It is part of
// the label text Loki orders the streams of an answer by.
func storedLevelBesideLineRows(s0 time.Time) []pushdownRow {
	var rows []pushdownRow
	for i := 0; i < 12; i++ {
		level := []string{"warn", "info"}[i%2]
		line := `{"level":"` + level + `","msg":"request accepted","seq":"` + strconv.Itoa(i) + `"}`
		ts := s0.Add(time.Duration(i) * 45 * time.Second)
		item := "it-1"
		rows = append(rows, pushdownRow{ts: ts, stream: map[string]string{"app": "rec", "service_name": "rec"}, msg: line,
			vl: map[string]string{"level": level, "item_id": item}, loki: map[string]string{"level": level, "item_id": item, "detected_level": level}})
		// recd: the record shape with a structured metadata value of its own per row.
		rows = append(rows, pushdownRow{ts: ts.Add(3 * time.Second), stream: map[string]string{"app": "recd", "service_name": "recd"}, msg: line,
			vl:   map[string]string{"level": level, "item_id": "it-" + strconv.Itoa(10+i)},
			loki: map[string]string{"level": level, "item_id": "it-" + strconv.Itoa(10+i), "detected_level": level}})
		if i%2 == 0 {
			rows = append(rows, pushdownRow{ts: ts.Add(time.Second), stream: map[string]string{"app": "proj", "service_name": "proj"}, msg: line,
				vl: map[string]string{"level": level}, loki: map[string]string{"detected_level": level}})
			rows = append(rows, pushdownRow{ts: ts.Add(2 * time.Second), stream: map[string]string{"app": "copy", "service_name": "copy"}, msg: line,
				vl: map[string]string{"level": level, "msg": "request accepted", "seq": strconv.Itoa(i)}, loki: map[string]string{"detected_level": level}})
		}
	}
	return rows
}

// A stored level beside a JSON line that holds a level key answers what Loki answers for the same record (Loki's
// engine over the same lines, recorded with the engine oracle): a row that stores a field beside its line (a pipeline
// writing the record's attributes and level through the jsonline API) shows level as structured metadata, with and
// without categorize-labels, and a filter on it keeps the line; a level copied from the line alone, or with every
// other key of the line, shows no level, as Loki holding the line alone. The log queries (limit and direction), the
// level filters and the range aggregations that group or filter by level or parse the line run through the proxy's
// routes against VictoriaLogs v1.49.0 and v1.54.0 (their own query handlers, recorded through the serve oracle and
// replayed; LVP_RUN_ORACLES=1 records both again).
//
// conformance: semantics/stored-level-hidden-beside-json-level-key, semantics/level-filter-page-fills-short-beside-line, semantics/stream-order-by-structured-metadata-beside-line, loki_api_v1_query_range, loki_api_v1_query
func TestStoredLevelBesideJSONLevelKeyMatchesLoki(t *testing.T) {
	var requests []templatePipelineRequest
	logs := []struct{ id, q string }{
		{"rec", `{app="rec"}`},
		{"proj", `{app="proj"}`},
		{"copy", `{app="copy"}`},
		{"rec-warn", `{app="rec"} | level="warn"`},
		{"rec-info", `{app="rec"} | level="info"`},
		{"rec-not-warn", `{app="rec"} | level!="warn"`},
		{"rec-line-and-level", `{app="rec"} |= "accepted" | level="warn"`},
		{"proj-warn", `{app="proj"} | level="warn"`},
		{"copy-warn", `{app="copy"} | level="warn"`},
		{"all-warn", `{app=~"rec|proj|copy"} | level="warn"`},
		{"recd-streams", `{app="recd"}`},
		{"item-filter", `{app="rec"} | item_id="it-1"`},
	}
	for _, l := range logs {
		requests = append(requests,
			templatePipelineRequest{id: l.id, query: l.q, limit: 100},
			templatePipelineRequest{id: l.id + "/categorized", query: l.q, limit: 100, categorized: true},
		)
		requests = append(requests, templatePipelineRequest{id: l.id + "/forward5", query: l.q, limit: 5, forward: true})
	}
	metrics := []struct{ id, q string }{
		{"count-by-level", `sum by (level) (count_over_time({app="rec"} [10m]))`},
		{"count-by-level-proj", `sum by (level) (count_over_time({app="proj"} [10m]))`},
		{"count-level-filter-proj", `sum(count_over_time({app="proj"} | level="warn" [10m]))`},
		{"count-level-series", `count_over_time({app="rec"} | level="warn" [10m])`},
		{"bare-json-series", `count_over_time({app="rec"} | json [10m])`},
		{"count-level-filter", `sum(count_over_time({app="rec"} | level="warn" [10m]))`},
		{"bare-json", `sum by (app) (count_over_time({app=~"rec|proj|copy"} | json [10m]))`},
		{"bare-json-by-level", `sum by (level) (count_over_time({app="rec"} | json [10m]))`},
		{"bare-logfmt", `sum by (app) (count_over_time({app=~"rec|proj|copy"} | logfmt [10m]))`},
		{"rate-level-filter", `sum by (app) (rate({app=~"rec|proj|copy"} | level="warn" [5m]))`},
		{"json-level-filter", `sum(count_over_time({app="rec"} | json | level="warn" [10m]))`},
	}
	metricKnown := map[string]string{
		"count-by-level-proj": "semantics/metric-copied-level-read-as-label", "count-level-filter-proj": "semantics/metric-copied-level-read-as-label",
		"rate-level-filter": "semantics/metric-copied-level-read-as-label",
		// The series carry item_id on Loki (structured metadata is part of its series identity); the proxy keeps the
		// stream's identity.
		"count-level-series": "metric-identity/structured-metadata-splits-series",
	}
	for _, m := range metrics {
		requests = append(requests,
			templatePipelineRequest{id: m.id, query: m.q, step: time.Minute, metric: true, known: metricKnown[m.id]},
			templatePipelineRequest{id: m.id + "/instant", query: m.q, metric: true, known: metricKnown[m.id]},
		)
	}
	compareRowsWithLoki(t, "stored_level_beside_line", storedLevelBesideLineVLAnswers, storedLevelBesideLineRows, requests, func(c *Config) {
		// The deployed defaults (-label-style=underscores -metadata-field-mode=translated).
		c.LabelStyle = LabelStyleUnderscores
		c.MetadataFieldMode = MetadataFieldModeTranslated
		c.LabelFilterRefillMaxPages = DefaultLabelFilterRefillMaxPages
	})
}
