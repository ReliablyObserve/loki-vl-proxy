package proxy

import (
	"strconv"
	"testing"
	"time"
)

// templateBeforeUnwrapRows are JSON and logfmt lines whose value v adds up to digits that depend on the order and the
// series of the addition, a label s in upper case beside it, and a JSON stream with one value no conversion reads.
func templateBeforeUnwrapRows(s0 time.Time) []pushdownRow {
	var rows []pushdownRow
	values := []string{"0.1", "0.2", "1e16", "0.3", "7", "-1e16", "2.5"}
	for i := range 60 {
		ts := s0.Add(time.Duration(i)*10*time.Second + 500*time.Millisecond)
		v, s := values[i%len(values)], []string{"OK", "Slow"}[i/3%2]
		add := func(app, msg string, after time.Duration) {
			rows = append(rows, pushdownRow{ts: ts.Add(after), stream: map[string]string{"app": app, "env": "dev", "service_name": app}, msg: msg})
		}
		add("tj", `{"v":"`+v+`","s":"`+s+`","n":`+strconv.Itoa(i%5)+`}`, 0)
		add("tl", "v="+v+" s="+s+" n="+strconv.Itoa(i%5), time.Second)
		if i%4 == 0 {
			bad := v
			if i == 32 {
				bad = "word"
			}
			add("te", `{"v":"`+bad+`","s":"`+s+`"}`, 2*time.Second)
		}
	}
	return rows
}

// templateBeforeUnwrapRequests are range functions of an unwrapped label behind a template stage: one the answer
// reads (the evaluator runs it), one whose output nothing reads (VictoriaLogs answers the query), a template that
// writes the parsed line and one that writes the unwrapped value; at the root, where the series are the stream's and
// every parsed label's, and under a grouping, a ranking (json-topk has no tie at its cut; in
// json-topk-tied Loki picks among tied series at random, and any pick it can make is right) and a binary operation.
func templateBeforeUnwrapRequests() []templatePipelineRequest {
	metrics := []struct{ id, q string }{
		{"json-label", `sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap v [5m])`},
		{"json-line-unread", `sum_over_time({app="tj"} | json | line_format "{{ .s | lower }}" | unwrap v [5m])`},
		{"json-line-parsed", `sum_over_time({app="tj"} | line_format "{{ __line__ | trim }}" | json | unwrap v [5m])`},
		{"json-value", `sum_over_time({app="tj"} | json | label_format w="{{ mulf .v 2 }}" | unwrap w [5m])`},
		{"json-overwrite", `sum_over_time({app="tj"} | json | label_format v="{{ .n | int }}" | unwrap v [5m])`},
		{"json-list", `sum_over_time({app="tj"} | json v="v", s="s" | label_format k="{{ .s | lower }}" | unwrap v [5m])`},
		{"json-list-line-unread", `sum_over_time({app="tj"} | json v="v", s="s" | line_format "{{ .s | lower }}" | unwrap v [5m])`},
		{"logfmt-label", `sum_over_time({app="tl"} | logfmt | label_format k="{{ .s | lower }}" | unwrap v [5m])`},
		{"logfmt-line-unread", `sum_over_time({app="tl"} | logfmt | line_format "{{ .s | lower }}" | unwrap v [5m])`},
		{"logfmt-list", `sum_over_time({app="tl"} | logfmt v, s | label_format k="{{ .s | lower }}" | unwrap v [5m])`},
		{"json-avg", `avg_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap v [5m])`},
		{"json-rate", `rate({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap v [5m])`},
		{"json-by", `sum by (k) (sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap n [5m]))`},
		{"json-topk", `topk(4, sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap v [5m]))`},
		{"json-ranked", `sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap n [5m])`},
		{"json-topk-tied", `topk(2, sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap n [5m]))`},
		{"json-self", `sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap n [5m]) + sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap n [5m])`},
		{"json-native-operand", `sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap n [5m]) + ignoring(k) sum_over_time({app="tj"} | json | unwrap n [5m])`},
		// A sum directly over sum_over_time or rate adds each group's samples in the order of their time, across the
		// inner series; a max reads the inner series (semantics/template-unwrap-sum-sample-order).
		{"json-sum-order", `sum by (k) (sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap v [5m]))`},
		{"json-list-sum-order", `sum by (k) (sum_over_time({app="tj"} | json v, s | label_format k="{{ .s | lower }}" | unwrap v [5m]))`},
		{"logfmt-sum-order", `sum by (k) (sum_over_time({app="tl"} | logfmt | label_format k="{{ .s | lower }}" | unwrap v [5m]))`},
		{"json-sum-value-order", `sum(sum_over_time({app="tj"} | json | label_format w="{{ mulf .v 2 }}" | unwrap w [5m]))`},
		{"json-rate-order", `sum by (k) (rate({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap v [5m]))`},
		{"json-without-order", `sum without (n) (sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap v [5m]))`},
		{"json-max-series", `max by (k) (sum_over_time({app="tj"} | json | label_format k="{{ .s | lower }}" | unwrap v [5m]))`},
		{"json-conversion", `sum_over_time({app="te"} | json | label_format k="{{ .s | lower }}" | unwrap v [5m])`},
		{"json-conversion-line-unread", `sum_over_time({app="te"} | json | line_format "{{ .s | lower }}" | unwrap v [5m])`},
		{"json-conversion-filtered", `sum_over_time({app="te"} | json | label_format k="{{ .s | lower }}" | unwrap v | __error__="" [5m])`},
	}
	// What a line_format whose output nothing reads still changes (semantics/unwrap-after-unread-line-format).
	const unread = "semantics/unwrap-after-unread-line-format"
	known := map[string]string{
		"json-line-unread": unread, "logfmt-line-unread": unread, "json-list-line-unread": unread, "json-list-line-unread/instant": unread,
		"json-conversion-line-unread": unread, "json-conversion-line-unread/instant": unread,
	}
	var out []templatePipelineRequest
	for _, m := range metrics {
		ranged := templatePipelineRequest{id: m.id, query: m.q, step: time.Minute, metric: true}
		instant := templatePipelineRequest{id: m.id + "/instant", query: m.q, metric: true}
		ranged.known, instant.known = known[ranged.id], known[instant.id]
		if m.id == "json-topk-tied" {
			ranged.tiesOf, instant.tiesOf = "json-ranked", "json-ranked/instant"
		}
		out = append(out, ranged, instant)
	}
	return out
}

// A range function of an unwrapped label behind a template stage answers as Loki's engine does over the same lines
// (recorded with the engine oracle), whether the evaluator runs the template or VictoriaLogs answers the query, through
// the proxy's routes against VictoriaLogs v1.49.0 and v1.56.0 (recorded through the serve oracle and replayed;
// LVP_RUN_ORACLES=1 records both again). TestTemplateStagesDecisionMatchesTheHandlers holds each to one route.
//
// conformance: semantics/line-format-template-functions-on-victorialogs, semantics/unwrap-bare-root-sum-series, semantics/template-unwrap-sum-sample-order, semantics/unwrap-after-unread-line-format, loki_api_v1_query_range, loki_api_v1_query
func TestTemplateBeforeUnwrapMatchesLoki(t *testing.T) {
	compareRowsWithLoki(t, "template_before_unwrap", "testdata/template_before_unwrap_vl_answers.json.gz", templateBeforeUnwrapRows, templateBeforeUnwrapRequests(), func(c *Config) {
		c.LabelStyle, c.MetadataFieldMode = LabelStyleUnderscores, MetadataFieldModeTranslated // the flags' defaults
	})
}
