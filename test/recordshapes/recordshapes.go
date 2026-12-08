// Package recordshapes builds deterministic, synthetic log records in the
// shapes an OpenTelemetry log pipeline writes to VictoriaLogs, and the same
// records as a Loki push, for the e2e test that holds the proxy to Loki on
// them (test/e2e-compat TestCompat_RecordShapes).
//
//   - ShapeText: _msg is the plain message text; the record's attributes are
//     stored fields, the attribute keys under the attr. prefix.
//   - ShapeJSON: _msg is one flat JSON object with sorted keys (msg, level, ts,
//     caller, logger and every attribute under its own name); the same fields
//     are stored beside it.
//   - ShapePodJSON: the same JSON line written by a pod's log collector, with
//     no stored field beside the stream fields.
//
// The fixture files under testdata hold the rows as VictoriaLogs jsonline rows
// (the format a pipeline writes).
package recordshapes

import (
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	ShapeText = "text"
	ShapeJSON = "json"
	// ShapePodJSON is ShapeJSON's line with no stored field.
	ShapePodJSON = "podjson"
)

// StreamFields are the stream fields of every row, in the order a pipeline
// sends them as _stream_fields.
var StreamFields = []string{"job", "service.name", "deployment.environment", "shape"}

// Row is one VictoriaLogs jsonline row: _time, _msg and the other fields.
type Row map[string]string

// messages are the message texts of the records.
var messages = []string{
	"request accepted by worker",
	"Loop step done",
	"Idle for 17.901µs",
}

// colors are the values of the color attribute.
var colors = []string{"teal", "amber", "olive", "coral", "slate", "ivory"}

// Rows returns n records of shape, the i-th at base plus i seconds, on the
// stream of app. The values depend on app, shape and i only.
func Rows(shape, app string, base time.Time, n int) []Row {
	rows := make([]Row, 0, n)
	for i := 0; i < n; i++ {
		ts := base.Add(time.Duration(i) * time.Second).UTC()
		level := []string{"info", "debug", "warn"}[i%3]
		msg := messages[i%len(messages)]
		itemID := fmt.Sprintf("it-%s-%03d", app, i)
		itemName := fmt.Sprintf("plain item %d", 7+i)
		attrs := map[string]any{
			"logger":     "core.loop",
			"caller":     fmt.Sprintf("loop/step.go:%d", 100+i),
			"lane":       strconv.Itoa(i % 4),
			"seq":        strconv.Itoa(4100 + i),
			"pass":       strconv.Itoa(1 + i%3),
			"slot":       strconv.Itoa(i % 4),
			"shelfNo":    strconv.Itoa(12 + i%2),
			"itemName":   itemName,
			"itemID":     itemID,
			"color":      colors[i%len(colors)],
			"ticket":     fmt.Sprintf("t-%s-%d", app, 500+i),
			"door_State": "open",
			"waitTime":   "41.25ms",
			"muted":      "false",
			"rackNo":     strconv.Itoa(3 + i%2),
			"err":        "",
			"version":    "1.4.0",
			// A key named like a stream label: Loki's | json gives job_extracted.
			"job": "worker",
		}
		row := Row{
			"_time":                  ts.Format(time.RFC3339Nano),
			"job":                    "records/" + app,
			"service.name":           app,
			"deployment.environment": "test",
			"shape":                  shape,
			"level":                  level,
			"code.file.path":         "loop/step.go",
			"code.line.number":       strconv.Itoa(100 + i),
			"service.version":        "1.4.0",
			"attr.logger":            "core.loop",
			"attr.itemID":            itemID,
			"attr.itemName":          itemName,
			"attr.unit.id":           fmt.Sprintf("unit-%02d", i),
		}
		switch shape {
		case ShapeJSON, ShapePodJSON:
			record := map[string]any{"msg": msg, "level": level, "ts": ts.Format(time.RFC3339Nano)}
			for k, v := range attrs {
				record[k] = v
			}
			line, _ := json.Marshal(record) // encoding/json sorts the keys
			row["_msg"] = string(line)
		default:
			row["_msg"] = msg
		}
		if shape == ShapePodJSON {
			for k := range row {
				if k != "_time" && k != "_msg" && !isStreamField(k) {
					delete(row, k)
				}
			}
		}
		rows = append(rows, row)
	}
	return rows
}

// LokiName is the name a stored field has as a Loki label or structured
// metadata: dots and other characters a label name cannot hold become _.
func LokiName(field string) string {
	return strings.Map(func(r rune) rune {
		if r == '_' || r < unicode.MaxASCII && (unicode.IsLetter(r) || unicode.IsDigit(r)) {
			return r
		}
		return '_'
	}, field)
}

// LokiPush returns the rows as a Loki push body: the stream fields are stream
// labels, _msg is the line and every other field is structured metadata, all
// under their Loki names.
func LokiPush(rows []Row) ([]byte, error) {
	type stream struct {
		Stream map[string]string `json:"stream"`
		Values [][]any           `json:"values"`
	}
	streams := map[string]*stream{}
	var order []string
	for _, row := range rows {
		ts, err := time.Parse(time.RFC3339Nano, row["_time"])
		if err != nil {
			return nil, err
		}
		labels := map[string]string{}
		meta := map[string]string{}
		for k, v := range row {
			switch {
			case k == "_time" || k == "_msg" || v == "":
			case isStreamField(k):
				labels[LokiName(k)] = v
			default:
				meta[LokiName(k)] = v
			}
		}
		key, _ := json.Marshal(labels)
		s, ok := streams[string(key)]
		if !ok {
			s = &stream{Stream: labels}
			streams[string(key)] = s
			order = append(order, string(key))
		}
		s.Values = append(s.Values, []any{strconv.FormatInt(ts.UnixNano(), 10), row["_msg"], meta})
	}
	out := struct {
		Streams []*stream `json:"streams"`
	}{}
	for _, k := range order {
		out.Streams = append(out.Streams, streams[k])
	}
	return json.Marshal(out)
}

// JSONLines returns the rows as VictoriaLogs jsonline rows, one per line,
// keys sorted.
func JSONLines(rows []Row) []byte {
	var b strings.Builder
	for _, row := range rows {
		line, _ := json.Marshal(map[string]string(row))
		b.Write(line)
		b.WriteByte('\n')
	}
	return []byte(b.String())
}

// ParseJSONLines reads jsonline rows.
func ParseJSONLines(data []byte) ([]Row, error) {
	var rows []Row
	for i, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		var row Row
		if err := json.Unmarshal([]byte(line), &row); err != nil {
			return nil, fmt.Errorf("line %d: %w", i+1, err)
		}
		rows = append(rows, row)
	}
	return rows, nil
}

// Rebase moves the rows so that the earliest one is at base, keeping their
// spacing, and returns copies.
func Rebase(rows []Row, base time.Time) []Row {
	var first time.Time
	for _, row := range rows {
		if ts, err := time.Parse(time.RFC3339Nano, row["_time"]); err == nil && (first.IsZero() || ts.Before(first)) {
			first = ts
		}
	}
	out := make([]Row, 0, len(rows))
	for _, row := range rows {
		c := Row{}
		for k, v := range row {
			c[k] = v
		}
		if ts, err := time.Parse(time.RFC3339Nano, row["_time"]); err == nil {
			c["_time"] = base.Add(ts.Sub(first)).UTC().Format(time.RFC3339Nano)
		}
		out = append(out, c)
	}
	return out
}

func isStreamField(name string) bool {
	for _, f := range StreamFields {
		if f == name {
			return true
		}
	}
	return false
}

// SortedKeys returns the keys of a row, sorted.
func SortedKeys(row Row) []string {
	keys := make([]string, 0, len(row))
	for k := range row {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}
