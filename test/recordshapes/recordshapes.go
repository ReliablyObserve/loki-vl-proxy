// Package recordshapes builds deterministic, anonymized log records in two
// shapes that an OpenTelemetry log pipeline writes to VictoriaLogs, and the
// same records as a Loki push, for the e2e test that holds the proxy to Loki
// on them (test/e2e-compat TestCompat_RecordShapes).
//
//   - ShapeText: _msg is the plain message text; the record's attributes are
//     stored fields, the payload keys under the payload. prefix.
//   - ShapeJSON: _msg is one flat JSON object with sorted keys (msg, level, ts,
//     caller, logger and every attribute under its own name); the same fields
//     are stored beside it.
//   - ShapePodJSON: the same JSON line written by a pod's log collector, with
//     no stored field beside the stream fields.
//
// The fixture files under testdata hold the rows as VictoriaLogs jsonline rows
// (the format a pipeline writes). Every value is a dummy of the real value's
// length and shape: hex stays hex and starts with DummyHexPrefix, an address
// starts with DummyAddressPrefix. Check refuses a row that holds a hex key or
// an address without the dummy prefix, or a word of the deny list.
package recordshapes

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"regexp"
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

	// DummyHexPrefix starts every dummy hex key of 32 or more digits.
	DummyHexPrefix = "d0d0"
	// DummyAddressPrefix starts every dummy 0x address.
	DummyAddressPrefix = "0x00d0"
)

// StreamFields are the stream fields of every row, in the order a pipeline
// sends them as _stream_fields.
var StreamFields = []string{"job", "service.name", "deployment.environment", "shape"}

// Row is one VictoriaLogs jsonline row: _time, _msg and the other fields.
type Row map[string]string

// dummyHex returns n hex digits derived from seed, starting with
// DummyHexPrefix.
func dummyHex(seed string, n int) string {
	var b strings.Builder
	b.WriteString(DummyHexPrefix)
	for i := 0; b.Len() < n; i++ {
		sum := sha256.Sum256([]byte(seed + "/" + strconv.Itoa(i)))
		b.WriteString(hex.EncodeToString(sum[:]))
	}
	return b.String()[:n]
}

// dummyAddress returns a 0x address of 40 hex digits derived from seed.
func dummyAddress(seed string) string {
	return DummyAddressPrefix + dummyHex(seed, 40-(len(DummyAddressPrefix)-2))
}

// messages are the message texts of the records.
var messages = []string{
	"request accepted by worker",
	"Batch finished without errors",
	"Queue wait time elapsed: 17.901µs",
}

// Rows returns n records of shape, the i-th at base plus i seconds, on the
// stream of app. The values depend on app, shape and i only.
func Rows(shape, app string, base time.Time, n int) []Row {
	rows := make([]Row, 0, n)
	for i := 0; i < n; i++ {
		seed := fmt.Sprintf("%s/%d", app, i)
		ts := base.Add(time.Duration(i) * time.Second).UTC()
		level := []string{"info", "debug", "warn"}[i%3]
		msg := messages[i%len(messages)]
		attrs := map[string]any{
			"logger":       "app.worker",
			"caller":       fmt.Sprintf("worker/handler.go:%d", 100+i),
			"leader":       strconv.Itoa(i % 4),
			"epoch":        strconv.Itoa(1235140 + i),
			"round":        strconv.Itoa(1 + i%3),
			"oid":          strconv.Itoa(i % 4),
			"jobID":        strconv.Itoa(1459 + i%2),
			"jobName":      fmt.Sprintf("batch job %s", dummyHex(seed+"/job", 8)),
			"contractID":   dummyAddress(seed + "/contract"),
			"configDigest": dummyHex(seed+"/digest", 64),
			"executionID":  dummyHex(seed+"/exec", 32),
			"run_State":    "completed",
			"runTime":      "41.25ms",
			"fatal":        "false",
			"specID":       strconv.Itoa(3 + i%2),
			"err":          "",
			"version":      "2.30.1",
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
			"code.file.path":         "worker/handler.go",
			"code.line.number":       strconv.Itoa(100 + i),
			"service.version":        "2.30.1",
			"payload.logger":         "app.worker",
			"payload.contractID":     attrs["contractID"].(string),
			"payload.jobName":        attrs["jobName"].(string),
			"payload.node.id":        dummyHex(seed+"/node", 64),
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

var (
	hexKey  = regexp.MustCompile(`(?i)(0x)?([0-9a-f]{32,})`)
	address = regexp.MustCompile(`(?i)0x[0-9a-f]{40}`)
	words   = regexp.MustCompile(`[A-Za-z]{3,}`)
	hexOnly = regexp.MustCompile(`^(?i)[0-9a-f]+$`)
)

// denyHashes are the SHA-256 digests of lower-cased words no fixture may
// hold: names of the organization and the systems the record shapes come
// from. Only digests are kept, so the repository does not name them.
var denyHashes = map[string]bool{
	"b4bfe090fdd6cdf453b0c961c5cde06a23a5e401e90028225860d0c8b5578c4c": true,
	"b00699e89345352ca5a3a81a44b16f77b17fde9f25e6edb40da8a4f9a18c9b74": true,
	"c0b76e0cb8a93e2f8b68697dbc36f55d5d299661b2c4bbe590dd49c88ec572b8": true,
	"c3c69cb31b3c0d808ef444c8b4a6484f7d9d6606f62389f152dd4ea75842661e": true,
	"5ca06ea0fa470ac0855090b81eb10111ce68becd06874b3d4c3a9064594bbb5c": true,
}

// Check reports the first value of data that is not anonymized: a hex key of
// 32 or more digits without DummyHexPrefix, a 0x address without
// DummyAddressPrefix, or a word of the deny list (any case, also inside a
// longer word split at case changes and separators).
func Check(data []byte) error {
	text := string(data)
	for _, m := range address.FindAllString(text, -1) {
		if !strings.HasPrefix(strings.ToLower(m), DummyAddressPrefix) {
			return fmt.Errorf("address %q is not a dummy (want prefix %s)", m, DummyAddressPrefix)
		}
	}
	for _, m := range hexKey.FindAllStringSubmatch(text, -1) {
		if m[1] != "" && len(m[2]) == 40 {
			continue // an address, checked above
		}
		if !strings.HasPrefix(strings.ToLower(m[2]), DummyHexPrefix) {
			return fmt.Errorf("hex key %q is not a dummy (want prefix %s)", m[0], DummyHexPrefix)
		}
	}
	seen := map[string]bool{}
	for _, w := range words.FindAllString(text, -1) {
		for _, part := range append(splitCase(w), w) {
			lower := strings.ToLower(part)
			if seen[lower] {
				continue
			}
			seen[lower] = true
			sum := sha256.Sum256([]byte(lower))
			if denyHashes[hex.EncodeToString(sum[:])] {
				return fmt.Errorf("word %q is on the deny list", part)
			}
		}
	}
	return nil
}

// splitCase splits a word at lower-to-upper case changes.
func splitCase(w string) []string {
	var parts []string
	start := 0
	for i := 1; i < len(w); i++ {
		if unicode.IsLower(rune(w[i-1])) && unicode.IsUpper(rune(w[i])) {
			parts = append(parts, w[start:i])
			start = i
		}
	}
	return append(parts, w[start:])
}

// Anonymize returns a dummy of value with the same length and shape, derived
// from value and salt: a 0x address keeps its 0x and gets DummyAddressPrefix,
// a hex run of 32 or more digits gets DummyHexPrefix, every other digit stays a
// digit and every letter a letter of the same case; other characters are kept.
func Anonymize(value, salt string) string {
	sum := sha256.Sum256([]byte(salt + "\x00" + value))
	stream := hex.EncodeToString(sum[:])
	next := 0
	pick := func(alphabet string) byte {
		c := stream[next%len(stream)]
		next++
		return alphabet[int(c)%len(alphabet)]
	}
	switch {
	case address.MatchString(value) && len(value) == 42:
		return dummyAddress(salt + value)
	case len(value) >= 32 && hexOnly.MatchString(value):
		return dummyHex(salt+value, len(value))
	}
	out := []byte(value)
	for i := range out {
		switch c := out[i]; {
		case c >= '0' && c <= '9':
			out[i] = pick("0123456789")
		case c >= 'a' && c <= 'z':
			out[i] = pick("abcdefghijklmnopqrstuvwxyz")
		case c >= 'A' && c <= 'Z':
			out[i] = pick("ABCDEFGHIJKLMNOPQRSTUVWXYZ")
		}
	}
	return string(out)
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
