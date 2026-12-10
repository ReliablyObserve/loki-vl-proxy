package recordshapes

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The committed fixtures are what the generator writes, and every fixture
// file reads back as jsonline rows.
//
// conformance: semantics/record-shapes-match-loki
func TestFixturesAreGenerated(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, shape := range []string{ShapeText, ShapeJSON, ShapePodJSON} {
		want := JSONLines(Rows(shape, "records-"+shape, base, 6))
		got, err := os.ReadFile(filepath.Join("testdata", "shape_"+shape+".ndjson"))
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("testdata/shape_%s.ndjson is stale: run go run ./test/recordshapes/cmd/recordfixtures", shape)
		}
	}
	files, _ := filepath.Glob(filepath.Join("testdata", "*.ndjson"))
	if len(files) < 3 {
		t.Fatalf("fixtures %v", files)
	}
	for _, f := range files {
		data, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ParseJSONLines(data); err != nil {
			t.Errorf("%s: %v", f, err)
		}
	}
}

// The Loki push holds the same records: stream labels from the stream
// fields, the line, and every other field as structured metadata under its
// Loki name; Rebase keeps the spacing.
//
// conformance: semantics/record-shapes-match-loki
func TestLokiPushAndRebase(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	rows := Rows(ShapeJSON, "app", base, 3)
	moved := Rebase(rows, base.Add(time.Hour))
	if moved[2]["_time"] != base.Add(time.Hour+2*time.Second).Format(time.RFC3339Nano) || rows[0]["_time"] != base.Format(time.RFC3339Nano) {
		t.Fatalf("rebase %v", moved[2]["_time"])
	}
	body, err := LokiPush(rows)
	if err != nil {
		t.Fatal(err)
	}
	var push struct {
		Streams []struct {
			Stream map[string]string `json:"stream"`
			Values [][]any           `json:"values"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(body, &push); err != nil || len(push.Streams) != 1 || len(push.Streams[0].Values) != 3 {
		t.Fatalf("push %s %v", body, err)
	}
	s := push.Streams[0]
	if s.Stream["service_name"] != "app" || s.Stream["shape"] != ShapeJSON || len(s.Stream) != len(StreamFields) {
		t.Errorf("stream labels %v", s.Stream)
	}
	meta, _ := s.Values[0][2].(map[string]any)
	if meta["attr_itemID"] != rows[0]["attr.itemID"] || meta["code_line_number"] != "100" || meta["level"] != "info" {
		t.Errorf("structured metadata %v", meta)
	}
	var record map[string]string
	if err := json.Unmarshal([]byte(s.Values[0][1].(string)), &record); err != nil || record["itemID"] != rows[0]["attr.itemID"] || record["msg"] == "" {
		t.Errorf("line %v %v", s.Values[0][1], err)
	}
	if pod := Rows(ShapePodJSON, "app", base, 1)[0]; len(pod) != 2+len(StreamFields) || pod["_msg"] != Rows(ShapeJSON, "app", base, 1)[0]["_msg"] {
		t.Errorf("pod row %v", pod)
	}
	if LokiName("a.b-c_d") != "a_b_c_d" {
		t.Errorf("LokiName %q", LokiName("a.b-c_d"))
	}
	if got := SortedKeys(Row{"b": "", "a": ""}); strings.Join(got, ",") != "a,b" {
		t.Errorf("SortedKeys %v", got)
	}
	parsed, err := ParseJSONLines(JSONLines(rows))
	if err != nil || len(parsed) != 3 || parsed[1]["_msg"] != rows[1]["_msg"] {
		t.Errorf("round trip %v", err)
	}
	if _, err := ParseJSONLines([]byte("{bad\n")); err == nil {
		t.Error("ParseJSONLines accepted a bad line")
	}
}
