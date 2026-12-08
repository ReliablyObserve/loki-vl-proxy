package proxy

import (
	"encoding/json"
	"maps"
	"strconv"
	"strings"
	"testing"
)

var orderedJSONRowDecodeSeeds = []string{
	`{"_time":"2026-12-08T10:00:00.123456789Z","_stream":"{app=\"relay\",env=\"stage\"}","_msg":"level=info worker=w-3 msg=\"ok\"","level":"info"}`,
	`{"_msg":"{\"a\":\"b\\\\c\",\"n\":1}","_time":"1"}`,
	`{"_msg":"tab\there\nnew\r\b\f\/ slash","k":""}`,
	`{"_msg":"\u00e9 escaped","k":"v"}`,
	`{"_msg":"é raw","k":"v"}`,
	`{"_msg":"bad \x escape"}`,
	`{"_msg":"raw	tab"}`,
	"{\"_msg\":\"invalid \xff utf8\"}",
	"{\"_msg\":\"surrogate \xed\xa0\x80\"}",
	`{"_msg":"żółw ünïcode ✓"}`,
	`{"n":1}`,
	`{"n":null}`,
	`{"a":"1","a":"2"}`,
	`{"a":"1","a":2}`,
	`{"a":true}`,
	`[]`,
	`null`,
	`"str"`,
	`{"a":"b"} trailing`,
	`{"a":"b"`,
	`{}`,
	`{ "a" : "b" }`,
	`{"\"q\"":"v"}`,
	`{"a":"\ud83d\ude00"}`,
	`{"a":"\ud800"}`,
	`{"a":"😀"}`,
}

// The decoder gives json.Unmarshal's map and error on every input: plain rows through fastjson, every other row
// through json.Unmarshal (a \u escape, an invalid escape, a control byte, invalid UTF-8, a value that is no string,
// malformed JSON).
//
// conformance: semantics/bounded-raw-row-evaluator
func FuzzOrderedJSONRowDecodeMatchesUnmarshal(f *testing.F) {
	for _, s := range orderedJSONRowDecodeSeeds {
		f.Add([]byte(s))
	}
	var d orderedJSONRowDecoder
	f.Fuzz(func(t *testing.T, line []byte) {
		checkOrderedJSONRowDecode(t, &d, line)
	})
}

// conformance: semantics/bounded-raw-row-evaluator
func TestOrderedJSONRowDecodeMatchesUnmarshal(t *testing.T) {
	var d orderedJSONRowDecoder
	for _, s := range orderedJSONRowDecodeSeeds {
		checkOrderedJSONRowDecode(t, &d, []byte(s))
	}
	// The reused map keeps no field of an earlier row once cleared, and interned names stay bounded.
	row := map[string]string{}
	for i := range orderedJSONRowDecoderNames + 10 {
		clear(row)
		if err := d.decode([]byte(`{"k`+strconv.Itoa(i)+`":"v"}`), &row); err != nil || len(row) != 1 {
			t.Fatalf("row %d: %v %v", i, row, err)
		}
	}
	if len(d.names) > orderedJSONRowDecoderNames {
		t.Fatalf("%d interned names, bound %d", len(d.names), orderedJSONRowDecoderNames)
	}
	// A value longer than orderedJSONRowDecoderValueBytes is not interned, so unique long stored fields pin nothing.
	long := strings.Repeat("x", orderedJSONRowDecoderValueBytes+1)
	values := len(d.values)
	for i := range 10 {
		clear(row)
		if err := d.decode([]byte(`{"trace":"`+long+strconv.Itoa(i)+`"}`), &row); err != nil || row["trace"] != long+strconv.Itoa(i) {
			t.Fatalf("long value %d: %v %v", i, row, err)
		}
	}
	if len(d.values) != values {
		t.Fatalf("long values interned: %d, was %d", len(d.values), values)
	}
}

func checkOrderedJSONRowDecode(t *testing.T, d *orderedJSONRowDecoder, line []byte) {
	t.Helper()
	var want map[string]string
	wantErr := json.Unmarshal(line, &want)
	got := map[string]string{"stale": "x"}
	clear(got)
	gotErr := d.decode(line, &got)
	if (wantErr == nil) != (gotErr == nil) || wantErr != nil && wantErr.Error() != gotErr.Error() {
		t.Fatalf("%q: error %v, want %v", line, gotErr, wantErr)
	}
	if wantErr == nil && !maps.Equal(got, want) && !(len(got) == 0 && len(want) == 0) {
		t.Fatalf("%q: %v, want %v", line, got, want)
	}
}

// BenchmarkOrderedJSONRowDecode decodes one mixed JSON and logfmt row as the raw-row evaluator reads it.
func BenchmarkOrderedJSONRowDecode(b *testing.B) {
	line := []byte(`{"_msg":"{\"ts\":\"2026-12-08T10:00:00Z\",\"level\":\"info\",\"worker\":\"w-3\",\"origin\":\"edge-2\",\"msg\":\"request served\",\"latency_ms\":12}","_stream":"{app=\"relay-mixed\",env=\"stage\"}","_stream_id":"0000000000000000a1b2c3d4e5f60718","_time":"2026-12-08T10:00:00.000000001Z","level":"info"}`)
	b.Run("unmarshal", func(b *testing.B) {
		var row map[string]string
		b.ReportAllocs()
		for b.Loop() {
			clear(row)
			if err := json.Unmarshal(line, &row); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("decoder", func(b *testing.B) {
		var row map[string]string
		var d orderedJSONRowDecoder
		b.ReportAllocs()
		for b.Loop() {
			clear(row)
			if err := d.decode(line, &row); err != nil {
				b.Fatal(err)
			}
		}
	})
}
