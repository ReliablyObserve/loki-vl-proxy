package proxy

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"strings"
	"testing"
)

// The record keeps a chart answer's plain JSON up to the byte cap: gzip
// streams are read through, larger answers and other bytes are not kept.
//
// conformance: quality/drilldown-answer-budget
func TestDrilldownChartRecordBody(t *testing.T) {
	answer := []byte(`{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	var zipped bytes.Buffer
	zw := gzip.NewWriter(&zipped)
	_, _ = zw.Write(answer)
	_ = zw.Close()
	for _, tc := range []struct {
		name string
		body []byte
		max  int
		want []byte
	}{
		{"plain", answer, 1024, answer},
		{"gzip", zipped.Bytes(), 1024, answer},
		{"exactly the cap", answer, len(answer), answer},
		{"over the cap", answer, len(answer) - 1, nil},
		{"gzip over the cap", zipped.Bytes(), len(answer) - 1, nil},
		{"off", answer, 0, nil},
		{"empty", nil, 1024, nil},
		{"not JSON", []byte("oops"), 1024, nil},
		{"broken gzip", []byte{0x1f, 0x8b, 0, 1, 2}, 1024, nil},
	} {
		if got := drilldownChartRecordBody(tc.body, tc.max); !bytes.Equal(got, tc.want) {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

// The spliced answer is the cut answer plus the previous answer's points
// after the cut and not after its end, series by series, in Loki's series
// order; a point on the cut stays the cut answer's.
//
// conformance: quality/drilldown-answer-budget, loki_api_v1_query_range
func TestSpliceDrilldownChart(t *testing.T) {
	const s = int64(1e9)
	cut := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"detected_level":"info"},"values":[[100,"1"],[110,"2"]]},` +
		`{"metric":{"detected_level":"warn"},"values":[[110,"5"]]}],"stats":{"x":1}}}`
	prev := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"detected_level":"error"},"values":[[120,"9"]]},` +
		`{"metric":{"detected_level":"info"},"values":[[100,"7"],[110,"7"],[120,"3"],[130,"4"],[140,"8"]]},` +
		`{"metric":{"detected_level":"warn"},"values":[[90,"6"]]}]}}`
	got, newest, ok := spliceDrilldownChart([]byte(cut), []byte(prev), 110*s, 130*s, 10*s)
	if !ok {
		t.Fatal("not spliced")
	}
	want := `{"status":"success","data":{"resultType":"matrix","result":[` +
		`{"metric":{"detected_level":"error"},"values":[[120,"9"]]},` +
		`{"metric":{"detected_level":"info"},"values":[[100,"1"],[110,"2"],[120,"3"],[130,"4"]]},` +
		`{"metric":{"detected_level":"warn"},"values":[[110,"5"]]}],"stats":{"x":1}}}`
	if string(got) != want {
		t.Fatalf("spliced\n got %s\nwant %s", got, want)
	}
	if newest != 130*s {
		t.Fatalf("newest %d, want %d", newest, 130*s)
	}
	// Nothing after the cut, or not a matrix: no splice.
	for name, pair := range map[string][2]string{
		"nothing newer": {cut, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"a":"b"},"values":[[100,"1"]]}]}}`},
		"vector":        {cut, strings.Replace(prev, "matrix", "vector", 1)},
		"broken cut":    {`{"status":`, prev},
		"bad point":     {cut, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[["x","1"]]}]}}`},
		// The cut window ranked other series than prev: the union (3) would
		// hold more than prev (2).
		"more series": {cut, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"detected_level":"error"},"values":[[120,"9"]]},{"metric":{"detected_level":"info"},"values":[[120,"3"]]}]}}`},
	} {
		if _, _, ok := spliceDrilldownChart([]byte(pair[0]), []byte(pair[1]), 110*s, 130*s, 10*s); ok {
			t.Errorf("%s: spliced", name)
		}
	}
}

// FuzzSpliceDrilldownChart: any pair of bodies splices without a panic, and
// a splice is a matrix answer whose added points lie after the cut and not
// after the end.
func FuzzSpliceDrilldownChart(f *testing.F) {
	f.Add([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"a":"b"},"values":[[100,"1"]]}]}}`),
		[]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"a":"b"},"values":[[100,"1"],[110,"2"],[130,"3"]]},{"metric":{"c":"d"},"values":[[120,"4"]]}]}}`), int64(100), int64(120))
	f.Add([]byte(`{}`), []byte(`[]`), int64(0), int64(0))
	f.Fuzz(func(t *testing.T, cut, prev []byte, cutSec, untilSec int64) {
		if len(cut) > 1<<16 || len(prev) > 1<<16 || cutSec < 0 || untilSec < 0 || cutSec > 1<<32 || untilSec > 1<<32 {
			return
		}
		const s = int64(1e9)
		out, newest, ok := spliceDrilldownChart(cut, prev, cutSec*s, untilSec*s, 10*s)
		if !ok {
			return
		}
		var answer struct {
			Data struct {
				ResultType string            `json:"resultType"`
				Result     []drilldownSeries `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(out, &answer); err != nil || answer.Data.ResultType != "matrix" {
			t.Fatalf("spliced answer %q: %v", out, err)
		}
		if newest <= cutSec*s+5*s || newest > untilSec*s+5*s {
			t.Fatalf("newest added point %d outside (%d, %d]", newest, cutSec*s, untilSec*s)
		}
	})
}

// A request whose window start is not on the previous answer's step grid
// (the window moved by a part of a step) takes none of its points: its
// timestamps would not be the request's own. A start a whole number of steps
// later splices.
//
// conformance: quality/drilldown-answer-budget, loki_api_v1_query_range
func TestDrilldownChartSplice_RequiresTheSameStepGrid(t *testing.T) {
	const s = int64(1e9)
	cut := `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"a":"b"},"values":[[100,"1"]]}]}}`
	prev := `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"a":"b"},"values":[[100,"7"],[120,"3"]]}]}}`
	p := &Proxy{}
	last := drilldownLastAnswer{startNs: 0, endNs: 130 * s, body: []byte(prev)}
	for _, tc := range []struct {
		name    string
		startNs int64
		want    bool
	}{
		{"moved by 7 s", 7 * s, false},
		{"moved by half a step", 10 * s, false},
		{"moved by one step", 20 * s, true},
		{"moved by two steps", 40 * s, true},
	} {
		ref := drilldownLastAnswerRef{startNs: tc.startNs, endNs: 130*s + tc.startNs}
		_, _, ok := p.drilldownChartSplice([]byte(cut), ref, last, 100*s, 20*s)
		if ok != tc.want {
			t.Errorf("%s: spliced=%v, want %v", tc.name, ok, tc.want)
		}
	}
}
