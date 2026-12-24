package proxy

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// exactSeriesReference is the first form of the series read: the object decoded whole into a struct of raw values,
// then each point's elements read. readExactSeries must hand over the same labels and points.
func exactSeriesReference(body string) (metric string, points [][2]string, ok bool) {
	var res struct {
		Metric json.RawMessage      `json:"metric"`
		Values [][2]json.RawMessage `json:"values"`
	}
	if err := json.NewDecoder(strings.NewReader(body)).Decode(&res); err != nil || res.Metric == nil {
		return "", nil, false
	}
	for _, pair := range res.Values {
		var sec json.Number
		var text string
		if json.Unmarshal(pair[0], &sec) != nil || strings.HasPrefix(string(pair[0]), `"`) || json.Unmarshal(pair[1], &text) != nil {
			return "", nil, false
		}
		points = append(points, [2]string{string(sec), text})
	}
	return string(res.Metric), points, true
}

func TestReadExactSeriesMatchesWholeDecode(t *testing.T) {
	for _, body := range []string{
		`{"metric":{"app":"a"},"values":[[1.5,"[{\"_time\":\"x\"}]"],[2,"7"]]}`,
		`{"metric":{},"values":[]}`,
		`{"metric":{"a":"b"}}`,
		`{"metric":{"a":"b"},"values":[[1,"x",3]],"extra":{"k":[1,2]}}`,
		`{"extra":1,"metric":{"a":"b"},"values":[[1,"é\u00e9\n"]]}`,
		`{"metric":{"a":"b"},"values":[[1,null]]}`,
		`{"metric":{"a":"b"},"values":[["1","x"]]}`,
		`{"metric":{"a":"b"},"values":[[1,2]]}`,
		`{"metric":{"a":"b"},"values":[[1]]}`,
		`{"metric":{"a":"b"},"values":[[1,"x"]`,
		`{"metric":{"a":"b"},"values":[[1,"x"],`,
		`{"values":[[1,"x"]]}`,
		`[]`, `{`, ``,
	} {
		wantMetric, wantPoints, wantOK := exactSeriesReference(body)
		var gotMetric string
		var gotPoints [][2]string
		dec := json.NewDecoder(strings.NewReader(body))
		dec.UseNumber()
		syntax, callback := readExactSeries(dec, func(raw json.RawMessage) error {
			if raw == nil {
				return fmt.Errorf("no labels")
			}
			gotMetric = string(raw)
			return nil
		}, func(sec, text string) error {
			gotPoints = append(gotPoints, [2]string{sec, text})
			return nil
		})
		gotOK := syntax == nil && callback == nil
		if body == `{"values":[[1,"x"]]}` {
			// a series that lists values before its labels is the one shape a stream cannot hand over in order
			if callback != errExactValuesBeforeMetric {
				t.Errorf("%s: %v %v, want values before metric", body, syntax, callback)
			}
			continue
		}
		if gotOK != wantOK {
			t.Errorf("%s: read ok=%v (%v %v), reference ok=%v", body, gotOK, syntax, callback, wantOK)
			continue
		}
		if wantOK && (gotMetric != wantMetric || !reflect.DeepEqual(gotPoints, wantPoints)) {
			t.Errorf("%s: %s %v, reference %s %v", body, gotMetric, gotPoints, wantMetric, wantPoints)
		}
	}
}

// The points of a series are handed over as the decoder reaches them: the reader holds no copy of the values, so what
// it allocates does not grow with the body beyond the text of the point it is on.
func TestReadExactSeriesHoldsOnePointAtATime(t *testing.T) {
	if raceDetectorEnabled { // the detector drops pooled buffers at random and adds its own allocations
		t.Skip("allocation bounds are measured without the race detector")
	}
	var b strings.Builder
	b.WriteString(`{"metric":{"app":"a"},"values":[`)
	for i := 0; i < 400; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `[%d,"%s"]`, 1_800_000_000+i, strings.Repeat("x", 2000))
	}
	b.WriteString(`]}`)
	body := b.String()
	got := allocatedBytes(func() {
		dec := json.NewDecoder(strings.NewReader(body))
		dec.UseNumber()
		n := 0
		syntax, callback := readExactSeries(dec, func(json.RawMessage) error { return nil }, func(_, text string) error {
			n += len(text)
			return nil
		})
		if syntax != nil || callback != nil || n != 400*2000 {
			t.Fatalf("read %d bytes of text: %v %v", n, syntax, callback)
		}
	})
	// the decoder's buffer, one string per point: at most about twice the body, and not the body again for a decoded copy
	if limit := uint64(len(body)) * 2; got > limit {
		t.Fatalf("read allocated %d bytes for a %d byte series, want at most %d", got, len(body), limit)
	}
}
