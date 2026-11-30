package proxy

import (
	"bytes"
	"encoding/json"
	"errors"
	"hash/maphash"
	"reflect"
	"strconv"
	"testing"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/physical"
)

// runOperandFilter feeds body to a filter in chunks of size n and returns what it kept.
func runOperandFilter(f *operandKeyFilter, body []byte, n int) ([]byte, error) {
	var out bytes.Buffer
	emit := func(b []byte) error { out.Write(b); return nil }
	for len(body) > 0 {
		k := min(n, len(body))
		if err := f.feed(body[:k], emit); err != nil {
			return out.Bytes(), err
		}
		body = body[k:]
	}
	if !f.complete() {
		return out.Bytes(), errOperandFilterShape
	}
	return out.Bytes(), nil
}

// referenceOperandFilter is the filter's meaning on a decoded answer: the result keeps the series whose match key
// is in keys, everything else is unchanged.
func referenceOperandFilter(t testing.TB, body []byte, vm *physical.Matching, keys map[string]struct{}) map[string]any {
	t.Helper()
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatal(err)
	}
	data, _ := doc["data"].(map[string]any)
	result, _ := data["result"].([]any)
	kept := []any{}
	for _, item := range result {
		metric := map[string]string{}
		series, _ := item.(map[string]any)
		if m, ok := series["metric"].(map[string]any); ok {
			for k, v := range m {
				metric[k], _ = v.(string)
			}
		}
		if _, ok := keys[binaryLabelKey(binaryMatchingLabels(metric, vm))]; ok {
			kept = append(kept, item)
		}
	}
	if data != nil && data["result"] != nil {
		data["result"] = kept
	}
	return doc
}

const operandFilterBody = `{"status":"success","warnings":["a ] warning with \"result\":["],"data":{"resultType":"matrix","result":[` +
	`{"metric":{"client_ip":"hot","peer_ip":"10.0.0.1"},"values":[[1,"1"],[2,"2"]]},` +
	` {"metric":{"client_ip":"c\"1]}","peer_ip":"10.0.0.2"},"values":[[1,"1"]]} ,` +
	`{"values":[[2,"3"]],"metric":{"client_ip":"hot","peer_ip":"10.0.0.3","note":"{[\\\"x"}},` +
	`{"metric":{},"values":[[1,"4"]]}` +
	`],"stats":{"summary":{"bytesProcessedPerSecond":1}}},"extra":[{"result":[1]}]}`

// conformance: semantics/json-count-mixed-window-binary-failures
func TestOperandKeyFilter_KeepsTheSeriesTheJoinReadsAtEveryChunking(t *testing.T) {
	vm := &physical.Matching{MatchOn: true, On: []string{"client_ip"}}
	for _, tc := range []struct {
		name string
		keys []string
	}{
		{"one key", []string{`{"client_ip":"hot"}`}},
		{"escaped key", []string{`{"client_ip":"c\"1]}"}`}},
		{"the empty key", []string{`{}`}},
		{"no key", nil},
		{"every key", []string{`{"client_ip":"hot"}`, `{"client_ip":"c\"1]}"}`, `{}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			keys := map[string]struct{}{}
			for _, k := range tc.keys {
				keys[k] = struct{}{}
			}
			want := referenceOperandFilter(t, []byte(operandFilterBody), vm, keys)
			for n := 1; n <= len(operandFilterBody); n++ {
				out, err := runOperandFilter(newOperandKeyFilter(vm, keys, nil, false, maphash.MakeSeed()), []byte(operandFilterBody), n)
				if err != nil {
					t.Fatalf("chunks of %d: %v", n, err)
				}
				var got map[string]any
				if err := json.Unmarshal(out, &got); err != nil {
					t.Fatalf("chunks of %d: %v: %s", n, err, out)
				}
				if !reflect.DeepEqual(got, want) {
					t.Fatalf("chunks of %d:\n got %s\nwant %v", n, out, want)
				}
			}
		})
	}
}

// conformance: semantics/json-count-mixed-window-binary-failures
func TestOperandKeyFilter_AnswersWithoutAResultAreKeptWhole(t *testing.T) {
	for _, body := range []string{
		`{"status":"error","errorType":"bad_data","error":"parse error"}`,
		`{"status":"success","data":{"resultType":"vector","stats":{}}}`,
		`not json at all`,
	} {
		out, err := runOperandFilter(newOperandKeyFilter(nil, nil, nil, false, maphash.MakeSeed()), []byte(body), 3)
		if err != nil || string(out) != body {
			t.Fatalf("%q: %q, %v", body, out, err)
		}
	}
}

// conformance: semantics/json-count-mixed-window-binary-failures
func TestOperandKeyFilter_ElementsThatAreNotSeriesFail(t *testing.T) {
	for _, body := range []string{
		`{"data":{"result":[1,2]}}`,
		`{"data":{"result":["x"]}}`,
		`{"data":{"result":[{"metric":"x"}]}}`,
		`{"data":{"result":[{"metric":{}}`, // cut inside the array
	} {
		_, err := runOperandFilter(newOperandKeyFilter(nil, map[string]struct{}{}, nil, false, maphash.MakeSeed()), []byte(body), 4)
		if !errors.Is(err, errOperandFilterShape) {
			t.Fatalf("%q: %v", body, err)
		}
	}
}

// The "one" side keeps a key a dropped series repeats for the second pass, and keeps it then.
//
// conformance: semantics/json-count-mixed-window-binary-failures
func TestOperandKeyFilter_OneSideRepeatsAreCollectedThenKept(t *testing.T) {
	vm := &physical.Matching{MatchOn: true, On: []string{"client_ip"}}
	body := []byte(`{"data":{"result":[` +
		`{"metric":{"client_ip":"a","x":"1"}},{"metric":{"client_ip":"b","x":"1"}},{"metric":{"client_ip":"a","x":"2"}},{"metric":{"client_ip":"k"}}]}}`)
	keys := map[string]struct{}{`{"client_ip":"k"}`: {}}
	seed := maphash.MakeSeed()
	first := newOperandKeyFilter(vm, keys, nil, true, seed)
	out, err := runOperandFilter(first, body, 7)
	if err != nil || len(first.repeated) != 1 || !bytes.Contains(out, []byte(`"k"`)) || bytes.Contains(out, []byte(`"a"`)) {
		t.Fatalf("first pass: %s, %v, %d repeated", out, err, len(first.repeated))
	}
	again := newOperandKeyFilter(vm, keys, first.repeated, true, seed)
	out, err = runOperandFilter(again, body, 7)
	if err != nil || len(again.repeated) != 0 || bytes.Count(out, []byte(`"a"`)) != 2 || bytes.Contains(out, []byte(`"b"`)) {
		t.Fatalf("second pass: %s, %v, %d repeated", out, err, len(again.repeated))
	}
	// The many side never tracks dropped keys.
	many := newOperandKeyFilter(vm, keys, nil, false, seed)
	if _, err := runOperandFilter(many, body, 7); err != nil || many.repeated != nil {
		t.Fatalf("many side: %v, %v", err, many.repeated)
	}
}

// conformance: semantics/json-count-mixed-window-binary-failures
func TestOperandKeyFilterSide_FollowsLokisJoinRules(t *testing.T) {
	right := &physical.Matching{GroupSide: "group_right"}
	for _, tc := range []struct {
		op              string
		vm              *physical.Matching
		side            int
		wantOK, wantOne bool
	}{
		{"or", nil, 0, false, false},
		{"or", nil, 1, false, false},
		{"unless", nil, 0, false, false},
		{"unless", nil, 1, true, false},
		{"and", nil, 0, true, false},
		{"and", nil, 1, true, false},
		{"+", nil, 0, true, false},
		{"+", nil, 1, true, true},
		{"/", right, 0, true, true},
		{"/", right, 1, true, false},
		{"==", &physical.Matching{GroupRight: []string{"x"}}, 0, true, true},
	} {
		ok, one := operandKeyFilterSide(tc.op, tc.vm, tc.side)
		if ok != tc.wantOK || one != tc.wantOne {
			t.Errorf("%s side %d: %v %v, want %v %v", tc.op, tc.side, ok, one, tc.wantOK, tc.wantOne)
		}
	}
	level, err := logqlpkg.Parse(`sum by (level) (rate({app="x"}[1m]))`)
	if err != nil {
		t.Fatal(err)
	}
	other, err := logqlpkg.Parse(`sum by (app) (rate({app="x"}[1m]))`)
	if err != nil {
		t.Fatal(err)
	}
	if !operandRestoresGrouping(level) || operandRestoresGrouping(other) {
		t.Fatal("a by (level) operand is rewritten after its capture and is never filtered")
	}
}

// FuzzOperandKeyFilter: on any input the filter ends without panicking, gives the same output and error at every
// chunking, and on a Loki answer keeps exactly the series whose key is listed.
func FuzzOperandKeyFilter(f *testing.F) {
	f.Add([]byte(operandFilterBody), uint8(3), `{"client_ip":"hot"}`)
	f.Add([]byte(`{"data":{"result":[{"metric":{"a":"1"},"value":[1,"2"]}]}}`), uint8(1), `{"a":"1"}`)
	f.Add([]byte(`{"data":{"result":[`), uint8(2), `{}`)
	f.Add([]byte(`{"status":"error","error":"x"}`), uint8(5), `{}`)
	f.Fuzz(func(t *testing.T, body []byte, chunk uint8, key string) {
		vm := &physical.Matching{MatchOn: true, On: []string{"a", "client_ip"}}
		keys := map[string]struct{}{key: {}}
		seed := maphash.MakeSeed()
		whole, errWhole := runOperandFilter(newOperandKeyFilter(vm, keys, nil, true, seed), body, len(body)+1)
		parts, errParts := runOperandFilter(newOperandKeyFilter(vm, keys, nil, true, seed), body, int(chunk%16)+1)
		if (errWhole == nil) != (errParts == nil) || (errWhole == nil && !bytes.Equal(whole, parts)) {
			t.Fatalf("chunking changes the answer: %q %v vs %q %v", whole, errWhole, parts, errParts)
		}
		// On a Loki answer (in the canonical form encoding/json writes: no repeated keys), the filter keeps exactly
		// the listed series.
		var decoded map[string]any
		if json.Unmarshal(body, &decoded) != nil || decoded == nil {
			return
		}
		canonical, err := json.Marshal(decoded)
		if err != nil {
			return
		}
		out, err := runOperandFilter(newOperandKeyFilter(vm, keys, nil, false, seed), canonical, int(chunk%16)+1)
		if err != nil {
			return // not a Loki result: the capture fails as without the filter
		}
		var got map[string]any
		if err := json.Unmarshal(out, &got); err != nil {
			t.Fatalf("a Loki answer filtered into invalid JSON: %q -> %q", canonical, out)
		}
		if ref := referenceOperandFilter(t, canonical, vm, keys); !reflect.DeepEqual(got, ref) {
			t.Fatalf("%q -> %q, want %v", canonical, out, ref)
		}
	})
}

// BenchmarkOperandKeyFilter reads a 4,000-series answer (about 1.5 MB) keeping one series in a hundred.
func BenchmarkOperandKeyFilter(b *testing.B) {
	var body bytes.Buffer
	body.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
	keys := map[string]struct{}{}
	for i := 0; i < 4000; i++ {
		if i > 0 {
			body.WriteByte(',')
		}
		client := "c" + strconv.Itoa(i)
		body.WriteString(`{"metric":{"app":"bin-json","client_ip":"` + client + `","ua":"Mozilla/5.0 (X11; Linux x86_64) Gecko/20100101"},"values":[`)
		for j := 0; j < 10; j++ {
			if j > 0 {
				body.WriteByte(',')
			}
			body.WriteString(`[17672255` + strconv.Itoa(10+j) + `,"1"]`)
		}
		body.WriteString(`]}`)
		if i%100 == 0 {
			keys[`{"client_ip":"`+client+`"}`] = struct{}{}
		}
	}
	body.WriteString(`]}}`)
	vm := &physical.Matching{MatchOn: true, On: []string{"client_ip"}}
	seed := maphash.MakeSeed()
	b.SetBytes(int64(body.Len()))
	b.ReportAllocs()
	for b.Loop() {
		if _, err := runOperandFilter(newOperandKeyFilter(vm, keys, nil, true, seed), body.Bytes(), 32<<10); err != nil {
			b.Fatal(err)
		}
	}
}
