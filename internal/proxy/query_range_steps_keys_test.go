package proxy

import (
	"encoding/json"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// The keys of a settled series (queryStepsKeysOf) read without json.Unmarshal when the metric is written as the
// proxy writes one, and with it otherwise: both readings give the same keys, and the same refusal.

// queryStepsKeysReference is the reading by json.Unmarshal alone, with the canonical label key written out here.
func queryStepsKeysReference(metric []byte) (queryStepsSeriesKeys, bool) {
	var m map[string]string
	if err := json.Unmarshal(metric, &m); err != nil {
		return queryStepsSeriesKeys{}, false
	}
	names := make([]string, 0, len(m))
	for name := range m {
		names = append(names, name)
	}
	sort.Strings(names)
	var fold, labels strings.Builder
	labels.WriteByte('{')
	for i, name := range names {
		fold.WriteString(strconv.Itoa(len(name)) + ":" + name + "=" + strconv.Itoa(len(m[name])) + ":" + m[name] + ";")
		if i > 0 {
			labels.WriteByte(',')
		}
		labels.WriteString(name + `="` + strings.ReplaceAll(m[name], `"`, `\"`) + `"`)
	}
	labels.WriteByte('}')
	return queryStepsSeriesKeys{labels: labels.String(), fold: fold.String(), prom: prepareLabelOrder(m)}, true
}

// sameQueryStepsKeys compares two keys: their texts and Prometheus' label order.
func sameQueryStepsKeys(a, b queryStepsSeriesKeys) bool {
	return a.labels == b.labels && a.fold == b.fold && slices.Equal(a.prom.names, b.prom.names) && maps.Equal(a.prom.values, b.prom.values)
}

func checkQueryStepsKeys(t *testing.T, metric []byte) {
	t.Helper()
	want, wantOK := queryStepsKeysReference(metric)
	got, ok := queryStepsKeysOf(metric)
	if ok != wantOK || ok && !sameQueryStepsKeys(got, want) {
		t.Fatalf("queryStepsKeysOf(%.80q) = %v %.80q %.80q, want %v %.80q %.80q", metric, ok, got.labels, got.fold, wantOK, want.labels, want.fold)
	}
	if flat, flatOK := queryStepsKeysOfFlat(metric); flatOK && (!wantOK || !sameQueryStepsKeys(flat, want)) {
		t.Fatalf("queryStepsKeysOfFlat(%.80q) = %.80q, json.Unmarshal reads %v %.80q", metric, flat.labels, wantOK, want.labels)
	}
}

// conformance: quality/query-range-settled-steps
func TestQueryStepsKeysOfMatchesUnmarshal(t *testing.T) {
	many := make([]string, 0, 20000)
	for i := range 20000 {
		many = append(many, `"l`+strconv.Itoa(i)+`":"v`+strconv.Itoa(i%7)+`"`)
	}
	long := strings.Repeat("x", 1<<20)
	for _, tc := range []struct {
		metric string
		flat   bool // read without json.Unmarshal
	}{
		{`{}`, true},
		{`{"app":"payment-service","msg":"payment refunded"}`, true},
		{`{"msg":"b","app":"a"}`, true},                       // names out of order
		{`{"a":"1","a":"2"}`, false},                          // a name twice: the last one, as json.Unmarshal keeps
		{`{"b":"1","a":"x","b":"2"}`, false},                  // a name twice, apart
		{`{"a":"say \"hi\""}`, false},                         // an escaped quote
		{`{"a":"\u00e9"}`, false},                             // an escape
		{`{"a":"é","b":"日本"}`, true},                          // multi-byte text
		{"{\"a\":\"\xff\"}", false},                           // invalid UTF-8: json.Unmarshal writes U+FFFD
		{"{\"a\":\"\x01\"}", false},                           // a control byte: json.Unmarshal refuses it
		{`{ "a":"1"}`, false},                                 // a blank
		{`{"a":1}`, false},                                    // a number: json.Unmarshal refuses it
		{`{"a":"1",}`, false},                                 // a trailing comma: refused
		{`{"a"}`, false},                                      // no value: refused
		{`{"a":"1"`, false},                                   // cut: refused
		{`[]`, false},                                         // not an object: refused
		{`null`, false},                                       // json.Unmarshal reads no labels
		{`{"":""}`, true},                                     // an empty name
		{`{"a":"` + long + `"}`, true},                        // a long value
		{`{` + strings.Join(many, ",") + `}`, true},           // many labels, out of order
		{`{` + strings.Join(many, ",") + `,"l7":"z"}`, false}, // many labels, one twice
	} {
		metric := []byte(tc.metric)
		checkQueryStepsKeys(t, metric)
		if _, flat := queryStepsKeysOfFlat(metric); flat != tc.flat {
			t.Errorf("queryStepsKeysOfFlat(%.60q) read it: %v, want %v", tc.metric, flat, tc.flat)
		}
	}
}

// FuzzQueryStepsKeysOfFlat: whatever the metric text, the keys and the refusal are json.Unmarshal's.
func FuzzQueryStepsKeysOfFlat(f *testing.F) {
	for _, seed := range []string{`{}`, `{"a":"1"}`, `{"b":"2","a":"1"}`, `{"a":"1","a":"2"}`, `{"a":"\""}`, "{\"a\":\"\xc3\"}", `{"a":"1",}`, `{"a" :"1"}`, `null`} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, metric []byte) {
		checkQueryStepsKeys(t, metric)
	})
}

// Merging settled pieces finds a series again by its metric text and reads its labels once: the same text in two
// pieces is one series, two texts of the same labels are refused, as before.
func TestMergeQueryStepsReadsLabelsOncePerSeries(t *testing.T) {
	names := []string{`{"status":"success","data":{"resultType":"matrix","result":[`, `]}}`, listedLogfmtStepsRoute, "v"}
	piece := func(from int64, metrics ...string) *statsExtentFragment {
		f := &statsExtentFragment{from: from, names: names}
		for _, m := range metrics {
			f.series = append(f.series, &statsExtentSeries{metric: []byte(m), points: []statsExtentPoint{{k: from, raw: []byte(`[` + strconv.FormatInt(from, 10) + `,"1"]`)}}})
		}
		return f
	}
	_, order, keys, ok := mergeQuerySteps([]*statsExtentFragment{piece(2, `{"a":"1"}`, `{"b":"2"}`), piece(1, `{"a":"1"}`)})
	if !ok || len(order) != 2 || len(order[0].points) != 2 || len(keys) != 2 || keys[0].labels != `{a="1"}` || keys[1].labels != `{b="2"}` {
		t.Fatalf("merge = %v, %d series, keys %v", ok, len(order), keys)
	}
	if _, _, _, ok := mergeQuerySteps([]*statsExtentFragment{piece(1, `{"a":"1","b":"2"}`), piece(2, `{"b":"2","a":"1"}`)}); ok {
		t.Fatal("one series written two ways was merged")
	}
	if _, _, _, ok := mergeQuerySteps([]*statsExtentFragment{piece(1, `{"a":1}`)}); ok {
		t.Fatal("a metric json.Unmarshal refuses was merged")
	}
}
