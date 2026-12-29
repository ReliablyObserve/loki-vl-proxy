package report

import (
	"encoding/json"
	"math"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

func decode(t *testing.T, s string) any {
	t.Helper()
	v, err := pyjson.DecodeOrdered([]byte(s))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// The Python semantics the rules lean on, each checked against what python3 answers.
func TestPythonSemantics(t *testing.T) {
	for _, c := range []struct {
		a, b string
		eq   bool
	}{{"1", "1.0", true}, {"true", "1", true}, {"[1,2]", "[1.0,2]", true}, {`{"a":1}`, `{"a":1.0}`, true},
		{`"1"`, "1", false}, {"null", "0", false}, {"null", "null", true}, {`[1]`, `[1,2]`, false}, {`{"a":1}`, `{"b":1}`, false},
		{`{"a":1}`, `[1]`, false}, {`"x"`, `"x"`, true}, {`[1]`, `"x"`, false}} {
		if got := equalTo(decode(t, c.a), decode(t, c.b)); got != c.eq {
			t.Errorf("%s == %s: %v", c.a, c.b, got)
		}
	}
	for s, want := range map[string]bool{"0": false, "0.0": false, "-0": false, `""`: false, "[]": false, "{}": false, "null": false,
		"false": false, "1": true, "0.5": true, `"x"`: true, "[0]": true, `{"a":0}`: true, "true": true} {
		if got := truthy(decode(t, s)); got != want {
			t.Errorf("bool(%s) = %v", s, got)
		}
	}
	if truthy([]string{}) || !truthy([]string{"a"}) || !truthy(struct{}{}) {
		t.Error("truthy of Go values")
	}
	if got := repr(decode(t, `[1,"a",{"k":null}]`)); got != "[1, 'a', {'k': None}]" {
		t.Errorf("repr: %s", got)
	}
	if got := repr("it's"); got != `"it's"` {
		t.Errorf("repr: %s", got)
	}
	if got := repr(`a\b'"`); got != `'a\\b\'"'` {
		t.Errorf("repr: %s", got)
	}
	for v, want := range map[any]string{true: "True", false: "False", nil: "None", 1e16: "1e+16", math.Nextafter(0.3, 1): "0.30000000000000004",
		json.Number("12345678901234567890"): "1.2345678901234567e+19"} {
		if got := str(v); got != want {
			t.Errorf("str(%v) = %s, want %s", v, got, want)
		}
	}
	if round(num{f: 2.675}, 2) != 2.67 || !math.Signbit(round(num{f: -0.0001}, 3).(float64)) || !math.IsNaN(round(num{f: math.NaN()}, 2).(float64)) ||
		round(num{i: 7, isInt: true}, 3) != json.Number("7") {
		t.Error("round")
	}
	if f, err := pyFloat("1e400"); err != nil || !math.IsInf(f, 1) {
		t.Errorf("float('1e400'): %v %v", f, err)
	}
	if _, err := pyFloat("x"); err == nil {
		t.Error("float('x') reads")
	}
	if !math.IsNaN(pyMax(math.NaN(), 1e-9)) || pyMax(1, 2) != 2 {
		t.Error("max")
	}
	if n, ok := numOf(int64(3)); !ok || !n.isInt || n.i != 3 {
		t.Error("numOf int64")
	}
	if _, ok := numOf(json.Number("1.2.3")); ok {
		t.Error("a broken number reads")
	}
	if _, ok := numOf("1"); ok || isNumber(true) {
		t.Error("a string or a bool is no number")
	}
	if hashKey(1) != hashKey(json.Number("1.0")) || hashKey(nil) == hashKey("") || hashKey([]any{}) == hashKey("") {
		t.Error("hashKey")
	}
	if has(1, "a") || get(1, "a") != nil {
		t.Error("get of a non-object")
	}
	if add(1, 2) != 3 || add(1, 0.5) != 1.5 {
		t.Error("add")
	}
	if finiteNonNegative(math.Inf(1)) || finiteNonNegative(-1) || finiteNonNegative("1") || !finiteNonNegative(json.Number("0")) {
		t.Error("finiteNonNegative")
	}
}

// The reference rules on the forms the recorded runs hold seldom.
func TestReferenceForms(t *testing.T) {
	for s, want := range map[string]string{
		`{"reference_incomplete":"loki_timeout","status":200}`:                         "loki_timeout",
		`{"status":0,"signature":"ERR context deadline: timed out"}`:                   "loki_timeout",
		`{"status":0,"signature":"ERR Remote end closed connection without response"}`: "loki_disconnected",
		`{"status":0,"signature":null}`:                                                "",
		`{"status":0,"signature":12}`:                                                  "",
		`{"status":502}`:                                                               "",
	} {
		if got := referenceFailure(decode(t, s)); got != want {
			t.Errorf("%s: %q", s, got)
		}
	}
	if referenceFailure([]any{}) != "" {
		t.Error("a list is no row")
	}
	if cacheAnsweredWhole(nil) || cacheAnsweredWhole(decode(t, `{"result":{"entriesRequested":0}}`)) ||
		!cacheAnsweredWhole(decode(t, `{"statsResult":{"entriesRequested":3},"result":{"entriesRequested":2,"entriesFound":2}}`)) {
		t.Error("cacheAnsweredWhole")
	}
	if cacheServed(nil) || !cacheServed(decode(t, `{"labelResult":{"bytesReceived":5}}`)) {
		t.Error("cacheServed")
	}
	if sumCache(nil) != nil {
		t.Error("no counters sum to nothing")
	}
	if got := sumCache([]*obj{decode(t, `{"cache":{"result":{"a":1,"b":null},"x":3}}`).(*obj), decode(t, `{"cache":{"result":{"a":0.5}}}`).(*obj)}); string(pyjson.Line(got)) != `{"result":{"a":1.5,"b":0},"x":{}}` {
		t.Errorf("sumCache: %s", pyjson.Line(got))
	}
	if parity("series=1 points=2 sum=x", "series=1 points=2 sum=y", 1) != "differs" {
		t.Error("an unreadable sum differs")
	}
	if _, ok := pct(nil, 0.5); ok {
		t.Error("no percentile of nothing")
	}
	if v, _ := pct([]num{{i: 1, isInt: true}, {i: 4, isInt: true}}, 0.5); v != 2.5 {
		t.Errorf("pct of ints: %v", v)
	}
	if combined([]string{"same", "same series, sum ±0.10%"}, true) != "same series, sum ±0.10%" || combined([]string{"same"}, false) != "same" {
		t.Error("combined")
	}
	if completeRuns([]any{0, 1}, "2") || completeRuns([]any{0, 2}, 2) {
		t.Error("completeRuns")
	}
	if m := median([]any{nil, 3}); m == nil || len(m.(*obj).Keys) != 0 {
		t.Errorf("a delta that is no object counts as an empty one: %v", m)
	}
	if median([]any{nil}) != nil {
		t.Error("no delta, no median")
	}
	if v := warmSeconds([]*obj{decode(t, `{"seconds":2}`).(*obj)}); len(v) != 1 || v[0].i != 2 {
		t.Error("one run is its own warm time")
	}
	e := decode(t, `{"original_window_correctness":{"matrix":{"proof":{"complete":true,"targets":null}},"refresh":{"proof":{"complete":false}},"x":null}}`).(*obj)
	if got := provenParity(e, "pr"); len(got) != 1 || !got[hashKey(nil)] {
		t.Errorf("provenParity: %v", got)
	}
}
