package pyjson

import (
	"bytes"
	"encoding/json"
	"math"
	"strings"
	"testing"
)

// The expected strings are Python's repr of each float.
var reprCases = []struct {
	in   float64
	want string
}{
	{0.1, "0.1"},
	{0.7037, "0.7037"},
	{1e+16, "1e+16"},
	{1000000000000000.0, "1000000000000000.0"},
	{1.2345678901234568e+17, "1.2345678901234568e+17"},
	{0.0001, "0.0001"},
	{1e-05, "1e-05"},
	{1.5e-05, "1.5e-05"},
	{0.0001, "0.0001"},
	{5e-324, "5e-324"},
	{1.7976931348623157e+308, "1.7976931348623157e+308"},
	{100.0, "100.0"},
	{2.5, "2.5"},
	{1e+22, "1e+22"},
	{1e+21, "1e+21"},
	{123456789.12345679, "123456789.12345679"},
	{0.30000000000000004, "0.30000000000000004"},
	{-1.5, "-1.5"},
	{9007199254740992.0, "9007199254740992.0"},
	{1e+100, "1e+100"},
	{1.2345678e-06, "1.2345678e-06"},
	{7.581454333883296e-148, "7.581454333883296e-148"},
	{3.818526826307957e+276, "3.818526826307957e+276"},
	{-8.689422815203739e-09, "-8.689422815203739e-09"},
	{-61535324.76195678, "-61535324.76195678"},
	{-6.604630556388117e-41, "-6.604630556388117e-41"},
	{-1.8439403708362157e-247, "-1.8439403708362157e-247"},
	{-1.6249118851359539e+137, "-1.6249118851359539e+137"},
	{1.0119387358662577e-121, "1.0119387358662577e-121"},
	{46362420766602.69, "46362420766602.69"},
	{1.0493676909823626e-229, "1.0493676909823626e-229"},
	{-2.448449741367939e-196, "-2.448449741367939e-196"},
	{1.9385454925996655e-270, "1.9385454925996655e-270"},
	{-46113666187.60066, "-46113666187.60066"},
	{75762560051096.34, "75762560051096.34"},
	{-146130228117653.75, "-146130228117653.75"},
	{-1.1075788789847875e-05, "-1.1075788789847875e-05"},
	{-8.050913805382457e-05, "-8.050913805382457e-05"},
	{-1.0361049405807897e+266, "-1.0361049405807897e+266"},
	{5.579451713956636e+18, "5.579451713956636e+18"},
	{-1.722163904151809e+103, "-1.722163904151809e+103"},
	{-1.3073860545454742e-266, "-1.3073860545454742e-266"},
	{1.6850358594039783e+19, "1.6850358594039783e+19"},
	{-8.861489653808229e+220, "-8.861489653808229e+220"},
	{-2.8608082598424195e+297, "-2.8608082598424195e+297"},
	{39113080744593.766, "39113080744593.766"},
	{9.292658946181226e+19, "9.292658946181226e+19"},
	{-791848380657.777, "-791848380657.777"},
	{-7.300335516718843e+293, "-7.300335516718843e+293"},
	{-4.300850760275896e-07, "-4.300850760275896e-07"},
	{-1.0181495857717883e+296, "-1.0181495857717883e+296"},
}

// conformance: quality/matrix-link-go, matrix-link-report
func TestFloatReprMatchesPython(t *testing.T) {
	for _, c := range reprCases {
		if got := FloatRepr(c.in); got != c.want {
			t.Errorf("FloatRepr(%v) = %s, want %s", c.in, got, c.want)
		}
	}
}

func TestNumbersKeepTheirKind(t *testing.T) {
	for in, want := range map[string]string{"5": "5", "-0": "0", "-7": "-7", "1.0": "1.0", "1e2": "100.0", "2.50": "2.5", "12345678901234567890": "12345678901234567890", "1E-7": "1e-07"} {
		if got := Number(json.Number(in)); got != want {
			t.Errorf("Number(%s) = %s, want %s", in, got, want)
		}
	}
}

func TestMarshalLayout(t *testing.T) {
	v, err := Decode([]byte(`{"z": [], "a": {}, "s": "\u00e9\u2028\ud83d\ude00\u0000\u007f\"\\", "n": null, "t": true, "f": 1.5, "i": 3, "l": [1, {"b": 2, "a": 1}]}`))
	if err != nil {
		t.Fatal(err)
	}
	want := "{\n  \"a\": {},\n  \"f\": 1.5,\n  \"i\": 3,\n  \"l\": [\n    1,\n    {\n      \"a\": 1,\n      \"b\": 2\n    }\n  ],\n  \"n\": null,\n  \"s\": \"\\u00e9\\u2028\\ud83d\\ude00\\u0000\\u007f\\\"\\\\\",\n  \"t\": true,\n  \"z\": []\n}\n"
	if got := Marshal(v); !bytes.Equal(got, []byte(want)) {
		t.Fatalf("%q\n%q", got, want)
	}
	if _, err := Decode([]byte(`{} {}`)); err == nil {
		t.Fatal("extra data accepted")
	}
	if _, err := Decode([]byte(`{`)); err == nil {
		t.Fatal("truncated document accepted")
	}
	negZero := math.Copysign(0, -1)
	for in, want := range map[float64]string{0: "0.0", negZero: "-0.0", math.Inf(1): "Infinity", math.Inf(-1): "-Infinity", math.NaN(): "NaN"} {
		if got := FloatRepr(in); got != want && in == in {
			t.Errorf("FloatRepr(%v) = %s, want %s", in, got, want)
		}
	}
	if FloatRepr(negZero) != "-0.0" {
		t.Error("negative zero")
	}
	if FloatRepr(math.NaN()) != "NaN" {
		t.Error("NaN")
	}
	var b bytes.Buffer
	encode(&b, []any{3, 2.5, struct{}{}}, 0)
	if !bytes.Contains(b.Bytes(), []byte("3,")) {
		t.Errorf("%q", b.String())
	}
}

// FileASCII and LineSortedASCII are json.dumps(v, indent=1, sort_keys=True) and json.dumps(v, sort_keys=True,
// separators=(",", ":")): Python's default ensure_ascii escapes every character outside printable ASCII, keys too.
// The wanted texts are what Python 3.14 writes for the same document.
func TestASCIILayoutsMatchPython(t *testing.T) {
	v, err := Decode([]byte(`{"z": [], "s": "\u00e9\u2192\ud83d\ude00\u007f", "k\u00e9": {"b": 2.0, "a": [1, null]}}`))
	if err != nil {
		t.Fatal(err)
	}
	file := "{\n \"k\\u00e9\": {\n  \"a\": [\n   1,\n   null\n  ],\n  \"b\": 2.0\n },\n \"s\": \"\\u00e9\\u2192\\ud83d\\ude00\\u007f\",\n \"z\": []\n}\n"
	if got := FileASCII(v); string(got) != file {
		t.Errorf("FileASCII:\n%q\nwant\n%q", got, file)
	}
	line := `{"k\u00e9":{"a":[1,null],"b":2.0},"s":"\u00e9\u2192\ud83d\ude00\u007f","z":[]}`
	if got := LineSortedASCII(v); string(got) != line {
		t.Errorf("LineSortedASCII:\n%s\nwant\n%s", got, line)
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestDecodeOrderedKeepsTheDocumentOrder(t *testing.T) {
	v, err := DecodeOrdered([]byte(`{"b": 1, "a": [ {"y": 1, "x": 2, "y": 3} ], "c": null}`))
	if err != nil {
		t.Fatal(err)
	}
	o := v.(*Object)
	if got := strings.Join(o.Keys, ","); got != "b,a,c" {
		t.Errorf("keys %s", got)
	}
	inner := o.Map["a"].([]any)[0].(*Object)
	if got := strings.Join(inner.Keys, ","); got != "y,x" || inner.Map["y"].(json.Number) != "3" {
		t.Errorf("duplicate key: %v %v", inner.Keys, inner.Map)
	}
	for _, bad := range []string{`{"a": 1`, `[1,`, `{"a": 1} x`, ``} {
		if _, err := DecodeOrdered([]byte(bad)); err == nil {
			t.Errorf("%q should not decode", bad)
		}
	}
}

// conformance: quality/census-sync-errors-go, census-sync-errors-report
func TestQuoteIsJSONDumpsOfAString(t *testing.T) {
	cases := []struct{ in, ascii, raw string }{
		{"plain", `"plain"`, `"plain"`},
		{"a\"b\\c\n\r\t\b\f\x01\x7f", `"a\"b\\c\n\r\t\b\f\u0001\u007f"`, "\"a\\\"b\\\\c\\n\\r\\t\\b\\f\\u0001\x7f\""},
		{"é✓𝄞", `"\u00e9\u2713\ud834\udd1e"`, `"é✓𝄞"`},
	}
	for _, c := range cases {
		if got := Quote(c.in); got != c.ascii {
			t.Errorf("Quote(%q) = %s, want %s", c.in, got, c.ascii)
		}
		if got := QuoteRaw(c.in); got != c.raw {
			t.Errorf("QuoteRaw(%q) = %s, want %s", c.in, got, c.raw)
		}
	}
}
