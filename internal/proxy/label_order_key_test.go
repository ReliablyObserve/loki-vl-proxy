package proxy

import (
	"math/rand"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// labelOrderKeyCases are label sets whose order and metric text are easy to get wrong: a value that is a prefix of
// another followed by a space or a byte below the separators, a name that is a prefix of another, the empty set,
// bytes encoding/json escapes, and text that is not UTF-8.
var labelOrderKeyCases = []map[string]string{
	{},
	{"a": ""},
	{"a": "x"},
	{"a": "x y"},
	{"a": "x!"},
	{"a": "x\x00"},
	{"a": "x\x01"},
	{"a": "x\x02"},
	{"a": "x\x03"},
	{"a": "x", "b": ""},
	{"ab": "x"},
	{"a\x00": "x"},
	{"a\x02b": "x"},
	{"msg": "payment processed", "tx_id": "tx-1"},
	{"msg": "payment", "tx_id": "tx-1"},
	{"msg": `say "hi" <b>&amp;</b>`},
	{"msg": "é\xffz"},
	{"__error__": "LogfmtParserErr", "a": "1"},
}

// A label-order key sorts as Loki orders series (orderedLabelSet.compare), reads back to its labels, and writes the
// metric the answer's encoder writes for the label map.
//
// conformance: semantics/logfmt-identity-without-busy-service
func TestLabelOrderKeyOrdersAndWritesAsTheLabelMap(t *testing.T) {
	sets := slices.Clone(labelOrderKeyCases)
	rng := rand.New(rand.NewSource(7))
	alphabet := []string{"", "\x00", "\x01", "\x02", "\x03", " ", "!", "\"", "a", "b", "ab", "é", "\xff"}
	for range 400 {
		set := map[string]string{}
		for range rng.Intn(4) {
			set["n"+alphabet[rng.Intn(len(alphabet))]] = alphabet[rng.Intn(len(alphabet))] + alphabet[rng.Intn(len(alphabet))]
		}
		sets = append(sets, set)
	}
	for _, set := range sets {
		key, _ := appendLabelOrderKey(nil, nil, set)
		if got := labelOrderKeyLabels(string(key)); !reflect.DeepEqual(got, set) {
			t.Fatalf("%q read back as %q from %q", set, got, key)
		}
		if got, want := string(labelOrderKeyMetric(string(key))), rawMetricJSON(set); got != want {
			t.Fatalf("%q writes %s, the label map %s", set, got, want)
		}
	}
	for i, a := range sets {
		ka, _ := appendLabelOrderKey(nil, nil, a)
		for _, b := range sets[i+1:] {
			kb, _ := appendLabelOrderKey(nil, nil, b)
			want := prepareLabelOrder(a).compare(prepareLabelOrder(b))
			if got := strings.Compare(string(ka), string(kb)); labelOrderSign(got) != labelOrderSign(want) {
				t.Fatalf("%q vs %q: keys compare %d, label sets %d", a, b, got, want)
			}
		}
	}
	for _, bad := range []string{"a", "a\x00x", "a\x01", "\x02", "\x02\x05", "a\x00x\x01\x00"} {
		if _, ok := labelOrderKeyPairs(bad); ok {
			t.Fatalf("%q read as a key", bad)
		}
	}
}

func labelOrderSign(n int) int {
	switch {
	case n < 0:
		return -1
	case n > 0:
		return 1
	}
	return 0
}

// FuzzLabelOrderKey holds the key to the label map on any label set: it reads back exactly, writes the label map's
// metric, sorts as the label sets compare, and reading any text as a key never panics.
func FuzzLabelOrderKey(f *testing.F) {
	f.Add("a", "x", "a", "x y", "")
	f.Add("a\x00", "\x01", "a", "\x02\x03", "\x02")
	f.Fuzz(func(t *testing.T, n1, v1, n2, v2, raw string) {
		labelOrderKeyPairs(raw)
		labelOrderKeyMetric(raw)
		a, b := map[string]string{n1: v1}, map[string]string{n2: v2, n1 + "z": v1}
		ka, _ := appendLabelOrderKey(nil, nil, a)
		kb, _ := appendLabelOrderKey(nil, nil, b)
		for _, c := range []struct {
			set map[string]string
			key []byte
		}{{a, ka}, {b, kb}} {
			if got := labelOrderKeyLabels(string(c.key)); !reflect.DeepEqual(got, c.set) {
				t.Fatalf("%q read back as %q", c.set, got)
			}
			if got, want := string(labelOrderKeyMetric(string(c.key))), rawMetricJSON(c.set); got != want {
				t.Fatalf("%q writes %s, want %s", c.set, got, want)
			}
		}
		if got, want := labelOrderSign(strings.Compare(string(ka), string(kb))), labelOrderSign(prepareLabelOrder(a).compare(prepareLabelOrder(b))); got != want {
			t.Fatalf("%q vs %q: keys %d, label sets %d", a, b, got, want)
		}
	})
}
