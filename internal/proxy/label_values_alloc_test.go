package proxy

import (
	stdjson "encoding/json"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"testing"
)

// labelValueSamples are values json.Marshal writes plainly and values it
// escapes: quotes, backslashes, HTML characters, control bytes, non-ASCII,
// U+2028/U+2029 and invalid UTF-8.
var labelValueSamples = []string{
	"", "pod-7f9c-x1", "a\"b", `a\b`, "<script>", "a&b", "a>b", "tab\there", "nl\n", "\x00\x1f\x7f",
	"zażółć", "日本", "line sep ", "bad\xff\xfeutf8", "\xc3", " ", "~!@#$%^*()_+{}|:?",
}

func randomLabelValue(r *rand.Rand) string {
	var b strings.Builder
	for n := r.IntN(12); n > 0; n-- {
		switch r.IntN(4) {
		case 0:
			b.WriteByte(byte(r.IntN(256)))
		case 1:
			b.WriteString(labelValueSamples[r.IntN(len(labelValueSamples))])
		default:
			b.WriteByte(byte('a' + r.IntN(26)))
		}
	}
	return b.String()
}

func marshalLabelsResponse(labels []string) []byte {
	if len(labels) == 0 {
		return []byte("{\"status\":\"success\"}\n")
	}
	out, _ := stdjson.Marshal(map[string]interface{}{"status": "success", "data": labels})
	return out
}

// The label answer and the listing size the response cap sees are byte for
// byte json.Marshal's for populated lists. Empty lists match Loki's status-only answer.
// conformance: semantics/label-values-large-answer-allocations, loki_api_v1_label_name_values
func TestLokiLabelsResponseMatchesMarshal(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	lists := [][]string{nil, {}, {""}, labelValueSamples}
	for i := 0; i < 500; i++ {
		list := make([]string, r.IntN(20))
		for j := range list {
			list[j] = randomLabelValue(r)
		}
		lists = append(lists, list)
	}
	for _, list := range lists {
		if got, want := lokiLabelsResponse(list), marshalLabelsResponse(list); string(got) != string(want) {
			t.Fatalf("lokiLabelsResponse(%q):\n got %s\nwant %s", list, got, want)
		}
		for _, v := range list {
			want, _ := stdjson.Marshal(v)
			if got := jsonStringLen(v); got != len(want) {
				t.Fatalf("jsonStringLen(%q) = %d, want %d", v, got, len(want))
			}
		}
	}
}

// Decoding with the capacity hint gives the entry a plain decode gives, and
// a crafted "h" array never sizes past a fifth of the input.
// conformance: semantics/label-values-large-answer-allocations
func TestDecodeInventoryEntryCapacityHint(t *testing.T) {
	r := rand.New(rand.NewPCG(3, 4))
	for i := 0; i < 300; i++ {
		e := inventoryEntry{Rows: int64(r.IntN(100)) - 1, Checked: r.Int64()}
		for n := r.IntN(40); n > 0; n-- {
			e.Values = append(e.Values, randomLabelValue(r))
			e.Hits = append(e.Hits, int64(r.IntN(1000)))
		}
		raw, _ := stdjson.Marshal(e)
		got, ok := decodeInventoryEntry(raw)
		if !ok {
			t.Fatalf("decode %s", raw)
		}
		var want inventoryEntry // invalid UTF-8 decodes as U+FFFD: compare with a plain decode
		if err := stdjson.Unmarshal(raw, &want); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got.Values, want.Values) || !slices.Equal(got.Hits, want.Hits) || got.Rows != want.Rows || got.Checked != want.Checked {
			t.Fatalf("decode %s = %+v, want %+v", raw, got, want)
		}
		if len(e.Values) > 0 && cap(got.Values) != len(e.Values) {
			t.Fatalf("capacity %d for %d values", cap(got.Values), len(e.Values))
		}
	}
	for _, raw := range []string{`{"h":[` + strings.Repeat(",", 1000) + `]}`, `{"v":["a"],"h":[1`, `{"h":[]}`, `{"v":[]}`, `"h":[`} {
		if n := inventoryEntryLen([]byte(raw)); n > len(raw)/5 {
			t.Fatalf("hint %d for %d bytes", n, len(raw))
		}
		if _, ok := decodeInventoryEntry([]byte(raw)); ok && strings.Contains(raw, ",,") {
			t.Fatalf("decoded a malformed entry %q", raw)
		}
	}
}

// Sorting then compacting gives what the set of seen values gave: the sorted
// distinct non-empty values of every candidate's listing.
// conformance: semantics/label-values-large-answer-allocations
func TestSortedCompactMatchesSeenSet(t *testing.T) {
	r := rand.New(rand.NewPCG(5, 6))
	for i := 0; i < 300; i++ {
		var values []string
		seen := map[string]struct{}{}
		want := []string{}
		for c := r.IntN(3) + 1; c > 0; c-- {
			for n := r.IntN(30); n > 0; n-- {
				v := []string{"", "a", "b", "pod-1", "pod-10", "pod-2"}[r.IntN(6)]
				if r.IntN(3) == 0 {
					v = randomLabelValue(r)
				}
				if v == "" {
					continue
				}
				values = append(values, v)
				if _, ok := seen[v]; !ok {
					seen[v] = struct{}{}
					want = append(want, v)
				}
			}
		}
		sort.Strings(want)
		sort.Strings(values)
		if got := slices.Compact(values); !slices.Equal(got, want) {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
}

// FuzzLabelValuesEncoding holds the label answer encoding to json.Marshal and
// the decoding capacity hint to a plain decode, on any input.
func FuzzLabelValuesEncoding(f *testing.F) {
	for _, s := range labelValueSamples {
		f.Add(s, []byte(`{"v":["`+s+`"],"h":[1],"r":1,"c":2}`))
	}
	f.Add("x", []byte(`{"h":[,,,]}`))
	f.Fuzz(func(t *testing.T, value string, raw []byte) {
		list := []string{value, value + "x", ""}
		if got, want := lokiLabelsResponse(list), marshalLabelsResponse(list); string(got) != string(want) {
			t.Fatalf("lokiLabelsResponse(%q) = %s, want %s", list, got, want)
		}
		if n := inventoryEntryLen(raw); n < 0 || n > len(raw)/5 {
			t.Fatalf("hint %d for %d bytes", n, len(raw))
		}
		var plain inventoryEntry
		plainOK := stdjson.Unmarshal(raw, &plain) == nil && len(plain.Hits) == len(plain.Values)
		got, ok := decodeInventoryEntry(raw)
		if ok != plainOK {
			t.Fatalf("decode ok %v, plain %v for %q", ok, plainOK, raw)
		}
		if ok && (!slices.Equal(got.Values, plain.Values) || !slices.Equal(got.Hits, plain.Hits) || got.Rows != plain.Rows || got.Checked != plain.Checked) {
			t.Fatalf("decode %q = %+v, plain %+v", raw, got, plain)
		}
	})
}
