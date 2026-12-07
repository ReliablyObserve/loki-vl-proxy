package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"sort"
	"strings"
	"testing"

	fj "github.com/valyala/fastjson"
)

// A body the proxy rewrote in memory is handed to the next reader as it is: the same bytes, no copy, and the body is
// empty afterwards. A body something already read from is read as any other body.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestMemoryBodyHandOff(t *testing.T) {
	b := []byte(`{"status":"success"}`)
	body := newMemoryBody(b)
	got, err := readBodyLimited(body, 1<<20)
	if err != nil || !bytes.Equal(got, b) || &got[0] != &b[0] {
		t.Fatalf("readBodyLimited = %q, %v: want the held bytes themselves", got, err)
	}
	if rest, _ := io.ReadAll(body); len(rest) != 0 {
		t.Fatalf("the body still reads %q after the hand-off", rest)
	}
	partial := newMemoryBody([]byte("abcdef"))
	if _, err := partial.Read(make([]byte, 2)); err != nil {
		t.Fatal(err)
	}
	if got, err := readBodyKnownSize(partial, 6, 1<<20); err != nil || string(got) != "cdef" {
		t.Fatalf("a read body: %q, %v, want the rest", got, err)
	}
	if _, ok := takeMemoryBody(strings.NewReader("x")); ok {
		t.Fatal("a body of another kind is taken")
	}
}

// Every reader gives a held body the answer it gives the same bytes read from the network: the bytes, or the bound's
// error with the bytes up to it.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestMemoryBodyLimits(t *testing.T) {
	b := []byte("0123456789")
	for _, limit := range []int64{0, 5, 9, 10, 11, 100} {
		for name, read := range map[string]func(io.Reader) ([]byte, error){
			"limited": func(r io.Reader) ([]byte, error) { return readBodyLimited(r, limit) },
			"known":   func(r io.Reader) ([]byte, error) { return readBodyKnownSize(r, int64(len(b)), limit) },
		} {
			if name == "known" && limit == 0 {
				continue // a known size passes a limit of 0 to readBodyLimited, which reads without one
			}
			want, wantErr := read(bytes.NewReader(b))
			got, gotErr := read(newMemoryBody(bytes.Clone(b)))
			if !bytes.Equal(got, want) || !errors.Is(gotErr, errBodyTooLarge) != !errors.Is(wantErr, errBodyTooLarge) {
				t.Errorf("%s, limit %d: held %q, %v; read %q, %v", name, limit, got, gotErr, want, wantErr)
			}
		}
	}
}

// The bucket read of a held answer counts its series in place and answers as it does reading the answer: the series
// limit's error past the limit, the body bound's error past the bound, the answer otherwise.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestReadStatsBucketBodyHeld(t *testing.T) {
	answer := func(series int) []byte {
		var b strings.Builder
		b.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
		for i := range series {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `{"metric":{"__name__":"c","s":"%d"},"values":[[1,"1"]]}`, i)
		}
		b.WriteString(`]}}`)
		return []byte(b.String())
	}
	old := maxStatsBucketResponseBytes
	t.Cleanup(func() { maxStatsBucketResponseBytes = old })
	p := &Proxy{}
	for _, tc := range []struct {
		series, limit int
		bound         int64
	}{
		{3, 5, 1 << 20}, {5, 5, 1 << 20}, {6, 5, 1 << 20}, {40, 5, 1 << 20}, {3, 5, 100}, {40, 5, 100}, {3, 0, 1 << 20},
	} {
		maxStatsBucketResponseBytes = tc.bound
		b := answer(tc.series)
		want, wantErr := p.readStatsBucketBody(context.Background(), bytes.NewReader(b), int64(len(b)), tc.limit, 1)
		got, gotErr := p.readStatsBucketBody(context.Background(), newMemoryBody(bytes.Clone(b)), int64(len(b)), tc.limit, 1)
		if !bytes.Equal(got, want) || fmt.Sprint(gotErr) != fmt.Sprint(wantErr) {
			t.Errorf("%d series, limit %d, bound %d: held %d bytes, %v; read %d bytes, %v", tc.series, tc.limit, tc.bound, len(got), gotErr, len(want), wantErr)
		}
	}
}

// statsGroupID names a group as the sorted, joined "key=value" texts of its fields, the result's name left out, also
// for keys that sort apart from their texts ("a" before "a+" as keys, after it as texts).
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestStatsGroupIDJoinedOrder(t *testing.T) {
	reference := func(metric *fj.Object) string {
		var parts []string
		metric.Visit(func(key []byte, v *fj.Value) {
			if string(key) != "__name__" {
				parts = append(parts, string(key)+"="+string(v.GetStringBytes()))
			}
		})
		sort.Strings(parts)
		return strings.Join(parts, "\xff")
	}
	rnd := rand.New(rand.NewSource(7))
	names := []string{"a", "a+", "a_b", "a=", "b", "__name__", "__lvp_sid", "__lw", "", "ab"}
	values := []string{"", "x", "=", "a=b", `{k="v"}`, "\xff"}
	var parser fj.Parser
	if got := statsGroupID(nil); got != "" {
		t.Fatalf("statsGroupID(nil) = %q", got)
	}
	for i := 0; i < 2000; i++ {
		obj := map[string]string{}
		for range rnd.Intn(len(names) + 1) {
			obj[names[rnd.Intn(len(names))]] = values[rnd.Intn(len(values))]
		}
		raw, _ := json.Marshal(obj)
		v, err := parser.ParseBytes(raw)
		if err != nil {
			t.Fatal(err)
		}
		if got, want := statsGroupID(v.GetObject()), reference(v.GetObject()); got != want {
			t.Fatalf("statsGroupID(%s) = %q, want %q", raw, got, want)
		}
	}
}

// canonicalLabelsKey writes each quote of a value escaped, as it did by replacing them in a copy.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestCanonicalLabelsKeyEscapes(t *testing.T) {
	reference := func(labels map[string]string) string {
		keys := make([]string, 0, len(labels))
		for k := range labels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		var b strings.Builder
		b.WriteByte('{')
		for i, k := range keys {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(k + `="` + strings.ReplaceAll(labels[k], `"`, `\"`) + `"`)
		}
		return b.String() + "}"
	}
	for _, labels := range []map[string]string{
		{"a": `"`}, {"a": `""x"`, "b": "plain"}, {"__lvp_sid": `{__lvp_p_m="GET",_stream="{env=\"p\"}"}`}, {"a": `x"`, "b": `"y`},
	} {
		if got, want := canonicalLabelsKey(labels), reference(labels); got != want {
			t.Errorf("canonicalLabelsKey(%v) = %q, want %q", labels, got, want)
		}
	}
}
