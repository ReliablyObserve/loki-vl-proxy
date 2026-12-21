package proxy

import (
	"cmp"
	"encoding/json"
	"fmt"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// appendSampleTextsReference is the first form of appendSampleTexts: the list decoded into one map per row. The fast
// reader must answer exactly as it does, rows, order, values and error text.
func appendSampleTextsReference(entry *manualSeriesSamples, bucket int64, list string, e exactRead) error {
	if !strings.HasPrefix(list, "[") {
		v, err := strconv.ParseFloat(list, 64)
		if err != nil {
			return &statsBucketsUnreadableError{"parse stats_query_range response: " + err.Error()}
		}
		entry.Samples = append(entry.Samples, rangeMetricSample{ts: bucket, value: v})
		if e.counts {
			entry.Counts = append(entry.Counts, rangeMetricSample{ts: bucket, value: 1})
		}
		return nil
	}
	var rows []map[string]string
	if err := json.Unmarshal([]byte(list), &rows); err != nil {
		return &statsBucketsUnreadableError{"parse stats_query_range response: " + err.Error()}
	}
	type sample struct {
		at   int64
		text string
	}
	read := make([]sample, 0, len(rows))
	for _, row := range rows {
		at, ok := parseVLTimeNanos(row["_time"])
		if !ok {
			return &statsBucketsUnreadableError{"parse stats_query_range response: row time " + strings.ToValidUTF8(row["_time"], "?")}
		}
		read = append(read, sample{at: at, text: row[e.textField]})
	}
	slices.SortFunc(read, func(a, b sample) int { return cmp.Or(cmp.Compare(a.at, b.at), strings.Compare(a.text, b.text)) })
	for _, s := range read {
		v, ok := convertUnwrapValue(s.text, e.conv)
		if !ok {
			continue
		}
		entry.Samples = append(entry.Samples, rangeMetricSample{ts: bucket, value: v})
		if e.counts {
			entry.Counts = append(entry.Counts, rangeMetricSample{ts: bucket, value: 1})
		}
	}
	return nil
}

func sampleListOf(n int, shuffle bool) string {
	var b strings.Builder
	b.WriteByte('[')
	for i := 0; i < n; i++ {
		j := i
		if shuffle {
			j = (i * 7) % n
		}
		if i > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"_time":"2026-12-01T10:%02d:%02d.%09dZ","__lvp_amount":"%d.%02d"}`, j/60%60, j%60, (j%3)*100, j%97, j%100)
	}
	b.WriteByte(']')
	return b.String()
}

func TestAppendSampleTextsMatchesReference(t *testing.T) {
	e := exactRead{textField: "__lvp_amount", conv: ""}
	lists := []string{
		sampleListOf(0, false), sampleListOf(1, false), sampleListOf(50, false), sampleListOf(50, true),
		`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"1"},{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"1.5"},{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"1.25"}]`,
		`[{"__lvp_amount":"1","_time":"2026-12-01T10:00:00Z"}]`,
		` [ { "_time" : "2026-12-01T10:00:00Z" , "__lvp_amount" : "7" } ] `,
		`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"1","extra":"x"}]`,
		`[{"_time":"2026-12-01T10:00:00Z"}]`,
		`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"1","__lvp_amount":"2"}]`,
		`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"\u0031.5"}]`,
		`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"nine"}]`,
		`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":1}]`,
		`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":null}]`,
		`[{"_time":"nope","__lvp_amount":"1"}]`,
		`[{"_time":"1796119200000000000","__lvp_amount":"3"}]`,
		`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"1"}`,
		`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"1"},]`,
		`[1,2]`, `[]x`, `[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"1"}] trailing`,
		`NaN`, `12.5`, `bad`,
	}
	for _, conv := range []string{"", "duration", "bytes"} {
		e.conv = conv
		for _, counts := range []bool{false, true} {
			e.counts = counts
			for _, list := range lists {
				var want, got manualSeriesSamples
				wantErr := appendSampleTextsReference(&want, 42, list, e)
				gotErr := appendSampleTexts(&got, 42, list, e)
				if (wantErr == nil) != (gotErr == nil) || wantErr != nil && wantErr.Error() != gotErr.Error() {
					t.Fatalf("conv %q list %.80q: error %v, reference %v", conv, list, gotErr, wantErr)
				}
				if wantErr == nil && fmt.Sprint(want) != fmt.Sprint(got) {
					t.Fatalf("conv %q list %.80q: samples %v counts %v, reference %v %v", conv, list, got.Samples, got.Counts, want.Samples, want.Counts)
				}
			}
		}
	}
}

func FuzzAppendSampleTextsMatchesReference(f *testing.F) {
	f.Add(sampleListOf(3, true), uint8(0))
	f.Add("[{\"_time\":\"0\",\"\x1f\":\"\"}]", uint8(0))
	f.Add(`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"\u00e9\"\\"}]`, uint8(1))
	f.Add(`[{"_time":"2026-12-01T10:00:00Z","__lvp_amount":"1 \ud83d\ude00"}]`, uint8(2))
	f.Fuzz(func(t *testing.T, list string, mode uint8) {
		e := exactRead{textField: "__lvp_amount", conv: []string{"", "duration", "bytes"}[mode%3], counts: mode&4 != 0}
		var want, got manualSeriesSamples
		wantErr := appendSampleTextsReference(&want, 42, list, e)
		gotErr := appendSampleTexts(&got, 42, list, e)
		if (wantErr == nil) != (gotErr == nil) || wantErr != nil && wantErr.Error() != gotErr.Error() {
			t.Fatalf("error %v, reference %v", gotErr, wantErr)
		}
		if wantErr == nil && fmt.Sprint(want) != fmt.Sprint(got) {
			t.Fatalf("samples %v, reference %v", got, want)
		}
	})
}

func TestAppendSampleTextsRandomListsMatchReference(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	e := exactRead{textField: "__lvp_amount", counts: true}
	for n := 0; n < 300; n++ {
		var b strings.Builder
		b.WriteByte('[')
		for i, rows := 0, rng.Intn(40); i < rows; i++ {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `{"_time":"2026-12-01T10:00:%02d.%09dZ","__lvp_amount":"%d.%d"}`, rng.Intn(5), rng.Intn(3), rng.Intn(50), rng.Intn(1000))
		}
		b.WriteByte(']')
		var want, got manualSeriesSamples
		if err := appendSampleTextsReference(&want, 9, b.String(), e); err != nil {
			t.Fatal(err)
		}
		if err := appendSampleTexts(&got, 9, b.String(), e); err != nil {
			t.Fatal(err)
		}
		if fmt.Sprint(want) != fmt.Sprint(got) {
			t.Fatalf("list %s: got %v, reference %v", b.String(), got.Samples, want.Samples)
		}
	}
}

func TestUnquoteJSONStringMatchesJSON(t *testing.T) {
	for _, raw := range []string{
		`""`, `"a"`, `"[{\"_time\":\"x\"}]"`, `"\\ \/ \b \f \n \r \t"`, `"\u0041\u00e9\u20ac"`, `"\ud83d\ude00"`,
		`"\ud83d"`, `"\ud83dx"`, `"\ude00"`, `"\ud83d\u0041"`, "\"caf\xc3\xa9\"", "\"bad\xff\xfe\"", "\"\xed\xa0\x80\"",
	} {
		var want string
		if err := json.Unmarshal([]byte(raw), &want); err != nil {
			t.Fatalf("%q does not parse: %v", raw, err)
		}
		got, ok := unquoteJSONString(nil, []byte(raw))
		if !ok {
			// the reference path: the caller falls back to json.Unmarshal, which must be the answer
			continue
		}
		if string(got) != want {
			t.Errorf("%q: got %q, want %q", raw, got, want)
		}
	}
	rng := rand.New(rand.NewSource(11))
	alphabet := []string{`\"`, `\\`, `\/`, `\n`, `\u00e9`, `\ud83d\ude00`, `\ud83d`, `\ude00`, `a`, `Z`, `é`, `€`, "\xff", " ", `\u0000`}
	for n := 0; n < 2000; n++ {
		var b strings.Builder
		for i, parts := 0, rng.Intn(12); i < parts; i++ {
			b.WriteString(alphabet[rng.Intn(len(alphabet))])
		}
		raw := `"` + b.String() + `"`
		var want string
		if json.Unmarshal([]byte(raw), &want) != nil {
			continue
		}
		if got, ok := unquoteJSONString(nil, []byte(raw)); ok && string(got) != want {
			t.Fatalf("%q: got %q, want %q", raw, got, want)
		}
	}
}

// The reader holds one decoded bucket at a time: its allocations do not grow with the rows (the rows' own samples
// aside), so the memory of a read is bounded by the response bound and not by a copy per row.
func TestAppendSampleTextsAllocationsStayBounded(t *testing.T) {
	e := exactRead{textField: "__lvp_amount"}
	list := sampleListOf(400, true)
	entry := manualSeriesSamples{Samples: make([]rangeMetricSample, 0, 1024)}
	allocs := testing.AllocsPerRun(20, func() {
		entry.Samples = entry.Samples[:0]
		if err := appendSampleTexts(&entry, 1, list, e); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > 6 {
		t.Fatalf("%v allocations for a 400-row bucket, want at most 6 (a map and a string per row before)", allocs)
	}
}
