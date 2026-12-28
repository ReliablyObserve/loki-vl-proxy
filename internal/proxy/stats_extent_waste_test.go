package proxy

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"reflect"
	"runtime"
	"testing"
)

func wasteChunk(series, points int) *statsExtentChunk {
	c := &statsExtentChunk{from: 100, to: int64(100 + points - 1), readAt: 1_700_000_000_000_000_000, names: []string{`{"status":"success","data":{"resultType":"matrix","result":[`, `]}}`}}
	for s := 0; s < series; s++ {
		se := &statsExtentSeries{name: c.names[0], metric: []byte(fmt.Sprintf(`{"app":"a%d","currency":"USD"}`, s)), labelKey: []byte(fmt.Sprintf("a%d|USD", s))}
		for p := 0; p < points; p++ {
			se.points = append(se.points, statsExtentPoint{k: int64(100 + p), raw: []byte(fmt.Sprintf(`[%d,"%d.%02d"]`, 1_800_000_000+p*60, (s*7+p)%977, p%100))})
		}
		c.series = append(c.series, se)
	}
	return c
}

// The entry's bytes are what mixed-version peers read: the encoding must not change.
func TestStatsExtentChunkEncodingIsUnchanged(t *testing.T) {
	if raceDetectorEnabled { // the detector drops pooled buffers at random and adds its own allocations
		t.Skip("allocation bounds are measured without the race detector")
	}
	raw, err := encodeStatsExtentChunk(wasteChunk(40, 120))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	const want = "80b9d5ddd824921329494111e12fce0605d1309d5b6ebb1b489255d7ea99575c"
	if got := hex.EncodeToString(sum[:]); got != want {
		t.Fatalf("encoded entry sha256 %s, want %s", got, want)
	}
	back, err := decodeStatsExtentChunk(raw)
	if err != nil {
		t.Fatal(err)
	}
	again, err := encodeStatsExtentChunk(back)
	if err != nil || !bytes.Equal(again, raw) {
		t.Fatalf("decode and encode again changed the entry (err %v)", err)
	}
}

// allocatedBytes is the fewest bytes f allocates over a few runs. One run can also pay for what is not f's: a garbage
// collection empties the pooled buffers f reuses, and another goroutine may allocate while f is measured.
func allocatedBytes(f func()) uint64 {
	fewest := uint64(math.MaxUint64)
	for range 5 {
		var a, b runtime.MemStats
		runtime.ReadMemStats(&a)
		f()
		runtime.ReadMemStats(&b)
		if got := b.TotalAlloc - a.TotalAlloc; got < fewest {
			fewest = got
		}
	}
	return fewest
}

// Encoding writes into one buffer of the size it needs: the allocations are the entry, its compressed form and a
// copy of that, not a doubling buffer on top.
func TestStatsExtentEncodeAllocationsStayBounded(t *testing.T) {
	if raceDetectorEnabled { // the detector drops pooled buffers at random and adds its own allocations
		t.Skip("allocation bounds are measured without the race detector")
	}
	c := wasteChunk(200, 300)
	payload := 0
	for _, s := range c.series {
		for _, p := range s.points {
			payload += len(p.raw) + 2
		}
	}
	_, _ = encodeStatsExtentChunk(c) // the scratch buffers are kept between entries: measure a steady state
	got := allocatedBytes(func() { _, _ = encodeStatsExtentChunk(c) })
	if got > uint64(payload)*2 {
		t.Fatalf("encode allocated %d bytes for %d bytes of points, want at most 2x", got, payload)
	}
}

// Decoding sizes each series' points once.
func TestStatsExtentDecodeAllocationsStayBounded(t *testing.T) {
	if raceDetectorEnabled { // the detector drops pooled buffers at random and adds its own allocations
		t.Skip("allocation bounds are measured without the race detector")
	}
	raw, _ := encodeStatsExtentChunk(wasteChunk(200, 300))
	decoded, _ := decodeStatsExtentChunk(raw)
	payload := 0
	for _, s := range decoded.series {
		for _, p := range s.points {
			payload += len(p.raw) + 2
		}
	}
	got := allocatedBytes(func() { _, _ = decodeStatsExtentChunk(raw) })
	// the decompressed entry once, the points' headers once (24 bytes a point), the series
	if limit := uint64(payload)*2 + uint64(200*300*24)*3/2; got > limit {
		t.Fatalf("decode allocated %d bytes, want at most %d", got, limit)
	}
}

// slice gives the buckets inside the range, as the loop over every point did, and shares no array a later append
// could write through.
func TestStatsExtentSliceMatchesFilter(t *testing.T) {
	c := wasteChunk(5, 50)
	for _, r := range [][2]int64{{100, 149}, {110, 120}, {90, 105}, {145, 300}, {0, 50}, {120, 119}, {100, 100}, {149, 149}} {
		got := c.slice(r[0], r[1])
		want := &statsExtentFragment{from: max(c.from, r[0]), to: statsExtentMin(c.to, r[1]), names: c.names, readAt: c.readAt}
		for _, series := range c.series {
			var points []statsExtentPoint
			for _, point := range series.points {
				if point.k >= want.from && point.k <= want.to {
					points = append(points, point)
				}
			}
			if len(points) > 0 {
				want.series = append(want.series, &statsExtentSeries{name: series.name, metric: series.metric, labelKey: series.labelKey, points: points})
			}
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("slice %v differs from the filter", r)
		}
		for _, s := range got.series {
			if cap(s.points) != len(s.points) {
				t.Fatalf("slice %v: capacity %d beyond length %d: an append would write into the cached entry", r, cap(s.points), len(s.points))
			}
		}
	}
}

func TestStatsExtentSliceAllocationsStayBounded(t *testing.T) {
	if raceDetectorEnabled { // the detector drops pooled buffers at random and adds its own allocations
		t.Skip("allocation bounds are measured without the race detector")
	}
	c := wasteChunk(200, 300)
	got := allocatedBytes(func() { _ = c.slice(c.from, c.to) })
	if limit := uint64(200) * 400; got > limit { // the series headers, not the points
		t.Fatalf("slice of the whole chunk allocated %d bytes, want at most %d", got, limit)
	}
}

func queryStepsBodyOf(series, points int) []byte {
	var b bytes.Buffer
	b.WriteString(`{"status":"success","data":{"resultType":"matrix","result":[`)
	for s := 0; s < series; s++ {
		if s > 0 {
			b.WriteByte(',')
		}
		fmt.Fprintf(&b, `{"metric":{"app":"a%d"},"values":[`, s)
		for p := 0; p < points; p++ {
			if p > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, `[%d,"%d.%02d"]`, 1_800_000_000+p*60, (s*7+p)%977, p%100)
		}
		b.WriteString(`]}`)
	}
	b.WriteString(`]}}`)
	return b.Bytes()
}

// The points of a parsed answer sit in one array sized from the text, and a series' window of it cannot grow into the
// next one's; the parse allocates the points once (32 bytes each), the check copy of the body, and little else.
func TestParseQueryStepsAnswerAllocationsStayBounded(t *testing.T) {
	if raceDetectorEnabled { // the detector drops pooled buffers at random and adds its own allocations
		t.Skip("allocation bounds are measured without the race detector")
	}
	body := queryStepsBodyOf(100, 600)
	grid := queryStepsGrid{step: int64(60 * 1e9), phase: 0, root: false}
	first, last := int64(1_800_000_000/60), int64(1_800_000_000/60+599)
	grid.first, grid.last = first, last
	f, ok := parseQueryStepsAnswer(body, grid, first, last)
	if !ok {
		t.Skip("fixture not on the grid this build reads")
	}
	for i, s := range f.series {
		if len(s.points) != 600 || cap(s.points) != 600 {
			t.Fatalf("series %d: %d points, capacity %d", i, len(s.points), cap(s.points))
		}
		s.points = append(s.points, statsExtentPoint{k: -1})
	}
	for i, s := range f.series {
		if s.points[0].k == -1 || len(s.points) != 601 {
			t.Fatalf("series %d: an append reached another series' points", i)
		}
	}
	got := allocatedBytes(func() { _, _ = parseQueryStepsAnswer(body, grid, first, last) })
	if limit := uint64(len(body)) + uint64(100*600*32)*3/2; got > limit {
		t.Fatalf("parse allocated %d bytes for a %d byte answer of %d points, want at most %d", got, len(body), 100*600, limit)
	}
}
