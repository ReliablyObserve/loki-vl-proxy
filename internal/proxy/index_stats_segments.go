package proxy

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// Segmented /index/stats.
//
// The proxy answers index/stats with the lines of the window (entries) and the
// streams that have a line in it (streams, chunks one per stream), exactly
// (registry quality/index-stats-streams-differ). The line count is additive over
// disjoint time ranges, the stream count is not: a stream with lines in two
// segments is one stream. So a segment holds its line count and the 64-bit
// hashes of its streams (from stats by (_stream_id) count()), and the window's
// answer is the union of the segments' streams with their lines summed: the
// same numbers as one count() and count_uniq_hash(_stream_id) over the window
// (a 64-bit hash per stream, as count_uniq_hash counts).
//
// Segments pay off only where VictoriaLogs' read is slow: a selector of stream
// labels alone is counted from the stream index in milliseconds, and its
// per-stream segment rows would cost more than the one count. So the
// whole-window read stays the route; a query whose whole-window read took
// -index-stats-segments-after or more, or timed out, is read from segments for
// statsSegmentSplitTTL (a `:slow` mark under its segment key base, read from
// the replica's own memory, so the default route costs no disk or peer lookup).
//
// The window is split, kept and read like an instant volume
// (volume_segments.go): sealed segments in the shared read cache (memory, disk
// and the owner peer), edges from VictoriaLogs on every request, a fill that
// times out split into one call per segment, and the whole-window call when the
// streams of the segments exceed -backend-max-buffered-response-bytes for the
// request or VictoriaLogs rejects the segment query. A refresh of Explore's
// query editor moves the window by seconds, so it reads only the edges.

// indexStatsSegmentKeyVersion versions the index/stats segment cache keys.
const indexStatsSegmentKeyVersion = "vlidxseg-v1"

// indexStatsSegmentStats is the stats pipe of a segment: one row per stream
// with its lines.
var indexStatsSegmentStats = " " + logsql.PipeStats{
	By:    []logsql.GroupKey{{Field: "_stream_id"}},
	Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "entries"}},
}.String()

// indexStatsSlowKey is the mark that sends a query's index/stats to segments.
func (p *Proxy) indexStatsSlowKey(ctx context.Context, logsqlQuery string) string {
	if p.indexStatsSegmentsAfter < 0 || !p.metadataInventoryEnabled() {
		return ""
	}
	base, _ := p.statsSegmentKeyBase(ctx, indexStatsSegmentKeyVersion, logsqlQuery+indexStatsSegmentStats)
	return base + ":slow"
}

// indexStatsReadsSegments reports whether the query's index/stats is read from
// segments: its whole-window read was slow or timed out within the last
// statsSegmentSplitTTL.
func (p *Proxy) indexStatsReadsSegments(ctx context.Context, slowKey string) bool {
	if slowKey == "" {
		return false
	}
	if p.indexStatsSegmentsAfter == 0 {
		return true
	}
	// The replica's own memory only: the default route asks no disk or peer.
	// Each replica learns a slow query from its own read.
	_, slow := p.cachePeek(ctx, p.cache, slowKey)
	return slow
}

// noteIndexStatsWholeRead marks the query for segments when its whole-window
// read took -index-stats-segments-after or more, or timed out.
func (p *Proxy) noteIndexStatsWholeRead(slowKey string, took time.Duration, err error) {
	if slowKey == "" || (took < p.indexStatsSegmentsAfter && !timedOutOrAborted(err)) {
		return
	}
	p.cache.SetWithTTL(slowKey, []byte("1"), statsSegmentSplitTTL)
}

// indexStatsStreamBytes is what one stream of a window costs the request's
// sum: its hash and the set's overhead.
const indexStatsStreamBytes = 16

// computeIndexStatsSegmented answers index/stats from segments. handled is
// false when the window is not segmented or must be read whole.
func (p *Proxy) computeIndexStatsSegmented(ctx context.Context, logsqlQuery, start, end string) ([]byte, bool, error) {
	startNs, okStart := parseLokiTimeToUnixNano(strings.TrimSpace(start))
	endNs, okEnd := parseLokiTimeToUnixNano(strings.TrimSpace(end))
	if !okStart || !okEnd || endNs == math.MaxInt64 {
		return nil, false, nil
	}
	endNs++ // Loki's end is inclusive (indexStatsVLEnd)
	sum, handled, err := p.readStatsSegments(ctx, startNs, endNs, statsSegmentRead{
		keyVersion: indexStatsSegmentKeyVersion,
		operation:  "index_stats_segments",
		statsQuery: logsqlQuery + indexStatsSegmentStats,
		runQuery: func(startNs, endNs, _ int64) string {
			return logsqlQuery + statsWindowClip(startNs, endNs) + indexStatsSegmentStats
		},
		kind: indexStatsSegmentKind{},
	})
	if !handled || err != nil {
		return nil, handled, err
	}
	total := sum.(*indexStatsSum)
	return indexStatsBody(int64(len(total.streams)), int64(total.entries)), true, nil
}

// indexStatsVLEnd is the VictoriaLogs end of an index/stats window. Loki counts
// a line at end; VictoriaLogs reads end as exclusive (since v1.36.0), so the
// end it is sent is one nanosecond later.
func indexStatsVLEnd(end string) string {
	vl := formatVLTimestamp(end)
	if ns, err := strconv.ParseInt(vl, 10, 64); err == nil && ns < math.MaxInt64 {
		return strconv.FormatInt(ns+1, 10)
	}
	return vl
}

// indexStatsSegmentKind keeps an index/stats segment as its lines and the
// sorted hashes of its streams.
type indexStatsSegmentKind struct{}

// indexStatsPart is one segment: its lines and its streams' hashes, sorted
// and unique, as little-endian 64-bit words (the cached form, so a kept
// segment is summed without copying it).
type indexStatsPart struct {
	words []byte
}

func newIndexStatsPart(entries uint64, streams []uint64) indexStatsPart {
	words := make([]byte, 8*(1+len(streams)))
	binary.LittleEndian.PutUint64(words, entries)
	for i, h := range streams {
		binary.LittleEndian.PutUint64(words[8*(i+1):], h)
	}
	return indexStatsPart{words: words}
}

func (part indexStatsPart) entries() uint64 { return binary.LittleEndian.Uint64(part.words) }

// indexStatsStreamHash is the 64-bit FNV-1a hash of a stream id.
func indexStatsStreamHash(id []byte) uint64 {
	h := uint64(14695981039346656037)
	for _, c := range id {
		h ^= uint64(c)
		h *= 1099511628211
	}
	return h
}

// parseDecimal reads an unsigned decimal count without allocating.
func parseDecimal(b []byte) (uint64, bool) {
	if len(b) == 0 || len(b) > 20 {
		return 0, false
	}
	var n uint64
	for _, c := range b {
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if n > (math.MaxUint64-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	return n, true
}

func (indexStatsSegmentKind) parse(body []byte, index map[int64]int) ([]statsSegmentPart, error) {
	n := 1
	if index != nil {
		n = len(index)
	}
	entries := make([]uint64, n)
	streams := make([][]uint64, n)
	parser := volumeSegmentFJPool.Get()
	defer releaseFJParser(&volumeSegmentFJPool, parser, len(body))
	v, err := parser.ParseBytes(body)
	if err != nil {
		if len(bytes.TrimSpace(body)) > 0 {
			// Not VictoriaLogs JSON: a failed call, never kept as an empty segment.
			return nil, errVLBodyNotJSON
		}
		v = nil
	}
	if v != nil {
		for _, item := range v.GetArray("data", "result") {
			hash := indexStatsStreamHash(item.GetStringBytes("metric", "_stream_id"))
			points := item.GetArray("values")
			if index == nil {
				points = points[:0]
				if value := item.Get("value"); value != nil {
					points = append(points, value)
				}
			}
			for _, point := range points {
				arr := point.GetArray()
				if len(arr) < 2 {
					continue
				}
				lines, ok := parseDecimal(arr[1].GetStringBytes())
				if !ok {
					continue
				}
				slot := 0
				if index != nil {
					ts, err := arr[0].Float64()
					if err != nil {
						continue
					}
					i, ok := index[int64(math.Round(ts))*int64(time.Second)]
					if !ok {
						return nil, errVolumeSegmentBucket
					}
					slot = i
				}
				entries[slot] += lines
				streams[slot] = append(streams[slot], hash)
			}
		}
	}
	out := make([]statsSegmentPart, n)
	for i := range out {
		slices.Sort(streams[i])
		out[i] = newIndexStatsPart(entries[i], slices.Compact(streams[i]))
	}
	return out, nil
}

// encode is the part's cached form.
func (part indexStatsPart) encode() ([]byte, error) { return part.words, nil }

func (indexStatsSegmentKind) decode(raw []byte) (statsSegmentPart, bool) {
	if len(raw) < 8 || len(raw)%8 != 0 {
		return nil, false
	}
	return indexStatsPart{words: raw}, true
}

func (indexStatsSegmentKind) newSum(budget int64) statsSegmentSum {
	return &indexStatsSum{streams: map[uint64]struct{}{}, budget: budget}
}

// indexStatsSum is the window's lines and the union of its streams, within
// the bytes one whole-window answer may have.
type indexStatsSum struct {
	mu      sync.Mutex
	entries uint64
	streams map[uint64]struct{}
	budget  int64
}

func (s *indexStatsSum) addPart(p statsSegmentPart) error {
	part := p.(indexStatsPart)
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries += part.entries()
	for at := 8; at+8 <= len(part.words); at += 8 {
		h := binary.LittleEndian.Uint64(part.words[at:])
		if _, ok := s.streams[h]; ok {
			continue
		}
		if s.budget > 0 && int64(len(s.streams)+1)*indexStatsStreamBytes > s.budget {
			return errVolumeSegmentTooLarge
		}
		s.streams[h] = struct{}{}
	}
	return nil
}
