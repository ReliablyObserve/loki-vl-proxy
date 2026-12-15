package proxy

import (
	"context"
	stdjson "encoding/json"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/klauspost/compress/s2"
)

// The logfmt identity route's reads, kept with the stats extent cache (stats_extent_cache.go). A request whose window
// the cache holds sends VictoriaLogs nothing: the stats read's buckets come from the extent cache, the field listings
// and the series probe read only the buckets it does not hold (logfmtIdentityUncovered), and the exact reads of the
// rows the screen marks come from the buckets kept here, a split of the stats read's buckets per entry
// (logfmtIdentityRowsChunk), read again only where none is kept. Both follow the extent cache's rules: only buckets
// that ended before -query-range-freshness are kept, for -query-range-extent-cache-ttl counted from their oldest
// read, under the stats read's key (its text, grid, tenant scope with its deletes, and credentials), in the response
// cache's tiers (memory, disk, peers).

// logfmtIdentityRowsKeyPrefix keys the exact reads' buckets: the stats extent key of the window's stats read and the
// split (logfmtIdentityRowsCache.key).
const logfmtIdentityRowsKeyPrefix = "lfidrows:v1:"

// logfmtIdentityRowsChunk is one entry: the samples the exact reads gave the buckets [From, To] of one split (bucket
// indexes of the stats read's grid, statsExtentRequest), summed per series and bucket, and the lines the reads
// returned per bucket, which the row bound counts as a read of the buckets would.
type logfmtIdentityRowsChunk struct {
	From   int64                      `json:"f"`
	To     int64                      `json:"t"`
	ReadAt int64                      `json:"r"`
	Lines  map[int64]int              `json:"l,omitempty"`
	Series []logfmtIdentityRowsSeries `json:"s,omitempty"`
}

// logfmtIdentityRowsSeries is one series of a chunk: its labels, its value per bucket and, for a bytes function, the
// buckets that hold a line (a line of no bytes too).
type logfmtIdentityRowsSeries struct {
	Metric  map[string]string `json:"m"`
	Values  map[int64]float64 `json:"v,omitempty"`
	Present []int64           `json:"p,omitempty"`
}

// logfmtIdentityRowsRecord collects what the exact reads of one request give, beside the answer they add to: samples
// per series at their bucket's left edge, and the lines returned per bucket.
type logfmtIdentityRowsRecord struct {
	series map[string]*logfmtIdentityRowsSeries
	lines  map[int64]int
}

func newLogfmtIdentityRowsRecord() *logfmtIdentityRowsRecord {
	return &logfmtIdentityRowsRecord{series: map[string]*logfmtIdentityRowsSeries{}, lines: map[int64]int{}}
}

func (r *logfmtIdentityRowsRecord) sample(key string, labels map[string]string, edge int64, value float64, present bool) {
	s := r.series[key]
	if s == nil {
		s = &logfmtIdentityRowsSeries{Metric: labels, Values: map[int64]float64{}}
		r.series[key] = s
	}
	s.Values[edge] += value
	if present {
		s.Present = append(s.Present, edge)
	}
}

// logfmtIdentityRowsCache is the kept buckets of the exact reads of one stats read.
type logfmtIdentityRowsCache struct {
	p          *Proxy
	req        *statsExtentRequest
	lastStored int64
	chunks     map[int64]*logfmtIdentityRowsChunk
}

// logfmtIdentityExtentRequest is the extent cache's request of the window's stats read and the last bucket it keeps,
// ok false when the cache does not answer the read: the same conditions as statsExtentPost.
func (p *Proxy) logfmtIdentityExtentRequest(ctx context.Context, params url.Values) (*statsExtentRequest, int64, bool) {
	if p.cache == nil || p.queryRangeExtentCacheTTL <= 0 || p.cache.MaxEntrySizeBytes() <= 0 {
		return nil, 0, false
	}
	if on, _ := ctx.Value(statsExtentRequestKey{}).(bool); !on {
		return nil, 0, false
	}
	if fetch, _ := ctx.Value(statsExtentFetchKey{}).(bool); fetch {
		return nil, 0, false
	}
	req, ok := p.statsExtentRequestFor(ctx, params)
	if !ok {
		return nil, 0, false
	}
	horizon := cache.Now().Add(-p.queryRangeFreshness).UnixNano()
	return req, statsExtentFloorDiv(horizon+req.offset, req.step) - 1, true
}

// logfmtIdentityEdgeSpan is the span (from, to] of whole buckets [first, last] of req's grid: bucket k holds
// VictoriaLogs' [edge(k), edge(k+1)), Loki's (edge(k)-1ns, edge(k+1)-1ns] (setSlidingStatsRangeParams).
func logfmtIdentityEdgeSpan(req *statsExtentRequest, first, last int64) (from, to time.Time) {
	return time.Unix(0, req.edge(first)-1), time.Unix(0, req.edge(last+1)-1)
}

// logfmtIdentityRows loads the kept buckets of the exact reads of the stats read params, nil when the extent cache does
// not answer the read.
func (p *Proxy) logfmtIdentityRows(ctx context.Context, params url.Values) *logfmtIdentityRowsCache {
	req, lastStored, ok := p.logfmtIdentityExtentRequest(ctx, params)
	if !ok {
		return nil
	}
	c := &logfmtIdentityRowsCache{p: p, req: req, lastStored: lastStored, chunks: map[int64]*logfmtIdentityRowsChunk{}}
	if lastStored < req.first {
		return c
	}
	ttl := int64(p.queryRangeExtentCacheTTL)
	now := cache.Now().UnixNano()
	for j := statsExtentFloorDiv(req.first, req.chunk); j <= statsExtentFloorDiv(statsExtentMin(req.last, lastStored), req.chunk); j++ {
		raw, _, ok := p.cacheGetWithTier(ctx, p.cache, c.key(j))
		if !ok {
			continue
		}
		chunk, ok := decodeLogfmtIdentityRowsChunk(raw)
		if !ok || chunk.From < j*req.chunk || chunk.To >= (j+1)*req.chunk || chunk.From > chunk.To || now-chunk.ReadAt >= ttl {
			continue
		}
		c.chunks[j] = chunk
	}
	return c
}

func (c *logfmtIdentityRowsCache) key(j int64) string {
	return logfmtIdentityRowsKeyPrefix + strings.TrimPrefix(c.req.chunkKey(j), statsExtentKeyPrefix)
}

// uncovered is the bucket range [first, last] the kept chunks do not hold, from the first bucket none holds to the
// last (the buckets between are read again), ok false when they hold every bucket of the window.
func (c *logfmtIdentityRowsCache) uncovered() (first, last int64, ok bool) {
	covered := make([][2]int64, 0, len(c.chunks))
	for _, chunk := range c.chunks {
		if lo, hi := max(chunk.From, c.req.first), statsExtentMin(chunk.To, c.req.last); lo <= hi {
			covered = append(covered, [2]int64{lo, hi})
		}
	}
	gaps := statsExtentGaps(c.req.first, c.req.last, covered)
	if len(gaps) == 0 {
		return 0, 0, false
	}
	return gaps[0][0], gaps[len(gaps)-1][1], true
}

// addKept adds the kept samples of the window's buckets outside [readFirst, readLast] (the buckets read again) to
// series, holding the series limit as a read does, and returns the lines the row bound counts for them.
func (c *logfmtIdentityRowsCache) addKept(ctx context.Context, series map[string]manualSeriesSamples, readFirst, readLast int64, bytesFunc bool, limit int) (int, error) {
	inWindow := func(k int64) bool {
		return k >= c.req.first && k <= c.req.last && (k < readFirst || k > readLast)
	}
	edge := func(k int64) int64 { return c.req.edge(k) - 1 }
	js := make([]int64, 0, len(c.chunks))
	for j := range c.chunks {
		js = append(js, j)
	}
	sort.Slice(js, func(a, b int) bool { return js[a] < js[b] })
	lines := 0
	for _, j := range js {
		chunk := c.chunks[j]
		for k, n := range chunk.Lines {
			if inWindow(k) {
				lines += n
			}
		}
		for _, s := range chunk.Series {
			key := canonicalLabelsKey(s.Metric)
			entry, seen := series[key]
			added := false
			for k, v := range s.Values {
				if !inWindow(k) {
					continue
				}
				if !seen && !added {
					if err := seriesLimitCollecting(ctx, len(series), limit); err != nil {
						return lines, err
					}
					entry.Metric = s.Metric
				}
				added = true
				entry.Samples = append(entry.Samples, rangeMetricSample{ts: edge(k), value: v})
			}
			if bytesFunc {
				for _, k := range s.Present {
					if inWindow(k) {
						entry.PresentBuckets = append(entry.PresentBuckets, edge(k))
						added = true
					}
				}
			}
			if added {
				series[key] = entry
			}
		}
	}
	return lines, nil
}

// store keeps what rec read for the whole buckets [first, last]: per split, joined with the split's kept buckets
// when the two ranges meet (the new read wins where both hold a bucket), only buckets the extent cache keeps.
func (c *logfmtIdentityRowsCache) store(rec *logfmtIdentityRowsRecord, first, last int64) {
	ttl := c.p.queryRangeExtentCacheTTL
	now := cache.Now().UnixNano()
	index := func(edge int64) int64 { return statsExtentFloorDiv(edge+1+c.req.offset, c.req.step) }
	for j := statsExtentFloorDiv(first, c.req.chunk); j <= statsExtentFloorDiv(statsExtentMin(last, c.lastStored), c.req.chunk); j++ {
		lo, hi := max(first, j*c.req.chunk), statsExtentMin(last, (j+1)*c.req.chunk-1, c.lastStored)
		if lo > hi {
			continue
		}
		next := &logfmtIdentityRowsChunk{From: lo, To: hi, ReadAt: now, Lines: map[int64]int{}}
		bySeries := map[string]*logfmtIdentityRowsSeries{}
		take := func(key string, s *logfmtIdentityRowsSeries, keep func(int64) bool, k func(int64) int64) {
			for at, v := range s.Values {
				if b := k(at); keep(b) {
					out := bySeries[key]
					if out == nil {
						out = &logfmtIdentityRowsSeries{Metric: s.Metric, Values: map[int64]float64{}}
						bySeries[key] = out
					}
					out.Values[b] += v
				}
			}
			for _, at := range s.Present {
				if b := k(at); keep(b) {
					out := bySeries[key]
					if out == nil {
						out = &logfmtIdentityRowsSeries{Metric: s.Metric, Values: map[int64]float64{}}
						bySeries[key] = out
					}
					out.Present = append(out.Present, b)
				}
			}
		}
		read := func(b int64) bool { return b >= lo && b <= hi }
		if old := c.chunks[j]; old != nil && old.From <= hi+1 && lo <= old.To+1 {
			if old.From >= lo && old.To <= hi {
				old = nil // the read holds every bucket the old entry does
			}
			if old != nil {
				next.From, next.To, next.ReadAt = statsExtentMin(old.From, lo), max(old.To, hi), statsExtentMin(old.ReadAt, now)
				kept := func(b int64) bool { return b < lo || b > hi }
				for k, n := range old.Lines {
					if kept(k) {
						next.Lines[k] = n
					}
				}
				for _, s := range old.Series {
					take(canonicalLabelsKey(s.Metric), &s, kept, func(b int64) int64 { return b })
				}
			}
		}
		for edge, n := range rec.lines {
			if b := index(edge); read(b) {
				next.Lines[b] += n
			}
		}
		for key, s := range rec.series {
			take(key, s, read, index)
		}
		keys := make([]string, 0, len(bySeries))
		for key := range bySeries {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			s := bySeries[key]
			sort.Slice(s.Present, func(a, b int) bool { return s.Present[a] < s.Present[b] })
			s.Present = dedupeSortedInt64(s.Present)
			next.Series = append(next.Series, *s)
		}
		entryTTL := ttl - time.Duration(now-next.ReadAt)
		if entryTTL <= 0 {
			continue
		}
		if raw, ok := encodeLogfmtIdentityRowsChunk(next); ok {
			c.chunks[j] = next
			c.p.cache.SetWithTTL(c.key(j), raw, entryTTL)
		}
	}
}

func dedupeSortedInt64(v []int64) []int64 {
	if len(v) < 2 {
		return v
	}
	out := v[:1]
	for _, x := range v[1:] {
		if x != out[len(out)-1] {
			out = append(out, x)
		}
	}
	return out
}

func encodeLogfmtIdentityRowsChunk(c *logfmtIdentityRowsChunk) ([]byte, bool) {
	raw, err := stdjson.Marshal(c)
	if err != nil {
		return nil, false
	}
	return s2.Encode(nil, raw), true
}

func decodeLogfmtIdentityRowsChunk(raw []byte) (*logfmtIdentityRowsChunk, bool) {
	b, err := s2.Decode(nil, raw)
	if err != nil {
		return nil, false
	}
	var c logfmtIdentityRowsChunk
	if stdjson.Unmarshal(b, &c) != nil {
		return nil, false
	}
	return &c, true
}
