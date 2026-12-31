package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash/maphash"
	"math"
	"net/url"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// The settled buckets of a busy sum without (a leaf past the line ceiling whose line read is folded into the sum's
// groups as it is named, logfmtIdentityLineCollector.prefold) are kept as the stats extent cache keeps VictoriaLogs'
// buckets: one entry per split of the bucket grid (statsExtentRequest), stored off the request path, read from memory,
// the disk tier and the peer fleet, for -query-range-extent-cache-ttl, nothing newer than -query-range-freshness. An
// entry holds the sum's groups of its buckets, each under its label-order key with one value per bucket, so a bucket
// of a group is the sum of its lines' buckets: the lines' buckets add across buckets and across entries, and the
// groups of a window are the union of its entries' groups. A repeated window reads nothing from VictoriaLogs; a moved
// or refreshed one reads only the buckets no entry holds, one line read over the span from the first to the last of
// them. The series limit is held on the union of the groups, as on one read of the whole window; a window whose read
// names a line with __error__ answers Loki's pipeline error and stores nothing, so a stored bucket never holds one.
//
// The key is the query's own answer key without its range (queryStepsBaseKey: the query, its step, the answer
// profile, the tenant and forwarded identity) and the line read's arguments but its range (statsExtentRequestFor:
// the selector and the bucket grid), so two requests share entries only where they name the same groups from the
// same buckets.

// identityFoldHoursPrefix versions the entries.
const identityFoldHoursPrefix = "identity-fold:v1:"

// identityFoldValueName is the one result name of an entry: a bucket's folded value.
const identityFoldValueName = "v"

// identityFoldHours is the stored buckets of one busy sum's window and the span its line read reads.
type identityFoldHours struct {
	req        *statsExtentRequest
	lastStored int64
	// chunks are the stored entries of the window's splits, kept encoded: each is decoded when it is folded in or
	// merged with, one at a time, so a window's entries are never held decoded together.
	chunks map[int64]*identityFoldChunk
	// first and last are the window's buckets that a step reads (non-gapped grid: every bucket from first to last).
	first, last int64
	// span is the buckets the line read reads: from the first bucket no entry holds to the last; read is false when
	// entries hold every bucket of the window.
	span [2]int64
	read bool
	// fetchStart anchors the grid the read's bucket times are snapped to (snapSlidingBucketTimestamp): a bucket's time
	// is its edge without the edge's nanosecond shift.
	fetchStart time.Time
}

// bucketTime is the time the line read's bucket k is named by (its edge snapped to the read's grid).
func (h *identityFoldHours) bucketTime(k int64) int64 {
	return snapSlidingBucketNanos(h.req.edge(k), h.fetchStart, time.Duration(h.req.step))
}

// bucketOf is the bucket a bucket time names (bucketTime's inverse: the edge nearest it).
func (h *identityFoldHours) bucketOf(ts int64) int64 {
	return statsExtentFloorDiv(ts+h.req.step/2+h.req.offset, h.req.step)
}

// identityFoldHoursFor is the stored buckets of the window of params (the line read's arguments) for a sum whose
// answer key is fold.hoursKey, or nil where they are not kept: no key, a grid whose steps leave buckets unread (a
// step above the range), the extent cache off, a read the cache cannot split.
func (p *Proxy) identityFoldHoursFor(ctx context.Context, fold *identityLeafFold, params url.Values, grid logfmtIdentityGrid, fetchStart time.Time) *identityFoldHours {
	if fold == nil || fold.hoursKey == "" || grid.gapped() || !p.queryRangeExtentCache || p.cache == nil || p.queryRangeExtentCacheTTL <= 0 || p.cache.MaxEntrySizeBytes() <= 0 {
		return nil
	}
	read, ok := p.statsExtentRequestFor(ctx, params)
	if !ok {
		return nil
	}
	req := *read
	sum := sha256.Sum256([]byte(fold.hoursKey + "\x00" + read.key))
	req.key = identityFoldHoursPrefix + hex.EncodeToString(sum[:]) + credentialScopeMark(p.contextScopeFingerprint(ctx))
	h := &identityFoldHours{req: &req, first: req.first, last: req.last, fetchStart: fetchStart}
	// The buckets past the grid's last step are in the read (its end is inclusive) but no step reads them.
	for h.last >= h.first {
		if _, ok := grid.stepReading(h.bucketTime(h.last), req.step); ok {
			break
		}
		h.last--
	}
	for h.first <= h.last {
		if _, ok := grid.stepReading(h.bucketTime(h.first), req.step); ok {
			break
		}
		h.first++
	}
	if h.first > h.last {
		return nil
	}
	horizon := cache.Now().Add(-p.queryRangeFreshness).UnixNano()
	h.lastStored = statsExtentFloorDiv(horizon+req.offset, req.step) - 1
	if h.lastStored >= h.first {
		p.statsExtentPending.wait(ctx, req.key)
		h.chunks = p.loadIdentityFoldChunks(ctx, &req, h.lastStored)
	}
	var covered [][2]int64
	for _, c := range h.chunks {
		if from, to := max(c.from, h.first), statsExtentMin(c.to, h.last); from <= to {
			covered = append(covered, [2]int64{from, to})
		}
	}
	if gaps := statsExtentGaps(h.first, h.last, covered); len(gaps) > 0 {
		h.span, h.read = [2]int64{gaps[0][0], gaps[len(gaps)-1][1]}, true
	}
	outcome := "miss"
	switch {
	case !h.read:
		outcome = "hit"
	case h.span != [2]int64{h.first, h.last}:
		outcome = "partial"
	}
	p.observeInternalOperation(ctx, "identity_fold_hours", outcome, 0)
	return h
}

// whole reports a window no entry holds a bucket of: the line read reads it all.
func (h *identityFoldHours) whole() bool {
	return h == nil || h.read && h.span == [2]int64{h.first, h.last}
}

// heldAll reports whether the stored buckets hold the whole window: nothing is read, so neither the bound nor the
// stored-fields proof is asked again. Every stored bucket was read under both, is older than the freshness horizon
// and keeps the series limit as it is folded in (addStored), so the answer is the one those reads gave.
func (h *identityFoldHours) heldAll() bool {
	return h != nil && !h.read
}

// lineSpan is the span (from, to] the line read of a window reads (the buckets no entry holds), read false when the
// entries hold every bucket, none when they hold none. Its buckets are kept here, folded, so the line read is not also
// assembled and kept by the stats extent cache: a busy window's read is hundreds of megabytes of lines, which the
// extent cache would hold whole before the first group is named and keep beside the folded buckets.
func (h *identityFoldHours) lineSpan() (from, to time.Time, read bool, heldGroups int, none bool) {
	if h == nil {
		return from, to, false, 0, false
	}
	gap := [2]int64{h.req.first, h.req.last}
	if h.read && !h.whole() {
		gap = h.span
		if gap[0] == h.first {
			gap[0] = h.req.first
		}
		if gap[1] == h.last {
			gap[1] = h.req.last
		}
	}
	from, to = logfmtIdentityEdgeSpan(h.req, gap[0], gap[1])
	return from, to, h.read, 0, h.whole()
}

// readParams are the line read's arguments for the span (params when it is the whole window).
func (h *identityFoldHours) readParams(params url.Values) url.Values {
	if h.whole() {
		return params
	}
	gap := h.span
	if gap[0] == h.first {
		gap[0] = h.req.first
	}
	if gap[1] == h.last {
		gap[1] = h.req.last
	}
	return h.req.gapParams(gap)
}

// addStored folds the stored buckets the read does not read into c's groups, the series limit held on each new group.
func (h *identityFoldHours) addStored(c *logfmtIdentityLineCollector) error {
	if h == nil {
		return nil
	}
	for _, held := range h.chunks {
		chunk, err := decodeStatsExtentChunk(held.raw)
		if err != nil {
			return err
		}
		for _, series := range chunk.series {
			var s manualSeriesSamples
			key, touched := "", false
			for _, point := range series.points {
				if point.k < h.first || point.k > h.last || h.read && point.k >= h.span[0] && point.k <= h.span[1] || len(point.raw) != 8 {
					continue
				}
				if !touched {
					key, touched = string(series.metric), true
					var held bool
					if s, held = c.prefolded[key]; !held {
						if err := c.holdLimit(c.heldGroupLabels(key)); err != nil {
							return err
						}
						if c.prefolded == nil {
							c.prefolded = make(map[string]manualSeriesSamples)
						}
						s.OrderKey = true
						c.prefoldBytes += len(key) + identityFoldGroupBytes
						if c.seen != nil {
							c.seen[maphash.String(c.seenSeed, key)] = struct{}{}
						}
					}
				}
				c.appendPrefolded(&s, key, rangeMetricSample{ts: h.bucketTime(point.k), value: math.Float64frombits(binary.BigEndian.Uint64(point.raw))})
			}
			if touched {
				c.prefolded[key] = s
				if err := c.spillPrefolded(); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// store keeps the buckets of the span read at readAt from series (the window's folded groups), or from runs when
// they were written as runs, merged with the entries they extend, off the request path.
func (h *identityFoldHours) store(p *Proxy, series map[string]manualSeriesSamples, runs *identityFoldRuns, readAt int64) {
	if h == nil || !h.read || h.span[0] > h.lastStored {
		return
	}
	lo, hi := h.span[0], statsExtentMin(h.span[1], h.lastStored)
	done := p.statsExtentPending.begin(h.req.key)
	p.storeOffRequestPath(func() {
		defer done()
		if runs == nil {
			for _, entry := range series {
				if !entry.OrderKey {
					return // not a prefolded answer: nothing to keep
				}
				break
			}
		}
		// One split at a time: what is built to be encoded is one entry's groups, never the window's.
		for j := statsExtentFloorDiv(lo, h.req.chunk); j <= statsExtentFloorDiv(hi, h.req.chunk); j++ {
			chunks := map[int64]*statsExtentChunk{}
			if held := h.chunks[j]; held != nil {
				if old, err := decodeStatsExtentChunk(held.raw); err == nil {
					chunks[j] = old
				}
			}
			f := h.fragment(series, max(lo, j*h.req.chunk), statsExtentMin(hi, (j+1)*h.req.chunk-1), readAt)
			if runs != nil {
				f = h.fragmentOfRuns(runs, max(lo, j*h.req.chunk), statsExtentMin(hi, (j+1)*h.req.chunk-1), readAt)
			}
			if f != nil {
				p.storeStatsExtentChunks(h.req, h.lastStored, chunks, []*statsExtentFragment{f})
			}
		}
		p.observeInternalOperation(context.Background(), "identity_fold_hours", "stored", time.Duration(0))
	})
}

// identityFoldArena hands out the points, raw values and metric texts of a fragment's series from blocks: a split of a
// busy window holds tens of thousands of groups of a bucket or two each, whose small arrays would cost more than their
// contents. A series larger than a block gets one of its own size.
type identityFoldArena struct {
	series []statsExtentSeries
	points []statsExtentPoint
	values [][8]byte
	text   []byte
}

const (
	identityFoldArenaSeries = 1024
	identityFoldArenaPoints = 4096
	identityFoldArenaText   = 64 << 10
)

// identityFoldSeries is the series of key's samples in buckets lo to hi, nil when there are none.
func identityFoldSeries[K string | []byte](a *identityFoldArena, h *identityFoldHours, key K, samples []rangeMetricSample, lo, hi int64) *statsExtentSeries {
	n := 0
	for _, sample := range samples {
		if k := h.bucketOf(sample.ts); k >= lo && k <= hi {
			n++
		}
	}
	if n == 0 {
		return nil
	}
	if n > len(a.points) {
		size := max(n, identityFoldArenaPoints)
		a.points, a.values = make([]statsExtentPoint, size), make([][8]byte, size)
	}
	points, values := a.points[:n:n], a.values[:n]
	a.points, a.values = a.points[n:], a.values[n:]
	at := 0
	for _, sample := range samples {
		if k := h.bucketOf(sample.ts); k >= lo && k <= hi {
			binary.BigEndian.PutUint64(values[at][:], math.Float64bits(sample.value))
			points[at] = statsExtentPoint{k: k, raw: values[at][:]}
			at++
		}
	}
	if len(key) > cap(a.text)-len(a.text) {
		a.text = make([]byte, 0, max(len(key), identityFoldArenaText))
	}
	from := len(a.text)
	a.text = append(a.text, key...)
	if len(a.series) == cap(a.series) {
		a.series = make([]statsExtentSeries, 0, identityFoldArenaSeries)
	}
	a.series = append(a.series, statsExtentSeries{name: identityFoldValueName, metric: a.text[from:len(a.text):len(a.text)], points: points})
	return &a.series[len(a.series)-1]
}

// fragment is the groups' buckets lo to hi as a read of them (nil when lo > hi).
func (h *identityFoldHours) fragment(series map[string]manualSeriesSamples, lo, hi, readAt int64) *statsExtentFragment {
	if lo > hi {
		return nil
	}
	f := &statsExtentFragment{from: lo, to: hi, names: []string{identityFoldValueName}, readAt: readAt}
	var arena identityFoldArena
	for key, entry := range series {
		if s := identityFoldSeries(&arena, h, key, entry.Samples, lo, hi); s != nil {
			f.series = append(f.series, s)
		}
	}
	return f
}

// fragmentOfRuns is fragment over the groups of runs, read in one merge.
func (h *identityFoldHours) fragmentOfRuns(runs *identityFoldRuns, lo, hi, readAt int64) *statsExtentFragment {
	if lo > hi {
		return nil
	}
	f := &statsExtentFragment{from: lo, to: hi, names: []string{identityFoldValueName}, readAt: readAt}
	var arena identityFoldArena
	if err := runs.merge(func(key []byte, entry manualSeriesSamples) error {
		if s := identityFoldSeries(&arena, h, key, entry.Samples, lo, hi); s != nil {
			f.series = append(f.series, s)
		}
		return nil
	}); err != nil {
		return nil
	}
	return f
}

// identityFoldChunk is a stored entry of a split: its range and read time, and its encoding.
type identityFoldChunk struct {
	from, to, readAt int64
	raw              []byte
}

// loadIdentityFoldChunks reads the stored entries of req's splits up to lastStored, from every tier at once, and
// checks them one at a time (each decoded alone, its range kept with its encoding).
func (p *Proxy) loadIdentityFoldChunks(ctx context.Context, req *statsExtentRequest, lastStored int64) map[int64]*identityFoldChunk {
	firstChunk := statsExtentFloorDiv(req.first, req.chunk)
	lastChunk := statsExtentFloorDiv(statsExtentMin(req.last, lastStored), req.chunk)
	raws := make([][]byte, lastChunk-firstChunk+1)
	var wg sync.WaitGroup
	for j := firstChunk; j <= lastChunk; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if raw, _, ok := p.cacheGetWithTier(ctx, p.cache, req.chunkKey(j)); ok {
				raws[j-firstChunk] = raw
			}
		}()
	}
	wg.Wait()
	chunks := make(map[int64]*identityFoldChunk, len(raws))
	for i, raw := range raws {
		if raw == nil {
			continue
		}
		j := firstChunk + int64(i)
		c, err := decodeStatsExtentChunk(raw)
		if err != nil || c.from < j*req.chunk || c.to >= (j+1)*req.chunk || c.from > c.to {
			continue
		}
		chunks[j] = &identityFoldChunk{from: c.from, to: c.to, readAt: c.readAt, raw: raw}
	}
	return chunks
}
