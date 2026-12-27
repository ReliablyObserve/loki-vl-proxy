package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"net/url"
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
	chunks     map[int64]*statsExtentChunk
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
		h.chunks = p.loadStatsExtentChunks(ctx, &req, h.lastStored)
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
	for _, chunk := range h.chunks {
		for _, series := range chunk.series {
			var s *prefoldedSeries
			for _, point := range series.points {
				if point.k < h.first || point.k > h.last || h.read && point.k >= h.span[0] && point.k <= h.span[1] || len(point.raw) != 8 {
					continue
				}
				if s == nil {
					if s = c.prefolded[string(series.metric)]; s == nil {
						if err := c.holdLimit(nil); err != nil {
							return err
						}
						if c.prefolded == nil {
							c.prefolded = make(map[string]*prefoldedSeries)
						}
						s = &prefoldedSeries{}
						s.OrderKey = true
						c.prefolded[string(series.metric)] = s
					}
				}
				ts := h.bucketTime(point.k)
				if s.at != nil {
					s.at[ts] = len(s.Samples)
				}
				s.Samples = append(s.Samples, rangeMetricSample{ts: ts, value: math.Float64frombits(binary.BigEndian.Uint64(point.raw))})
				if c.bytesFunc {
					s.PresentBuckets = append(s.PresentBuckets, ts)
				}
				c.samples++
			}
		}
	}
	return nil
}

// store keeps the buckets of the span read at readAt from series (the window's folded groups), merged with the
// entries they extend, off the request path.
func (h *identityFoldHours) store(p *Proxy, series map[string]manualSeriesSamples, readAt int64) {
	if h == nil || !h.read || h.span[0] > h.lastStored {
		return
	}
	lo, hi := h.span[0], statsExtentMin(h.span[1], h.lastStored)
	done := p.statsExtentPending.begin(h.req.key)
	p.storeOffRequestPath(func() {
		defer done()
		f := &statsExtentFragment{from: lo, to: hi, names: []string{identityFoldValueName}, readAt: readAt}
		for key, entry := range series {
			if !entry.OrderKey {
				return // not a prefolded answer: nothing to keep
			}
			var points []statsExtentPoint
			var raw []byte
			for _, sample := range entry.Samples {
				k := h.bucketOf(sample.ts)
				if k < lo || k > hi {
					continue
				}
				if raw == nil {
					raw = make([]byte, 0, 8*len(entry.Samples))
				}
				raw = binary.BigEndian.AppendUint64(raw, math.Float64bits(sample.value))
				points = append(points, statsExtentPoint{k: k, raw: raw[len(raw)-8:]})
			}
			if len(points) > 0 {
				f.series = append(f.series, &statsExtentSeries{name: identityFoldValueName, metric: []byte(key), points: points})
			}
		}
		chunks := make(map[int64]*statsExtentChunk, len(h.chunks))
		for j, c := range h.chunks {
			chunks[j] = c
		}
		p.storeStatsExtentChunks(h.req, h.lastStored, chunks, []*statsExtentFragment{f})
		p.observeInternalOperation(context.Background(), "identity_fold_hours", "stored", time.Duration(0))
	})
}
