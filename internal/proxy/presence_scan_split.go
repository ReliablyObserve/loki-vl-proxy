package proxy

import (
	"context"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"
)

// The presence class's native count (ordered_json_presence_class.go) is one stats_query_range call. VictoriaLogs
// spreads one query over its cores by stream, so over a selector of few streams it reads a long window on few
// cores. Measured on VictoriaLogs v1.54.0 limited to 4 cores, 1,000,000 mixed rows a day, the class's LogsQL over
// 6 h: two streams 321 ms as one call and 195 ms as four parallel calls; 8 and 32 streams 427 and 419 ms, 261 and
// 249 ms in four; 200 streams 246 and 207 ms; 400 streams 192 and 202 ms (over 24 h 617 and 682 ms, slower).
//
// A scan of the class over at least presenceSplitMinRange and a selector of fewer than presenceSplitFewStreams streams
// is therefore read in up to -backend-stats-split-max-parts parts on its bucket grid.
// The parts are the missing ranges of the stats extent cache's answer (statsExtentAnswer): each bucket is read by
// exactly one part, the answer is assembled from them the way the cache assembles any partial answer, and the parts'
// buckets are stored like any other read. The parts run side by side under one -backend-max-concurrent-heavy-queries
// slot (statsSplitGroupKey): the slot a heavy scan holds as one call, or for a shorter scan a slot free at once
// (without one the scan stays one call), and the request splits
// only while this replica runs no other heavy call and no other split scan, VictoriaLogs' /metrics (read by the
// metadata-scan limiter) shows its select gauges with no select for other clients and two free select slots per part,
// and the adaptive query_range parallelism measures VictoriaLogs below its backoff latency and error rate (the parts'
// latencies feed it); otherwise the scan is one call, as before.

const (
	// DefaultBackendStatsSplitMaxParts is the default -backend-stats-split-max-parts. On a 4-core VictoriaLogs four
	// parts were the fastest (six were slower again); VictoriaLogs' free select slots lower it further (two per part).
	// A scan splits only while VictoriaLogs' /metrics shows its select gauges and no select for other clients, and
	// only one scan of a replica at a time is split (statsSplitActive), so a burst of heavy scans reads one call each.
	DefaultBackendStatsSplitMaxParts = 4
	// MaxBackendStatsSplitParts bounds -backend-stats-split-max-parts.
	MaxBackendStatsSplitParts = 16
	// presenceSplitFewStreams is the stream count from which a scan is not split: VictoriaLogs already reads a
	// selector of 200 streams on its cores (1.2x from four parts) and one of 400 faster in one call.
	presenceSplitFewStreams = 64
	// presenceSplitMinRange is the shortest scan read in parts: on a 4-core VictoriaLogs three parts read the class's
	// 1 h scan of two streams in 71 ms against 104 ms in one call.
	presenceSplitMinRange = time.Hour
	// presenceSplitMinPartBuckets keeps a part from being shorter than this many buckets.
	presenceSplitMinPartBuckets = 16
	// presenceSplitStreamTTL is how long a selector's stream count decides; presenceSplitStreamEntries bounds the
	// selectors remembered.
	presenceSplitStreamTTL     = 10 * time.Minute
	presenceSplitStreamEntries = 4096
	// presenceSplitSignalAge is the oldest VictoriaLogs /metrics reading a split decision uses.
	presenceSplitSignalAge = time.Second
	// presenceSplitOperation names the decisions in loki_vl_proxy_internal_operation_total.
	presenceSplitOperation = "presence_scan_split"
)

// presenceSplitKey marks the presence class's native scan: its base query is the selector the stream count reads.
type presenceSplitKey struct{}

// statsSplitGroupKey marks the parts of a split scan: the scan holds the heavy-query slot for all of them.
type statsSplitGroupKey struct{}

func withPresenceSplit(ctx context.Context, base string) context.Context {
	return context.WithValue(ctx, presenceSplitKey{}, base)
}

func statsSplitPart(ctx context.Context) bool {
	part, _ := ctx.Value(statsSplitGroupKey{}).(bool)
	return part
}

// statsSplitParts decides how many parts the read of gap is cut into, with the reason as the decision's outcome; ""
// when the read is no scan of the class.
func (p *Proxy) statsSplitParts(ctx context.Context, req *statsExtentRequest, gap [2]int64) (int, string) {
	base, _ := ctx.Value(presenceSplitKey{}).(string)
	if base == "" || p.statsSplitMaxParts < 2 {
		return 1, ""
	}
	params := req.gapParams(gap)
	parts := statsExtentMin(int64(p.statsSplitMaxParts), (gap[1]-gap[0]+1)/presenceSplitMinPartBuckets)
	if req.edge(gap[1]+1)-req.edge(gap[0]) < int64(presenceSplitMinRange) || parts < 2 {
		return 1, "short"
	}
	return p.readSlotSplitParts(ctx, base, params, parts)
}

// readSlotSplitParts lowers parts to what VictoriaLogs' read slots allow, with the reason as the decision's outcome:
// a split stats scan and a split raw-row read (ordered_json_rows_split.go) share these checks. base is the selector
// whose streams over params' window are counted.
func (p *Proxy) readSlotSplitParts(ctx context.Context, base string, params url.Values, parts int64) (int, string) {
	if p.queryRangeBackendStressed() {
		return 1, "adaptive"
	}
	if inUse, queued := p.heavyQueryLimiter.stats(); inUse > 0 || queued > 0 {
		return 1, "busy"
	}
	// Without a reading of VictoriaLogs' select gauges (the metadata-scan limiter off, a /metrics that fails or
	// lacks them, such as a vmauth's) nothing shows that its read slots are free: the scan stays one call.
	l := p.metadataScanLimiter
	if l == nil {
		return 1, "signal"
	}
	s := l.signals(ctx, presenceSplitSignalAge)
	if s.failed {
		return 1, "busy"
	}
	if !s.concOK {
		return 1, "signal"
	}
	if s.others > 0 {
		return 1, "busy"
	}
	if s.selectCapacity > 0 {
		parts = statsExtentMin(parts, int64(s.selectCapacity-s.selectCurrent)/2)
	}
	if parts < 2 {
		return 1, "busy"
	}
	if !p.presenceSplitFewStreams(ctx, base, params) {
		return 1, "streams"
	}
	return int(parts), "split"
}

// splitStatsGap cuts the buckets of gap into parts ranges of nearly equal length.
func splitStatsGap(gap [2]int64, parts int) [][2]int64 {
	n := gap[1] - gap[0] + 1
	out := make([][2]int64, 0, parts)
	from := gap[0]
	for i := range int64(parts) {
		to := gap[0] + n*(i+1)/int64(parts) - 1
		out = append(out, [2]int64{from, to})
		from = to + 1
	}
	return out
}

// queryRangeBackendStressed reports whether the adaptive query_range parallelism measures VictoriaLogs above its
// backoff latency (-query-range-latency-backoff) or error rate (-query-range-error-backoff-threshold): the parts of a
// split scan feed the same averages, so a VictoriaLogs that slows down under them stops further splits.
func (p *Proxy) queryRangeBackendStressed() bool {
	if !p.queryRangeAdaptiveParallel {
		return false
	}
	p.queryRangeAdaptiveMu.Lock()
	defer p.queryRangeAdaptiveMu.Unlock()
	return p.queryRangeErrorEWMA >= p.queryRangeErrorBackoffThreshold ||
		p.queryRangeLatencyEWMA > 0 && p.queryRangeLatencyEWMA >= p.queryRangeLatencyBackoff
}

// statsSplitFetch reads the parts of a split scan side by side under the one heavy-query slot the scan takes as one
// call: release when statsExtentSplit took a free slot for a shorter scan, otherwise the slot a heavy scan waits for
// as its one call would (admitBackendRequest). The parts' latencies feed the adaptive query_range parallelism.
func (p *Proxy) statsSplitFetch(ctx context.Context, req *statsExtentRequest, gaps [][2]int64, release func(), fragments []*statsExtentFragment, resps []*http.Response, errs []error) error {
	defer p.statsSplitActive.Store(false)
	if release == nil {
		admission, err := p.admitBackendRequest(ctx, statsQueryRangePath, req.params)
		if err != nil {
			return err
		}
		release = admission.Release
	}
	defer release()
	partCtx := context.WithValue(ctx, statsSplitGroupKey{}, true)
	var wg sync.WaitGroup
	for i := range gaps {
		wg.Add(1)
		go func() {
			defer wg.Done()
			started := time.Now()
			fragments[i], resps[i], errs[i] = p.statsExtentFetch(partCtx, req, gaps[i], p.statsExtentReadLimit(req, gaps[i][0], gaps[i][1]))
			failed := errs[i] != nil || resps[i] != nil && resps[i].StatusCode >= http.StatusInternalServerError
			p.observeQueryRangeWindowFetch(time.Since(started), failed)
		}()
	}
	wg.Wait()
	return nil
}

// beginSplitRead marks the one split read of this replica (statsSplitActive) and takes its heavy-query slot when the
// read as one call would take none (statsSplitFreeSlot): ok is false when another split read is in flight or no slot
// is free at once, and the read stays one call. The caller clears statsSplitActive when its parts are read.
func (p *Proxy) beginSplitRead(ctx context.Context, path string, params url.Values) (func(), bool) {
	// Two reads that start together both find the replica idle: the second reads as one call.
	if !p.statsSplitActive.CompareAndSwap(false, true) {
		return nil, false
	}
	release, ok := p.statsSplitFreeSlot(ctx, path, params)
	if !ok {
		p.statsSplitActive.Store(false)
	}
	return release, ok
}

// statsSplitFreeSlot takes, for a read shorter than -backend-heavy-query-min-range (which as one call takes no
// heavy-query slot), a slot only if one is free at once: ok is false when none is, and the read stays one call (its
// parts one after another would read slower than the one call). A heavy read, or a proxy without the heavy-query
// limiter, needs none here: ok with a nil release.
func (p *Proxy) statsSplitFreeSlot(ctx context.Context, path string, params url.Values) (func(), bool) {
	if p.heavyQueryLimiter == nil || isHeavyBackendRequest(path, params, p.backendHeavyQueryMinRange) {
		return nil, true
	}
	release, err := p.heavyQueryLimiter.acquireUntil(ctx, getOrgID(ctx), time.Now())
	if err != nil {
		return nil, false
	}
	return release, true
}

// presenceSplitFewStreams reports whether the selector holds fewer than presenceSplitFewStreams streams over the
// scan's window: one streams listing capped at that count, remembered per tenant scope and selector for
// presenceSplitStreamTTL. The listing takes no metadata-scan slot (it reads VictoriaLogs' stream index, capped); a
// listing that fails keeps the scan in one call.
func (p *Proxy) presenceSplitFewStreams(ctx context.Context, base string, scan url.Values) bool {
	key := p.contextScopeFingerprint(ctx) + "\x00" + base
	if few, ok := p.statsSplitStreams.get(key); ok {
		return few
	}
	params := url.Values{}
	params.Set("query", base)
	params.Set("start", scan.Get("start"))
	params.Set("end", scan.Get("end"))
	params.Set("limit", strconv.Itoa(presenceSplitFewStreams))
	streams, listed := p.mixedClassListing(withSplitStreamListing(withBackgroundInventory(ctx)), "/select/logsql/streams", params)
	if !listed {
		return false
	}
	few := len(streams) < presenceSplitFewStreams
	p.statsSplitStreams.put(key, few)
	return few
}

// presenceSplitStreamCache remembers the split decision's stream counts.
type presenceSplitStreamCache struct {
	mu      sync.Mutex
	entries map[string]presenceSplitStreamEntry
	now     func() time.Time
}

type presenceSplitStreamEntry struct {
	few     bool
	expires time.Time
}

func newPresenceSplitStreamCache() *presenceSplitStreamCache {
	return &presenceSplitStreamCache{entries: map[string]presenceSplitStreamEntry{}, now: time.Now}
}

func (c *presenceSplitStreamCache) get(key string) (bool, bool) {
	if c == nil {
		return false, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if !ok || !c.now().Before(e.expires) {
		return false, false
	}
	return e.few, true
}

func (c *presenceSplitStreamCache) put(key string, few bool) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.entries) >= presenceSplitStreamEntries {
		now := c.now()
		for k, e := range c.entries {
			if !now.Before(e.expires) {
				delete(c.entries, k)
			}
		}
		if len(c.entries) >= presenceSplitStreamEntries {
			clear(c.entries)
		}
	}
	c.entries[key] = presenceSplitStreamEntry{few: few, expires: c.now().Add(presenceSplitStreamTTL)}
}
