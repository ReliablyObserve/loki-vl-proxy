package proxy

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	fj "github.com/valyala/fastjson"
	"golang.org/x/sync/errgroup"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// Segmented instant volume.
//
// An instant /index/volume over [start, end) is a VictoriaLogs stats query,
// sum_len(_msg) grouped by the plan's fields. That sum is additive over
// disjoint time ranges for every group (VictoriaLogs reads `end` as exclusive
// since v1.36.0, so [a, b) and [b, c) never count a row twice), and the Loki
// name of a stats row (volumeNamesForRow) depends on the row alone. Loki sums
// its own time splits the same way and applies the limit once to the merged
// volumes (registry quality/index-volume-settled-segments). So the volume of a window is computed from the rows of
// any partition of it, summed per row, then named, limited and ordered by the
// unchanged volumeResult.
//
// The window is split like the metadata inventory (planInventorySegments):
// UTC-aligned day, hour, 5-minute and minute segments, plus edges. A segment
// that ended before now minus -max-stats-cache-freshness (Loki's
// max_stats_cache_freshness, registry quality/stats-volume-freshness) is
// sealed: its rows are kept in the shared read cache (memory, disk and the
// owner peer). The edges, which include everything newer than the freshness
// window, are read from VictoriaLogs on every request. A Logs Drilldown refresh
// moves the window by seconds, so it reads only its two edges.
//
// Missing sealed segments of one level that follow each other are filled by
// one stats_query_range call whose step is the level (VictoriaLogs' buckets are
// epoch-aligned [T, T+step), exactly the segments), so a cold window costs a
// handful of calls rather than one per segment. Requests whose rows
// VictoriaLogs would limit (plan.pushLimit: it keeps its own top N, with its
// own tie order), short windows and queries that are not row-local keep the
// single whole-window call. A rejected optimised query, a response or segment
// over its size limit, segment rows beyond -backend-max-buffered-response-bytes
// for the request, or an unexpected bucket also sends the whole request to
// that call: segment rows are never mixed with rows of another query form.
// Rows are folded into one sum as they are read, so a request holds one row
// per group plus the segments in flight.
//
// The same segments answer /index/stats (index_stats_segments.go): its entries
// are a sum per stream and its streams the union of every segment's streams,
// so a segment there holds one row per stream.
//
// A run of hour or day segments is one call, so a cold window costs few calls.
// When a fill times out (the request's deadline, VictoriaLogs' query deadline
// or a 504), the read is filled one segment per call for statsSegmentSplitTTL:
// each call is shorter, and every segment that finishes is kept, so a retry
// reads only what is still missing. An answer is never built from part of the
// segments: a request that cannot read them all fails (or the endpoint's stale
// path answers it), like the whole-window call.
//
// A sealed segment is kept for the metadata inventory's schedule, and at least
// for -query-range-extent-cache-ttl (Loki's results cache validity, 1h by
// default) like the stats extents. Its key carries no delete epoch: a delete
// request through the proxy leaves the tenant's kept segments in place until
// their TTL ends (as before segments were kept longer). Segments stored within
// the delete quiet period keep the shorter schedule. The epoch is one cache
// entry: at a replication factor of 1, the replica that owns it and loses its
// disk makes a new generation while the others keep the old one, so keys that
// carry it stop matching across the fleet.

const (
	// volumeSegmentKeyVersion versions the volume segment cache keys.
	volumeSegmentKeyVersion = "vlvolseg-v2"
	// DefaultMaxStatsCacheFreshness is Loki's max_stats_cache_freshness
	// default (https://grafana.com/docs/loki/latest/configure/).
	DefaultMaxStatsCacheFreshness = 10 * time.Minute
	// statsSegmentSplitTTL is how long a segmented read whose fill timed out
	// is filled one segment per call.
	statsSegmentSplitTTL = time.Hour
)

// statsSegmentRead is one kind of segmented stats read: where its segments are
// kept, the query of one segment (a stats_query over the segment), the query of
// a run of segments (a stats_query_range clipped to the run) and what a segment
// holds.
type statsSegmentRead struct {
	keyVersion string
	operation  string // the internal operation it is observed as
	statsQuery string
	runQuery   func(startNs, endNs, stepNs int64) string
	kind       statsSegmentKind
	// sealedOnly reads only the sealed segments that are missing: a
	// background fill keeps nothing of an edge, so its sum is not an answer.
	sealedOnly bool
}

// statsSegmentKind is what one kind of segmented read keeps per segment: how a
// VictoriaLogs stats answer becomes the parts of its segments (index nil: one
// stats_query answer, one segment; else a stats_query_range answer whose
// bucket start in Unix ns selects the segment), how a part is read back from
// the cache, and how the parts of a window are summed within a byte budget.
type statsSegmentKind interface {
	parse(body []byte, index map[int64]int) ([]statsSegmentPart, error)
	decode(raw []byte) (statsSegmentPart, bool)
	newSum(budget int64) statsSegmentSum
}

// statsSegmentPart is one segment's payload.
type statsSegmentPart interface {
	encode() ([]byte, error)
}

// statsSegmentSum folds the parts of a window as they are read. addPart is
// safe for concurrent use and fails with errVolumeSegmentTooLarge past the
// budget.
type statsSegmentSum interface {
	addPart(part statsSegmentPart) error
}

// volumeSegmentKind keeps a volume segment's stats rows.
type volumeSegmentKind struct{}

// volumeSegmentPart is the stats rows of one volume segment.
type volumeSegmentPart []volumeSegmentRow

func (volumeSegmentKind) parse(body []byte, index map[int64]int) ([]statsSegmentPart, error) {
	rows, err := parseVolumeSegmentRows(body, index)
	if err != nil {
		return nil, err
	}
	parts := make([]statsSegmentPart, len(rows))
	for i, r := range rows {
		parts[i] = volumeSegmentPart(r)
	}
	return parts, nil
}

func (volumeSegmentKind) decode(raw []byte) (statsSegmentPart, bool) {
	rows, ok := decodeVolumeSegment(raw)
	return volumeSegmentPart(rows), ok
}

func (volumeSegmentKind) newSum(budget int64) statsSegmentSum { return newVolumeSegmentMerge(budget) }

func (part volumeSegmentPart) encode() ([]byte, error) { return encodeVolumeSegment(part) }

func (m *volumeSegmentMerge) addPart(part statsSegmentPart) error {
	return m.add(part.(volumeSegmentPart))
}

var (
	// errVolumeSegmentTooLarge is a segment whose rows exceed the read cache's
	// entry size, or segment rows of one request beyond the bytes one
	// whole-window answer may have: the request is answered by one
	// whole-window call, and so are its kind's for an hour.
	errVolumeSegmentTooLarge = errors.New("volume segment exceeds the cache entry size")
	// errVolumeSegmentBucket is a stats_query_range bucket that is not one of
	// the requested segments.
	errVolumeSegmentBucket = errors.New("volume segment fill returned an unexpected bucket")
)

// volumeSegmentLookupParallelism bounds the cache lookups of one request
// that run side by side.
const volumeSegmentLookupParallelism = 16

// volumeSegmentFJPool parses segment answers and cached segments; every
// string kept from a parse is a copy.
var volumeSegmentFJPool fj.ParserPool

// volumeSegmentRow is one VictoriaLogs stats row of a segment: its labels as
// alternating name and value, sorted by name, and its bytes.
type volumeSegmentRow struct {
	kv    []string
	bytes uint64
}

// volumeSegmentEntry is the cached form of a segment.
type volumeSegmentEntry struct {
	Rows  [][]string `json:"r"`
	Bytes []uint64   `json:"b"`
}

// volumeSegmentsSealBefore is the end of what may be cached: Loki does not
// cache a volume ending within max_stats_cache_freshness of now, and the
// newest minute is never cached whatever the setting.
func (p *Proxy) volumeSegmentsSealBefore(now time.Time) int64 {
	return now.Add(-max(p.maxStatsCacheFreshness, metadataInventorySealLag)).UnixNano()
}

// statsSegmentPlan returns the segments of a stats read over [startNs, endNs),
// or false when it is answered by one whole-window call: a short window, a
// query that is not row-local, or one with no sealed segment.
func (p *Proxy) statsSegmentPlan(startNs, endNs int64, statsQuery string, now time.Time) ([]inventorySegment, bool) {
	if !p.metadataInventoryEnabled() {
		return nil, false
	}
	if endNs-startNs < int64(metadataInventoryMinWindow) || startNs < metadataInventoryMinStartNs {
		return nil, false
	}
	cut := strings.LastIndex(statsQuery, " | stats by (")
	if cut < 0 {
		return nil, false
	}
	if bucketable, _ := inventoryQueryShape(statsQuery[:cut]); !bucketable {
		return nil, false
	}
	segs := planInventorySegments(startNs, endNs, p.volumeSegmentsSealBefore(now))
	if len(segs) == 0 || len(segs) > metadataInventoryMaxSegments {
		return nil, false
	}
	for _, seg := range segs {
		if seg.level >= 0 {
			return segs, true
		}
	}
	return nil, false
}

// volumeSegmentKeyBase is the key base of the volume segments of statsQuery.
func (p *Proxy) volumeSegmentKeyBase(ctx context.Context, statsQuery string) string {
	base, _ := p.statsSegmentKeyBase(ctx, volumeSegmentKeyVersion, statsQuery)
	return base
}

// statsSegmentKeyBase identifies the stats query a segment belongs to: tenant,
// routing scope, auth scope and the rendered query, which carries the
// translated selector, tenant filters and every grouping field. It has no
// limit: segments hold every row. settled is false while a tenant of the
// request is within its delete quiet period.
func (p *Proxy) statsSegmentKeyBase(ctx context.Context, version, statsQuery string) (string, bool) {
	orgID := getOrgID(ctx)
	settled := p.statsSegmentsSettled(orgID, cache.Now().UnixNano())
	sum := sha256.Sum256([]byte(statsQuery))
	return version + ":" + orgID + ":routing=" + p.scopeFingerprint(ctx, orgID) +
		":auth=" + p.contextScopeFingerprint(ctx) + ":" + hex.EncodeToString(sum[:]), settled
}

// statsSegmentsSettled reports whether no tenant of org had a delete request
// within the delete quiet period (answerEpochs).
func (p *Proxy) statsSegmentsSettled(org string, now int64) bool {
	for rest, more := org, true; more; {
		var tenant string
		tenant, rest, more = strings.Cut(rest, "|")
		if epoch := p.answerEpochs.epoch(tenant); epoch.deleted != 0 && now-epoch.deleted < int64(p.answerSettledDeleteQuiet) {
			return false
		}
	}
	return true
}

func volumeSegmentKey(base string, seg inventorySegment) string {
	return base + ":" + metadataInventoryLevels[seg.level].String() + ":" + strconv.FormatInt(seg.start, 10)
}

// statsSegmentTTL is how long a sealed segment is kept: the metadata
// inventory's schedule over the labels TTL, which grows with the segment's age
// (rows written late into an old segment show up within it), and, outside a
// delete quiet period, at least -query-range-extent-cache-ttl.
func (p *Proxy) statsSegmentTTL(seg inventorySegment, now int64, settled bool) time.Duration {
	ttl := metadataInventoryRevalidateAfter(seg.end, now, p.inventoryBaseTTL("/select/logsql/stream_field_names"))
	if settled && p.queryRangeExtentCacheTTL > ttl {
		ttl = p.queryRangeExtentCacheTTL
	}
	return ttl
}

// computeVolumeSegmented answers an instant volume from segments. handled is
// false when the request is not segmented or must be computed whole; the
// caller then makes the whole-window call. Requests whose rows VictoriaLogs
// limits (plan.pushLimit) and range volumes keep the whole-window call, and so
// does an instant volume until its whole-window read was slow
// (volumeSegmentRouteFor).
func (p *Proxy) computeVolumeSegmented(ctx context.Context, req volumeRequest, logsqlQuery string, plan volumePlan) (map[string]interface{}, bool, error) {
	if req.stepNs != 0 || plan.pushLimit {
		return nil, false, nil
	}
	read := volumeSegmentReadFor(req, logsqlQuery, plan)
	route := p.volumeSegmentRouteFor(ctx, read)
	if !p.readsStatsSegments(ctx, route) {
		return nil, false, nil
	}
	if route.key != "" {
		p.waitForInventoryFills(ctx, []string{statsSegmentFillKey(route)})
	}
	rows, handled, err := p.readStatsSegments(ctx, req.startNs, req.endNs, read)
	if !handled || err != nil {
		return nil, handled, err
	}
	return p.volumeSegmentsAnswer(req, plan, rows.(*volumeSegmentMerge).rows), true, nil
}

// volumeSegmentReadFor is the segmented read of an instant volume whose rows
// VictoriaLogs does not limit.
func volumeSegmentReadFor(req volumeRequest, logsqlQuery string, plan volumePlan) statsSegmentRead {
	return statsSegmentRead{
		keyVersion: volumeSegmentKeyVersion,
		operation:  "volume_segments",
		statsQuery: volumeStatsQuery(volumeRequest{limit: req.limit}, logsqlQuery, plan, true),
		runQuery: func(startNs, endNs, stepNs int64) string {
			return volumeStatsQuery(volumeRequest{startNs: startNs, endNs: endNs, stepNs: stepNs}, logsqlQuery, plan, true)
		},
		kind: volumeSegmentKind{},
	}
}

// volumeSegmentRouteFor is the slow mark of an instant volume's segmented
// read (-volume-segments-after).
func (p *Proxy) volumeSegmentRouteFor(ctx context.Context, read statsSegmentRead) statsSegmentRoute {
	return p.statsSegmentRouteFor(ctx, read.keyVersion, read.statsQuery, p.volumeSegmentsAfter)
}

// statsSegmentRoute decides when a read uses segments. Segments pay off only
// where VictoriaLogs' read is slow: a cold window read from segments costs
// several calls, a fast whole-window read one. So the whole-window read is the
// route until it takes after or more, or times out; the read then goes to
// segments for statsSegmentSplitTTL (a `:slow` mark under the segment key
// base, read from the replica's own memory only, so the default route asks no
// disk or peer: each replica learns a slow read from its own). after 0 always
// reads segments; a negative after, or an empty key, never does.
type statsSegmentRoute struct {
	key   string
	after time.Duration
}

func (p *Proxy) statsSegmentRouteFor(ctx context.Context, version, statsQuery string, after time.Duration) statsSegmentRoute {
	if after < 0 || !p.metadataInventoryEnabled() {
		return statsSegmentRoute{}
	}
	base, _ := p.statsSegmentKeyBase(ctx, version, statsQuery)
	return statsSegmentRoute{key: base + ":slow", after: after}
}

// readsStatsSegments reports whether the read uses segments.
func (p *Proxy) readsStatsSegments(ctx context.Context, route statsSegmentRoute) bool {
	if route.key == "" {
		return false
	}
	if route.after == 0 {
		return true
	}
	_, slow := p.cachePeek(ctx, p.cache, route.key)
	return slow
}

// noteStatsWholeRead marks the read for segments when its whole-window read
// took route.after or more, or timed out. It reports whether a read that
// answered was slow: its segments are then worth filling at once
// (fillStatsSegmentsInBackground).
func (p *Proxy) noteStatsWholeRead(route statsSegmentRoute, took time.Duration, err error) bool {
	if route.key == "" || route.after == 0 || (took < route.after && !timedOutOrAborted(err)) {
		return false
	}
	p.cache.SetWithTTL(route.key, []byte("1"), statsSegmentSplitTTL)
	return err == nil
}

// fillStatsSegmentsInBackground reads and keeps the sealed segments of
// [startNs, endNs) after a slow whole-window read answered the request, so the next request (a
// repeat, a refresh, a tab switch back) sums kept segments and reads only its
// edges, and no user request pays the cold segment fan-out. The edges are not
// read here: nothing of them is kept. It runs in the
// background inventory lane (runInventoryBackground): one fill at a time per
// segment key base (statsSegmentFillKey), detached from the request (its VictoriaLogs calls are not
// the request's), within the background timeout, cancelled at shutdown, and
// skipped, never queued, when the metadata-scan limiter is closed. A request
// that failed or was cancelled starts none.
func (p *Proxy) fillStatsSegmentsInBackground(ctx context.Context, route statsSegmentRoute, startNs, endNs int64, read statsSegmentRead) {
	if route.key == "" || ctx.Err() != nil {
		return
	}
	read.sealedOnly = true
	p.runInventoryBackground(ctx, statsSegmentFillKey(route), func(bg context.Context) error {
		started := time.Now()
		_, _, err := p.readStatsSegments(bg, startNs, endNs, read)
		outcome := "ok"
		if err != nil {
			outcome = "error"
		}
		p.observeInternalOperation(bg, read.operation+"_background", outcome, time.Since(started))
		return err
	})
}

// statsSegmentFillKey names the background segment fill of a read's key base.
// A segmented read waits for it (at most -metadata-edge-refresh-budget)
// instead of reading the same segments beside it.
func statsSegmentFillKey(route statsSegmentRoute) string {
	return route.key + ":fill"
}

// readStatsSegments reads a stats query over [startNs, endNs) from segments
// and returns the sum of their parts. handled is false when the read is not
// segmented or must be made whole.
func (p *Proxy) readStatsSegments(ctx context.Context, startNs, endNs int64, read statsSegmentRead) (statsSegmentSum, bool, error) {
	started := time.Now()
	segs, ok := p.statsSegmentPlan(startNs, endNs, read.statsQuery, started)
	if !ok {
		return nil, false, nil
	}
	base, settled := p.statsSegmentKeyBase(ctx, read.keyVersion, read.statsQuery)
	if _, oversize := p.cacheGet(ctx, p.cache, base+":oversize"); oversize {
		return nil, false, nil
	}
	// Every segment's rows are folded into one sum as soon as they are read,
	// within the bytes one whole-window answer may have.
	merge := read.kind.newSum(int64(p.limits().BufferedBackendBodyBytes))
	// The kept segments are looked up side by side: a miss may ask the disk
	// tier and a peer.
	cached := make([]bool, len(segs))
	var lookups errgroup.Group
	lookups.SetLimit(volumeSegmentLookupParallelism)
	for i, seg := range segs {
		if seg.level < 0 {
			continue
		}
		lookups.Go(func() error {
			part, ok := p.loadStatsSegment(ctx, read.kind, volumeSegmentKey(base, seg))
			if !ok {
				return nil
			}
			cached[i] = true
			return merge.addPart(part)
		})
	}
	err := lookups.Wait()
	var missing []int
	reused, scanned := 0, 0
	for i := range segs {
		switch {
		case cached[i]:
			reused++
		case read.sealedOnly && segs[i].level < 0:
		default:
			missing = append(missing, i)
		}
	}
	_, split := p.cacheGet(ctx, p.cache, base+":split")
	if err == nil {
		var group errgroup.Group
		group.SetLimit(p.metadataInventoryParallelism)
		for _, job := range volumeSegmentJobs(segs, missing, split) {
			if segs[job[0]].level >= 0 {
				scanned += len(job)
			}
			group.Go(func() error {
				parts, err := p.fillVolumeSegments(ctx, read, base, settled, segs, job)
				if err != nil {
					return err
				}
				for _, part := range parts {
					if err := merge.addPart(part); err != nil {
						return err
					}
				}
				return nil
			})
		}
		err = group.Wait()
	}
	if err != nil {
		if !split && timedOutOrAborted(err) {
			// Later reads fill one segment per call, so each segment that
			// finishes before the deadline is kept.
			p.cache.SetWithTTL(base+":split", []byte("1"), statsSegmentSplitTTL)
		}
		if ctx.Err() == nil && (isUpstreamQueryRejected(err) || errors.Is(err, errBodyTooLarge) || errors.Is(err, errVolumeSegmentTooLarge) || errors.Is(err, errVolumeSegmentBucket)) {
			if errors.Is(err, errVolumeSegmentTooLarge) {
				// Remembered for an hour, so later requests of the same kind
				// go straight to one call.
				p.cache.SetWithTTL(base+":oversize", []byte("1"), time.Hour)
			}
			p.observeInternalOperation(ctx, read.operation, "whole_window", time.Since(started))
			return nil, false, nil
		}
		return nil, true, err
	}
	p.observeInternalOperation(ctx, read.operation, inventoryOutcome(scanned, 0, reused), time.Since(started))
	return merge, true, nil
}

// volumeSegmentJobs groups the missing segments into VictoriaLogs calls: an
// edge alone, and runs of adjacent sealed segments of one level together, or
// every segment alone when oneEach is set.
func volumeSegmentJobs(segs []inventorySegment, missing []int, oneEach bool) [][]int {
	var jobs [][]int
	for _, idx := range missing {
		if n := len(jobs); n > 0 && segs[idx].level >= 0 && !oneEach {
			last := jobs[n-1][len(jobs[n-1])-1]
			if last == idx-1 && segs[last].level == segs[idx].level {
				jobs[n-1] = append(jobs[n-1], idx)
				continue
			}
		}
		jobs = append(jobs, []int{idx})
	}
	return jobs
}

// fillVolumeSegments reads the segments of one job from VictoriaLogs and keeps
// the sealed ones. A run of sealed segments, or an edge, is shared by every
// request that needs it at that moment; a follower whose leader went away
// fills it itself.
func (p *Proxy) fillVolumeSegments(ctx context.Context, read statsSegmentRead, base string, settled bool, segs []inventorySegment, job []int) ([]statsSegmentPart, error) {
	first, last := segs[job[0]], segs[job[len(job)-1]]
	fill := func() (interface{}, error) {
		parts, err := p.fetchVolumeSegmentRows(ctx, read, segs, job)
		if err != nil || first.level < 0 {
			return parts, err
		}
		now := time.Now().UnixNano()
		for i, idx := range job {
			if err := p.storeStatsSegment(volumeSegmentKey(base, segs[idx]), parts[i], p.statsSegmentTTL(segs[idx], now, settled)); err != nil {
				return nil, err
			}
		}
		return parts, nil
	}
	level := "edge"
	if first.level >= 0 {
		level = metadataInventoryLevels[first.level].String()
	}
	flightKey := base + ":fill:" + level + ":" + strconv.FormatInt(first.start, 10) + ":" + strconv.FormatInt(last.end, 10)
	for attempt := 0; ; attempt++ {
		led := false
		v, err, _ := p.inventoryGroup.Do(flightKey, func() (interface{}, error) {
			led = true
			return fill()
		})
		if err == nil {
			return v.([]statsSegmentPart), nil
		}
		if attempt >= 2 || ctx.Err() != nil || !inheritedFailure(err, !led) || (led && errors.Is(err, context.DeadlineExceeded)) {
			return nil, err
		}
	}
}

// fetchVolumeSegmentRows reads the rows of one job: one stats_query over a
// single segment, or one stats_query_range over a run of same-level segments
// (step = level, the run clipped to [start, end) in the query as the
// volume_range path does), whose buckets are the segments.
func (p *Proxy) fetchVolumeSegmentRows(ctx context.Context, read statsSegmentRead, segs []inventorySegment, job []int) ([]statsSegmentPart, error) {
	first, last := segs[job[0]], segs[job[len(job)-1]]
	if len(job) == 1 {
		body, err := p.fetchVolumeStats(ctx, volumeRequest{startNs: first.start, endNs: first.end}, read.statsQuery)
		if err != nil {
			return nil, err
		}
		return read.kind.parse(body, nil)
	}
	stepNs := int64(metadataInventoryLevels[first.level])
	// The run's bounds are step-aligned, so VictoriaLogs' buckets are the
	// segments and its range is the run: no bucket past the end is read.
	params := url.Values{}
	params.Set("query", read.runQuery(first.start, last.end, stepNs))
	params.Set("start", strconv.FormatInt(first.start, 10))
	params.Set("end", strconv.FormatInt(last.end, 10))
	params.Set("step", exactVLDuration(time.Duration(stepNs)))
	body, err := p.postVolumeStats(ctx, "/select/logsql/stats_query_range", params)
	if err != nil {
		return nil, err
	}
	index := make(map[int64]int, len(job))
	for i, idx := range job {
		index[segs[idx].start] = i
	}
	return read.kind.parse(body, index)
}

// parseVolumeSegmentRows reads a VictoriaLogs stats answer. Without index it
// is one stats_query answer: one segment. With index it is a
// stats_query_range answer whose bucket start (Unix ns) selects the segment.
func parseVolumeSegmentRows(body []byte, index map[int64]int) ([][]volumeSegmentRow, error) {
	n := 1
	if index != nil {
		n = len(index)
	}
	out := make([][]volumeSegmentRow, n)
	parser := volumeSegmentFJPool.Get()
	defer releaseFJParser(&volumeSegmentFJPool, parser, len(body))
	v, err := parser.ParseBytes(body)
	if err != nil {
		if len(bytes.TrimSpace(body)) > 0 {
			// Not VictoriaLogs JSON: a failed call, which is never stored as an empty segment.
			return nil, errVLBodyNotJSON
		}
		return out, nil
	}
	for _, item := range v.GetArray("data", "result") {
		var kv []string
		if obj := item.GetObject("metric"); obj != nil {
			kv = make([]string, 0, 2*obj.Len())
			obj.Visit(func(key []byte, val *fj.Value) {
				if string(key) == "__name__" {
					return
				}
				kv = append(kv, string(key), string(val.GetStringBytes()))
			})
		}
		sortVolumeLabelPairs(kv)
		add := func(point *fj.Value) error {
			arr := point.GetArray()
			if len(arr) < 2 {
				return nil
			}
			ts, err := arr[0].Float64()
			if err != nil {
				return nil
			}
			bytes, err := strconv.ParseUint(string(arr[1].GetStringBytes()), 10, 64)
			if err != nil {
				return nil
			}
			slot := 0
			if index != nil {
				i, ok := index[int64(math.Round(ts))*int64(time.Second)]
				if !ok {
					return errVolumeSegmentBucket
				}
				slot = i
			}
			out[slot] = append(out[slot], volumeSegmentRow{kv: kv, bytes: bytes})
			return nil
		}
		if index == nil {
			if value := item.Get("value"); value != nil {
				if err := add(value); err != nil {
					return nil, err
				}
			}
			continue
		}
		for _, point := range item.GetArray("values") {
			if err := add(point); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

// sortVolumeLabelPairs sorts alternating name, value pairs by name, in
// place (an insertion sort: a row has a few grouping fields).
func sortVolumeLabelPairs(kv []string) {
	for i := 2; i+1 < len(kv); i += 2 {
		for j := i; j >= 2 && kv[j] < kv[j-2]; j -= 2 {
			kv[j], kv[j-2] = kv[j-2], kv[j]
			kv[j+1], kv[j-1] = kv[j-1], kv[j+1]
		}
	}
}

func (p *Proxy) loadVolumeSegment(ctx context.Context, key string) ([]volumeSegmentRow, bool) {
	part, ok := p.loadStatsSegment(ctx, volumeSegmentKind{}, key)
	if !ok {
		return nil, false
	}
	return part.(volumeSegmentPart), true
}

// loadStatsSegment reads a kept segment of kind from the shared read cache.
func (p *Proxy) loadStatsSegment(ctx context.Context, kind statsSegmentKind, key string) (statsSegmentPart, bool) {
	raw, _, _, ok := p.cacheGetShared(ctx, p.cache, key)
	if !ok {
		return nil, false
	}
	return kind.decode(raw)
}

// decodeVolumeSegment reads a cached segment (volumeSegmentEntry).
func decodeVolumeSegment(raw []byte) ([]volumeSegmentRow, bool) {
	parser := volumeSegmentFJPool.Get()
	defer releaseFJParser(&volumeSegmentFJPool, parser, len(raw))
	v, err := parser.ParseBytes(raw)
	if err != nil {
		return nil, false
	}
	labels, bytes := v.GetArray("r"), v.GetArray("b")
	if len(labels) != len(bytes) || (len(labels) == 0 && (v.Get("r") == nil || v.Get("b") == nil)) {
		return nil, false
	}
	rows := make([]volumeSegmentRow, len(labels))
	for i, item := range labels {
		arr, err := item.Array()
		if err != nil || len(arr)%2 != 0 {
			return nil, false
		}
		kv := make([]string, len(arr))
		for j, s := range arr {
			b, err := s.StringBytes()
			if err != nil {
				return nil, false
			}
			kv[j] = string(b)
		}
		n, err := bytes[i].Uint64()
		if err != nil {
			return nil, false
		}
		rows[i] = volumeSegmentRow{kv: kv, bytes: n}
	}
	return rows, true
}

func (p *Proxy) storeVolumeSegment(key string, rows []volumeSegmentRow, ttl time.Duration) error {
	return p.storeStatsSegment(key, volumeSegmentPart(rows), ttl)
}

// encodeVolumeSegment is the cached form of a volume segment (volumeSegmentEntry).
func encodeVolumeSegment(rows []volumeSegmentRow) ([]byte, error) {
	e := volumeSegmentEntry{Rows: make([][]string, len(rows)), Bytes: make([]uint64, len(rows))}
	for i, row := range rows {
		e.Rows[i], e.Bytes[i] = row.kv, row.bytes
		if e.Rows[i] == nil {
			e.Rows[i] = []string{}
		}
	}
	return json.Marshal(e)
}

// storeStatsSegment keeps a sealed segment in the shared read cache, or fails
// with errVolumeSegmentTooLarge when it exceeds the cache entry size.
func (p *Proxy) storeStatsSegment(key string, part statsSegmentPart, ttl time.Duration) error {
	raw, err := part.encode()
	if err != nil {
		return err
	}
	if len(raw) > p.cache.MaxEntrySizeBytes() {
		return errVolumeSegmentTooLarge
	}
	p.cache.SetWithTTL(key, raw, ttl)
	return nil
}

// volumeSegmentMerge sums segment rows per row as they arrive. The rows read
// for one request may hold at most budget bytes (strings plus a word per
// string and per row): past it the request is answered by one whole-window
// call, which -backend-max-buffered-response-bytes bounds the same way.
type volumeSegmentMerge struct {
	mu     sync.Mutex
	index  map[string]int
	rows   []volumeSegmentRow
	key    []byte
	size   int64
	budget int64
}

func newVolumeSegmentMerge(budget int64) *volumeSegmentMerge {
	return &volumeSegmentMerge{index: map[string]int{}, budget: budget}
}

func (m *volumeSegmentMerge) add(rows []volumeSegmentRow) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, row := range rows {
		m.size += 8
		for _, s := range row.kv {
			m.size += int64(len(s)) + 8
		}
		if m.budget > 0 && m.size > m.budget {
			return errVolumeSegmentTooLarge
		}
		m.key = m.key[:0]
		for _, s := range row.kv { // length-prefixed: no value can fake a boundary
			m.key = append(binary.AppendUvarint(m.key, uint64(len(s))), s...)
		}
		if i, ok := m.index[string(m.key)]; ok {
			m.rows[i].bytes += row.bytes
			continue
		}
		m.index[string(m.key)] = len(m.rows)
		m.rows = append(m.rows, row)
	}
	return nil
}

// mergeVolumeSegments sums the rows of every segment per row and answers like
// the whole-window path.
func (p *Proxy) mergeVolumeSegments(req volumeRequest, plan volumePlan, parts [][]volumeSegmentRow) map[string]interface{} {
	merge := newVolumeSegmentMerge(0)
	for _, part := range parts {
		_ = merge.add(part)
	}
	return p.volumeSegmentsAnswer(req, plan, merge.rows)
}

// volumeSegmentsAnswer names, limits and orders summed rows with the
// whole-window path's code.
func (p *Proxy) volumeSegmentsAnswer(req volumeRequest, plan volumePlan, merged []volumeSegmentRow) map[string]interface{} {
	buckets := map[int64]map[string]uint64{}
	metrics := map[string]map[string]string{}
	ms := volumeBucketMillis(req, 0)
	row := map[string]string{}
	for _, r := range merged {
		clear(row)
		for i := 0; i+1 < len(r.kv); i += 2 {
			row[r.kv[i]] = r.kv[i+1]
		}
		names := p.volumeNamesForRow(req, plan, row, metrics)
		if len(names) == 0 {
			continue
		}
		bucket := buckets[ms]
		if bucket == nil {
			bucket = map[string]uint64{}
			buckets[ms] = bucket
		}
		for _, name := range names {
			bucket[name] += r.bytes
		}
	}
	return volumeResult(req, buckets, metrics)
}
