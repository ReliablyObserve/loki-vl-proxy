package proxy

import (
	"bytes"
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"math"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/klauspost/compress/s2"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// The stats extent cache answers the stats_query_range calls of a metric
// query_range request from bucket data an earlier request already read, and
// asks VictoriaLogs only for the buckets it does not hold: the newest ones on
// a dashboard refresh, the oldest ones when a window moves back. Loki's
// results cache does the same with its query_range answers (split by
// -querier.split-queries-by-interval, extents per split, nothing newer than
// max_cache_freshness_per_query; defaults in Loki's configuration reference,
// https://grafana.com/docs/loki/latest/configure/).
//
// It works below the proxy's own evaluation, on VictoriaLogs' answers, which
// are made of whole buckets: with a step, VictoriaLogs widens start and end to
// the bucket edges k*step-offset (alignStartEndToStep in
// app/vlselect/logsql/logsql.go, v1.49.0 through v1.53.0) and every point of
// its answer is one bucket [edge, edge+step) computed from that bucket's rows
// alone. Its answer for a range is therefore the answer for each of its
// buckets, put together in its own series order (ProcessStatsQueryRangeRequest
// sorts series by metric column, name and labels, and points by time), and the
// cache rebuilds exactly that body. The proxy's evaluation then runs on the
// same bytes as without the cache, so its answer is the same.
//
// Only buckets that ended before now - -query-range-freshness are stored, in
// the proxy's response cache (memory, the disk tier and the peer fleet when
// configured) under the tenant's scope, for -query-range-extent-cache-ttl
// counted from the oldest read the entry holds (Loki keeps results cache
// entries for its default validity, 1h: the same reference). A query whose buckets depend on
// more than their own rows (a subquery, a relative time filter, time_add,
// running or total stats) and an answer the cache cannot read back exactly go
// to VictoriaLogs as before. An unwrap checked for conversion errors is cached
// as the counting query it sends (vlPostHTTP rewrites ahead of the cache): the
// rejected and the nan values are groups of their own in each bucket, which the
// check reads off the assembled answer, stored buckets included.

// statsExtentRequestKey marks a query_range request whose stats_query_range
// calls the extent cache may answer.
type statsExtentRequestKey struct{}

// statsExtentFetchKey marks the calls the extent cache sends itself.
type statsExtentFetchKey struct{}

const statsQueryRangePath = "/select/logsql/stats_query_range"

const (
	// statsExtentSplit is the time one cache entry covers at most, Loki's
	// default split_queries_by_interval (1h, Loki's configuration reference).
	statsExtentSplit = time.Hour
	// statsExtentMinChunkBuckets keeps coarse steps from spreading a range
	// over many small entries.
	statsExtentMinChunkBuckets = 128
	// statsExtentMaxGaps is the number of missing ranges read apart; more
	// are read as one range.
	statsExtentMaxGaps = 3
	// statsExtentKeyPrefix versions the stored entries.
	statsExtentKeyPrefix = "stats-extent:v1:"
)

// withStatsExtentCache lets the stats_query_range calls of r use the extent
// cache.
func (p *Proxy) withStatsExtentCache(r *http.Request) *http.Request {
	if !p.queryRangeExtentCache || p.cache == nil {
		return r
	}
	return r.WithContext(context.WithValue(r.Context(), statsExtentRequestKey{}, true))
}

// statsExtentRequest is a stats_query_range call the cache can answer: its
// bucket grid and the buckets VictoriaLogs answers for it.
type statsExtentRequest struct {
	params       url.Values
	step, offset int64
	first, last  int64 // bucket indexes, inclusive
	chunk        int64 // buckets per cache entry
	key          string
}

func (r *statsExtentRequest) edge(k int64) int64 { return k*r.step - r.offset }

// spanSalt names the call's bucket span in the build cost ledger under its key
// (never 0, which names the key itself).
func (r *statsExtentRequest) spanSalt() uint64 {
	return uint64(r.first)*0x9e3779b97f4a7c15 ^ uint64(r.last) | 1<<63
}

func (r *statsExtentRequest) chunkKey(j int64) string {
	return r.key + ":" + strconv.FormatInt(j, 10)
}

// statsExtentPost answers a stats_query_range call through the extent cache,
// or reports false when the call goes to VictoriaLogs unchanged.
func (p *Proxy) statsExtentPost(ctx context.Context, path string, params url.Values) (*http.Response, bool, error) {
	if path != statsQueryRangePath || p.cache == nil {
		return nil, false, nil
	}
	if on, _ := ctx.Value(statsExtentRequestKey{}).(bool); !on {
		return nil, false, nil
	}
	if fetch, _ := ctx.Value(statsExtentFetchKey{}).(bool); fetch {
		return nil, false, nil
	}
	req, ok := p.statsExtentRequestFor(ctx, params)
	if !ok {
		return nil, false, nil
	}
	horizon := cache.Now().Add(-p.queryRangeFreshness).UnixNano()
	lastStored := statsExtentFloorDiv(horizon+req.offset, req.step) - 1
	if lastStored < req.first || p.queryRangeExtentCacheTTL <= 0 || p.cache.MaxEntrySizeBytes() <= 0 {
		return nil, false, nil // nothing old enough to keep, or nowhere to keep it
	}
	started := time.Now()
	resp, outcome, err := p.statsExtentAnswer(ctx, req, lastStored)
	p.observeInternalOperation(ctx, "stats_extent_cache", outcome, time.Since(started))
	return resp, true, err
}

// statsExtentAnswer assembles the answer of req from stored buckets and
// VictoriaLogs calls for the missing ones, and stores what it read.
func (p *Proxy) statsExtentAnswer(ctx context.Context, req *statsExtentRequest, lastStored int64) (*http.Response, string, error) {
	fetchCtx := context.WithValue(ctx, statsExtentFetchKey{}, true)
	// A read of these buckets that just finished may still be being stored:
	// its buckets are the ones this lookup would read again.
	p.statsExtentPending.wait(ctx, req.key)
	chunks, chunkTiers := p.loadStatsExtentChunkTiers(ctx, req, lastStored, true)
	var covered [][2]int64
	for _, c := range chunks {
		if from, to := max(c.from, req.first), statsExtentMin(c.to, req.last); from <= to {
			covered = append(covered, [2]int64{from, to})
		}
	}
	gaps := statsExtentGaps(req.first, req.last, covered)
	if len(gaps) > statsExtentMaxGaps {
		gaps = [][2]int64{{gaps[0][0], gaps[len(gaps)-1][1]}}
	}
	// A heavy scan of the presence class over few streams is read in parts (presence_scan_split.go).
	gaps, split, splitRelease := p.statsExtentSplit(ctx, req, gaps)
	if len(gaps) == 1 && gaps[0] == [2]int64{req.first, req.last} {
		// Nothing stored: the call as it came, kept off the request path.
		return p.statsExtentMiss(fetchCtx, req, lastStored, chunks, p.statsExtentReadLimit(req, req.first, req.last))
	}
	fetchCtx, fragments, resps, errs, err := p.statsExtentFetchGaps(fetchCtx, req, gaps, split, splitRelease)
	if err != nil {
		return nil, "error", err
	}
	for i := range gaps {
		if errs[i] != nil {
			return nil, "error", errs[i]
		}
		if resps[i] != nil {
			// VictoriaLogs refused the range: its answer stands for the call.
			for k, other := range resps {
				if k != i && other != nil {
					_ = other.Body.Close()
				}
			}
			return resps[i], "error", nil
		}
	}
	for _, f := range fragments {
		if f == nil {
			// An answer the cache cannot take apart exactly: the call goes as it came.
			return p.statsExtentPassThrough(fetchCtx, req)
		}
	}
	pieces := make([]*statsExtentFragment, 0, len(chunks)+len(fragments))
	var used []int64 // the chunks whose buckets the answer reads, not fetched again
	for j, c := range chunks {
		// The stored buckets the reads do not hold (all but the ones a
		// merged read of several gaps took again).
		n := len(pieces)
		for _, r := range statsExtentGaps(max(c.from, req.first), statsExtentMin(c.to, req.last), append([][2]int64(nil), gaps...)) {
			pieces = append(pieces, c.slice(r[0], r[1]))
		}
		if len(pieces) > n {
			used = append(used, j)
		}
	}
	pieces = append(pieces, fragments...)
	for _, c := range chunks {
		noteQueryStepsRead(ctx, c.readAt) // a step evaluated from these buckets expires with them
	}
	body, ok := renderStatsExtentPieces(pieces)
	if !ok {
		return p.statsExtentPassThrough(fetchCtx, req)
	}
	// An answer read whole from stored buckets avoided its call: when this
	// replica measured that very call (same arguments and buckets) when it
	// last went to VictoriaLogs, its work is the saving, counted once, on the
	// first chunk. Other stored buckets an answer used have no recorded share
	// of the reads that stored them (vl_reuse.go).
	var (
		callWork     metrics.VLWork
		callRecorded bool
	)
	if len(fragments) == 0 {
		callWork, callRecorded = p.buildCosts.getSalted(req.key, req.spanSalt())
	}
	for n, j := range used {
		if n == 0 && callRecorded {
			p.noteReuse(ctx, metrics.ReuseStatsExtent, metrics.ReuseTierOf(chunkTiers[j]), callWork, true)
			continue
		}
		p.noteReuse(ctx, metrics.ReuseStatsExtent, metrics.ReuseTierOf(chunkTiers[j]), metrics.VLWork{}, false)
	}
	// Kept off the request path: re-encoding a split is the costliest part
	// of a partial answer.
	stored := p.statsExtentPending.begin(req.key)
	p.storeOffRequestPath(func() {
		defer stored()
		p.storeStatsExtentChunks(req, lastStored, chunks, fragments)
	})
	outcome := "partial"
	if len(fragments) == 0 {
		outcome = "hit"
	}
	return statsExtentResponse(body), outcome, nil
}

// statsExtentSplit cuts the one missing range of a heavy presence-class scan into parts (statsSplitParts); split is
// false when gaps stay as they are. A scan shorter than -backend-heavy-query-min-range splits only with a heavy-query
// slot free at once, returned as release for its parts (statsSplitFetch): without one it stays one call.
func (p *Proxy) statsExtentSplit(ctx context.Context, req *statsExtentRequest, gaps [][2]int64) ([][2]int64, bool, func()) {
	if len(gaps) != 1 {
		return gaps, false, nil
	}
	parts, outcome := p.statsSplitParts(ctx, req, gaps[0])
	if outcome == "" {
		return gaps, false, nil
	}
	var release func()
	if parts >= 2 {
		// One split read per replica at a time (statsSplitFetch clears the mark when its parts are read).
		var ok bool
		if release, ok = p.beginSplitRead(ctx, statsQueryRangePath, req.params); !ok {
			parts, outcome = 1, "busy"
		}
	}
	p.observeInternalOperation(ctx, presenceSplitOperation, outcome, 0)
	if parts < 2 {
		return gaps, false, nil
	}
	return splitStatsGap(gaps[0], parts), true, release
}

// statsExtentFetchGaps reads the missing ranges: the parts of a split scan side by side under its one heavy slot, the
// ranges of a heavy call one after another, others side by side. The context returned is the one a pass-through of
// the call uses.
func (p *Proxy) statsExtentFetchGaps(fetchCtx context.Context, req *statsExtentRequest, gaps [][2]int64, split bool, splitRelease func()) (context.Context, []*statsExtentFragment, []*http.Response, []error, error) {
	fragments := make([]*statsExtentFragment, len(gaps))
	errs := make([]error, len(gaps))
	resps := make([]*http.Response, len(gaps))
	if split {
		if err := p.statsSplitFetch(fetchCtx, req, gaps, splitRelease, fragments, resps, errs); err != nil {
			return fetchCtx, nil, nil, nil, err
		}
	} else if p.statsExtentGapsHeavy(req, gaps) {
		// The uncached call is heavy: it holds one of
		// -backend-max-concurrent-heavy-queries slots until its answer is
		// read. Each read of a missing range takes such a slot too, even one
		// shorter than -backend-heavy-query-min-range (together they read
		// what the uncached call reads), and they go one after another, so
		// the request never holds more than the one slot its uncached call
		// would.
		fetchCtx = context.WithValue(fetchCtx, statsExtentHeavyKey{}, true)
		for i, gap := range gaps {
			// The first read that fails or cannot be used decides the answer.
			if fragments[i], resps[i], errs[i] = p.statsExtentFetch(fetchCtx, req, gap, p.statsExtentReadLimit(req, gap[0], gap[1])); fragments[i] == nil {
				break
			}
		}
	} else {
		var wg sync.WaitGroup
		for i, gap := range gaps {
			wg.Add(1)
			go func() {
				defer wg.Done()
				fragments[i], resps[i], errs[i] = p.statsExtentFetch(fetchCtx, req, gap, p.statsExtentReadLimit(req, gap[0], gap[1]))
			}()
		}
		wg.Wait()
	}
	return fetchCtx, fragments, resps, errs, nil
}

// statsExtentReadLimit bounds the copy the cache keeps of a read of buckets
// [first, last]. The read is stored one split per cache entry, and the cache
// refuses an entry over its entry size by itself, so a read is worth keeping
// while each of its splits can fit one entry: an answer larger than one entry
// is kept split by split. The copy never exceeds
// -backend-max-buffered-response-bytes, the bound of the caller's own read of
// the same answer (the settled steps keep their copy under the same bound).
func (p *Proxy) statsExtentReadLimit(req *statsExtentRequest, first, last int64) int64 {
	entry := int64(p.cache.MaxEntrySizeBytes())
	limit := int64(p.limits().BufferedBackendBodyBytes)
	if limit <= 0 {
		limit = math.MaxInt64
	}
	if splits := statsExtentFloorDiv(last, req.chunk) - statsExtentFloorDiv(first, req.chunk) + 1; entry > 0 && splits <= limit/entry {
		limit = entry * splits
	}
	return limit
}

// statsExtentMiss sends the call unchanged and hands its answer on as it
// streams, keeping a copy of what the caller reads: once the caller has read
// it whole, the buckets are taken apart and stored off the request path.
func (p *Proxy) statsExtentMiss(ctx context.Context, req *statsExtentRequest, lastStored int64, chunks map[int64]*statsExtentChunk, limit int64) (*http.Response, string, error) {
	// The call's own VictoriaLogs work: what a later identical call answered
	// from the buckets it stores avoids (vl_reuse.go). The answer comes back
	// read whole, so the work is complete when the call returns.
	scoped, built := withWorkScope(ctx)
	resp, err := p.statsExtentPostShared(scoped, req.params)
	if err != nil {
		return nil, "error", err
	}
	if resp.StatusCode != http.StatusOK {
		return resp, "error", nil
	}
	// Registered as soon as the answer is here, before the caller reads it:
	// a request that looks these buckets up while the caller parses the
	// answer, or once it has freed its slot, waits for the store instead of
	// reading them again. An answer the caller does not read whole is not
	// stored, and its close ends the registration.
	work := built.work()
	stored := p.statsExtentPending.begin(req.key)
	resp.Body = &statsExtentTee{ReadCloser: resp.Body, limit: limit, abandoned: stored, done: func(body []byte) {
		p.storeStatsExtentAsync(stored, func() {
			outcome := "unreadable"
			if f, ok := parseStatsExtentFragment(body, req, req.first, req.last); ok {
				p.storeStatsExtentChunks(req, lastStored, chunks, []*statsExtentFragment{f})
				p.buildCosts.putSalted(req.key, req.spanSalt(), work)
				outcome = "stored"
			}
			p.observeInternalOperation(context.Background(), "stats_extent_cache", outcome, 0)
		})
	}}
	return resp, "miss", nil
}

// statsExtentPostShared is vlPostHTTP for the extent cache's reads of VictoriaLogs, shared by identical reads in
// flight: requests of one tenant scope that ask for the same buckets at the same time make one call (the coalescer,
// keyed by the form and the scope, which carries the tenant and its credentials), and the call stops only when its
// last waiter leaves. The answer comes back read whole, as every caller of these reads takes it.
func (p *Proxy) statsExtentPostShared(ctx context.Context, params url.Values) (*http.Response, error) {
	recordStreamGroupedFreshRead(ctx, statsQueryRangePath, params)
	key := "stats_extent:" + params.Encode() + ":scope:" + p.contextScopeFingerprint(ctx)
	if statsReadChunks(ctx) {
		// A read whose caller reads in chunks on an overflow ends at the bound (levelWitnessResponse): it is
		// never shared with a caller that is sent the full chain again instead.
		key += ":chunks"
	}
	status, _, body, err := p.coalescer.DoWithGuardCtx(ctx, key, func() bool { return true }, func(callCtx context.Context) (*http.Response, error) {
		return p.vlPostHTTP(callCtx, statsQueryRangePath, params)
	})
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": {"application/json"}},
		Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body))}, nil
}

// statsExtentTee copies what the caller reads of a VictoriaLogs answer, up to
// limit bytes, and hands the copy to done when the caller closes the body
// after reading it to the end. An answer read in part (a caller that stopped
// at a limit) or larger than limit is not handed on.
type statsExtentTee struct {
	io.ReadCloser
	limit     int64
	buf       bytes.Buffer
	over, eof bool
	closed    bool
	done      func([]byte)
	// abandoned, when set, runs on the first close that does not hand the
	// copy to done.
	abandoned func()
}

func (t *statsExtentTee) Read(b []byte) (int, error) {
	n, err := t.ReadCloser.Read(b)
	if n > 0 && !t.over {
		if int64(t.buf.Len()+n) > t.limit {
			t.over = true
			t.buf = bytes.Buffer{}
		} else {
			t.buf.Write(b[:n])
		}
	}
	if err == io.EOF {
		t.eof = true
	}
	return n, err
}

func (t *statsExtentTee) Close() error {
	err := t.ReadCloser.Close()
	if !t.closed {
		t.closed = true
		if t.eof && !t.over {
			t.done(t.buf.Bytes())
		} else if t.abandoned != nil {
			t.abandoned()
		}
	}
	return err
}

// statsExtentStoreSlots bounds the stores running off the request path; an
// answer that finds every slot busy is not kept.
const statsExtentStoreSlots = 4

// storeStatsExtentAsync runs store in the background when a slot is free,
// and calls stored once it is done or skipped. Shutdown waits for the running
// stores.
func (p *Proxy) storeStatsExtentAsync(stored func(), store func()) {
	if !p.statsExtentStores.start() {
		stored()
		p.observeInternalOperation(context.Background(), "stats_extent_cache", "store_skipped", 0)
		return
	}
	go func() {
		defer p.statsExtentStores.done()
		defer stored()
		store()
	}()
}

// statsExtentPendingWait bounds how long a lookup waits for a store of its
// extent key in progress before it reads VictoriaLogs instead.
const statsExtentPendingWait = 2 * time.Second

// statsExtentPendingStores tracks the extent stores in progress per extent
// key. A stats read is answered to its callers before its buckets are stored
// (off the request path), and the stats_query_range slot of a caller is free
// once it has read the answer: a request that takes the slot next, for the
// same buckets, would find nothing stored yet and read them from
// VictoriaLogs again. Instead its lookup waits until the stores of its key
// finish (bounded by statsExtentPendingWait and its context).
type statsExtentPendingStores struct {
	mu sync.Mutex
	m  map[string]*statsExtentPendingStore
}

type statsExtentPendingStore struct {
	n    int
	done chan struct{}
}

// begin records a store of key in progress; the returned func ends it and
// may be called more than once.
func (s *statsExtentPendingStores) begin(key string) func() {
	s.mu.Lock()
	if s.m == nil {
		s.m = map[string]*statsExtentPendingStore{}
	}
	ps := s.m[key]
	if ps == nil {
		ps = &statsExtentPendingStore{done: make(chan struct{})}
		s.m[key] = ps
	}
	ps.n++
	s.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			s.mu.Lock()
			defer s.mu.Unlock()
			if ps.n--; ps.n == 0 {
				delete(s.m, key)
				close(ps.done)
			}
		})
	}
}

// wait returns once no store of key is in progress, the wait bound passed or
// ctx ended.
func (s *statsExtentPendingStores) wait(ctx context.Context, key string) {
	s.mu.Lock()
	ps := s.m[key]
	s.mu.Unlock()
	if ps == nil {
		return
	}
	timer := time.NewTimer(statsExtentPendingWait)
	defer timer.Stop()
	select {
	case <-ps.done:
	case <-timer.C:
	case <-ctx.Done():
	}
}

// statsExtentStoreGroup bounds and tracks the stores running off the request
// path. Unlike a sync.WaitGroup, starting a store while another goroutine
// waits is allowed: requests keep starting stores while Shutdown (or a test)
// waits for the running ones.
type statsExtentStoreGroup struct {
	mu      sync.Mutex
	idle    *sync.Cond
	running int
	limit   int
	closed  bool
	held    []func() // Config.StoresHeldUntilWait
}

func newStatsExtentStoreGroup(limit int) *statsExtentStoreGroup {
	g := &statsExtentStoreGroup{limit: limit}
	g.idle = sync.NewCond(&g.mu)
	return g
}

// start takes a slot, or reports false when every slot is busy or the proxy
// is shutting down.
func (g *statsExtentStoreGroup) start() bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed || g.running >= g.limit {
		return false
	}
	g.running++
	return true
}

func (g *statsExtentStoreGroup) done() {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.running--; g.running == 0 {
		g.idle.Broadcast()
	}
}

// WaitOffRequestPathStores returns once no cache store started off a request's path (the stats extents' and the
// settled steps') is running: the next request reads what the earlier ones stored, as a later request on a busy
// proxy would.
func (p *Proxy) WaitOffRequestPathStores() {
	for _, store := range p.statsExtentStores.takeHeld() {
		store()
	}
	p.statsExtentStores.wait()
}

func (g *statsExtentStoreGroup) hold(store func()) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.held = append(g.held, store)
}

func (g *statsExtentStoreGroup) takeHeld() []func() {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	held := g.held
	g.held = nil
	return held
}

// wait returns once no store is running.
func (g *statsExtentStoreGroup) wait() {
	if g == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for g.running > 0 {
		g.idle.Wait()
	}
}

// close refuses new stores and waits for the running ones.
func (g *statsExtentStoreGroup) close() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.closed = true
	g.mu.Unlock()
	g.wait()
}

// statsExtentPassThrough sends the call unchanged and hands its answer on.
func (p *Proxy) statsExtentPassThrough(ctx context.Context, req *statsExtentRequest) (*http.Response, string, error) {
	resp, err := p.statsExtentPostShared(ctx, req.params)
	if err != nil {
		return nil, "error", err
	}
	return resp, "unreadable", nil
}

// statsExtentHeavyKey marks the reads of the missing ranges of a heavy call:
// each is admitted as a heavy call (admitBackendRequest).
type statsExtentHeavyKey struct{}

func statsExtentReadIsHeavy(ctx context.Context) bool {
	heavy, _ := ctx.Value(statsExtentHeavyKey{}).(bool)
	return heavy
}

// statsExtentGapsHeavy reports whether the request or one of its missing
// ranges is a heavy VictoriaLogs call (isHeavyBackendRequest), which takes a
// heavy-query slot.
func (p *Proxy) statsExtentGapsHeavy(req *statsExtentRequest, gaps [][2]int64) bool {
	if p.heavyQueryLimiter == nil {
		return false
	}
	if isHeavyBackendRequest(statsQueryRangePath, req.params, p.backendHeavyQueryMinRange) {
		return true
	}
	for _, gap := range gaps {
		if isHeavyBackendRequest(statsQueryRangePath, req.gapParams(gap), p.backendHeavyQueryMinRange) {
			return true
		}
	}
	return false
}

// gapParams are the arguments of the call reading the buckets of gap.
func (r *statsExtentRequest) gapParams(gap [2]int64) url.Values {
	params := cloneURLValues(r.params)
	if gap[0] != r.first {
		params.Set("start", time.Unix(0, r.edge(gap[0])).UTC().Format(time.RFC3339Nano))
	}
	if gap[1] != r.last {
		// The end is exclusive: the last bucket asked for ends there.
		params.Set("end", time.Unix(0, r.edge(gap[1]+1)).UTC().Format(time.RFC3339Nano))
	}
	return params
}

// statsExtentFetch reads the buckets of gap from VictoriaLogs: a non-nil
// response is VictoriaLogs' refusal, a nil fragment without one an answer the
// cache cannot use.
func (p *Proxy) statsExtentFetch(ctx context.Context, req *statsExtentRequest, gap [2]int64, limit int64) (*statsExtentFragment, *http.Response, error) {
	resp, err := p.statsExtentPostShared(ctx, req.gapParams(gap))
	if err != nil {
		return nil, nil, err
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		_ = resp.Body.Close()
		resp.Body = io.NopCloser(bytes.NewReader(body))
		resp.ContentLength = int64(len(body))
		return nil, resp, nil
	}
	body, whole, err := readStatsExtentBody(resp.Body, limit)
	_ = resp.Body.Close()
	if err != nil {
		return nil, nil, err
	}
	if !whole {
		return nil, nil, nil
	}
	f, ok := parseStatsExtentFragment(body, req, gap[0], gap[1])
	if !ok {
		return nil, nil, nil
	}
	return f, nil, nil
}

// readStatsExtentBody reads body up to limit bytes; whole is false when it
// holds more, and everything read is returned either way.
func readStatsExtentBody(body io.Reader, limit int64) (data []byte, whole bool, err error) {
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(io.LimitReader(body, limit+1)); err != nil {
		return nil, false, err
	}
	return buf.Bytes(), int64(buf.Len()) <= limit, nil
}

// loadStatsExtentChunks reads the stored splits of req, side by side: a
// miss may ask the disk tier and a peer.
func (p *Proxy) loadStatsExtentChunks(ctx context.Context, req *statsExtentRequest, lastStored int64) map[int64]*statsExtentChunk {
	chunks, _ := p.loadStatsExtentChunkTiers(ctx, req, lastStored, false)
	return chunks
}

// loadStatsExtentChunkTiers is loadStatsExtentChunks that also reports, with tiers set, the tier each chunk was
// read from (vl_reuse.go).
func (p *Proxy) loadStatsExtentChunkTiers(ctx context.Context, req *statsExtentRequest, lastStored int64, tiers bool) (map[int64]*statsExtentChunk, map[int64]string) {
	firstChunk := statsExtentFloorDiv(req.first, req.chunk)
	lastChunk := statsExtentFloorDiv(statsExtentMin(req.last, lastStored), req.chunk)
	found := make([]*statsExtentChunk, lastChunk-firstChunk+1)
	var foundTiers []string
	if tiers {
		foundTiers = make([]string, len(found))
	}
	var wg sync.WaitGroup
	for j := firstChunk; j <= lastChunk; j++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			raw, tier, ok := p.cacheGetWithTier(ctx, p.cache, req.chunkKey(j))
			if !ok {
				return
			}
			if tiers {
				foundTiers[j-firstChunk] = tier
			}
			c, err := decodeStatsExtentChunk(raw)
			if err != nil || c.from < j*req.chunk || c.to >= (j+1)*req.chunk || c.from > c.to {
				return
			}
			found[j-firstChunk] = c
		}()
	}
	wg.Wait()
	chunks := make(map[int64]*statsExtentChunk, len(found))
	var chunkTiers map[int64]string
	if tiers {
		chunkTiers = make(map[int64]string, len(found))
	}
	for i, c := range found {
		if c != nil {
			chunks[firstChunk+int64(i)] = c
			if tiers {
				chunkTiers[firstChunk+int64(i)] = foundTiers[i]
			}
		}
	}
	return chunks, chunkTiers
}

func statsExtentResponse(body []byte) *http.Response {
	return &http.Response{
		Status:        "200 OK",
		StatusCode:    http.StatusOK,
		Proto:         "HTTP/1.1",
		ProtoMajor:    1,
		ProtoMinor:    1,
		Header:        http.Header{"Content-Type": {"application/json"}},
		Body:          io.NopCloser(bytes.NewReader(body)),
		ContentLength: int64(len(body)),
	}
}

// statsExtentRequestFor reads the bucket grid of a stats_query_range call, or
// reports false when its buckets are not the cache's to answer.
func (p *Proxy) statsExtentRequestFor(ctx context.Context, params url.Values) (*statsExtentRequest, bool) {
	params = guardOutboundQuery(params, p.exactRegexps())
	if !statsExtentQueryCacheable(params.Get("query")) || len(params["start"]) != 1 || len(params["end"]) != 1 || len(params["step"]) != 1 || len(params["offset"]) > 1 {
		return nil, false
	}
	step, ok := parseVLWholeDuration(params.Get("step"))
	if !ok || step < int64(time.Millisecond) {
		return nil, false
	}
	var offset int64
	if raw := params.Get("offset"); raw != "" {
		if offset, ok = parseVLWholeDuration(raw); !ok {
			return nil, false
		}
	}
	start, okStart := parseVLStatsTime(params.Get("start"))
	end, okEnd := parseVLStatsTime(params.Get("end"))
	if !okStart || !okEnd || start+offset < 0 || end-1+offset <= 0 {
		return nil, false
	}
	req := &statsExtentRequest{
		params: params,
		step:   step,
		offset: offset,
		first:  statsExtentFloorDiv(start+offset, step),
		last:   statsExtentFloorDiv(end-1+offset, step),
	}
	if req.first > req.last {
		return nil, false
	}
	req.chunk = max(int64(statsExtentSplit)/step, statsExtentMinChunkBuckets)
	// The key holds every argument but the range, and what the call may read:
	// the tenant, the routing and the forwarded identity.
	names := make([]string, 0, len(params))
	for name := range params {
		switch name {
		case "start", "end", "timeout":
		default:
			names = append(names, name)
		}
	}
	sort.Strings(names)
	h := sha256.New()
	scope := p.contextScopeFingerprint(ctx)
	_, _ = io.WriteString(h, scope)
	for _, name := range names {
		_, _ = io.WriteString(h, "\x00"+name)
		for _, v := range params[name] {
			_, _ = io.WriteString(h, "\x01"+v)
		}
	}
	_, _ = io.WriteString(h, "\x00chunk="+strconv.FormatInt(req.chunk, 10))
	req.key = statsExtentKeyPrefix + hex.EncodeToString(h.Sum(nil)) + credentialScopeMark(scope)
	return req, true
}

// statsExtentQueryCacheable reports whether every bucket of the query's answer
// depends on that bucket's rows alone. VictoriaLogs runs the stats of a range
// query per bucket, with sort, first and last partitioned by bucket and limit
// and offset refused after the stats (GetStatsLabelsAddGroupingByTime and
// addPartitionByTime in lib/logstorage/parser.go). What remains to refuse:
// a subquery (in(...), join, union), which reads the whole range; a time
// filter, which may be relative to the query's end; time_add, which moves
// rows across buckets; and running_stats or total_stats, which carry values
// across buckets.
func statsExtentQueryCacheable(query string) bool {
	if query == "" || strings.Contains(query, "_time:") {
		return false
	}
	for _, pipe := range logsQLPipeNameRE.FindAllStringSubmatch(query, -1) {
		switch pipe[1] {
		case "join", "union", "time_add", "running_stats", "total_stats":
			return false
		}
	}
	// A pipe inside parentheses is a subquery.
	depth := 0
	for i := 0; i < len(query); i++ {
		switch c := query[i]; c {
		case '"', '\'', '`':
			end := statsExtentQuotedEnd(query, i)
			if end < 0 {
				return false
			}
			i = end
		case '(':
			depth++
		case ')':
			depth--
		case '|':
			if depth > 0 {
				return false
			}
		}
	}
	return depth == 0
}

// statsExtentQuotedEnd returns the index of the quote closing the quoted
// LogsQL string at i, or -1.
func statsExtentQuotedEnd(s string, i int) int {
	quote := s[i]
	for j := i + 1; j < len(s); j++ {
		switch s[j] {
		case '\\':
			if quote != '`' {
				j++
			}
		case quote:
			return j
		}
	}
	return -1
}

// parseVLWholeDuration reads a duration of one whole number and one unit, the
// forms the proxy sends (10s, 60000000000ns, -1ns), as VictoriaLogs reads it
// (tryParseDuration in lib/logstorage/values_encoder.go).
func parseVLWholeDuration(raw string) (int64, bool) {
	s := raw
	negative := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	digits := 0
	for digits < len(s) && s[digits] >= '0' && s[digits] <= '9' {
		digits++
	}
	if digits == 0 || digits > 15 {
		return 0, false
	}
	n, err := strconv.ParseInt(s[:digits], 10, 64)
	if err != nil {
		return 0, false
	}
	var unit int64
	switch s[digits:] {
	case "ns":
		unit = 1
	case "us", "µs":
		unit = int64(time.Microsecond)
	case "ms":
		unit = int64(time.Millisecond)
	case "s":
		unit = int64(time.Second)
	case "m":
		unit = int64(time.Minute)
	case "h":
		unit = int64(time.Hour)
	case "d":
		unit = 24 * int64(time.Hour)
	case "w":
		unit = 7 * 24 * int64(time.Hour)
	default:
		return 0, false
	}
	if n > math.MaxInt64/unit {
		return 0, false
	}
	if negative {
		return -n * unit, true
	}
	return n * unit, true
}

// parseVLStatsTime reads a start or end argument in the forms whose meaning is
// fixed, as VictoriaLogs reads them (timeutil.ParseTimeAt): an RFC3339 time in
// UTC, or a whole Unix timestamp whose size tells seconds, milliseconds,
// microseconds or nanoseconds (getUnixTimestampNanoseconds).
func parseVLStatsTime(raw string) (int64, bool) {
	if raw == "" {
		return 0, false
	}
	if strings.HasSuffix(raw, "Z") {
		t, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			return 0, false
		}
		return t.UnixNano(), true
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, false
	}
	switch {
	case n < 1<<31:
		return n * 1e9, true
	case n < 1e3*(1<<31):
		return n * 1e6, true
	case n < 1e6*(1<<31):
		return n * 1e3, true
	}
	return n, true
}

// statsExtentMin is the smallest of values (the package's tests declare their
// own min).
func statsExtentMin(first int64, rest ...int64) int64 {
	for _, v := range rest {
		if v < first {
			first = v
		}
	}
	return first
}

func statsExtentFloorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// statsExtentGaps returns the ranges of [first, last] that covered does not
// hold.
func statsExtentGaps(first, last int64, covered [][2]int64) [][2]int64 {
	sort.Slice(covered, func(i, j int) bool { return covered[i][0] < covered[j][0] })
	var gaps [][2]int64
	next := first
	for _, c := range covered {
		if c[0] > next {
			gaps = append(gaps, [2]int64{next, c[0] - 1})
		}
		next = max(next, c[1]+1)
	}
	if next <= last {
		gaps = append(gaps, [2]int64{next, last})
	}
	return gaps
}

// statsExtentSeries is one series of a stats_query_range answer as
// VictoriaLogs wrote it: its metric object, the part of its sort key after the
// name (the non-empty labels, see MarshalFieldsToJSON), and its points.
type statsExtentSeries struct {
	name     string
	metric   []byte
	labelKey []byte
	points   []statsExtentPoint
}

type statsExtentPoint struct {
	k   int64  // bucket index
	raw []byte // [timestamp,"value"] as written
}

// statsExtentFragment holds the buckets [from, to] of an answer.
type statsExtentFragment struct {
	from, to int64
	names    []string // the result names in VictoriaLogs' column order
	series   []*statsExtentSeries
	readAt   int64 // when VictoriaLogs answered, unix ns
}

const statsExtentBodyHead = `{"status":"success","data":{"resultType":"matrix","result":[`
const statsExtentBodyTail = `]}}`

// parseStatsExtentFragment takes a stats_query_range answer apart, or reports
// false when it is not exactly the form VictoriaLogs writes
// (stats_query_range_response.qtpl), its points are not on the request's grid
// inside [from, to], or its series are not in VictoriaLogs' order: the cache
// then leaves the call alone.
func parseStatsExtentFragment(body []byte, req *statsExtentRequest, from, to int64) (*statsExtentFragment, bool) {
	if !bytes.HasPrefix(body, []byte(statsExtentBodyHead)) || !bytes.HasSuffix(body, []byte(statsExtentBodyTail)) {
		return nil, false
	}
	f := &statsExtentFragment{from: from, to: to, readAt: cache.Now().UnixNano()}
	s := &statsExtentScanner{b: body, i: len(statsExtentBodyHead)}
	seen := map[string]bool{}
	for !s.at(']') {
		if len(f.series) > 0 && !s.eat(",") {
			return nil, false
		}
		series, ok := s.series(req, from, to)
		if !ok || seen[string(series.metric)] {
			return nil, false
		}
		seen[string(series.metric)] = true
		if n := len(f.names); n == 0 || f.names[n-1] != series.name {
			for _, name := range f.names {
				if name == series.name {
					return nil, false // a name's series are together
				}
			}
			f.names = append(f.names, series.name)
		} else if prev := f.series[len(f.series)-1]; bytes.Compare(prev.labelKey, series.labelKey) >= 0 {
			return nil, false
		}
		f.series = append(f.series, series)
	}
	if s.i != len(body)-len(statsExtentBodyTail) {
		return nil, false
	}
	// What is rebuilt from the parts must be the answer itself.
	rebuilt, ok := renderStatsExtentPieces([]*statsExtentFragment{f})
	return f, ok && bytes.Equal(rebuilt, body)
}

type statsExtentScanner struct {
	b []byte
	i int
	// arena, when set, is where the points of the series read go: one array for the whole answer, sized once from its
	// text, so a series' points do not grow by doubling (which allocated about three times their size).
	arena []statsExtentPoint
}

// arenaRest is the unused part of the arena, empty, for the next series' points: appends stay inside it.
func (s *statsExtentScanner) arenaRest() []statsExtentPoint {
	if cap(s.arena) > len(s.arena) {
		return s.arena[len(s.arena):len(s.arena)]
	}
	return nil
}

// arenaTake fixes points, read through arenaRest, as the series' own window of the arena (its capacity ends with it,
// so an append cannot reach the next series); points that outgrew the arena are left as they are.
func (s *statsExtentScanner) arenaTake(points []statsExtentPoint) []statsExtentPoint {
	n := len(points)
	if n == 0 || n > cap(s.arena)-len(s.arena) || &points[0] != &s.arena[:len(s.arena)+1][len(s.arena)] {
		return points
	}
	s.arena = s.arena[:len(s.arena)+n]
	return points[:n:n]
}

func (s *statsExtentScanner) at(c byte) bool { return s.i < len(s.b) && s.b[s.i] == c }

func (s *statsExtentScanner) eat(lit string) bool {
	if !bytes.HasPrefix(s.b[s.i:], []byte(lit)) {
		return false
	}
	s.i += len(lit)
	return true
}

// str scans a JSON string and returns it as written, quotes included.
func (s *statsExtentScanner) str() ([]byte, bool) {
	if !s.at('"') {
		return nil, false
	}
	start := s.i
	for j := s.i + 1; j < len(s.b); j++ {
		switch s.b[j] {
		case '\\':
			j++
		case '"':
			s.i = j + 1
			return s.b[start:s.i], true
		}
	}
	return nil, false
}

func (s *statsExtentScanner) series(req *statsExtentRequest, from, to int64) (*statsExtentSeries, bool) {
	if !s.eat(`{"metric":{"__name__":`) {
		return nil, false
	}
	metricStart := s.i - len(`{"__name__":`)
	name, ok := s.str()
	if !ok {
		return nil, false
	}
	labelKey := []byte{'{'}
	for s.at(',') {
		s.i++
		pairStart := s.i
		key, ok := s.str()
		if !ok || len(key) == 2 || !s.eat(":") {
			return nil, false // an empty label name is keyed as _msg
		}
		value, ok := s.str()
		if !ok {
			return nil, false
		}
		if len(value) > 2 {
			if len(labelKey) > 1 {
				labelKey = append(labelKey, ',')
			}
			labelKey = append(labelKey, s.b[pairStart:s.i]...)
		}
	}
	if !s.eat("}") {
		return nil, false
	}
	series := &statsExtentSeries{name: string(name), metric: s.b[metricStart:s.i], labelKey: append(labelKey, '}')}
	if !s.eat(`,"values":[`) {
		return nil, false
	}
	for !s.at(']') {
		if len(series.points) > 0 && !s.eat(",") {
			return nil, false
		}
		pointStart := s.i
		if !s.eat("[") {
			return nil, false
		}
		numStart := s.i
		for s.i < len(s.b) && strings.IndexByte("0123456789.eE+-", s.b[s.i]) >= 0 {
			s.i++
		}
		seconds, err := strconv.ParseFloat(string(s.b[numStart:s.i]), 64)
		if err != nil || !s.eat(",") {
			return nil, false
		}
		if _, ok := s.str(); !ok || !s.eat("]") {
			return nil, false
		}
		ns := int64(math.Round(seconds * 1e9))
		k := statsExtentFloorDiv(ns+req.offset+req.step/2, req.step)
		if d := ns - req.edge(k); d > req.step/4 || d < -req.step/4 || k < from || k > to {
			return nil, false
		}
		if n := len(series.points); n > 0 && series.points[n-1].k >= k {
			return nil, false
		}
		series.points = append(series.points, statsExtentPoint{k: k, raw: s.b[pointStart:s.i]})
	}
	if !s.eat("]}") || len(series.points) == 0 {
		return nil, false
	}
	return series, true
}

// renderStatsExtentPieces writes the answer made of the pieces' buckets in
// VictoriaLogs' form and order, or reports false when the pieces disagree on
// the order of the result names.
func renderStatsExtentPieces(pieces []*statsExtentFragment) ([]byte, bool) {
	var names []string
	merged := map[string]*statsExtentSeries{}
	var order []*statsExtentSeries
	size := len(statsExtentBodyHead) + len(statsExtentBodyTail)
	// Pieces in time order put every series' points in order as they come.
	pieces = slices.Clone(pieces)
	slices.SortFunc(pieces, func(a, b *statsExtentFragment) int { return cmp.Compare(a.from, b.from) })
	for _, piece := range pieces {
		if len(piece.series) == 0 {
			continue
		}
		if names == nil {
			names = piece.names
		} else if !slices.Equal(names, piece.names) {
			return nil, false
		}
		for _, series := range piece.series {
			m := merged[string(series.metric)]
			if m == nil {
				m = &statsExtentSeries{name: series.name, metric: series.metric, labelKey: series.labelKey}
				merged[string(series.metric)] = m
				order = append(order, m)
				size += len(series.metric) + len(`{"metric":,"values":[]},`)
			}
			m.points = append(m.points, series.points...)
			for _, point := range series.points {
				size += len(point.raw) + 1
			}
		}
	}
	rank := make(map[string]int, len(names))
	for i, name := range names {
		rank[name] = i
	}
	less := func(a, b *statsExtentSeries) int {
		if ra, rb := rank[a.name], rank[b.name]; ra != rb {
			return ra - rb
		}
		return bytes.Compare(a.labelKey, b.labelKey)
	}
	sort.Slice(order, func(i, j int) bool { return less(order[i], order[j]) < 0 })
	for i := 1; i < len(order); i++ {
		if less(order[i-1], order[i]) == 0 {
			return nil, false // an order VictoriaLogs' sort leaves open
		}
	}
	out := make([]byte, 0, size)
	out = append(out, statsExtentBodyHead...)
	for i, series := range order {
		if i > 0 {
			out = append(out, ',')
		}
		for k := 1; k < len(series.points); k++ {
			if series.points[k-1].k >= series.points[k].k {
				return nil, false // pieces that overlap
			}
		}
		out = append(out, `{"metric":`...)
		out = append(out, series.metric...)
		out = append(out, `,"values":[`...)
		for k, point := range series.points {
			if k > 0 {
				out = append(out, ',')
			}
			out = append(out, point.raw...)
		}
		out = append(out, "]}"...)
	}
	out = append(out, statsExtentBodyTail...)
	return out, true
}

// statsExtentChunk is one cache entry: the buckets [from, to] of one split
// and when the oldest of them was read.
type statsExtentChunk = statsExtentFragment

// slice returns the buckets of c inside [from, to].
func (c *statsExtentChunk) slice(from, to int64) *statsExtentFragment {
	out := &statsExtentFragment{from: max(c.from, from), to: statsExtentMin(c.to, to), names: c.names, readAt: c.readAt}
	for _, series := range c.series {
		points := statsExtentPointsWithin(series.points, out.from, out.to)
		if len(points) > 0 {
			out.series = append(out.series, &statsExtentSeries{name: series.name, metric: series.metric, labelKey: series.labelKey, points: points})
		}
	}
	return out
}

// statsExtentPointsWithin are the points of buckets [from, to]: a capped subslice of points when they are in bucket
// order (as an answer writes them; appending to it copies), else a copy of those inside.
func statsExtentPointsWithin(points []statsExtentPoint, from, to int64) []statsExtentPoint {
	if slices.IsSortedFunc(points, func(a, b statsExtentPoint) int { return cmp.Compare(a.k, b.k) }) {
		lo, _ := slices.BinarySearchFunc(points, from, func(p statsExtentPoint, k int64) int { return cmp.Compare(p.k, k) })
		hi, found := slices.BinarySearchFunc(points, to, func(p statsExtentPoint, k int64) int { return cmp.Compare(p.k, k) })
		if found {
			for hi < len(points) && points[hi].k == to {
				hi++
			}
		}
		return points[lo:hi:hi]
	}
	var out []statsExtentPoint
	for _, point := range points {
		if point.k >= from && point.k <= to {
			out = append(out, point)
		}
	}
	return out
}

// storeStatsExtentChunks keeps the buckets read for req that ended before the
// freshness horizon, one entry per split: the stored range of a split grows
// by the buckets read next to it; a range read apart from it replaces it when
// longer.
func (p *Proxy) storeStatsExtentChunks(req *statsExtentRequest, lastStored int64, chunks map[int64]*statsExtentChunk, fragments []*statsExtentFragment) {
	ttl := p.queryRangeExtentCacheTTL
	now := cache.Now().UnixNano()
	for _, f := range fragments {
		for j := statsExtentFloorDiv(f.from, req.chunk); j <= statsExtentFloorDiv(statsExtentMin(f.to, lastStored), req.chunk); j++ {
			lo, hi := max(f.from, j*req.chunk), statsExtentMin(f.to, (j+1)*req.chunk-1, lastStored)
			if lo > hi {
				continue
			}
			read := f.slice(lo, hi)
			next := read
			if old := chunks[j]; old != nil && now-old.readAt < int64(ttl) && (len(old.series) == 0 || len(read.series) == 0 || slices.Equal(old.names, read.names)) {
				switch {
				case old.from <= lo && hi <= old.to:
					continue // already held
				case old.from <= hi+1 && lo <= old.to+1:
					// Adjacent or overlapping: one range, the new read wins where both hold a bucket.
					next = mergeStatsExtentChunks(old, read)
				case old.to-old.from >= hi-lo:
					continue
				}
			}
			chunks[j] = next
			entryTTL := ttl - time.Duration(now-next.readAt)
			if entryTTL <= 0 {
				continue
			}
			if raw, err := encodeStatsExtentChunk(next); err == nil {
				p.cache.SetWithTTL(req.chunkKey(j), raw, entryTTL)
			}
		}
	}
}

// mergeStatsExtentChunks joins two adjacent or overlapping ranges of one
// split, taking the buckets of read where both hold them.
func mergeStatsExtentChunks(old, read *statsExtentChunk) *statsExtentChunk {
	out := &statsExtentFragment{from: statsExtentMin(old.from, read.from), to: max(old.to, read.to), names: read.names, readAt: statsExtentMin(old.readAt, read.readAt)}
	if len(read.series) == 0 {
		out.names = old.names
	}
	bySeries := map[string]*statsExtentSeries{}
	add := func(series *statsExtentSeries, keep func(int64) bool) {
		m := bySeries[string(series.metric)]
		if m == nil {
			m = &statsExtentSeries{name: series.name, metric: series.metric, labelKey: series.labelKey}
			bySeries[string(series.metric)] = m
			out.series = append(out.series, m)
		}
		for _, point := range series.points {
			if keep(point.k) {
				m.points = append(m.points, point)
			}
		}
	}
	for _, series := range old.series {
		add(series, func(k int64) bool { return k < read.from || k > read.to })
	}
	for _, series := range read.series {
		add(series, func(int64) bool { return true })
	}
	kept := out.series[:0]
	for _, series := range out.series {
		if len(series.points) > 0 {
			sort.Slice(series.points, func(a, b int) bool { return series.points[a].k < series.points[b].k })
			kept = append(kept, series)
		}
	}
	out.series = kept
	return out
}

// encodeStatsExtentChunk writes an entry: its range, read time, names and
// series with their points as VictoriaLogs wrote them, s2-compressed.
func encodeStatsExtentChunk(c *statsExtentChunk) ([]byte, error) {
	// Two scratch buffers, kept between calls: the entry's bytes and S2's output. What the cache keeps is the compact copy.
	scratch := statsExtentScratch.Get().(*statsExtentScratchBuffers)
	defer scratch.release()
	need := 3*binary.MaxVarintLen64 + binary.MaxVarintLen64
	for _, name := range c.names {
		need += len(name) + binary.MaxVarintLen64
	}
	for _, series := range c.series {
		need += len(series.metric) + len(series.labelKey) + 16 // an estimate: a longer entry makes append grow
		for _, point := range series.points {
			need += len(point.raw) + 4
		}
	}
	b := slices.Grow(scratch.entry[:0], need)
	b = binary.AppendVarint(b, c.from)
	b = binary.AppendVarint(b, c.to)
	b = binary.AppendVarint(b, c.readAt)
	b = binary.AppendUvarint(b, uint64(len(c.names)))
	index := map[string]int{}
	for i, name := range c.names {
		index[name] = i
		b = appendStatsExtentBytes(b, []byte(name))
	}
	b = binary.AppendUvarint(b, uint64(len(c.series)))
	for _, series := range c.series {
		i, ok := index[series.name]
		if !ok {
			return nil, errors.New("stats extent: series name not listed")
		}
		b = binary.AppendUvarint(b, uint64(i))
		b = appendStatsExtentBytes(b, series.metric)
		b = appendStatsExtentBytes(b, series.labelKey)
		b = binary.AppendUvarint(b, uint64(len(series.points)))
		prev := c.from
		for _, point := range series.points {
			b = binary.AppendUvarint(b, uint64(point.k-prev))
			prev = point.k
			b = appendStatsExtentBytes(b, point.raw)
		}
	}
	scratch.entry = b
	scratch.out = slices.Grow(scratch.out[:0], s2.MaxEncodedLen(len(b)))
	encoded := s2.Encode(scratch.out[:cap(scratch.out)], b) //nolint:staticcheck // SA1019: mixed-version peers read the existing S2 extent format.
	// Cache owners charge len, but retain the entire backing allocation: hand them a copy of exactly the size.
	compact := make([]byte, len(encoded))
	copy(compact, encoded)
	return compact, nil
}

// statsExtentScratchBuffers are the two buffers an entry is written through.
type statsExtentScratchBuffers struct{ entry, out []byte }

var statsExtentScratch = sync.Pool{New: func() any { return new(statsExtentScratchBuffers) }}

// release returns the buffers to the pool, which drops them at a collection.
func (s *statsExtentScratchBuffers) release() { statsExtentScratch.Put(s) }

func appendStatsExtentBytes(b, v []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(v)))
	return append(b, v...)
}

var errStatsExtentCorrupt = errors.New("stats extent: corrupt entry")

func decodeStatsExtentChunk(raw []byte) (*statsExtentChunk, error) {
	b, err := s2.Decode(nil, raw)
	if err != nil {
		return nil, err
	}
	d := &statsExtentDecoder{b: b}
	c := &statsExtentFragment{from: d.varint(), to: d.varint(), readAt: d.varint()}
	names := d.uvarint()
	if names > uint64(len(b)) {
		return nil, errStatsExtentCorrupt
	}
	for range names {
		c.names = append(c.names, string(d.bytes()))
	}
	count := d.uvarint()
	if count > uint64(len(b)) {
		return nil, errStatsExtentCorrupt
	}
	if count > 0 && count <= uint64(len(b)-d.i)/4 { // a series takes four bytes at least: the size is the entry's, not a claimed count's
		c.series = make([]*statsExtentSeries, 0, count)
	}
	for range count {
		i := d.uvarint()
		series := &statsExtentSeries{metric: d.bytes(), labelKey: d.bytes()}
		if i >= uint64(len(c.names)) {
			return nil, errStatsExtentCorrupt
		}
		series.name = c.names[i]
		points := d.uvarint()
		if points > uint64(len(b)) {
			return nil, errStatsExtentCorrupt
		}
		// A point takes at least two bytes (its bucket step and its length): the count, held to that, sizes the
		// points once.
		if points > uint64(len(b)-d.i)/2 {
			return nil, errStatsExtentCorrupt
		}
		series.points = make([]statsExtentPoint, 0, points)
		k := c.from
		for range points {
			k += int64(d.uvarint())
			series.points = append(series.points, statsExtentPoint{k: k, raw: d.bytes()})
		}
		c.series = append(c.series, series)
	}
	if d.err || d.i != len(b) {
		return nil, errStatsExtentCorrupt
	}
	return c, nil
}

type statsExtentDecoder struct {
	b   []byte
	i   int
	err bool
}

func (d *statsExtentDecoder) varint() int64 {
	v, n := binary.Varint(d.b[d.i:])
	if n <= 0 {
		d.err, d.i = true, len(d.b)
		return 0
	}
	d.i += n
	return v
}

func (d *statsExtentDecoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.b[d.i:])
	if n <= 0 {
		d.err, d.i = true, len(d.b)
		return 0
	}
	d.i += n
	return v
}

func (d *statsExtentDecoder) bytes() []byte {
	n := d.uvarint()
	if n > uint64(len(d.b)-d.i) {
		d.err, d.i = true, len(d.b)
		return nil
	}
	v := d.b[d.i : d.i+int(n)]
	d.i += int(n)
	return v
}
