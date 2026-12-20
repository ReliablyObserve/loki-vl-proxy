package proxy

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// Heavy backend admission bounds how much expensive VictoriaLogs work the proxy
// runs at once. VictoriaLogs lets every stats, sort and uniq pipe of a single
// query grow to 40% of its allowed memory and does not account for concurrent
// queries, so a handful of long-range stats or raw-row fetches running together
// can exhaust its memory. The limiter admits a bounded number of heavy calls per
// replica, queues the rest for a bounded time and then answers like Loki's
// query scheduler when its queue is full.

// Flag defaults for heavy VictoriaLogs query admission.
const (
	// DefaultBackendMaxConcurrentHeavyQueries keeps two heavy stats states,
	// each allowed 40% of VictoriaLogs memory, within its memory budget.
	DefaultBackendMaxConcurrentHeavyQueries = 2
	// DefaultBackendHeavyQueryQueueWait lets a Grafana Logs Drilldown page load
	// over 7d (about 30 parallel heavy calls) finish below Grafana's 30s data
	// source timeout.
	DefaultBackendHeavyQueryQueueWait = 20 * time.Second
	// DefaultBackendHeavyQueryMinRange marks stats over a quarter day as heavy.
	DefaultBackendHeavyQueryMinRange = 6 * time.Hour
)

// Flag names and the work each admission limiter bounds, as they appear in
// the 429 message so an operator knows which flag to raise.
const (
	heavyQueryLimitFlag   = "-backend-max-concurrent-heavy-queries"
	heavyQueryLimitWork   = "heavy VictoriaLogs queries"
	metadataScanLimitFlag = "-backend-max-concurrent-metadata-scans"
	metadataScanLimitWork = "long-range VictoriaLogs metadata scans"
)

const (
	// heavyQueryRowThreshold separates log-line fetches, bounded by Loki's
	// max_entries_limit_per_query (5000 by default), from raw-row metric
	// evaluation fetches that can pull up to -manual-range-metric-row-limit rows.
	heavyQueryRowThreshold = 10_000
	// heavyQueryBucketThreshold matches Loki's 11,000-point resolution limit:
	// bucket grids finer than any Loki result are proxy-internal and expensive.
	heavyQueryBucketThreshold = 11_000
)

// lokiTooManyOutstandingRequests is the message Loki's query frontend and
// scheduler return with HTTP 429 when their queue is full
// (registry limits/admission-limits-answer-queue-full).
const lokiTooManyOutstandingRequests = "too many outstanding requests"

// heavyQueryQueueFullError reports that a heavy backend call waited in the
// admission queue for the full configured time.
type heavyQueryQueueFullError struct {
	limitFlag     string // the flag that bounds this kind of work
	work          string // what the flag bounds, for the message
	maxConcurrent int
	queueWait     time.Duration
	adaptive      string // the adaptive limiter's state, when one closed the door
	// failedFast is a request whose remaining time was shorter than its queue wait (clientLeft): it took no place
	// in the queue (admitBackendRequest).
	failedFast bool
	clientLeft time.Duration
}

func (e *heavyQueryQueueFullError) Error() string {
	flag, work := e.limitFlag, e.work
	if flag == "" {
		flag, work = heavyQueryLimitFlag, heavyQueryLimitWork
	}
	bound := fmt.Sprintf("%s=%d per replica", flag, e.maxConcurrent)
	if e.adaptive != "" {
		bound = fmt.Sprintf("at most %s=%d per replica (%s)", flag, e.maxConcurrent, e.adaptive)
	}
	if e.failedFast {
		return fmt.Sprintf("%s are limited to %s, every slot was busy, and this request had %s left, less than -backend-heavy-query-queue-wait=%s, so it did not wait for one; retry later, narrow the time range, or raise these limits",
			work, bound, e.clientLeft.Round(time.Millisecond), e.queueWait)
	}
	return fmt.Sprintf("%s are limited to %s and this query waited -backend-heavy-query-queue-wait=%s; retry later, narrow the time range, or raise these limits",
		work, bound, e.queueWait)
}

func isHeavyQueryQueueFull(err error) bool {
	var queueErr *heavyQueryQueueFullError
	return errors.As(err, &queueErr)
}

// heavyQueryLimiter is a counting semaphore with a bounded wait and per-tenant
// fairness: a released slot goes to the queued waiter whose tenant currently
// holds the fewest slots, first-come first-served among equals.
type heavyQueryLimiter struct {
	limitFlag string // named in the 429 message
	work      string
	capacity  int
	queueWait time.Duration

	mu       sync.Mutex
	inUse    int
	byTenant map[string]int
	waiters  []*heavyQueryWaiter
}

type heavyQueryWaiter struct {
	tenant  string
	granted chan struct{}
	done    bool
}

func newHeavyQueryLimiter(capacity int, queueWait time.Duration) *heavyQueryLimiter {
	if capacity <= 0 {
		return nil
	}
	if queueWait < 0 {
		queueWait = 0
	}
	return &heavyQueryLimiter{limitFlag: heavyQueryLimitFlag, work: heavyQueryLimitWork, capacity: capacity, queueWait: queueWait, byTenant: make(map[string]int)}
}

// acquire blocks until a slot is granted, the queue wait elapses or ctx ends.
// The returned release is idempotent.
func (l *heavyQueryLimiter) acquire(ctx context.Context, tenant string) (func(), error) {
	if l == nil {
		return func() {}, nil
	}
	return l.acquireUntil(ctx, tenant, time.Now().Add(l.queueWait))
}

// acquireUntil is acquire with an explicit deadline, so every heavy call of one
// request shares a single queue-wait budget.
func (l *heavyQueryLimiter) acquireUntil(ctx context.Context, tenant string, deadline time.Time) (func(), error) {
	if l == nil {
		return func() {}, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	l.mu.Lock()
	if l.inUse < l.capacity && len(l.waiters) == 0 {
		l.grantLocked(tenant)
		l.mu.Unlock()
		return l.releaseFunc(tenant), nil
	}
	w := &heavyQueryWaiter{tenant: tenant, granted: make(chan struct{})}
	l.waiters = append(l.waiters, w)
	l.mu.Unlock()

	var timeout <-chan time.Time
	if wait := time.Until(deadline); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		timeout = timer.C
	} else {
		closed := make(chan time.Time)
		close(closed)
		timeout = closed
	}
	select {
	case <-w.granted:
		return l.releaseFunc(tenant), nil
	case <-ctx.Done():
		if l.abandon(w) {
			return l.releaseFunc(tenant), nil
		}
		return nil, ctx.Err()
	case <-timeout:
		if l.abandon(w) {
			return l.releaseFunc(tenant), nil
		}
		return nil, l.queueFull()
	}
}

// acquireSpare takes a slot only when one is free now, no call waits for one and another stays free after it: a call
// that may be thrown away (logfmt_identity_early.go) never makes another call wait, its own request's included.
func (l *heavyQueryLimiter) acquireSpare(tenant string) (func(), bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.inUse+1 >= l.capacity || len(l.waiters) > 0 {
		return nil, false
	}
	l.grantLocked(tenant)
	return l.releaseFunc(tenant), true
}

// ownCountSlots are the heavy-query slots a request's own window count holds: ownCountKey marks the count's context
// (admitBackendRequest counts its slot), ownSlotsKey the context of the reads asked beside it.
type (
	ownCountKey struct{}
	ownSlotsKey struct{}
)

// acquireBeside is acquireSpare for a read asked beside its own request's count, which holds *own slots: with no call
// waiting and no slot held by anything else, the read takes a free slot, the last one included. Another request's slot
// in use or waited for turns it away, and the capacity is never passed. Without a slot of its own counted it is
// acquireSpare.
func (l *heavyQueryLimiter) acquireBeside(tenant string, own *atomic.Int32) (func(), bool) {
	if own == nil || own.Load() == 0 {
		return l.acquireSpare(tenant)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.waiters) > 0 || l.inUse != int(own.Load()) || l.inUse >= l.capacity {
		return nil, false
	}
	l.grantLocked(tenant)
	return l.releaseFunc(tenant), true
}

// abandon removes w from the queue. It reports true when w was granted a slot
// concurrently, in which case the caller owns that slot.
func (l *heavyQueryLimiter) abandon(w *heavyQueryWaiter) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if w.done {
		return true
	}
	for i, candidate := range l.waiters {
		if candidate == w {
			l.waiters = append(l.waiters[:i], l.waiters[i+1:]...)
			break
		}
	}
	w.done = true
	return false
}

func (l *heavyQueryLimiter) grantLocked(tenant string) {
	l.inUse++
	l.byTenant[tenant]++
}

func (l *heavyQueryLimiter) releaseFunc(tenant string) func() {
	var once sync.Once
	return func() {
		once.Do(func() {
			l.mu.Lock()
			defer l.mu.Unlock()
			l.inUse--
			if l.byTenant[tenant]--; l.byTenant[tenant] <= 0 {
				delete(l.byTenant, tenant)
			}
			l.dispatchLocked()
		})
	}
}

func (l *heavyQueryLimiter) dispatchLocked() {
	for l.inUse < l.capacity && len(l.waiters) > 0 {
		best := 0
		for i, w := range l.waiters {
			if l.byTenant[w.tenant] < l.byTenant[l.waiters[best].tenant] {
				best = i
			}
		}
		w := l.waiters[best]
		l.waiters = append(l.waiters[:best], l.waiters[best+1:]...)
		w.done = true
		l.grantLocked(w.tenant)
		close(w.granted)
	}
}

func (l *heavyQueryLimiter) stats() (inUse, queued int) {
	if l == nil {
		return 0, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.inUse, len(l.waiters)
}

var trailingLimitPipeRE = regexp.MustCompile(`\|\s*(?:limit|head)\s+(\d+)\s*$`)

// isHeavyBackendRequest classifies a VictoriaLogs select call by the work it
// can make VictoriaLogs do. Raw-row fetches above log-query sizes, and stats or
// hits calls over long ranges or finer-than-Loki bucket grids, are heavy.
// Metadata listings (field names/values, streams) stay outside this limiter
// so label browsing keeps working while heavy queries queue; long-range ones
// have their own (isMetadataScanRequest).
func isHeavyBackendRequest(path string, params url.Values, minRange time.Duration) bool {
	switch path {
	case "/select/logsql/query":
		rows := rawFetchRowBound(params)
		if rows > heavyQueryRowThreshold {
			return true
		}
		if rows > 0 {
			return false
		}
		rng, ok := backendParamsRange(params)
		return !ok || rng >= minRange
	case "/select/logsql/stats_query_range", "/select/logsql/stats_query", "/select/logsql/hits":
		rng, ok := backendParamsRange(params)
		if !ok {
			// Without start or end VictoriaLogs scans every stream it ever
			// stored, so an unbounded stats call is always heavy.
			return true
		}
		if rng >= minRange {
			return true
		}
		if step, stepOK := parseBackendStep(params.Get("step")); stepOK && step > 0 {
			return rng/step > heavyQueryBucketThreshold
		}
		return false
	default:
		return false
	}
}

// isMetadataScanRequest classifies a VictoriaLogs metadata listing by its
// time range. Stream field names and values, field names and values and
// stream listings scan every partition in the range: on a 7-day retention one
// stream_field_names call holds about 0.8 GiB of VictoriaLogs memory for 9 s,
// and VictoriaLogs admits any number of them without accounting for the sum.
// Listings at or above minRange, or without a time range, are bounded by
// -backend-max-concurrent-metadata-scans; shorter ones stay unqueued so label
// pickers keep answering while heavy work waits (limits/metadata-not-queued).
func isMetadataScanRequest(path string, params url.Values, minRange time.Duration) bool {
	switch path {
	case "/select/logsql/stream_field_names", "/select/logsql/stream_field_values",
		"/select/logsql/field_names", "/select/logsql/field_values", "/select/logsql/streams":
		rng, ok := backendParamsRange(params)
		return !ok || rng >= minRange
	default:
		return false
	}
}

// backgroundInventoryKey marks a context as a background inventory refresh
// (startup warm, keep-warm, stale-entry refresh). Such a call never queues for
// an admission slot: when every slot is busy it is skipped and retried on the
// next schedule, so background work cannot pile up behind user requests.
type backgroundInventoryKey struct{}

func withBackgroundInventory(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundInventoryKey{}, true)
}

func isBackgroundInventory(ctx context.Context) bool {
	return ctx.Value(backgroundInventoryKey{}) != nil
}

// proxyOwnWorkKey marks the context of work the proxy does for itself, detached from the request that started it
// (a refresh, a warm-up): its calls count as origin="background" even while that request's telemetry is still in
// the context.
type proxyOwnWorkKey struct{}

func withProxyOwnWork(ctx context.Context) context.Context {
	return context.WithValue(ctx, proxyOwnWorkKey{}, true)
}

// upstreamOrigin is the origin of a VictoriaLogs call for loki_vl_proxy_upstream_failures_by_origin_total:
// "background" for the proxy's own work (marked, a background inventory scan, or a context with no request's
// telemetry), "client" for a call made for a client request.
func upstreamOrigin(ctx context.Context) string {
	if ctx.Value(proxyOwnWorkKey{}) != nil || isBackgroundInventory(ctx) || getRequestTelemetry(ctx) == nil {
		return "background"
	}
	return "client"
}

// splitStreamListingKey marks the capped streams listing that decides a presence scan's split
// (presenceSplitFewStreams).
type splitStreamListingKey struct{}

func withSplitStreamListing(ctx context.Context) context.Context {
	return context.WithValue(ctx, splitStreamListingKey{}, true)
}

// boundedListingKey marks a metadata listing its caller bounds (the presence class's field names of its selector):
// admitted at once, as a measured scan of its class (admitBoundedListing).
type boundedListingKey struct{}

func withBoundedListing(ctx context.Context) context.Context {
	return context.WithValue(ctx, boundedListingKey{}, true)
}

// admitBoundedListing admits a bounded listing (boundedListingKey) at once. As a long-range metadata scan it holds a
// token of the metadata-scan limiter (admitBounded) instead of skipping the limiter: the class gets a measured cost,
// as on a listing that waited for its slot, so the class's next listing does not pay the wait of a class nobody has
// measured.
func (p *Proxy) admitBoundedListing(ctx context.Context, path string, params url.Values) *backendAdmission {
	l := p.metadataScanLimiter
	if l == nil || !isMetadataScanRequest(path, params, p.backendHeavyQueryMinRange) {
		return noAdmission
	}
	token := l.admitBounded(ctx, path, params)
	return &backendAdmission{scan: token, release: func() {
		if ctx.Err() != nil {
			token.markAborted()
		}
		l.release(token)
	}}
}

// rawFetchRowBound returns the row bound of a /select/logsql/query call: the
// smaller of the limit argument and a trailing limit pipe. Zero means unbounded.
func rawFetchRowBound(params url.Values) int {
	bound := 0
	if limit, err := strconv.Atoi(strings.TrimSpace(params.Get("limit"))); err == nil && limit > 0 {
		bound = limit
	}
	if match := trailingLimitPipeRE.FindStringSubmatch(params.Get("query")); match != nil {
		if pipeLimit, err := strconv.Atoi(match[1]); err == nil && (bound == 0 || pipeLimit < bound) {
			bound = pipeLimit
		}
	}
	return bound
}

func backendParamsRange(params url.Values) (time.Duration, bool) {
	start, startOK := parseBackendTimeParam(params.Get("start"))
	end, endOK := parseBackendTimeParam(params.Get("end"))
	if !startOK {
		return 0, false
	}
	if !endOK {
		end = time.Now().UnixNano()
	}
	if end < start {
		return 0, true
	}
	return time.Duration(end - start), true
}

func parseBackendTimeParam(raw string) (int64, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if ns, err := strconv.ParseInt(formatVLTimestamp(raw), 10, 64); err == nil {
		return ns, true
	}
	return 0, false
}

func parseBackendStep(raw string) (time.Duration, bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, false
	}
	if d, err := time.ParseDuration(raw); err == nil {
		return d, true
	}
	if seconds, err := strconv.ParseFloat(raw, 64); err == nil {
		return time.Duration(seconds * float64(time.Second)), true
	}
	if d := parseLokiDuration(raw); d > 0 {
		return d, true
	}
	return 0, false
}

// backendAdmission is the outcome of admitting one backend call: release
// must be called when the response body is done (attachRelease does it), and
// observe feeds the call's result back to an adaptive limiter.
type backendAdmission struct {
	release func()
	scan    *scanToken
}

func (a *backendAdmission) Release() {
	if a != nil && a.release != nil {
		a.release()
	}
}

// observe records the backend's answer for the adaptive limiter: a transport
// failure, a timeout or a 5xx on a long-range scan is backend distress; a
// call abandoned because its client went away, or refused with a 4xx, is
// neither distress nor a sample to learn the listing's cost from.
func (a *backendAdmission) observe(ctx context.Context, resp *http.Response, err error) {
	if a == nil || a.scan == nil {
		return
	}
	switch {
	case a.scan.shed.Load():
		// Stopped by the limiter (shedLocked), which counted it as distress.
	case err != nil && isClientCancel(ctx, err):
		// Its duration and memory say nothing about the listing.
		a.scan.markAborted()
	case err != nil || (resp != nil && resp.StatusCode >= http.StatusInternalServerError):
		a.scan.markDistress()
	case resp != nil && resp.StatusCode >= http.StatusBadRequest:
		// VictoriaLogs refused the request without scanning.
		a.scan.markAborted()
	}
}

var noAdmission = &backendAdmission{release: func() {}}

// inventoryScanKey marks a day bucket scan of a long-range
// inventory listing. Such a scan is admitted through the metadata-scan
// limiter whatever the threshold, and it holds its slot only while its own
// VictoriaLogs call runs: a listing never holds a slot while it waits for
// anything else (its other buckets, another listing's fill of a shared
// bucket), so listings cannot wait on each other. Each such scan waits at most
// the queue wait for its slot, not the request's shared admission deadline: a
// cold 7-day listing is several day scans, and a shared deadline would reject
// its later buckets although each waited briefly. A rejection still fails
// the rest of the request at once.
type inventoryScanKey struct{}

// admitBackendRequest acquires a heavy-query slot for heavy calls and an
// adaptive metadata-scan slot for long-range metadata listings. A request
// whose earlier call was rejected fails fast, so fallbacks after a rejected
// fast path do not queue a second time.
func (p *Proxy) admitBackendRequest(ctx context.Context, path string, params url.Values) (*backendAdmission, error) {
	if err := p.planBudgetBeforeBackend(ctx); err != nil {
		return nil, err
	}
	var (
		limiter   *heavyQueryLimiter
		operation string
		queueWait time.Duration
	)
	inventoryScan := ctx.Value(inventoryScanKey{}) != nil
	switch {
	case statsSplitPart(ctx):
		// A part of a split scan: the scan holds one heavy-query slot for all its parts (statsSplitFetch).
		return noAdmission, nil
	case ctx.Value(logfmtIdentityEarlySlotKey{}) != nil:
		// A line read started before its verdict took its slot already, a spare one (startLogfmtIdentityEarlyRead).
		return noAdmission, nil
	case isInventoryCount(ctx):
		// A bucket row count reads less than the listing it stands in for
		// (metadata_inventory.go).
		return noAdmission, nil
	case ctx.Value(splitStreamListingKey{}) != nil:
		// The split's stream count reads at most presenceSplitFewStreams streams from VictoriaLogs' stream index (about
		// 1 ms over 24 h on v1.54.0): admitted as a listing nobody has measured, it waited for the admission jitter and
		// held back the presence class's own field listing behind it for up to a second.
		return noAdmission, nil
	case ctx.Value(boundedListingKey{}) != nil:
		return p.admitBoundedListing(ctx, path, params), nil
	case isRootFieldListing(ctx):
		// The bucket merge's field listings of one selector read block headers only (3 to 5 ms on VictoriaLogs v1.54.0
		// for a day of a million rows): a wait for a scan slot cost its request up to a second (bare_root_bucket_merge.go).
		return noAdmission, nil
	case p.heavyQueryLimiter != nil && (isHeavyBackendRequest(path, params, p.backendHeavyQueryMinRange) || statsExtentReadIsHeavy(ctx)):
		limiter, operation, queueWait = p.heavyQueryLimiter, "backend_heavy_query_admission", p.heavyQueryLimiter.queueWait
	case p.metadataScanLimiter != nil && (inventoryScan || isMetadataScanRequest(path, params, p.backendHeavyQueryMinRange)):
		operation, queueWait = "backend_metadata_scan_admission", p.metadataScanLimiter.queueWait
	default:
		return noAdmission, nil
	}
	rt := getRequestTelemetry(ctx)
	waitStart := time.Now()
	deadline, rejected := rt.admissionDeadline(waitStart, queueWait, inventoryScan, isBackgroundInventory(ctx))
	if rejected != nil {
		return nil, rejected
	}
	// The heavy lane fails fast: a request whose remaining time ends before its queue wait would only wait to be
	// cancelled, so it takes a slot that is free now or is answered Loki's 429 at once (issue #2071).
	// Only the client's own deadline counts: a deadline the proxy set for part of the work (a probe's grace, a
	// fallback's budget) or detached work's own keeps its wait.
	failFast, clientLeft := false, time.Duration(0)
	if limiter != nil {
		failFast, clientLeft = rt.failsFast(ctx, waitStart, deadline)
	}
	if failFast {
		deadline = waitStart
	}
	var (
		release func()
		token   *scanToken
		err     error
	)
	if hold := answerStreamHoldOf(ctx); limiter != nil && hold != nil {
		// A request whose answer may stream holds one slot from its first heavy read to the end of its write
		// (answer_stream.go): its calls are admitted under it.
		release, err = hold.admit(ctx, limiter, getOrgID(ctx), deadline)
	} else if limiter != nil {
		release, err = limiter.acquireUntil(ctx, getOrgID(ctx), deadline)
		if own, ok := ctx.Value(ownCountKey{}).(*atomic.Int32); ok && err == nil {
			own.Add(1)
			slot := release
			// Uncounted before the slot is freed, so the count never names a slot that is not held.
			release = func() { own.Add(-1); slot() }
		}
	} else {
		token, err = p.metadataScanLimiter.acquire(ctx, path, params, deadline, isBackgroundInventory(ctx))
		if err == nil {
			scan := token
			release = func() {
				if ctx.Err() != nil {
					// The caller went away while the answer was read.
					scan.markAborted()
				}
				p.metadataScanLimiter.release(scan)
			}
		}
	}
	outcome, queueOutcome, err := admissionOutcome(ctx, err, failFast, clientLeft)
	waited := time.Since(waitStart)
	p.observeInternalOperation(ctx, operation, outcome, waited)
	if limiter != nil {
		p.metrics.RecordHeavyQueueWait(queueOutcome, waited)
	}
	recordFlowQueue(ctx, waited)
	if err != nil {
		if isHeavyQueryQueueFull(err) && !isBackgroundInventory(ctx) {
			// A background listing that found no slot was skipped, not refused to the client: the request's own
			// calls after it still queue for theirs. A fail fast answer is the client's deadline, not a full queue:
			// the request's next heavy call decides for itself.
			if rt != nil {
				rt.mu.Lock()
				rt.heavyAdmissionRejected = err
				rt.mu.Unlock()
			}
		}
		return nil, err
	}
	return &backendAdmission{release: release, scan: token}, nil
}

// failsFast reports a heavy call whose client's own deadline ends before its admission deadline, and the time the
// client has left: it takes a slot that is free now or is answered at once (admitBackendRequest).
func (rt *requestTelemetry) failsFast(ctx context.Context, waitStart, deadline time.Time) (bool, time.Duration) {
	end, ok := rt.clientDeadlineOf(ctx)
	if !ok || !end.Before(deadline) {
		return false, 0
	}
	return true, max(end.Sub(waitStart), 0)
}

// admissionOutcome names how an admission ended, for the internal operation and the queue wait histogram, and returns
// the admission's error. A fail fast rejection is answered as the client's deadline (heavyQueueClientDeadline).
func admissionOutcome(ctx context.Context, err error, failFast bool, clientLeft time.Duration) (string, metrics.HeavyQueueOutcome, error) {
	switch {
	case err == nil:
		return "admitted", metrics.HeavyQueueAdmitted, nil
	case isHeavyQueryQueueFull(err) && isBackgroundInventory(ctx):
		// No client was refused: the background refresh is retried on its
		// next schedule.
		return "skipped", metrics.HeavyQueueSkipped, err
	case isHeavyQueryQueueFull(err):
		if cause, ok := asType[*heavyQueryQueueFullError](err); ok && failFast {
			cause.failedFast, cause.clientLeft = true, clientLeft
			return "rejected_client_deadline", metrics.HeavyQueueFailedFast, heavyQueueClientDeadline(cause)
		}
		return "rejected", metrics.HeavyQueueRejected, err
	default:
		// The caller's context ended while the call waited for its slot: the same error, marked as a wait.
		return "canceled", metrics.HeavyQueueCanceled, &admissionWaitError{err: err}
	}
}

// admissionWaitError is the error of a call whose context ended while it waited for a heavy-query or metadata-scan
// slot (the cap, not VictoriaLogs, held it back). It reads and unwraps as the context's error.
type admissionWaitError struct{ err error }

func (e *admissionWaitError) Error() string { return e.err.Error() }
func (e *admissionWaitError) Unwrap() error { return e.err }

// admissionDeadline is how long an admission of the request may wait for its slot, and the request's earlier
// rejection, which fails it fast. A request's heavy calls share the first one's deadline; its inventory bucket scans
// share twice their own queue wait. A background listing never waits (deadline now) and sets no deadline for the
// request's own calls: one that ran first would leave them none to queue in.
func (rt *requestTelemetry) admissionDeadline(waitStart time.Time, queueWait time.Duration, inventoryScan, background bool) (time.Time, error) {
	deadline := waitStart.Add(queueWait)
	if background {
		deadline = waitStart
	}
	if rt == nil {
		return deadline, nil
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	switch {
	case inventoryScan && rt.inventoryAdmissionDeadline.IsZero():
		// Its own queue wait (inventoryScanKey), and all of a request's
		// bucket scans together wait at most twice that, so a cold
		// listing answers with the 429 before the server's write timeout.
		rt.inventoryAdmissionDeadline = waitStart.Add(2 * queueWait)
	case inventoryScan:
		if rt.inventoryAdmissionDeadline.Before(deadline) {
			deadline = rt.inventoryAdmissionDeadline
		}
	case background:
	case rt.heavyAdmissionDeadline.IsZero():
		rt.heavyAdmissionDeadline = deadline
	default:
		deadline = rt.heavyAdmissionDeadline
	}
	return deadline, rt.heavyAdmissionRejected
}

// sheddable gives an admitted metadata scan's call a context the limiter can
// cancel to keep VictoriaLogs' memory inside the headroom (shedLocked), and
// returns the release that also frees that context.
func (p *Proxy) sheddable(req *http.Request, a *backendAdmission) (*http.Request, func()) {
	if a == nil || a.scan == nil || p.metadataScanLimiter == nil {
		return req, a.Release
	}
	ctx, cancel := context.WithCancel(req.Context())
	p.metadataScanLimiter.attachCancel(a.scan, cancel)
	return req.WithContext(ctx), func() {
		a.Release()
		cancel()
	}
}

// trackSelectCall counts a VictoriaLogs select call as in flight until its
// release runs (when its response body is closed), so the metadata-scan
// limiter can tell this replica's calls from other clients' in VictoriaLogs'
// running-select count. A call whose answer was not read to its end (the proxy
// stopped it: a raw read the bucket merge gave up, a client that left) stays
// counted for selectStopGrace more: VictoriaLogs runs it until it notices the
// closed connection, and counted as another client's work it kept this
// replica's listings waiting for a slot (a second, measured on VictoriaLogs
// v1.54.0). call (nil for a call that is no select) marks the answer read to
// its end: the caller wraps the response body with it (selectCall.watch).
func (p *Proxy) trackSelectCall(path string, release func()) (func(), *selectCall) {
	if !strings.HasPrefix(path, "/select/") {
		return release, nil
	}
	p.selectCallsInFlight.Add(1)
	call := &selectCall{}
	var once sync.Once
	return func() {
		release()
		once.Do(func() {
			if call.ended.Load() {
				p.selectCallsInFlight.Add(-1)
				return
			}
			time.AfterFunc(selectStopGrace, func() { p.selectCallsInFlight.Add(-1) })
		})
	}, call
}

// selectStopGrace is how long a select call the proxy stopped stays counted as
// its own: VictoriaLogs v1.54.0 ended a stopped raw read of 6 h within about a
// second.
var selectStopGrace = 2 * time.Second

// selectCall is one tracked select call: ended once its answer was read to its
// end.
type selectCall struct{ ended atomic.Bool }

// watch wraps the body of resp so that reading it to its end marks the call
// ended; nil call or response: resp as it is.
func (c *selectCall) watch(resp *http.Response) *http.Response {
	if c == nil || resp == nil || resp.Body == nil {
		return resp
	}
	resp.Body = &selectCallBody{ReadCloser: resp.Body, call: c}
	return resp
}

type selectCallBody struct {
	io.ReadCloser
	call *selectCall
}

func (b *selectCallBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err == io.EOF {
		b.call.ended.Store(true)
	}
	return n, err
}

// attachRelease keeps a slot until the response body is consumed or closed.
// A caller must therefore finish with one heavy response body before issuing
// the next heavy call of the same request; otherwise it waits on itself until
// the shared queue-wait budget expires.
func attachRelease(resp *http.Response, release func()) *http.Response {
	if resp == nil || resp.Body == nil {
		release()
		return resp
	}
	resp.Body = &budgetResponseBody{ReadCloser: resp.Body, release: release}
	return resp
}

// withBackendTimeoutArg passes the remaining request budget to VictoriaLogs as
// its per-query timeout argument, so VictoriaLogs stops executing a query the
// proxy has already given up on. VictoriaLogs caps the value at its own
// -search.maxQueryDuration.
func (p *Proxy) withBackendTimeoutArg(ctx context.Context, path string, params url.Values) url.Values {
	if !strings.HasPrefix(path, "/select/logsql/") || path == "/select/logsql/tail" || params.Has("timeout") {
		return params
	}
	budget := p.client.Timeout
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); budget <= 0 || remaining < budget {
			budget = remaining
		}
	}
	if budget <= 0 {
		return params
	}
	ms := budget.Milliseconds()
	if ms < 1 {
		ms = 1
	}
	out := make(url.Values, len(params)+1)
	for k, v := range params {
		out[k] = v
	}
	out.Set("timeout", strconv.FormatInt(ms, 10)+"ms")
	return out
}

var _ io.ReadCloser = (*budgetResponseBody)(nil)

func resolveHeavyQueryMinRange(configured time.Duration) time.Duration {
	if configured <= 0 {
		return DefaultBackendHeavyQueryMinRange
	}
	return configured
}

// queueFull is the answer to a request that found every heavy-query slot busy until its wait ran out.
func (l *heavyQueryLimiter) queueFull() error {
	return newHeavyQueueFull(&heavyQueryQueueFullError{limitFlag: l.limitFlag, work: l.work, maxConcurrent: l.capacity, queueWait: l.queueWait})
}
