package proxy

import (
	"bytes"
	"context"
	"net/http"
	"strconv"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/clientprofile"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// Drilldown charts: history at once, the newest part in the background.
//
// A Logs Drilldown chart (a metric query_range: the level chart of each
// service, the landing page's charts) asks for a window relative to now, so
// each visit and refresh moves it and reads the newest buckets from
// VictoriaLogs; with VictoriaLogs answering in seconds every chart waited for
// that read. The settled buckets of the window are already in the proxy's
// caches (stats extents, settled steps), read by the previous answer of the
// same chart.
//
// With -drilldown-max-staleness > 0, a Drilldown chart whose previous exact
// answer (same tenant, auth scope, query, step and window length) ended at
// most the bound ago runs as usual, detached, and waits at most
// -drilldown-answer-budget for it. In time, the exact answer. Otherwise the
// request is answered with the exact answer of the same window cut at the
// newest step whose buckets that previous answer left in the caches (its end
// minus -query-range-freshness, on the request's step grid), evaluated with
// no VictoriaLogs call at all (any attempt abandons it), with Loki's warning
// drilldownPartialWarning and X-Proxy-Stale-Response (never kept by the
// compatibility-edge or multi-tenant caches). The points after the cut are
// left out, never zero-filled: the evaluation of the shorter window is the
// proxy's usual one. The full read completes in the background and fills the
// caches for the next request. Without a previous answer, or when the cut
// window would read VictoriaLogs, the request waits for the full answer.

// drilldownPartialWarning is the warning of a Drilldown chart answered without
// its newest part.
const drilldownPartialWarning = "still loading, refresh to see more"

// drilldownChartEndPrefix starts the key of a chart's previous exact answer
// record (its read start and window; no body).
const drilldownChartEndPrefix = "ddchart:v1:"

// drilldownCutTimeout bounds the cache-only evaluation of a cut window, which
// runs once -drilldown-answer-budget has passed: half the budget, at least
// 100 ms and at most 500 ms, so a partial answer comes at most 1.5 times the
// budget (the budget plus 100 ms below 200 ms) after the request. It reads the
// caches only, so anything slower means it waits for something.
func drilldownCutTimeout(budget time.Duration) time.Duration {
	switch cut := budget / 2; {
	case cut < 100*time.Millisecond:
		return 100 * time.Millisecond
	case cut > 500*time.Millisecond:
		return 500 * time.Millisecond
	default:
		return cut
	}
}

// drilldownCacheOnlyKey marks a request that may not call VictoriaLogs.
type drilldownCacheOnlyKey struct{}

// drilldownCacheOnly is the state of a cache-only evaluation: a VictoriaLogs
// call cancels it.
type drilldownCacheOnly struct {
	cancel context.CancelFunc
	mu     sync.Mutex
	tried  bool
}

// refuseDrilldownCacheOnly is called at every outbound VictoriaLogs call: in a
// cache-only evaluation it cancels the evaluation and refuses the call, like a
// client that left (never cached, never a backend failure).
func refuseDrilldownCacheOnly(ctx context.Context) error {
	c, ok := ctx.Value(drilldownCacheOnlyKey{}).(*drilldownCacheOnly)
	if !ok {
		return nil
	}
	c.mu.Lock()
	c.tried = true
	c.mu.Unlock()
	c.cancel()
	return context.Canceled
}

func (c *drilldownCacheOnly) called() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.tried
}

// drilldownRecorder keeps a response written by the inner handlers.
type drilldownRecorder struct {
	header http.Header
	status int
	body   bytes.Buffer
}

func newDrilldownRecorder() *drilldownRecorder { return &drilldownRecorder{header: http.Header{}} }

func (r *drilldownRecorder) Header() http.Header { return r.header }
func (r *drilldownRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.body.Write(b)
}
func (r *drilldownRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
}

// drilldownRecorded is a recorded response handed from the detached run to
// the requests that wait for it.
type drilldownRecorded struct {
	status int
	header http.Header
	body   []byte
}

func (r *drilldownRecorded) writeTo(w http.ResponseWriter) {
	copyHeaders(w.Header(), r.header)
	w.WriteHeader(r.status)
	_, _ = w.Write(r.body)
}

// drilldownMetricQuery reports a metric (matrix) query.
func drilldownMetricQuery(ctx context.Context, query string) bool {
	parsed, err := parseLogQLExpr(ctx, query)
	if err != nil {
		return false
	}
	switch parsed.(type) {
	case *logqlpkg.RangeAggregation, *logqlpkg.VectorAggregation, *logqlpkg.BinOpExpr:
		return true
	}
	return false
}

// drilldownChartLayer serves Drilldown charts (see the file comment); every
// other request goes to next unchanged.
func (p *Proxy) drilldownChartLayer(endpoint string, next http.HandlerFunc) http.HandlerFunc {
	if endpoint != "query_range" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Every other client passes through before anything allocates (the
		// tenant header's lookup canonicalises its name).
		if p.drilldownMaxStaleness <= 0 || r.Method != http.MethodGet || clientprofile.Detect(r.Header).Surface != clientprofile.SurfaceDrilldown {
			next.ServeHTTP(w, r)
			return
		}
		orgID := r.Header.Get("X-Scope-OrgID")
		ref := p.drilldownLastAnswerFor(r, "query_range", orgID)
		if !ref.ok {
			next.ServeHTTP(w, r)
			return
		}
		stepNs, stepOK := drilldownStepNs(r)
		if !stepOK || !drilldownMetricQuery(r.Context(), r.FormValue("query")) {
			next.ServeHTTP(w, r)
			return
		}
		ref.key = drilldownChartEndPrefix + ref.key[len(drilldownLastAnswerPrefix):]
		p.serveDrilldownChart(w, r, next, ref, stepNs)
	})
}

// drilldownStepNs is the request's step in nanoseconds.
func drilldownStepNs(r *http.Request) (int64, bool) {
	raw := r.FormValue("step")
	if raw == "" {
		return 0, false
	}
	if d, err := time.ParseDuration(raw); err == nil && d > 0 {
		return int64(d), true
	}
	if f, err := strconv.ParseFloat(raw, 64); err == nil && f > 0 {
		return int64(f * float64(time.Second)), true
	}
	return 0, false
}

func (p *Proxy) serveDrilldownChart(w http.ResponseWriter, r *http.Request, next http.Handler, ref drilldownLastAnswerRef, stepNs int64) {
	started := time.Now()
	ctx := r.Context()
	// record keeps the chart's previous exact answer (its read start and
	// window, no body) for the next request.
	record := func(readStart time.Time) {
		if enc := encodeDrilldownLastAnswer(readStart, ref.startNs, ref.endNs, []byte{'1'}); enc != nil {
			p.cache.SetWithTTL(ref.key, enc, ref.bound)
		}
	}
	// full runs the request as it came, detached, and records its answer for
	// the requests that wait for it; a 200 is recorded as the chart's exact
	// answer.
	full := func(runCtx context.Context) (*drilldownRecorded, error) {
		readStart := time.Now()
		rec := newDrilldownRecorder()
		next.ServeHTTP(rec, r.Clone(runCtx))
		if rec.status == 0 {
			rec.status = http.StatusOK
		}
		if rec.status == http.StatusOK && rec.header.Get(staleResponseHeader) == "" {
			record(readStart)
		}
		return &drilldownRecorded{status: rec.status, header: rec.header.Clone(), body: rec.body.Bytes()}, nil
	}
	// direct runs the request on w as it came (written as it is produced,
	// never buffered) and records a 200 exact answer.
	direct := func(outcome string) {
		readStart := time.Now()
		sc := &statusCapture{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(sc, r)
		if sc.wroteHeader && sc.code == http.StatusOK && w.Header().Get(staleResponseHeader) == "" {
			record(readStart)
		}
		if outcome != "" {
			p.observeDrilldownChart(ctx, outcome, started)
		}
	}
	last, usable := p.usableDrilldownChartEnd(ctx, ref)
	cut := int64(0)
	if usable {
		cut = drilldownChartCut(ref, last, stepNs, p.queryRangeFreshness)
	}
	if cut == 0 {
		// Nothing of this chart is known to be cached: the request waits for
		// its read, as before, and records it.
		direct("waited")
		return
	}
	runKey := ref.key + ":" + strconv.FormatInt(ref.startNs, 10) + ":" + strconv.FormatInt(ref.endNs, 10)
	var results <-chan singleflight.Result
	switch p.drilldownRefreshFor(ref.key, runKey, ref.orgID) {
	case drilldownRefreshBusy:
		direct("busy")
		return
	case drilldownRefreshStart:
		results = p.startDetachedRefresh(ctx, r, runKey, "drilldown_chart_refresh", p.drilldownReadTimeout(), func(refreshCtx context.Context) (any, error) {
			defer p.trackDrilldownRefresh(ref.key, runKey, ref.orgID)()
			return full(refreshCtx)
		})
		if results == nil {
			direct("")
			return
		}
		budget := time.NewTimer(max(p.drilldownAnswerBudget, 0))
		defer budget.Stop()
		select {
		case res := <-results:
			p.observeDrilldownChart(ctx, "exact", started)
			p.writeDrilldownRecordedResult(w, ctx, res)
			return
		case <-ctx.Done():
			return
		case <-budget.C:
		}
	}
	if body, ok := p.drilldownCutAnswer(r, next, cut); ok {
		w.Header().Set("Content-Type", "application/json")
		markStaleResponse(w.Header())
		_, _ = w.Write(withLokiWarning(body, drilldownPartialWarning))
		p.observeDrilldownChart(ctx, "partial", started)
		p.observeInternalOperation(ctx, "drilldown_chart_lag", "partial", time.Duration(ref.endNs-cut))
		return
	}
	if results == nil {
		// Another window of this chart is being read: wait for this one.
		direct("waited")
		return
	}
	select {
	case res := <-results:
		p.observeDrilldownChart(ctx, "waited", started)
		p.writeDrilldownRecordedResult(w, ctx, res)
	case <-ctx.Done():
	}
}

// drilldownChartCut is the end of the cut window: the newest step of the
// request's grid whose buckets the previous answer left in the caches (its
// read start and its end, minus -query-range-freshness), or 0 when that
// leaves no point of the request.
func drilldownChartCut(ref drilldownLastAnswerRef, last drilldownLastAnswer, stepNs int64, freshness time.Duration) int64 {
	settled := last.endNs
	if read := last.readStart.UnixNano(); read < settled {
		settled = read
	}
	settled -= int64(freshness)
	if settled <= ref.startNs || stepNs <= 0 {
		return 0
	}
	cut := ref.startNs + (settled-ref.startNs)/stepNs*stepNs
	if cut <= ref.startNs || cut >= ref.endNs {
		return 0
	}
	return cut
}

// usableDrilldownChartEnd is usableDrilldownLastAnswer for a chart's record.
func (p *Proxy) usableDrilldownChartEnd(ctx context.Context, ref drilldownLastAnswerRef) (drilldownLastAnswer, bool) {
	raw, _, _, _, hit := p.cacheGetSharedWithAge(ctx, p.cache, ref.key)
	if !hit {
		return drilldownLastAnswer{}, false
	}
	last, ok := decodeDrilldownLastAnswer(raw)
	if !ok || !drilldownLastAnswerFits(ref, last, time.Now()) || p.drilldownDeletedAfter(ctx, ref.orgID, last.readStart) {
		return drilldownLastAnswer{}, false
	}
	return last, true
}

// drilldownCutAnswer evaluates r over [start, cut] without calling
// VictoriaLogs: the body of a 200 answer, or false when the evaluation needed
// VictoriaLogs, failed or took longer than drilldownCutTimeout.
func (p *Proxy) drilldownCutAnswer(r *http.Request, next http.Handler, cut int64) ([]byte, bool) {
	ctx, cancel := context.WithTimeout(r.Context(), drilldownCutTimeout(p.drilldownAnswerBudget))
	defer cancel()
	only := &drilldownCacheOnly{cancel: cancel}
	ctx = context.WithValue(ctx, drilldownCacheOnlyKey{}, only)
	cutReq := r.Clone(ctx)
	q := cutReq.URL.Query()
	q.Set("end", strconv.FormatInt(cut, 10))
	cutReq.URL.RawQuery = q.Encode()
	cutReq.Form, cutReq.PostForm = nil, nil
	rec := newDrilldownRecorder()
	next.ServeHTTP(rec, cutReq)
	if only.called() || ctx.Err() != nil || (rec.status != 0 && rec.status != http.StatusOK) || rec.header.Get(staleResponseHeader) != "" {
		return nil, false
	}
	return rec.body.Bytes(), true
}

// writeDrilldownRecordedResult writes the detached run's recorded answer; a
// run stopped by Shutdown or its timeout answers through the error layer.
func (p *Proxy) writeDrilldownRecordedResult(w http.ResponseWriter, ctx context.Context, res singleflight.Result) {
	if rec, ok := res.Val.(*drilldownRecorded); ok && rec != nil {
		rec.writeTo(w)
		return
	}
	err := res.Err
	if err == nil {
		err = context.DeadlineExceeded
	}
	p.writeErr(w, ctx, err)
}

func (p *Proxy) observeDrilldownChart(ctx context.Context, outcome string, started time.Time) {
	p.observeInternalOperation(ctx, "drilldown_chart", outcome, time.Since(started))
}
