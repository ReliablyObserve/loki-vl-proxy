package proxy

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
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
// no VictoriaLogs call at all (any attempt abandons it), followed by that
// previous answer's own points from the cut to its end when its body was kept
// (-drilldown-chart-max-bytes), with Loki's warning drilldownPartialWarning
// and X-Proxy-Stale-Response (never kept by the compatibility-edge or
// multi-tenant caches). Nothing after the previous answer's end is shown and
// nothing is zero-filled. The full read completes in the background and fills the
// caches for the next request. Without a previous answer, or when the cut
// window would read VictoriaLogs, the request waits for the full answer.
// A chart the response cache holds is answered from it as for every client,
// before any of this.

// drilldownChartEndPrefix starts the key of a chart's previous exact answer
// record (its read start, window and, up to -drilldown-chart-max-bytes, body).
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

// drilldownCacheOnlyCtx reports a cache-only evaluation: it takes no
// VictoriaLogs concurrency slot (any call is refused anyway).
func drilldownCacheOnlyCtx(ctx context.Context) bool {
	_, ok := ctx.Value(drilldownCacheOnlyKey{}).(*drilldownCacheOnly)
	return ok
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

// drilldownMetricQuery reports a metric (matrix) query. It reads the parse
// the request validation left in the plan memo (sharedLogQLExpr): the layer
// runs after the validation, on the same query text, so it does not parse the
// query again.
func drilldownMetricQuery(query string) bool {
	parsed, ok := sharedLogQLExpr(query)
	if !ok {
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
func (p *Proxy) drilldownChartLayer(endpoint, route string, next http.HandlerFunc) http.HandlerFunc {
	if endpoint != "query_range" {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Every other client passes through first.
		if p.drilldownMaxStaleness <= 0 || r.Method != http.MethodGet || clientprofile.Detect(r.Header).Surface != clientprofile.SurfaceDrilldown {
			next.ServeHTTP(w, r)
			return
		}
		orgID := r.Header.Get("X-Scope-Orgid") // the canonical key: Header.Get allocates any other spelling
		// A historic window passes through (drilldownLastAnswerFor would
		// refuse it) before anything allocates.
		endNs, ok := parseLokiTimeToUnixNano(strings.TrimSpace(firstNonEmpty(r.FormValue("end"), r.FormValue("to"))))
		if bound := p.drilldownMaxStalenessFor(orgID); !ok || bound <= 0 || time.Since(time.Unix(0, endNs)) > bound {
			next.ServeHTTP(w, r)
			return
		}
		served, r := p.serveDrilldownChartHit(w, r, endpoint, route, next)
		if served {
			return
		}
		ref := p.drilldownChartLastAnswer(r, orgID)
		if !ref.ok {
			next.ServeHTTP(w, r)
			return
		}
		stepNs, stepOK := drilldownStepNs(r)
		if !stepOK || !drilldownMetricQuery(r.FormValue("query")) {
			next.ServeHTTP(w, r)
			return
		}
		ref.key = drilldownChartEndPrefix + ref.key[len(drilldownLastAnswerPrefix):]
		p.serveDrilldownChart(w, r, next, ref, stepNs)
	})
}

// serveDrilldownChartHit answers a Drilldown chart the response cache holds
// as the response cache does (compatCacheMiddleware), with no detached run,
// record or parse: a hit reads no VictoriaLogs, so the chart's record keeps
// the read start of the answer that did. With both label names answered
// (bothNamesLayer rewrites the hit), a hit goes through next instead. On a
// miss nothing is written and the request returned carries the miss, so
// compatCacheMiddleware does not read the memory, disk and peer tiers again.
func (p *Proxy) serveDrilldownChartHit(w http.ResponseWriter, r *http.Request, endpoint, route string, next http.Handler) (bool, *http.Request) {
	// The key and TTL the response cache layer uses (compatAnswerKey), the TTL
	// fence and the settled fence included.
	key, ttl, ok, isSettled, countSettled := p.compatAnswerKey(endpoint, r)
	if !ok || ttl <= 0 {
		return false, r
	}
	var sharedKey string
	if !p.labelTranslator.answersBothNames() {
		var served bool
		if served, sharedKey = p.serveCompatHit(endpoint, route, w, r, key, ttl, time.Now()); served {
			// A miss is counted by compatCacheMiddleware, which gets the
			// request with the miss.
			if countSettled {
				p.recordSettledAnswer(endpoint, isSettled, true)
			}
			return true, r
		}
	} else {
		var hit bool
		if _, _, sharedKey, _, hit = p.compatCacheLookup(endpoint, r, key, ttl); hit {
			next.ServeHTTP(w, r)
			return true, r
		}
	}
	return false, r.WithContext(context.WithValue(r.Context(), drilldownCompatMissKey{}, &drilldownCompatMiss{key: key, sharedKey: sharedKey}))
}

// drilldownCompatMissKey marks a request the chart layer looked up in the
// response cache and found missing (serveDrilldownChartHit).
type drilldownCompatMissKey struct{}

// drilldownCompatMiss is that lookup: the response cache key and the shared
// key a miss stores under.
type drilldownCompatMiss struct{ key, sharedKey string }

// drilldownCompatMissed returns the shared key of the chart layer's missed
// lookup of cacheKey in ctx; false when the layer did not look cacheKey up
// (another request, a cut window).
func drilldownCompatMissed(ctx context.Context, cacheKey string) (string, bool) {
	m, ok := ctx.Value(drilldownCompatMissKey{}).(*drilldownCompatMiss)
	if !ok || m.key != cacheKey {
		return "", false
	}
	return m.sharedKey, true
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
	// record keeps the chart's previous exact answer for the next request:
	// its read start, window and, up to -drilldown-chart-max-bytes, its body.
	record := func(readStart time.Time, body []byte) {
		kept := drilldownChartRecordBody(body, p.drilldownChartMaxBytes)
		if kept == nil {
			kept = drilldownChartNoBody
		}
		if enc := encodeDrilldownLastAnswer(readStart, ref.startNs, ref.endNs, kept); enc != nil {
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
			record(readStart, rec.body.Bytes())
		}
		return &drilldownRecorded{status: rec.status, header: rec.header.Clone(), body: rec.body.Bytes()}, nil
	}
	// direct runs the request on w as it came (written as it is produced;
	// a copy of at most -drilldown-chart-max-bytes is kept for the record)
	// and records a 200 exact answer.
	direct := func(outcome string) {
		readStart := time.Now()
		tee := &drilldownTee{statusCapture: &statusCapture{ResponseWriter: w, code: http.StatusOK}, max: p.drilldownChartMaxBytes}
		next.ServeHTTP(tee, r)
		if tee.wroteHeader && tee.code == http.StatusOK && w.Header().Get(staleResponseHeader) == "" {
			var body []byte
			if !tee.over {
				body = tee.buf.Bytes()
			}
			record(readStart, body)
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
		// No room for its read: the cut window answers at once and the read
		// waits for room (drilldown_chart_queue.go), so the next refresh
		// has the new values.
		if !p.writeDrilldownPartial(w, r, next, ref, last, cut, stepNs, started, "partial_queued") {
			direct("busy")
			return
		}
		p.queueDrilldownChartRead(&drilldownQueuedRead{
			view: ref.key, runKey: runKey, orgID: ref.orgID, queuedAt: time.Now(), expires: time.Now().Add(ref.bound),
			ctx: context.WithoutCancel(ctx), r: r, run: func(c context.Context) (any, error) { return full(c) },
		})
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
	if p.writeDrilldownPartial(w, r, next, ref, last, cut, stepNs, started, "partial") {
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

// writeDrilldownPartial answers r with the exact answer of its window cut at
// cut, evaluated from the caches only, followed by the previous answer's
// points from the cut to its end, with Loki's warning and the stale mark;
// false (nothing written) when the cut window needed VictoriaLogs.
func (p *Proxy) writeDrilldownPartial(w http.ResponseWriter, r *http.Request, next http.Handler, ref drilldownLastAnswerRef, last drilldownLastAnswer, cut, stepNs int64, started time.Time, outcome string) bool {
	body, ok := p.drilldownCutAnswer(r, next, cut)
	if !ok {
		return false
	}
	newest := cut
	if spliced, until, ok := p.drilldownChartSplice(body, ref, last, cut, stepNs); ok {
		body, newest = spliced, max(newest, until)
	}
	w.Header().Set("Content-Type", "application/json")
	markStaleResponse(w.Header())
	_, _ = w.Write(withLokiWarning(body, drilldownPartialWarning))
	p.observeDrilldownChart(r.Context(), outcome, started)
	p.observeInternalOperation(r.Context(), "drilldown_chart_lag", "partial", time.Duration(ref.endNs-newest))
	return true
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
	// The cut answer is rewritten (warning, spliced points): read it plain.
	cutReq.Header.Del("Accept-Encoding")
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

// drilldownChartNoBody stands for the body of a chart record that keeps none
// (the answer was larger than -drilldown-chart-max-bytes, encoded otherwise
// than gzip, or the flag is 0): only its read start and window are used.
var drilldownChartNoBody = []byte{'-'}

// drilldownTee is a statusCapture that keeps a copy of what it writes, up to
// max bytes; over reports a body larger than that (nothing kept).
type drilldownTee struct {
	*statusCapture
	max  int
	buf  bytes.Buffer
	over bool
}

func (t *drilldownTee) Write(b []byte) (int, error) {
	// statusCapture.Write's default for the implicit 200 of a first Write,
	// set here too: the answer is never sniffed as HTML.
	if h := t.Header(); !t.wroteHeader && h.Get("Content-Type") == "" {
		h.Set("Content-Type", "text/plain; charset=utf-8")
	}
	n, err := t.statusCapture.Write(b)
	if !t.over {
		if t.buf.Len()+n > t.max {
			t.over = true
			t.buf = bytes.Buffer{}
		} else {
			t.buf.Write(b[:n])
		}
	}
	return n, err
}

// drilldownChartRecordBody is the plain JSON of a chart's 200 answer to keep
// in its record: nil when maxBytes is 0 or the answer is larger than maxBytes
// (uncompressed). The bytes are read as they are: a gzip stream (an answer
// the response cache stored compressed) is decompressed, a JSON object kept,
// anything else dropped. The header is not consulted: a compressing writer
// outside the chart layer sets Content-Encoding on bytes it has not
// compressed yet.
func drilldownChartRecordBody(body []byte, maxBytes int) []byte {
	if maxBytes <= 0 || len(body) == 0 {
		return nil
	}
	if len(body) > 2 && body[0] == 0x1f && body[1] == 0x8b {
		zr, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			return nil
		}
		plain, err := io.ReadAll(io.LimitReader(zr, int64(maxBytes)+1))
		if err != nil || len(plain) == 0 {
			return nil
		}
		body = plain
	}
	if len(body) > maxBytes || body[0] != '{' {
		return nil
	}
	return body
}

// drilldownChartSplice adds to cut, the exact answer of the request's window
// up to cutNs, the points of the chart's previous exact answer (last) after
// cutNs up to its end, when last kept its body and answered on the request's
// step grid. It returns the newest point added; false leaves cut alone.
func (p *Proxy) drilldownChartSplice(cut []byte, ref drilldownLastAnswerRef, last drilldownLastAnswer, cutNs, stepNs int64) ([]byte, int64, bool) {
	if len(last.body) == 0 || last.body[0] != '{' || stepNs <= 0 || (ref.startNs-last.startNs)%stepNs != 0 {
		return nil, 0, false
	}
	until := last.endNs
	if ref.endNs < until {
		until = ref.endNs
	}
	return spliceDrilldownChart(cut, last.body, cutNs, until, stepNs)
}

// drilldownSeries is one series of a matrix answer, kept as written.
type drilldownSeries struct {
	Metric json.RawMessage   `json:"metric"`
	Values []json.RawMessage `json:"values"`
}

// spliceDrilldownChart appends to each series of cut (a matrix answer) the
// points of the same series of prev with a timestamp after cutNs and not
// after untilNs (half a step of tolerance either way: points sit on the step
// grid); a series only prev has there is added, and the series keep Loki's
// order by label set. It returns the newest timestamp added, and false when
// either body is not a matrix answer, nothing was added, or the union holds
// more series than prev.
func spliceDrilldownChart(cut, prev []byte, cutNs, untilNs, stepNs int64) ([]byte, int64, bool) {
	matrix := func(body []byte) (top, data map[string]json.RawMessage, series []drilldownSeries, ok bool) {
		var resultType string
		if json.Unmarshal(body, &top) != nil || json.Unmarshal(top["data"], &data) != nil ||
			json.Unmarshal(data["resultType"], &resultType) != nil || resultType != "matrix" ||
			json.Unmarshal(data["result"], &series) != nil {
			return nil, nil, nil, false
		}
		return top, data, series, true
	}
	top, data, out, ok1 := matrix(cut)
	_, _, older, ok2 := matrix(prev)
	if !ok1 || !ok2 {
		return nil, 0, false
	}
	labelsOf := func(raw json.RawMessage) (map[string]string, string) {
		var m map[string]string
		_ = json.Unmarshal(raw, &m)
		names := make([]string, 0, len(m))
		for name := range m {
			names = append(names, name)
		}
		sort.Strings(names)
		var key strings.Builder
		for _, name := range names {
			key.WriteString(name)
			key.WriteByte(0)
			key.WriteString(m[name])
			key.WriteByte(0)
		}
		return m, key.String()
	}
	at := make(map[string]int, len(out))
	for i, s := range out {
		_, key := labelsOf(s.Metric)
		at[key] = i
	}
	half := stepNs / 2
	var newest int64
	added := false
	for _, s := range older {
		var points []json.RawMessage
		for _, point := range s.Values {
			var pair [2]json.RawMessage
			if json.Unmarshal(point, &pair) != nil {
				return nil, 0, false
			}
			sec, err := strconv.ParseFloat(string(pair[0]), 64)
			if err != nil {
				return nil, 0, false
			}
			ts := int64(math.Round(sec * 1e9))
			if ts > cutNs+half && ts <= untilNs+half {
				points = append(points, point)
				newest = max(newest, ts)
			}
		}
		if len(points) == 0 {
			continue
		}
		added = true
		_, key := labelsOf(s.Metric)
		if i, ok := at[key]; ok {
			out[i].Values = append(out[i].Values, points...)
			continue
		}
		at[key] = len(out)
		out = append(out, drilldownSeries{Metric: s.Metric, Values: points})
	}
	if !added || len(out) > len(older) {
		// Nothing to add, or the union would hold more series than either
		// answer (a breakdown near the series limit ranked other series in
		// the two windows): the cut answer alone.
		return nil, 0, false
	}
	order := make([]orderedLabelSet, len(out))
	for i, s := range out {
		m, _ := labelsOf(s.Metric)
		order[i] = prepareLabelOrder(m)
	}
	idx := make([]int, len(out))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool { return order[idx[a]].compare(order[idx[b]]) < 0 })
	sorted := make([]drilldownSeries, len(out))
	for i, j := range idx {
		sorted[i] = out[j]
	}
	var err error
	if data["result"], err = json.Marshal(sorted); err != nil {
		return nil, 0, false
	}
	if top["data"], err = marshalOrderedJSONObject(data, []string{"resultType", "result", "stats"}); err != nil {
		return nil, 0, false
	}
	body, err := marshalOrderedJSONObject(top, []string{"status", "data"})
	if err != nil {
		return nil, 0, false
	}
	return body, newest, true
}

// drilldownChartLastAnswer is the last-answer reference of a Drilldown chart
// request. Its key carries the log line version, so an answer made under an
// earlier label naming rule is never served as the chart's last answer.
func (p *Proxy) drilldownChartLastAnswer(r *http.Request, orgID string) drilldownLastAnswerRef {
	return p.drilldownLastAnswerFor(r, "query_range", orgID, logLineCacheKeyVersion)
}
