package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	mw "github.com/ReliablyObserve/Loki-VL-proxy/internal/middleware"
)

// Streamed answers (-structured-metadata-series-identity).
//
// With the identity declared, a range metric of a series per stream and structured-metadata set answers as many
// series as Loki's, one per line when a line carries its own trace_id. The bucket matrix builder refuses an answer
// whose encoding passes -backend-max-buffered-response-bytes with Loki's message-size error, where Loki, whose
// bound applies to each split it sends, answers it. Such an answer is streamed instead, without raising a limit:
//
//   - the builder encodes as before up to that bound, so every answer that fits is the same bytes as before;
//   - past it the headers go out, the series encoded so far are written and dropped, and every further series is
//     written as it is encoded; the request holds its series (the VictoriaLogs read, itself held to the bound, or
//     to the tenant's series limit) and one series' points, never the encoded answer;
//   - only the outermost writer of a top-level query_range request streams: an answer some code reads back (the
//     `without` fold, a binary expression's operand, a multi-tenant merge, an answer at a step the step layer
//     raised, the Drilldown cut, the offset rewriter) is buffered and refused as before. The marker is typed: a
//     writer the answer passes through on its way to the request's root writer opts in (answerStreamLink), any
//     other writer between them keeps the answer buffered;
//   - the VictoriaLogs read is complete before the first byte goes out, and nothing of a streamed answer is kept
//     (response cache, disk, peers, the settled steps, in-flight followers, the gzip variant);
//   - the request holds its heavy-query slot (-backend-max-concurrent-heavy-queries) from its first heavy read to
//     the end of the write, and each chunk is written under -http-write-timeout;
//   - an error after the headers aborts the response (http.ErrAbortHandler): the client reads a broken body, never
//     a complete one, with or without gzip.

// answerStreamLink is a writer that passes every byte of an answer to the writer it returns, unchanged, in order.
type answerStreamLink interface {
	answerStreamParent() http.ResponseWriter
}

// answerStreamKeeper is a link that keeps some of what passes through it: a streamed answer is not kept.
type answerStreamKeeper interface {
	answerStreamed()
}

// answerStreamChunk is how much of a streamed answer is written at once.
const answerStreamChunk = 256 << 10

// answerStreamLinkDepth bounds the walk from the builder's writer to the request's root writer.
const answerStreamLinkDepth = 32

var (
	// answerStreamThreshold, when above 0, is the encoded size past which an answer that may stream streams
	// (tests: every answer of a request streams); 0 is the buffered bound.
	answerStreamThreshold atomic.Int64
	// answerStreamsStarted counts the answers that streamed, for the tests.
	answerStreamsStarted atomic.Int64
	// answerStreamFailFlush, when above 0, fails a streamed answer's write at its nth chunk (tests: an error after
	// the headers through the whole route).
	answerStreamFailFlush atomic.Int64
	errAnswerStreamFailed = errors.New("streamed answer write failed (test)")
)

// answerStreamHold is the streaming state of a top-level query_range request that may stream: its root writer
// (the request logger's) and the heavy-query slot the request holds until its handler returns.
type answerStreamHold struct {
	root    *statusCapture
	mu      sync.Mutex
	release func()
	// inFlight counts the heavy calls admitted under the held slot that have not finished: a call that overlaps
	// one takes a slot of its own, so the request never holds fewer slots than it runs heavy calls at once.
	inFlight int
	idle     chan struct{} // closed when inFlight falls to 0
}

// admit admits one heavy call of the request: under the slot the request holds (acquired by its first heavy call
// and kept to the end of the request) when no other call runs under it. A call that overlaps one takes a free slot
// of its own, or waits until the held slot is idle, at most until deadline, so the request never runs more heavy
// calls at once than it holds slots and never waits on a slot it holds itself. It returns the call's release.
func (h *answerStreamHold) admit(ctx context.Context, l *heavyQueryLimiter, tenant string, deadline time.Time) (func(), error) {
	for {
		h.mu.Lock()
		if h.inFlight == 0 {
			h.inFlight++
			h.mu.Unlock()
			if err := h.heavySlot(ctx, l, tenant, deadline); err != nil {
				h.done()
				return nil, err
			}
			var once sync.Once
			return func() { once.Do(h.done) }, nil
		}
		if h.idle == nil {
			h.idle = make(chan struct{})
		}
		idle := h.idle
		h.mu.Unlock()
		// A free slot now (an expired deadline never queues behind other waiters).
		if release, err := l.acquireUntil(ctx, tenant, time.Now()); err == nil {
			return release, nil
		} else if !isHeavyQueryQueueFull(err) {
			return nil, err
		}
		wait := time.Until(deadline)
		if wait <= 0 {
			return nil, newHeavyQueueFull(&heavyQueryQueueFullError{limitFlag: l.limitFlag, work: l.work, maxConcurrent: l.capacity, queueWait: l.queueWait})
		}
		if wait > answerStreamSlotRetry {
			wait = answerStreamSlotRetry
		}
		retry := time.NewTimer(wait)
		select {
		case <-idle:
		case <-retry.C:
		case <-ctx.Done():
			retry.Stop()
			return nil, ctx.Err()
		}
		retry.Stop()
	}
}

// answerStreamSlotRetry is how often a call waiting for the held slot looks for a free slot of its own.
const answerStreamSlotRetry = 50 * time.Millisecond

// done ends a call admitted under the held slot.
func (h *answerStreamHold) done() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.inFlight--; h.inFlight == 0 && h.idle != nil {
		close(h.idle)
		h.idle = nil
	}
}

// heavySlot acquires the slot the request holds, once; it is released when the request ends (finish).
func (h *answerStreamHold) heavySlot(ctx context.Context, l *heavyQueryLimiter, tenant string, deadline time.Time) error {
	if h == nil {
		return nil
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.release != nil || l == nil {
		return nil
	}
	release, err := l.acquireUntil(ctx, tenant, deadline)
	if err != nil {
		return err
	}
	h.release = release
	return nil
}

func (h *answerStreamHold) finish() {
	h.mu.Lock()
	release := h.release
	h.release = nil
	h.mu.Unlock()
	if release != nil {
		release()
	}
}

// answerStreamHoldOf is the hold of the request ctx belongs to, or nil.
func answerStreamHoldOf(ctx context.Context) *answerStreamHold {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return nil
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return rt.answerHold
}

// armAnswerStream makes a top-level query_range request one whose answer may stream: the identity is declared and
// marks the request, w reaches the request's root writer through links only, and the query holds no binary
// expression (whose operands are answers read back). It returns the function the handler defers, or nil.
func (p *Proxy) armAnswerStream(ctx context.Context, w http.ResponseWriter, query, tenant string) func() {
	if !p.structuredMetadataSeries || metadataSeriesOf(ctx) == nil || strings.Contains(tenant, "|") {
		// A multi-tenant request merges its tenants' answers.
		return nil
	}
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return nil
	}
	rt.mu.Lock()
	root, held := rt.answerRoot, rt.answerHold != nil
	rt.mu.Unlock()
	if root == nil || held || !answerStreamReaches(w, root) {
		return nil
	}
	expr, err := parseLogQLExpr(ctx, query)
	if err != nil || isBinaryExpr(expr) {
		return nil
	}
	if _, _, aggregated := binaryAggregationChain(expr); aggregated {
		return nil
	}
	hold := &answerStreamHold{root: root}
	rt.mu.Lock()
	rt.answerHold = hold
	rt.mu.Unlock()
	return func() {
		rt.mu.Lock()
		rt.answerHold = nil
		rt.mu.Unlock()
		hold.finish()
	}
}

// answerStreamReaches reports whether w is root or passes every byte to it through links only.
func answerStreamReaches(w http.ResponseWriter, root *statusCapture) bool {
	for i := 0; w != nil && i < answerStreamLinkDepth; i++ {
		if sc, ok := w.(*statusCapture); ok && sc == root {
			return true
		}
		link, ok := w.(answerStreamLink)
		if !ok {
			return false
		}
		w = link.answerStreamParent()
	}
	return false
}

// answerStream writes one streamed matrix answer.
type answerStream struct {
	p       *Proxy
	ctx     context.Context
	w       http.ResponseWriter
	hold    *answerStreamHold
	rc      *http.ResponseController
	started bool
	items   int
	buf     []byte
	began   time.Time
	written int64
	flushes int64
}

// answerStreamFor returns the stream of an answer the builder writes to w, or nil when the answer stays buffered.
func (p *Proxy) answerStreamFor(ctx context.Context, w http.ResponseWriter) *answerStream {
	if !p.structuredMetadataSeries || ctx == nil || w == nil {
		return nil
	}
	hold := answerStreamHoldOf(ctx)
	if hold == nil || !answerStreamReaches(w, hold.root) {
		return nil
	}
	return &answerStream{p: p, ctx: ctx, w: w, hold: hold}
}

// threshold is the encoded size past which the answer streams (bound, the buffered bound, without a stream).
func (s *answerStream) threshold(bound int) int {
	if s == nil {
		return bound
	}
	if t := answerStreamThreshold.Load(); t > 0 {
		return int(t)
	}
	return bound
}

// answerBudget is the bucket matrix builder's encoded size against its bound.
type answerBudget struct {
	used, max int
	stream    *answerStream
}

// add counts n more encoded bytes. Past the bound the answer is refused with Loki's message-size error, or, with a
// stream, streams from here on (*results written and dropped, no bound left).
func (b *answerBudget) add(n int, results *[]map[string]interface{}) error {
	if b.used += n; b.used <= b.max {
		return nil
	}
	return b.over(results)
}

// over is add past the bound.
func (b *answerBudget) over(results *[]map[string]interface{}) error {
	if b.stream == nil {
		return newManualMetricResponseTooLarge(int64(b.max))
	}
	if err := b.stream.begin(*results); err != nil {
		return err
	}
	*results, b.max = nil, math.MaxInt
	return nil
}

// keep is a finished series of the builder (nil points: no point, not in the answer): written when the answer
// streams, else kept in results.
func (s *answerStream) keep(results []map[string]interface{}, metric map[string]string, points []byte) ([]map[string]interface{}, error) {
	if points == nil {
		return results, nil
	}
	points = append(points, ']')
	if s != nil && s.started {
		return results, s.add(metric, points)
	}
	return append(results, map[string]interface{}{"metric": metric, "values": json.RawMessage(points)}), nil
}

// begin commits the answer to streaming: it takes the request's heavy-query slot (an error here is answered as
// any error before the headers), tells every writer that keeps answers that this one is not kept, sends the
// headers and writes the series encoded so far.
func (s *answerStream) begin(results []map[string]interface{}) error {
	var wait time.Duration
	if l := s.p.heavyQueryLimiter; l != nil {
		wait = l.queueWait
	}
	if err := s.hold.heavySlot(s.ctx, s.p.heavyQueryLimiter, getOrgID(s.ctx), time.Now().Add(wait)); err != nil {
		return err
	}
	for cur, i := s.w, 0; cur != nil && i < answerStreamLinkDepth; i++ {
		if keeper, ok := cur.(answerStreamKeeper); ok {
			keeper.answerStreamed()
		}
		if sc, ok := cur.(*statusCapture); ok && sc == s.hold.root {
			break
		}
		cur = cur.(answerStreamLink).answerStreamParent()
	}
	mw.DropEncodedResponseCapture(s.hold.root)
	s.rc = http.NewResponseController(mw.ResponseControllerTarget(s.hold.root))
	h := s.w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Del("Content-Length")
	s.started, s.began = true, time.Now()
	answerStreamsStarted.Add(1)
	s.buf = append(make([]byte, 0, answerStreamChunk+answerStreamChunk/4), `{"data":{"result":[`...)
	for i, item := range results {
		s.appendItem(item)
		results[i] = nil
		if err := s.flushFull(); err != nil {
			return err
		}
	}
	return s.flush()
}

// add writes one series of the answer.
func (s *answerStream) add(metric map[string]string, values []byte) error {
	s.appendItem(map[string]interface{}{"metric": metric, "values": json.RawMessage(values)})
	return s.flushFull()
}

// appendItem appends a series as the buffered encoder writes it (appendManualMetricResponse, or encoding/json for
// an item it does not write: both give encoding/json's bytes).
func (s *answerStream) appendItem(item map[string]interface{}) {
	if s.items > 0 {
		s.buf = append(s.buf, ',')
	}
	s.items++
	if b, ok := appendManualJSONValue(s.buf, item); ok {
		s.buf = b
		return
	}
	raw, _ := json.Marshal(item)
	s.buf = append(s.buf, raw...)
}

func (s *answerStream) flushFull() error {
	if len(s.buf) < answerStreamChunk {
		return nil
	}
	return s.flush()
}

// flush writes what is buffered, under the write timeout, and sends it.
func (s *answerStream) flush() error {
	if len(s.buf) == 0 {
		return nil
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if n := answerStreamFailFlush.Load(); n > 0 && s.flushes+1 >= n {
		return errAnswerStreamFailed
	}
	s.flushes++
	if t := s.p.streamedAnswerWriteTimeout; t > 0 {
		_ = s.rc.SetWriteDeadline(time.Now().Add(t))
	}
	if _, err := s.w.Write(s.buf); err != nil {
		return err
	}
	s.written += int64(len(s.buf))
	s.buf = s.buf[:0]
	if f, ok := s.w.(http.Flusher); ok {
		f.Flush()
	}
	return nil
}

// finish closes the envelope of the complete answer.
func (s *answerStream) finish() error {
	s.buf = append(s.buf, `],"resultType":"matrix"},"status":"success"}`...)
	if err := s.flush(); err != nil {
		return err
	}
	s.p.observeInternalOperation(s.ctx, "answer_stream", "streamed", time.Since(s.began))
	if s.p.log != nil && s.p.log.Enabled(s.ctx, slog.LevelDebug) {
		s.p.log.DebugContext(s.ctx, "answer streamed", "series", s.items, "bytes", s.written)
	}
	return nil
}

// abort ends a started answer after an error: it never returns, and the client reads a body that is cut off.
func (s *answerStream) abort(err error) {
	level := slog.LevelError
	if upstreamErrorStatus(s.ctx, err) < http.StatusInternalServerError {
		level = slog.LevelInfo // the client went away
	}
	if s.p.log != nil {
		s.p.log.Log(s.ctx, level, "streamed answer aborted after the response started", "upstream_error", err.Error(), "series", s.items, "bytes", s.written)
	}
	s.p.observeInternalOperation(s.ctx, "answer_stream", "aborted", time.Since(s.began))
	panic(http.ErrAbortHandler)
}

// The links on a top-level query_range request's way to its root writer.

func (sc *statusCapture) answerStreamParent() http.ResponseWriter { return sc.ResponseWriter }

func (hw *stepHoldWriter) answerStreamParent() http.ResponseWriter { return hw.ResponseWriter }

func (w *queryStatsWriter) answerStreamParent() http.ResponseWriter { return w.ResponseWriter }

func (w *compatCacheCaptureWriter) answerStreamParent() http.ResponseWriter { return w.ResponseWriter }

// answerStreamed: the response cache keeps nothing of a streamed answer, and its followers run on their own.
func (w *compatCacheCaptureWriter) answerStreamed() {
	w.overflow()
	w.flushed = true
}

func (t *queryStepsTee) answerStreamParent() http.ResponseWriter { return t.ResponseWriter }

// answerStreamed: the settled steps of a streamed answer are not kept.
func (t *queryStepsTee) answerStreamed() { t.over, t.buf = true, bytes.Buffer{} }

func (t *flightTap) answerStreamParent() http.ResponseWriter { return t.ResponseWriter }

// answerStreamed: a streamed success is not shared with the requests waiting on it.
func (t *flightTap) answerStreamed() {
	if t.lead.code < http.StatusBadRequest {
		t.lead.flushed, t.lead.body = true, nil
		t.lead.f.Release()
	}
}
