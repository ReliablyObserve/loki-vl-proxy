package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math"
	"net"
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
//     the end of the write;
//   - the answer has a bounded lifetime: it is written by -http-write-timeout after the request started (the bound
//     every answer has, and the request's own deadline when that is earlier), and at a minimum pace: the time its
//     writes wait may pass what writing the bytes sent at the pace of the buffered bound in that time would take by
//     an eighth of the lifetime at most (answerStreamLifetime). A request with no lifetime does not stream;
//   - an error after the headers aborts the response (http.ErrAbortHandler): the client reads a broken body, never
//     a complete one, with or without gzip.

// answerStreamLink is a writer that passes every byte of an answer to the writer it returns, unchanged, in order
// (scalarValueWriter alone rewrites each sample value's text as it passes, never the answer's shape or order).
type answerStreamLink interface {
	answerStreamParent() http.ResponseWriter
}

// answerStreamFoldLink is a writer that passes an answer the bucket matrix builder folded to the writer it returns,
// and reads back any other: only a folded answer streams through it (answerStreamForFold).
type answerStreamFoldLink interface {
	answerStreamFoldParent() http.ResponseWriter
}

// answerStreamKeeper is a link that keeps some of what passes through it: a streamed answer is not kept (the settled
// steps tee keeps its copy within the oversize budget instead, and is not one).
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
	// errAnswerStreamPace: the answer's writes waited longer than its minimum pace allows.
	errAnswerStreamPace = errors.New("streamed answer below its minimum pace")
	// errAnswerStreamLifetime: the answer's lifetime ended before it was written.
	errAnswerStreamLifetime = errors.New("streamed answer past its lifetime")
	// errAnswerStreamUnbounded: the answer cannot be given its lifetime (no deadline on the connection, or too little
	// of it left), so it is not streamed.
	errAnswerStreamUnbounded = errors.New("streamed answer without a bounded lifetime")
)

// answerStreamLifetime is when a streamed answer of a request must be written: by end, -http-write-timeout after
// the request started or the request's deadline when earlier, and at a minimum pace. The pace is the one at which
// the buffered bound is written over the lifetime: every streamed answer is past that bound, so a slower reader
// could not take it in time. The time the answer's writes wait (not the time the proxy spends encoding) may pass the
// time the bytes sent take at that pace by grace, an eighth of the lifetime, at most.
type answerStreamLifetime struct {
	end   time.Time
	grace time.Duration
	pace  float64 // bytes per second
}

// answerStreamLifetimeOf is the lifetime of a request that started at start, or false when it has none.
func answerStreamLifetimeOf(ctx context.Context, start time.Time, writeTimeout time.Duration, bound int) (answerStreamLifetime, bool) {
	var end time.Time
	if writeTimeout > 0 {
		end = start.Add(writeTimeout)
	}
	if d, ok := ctx.Deadline(); ok && (end.IsZero() || d.Before(end)) {
		end = d
	}
	span := end.Sub(start)
	if end.IsZero() || span <= 0 || bound <= 0 {
		return answerStreamLifetime{}, false
	}
	return answerStreamLifetime{end: end, grace: span / 8, pace: float64(bound) / span.Seconds()}, true
}

// answerStreamHold is the streaming state of a top-level query_range request that may stream: its root writer
// (the request logger's) and the heavy-query slot the request holds until its handler returns.
type answerStreamHold struct {
	root     *statusCapture
	lifetime answerStreamLifetime
	mu       sync.Mutex
	release  func()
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
		} else if ctx.Err() != nil {
			// acquireUntil fails only when ctx ends or the queue is full; a full queue is the wait below.
			return nil, err
		}
		wait := time.Until(deadline)
		if wait <= 0 {
			return nil, l.queueFull()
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
// marks the request, or query is a range function at the root whose series are a parser's dynamic identity (the bare
// root bucket merge, bare_root_chunks.go), one the raw evaluator answers from time chunks (rawChunksAnswer,
// bare_raw_chunks.go) or any other range function of an unwrapped label at the root of a parser the proxy evaluates
// (rawEvaluatorAnswer, manual_metric_budget.go), it names one tenant, and w reaches the request's root writer through
// links only. The handler arms only a query whose routed expression holds no binary expression (its operands are
// answers read back). It returns the function the handler defers, or nil.
func (p *Proxy) armAnswerStream(ctx context.Context, w http.ResponseWriter, tenant, query string) func() {
	declared := p.structuredMetadataSeries && metadataSeriesOf(ctx) != nil
	if !declared && !p.rootIdentityAnswer(query) && !p.rawChunksAnswer(query) && !p.rawEvaluatorAnswer(query) {
		return nil
	}
	return p.armAnswerStreamNow(ctx, w, tenant)
}

// armAnswerStreamNow is armAnswerStream for any answer: the request names one tenant and w reaches its root writer
// through links only. writeEvaluatedAnswer arms an evaluated answer no route armed before it (an aggregation the
// proxy evaluates over raw rows), so it streams past the buffered bound too.
func (p *Proxy) armAnswerStreamNow(ctx context.Context, w http.ResponseWriter, tenant string) func() {
	if strings.Contains(tenant, "|") {
		// A multi-tenant request merges its tenants' answers.
		return nil
	}
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return nil
	}
	rt.mu.Lock()
	root, held, start := rt.answerRoot, rt.answerHold != nil, rt.start
	rt.mu.Unlock()
	if root == nil || held || !answerStreamWalks(w, root, true) { // a folded answer may stream through a fold link
		return nil
	}
	if start.IsZero() {
		start = time.Now()
	}
	lifetime, ok := answerStreamLifetimeOf(ctx, start, p.streamedAnswerWriteTimeout, p.limits().BufferedBackendBodyBytes)
	if !ok {
		// No bound on how long the answer would be written (-http-write-timeout 0 and no request deadline).
		rt.mu.Lock()
		rt.answerUnbounded = true
		rt.mu.Unlock()
		return func() {
			rt.mu.Lock()
			rt.answerUnbounded = false
			rt.mu.Unlock()
		}
	}
	hold := &answerStreamHold{root: root, lifetime: lifetime}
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

// answerStreamWalks reports whether w is root or passes every byte to it through links only; folded lets a folded
// answer through the links that pass only those.
func answerStreamWalks(w http.ResponseWriter, root *statusCapture, folded bool) bool {
	for i := 0; w != nil && i < answerStreamLinkDepth; i++ {
		if sc, ok := w.(*statusCapture); ok && sc == root {
			return true
		}
		next, ok := answerStreamNext(w, folded)
		if !ok {
			return false
		}
		w = next
	}
	return false
}

// answerStreamNext is the writer a link passes the answer to; folded: a folded answer, which a fold link passes too.
func answerStreamNext(w http.ResponseWriter, folded bool) (http.ResponseWriter, bool) {
	if link, ok := w.(answerStreamLink); ok {
		return link.answerStreamParent(), true
	}
	if link, ok := w.(answerStreamFoldLink); ok && folded {
		return link.answerStreamFoldParent(), true
	}
	return nil, false
}

// answerStream writes one streamed matrix answer.
type answerStream struct {
	p    *Proxy
	ctx  context.Context
	w    http.ResponseWriter
	hold *answerStreamHold
	rc   *http.ResponseController
	conn interface{ FlushError() error } // the connection's writer, whose Flush reports a failed write
	// unbounded: the request has no lifetime, so the answer is refused where it would start streaming.
	unbounded bool
	// folded: the answer the builder folded, which passes the fold links too.
	folded bool
	// envelope is the answer's opening and closing text; nil is the bucket matrix builder's (matrixAnswerEnvelope).
	envelope *answerEnvelope
	started  bool
	items    int
	buf      []byte
	began    time.Time
	written  int64
	flushes  int64
	// waited is the time the answer's writes have waited; atLifetime tells that the deadline of the last write was
	// the lifetime's end, not the pace's.
	waited     time.Duration
	atLifetime bool
}

// answerEnvelope is the text a streamed answer opens with before its first series and closes with after its last.
type answerEnvelope struct {
	open, close string
}

// matrixAnswerEnvelope is the bucket matrix builder's envelope (appendManualMetricResponse's key order).
var matrixAnswerEnvelope = answerEnvelope{open: `{"data":{"result":[`, close: `],"resultType":"matrix"},"status":"success"}`}

// envelopeOf is the stream's envelope.
func (s *answerStream) envelopeOf() *answerEnvelope {
	if s.envelope != nil {
		return s.envelope
	}
	return &matrixAnswerEnvelope
}

// answerStreamFor returns the stream of an answer the builder writes to w, or nil when the answer stays buffered.
func (p *Proxy) answerStreamFor(ctx context.Context, w http.ResponseWriter) *answerStream {
	return p.answerStreamWith(ctx, w, false)
}

// answerStreamForFold is answerStreamFor for an answer the builder folded (matrixFoldSink.finish), which may stream
// through the links that pass only folded answers.
func (p *Proxy) answerStreamForFold(ctx context.Context, w http.ResponseWriter) *answerStream {
	return p.answerStreamWith(ctx, w, true)
}

func (p *Proxy) answerStreamWith(ctx context.Context, w http.ResponseWriter, folded bool) *answerStream {
	if ctx == nil || w == nil {
		return nil
	}
	// Only an armed request (armAnswerStream) has a hold or an unbounded root.
	hold := answerStreamHoldOf(ctx)
	if hold == nil {
		if root := answerStreamUnboundedRoot(ctx); root != nil && answerStreamWalks(w, root, folded) {
			return &answerStream{p: p, ctx: ctx, w: w, unbounded: true, folded: folded}
		}
		return nil
	}
	if !answerStreamWalks(w, hold.root, folded) {
		return nil
	}
	return &answerStream{p: p, ctx: ctx, w: w, hold: hold, folded: folded}
}

// answerStreamUnboundedRoot is the root writer of a request whose answer would stream but has no lifetime, or nil.
func answerStreamUnboundedRoot(ctx context.Context) *statusCapture {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return nil
	}
	rt.mu.Lock()
	defer rt.mu.Unlock()
	if !rt.answerUnbounded {
		return nil
	}
	return rt.answerRoot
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
	// ctx and samples: the request and the points added so far, for the bound of an answer held whole
	// (heldWholeError).
	ctx     context.Context
	samples int64
}

// add counts n more encoded bytes, of one point. Past the bound the answer is refused with Loki's message-size error, or, with a
// stream, streams from here on (*results written and dropped, no bound left).
func (b *answerBudget) add(n int, results *[]map[string]interface{}) error {
	b.samples++
	if b.used += n; b.used <= b.max {
		return nil
	}
	return b.over(results)
}

// over is add past the bound.
func (b *answerBudget) over(results *[]map[string]interface{}) error {
	if b.stream == nil {
		return heldWholeError(b.ctx, answerOverBound(int64(b.max), false), b.samples)
	}
	if err := b.stream.begin(*results); err != nil {
		if errors.Is(err, errAnswerStreamUnbounded) {
			return answerOverBound(int64(b.max), true)
		}
		return err
	}
	*results, b.max = nil, math.MaxInt
	return nil
}

// keep is a finished series of the builder (nil points: no point, not in the answer): written when the answer
// streams, else kept in results.
func (s *answerStream) keep(results []map[string]interface{}, metric any, points []byte) ([]map[string]interface{}, error) {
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
// any error before the headers), gives the connection the answer's first deadline (an answer that cannot have one,
// or has less than its grace left, is refused as a buffered answer is), tells every writer that keeps answers that
// this one is not kept, sends the headers and writes the series encoded so far.
func (s *answerStream) begin(results []map[string]interface{}) error {
	if s.unbounded {
		return errAnswerStreamUnbounded
	}
	var wait time.Duration
	if l := s.p.heavyQueryLimiter; l != nil {
		wait = l.queueWait
	}
	if err := s.hold.heavySlot(s.ctx, s.p.heavyQueryLimiter, getOrgID(s.ctx), time.Now().Add(wait)); err != nil {
		return err
	}
	if time.Until(s.hold.lifetime.end) < s.hold.lifetime.grace {
		return errAnswerStreamUnbounded
	}
	target := mw.ResponseControllerTarget(s.hold.root)
	s.rc, s.conn = http.NewResponseController(target), answerStreamConnFlusher(target)
	if err := s.setDeadline(0); err != nil {
		return errAnswerStreamUnbounded
	}
	for cur, i := s.w, 0; cur != nil && i < answerStreamLinkDepth; i++ {
		if keeper, ok := cur.(answerStreamKeeper); ok {
			keeper.answerStreamed()
		}
		if sc, ok := cur.(*statusCapture); ok && sc == s.hold.root {
			break
		}
		cur, _ = answerStreamNext(cur, s.folded)
	}
	mw.DropEncodedResponseCapture(s.hold.root)
	h := s.w.Header()
	h.Set("Content-Type", "application/json")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Del("Content-Length")
	s.started, s.began = true, time.Now()
	answerStreamsStarted.Add(1)
	s.buf = append(make([]byte, 0, answerStreamChunk+answerStreamChunk/4), s.envelopeOf().open...)
	for i, item := range results {
		s.appendItem(item)
		results[i] = nil
		if err := s.flushFull(); err != nil {
			return err
		}
	}
	return s.flush()
}

// beginEncoded is begin for an answer whose first n series are encoded already (items, comma-separated).
func (s *answerStream) beginEncoded(items []byte, n int) error {
	if err := s.begin(nil); err != nil {
		return err
	}
	s.items = n
	// Written a chunk at a time: the stream never holds a second copy of the series encoded so far.
	for len(items) > 0 {
		k := min(len(items), answerStreamChunk)
		s.buf = append(s.buf, items[:k]...)
		items = items[k:]
		if err := s.flushFull(); err != nil {
			return err
		}
	}
	return nil
}

// addEncoded writes one encoded series of the answer.
func (s *answerStream) addEncoded(item []byte) error {
	if s.items > 0 {
		s.buf = append(s.buf, ',')
	}
	s.items++
	s.buf = append(s.buf, item...)
	return s.flushFull()
}

// add writes one series of the answer.
func (s *answerStream) add(metric any, values []byte) error {
	if raw, ok := metric.(json.RawMessage); ok {
		// As appendItem writes the item {"metric": raw, "values": values}, with no map built for it.
		if s.items > 0 {
			s.buf = append(s.buf, ',')
		}
		s.items++
		s.buf = append(append(append(append(append(s.buf, `{"metric":`...), raw...), `,"values":`...), values...), '}')
		return s.flushFull()
	}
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

// setDeadline sets the connection's write deadline for a write of n more bytes: the earlier of the lifetime's end
// and the time the bytes sent after it may take at the minimum pace, less the time the earlier writes waited.
func (s *answerStream) setDeadline(n int) error {
	lt := s.hold.lifetime
	now := time.Now()
	credit := lt.grace + time.Duration(float64(s.written+int64(n))/lt.pace*float64(time.Second)) - s.waited
	deadline := now.Add(credit)
	s.atLifetime = !deadline.Before(lt.end)
	if s.atLifetime {
		deadline = lt.end
	}
	if !deadline.After(now) {
		if s.atLifetime {
			return errAnswerStreamLifetime
		}
		return errAnswerStreamPace
	}
	return s.rc.SetWriteDeadline(deadline)
}

// flush writes what is buffered, under its deadline, and sends it.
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
	if err := s.setDeadline(len(s.buf)); err != nil {
		return err
	}
	began := time.Now()
	// The answer's type is said where its bytes are written too (begin set it before the first chunk; the same
	// constants again, on the first write only, change nothing): one function holds the type and the write.
	w := s.w
	if s.flushes == 1 {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Content-Type-Options", "nosniff")
	}
	_, err := w.Write(s.buf)
	if err == nil {
		if f, ok := s.w.(http.Flusher); ok {
			f.Flush()
		}
		// The writers' Flush reports no error: the connection's does (a write past its deadline).
		if s.conn != nil {
			err = s.conn.FlushError()
		}
	}
	s.waited += time.Since(began)
	if err != nil {
		return err
	}
	s.written += int64(len(s.buf))
	s.buf = s.buf[:0]
	return nil
}

// finish closes the envelope of the complete answer.
func (s *answerStream) finish() error {
	s.buf = append(s.buf, s.envelopeOf().close...)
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
	s.p.observeInternalOperation(s.ctx, "answer_stream", s.abortOutcome(err), time.Since(s.began))
	panic(http.ErrAbortHandler)
}

// answerStreamConnFlusher is the first writer from w down whose Flush reports an error (net/http's), or nil.
func answerStreamConnFlusher(w http.ResponseWriter) interface{ FlushError() error } {
	for i := 0; w != nil && i < answerStreamLinkDepth; i++ {
		if f, ok := w.(interface{ FlushError() error }); ok {
			return f
		}
		u, ok := w.(interface{ Unwrap() http.ResponseWriter })
		if !ok {
			return nil
		}
		w = u.Unwrap()
	}
	return nil
}

// abortOutcome names why a started answer was aborted: aborted_lifetime (its lifetime ended), aborted_pace (it fell
// below its minimum pace) or aborted (any other error: the client went away, a cancellation, a failed write).
func (s *answerStream) abortOutcome(err error) string {
	var ne net.Error
	timeout := errors.As(err, &ne) && ne.Timeout()
	switch {
	case errors.Is(err, errAnswerStreamLifetime), timeout && s.atLifetime:
		return "aborted_lifetime"
	case errors.Is(err, errAnswerStreamPace), timeout:
		return "aborted_pace"
	}
	return "aborted"
}

// foldStreamCapture is the capture of a query_range `without` the bucket matrix builder folds
// (withWithoutBuilderFold): it buffers the answer for the handler to fold and cap, and passes a folded answer that
// streams to the handler's writer instead (a fold link: an unfolded answer never streams through it).
type foldStreamCapture struct {
	buffered *bufferedResponseWriter
	parent   http.ResponseWriter
	// streamed: the folded answer streamed; the handler writes nothing more.
	streamed bool
	// typed: the parent's JSON type and nosniff were set where the streamed body is written.
	typed bool
}

func (c *foldStreamCapture) answerStreamFoldParent() http.ResponseWriter { return c.parent }

// answerStreamed: the answer goes to the parent from here on, with the headers set so far.
func (c *foldStreamCapture) answerStreamed() {
	copyBackendHeaders(c.parent.Header(), c.buffered.Header())
	c.streamed = true
}

func (c *foldStreamCapture) Header() http.Header {
	if c.streamed {
		return c.parent.Header()
	}
	return c.buffered.Header()
}

func (c *foldStreamCapture) Write(b []byte) (int, error) {
	if c.streamed {
		// The stream set these on the parent before its first byte; they are set again here, as the other
		// response wrappers do, so code scanning ties the JSON type to the body written.
		parent := c.parent
		if !c.typed {
			if parent.Header().Get("Content-Type") != "application/json" {
				parent.Header().Set("Content-Type", "application/json")
			}
			if parent.Header().Get("X-Content-Type-Options") != "nosniff" {
				parent.Header().Set("X-Content-Type-Options", "nosniff")
			}
			c.typed = true
		}
		return parent.Write(b) // nosemgrep: go.lang.security.audit.xss.no-direct-write-to-responsewriter -- the builder's own JSON, Content-Type set above
	}
	// The handler reads the buffered answer back to fold it: it is held, not sent.
	c.buffered.body = append(c.buffered.body, b...)
	return len(b), nil
}

func (c *foldStreamCapture) WriteHeader(code int) {
	if c.streamed {
		c.parent.WriteHeader(code)
		return
	}
	c.buffered.WriteHeader(code)
}

func (c *foldStreamCapture) Flush() {
	if f, ok := c.parent.(http.Flusher); ok && c.streamed {
		f.Flush()
	}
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

// The JSON parser error and unwrap conversion check decides before the first byte of an answer goes out (Write and
// WriteHeader decide first) and then passes every byte unchanged, or writes Loki's error and drops the answer.
func (l *unwrapLookupWriter) answerStreamParent() http.ResponseWriter { return l.out }

// The settled steps tee is no answerStreamKeeper: a streamed answer passes its chunks through Write like any other and
// the tee keeps a copy of it up to the buffered bound plus what the oversize budget has room for
// (queryStepsReserve), then stops copying (queryStepsTee.over); the answer itself is never held by it.

func (t *flightTap) answerStreamParent() http.ResponseWriter { return t.ResponseWriter }

// answerStreamed: a streamed success is not shared with the requests waiting on it.
func (t *flightTap) answerStreamed() {
	if t.lead.code < http.StatusBadRequest {
		t.lead.flushed, t.lead.body = true, nil
		t.lead.f.Release()
	}
}
