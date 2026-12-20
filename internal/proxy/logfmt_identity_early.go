package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// The line read's early start: a cold window (the stats extent cache holds none of its buckets) is read beside its
// verdict (the bound count and the stored-field listing) instead of after it, and the answer is kept only on the
// verdict. The window then costs one round of VictoriaLogs calls instead of two.
//
// The read is speculative work for VictoriaLogs, so it starts only when all of these hold:
//   - the request has not counted the window's lines already (a count it holds decides the verdict with no read);
//   - this replica has not seen the selection's line read turned away by its verdict within logfmtIdentityEarlyMemo
//     (a memo in this replica's memory only, never shared with the peers);
//   - no other early read is in flight on this replica (logfmtIdentityEarlyActive: one at a time);
//   - VictoriaLogs is calm: no split scan of this replica in flight, the adaptive query_range parallelism measures no
//     backoff, no heavy call of this replica runs or waits, VictoriaLogs' select gauges show no select of other
//     clients and two free select slots (the read and the verdict's count);
//   - for a heavy read, a heavy-query slot is free now with another free after it (heavyQueryLimiter.acquireSpare),
//     so the read never makes a call wait or be refused. A read asked beside its own request's window count (a without
//     aggregation) takes the slot the count leaves free (acquireBeside): with the default two slots the count and the
//     read hold both until one returns, and a heavy call of another request arriving then waits in the queue.
//
// A failed verdict cancels the read at once (the verdict's count that fails or passes the limit, a stored field
// beside the line): VictoriaLogs stops it when it sees the closed connection, and its answer is closed unread, so
// nothing of it is stored (statsExtentMiss stores only an answer read whole) or answered. A kept read is the read the
// verdict would have sent next, so its answer and the buckets it stores are the same.

// logfmtIdentityEarlyMemo is how long a replica remembers that a selection's line read was turned away by its verdict.
const logfmtIdentityEarlyMemo = 10 * time.Minute

// logfmtIdentityEarlyVersion names what the memo means and how its key is built.
const logfmtIdentityEarlyVersion = "1"

// logfmtIdentityEarlySlotKey marks the context of an early read that holds its heavy-query slot already.
type logfmtIdentityEarlySlotKey struct{}

// logfmtIdentityEarlyRead is a line read started before its verdict.
type logfmtIdentityEarlyRead struct {
	cancel  context.CancelFunc
	done    chan struct{}
	resp    *http.Response
	err     error
	release func() // frees the replica's early read (logfmtIdentityEarlyActive), once
}

// startLogfmtIdentityEarlyRead starts the stats read of params (the line read of the window (from, to], whose bound
// count is boundText under budget) beside its verdict; nil when the read waits for the verdict instead.
func (p *Proxy) startLogfmtIdentityEarlyRead(ctx context.Context, params url.Values, boundText string, from, to time.Time, budget int) *logfmtIdentityEarlyRead {
	text := params.Get("query")
	switch {
	case logfmtIdentityLinesCounted(ctx, boundText, from, to, budget):
		p.recordLogfmtIdentityLine("early_skipped_counted", time.Time{})
		return nil
	case p.logfmtIdentityEarlyDeclined(ctx, text):
		p.recordLogfmtIdentityLine("early_skipped_memo", time.Time{})
		return nil
	case !p.logfmtIdentityEarlyActive.CompareAndSwap(false, true):
		p.recordLogfmtIdentityLine("early_skipped_cap", time.Time{})
		return nil
	}
	var once sync.Once
	release := func() { once.Do(func() { p.logfmtIdentityEarlyActive.Store(false) }) }
	if reason := p.logfmtIdentityEarlyBusy(ctx); reason != "" {
		release()
		p.recordLogfmtIdentityLine("early_skipped_"+reason, time.Time{})
		return nil
	}
	sent := make(url.Values, len(params))
	for k, v := range params {
		sent[k] = slices.Clone(v)
	}
	readCtx, cancel := context.WithCancel(ctx)
	slot := func() {}
	if p.heavyQueryLimiter != nil && isHeavyBackendRequest(statsQueryRangePath, sent, p.backendHeavyQueryMinRange) {
		own, _ := ctx.Value(ownSlotsKey{}).(*atomic.Int32)
		spare, ok := p.heavyQueryLimiter.acquireBeside(getOrgID(ctx), own)
		if !ok {
			cancel()
			release()
			p.recordLogfmtIdentityLine("early_skipped_busy", time.Time{})
			return nil
		}
		slot = spare
		readCtx = context.WithValue(readCtx, logfmtIdentityEarlySlotKey{}, true)
	}
	p.recordLogfmtIdentityLine("early_started", time.Time{})
	e := &logfmtIdentityEarlyRead{cancel: cancel, done: make(chan struct{}), release: release}
	go func() {
		defer close(e.done)
		e.resp, e.err = p.vlPost(readCtx, statsQueryRangePath, sent)
		slot()
	}()
	return e
}

// logfmtIdentityEarlyBusy names why VictoriaLogs is not calm enough for an early read ("" when it is): "busy" for
// work in flight or waiting, "adaptive" for a measured backoff, "signal" for select gauges that cannot be read.
func (p *Proxy) logfmtIdentityEarlyBusy(ctx context.Context) string {
	if p.statsSplitActive.Load() {
		return "busy"
	}
	if p.queryRangeBackendStressed() {
		return "adaptive"
	}
	own := 0
	if held, ok := ctx.Value(ownSlotsKey{}).(*atomic.Int32); ok {
		own = int(held.Load()) // the request's own window count is not other work
	}
	if inUse, queued := p.heavyQueryLimiter.stats(); inUse > own || queued > 0 {
		return "busy"
	}
	l := p.metadataScanLimiter
	if l == nil {
		return "signal"
	}
	s := l.signals(ctx, presenceSplitSignalAge)
	switch {
	case s.failed:
		return "busy"
	case !s.concOK:
		return "signal"
	case s.others > 0 || s.selectCapacity > 0 && s.selectCapacity-s.selectCurrent < 2:
		return "busy"
	}
	return ""
}

// take waits for the read and hands its answer on; closing the answer's body ends the read and frees the replica's
// early read.
func (e *logfmtIdentityEarlyRead) take() (*http.Response, error) {
	<-e.done
	if e.err != nil || e.resp == nil {
		e.cancel()
		e.release()
		return e.resp, e.err
	}
	e.resp.Body = &logfmtIdentityEarlyBody{ReadCloser: e.resp.Body, cancel: e.cancel, release: e.release}
	return e.resp, nil
}

// stop cancels the read at once; drop closes its answer unread once its call returns.
func (e *logfmtIdentityEarlyRead) stop() {
	if e != nil {
		e.cancel()
	}
}

// dropLogfmtIdentityEarlyRead ends a read its verdict turned away: cancelled, its answer closed unread (nothing is
// stored), the replica's early read freed once its call returned. declined remembers the verdict on this replica (a
// count that could not be read is none).
func (p *Proxy) dropLogfmtIdentityEarlyRead(ctx context.Context, e *logfmtIdentityEarlyRead, text string, declined bool) {
	if declined && p.cache != nil {
		p.cache.SetLocalOnlyWithTTL(p.logfmtIdentityEarlyKey(ctx, text), []byte{1}, logfmtIdentityEarlyMemo)
	}
	if e == nil {
		return
	}
	p.recordLogfmtIdentityLine("early_dropped", time.Time{})
	e.cancel()
	go func() {
		<-e.done
		if e.resp != nil {
			_ = e.resp.Body.Close()
		}
		e.release()
	}()
}

// logfmtIdentityEarlyDeclined reports whether this replica saw text's line read turned away by its verdict lately.
func (p *Proxy) logfmtIdentityEarlyDeclined(ctx context.Context, text string) bool {
	if p.cache == nil {
		return false
	}
	_, hit := p.cachePeek(ctx, p.cache, p.logfmtIdentityEarlyKey(ctx, text))
	return hit
}

// logfmtIdentityEarlyKey is the memo's key of a line read's text under the request's tenant scope and backend.
func (p *Proxy) logfmtIdentityEarlyKey(ctx context.Context, text string) string {
	scope := p.contextScopeFingerprint(ctx)
	in := make([]byte, 0, 96+len(scope)+len(text))
	in = appendField(in, logfmtIdentityEarlyVersion)
	in = appendField(in, p.caps.Backend().Digest())
	in = appendField(in, scope)
	in = appendField(in, text)
	sum := sha256.Sum256(in)
	return "logfmt-line-read-declined:v" + logfmtIdentityEarlyVersion + ":" + hex.EncodeToString(sum[:])
}

// logfmtIdentityEarlyBody is a kept early read's answer: its close ends the read's context and frees the replica's
// early read.
type logfmtIdentityEarlyBody struct {
	io.ReadCloser
	cancel  context.CancelFunc
	release func()
}

func (b *logfmtIdentityEarlyBody) Close() error {
	err := b.ReadCloser.Close()
	b.cancel()
	b.release()
	return err
}
