package proxy

import (
	"context"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// Queued Drilldown chart reads.
//
// A Drilldown chart whose detached read finds no room in the replica's or the
// tenant's share of -drilldown-max-background-refreshes is answered at once
// from the caches (the cut window plus the previous answer's points, marked
// stale), and its read waits here for room instead of running in the
// foreground: when a read of the share ends, the newest queued view whose
// tenant has room takes the freed slot, so its new values are in the caches
// and in its record for the next refresh. The queue never runs more reads than
// the share allows (a slot is reserved for the queued view under the lock that
// frees it), holds one entry per view (the newest window replaces an older
// one), at most -drilldown-max-background-refreshes entries (the oldest is
// dropped for a newer one), drops an entry once its view is older than the
// tenant's staleness bound (a refresh would not use it any more), and is
// emptied at Shutdown. Counted as the internal operation
// drilldown_chart_queue: queued, run (duration: time waited), dropped_aged,
// dropped_evicted, dropped_shutdown.

// drilldownQueuedRead is the read of one Drilldown chart view waiting for room.
type drilldownQueuedRead struct {
	view, runKey, orgID string
	queuedAt, expires   time.Time
	// ctx is the request's scope without its cancellation. It keeps the chart
	// layer's response cache miss for the request's key, so the queued read
	// goes past the response cache tiers to the extent caches and reads the
	// newest buckets from VictoriaLogs: the new values the read is queued for,
	// recorded with this read's start (an answer a peer stored meanwhile would
	// carry an older read than the record would claim).
	ctx context.Context
	r   *http.Request
	run func(context.Context) (any, error)
}

// queueDrilldownChartRead queues q's read (see the file comment); a view whose
// read is running already needs none.
func (p *Proxy) queueDrilldownChartRead(q *drilldownQueuedRead) {
	s := &p.metadataEdges
	var evicted []*drilldownQueuedRead
	queued, shutdown := false, false
	s.mu.Lock()
	_, running := s.ddInflight[q.view]
	switch {
	case s.base != nil && s.base.Err() != nil:
		shutdown = true
	case running:
		// A read of the view runs: the next refresh gets its values.
	default:
		if s.ddQueue == nil {
			s.ddQueue = map[string]*drilldownQueuedRead{}
		}
		if _, again := s.ddQueue[q.view]; !again && len(s.ddQueue) >= max(p.drilldownMaxBackgroundRefreshes, 1) {
			var oldest *drilldownQueuedRead
			for _, e := range s.ddQueue {
				if oldest == nil || e.queuedAt.Before(oldest.queuedAt) {
					oldest = e
				}
			}
			delete(s.ddQueue, oldest.view)
			evicted = append(evicted, oldest)
		}
		s.ddQueue[q.view] = q
		queued = true
	}
	s.mu.Unlock()
	if shutdown {
		p.observeDrilldownQueueDropped([]*drilldownQueuedRead{q}, "dropped_shutdown")
		return
	}
	p.observeDrilldownQueueDropped(evicted, "dropped_evicted")
	if queued {
		p.observeInternalOperation(q.ctx, "drilldown_chart_queue", "queued", 0)
	}
	// Room may have freed between the busy answer and the queueing.
	p.dispatchDrilldownQueue()
}

// dispatchDrilldownQueue starts the newest queued reads that have room, each in
// a slot reserved under the lock.
func (p *Proxy) dispatchDrilldownQueue() {
	s := &p.metadataEdges
	for {
		s.mu.Lock()
		if len(s.ddQueue) == 0 {
			s.mu.Unlock()
			return
		}
		if s.base != nil && s.base.Err() != nil {
			dropped := s.takeDrilldownQueueLocked()
			s.mu.Unlock()
			p.observeDrilldownQueueDropped(dropped, "dropped_shutdown")
			return
		}
		now := time.Now()
		var next *drilldownQueuedRead
		var aged []*drilldownQueuedRead
		for view, e := range s.ddQueue {
			if now.After(e.expires) {
				delete(s.ddQueue, view)
				aged = append(aged, e)
				continue
			}
			if _, running := s.ddInflight[view]; running || !p.drilldownRoomLocked(e.orgID) {
				continue
			}
			if next == nil || e.queuedAt.After(next.queuedAt) {
				next = e
			}
		}
		if next != nil {
			delete(s.ddQueue, next.view)
			if s.ddInflight == nil {
				s.ddInflight = map[string]drilldownInflight{}
				s.ddTenantInflight = map[string]int{}
			}
			s.ddInflight[next.view] = drilldownInflight{cacheKey: next.runKey, orgID: next.orgID}
			s.ddTenantInflight[next.orgID]++
		}
		s.mu.Unlock()
		p.observeDrilldownQueueDropped(aged, "dropped_aged")
		if next == nil {
			return
		}
		p.runQueuedDrilldownRead(next)
	}
}

// runQueuedDrilldownRead runs q's read detached in the slot reserved for it,
// and gives the slot back exactly once: when the read ends, or when the read
// joined one already running for the same window (its run never executes) and
// that one ends.
func (p *Proxy) runQueuedDrilldownRead(q *drilldownQueuedRead) {
	release := sync.OnceFunc(func() { p.releaseDrilldownRefresh(q.view, q.orgID) })
	var ran atomic.Bool
	results := p.startDetachedRefresh(q.ctx, q.r, q.runKey, "drilldown_chart_refresh", p.drilldownReadTimeout(), func(ctx context.Context) (any, error) {
		ran.Store(true)
		defer release()
		return q.run(ctx)
	})
	if results == nil {
		release()
		p.observeDrilldownQueueDropped([]*drilldownQueuedRead{q}, "dropped_shutdown")
		return
	}
	p.observeInternalOperation(q.ctx, "drilldown_chart_queue", "run", time.Since(q.queuedAt))
	go func() {
		<-results
		if !ran.Load() {
			release()
		}
	}()
}

// takeDrilldownQueueLocked empties the queue and returns what it held. The
// caller holds mu.
func (s *metadataEdgeState) takeDrilldownQueueLocked() []*drilldownQueuedRead {
	if len(s.ddQueue) == 0 {
		return nil
	}
	out := make([]*drilldownQueuedRead, 0, len(s.ddQueue))
	for _, e := range s.ddQueue {
		out = append(out, e)
	}
	clear(s.ddQueue)
	return out
}

// observeDrilldownQueueDropped counts the queued reads dropped for reason, each
// with how long it waited.
func (p *Proxy) observeDrilldownQueueDropped(dropped []*drilldownQueuedRead, reason string) {
	for _, e := range dropped {
		p.observeInternalOperation(e.ctx, "drilldown_chart_queue", reason, time.Since(e.queuedAt))
	}
}
