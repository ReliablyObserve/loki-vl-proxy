package proxy

import (
	"context"
	"crypto/sha256"
	"net/http"
	"strconv"
	"sync"
	"time"
)

// A replica backs off only the exact count that ran out of time. Never
// persist an upstream error, push it to peers or suppress a moving window.
const patternProbeBackoff = 10 * time.Second

type patternProbeKey [sha256.Size]byte
type patternProbeHolds struct {
	mu    sync.Mutex
	slots map[byte]patternProbeHold
}
type patternProbeHold struct {
	key   patternProbeKey
	until time.Time
}

func (p *Proxy) patternProbeKey(r *http.Request, s patternQueryScope) patternProbeKey {
	// Count rows do not depend on the chart step or the requested pattern limit.
	bounds := strconv.FormatInt(s.startNs, 10) + ":" + strconv.FormatInt(patternSamplesEndNs(s.endNs), 10) + ":" + s.filter.String()
	return sha256.Sum256([]byte(p.buildResponseKey(p.flightPrefix(), "patterns", r, bounds, "", p.flightNamesKey)))
}

// One slot per first digest byte bounds memory. A collision may evict
// another hold, but a lookup always checks the entire digest.
func (h *patternProbeHolds) held(key patternProbeKey, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	slot := h.slots[key[0]]
	return slot.key == key && now.Before(slot.until)
}

func (h *patternProbeHolds) remember(ctx context.Context, key patternProbeKey) {
	if ctx.Err() != nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.slots == nil {
		h.slots = make(map[byte]patternProbeHold)
	}
	h.slots[key[0]] = patternProbeHold{key, time.Now().Add(patternProbeBackoff)}
}

func patternProbeDeadline(err error) bool {
	return err != nil && statusFromUpstreamErr(err) == http.StatusGatewayTimeout
}
