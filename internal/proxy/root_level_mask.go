package proxy

import (
	"context"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// The detected_level presence probe of a bucket merge window, read once for every time part.
//
// Each stats read of the merge narrows its detected_level chain with a presence probe of its own window
// (pruneLevelChain): one per part when the window is read in time parts side by side, each part probing its own
// window. Once the probes let the stats read through, the merge probes the whole read window once, and every stats
// read of the request whose window lies inside takes its mask (windowLevelMaskFor). A window the probes send to the
// raw evaluator probes nothing.
//
// A mask of the whole window is a mask of every part: it names each level field and body key some row of the window
// holds, so it names every one a row of the part holds. The reads keep the witness of the pruned chain, which flags a
// row holding what the mask left out (a line that arrived after the probe) and reads the full chain, as for a mask
// taken from the cache. A probe that fails leaves the mask empty: the reads probe their own windows, as before.

// rootLevelMaskKey carries the window's probe (rootLevelMask) to the stats reads of the request.
type rootLevelMaskKey struct{}

// rootLevelMask is the presence probe of base over [from, to]: mask is set when done is closed.
type rootLevelMask struct {
	base     string
	from, to time.Time
	done     chan struct{}
	mask     string
}

// withRootLevelMask starts the presence probe of the window [from, to] of a merge read of base (the text up to and with
// its unwrap gate, which holds the chain) and returns ctx carrying it. ctx is returned as it is when the base holds no
// chain, or when the request's probes must be the reads' own (deterministicProbes: the route parity harness records
// the calls of each read).
func (p *Proxy) withRootLevelMask(ctx context.Context, base string, from, to time.Time) context.Context {
	if deterministicProbes(ctx) || p.statsQueryRangeSem == nil {
		return ctx
	}
	chain, _ := levelChains(ctx, base)
	at := strings.Index(base, chain)
	if chain == "" || at < 0 || strings.Count(base, chain) != 1 {
		return ctx
	}
	m := &rootLevelMask{base: translate.DetectedLevelProbeBase(strings.TrimSpace(base[:at])), from: from, to: to, done: make(chan struct{})}
	go func() {
		defer close(m.done)
		m.mask = p.detectedLevelMaskAhead(ctx, m.base, from, to)
	}()
	return context.WithValue(ctx, rootLevelMaskKey{}, m)
}

// windowLevelMaskFor is the mask of the merge window's probe for a read of base over [start, end] inside that window,
// once the probe has answered; ok is false for any other read, or when the probe failed.
func windowLevelMaskFor(ctx context.Context, base string, start, end time.Time) (string, bool) {
	m, _ := ctx.Value(rootLevelMaskKey{}).(*rootLevelMask)
	if m == nil || m.base != base || start.Before(m.from) || end.After(m.to) {
		return "", false
	}
	select {
	case <-m.done:
	case <-ctx.Done():
		return "", false
	}
	return m.mask, m.mask != ""
}
