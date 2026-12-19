package proxy

import (
	"context"
	"sync"
	"time"
)

// deterministicProbesKey marks a request context whose concurrent probes all run out before a verdict is read.
// Where the proxy races probes (anyRisk, the checks beside an ordered-JSON stats attempt, the logfmt candidate
// probe), the first risky verdict normally cancels the others, so which of them reach VictoriaLogs depends on
// timing: against an answer as fast as a test stub's, a cancel can overtake a sibling not yet sent. A marked
// request waits for every probe it started and reads the verdicts in the probes' order, so its VictoriaLogs calls
// are the same on every run: every probe the request starts, as against a VictoriaLogs whose answers take longer
// than sending the siblings. The verdict is the same either way (risky when any probe is risky); a stats scan a
// verdict discards also runs to its end, so whatever it stores is stored on a marked request only. A marked request
// also reads and writes no remembered window verdict (coveredWindowProbe): each probe checks its own window, whatever
// a concurrent part of the request checked before it. A request marked by WithDeterministicProbes shares the check of
// an identical window within the request instead (deterministicMark.window): the operands of a binary operation over
// the same range probe it once, as the remembered verdict lets them on an unmarked request. Only an identical window is
// shared: a window inside another is checked on its own, whichever part asks first. Only test harnesses
// mark a request: the route parity harness (plan_route_parity_test.go) and the recorded Loki differentials
// (WithDeterministicProbes); nothing in the proxy does, and no client request can.
type deterministicProbesKey struct{}

// WithDeterministicProbes marks ctx with deterministicProbesKey, for a test harness outside this package that records
// a request's VictoriaLogs calls and replays them: its calls must not depend on which probe answers first.
func WithDeterministicProbes(ctx context.Context) context.Context {
	return context.WithValue(ctx, deterministicProbesKey{}, &deterministicMark{})
}

// deterministicProbes reports whether ctx is marked with deterministicProbesKey (by WithDeterministicProbes, or with
// true by a test of this package).
func deterministicProbes(ctx context.Context) bool {
	switch v := ctx.Value(deterministicProbesKey{}).(type) {
	case bool:
		return v
	case *deterministicMark:
		return v != nil
	}
	return false
}

// deterministicMark is the mark of WithDeterministicProbes: the window checks of the marked request, by key and
// window, so that an identical window is checked once whichever part of the request asks first.
type deterministicMark struct {
	mu      sync.Mutex
	windows map[deterministicWindow]*deterministicCheck
}

type deterministicWindow struct {
	key      string
	from, to int64
}

// deterministicCheck is one window's check: done closes when acc, risky and err hold its answer.
type deterministicCheck struct {
	done  chan struct{}
	acc   string
	risky bool
	err   error
}

// window answers the check of [from, to] for key once per marked request: the first caller runs check, a later one
// with the same key and the same window waits for that answer. Only the exact window is shared, so the calls do not
// depend on which part asks first; a failed check is not shared. Without a WithDeterministicProbes mark it runs check.
func (m *deterministicMark) window(ctx context.Context, key string, from, to time.Time, check func() (string, bool, error)) (string, bool, error) {
	if m == nil {
		return check()
	}
	w := deterministicWindow{key: key, from: from.UnixNano(), to: to.UnixNano()}
	m.mu.Lock()
	if m.windows == nil {
		m.windows = map[deterministicWindow]*deterministicCheck{}
	}
	c, seen := m.windows[w]
	if !seen {
		c = &deterministicCheck{done: make(chan struct{})}
		m.windows[w] = c
	}
	m.mu.Unlock()
	if seen {
		select {
		case <-c.done:
			if c.err == nil {
				return c.acc, c.risky, nil
			}
			// The first check failed (its own context may have ended): this part checks for itself.
			return check()
		case <-ctx.Done():
			return "", false, ctx.Err()
		}
	}
	c.acc, c.risky, c.err = check()
	if c.err != nil {
		// A failed check is not shared: a later part asks again.
		m.mu.Lock()
		delete(m.windows, w)
		m.mu.Unlock()
	}
	close(c.done)
	return c.acc, c.risky, c.err
}

// deterministicMarkOf is the WithDeterministicProbes mark of ctx, nil for any other context.
func deterministicMarkOf(ctx context.Context) *deterministicMark {
	m, _ := ctx.Value(deterministicProbesKey{}).(*deterministicMark)
	return m
}
