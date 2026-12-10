package proxy

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"net/http"
	"sync"
	"time"
)

const (
	// DefaultFleetFlightPeerRate is -fleet-flight-peer-rate: the fleet flight requests per second one peer source
	// may send to an owner.
	DefaultFleetFlightPeerRate = 200
	// fleetFlightMaxSources bounds the rate limiter's table when the source check is off (any address may call).
	fleetFlightMaxSources = 1024
	// fleetFlightIdleEvict is how long a source sends nothing before its bucket may be dropped when the table is full
	// (a bucket refills to its ceiling in two seconds at any rate of at least one).
	fleetFlightIdleEvict = 2 * time.Second
	// fleetFlightRefusalLogEvery is the shortest time between two log lines of one refusal reason.
	fleetFlightRefusalLogEvery = 10 * time.Second
)

// fleetFlightGuard is the owner's gate of GET /_cache/flight beyond the peer token: the source address must be in
// the discovered peer set (unless -fleet-flight-source-check=false) and one source sends at most a bounded rate.
type fleetFlightGuard struct {
	sourceCheckOff bool
	rate           float64 // requests per second per source; burst is 2x
	now            func() time.Time

	mu      sync.Mutex
	buckets map[string]*fleetBucket
	lastLog map[string]time.Time
}

type fleetBucket struct {
	tokens float64
	at     time.Time
}

func newFleetFlightGuard(cfg FleetFlightConfig) *fleetFlightGuard {
	rate := cfg.PeerRate
	if rate <= 0 {
		rate = DefaultFleetFlightPeerRate
	}
	return &fleetFlightGuard{
		sourceCheckOff: cfg.SourceCheckOff,
		rate:           float64(rate),
		now:            time.Now,
		buckets:        map[string]*fleetBucket{},
		lastLog:        map[string]time.Time{},
	}
}

// allow takes one request of the source's budget.
func (g *fleetFlightGuard) allow(source string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	b, ok := g.buckets[source]
	if !ok {
		if len(g.buckets) >= fleetFlightMaxSources {
			// Pod churn must not push a new peer into the shared bucket: a source idle for fleetFlightIdleEvict is
			// back at its ceiling, so dropping it changes no budget.
			for name, idle := range g.buckets {
				if now.Sub(idle.at) >= fleetFlightIdleEvict {
					delete(g.buckets, name)
				}
			}
		}
		if len(g.buckets) >= fleetFlightMaxSources {
			source = "other"
			b = g.buckets[source]
		}
		if b == nil {
			b = &fleetBucket{tokens: 2 * g.rate, at: now}
			g.buckets[source] = b
		}
	}
	b.tokens += now.Sub(b.at).Seconds() * g.rate
	if ceiling := 2 * g.rate; b.tokens > ceiling {
		b.tokens = ceiling
	}
	b.at = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

// shouldLog reports whether a refusal of this reason may be logged now (one line per reason every few seconds).
func (g *fleetFlightGuard) shouldLog(reason string) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	now := g.now()
	if last, ok := g.lastLog[reason]; ok && now.Sub(last) < fleetFlightRefusalLogEvery {
		return false
	}
	g.lastLog[reason] = now
	return true
}

// fleetFlightMiddleware guards GET /_cache/flight. Unlike the other /_cache/* routes, which trust the peer token (or,
// opted in, the address allowlist) with cached answers, this route runs queries, so it needs the token itself:
// without -peer-auth-token the route is refused even with -peer-insecure-ip-allowlist=true. With the token it also
// needs the source address in the discovered peer set (-fleet-flight-source-check, on by default) and keeps one
// source to -fleet-flight-peer-rate requests per second. Every refusal is a status with no body.
func (p *Proxy) fleetFlightMiddleware(next http.Handler) http.Handler {
	g := p.fleetFlight.guard
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if p.peerAuthToken == "" {
			p.refuseFleetFlight(w, r, http.StatusUnauthorized, "no_token")
			return
		}
		// Digests of equal length are compared in constant time, so neither the token nor its length is timed.
		got, want := sha256.Sum256([]byte(r.Header.Get("X-Peer-Token"))), sha256.Sum256([]byte(p.peerAuthToken))
		if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			p.refuseFleetFlight(w, r, http.StatusUnauthorized, "token")
			return
		}
		host := hostOnly(r.RemoteAddr)
		if !g.sourceCheckOff && !p.peerCache.HasPeerSource(host) {
			p.refuseFleetFlight(w, r, http.StatusForbidden, "source")
			return
		}
		if !g.allow(host) {
			if p.log != nil && g.shouldLog("rate") {
				p.log.Warn("fleet flight: a peer sent more requests than -fleet-flight-peer-rate; they are answered by the peer itself", "peer", host)
			}
			fleetReply(w, fleetFlightBusy)
			return
		}
		if p.log != nil {
			p.log.Debug("fleet flight request from a peer", "peer", host, "endpoint", r.Header.Get(fleetFlightRouteHeader))
		}
		next.ServeHTTP(w, r)
	})
}

// refuseFleetFlight answers a request the owner will not serve: a peer protocol refusal with a status and no body (the
// asking replica answers the request with its own call), and a warning line per reason every few seconds.
func (p *Proxy) refuseFleetFlight(w http.ResponseWriter, r *http.Request, status int, reason string) {
	if p.log != nil && p.fleetFlight.guard.shouldLog(reason) {
		p.log.Warn("fleet flight request refused", "reason", reason, "peer", hostOnly(r.RemoteAddr))
	}
	w.WriteHeader(status)
}

// fleetPeerRoute is the route label of a request count: a peer's fleet flight request that an owner runs for its
// peer is counted under the route of the peer endpoint, not under the client route, so the client request counters
// and their rates are the clients' own.
func fleetPeerRoute(ctx context.Context, route string) string {
	if fleetServeFrom(ctx) != nil {
		return fleetFlightPath
	}
	return route
}
