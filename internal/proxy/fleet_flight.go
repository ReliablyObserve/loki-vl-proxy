package proxy

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/clientprofile"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
)

// The fleet single flight for cold keys (registry behaviour peer-cache-fleet-single-flight).
//
// Replicas that receive the same query at the same moment (the HA copies of one alert rule evaluation, which
// Grafana sends from every instance at the same instant) compute the same response key; the request flight
// (error_flights.go) joins them on one replica, but each other replica that received a copy made its own VictoriaLogs
// call, and the peer cache could not help: every replica asks before any has stored the answer.
//
// So a replica whose request leads its own flight for a query or query_range key that no cache tier holds asks the
// key's owner in the peer ring first: GET /_cache/flight on the peers' own route, behind the peers' token. The owner
// runs the request through its own route (tenant, validation, its response cache and request flight), so a peer's
// request joins the owner's flight for the same key, leads it, or reads the owner's cache. It accepts as soon as it
// computed the request's response key and found it equal to the asking replica's (a digest of the key, the build,
// the VictoriaLogs gate set and the routing scope), and then sends the value its response cache holds for the key
// once the flight ends. The asking replica stores it in its own tiers as a local answer is stored, and serves it as a
// cache hit is served.
//
// The asking replica answers the request with its own call when the owner is down (refused, or its peer breaker is
// open), does not accept within -fleet-flight-owner-timeout, is busy (-fleet-flight-max-joiners peers' requests
// already), stops answering after it accepted (its connection broke, or no heartbeat for fleetFlightIdleBeats beats),
// computes another key, or has no answer to share. A failure is shared only when the owner's error layer recorded it
// in a class a local follower of its flight is handed (a backend failure, a failure read from the data, a VictoriaLogs
// refusal, a request the query alone decides): the asking replica answers it and holds it for its class as its own;
// the owner's own cancellation, timeout, queue or defect is never shared. A request that carries a user's forwarded credentials, a request the owner
// receives from a peer, and a request already decided never ask; an owner never forwards again.

const (
	// fleetFlightPath is the owner's route.
	fleetFlightPath = "/_cache/flight"
	// fleetFlightKeyVersion versions the key digest: bump it when what the owner's answer depends on changes.
	fleetFlightKeyVersion = "fleet-flight:v1\x00"

	fleetFlightRouteHeader  = "X-Loki-VL-Flight-Route"  // query or query_range
	fleetFlightKeyHeader    = "X-Loki-VL-Flight-Key"    // the asking replica's key digest
	fleetFlightBudgetHeader = "X-Loki-VL-Flight-Budget" // milliseconds left before the request's deadline
	fleetFlightStateHeader  = "X-Loki-VL-Flight"        // the owner's reply: accepted, busy or unserved

	fleetFlightAccepted = "accepted"
	fleetFlightBusy     = "busy"
	fleetFlightUnserved = "unserved"

	// DefaultFleetFlightOwnerTimeout is -fleet-flight-owner-timeout: how long a replica waits for the owner to
	// accept (connect and send its acceptance), not for the answer.
	DefaultFleetFlightOwnerTimeout = 200 * time.Millisecond
	// DefaultFleetFlightMaxJoiners is -fleet-flight-max-joiners: the peers' requests one owner serves at once.
	DefaultFleetFlightMaxJoiners = 256

	// fleetFlightHeartbeat is how often an owner that accepted writes a heartbeat until its answer is ready;
	// fleetFlightIdleBeats missed beats (plus the owner timeout) end the wait.
	fleetFlightHeartbeat = time.Second
	fleetFlightIdleBeats = 3
)

// fleetFlightRoutes are the routes a fleet flight serves, by endpoint.
var fleetFlightRoutes = map[string]string{
	"query":       "/loki/api/v1/query",
	"query_range": "/loki/api/v1/query_range",
}

// fleetFailureHeaders are the owner's failure headers an asking replica copies to its client (besides the content type
// the failure's status sets).
var fleetFailureHeaders = canonicalSet(map[string]bool{"Retry-After": true, "Cache-Control": true})

// fleetFlightMaxWait is the longest an asking replica waits for an owner's answer whatever the heartbeats say or the
// request's deadline (a request without a deadline waits no longer than this).
const fleetFlightMaxWait = 10 * time.Minute

// fleetFlightDropHeaders are the client headers a forward never carries: credentials, hop-by-hop framing, the
// encoding (the owner's reply has its own) and the peers' own marks.
var fleetFlightDropHeaders = canonicalSet(map[string]bool{
	"Authorization": true, "Proxy-Authorization": true, "Cookie": true, "X-Peer-Token": true,
	"Connection": true, "Keep-Alive": true, "Transfer-Encoding": true, "Te": true, "Trailer": true, "Upgrade": true,
	"Accept-Encoding": true, "Content-Length": true, "Content-Type": true,
	patternsForwardedHeader: true, patternsForwardBudgetHeader: true,
	fleetFlightRouteHeader: true, fleetFlightKeyHeader: true, fleetFlightBudgetHeader: true, fleetFlightStateHeader: true,
})

// FleetFlightConfig configures the fleet single flight.
type FleetFlightConfig struct {
	// Disabled makes every replica answer its cold keys with its own call (the default: -fleet-flight is off).
	Disabled bool
	// OwnerTimeout bounds the wait for the owner to accept; 0 uses DefaultFleetFlightOwnerTimeout.
	OwnerTimeout time.Duration
	// MaxJoiners bounds the peers' requests one owner serves at once; 0 uses DefaultFleetFlightMaxJoiners.
	MaxJoiners int
	// SourceCheckOff turns off the owner's check that a request's source address is in the discovered peer set
	// (-fleet-flight-source-check=false), for a deployment whose mesh or load balancer rewrites the source.
	SourceCheckOff bool
	// PeerRate is the requests per second one source may send to the owner; 0 uses DefaultFleetFlightPeerRate.
	PeerRate int
	// MaxConcurrent is the proxy's -max-concurrent: the owner serves at most half of it peers' requests at once, so an
	// alert burst from the fleet cannot take the whole backend budget; 0 (unlimited) bounds nothing.
	MaxConcurrent int
}

// fleetFlight is the proxy's fleet single flight state.
type fleetFlight struct {
	on           bool
	ownerTimeout time.Duration
	heartbeat    time.Duration
	joiners      chan struct{}
	guard        *fleetFlightGuard
	client       *http.Client
	// handlers are the owner's route chains by endpoint (fleetOwnerHandler), set when the routes are registered.
	handlers map[string]http.Handler
}

func newFleetFlight(cfg FleetFlightConfig) fleetFlight {
	timeout := cfg.OwnerTimeout
	if timeout <= 0 {
		timeout = DefaultFleetFlightOwnerTimeout
	}
	joiners := cfg.MaxJoiners
	if joiners <= 0 {
		joiners = DefaultFleetFlightMaxJoiners
	}
	if half := cfg.MaxConcurrent / 2; cfg.MaxConcurrent > 0 && joiners > half {
		joiners = max(half, 1)
	}
	transport := &http.Transport{
		Proxy:                 nil,
		DialContext:           (&net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}).DialContext,
		ResponseHeaderTimeout: timeout,
		MaxIdleConnsPerHost:   64,
		IdleConnTimeout:       90 * time.Second,
		DisableCompression:    true,
	}
	return fleetFlight{on: !cfg.Disabled, ownerTimeout: timeout, heartbeat: fleetFlightHeartbeat, joiners: make(chan struct{}, joiners), guard: newFleetFlightGuard(cfg), client: &http.Client{Transport: transport}}
}

// fleetDecidedKey marks a peer's request on the owner: it never asks another replica. A request that runs its own miss
// needs no mark: its nested response cache layers (the step layer's) and re-entries run under compatCacheMiss's
// context (compatCacheActiveCtxKey), and never ask either.
type fleetDecidedKey struct{}

// fleetServeKey carries the owner's state of a peer's request (fleetServe).
type fleetServeKey struct{}

func fleetServeFrom(ctx context.Context) *fleetServe {
	fs, _ := ctx.Value(fleetServeKey{}).(*fleetServe)
	return fs
}

// fleetFlightDigest names a response key across the fleet: the key with the build, the VictoriaLogs gate set and the
// routing scope it is answered under, so two replicas share an answer only when they would compute it alike. Never
// a per-process counter.
func (p *Proxy) fleetFlightDigest(cacheKey string) string {
	var room [512]byte
	in := append(room[:0], fleetFlightKeyVersion...)
	in = append(append(in, p.buildVersion...), 0)
	in = append(append(in, p.caps.Backend().Digest()...), 0)
	in = append(append(in, p.routingScope()...), 0)
	in = append(in, cacheKey...)
	sum := sha256.Sum256(in)
	return hex.EncodeToString(sum[:])
}

// fleetFlightLead runs the response cache miss of a request that leads its replica's flight: it asks the key's owner
// for the answer and, when the owner gives one, stores it as a local answer is stored and serves it. It reports
// whether the request was answered; otherwise r is the request to answer locally (marked as decided).
func (p *Proxy) fleetFlightLead(endpoint, route string, w http.ResponseWriter, r *http.Request, cacheKey, sharedKey string, ttl time.Duration, lead *flightLead, start time.Time) (bool, *http.Request) {
	ctx := r.Context()
	if fs := fleetServeFrom(ctx); fs != nil {
		// A peer's request leads this owner's flight: the VictoriaLogs call runs here, once for the fleet.
		fs.lead()
		return false, r
	}
	ff := &p.fleetFlight
	if !ff.on || p.peerCache == nil || r.Method != http.MethodGet || ctx.Value(fleetDecidedKey{}) != nil || ctx.Value(compatCacheActiveCtxKey{}) != nil {
		return false, r // no peers, or a peer's request, or a nested layer of a miss already answered here
	}
	if _, ok := fleetFlightRoutes[endpoint]; !ok {
		return false, r
	}
	// A request read with a user's forwarded credentials keeps its answer, and the credentials, on this replica, as
	// the peer cache does (peerPushAllowed).
	if !peerPushAllowed(cacheKey) || credentialScopeMark(p.fingerprintFromCtx(ctx, r)) != "" {
		return false, r
	}
	// The key's place on the ring is the response key's (every replica computes it alike); whether the owner answers
	// it is decided by the digest it checks. A replica that owns the key leads the fleet's flight itself, and pays
	// nothing more for it.
	if p.peerCache.IsOwner(cacheKey) {
		return false, r
	}
	replicas := p.peerCache.Replicas(cacheKey)
	if len(replicas) == 0 || replicas[0] == p.peerCache.SelfAddr() {
		return false, r
	}
	owner := replicas[0]
	digest := p.fleetFlightDigest(cacheKey)
	asked := time.Now()
	if !p.peerCache.FlightAllowed(owner) {
		p.fleetFlightFallback(ctx, metrics.FleetFlightOwnerDown, asked)
		return false, r
	}
	a, reason, err := p.askFleetOwner(r, endpoint, owner, digest, p.compatCaptureLimit(sharedKey))
	if err != nil {
		if ctx.Err() == nil {
			p.fleetFlightFallback(ctx, reason, asked)
		}
		return false, r
	}
	waited := time.Since(asked)
	p.metrics.RecordFleetFlightOwnerWait(waited)
	p.observeInternalOperation(ctx, "fleet_flight", "answered", waited)
	if a.failure != nil {
		p.serveFleetFailure(endpoint, route, w, r, a.failure, lead, start)
		return true, r
	}
	if a.ttl > ttl {
		a.ttl = ttl // never kept longer than this replica keeps its own answer for the key
	}
	// Stored as a local answer is: in the response cache with the owner's remaining TTL, and in the primary cache
	// under the shared key (disk and peers, as today); the build work is the owner's.
	// Unstamped, as a copy read from a peer: its age is read from the TTL left (the owner's age), so the near-now
	// freshness rule serves it no longer than the owner's own copy.
	p.compatCache.SetShadowWithTTL(cacheKey, a.value, a.ttl)
	p.storeCompatSharedReply(sharedKey, a.value, a.ttl)
	p.storeCompatOversizedReply(sharedKey, cacheKey, a.value, a.ttl)
	recordFlowCacheStore(ctx, cacheKey, len(a.value))
	p.noteBuilt(a.work, cacheKey, sharedKey)
	lead.markStored()
	p.noteFleetAnswer(ctx, a)
	p.writeCompatValue(endpoint, w, r, cacheKey, a.value, a.ttl)
	elapsed := time.Since(start)
	p.metrics.RecordRequestWithRoute(endpoint, route, http.StatusOK, elapsed)
	p.queryTracker.Record(endpoint, r.FormValue("query"), elapsed, false)
	p.metrics.RecordFleetFlightRole(metrics.FleetFlightJoinerLocal, int64(lead.f.Joined()))
	return true, r
}

// fleetFlightFallback counts a request answered with its own call after asking its key's owner.
func (p *Proxy) fleetFlightFallback(ctx context.Context, reason metrics.FleetFlightFallback, asked time.Time) {
	p.metrics.RecordFleetFlightFallback(reason)
	p.observeInternalOperation(ctx, "fleet_flight", reason.String(), time.Since(asked))
}

// noteFleetAnswer counts the owner's answer as the request's reuse: no VictoriaLogs call of its own, the owner's
// build work as received (shared_fleet).
func (p *Proxy) noteFleetAnswer(ctx context.Context, a fleetAnswer) {
	rt := getRequestTelemetry(ctx)
	if rt == nil {
		return
	}
	rt.mu.Lock()
	rt.reuse.fleet = true
	if rt.shared == nil {
		rt.shared = &sharedWork{}
	}
	rt.shared.work = rt.shared.work.Add(a.work)
	rt.mu.Unlock()
	if meta, ok := ctx.Value(requestRouteMetaKey).(requestRouteMeta); ok {
		p.metrics.RecordVLReuse(meta.endpoint, meta.route, metrics.ReuseFleetFlight, metrics.ReuseL3Peer, a.work, a.work.Calls > 0)
	}
}

// askFleetOwner asks owner for the answer of r's key. On failure it reports why.
func (p *Proxy) askFleetOwner(r *http.Request, endpoint, owner, digest string, maxValue int) (fleetAnswer, metrics.FleetFlightFallback, error) {
	ctx := r.Context()
	callCtx, cancel := context.WithTimeout(ctx, fleetFlightMaxWait)
	defer cancel()
	// The request as the client sent it (before the keyword and step rewrites), so the owner's route reads it as
	// this replica's did.
	orig := r
	if meta, ok := ctx.Value(requestRouteMetaKey).(requestRouteMeta); ok && meta.req != nil {
		orig = meta.req
	}
	target := url.URL{Scheme: "http", Host: owner, Path: fleetFlightPath, RawQuery: orig.URL.RawQuery}
	req, err := http.NewRequestWithContext(callCtx, http.MethodGet, target.String(), nil)
	if err != nil {
		return fleetAnswer{}, metrics.FleetFlightOwnerDown, err
	}
	p.fleetForwardHeader(req.Header, orig.Header)
	req.Header.Set(fleetFlightRouteHeader, endpoint)
	req.Header.Set(fleetFlightKeyHeader, digest)
	if p.peerAuthToken != "" {
		req.Header.Set("X-Peer-Token", p.peerAuthToken)
	}
	if deadline, ok := ctx.Deadline(); ok {
		req.Header.Set(fleetFlightBudgetHeader, strconv.FormatInt(budgetMillis(time.Until(deadline)), 10))
	}
	resp, err := p.fleetFlight.client.Do(req)
	if err != nil {
		p.peerCache.NoteFlightCall(owner, callCtx, err)
		var netErr net.Error
		if errors.As(err, &netErr) && netErr.Timeout() {
			return fleetAnswer{}, metrics.FleetFlightOwnerTimeout, err
		}
		return fleetAnswer{}, metrics.FleetFlightOwnerDown, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		// The owner refused this replica: not an answer, so no success for the peer breaker (a persistent refusal
		// opens it, and the request is not asked again for its cooldown).
		p.peerCache.NoteFlightCall(owner, callCtx, errFleetRefused)
		return fleetAnswer{}, metrics.FleetFlightRefused, errFleetRefused
	}
	p.peerCache.NoteFlightCall(owner, callCtx, nil)
	if resp.StatusCode != http.StatusOK || resp.Header.Get(fleetFlightStateHeader) != fleetFlightAccepted {
		if resp.Header.Get(fleetFlightStateHeader) == fleetFlightBusy {
			return fleetAnswer{}, metrics.FleetFlightOwnerBusy, errFleetUnshared
		}
		return fleetAnswer{}, metrics.FleetFlightKeyMismatch, errFleetUnshared
	}
	// The owner accepted: it runs or joins the call. A heartbeat comes every fleetFlightHeartbeat until the answer is
	// ready; an owner that stops sending (stopped, frozen, cut off) ends the wait after a few missed beats.
	idle := fleetFlightIdleBeats*p.fleetFlight.heartbeat + p.fleetFlight.ownerTimeout
	watchdog := time.AfterFunc(idle, cancel)
	defer watchdog.Stop()
	a, err := readFleetAnswer(bufio.NewReaderSize(resp.Body, 16<<10), maxValue, func() { watchdog.Reset(idle) })
	switch {
	case err == nil:
		return a, 0, nil
	case errors.Is(err, errFleetUnshared):
		return fleetAnswer{}, metrics.FleetFlightUnshared, err
	case errors.Is(err, errFleetTooLarge):
		return fleetAnswer{}, metrics.FleetFlightTooLarge, err
	}
	return fleetAnswer{}, metrics.FleetFlightOwnerLost, err
}

// fleetForwardHeader copies the client's headers a forward carries into dst: everything the owner's route reads to
// key and answer the request (tenant, the Grafana and client profile headers, trusted identity), never credentials
// or the operator's forwarded credential headers (-forward-headers).
func (p *Proxy) fleetForwardHeader(dst, src http.Header) {
	for name, values := range src {
		canonical := http.CanonicalHeaderKey(name)
		if fleetFlightDropHeaders[canonical] || p.forwardsHeader(canonical) {
			continue
		}
		dst[canonical] = append([]string(nil), values...)
	}
}

// forwardsHeader reports whether name is a header the proxy forwards to VictoriaLogs (-forward-headers).
func (p *Proxy) forwardsHeader(name string) bool {
	for _, h := range p.forwardHeaders {
		if http.CanonicalHeaderKey(h) == name {
			return true
		}
	}
	return false
}

// fleetServe is a peer's request this replica serves as the key's owner (handleFleetFlight).
type fleetServe struct {
	key string // the asking replica's key digest
	out http.ResponseWriter
	rc  *http.ResponseController

	mu       sync.Mutex
	claimed  bool
	accepted bool
	writeErr bool
	// ended: the answer is written (or the request ends): nothing is written to out any more.
	ended     bool
	role      metrics.FleetFlightRole
	rt        *requestTelemetry
	stopBeats chan struct{}
	// window is how long one write to the peer may take (set per write, so a long answer is not cut off by the
	// server's write timeout and a peer that stops reading is let go); cancel ends the owner's work for the peer.
	window time.Duration
	cancel context.CancelFunc

	// What the owner's response cache layer saw, to read the answer back when the flight ends.
	endpoint string
	cacheKey string
	ttl      time.Duration
	req      *http.Request
}

// claim is called by the outer response cache layer of the owner's route with the key it computed: it accepts the
// request when the key is the asking replica's, and reports false (the route stops) otherwise. A nested layer (the
// step layer's) finds the request claimed and leaves it.
func (p *Proxy) fleetClaim(fs *fleetServe, endpoint string, r *http.Request, cacheKey string, ttl time.Duration, cacheable bool) bool {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.claimed {
		return true
	}
	fs.claimed = true
	if !cacheable || ttl <= 0 || p.fleetFlightDigest(cacheKey) != fs.key {
		return false
	}
	fs.endpoint, fs.cacheKey, fs.ttl, fs.req = endpoint, cacheKey, ttl, r
	fs.accepted = true
	fs.out.Header().Set(fleetFlightStateHeader, fleetFlightAccepted)
	fs.out.Header().Set("Content-Type", "application/octet-stream")
	fs.armLocked(0)
	fs.out.WriteHeader(http.StatusOK)
	fs.flushLocked()
	fs.stopBeats = make(chan struct{})
	go fs.beat(fs.stopBeats, p.fleetFlight.heartbeat)
	return true
}

// lead marks the request as the leader of the owner's flight.
func (fs *fleetServe) lead() {
	fs.mu.Lock()
	fs.role = metrics.FleetFlightLeader
	fs.mu.Unlock()
}

// beat writes a heartbeat every period until stop closes.
func (fs *fleetServe) beat(stop chan struct{}, period time.Duration) {
	t := time.NewTicker(period)
	defer t.Stop()
	for {
		select {
		case <-stop:
			return
		case <-t.C:
			fs.mu.Lock()
			if !fs.ended {
				fs.writeLocked([]byte{fleetFrameHeartbeat})
				fs.flushLocked()
			}
			fs.mu.Unlock()
		}
	}
}

// fleetFlightWritePace is the bytes per second a long value's write deadline allows beyond the window.
var fleetFlightWritePace int64 = 256 << 10

// armLocked sets the write deadline of the next write: a few heartbeats, plus a pace for a long value.
func (fs *fleetServe) armLocked(n int) {
	d := fs.window + time.Duration(int64(n)*int64(time.Second)/fleetFlightWritePace)
	_ = fs.rc.SetWriteDeadline(time.Now().Add(d))
}

func (fs *fleetServe) failLocked() {
	fs.writeErr = true // the asking replica went away or stopped reading
	if fs.cancel != nil {
		fs.cancel()
	}
}

func (fs *fleetServe) writeLocked(b []byte) {
	if fs.writeErr || fs.ended {
		return
	}
	fs.armLocked(len(b))
	if _, err := fs.out.Write(b); err != nil {
		fs.failLocked()
	}
}

func (fs *fleetServe) flushLocked() {
	if fs.writeErr || fs.ended {
		return
	}
	fs.armLocked(0)
	if fs.rc.Flush() != nil {
		fs.failLocked()
	}
}

// end stops the heartbeats and every later write to the peer's connection; it runs once the request is answered or
// its handler stopped (a panic included).
func (fs *fleetServe) end() {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.ended {
		return
	}
	fs.ended = true
	if fs.stopBeats != nil {
		close(fs.stopBeats)
	}
}

// fleetFinish writes the answer: the value the response cache holds for the key, or U when there is none to share.
func (p *Proxy) fleetFinish(fs *fleetServe, out *fleetDiscardWriter) {
	fs.mu.Lock()
	if fs.stopBeats != nil {
		close(fs.stopBeats)
		fs.stopBeats = nil
	}
	accepted, role, rt := fs.accepted, fs.role, fs.rt
	fs.mu.Unlock()
	if !accepted {
		return
	}
	var (
		value []byte
		ttl   time.Duration
		found bool
	)
	if fs.req.Context().Err() == nil {
		// The response cache's own entry, under its freshness rule; never a peer's copy (no second round trip on the
		// way back). An answer above the response cache's entry bound is not relayed.
		v, remaining, age, ok := p.compatCache.GetWithAge(fs.cacheKey)
		if ok && !p.compatCacheShouldBypassForFreshness(fs.endpoint, fs.req, fs.ttl, remaining, age) {
			value, ttl, found = v, remaining, true
		}
	}
	if !found || ttl <= 0 {
		failure := p.fleetFailure(fs, out, rt)
		fs.mu.Lock()
		defer fs.mu.Unlock()
		fs.writeLocked(failure)
		fs.flushLocked()
		if failure[0] == fleetFrameFailure && !fs.writeErr {
			p.metrics.RecordFleetFlightRole(role, 1)
		}
		return
	}
	fs.mu.Lock()
	defer fs.mu.Unlock()
	var work metrics.VLWork
	if rt != nil {
		work = rt.buildWork()
	}
	fs.writeLocked(appendFleetValueHead(nil, ttl, work, role, len(value)))
	fs.writeLocked(value)
	fs.flushLocked()
	if !fs.writeErr {
		p.metrics.RecordFleetFlightRole(role, 1)
	}
}

// handleFleetFlight serves a peer's request for the answer of a key this replica owns (GET /_cache/flight, behind
// the peers' authentication): it runs the request through its own route and sends the answer its response cache
// holds when the flight ends.
func (p *Proxy) handleFleetFlight(w http.ResponseWriter, r *http.Request) {
	ff := &p.fleetFlight
	endpoint := r.Header.Get(fleetFlightRouteHeader)
	path, known := fleetFlightRoutes[endpoint]
	h := ff.handlers[endpoint]
	key := r.Header.Get(fleetFlightKeyHeader)
	if r.Method != http.MethodGet || !ff.on || !known || h == nil || len(key) != sha256.Size*2 {
		fleetReply(w, fleetFlightUnserved)
		return
	}
	select {
	case ff.joiners <- struct{}{}:
		defer func() { <-ff.joiners }()
	default:
		fleetReply(w, fleetFlightBusy)
		return
	}
	ctx := r.Context()
	if ms, err := strconv.ParseInt(r.Header.Get(fleetFlightBudgetHeader), 10, 64); err == nil && ms > 0 {
		// The asking replica waits this long at most (its request's deadline): the owner's work for it stops then,
		// unless another request still waits on the flight.
		budget := time.Hour // a peer's budget is its request's deadline, minutes at most
		if ms < int64(budget/time.Millisecond) {
			budget = time.Duration(ms) * time.Millisecond
		}
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	ctx, stop := context.WithCancel(ctx)
	defer stop()
	fs := &fleetServe{key: key, out: w, rc: http.NewResponseController(w), role: metrics.FleetFlightJoinerRemote,
		window: fleetFlightIdleBeats*ff.heartbeat + ff.ownerTimeout, cancel: stop}
	defer fs.end() // no heartbeat or frame after this handler returns, whatever ended it
	ctx = context.WithValue(context.WithValue(ctx, fleetServeKey{}, fs), fleetDecidedKey{}, true)
	inner := r.Clone(ctx)
	inner.URL = &url.URL{Path: path, RawQuery: r.URL.RawQuery}
	inner.RequestURI = inner.URL.RequestURI()
	inner.Form, inner.PostForm = nil, nil
	for name := range inner.Header {
		if fleetFlightDropHeaders[http.CanonicalHeaderKey(name)] || p.forwardsHeader(http.CanonicalHeaderKey(name)) {
			delete(inner.Header, name) // credentials the peer sent are never read by the owner's route
		}
	}
	out := &fleetDiscardWriter{header: http.Header{}}
	h.ServeHTTP(out, inner)
	p.fleetFinish(fs, out)
	fs.mu.Lock()
	accepted := fs.accepted
	fs.mu.Unlock()
	if !accepted {
		fleetReply(w, fleetFlightUnserved)
	}
}

// fleetReply answers a peer's fleet flight request the owner does not serve (busy, or unserved: another key, not a
// query it caches, the flight off): a peer protocol reply, never a client's answer, so no error status. The peer
// answers the request with its own call.
func fleetReply(w http.ResponseWriter, state string) {
	w.Header().Set(fleetFlightStateHeader, state)
	w.WriteHeader(http.StatusNoContent)
}

// fleetDiscardWriter is where the owner's route writes its answer to a peer's request: the answer that is sent
// is the value its response cache holds (fleetFinish).
type fleetDiscardWriter struct {
	header http.Header
	// A failed answer as the owner's error layer wrote it (at most errorFlightMaxAnswerBytes), relayed when its class
	// is one a local follower is handed (fleetFinish).
	code       int
	body       []byte
	overflowed bool
}

func (d *fleetDiscardWriter) Header() http.Header { return d.header }

func (d *fleetDiscardWriter) WriteHeader(code int) {
	if d.code == 0 {
		d.code = code
	}
}

func (d *fleetDiscardWriter) Write(b []byte) (int, error) {
	if d.code == 0 {
		d.code = http.StatusOK
	}
	if d.code >= http.StatusBadRequest && !d.overflowed {
		if len(d.body)+len(b) > errorFlightMaxAnswerBytes {
			d.overflowed, d.body = true, nil
		} else {
			d.body = append(d.body, b...)
		}
	}
	return len(b), nil
}

// fleetOwnerHandler is the chain a peer's request runs through on the owner: the route's own checks, tenant and
// answer layers (routeCore), without the client's rate limit, request log and client metrics (the client is counted
// on the replica that received it), and with its own request telemetry.
func (p *Proxy) fleetOwnerHandler(endpoint, route string, h http.HandlerFunc) http.Handler {
	core := p.routeCore(endpoint, route, h)
	return p.routeGate(endpoint, route, p.tenantMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rt := newRequestTelemetry()
		rt.start = time.Now()
		ctx := context.WithValue(r.Context(), requestTelemetryKey, rt)
		ctx = clientprofile.With(ctx, detectGrafanaClientProfile(r, endpoint, route))
		ctx = withExecutionLimits(ctx, p.requestExecutionLimits(r.Header.Get("X-Scope-OrgID")))
		if fs := fleetServeFrom(ctx); fs != nil {
			fs.mu.Lock()
			fs.rt = rt
			fs.mu.Unlock()
		}
		core(w, r.WithContext(ctx))
	})))
}

// fleetFailure is the frame of an answer the owner's response cache does not keep: the failure its error layer wrote,
// as an F frame, when the request recorded one failure of a class a local follower is handed (heldFailureClass: a
// backend failure, a failure read from the data, a VictoriaLogs refusal, a request the query alone decides);
// otherwise U (the owner's own cancellation, timeout, queue or defect, a failure it was handed by another request
// rather than recorded, a success it does not keep), and the asking replica answers with its own call.
func (p *Proxy) fleetFailure(fs *fleetServe, out *fleetDiscardWriter, rt *requestTelemetry) []byte {
	unshared := []byte{fleetFrameUnshared}
	if rt == nil || out.code < http.StatusBadRequest || out.overflowed || fs.req.Context().Err() != nil {
		return unshared
	}
	ctx := context.WithValue(context.Background(), requestTelemetryKey, rt)
	class, windowFree := heldFailureClass(ctx, out.code, failureReach(fs.endpoint, fs.req))
	if class == cache.ErrorNever {
		return unshared
	}
	rt.mu.Lock()
	need := rt.failure.need
	rt.mu.Unlock()
	return appendFleetFailure(nil, fleetFailureAnswer{status: out.code, class: class, need: need, windowFree: windowFree,
		header: flightHeader(out.header), body: out.body})
}

// serveFleetFailure answers r with the failure the key's owner answered and classified, as a follower of a local
// flight is answered (writeFlightAnswer): the owner's status, body and header, and this request's record of the
// failure, so this replica's flight holds it for its class and hands it to the requests waiting on it. The owner made
// the VictoriaLogs call and pushes a refusal to the peers itself: this replica answers it as one VictoriaLogs did not
// answer here (no push of its own).
func (p *Proxy) serveFleetFailure(endpoint, route string, w http.ResponseWriter, r *http.Request, f *fleetFailureAnswer, lead *flightLead, start time.Time) {
	if rt := getRequestTelemetry(r.Context()); rt != nil {
		rt.mu.Lock()
		rt.failure = flightFailure{status: f.status, class: f.class, need: f.need, windowFree: f.windowFree, count: 1}
		if f.class == cache.ErrorRefusal {
			rt.predictedRefusal = true
		}
		rt.reuse.fleet = true
		rt.mu.Unlock()
	}
	// Only the headers an error answer carries are copied from the owner's failure: a peer's header never reaches a
	// client unless it is on this list.
	h := w.Header()
	for name, values := range flightHeader(f.header) {
		if fleetFailureHeaders[http.CanonicalHeaderKey(name)] {
			h[name] = values
		}
	}
	setReplayContentType(w, f.status)
	w.WriteHeader(f.status)
	_, _ = w.Write(f.body)
	lead.observe(f.status, f.body, false, false)
	p.metrics.RecordRequestWithRoute(endpoint, route, f.status, time.Since(start))
}
