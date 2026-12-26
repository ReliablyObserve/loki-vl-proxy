package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// statePeers is proxies that are each other's peers, each serving its routes, with a pattern state on the same
// fake VictoriaLogs.
type statePeers struct {
	proxies []*Proxy
	addrs   []string
	servers []*http.Server
	// frozen[i] makes peer i accept requests and never answer, as a paused container does.
	frozen []atomic.Bool
	// forwarded[i] counts the /patterns requests peers forwarded to peer i; slowForward[i] makes peer i answer
	// its presence checks and hold every forwarded /patterns request until the forwarder gives up (an
	// over-capacity owner).
	forwarded   []atomic.Int32
	slowForward []atomic.Bool
}

// newStatePeers starts n peers; peerTimeout, when given, is their peer request timeout.
func newStatePeers(t *testing.T, vl *fakeStateVL, now *time.Time, n int, peerTimeout ...time.Duration) *statePeers {
	t.Helper()
	return newStatePeersWith(t, vl, now, n, func(cfg *cache.PeerConfig) {
		if len(peerTimeout) > 0 {
			cfg.Timeout = peerTimeout[0]
		}
	})
}

// newStatePeersWith starts n peers whose peer configuration configure sets further.
func newStatePeersWith(t *testing.T, vl *fakeStateVL, now *time.Time, n int, configure func(*cache.PeerConfig)) *statePeers {
	t.Helper()
	backend := vl.server(t)
	listeners := make([]net.Listener, n)
	sp := &statePeers{frozen: make([]atomic.Bool, n), forwarded: make([]atomic.Int32, n), slowForward: make([]atomic.Bool, n)}
	for i := range listeners {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = l
		sp.addrs = append(sp.addrs, l.Addr().String())
	}
	for i, l := range listeners {
		cfg := cache.PeerConfig{SelfAddr: sp.addrs[i], DiscoveryType: "static", StaticPeers: strings.Join(sp.addrs, ","), AuthToken: "peer-secret", ReplicationFactor: 2}
		configure(&cfg)
		pc := cache.NewPeerCache(cfg)
		t.Cleanup(pc.Close)
		p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error", PeerCache: pc, PeerAuthToken: "peer-secret", PatternsCounts: true})
		if err != nil {
			t.Fatal(err)
		}
		p.patternsExactMaxLines = 100_000
		p.patternState = newPatternStateStore(1<<30, DefaultPatternsStateStreamIdle)
		p.patternState.now = func() time.Time { return *now }
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		frozen, forwarded, slow := &sp.frozen[i], &sp.forwarded[i], &sp.slowForward[i]
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if frozen.Load() {
				<-r.Context().Done() // the caller gives up, or the server closes
				return
			}
			if r.URL.Path == "/loki/api/v1/patterns" && r.Header.Get(patternsForwardedHeader) != "" {
				forwarded.Add(1)
				if slow.Load() {
					<-r.Context().Done()
					return
				}
			}
			mux.ServeHTTP(w, r)
		})}
		go func() { _ = srv.Serve(l) }()
		t.Cleanup(func() { _ = srv.Close() })
		sp.proxies = append(sp.proxies, p)
		sp.servers = append(sp.servers, srv)
	}
	return sp
}

// patternsVia asks one peer for a selector's patterns over HTTP, as a client does.
func (sp *statePeers) patternsVia(t *testing.T, i int, org, query string, start, end time.Time) string {
	t.Helper()
	q := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	target := url.URL{Scheme: "http", Host: sp.addrs[i], Path: "/loki/api/v1/patterns", RawQuery: q.Encode()}
	req, _ := http.NewRequest(http.MethodGet, target.String(), nil)
	req.Header.Set("X-Scope-OrgID", org)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var body patternsResponse
	if resp.StatusCode != http.StatusOK || json.NewDecoder(resp.Body).Decode(&body) != nil {
		t.Fatalf("peer %d: status %d", i, resp.StatusCode)
	}
	encoded, _ := json.Marshal(body.Data)
	return string(encoded)
}

// Every peer answers a selector from the one peer that holds its pattern state, the key's owner: the same
// patterns and samples on every peer, the selector's lines read from VictoriaLogs once.
//
// conformance: peer-cache-patterns, patterns-loki-mining, loki_api_v1_patterns
func TestPatternStateIsHeldByOnePeer(t *testing.T) {
	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)...)
	now := stateNow
	sp := newStatePeers(t, vl, &now, 3)
	var answers []string
	for i := range sp.proxies {
		answers = append(answers, sp.patternsVia(t, i, "0", `{app="api"}`, now.Add(-time.Hour), now))
	}
	for i, a := range answers[1:] {
		if a != answers[0] || !strings.Contains(a, "shipped to berlin") {
			t.Fatalf("peer %d answers\n %s\npeer 0\n %s", i+1, a, answers[0])
		}
	}
	if vl.counts != 2 || len(vl.lineRanges) != 1 {
		t.Fatalf("the selector's lines were read %d times (%d counts): want once and counted once (the retention and the range), by its owner", len(vl.lineRanges), vl.counts)
	}
}

// A forward mark without the peers' token is a client's header: it does not make a peer answer as the owner.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternsForwardMarkNeedsThePeerToken(t *testing.T) {
	p := &Proxy{peerAuthToken: "peer-secret"}
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns", nil)
	r.Header.Set(patternsForwardedHeader, "1")
	if p.patternsForwardedToUs(r) {
		t.Fatal("a forward mark without the token was honoured")
	}
	r.Header.Set("X-Peer-Token", "wrong")
	if p.patternsForwardedToUs(r) {
		t.Fatal("a forward mark with a wrong token was honoured")
	}
	r.Header.Set("X-Peer-Token", "peer-secret")
	if !p.patternsForwardedToUs(r) {
		t.Fatal("a forward with the peers' token was not honoured")
	}
}

// With the selector's owner and replica down, a peer answers from its own state rather than failing.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternsAnsweredLocallyWhenTheOwnersAreDown(t *testing.T) {
	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)...)
	now := stateNow
	sp := newStatePeers(t, vl, &now, 3)
	scope, _ := sp.proxies[0].patternScope(sp.proxies[0].labelTranslator, `{app="api"}`, "1", "2", "")
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Scope-OrgID", "0")
	replicas := sp.proxies[0].peerCache.Replicas(sp.proxies[0].patternStateKey(req, scope))
	survivor := -1
	for i, addr := range sp.addrs {
		if addr == replicas[0] || addr == replicas[1] {
			_ = sp.servers[i].Close()
		} else {
			survivor = i
		}
	}
	if got := sp.patternsVia(t, survivor, "0", `{app="api"}`, now.Add(-time.Hour), now); !strings.Contains(got, "shipped to berlin") {
		t.Fatalf("survivor answered %s", got)
	}
}

// A state owner that accepts connections and never answers (a frozen container) costs a /patterns request at
// most the peer timeout: the peer skips it after a presence check and asks the replica, instead of waiting
// -patterns-owner-forward-timeout on the forward.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternsSkipAFrozenOwnerWithinThePeerTimeout(t *testing.T) {
	const peerTimeout = 300 * time.Millisecond
	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)...)
	now := stateNow
	sp := newStatePeers(t, vl, &now, 3, peerTimeout)
	scope, _ := sp.proxies[0].patternScope(sp.proxies[0].labelTranslator, `{app="api"}`, "1", "2", "")
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Scope-OrgID", "0")
	replicas := sp.proxies[0].peerCache.Replicas(sp.proxies[0].patternStateKey(req, scope))
	owner, asker := -1, -1
	for i, addr := range sp.addrs {
		switch {
		case addr == replicas[0]:
			owner = i
		case addr != replicas[1]:
			asker = i
		}
	}
	// The owner keeps accepting requests and never answers.
	sp.frozen[owner].Store(true)
	started := time.Now()
	got := sp.patternsVia(t, asker, "0", `{app="api"}`, now.Add(-time.Hour), now)
	if elapsed := time.Since(started); elapsed > 3*peerTimeout {
		t.Fatalf("a frozen owner cost %s, want at most about the peer timeout (%s)", elapsed, peerTimeout)
	}
	if !strings.Contains(got, "shipped to berlin") {
		t.Fatalf("answered %s", got)
	}
}

// Tenants never share a pattern state key, so no peer answers one tenant from another's state.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternStateKeysKeepTenantsApart(t *testing.T) {
	vl := &fakeStateVL{}
	now := stateNow
	sp := newStatePeers(t, vl, &now, 1)
	p := sp.proxies[0]
	scope, _ := p.patternScope(p.labelTranslator, `{app="api"}`, "1", "2", "")
	a := httptest.NewRequest(http.MethodGet, "/", nil)
	a.Header.Set("X-Scope-OrgID", "team-a")
	b := httptest.NewRequest(http.MethodGet, "/", nil)
	b.Header.Set("X-Scope-OrgID", "team-b")
	if p.patternStateKey(a, scope) == p.patternStateKey(b, scope) {
		t.Fatal("two tenants share a pattern state key")
	}
}

// A peer that forwards a selector to its owner keeps no empty answer: the owner may answer empty only because the
// lines have not reached VictoriaLogs yet (a range ending after now is counted on every request, never held in a
// state), so the next request asks the owner again, which counts again, and the patterns appear with the lines.
// Before, the forwarding peer cached the owner's empty answer as read and served it for the cache's retention
// (seen in the stack when the pattern-state key's owner moved to another peer).
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternsForwardedEmptyAnswerIsAskedAgain(t *testing.T) {
	vl := &fakeStateVL{}
	now := stateNow
	sp := newStatePeers(t, vl, &now, 3)
	start, end := now.Add(-time.Hour), now.Add(time.Hour) // a range ending after now, as Grafana and the e2e ask
	for i := range sp.proxies {
		if got := sp.patternsVia(t, i, "0", `{app="late"}`, start, end); got != "[]" {
			t.Fatalf("peer %d answers %s before any line", i, got)
		}
	}
	countsBefore := vl.counts
	vl.add(stateLines("late/a", "info", "order %d shipped to berlin", now.Add(-5*time.Minute), 60)...)
	for i := range sp.proxies {
		got := sp.patternsVia(t, i, "0", `{app="late"}`, start, end)
		if !strings.Contains(got, "shipped to berlin") {
			t.Fatalf("peer %d still answers %s once the lines arrived: an empty answer was kept", i, got)
		}
	}
	if vl.counts == countsBefore {
		t.Fatal("no request counted the lines again once they arrived")
	}
}

// roles finds, for a selector of tenant "0", the peers holding its pattern state (the key's owner, then its
// replica) and one that holds neither.
func (sp *statePeers) roles(t *testing.T, query string) (owner, replica, asker int) {
	t.Helper()
	scope, _ := sp.proxies[0].patternScope(sp.proxies[0].labelTranslator, query, "1", "2", "")
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Scope-OrgID", "0")
	replicas := sp.proxies[0].peerCache.Replicas(sp.proxies[0].patternStateKey(req, scope))
	owner, replica, asker = -1, -1, -1
	for i, addr := range sp.addrs {
		switch addr {
		case replicas[0]:
			owner = i
		case replicas[1]:
			replica = i
		default:
			asker = i
		}
	}
	if owner < 0 || replica < 0 || asker < 0 {
		t.Fatalf("roles not found: owner %d replica %d asker %d", owner, replica, asker)
	}
	return owner, replica, asker
}

// patternsOverCap leaves the peers without a state for a selector with more than 50 lines over the retention: no
// background build either, as when its lines exceed -patterns-state-max-build-lines.
func patternsOverCap(sp *statePeers) {
	for _, p := range sp.proxies {
		p.patternsExactMaxLines = 50
		p.patternState.maxBuildLines = 0
	}
}

// An owner whose state cannot answer a forwarded request (more lines than it builds a state from) replies so at
// once, with its count of the range's lines; the forwarding peer answers from the range's own counts without
// counting the lines again or building a state, so the fleet reads VictoriaLogs exactly as one proxy does and
// answers the same patterns. Before, the owner answered the request itself while the peer waited on it, up to 30 s
// per peer, the owner first and then its replica.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternsOwnerWithoutStateRepliesAtOnce(t *testing.T) {
	rows := stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)
	// Only the retention exceeds the background cap. Both counts are
	// required, so neither the fleet nor the single proxy can stop one early.
	rows = append(rows, stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-2*time.Hour), 1)...)
	configure := func(sp *statePeers) {
		for _, p := range sp.proxies {
			p.patternsExactMaxLines = 50
			p.patternState.maxBuildLines = 200
		}
	}
	now := stateNow
	single := &fakeStateVL{}
	single.add(rows...)
	one := newStatePeers(t, single, &now, 1)
	configure(one)
	want := one.patternsVia(t, 0, "0", `{app="api"}`, now.Add(-time.Hour), now)
	if !strings.Contains(want, "shipped to berlin") {
		t.Fatalf("one proxy answers %s", want)
	}

	vl := &fakeStateVL{}
	vl.add(rows...)
	sp := newStatePeers(t, vl, &now, 3)
	configure(sp)
	owner, replica, asker := sp.roles(t, `{app="api"}`)
	if got := sp.patternsVia(t, asker, "0", `{app="api"}`, now.Add(-time.Hour), now); got != want {
		t.Fatalf("the fleet answers\n %s\none proxy\n %s", got, want)
	}
	if sp.forwarded[owner].Load() != 1 || sp.forwarded[replica].Load() != 0 {
		t.Fatalf("forwards: owner %d, replica %d; want the owner once", sp.forwarded[owner].Load(), sp.forwarded[replica].Load())
	}
	if n := internalOperationCount(sp.proxies[asker], "patterns_owner", "no_state"); n != 1 {
		t.Fatalf("the asker heard the owner's no-state reply %v times, want 1", n)
	}
	if vl.counts != single.counts || vl.countsCalls != single.countsCalls || len(vl.lineRanges) != len(single.lineRanges) {
		t.Fatalf("the fleet read VictoriaLogs with %d counts, %d counts-flow and %d line reads; one proxy %d, %d and %d",
			vl.counts, vl.countsCalls, len(vl.lineRanges), single.counts, single.countsCalls, len(single.lineRanges))
	}
	if n := internalOperationCount(sp.proxies[asker], "patterns_state", "over_cap"); n != 0 {
		t.Fatalf("the asker counted the selector's retention for a state of its own (%v)", n)
	}
}

// An owner that answers its presence checks but not the forwarded request (over capacity) costs a request one
// forward bounded by -patterns-owner-forward-timeout; the replica is not asked after it, and the request is
// answered locally. Before, the peer waited 30 s on the owner and then up to 30 s on the replica.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternsSlowOwnerCostsOneBoundedForward(t *testing.T) {
	const budget = 300 * time.Millisecond
	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)...)
	now := stateNow
	sp := newStatePeers(t, vl, &now, 3)
	owner, replica, asker := sp.roles(t, `{app="api"}`)
	sp.slowForward[owner].Store(true)
	sp.proxies[asker].patternsOwnerForwardTimeout = budget
	started := time.Now()
	got := sp.patternsVia(t, asker, "0", `{app="api"}`, now.Add(-time.Hour), now)
	if elapsed := time.Since(started); elapsed > 5*budget {
		t.Fatalf("a slow owner cost %s, want about the forward budget (%s)", elapsed, budget)
	}
	if !strings.Contains(got, "shipped to berlin") {
		t.Fatalf("answered %s", got)
	}
	if sp.forwarded[owner].Load() != 1 || sp.forwarded[replica].Load() != 0 {
		t.Fatalf("forwards: owner %d, replica %d; want one, to the owner", sp.forwarded[owner].Load(), sp.forwarded[replica].Load())
	}
	if n := internalOperationCount(sp.proxies[asker], "patterns_owner", "peer_failed"); n != 1 {
		t.Fatalf("peer_failed %v, want 1", n)
	}
}

// The forward waits -patterns-owner-forward-timeout, or the request's deadline less the margin when that is
// sooner; with nothing left it is skipped and the request answered locally at once.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternsForwardBudget(t *testing.T) {
	p := &Proxy{}
	if got, ok := p.patternsForwardBudget(context.Background()); !ok || got != DefaultPatternsOwnerForwardTimeout {
		t.Fatalf("no deadline, no setting: %s %v", got, ok)
	}
	p.patternsOwnerForwardTimeout, p.patternsOwnerForwardMargin = 5*time.Second, 2*time.Second
	if got, ok := p.patternsForwardBudget(context.Background()); !ok || got != 5*time.Second {
		t.Fatalf("no deadline: %s %v", got, ok)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()
	if got, ok := p.patternsForwardBudget(ctx); !ok || got > 2*time.Second || got < time.Second {
		t.Fatalf("4s deadline, 2s margin: %s %v, want about 2s", got, ok)
	}
	short, cancelShort := context.WithTimeout(context.Background(), time.Second)
	defer cancelShort()
	if got, ok := p.patternsForwardBudget(short); ok {
		t.Fatalf("1s deadline, 2s margin: forwarded with %s", got)
	}

	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)...)
	now := stateNow
	sp := newStatePeers(t, vl, &now, 3)
	owner, _, asker := sp.roles(t, `{app="api"}`)
	ap := sp.proxies[asker]
	ap.patternsOwnerForwardMargin = 2 * time.Second
	scope, _ := ap.patternScope(ap.labelTranslator, `{app="api"}`, "1", "2", "")
	req := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns", nil).WithContext(short)
	req.Header.Set("X-Scope-OrgID", "0")
	if got := ap.patternsFromOwner(req, scope); got.answered || got.noState {
		t.Fatalf("answered %+v without a budget", got)
	}
	if sp.forwarded[owner].Load() != 0 || internalOperationCount(ap, "patterns_owner", "no_budget") != 1 {
		t.Fatalf("forwarded %d times without a budget", sp.forwarded[owner].Load())
	}
}

// The owner stops its work for a forwarded request when the forwarding peer stops waiting (the budget it sent),
// and answers with the no-state reply only a forward that carries one: a client's headers, or a peer of an earlier
// release, change nothing.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternsForwardBudgetNeedsThePeerToken(t *testing.T) {
	p := &Proxy{peerAuthToken: "peer-secret"}
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/patterns", nil)
	r.Header.Set(patternsForwardedHeader, "1")
	r.Header.Set(patternsForwardBudgetHeader, "500")
	for _, token := range []string{"", "wrong"} {
		r.Header.Set("X-Peer-Token", token)
		got, cancel := p.withPatternsForwardDeadline(r)
		if _, ok := got.Context().Deadline(); ok || p.patternsNoStateAsked(r) || p.patternsForwardedKeyMark("patterns", r) != "" {
			t.Fatalf("token %q: a client's budget header was honoured", token)
		}
		cancel()
	}
	r.Header.Set("X-Peer-Token", "peer-secret")
	got, cancel := p.withPatternsForwardDeadline(r)
	defer cancel()
	if deadline, ok := got.Context().Deadline(); !ok || time.Until(deadline) > 500*time.Millisecond {
		t.Fatalf("the peer's budget was not the owner's deadline (%v %v)", deadline, ok)
	}
	if !p.patternsNoStateAsked(r) || p.patternsForwardedKeyMark("patterns", r) == "" || p.patternsForwardedKeyMark("query_range", r) != "" {
		t.Fatal("a forward with a budget is not asked for the no-state reply under its own keys")
	}
	for _, bad := range []string{"0", "-5", "soon"} {
		r.Header.Set(patternsForwardBudgetHeader, bad)
		got, cancel := p.withPatternsForwardDeadline(r)
		if _, ok := got.Context().Deadline(); ok {
			t.Fatalf("budget %q set a deadline", bad)
		}
		cancel()
	}
	r.Header.Del(patternsForwardBudgetHeader)
	if p.patternsNoStateAsked(r) {
		t.Fatal("a forward without a budget (an earlier release) is asked for the no-state reply")
	}
}

// A client's request that arrives on the owner while a peer's forward of the same request is in flight never gets
// the forward's no-state reply: forwarded requests have their own response cache and flight keys.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternsNoStateReplyNeverAnswersAClient(t *testing.T) {
	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)...)
	release := make(chan struct{})
	vl.beforeCount = func() { <-release }
	now := stateNow
	sp := newStatePeers(t, vl, &now, 3)
	patternsOverCap(sp)
	owner, _, _ := sp.roles(t, `{app="api"}`)
	q := url.Values{"query": {`{app="api"}`}, "start": {strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}
	target := url.URL{Scheme: "http", Host: sp.addrs[owner], Path: "/loki/api/v1/patterns", RawQuery: q.Encode()}
	type reply struct {
		state string
		body  patternsResponse
		code  int
	}
	ask := func(forwarded bool, out chan<- reply) {
		req, _ := http.NewRequest(http.MethodGet, target.String(), nil)
		req.Header.Set("X-Scope-OrgID", "0")
		if forwarded {
			req.Header.Set("X-Peer-Token", "peer-secret")
			req.Header.Set(patternsForwardedHeader, "1")
			req.Header.Set(patternsForwardBudgetHeader, "10000")
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			out <- reply{}
			return
		}
		defer resp.Body.Close()
		var body patternsResponse
		_ = json.NewDecoder(resp.Body).Decode(&body)
		out <- reply{state: resp.Header.Get(patternsNoStateHeader), body: body, code: resp.StatusCode}
	}
	fwd, client := make(chan reply, 1), make(chan reply, 1)
	go ask(true, fwd)
	time.Sleep(100 * time.Millisecond) // the forward leads, held at its count
	go ask(false, client)
	time.Sleep(300 * time.Millisecond) // the client's request arrives while the forward is in flight
	close(release)
	f, c := <-fwd, <-client
	if f.code != http.StatusOK || f.state != "none" || len(f.body.Data) != 0 {
		t.Fatalf("the forward got %d %q %d patterns, want the no-state reply", f.code, f.state, len(f.body.Data))
	}
	if c.code != http.StatusOK || c.state != "" || len(c.body.Data) == 0 {
		t.Fatalf("the client got %d %q %d patterns, want its patterns", c.code, c.state, len(c.body.Data))
	}
}

// A forward whose budget runs out on the owner (its VictoriaLogs slower than the forwarding peer waits) ends in the
// no-state reply, not a failure the owner could hold and answer a client's request for the same query with: the
// client's request is answered.
//
// conformance: peer-cache-patterns, loki_api_v1_patterns
func TestPatternsExpiredForwardLeavesNoFailureForClients(t *testing.T) {
	vl := &fakeStateVL{}
	vl.add(stateLines("api/a", "info", "order %d shipped to berlin", stateNow.Add(-40*time.Minute), 200)...)
	var slow atomic.Bool
	slow.Store(true)
	vl.beforeCount = func() {
		if slow.Load() {
			time.Sleep(500 * time.Millisecond)
		}
	}
	now := stateNow
	sp := newStatePeers(t, vl, &now, 3)
	patternsOverCap(sp)
	owner, _, _ := sp.roles(t, `{app="api"}`)
	q := url.Values{"query": {`{app="api"}`}, "start": {strconv.FormatInt(now.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(now.UnixNano(), 10)}}
	target := url.URL{Scheme: "http", Host: sp.addrs[owner], Path: "/loki/api/v1/patterns", RawQuery: q.Encode()}
	req, _ := http.NewRequest(http.MethodGet, target.String(), nil)
	req.Header.Set("X-Scope-OrgID", "0")
	req.Header.Set("X-Peer-Token", "peer-secret")
	req.Header.Set(patternsForwardedHeader, "1")
	req.Header.Set(patternsForwardBudgetHeader, "100")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	// The owner's state read failed at the deadline: the forward is told the state cannot answer, no failure.
	if resp.StatusCode != http.StatusOK || resp.Header.Get(patternsNoStateHeader) != "none" {
		t.Fatalf("the expired forward was answered %d %q, want the no-state reply", resp.StatusCode, resp.Header.Get(patternsNoStateHeader))
	}
	slow.Store(false)
	if got := sp.patternsVia(t, owner, "0", `{app="api"}`, now.Add(-time.Hour), now); !strings.Contains(got, "shipped to berlin") {
		t.Fatalf("the client got %s after an expired forward", got)
	}
}

// A fleet with Loki's pattern model set (-patterns-loki-retain-for) answers a range wider than the retention the
// same on every peer, at replication factor 1 and 2: the owner holds the state of the retention the model names
// (a 48h model keeps a line 5 hours old, the default 3h one does not), and the lines are read once.
//
// conformance: peer-cache-patterns, patterns-loki-mining, loki_api_v1_patterns
func TestPatternFleetFollowsTheLokiModelAtEveryReplicationFactor(t *testing.T) {
	for _, rf := range []int{1, 2} {
		for _, retain := range []time.Duration{0, 48 * time.Hour} {
			// exactMax 50 sends the cold ask past the exact tier: the state is built inside the request.
			for _, exactMax := range []int{0, 50} {
				t.Run(fmt.Sprintf("rf%d/retain%s/exact%d", rf, retain, exactMax), func(t *testing.T) {
					vl := &fakeStateVL{}
					now := stateNow
					vl.add(stateLines("api/a", "info", "old job %d finished", now.Add(-5*time.Hour), 200)...)
					vl.add(stateLines("api/a", "info", "order %d shipped to berlin", now.Add(-40*time.Minute), 200)...)
					sp := newStatePeersWith(t, vl, &now, 3, func(cfg *cache.PeerConfig) { cfg.ReplicationFactor = rf })
					m := patternModel{retain: retain}
					for _, p := range sp.proxies {
						p.patternsModel, p.patternState.model = m, m
						p.patternsFullRange = false
						if exactMax > 0 {
							p.patternsExactMaxLines = exactMax
						}
						p.patternsTrainHorizon = patternsTrainHorizon(DefaultPatternsTrainHorizon, m)
					}
					var answers []string
					for i := range sp.proxies {
						answers = append(answers, sp.patternsVia(t, i, "0", `{app="api"}`, now.Add(-6*time.Hour), now))
					}
					for i, a := range answers[1:] {
						if a != answers[0] {
							t.Fatalf("peer %d answers\n %s\npeer 0\n %s", i+1, a, answers[0])
						}
					}
					if !strings.Contains(answers[0], "shipped to berlin") {
						t.Fatalf("the retention's pattern is missing: %s", answers[0])
					}
					if old := strings.Contains(answers[0], "old job"); old != (retain > 5*time.Hour) {
						t.Fatalf("retain %s: line 5h old present=%v: %s", retain, old, answers[0])
					}
				})
			}
		}
	}
}
