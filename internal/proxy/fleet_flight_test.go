package proxy

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// fleetVL is a fake VictoriaLogs for the fleet flight tests: it counts the data calls (stats_query,
// stats_query_range, query) by path and query, can hold them until released, and answers each with a fixed shape.
type fleetVL struct {
	srv   *httptest.Server
	mu    sync.Mutex
	calls map[string]int
	total atomic.Int64
	// gate, when set, holds every data call until it closes.
	gate atomic.Pointer[chan struct{}]
	// fail answers every data call with this status when set.
	fail atomic.Int32
}

func newFleetVL(t testing.TB) *fleetVL {
	t.Helper()
	v := &fleetVL{calls: map[string]int{}}
	v.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/select/logsql/stats_query", "/select/logsql/stats_query_range", "/select/logsql/query":
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"values":[]}`))
			return
		}
		_ = r.ParseForm()
		v.mu.Lock()
		v.calls[r.URL.Path+"?"+r.Form.Get("query")]++
		v.calls["account:"+r.Header.Get("AccountID")]++
		v.mu.Unlock()
		v.total.Add(1)
		if g := v.gate.Load(); g != nil {
			select {
			case <-*g:
			case <-r.Context().Done():
				return
			}
		}
		if code := v.fail.Load(); code != 0 {
			http.Error(w, "storage node unavailable", int(code))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.URL.Path {
		case "/select/logsql/stats_query":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[{"metric":{"app":"api"},"value":[1700000000,"7"]}]}}`))
		case "/select/logsql/stats_query_range":
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"app":"api"},"values":[[1700000000,"7"],[1700000060,"8"]]}]}}`))
		default:
			_, _ = w.Write([]byte(`{"_time":"2023-11-14T22:13:20Z","_msg":"hello","_stream":"{app=\"api\"}","app":"api"}` + "\n"))
		}
	}))
	t.Cleanup(v.srv.Close)
	return v
}

// hold makes every data call wait until the returned release runs.
func (v *fleetVL) hold() (release func()) {
	g := make(chan struct{})
	v.gate.Store(&g)
	var once sync.Once
	return func() {
		once.Do(func() {
			v.gate.Store(nil)
			close(g)
		})
	}
}

// fleetPeers is n proxies that are each other's peers, each serving its routes on its own listener, on one fake
// VictoriaLogs.
type fleetPeers struct {
	vl      *fleetVL
	proxies []*Proxy
	addrs   []string
	servers []*http.Server
	// frozen[i] makes peer i accept requests and never answer, as a paused container does.
	frozen []atomic.Bool
}

// fleetPeersReplicationFactor is the peer tier's replication factor of the replicas newFleetPeers starts; a test
// that proves a key at both factors sets it.
var fleetPeersReplicationFactor = 1

// fleetPeersWriteTimeout is the write deadline the owner route's requests start with (0: none), as the server's
// write timeout gives them; set by a test that needs one.
var fleetPeersWriteTimeout time.Duration

func newFleetPeers(t testing.TB, n int, mutate func(i int, cfg *Config)) *fleetPeers {
	t.Helper()
	vl := newFleetVL(t)
	fp := &fleetPeers{vl: vl, frozen: make([]atomic.Bool, n)}
	listeners := make([]net.Listener, n)
	for i := range listeners {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = l
		fp.addrs = append(fp.addrs, l.Addr().String())
	}
	for i, l := range listeners {
		pc := cache.NewPeerCache(cache.PeerConfig{SelfAddr: fp.addrs[i], DiscoveryType: "static", StaticPeers: strings.Join(fp.addrs, ","),
			AuthToken: "peer-secret", ReplicationFactor: fleetPeersReplicationFactor, Timeout: 500 * time.Millisecond})
		t.Cleanup(pc.Close)
		primary, compat := cache.New(60*time.Second, 1000), cache.New(60*time.Second, 1000)
		t.Cleanup(primary.Close) // after the proxy's Shutdown: the caches are the caller's
		t.Cleanup(compat.Close)
		cfg := Config{
			BackendURL:         vl.srv.URL,
			Cache:              primary,
			CompatCache:        compat,
			LogLevel:           "error",
			PeerCache:          pc,
			PeerAuthToken:      "peer-secret",
			DebugVLCallsHeader: true,
			ErrorCache:         flightTestErrorCache,
			TenantMap: map[string]TenantMapping{
				"team-a": {AccountID: "10", ProjectID: "0"},
				"team-b": {AccountID: "20", ProjectID: "0"},
			},
			// Generous for a host under load (-race): a test that times the owner out sets its own.
			FleetFlight: FleetFlightConfig{OwnerTimeout: 5 * time.Second},
		}
		if mutate != nil {
			mutate(i, &cfg)
		}
		p, err := New(cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		handler := p.WithClientAuth(mux) // the mux itself without caller authentication
		frozen := &fp.frozen[i]
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if fleetPeersWriteTimeout > 0 && r.URL.Path == fleetFlightPath {
				// What -http-write-timeout does to a request: a deadline from now, on the owner route only (a
				// client's own request waits as long as its answer takes).
				_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(fleetPeersWriteTimeout))
			}
			if frozen.Load() {
				<-r.Context().Done() // the caller gives up, or the server closes
				return
			}
			handler.ServeHTTP(w, r)
		})}
		go func() { _ = srv.Serve(l) }()
		t.Cleanup(func() { _ = srv.Close() })
		fp.proxies = append(fp.proxies, p)
		fp.servers = append(fp.servers, srv)
	}
	return fp
}

// fleetAnswerOf is one replica's answer to a client request.
type fleetAnswerOf struct {
	code    int
	body    string
	header  http.Header
	vlCalls string
	took    time.Duration
}

// get asks replica i for target as a client does.
// base is the URL of replica i, which listens on loopback.
func (fp *fleetPeers) base(i int) string { return "http://" + fp.addrs[i] }

func (fp *fleetPeers) get(t testing.TB, i int, target, tenant string) fleetAnswerOf {
	t.Helper()
	return fp.getWith(t, i, target, http.Header{"X-Scope-Orgid": {tenant}})
}

// getWith asks replica i for target with header.
func (fp *fleetPeers) getWith(t testing.TB, i int, target string, header http.Header) fleetAnswerOf {
	t.Helper()
	req, _ := http.NewRequest(http.MethodGet, fp.base(i)+target, nil)
	for k, v := range header {
		req.Header[k] = v
	}
	started := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Errorf("replica %d: %v", i, err)
		return fleetAnswerOf{}
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return fleetAnswerOf{code: resp.StatusCode, body: string(body), header: resp.Header, vlCalls: resp.Header.Get(vlBackendCallsHeader), took: time.Since(started)}
}

// all asks every replica in parts for target at once and returns their answers.
func (fp *fleetPeers) all(t *testing.T, replicas []int, target, tenant string) []fleetAnswerOf {
	t.Helper()
	out := make([]fleetAnswerOf, len(replicas))
	var wg sync.WaitGroup
	for k, i := range replicas {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[k] = fp.get(t, i, target, tenant)
		}()
	}
	wg.Wait()
	return out
}

// shortenOwnerTimeout gives every replica the owner timeout d (its transport and its idle limit), once the owner
// probe ran with the harness's generous one.
func (fp *fleetPeers) shortenOwnerTimeout(d time.Duration) {
	for _, p := range fp.proxies {
		old := p.fleetFlight.client
		short := newFleetFlight(FleetFlightConfig{OwnerTimeout: d})
		p.fleetFlight.client, p.fleetFlight.ownerTimeout = short.client, d
		old.CloseIdleConnections()
	}
}

// waiting is the requests waiting on a request flight across the replicas.
func (fp *fleetPeers) waiting() int64 {
	var n int64
	for _, p := range fp.proxies {
		n += p.errorFlights.Waiting()
	}
	return n
}

// roles is the fleet flight role counts across the replicas, and the replica that led a flight last.
func (fp *fleetPeers) roleCount(role string) (total float64, leader int) {
	leader = -1
	for i, p := range fp.proxies {
		n := fleetMetric(p, `loki_vl_proxy_fleet_flight_requests_total{role="`+role+`"}`)
		total += n
		if n > 0 && role == "leader" {
			leader = i
		}
	}
	return total, leader
}

// fleetMetric reads one sample of p's /metrics.
func fleetMetric(p *Proxy, series string) float64 {
	w := httptest.NewRecorder()
	p.metrics.Handler(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, line := range strings.Split(w.Body.String(), "\n") {
		if v, ok := strings.CutPrefix(line, series+" "); ok {
			f, _ := strconv.ParseFloat(v, 64)
			return f
		}
	}
	return 0
}

// purge drops every replica's cached answers.
func (fp *fleetPeers) purge() {
	for _, p := range fp.proxies {
		p.purgeLocalCaches()
	}
}

// owner finds the replica that owns target's key: the one whose leader count rises when replica asker (not the
// owner) asks for it. It returns asker when asker owns the key. Every cache is purged afterwards.
func (fp *fleetPeers) owner(t testing.TB, target, tenant string) int {
	t.Helper()
	defer fp.purge()
	before, _ := fp.roleCount("leader")
	if a := fp.get(t, 0, target, tenant); a.code != http.StatusOK {
		t.Fatalf("owner probe: %d %s", a.code, a.body)
	}
	after, leader := fp.roleCount("leader")
	if after == before {
		for _, reason := range []string{"owner_down", "owner_timeout", "owner_busy", "owner_lost", "unshared", "key_mismatch", "too_large"} {
			if n := fleetMetric(fp.proxies[0], `loki_vl_proxy_fleet_flight_fallbacks_total{reason="`+reason+`"}`); n != 0 {
				t.Fatalf("owner probe fell back (%s): the owner is unknown", reason)
			}
		}
		return 0
	}
	return leader
}

const fleetInstantTarget = "/loki/api/v1/query?query=" + "sum%20by%20%28app%29%20%28count_over_time%28%7Bapp%3D%22api%22%7D%5B5m%5D%29%29" + "&time=1700000000"

// statsCalls is the stats_query calls VictoriaLogs answered.
func (v *fleetVL) statsCalls(path string) int {
	v.mu.Lock()
	defer v.mu.Unlock()
	n := 0
	for k, c := range v.calls {
		if strings.HasPrefix(k, path+"?") {
			n += c
		}
	}
	return n
}

// The HA copies of one alert rule evaluation reach three replicas at the same instant: VictoriaLogs is read once for
// the fleet, and every replica answers the same bytes as a replica answering alone.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_ColdKeyReadOnceAcrossReplicas(t *testing.T) {
	fp := newFleetPeers(t, 3, nil)
	release := fp.vl.hold()
	defer release()
	done := make(chan []fleetAnswerOf)
	go func() { done <- fp.all(t, []int{0, 1, 2}, fleetInstantTarget, "team-a") }()
	// The owner's flight runs one call; the two other replicas' requests wait on it there.
	waitFor(t, func() bool { return fp.vl.total.Load() >= 1 && fp.waiting() >= 2 })
	release()
	answers := <-done
	if got := fp.vl.statsCalls("/select/logsql/stats_query"); got != 1 {
		t.Fatalf("stats_query calls across the fleet = %d, want 1", got)
	}
	for i, a := range answers {
		if a.code != http.StatusOK || answerData(httptestRecorder(a)) != answerData(httptestRecorder(answers[0])) || !strings.Contains(a.body, `"7"`) {
			t.Fatalf("replica %d: %d %s", i, a.code, a.body)
		}
	}
	// The same request on a fleet without the flight: one call per replica, the same answer.
	solo := newFleetPeers(t, 1, nil)
	alone := solo.get(t, 0, fleetInstantTarget, "team-a")
	if answerData(httptestRecorder(alone)) != answerData(httptestRecorder(answers[0])) {
		t.Fatalf("fleet answer\n %s\nalone\n %s", answers[0].body, alone.body)
	}
	leaders, _ := fp.roleCount("leader")
	remote, _ := fp.roleCount("joiner_remote")
	if leaders+remote != 2 {
		t.Fatalf("roles: leader %v joiner_remote %v, want two peers' requests served by the owner", leaders, remote)
	}
}

// httptestRecorder wraps an answer for answerData.
func httptestRecorder(a fleetAnswerOf) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	rec.Code = a.code
	_, _ = rec.Body.WriteString(a.body)
	return rec
}

// accountCalls is the data calls made for a VictoriaLogs account.
func (v *fleetVL) accountCalls(account string) int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.calls["account:"+account]
}

// burstAll sends target to the replicas at once while VictoriaLogs holds its calls, releases them when ready
// reports true (or after two seconds), and returns the answers.
func (fp *fleetPeers) burstAll(t *testing.T, replicas []int, target, tenant string, ready func() bool) []fleetAnswerOf {
	t.Helper()
	release := fp.vl.hold()
	defer release()
	done := make(chan []fleetAnswerOf)
	go func() { done <- fp.all(t, replicas, target, tenant) }()
	deadline := time.Now().Add(2 * time.Second)
	for !ready() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	release()
	return <-done
}

// The same burst on replicas without the fleet flight (the base): one call per replica, the same answers.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_OffCallsOncePerReplica(t *testing.T) {
	fp := newFleetPeers(t, 3, func(_ int, cfg *Config) { cfg.FleetFlight.Disabled = true })
	answers := fp.burstAll(t, []int{0, 1, 2}, fleetInstantTarget, "team-a", func() bool { return fp.vl.total.Load() >= 3 })
	if got := fp.vl.statsCalls("/select/logsql/stats_query"); got != 3 {
		t.Fatalf("stats_query calls = %d, want one per replica", got)
	}
	for i, a := range answers {
		if a.code != http.StatusOK || answerData(httptestRecorder(a)) != answerData(httptestRecorder(answers[0])) {
			t.Fatalf("replica %d: %d %s", i, a.code, a.body)
		}
	}
}

// A repeat of the burst makes no call anywhere: every replica keeps the answer it read from the owner in its own
// tiers. Each non-owner served it as shared_fleet with no call of its own.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_RepeatMakesNoCall(t *testing.T) {
	fp := newFleetPeers(t, 3, nil)
	first := fp.burstAll(t, []int{0, 1, 2}, fleetInstantTarget, "team-a", func() bool { return fp.vl.total.Load() >= 1 && fp.waiting() >= 2 })
	again := fp.all(t, []int{0, 1, 2}, fleetInstantTarget, "team-a")
	if got := fp.vl.statsCalls("/select/logsql/stats_query"); got != 1 {
		t.Fatalf("stats_query calls after a repeat = %d, want 1", got)
	}
	shared := 0.0
	for i, a := range again {
		if a.vlCalls != "0" || answerData(httptestRecorder(a)) != answerData(httptestRecorder(first[i])) {
			t.Fatalf("replica %d repeat: calls %q, %s", i, a.vlCalls, a.body)
		}
		shared += fleetMetric(fp.proxies[i], `loki_vl_proxy_served_request_duration_seconds_count{route="/loki/api/v1/query",served="shared_fleet"}`)
	}
	if shared != 2 {
		t.Fatalf("shared_fleet answers = %v, want the two replicas that read the owner's answer", shared)
	}
}

// With the owner stopped, the other replicas answer with their own calls at once: the same answer, no wait.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_OwnerDownAnswersLocally(t *testing.T) {
	fp := newFleetPeers(t, 3, nil)
	owner := fp.owner(t, fleetInstantTarget, "team-a")
	want := fp.get(t, owner, fleetInstantTarget, "team-a")
	fp.purge()
	_ = fp.servers[owner].Close()
	var others []int
	for i := range fp.proxies {
		if i != owner {
			others = append(others, i)
		}
	}
	calls := fp.vl.statsCalls("/select/logsql/stats_query")
	for _, a := range fp.all(t, others, fleetInstantTarget, "team-a") {
		if a.code != http.StatusOK || answerData(httptestRecorder(a)) != answerData(httptestRecorder(want)) || a.took > time.Second {
			t.Fatalf("answer with the owner down: %d in %v %s", a.code, a.took, a.body)
		}
	}
	if got := fp.vl.statsCalls("/select/logsql/stats_query") - calls; got != len(others) {
		t.Fatalf("calls with the owner down = %d, want one per live replica", got)
	}
	var down float64
	for _, i := range others {
		down += fleetMetric(fp.proxies[i], `loki_vl_proxy_fleet_flight_fallbacks_total{reason="owner_down"}`)
	}
	if down != float64(len(others)) {
		t.Fatalf("owner_down fallbacks = %v", down)
	}
}

// An owner that accepts connections and never answers (a paused process) costs a request at most the owner
// timeout: it is then answered with its own call.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_OwnerFrozenFallsBackWithinTheTimeout(t *testing.T) {
	const timeout = 100 * time.Millisecond
	fp := newFleetPeers(t, 2, nil)
	owner := fp.owner(t, fleetInstantTarget, "team-a")
	asker := 1 - owner
	fp.shortenOwnerTimeout(timeout)
	fp.frozen[owner].Store(true)
	a := fp.get(t, asker, fleetInstantTarget, "team-a")
	if a.code != http.StatusOK || !strings.Contains(a.body, `"7"`) {
		t.Fatalf("answer with the owner frozen: %d %s", a.code, a.body)
	}
	if a.took > timeout+time.Second {
		t.Fatalf("answer took %v with a %v owner timeout", a.took, timeout)
	}
	if n := fleetMetric(fp.proxies[asker], `loki_vl_proxy_fleet_flight_fallbacks_total{reason="owner_timeout"}`); n != 1 {
		t.Fatalf("owner_timeout fallbacks = %v", n)
	}
}

// An owner whose VictoriaLogs call is slow keeps the asking replica waiting (its heartbeats say it is alive): one
// call for the fleet, however long it takes.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_SlowOwnerStillReadsOnce(t *testing.T) {
	// The asking replica gives up after three missed beats plus the owner timeout: 80 ms here, against a call held
	// for 200 ms.
	fp := newFleetPeers(t, 2, nil)
	for _, p := range fp.proxies {
		p.fleetFlight.heartbeat = 20 * time.Millisecond
	}
	owner := fp.owner(t, fleetInstantTarget, "team-a")
	asker := 1 - owner
	fp.shortenOwnerTimeout(20 * time.Millisecond)
	calls := fp.vl.statsCalls("/select/logsql/stats_query")
	release := fp.vl.hold()
	go func() {
		time.Sleep(10 * fp.proxies[0].fleetFlight.heartbeat) // far past the idle limit without heartbeats
		release()
	}()
	a := fp.get(t, asker, fleetInstantTarget, "team-a")
	if a.code != http.StatusOK || !strings.Contains(a.body, `"7"`) {
		t.Fatalf("answer: %d %s", a.code, a.body)
	}
	if got := fp.vl.statsCalls("/select/logsql/stats_query") - calls; got != 1 {
		t.Fatalf("calls with a slow owner = %d, want 1", got)
	}
	if n := fleetMetric(fp.proxies[asker], `loki_vl_proxy_fleet_flight_fallbacks_total{reason="owner_lost"}`); n != 0 {
		t.Fatalf("owner_lost fallbacks = %v", n)
	}
}

// An owner that stops while its call runs (a restart) sends the asking replica to its own call at once.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_OwnerRestartMidFlightAnswersLocally(t *testing.T) {
	fp := newFleetPeers(t, 2, nil)
	owner := fp.owner(t, fleetInstantTarget, "team-a")
	asker := 1 - owner
	release := fp.vl.hold()
	defer release()
	done := make(chan fleetAnswerOf)
	calls := fp.vl.total.Load()
	go func() { done <- fp.get(t, asker, fleetInstantTarget, "team-a") }()
	waitFor(t, func() bool { return fp.vl.total.Load() > calls }) // the owner's call runs
	_ = fp.servers[owner].Close()
	waitFor(t, func() bool { return fp.vl.total.Load() > calls+1 }) // the asking replica's own call
	release()
	a := <-done
	if a.code != http.StatusOK || !strings.Contains(a.body, `"7"`) {
		t.Fatalf("answer after the owner stopped: %d %s", a.code, a.body)
	}
	if n := fleetMetric(fp.proxies[asker], `loki_vl_proxy_fleet_flight_fallbacks_total{reason="owner_lost"}`); n != 1 {
		t.Fatalf("owner_lost fallbacks = %v", n)
	}
}

// With every peer gone, a replica rebuilds every answer from VictoriaLogs: the answers equal those of a replica
// alone.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_AllPeersLostRebuildsFromVictoriaLogs(t *testing.T) {
	fp := newFleetPeers(t, 3, nil)
	solo := newFleetPeers(t, 1, nil)
	_ = fp.servers[1].Close()
	_ = fp.servers[2].Close()
	for _, at := range []string{"1700000000", "1700000060", "1700000120", "1700000180"} {
		target := strings.Replace(fleetInstantTarget, "time=1700000000", "time="+at, 1)
		got, want := fp.get(t, 0, target, "team-a"), solo.get(t, 0, target, "team-a")
		if got.code != http.StatusOK || answerData(httptestRecorder(got)) != answerData(httptestRecorder(want)) {
			t.Fatalf("time %s: %d %s, alone %s", at, got.code, got.body, want.body)
		}
	}
}

// A failure is answered with the same status, text and headers as without the fleet flight, and with no more calls:
// the owner relays only a failure its error layer classified, as it hands one to a local follower.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_ErrorAnswersComeFromTheLocalErrorLayer(t *testing.T) {
	for _, code := range []int32{http.StatusInternalServerError, http.StatusTooManyRequests, http.StatusServiceUnavailable} {
		t.Run(strconv.Itoa(int(code)), func(t *testing.T) {
			run := func(disabled bool) ([]fleetAnswerOf, int) {
				fp := newFleetPeers(t, 3, func(_ int, cfg *Config) { cfg.FleetFlight.Disabled = disabled })
				fp.vl.fail.Store(code)
				answers := fp.all(t, []int{0, 1, 2}, fleetInstantTarget, "team-a")
				return answers, fp.vl.statsCalls("/select/logsql/stats_query")
			}
			base, baseCalls := run(true)
			got, calls := run(false)
			if calls > baseCalls {
				t.Fatalf("calls %d with the fleet flight, %d without", calls, baseCalls)
			}
			for i := range got {
				if got[i].code != base[i].code || got[i].body != base[i].body || got[i].header.Get("Content-Type") != base[i].header.Get("Content-Type") {
					t.Fatalf("replica %d: %d %q %s, without the fleet flight %d %q %s", i, got[i].code, got[i].header.Get("Content-Type"), got[i].body,
						base[i].code, base[i].header.Get("Content-Type"), base[i].body)
				}
			}
		})
	}
}

// The owner's route is a peer route: it needs the peers' token, and a request whose key the owner computes otherwise
// is refused before any call.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_OwnerRouteNeedsThePeerTokenAndTheKey(t *testing.T) {
	fp := newFleetPeers(t, 1, nil)
	ask := func(token, route, key string) *http.Response {
		req, _ := http.NewRequest(http.MethodGet, fp.base(0)+fleetFlightPath+"?"+strings.SplitN(fleetInstantTarget, "?", 2)[1], nil)
		req.Header.Set("X-Scope-OrgID", "team-a")
		if token != "" {
			req.Header.Set("X-Peer-Token", token)
		}
		req.Header.Set(fleetFlightRouteHeader, route)
		req.Header.Set(fleetFlightKeyHeader, key)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		return resp
	}
	key := strings.Repeat("ab", 32)
	if resp := ask("", "query", key); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("without the token: %d", resp.StatusCode)
	}
	if resp := ask("wrong", "query", key); resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("with a wrong token: %d", resp.StatusCode)
	}
	for _, c := range []struct{ route, key string }{{"query", key}, {"labels", key}, {"query", "short"}} {
		if resp := ask("peer-secret", c.route, c.key); resp.StatusCode != http.StatusNoContent || resp.Header.Get(fleetFlightStateHeader) != fleetFlightUnserved {
			t.Fatalf("route %q key %q: %d %q", c.route, c.key, resp.StatusCode, resp.Header.Get(fleetFlightStateHeader))
		}
	}
	if got := fp.vl.total.Load(); got != 0 {
		t.Fatalf("refused peer requests made %d calls", got)
	}
}

// Replicas that disagree on the ring (a membership change) never pass a request on twice: the replica a peer asked
// answers it itself, whoever it thinks owns the key.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_APeersRequestIsNeverForwardedAgain(t *testing.T) {
	// Replica 0 knows 0 and 1; replica 1 knows 1 and a third address nobody listens on. A key replica 0 sends to 1
	// is one replica 1 believes the third owns.
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ghost := l.Addr().String()
	_ = l.Close()
	fp := newFleetPeers(t, 2, nil)
	view := cache.NewPeerCache(cache.PeerConfig{SelfAddr: fp.addrs[1], DiscoveryType: "static", StaticPeers: fp.addrs[1] + "," + ghost,
		AuthToken: "peer-secret", ReplicationFactor: 1, Timeout: 500 * time.Millisecond})
	t.Cleanup(view.Close)
	fp.proxies[1].peerCache = view
	for sec := 0; sec < 400; sec += 10 {
		target := strings.Replace(fleetInstantTarget, "time=1700000000", "time="+strconv.Itoa(1700000000+sec), 1)
		before, _ := fp.roleCount("leader")
		remoteBefore, _ := fp.roleCount("joiner_remote")
		a := fp.get(t, 0, target, "team-a")
		if a.code != http.StatusOK {
			t.Fatalf("time +%d: %d %s", sec, a.code, a.body)
		}
		after, _ := fp.roleCount("leader")
		remoteAfter, _ := fp.roleCount("joiner_remote")
		if after == before && remoteAfter == remoteBefore {
			continue // replica 0 owns this key
		}
		for _, reason := range []string{"owner_down", "owner_timeout", "owner_lost"} {
			if n := fleetMetric(fp.proxies[1], `loki_vl_proxy_fleet_flight_fallbacks_total{reason="`+reason+`"}`); n != 0 {
				t.Fatalf("replica 1 passed a peer's request on (%s %v)", reason, n)
			}
		}
		return
	}
	t.Fatal("no key replica 0 sends to replica 1")
}

// Two tenants asking the same query never share an answer: each tenant's call carries its own account, once.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_TenantsNeverShareAnAnswer(t *testing.T) {
	fp := newFleetPeers(t, 3, nil)
	for _, tenant := range []string{"team-a", "team-b"} {
		for i, a := range fp.all(t, []int{0, 1, 2}, fleetInstantTarget, tenant) {
			if a.code != http.StatusOK {
				t.Fatalf("%s replica %d: %d %s", tenant, i, a.code, a.body)
			}
		}
	}
	if a, b := fp.vl.accountCalls("10"), fp.vl.accountCalls("20"); a < 1 || b < 1 || a > 3 || b > 3 {
		t.Fatalf("calls by account: team-a %d, team-b %d", a, b)
	}
	if got := fp.vl.statsCalls("/select/logsql/stats_query"); got != fp.vl.accountCalls("10")+fp.vl.accountCalls("20") {
		t.Fatalf("calls %d without an account", got)
	}
}

// A request read with a user's forwarded credentials never leaves its replica: no fleet flight, one call per replica.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_CredentialScopedRequestsStayLocal(t *testing.T) {
	fp := newFleetPeers(t, 3, func(_ int, cfg *Config) { cfg.ForwardHeaders = []string{"X-Grafana-Id-Token"} })
	release := fp.vl.hold()
	defer release()
	done := make(chan struct{})
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		for i := range fp.proxies {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req, _ := http.NewRequest(http.MethodGet, fp.base(i)+fleetInstantTarget, nil)
				req.Header.Set("X-Scope-OrgID", "team-a")
				req.Header.Set("X-Grafana-Id-Token", "user-token")
				if resp, err := http.DefaultClient.Do(req); err == nil {
					_, _ = io.Copy(io.Discard, resp.Body)
					_ = resp.Body.Close()
				}
			}()
		}
		wg.Wait()
	}()
	waitFor(t, func() bool { return fp.vl.total.Load() >= 3 })
	release()
	<-done
	for i, p := range fp.proxies {
		if fleetMetric(p, `loki_vl_proxy_fleet_flight_requests_total{role="leader"}`) != 0 ||
			fleetMetric(p, `loki_vl_proxy_fleet_flight_requests_total{role="joiner_remote"}`) != 0 {
			t.Fatalf("replica %d served a peer's credential-scoped request", i)
		}
	}
}

// An owner serving -fleet-flight-max-joiners peers' requests turns the next away at once: it is answered with its
// own call.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_BusyOwnerSendsTheNextRequestBack(t *testing.T) {
	fp := newFleetPeers(t, 3, func(_ int, cfg *Config) { cfg.FleetFlight.MaxJoiners = 1 })
	owner := fp.owner(t, fleetInstantTarget, "team-a")
	var others []int
	for i := range fp.proxies {
		if i != owner {
			others = append(others, i)
		}
	}
	calls := fp.vl.statsCalls("/select/logsql/stats_query")
	total := fp.vl.total.Load() // the owner probe's call is not the burst's
	answers := fp.burstAll(t, others, fleetInstantTarget, "team-a", func() bool { return fp.vl.total.Load() >= total+2 })
	for _, a := range answers {
		if a.code != http.StatusOK || !strings.Contains(a.body, `"7"`) {
			t.Fatalf("answer: %d %s", a.code, a.body)
		}
	}
	if got := fp.vl.statsCalls("/select/logsql/stats_query") - calls; got != 2 {
		var diag []string
		for i, p := range fp.proxies {
			body := scrapeBody(p)
			for _, line := range strings.Split(body, "\n") {
				if strings.HasPrefix(line, "loki_vl_proxy_fleet_flight_") && !strings.HasSuffix(line, " 0") && !strings.Contains(line, "_bucket") {
					diag = append(diag, strconv.Itoa(i)+": "+line)
				}
			}
		}
		t.Fatalf("calls = %d (owner %d), want the owner's and the turned-away replica's\n%s", got, owner, strings.Join(diag, "\n"))
	}
	var busy float64
	for _, i := range others {
		busy += fleetMetric(fp.proxies[i], `loki_vl_proxy_fleet_flight_fallbacks_total{reason="owner_busy"}`)
	}
	if busy != 1 {
		t.Fatalf("owner_busy fallbacks = %v", busy)
	}
}

// Every spelling of an alert rule's evaluation time keys alike on every replica: no peer's request is refused for
// another key, and each time is read once for the fleet.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_AlertTimeSpellingsKeyAlikeOnEveryReplica(t *testing.T) {
	fp := newFleetPeers(t, 3, nil)
	spellings := []string{"1700000000", "1700000000.5", "2023-11-14T22:13:20Z", "1700000000000000000", "1700000000.000000001"}
	for _, at := range spellings {
		target := strings.Replace(fleetInstantTarget, "time=1700000000", "time="+url.QueryEscape(at), 1)
		calls := fp.vl.statsCalls("/select/logsql/stats_query")
		answers := fp.burstAll(t, []int{0, 1, 2}, target, "team-a", func() bool { return fp.waiting() >= 2 })
		for i, a := range answers {
			if a.code != http.StatusOK || answerData(httptestRecorder(a)) != answerData(httptestRecorder(answers[0])) {
				t.Fatalf("time %s replica %d: %d %s", at, i, a.code, a.body)
			}
		}
		if got := fp.vl.statsCalls("/select/logsql/stats_query") - calls; got != 1 {
			t.Fatalf("time %s: %d calls, want 1", at, got)
		}
	}
	for i, p := range fp.proxies {
		if n := fleetMetric(p, `loki_vl_proxy_fleet_flight_fallbacks_total{reason="key_mismatch"}`); n != 0 {
			t.Fatalf("replica %d: %v key mismatches", i, n)
		}
	}
}

const fleetRatioTarget = "/loki/api/v1/query_range?query=" +
	"sum%28rate%28%7Bapp%3D%22api%22%7D%20%7C%3D%20%22error%22%20%5B5m%5D%29%29%20%2F%20sum%28rate%28%7Bapp%3D%22api%22%7D%5B5m%5D%29%29" +
	"&start=1700000000&end=1700003600&step=60"

// A range ratio rule (two operands, several VictoriaLogs calls per request) costs the fleet the calls of one replica
// answering alone, not one set per replica.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_RangeRatioRuleReadOnceAcrossReplicas(t *testing.T) {
	solo := newFleetPeers(t, 1, nil)
	alone := solo.get(t, 0, fleetRatioTarget, "team-a")
	perReplica := solo.vl.total.Load()
	if alone.code != http.StatusOK || perReplica == 0 {
		t.Fatalf("alone: %d %s (%d calls)", alone.code, alone.body, perReplica)
	}
	fp := newFleetPeers(t, 3, nil)
	answers := fp.burstAll(t, []int{0, 1, 2}, fleetRatioTarget, "team-a", func() bool { return fp.vl.total.Load() >= 1 && fp.waiting() >= 2 })
	for i, a := range answers {
		if a.code != http.StatusOK || answerData(httptestRecorder(a)) != answerData(httptestRecorder(alone)) {
			t.Fatalf("replica %d: %d %s\nalone %s", i, a.code, a.body, alone.body)
		}
	}
	if got := fp.vl.total.Load(); got != perReplica {
		t.Fatalf("calls across the fleet = %d, a replica alone makes %d", got, perReplica)
	}
}

// The owner counts a peer's request in none of its client metrics: the client is counted once, on the replica it
// reached.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_OwnerCountsNoClientRequestForAPeer(t *testing.T) {
	fp := newFleetPeers(t, 2, nil)
	owner := fp.owner(t, fleetInstantTarget, "team-a")
	asker := 1 - owner
	before := servedCount(fp.proxies[owner])
	clientsBefore := metricSum(t, scrapeBody(fp.proxies[owner]), "loki_vl_proxy_client_requests_total", nil)
	tenantsBefore := metricSum(t, scrapeBody(fp.proxies[owner]), "loki_vl_proxy_tenant_requests_total", nil)
	if a := fp.get(t, asker, fleetInstantTarget, "team-a"); a.code != http.StatusOK {
		t.Fatalf("answer: %d %s", a.code, a.body)
	}
	if after := servedCount(fp.proxies[owner]); after != before {
		t.Fatalf("the owner counted %v served client requests for a peer's", after-before)
	}
	if after := metricSum(t, scrapeBody(fp.proxies[owner]), "loki_vl_proxy_client_requests_total", nil); after != clientsBefore {
		t.Fatalf("the owner counted %v client requests for a peer's", after-clientsBefore)
	}
	if after := metricSum(t, scrapeBody(fp.proxies[owner]), "loki_vl_proxy_tenant_requests_total", nil); after != tenantsBefore {
		t.Fatalf("the owner counted %v tenant requests for a peer's", after-tenantsBefore)
	}
}

// scrapeBody is p's /metrics text.
func scrapeBody(p *Proxy) string {
	w := httptest.NewRecorder()
	p.metrics.Handler(w, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	return w.Body.String()
}

// Under caller authentication (-server.auth-users-file) the forward needs no credential: the asking replica
// authenticated the caller and pinned its tenant, and the owner serves the peers' token. A tenant the caller may not
// read is refused on the asking replica before any forward.
//
// conformance: peer-cache-fleet-single-flight, client-authentication
func TestFleetFlight_ServedUnderCallerAuthentication(t *testing.T) {
	fp := newFleetPeers(t, 3, func(_ int, cfg *Config) { cfg.ClientAuth = newTestClientAuth(t) })
	release := fp.vl.hold()
	defer release()
	header := http.Header{"X-Scope-Orgid": {"team-a"}, "Authorization": {basicAuth("grafana", "secret")}}
	out := make([]fleetAnswerOf, 3)
	var wg sync.WaitGroup
	for i := range out {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out[i] = fp.getWith(t, i, fleetInstantTarget, header)
		}()
	}
	waitFor(t, func() bool { return fp.vl.total.Load() >= 1 && fp.waiting() >= 2 })
	release()
	wg.Wait()
	for i, a := range out {
		if a.code != http.StatusOK || !strings.Contains(a.body, `"7"`) {
			t.Fatalf("replica %d: %d %s", i, a.code, a.body)
		}
	}
	if got := fp.vl.statsCalls("/select/logsql/stats_query"); got != 1 {
		t.Fatalf("calls under caller authentication = %d, want 1", got)
	}
	calls := fp.vl.total.Load()
	denied := fp.getWith(t, 0, strings.Replace(fleetInstantTarget, "time=1700000000", "time=1700000600", 1),
		http.Header{"X-Scope-Orgid": {"team-b"}, "Authorization": {basicAuth("pinned", "pinned-pw")}})
	if denied.code != http.StatusUnauthorized || fp.vl.total.Load() != calls {
		t.Fatalf("a tenant the caller may not read: %d %s, %d calls", denied.code, denied.body, fp.vl.total.Load()-calls)
	}
	for i, p := range fp.proxies {
		if n := fleetMetric(p, `loki_vl_proxy_fleet_flight_fallbacks_total{reason="key_mismatch"}`); n != 0 {
			t.Fatalf("replica %d: %v key mismatches under caller authentication", i, n)
		}
	}
}

// servedCount is the client requests p served on the instant query route.
func servedCount(p *Proxy) float64 {
	var n float64
	for _, served := range []string{"cache", "shared", "partial", "vl", "local", "error", "shared_fleet"} {
		n += fleetMetric(p, `loki_vl_proxy_served_request_duration_seconds_count{route="/loki/api/v1/query",served="`+served+`"}`)
	}
	return n
}

// An owner that accepted and then stops sending (frozen, cut off) ends the asking replica's wait after three missed
// heartbeats: it answers with its own call.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_SilentOwnerAfterAcceptingFallsBack(t *testing.T) {
	fp := newFleetPeers(t, 2, nil)
	owner := fp.owner(t, fleetInstantTarget, "team-a")
	asker := 1 - owner
	fp.shortenOwnerTimeout(20 * time.Millisecond)
	fp.proxies[owner].fleetFlight.heartbeat = time.Hour // the owner sends no heartbeat
	fp.proxies[asker].fleetFlight.heartbeat = 20 * time.Millisecond
	release := fp.vl.hold()
	defer release()
	calls := fp.vl.total.Load()
	done := make(chan fleetAnswerOf)
	go func() { done <- fp.get(t, asker, fleetInstantTarget, "team-a") }()
	waitFor(t, func() bool { return fp.vl.total.Load() >= calls+2 }) // the owner's call, then the asking replica's own
	release()
	a := <-done
	if a.code != http.StatusOK || !strings.Contains(a.body, `"7"`) {
		t.Fatalf("answer: %d %s", a.code, a.body)
	}
	if n := fleetMetric(fp.proxies[asker], `loki_vl_proxy_fleet_flight_fallbacks_total{reason="owner_lost"}`); n != 1 {
		t.Fatalf("owner_lost fallbacks = %v", n)
	}
}

// A forward carries the headers the owner's route keys and answers by (tenant, client profile), never credentials:
// Authorization, cookies, the peers' token, the operator's forwarded credential headers, or hop-by-hop framing.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_ForwardCarriesNoCredentials(t *testing.T) {
	p := &Proxy{forwardHeaders: []string{"x-grafana-id-token"}}
	src := http.Header{
		"X-Scope-Orgid":      {"team-a"},
		"X-Query-Tags":       {"Source=grafana-lokiexplore-app"},
		"User-Agent":         {"Grafana/13.0.0"},
		"Authorization":      {"Basic dXNlcjpwYXNz"},
		"Cookie":             {"grafana_session=secret"},
		"X-Peer-Token":       {"peer-secret"},
		"X-Grafana-Id-Token": {"user-token"},
		"Connection":         {"keep-alive"},
		"Accept-Encoding":    {"gzip"},
		fleetFlightKeyHeader: {"forged"},
	}
	dst := http.Header{}
	p.fleetForwardHeader(dst, src)
	if len(dst) != 3 || dst.Get("X-Scope-OrgID") != "team-a" || dst.Get("X-Query-Tags") == "" || dst.Get("User-Agent") == "" {
		t.Fatalf("forwarded %v", dst)
	}
}

// A forward between two replicas, an owner that was frozen and one that was busy, then both replicas shut down: every
// goroutine the fleet flight started (heartbeats, pooled connections to the owner, the owner's peer requests) returns.
//
// conformance: peer-cache-fleet-single-flight, shutdown-releases-background-work
func TestFleetFlight_ShutdownReturnsEveryGoroutine(t *testing.T) {
	runtime.GC()
	baseline := runtime.NumGoroutine()
	before := goroutineCreators()
	t.Run("fleet", func(t *testing.T) {
		fp := newFleetPeers(t, 2, nil)
		owner := fp.owner(t, fleetInstantTarget, "team-a")
		asker := 1 - owner
		fp.shortenOwnerTimeout(50 * time.Millisecond)
		if a := fp.get(t, asker, fleetInstantTarget, "team-a"); a.code != http.StatusOK {
			t.Fatalf("answer: %d %s", a.code, a.body)
		}
		fp.frozen[owner].Store(true)
		target := strings.Replace(fleetInstantTarget, "time=1700000000", "time=1700000060", 1)
		if a := fp.get(t, asker, target, "team-a"); a.code != http.StatusOK {
			t.Fatalf("answer with the owner frozen: %d %s", a.code, a.body)
		}
		fp.frozen[owner].Store(false)
	})
	http.DefaultClient.CloseIdleConnections()
	if report := settleGoroutines(baseline, before); report != "" {
		t.Fatalf("the fleet flight outlived Shutdown: %s", report)
	}
}

// A lone request for a cold key another replica owns, which VictoriaLogs fails, costs one call, as without the fleet
// flight: the owner relays the failure its error layer classified, with its status, text and headers, and the asking
// replica holds it for its class like its own.
//
// conformance: peer-cache-fleet-single-flight
func TestFleetFlight_LoneFailureCostsOneCall(t *testing.T) {
	for _, code := range []int32{http.StatusInternalServerError, http.StatusTooManyRequests} {
		t.Run(strconv.Itoa(int(code)), func(t *testing.T) {
			solo := newFleetPeers(t, 1, nil)
			solo.vl.fail.Store(code)
			want := solo.get(t, 0, fleetInstantTarget, "team-a")
			fp := newFleetPeers(t, 2, nil)
			owner := fp.owner(t, fleetInstantTarget, "team-a")
			asker := 1 - owner
			fp.vl.fail.Store(code)
			calls := fp.vl.statsCalls("/select/logsql/stats_query")
			got := fp.get(t, asker, fleetInstantTarget, "team-a")
			if n := fp.vl.statsCalls("/select/logsql/stats_query") - calls; n != 1 {
				t.Fatalf("a lone failing request made %d calls, want 1", n)
			}
			if got.code != want.code || got.body != want.body || got.header.Get("Content-Type") != want.header.Get("Content-Type") {
				t.Fatalf("relayed %d %q %s, alone %d %q %s", got.code, got.header.Get("Content-Type"), got.body, want.code, want.header.Get("Content-Type"), want.body)
			}
			// The failure is held on the asking replica for its class: an identical request within the TTL makes no call.
			again := fp.get(t, asker, fleetInstantTarget, "team-a")
			if n := fp.vl.statsCalls("/select/logsql/stats_query") - calls; n != 1 || again.body != want.body {
				t.Fatalf("the held failure: %d calls, %s", n, again.body)
			}
		})
	}
}

// A refusal VictoriaLogs answers to the key's owner is relayed to the asking replica with its class: one VictoriaLogs
// call for the fleet, one push of the refusal to the peers (the owner's), and the asking replica holds it for every
// window like its own.
//
// conformance: peer-cache-fleet-single-flight, semantics/error-cache-vl-refusal-peer-sync
func TestFleetFlight_RelayedRefusalIsPushedOnce(t *testing.T) {
	f := newPeerFleet(t, []string{"v1.53.0", "v1.53.0"}, answerParseRefusal, func(cfg *Config) { cfg.FleetFlight.Disabled = false })
	// A refusal is held for every window of its query: each try uses another query, so another key.
	target := func(n, shift int) string {
		return fmt.Sprintf("/loki/api/v1/query_range?query=%%7Bapp%%3D%%22api%d%%22%%7D&start=%d&end=%d&limit=100", n, 1700000000+shift, 1700003600+shift)
	}
	for n := 0; n < 40; n++ {
		calls := f.calls()
		remote := fleetMetric(f.proxies[1], `loki_vl_proxy_fleet_flight_requests_total{role="leader"}`)
		pushedBefore := f.proxies[1].peerSyncCounts[0].Load()
		first := flightGet(f.handler[0], context.Background(), target(n, 0), "team-a")
		if fleetMetric(f.proxies[1], `loki_vl_proxy_fleet_flight_requests_total{role="leader"}`) == remote {
			// Replica 0 owns this key: no relay to check. Let its push land before the next try counts pushes.
			waitFor(t, func() bool { return f.proxies[0].peerSyncCounts[0].Load() >= 1 })
			continue
		}
		if f.calls() != calls+1 || first.Code != http.StatusInternalServerError {
			t.Fatalf("relayed refusal: %d calls, %d %q", f.calls()-calls, first.Code, first.Body.String())
		}
		waitFor(t, func() bool { return f.proxies[1].peerSyncCounts[0].Load() == pushedBefore+1 })
		sentBy0 := f.proxies[0].peerSyncCounts[0].Load()
		again := flightGet(f.handler[0], context.Background(), target(n, 15), "team-a")
		if f.calls() != calls+1 || again.Code != first.Code || again.Body.String() != first.Body.String() {
			t.Fatalf("another window on the asking replica: %d calls, %d %q", f.calls()-calls, again.Code, again.Body.String())
		}
		time.Sleep(200 * time.Millisecond)
		if f.proxies[0].peerSyncCounts[0].Load() != sentBy0 {
			t.Fatal("the asking replica pushed the refusal the owner already pushed")
		}
		return
	}
	t.Fatal("no query whose key replica 1 owns")
}
