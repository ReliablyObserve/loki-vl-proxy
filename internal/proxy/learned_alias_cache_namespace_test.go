package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// Cached answers of builds that kept learned field aliases in one map for all
// tenants are never read by a build that keeps them per tenant: the routing
// namespace of a proxy that learns aliases (-label-style=underscores) ends with
// learnedAliasesPerTenantVersion, and every cache identity carries it. A proxy
// that learns no alias keeps its identities.

// legacyRoutingNamespace is p's routing namespace as builds before the marker
// computed it.
func legacyRoutingNamespace(p *Proxy) string {
	data, _ := json.Marshal(p.routingNamespaceParts(p.routingForContext(context.Background())))
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// asLegacyBuild makes p compute every cache identity as a build before the
// marker did.
func asLegacyBuild(p *Proxy) {
	legacy := legacyRoutingNamespace(p)
	p.configMu.Lock()
	p.routingNamespace = legacy
	p.configMu.Unlock()
}

// Every key builder that reads the tenant scope changes under the learned-alias
// marker in the profile that learns aliases, with and without forwarded
// credentials, and keeps every key byte for byte in the profile that learns none.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasNamespaceFencesEveryScopedKey(t *testing.T) {
	for _, tc := range []struct {
		name    string
		style   LabelStyle
		fenced  bool
		headers map[string]string
	}{
		{"underscores", LabelStyleUnderscores, true, nil},
		{"underscores, an org", LabelStyleUnderscores, true, map[string]string{"X-Scope-OrgID": "team-a"}},
		{"underscores, forwarded credentials", LabelStyleUnderscores, true, map[string]string{"X-Scope-OrgID": "team-a", "Authorization": "Basic YWxpY2U6cHc="}},
		{"passthrough", LabelStylePassthrough, false, nil},
		{"passthrough, an org", LabelStylePassthrough, false, map[string]string{"X-Scope-OrgID": "team-a"}},
		{"unset style", "", false, map[string]string{"X-Scope-OrgID": "team-a"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := credentialTestProxy(t, func(c *Config) {
				c.CacheKeySecret = "fleet-1"
				c.LabelStyle = tc.style
			})
			request := func() *http.Request {
				target := "/loki/api/v1/query_range?query=" + url.QueryEscape(`{app="api"} | x_y_z="p1"`) + "&start=1700000000&end=1700003600&step=60"
				r := httptest.NewRequest(http.MethodGet, target, nil)
				for k, v := range tc.headers {
					r.Header.Set(k, v)
				}
				return r
			}
			current := credentialScopedKeys(t, p, request())
			legacy := legacyRoutingNamespace(p)
			if (legacy != p.routingNamespace) != tc.fenced {
				t.Fatalf("namespace changed=%v, want %v", legacy != p.routingNamespace, tc.fenced)
			}
			asLegacyBuild(p)
			old := credentialScopedKeys(t, p, request())
			if len(current) != len(old) || len(current) < 12 {
				t.Fatalf("key families: %d now, %d before", len(current), len(old))
			}
			for name, key := range current {
				if same := old[name] == key; same == tc.fenced {
					t.Errorf("%s: key equal to the earlier build's=%v (fenced=%v)\n now: %q\n old: %q", name, same, tc.fenced, key, old[name])
				}
			}
		})
	}
}

// The marker is constant: learning aliases, for any tenant, never changes a
// cache identity, so keys do not fragment as tenants list their fields.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasNamespaceIgnoresLearnedAliases(t *testing.T) {
	p := credentialTestProxy(t, func(c *Config) { c.LabelStyle = LabelStyleUnderscores })
	r := credentialRequest("team-a", "", "")
	before := credentialScopedKeys(t, p, r)
	namespace := p.routingNamespace
	for _, org := range []string{"", "team-a", "team-b"} {
		ctx := context.WithValue(context.Background(), orgIDKey, org)
		p.labelsFor(ctx).LearnFieldAliases([]string{"x.y.z", "service.name", "a.b"})
	}
	if p.routingNamespace != namespace || p.buildRoutingNamespace(p.routingForContext(context.Background())) != namespace {
		t.Fatal("learning aliases changed the routing namespace")
	}
	after := credentialScopedKeys(t, p, credentialRequest("team-a", "", ""))
	for name, key := range before {
		if after[name] != key {
			t.Errorf("%s: learning aliases changed the key\n before: %q\n after:  %q", name, key, after[name])
		}
	}
}

// aliasNSBackend is a VictoriaLogs stand-in answering every read the request
// battery makes, with the tenant's pod stored as x.y.z.
func aliasNSBackend(t *testing.T, ts time.Time) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	calls := new(atomic.Int64)
	sec := ts.Unix()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		switch r.URL.Path {
		case "/select/logsql/query":
			w.Header().Set("Content-Type", "application/x-ndjson")
			fmt.Fprintf(w, "{\"_time\":%q,\"_msg\":\"ok\",\"_stream\":\"{app=\\\"api\\\"}\",\"app\":\"api\",\"x.y.z\":\"p1\"}\n", ts.UTC().Format(time.RFC3339Nano))
		case "/select/logsql/stats_query_range":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"x.y.z":"p1"},"values":[[%d,"1"]]}]}}`, sec)
		case "/select/logsql/stats_query":
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"x.y.z":"p1"},"value":[%d,"1"]}]}}`, sec)
		case "/select/logsql/field_names", "/select/logsql/stream_field_names":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"values":[{"value":"app","hits":1},{"value":"x.y.z","hits":1}]}`))
		case "/select/logsql/field_values", "/select/logsql/stream_field_values":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"values":[{"value":"p1","hits":1}]}`))
		case "/select/logsql/hits":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"hits":[]}`))
		default:
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"values":[]}`))
		}
	}))
	t.Cleanup(srv.Close)
	return srv, calls
}

// aliasNSBattery is the requests whose answers depend on the learned alias of
// x_y_z, over a settled window.
func aliasNSBattery(ts time.Time) []string {
	start := strconv.FormatInt(ts.Add(-30*time.Minute).UnixNano(), 10)
	end := strconv.FormatInt(ts.Add(30*time.Minute).UnixNano(), 10)
	window := "&start=" + start + "&end=" + end
	q := func(s string) string { return url.QueryEscape(s) }
	return []string{
		"/loki/api/v1/labels?query=" + q(`{app="api"}`) + window,
		"/loki/api/v1/label/x_y_z/values?query=" + q(`{app="api"}`) + window,
		"/loki/api/v1/query_range?limit=100&query=" + q(`{app="api"} | x_y_z="p1"`) + window,
		"/loki/api/v1/query_range?step=60&query=" + q(`sum by (x_y_z) (count_over_time({app="api"} | x_y_z="p1" [1m]))`) + window,
		"/loki/api/v1/series?match[]=" + q(`{app="api"}`) + window,
		"/loki/api/v1/detected_fields?query=" + q(`{app="api"} | x_y_z="p1"`) + window,
	}
}

type aliasNSNode struct {
	srv     *httptest.Server
	handler atomic.Pointer[http.Handler]
	c       *cache.Cache
	dc      *cache.DiskCache
	pc      *cache.PeerCache
	p       *Proxy
}

type aliasNSOpen struct {
	backend string
	legacy  bool
	disk    string       // the disk tier's file, "" for none
	shared  *cache.Cache // the memory tier of another process, nil for its own
	peers   []string
	restore bool // pull the peers' entries at start (an empty disk)
}

func aliasNSNodes(t *testing.T, n int) []*aliasNSNode {
	t.Helper()
	nodes := make([]*aliasNSNode, n)
	for i := range nodes {
		node := &aliasNSNode{}
		node.handler.Store(ptrHandler(http.NotFoundHandler()))
		node.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			(*node.handler.Load()).ServeHTTP(w, r)
		}))
		t.Cleanup(node.srv.Close)
		nodes[i] = node
	}
	return nodes
}

func (n *aliasNSNode) addr() string { return n.srv.Listener.Addr().String() }

func (n *aliasNSNode) open(t *testing.T, o aliasNSOpen) {
	t.Helper()
	cfg := Config{
		BackendURL: o.backend, LogLevel: "error", DisableLabelsCacheWarm: true, DebugVLCallsHeader: true,
		LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated,
	}
	n.c = o.shared
	if n.c == nil {
		n.c = cache.NewWithMaxBytes(time.Minute, 4000, 32<<20)
	}
	if o.disk != "" {
		dc, err := cache.NewDiskCache(cache.DiskCacheConfig{Path: o.disk, FlushInterval: 10 * time.Millisecond})
		if err != nil {
			t.Fatal(err)
		}
		n.dc = dc
		n.c.SetL2(dc)
	}
	if len(o.peers) > 0 {
		n.pc = cache.NewPeerCache(cache.PeerConfig{
			SelfAddr: n.addr(), DiscoveryType: "static", StaticPeers: strings.Join(o.peers, ","),
			AuthToken: "peer-secret", WriteThrough: true, ReplicationFactor: 2, Timeout: time.Second,
		})
		n.c.SetL3(n.pc)
		cfg.PeerCache, cfg.PeerAuthToken = n.pc, "peer-secret"
	}
	if o.restore {
		cfg.CacheStartupWarmBytes, cfg.CacheStartupWarmTimeout, cfg.CacheStartupPeerRestore = 1<<24, 10*time.Second, true
	}
	cfg.Cache = n.c
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if o.legacy {
		asLegacyBuild(p)
	}
	n.p = p
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	n.handler.Store(ptrHandler(mux))
	if o.restore {
		p.Init()
		waitWarmDone(t, p)
	}
}

// close stops the process; a memory tier shared with another process stays open.
func (n *aliasNSNode) close(t *testing.T, keepMemory bool) {
	t.Helper()
	n.handler.Store(ptrHandler(http.NotFoundHandler()))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = n.p.Shutdown(ctx)
	if n.dc != nil {
		n.dc.Flush()
	}
	if !keepMemory {
		n.c.Close()
	}
	if n.dc != nil {
		if err := n.dc.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if n.pc != nil {
		n.pc.Close()
	}
}

// serve sends the battery and returns each request's VictoriaLogs calls.
func (n *aliasNSNode) serve(t *testing.T, battery []string) []int {
	t.Helper()
	calls := make([]int, len(battery))
	for i, target := range battery {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		rec := httptest.NewRecorder()
		(*n.handler.Load()).ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", target, rec.Code, rec.Body.String())
		}
		c, err := strconv.Atoi(rec.Header().Get(vlBackendCallsHeader))
		if err != nil {
			t.Fatalf("%s: no %s header", target, vlBackendCallsHeader)
		}
		calls[i] = c
	}
	if n.dc != nil {
		n.dc.Flush()
	}
	return calls
}

func sumCalls(calls []int) int {
	total := 0
	for _, c := range calls {
		total += c
	}
	return total
}

// assertNoReuse holds a process after another build's to a cold start, request by
// request, and the control (a process of the writer's build) to reusing what
// the tier kept.
func assertNoReuse(t *testing.T, battery []string, cold, after, control []int) {
	t.Helper()
	for i := range battery {
		if cold[i] == 0 {
			t.Fatalf("%s: the cold request asked VictoriaLogs nothing", battery[i])
		}
		if after[i] != cold[i] {
			t.Errorf("%s: %d VictoriaLogs calls after the other build, %d cold: an entry crossed builds", battery[i], after[i], cold[i])
		}
	}
	if sumCalls(control) >= sumCalls(cold) {
		t.Fatalf("control reused nothing (%d calls, cold %d): the tier kept no entry, the check proves nothing", sumCalls(control), sumCalls(cold))
	}
	t.Logf("VictoriaLogs calls per request: cold %v, other build %v, same build %v", cold, after, control)
}

// An answer an earlier build cached is a miss for this build in every tier,
// and this build's answers are a miss for an earlier build: the memory tier,
// the disk tier across a restart, the peer tier in a rolling upgrade (both
// directions) and a peer bulk restore. A process of the writer's build reuses
// them (the control).
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasNamespaceOldEntriesMissInEveryTier(t *testing.T) {
	ts := time.Now().Add(-48 * time.Hour).Truncate(time.Minute)
	backend, _ := aliasNSBackend(t, ts)
	battery := aliasNSBattery(ts)

	t.Run("memory", func(t *testing.T) {
		nodes := aliasNSNodes(t, 3)
		shared := cache.NewWithMaxBytes(time.Minute, 4000, 32<<20)
		t.Cleanup(shared.Close)
		nodes[0].open(t, aliasNSOpen{backend: backend.URL, legacy: true, shared: shared})
		cold := nodes[0].serve(t, battery)
		nodes[0].close(t, true)
		nodes[1].open(t, aliasNSOpen{backend: backend.URL, shared: shared})
		after := nodes[1].serve(t, battery)
		nodes[1].close(t, true)
		nodes[2].open(t, aliasNSOpen{backend: backend.URL, legacy: true, shared: shared})
		control := nodes[2].serve(t, battery)
		nodes[2].close(t, true)
		assertNoReuse(t, battery, cold, after, control)
	})

	t.Run("disk across a restart", func(t *testing.T) {
		nodes := aliasNSNodes(t, 3)
		disk := filepath.Join(t.TempDir(), "cache.db")
		nodes[0].open(t, aliasNSOpen{backend: backend.URL, legacy: true, disk: disk})
		cold := nodes[0].serve(t, battery)
		nodes[0].close(t, false)
		nodes[1].open(t, aliasNSOpen{backend: backend.URL, disk: disk})
		after := nodes[1].serve(t, battery)
		nodes[1].close(t, false)
		nodes[2].open(t, aliasNSOpen{backend: backend.URL, legacy: true, disk: disk})
		control := nodes[2].serve(t, battery)
		nodes[2].close(t, false)
		assertNoReuse(t, battery, cold, after, control)
	})

	for _, writerLegacy := range []bool{true, false} {
		name := "peers, an earlier build first"
		if !writerLegacy {
			name = "peers, this build first"
		}
		t.Run(name, func(t *testing.T) {
			nodes := aliasNSNodes(t, 3)
			peers := []string{nodes[0].addr(), nodes[1].addr(), nodes[2].addr()}
			nodes[0].open(t, aliasNSOpen{backend: backend.URL, legacy: writerLegacy, peers: peers})
			nodes[1].open(t, aliasNSOpen{backend: backend.URL, legacy: !writerLegacy, peers: peers})
			cold := nodes[0].serve(t, battery)
			after := nodes[1].serve(t, battery)
			nodes[2].open(t, aliasNSOpen{backend: backend.URL, legacy: writerLegacy, peers: peers})
			control := nodes[2].serve(t, battery)
			for _, n := range nodes {
				n.close(t, false)
			}
			assertNoReuse(t, battery, cold, after, control)
		})
	}

	t.Run("peer bulk restore", func(t *testing.T) {
		nodes := aliasNSNodes(t, 3)
		peers := []string{nodes[0].addr(), nodes[1].addr(), nodes[2].addr()}
		nodes[0].open(t, aliasNSOpen{backend: backend.URL, legacy: true, peers: peers, disk: filepath.Join(t.TempDir(), "a.db")})
		cold := nodes[0].serve(t, battery)
		nodes[1].open(t, aliasNSOpen{backend: backend.URL, peers: peers, disk: filepath.Join(t.TempDir(), "b.db"), restore: true})
		restored := nodes[1].c.HandoverStats().PeerRestore
		after := nodes[1].serve(t, battery)
		nodes[2].open(t, aliasNSOpen{backend: backend.URL, legacy: true, peers: peers, disk: filepath.Join(t.TempDir(), "c.db"), restore: true})
		control := nodes[2].serve(t, battery)
		for _, n := range nodes {
			n.close(t, false)
		}
		if restored.RestoredEntries == 0 {
			t.Fatalf("the restore pulled nothing: %+v", restored)
		}
		t.Logf("restored from the earlier build: %d entries, %d bytes (never read)", restored.RestoredEntries, restored.RestoredBytes)
		assertNoReuse(t, battery, cold, after, control)
	})
}

// The pattern snapshot (-patterns-persist-path and its peer copy) finds an
// entry by tenant and query alone, so the routing namespace does not fence it:
// its own version does. A snapshot an earlier build saved is not restored from
// disk or from a peer, and an earlier build asking this one for its snapshot
// finds none.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasPatternSnapshotOfEarlierBuildNotRestored(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	defer backend.Close()
	payload := mustMarshalJSON(t, map[string]any{"status": "success", "data": []map[string]any{{
		"pattern": "user <_> logged in", "samples": [][]any{{"1710000000000000000", "user 1 logged in"}},
	}}})
	requestKey := patternsCacheKeyPrefix + "org:query=%7Bapp%3D%22web%22%7D&start=1&end=2"
	earlier := func(version int) []byte {
		now := time.Now().UTC().UnixNano()
		return mustMarshalJSON(t, patternsSnapshot{Version: version, SavedAtUnixNano: now, EntriesByKey: map[string]patternSnapshotEntry{
			requestKey: {Value: payload, UpdatedAtUnixNano: now, PatternCount: 1},
		}})
	}
	if patternsSnapshotCacheKey == "__patterns_snapshot:v1" {
		t.Fatal("the peer copy of the snapshot is stored under the key earlier builds read")
	}

	t.Run("disk", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "patterns.json")
		if err := os.WriteFile(path, earlier(1), 0o644); err != nil {
			t.Fatal(err)
		}
		p := newPatternPersistenceProxy(t, backend.URL, path, true)
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		ok, _, err := p.restorePatternsFromDisk()
		if err != nil || ok {
			t.Fatalf("restored an earlier build's snapshot: ok=%v err=%v", ok, err)
		}
		if _, ok := p.latestPatternSnapshotPayload(requestKey); ok {
			t.Fatal("an earlier build's pattern answer is served as the last snapshot")
		}
		if v, ok := p.cache.Get(requestKey); ok {
			t.Fatalf("an earlier build's pattern answer is cached: %q", v)
		}
		// This build's own snapshot restores.
		if err := os.WriteFile(path, earlier(patternsSnapshotVersion), 0o644); err != nil {
			t.Fatal(err)
		}
		if ok, _, err := p.restorePatternsFromDisk(); err != nil || !ok {
			t.Fatalf("this build's snapshot not restored: ok=%v err=%v", ok, err)
		}
		if _, ok := p.latestPatternSnapshotPayload(requestKey); !ok {
			t.Fatal("this build's snapshot entry is not served")
		}
	})

	t.Run("peers", func(t *testing.T) {
		var asked atomic.Value
		peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			asked.Store(r.URL.Query().Get("key"))
			_, _ = w.Write(earlier(1)) // a peer of an earlier build answering whatever key it is asked
		}))
		defer peer.Close()
		u, _ := url.Parse(peer.URL)
		p := newPatternPersistenceProxy(t, backend.URL, filepath.Join(t.TempDir(), "patterns.json"), true)
		t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
		p.peerCache = cache.NewPeerCache(cache.PeerConfig{SelfAddr: "127.0.0.1:3100", DiscoveryType: "static", StaticPeers: u.Host})
		t.Cleanup(p.peerCache.Close)
		if ok, _, _ := p.restorePatternsFromPeers(0); ok {
			t.Fatal("restored an earlier build's snapshot from a peer")
		}
		if got, _ := asked.Load().(string); got != patternsSnapshotCacheKey {
			t.Fatalf("asked the peer for %q", got)
		}
		if _, ok := p.latestPatternSnapshotPayload(requestKey); ok {
			t.Fatal("an earlier build's pattern answer from a peer is served as the last snapshot")
		}

		// An earlier build asks this one for the key it knows: not there.
		p.recordPatternSnapshotEntry(requestKey, payload, time.Now())
		if err := p.persistPatternsNow("test"); err != nil {
			t.Fatal(err)
		}
		if _, ok := p.cache.Get(patternsSnapshotCacheKey); !ok {
			t.Fatal("this build's snapshot is not offered to peers")
		}
		if _, ok := p.cache.Get("__patterns_snapshot:v1"); ok {
			t.Fatal("this build's snapshot is offered under the key earlier builds read")
		}
	})
}
