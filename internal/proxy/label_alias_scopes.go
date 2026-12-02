package proxy

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
)

// Learned field aliases are kept per VictoriaLogs tenant scope.
//
// Under -label-style=underscores the proxy learns, from the field names VictoriaLogs lists and from the stream labels
// of its answers, that a Loki name such as x_y_z stands for a stored field x.y.z, and rewrites the label of a query to
// that field (LabelTranslator.ToVL). The names come from the data one VictoriaLogs tenant scope holds, so they teach
// only that scope (aliasScopeKey): the routed VictoriaLogs tenant, the tenant-label filter that confines the request,
// and the keyed digest of the credentials forwarded to VictoriaLogs. Org IDs that reach the same data (no header,
// fake, 0 and default all read the default tenant) share their aliases; another tenant storing its own field x_y_z
// keeps reading it.
//
// A scope is created by its first learned name: a request of a scope that learned nothing reads no alias, through a
// view of its own that creates no state, so requests that only read never evict another scope's aliases.
//
// The store is bounded by construction: at most maxLearnedAliasScopes scopes and maxLearnedAliases names in all. A
// scope that needs room past either bound drops the least recently used of a sample of the other scopes, and a scope
// alone holding every name of the budget learns no further name (that name is read as written, as before it was
// learned). Nothing expires by time and the admin cache flush keeps them, as the tenant's stream label names
// (plain_stream_labels.go): the aliases describe the fields a tenant stores, and dropping them would send its queries
// to the name as written until a listing teaches them again. A field-mapping reload builds a new translator, so every
// scope starts over; a tenant-map reload changes the routed tenant of a remapped org, so it reads the aliases of its new
// tenant. The store lives in memory only: it is never written to disk or sent to a peer.
const (
	maxLearnedAliasScopes = 1024
	maxLearnedAliases     = 1 << 17
	// aliasEvictionSample is how many scopes an eviction compares: the least recently used of them goes.
	aliasEvictionSample = 16
)

// aliasMemoIDs numbers every store and scope of the process: the memo keys they give (aliasMemoKey) are never reused,
// not even by the translator a field-mapping reload builds.
var aliasMemoIDs atomic.Uint64

// aliasScopeKey is the VictoriaLogs data a request reads: the routed account and project, the tenant-label filter that
// confines it, and the keyed digest of the credentials it forwards to VictoriaLogs ("" for none).
type aliasScopeKey struct{ account, project, filter, auth string }

// learnedAliasStore holds the learned aliases of every scope of one translator.
type learnedAliasStore struct {
	mu      sync.RWMutex
	scopes  map[aliasScopeKey]*learnedAliasScope
	clock   atomic.Uint64 // last use of a scope, for eviction
	entries atomic.Int64  // names held by all scopes
	// maxScopes and maxEntries are the bounds (maxLearnedAliasScopes, maxLearnedAliases; tests set smaller ones).
	maxScopes  int
	maxEntries int64
	// memoKey is the memo key of text that read no learned alias: the configured translator and the views of scopes
	// that learned nothing.
	memoKey string
}

// learnedAliasScope is one scope's learned aliases and the translator view that reads and teaches them.
type learnedAliasScope struct {
	key     aliasScopeKey
	memoKey string // "\x00aliases:<id>\x00", unique in the process
	used    atomic.Uint64
	evicted atomic.Bool

	mu        sync.RWMutex
	lokiToVL  map[string]string
	ambiguous map[string]struct{}

	view *LabelTranslator // guarded by the store's mu
}

func newLearnedAliasStore() *learnedAliasStore {
	return &learnedAliasStore{
		scopes:     make(map[aliasScopeKey]*learnedAliasScope),
		maxScopes:  maxLearnedAliasScopes,
		maxEntries: maxLearnedAliases,
		memoKey:    "\x00aliases:" + strconv.FormatUint(aliasMemoIDs.Add(1), 36) + "\x00",
	}
}

// aliasViewMemo is a request's label translator view, resolved once: every step of the request reads the same
// aliases, even when a listing of the request teaches new ones or the scope is dropped meanwhile.
type aliasViewMemo struct {
	v atomic.Pointer[aliasViewEntry]
}

type aliasViewEntry struct {
	org string
	lt  *LabelTranslator
}

// labelsFor is the label translator of the request's VictoriaLogs tenant scope: the configured translator, reading
// and teaching the aliases learned in that scope. A request resolves it once (withRequestScope); a context without
// a request scope (a background read) resolves it on every call.
func (p *Proxy) labelsFor(ctx context.Context) *LabelTranslator {
	lt := p.labelTranslator
	if lt == nil || lt.style != LabelStyleUnderscores || lt.learnedScopes == nil {
		return lt
	}
	routing := p.routingForContext(ctx)
	memo := routing.aliases
	org := getOrgID(ctx)
	if memo != nil {
		if e := memo.v.Load(); e != nil && e.org == org {
			return e.lt
		}
	}
	view := lt.forAliasScope(p.aliasScopeOf(ctx, org, routing))
	if memo != nil {
		memo.v.CompareAndSwap(nil, &aliasViewEntry{org: org, lt: view})
		if e := memo.v.Load(); e != nil && e.org == org {
			return e.lt
		}
	}
	return view
}

// aliasScopeOf is the scope key of a request of org: the VictoriaLogs tenant resolveTenant routes it to, the
// tenant-label filter scopedTenantParams confines it with, and, when the request forwards credentials to
// VictoriaLogs, their keyed digest (fingerprintFromCtx). A trusted identity that labels only metrics and logs is not
// part of it.
func (p *Proxy) aliasScopeOf(ctx context.Context, org string, routing requestRouting) aliasScopeKey {
	var key aliasScopeKey
	route := p.resolveTenant(org, routing)
	switch route.kind {
	case tenantMapped:
		key.account, key.project = route.mapping.AccountID, route.mapping.ProjectID
	case tenantNumeric:
		key.account, key.project = org, "0"
	case tenantDefault:
		key.account, key.project = "0", "0"
	default: // never served: a scope of its own
		key.account, key.filter = tenantRefusedHeader, org
	}
	if value, filtered := p.tenantLabelFilter(org, routing); filtered {
		key.filter = routing.label + "\x00" + value
	}
	if origReq, ok := ctx.Value(origRequestKey).(*http.Request); ok && origReq != nil && p.forwardsCredential(origReq) {
		key.auth = p.fingerprintFromCtx(ctx, origReq)
	}
	return key
}

// forwardsCredential reports whether r forwards a header (-forward-headers) or a cookie (-forward-cookies) to
// VictoriaLogs.
func (p *Proxy) forwardsCredential(r *http.Request) bool {
	if p.forwardsCredentialHeader(r) {
		return true
	}
	if len(p.forwardCookies) == 0 {
		return false
	}
	for _, cookie := range r.Cookies() {
		if p.forwardCookies["*"] || p.forwardCookies[cookie.Name] {
			return true
		}
	}
	return false
}

// forAliasScope is the view of lt for one scope. Only -label-style=underscores learns aliases; another style returns
// lt itself. A scope that learned nothing gets a view of its own that reads no alias and creates the scope on its first
// learned name.
func (lt *LabelTranslator) forAliasScope(key aliasScopeKey) *LabelTranslator {
	if lt == nil || lt.style != LabelStyleUnderscores || lt.learnedScopes == nil {
		return lt
	}
	s := lt.learnedScopes
	s.mu.RLock()
	sc := s.scopes[key]
	var v *LabelTranslator
	if sc != nil {
		v = sc.view
	}
	s.mu.RUnlock()
	if v != nil {
		sc.used.Store(s.clock.Add(1))
		return v
	}
	if sc != nil {
		return s.viewOf(lt, sc)
	}
	pending := &struct {
		lt  LabelTranslator
		key aliasScopeKey
	}{lt: *lt, key: key}
	pending.lt.learned, pending.lt.scopeKey = nil, &pending.key
	return &pending.lt
}

// viewOf is sc's view, made again from lt after dropViews.
func (s *learnedAliasStore) viewOf(lt *LabelTranslator, sc *learnedAliasScope) *LabelTranslator {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sc.view == nil {
		cp := *lt
		cp.learned, cp.scopeKey = sc, &sc.key
		sc.view = &cp
	}
	sc.used.Store(s.clock.Add(1))
	return sc.view
}

// aliasMemoKey is the text in-memory memos of text computed through ToVL (the translation cache, the field value
// memo, the grouping-name memo) add to their keys: unique per scope, and per translator for the text that read no
// learned alias, so no scope and no later translator reads another's text. "" for a style that learns nothing.
func (lt *LabelTranslator) aliasMemoKey() string {
	switch {
	case lt == nil || lt.learnedScopes == nil || lt.style != LabelStyleUnderscores:
		return ""
	case lt.learned != nil:
		return lt.learned.memoKey
	default:
		return lt.learnedScopes.memoKey
	}
}

// learn installs into the scope of view the aliases of buckets (alias -> the VL fields it names; no explicit or known
// name): an alias naming exactly one field maps to it unless it is ambiguous or already maps to another field, which
// makes it ambiguous. The scope is created on the first name it learns.
func (s *learnedAliasStore) learn(view *LabelTranslator, buckets map[string]map[string]struct{}) {
	sc := view.learned
	if sc == nil || sc.evicted.Load() {
		// The view's scope learned nothing yet, or was dropped: learn into the live scope of its key.
		if sc = s.lookup(*view.scopeKey); sc == nil {
			sc = s.register(view, len(buckets))
		}
	}
	sc.mu.RLock()
	fresh := 0
	for alias := range buckets {
		_, learned := sc.lokiToVL[alias]
		_, ambiguous := sc.ambiguous[alias]
		if !learned && !ambiguous {
			fresh++
		}
	}
	sc.mu.RUnlock()
	if fresh > 0 && s.entries.Load()+int64(fresh) > s.maxEntries {
		s.makeRoom(sc, fresh)
	}
	budget := s.maxEntries - s.entries.Load()
	added := int64(0)
	sc.mu.Lock()
	if sc.evicted.Load() {
		sc.mu.Unlock()
		return
	}
	for alias, bucket := range buckets {
		existing, learned := sc.lokiToVL[alias]
		if _, ambiguous := sc.ambiguous[alias]; ambiguous {
			continue
		}
		if len(bucket) != 1 {
			if !learned {
				if added >= budget {
					continue // the budget is spent: the alias stays unresolved, as an ambiguous one
				}
				added++
			}
			sc.markAmbiguous(alias)
			continue
		}
		var candidate string
		for field := range bucket {
			candidate = field
		}
		if learned {
			if existing != candidate {
				sc.markAmbiguous(alias)
			}
			continue
		}
		if added >= budget {
			continue
		}
		if sc.lokiToVL == nil {
			sc.lokiToVL = make(map[string]string)
		}
		sc.lokiToVL[alias] = candidate
		added++
	}
	sc.mu.Unlock()
	s.entries.Add(added)
}

func (s *learnedAliasStore) lookup(key aliasScopeKey) *learnedAliasScope {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.scopes[key]
}

// register creates the scope of view (or returns the one another request created), making room among the scopes
// first.
func (s *learnedAliasStore) register(view *LabelTranslator, need int) *learnedAliasScope {
	key := *view.scopeKey
	if need > 0 && s.entries.Load()+int64(need) > s.maxEntries {
		s.makeRoom(nil, need)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sc := s.scopes[key]; sc != nil && !sc.evicted.Load() {
		return sc
	}
	for len(s.scopes) >= s.maxScopes && s.evictLocked(nil) {
	}
	sc := &learnedAliasScope{key: key, memoKey: "\x00aliases:" + strconv.FormatUint(aliasMemoIDs.Add(1), 36) + "\x00"}
	cp := *view
	cp.learned, cp.scopeKey = sc, &sc.key
	sc.view = &cp
	sc.used.Store(s.clock.Add(1))
	s.scopes[key] = sc
	return sc
}

// makeRoom drops scopes other than keep, least recently used of a sample first, until need more names fit.
func (s *learnedAliasStore) makeRoom(keep *learnedAliasScope, need int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.entries.Load()+int64(need) > s.maxEntries && s.evictLocked(keep) {
	}
}

// evictLocked drops the least recently used of up to aliasEvictionSample scopes other than keep (map order is
// random, so the sample differs each time). s.mu is held.
func (s *learnedAliasStore) evictLocked(keep *learnedAliasScope) bool {
	var oldestKey aliasScopeKey
	var oldest *learnedAliasScope
	seen := 0
	for k, sc := range s.scopes {
		if sc == keep {
			continue
		}
		if oldest == nil || sc.used.Load() < oldest.used.Load() {
			oldestKey, oldest = k, sc
		}
		if seen++; seen >= aliasEvictionSample {
			break
		}
	}
	if oldest == nil {
		return false
	}
	delete(s.scopes, oldestKey)
	oldest.evicted.Store(true)
	// A request that resolved the scope's view keeps reading its aliases; the scope learns nothing more.
	oldest.mu.RLock()
	n := len(oldest.lokiToVL) + len(oldest.ambiguous)
	oldest.mu.RUnlock()
	s.entries.Add(-int64(n))
	return true
}

// dropViews forgets the views, which copy the translator's settings: a setting changed after a view was made
// (SetTranslateOTel, SetFieldMappingLabelMode) reaches the next view. The learned aliases stay.
func (s *learnedAliasStore) dropViews() {
	if s == nil {
		return
	}
	s.mu.Lock()
	for _, sc := range s.scopes {
		sc.view = nil
	}
	s.mu.Unlock()
}

func (sc *learnedAliasScope) resolve(lokiLabel string) (string, bool) {
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	if _, ambiguous := sc.ambiguous[lokiLabel]; ambiguous {
		return "", false
	}
	mapped, ok := sc.lokiToVL[lokiLabel]
	return mapped, ok
}

// markAmbiguous makes alias ambiguous: it resolves to no field from now on. sc.mu is held.
func (sc *learnedAliasScope) markAmbiguous(alias string) {
	if sc.ambiguous == nil {
		sc.ambiguous = make(map[string]struct{})
	}
	sc.ambiguous[alias] = struct{}{}
	delete(sc.lokiToVL, alias)
}
