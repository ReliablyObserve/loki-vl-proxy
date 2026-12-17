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
// A scope is created by the first name a request learns, from a field-name listing or from the stream labels of an
// answer: a request of a scope that learned nothing reads no alias, through a view of its own that creates no state,
// so a request that learns no name (an answer without a dotted label, a label already known) evicts nothing.
//
// The store is bounded by construction, and one tenant's learning never takes room from another tenant while the
// store has room. A routed tenant (account, project and tenant-label filter: aliasTenantKey) has one budget of names,
// maxLearnedAliasesPerTenant, shared by its credential scopes, of which it keeps at most maxLearnedAliasScopesPerTenant;
// a scope that needs room past either drops the least recently used of its own tenant's other scopes, never another
// tenant's. Only the store's bounds take room from other tenants: past maxLearnedAliases names in all, the tenant
// holding the most names gives up its least recently used scope; past maxLearnedAliasTenants tenants, the least
// recently used of a sample of tenants goes (the number of tenants is the number of VictoriaLogs tenants requests are
// routed to). A name a scope has no room for is not learned and is read as written, as before it was learned. Every
// dropped scope and every learning that skipped names counts in loki_vl_proxy_internal_operation_total
// {operation="learned_aliases", outcome="evicted"|"saturated"}. Nothing expires by time and the admin cache flush
// keeps them, as the tenant's stream label names (plain_stream_labels.go): the aliases describe the fields a tenant
// stores, and dropping them would send its queries to the name as written until a listing teaches them again. A
// field-mapping reload builds a new translator, so every scope starts over; a tenant-map reload changes the routed
// tenant of a remapped org, so it reads the aliases of its new tenant. The store lives in memory only: it is never
// written to disk or sent to a peer.
const (
	maxLearnedAliasTenants         = 1024
	maxLearnedAliasScopesPerTenant = 64
	maxLearnedAliasesPerTenant     = 1 << 14
	maxLearnedAliases              = 1 << 17
	// aliasEvictionSample is how many tenants a tenant-slot eviction compares: the least recently used of them goes.
	aliasEvictionSample = 16
)

// aliasMemoIDs numbers every store and scope of the process: the memo keys they give (aliasMemoKey) are never reused,
// not even by the translator a field-mapping reload builds.
var aliasMemoIDs atomic.Uint64

// aliasScopeKey is the VictoriaLogs data a request reads: the routed account and project, the tenant-label filter that
// confines it, and the keyed digest of the credentials it forwards to VictoriaLogs ("" for none).
type aliasScopeKey struct{ account, project, filter, auth string }

// aliasTenantKey is the routed tenant of a scope: its key without the credentials.
type aliasTenantKey struct{ account, project, filter string }

func (k aliasScopeKey) tenant() aliasTenantKey { return aliasTenantKey{k.account, k.project, k.filter} }

// learnedAliasStore holds the learned aliases of every scope of one translator.
type learnedAliasStore struct {
	mu      sync.RWMutex
	scopes  map[aliasScopeKey]*learnedAliasScope
	tenants map[aliasTenantKey]*aliasTenant // guarded by mu
	clock   atomic.Uint64                   // last use of a scope, for eviction
	entries int64                           // names held by all scopes, guarded by mu
	// The bounds (maxLearnedAliasTenants, maxLearnedAliasScopesPerTenant, maxLearnedAliasesPerTenant,
	// maxLearnedAliases; tests set smaller ones).
	maxTenants         int
	maxScopesPerTenant int
	maxPerTenant       int64
	maxEntries         int64
	// observe counts an outcome (note); the proxy sets it to its internal operation metric.
	observe func(outcome string)
	// memoKey is the memo key of text that read no learned alias: the configured translator and the views of scopes
	// that learned nothing.
	memoKey string
}

// aliasTenant is a routed tenant's credential scopes and the names they hold, guarded by the store's mu.
type aliasTenant struct {
	scopes  map[string]*learnedAliasScope // by credential digest
	entries int64
}

// learnedAliasScope is one scope's learned aliases and the translator view that reads and teaches them.
type learnedAliasScope struct {
	key     aliasScopeKey
	tenant  *aliasTenant
	memoKey string // "\x00aliases:<id>\x00", unique in the process
	used    atomic.Uint64
	evicted atomic.Bool

	mu        sync.RWMutex
	lokiToVL  map[string]string
	ambiguous map[string]struct{}
	// streamKept are the stream fields whose Loki name is the field's own where a stored field of that name is
	// renamed (a__b, a_, __x): they teach no alias from a listing of every field (LearnStreamFieldAliases).
	streamKept    map[string]struct{}
	anyStreamKept atomic.Bool // streamKept holds a name: the stored learners read it only then
	held          int64       // names reserved by and installed in this scope, guarded by the store's mu

	view *LabelTranslator // guarded by the store's mu
}

func newLearnedAliasStore() *learnedAliasStore {
	return &learnedAliasStore{
		scopes:             make(map[aliasScopeKey]*learnedAliasScope),
		tenants:            make(map[aliasTenantKey]*aliasTenant),
		maxTenants:         maxLearnedAliasTenants,
		maxScopesPerTenant: maxLearnedAliasScopesPerTenant,
		maxPerTenant:       maxLearnedAliasesPerTenant,
		maxEntries:         maxLearnedAliases,
		memoKey:            "\x00aliases:" + strconv.FormatUint(aliasMemoIDs.Add(1), 36) + "\x00",
	}
}

// observeLearnedAliases counts the outcomes of lt's alias store (a dropped scope, names not learned for lack of room)
// in loki_vl_proxy_internal_operation_total{operation="learned_aliases"}.
func (p *Proxy) observeLearnedAliases(lt *LabelTranslator) {
	if lt == nil || lt.learnedScopes == nil {
		return
	}
	lt.learnedScopes.observe = func(outcome string) {
		p.observeInternalOperation(context.Background(), "learned_aliases", outcome, 0)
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
	// The request's routing holds the translator as it was when the request started (read under configMu).
	routing := p.routingForContext(ctx)
	lt := routing.translator
	if lt == nil || lt.style != LabelStyleUnderscores || lt.learnedScopes == nil {
		return lt
	}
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
// makes it ambiguous. The scope is created on the first name it learns. New names are reserved from the tenant's and
// the store's budgets before they are installed, so concurrent learners never pass a bound.
func (s *learnedAliasStore) learn(view *LabelTranslator, buckets map[string]map[string]struct{}, kept []string) {
	sc := view.learned
	if sc == nil || sc.evicted.Load() {
		// The view's scope learned nothing yet, or was dropped: learn into the live scope of its key.
		if sc = s.lookup(*view.scopeKey); sc == nil {
			sc = s.register(view)
		}
	}
	sc.mu.RLock()
	fresh := int64(0)
	for alias := range buckets {
		_, learned := sc.lokiToVL[alias]
		_, ambiguous := sc.ambiguous[alias]
		if !learned && !ambiguous {
			fresh++
		}
	}
	for _, field := range kept {
		if _, known := sc.streamKept[field]; !known {
			fresh++
		}
	}
	sc.mu.RUnlock()
	granted := s.reserve(sc, fresh) // names this call may add; what it does not use is given back
	added, dropped := int64(0), int64(0)
	skipped := granted < fresh
	sc.mu.Lock()
	if !sc.evicted.Load() {
		for alias, bucket := range buckets {
			existing, learned := sc.lokiToVL[alias]
			if _, ambiguous := sc.ambiguous[alias]; ambiguous {
				continue
			}
			if !learned && added >= granted {
				// No room: the alias stays unresolved (read as written), as an ambiguous one is.
				skipped = true
				continue
			}
			if len(bucket) != 1 {
				if !learned {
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
			if sc.lokiToVL == nil {
				sc.lokiToVL = make(map[string]string)
			}
			sc.lokiToVL[alias] = candidate
			added++
		}
		// A stream field that keeps its name teaches no alias, and an alias a listing of every field taught for it
		// before this stream listing is dropped (the field is the stream label of Loki's name for it, not a stored
		// field of that name).
		for _, field := range kept {
			if _, known := sc.streamKept[field]; known {
				continue
			}
			if added >= granted {
				skipped = true
				break
			}
			if sc.streamKept == nil {
				sc.streamKept = make(map[string]struct{})
			}
			sc.streamKept[field] = struct{}{}
			sc.anyStreamKept.Store(true)
			added++
			if alias := view.ToLoki(field); sc.lokiToVL[alias] == field {
				delete(sc.lokiToVL, alias)
				dropped++ // its name is given back below
			}
		}
	}
	sc.mu.Unlock()
	if given := granted - added + dropped; given > 0 {
		s.release(sc, given)
	}
	if skipped {
		s.note("saturated")
	}
}

// reserve takes up to n names for sc from its tenant's budget and the store's, making room first: within sc's own
// tenant for the tenant's budget, and from the tenant holding the most names for the store's. It returns how many it
// took.
func (s *learnedAliasStore) reserve(sc *learnedAliasScope, n int64) int64 {
	if n <= 0 {
		return 0
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if sc.evicted.Load() {
		return 0
	}
	t := sc.tenant
	for t.entries+n > s.maxPerTenant && s.evictInTenantLocked(t, sc) {
	}
	for s.entries+n > s.maxEntries && s.evictLargestLocked(sc) {
	}
	take := aliasRoom(n, s.maxPerTenant-t.entries, s.maxEntries-s.entries)
	if take <= 0 {
		return 0
	}
	t.entries += take
	s.entries += take
	sc.held += take
	return take
}

// release gives back n names sc reserved and did not use.
func (s *learnedAliasStore) release(sc *learnedAliasScope, n int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if sc.evicted.Load() {
		return // its names were given back when it was dropped
	}
	sc.tenant.entries -= n
	s.entries -= n
	sc.held -= n
}

func aliasRoom(values ...int64) int64 {
	m := values[0]
	for _, v := range values[1:] {
		if v < m {
			m = v
		}
	}
	return m
}

// note counts an outcome of the store (a dropped scope, names not learned for lack of room) as an internal
// operation, learned_aliases.
func (s *learnedAliasStore) note(outcome string) {
	if s.observe != nil {
		s.observe(outcome)
	}
}

func (s *learnedAliasStore) lookup(key aliasScopeKey) *learnedAliasScope {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.scopes[key]
}

// register creates the scope of view (or returns the one another request created): a tenant at its bound of credential
// scopes gives up its least recently used one, and the store at its bound of tenants gives up the least recently used
// of a sample of the other tenants.
func (s *learnedAliasStore) register(view *LabelTranslator) *learnedAliasScope {
	key := *view.scopeKey
	s.mu.Lock()
	defer s.mu.Unlock()
	if sc := s.scopes[key]; sc != nil && !sc.evicted.Load() {
		return sc
	}
	tk := key.tenant()
	t := s.tenants[tk]
	if t == nil {
		for len(s.tenants) >= s.maxTenants && s.evictTenantLocked() {
		}
		t = &aliasTenant{scopes: make(map[string]*learnedAliasScope, 1)}
		s.tenants[tk] = t
	}
	for len(t.scopes) >= s.maxScopesPerTenant && s.evictInTenantLocked(t, nil) {
	}
	sc := &learnedAliasScope{key: key, tenant: t, memoKey: "\x00aliases:" + strconv.FormatUint(aliasMemoIDs.Add(1), 36) + "\x00"}
	cp := *view
	cp.learned, cp.scopeKey = sc, &sc.key
	sc.view = &cp
	sc.used.Store(s.clock.Add(1))
	s.scopes[key] = sc
	t.scopes[key.auth] = sc
	return sc
}

// evictInTenantLocked drops the least recently used scope of t other than keep. s.mu is held.
func (s *learnedAliasStore) evictInTenantLocked(t *aliasTenant, keep *learnedAliasScope) bool {
	var oldest *learnedAliasScope
	for _, sc := range t.scopes {
		if sc != keep && (oldest == nil || sc.used.Load() < oldest.used.Load()) {
			oldest = sc
		}
	}
	if oldest == nil {
		return false
	}
	s.dropLocked(oldest)
	return true
}

// evictLargestLocked drops the least recently used scope (other than keep) of the tenant holding the most names: the
// store's budget is taken from the tenant that uses most of it. s.mu is held.
func (s *learnedAliasStore) evictLargestLocked(keep *learnedAliasScope) bool {
	var largest *aliasTenant
	for _, t := range s.tenants {
		if len(t.scopes) == 1 && t.scopes[keep.key.auth] == keep {
			continue
		}
		if largest == nil || t.entries > largest.entries {
			largest = t
		}
	}
	if largest == nil {
		return false
	}
	return s.evictInTenantLocked(largest, keep)
}

// evictTenantLocked drops every scope of the least recently used of up to aliasEvictionSample tenants (map order is
// random, so the sample differs each time). s.mu is held.
func (s *learnedAliasStore) evictTenantLocked() bool {
	var oldest *aliasTenant
	var oldestUsed uint64
	seen := 0
	for _, t := range s.tenants {
		used := uint64(0)
		for _, sc := range t.scopes {
			used = max(used, sc.used.Load())
		}
		if oldest == nil || used < oldestUsed {
			oldest, oldestUsed = t, used
		}
		if seen++; seen >= aliasEvictionSample {
			break
		}
	}
	if oldest == nil {
		return false
	}
	for _, sc := range oldest.scopes {
		s.dropLocked(sc)
	}
	return true
}

// dropLocked drops sc: a request that resolved its view keeps reading its aliases; it learns nothing more. s.mu is
// held.
func (s *learnedAliasStore) dropLocked(sc *learnedAliasScope) {
	sc.evicted.Store(true)
	delete(s.scopes, sc.key)
	t := sc.tenant
	delete(t.scopes, sc.key.auth)
	t.entries -= sc.held
	s.entries -= sc.held
	sc.held = 0
	if len(t.scopes) == 0 {
		delete(s.tenants, sc.key.tenant())
	}
	s.note("evicted")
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

// isStreamKept reports a stream field the scope knows keeps its name; false for a nil scope.
func (sc *learnedAliasScope) isStreamKept(field string) bool {
	if sc == nil || !sc.anyStreamKept.Load() {
		return false
	}
	sc.mu.RLock()
	defer sc.mu.RUnlock()
	_, ok := sc.streamKept[field]
	return ok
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
