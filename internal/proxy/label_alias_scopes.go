package proxy

import (
	"context"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
)

// Learned field aliases are kept per tenant and auth scope.
//
// Under -label-style=underscores the proxy learns, from the field names VictoriaLogs lists and from the stream labels
// of its answers, that a Loki name such as x_y_z stands for a stored field x.y.z, and rewrites the label of a query to
// that field (LabelTranslator.ToVL). The names come from one tenant's data, read with one user's credentials, so they
// teach only that tenant and auth scope: the same scope the field-name caches they are read from are keyed by
// (metadataFieldNamesCacheKey). Another tenant storing its own field x_y_z keeps reading it.
//
// The store is bounded by construction: at most maxLearnedAliasScopes scopes, at most maxLearnedAliasesPerScope
// names in one scope and maxLearnedAliases names in all; the least recently used scope is dropped past a bound, and a
// scope at its own bound learns no new name (the name is then read as written, as before it was learned). Nothing
// expires by time and the admin cache flush keeps them, as the tenant's stream label names (plain_stream_labels.go):
// the aliases describe the fields a tenant stores, and dropping them would send its queries to the name as written
// until a listing teaches them again. A field-mapping reload builds a new translator and so drops every scope, and a
// tenant-map reload changes the routing digest of every scope key, so a tenant remapped to another VictoriaLogs
// account starts with none. The store lives in memory only: it is never written to disk or sent to a peer.
const (
	maxLearnedAliasScopes     = 1024
	maxLearnedAliasesPerScope = 8192
	maxLearnedAliases         = 1 << 17
)

// aliasScopeKey is the scope learned aliases are kept under: the org ID as sent and the request's auth fingerprint
// (fingerprintFromCtx: the routing digest of the org, and forwarded credentials only as a keyed digest).
type aliasScopeKey struct{ org, auth string }

// learnedAliasStore holds the learned aliases of every scope of one translator.
type learnedAliasStore struct {
	mu      sync.RWMutex
	scopes  map[aliasScopeKey]*learnedAliasScope
	nextID  uint64
	clock   atomic.Uint64 // last use of a scope, for the LRU bound
	entries atomic.Int64  // names held by all scopes
}

// learnedAliasScope is one scope's learned aliases and the translator view that reads and teaches them.
type learnedAliasScope struct {
	id      uint64 // unique per scope incarnation
	memoKey string // "\x00aliases:<id>\x00": in-memory memo keys of text that read the aliases carry it
	store   *learnedAliasStore
	used    atomic.Uint64

	mu        sync.RWMutex
	lokiToVL  map[string]string
	ambiguous map[string]struct{}
	evicted   bool

	view *LabelTranslator // guarded by store.mu
}

func newLearnedAliasStore() *learnedAliasStore {
	return &learnedAliasStore{scopes: make(map[aliasScopeKey]*learnedAliasScope)}
}

// labelsFor is the label translator of the request's tenant and auth scope: the configured translator, reading and
// teaching the aliases learned in that scope. Call it once per request path, not per entry.
func (p *Proxy) labelsFor(ctx context.Context) *LabelTranslator {
	return p.labelTranslator.forAliasScope(p.aliasScopeOf(ctx))
}

// aliasScopeOf is the scope key of a request's context, as metadataFieldNamesCacheKey scopes the field names.
func (p *Proxy) aliasScopeOf(ctx context.Context) aliasScopeKey {
	key := aliasScopeKey{org: getOrgID(ctx)}
	if origReq, ok := ctx.Value(origRequestKey).(*http.Request); ok && origReq != nil {
		key.auth = p.fingerprintFromCtx(ctx, origReq)
	}
	return key
}

// forAliasScope is the view of lt for one scope. Only -label-style=underscores learns aliases; another style returns
// lt itself.
func (lt *LabelTranslator) forAliasScope(key aliasScopeKey) *LabelTranslator {
	if lt == nil || lt.style != LabelStyleUnderscores || lt.learnedScopes == nil {
		return lt
	}
	return lt.learnedScopes.view(lt, key)
}

// aliasScopeID identifies the scope whose aliases lt reads, 0 for none.
func (lt *LabelTranslator) aliasScopeID() uint64 {
	if lt == nil || lt.learned == nil {
		return 0
	}
	return lt.learned.id
}

// aliasMemoKey is the text in-memory memos of text computed through ToVL (the translation cache, the field value
// memo, the grouping-name memo) add to their keys, so a scope never reads another scope's text: unique per scope
// incarnation, "" for a translator that reads no learned alias.
func (lt *LabelTranslator) aliasMemoKey() string {
	if lt == nil || lt.learned == nil {
		return ""
	}
	return lt.learned.memoKey
}

func (s *learnedAliasStore) view(base *LabelTranslator, key aliasScopeKey) *LabelTranslator {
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
	s.mu.Lock()
	defer s.mu.Unlock()
	sc = s.scopes[key]
	if sc == nil {
		for len(s.scopes) >= maxLearnedAliasScopes {
			s.evictOldestLocked(nil)
		}
		s.nextID++
		sc = &learnedAliasScope{id: s.nextID, memoKey: "\x00aliases:" + strconv.FormatUint(s.nextID, 36) + "\x00", store: s}
		s.scopes[key] = sc
	}
	if sc.view == nil {
		cp := *base
		cp.learned = sc
		sc.view = &cp
	}
	sc.used.Store(s.clock.Add(1))
	return sc.view
}

// evictOldestLocked drops the least recently used scope other than keep. s.mu is held.
func (s *learnedAliasStore) evictOldestLocked(keep *learnedAliasScope) bool {
	var oldestKey aliasScopeKey
	var oldest *learnedAliasScope
	for k, sc := range s.scopes {
		if sc == keep {
			continue
		}
		if oldest == nil || sc.used.Load() < oldest.used.Load() {
			oldestKey, oldest = k, sc
		}
	}
	if oldest == nil {
		return false
	}
	delete(s.scopes, oldestKey)
	oldest.mu.Lock()
	oldest.evicted = true
	n := len(oldest.lokiToVL) + len(oldest.ambiguous)
	oldest.lokiToVL, oldest.ambiguous = nil, nil
	oldest.mu.Unlock()
	s.entries.Add(-int64(n))
	return true
}

// trim drops the least recently used scopes other than keep while all scopes hold more than maxLearnedAliases names.
func (s *learnedAliasStore) trim(keep *learnedAliasScope) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for s.entries.Load() > maxLearnedAliases && s.evictOldestLocked(keep) {
	}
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

// learn installs the aliases of buckets (alias -> the VL fields it names), except the names of explicit and the
// known OTel names, which always win: an alias naming exactly one field maps to it unless it is ambiguous or already
// maps to another field, which makes it ambiguous. A scope at its bound learns no new name: the alias stays
// unresolved, as an ambiguous one is.
func (sc *learnedAliasScope) learn(buckets map[string]map[string]struct{}, explicit map[string]string) {
	added := 0
	sc.mu.Lock()
	if sc.evicted {
		sc.mu.Unlock()
		return
	}
	for alias, bucket := range buckets {
		if _, ok := explicit[alias]; ok {
			continue
		}
		if _, ok := knownUnderscoreToDot[alias]; ok {
			continue
		}
		existing, learned := sc.lokiToVL[alias]
		if _, ambiguous := sc.ambiguous[alias]; ambiguous {
			continue
		}
		full := len(sc.lokiToVL)+len(sc.ambiguous) >= maxLearnedAliasesPerScope
		if len(bucket) != 1 {
			if !learned && full {
				continue
			}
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
		if full {
			continue
		}
		if sc.lokiToVL == nil {
			sc.lokiToVL = make(map[string]string)
		}
		sc.lokiToVL[alias] = candidate
		added++
	}
	sc.mu.Unlock()
	if added > 0 && sc.store.entries.Add(int64(added)) > maxLearnedAliases {
		sc.store.trim(sc)
	}
}

// markAmbiguous makes alias ambiguous: it resolves to no field from now on. sc.mu is held.
func (sc *learnedAliasScope) markAmbiguous(alias string) {
	if sc.ambiguous == nil {
		sc.ambiguous = make(map[string]struct{})
	}
	sc.ambiguous[alias] = struct{}{}
	delete(sc.lokiToVL, alias)
}
