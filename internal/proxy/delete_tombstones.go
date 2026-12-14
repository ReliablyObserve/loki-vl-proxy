package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// Delete tombstones: Loki filters the lines of a pending delete request out of
// every log and metric read (its queriers apply every request not yet
// completed, learned through a per-tenant cache refreshed every five minutes by
// default, so from at once to five minutes after the request), while VictoriaLogs shows them until its delete task has
// rewritten the parts that hold them, node by node. A tombstone is a delete
// task the proxy knows of: the VictoriaLogs tenant it runs for, its task id and
// its filter. While a tenant has tombstones, the VictoriaLogs reads of a route
// Loki filters with its delete requests carry `extra_filters=-(<filter>)` for
// each (deleteFilterMode; registry case semantics/delete-hides-rows-at-once
// records which routes Loki filters, held by its stack test):
// the reads of rows of query, query_range and tail; the reads of rows and the
// field and stream listings of detected fields and detected field values,
// which Loki reads through its log select; nothing for index volume, index
// stats, patterns and detected labels, which Loki answers from its index and
// pattern ingester. VictoriaLogs ANDs the filters with the query and every
// subquery, so the rows the task will remove are left out at once, on this
// replica.
//
// A tombstone is created by this replica's delete handler (createDelete), by a
// peer's push (every replica of the ring hears a delete within a push: the
// everywhere class of the peer cache, as held refusals travel) and by the sync
// with VictoriaLogs' task list (/delete/active_tasks, every
// -delete-tombstone-sync-interval and at startup), which also retires a
// tombstone whose task is gone: a task leaves the list when every vlstorage
// node finished it. The list is the record: a replica that missed a push, or
// restarted, rebuilds from it; a task submitted to VictoriaLogs directly is
// found there too. A tombstone also expires after -delete-tombstone-max-age.
//
// Cache identity: the tenant's scope fingerprint (scopeFingerprint, which every
// cache identity of the tenant carries) gains the tenant's delete generation
// and the digest of its active task ids (deleteTombstones.scope). The
// generation is the largest task id the replica has seen for the tenant (a
// task id is VictoriaLogs' nanosecond timestamp of the request), stored in the
// primary cache so a restart finds it: keys go (g0, none) before a delete,
// (g1, D) while the task runs and (g1, none) after, never back, so an answer
// cached before the delete is not read again, and one computed under the
// tombstone, which is correct, ages out under its own key.
//
// How a replica learns the generation: from its own delete handler, from a
// push (the task id is the generation; the receiver stores it in its own
// cache) and from the task list. The creating replica pushes its tombstone
// again on each sync round while the task runs, so a peer that was down at
// the first push hears it once it is back. The stored generation is read
// again every deleteTombstoneGenRecheck from this replica's memory and disk
// alone, and from the peers once per tenant per process (the first request
// that names the tenant), so the request path never waits on a peer for it
// after that. What this does not cover, documented in registry case
// semantics/delete-hides-rows-at-once: a replica unreachable for the whole
// life of a task and the sync round after it keeps the old generation and
// may serve answers it or the peer tier cached before the delete, until they
// expire (the extent cache's hour, the answer cache's five minutes, settled
// answers as long as the operator keeps them).

const (
	// DefaultDeleteTombstoneSyncInterval is how often a replica reads VictoriaLogs' active delete tasks.
	DefaultDeleteTombstoneSyncInterval = time.Minute
	// DefaultDeleteTombstoneMaxAge bounds a tombstone's life when its task is never seen to end.
	DefaultDeleteTombstoneMaxAge = 7 * 24 * time.Hour
	// deleteTombstoneReadyWait is how long readiness waits for the first sync with VictoriaLogs.
	deleteTombstoneReadyWait = 30 * time.Second
	// deleteTombstoneGenTTL keeps a tenant's generation in the cache across restarts; a lost entry only costs
	// the tenant's cached answers once.
	deleteTombstoneGenTTL = answerSettledEpochTTL
	// deleteTombstoneGenRecheck bounds how often a replica re-reads a tenant's stored generation.
	deleteTombstoneGenRecheck = answerSettledEpochRecheck
	// deleteTombstoneRetiredFor is how long a retired task id is remembered, so a push of its tombstone that
	// arrives after the retirement (a buffered or reordered push) does not bring it back until the next sync.
	deleteTombstoneRetiredFor = time.Hour
	// deleteTombstoneGenMemoMax is the size of the per-tenant memo of delete generations; past it, the tenants with
	// no delete known are dropped and read again from the cache when next asked. A memo entry decides no client
	// answer: a dropped tenant's next request reads its stored generation again.
	deleteTombstoneGenMemoMax = answerSettledEpochMemoMax
	// deleteTombstoneGenKeyPrefix starts the cache keys of a tenant's delete generation.
	deleteTombstoneGenKeyPrefix = "delete-gen:v1:"
	// deleteTombstoneSyncKeyPrefix starts the peer keys of pushed tombstones.
	deleteTombstoneSyncKeyPrefix = cache.EverywherePrefix + "deltomb:v1:"
	// deleteTombstoneOperation labels the internal operation metrics of this file.
	deleteTombstoneOperation = "delete_tombstones"
	vlTailPath               = "/select/logsql/tail"
)

// vlTenant is a VictoriaLogs tenant, AccountID and ProjectID in decimal.
type vlTenant struct {
	Account string `json:"a"`
	Project string `json:"p"`
}

func (t vlTenant) String() string { return t.Account + ":" + t.Project }

// deleteTombstone is one delete task the proxy hides the rows of. Query, Start
// and End are the Loki request the task came from, known when a replica of the
// ring accepted it; a tombstone rebuilt from VictoriaLogs' list has only the
// filter.
type deleteTombstone struct {
	Tenant  vlTenant `json:"t"`
	TaskID  string   `json:"id"`
	Filter  string   `json:"f"`
	Query   string   `json:"q,omitempty"`
	Start   int64    `json:"s,omitempty"` // unix ns
	End     int64    `json:"e,omitempty"` // unix ns
	Created int64    `json:"c"`           // unix ms
	Expires int64    `json:"x"`           // unix ms
	// Retired marks a pushed retirement (a cancel): the task id is dropped.
	Retired bool `json:"r,omitempty"`
	// local marks a tombstone this replica's delete handler created: it is pushed again on each sync round while
	// the task runs, so a peer that missed the first push hears it (never serialized).
	local bool
	// heldAt is when this replica added the tombstone (unix ns, never serialized): a sync whose task list was read
	// before it does not retire it (the list could not have listed a task started after the read).
	heldAt int64
}

// deleteTombstones is a replica's set of tombstones, by VictoriaLogs tenant,
// with each tenant's delete generation.
type deleteTombstones struct {
	c      *cache.Cache // generation store; nil keeps generations in memory only
	maxAge time.Duration

	mu       sync.RWMutex
	byTenant map[vlTenant]map[string]*deleteTombstone
	gen      map[vlTenant]deleteGen
	scopes   map[vlTenant]string
	// retired remembers the task ids retired lately (until the unix ms), so a late push does not re-add one.
	retired map[vlTenant]map[string]int64

	// held is the number of tombstones in byTenant, written under mu: a read of rows skips the tenant lookup while
	// it is zero (no tenant has a running task, the common case).
	held      atomic.Int64
	synced    atomic.Bool
	syncedAt  atomic.Int64 // unix ms of the last successful sync
	startedAt time.Time
}

type deleteGen struct {
	gen    int64
	readAt int64
	// peersAsked: the stored generation was read through the peer tier once (the first sight of the tenant in
	// this process); later re-reads stay local.
	peersAsked bool
}

func newDeleteTombstones(c *cache.Cache, maxAge time.Duration) *deleteTombstones {
	if maxAge <= 0 {
		maxAge = DefaultDeleteTombstoneMaxAge
	}
	return &deleteTombstones{
		c: c, maxAge: maxAge,
		byTenant:  map[vlTenant]map[string]*deleteTombstone{},
		gen:       map[vlTenant]deleteGen{},
		scopes:    map[vlTenant]string{},
		retired:   map[vlTenant]map[string]int64{},
		startedAt: cache.Now(),
	}
}

// taskGen is the generation a task id carries: VictoriaLogs' nanosecond
// timestamp of the request, or 0 for an id of another form.
func taskGen(taskID string) int64 {
	n, err := strconv.ParseInt(taskID, 10, 64)
	if err != nil || n <= 0 {
		return 0
	}
	return n
}

// add holds t and reports whether it is new to the set. The tenant's generation
// moves to the task's when later.
func (d *deleteTombstones) add(t *deleteTombstone) bool {
	return d.addListed(t, 0)
}

// addListed is add for a task VictoriaLogs' task list holds, read at listReadAt (unix ms; 0 for a tombstone from
// a delete handler or a peer). The list is the record of what runs: a retirement older than the read does not keep a
// listed task out (a sync that read the list before a fresh task's tombstone was held may have retired it), while a
// retirement after the read (a cancel during the read) still wins.
func (d *deleteTombstones) addListed(t *deleteTombstone, listReadAt int64) bool {
	if d == nil || t == nil || t.TaskID == "" || t.Filter == "" {
		return false
	}
	now := cache.Now()
	if t.Expires == 0 || t.Expires > now.Add(d.maxAge).UnixMilli() {
		t.Expires = now.Add(d.maxAge).UnixMilli()
	}
	if t.Created == 0 {
		t.Created = now.UnixMilli()
	}
	d.mu.Lock()
	if until, ok := d.retired[t.Tenant][t.TaskID]; ok && until > now.UnixMilli() {
		if listReadAt == 0 || until-deleteTombstoneRetiredFor.Milliseconds() >= listReadAt {
			// A retirement wins over a late push and over a list read before it: the task was cancelled or ended.
			d.mu.Unlock()
			return false
		}
		// VictoriaLogs listed the task after the retirement: it runs, so its rows stay hidden.
		delete(d.retired[t.Tenant], t.TaskID)
	}
	set := d.byTenant[t.Tenant]
	if set == nil {
		set = map[string]*deleteTombstone{}
		d.byTenant[t.Tenant] = set
	}
	_, known := set[t.TaskID]
	if !known {
		t.heldAt = now.UnixNano()
		set[t.TaskID] = t
		d.held.Add(1)
	} else if cur := set[t.TaskID]; cur.Query == "" && t.Query != "" {
		cur.Query, cur.Start, cur.End = t.Query, t.Start, t.End // a pushed original after a rebuild
	}
	d.raiseGenLocked(t.Tenant, taskGen(t.TaskID), now)
	delete(d.scopes, t.Tenant)
	d.mu.Unlock()
	return !known
}

// retire drops the tenant's tombstone of taskID and reports whether one was held.
func (d *deleteTombstones) retire(tenant vlTenant, taskID string) bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	set := d.byTenant[tenant]
	if _, ok := set[taskID]; !ok {
		return false
	}
	delete(set, taskID)
	d.held.Add(-1)
	if len(set) == 0 {
		delete(d.byTenant, tenant)
	}
	d.rememberRetiredLocked(tenant, taskID)
	delete(d.scopes, tenant)
	return true
}

// rememberRetiredLocked notes a retired task id for deleteTombstoneRetiredFor; the caller holds the write lock.
func (d *deleteTombstones) rememberRetiredLocked(tenant vlTenant, taskID string) {
	ids := d.retired[tenant]
	if ids == nil {
		ids = map[string]int64{}
		d.retired[tenant] = ids
	}
	ids[taskID] = cache.Now().Add(deleteTombstoneRetiredFor).UnixMilli()
}

// boundGenMemoLocked keeps the generation memo at deleteTombstoneGenMemoMax entries before one is added for a
// tenant it does not hold: the tenants with no delete known are dropped (their next request reads the cache again);
// the caller holds the write lock.
func (d *deleteTombstones) boundGenMemoLocked(tenant vlTenant) {
	if _, held := d.gen[tenant]; held || len(d.gen) < deleteTombstoneGenMemoMax {
		return
	}
	for t, g := range d.gen {
		if g.gen == 0 {
			delete(d.gen, t)
		}
	}
}

// raiseGenLocked moves the tenant's generation to gen when later, in memory
// and in the cache.
func (d *deleteTombstones) raiseGenLocked(tenant vlTenant, gen int64, now time.Time) {
	cur := d.gen[tenant]
	if gen <= cur.gen {
		return
	}
	d.boundGenMemoLocked(tenant)
	d.gen[tenant] = deleteGen{gen: gen, readAt: now.UnixNano()}
	delete(d.scopes, tenant)
	if d.c != nil {
		d.c.SetWithTTL(deleteTombstoneGenKey(tenant), strconv.AppendInt(nil, gen, 10), deleteTombstoneGenTTL)
	}
}

func deleteTombstoneGenKey(tenant vlTenant) string {
	return deleteTombstoneGenKeyPrefix + tenant.Account + ":" + tenant.Project
}

// generation is the tenant's delete generation, 0 for a tenant with no delete
// this replica or the cache knows of. The stored generation is read at most
// once per deleteTombstoneGenRecheck, from this replica's memory and disk;
// the peer tier is asked once per tenant per process, the first time the
// tenant is seen (a fresh node learns of a past delete), never on the minute.
func (d *deleteTombstones) generation(tenant vlTenant) int64 {
	if d == nil {
		return 0
	}
	now := cache.Now()
	d.mu.RLock()
	cur, ok := d.gen[tenant]
	d.mu.RUnlock()
	if ok && now.UnixNano()-cur.readAt < int64(deleteTombstoneGenRecheck) {
		return cur.gen
	}
	var stored int64
	if d.c != nil {
		var raw []byte
		var found bool
		if ok && cur.peersAsked {
			raw, found = d.c.GetLocal(deleteTombstoneGenKey(tenant))
		} else {
			raw, found = d.c.Get(deleteTombstoneGenKey(tenant))
		}
		if found {
			stored, _ = strconv.ParseInt(string(raw), 10, 64)
		}
	}
	d.mu.Lock()
	cur = d.gen[tenant]
	if stored > cur.gen {
		cur.gen = stored
		delete(d.scopes, tenant)
	}
	cur.readAt = now.UnixNano()
	cur.peersAsked = true
	d.boundGenMemoLocked(tenant)
	d.gen[tenant] = cur
	d.mu.Unlock()
	return cur.gen
}

// createdHere is the tenant-independent list of this replica's own live tombstones (createDelete), the ones it
// pushes again on each sync round.
func (d *deleteTombstones) createdHere() []*deleteTombstone {
	if d == nil {
		return nil
	}
	now := cache.Now().UnixMilli()
	var out []*deleteTombstone
	d.mu.RLock()
	for _, set := range d.byTenant {
		for _, t := range set {
			if t.local && t.Expires > now {
				out = append(out, t)
			}
		}
	}
	d.mu.RUnlock()
	return out
}

// active is the tenant's live tombstones, by task id.
func (d *deleteTombstones) active(tenant vlTenant) []*deleteTombstone {
	if d == nil {
		return nil
	}
	now := cache.Now().UnixMilli()
	d.mu.RLock()
	set := d.byTenant[tenant]
	out := make([]*deleteTombstone, 0, len(set))
	for _, t := range set {
		if t.Expires > now {
			out = append(out, t)
		}
	}
	d.mu.RUnlock()
	if len(out) > 1 {
		sort.Slice(out, func(i, j int) bool { return out[i].TaskID < out[j].TaskID })
	}
	return out
}

// extraFilters is what the tenant's reads of rows carry: one negated filter
// per tombstone.
func (d *deleteTombstones) extraFilters(tenant vlTenant) []string {
	active := d.active(tenant)
	if len(active) == 0 {
		return nil
	}
	out := make([]string, len(active))
	for i, t := range active {
		out[i] = "-(" + t.Filter + ")"
	}
	return out
}

// scope is the part of the tenant's cache identity its deletes decide: "" for
// a tenant with no delete known, else its generation and the digest of its
// active task ids. The same on every replica that knows the same tasks. The
// memo is built and stored under the write lock, the lock add, retire and a
// raised generation clear it under, so a scope from before a concurrent add
// is never written back over the cleared memo.
func (d *deleteTombstones) scope(tenant vlTenant) string {
	if d == nil {
		return ""
	}
	d.generation(tenant) // re-reads the stored generation when due
	d.mu.RLock()
	s, ok := d.scopes[tenant]
	d.mu.RUnlock()
	if ok {
		return s
	}
	now := cache.Now().UnixMilli()
	d.mu.Lock()
	defer d.mu.Unlock()
	if s, ok := d.scopes[tenant]; ok {
		return s
	}
	gen := d.gen[tenant].gen
	ids := make([]string, 0, len(d.byTenant[tenant]))
	regexpScope := false
	for id, t := range d.byTenant[tenant] {
		if t.Expires > now {
			ids = append(ids, id)
			// A persisted task keeps its ID across builds. Its guarded filter can nevertheless change
			// which rows a plain query excludes, so the task must also fence pre-fix cached answers.
			regexpScope = regexpScope || logsql.GuardRegexpExact(t.Filter) != t.Filter
		}
	}
	// A task id that is not VictoriaLogs' nanosecond stamp carries no generation; its tombstone still moves the
	// identity, or answers cached before the delete would be read while it runs.
	if gen == 0 && len(ids) == 0 {
		return ""
	}
	var b strings.Builder
	b.WriteString("del:")
	b.WriteString(strconv.FormatInt(gen, 36))
	if len(ids) > 0 {
		sort.Strings(ids)
		h := sha256.New()
		for _, id := range ids {
			h.Write([]byte(id))
			h.Write([]byte{0})
		}
		b.WriteByte(':')
		b.WriteString(hex.EncodeToString(h.Sum(nil)[:8]))
	}
	if regexpScope {
		b.WriteString(":regexp-re2-exact-v2")
	}
	s = b.String()
	d.scopes[tenant] = s
	return s
}

// expire drops tombstones past their max age and reports how many.
func (d *deleteTombstones) expire(now time.Time) int {
	if d == nil {
		return 0
	}
	ms := now.UnixMilli()
	n := 0
	d.mu.Lock()
	for tenant, set := range d.byTenant {
		for id, t := range set {
			if t.Expires <= ms {
				delete(set, id)
				delete(d.scopes, tenant)
				d.held.Add(-1)
				n++
			}
		}
		if len(set) == 0 {
			delete(d.byTenant, tenant)
		}
	}
	for tenant, ids := range d.retired {
		for id, until := range ids {
			if until <= ms {
				delete(ids, id)
			}
		}
		if len(ids) == 0 {
			delete(d.retired, tenant)
		}
	}
	d.mu.Unlock()
	return n
}

// count is the number of tombstones held, over every tenant.
func (d *deleteTombstones) count() int {
	if d == nil {
		return 0
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	n := 0
	for _, set := range d.byTenant {
		n += len(set)
	}
	return n
}

// retireUnlisted drops every held tombstone whose task VictoriaLogs' active
// task list, read at listReadAt, no longer has, and reports how many. A
// tombstone held after the read is kept: its task may have started after
// it (a delete through this replica or a peer during the read). A task over
// several tenants is not one the proxy runs; it is hidden by none.
func (d *deleteTombstones) retireUnlisted(tasks []vlDeleteTask, listReadAt time.Time) (retired int) {
	if d == nil {
		return 0
	}
	listed := map[vlTenant]map[string]struct{}{}
	for _, t := range tasks {
		if len(t.TenantIDs) != 1 || t.TaskID == "" {
			continue
		}
		tenant := vlTenant{Account: strconv.FormatUint(uint64(t.TenantIDs[0].AccountID), 10), Project: strconv.FormatUint(uint64(t.TenantIDs[0].ProjectID), 10)}
		if listed[tenant] == nil {
			listed[tenant] = map[string]struct{}{}
		}
		listed[tenant][t.TaskID] = struct{}{}
	}
	type held struct {
		tenant vlTenant
		id     string
	}
	var gone []held
	d.mu.RLock()
	for tenant, set := range d.byTenant {
		for id, t := range set {
			if t.heldAt > listReadAt.UnixNano() {
				continue
			}
			if _, ok := listed[tenant][id]; !ok {
				gone = append(gone, held{tenant, id})
			}
		}
	}
	d.mu.RUnlock()
	for _, g := range gone {
		if d.retire(g.tenant, g.id) {
			retired++
		}
	}
	return retired
}

// vlTenantForOrg is the VictoriaLogs tenant the request's org reads, as
// setResolvedTenantHeaders sends it; false for an org that is refused.
func (p *Proxy) vlTenantForOrg(ctx context.Context) (vlTenant, bool) {
	orgID := getOrgID(ctx)
	route := p.resolveTenant(orgID, p.routingForContext(ctx))
	switch route.kind {
	case tenantMapped:
		return vlTenant{Account: canonicalTenantID(route.mapping.AccountID), Project: canonicalTenantID(route.mapping.ProjectID)}, true
	case tenantNumeric:
		return vlTenant{Account: canonicalTenantID(orgID), Project: "0"}, true
	case tenantDefault:
		return vlTenant{Account: "0", Project: "0"}, true
	}
	return vlTenant{}, false
}

// canonicalTenantID is a tenant id as VictoriaLogs reports it: decimal without
// leading zeros; an empty id is 0.
func canonicalTenantID(id string) string {
	if IsCanonicalTenantNumber(id) {
		return id // already as VictoriaLogs reports it: no copy on the request path
	}
	id = strings.TrimSpace(id)
	if n, err := strconv.ParseUint(id, 10, 32); err == nil {
		return strconv.FormatUint(n, 10)
	}
	if id == "" {
		return "0"
	}
	return id
}

// orgsForVLTenant is every org of the tenant map that reads tenant, plus the
// numeric org when tenant is a numeric one: the orgs whose Drilldown answers,
// index segments and settled epoch a delete of the tenant touches.
func (p *Proxy) orgsForVLTenant(tenant vlTenant) []string {
	var orgs []string
	p.configMu.RLock()
	for org, m := range p.tenantMap {
		if canonicalTenantID(m.AccountID) == tenant.Account && canonicalTenantID(m.ProjectID) == tenant.Project {
			orgs = append(orgs, org)
		}
	}
	p.configMu.RUnlock()
	if tenant.Project == "0" && tenant.Account != "0" {
		orgs = append(orgs, tenant.Account)
	}
	sort.Strings(orgs)
	return orgs
}

// readsRowsOfTenant reports a VictoriaLogs path whose answer holds or counts
// rows of the request's query: the paths of readsQueryRows and tail.
func readsRowsOfTenant(path string) bool {
	return readsQueryRows(path) || path == vlTailPath
}

// deleteFilterMode says how a request's VictoriaLogs reads carry the tenant's
// tombstones, as Loki applies its delete requests to the route (log and metric
// queries, the tail's history read and detected fields are filtered; the index,
// label and pattern routes are not: registry case
// semantics/delete-hides-rows-at-once). The route sets the mode on its
// context, because the routes share VictoriaLogs paths.
type deleteFilterMode uint8

const (
	// deleteFilterRows, the default with no marker: the reads of rows (the paths
	// of readsRowsOfTenant) carry the tombstones, the metadata listings do not.
	// query, query_range and tail; a background re-read of a cached answer, with
	// no marker, stays on the safe side.
	deleteFilterRows deleteFilterMode = iota
	// deleteFilterNone: Loki answers the route without its delete requests, from
	// its index or pattern ingester: index volume and volume_range, index stats,
	// patterns, detected labels. No read carries a tombstone.
	deleteFilterNone
	// deleteFilterAll: Loki reads the route through its log select, so every
	// line is filtered: detected fields and detected field values. The reads of
	// rows and the field and stream listings (field_names, field_values,
	// streams, stream_field_names, stream_field_values) carry the tombstones.
	deleteFilterAll
)

type deleteFilterModeKey struct{}

// withDeleteFilterMode marks ctx with how its reads carry the tenant's tombstones.
func withDeleteFilterMode(ctx context.Context, mode deleteFilterMode) context.Context {
	return context.WithValue(ctx, deleteFilterModeKey{}, mode)
}

// deleteFilterModeFrom is the mode of ctx, deleteFilterRows without a marker.
func deleteFilterModeFrom(ctx context.Context) deleteFilterMode {
	if mode, ok := ctx.Value(deleteFilterModeKey{}).(deleteFilterMode); ok {
		return mode
	}
	return deleteFilterRows
}

// withDeleteUnfilteredRoute marks ctx as a route Loki answers without its delete requests.
func withDeleteUnfilteredRoute(ctx context.Context) context.Context {
	return withDeleteFilterMode(ctx, deleteFilterNone)
}

// withDeleteFilteredListings marks ctx as a route Loki reads through its log select: the listings carry the
// tombstones too.
func withDeleteFilteredListings(ctx context.Context) context.Context {
	return withDeleteFilterMode(ctx, deleteFilterAll)
}

// listsFieldsOfTenant reports a VictoriaLogs listing of the tenant's fields or streams, which carries the
// tombstones under deleteFilterAll.
func listsFieldsOfTenant(path string) bool {
	switch path {
	case "/select/logsql/field_names", "/select/logsql/field_values", "/select/logsql/streams",
		"/select/logsql/stream_field_names", "/select/logsql/stream_field_values":
		return true
	}
	return false
}

// deleteListingKeySuffix tells a coalesced flight's or a cached listing's key apart when the read carries the
// tenant's tombstones under deleteFilterAll (a detected-fields listing) from the same listing read without them
// (a labels listing), while the tenant has tombstones; "" otherwise, so no key changes for anyone else.
func (p *Proxy) deleteListingKeySuffix(ctx context.Context) string {
	if p.deleteTombstones == nil || p.deleteTombstones.held.Load() == 0 || deleteFilterModeFrom(ctx) != deleteFilterAll {
		return ""
	}
	tenant, ok := p.vlTenantForOrg(ctx)
	if !ok || len(p.deleteTombstones.active(tenant)) == 0 {
		return ""
	}
	return ":del-all"
}

// withDeleteTombstoneParams adds the tenant's tombstones to a VictoriaLogs read
// as extra_filters, one negated filter per tombstone, as the request's
// deleteFilterMode says.
func (p *Proxy) withDeleteTombstoneParams(ctx context.Context, path string, params url.Values) url.Values {
	if p.deleteTombstones == nil || p.deleteTombstones.held.Load() == 0 {
		return params
	}
	switch deleteFilterModeFrom(ctx) {
	case deleteFilterNone:
		return params
	case deleteFilterAll:
		if !readsRowsOfTenant(path) && !listsFieldsOfTenant(path) {
			return params
		}
	default:
		if !readsRowsOfTenant(path) {
			return params
		}
	}
	tenant, ok := p.vlTenantForOrg(ctx)
	if !ok {
		return params
	}
	filters := p.deleteTombstones.extraFilters(tenant)
	if len(filters) == 0 {
		return params
	}
	out := cloneURLValues(params)
	for _, f := range filters {
		out.Add("extra_filters", f)
	}
	return out
}

// deleteScopeForOrg is the delete part of an org's cache identity, "" when
// the org's tenant has no delete known (scopeFingerprint). An empty org is
// the default tenant where the routing serves it (resolveTenant); a
// multi-tenant org carries the scope of each member.
func (p *Proxy) deleteScopeForOrg(ctx context.Context, orgID string) string {
	if p.deleteTombstones == nil {
		return ""
	}
	if strings.Contains(orgID, "|") {
		// A multi-tenant request (a|b): its merged answer holds every member's rows, so its identity carries every
		// member's delete scope; "" while none has a delete known, so such keys do not change otherwise.
		var b strings.Builder
		for _, org := range splitMultiTenantOrgIDs(orgID) {
			if s := p.deleteScopeForOrg(ctx, org); s != "" {
				b.WriteString(org)
				b.WriteByte('=')
				b.WriteString(s)
				b.WriteByte(';')
			}
		}
		return b.String()
	}
	route := p.resolveTenant(orgID, p.routingForContext(ctx))
	var tenant vlTenant
	switch route.kind {
	case tenantMapped:
		tenant = vlTenant{Account: canonicalTenantID(route.mapping.AccountID), Project: canonicalTenantID(route.mapping.ProjectID)}
	case tenantNumeric:
		tenant = vlTenant{Account: canonicalTenantID(orgID), Project: "0"}
	case tenantDefault:
		tenant = vlTenant{Account: "0", Project: "0"}
	default:
		return ""
	}
	return p.deleteTombstones.scope(tenant)
}

// holdDeleteTombstone adds t to this replica and fences what a delete of its
// tenant touches on this replica (as createDelete does for the org it served):
// the orgs' Drilldown answers, index segments and settled epoch. It reports
// whether t was new.
func (p *Proxy) holdDeleteTombstone(t *deleteTombstone) bool {
	return p.holdListedDeleteTombstone(t, 0)
}

// holdListedDeleteTombstone is holdDeleteTombstone for a task of VictoriaLogs' list read at listReadAt (unix ms).
func (p *Proxy) holdListedDeleteTombstone(t *deleteTombstone, listReadAt int64) bool {
	if !p.deleteTombstones.addListed(t, listReadAt) {
		return false
	}
	for _, org := range p.orgsForVLTenant(t.Tenant) {
		p.noteDrilldownDelete(org)
		p.indexStore.dropTenantScopes(org)
		p.answerEpochs.bump(org)
	}
	return true
}

// pushDeleteTombstone sends t to every peer of the ring, in the background. A
// peer that is not up or whose breaker is open misses it and finds the task in
// VictoriaLogs' list on its next sync.
func (p *Proxy) pushDeleteTombstone(ctx context.Context, t *deleteTombstone) {
	if p.peerCache == nil || t == nil {
		return
	}
	msg, err := json.Marshal(t)
	if err != nil {
		return
	}
	sum := sha256.Sum256([]byte(t.Tenant.String() + "\n" + t.TaskID + "\n" + strconv.FormatBool(t.Retired)))
	ttl := time.UnixMilli(t.Expires).Sub(cache.Now())
	if t.Retired || ttl <= 0 {
		ttl = time.Hour
	}
	if p.peerCache.Broadcast(deleteTombstoneSyncKeyPrefix+hex.EncodeToString(sum[:16]), msg, ttl) {
		p.observeInternalOperation(ctx, deleteTombstoneOperation, "pushed", 0)
	}
}

// receiveDeleteTombstone holds a tombstone a peer pushed, or retires one.
func (p *Proxy) receiveDeleteTombstone(_ string, value []byte, _ time.Duration) {
	outcome := "peer_rejected"
	defer func() { p.observeInternalOperation(context.Background(), deleteTombstoneOperation, outcome, 0) }()
	// The peer cache bounds a pushed value before it reaches here (peer.go, the set body limit).
	if p.deleteTombstones == nil {
		return
	}
	var t deleteTombstone
	if err := json.Unmarshal(value, &t); err != nil || t.TaskID == "" || t.Tenant.Account == "" || t.Tenant.Project == "" ||
		t.Tenant != (vlTenant{Account: canonicalTenantID(t.Tenant.Account), Project: canonicalTenantID(t.Tenant.Project)}) {
		return
	}
	if t.Retired {
		if p.deleteTombstones.retire(t.Tenant, t.TaskID) {
			outcome = "peer_retired"
		}
		return
	}
	if t.Filter == "" || t.Expires <= cache.Now().UnixMilli() {
		return
	}
	// The filter is held as a peer sent it, so it is checked as the delete handler's own is: it must read as a
	// LogsQL filter (a malformed or unbalanced text would change what -(<filter>) means, or fail every read of the
	// tenant) and pass the reserved-field-case guard (logsql.GuardFilterText: the text is the wire's, there is no
	// parsed query to reuse).
	filter, err := logsql.GuardFilterText(t.Filter)
	if err != nil {
		return
	}
	t.Filter = filter
	if p.holdDeleteTombstone(&t) {
		outcome = "peer_received"
		p.log.Warn("DELETE tombstone from peer", "tenant", t.Tenant.String(), "task_id", t.TaskID)
	} else {
		outcome = "peer_known"
	}
}

// syncDeleteTombstones is one read of VictoriaLogs' active delete tasks: the
// listed tasks this replica does not hold are added with the list's filter,
// held tasks the list no longer has are retired, expired tombstones dropped.
// On an error (a vlstorage node down makes vlselect refuse the whole list;
// the delete API off answers one) the set is kept as it is.
func (p *Proxy) syncDeleteTombstones(ctx context.Context) error {
	if p.deleteTombstones == nil {
		return nil
	}
	// This replica's own tombstones go out again while their tasks run (whatever the list read does), so a peer
	// that was down or whose breaker was open at the first push hears them once it is back.
	defer func() {
		for _, t := range p.deleteTombstones.createdHere() {
			p.pushDeleteTombstone(ctx, t)
		}
	}()
	start := time.Now()
	listReadAt := cache.Now() // before the read: a tombstone held after it is not judged by this list
	body, err := p.vlDeleteCall(ctx, http.MethodGet, vlDeleteActiveTasksPath, nil)
	if err != nil {
		p.observeInternalOperation(ctx, deleteTombstoneOperation, "sync_error", time.Since(start))
		return err
	}
	var tasks []vlDeleteTask
	if err := json.Unmarshal(body, &tasks); err != nil {
		p.observeInternalOperation(ctx, deleteTombstoneOperation, "sync_error", time.Since(start))
		return errors.New("reading VictoriaLogs' delete tasks: " + err.Error())
	}
	now := cache.Now()
	before := p.deleteTombstones.count()
	added, retired := 0, 0
	for _, t := range tasks {
		if len(t.TenantIDs) != 1 || t.TaskID == "" || t.Filter == "" {
			continue
		}
		tenant := vlTenant{Account: strconv.FormatUint(uint64(t.TenantIDs[0].AccountID), 10), Project: strconv.FormatUint(uint64(t.TenantIDs[0].ProjectID), 10)}
		created := now.UnixMilli()
		if !t.StartTime.IsZero() {
			created = t.StartTime.UnixMilli()
		}
		if p.holdListedDeleteTombstone(&deleteTombstone{Tenant: tenant, TaskID: t.TaskID, Filter: t.Filter, Created: created}, listReadAt.UnixMilli()) {
			added++
			p.log.Warn("DELETE tombstone from VictoriaLogs' task list", "tenant", tenant.String(), "task_id", t.TaskID)
		}
	}
	retired = p.deleteTombstones.retireUnlisted(tasks, listReadAt)
	expired := p.deleteTombstones.expire(now)
	p.deleteTombstones.synced.Store(true)
	p.deleteTombstones.syncedAt.Store(now.UnixMilli())
	p.observeInternalOperation(ctx, deleteTombstoneOperation, "synced", time.Since(start))
	if added+retired+expired > 0 {
		p.log.Info("delete tombstones synced", "held", p.deleteTombstones.count(), "before", before, "added", added, "retired", retired, "expired", expired)
	}
	return nil
}

// StartDeleteTombstoneSync starts the periodic sync with VictoriaLogs' delete
// task list (every -delete-tombstone-sync-interval, jittered, and once at
// once); it stops with the proxy. An interval of zero starts nothing. Calling
// it twice starts one loop.
func (p *Proxy) StartDeleteTombstoneSync() {
	if p == nil || p.deleteTombstones == nil || p.deleteTombstoneSyncInterval <= 0 || !p.deleteSyncStarted.CompareAndSwap(false, true) {
		return
	}
	stop := p.keepWarmStop
	if !p.joinKeepWarm() {
		p.deleteSyncStarted.Store(false)
		return
	}
	go func() {
		defer p.keepWarmWG.Done()
		interval := max(p.deleteTombstoneSyncInterval, time.Second)
		lastErr := "" // the warning is written when the error text changes, and once when the list is read again
		round := func() {
			timeout := 30 * time.Second
			if interval < timeout {
				timeout = interval
			}
			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			go func() {
				select {
				case <-stop:
					cancel()
				case <-ctx.Done():
				}
			}()
			err := p.syncDeleteTombstones(ctx)
			switch {
			case err != nil && err.Error() != lastErr:
				p.log.Warn("delete tombstones: VictoriaLogs' task list not read; the set is kept", "error", err)
			case err == nil && lastErr != "":
				p.log.Info("delete tombstones: VictoriaLogs' task list read again")
			}
			if err != nil {
				lastErr = err.Error()
			} else {
				lastErr = ""
			}
		}
		round()
		timer := time.NewTimer(jittered(interval))
		defer timer.Stop()
		for {
			select {
			case <-stop:
				return
			case <-timer.C:
			}
			round()
			timer.Reset(jittered(interval))
		}
	}()
}

// deleteTombstonesWarming reports whether readiness should wait for the first
// sync: tombstones on, no sync yet, within deleteTombstoneReadyWait of start.
func (p *Proxy) deleteTombstonesWarming() bool {
	d := p.deleteTombstones
	if d == nil || p.deleteTombstoneSyncInterval <= 0 || d.synced.Load() {
		return false
	}
	return cache.Now().Sub(d.startedAt) < deleteTombstoneReadyWait
}
