package proxy

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"strings"
	"time"
)

// High-cardinality names chosen by stream-field cardinality
// (-metadata-inventory-warm-high-cardinality=K), and the learned tenants kept
// across restarts.
//
// The values warm (-metadata-inventory-warm-label-values) learns a name from
// an unscoped values ask, so the first ask of a name such as a pod is never
// warm: about 0.9-1.5 s over 24 h on the e2e stack, where VictoriaLogs reads
// every stream of the window and the stream proof gives up past
// inventoryWarmHighCardMinValues values. With K > 0 and the index store on,
// a tenant's warm also reads one VictoriaLogs streams listing of its last
// sealed hour, capped at inventoryWarmProbeStreams streams (0.01-0.02 s on
// that stack), counts the distinct values of every stream field in it, and
// seeds the K fields with the most values above inventoryWarmHighCardMinValues
// into the tenant's warm set. A seeded name has no asks, so it takes only
// warm-set places no asked name holds, and its first full-horizon warm takes
// the same fresh-name budget (inventoryWarmFreshNamesPerTick per replica and
// tick) as an asked one: it goes through the index store, so the replicas of
// a ring read each other's segments instead of VictoriaLogs.
//
// The probe's answer is kept in the index store (kind "hc", tenant scope and
// epoch, peers), so one replica of a ring probes a tenant once per half
// horizon; seeded names are seen again on every probe, so they stay while the
// tenant is seen.
//
// Learned tenants are kept as one index store entry (inventoryWarmTenantsKey):
// tenant IDs and last-seen times only, no request, header or credential. Each
// replica merges its registry into it on the keep-warm ticks, and a starting
// replica reads it (memory, disk, then the peers) and warms those tenants
// without waiting for their next listing. A tenant ID is restored only when
// the registry would have recorded it from a request (no multi-tenant scope),
// only if seen within the horizon, and at most -metadata-inventory-warm-tenants
// of them, the most recently seen first.

const (
	// inventoryWarmCardinalityKind names the probe's answers in the index store.
	inventoryWarmCardinalityKind = "hc"
	// inventoryWarmProbeStreams caps the streams the probe reads: 0.2 MB and
	// 0.01-0.02 s of VictoriaLogs time over an hour of the e2e stack's
	// 13,460 streams. A name's count is a lower bound of its values.
	inventoryWarmProbeStreams = 1000
	// inventoryWarmHighCardMinValues is the stream proof's candidate bound:
	// a name with more values is listed by one stream_field_values call over
	// every stream of the window on its first ask.
	inventoryWarmHighCardMinValues = 64
	// inventoryWarmTenantsKey is the index store entry of the learned tenants.
	inventoryWarmTenantsKey = indexKeyPrefix + "warm-tenants"
	// inventoryWarmTenantsWriteEvery is how often an unchanged tenant set is
	// written again (its last-seen times).
	inventoryWarmTenantsWriteEvery = time.Hour
	// DefaultMetadataInventoryWarmHighCardinality is the flag's default.
	DefaultMetadataInventoryWarmHighCardinality = 2
)

// warmCardinalityProbe is the probe's answer kept in the index store.
type warmCardinalityProbe struct {
	At    int64    `json:"at"`
	Names []string `json:"names"`
}

// warmTenantRecord is one learned tenant in inventoryWarmTenantsKey.
type warmTenantRecord struct {
	Org  string `json:"org"`
	Seen int64  `json:"seen"`
}

// highCardinalityNames ranks the stream fields of a streams listing by their
// distinct values, keeps those above inventoryWarmHighCardMinValues and
// returns at most k Loki label names, most values first.
func (p *Proxy) highCardinalityNames(streams []vlValueHits, k int) []string {
	values := map[string]map[string]struct{}{}
	for _, s := range streams {
		for name, value := range parseStreamLabelsUncached(s.Value) {
			set := values[name]
			if set == nil {
				set = map[string]struct{}{}
				values[name] = set
			}
			set[value] = struct{}{}
		}
	}
	type ranked struct {
		name string
		n    int
	}
	var list []ranked
	for field, set := range values {
		name := p.labelTranslator.ToLokiStream(field)
		if len(set) <= inventoryWarmHighCardMinValues || name == detectedLevelLabel || name == "service_name" {
			continue
		}
		list = append(list, ranked{name, len(set)})
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].n != list[j].n {
			return list[i].n > list[j].n
		}
		return list[i].name < list[j].name
	})
	out := make([]string, 0, min(k, len(list)))
	for i := 0; i < len(list) && i < k; i++ {
		out = append(out, list[i].name)
	}
	return out
}

// probeHighCardinality returns the tenant's high-cardinality names over its
// last sealed hour [end-1h, end): the stored answer of a probe younger than
// half the horizon (this replica's or a peer's), or a new probe.
func (p *Proxy) probeHighCardinality(ctx context.Context, org string, end int64) ([]string, error) {
	reg := p.inventoryWarm
	now := reg.clock()
	if raw, ok := p.indexStore.get(inventoryWarmCardinalityKind, org, "probe", true); ok {
		var stored warmCardinalityProbe
		if json.Unmarshal(raw, &stored) == nil && now.Sub(time.Unix(0, stored.At)) < reg.horizon/2 {
			p.observeInternalOperation(ctx, "metadata_inventory_warm_cardinality", "cached", 0)
			return stored.Names, nil
		}
	}
	if err := p.inventoryWarmYield(ctx); err != nil {
		p.observeInternalOperation(ctx, "metadata_inventory_warm_cardinality", "deferred", 0)
		return nil, err
	}
	candidates := metadataQueryCandidates("")
	params, err := p.metadataQueryParams(ctx, candidates[0], strconv.FormatInt(end-int64(time.Hour), 10), strconv.FormatInt(end, 10), strconv.Itoa(inventoryWarmProbeStreams), "")
	if err != nil {
		return nil, err
	}
	began := time.Now()
	streams, err := p.fetchVLListingOnce(withBackgroundInventory(ctx), "/select/logsql/streams", params)
	if err != nil {
		p.observeInternalOperation(ctx, "metadata_inventory_warm_cardinality", "error", time.Since(began))
		return nil, err
	}
	names := p.highCardinalityNames(streams, p.inventoryWarmHighCard)
	p.observeInternalOperation(ctx, "metadata_inventory_warm_cardinality", "probed", time.Since(began))
	if raw, err := json.Marshal(warmCardinalityProbe{At: now.UnixNano(), Names: names}); err == nil {
		p.indexStore.put(inventoryWarmCardinalityKind, org, "probe", raw, reg.horizon/2)
	}
	return names, nil
}

// seedHighCardinality runs the tenant's probe when it is due and seeds its
// names into the warm set; a name that entered it unwarmed kicks the loop, so
// its first warm starts on the next pass, within the fresh-name budget.
func (p *Proxy) seedHighCardinality(ctx context.Context, org string, end int64) error {
	reg := p.inventoryWarm
	if p.inventoryWarmHighCard <= 0 || p.indexStore == nil || reg.maxNames == 0 || !p.supportsStreamMetadataEndpoints() {
		return nil
	}
	if !reg.probeDue(org, reg.clock()) {
		return nil
	}
	names, err := p.probeHighCardinality(ctx, org, end)
	if err != nil {
		return err
	}
	reg.probeDone(org, reg.clock())
	if reg.seed(org, names, reg.clock()) {
		select {
		case reg.kick <- struct{}{}:
		default:
		}
	}
	return nil
}

// snapshot returns the tenants seen within the idle period, most recently
// seen first, at most maxTenants.
func (r *inventoryWarmRegistry) snapshot(now time.Time) []warmTenantRecord {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]warmTenantRecord, 0, len(r.tenants))
	for org, t := range r.tenants {
		if now.Sub(t.seen) <= r.idle {
			out = append(out, warmTenantRecord{Org: org, Seen: t.seen.UnixNano()})
		}
	}
	return out
}

// restore records the tenants of a stored list not yet recorded here, with
// their stored last-seen times, while the registry has room; it returns how
// many it added.
func (r *inventoryWarmRegistry) restore(list []warmTenantRecord, now time.Time) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	added := 0
	for _, rec := range list {
		seen := time.Unix(0, rec.Seen)
		if len(r.tenants) >= r.maxTenants {
			break
		}
		if _, ok := r.tenants[rec.Org]; ok || rec.Org == "" || !validWarmTenant(rec.Org) || now.Sub(seen) > r.idle || seen.After(now) {
			continue
		}
		r.tenants[rec.Org] = &inventoryWarmTenant{seen: seen}
		added++
	}
	return added
}

// validWarmTenant reports whether org is a tenant ID the registry records
// from a request: one tenant, no multi-tenant scope.
func validWarmTenant(org string) bool {
	for i := 0; i < len(org); i++ {
		if org[i] == '|' || org[i] < 0x20 || org[i] == 0x7f {
			return false
		}
	}
	return len(org) <= 150
}

// mergeWarmTenants merges lists by tenant (latest last-seen wins), drops the
// tenants not seen within idle, and keeps the max most recently seen.
func mergeWarmTenants(now time.Time, idle time.Duration, maxTenants int, lists ...[]warmTenantRecord) []warmTenantRecord {
	seen := map[string]int64{}
	for _, list := range lists {
		for _, rec := range list {
			if rec.Org == "" || !validWarmTenant(rec.Org) || now.Sub(time.Unix(0, rec.Seen)) > idle {
				continue
			}
			if rec.Seen > seen[rec.Org] {
				seen[rec.Org] = rec.Seen
			}
		}
	}
	out := make([]warmTenantRecord, 0, len(seen))
	for org, at := range seen {
		out = append(out, warmTenantRecord{Org: org, Seen: at})
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Seen != out[j].Seen {
			return out[i].Seen > out[j].Seen
		}
		return out[i].Org < out[j].Org
	})
	if len(out) > maxTenants {
		out = out[:maxTenants]
	}
	return out
}

// readWarmTenants reads the stored learned tenants: memory, disk, then the
// peers. found reports whether the entry was there at all.
func (p *Proxy) readWarmTenants() (list []warmTenantRecord, found bool) {
	raw, ok := p.indexStore.c.Get(inventoryWarmTenantsKey)
	if !ok {
		return nil, false
	}
	if err := json.Unmarshal(raw, &list); err != nil {
		return nil, true
	}
	return list, true
}

// persistInventoryWarmTenants merges this replica's learned tenants into the
// stored list when its tenant set changed since the last write, or after
// inventoryWarmTenantsWriteEvery.
func (p *Proxy) persistInventoryWarmTenants(ctx context.Context) {
	reg := p.inventoryWarm
	if reg == nil || p.indexStore == nil {
		return
	}
	now := reg.clock()
	local := reg.snapshot(now)
	set := make([]string, len(local))
	for i, rec := range local {
		set[i] = rec.Org
	}
	sort.Strings(set)
	digest := stringsDigest(set)
	p.inventoryWarmPersistMu.Lock()
	defer p.inventoryWarmPersistMu.Unlock()
	if len(local) == 0 || (digest == p.inventoryWarmPersistDigest && now.Sub(p.inventoryWarmPersistAt) < inventoryWarmTenantsWriteEvery) {
		return
	}
	stored, _ := p.readWarmTenants()
	merged := mergeWarmTenants(now, reg.idle, reg.maxTenants, stored, local)
	raw, err := json.Marshal(merged)
	if err != nil {
		return
	}
	p.indexStore.c.SetWithTTL(inventoryWarmTenantsKey, raw, reg.horizon)
	p.inventoryWarmPersistDigest, p.inventoryWarmPersistAt = digest, now
	p.observeInternalOperation(ctx, "metadata_inventory_warm_tenants", "persisted", 0)
}

// restoreInventoryWarmTenants records the stored learned tenants and kicks
// their first warm. It runs at startup and on every keep-warm tick until it
// has found the entry once (a peer that was not reachable at startup, or a
// replica that wrote it later), then never again: one cache read per tick.
func (p *Proxy) restoreInventoryWarmTenants(ctx context.Context) {
	reg := p.inventoryWarm
	if reg == nil || p.indexStore == nil || p.inventoryWarmRestored.Load() {
		return
	}
	list, found := p.readWarmTenants()
	if !found {
		return
	}
	p.inventoryWarmRestored.Store(true)
	if len(list) == 0 {
		return
	}
	now := reg.clock()
	list = mergeWarmTenants(now, reg.idle, reg.maxTenants, list)
	if n := reg.restore(list, now); n > 0 {
		for range n {
			p.observeInternalOperation(ctx, "metadata_inventory_warm_tenants", "restored", 0)
		}
		select {
		case reg.kick <- struct{}{}:
		default:
		}
	}
}

func stringsDigest(list []string) string { return strings.Join(list, "\x00") }
