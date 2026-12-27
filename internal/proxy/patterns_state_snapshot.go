package proxy

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"sort"
	"strconv"
	"time"
)

// patternStateSnapshotEvery is how often at most the holder of a selector's pattern state writes it to the cache
// as it reads new lines (it writes it at once when the state is built): a peer that takes the selector over, or the
// holder after a restart, continues from it, reading only the lines after it (at most this long of them), with the
// same patterns. A busy selector's snapshot is tens of MB to encode, so it is not written on every refresh.
const patternStateSnapshotEvery = 10 * time.Minute

// patternStateSnapshotVersion is the format of a snapshot; one of another version is not read.
const patternStateSnapshotVersion = 2

// patternStateSnapshot is a selector's pattern state as its holder writes it to the cache: everything a peer needs
// to continue it exactly, the clusterers' prefix trees included, so the lines it reads next join the same
// clusters as they would on the holder.
type patternStateSnapshot struct {
	V        int                                `json:"v"`
	FromNs   int64                              `json:"from"`
	ToNs     int64                              `json:"to"`
	Streams  []string                           `json:"streams"`
	Newest   map[string]int64                   `json:"newest"`
	AtNewest map[string]map[uint64]int          `json:"at_newest,omitempty"`
	Miners   []patternClustererSnapshot         `json:"miners"`
	Folded   map[string][]patternFoldedSnapshot `json:"folded,omitempty"`
}

type patternClustererSnapshot struct {
	Stream   string                   `json:"s"`
	Level    string                   `json:"l"`
	Clock    uint64                   `json:"clock"`
	Admitted int                      `json:"admitted"`
	Evicted  int                      `json:"evicted"`
	Clusters []patternClusterSnapshot `json:"clusters"`
	Trees    []patternTreeSnapshot    `json:"trees"`
}

type patternClusterSnapshot struct {
	Tokens  []string      `json:"t"`
	Spaces  []int         `json:"sp,omitempty"`
	Format  patternFormat `json:"f"`
	Buckets map[int64]int `json:"b"`
	Total   int           `json:"n"`
	Used    uint64        `json:"u"`
}

type patternTreeSnapshot struct {
	Format patternFormat       `json:"f"`
	Tokens int                 `json:"t"`
	Root   patternNodeSnapshot `json:"root"`
}

// patternNodeSnapshot is a node of a prefix tree: its children by key (the first one the node's first child) and
// the indexes, among the clusterer's clusters, of the clusters registered at it, in their order.
type patternNodeSnapshot struct {
	Keys     []string              `json:"k,omitempty"`
	Children []patternNodeSnapshot `json:"c,omitempty"`
	Clusters []int                 `json:"cl,omitempty"`
}

type patternFoldedSnapshot struct {
	Level   string        `json:"l"`
	Pattern string        `json:"p"`
	Samples map[int64]int `json:"s"`
}

// snapshot is the tenant state's selector s as a snapshot; the caller holds the state's lock.
func (t *patternTenantState) snapshot(s *patternSelectorState) patternStateSnapshot {
	snap := patternStateSnapshot{V: patternStateSnapshotVersion, FromNs: s.fromNs, ToNs: s.toNs, Newest: t.newest, AtNewest: t.atNewest, Folded: map[string][]patternFoldedSnapshot{}}
	for stream := range s.streams {
		snap.Streams = append(snap.Streams, stream)
	}
	sort.Strings(snap.Streams)
	keyOf := make(map[*patternClusterer]patternMinerKey, len(t.miner.miners))
	for mk, c := range t.miner.miners {
		keyOf[c] = mk
	}
	for _, c := range t.miner.order {
		mk := keyOf[c]
		cs := patternClustererSnapshot{Stream: mk.stream, Level: c.level, Clock: c.clock, Admitted: c.admitted, Evicted: c.evicted}
		index := make(map[*patternBucket]int, len(c.live))
		for i, cluster := range c.live {
			index[cluster] = i
			cs.Clusters = append(cs.Clusters, patternClusterSnapshot{Tokens: cluster.tokens, Spaces: cluster.spacesAfter, Format: cluster.format, Buckets: cluster.buckets, Total: cluster.total, Used: cluster.used})
		}
		keys := make([]patternTreeKey, 0, len(c.trees))
		for key := range c.trees {
			keys = append(keys, key)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].format != keys[j].format {
				return keys[i].format < keys[j].format
			}
			return keys[i].tokens < keys[j].tokens
		})
		for _, key := range keys {
			cs.Trees = append(cs.Trees, patternTreeSnapshot{Format: key.format, Tokens: key.tokens, Root: snapshotPatternNode(c.trees[key], index)})
		}
		snap.Miners = append(snap.Miners, cs)
	}
	for stream, clusters := range t.folded {
		for _, f := range clusters {
			snap.Folded[stream] = append(snap.Folded[stream], patternFoldedSnapshot{Level: f.level, Pattern: f.pattern, Samples: f.samples})
		}
	}
	return snap
}

func snapshotPatternNode(n *patternTreeNode, index map[*patternBucket]int) patternNodeSnapshot {
	var out patternNodeSnapshot
	for _, cluster := range n.clusters {
		if i, ok := index[cluster]; ok {
			out.Clusters = append(out.Clusters, i)
		}
	}
	if n.first == nil {
		return out
	}
	out.Keys = append(out.Keys, n.firstKey)
	out.Children = append(out.Children, snapshotPatternNode(n.first, index))
	more := make([]string, 0, len(n.more))
	for key := range n.more {
		more = append(more, key)
	}
	sort.Strings(more)
	for _, key := range more {
		out.Keys = append(out.Keys, key)
		out.Children = append(out.Children, snapshotPatternNode(n.more[key], index))
	}
	return out
}

// restore makes the tenant state the snapshot's, its selector the given one; the caller holds the state's lock.
func (t *patternTenantState) restore(selector string, snap patternStateSnapshot) *patternSelectorState {
	t.miner = newPatternMiner()
	t.newest = snap.Newest
	if t.newest == nil {
		t.newest = map[string]int64{}
	}
	t.atNewest = snap.AtNewest
	if t.atNewest == nil {
		t.atNewest = map[string]map[uint64]int{}
	}
	for _, cs := range snap.Miners {
		c := newPatternClusterer(cs.Level)
		c.clock, c.admitted, c.evicted = cs.Clock, cs.Admitted, cs.Evicted
		clusters := make([]*patternBucket, len(cs.Clusters))
		for i, cl := range cs.Clusters {
			buckets := cl.Buckets
			if buckets == nil {
				buckets = map[int64]int{}
			}
			clusters[i] = &patternBucket{level: cs.Level, buckets: buckets, total: cl.Total, tokens: cl.Tokens, spacesAfter: cl.Spaces, format: cl.Format, used: cl.Used}
		}
		c.live = clusters
		for _, tree := range cs.Trees {
			c.trees[patternTreeKey{format: tree.Format, tokens: tree.Tokens}] = restorePatternNode(tree.Root, clusters)
		}
		t.miner.miners[patternMinerKey{stream: cs.Stream, level: cs.Level}] = c
		t.miner.order = append(t.miner.order, c)
	}
	t.folded = map[string][]patternFoldedCluster{}
	for stream, clusters := range snap.Folded {
		for _, f := range clusters {
			t.folded[stream] = append(t.folded[stream], patternFoldedCluster{level: f.Level, pattern: f.Pattern, samples: f.Samples})
		}
	}
	s := &patternSelectorState{fromNs: snap.FromNs, toNs: snap.ToNs, streams: make(map[string]struct{}, len(snap.Streams)), selector: selector}
	for _, stream := range snap.Streams {
		s.streams[stream] = struct{}{}
	}
	t.selectors = map[string]*patternSelectorState{selector: s}
	return s
}

func restorePatternNode(ns patternNodeSnapshot, clusters []*patternBucket) *patternTreeNode {
	n := &patternTreeNode{}
	for _, i := range ns.Clusters {
		if i >= 0 && i < len(clusters) {
			n.clusters = append(n.clusters, clusters[i])
			clusters[i].leaf = n
		}
	}
	for i, key := range ns.Keys {
		if i >= len(ns.Children) {
			break
		}
		child := restorePatternNode(ns.Children[i], clusters)
		if i == 0 {
			n.firstKey, n.first = key, child
			continue
		}
		if n.more == nil {
			n.more = make(map[string]*patternTreeNode, len(ns.Keys)-1)
		}
		n.more[key] = child
	}
	return n
}

// encodePatternStateSnapshot is the snapshot gzipped JSON, as it is cached.
func encodePatternStateSnapshot(snap patternStateSnapshot) ([]byte, error) {
	raw, err := json.Marshal(snap)
	if err != nil {
		return nil, err
	}
	return compressPatternStateSnapshot(raw)
}

// compressPatternStateSnapshot gzips the snapshot's JSON at the fastest level: the state's JSON is mostly numbers
// and repeated keys, so the fastest level costs ~10% more bytes for half the time (measured on a real state of a
// million lines: 62 ms against 124 ms for 5.9 MB against 5.4 MB), and any gzip reader reads it.
func compressPatternStateSnapshot(raw []byte) ([]byte, error) {
	var buf bytes.Buffer
	zw, err := gzip.NewWriterLevel(&buf, gzip.BestSpeed)
	if err != nil {
		return nil, err
	}
	if _, err := zw.Write(raw); err != nil {
		return nil, err
	}
	if err := zw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func decodePatternStateSnapshot(data []byte, maxBytes int64) (patternStateSnapshot, bool) {
	var snap patternStateSnapshot
	zr, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return snap, false
	}
	defer func() { _ = zr.Close() }()
	if err := json.NewDecoder(io.LimitReader(zr, maxBytes)).Decode(&snap); err != nil || snap.V != patternStateSnapshotVersion {
		return patternStateSnapshot{}, false
	}
	return snap, true
}

// p.patternsModel.snapshotTTL() keeps a snapshot as long as the samples it holds matter: Loki's retention and the hour
// the state starts at.
func (m patternModel) snapshotTTL() time.Duration { return m.retention() + time.Hour }

// writePatternStateSnapshot writes the selector's state to the cache under its key (memory, disk and its replicas
// on the peers), at most every patternStateSnapshotEvery unless now. The caller holds the state's lock. A
// snapshot written now (a state just built) is written at once; one of a refreshed state is encoded in the
// background once the caller releases the lock, so no request waits for it.
func (p *Proxy) writePatternStateSnapshot(ctx context.Context, key string, t *patternTenantState, s *patternSelectorState, now bool) {
	if p.cache == nil || key == "" || (!now && time.Since(t.snapshotAt) < patternStateSnapshotEvery) {
		return
	}
	t.snapshotAt = time.Now()
	store := p.patternState
	if now || store == nil {
		p.encodeAndWritePatternStateSnapshot(ctx, key, t, s)
		return
	}
	store.wg.Add(1)
	go func() {
		defer store.wg.Done()
		t.mu.Lock()
		if store.ctx.Err() != nil || t.selectors[s.key()] != s {
			t.mu.Unlock()
			return
		}
		p.encodeAndWritePatternStateSnapshotReleasing(ctx, key, t, s)
	}()
}

// writePatternStateSnapshotAfterAnswer writes the snapshot as writePatternStateSnapshot does, but after the request
// that built the state is answered, also a first one (cold): encoding a state of a million lines took 2.7 s of a
// 5.3 s cold ask, and a peer needs the snapshot a moment later, not before the client has its answer. A state
// dropped for the store's byte cap before the write is rebuilt by the next request, not continued.
func (p *Proxy) writePatternStateSnapshotAfterAnswer(ctx context.Context, key string, t *patternTenantState, s *patternSelectorState, cold bool) {
	if p.patternState == nil || !cold {
		p.writePatternStateSnapshot(ctx, key, t, s, cold)
		return
	}
	if p.cache == nil || key == "" {
		return
	}
	t.snapshotAt = time.Now()
	store := p.patternState
	store.wg.Add(1)
	go func() {
		defer store.wg.Done()
		t.mu.Lock()
		if store.ctx.Err() != nil || t.selectors[s.key()] != s {
			t.mu.Unlock()
			return
		}
		p.encodeAndWritePatternStateSnapshotReleasing(ctx, key, t, s)
	}()
}

// encodeAndWritePatternStateSnapshot encodes the state and caches it, in parts when large; the caller holds the
// state's lock for all of it.
func (p *Proxy) encodeAndWritePatternStateSnapshot(ctx context.Context, key string, t *patternTenantState, s *patternSelectorState) {
	raw, err := json.Marshal(t.snapshot(s))
	if err != nil {
		return
	}
	p.compressAndStorePatternStateSnapshot(ctx, key, raw)
}

// encodeAndWritePatternStateSnapshotReleasing is encodeAndWritePatternStateSnapshot for a caller that holds the
// state's lock and wants it back as soon as the state is read: the JSON reads the state's maps, so it is made
// under the lock (about a third of the time), and the compression and the cache writes, the rest, run after the
// lock is released, so the asks of the tenant wait for the first part only.
func (p *Proxy) encodeAndWritePatternStateSnapshotReleasing(ctx context.Context, key string, t *patternTenantState, s *patternSelectorState) {
	raw, err := json.Marshal(t.snapshot(s))
	t.mu.Unlock()
	if err != nil {
		return
	}
	p.compressAndStorePatternStateSnapshot(ctx, key, raw)
}

func (p *Proxy) compressAndStorePatternStateSnapshot(ctx context.Context, key string, raw []byte) {
	data, err := compressPatternStateSnapshot(raw)
	if err != nil {
		return
	}
	// A peer takes a value of at most a few MB: a larger snapshot is cached in parts, each under its own key
	// (spread across the ring), with the key holding how many there are.
	size := p.patternSnapshotPart
	if size <= 0 {
		size = patternStateSnapshotPart
	}
	parts := (len(data) + size - 1) / size
	for i := 0; i < parts; i++ {
		end := min((i+1)*size, len(data))
		p.cache.SetWithTTL(key+"#"+strconv.Itoa(i), data[i*size:end], p.patternsModel.snapshotTTL())
	}
	manifest, _ := json.Marshal(patternStateSnapshotManifest{Parts: parts, Bytes: len(data)})
	p.cache.SetWithTTL(key, manifest, p.patternsModel.snapshotTTL())
	p.observeInternalOperation(ctx, "patterns_state_snapshot", "written", 0)
}

// patternStateSnapshotPart is the most bytes of a snapshot cached under one key; a proxy's own patternSnapshotPart
// replaces it (a test sets that, never this).
const patternStateSnapshotPart = 4 << 20

// patternStateSnapshotManifest is what a snapshot's key holds: how many parts the snapshot was cached in, under
// the key followed by #0, #1 and so on, and its size.
type patternStateSnapshotManifest struct {
	Parts int `json:"parts"`
	Bytes int `json:"bytes"`
}

// loadPatternStateSnapshot restores the selector's state from the cache (memory, disk, then the key's replicas on
// the peers) when its holder wrote one; nil when there is none or it is unreadable. The caller holds the state's
// lock.
func (p *Proxy) loadPatternStateSnapshot(ctx context.Context, key, selector string, t *patternTenantState) *patternSelectorState {
	if p.cache == nil || key == "" {
		return nil
	}
	raw, ok := p.cacheGet(ctx, p.cache, key)
	if !ok {
		return nil
	}
	var manifest patternStateSnapshotManifest
	if json.Unmarshal(raw, &manifest) != nil || manifest.Parts <= 0 || manifest.Bytes <= 0 {
		return nil
	}
	data := make([]byte, 0, manifest.Bytes)
	for i := 0; i < manifest.Parts; i++ {
		part, ok := p.cacheGet(ctx, p.cache, key+"#"+strconv.Itoa(i))
		if !ok {
			return nil // a part is gone: the state is built again
		}
		data = append(data, part...)
	}
	if len(data) != manifest.Bytes {
		return nil
	}
	snap, ok := decodePatternStateSnapshot(data, 1<<30)
	if !ok {
		return nil
	}
	t.snapshotAt = time.Now()
	p.observeInternalOperation(ctx, "patterns_state_snapshot", "restored", 0)
	return t.restore(selector, snap)
}
