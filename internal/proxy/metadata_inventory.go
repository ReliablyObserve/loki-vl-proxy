package proxy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// Time-bucketed metadata inventory.
//
// A VictoriaLogs metadata listing (stream_field_names, stream_field_values,
// field_names, field_values) over [start, end) costs time and memory in
// proportion to the rows and distinct streams in the range: on the e2e stack
// a stream_field_names call takes 0.08 s over 5 minutes, 0.6 s over an hour,
// 5.5 s over 6 hours and 35 s over 7 days, and the 7-day one holds 0.8 GiB.
// Loki answers the same /labels from its index in milliseconds. Grafana asks
// again for a window shifted by a few seconds on every refresh, and every
// shifted window used to be a new full-range scan.
//
// The listing of a range is the union of the listings of any partition of
// that range, and its hits are the sum (VictoriaLogs treats end as exclusive,
// so [a, b) and [b, c) never count a row twice). The inventory therefore
// splits a window into UTC-aligned day, hour, 5-minute and minute buckets
// (the largest aligned bucket that fits, from either side), caches each
// sealed bucket in the shared read cache (memory, disk and the peer fleet),
// and asks VictoriaLogs only for what is not cached: the unaligned edges, the
// last minute (never cached), and buckets whose entry is missing or due for
// revalidation. A missing hour or day is merged from its cached children
// before any scan. The merged answer is ordered as VictoriaLogs orders it
// (hits descending, then natural order), so a caller sees exactly the answer
// of a single full-range call.
//
// Freshness. A sealed bucket changes only if rows are written with old
// timestamps. Each entry is revalidated after a delay that grows with the
// bucket's age (the labels TTL for the last hour, up to one hour for buckets
// older than a day, as the endpoint caches already scale by window). Hour and
// day buckets of a query without pipes carry the bucket's row count, read
// before the scan; on revalidation a count (0.03-0.2 s per day for * on the
// e2e stack, against 5-20 s for the scan) that still matches proves the
// bucket unchanged, so its scan is not repeated. The counted buckets of such a
// query (hours, days and every empty bucket) that ended within
// max-metadata-cache-freshness are confirmed on every listing by one count per
// contiguous run (revalidateLiveRuns), as Loki reads that window live, so rows
// backfilled into them appear on the next listing.
// Rows in VictoriaLogs are append-only; retention drops whole days.

const (
	// metadataInventoryKeyVersion versions the bucket cache keys.
	metadataInventoryKeyVersion = "vlinv-v1"
	// metadataInventorySealLag keeps the most recent minute out of the
	// cache: rows arriving a few seconds late still land in an uncached
	// segment that every request reads from VictoriaLogs.
	metadataInventorySealLag = time.Minute
	// metadataInventoryEntryTTL is how long a bucket entry is kept at all.
	// Within it, the entry is revalidated on the schedule of
	// metadataInventoryRevalidateAfter.
	metadataInventoryEntryTTL = 24 * time.Hour
	// metadataInventoryMaxSegments bounds the plan of one request; a window
	// that would need more (years at day granularity) is asked in one call.
	metadataInventoryMaxSegments = 1000
	// metadataInventoryMinWindow is the smallest window worth splitting.
	metadataInventoryMinWindow = 10 * time.Minute
	// metadataInventoryFineBucket is the largest bucket below one hour.
	metadataInventoryFineBucket = 5 * time.Minute
	// metadataInventoryMinStartNs keeps bucket bounds in the range
	// VictoriaLogs reads as nanoseconds (it reads shorter integers as
	// seconds, milliseconds or microseconds, and negative ones as relative).
	metadataInventoryMinStartNs = int64(1e14)
	// DefaultMetadataInventoryParallelism is how many bucket listings one
	// request may have in flight. VictoriaLogs already spreads one query
	// over its cores, so more buys little: three concurrent 7-day scans took
	// 1.8x as long as one on the e2e stack.
	DefaultMetadataInventoryParallelism = 4
)

// metadataInventoryLevels are the bucket sizes, largest first; each divides
// the previous one, and all are aligned to the Unix epoch (UTC).
var metadataInventoryLevels = []time.Duration{24 * time.Hour, time.Hour, metadataInventoryFineBucket, time.Minute}

// metadataInventoryPaths are the VictoriaLogs listings whose answers can be
// merged across time buckets.
var metadataInventoryPaths = map[string]bool{
	"/select/logsql/stream_field_names":  true,
	"/select/logsql/stream_field_values": true,
	"/select/logsql/field_names":         true,
	"/select/logsql/field_values":        true,
}

// inventorySegment is one piece of a planned window: [start, end) in Unix
// nanoseconds. level indexes metadataInventoryLevels; -1 is an uncached edge.
type inventorySegment struct {
	start, end int64
	level      int
}

// planInventorySegments splits [start, end) into aligned buckets and
// uncached edges. Only [start, sealBefore) may be bucketed; the rest is one
// edge. From the left, every step takes the largest level aligned at the
// cursor that still fits, or an edge up to the next minute boundary.
func planInventorySegments(start, end, sealBefore int64) []inventorySegment {
	if end <= start {
		return nil
	}
	var out []inventorySegment
	addEdge := func(a, b int64) {
		if b <= a {
			return
		}
		if n := len(out); n > 0 && out[n-1].level < 0 && out[n-1].end == a {
			out[n-1].end = b
			return
		}
		out = append(out, inventorySegment{start: a, end: b, level: -1})
	}
	limit := end
	if sealBefore < limit {
		limit = sealBefore
	}
	finest := int64(metadataInventoryLevels[len(metadataInventoryLevels)-1])
	cur := start
	for cur < limit {
		placed := false
		for li, lvl := range metadataInventoryLevels {
			size := int64(lvl)
			if cur%size == 0 && cur+size <= limit {
				out = append(out, inventorySegment{start: cur, end: cur + size, level: li})
				cur += size
				placed = true
				break
			}
		}
		if placed {
			continue
		}
		next := (cur/finest + 1) * finest
		if cur < 0 && cur%finest != 0 {
			next = (cur / finest) * finest
		}
		if next > limit {
			next = limit
		}
		addEdge(cur, next)
		cur = next
	}
	addEdge(cur, end)
	return out
}

// inventoryEntry is a cached bucket listing.
type inventoryEntry struct {
	Values  []string `json:"v"`
	Hits    []int64  `json:"h"`
	Rows    int64    `json:"r"` // rows in the bucket read before the scan; -1 when unknown
	Checked int64    `json:"c"` // Unix ns of the scan or of the last count that confirmed it
}

// vlValueHits is one entry of a VictoriaLogs listing.
type vlValueHits struct {
	Value string `json:"value"`
	Hits  int64  `json:"hits"`
}

func decodeVLValueHits(body []byte) ([]vlValueHits, error) {
	var resp struct {
		Values []vlValueHits `json:"values"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, err
	}
	return resp.Values, nil
}

// sortVLValueHits orders a listing as VictoriaLogs does: hits descending,
// then natural order of the value. One three-way comparison per pair; the
// stable sort keeps the earlier order exactly and is the faster one here,
// because a merged listing is a run of already sorted parts.
func sortVLValueHits(items []vlValueHits) {
	slices.SortStableFunc(items, func(a, b vlValueHits) int {
		if a.Hits != b.Hits {
			return cmp.Compare(b.Hits, a.Hits)
		}
		return compareNatural(a.Value, b.Value)
	})
}

// mergeVLValueHits sums the hits of equal values across bucket listings and
// orders the union like VictoriaLogs, which merges the per-partition
// listings of one call the same way (MergeValuesWithHits): when any part
// carries a zero hit count (VictoriaLogs zeroes the hits of a listing it
// truncated), every hit of the union is zeroed.
func mergeVLValueHits(parts ...[]vlValueHits) []vlValueHits {
	total := 0
	zeroed := false
	for _, part := range parts {
		total += len(part)
		for _, item := range part {
			zeroed = zeroed || item.Hits == 0
		}
	}
	index := make(map[string]int, total)
	merged := make([]vlValueHits, 0, total)
	for _, part := range parts {
		for _, item := range part {
			if i, ok := index[item.Value]; ok {
				merged[i].Hits += item.Hits
				continue
			}
			index[item.Value] = len(merged)
			merged = append(merged, item)
		}
	}
	if zeroed {
		for i := range merged {
			merged[i].Hits = 0
		}
	}
	sortVLValueHits(merged)
	return merged
}

// compareNatural compares strings the way VictoriaLogs orders listings with
// equal hits: runs of decimal digits compare by numeric value (then by run
// length), everything else bytewise, and a digit sorts before a non-digit.
// It returns -1, 0 or +1, and 0 only for equal strings.
func compareNatural(a, b string) int {
	sign := 1 // -1 once a and b are swapped
	for {
		if len(a) > len(b) {
			a, b = b, a
			sign = -sign
		}
		i := 0
		for i < len(a) {
			ca, cb := a[i], b[i]
			da, db := isASCIIDigit(ca), isASCIIDigit(cb)
			if da && db {
				break
			}
			if da {
				return -sign
			}
			if db {
				return sign
			}
			if ca != cb {
				if ca < cb {
					return -sign
				}
				return sign
			}
			i++
		}
		a, b = a[i:], b[i:]
		if len(a) == 0 {
			if len(b) == 0 {
				return 0
			}
			return -sign
		}
		na, la, okA := leadingNumber(a)
		nb, lb, okB := leadingNumber(b)
		if !okA || !okB {
			return sign * strings.Compare(a, b)
		}
		if na != nb {
			if na < nb {
				return -sign
			}
			return sign
		}
		if la != lb {
			if la < lb {
				return -sign
			}
			return sign
		}
		a, b = a[la:], b[lb:]
	}
}

func isASCIIDigit(c byte) bool { return c >= '0' && c <= '9' }

// leadingNumber parses the run of digits at the start of s. ok is false when
// the run overflows, and the caller falls back to a bytewise comparison.
func leadingNumber(s string) (n uint64, length int, ok bool) {
	n = uint64(s[0] - '0')
	length = 1
	for length < len(s) && isASCIIDigit(s[length]) {
		if n > (math.MaxUint64-9)/10 {
			return 0, 0, false
		}
		n = n*10 + uint64(s[length]-'0')
		length++
	}
	return n, length, true
}

// inventoryQueryShape tells whether a LogsQL metadata query can be answered
// bucket by bucket, and whether a row count proves a bucket unchanged.
//
// Bucketable: every pipe works on one row at a time, there is no subquery
// (which VictoriaLogs would evaluate over the whole range), no _time filter
// and no query options. Countable: the query is *, stream filters and field
// filters only. Counting the rows such a query matches reads block headers
// (for *), the stream index or the filtered fields' columns, less than the
// listing itself, and rows are append-only, so an unchanged count means an
// unchanged set of matching rows and an unchanged listing. Word and phrase
// filters are not counted: their count reads every message, and these counts
// are not admission-limited; nor are pipes, whose count would redo their
// work.
func inventoryQueryShape(query string) (bucketable, countable bool) {
	query = strings.TrimSpace(query)
	if query == "" {
		return false, false
	}
	var (
		unquoted strings.Builder
		pipes    []int
		depth    int
		quote    byte
	)
	for i := 0; i < len(query); i++ {
		c := query[i]
		if quote != 0 {
			if c == '\\' && quote != '`' {
				i++
				continue
			}
			if c == quote {
				quote = 0
				unquoted.WriteByte('"')
			}
			continue
		}
		switch c {
		case '"', '\'', '`':
			quote = c
			unquoted.WriteByte('"')
			continue
		case '(':
			depth++
		case ')':
			depth--
		case '|':
			if depth != 0 {
				return false, false // a subquery
			}
			pipes = append(pipes, unquoted.Len())
		}
		unquoted.WriteByte(c)
	}
	if quote != 0 || depth != 0 {
		return false, false
	}
	text := unquoted.String()
	lower := strings.ToLower(text)
	if strings.Contains(lower, "_time") || strings.Contains(lower, "options(") {
		return false, false
	}
	for idx, at := range pipes {
		stageEnd := len(text)
		if idx+1 < len(pipes) {
			stageEnd = pipes[idx+1]
		}
		stage := strings.TrimSpace(text[at+1 : stageEnd])
		name := stage
		if cut := strings.IndexAny(stage, " (\t"); cut >= 0 {
			name = stage[:cut]
		}
		if !rowLocalLogsQLPipes[strings.ToLower(name)] {
			return false, false
		}
	}
	return true, len(pipes) == 0 && countableFilters(text)
}

// streamFilterGroup matches a stream filter's braces once quoted strings have
// been collapsed (inventoryQueryShape).
var streamFilterGroup = regexp.MustCompile(`\{[^{}]*\}`)

// countableFilters reports whether a pipe-free LogsQL filter, with its quoted
// strings collapsed to a single quote, consists only of *, stream filters
// ({...} or _stream:{...}) and field filters (name:...) other than on _msg,
// joined by and/or/not, - and parentheses: filters whose count reads block
// headers, the stream index or single columns, never every message.
func countableFilters(text string) bool {
	text = streamFilterGroup.ReplaceAllString(text, "{}")
	text = strings.NewReplacer("(", " ", ")", " ").Replace(text)
	for _, token := range strings.Fields(text) {
		token = strings.ToLower(strings.TrimLeft(token, "!-"))
		switch {
		case token == "" || token == "*" || token == "and" || token == "or" || token == "not":
		case token == "{}" || strings.HasPrefix(token, "_stream:"):
		case strings.HasPrefix(token, "_msg:") || strings.HasPrefix(token, `"`):
			return false
		case strings.Index(token, ":") > 0:
		default:
			return false
		}
	}
	return true
}

// rowLocalLogsQLPipes are the pipes whose output for a row depends on that
// row only, so a listing over a range is the union of listings over its parts.
var rowLocalLogsQLPipes = map[string]bool{
	"filter": true, "where": true, "format": true, "extract": true, "extract_regexp": true,
	"unpack_json": true, "unpack_logfmt": true, "unpack_syslog": true, "unpack_words": true,
	"unroll": true, "copy": true, "cp": true, "rename": true, "mv": true, "delete": true,
	"del": true, "rm": true, "drop": true, "fields": true, "keep": true, "replace": true,
	"replace_regexp": true, "math": true, "eval": true, "drop_empty_fields": true,
	"pack_json": true, "pack_logfmt": true, "len": true, "decolorize": true,
	"collapse_nums": true, "coalesce": true, "split": true,
}

// metadataInventoryRevalidateAfter is how long a bucket entry is served
// before it is revalidated: the base TTL for buckets that ended within the
// last hour, then 3x, 10x and 20x as the bucket ages past 6 h and a day, at
// most an hour (or the base, when the base is longer).
func metadataInventoryRevalidateAfter(bucketEnd, now int64, base time.Duration) time.Duration {
	if base <= 0 {
		base = CacheTTLs["labels"]
	}
	age := time.Duration(now - bucketEnd)
	after := base
	switch {
	case age <= time.Hour:
	case age <= 6*time.Hour:
		after = 3 * base
	case age <= 24*time.Hour:
		after = 10 * base
	default:
		after = 20 * base
	}
	ceiling := time.Hour
	if base > ceiling {
		ceiling = base
	}
	if after > ceiling {
		after = ceiling
	}
	return after
}

// resolveMetadataInventoryParallelism maps 0 to the default and a negative
// value to "inventory off".
func resolveMetadataInventoryParallelism(configured int) int {
	switch {
	case configured < 0:
		return 0
	case configured == 0:
		return DefaultMetadataInventoryParallelism
	default:
		return configured
	}
}

// metadataInventoryEnabled reports whether listings may be bucketed at all.
func (p *Proxy) metadataInventoryEnabled() bool {
	return p != nil && p.metadataInventoryParallelism > 0 && p.cache != nil && p.cache.MaxEntrySizeBytes() > 0
}

// inventoryPlan decides whether a listing is answered from buckets and
// returns the plan. The plan must hold at least one cacheable bucket.
func (p *Proxy) inventoryPlan(path string, params url.Values, now time.Time) ([]inventorySegment, bool) {
	if !p.metadataInventoryEnabled() || !metadataInventoryPaths[path] {
		return nil, false
	}
	if limit := strings.TrimSpace(params.Get("limit")); limit != "" && limit != "0" {
		// A truncated listing of a range is not the union of truncated
		// listings of its parts.
		return nil, false
	}
	if bucketable, _ := inventoryQueryShape(params.Get("query")); !bucketable {
		return nil, false
	}
	startNs, okStart := parseLokiTimeToUnixNano(params.Get("start"))
	endNs, okEnd := parseLokiTimeToUnixNano(params.Get("end"))
	if !okStart || !okEnd || endNs-startNs < int64(metadataInventoryMinWindow) || startNs < metadataInventoryMinStartNs {
		return nil, false
	}
	plan := planInventorySegments(startNs, endNs, now.Add(-metadataInventorySealLag).UnixNano())
	if len(plan) == 0 || len(plan) > metadataInventoryMaxSegments {
		return nil, false
	}
	for _, seg := range plan {
		if seg.level >= 0 {
			return plan, true
		}
	}
	return nil, false
}

// inventoryKeyBase identifies the listing a bucket belongs to: tenant, auth
// scope, endpoint and every parameter but the time range.
func (p *Proxy) inventoryKeyBase(ctx context.Context, path string, params url.Values) string {
	rest := url.Values{}
	for k, vs := range params {
		if k == "start" || k == "end" {
			continue
		}
		rest[k] = vs
	}
	return p.metadataFieldNamesCacheKey(ctx, metadataInventoryKeyVersion+":"+path+":", rest)
}

var inventoryBucketPrefixes = func() []string {
	prefixes := make([]string, len(metadataInventoryLevels))
	for i, level := range metadataInventoryLevels {
		prefixes[i] = ":" + level.String() + ":"
	}
	return prefixes
}()

func appendBucketSuffix(dst []byte, seg inventorySegment) []byte {
	return strconv.AppendInt(append(dst, inventoryBucketPrefixes[seg.level]...), seg.start, 10)
}

func inventoryBucketKey(base string, seg inventorySegment) string {
	var buf [48]byte
	return base + string(appendBucketSuffix(buf[:0], seg))
}

// listingCountable reports whether the buckets of a listing of query are
// confirmed by row counts. A scope whose counts ran past their budget lists
// without counting, and lists its live buckets again on the slow schedule
// (metadata_inventory_count_budget.go), which the returned context carries.
func (p *Proxy) listingCountable(ctx context.Context, query string) (context.Context, bool) {
	_, countable := inventoryQueryShape(query)
	if countable && p.inventoryCountSlow(ctx, query) {
		return withInventoryCountSlow(ctx), false
	}
	return ctx, countable
}

// fetchVLListing returns a VictoriaLogs metadata listing with hits, in
// VictoriaLogs' order, from the bucket inventory when the listing allows it.
func (p *Proxy) fetchVLListing(ctx context.Context, path string, params url.Values) ([]vlValueHits, error) {
	now := time.Now()
	if isInventoryWarm(ctx) {
		return p.warmInventoryListing(p.withReadOperation(ctx, opWarm), path, params, now)
	}
	names := path == "/select/logsql/stream_field_names" && isNamesOnlyListing(ctx)
	if names && p.metadataInventoryEnabled() && len(params) == 3 && params.Get("query") == "*" {
		if start, end, ok := shortLabelWindow(params.Get("start"), params.Get("end")); ok {
			return p.shortLabelNames(ctx, path, params, now, start, end)
		}
	}
	return p.fetchListingWindow(ctx, path, params, now, names)
}

// fetchListingWindow reads one interval. Only a caller that accepts names of
// an enclosing bucket may use a memory answer from a wider interval.
func (p *Proxy) fetchListingWindow(ctx context.Context, path string, params url.Values, now time.Time, allowHolders bool) ([]vlValueHits, error) {
	plan, ok := p.inventoryPlan(path, params, now)
	if !ok {
		return p.fetchVLListingOnce(p.withReadOperation(ctx, opDirect), path, params)
	}
	ctx, countable := p.listingCountable(ctx, params.Get("query"))
	base := p.inventoryKeyBase(ctx, path, params)
	ctx, oversize := p.inventoryListingMarker(ctx, base)
	if oversize {
		return p.fetchVLListingOnce(p.withReadOperation(ctx, opDirect), path, params)
	}
	ctx = p.withReadOperation(ctx, opInventory)
	p.observeInventoryEstimate(ctx, base, plan, countable)
	// The day bucket scans of a long-range listing go through the
	// metadata-scan limiter one scan at a time (inventoryScanKey). Hour and
	// shorter buckets are short scans, like any short listing, and edges and
	// minute buckets, the whole cost of a refresh, never wait.
	longListing := p.metadataScanLimiter != nil && isMetadataScanRequest(path, params, p.backendHeavyQueryMinRange)
	parts := make([][]vlValueHits, len(plan))
	// A bucket that fails (most often a 429 from the admission limiter) stops
	// new buckets from starting, but does not cancel the scans already
	// running: they finish and are cached, so the retry that follows a 429
	// continues where this request stopped instead of starting over. Only
	// the request's own context cancels them.
	var covers map[int][]inventorySegment
	if allowHolders {
		// The background fills start once this listing has its answer, so they
		// never compete with its own VictoriaLogs calls.
		// behind: a background read this answer needs was still running.
		touched, behind := plan, false
		defer func() { p.fillTouchedDays(ctx, path, params, base, touched, now, countable, behind) }()
		items, miss, pending := p.answerNamesFromMemory(path, base, plan, now)
		if miss == "unconfirmed" {
			p.confirmInBackground(ctx, path, params, base, pending, countable)
		}
		if miss == "unconfirmed" || miss == "uncached" {
			// A background read of a bucket this answer needs is running (the
			// previous listing's prefetch, or the confirmation just started):
			// wait for it within -metadata-edge-refresh-budget and look again,
			// rather than reading the pieces from VictoriaLogs.
			keys := make([]string, len(pending))
			for i, seg := range pending {
				keys[i] = inventoryBucketKey(base, seg)
				if _, running := p.inventoryInflight.Load(keys[i]); running {
					behind = true
				}
			}
			if p.waitForInventoryFills(ctx, keys) {
				items, miss, _ = p.answerNamesFromMemory(path, base, plan, now)
			}
		}
		if miss == "" {
			p.observeInternalOperation(ctx, "metadata_inventory", "memory", time.Since(now))
			recordInventoryPlan(ctx, true, 0, 0, 0, 0)
			return items, nil
		}
		if miss != "off" {
			p.observeInternalOperation(ctx, "metadata_inventory_memory_miss", miss, 0)
		}
		plan, covers = p.coverFinePieces(path, base, plan, now.Add(-metadataInventorySealLag).UnixNano(), countable)
	} else {
		plan, covers = p.setListingCovers(ctx, path, base, plan, now, countable, covers)
	}
	var rescan map[string]struct{}
	if countable {
		rescan = p.revalidateLiveRuns(ctx, path, params, base, plan)
		// One call counts the hour and day buckets the plan may scan or
		// revalidate (metadata_inventory_count_batch.go).
		ctx = p.withCountBatch(ctx, path, params.Get("query"), base, plan)
	}
	// Hour and day buckets are read -metadata-inventory-parallelism at a
	// time. The 5-minute and minute buckets and the edges of the window (at
	// most about fifteen on each side of its hours) start the same number at
	// a time until the first VictoriaLogs read of the listing succeeds, and
	// then all at once: each is a few minutes of data, and reading them four
	// at a time made a cold or revalidated near-now window ceil(n/4) rounds
	// of VictoriaLogs calls. When a listing read of this replica succeeded
	// within inventoryHealthyFor and none failed since, they all start at
	// once from the beginning, so a refresh is one round. A failed listing
	// read ends that state, after which a listing sends at most
	// -metadata-inventory-parallelism calls before a failure stops it. Bucket
	// scans still take the replica's inventory read slots
	// (-metadata-inventory-max-concurrent-reads).
	var group errgroup.Group
	limit := max(p.metadataInventoryParallelism, 1)
	coarse, fine := make(chan struct{}, limit), make(chan struct{}, limit)
	// When a listing read of this replica succeeded a moment ago and none
	// failed since, the gate starts open: a refresh starts its pieces at once,
	// in one round.
	healthy, healthyOnce := listingHealthyGate(p.inventoryReadsHealthy())
	var failed atomic.Bool
	var tally inventoryTally
	reread := 0
	for i, seg := range plan {
		group.Go(func() error {
			slot, err := waitListingPieceSlot(ctx, seg, coarse, fine, healthy)
			if err != nil {
				return err
			}
			if slot != nil {
				defer func() { <-slot }()
			}
			if failed.Load() {
				return nil
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			forced := false
			if seg.level >= 0 {
				_, forced = rescan[inventoryBucketKey(base, seg)]
			}
			items, outcome, err := p.fetchInventorySegment(ctx, path, params, base, seg, countable, longListing, forced)
			if err != nil {
				failed.Store(true)
				return err
			}
			if outcome != "cached" {
				// A VictoriaLogs read of this listing succeeded.
				healthyOnce.Do(func() { close(healthy) })
			}
			parts[i] = items
			tally.add(seg, outcome)
			return nil
		})
	}
	if err := group.Wait(); err != nil {
		// A listing that fails (most often a 429 or a timeout) still logs the
		// pieces it answered before the failure.
		recordInventoryPlan(ctx, false, tally.reused, tally.revalidated, tally.scanned, tally.edges)
		if errors.Is(err, errInventoryBucketTooLarge) && ctx.Err() == nil {
			// Remembered for an hour, so later listings of the same kind go
			// straight to one call.
			p.cache.SetWithTTL(base+":oversize", []byte("1"), time.Hour)
			return p.fetchVLListingOnce(ctx, path, params)
		}
		return nil, err
	}
	if len(covers) > 0 {
		n, err := p.resolveCovers(ctx, path, params, base, parts, covers, countable, longListing)
		if err != nil {
			return nil, err
		}
		reread = n
	}
	// An edge counts as scanned in the outcome, as it always has.
	p.observeInternalOperation(ctx, "metadata_inventory", inventoryOutcome(tally.scanned+tally.edges, tally.revalidated, tally.reused), time.Since(now))
	// The request line counts the pieces a covering hour made it read again as
	// scanned buckets (the metric's outcome above is unchanged).
	recordInventoryPlan(ctx, false, tally.reused, tally.revalidated, tally.scanned+reread, tally.edges)
	return p.mergeInventoryListing(ctx, path, parts)
}

// Check the final union too. Every window can fit individually even when
// the combined listing exceeds the request's response cap.
func (p *Proxy) mergeInventoryListing(ctx context.Context, path string, parts [][]vlValueHits) ([]vlValueHits, error) {
	merged := mergeVLValueHits(parts...)
	if err := p.checkMergedListingCap(ctx, path, merged); err != nil {
		return nil, err
	}
	return merged, nil
}

// listingHealthyGate is the channel a listing's fine pieces wait on
// (waitListingPieceSlot) and the once that closes it, closed already when
// open is set.
func listingHealthyGate(open bool) (chan struct{}, *sync.Once) {
	healthy, once := make(chan struct{}), &sync.Once{}
	if open {
		once.Do(func() { close(healthy) })
	}
	return healthy, once
}

// inventoryTally counts how a listing answered its pieces.
type inventoryTally struct {
	mu                                  sync.Mutex
	scanned, reused, revalidated, edges int
}

func (t *inventoryTally) add(seg inventorySegment, outcome string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch {
	case seg.level < 0:
		t.edges++
	case outcome == "scanned":
		t.scanned++
	case outcome == "revalidated":
		t.revalidated++
	default:
		t.reused++
	}
}

// waitListingPieceSlot waits until a piece of a listing may start: an hour
// or day bucket for one of the listing's coarse slots, a 5-minute or minute
// bucket or an edge for one of its fine slots, or for none once healthy is
// closed (fetchVLListing). It returns the channel to receive from when the
// piece is done, nil when it took no slot.
func waitListingPieceSlot(ctx context.Context, seg inventorySegment, coarse, fine chan struct{}, healthy <-chan struct{}) (chan struct{}, error) {
	switch seg.level {
	case 0, 1:
		select {
		case coarse <- struct{}{}:
			return coarse, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	default:
		select {
		case <-healthy:
			return nil, nil
		case fine <- struct{}{}:
			return fine, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

// setListingCovers applies coverFinePieces to the field names and values a
// label values listing reads (resolveLabelValueFields, readLabelValueFields): they are a
// set too, so the same covers apply, without the /labels prefetch.
func (p *Proxy) setListingCovers(ctx context.Context, path, base string, plan []inventorySegment, now time.Time, countable bool, covers map[int][]inventorySegment) ([]inventorySegment, map[int][]inventorySegment) {
	if !isNamesOnlyListing(ctx) {
		return plan, covers
	}
	return p.coverFinePieces(path, base, plan, now.Add(-metadataInventorySealLag).UnixNano(), countable)
}

// namesOnlyListingKey marks a listing whose caller reads only the set of
// names: /labels sorts them and never shows their hits. Such a listing may
// answer the pieces of a window finer than an hour from the hour that holds
// them (coverFinePieces), so the merged answer has the same names as one
// full-range call, but not its hits or its order.
type namesOnlyListingKey struct{}

func withNamesOnlyListing(ctx context.Context) context.Context {
	return context.WithValue(ctx, namesOnlyListingKey{}, true)
}

func isNamesOnlyListing(ctx context.Context) bool { return ctx.Value(namesOnlyListingKey{}) != nil }

// answerNamesFromMemory answers a names-only listing from the bucket entries
// in memory, without a VictoriaLogs call, when every piece of the plan is
// there: its own entry, or else the smallest bucket holding it (a minute,
// 5-minute, hour or day bucket of the same UTC day). The names of a holding
// bucket are a superset of the piece's, so the answer lists every name of
// one full-range call and, at most, names the same UTC day holds outside
// the window. That is Loki's granularity for stored data: its /labels lists
// the names of the day's index for any window that overlaps the day's data
// (registry semantics/label-inventory-exact-and-incremental). A holding
// bucket is used for a day only when the window's part of that day holds a
// non-empty bucket of its own, so a window with no rows in a day gets none of
// that day's names, as Loki answers.
//
// Freshness is the bounded staleness of -metadata-max-staleness (0 turns this
// path off): inside the live window every entry used must have been read or
// confirmed by a row count at most that long ago (markInventoryConfirmed);
// older ones follow their revalidation schedule. Otherwise the listing takes
// the path that reads VictoriaLogs.
//
// Otherwise it returns why ("off", "uncached", "unconfirmed",
// "no_rows_evidence") and the buckets that would let it answer: the cached
// entries it could not use only because they were not confirmed recently
// enough (for confirmInBackground), or the buckets that would hold the first
// piece it found no bucket for (a running background read may fill them).
func (p *Proxy) answerNamesFromMemory(path, base string, plan []inventorySegment, now time.Time) ([]vlValueHits, string, []inventorySegment) {
	if p.metadataMaxStaleness <= 0 || len(plan) == 0 {
		return nil, "off", nil
	}
	nowNs := cache.Now().UnixNano()
	live := nowNs - int64(p.inventoryLiveWindow())
	recent := nowNs - int64(p.metadataMaxStaleness)
	var unconfirmed []inventorySegment
	liveEdge := plan[len(plan)-1].end > now.Add(-metadataInventorySealLag).UnixNano()
	var deferredToListing bool
	usable := func(seg inventorySegment, exact bool) (inventoryEntry, bool) {
		key := inventoryBucketKey(base, seg)
		e, ok := p.peekInventoryEntry(key)
		if !ok {
			return inventoryEntry{}, false
		}
		if seg.end > live {
			if e.Checked >= recent || p.inventoryConfirmedSince(key, recent) {
				return e, true
			}
			if liveEdge && exact && p.listingRescansFineBucket(path, seg, e, nowNs) {
				deferredToListing = true
			} else {
				unconfirmed = append(unconfirmed, seg)
			}
			return e, false
		}
		return e, p.inventoryEntryFresh(path, seg, e)
	}
	day := int64(24 * time.Hour)
	evidence := map[int64]bool{}
	needs := map[int64]bool{}
	used := map[inventorySegment]bool{}
	var parts [][]vlValueHits
	for _, seg := range plan {
		if seg.level >= 0 {
			if e, ok := usable(seg, true); ok {
				if len(e.Values) > 0 {
					evidence[seg.start-seg.start%day] = true
				}
				parts = append(parts, e.items())
				continue
			}
		}
		found := false
		for li := len(metadataInventoryLevels) - 1; li >= 0 && !found; li-- {
			if seg.level >= 0 && li >= seg.level {
				continue
			}
			size := int64(metadataInventoryLevels[li])
			a := inventorySegment{start: seg.start - seg.start%size, level: li}
			a.end = a.start + size
			if a.end < seg.end {
				continue // the unsealed end of the window: nothing holds it
			}
			if used[a] {
				found = true
				break
			}
			if e, ok := usable(a, false); ok {
				used[a] = true
				parts = append(parts, e.items())
				found = true
			}
		}
		if !found {
			if len(unconfirmed) > 0 || deferredToListing {
				return nil, "unconfirmed", unconfirmed
			}
			// The buckets that would hold the piece, which a background read
			// may be filling.
			var holders []inventorySegment
			for li := len(metadataInventoryLevels) - 1; li >= 0; li-- {
				if seg.level >= 0 && li >= seg.level {
					continue
				}
				size := int64(metadataInventoryLevels[li])
				holders = append(holders, inventorySegment{start: seg.start - seg.start%size, end: seg.start - seg.start%size + size, level: li})
			}
			return nil, "uncached", holders
		}
		needs[seg.start-seg.start%day] = true
	}
	for d := range needs {
		if !evidence[d] {
			return nil, "no_rows_evidence", nil
		}
	}
	return mergeVLValueHits(parts...), "", nil
}

// A live edge still requires the foreground listing. For an exact fine
// bucket in the last hour, coverPays rejects an enclosing hour. When the
// listing has expired without a row count, the foreground plan rescans it.
// A background confirmation would race that scan in a separate flight.
func (p *Proxy) listingRescansFineBucket(path string, seg inventorySegment, e inventoryEntry, nowNs int64) bool {
	return seg.level >= 2 && seg.end > nowNs-int64(time.Hour) && e.Rows < 0 && !p.inventoryEntryFresh(path, seg, e)
}

// confirmInBackground confirms, in the background, the cached entries a
// memory answer could not use because no row count confirmed them within
// -metadata-max-staleness: a count equal to the entry's rows confirms it
// (markInventoryConfirmed), anything else reads the bucket again. At most a
// few per listing, each once at a time.
func (p *Proxy) confirmInBackground(ctx context.Context, path string, params url.Values, base string, segs []inventorySegment, countable bool) {
	const maxPerListing = 8
	if len(segs) > maxPerListing {
		segs = segs[:maxPerListing]
	}
	for _, seg := range segs {
		key := inventoryBucketKey(base, seg)
		p.runInventoryBackground(ctx, key, func(bg context.Context) error {
			if e, ok := p.peekInventoryEntry(key); ok && countable && e.Rows >= 0 {
				rows, at, err := p.countInventoryRows(bg, params.Get("query"), seg, cache.Now().UnixNano())
				if err != nil {
					return err
				}
				if rows == e.Rows {
					p.markInventoryConfirmed(key, at)
					return nil
				}
			}
			_, _, err := p.fetchInventorySegment(bg, path, withTimeRange(params, seg.start, seg.end), base, seg, countable, false, true)
			return err
		})
	}
}

// markInventoryConfirmed records, in this replica's memory for
// -metadata-max-staleness, that a row count confirmed a bucket entry.
func (p *Proxy) markInventoryConfirmed(key string, at int64) {
	if p.metadataMaxStaleness <= 0 {
		return
	}
	p.cache.SetLocalOnlyWithTTL(key+":confirmed", []byte(strconv.FormatInt(at, 10)), p.metadataMaxStaleness)
}

func (p *Proxy) inventoryConfirmedSince(key string, notBefore int64) bool {
	raw, ok := p.cache.Peek(key + ":confirmed")
	if !ok {
		return false
	}
	at, err := strconv.ParseInt(string(raw), 10, 64)
	return err == nil && at >= notBefore
}

// fillTouchedDays reads, in the background, the hour buckets a later moved
// window needs to be answered from memory (answerNamesFromMemory) and that a
// names-only listing touches without reading them whole, in this order: the
// hour holding the window's start, the hour before it and the hour holding
// its end, skipping hours cached or being read. The label browser moved back
// by a few minutes or by an hour then finds every piece of its ends held by a
// cached hour (each listing reads the hour the next one moved back by an hour
// starts in). When listings come faster than their background reads (behind:
// the listing found a bucket it needed still being read, or one of those
// hours is), the next window's hour is still being read too; the listing then
// also reads the hour two before its start, the one the window after next
// starts in, a request earlier (gate BackToBackMovedWindows). Listings that
// come slower read nothing more. The hours
// read per listing are at most three and span at most the window's own
// width: a window of six hours or more reads up to three, a window under an
// hour none. Each read is one row count
// and one listing, cached like every bucket (memory, disk and peers) and
// shared by every later listing of the same query and scope, in the
// background inventory lane (skipped when the metadata-scan limiter is
// closed), one per bucket at a time. -metadata-inventory-prefetch=false or
// -metadata-max-staleness=0 turns it off.
func (p *Proxy) fillTouchedDays(ctx context.Context, path string, params url.Values, base string, plan []inventorySegment, now time.Time, countable, behind bool) {
	if !p.metadataInventoryPrefetch || p.metadataMaxStaleness <= 0 || len(plan) == 0 || isBackgroundInventory(ctx) {
		return
	}
	sealBefore := now.Add(-metadataInventorySealLag).UnixNano()
	first, last := plan[0].start, plan[len(plan)-1].end
	hour := int64(time.Hour)
	holding := func(at, size int64, level int) inventorySegment {
		return inventorySegment{start: at - at%size, end: at - at%size + size, level: level}
	}
	candidates := []inventorySegment{
		holding(first, hour, 1),
		holding(first-hour, hour, 1),
		holding(last-1, hour, 1),
		holding(first-2*hour, hour, 1),
	}
	budget := last - first
	var fills []inventorySegment
	for i, seg := range candidates {
		if len(fills) == 3 || (i == 3 && !behind) {
			break
		}
		if seg.end > sealBefore || (first <= seg.start && seg.end <= last) || slices.Contains(fills, seg) {
			continue // not sealed, read whole by the plan, or listed
		}
		if _, ok := p.cache.Peek(inventoryBucketKey(base, seg)); ok {
			continue
		}
		if _, running := p.inventoryInflight.Load(inventoryBucketKey(base, seg)); running {
			behind = true
			continue
		}
		if seg.end-seg.start > budget {
			continue
		}
		budget -= seg.end - seg.start
		fills = append(fills, seg)
	}
	for _, seg := range fills {
		key := inventoryBucketKey(base, seg)
		p.runInventoryBackground(ctx, key, func(bg context.Context) error {
			_, _, err := p.fetchInventorySegment(bg, path, withTimeRange(params, seg.start, seg.end), base, seg, countable, p.metadataScanLimiter != nil && seg.level == 0, false)
			return err
		})
	}
}

// runInventoryBackground runs fill once per key at a time, detached from
// the request (its tenant and auth scope kept), in the background inventory
// lane, bounded by the background timeout and stopped at shutdown. While it
// runs, its key is in p.inventoryInflight with a channel closed when it ends,
// so a listing that needs the bucket it reads can wait for it
// (waitForInventoryFills) instead of reading the bucket's pieces itself.
func (p *Proxy) runInventoryBackground(ctx context.Context, key string, fill func(context.Context) error) {
	s := &p.metadataEdges
	s.mu.Lock()
	if s.base == nil {
		s.base, s.stop = context.WithCancel(context.Background())
	}
	base := s.base
	if base.Err() != nil {
		s.mu.Unlock()
		return
	}
	done := make(chan struct{})
	if _, running := p.inventoryInflight.LoadOrStore(key, done); running {
		s.mu.Unlock()
		return
	}
	s.wg.Add(1)
	s.mu.Unlock()
	p.inventoryBackgroundRunning.Add(1)
	// Its VictoriaLogs calls are not the request's (X-Loki-VL-Backend-Calls).
	detached := withBackgroundInventory(context.WithValue(context.WithoutCancel(ctx), requestTelemetryKey, (*requestTelemetry)(nil)))
	go func() {
		defer s.wg.Done()
		defer p.inventoryBackgroundRunning.Add(-1)
		defer close(done)
		defer p.inventoryInflight.Delete(key)
		started := time.Now()
		bg, cancel := context.WithTimeout(detached, p.labelBackgroundTimeout())
		defer cancel()
		defer context.AfterFunc(base, cancel)()
		err := fill(bg)
		outcome := "ok"
		if err != nil {
			outcome = "error"
			if isHeavyQueryQueueFull(err) {
				outcome = "skipped"
			}
			p.log.Debug("background label inventory read failed", "error", err)
		}
		p.observeInternalOperation(bg, "metadata_inventory_background", outcome, time.Since(started))
	}()
}

// waitForInventoryFills waits, at most -metadata-edge-refresh-budget, for the
// background reads of keys that are running, and reports whether it waited
// for any.
func (p *Proxy) waitForInventoryFills(ctx context.Context, keys []string) bool {
	var waits []chan struct{}
	for _, key := range keys {
		if v, ok := p.inventoryInflight.Load(key); ok {
			waits = append(waits, v.(chan struct{}))
		}
	}
	if len(waits) == 0 || p.metadataEdgeRefreshBudget <= 0 {
		return false
	}
	timer := time.NewTimer(p.metadataEdgeRefreshBudget)
	defer timer.Stop()
	for _, done := range waits {
		select {
		case <-done:
		case <-timer.C:
			return true
		case <-ctx.Done():
			return true
		}
	}
	return true
}

// coverFinePieces replaces, in the plan of a names-only listing, each run of
// pieces finer than an hour (5-minute and minute buckets, unaligned edges)
// that lies inside one sealed hour by that hour, when that saves VictoriaLogs
// calls (coverPays). It returns the new plan and, by plan index, the pieces
// each covering hour stands in for.
//
// The names of a piece are a subset of the names of any bucket holding it,
// so a covering hour whose names all appear in the rest of the window adds no
// name and the pieces need no scan (resolveCovers checks this and scans the
// pieces when it fails). A window moved by an hour or more (a dashboard
// opened later, the label browser over yesterday) has new unaligned ends: up
// to fifteen pieces on each side, cached by no earlier request, which are
// ceil(pieces/parallelism) rounds of VictoriaLogs calls. Their hours are one
// count and one scan when not cached, and nothing when cached; a refresh that
// moves an end within the same hour then needs no call for it.
//
// The decision reads the memory tier only (no disk or peer lookups, which the
// fetch makes anyway), and nothing changes while the middle hour or day
// bucket of the window is not there: a first load plans its pieces as before.
func (p *Proxy) coverFinePieces(path, base string, plan []inventorySegment, sealBefore int64, countable bool) ([]inventorySegment, map[int][]inventorySegment) {
	hour := int64(time.Hour)
	fine := func(seg inventorySegment) bool { return seg.level < 0 || seg.level >= 2 }
	// A window moved from an earlier one shares its middle with it.
	own := 0
	for _, seg := range plan {
		if !fine(seg) {
			own++
		}
	}
	if own == 0 {
		return plan, nil
	}
	for i, n := 0, 0; i < len(plan); i++ {
		if fine(plan[i]) {
			continue
		}
		if n == own/2 {
			if _, ok := p.cache.Peek(inventoryBucketKey(base, plan[i])); !ok {
				return plan, nil
			}
			break
		}
		n++
	}
	// The names the window's own hour and day buckets held when they were
	// cached: what the exact part of the answer is expected to list.
	var known map[string]struct{}
	knownNames := func() map[string]struct{} {
		if known != nil {
			return known
		}
		known = map[string]struct{}{}
		for _, seg := range plan {
			if fine(seg) {
				continue
			}
			if e, ok := p.peekInventoryEntry(inventoryBucketKey(base, seg)); ok {
				for _, v := range e.Values {
					known[v] = struct{}{}
				}
			}
		}
		return known
	}
	out := make([]inventorySegment, 0, len(plan))
	var covers map[int][]inventorySegment
	for i := 0; i < len(plan); {
		seg := plan[i]
		if !fine(seg) {
			out = append(out, seg)
			i++
			continue
		}
		cover := inventorySegment{start: seg.start - seg.start%hour, level: 1}
		cover.end = cover.start + hour
		j := i
		for j < len(plan) && fine(plan[j]) && plan[j].start >= cover.start && plan[j].end <= cover.end {
			j++
		}
		if j == i { // a piece across an hour boundary: the unsealed end of the window
			out = append(out, seg)
			i++
			continue
		}
		run := plan[i:j]
		if cover.end <= sealBefore && p.coverPays(path, base, cover, run, countable, knownNames) {
			if covers == nil {
				covers = map[int][]inventorySegment{}
			}
			covers[len(out)] = append([]inventorySegment(nil), run...)
			out = append(out, cover)
		} else {
			out = append(out, run...)
		}
		i = j
	}
	return out, covers
}

// coverPays reports whether answering run from its hour costs fewer
// VictoriaLogs calls than answering its pieces, reads at most about twice
// what they read, keeps their freshness, and is expected to add no name.
//
// Freshness: an edge is read live on every listing. The hour must have ended
// an hour ago (rows that shippers deliver late land in the newest hours); and
// inside the live window (max_metadata_cache_freshness) the listing must be
// countable and the hour's row count known, so the run count of every listing
// (revalidateLiveRuns) confirms the hour, and a row written into a covered
// edge changes that count and makes the hour be read again.
//
// Cost: the pieces that need a call are every edge and every bucket not in
// memory. A cached hour is used when a piece needs a call and every name it
// holds is among the names the window's own hour and day buckets hold
// (known), and when it is fresh or more than one piece needs a call (its
// revalidation is one count or one scan). An hour not cached is one count and
// one scan of a whole hour: it is used only when the pieces fill more than
// one round of the listing's parallel calls, span at least half the hour, and
// the window's own buckets hold names.
func (p *Proxy) coverPays(path, base string, cover inventorySegment, run []inventorySegment, countable bool, known func() map[string]struct{}) bool {
	now := cache.Now().UnixNano()
	if cover.end > now-int64(time.Hour) {
		return false
	}
	live := cover.end > now-int64(p.inventoryLiveWindow())
	if live && !countable {
		return false
	}
	cached := func(seg inventorySegment) bool {
		_, ok := p.cache.Peek(inventoryBucketKey(base, seg))
		return ok
	}
	if e, ok := p.peekInventoryEntry(inventoryBucketKey(base, cover)); ok {
		if live && e.Rows < 0 {
			return false
		}
		missing := runMissing(run, 2, cached)
		if missing == 0 {
			return false
		}
		names := known()
		for _, v := range e.Values {
			if _, ok := names[v]; !ok {
				return false
			}
		}
		return missing > 1 || p.inventoryEntryFresh(path, cover, e)
	}
	span := int64(0)
	for _, seg := range run {
		span += seg.end - seg.start
	}
	if 2*span < cover.end-cover.start {
		return false
	}
	need := p.metadataInventoryParallelism + 1
	return runMissing(run, need, cached) >= need && len(known()) > 0
}

// runMissing counts the pieces of run that need a VictoriaLogs call (every
// edge, every bucket cached reports false for), up to enough: it stops once
// it has found enough or the pieces left cannot make it.
func runMissing(run []inventorySegment, enough int, cached func(inventorySegment) bool) int {
	missing, left := 0, 0
	for _, seg := range run {
		if seg.level < 0 {
			missing++
		} else {
			left++
		}
	}
	for _, seg := range run {
		if missing >= enough || missing+left < enough {
			return missing
		}
		if seg.level < 0 {
			continue
		}
		left--
		if !cached(seg) {
			missing++
		}
	}
	return missing
}

// peekInventoryEntry reads a bucket entry from the memory tier only.
func (p *Proxy) peekInventoryEntry(key string) (inventoryEntry, bool) {
	raw, ok := p.cache.Peek(key)
	if !ok {
		return inventoryEntry{}, false
	}
	var e inventoryEntry
	if json.Unmarshal(raw, &e) != nil || len(e.Hits) != len(e.Values) {
		return inventoryEntry{}, false
	}
	return e, true
}

// resolveCovers drops each covering hour whose names all appear in the parts
// of the window that are answered exactly, and reads the pieces of every
// other covering hour from VictoriaLogs, so the names are those of one
// full-range call. It returns how many pieces it read again.
func (p *Proxy) resolveCovers(ctx context.Context, path string, params url.Values, base string, parts [][]vlValueHits, covers map[int][]inventorySegment, countable, longListing bool) (int, error) {
	known := map[string]struct{}{}
	for i, part := range parts {
		if _, cover := covers[i]; cover {
			continue
		}
		for _, item := range part {
			known[item.Value] = struct{}{}
		}
	}
	var rescan []int
	for i := range covers {
		for _, item := range parts[i] {
			if _, ok := known[item.Value]; !ok {
				rescan = append(rescan, i)
				break
			}
		}
		parts[i] = nil
	}
	var group errgroup.Group
	group.SetLimit(p.metadataInventoryParallelism)
	var mu sync.Mutex
	reread := 0
	for _, i := range rescan {
		reread += len(covers[i])
		for _, seg := range covers[i] {
			group.Go(func() error {
				// Forced: the hour's names changed since the pieces were
				// cached, so rows arrived somewhere in it; a piece's own
				// schedule may still call it fresh.
				items, _, err := p.fetchInventorySegment(ctx, path, params, base, seg, countable, longListing, true)
				if err != nil {
					return err
				}
				mu.Lock()
				parts[i] = append(parts[i], items...)
				mu.Unlock()
				return nil
			})
		}
	}
	return reread, group.Wait()
}

// vlListingEncodedSize is the size of the response VictoriaLogs sends for a
// listing of items from one call: {"values":[...]} with one
// {"hits":N,"value":"..."} per item, the items comma separated, and a final
// newline. It is the size the response cap sees on the one-call path.
func vlListingEncodedSize(items []vlValueHits) int64 {
	size := int64(len(`{"values":[]}`)) + 1
	for i, item := range items {
		size += int64(len(`{"hits":,"value":}`)) + int64(jsonStringLen(item.Value)) + int64(len(strconv.FormatInt(item.Hits, 10)))
		if i > 0 {
			size++
		}
	}
	return size
}

// checkMergedListingCap applies the label values response cap to the merged
// inventory listing, so the cap bounds the answer the client would get from
// one VictoriaLogs call over the whole range and not each bucket read, and
// buckets another request filled without a cap count too.
func (p *Proxy) checkMergedListingCap(ctx context.Context, path string, merged []vlValueHits) error {
	limit, ok := ctx.Value(metadataResponseCapKey{}).(int64)
	if !ok || limit <= 0 {
		return nil
	}
	size := vlListingEncodedSize(merged)
	if size <= limit {
		return nil
	}
	p.observeInternalOperation(ctx, "label_values_response_cap", "rejected", 0)
	p.log.Warn("label values response exceeds -label-values-max-response-bytes",
		"backend.route", path, "bytes_read", size, "limit", limit, "limit_flag", "-label-values-max-response-bytes")
	return newLabelValuesTooLarge(size, limit)
}

func inventoryOutcome(scanned, revalidated, reused int) string {
	switch {
	case scanned == 0 && revalidated == 0:
		return "cached"
	case scanned == 0:
		return "revalidated"
	case reused == 0 && revalidated == 0:
		return "scanned"
	default:
		return "partial"
	}
}

// fetchInventorySegment answers one planned segment: an edge from
// VictoriaLogs, a bucket from the cache, its cached children, a confirming
// row count, or a scan. A forced bucket is one whose run count found
// rows during this listing: it is rescanned whatever its cached schedule says,
// a decision kept in memory because another listing may rewrite the entry
// between the count and this read.
func (p *Proxy) fetchInventorySegment(ctx context.Context, path string, params url.Values, base string, seg inventorySegment, countable, longListing, forced bool) ([]vlValueHits, string, error) {
	if seg.level < 0 {
		// An edge is read live on every near-now listing and spans at most a
		// few minutes: it takes no read slot, so a busy replica never delays
		// the freshness of a window that ends now.
		began := time.Now()
		items, err := p.fetchVLListingOnce(ctx, path, withTimeRange(params, seg.start, seg.end))
		p.observeInventoryPiece(ctx, inventoryPieceEdge, time.Since(began))
		return items, "scanned", err
	}
	key := inventoryBucketKey(base, seg)
	entry, ok := p.loadInventoryEntry(ctx, key)
	if ok && !forced && p.inventoryEntryFresh(path, seg, entry) && !p.countSlowStale(ctx, seg, entry) {
		return entry.items(), "cached", nil
	}
	flightKey := key
	if isBackgroundInventory(ctx) {
		flightKey += ":bg"
	}
	// A capped fill fails where an uncapped one succeeds, so the two never
	// share a flight.
	flightKey += responseCapKeySuffix(ctx)
	// A fill is shared by every request that needs the bucket at that moment
	// and runs under its leader's context. When the leader goes away (Grafana
	// cancels the previous refresh) or is refused, a follower whose own
	// request is still alive fills the bucket itself instead of inheriting
	// that outcome.
	for attempt := 0; ; attempt++ {
		led := false // singleflight reports shared to the leader too
		v, err, _ := p.inventoryGroup.Do(flightKey, func() (interface{}, error) {
			led = true
			return p.fillInventorySegment(ctx, path, params, base, key, seg, entry, ok, countable, longListing, forced)
		})
		if err == nil {
			r := v.(inventoryFill)
			return r.items, r.outcome, nil
		}
		if attempt >= 2 || ctx.Err() != nil || !inheritedFailure(err, !led) || (led && errors.Is(err, context.DeadlineExceeded)) {
			return nil, "", err
		}
	}
}

// inventoryFill is the answer of one shared fill of an inventory bucket.
type inventoryFill struct {
	items   []vlValueHits
	outcome string
}

// fillInventorySegment fills a bucket that is not cached fresh: entry, with ok
// set, is the stale entry fetchInventorySegment looked up.
func (p *Proxy) fillInventorySegment(ctx context.Context, path string, params url.Values, base, key string, seg inventorySegment, entry inventoryEntry, ok, countable, longListing, forced bool) (inventoryFill, error) {
	// Another listing's fill of this bucket may have ended between the
	// lookup above and this flight: use the entry it stored instead of
	// reading the bucket again.
	if again, found := p.peekLocalInventoryEntry(ctx, key); found && !forced && (!ok || again.Checked > entry.Checked) && p.inventoryEntryFresh(path, seg, again) && !p.countSlowStale(ctx, seg, again) {
		return inventoryFill{again.items(), "cached"}, nil
	}
	if ok {
		if !forced {
			if confirmed := p.revalidateInventoryEntry(ctx, key, entry, seg, params, countable); confirmed {
				return inventoryFill{entry.items(), "revalidated"}, nil
			}
		}
	} else if merged, composed := p.composeInventoryEntry(ctx, path, base, seg); composed {
		if err := p.storeInventoryEntry(ctx, key, merged); err != nil {
			return inventoryFill{}, err
		}
		return inventoryFill{merged.items(), "cached"}, nil
	}
	// An empty 5m or 1m bucket that a run count found rows in is
	// counted too (the run's count is cached), so it leaves the run.
	counted := seg.level <= 1 || ok && len(entry.Values) == 0
	fresh, err := p.scanInventoryBucket(ctx, path, params, seg, countable && counted, longListing && seg.level == 0)
	if err != nil {
		return inventoryFill{}, err
	}
	if counted && fresh.Rows < 0 && isInventoryCountSlow(ctx) {
		// Its count was skipped: listed again on the slow schedule.
		fresh.Rows = inventoryRowsUncounted
	}
	if err := p.storeInventoryEntry(ctx, key, fresh); err != nil {
		return inventoryFill{}, err
	}
	return inventoryFill{fresh.items(), "scanned"}, nil
}

// inheritedFailure reports errors that belong to another request than the
// one retrying: a cancellation or an expired deadline while this request is
// alive (the leader of a shared inventory fill, or of the VictoriaLogs call it
// coalesced with, went away or ran out of its own time), or an admission
// refusal of a fill this request only followed. The caller retries only while
// its own context is alive.
func inheritedFailure(err error, followed bool) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || (followed && isHeavyQueryQueueFull(err))
}

// inventoryLiveWindow is how far back an empty, count-checkable bucket is
// revalidated at the negative TTL: Loki's max_metadata_cache_freshness, or an
// hour when it is off.
func (p *Proxy) inventoryLiveWindow() time.Duration {
	if p.metadataCacheFreshness > 0 {
		return p.metadataCacheFreshness
	}
	return time.Hour
}

// runBucket is a bucket of a countable plan whose row count is known: the
// entry that holds its confirmation, the bucket itself and the rows it held
// when its entry was written (0 for an empty bucket not counted at scan time).
type runBucket struct {
	key      string
	seg      inventorySegment
	entry    inventoryEntry
	expected int64
}

// revalidateLiveRuns confirms the buckets of a plan that ended within the
// live window and whose row count is known (every empty bucket, and every
// hour and day bucket that ended an hour ago), with one row count over each contiguous run of such
// buckets instead of one call per bucket, on every listing: Loki reads the
// last max_metadata_cache_freshness live, and rows written with old
// timestamps (a shipper outage, a replay, a late fixture) land in buckets
// cached a moment before, empty or not
// (quality/labels-backfill-into-cached-bucket). Rows are append-only and
// retention drops whole days, so a run whose count equals the rows its
// buckets held is unchanged: every bucket in it is confirmed. A run that
// counts more and spans two UTC hours or more is counted once more by UTC
// hour (confirmRunByHour), which finds the hour and day buckets that received
// rows in one call; the 5-minute and minute buckets of an hour whose count
// changed, and a run inside one hour, are halved until the buckets that
// received rows are found. Those are returned, and the listing rescans them
// now whatever their cached schedule says (the decision stays in memory:
// another listing may rewrite the entries meanwhile), while the others are
// confirmed. A count is cheap for * (block headers) and for stream filters,
// but with a field filter it reads the filtered column of every row in the
// run's range, so it is not free there. A count taken within -recent-tail-refresh-max-staleness before
// the listing is reused (the age a near-now answer may have), so a repeat
// inside it sends no count; an entry is rewritten only when its own schedule
// made it due, so a refresh adds one count per run and no cache writes. A
// non-empty 5m or 1m bucket carries no row count from its scan and follows
// its schedule (rows backfilled into it show up within the labels TTL while
// it is recent, at most an hour later when older); so do the buckets of a
// listing that cannot be counted (word, phrase or pipe filters), and buckets
// with rows that ended within the last hour: shippers deliver rows a little
// late into the newest hours all the time, and those buckets are revalidated
// every labels TTL instead of being rescanned on every listing.
func (p *Proxy) revalidateLiveRuns(ctx context.Context, path string, params url.Values, base string, plan []inventorySegment) map[string]struct{} {
	now := cache.Now().UnixNano()
	notBefore := now - int64(p.recentTailRefreshMaxStaleness)
	var run []runBucket
	rescan := map[string]struct{}{}
	flush := func() {
		if len(run) > 0 {
			p.confirmRun(ctx, path, params.Get("query"), run, notBefore, rescan, true)
		}
		run = nil
	}
	for _, seg := range plan {
		var bucket runBucket
		ok := false
		if seg.level >= 0 && seg.end > now-int64(p.inventoryLiveWindow()) {
			key := inventoryBucketKey(base, seg)
			e, found := p.loadInventoryEntry(ctx, key)
			empty := found && len(e.Values) == 0 && e.Rows <= 0
			// A bucket with rows joins once it ended an hour ago: rows that
			// shippers deliver late land in the newest hours, which follow the
			// labels TTL schedule instead of a rescan on every listing.
			settled := found && e.Rows > 0 && seg.end <= now-int64(time.Hour)
			if empty || settled {
				bucket, ok = runBucket{key: key, seg: seg, entry: e, expected: max(e.Rows, 0)}, true
			}
		}
		if !ok || (len(run) > 0 && run[len(run)-1].seg.end != seg.start) {
			flush()
		}
		if ok {
			run = append(run, bucket)
		}
	}
	flush()
	return rescan
}

// confirmRun counts the rows of a contiguous run of counted buckets with a
// count taken at or after notBefore and confirms the buckets whose rows did
// not change, see revalidateLiveRuns. byHour lets a run that counts more rows
// than its buckets held find them with one count by UTC hour
// (confirmRunByHour); without it, or when that count fails, the run is halved.
func (p *Proxy) confirmRun(ctx context.Context, path, query string, run []runBucket, notBefore int64, rescan map[string]struct{}, byHour bool) {
	span := inventorySegment{start: run[0].seg.start, end: run[len(run)-1].seg.end, level: -1}
	rows, at, err := p.countInventoryRows(ctx, query, span, notBefore)
	if err != nil {
		return // the per-bucket path counts or scans each bucket
	}
	var expected int64
	for _, b := range run {
		expected += b.expected
	}
	if rows == expected {
		for _, b := range run {
			p.confirmRunBucket(ctx, path, b, at)
		}
		return
	}
	if len(run) == 1 {
		// This bucket received rows: the per-bucket path rescans it now, even
		// if it was confirmed a moment ago.
		rescan[run[0].key] = struct{}{}
		return
	}
	if byHour && p.confirmRunByHour(ctx, path, query, run, notBefore, rescan) {
		return
	}
	mid := len(run) / 2
	p.confirmRun(ctx, path, query, run[:mid], notBefore, rescan, false)
	p.confirmRun(ctx, path, query, run[mid:], notBefore, rescan, false)
}

// confirmRunBucket marks a bucket of a run confirmed by a count taken at at,
// and rewrites its entry when its own schedule made it due.
func (p *Proxy) confirmRunBucket(ctx context.Context, path string, b runBucket, at int64) {
	p.markInventoryConfirmed(b.key, at)
	if b.entry.Rows >= 0 && p.inventoryEntryFresh(path, b.seg, b.entry) {
		return // served as cached: nothing to rewrite
	}
	b.entry.Rows, b.entry.Checked = b.expected, at
	_ = p.storeInventoryEntry(ctx, b.key, b.entry)
}

// inventoryEntryFresh reports whether a bucket entry may be served without
// revalidation. Ages are read on the cache clock, like the entry's expiry.
// An empty listing of a bucket that ended within the last hour is revalidated
// after the negative TTL, like every other empty metadata answer: VictoriaLogs
// answers empty while data it has not yet made searchable is on its way.
func (p *Proxy) inventoryEntryFresh(path string, seg inventorySegment, e inventoryEntry) bool {
	now := cache.Now().UnixNano()
	base := p.inventoryBaseTTL(path)
	after := metadataInventoryRevalidateAfter(seg.end, now, base)
	if e.Rows >= 0 && after > 3*base {
		// A counted bucket is confirmed by a count, which is cheap: rows
		// written late into old hours show up within three labels TTLs.
		after = 3 * base
	}
	// An empty bucket is revalidated after the negative TTL while it is recent:
	// rows may not be searchable yet, or may be backfilled with old timestamps
	// (a shipper outage). Loki reads the last max-metadata-cache-freshness
	// live: for a countable query every empty bucket in that window is
	// confirmed on each listing by one count over its run
	// (revalidateLiveRuns), so this schedule applies only when that count
	// fails. An hour or day bucket that carries a row count then keeps the
	// negative TTL for the whole window; other empty buckets (5m and 1m
	// buckets, word, phrase or pipe filters) keep it for the last hour only;
	// older ones follow the age schedule.
	if len(e.Values) == 0 {
		window := time.Hour
		if e.Rows >= 0 && seg.level <= 1 {
			if live := p.inventoryLiveWindow(); live > window {
				window = live
			}
		}
		if seg.end > now-int64(window) {
			if negative := p.metadataNegativeTTL(); negative < after {
				after = negative
			}
		}
	}
	if e.Rows == inventoryRowsUncounted {
		// Listed while its count was skipped: inside the live window it is
		// listed again after -inventory-count-slow-for.
		if _, slowFor := p.inventoryCountBounds(context.Background()); p.uncountedDue(seg, e, slowFor) {
			return false
		}
	}
	return now-e.Checked < int64(after)
}

func (e inventoryEntry) items() []vlValueHits {
	out := make([]vlValueHits, len(e.Values))
	for i, v := range e.Values {
		out[i] = vlValueHits{Value: v}
		if i < len(e.Hits) {
			out[i].Hits = e.Hits[i]
		}
	}
	return out
}

func newInventoryEntry(items []vlValueHits, rows int64, checked time.Time) inventoryEntry {
	e := inventoryEntry{Values: make([]string, len(items)), Hits: make([]int64, len(items)), Rows: rows, Checked: checked.UnixNano()}
	for i, item := range items {
		e.Values[i], e.Hits[i] = item.Value, item.Hits
	}
	return e
}

func (p *Proxy) inventoryBaseTTL(path string) time.Duration {
	if strings.HasSuffix(path, "_values") {
		if p.cacheTTLLabelValues > 0 {
			return p.cacheTTLLabelValues
		}
		return CacheTTLs["label_values"]
	}
	if p.cacheTTLLabels > 0 {
		return p.cacheTTLLabels
	}
	return CacheTTLs["labels"]
}

func (p *Proxy) loadInventoryEntry(ctx context.Context, key string) (inventoryEntry, bool) {
	if isInventoryIndexed(ctx) {
		// The listing keeps buckets in the index store: they are read there
		// first, so a copy the read cache still holds from before the bucket
		// grew past indexSegmentMinBytes is never preferred.
		if raw, ok := p.indexStore.get(IndexKindLabelValues, getOrgID(ctx), key, true); ok {
			return decodeInventoryEntry(raw)
		}
	}
	raw, ok := p.cacheGet(ctx, p.cache, key)
	if !ok {
		return inventoryEntry{}, false
	}
	return decodeInventoryEntry(raw)
}

// inventoryIndexedMarker is the value of a listing's base+":oversize" entry
// once one of its buckets is kept in the index store: the listing then reads
// its buckets there first (isInventoryIndexed). Any other value marks a
// listing answered by one call. One lookup serves both, so a listing without
// index buckets makes no extra cache call.
const inventoryIndexedMarker = "idx"

type inventoryIndexedKey struct{}

func isInventoryIndexed(ctx context.Context) bool {
	v, _ := ctx.Value(inventoryIndexedKey{}).(bool)
	return v
}

// inventoryListingMarker reads a listing's marker: oversize reports a listing
// answered by one call; a listing with index buckets gets a context that
// reads them (isInventoryIndexed).
func (p *Proxy) inventoryListingMarker(ctx context.Context, base string) (context.Context, bool) {
	raw, found := p.cacheGet(ctx, p.cache, base+":oversize")
	if !found {
		return ctx, false
	}
	if string(raw) == inventoryIndexedMarker {
		if p.indexStore == nil {
			return ctx, false
		}
		return context.WithValue(ctx, inventoryIndexedKey{}, true), false
	}
	return ctx, true
}

// inventoryBucketBase is the listing base of a bucket key (inventoryBucketKey).
func inventoryBucketBase(key string) string {
	if i := strings.LastIndexByte(key, ':'); i > 0 {
		if j := strings.LastIndexByte(key[:i], ':'); j > 0 {
			return key[:j]
		}
	}
	return key
}

// peekLocalInventoryEntry is peekInventoryEntry that also reads this
// replica's index store (memory, then disk; never the peers): for the
// background fills deciding what to read.
func (p *Proxy) peekLocalInventoryEntry(ctx context.Context, key string) (inventoryEntry, bool) {
	if e, ok := p.peekInventoryEntry(key); ok {
		return e, true
	}
	if !isInventoryIndexed(ctx) {
		return inventoryEntry{}, false
	}
	raw, ok := p.indexStore.get(IndexKindLabelValues, getOrgID(ctx), key, false)
	if !ok {
		return inventoryEntry{}, false
	}
	return decodeInventoryEntry(raw)
}

func decodeInventoryEntry(raw []byte) (inventoryEntry, bool) {
	var e inventoryEntry
	if n := inventoryEntryLen(raw); n > 0 {
		// Unmarshal appends into the slices it is given, so sized slices
		// take the place of growing them value by value.
		e.Values, e.Hits = make([]string, 0, n), make([]int64, 0, n)
	}
	if json.Unmarshal(raw, &e) != nil || len(e.Hits) != len(e.Values) {
		return inventoryEntry{}, false
	}
	return e, true
}

// inventoryEntryLen is the number of hits an encoded entry holds, read from
// its "h" array (integers only, so its commas count them), as a capacity
// hint for decoding; 0 when the array is not found. The five bytes `"h":[`
// cannot occur inside an encoded string, whose quotes are escaped; they are
// looked for from the end, past the hits, not through the quoted values. Every hit
// takes at least two bytes and every value three, so the hint is capped at a
// fifth of the input.
func inventoryEntryLen(raw []byte) int {
	i := bytes.LastIndex(raw, []byte(`"h":[`))
	if i < 0 {
		return 0
	}
	rest := raw[i+len(`"h":[`):]
	end := bytes.IndexByte(rest, ']')
	if end <= 0 {
		return 0
	}
	return min(bytes.Count(rest[:end], []byte{','})+1, len(raw)/5)
}

// errInventoryBucketTooLarge reports a bucket listing larger than the read
// cache keeps: the listing is then one full-range call, which costs what it
// cost before the inventory.
var errInventoryBucketTooLarge = errors.New("metadata inventory bucket exceeds the cache entry size")

func (p *Proxy) storeInventoryEntry(ctx context.Context, key string, e inventoryEntry) error {
	raw, err := json.Marshal(e)
	if err != nil {
		return err
	}
	if p.indexStore != nil && len(raw) > indexSegmentMinBytes {
		// A large bucket (a high-cardinality name such as a pod) is kept in
		// the index store, out of the read cache's memory.
		if p.indexStore.put(IndexKindLabelValues, getOrgID(ctx), key, raw, metadataInventoryEntryTTL) {
			p.cache.Invalidate(key)
			marker := inventoryBucketBase(key) + ":oversize"
			if v, ok := p.cache.Peek(marker); !ok || string(v) != inventoryIndexedMarker {
				p.cache.SetWithTTL(marker, []byte(inventoryIndexedMarker), metadataInventoryEntryTTL)
			}
			return nil
		}
		if isInventoryWarm(ctx) {
			// Refused (the tenant's cap): a warm fill never moves it into
			// the read cache instead.
			return errInventoryBucketTooLarge
		}
	}
	if len(raw) > p.cache.MaxEntrySizeBytes() {
		return errInventoryBucketTooLarge
	}
	p.cache.SetWithTTL(key, raw, metadataInventoryEntryTTL)
	return nil
}

// composeInventoryEntry builds a bucket from its children at the next finer
// level when every child is cached locally and none is due for revalidation.
// Its row count is the sum of the children's, when all of them carry one.
func (p *Proxy) composeInventoryEntry(ctx context.Context, path, base string, seg inventorySegment) (inventoryEntry, bool) {
	child := seg.level + 1
	if child >= len(metadataInventoryLevels) {
		return inventoryEntry{}, false
	}
	size := int64(metadataInventoryLevels[child])
	parts := make([][]vlValueHits, 0, (seg.end-seg.start)/size)
	rows := int64(0)
	uncounted := false
	checked := cache.Now().UnixNano()
	for i, n := int64(0), halfOpenStepCount(seg.start, seg.end, size); i < n; i++ {
		start := seg.start + i*size
		c := inventorySegment{start: start, end: start + size, level: child}
		ckey := inventoryBucketKey(base, c)
		raw, _, ok := p.cacheGetWithTTL(ctx, p.cache, ckey)
		if !ok && isInventoryIndexed(ctx) {
			raw, ok = p.indexStore.get(IndexKindLabelValues, getOrgID(ctx), ckey, false)
		}
		if !ok {
			return inventoryEntry{}, false
		}
		e, ok := decodeInventoryEntry(raw)
		if !ok {
			return inventoryEntry{}, false
		}
		// A child is only as good as its own revalidation schedule.
		if !p.inventoryEntryFresh(path, c, e) {
			return inventoryEntry{}, false
		}
		if e.Checked < checked {
			checked = e.Checked
		}
		switch {
		case e.Rows == inventoryRowsUncounted:
			uncounted = true
			rows = -1
		case rows >= 0 && e.Rows >= 0:
			rows += e.Rows
		default:
			rows = -1
		}
		parts = append(parts, e.items())
	}
	if uncounted {
		rows = inventoryRowsUncounted
	}
	merged := newInventoryEntry(mergeVLValueHits(parts...), rows, time.Unix(0, checked))
	return merged, true
}

// scanInventoryBucket lists one bucket from VictoriaLogs. When the bucket can
// be counted, the count is read first: a row written between the count and
// the scan then makes the next count differ, which forces a rescan, while
// counting after the scan could confirm a listing that missed that row.
func (p *Proxy) scanInventoryBucket(ctx context.Context, path string, params url.Values, seg inventorySegment, count, admitted bool) (inventoryEntry, error) {
	rows := int64(-1)
	if count {
		// Any count taken before the scan will do: a count lower than the
		// rows the scan saw only forces an earlier rescan.
		switch n, _, err := p.countInventoryRows(ctx, params.Get("query"), seg, 0); {
		case err == nil:
			rows = n
		case errors.Is(err, errInventoryCountSlow):
			rows = inventoryRowsUncounted // past the count budget (metadata_inventory_count_budget.go)
		}
	}
	checked := cache.Now()
	scanCtx := withScanWork(ctx, rows)
	if admitted {
		scanCtx = context.WithValue(scanCtx, inventoryScanKey{}, true)
	}
	items, err := p.fetchInventoryRead(scanCtx, path, withTimeRange(params, seg.start, seg.end))
	if err != nil {
		return inventoryEntry{}, err
	}
	return newInventoryEntry(items, rows, checked), nil
}

// revalidateInventoryEntry confirms a cached bucket by its row count and
// refreshes its schedule. It reports false when the bucket must be scanned.
func (p *Proxy) revalidateInventoryEntry(ctx context.Context, key string, entry inventoryEntry, seg inventorySegment, params url.Values, countable bool) bool {
	if !countable || entry.Rows < 0 {
		return false
	}
	// The count must be newer than the entry's last confirmation.
	rows, at, err := p.countInventoryRows(ctx, params.Get("query"), seg, entry.Checked+1)
	if err != nil || rows != entry.Rows {
		return false
	}
	entry.Checked = at
	return p.storeInventoryEntry(ctx, key, entry) == nil
}

// inventoryCountKey marks the row counts that revalidate inventory buckets:
// they read less than the listing they stand in for (block headers for *),
// so they bypass the heavy-query admission their time range would select.
type inventoryCountKey struct{}

func isInventoryCount(ctx context.Context) bool { return ctx.Value(inventoryCountKey{}) != nil }

// inventoryCount is a cached row count of one bucket for one query.
type inventoryCount struct {
	Rows int64 `json:"r"`
	At   int64 `json:"a"` // Unix ns on the cache clock, taken before the count
}

// countInventoryRows counts the rows a query without pipes matches in a
// bucket, reusing a count taken at or after notBefore: a count depends on the
// tenant, auth scope, query and bucket only, so the names listing and every
// field's values listing of the same query share it for one labels TTL. It
// returns the count and when it was taken.
func (p *Proxy) countInventoryRows(ctx context.Context, query string, seg inventorySegment, notBefore int64) (int64, int64, error) {
	key := p.inventoryCountCacheKey(ctx, query, seg)
	if c, ok := p.cachedInventoryCount(ctx, key); ok && c.At >= notBefore {
		return c.Rows, c.At, nil
	}
	if rows, at, ok := p.batchedInventoryCount(ctx, query, seg); ok && at >= notBefore {
		return rows, at, nil
	}
	count := func() (inventoryCount, error) {
		at := cache.Now().UnixNano()
		rows, err := p.countInventoryRowsOnce(ctx, query, seg)
		if err != nil {
			return inventoryCount{}, err
		}
		c := inventoryCount{Rows: rows, At: at}
		p.storeInventoryCount(ctx, query, seg, rows, at)
		return c, nil
	}
	// Listings that need the same count at the same moment share one call
	// (Explore's label browser asks for every field's values at once). A
	// follower takes the leader's count only when it was taken at or after the
	// follower's notBefore; otherwise it joins the next flight (a later count
	// serves every follower that started before it) and counts itself after
	// three rounds, as it also does when the leader's request went away.
	for attempt := 0; attempt < 3; attempt++ {
		led := false
		v, err, _ := p.inventoryCountGroup.Do(key, func() (interface{}, error) {
			led = true
			return count()
		})
		if err == nil {
			if c := v.(inventoryCount); led || c.At >= notBefore {
				return c.Rows, c.At, nil
			}
			continue // an older leader's count: join the next flight, started later
		}
		if led || ctx.Err() != nil || !errors.Is(err, context.Canceled) {
			return 0, 0, err
		}
	}
	c, err := count()
	return c.Rows, c.At, err
}

// cachedInventoryCount is the cached row count under key
// (inventoryCountCacheKey), if any.
func (p *Proxy) cachedInventoryCount(ctx context.Context, key string) (inventoryCount, bool) {
	raw, ok := p.cacheGet(ctx, p.cache, key)
	if !ok {
		return inventoryCount{}, false
	}
	var c inventoryCount
	if json.Unmarshal(raw, &c) != nil {
		return inventoryCount{}, false
	}
	return c, true
}

// inventoryCountCacheKey is the cache key of a bucket's row count: tenant,
// auth scope, query and bucket.
func (p *Proxy) inventoryCountCacheKey(ctx context.Context, query string, seg inventorySegment) string {
	return p.metadataFieldNamesCacheKey(ctx, metadataInventoryKeyVersion+":count:", url.Values{"query": {strings.TrimSpace(query)}}) +
		":" + strconv.FormatInt(seg.start, 10) + ":" + strconv.FormatInt(seg.end, 10)
}

// storeInventoryCount keeps a bucket's row count, taken at at, for one labels
// TTL in this replica's memory.
func (p *Proxy) storeInventoryCount(ctx context.Context, query string, seg inventorySegment, rows, at int64) {
	if raw, err := json.Marshal(inventoryCount{Rows: rows, At: at}); err == nil {
		p.cache.SetLocalOnlyWithTTL(p.inventoryCountCacheKey(ctx, query, seg), raw, p.inventoryBaseTTL("/select/logsql/stream_field_names"))
	}
}

// countInventoryRowsOnce asks VictoriaLogs for the count.
func (p *Proxy) countInventoryRowsOnce(ctx context.Context, query string, seg inventorySegment) (int64, error) {
	params := url.Values{}
	// A newline ends a trailing "# comment" in the query.
	params.Set("query", strings.TrimSpace(query)+"\n| count() as rows")
	params.Set("start", strconv.FormatInt(seg.start, 10))
	params.Set("end", strconv.FormatInt(seg.end, 10))
	if !p.breaker.Allow() {
		return 0, errors.New("circuit breaker open")
	}
	began := time.Now()
	defer func() { p.observeInventoryPiece(ctx, inventoryPieceCount, time.Since(began)) }()
	var body []byte
	var status int
	err := p.budgetedInventoryCount(ctx, query, func(ctx context.Context) error {
		resp, err := p.vlGetInner(context.WithValue(ctx, inventoryCountKey{}, true), "/select/logsql/query", params)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		status = resp.StatusCode
		body, err = readBodyLimited(resp.Body, 64<<10)
		return err
	})
	if err != nil {
		return 0, err
	}
	if status >= 400 {
		return 0, fmt.Errorf("inventory row count: status %d", status)
	}
	// VictoriaLogs answers a count over any range, empty or not, with one
	// row; anything else leaves the bucket unconfirmed.
	var row struct {
		Rows string `json:"rows"`
	}
	if err := json.Unmarshal([]byte(strings.TrimSpace(string(body))), &row); err != nil {
		return 0, err
	}
	return strconv.ParseInt(row.Rows, 10, 64)
}

// inventoryHealthyFor is how long after a listing read VictoriaLogs answered
// a listing of this replica starts its 5-minute and minute buckets and edges
// all at once, without first waiting for one of its own reads to succeed
// (fetchVLListing). Any failed listing read ends it at once.
const inventoryHealthyFor = time.Minute

// inventoryReadsHealthy reports whether a listing read of this replica
// succeeded within inventoryHealthyFor and none failed since.
func (p *Proxy) inventoryReadsHealthy() bool {
	at := p.inventoryListingOK.Load()
	return at > 0 && cache.Now().UnixNano()-at < int64(inventoryHealthyFor)
}

// fetchVLListingOnce is one VictoriaLogs listing call over the params' range.
func (p *Proxy) fetchVLListingOnce(ctx context.Context, path string, params url.Values) ([]vlValueHits, error) {
	status, body, err := p.vlGetMetadataCoalesced(ctx, path, params)
	for attempt := 0; err != nil && attempt < 2 && ctx.Err() == nil && errors.Is(err, context.Canceled); attempt++ {
		// The call was coalesced with another request's identical call and
		// that request went away; this one is still alive.
		status, body, err = p.vlGetMetadataCoalesced(ctx, path, params)
	}
	if err == nil {
		err = p.metadataReadError(status, body)
	}
	var items []vlValueHits
	if err == nil {
		items, err = decodeVLValueHits(body)
	}
	switch {
	case err == nil:
		p.inventoryListingOK.Store(cache.Now().UnixNano())
	case ctx.Err() == nil:
		p.inventoryListingOK.Store(0)
	}
	return items, err
}

func withTimeRange(params url.Values, start, end int64) url.Values {
	out := make(url.Values, len(params)+2)
	for k, vs := range params {
		out[k] = vs
	}
	out.Set("start", strconv.FormatInt(start, 10))
	out.Set("end", strconv.FormatInt(end, 10))
	return out
}

func listingValues(items []vlValueHits) []string {
	out := make([]string, len(items))
	for i, item := range items {
		out[i] = item.Value
	}
	return out
}
