package proxy

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"golang.org/x/sync/errgroup"
)

// An active index is a single stream-name snapshot. Merging cached
// calendar buckets can introduce a name outside the live horizon.
type activeLabelListingKey struct{}

type activeLabelListing struct {
	at          time.Time
	left, right int64
}

// Rows on opposite sides of the request prove that activity spans
// both cuts, including any gap between them. With only one proven cut
// left and right coincide. Keep the answer and proof together for the
// remaining freshness budget of the observation. A hit never renews it.
func (p *Proxy) recentLabelProof(r *http.Request) (string, []byte) {
	if p.cache == nil || p.metadataMaxStaleness <= 0 {
		return "", nil
	}
	key := p.canonicalReadCacheKey("labels", r.Header.Get("X-Scope-OrgID"), labelWindowRequest(r, "", ""), "@label-cuts-v2")
	return key, p.cachedLabelSpan(r.Context(), key, r.FormValue("start"), r.FormValue("end"))
}

func (p *Proxy) cachedLabelSpan(ctx context.Context, key, start, end string) []byte {
	raw, _, _, ok := p.cacheGetWithAge(ctx, p.cache, key)
	if !ok || len(raw) <= 16 {
		return nil
	}
	left, right := int64(binary.BigEndian.Uint64(raw)), int64(binary.BigEndian.Uint64(raw[8:]))
	a, b, ok := parseLokiTimeRangeToUnixNano(start, end)
	if !ok || left <= 0 || left > right || floorToMillisecond(a) > right || floorToMillisecond(b) < left {
		return nil
	}
	return raw[16:]
}

func (p *Proxy) storeRecentLabelProof(key string, listing *activeLabelListing, body []byte, ttl time.Duration) {
	if key == "" || listing.left == 0 || len(body) > math.MaxInt-16 || metadataListPayloadEmpty(body) {
		return
	}
	left := slices.Min([]time.Duration{ttl / 2, p.metadataMaxStaleness, p.recentTailRefreshMaxStaleness}) - time.Since(listing.at)
	if left <= 0 {
		return
	}
	raw := make([]byte, 16+len(body))
	binary.BigEndian.PutUint64(raw, uint64(listing.left))
	binary.BigEndian.PutUint64(raw[8:], uint64(listing.right))
	copy(raw[16:], body)
	p.cache.SetLocalOnlyWithTTL(key, raw, left)
}

var errLiveNamesUnavailable = errors.New("live stream name listing unavailable")

// A recent unfiltered label lookup can include a stream that wrote before
// the requested start or after its end. Use the same live stream horizon as
// Show context. Only expand a window fully inside it. In particular a past
// day, a selector and a search must keep their own bounds.
func (p *Proxy) activeLabelWindow(r *http.Request, now time.Time) bool {
	if r.Method != http.MethodGet || r.FormValue("query") != "" || p.labelSearchParam(r) != "" || !p.supportsStreamMetadataEndpoints() {
		return false
	}
	if !p.recentLabelRange(r, now) {
		return false
	}
	limits := p.queryLimitsFor(r.Header.Get("X-Scope-OrgID"))
	return limits.MaxQueryLookback == 0 && (limits.MaxQueryLength == 0 || limits.MaxQueryLength >= labelIngesterWindow)
}

func isHourlyLabelRequest(r *http.Request) bool {
	a, b, ok := parseLokiTimeRangeToUnixNano(r.FormValue("start"), r.FormValue("end"))
	return ok && b-a == int64(time.Hour)
}

func liveLabelRequest(r *http.Request, now time.Time) *http.Request {
	return labelWindowRequest(r, strconv.FormatInt(now.Add(-labelIngesterWindow).UnixNano(), 10), strconv.FormatInt(now.UnixNano(), 10))
}

func (p *Proxy) recentLabelRange(r *http.Request, now time.Time) bool {
	a, b, ok := parseLokiTimeRangeToUnixNano(r.FormValue("start"), r.FormValue("end"))
	if !ok || b <= a || a < now.Add(-labelIngesterWindow).UnixNano() || b > now.UnixNano() {
		return false
	}
	// A full hour is the smallest pre-warmed inventory preset. Preserve
	// its edge refresh budget while the end is still unsealed. A moved
	// hour outside the live edge cannot use the preset to prove overlap.
	width := time.Duration(b - a)
	return width < time.Hour || width == time.Hour && (p.labelNamesActiveIndex || b <= now.Add(-metadataInventorySealLag).UnixNano())
}

// For a bounded index, read disjoint portions of the live horizon. Names
// in the middle prove overlap. A gap also overlaps when observations
// bracket it. A stream solely before or after it proves neither.
// All reads use the original translated scope and ordinary admission.
func (p *Proxy) readRecentLabelNames(ctx context.Context, params url.Values, listing *activeLabelListing) ([]string, error) {
	now := listing.at
	const path = "/select/logsql/stream_field_names"
	ctx = p.withReadOperation(ctx, opDirect)
	var merged []vlValueHits
	if p.labelNamesActiveIndex {
		items, err := p.fetchVLListingOnce(ctx, path, params)
		if err != nil {
			return nil, err
		}
		merged = items
	} else {
		a, b, ok := parseLokiTimeRangeToUnixNano(params.Get("start"), params.Get("end"))
		if !ok {
			return p.fetchVLFieldNames(ctx, path, params)
		}
		// The metadata handler already advanced the VL end by a millisecond.
		// The published index stops before a query ending at its first row.
		bounds := [4]int64{floorToMillisecond(now.Add(-labelIngesterWindow).UnixNano()), a, b - int64(time.Millisecond), floorToMillisecond(now.UnixNano()) + int64(time.Millisecond)}
		var parts [3][]vlValueHits
		g, child := errgroup.WithContext(ctx)
		g.SetLimit(max(1, p.metadataInventoryParallelism))
		for i := range parts {
			if bounds[i] >= bounds[i+1] {
				continue
			}
			g.Go(func() error {
				// Keep the hourly inventory reusable by the next moved
				// window. The two sides only supply live scope evidence.
				read := p.fetchVLListingOnce
				if i == 1 && bounds[2]-bounds[1] == int64(time.Hour) {
					read = p.fetchVLListing
				}
				rows, err := read(child, path, withTimeRange(params, bounds[i], bounds[i+1]))
				parts[i] = rows
				return err
			})
		}
		if err := g.Wait(); err != nil {
			return nil, err
		}
		if len(parts[1]) == 0 && (len(parts[0]) == 0 || len(parts[2]) == 0) {
			return nil, nil
		}
		switch {
		case len(parts[0]) > 0 && len(parts[2]) > 0:
			listing.left, listing.right = bounds[1], bounds[2]
		case len(parts[0]) > 0:
			listing.left, listing.right = bounds[1], bounds[1]
		case len(parts[2]) > 0:
			listing.left, listing.right = bounds[2], bounds[2]
		}
		merged = mergeVLValueHits(parts[:]...)
		if err := p.checkMergedListingCap(ctx, path, merged); err != nil {
			return nil, err
		}
	}
	names := listingValues(merged)
	p.labelsFor(ctx).LearnStreamFieldAliases(names)
	return names, nil
}

func reportRecentLabelCache(ctx context.Context, hit bool) {
	if hit {
		setCacheResult(ctx, cacheResultHit)
		return
	}
	setCacheResult(ctx, "miss")
}

func (p *Proxy) prefetchLabelInventory(r *http.Request, recent bool) bool {
	return !recent || !p.labelNamesActiveIndex && isHourlyLabelRequest(r)
}

// A concurrent Explore request can fill the local proof while this
// request waits. Share only the notification, never the other request's
// answer or failure. Identical windows already share their exact fetch.
type labelObservation struct {
	start, end int64
	done       chan struct{}
}

func (p *Proxy) observeLabelWindow(ctx context.Context, key, start, end string) (func(), []byte) {
	if key == "" || p.metadataEdgeRefreshBudget <= 0 || p.recentTailRefreshMaxStaleness <= 0 || p.cacheTTLLabels <= 0 {
		return nil, nil
	}
	a, b, ok := parseLokiTimeRangeToUnixNano(start, end)
	if !ok || b-a >= int64(time.Hour) {
		return nil, nil
	}
	s := &p.metadataEdges
	s.mu.Lock()
	prior := s.labelReads[key]
	if prior != nil {
		s.mu.Unlock()
		if (a == prior.start && b == prior.end) || b <= prior.start || a >= prior.end {
			return nil, nil
		}
		p.waitForMetadataReads(ctx, []chan struct{}{prior.done})
		if ctx.Err() != nil {
			return nil, nil
		}
		return nil, p.cachedLabelSpan(ctx, key, start, end)
	}
	if s.labelReads == nil {
		s.labelReads = make(map[string]*labelObservation)
	}
	read := &labelObservation{start: a, end: b, done: make(chan struct{})}
	s.labelReads[key] = read
	s.mu.Unlock()
	return func() {
		s.mu.Lock()
		delete(s.labelReads, key)
		close(read.done)
		s.mu.Unlock()
	}, nil
}
