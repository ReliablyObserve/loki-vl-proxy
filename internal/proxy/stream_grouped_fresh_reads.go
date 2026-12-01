package proxy

import (
	"context"
	"net/url"
	"sort"
	"sync"
	"time"
)

// streamGroupedFreshReads collects, in the flow of the cut query's answers of one stream grouped sum
// (serveStreamGroupedParsers), the time ranges whose stats that answer read from VictoriaLogs rather than from a
// cache: a read of its own, a read it joined in flight, or a bucket chunk the extent cache fetched for it. The checks
// read every such range again, whatever their memo remembers, so a check is never older than the answer it vouches
// for: a part the answer reads fresh (a new step, buckets evicted or past -query-range-freshness, an instant query)
// is checked fresh too, and a line written late into it reaches both. A range is widened by the cut's range window
// and offset, so it covers every line the read counted (reading more only costs a read).
type streamGroupedFreshReads struct {
	window, offset time.Duration

	mu     sync.Mutex
	ranges [][2]time.Time
	// all is set when a read's range could not be told: every part of the window is read again.
	all bool
}

type streamGroupedFreshReadsKey struct{}

// withStreamGroupedFreshReads gives ctx a collector of the fresh reads of a cut whose range window and offset are
// these.
func withStreamGroupedFreshReads(ctx context.Context, window, offset time.Duration) (context.Context, *streamGroupedFreshReads) {
	f := &streamGroupedFreshReads{window: window, offset: offset}
	return context.WithValue(ctx, streamGroupedFreshReadsKey{}, f), f
}

// recordStreamGroupedFreshRead notes a stats read of VictoriaLogs in the flow of ctx when a cut's answer collects
// them; nothing (one context lookup) otherwise.
func recordStreamGroupedFreshRead(ctx context.Context, path string, params url.Values) {
	f, _ := ctx.Value(streamGroupedFreshReadsKey{}).(*streamGroupedFreshReads)
	if f == nil || path != statsQueryRangePath && path != "/select/logsql/stats_query" {
		return
	}
	start, okStart := parseVLStatsTime(params.Get("start"))
	end, okEnd := parseVLStatsTime(params.Get("end"))
	f.mu.Lock()
	defer f.mu.Unlock()
	if !okStart || !okEnd {
		f.all = true
		return
	}
	shift := f.offset
	if raw := params.Get("offset"); raw != "" {
		vlOffset, ok := parseVLWholeDuration(raw)
		if !ok {
			f.all = true
			return
		}
		shift += time.Duration(max(vlOffset, -vlOffset))
	}
	if shift < 0 {
		shift = -shift
	}
	f.ranges = append(f.ranges, [2]time.Time{time.Unix(0, start).Add(-f.window - shift), time.Unix(0, end).Add(shift)})
}

// within is the parts of [from, to] the cut's answers read fresh, merged and in order.
func (f *streamGroupedFreshReads) within(from, to time.Time) [][2]time.Time {
	if f == nil {
		return nil
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.all {
		return [][2]time.Time{{from, to}}
	}
	var parts [][2]time.Time
	for _, r := range f.ranges {
		a, b := r[0], r[1]
		if a.Before(from) {
			a = from
		}
		if b.After(to) {
			b = to
		}
		if !b.Before(a) {
			parts = append(parts, [2]time.Time{a, b})
		}
	}
	return mergeTimeRanges(parts)
}

// mergeTimeRanges sorts ranges and joins the ones that overlap or touch.
func mergeTimeRanges(ranges [][2]time.Time) [][2]time.Time {
	if len(ranges) < 2 {
		return ranges
	}
	sort.Slice(ranges, func(i, j int) bool { return ranges[i][0].Before(ranges[j][0]) })
	out := ranges[:1]
	for _, r := range ranges[1:] {
		last := &out[len(out)-1]
		if !r[0].After(last[1].Add(time.Nanosecond)) {
			if r[1].After(last[1]) {
				last[1] = r[1]
			}
			continue
		}
		out = append(out, r)
	}
	return out
}
