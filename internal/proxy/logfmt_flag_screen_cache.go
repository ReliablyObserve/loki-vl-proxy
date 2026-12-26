package proxy

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// The flag screen's clean verdicts. The screen (logfmtFlagCandidates) counts the rows of a window its candidates
// filter keeps; a count of none says the window holds no row the flags may read otherwise. That is a fact about the
// stored rows of each hour of the window, the same for every query of the same selector and candidates filter: each
// settled hour (epoch-aligned) a clean read covered is kept as clean, with the part of the hour the read covered, so a
// later window of the selector reads only the part no verdict covers (a refresh: the hours after the last settled one),
// and a window every verdict covers reads nothing.
//
//   - Settled rows only: an hour that ended before -query-range-freshness keeps its verdict whole, the hour that holds
//     that boundary (flagScreenEdge) the part before it, and a row after it is never covered: rows still arrive. A
//     verdict is kept in memory, on disk and at the key's peer owner for -query-range-history-cache-ttl.
//   - The key is every input the count reads, each length-prefixed (appendField) and hashed: the verdict version
//     (flagScreenCleanVersion), the VictoriaLogs gate set, the request's scope (tenant, routing, forwarded identity),
//     the read's filter text (the selector and the candidates filter, which carries the flags and the grouping labels)
//     and the hour. A key computed with forwarded credentials stays on its replica (credentialScopeMark).
//   - Only a clean count is kept. A window with candidates is read again on each request; that a query's screen did
//     not prove its window clean (candidates, or a screen that could not decide) is remembered on the replica for a
//     while (flagScreenCandidatesMemo), only to skip the unflagged answer asked beside the next screen of the same
//     query, which such a window drops (a hint: no answer reads it).
//   - Deleted rows only remove candidates: a clean verdict stays true. A row ingested later than the freshness window
//     into a settled hour is the hazard every settled answer shares; the history TTL bounds it.

// flagScreenChunk is the length of the time a clean verdict covers (epoch-aligned).
const flagScreenChunk = time.Hour

// flagScreenCleanVersion names what a clean verdict means and how its key is built; bump it when either changes, so
// no replica reads a verdict another build wrote under other rules.
const flagScreenCleanVersion = "1"

// flagScreenCandidatesMemo is how long a replica remembers that a query's screen did not prove its window clean.
const flagScreenCandidatesMemo = 10 * time.Minute

// flagScreenOperation is the internal operation counting the screen's reads and verdicts
// (loki_vl_proxy_internal_operation_total{operation="logfmt_flag_screen"}): outcomes warm (no read: every part
// covered), narrowed (a read of the uncovered part only), cold (a read of the whole window), chunk_hit, chunk_miss,
// stored, bypass_cache_off (no cache or no history TTL), bypass_recent (no settled hour in the window), ask_beside (the
// unflagged answer asked beside the screen), ask_after (not asked beside: the query's last screen did not prove its
// window clean).
const flagScreenOperation = "logfmt_flag_screen"

// flagScreenCleanKey is the key of filter's clean verdict over the hour starting at hour.
func (p *Proxy) flagScreenCleanKey(ctx context.Context, filter string, hour time.Time) string {
	scope := p.contextScopeFingerprint(ctx)
	in := make([]byte, 0, 96+len(scope)+len(filter))
	in = appendField(in, flagScreenCleanVersion)
	in = appendField(in, p.caps.Backend().Digest())
	in = appendField(in, scope)
	in = appendField(in, filter)
	in = binary.AppendVarint(in, hour.Unix())
	sum := sha256.Sum256(in)
	return "logfmt-flag-screen-clean:v" + flagScreenCleanVersion + ":" + hex.EncodeToString(sum[:]) + credentialScopeMark(scope)
}

// flagScreenEdge is the instant before which rows count as settled: -query-range-freshness before now. The hour that
// holds it keeps a verdict for its settled part (the part before the edge), as the hours before it keep one for the whole
// hour: a window near now reads only the rows after the last verdict's end, not the hour from its start.
func (p *Proxy) flagScreenEdge() time.Time {
	return cache.Now().Add(-p.queryRangeFreshness)
}

// flagScreenPart is the part of [from, to] (both included) in the hour starting at hour.
func flagScreenPart(hour, from, to time.Time) (time.Time, time.Time) {
	lo, hi := hour, hour.Add(flagScreenChunk-time.Nanosecond)
	if from.After(lo) {
		lo = from
	}
	if to.Before(hi) {
		hi = to
	}
	return lo, hi
}

// flagScreenCovered reads the clean verdict of filter's hour: the part of the hour a clean read covered.
func (p *Proxy) flagScreenCovered(ctx context.Context, filter string, hour time.Time) (from, to time.Time, ok bool) {
	raw, hit := p.cacheGet(ctx, p.cache, p.flagScreenCleanKey(ctx, filter, hour))
	if hit {
		if a, b, found := strings.Cut(string(raw), " "); found {
			fromNs, err1 := strconv.ParseInt(a, 10, 64)
			toNs, err2 := strconv.ParseInt(b, 10, 64)
			if err1 == nil && err2 == nil && fromNs <= toNs {
				p.recordFlagScreen("chunk_hit")
				return time.Unix(0, fromNs), time.Unix(0, toNs), true
			}
		}
	}
	p.recordFlagScreen("chunk_miss")
	return time.Time{}, time.Time{}, false
}

// flagScreenSpan is the part of [from, to] (both included) the screen of filter still reads, in one read: from the
// first instant no clean verdict covers to the last, and, when the window starts before the part its first uncovered
// hour's verdict covers to that hour's end (a window moved back), that front apart (front; zero when none), so the
// covered hours between are not read again. read is false when verdicts cover the whole window. The hours are looked
// up from the oldest on to the first one not covered, then from the newest settled one back to the last one not
// covered: a cold window looks up two hours, a covered one each of its hours once.
func (p *Proxy) flagScreenSpan(ctx context.Context, filter string, from, to time.Time) (front [2]time.Time, lo, hi time.Time, read bool) {
	if p.cache == nil || p.queryRangeHistoryCacheTTL <= 0 {
		p.recordFlagScreen("bypass_cache_off")
		return front, from, to, true
	}
	first := from.Truncate(flagScreenChunk)
	edge := p.flagScreenEdge()
	if !from.Before(edge) {
		p.recordFlagScreen("bypass_recent")
		return front, from, to, true
	}
	// last is the newest hour of the window that holds a settled part: the hour of the edge keeps a verdict for the part
	// before it (storeFlagScreenClean), so its lookup finds where the rows still to read begin.
	last := first
	for h := first.Add(flagScreenChunk); !h.After(to) && h.Before(edge); h = h.Add(flagScreenChunk) {
		last = h
	}
	lo, hi = from, to
	h := first
	for ; !h.After(last); h = h.Add(flagScreenChunk) {
		partFrom, partTo := flagScreenPart(h, from, to)
		coveredFrom, coveredTo, ok := p.flagScreenCovered(ctx, filter, h)
		if ok && !coveredFrom.After(partFrom) && !coveredTo.Before(partTo) {
			continue
		}
		if ok && !coveredFrom.After(partFrom) && !coveredTo.Before(partFrom) {
			partFrom = coveredTo.Add(time.Nanosecond)
		}
		if ok && front[0].IsZero() && coveredFrom.After(partFrom) && !coveredTo.Before(partTo) {
			// Covered from inside the hour to its end: the part before is read apart and the hours after are looked up.
			front = [2]time.Time{partFrom, coveredFrom.Add(-time.Nanosecond)}
			continue
		}
		lo = partFrom
		break
	}
	if h.After(last) {
		if lastTo := last.Add(flagScreenChunk - time.Nanosecond); !lastTo.Before(to) {
			if !front[0].IsZero() {
				p.recordFlagScreen("narrowed")
				return [2]time.Time{}, front[0], front[1], true // only the front is not covered
			}
			p.recordFlagScreen("warm")
			return front, from, to, false // every hour of the window covered
		}
		lo = last.Add(flagScreenChunk) // the hours after the last settled one
		p.recordFlagScreen("narrowed")
		return front, lo, to, true
	}
	if to.Before(last.Add(flagScreenChunk)) {
		hi = p.flagScreenNewestUncovered(ctx, filter, from, to, h, last)
	}
	if front[0].IsZero() && lo.Equal(from) && hi.Equal(to) {
		p.recordFlagScreen("cold")
	} else {
		p.recordFlagScreen("narrowed")
	}
	return front, lo, hi, true
}

// flagScreenNewestUncovered is the newest instant of [from, to] no clean verdict covers, for a window ending in the
// settled hour last, looked up from last back to the hour after oldest (the oldest hour not covered).
func (p *Proxy) flagScreenNewestUncovered(ctx context.Context, filter string, from, to, oldest, last time.Time) time.Time {
	hi := to
	for k := last; k.After(oldest); k = k.Add(-flagScreenChunk) {
		partFrom, partTo := flagScreenPart(k, from, to)
		coveredFrom, coveredTo, ok := p.flagScreenCovered(ctx, filter, k)
		if ok && !coveredFrom.After(partFrom) && !coveredTo.Before(partTo) {
			hi = partFrom.Add(-time.Nanosecond)
			continue
		}
		hi = partTo
		if ok && !coveredFrom.After(partTo) && !coveredTo.Before(partTo) {
			hi = coveredFrom.Add(-time.Nanosecond)
		}
		break
	}
	return hi
}

// flagScreenTimeFilter keeps the rows of [from, to] (both included): a part of a screen's read that holds other parts.
func flagScreenTimeFilter(from, to time.Time) logsql.TimeFilter {
	return logsql.TimeFilter{Range: "[" + from.UTC().Format(time.RFC3339Nano) + ", " + to.UTC().Format(time.RFC3339Nano) + "]"}
}

// storeFlagScreenClean keeps filter's clean verdict for every settled hour a clean read of [from, to] (both included)
// covered, with the part of the hour it covered.
func (p *Proxy) storeFlagScreenClean(ctx context.Context, filter string, from, to time.Time) {
	if p.cache == nil || p.queryRangeHistoryCacheTTL <= 0 {
		return
	}
	edge := p.flagScreenEdge()
	for h := from.Truncate(flagScreenChunk); !h.After(to) && h.Before(edge); h = h.Add(flagScreenChunk) {
		partFrom, partTo := flagScreenPart(h, from, to)
		if !partTo.Before(edge) {
			partTo = edge.Add(-time.Nanosecond) // the part before the edge is settled; the rows after it may still arrive
		}
		if partTo.Before(partFrom) {
			continue
		}
		if coveredFrom, coveredTo, ok := p.flagScreenPeek(ctx, filter, h); ok &&
			!coveredFrom.After(partTo.Add(time.Nanosecond)) && !coveredTo.Before(partFrom.Add(-time.Nanosecond)) {
			// Adjacent or overlapping parts of one hour join.
			if coveredFrom.Before(partFrom) {
				partFrom = coveredFrom
			}
			if coveredTo.After(partTo) {
				partTo = coveredTo
			}
		}
		value := strconv.FormatInt(partFrom.UnixNano(), 10) + " " + strconv.FormatInt(partTo.UnixNano(), 10)
		p.cache.SetWithTTL(p.flagScreenCleanKey(ctx, filter, h), []byte(value), p.queryRangeHistoryCacheTTL)
		p.recordFlagScreen("stored")
	}
}

// flagScreenPeek reads this replica's memory of filter's hour (no peer read): the part an earlier verdict covered,
// joined with a new one when they meet.
func (p *Proxy) flagScreenPeek(ctx context.Context, filter string, hour time.Time) (from, to time.Time, ok bool) {
	raw, hit := p.cachePeek(ctx, p.cache, p.flagScreenCleanKey(ctx, filter, hour))
	if !hit {
		return time.Time{}, time.Time{}, false
	}
	a, b, found := strings.Cut(string(raw), " ")
	fromNs, err1 := strconv.ParseInt(a, 10, 64)
	toNs, err2 := strconv.ParseInt(b, 10, 64)
	if !found || err1 != nil || err2 != nil || fromNs > toNs {
		return time.Time{}, time.Time{}, false
	}
	return time.Unix(0, fromNs), time.Unix(0, toNs), true
}

// flagScreenCandidatesKey is the key of the replica's memo that query's screen found candidates (query: the flagged
// query's text; the scope and the gate set as in flagScreenCleanKey).
func (p *Proxy) flagScreenCandidatesKey(ctx context.Context, query string) string {
	scope := p.contextScopeFingerprint(ctx)
	in := make([]byte, 0, 96+len(scope)+len(query))
	in = appendField(in, flagScreenCleanVersion)
	in = appendField(in, p.caps.Backend().Digest())
	in = appendField(in, scope)
	in = appendField(in, query)
	in = appendField(in, regexpExactResponseKeyVersion(query))
	sum := sha256.Sum256(in)
	return "logfmt-flag-screen-candidates:v" + flagScreenCleanVersion + ":" + hex.EncodeToString(sum[:])
}

// flagScreenSawCandidates reports whether query's screen did not prove its window clean on this replica lately.
func (p *Proxy) flagScreenSawCandidates(ctx context.Context, query string) bool {
	if p.cache == nil {
		return false
	}
	_, hit := p.cachePeek(ctx, p.cache, p.flagScreenCandidatesKey(ctx, query))
	return hit
}

// rememberFlagScreenCandidates notes on this replica (memory only) that query's screen did not prove its window clean.
func (p *Proxy) rememberFlagScreenCandidates(ctx context.Context, query string) {
	if p.cache != nil {
		p.cache.SetLocalOnlyWithTTL(p.flagScreenCandidatesKey(ctx, query), []byte{1}, flagScreenCandidatesMemo)
	}
}

func (p *Proxy) recordFlagScreen(outcome string) {
	if p.metrics != nil {
		p.metrics.RecordInternalOperation(flagScreenOperation, outcome, 0)
	}
}

// The screen's dirty index. A window that holds a candidate row is read by the exact routes whatever else it holds, so
// what the screen learns from it is the time of one candidate row: a later window that holds that instant holds the
// row, and is known to hold a candidate with no read (a moved or repeated window over data with such rows costs no
// count). Unlike a clean verdict it covers no part of the hour: it is a fact about one row. A deleted row can only make
// it stale towards the exact routes, which answer every window as Loki does, so it is kept whether or not the hour has
// settled. The key is the clean verdict's inputs without the hour (flagScreenDirtyKey); the value is the times (Unix
// ns, ascending, at most flagScreenDirtyMax) of rows the screen found, kept for -query-range-history-cache-ttl in
// memory, on disk and at the peers.

// flagScreenDirtyVersion names what the dirty index means and how its key is built.
const flagScreenDirtyVersion = "1"

// flagScreenDirtyMax is the most candidate times one index keeps: the newest ones.
const flagScreenDirtyMax = 128

// flagScreenDirtyKey is the key of filter's dirty index.
func (p *Proxy) flagScreenDirtyKey(ctx context.Context, filter string) string {
	scope := p.contextScopeFingerprint(ctx)
	in := make([]byte, 0, 64+len(scope)+len(filter))
	in = appendField(in, flagScreenDirtyVersion)
	in = appendField(in, p.caps.Backend().Digest())
	in = appendField(in, scope)
	in = appendField(in, filter)
	sum := sha256.Sum256(in)
	return "logfmt-flag-screen-dirty:v" + flagScreenDirtyVersion + ":" + hex.EncodeToString(sum[:]) + credentialScopeMark(scope)
}

// flagScreenDirtyKept reports whether the replica keeps dirty indexes (a cache and a history TTL).
func (p *Proxy) flagScreenDirtyKept() bool {
	return p.cache != nil && p.queryRangeHistoryCacheTTL > 0
}

// flagScreenDirtyTimes reads filter's dirty index.
func flagScreenDirtyTimes(raw []byte) []int64 {
	var out []int64
	for _, f := range strings.Fields(string(raw)) {
		if ns, err := strconv.ParseInt(f, 10, 64); err == nil {
			out = append(out, ns)
		}
	}
	return out
}

// flagScreenDirtyKnown reports whether the dirty index of filter holds a row of [from, to] (both included).
func (p *Proxy) flagScreenDirtyKnown(ctx context.Context, filter string, from, to time.Time) bool {
	raw, hit := p.cacheGet(ctx, p.cache, p.flagScreenDirtyKey(ctx, filter))
	if !hit {
		p.recordFlagScreen("dirty_miss")
		return false
	}
	for _, ns := range flagScreenDirtyTimes(raw) {
		if ns >= from.UnixNano() && ns <= to.UnixNano() {
			p.recordFlagScreen("dirty_hit")
			return true
		}
	}
	p.recordFlagScreen("dirty_miss")
	return false
}

// storeFlagScreenDirty adds the time (Unix ns; 0 is none) of a candidate row the screen found to filter's dirty index.
func (p *Proxy) storeFlagScreenDirty(ctx context.Context, filter string, at int64) {
	if at <= 0 {
		return
	}
	key := p.flagScreenDirtyKey(ctx, filter)
	var times []int64
	if raw, hit := p.cachePeek(ctx, p.cache, key); hit {
		times = flagScreenDirtyTimes(raw)
	}
	times = append(times, at)
	slices.Sort(times)
	times = slices.Compact(times)
	times = times[max(0, len(times)-flagScreenDirtyMax):]
	var b strings.Builder
	for i, ns := range times {
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(strconv.FormatInt(ns, 10))
	}
	p.cache.SetWithTTL(key, []byte(b.String()), p.queryRangeHistoryCacheTTL)
	p.recordFlagScreen("dirty_stored")
}
