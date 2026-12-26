package proxy

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	stdjson "encoding/json"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The line bound's counts per settled hour. A window holds at most as many distinct lines as its hours' counts sum to
// (a line both hold is counted twice), and at least as many as any one hour's: so a window whose hours' counts sum
// within the budget is within it, and a window with one hour past the budget is past it, each with no count of the
// window itself. The counts of the settled hours (epoch-aligned) are kept as the flag screen's verdicts are (memory,
// disk, the key's peer owner, for -query-range-history-cache-ttl), so a moved window reads the counts of the hours
// no count covers only, in one read grouped by hour. The hour that holds the settled edge (flagScreenEdge) keeps the
// count of its settled part: an upper bound (the count of the part, then that plus the rows read since it, while the
// sum stays within the cap), which proves a window within the budget and never past it; a window near now reads the rows
// since that count (apart when they span lineBoundDeltaMin or more) and the rows after the edge, which are never kept.
// A window the sums leave open (their sum past the budget, no hour
// past it alone) is counted over the whole window as before.

// lineBoundHoursVersion names what an hour's count means and how its key is built.
const lineBoundHoursVersion = "2"

// lineBoundDeltaMin is the shortest span of the edge hour's settled rows since its kept count that is read apart and
// added to the count: a shorter one is read with the rows after the edge, in the same read, and not kept (each request
// moves the edge on a little, and a read of its own for the few rows between would double the calls).
const lineBoundDeltaMin = 2 * time.Minute

// lineBoundHoursOperation counts the rule's outcomes (loki_vl_proxy_internal_operation_total): sum_within, hour_over,
// open (the sums leave the window open: it is counted whole), hours_hit/hours_miss per hour, stored.
const lineBoundHoursOperation = "logfmt_line_bound_hours"

// lineBoundHourKey is the key of the bounded count of text (without its cap) over the hour starting at hour.
func (p *Proxy) lineBoundHourKey(ctx context.Context, text string, hour time.Time) string {
	return p.lineBoundKindKey(ctx, text, hour, "hour")
}

// lineBoundKindKey is lineBoundHourKey for a kind of count: a whole hour's, or the settled part of the edge hour's.
func (p *Proxy) lineBoundKindKey(ctx context.Context, text string, hour time.Time, kind string) string {
	scope := p.contextScopeFingerprint(ctx)
	in := make([]byte, 0, 96+len(scope)+len(text))
	in = appendField(in, lineBoundHoursVersion)
	in = appendField(in, p.caps.Backend().Digest())
	in = appendField(in, scope)
	in = appendField(in, text)
	in = appendField(in, kind)
	in = binary.AppendVarint(in, hour.Unix())
	sum := sha256.Sum256(in)
	return "logfmt-line-bound-hour:v" + lineBoundHoursVersion + ":" + hex.EncodeToString(sum[:]) + credentialScopeMark(scope)
}

// lineBoundHourCount is a settled hour's kept count: n distinct lines counted under cap (n == cap: at least cap).
type lineBoundHourCount struct{ n, cap int64 }

func (p *Proxy) lineBoundHourGet(ctx context.Context, text string, hour time.Time) (lineBoundHourCount, bool) {
	raw, hit := p.cacheGet(ctx, p.cache, p.lineBoundHourKey(ctx, text, hour))
	if !hit {
		return lineBoundHourCount{}, false
	}
	a, b, found := strings.Cut(string(raw), " ")
	n, err1 := strconv.ParseInt(a, 10, 64)
	c, err2 := strconv.ParseInt(b, 10, 64)
	if !found || err1 != nil || err2 != nil || n < 0 || n > c {
		return lineBoundHourCount{}, false
	}
	return lineBoundHourCount{n, c}, true
}

// lineBoundByHours decides whether the window [from, to] holds at most budget distinct lines from its hours' counts.
// decided is false when the rule leaves it open or a read failed (the caller counts the window whole).
func (p *Proxy) lineBoundByHours(ctx context.Context, text, byHour string, from, to time.Time, budget int) (within, decided bool) {
	if p.cache == nil || p.queryRangeHistoryCacheTTL <= 0 || budget <= 0 {
		return false, false
	}
	capped := " limit " + strconv.Itoa(budget+1) + " as "
	base := strings.Replace(text, capped, " as ", 1)
	if base == text || byHour == "" {
		return false, false
	}
	counts, _ := ctx.Value(lineBoundCountsKey{}).(*lineBoundCounts)
	if within, ok := counts.hoursMemoDecides(base, from, to, budget); ok {
		return within, true
	}
	parts, reads := p.lineBoundPartsOf(ctx, base, from, to, budget)
	// A kept count of a span the window holds that is past the budget settles the window past it: no read.
	if lineBoundKnownOver(parts, from, to, budget) {
		counts.putHoursMemo(base, from, to, parts)
		p.recordLineBoundHours("hour_over")
		return false, true
	}
	if !p.fillLineBoundParts(ctx, base, byHour, parts, reads, budget) {
		return false, false
	}
	counts.putHoursMemo(base, from, to, parts)
	within, decided = lineBoundHoursDecide(parts, from, to, budget)
	switch {
	case !decided:
		p.recordLineBoundHours("open")
	case within:
		p.recordLineBoundHours("sum_within")
	default:
		p.recordLineBoundHours("hour_over") // a whole hour of the window past the budget: so is the window
	}
	return within, decided
}

// lineBoundReads are the spans the three reads of a window cover.
type lineBoundReads struct{ whole, delta, tail lineBoundSpan }

// lineBoundPartsOf splits the window [from, to] into the parts the by-hour rule counts, with the kept counts looked up,
// and the spans the parts no count covers are read over.
func (p *Proxy) lineBoundPartsOf(ctx context.Context, base string, from, to time.Time, budget int) ([]lineBoundHourPart, *lineBoundReads) {
	reads := &lineBoundReads{}
	wholeRead, deltaRead, tailRead := &reads.whole, &reads.delta, &reads.tail
	// Each hour the window touches: a settled hour is counted whole and kept, so the part of it in the window is bounded by
	// its count (a part holds at most the hour's distinct lines). The hour that holds the settled edge is counted for its
	// settled part, and that count is kept (an upper bound: a later count of the rows after it is added), so a window near
	// now reads the rows since the last count and the rows after the edge only; the rows after the edge are never kept.
	edge := p.flagScreenEdge()
	first := from.Truncate(flagScreenChunk)
	var parts []lineBoundHourPart
	for h := first; !h.After(to); h = h.Add(flagScreenChunk) {
		hourEnd := h.Add(flagScreenChunk - time.Nanosecond)
		ps, pe := flagScreenPart(h, from, to)
		cap1 := int64(budget + 1)
		if !hourEnd.After(edge.Add(-time.Nanosecond)) { // the hour ended before the edge: settled whole
			pt := lineBoundHourPart{hour: h, settled: true, cap: cap1}
			if c, ok := p.lineBoundHourGet(ctx, base, h); ok {
				switch {
				case c.n < c.cap:
					pt.n, pt.known, pt.over = c.n, true, c.n > int64(budget)
					pt.cap, pt.from, pt.to = c.cap, h, hourEnd
				case c.cap > int64(budget):
					pt.n, pt.known, pt.over = c.cap, true, true
					pt.cap, pt.from, pt.to = c.cap, h, hourEnd
				}
			}
			if pt.known {
				p.recordLineBoundHours("hours_hit")
			} else {
				p.recordLineBoundHours("hours_miss")
				pt.from, pt.to = h, hourEnd // counted whole, kept
				pt.src = lineBoundReadWhole
				wholeRead.add(h, hourEnd)
			}
			parts = append(parts, pt)
			continue
		}
		tailFrom := ps
		if tailFrom.Before(edge) {
			tailFrom = edge
		}
		if ps.Before(edge) {
			// The settled part of the hour that holds the edge: [h, edge).
			settledEnd := edge.Add(-time.Nanosecond)
			if n, c, upTo, ok := p.lineBoundPartialGet(ctx, base, h); ok && !upTo.Before(h) && !upTo.After(settledEnd) {
				p.recordLineBoundHours("partial_hit")
				capped := n >= c // counted to its cap: at least that many distinct lines in [h, upTo], a lower bound
				parts = append(parts, lineBoundHourPart{hour: h, from: h, to: upTo, n: n, cap: c, known: true, settled: true, upper: !capped})
				// A count at its cap needs no read since: at least cap distinct lines are held already.
				if !capped && settledEnd.Sub(upTo) < lineBoundDeltaMin {
					tailFrom = upTo.Add(time.Nanosecond) // a few rows since the count: read with the tail, in the same read
				} else if !capped && upTo.Before(settledEnd) { // the rows since the last count
					pt := lineBoundHourPart{hour: h, from: upTo.Add(time.Nanosecond), to: settledEnd, cap: cap1, settled: true, src: lineBoundReadDelta, prior: n, priorTo: upTo, priorCap: c}
					deltaRead.add(pt.from, pt.to)
					parts = append(parts, pt)
				}
			} else {
				p.recordLineBoundHours("partial_miss")
				pt := lineBoundHourPart{hour: h, from: h, to: settledEnd, cap: cap1, settled: true, src: lineBoundReadWhole, partial: true}
				wholeRead.add(h, settledEnd)
				parts = append(parts, pt)
			}
		}
		if !pe.Before(edge) { // the rows after the edge: read, never kept
			if tailFrom.Before(ps) {
				tailFrom = ps
			}
			pt := lineBoundHourPart{hour: h, from: tailFrom, to: pe, cap: cap1, src: lineBoundReadTail}
			tailRead.add(pt.from, pt.to)
			parts = append(parts, pt)
		}
	}
	return parts, reads
}

// fillLineBoundParts reads the spans no kept count covers (at once, joined) and counts the parts from them, keeping the
// counts it may keep. false when a read failed.
func (p *Proxy) fillLineBoundParts(ctx context.Context, base, byHour string, parts []lineBoundHourPart, reads *lineBoundReads, budget int) bool {
	wholeRead, deltaRead, tailRead := reads.whole, reads.delta, reads.tail
	var whole, delta, tail map[int64]int64
	var wholeOK, deltaOK, tailOK = true, true, true
	_ = joinReads(ctx,
		func(ctx context.Context) error {
			if wholeRead.any {
				whole, wholeOK = p.readLineBoundHours(ctx, byHour, wholeRead.lo, wholeRead.hi)
			}
			return nil
		},
		func(ctx context.Context) error {
			if deltaRead.any {
				delta, deltaOK = p.readLineBoundHours(ctx, byHour, deltaRead.lo, deltaRead.hi)
			}
			return nil
		},
		func(ctx context.Context) error {
			if tailRead.any {
				tail, tailOK = p.readLineBoundHours(ctx, byHour, tailRead.lo, tailRead.hi)
			}
			return nil
		})
	if !wholeOK || !deltaOK || !tailOK {
		return false
	}
	for i := range parts {
		pt := &parts[i]
		if pt.known {
			continue
		}
		switch pt.src {
		case lineBoundReadWhole:
			pt.n = whole[pt.hour.UnixNano()]
		case lineBoundReadDelta:
			pt.n = delta[pt.hour.UnixNano()]
		default:
			pt.n = tail[pt.hour.UnixNano()]
		}
		pt.known, pt.over = true, pt.n > int64(budget)
		switch {
		case pt.partial:
			p.storeLineBoundPartial(ctx, base, pt.hour, pt.n, pt.cap, pt.to)
		case pt.src == lineBoundReadDelta:
			// The kept count plus the rows since it bounds the settled part: kept again as that bound, while it is within the cap.
			if sum := pt.prior + pt.n; sum < pt.priorCap && pt.n < pt.cap {
				p.storeLineBoundPartial(ctx, base, pt.hour, sum, pt.priorCap, pt.to)
			}
		case pt.src == lineBoundReadWhole:
			p.storeLineBoundHour(ctx, base, pt.hour, pt.n, pt.cap, true)
		}
	}
	return true
}

// lineBoundHourPart is the count of one hour of a window: n distinct lines over [from, to] of it (counted under cap:
// n == cap means at least cap), kept or read.
type lineBoundHourPart struct {
	hour, from, to time.Time
	n, cap         int64
	known, settled bool
	over           bool // the count is past the budget it was read under
	// upper: n bounds the distinct lines of [from, to] from above (a kept count of the settled part of an hour plus the
	// rows read since): it proves a window within the budget, never past it.
	upper bool
	// partial: the settled part of the hour that holds the edge, counted from the hour's start (kept when read).
	partial bool
	// src names the read that counts the part; prior, priorTo and priorCap are the kept count a delta read adds to.
	src      int
	prior    int64
	priorTo  time.Time
	priorCap int64
}

// The reads that count the parts of a window.
const (
	lineBoundReadWhole = iota // the hours (and the settled part of the edge hour) no count covers
	lineBoundReadDelta        // the rows of the edge hour since its kept count, before the edge
	lineBoundReadTail         // the rows after the edge
)

// lineBoundSpan is the span one read covers: from the earliest part's start to the latest part's end.
type lineBoundSpan struct {
	lo, hi time.Time
	any    bool
}

func (s *lineBoundSpan) add(lo, hi time.Time) {
	if !s.any || lo.Before(s.lo) {
		s.lo = lo
	}
	if !s.any || hi.After(s.hi) {
		s.hi = hi
	}
	s.any = true
}

// lineBoundHoursMemo is what the by-hour rule read for a text: the parts of the window [from, to].
type lineBoundHoursMemo struct {
	from, to time.Time
	parts    []lineBoundHourPart
}

// lineBoundKnownOver reports whether a part whose count is kept proves the window past the budget (the same rule as
// lineBoundHoursDecide, over the parts already counted).
func lineBoundKnownOver(parts []lineBoundHourPart, from, to time.Time, budget int) bool {
	for _, pt := range parts {
		if pt.known && pt.n > int64(budget) && !pt.upper && !pt.from.Before(from) && !pt.to.After(to) {
			return true
		}
	}
	return false
}

// lineBoundHoursDecide decides whether the window [from, to] holds at most budget distinct lines from its parts: a part
// whose counted span lies in the window and holds more than the budget settles it past the budget; the parts' sum
// within the budget settles it within; a part counted only to a cap that is within the budget leaves it open.
func lineBoundHoursDecide(parts []lineBoundHourPart, from, to time.Time, budget int) (within, decided bool) {
	var sum int64
	for _, pt := range parts {
		if pt.n > int64(budget) && !pt.upper && !pt.from.Before(from) && !pt.to.After(to) {
			return false, true
		}
		if pt.n >= pt.cap && pt.cap <= int64(budget) {
			return false, false // counted to a cap within the budget: the count is a lower bound only
		}
		sum += pt.n
	}
	return sum <= int64(budget), sum <= int64(budget)
}

// hoursMemoDecides answers the bound of [from, to] from the parts of an earlier window that holds it.
func (c *lineBoundCounts) hoursMemoDecides(text string, from, to time.Time, budget int) (within, decided bool) {
	if c == nil {
		return false, false
	}
	c.mu.Lock()
	m := c.hours[text]
	c.mu.Unlock()
	if m == nil || from.Before(m.from) || to.After(m.to) {
		return false, false
	}
	var parts []lineBoundHourPart
	for _, pt := range m.parts {
		if !pt.hour.After(to) && !pt.hour.Add(flagScreenChunk).Before(from) {
			parts = append(parts, pt)
		}
	}
	return lineBoundHoursDecide(parts, from, to, budget)
}

func (c *lineBoundCounts) putHoursMemo(text string, from, to time.Time, parts []lineBoundHourPart) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.hours[text] = &lineBoundHoursMemo{from: from, to: to, parts: parts}
}

// readLineBoundHours reads the by-hour counts of byHour over [from, to]: the count of each hour starting at the key.
func (p *Proxy) readLineBoundHours(ctx context.Context, byHour string, from, to time.Time) (map[int64]int64, bool) {
	resp, err := p.rateCounterQuery(ctx, byHour, from, to)
	if err != nil {
		return nil, false
	}
	defer resp.Body.Close()
	counts := map[int64]int64{}
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 0, 64*1024), 1<<20)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var row map[string]string
		if stdjson.Unmarshal(line, &row) != nil {
			return nil, false
		}
		at, err := time.Parse(time.RFC3339Nano, row["_time"])
		n, err2 := strconv.ParseInt(row[lower.LogfmtIdentityLineBoundAlias], 10, 64)
		if err != nil || err2 != nil {
			return nil, false
		}
		counts[at.UnixNano()] += n
	}
	return counts, sc.Err() == nil
}

// lineBoundPartialGet reads the kept count of the settled part of the hour that holds the edge: n bounds the distinct
// lines of [hour, upTo] from above, counted under cap (n < cap).
func (p *Proxy) lineBoundPartialGet(ctx context.Context, text string, hour time.Time) (n, cap int64, upTo time.Time, ok bool) {
	raw, hit := p.cacheGet(ctx, p.cache, p.lineBoundKindKey(ctx, text, hour, "partial"))
	if !hit {
		return 0, 0, time.Time{}, false
	}
	f := strings.Fields(string(raw))
	if len(f) != 3 {
		return 0, 0, time.Time{}, false
	}
	n, err1 := strconv.ParseInt(f[0], 10, 64)
	cap, err2 := strconv.ParseInt(f[1], 10, 64)
	ns, err3 := strconv.ParseInt(f[2], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil || n < 0 || n > cap {
		return 0, 0, time.Time{}, false
	}
	return n, cap, time.Unix(0, ns), true
}

// storeLineBoundPartial keeps the bound n of the settled part [hour, upTo] of the edge hour, or its cap when the count reached it (at least cap).
func (p *Proxy) storeLineBoundPartial(ctx context.Context, base string, hour time.Time, n, cap int64, upTo time.Time) {
	if p.cache == nil || n > cap {
		return
	}
	value := strconv.FormatInt(n, 10) + " " + strconv.FormatInt(cap, 10) + " " + strconv.FormatInt(upTo.UnixNano(), 10)
	p.cache.SetWithTTL(p.lineBoundKindKey(ctx, base, hour, "partial"), []byte(value), p.queryRangeHistoryCacheTTL)
	p.recordLineBoundHours("partial_stored")
}

// storeLineBoundHour keeps a settled whole hour's count (when the read covered the hour whole).
func (p *Proxy) storeLineBoundHour(ctx context.Context, base string, hour time.Time, n, cap int64, whole bool) {
	if !whole || p.cache == nil {
		return
	}
	p.cache.SetWithTTL(p.lineBoundHourKey(ctx, base, hour), []byte(strconv.FormatInt(n, 10)+" "+strconv.FormatInt(cap, 10)), p.queryRangeHistoryCacheTTL)
	p.recordLineBoundHours("stored")
}

func (p *Proxy) recordLineBoundHours(outcome string) {
	if p.metrics != nil {
		p.metrics.RecordInternalOperation(lineBoundHoursOperation, outcome, 0)
	}
}
