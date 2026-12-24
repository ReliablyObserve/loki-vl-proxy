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
// no count covers only, in one read grouped by hour. A window the sums leave open (their sum past the budget, no hour
// past it alone) is counted over the whole window as before.

// lineBoundHoursVersion names what an hour's count means and how its key is built.
const lineBoundHoursVersion = "1"

// lineBoundHoursOperation counts the rule's outcomes (loki_vl_proxy_internal_operation_total): sum_within, hour_over,
// open (the sums leave the window open: it is counted whole), hours_hit/hours_miss per hour, stored.
const lineBoundHoursOperation = "logfmt_line_bound_hours"

// lineBoundHourKey is the key of the bounded count of text (without its cap) over the hour starting at hour.
func (p *Proxy) lineBoundHourKey(ctx context.Context, text string, hour time.Time) string {
	scope := p.contextScopeFingerprint(ctx)
	in := make([]byte, 0, 96+len(scope)+len(text))
	in = appendField(in, lineBoundHoursVersion)
	in = appendField(in, p.caps.Backend().Digest())
	in = appendField(in, scope)
	in = appendField(in, text)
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
func (p *Proxy) lineBoundByHours(ctx context.Context, text string, from, to time.Time, budget int) (within, decided bool) {
	if p.cache == nil || p.queryRangeHistoryCacheTTL <= 0 || budget <= 0 {
		return false, false
	}
	capped := " limit " + strconv.Itoa(budget+1) + " as "
	base := strings.Replace(text, capped, " as ", 1)
	byHour := strings.Replace(text, " stats count_uniq(", " stats by (_time:1h) count_uniq(", 1)
	if base == text || byHour == text {
		return false, false
	}
	counts, _ := ctx.Value(lineBoundCountsKey{}).(*lineBoundCounts)
	if within, ok := counts.hoursMemoDecides(base, from, to, budget); ok {
		return within, true
	}
	// Each hour the window touches: a settled hour is counted whole and kept, so the part of it in the window is bounded by
	// its count (a part holds at most the hour's distinct lines); an hour near now is counted over its part of the window.
	first := from.Truncate(flagScreenChunk)
	var parts []lineBoundHourPart
	var lo, hi time.Time
	for h := first; !h.After(to); h = h.Add(flagScreenChunk) {
		pt := lineBoundHourPart{hour: h, settled: p.flagScreenCacheable(h), cap: int64(budget + 1)}
		if pt.settled {
			if c, ok := p.lineBoundHourGet(ctx, base, h); ok {
				switch {
				case c.n < c.cap:
					pt.n, pt.known, pt.over = c.n, true, c.n > int64(budget)
					pt.cap, pt.from, pt.to = c.cap, h, h.Add(flagScreenChunk-time.Nanosecond)
				case c.cap > int64(budget):
					pt.n, pt.known, pt.over = c.cap, true, true
					pt.cap, pt.from, pt.to = c.cap, h, h.Add(flagScreenChunk-time.Nanosecond)
				}
			}
		}
		if pt.known {
			p.recordLineBoundHours("hours_hit")
		} else {
			p.recordLineBoundHours("hours_miss")
			ps, pe := flagScreenPart(h, from, to)
			if pt.settled {
				ps, pe = h, h.Add(flagScreenChunk-time.Nanosecond) // counted whole, kept
			}
			pt.from, pt.to = ps, pe
			if lo.IsZero() {
				lo = ps
			}
			hi = pe
		}
		parts = append(parts, pt)
	}
	if !lo.IsZero() {
		read, ok := p.readLineBoundHours(ctx, byHour, lo, hi)
		if !ok {
			return false, false
		}
		for i := range parts {
			if parts[i].known {
				continue
			}
			parts[i].n, parts[i].known = read[parts[i].hour.UnixNano()], true
			parts[i].over = parts[i].n > int64(budget)
			p.storeLineBoundHour(ctx, base, parts[i].hour, parts[i].n, int64(budget+1), parts[i].settled)
		}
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

// lineBoundHourPart is the count of one hour of a window: n distinct lines over [from, to] of it (counted under cap:
// n == cap means at least cap), kept or read.
type lineBoundHourPart struct {
	hour, from, to time.Time
	n, cap         int64
	known, settled bool
	over           bool // the count is past the budget it was read under
}

// lineBoundHoursMemo is what the by-hour rule read for a text: the parts of the window [from, to].
type lineBoundHoursMemo struct {
	from, to time.Time
	parts    []lineBoundHourPart
}

// lineBoundHoursDecide decides whether the window [from, to] holds at most budget distinct lines from its parts: a part
// whose counted span lies in the window and holds more than the budget settles it past the budget; the parts' sum
// within the budget settles it within; a part counted only to a cap that is within the budget leaves it open.
func lineBoundHoursDecide(parts []lineBoundHourPart, from, to time.Time, budget int) (within, decided bool) {
	var sum int64
	for _, pt := range parts {
		if pt.n > int64(budget) && !pt.from.Before(from) && !pt.to.After(to) {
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
