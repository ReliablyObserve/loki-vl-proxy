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
	// Each hour of the window: its count when kept (settled whole hours), else read below.
	first := from.Truncate(flagScreenChunk)
	type part struct {
		hour    time.Time
		n       int64
		known   bool
		settled bool
	}
	var parts []part
	var sum int64
	lo, hi := time.Time{}, time.Time{}
	for h := first; !h.After(to); h = h.Add(flagScreenChunk) {
		pt := part{hour: h, settled: !h.Before(from) && !h.Add(flagScreenChunk).After(to.Add(time.Nanosecond)) && p.flagScreenCacheable(h)}
		if pt.settled {
			if c, ok := p.lineBoundHourGet(ctx, base, h); ok {
				switch {
				case c.n < c.cap:
					if c.n > int64(budget) {
						p.recordLineBoundHours("hour_over")
						return false, true
					}
					pt.n, pt.known = c.n, true
				case c.cap > int64(budget):
					p.recordLineBoundHours("hour_over")
					return false, true
				}
			}
		}
		if pt.known {
			p.recordLineBoundHours("hours_hit")
			sum += pt.n
		} else {
			p.recordLineBoundHours("hours_miss")
			ps, pe := flagScreenPart(h, from, to)
			if lo.IsZero() {
				lo = ps
			}
			hi = pe
		}
		parts = append(parts, pt)
	}
	if !lo.IsZero() {
		counts, ok := p.readLineBoundHours(ctx, byHour, lo, hi)
		if !ok {
			return false, false
		}
		for i := range parts {
			if parts[i].known {
				continue
			}
			n := counts[parts[i].hour.UnixNano()]
			if n > int64(budget) {
				// a part of the window holds more than the budget: so does the window.
				p.storeLineBoundHour(ctx, base, parts[i].hour, n, int64(budget+1), parts[i].settled)
				p.recordLineBoundHours("hour_over")
				return false, true
			}
			parts[i].n, parts[i].known = n, true
			sum += n
			p.storeLineBoundHour(ctx, base, parts[i].hour, n, int64(budget+1), parts[i].settled)
		}
	}
	if sum <= int64(budget) {
		p.recordLineBoundHours("sum_within")
		return true, true
	}
	p.recordLineBoundHours("open")
	return false, false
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
