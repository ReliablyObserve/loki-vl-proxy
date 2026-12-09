package proxy

import (
	"context"
	"slices"
	"strings"
	"sync"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// The projected unpack of a numeric label filter's counting read (stats_query_range). The counting read (the stats
// read with the conversion-error flag, countingStatsQuery) of a metric whose json or logfmt parser is followed by a
// numeric, duration or size filter unpacks only the fields its pipes read: `| unpack_json fields (method, status)
// keep_original_fields` in place of `| unpack_json`, which writes every key of every line.
//
// The projection is built on a LogsQL tree, never on the outgoing text:
//   - the translation's lowering keeps the typed stats read of the query from the same build (lower.PlanQueryRead);
//     with the deletion of the source error keys numericQuery writes, it must print the translated text byte for
//     byte, once per text; the memo then holds that tree beside the base, which stays whole (the raw-row routes and
//     the first-slice probe read it), with where its unpack pipe stands in the text;
//   - the window phase filter of a step longer than the range (withWindowPhaseFilter) is noted on the check when it
//     stands right after the base's filters, where the projected text then holds it too;
//   - the projected text is the admitted text with only its unpack pipe replaced (logsql.UnpackProjection), so a
//     request writes it with one copy, and a text seen before costs a lookup;
//   - each route that writes a stats read over such a base from typed parts admits the exact text it sends, with the
//     fields its stats pipe reads: the translated text itself (the lowering's stats pipes, a step equal to the range),
//     and the bucket read of the range metric (collectRangeMetricHitsAux: its grouping and a count, a step shorter or
//     longer than the range);
//   - the transport sends the projected text only for an admitted text; any other read, and any read another step
//     rewrites after admission (a folded series read, a level probe), keeps the whole unpack. The lookup of the rows a
//     projected read flags reads the projected base too, so it finds each row at the time the read bucketed it (a
//     _time key in the line moves the row under the whole unpack).
//
// The two outcomes are counted in loki_vl_proxy_internal_operation_total{operation="stats_unpack_projection"}.
const (
	statsUnpackProjectionOperation = "stats_unpack_projection"
	// projectionProjected: the counting read was sent with the projected unpack.
	projectionProjected = "projected"
	// projectionWhole: the counting read was sent with the whole unpack (no admitted tree for its text).
	projectionWhole = "whole"
)

// numericCountingReads are the fields numericErrorCountingPipes, the pipes the counting read inserts before its
// stats, read (numericErrorCondition); TestNumericCountingReadsMatchTheFlagPipes holds them to the pipes' tree.
var numericCountingReads = []string{errorLabel, "__preserve_error__"}

// countRowsAgg is the stats function of a count's bucket read (collectRangeMetricHitsAux): it reads no field.
const countRowsAgg = "count() as c"

// admitCountingRead admits the bucket read statsQuery of collectRangeMetricHitsAux (baseQuery, then the stats of
// statsAggFunc grouped by groupBy, or by nothing when byExplicit, and the row pick pick) for the projected unpack: a
// count with no pick reads only its grouping.
func admitCountingRead(ctx context.Context, statsAggFunc, pick, baseQuery, statsQuery string, groupBy []string, byExplicit bool) {
	if statsAggFunc != countRowsAgg || pick != "" {
		return
	}
	var reads []string
	if len(groupBy) > 0 && !byExplicit {
		reads = groupBy
	}
	unwrapCheckFrom(ctx).admitStatsRead(baseQuery, statsQuery, reads)
}

// noteNumericStatsTree holds the typed base of the counting read of translated (the text of logql; lowered is the
// translation before numericQuery's deletion of source error keys), when the lowering wrote it, and admits translated
// itself with the reads of the lowering's stats pipes. The tree comes from the translation's own lowering
// (lower.PlanQueryRead, kept by lowerMetric), so it costs no second lowering; it is lowered again only when that one
// is gone (a full memo emptied it, or the translation was cached before).
func (p *Proxy) noteNumericStatsTree(ctx context.Context, check *unwrapCheck, logql, lowered, translated string) {
	if !p.queryPlanLowering || !check.singleNumericProbe() {
		return
	}
	read, ok := numericProjectionMemo.read(translated, func() (numericRead, bool) {
		r, ok := numericProjectionMemo.loweredRead(lowered)
		if !ok {
			if r.Base, r.Stats, ok = p.numericStatsTree(ctx, logql); !ok {
				return numericRead{}, false
			}
		}
		first, ok := firstStats(r.Stats)
		if !ok {
			return numericRead{}, false
		}
		mask := 0
		for _, probe := range check.probes {
			if probe.numeric {
				mask = numericDeletedMask(probe)
			}
		}
		// The base with numericQuery's deletion after its unpack, and the stats pipes, print translated byte for
		// byte: the base is the prefix they print, and the unpack's place in it is where the projection writes.
		bp := numericPrintBuf.Get().(*[]byte)
		defer numericPrintBuf.Put(bp)
		buf := logsql.AppendFilter((*bp)[:0], r.Base.Filter)
		e := numericRead{head: len(buf), unpackStart: -1}
		for _, pipe := range r.Base.Pipes {
			buf = append(buf, ' ')
			start := len(buf)
			buf = logsql.AppendPipe(buf, pipe)
			switch pipe.(type) {
			case logsql.PipeUnpackJSON, logsql.PipeUnpackLogfmt:
				if e.unpackStart < 0 {
					e.unpackStart, e.unpackEnd = start, len(buf)
					if mask != 0 {
						buf = logsql.AppendPipe(append(buf, ' '), numericDeletePipes[mask])
					}
				}
			}
		}
		baseLen := len(buf)
		for _, st := range r.Stats {
			buf = logsql.AppendPipe(append(buf, ' '), st)
		}
		*bp = buf[:0]
		if e.unpackStart < 0 || string(buf) != translated {
			return numericRead{}, false
		}
		e.base, e.tree = translated[:baseLen], r.Base
		e.reads, ok = logsql.StatsReads(nil, first)
		return e, ok
	})
	if !ok {
		return
	}
	numericProjectionMemo.storeTree(read)
	check.admitStatsRead(read.base, translated, read.reads)
}

// numericPrintBuf holds the buffers a translated text is printed into to be checked.
var numericPrintBuf = sync.Pool{New: func() any { b := make([]byte, 0, 4096); return &b }}

// numericDeletePipes are the deletions numericQuery writes after the unpack, by the mask of numericDeletedMask.
var numericDeletePipes = func() (out [8]logsql.Pipe) {
	names := [3]string{errorLabel, errorDetailsLabel, "__preserve_error__"}
	for mask := 1; mask < 8; mask++ {
		var labels []string
		for i, n := range names {
			if mask&(1<<i) != 0 {
				labels = append(labels, n)
			}
		}
		out[mask] = logsql.PipeDelete{Labels: labels}
	}
	return out
}()

// numericDeletedMask is numericDeleted for one probe, as a mask of numericDeletePipes' names.
func numericDeletedMask(probe unwrapErrorProbe) int {
	mask := 0
	for i, name := range [3]string{errorLabel, errorDetailsLabel, "__preserve_error__"} {
		if probe.hints != nil && !probe.hints[name] {
			mask |= 1 << i
		}
	}
	return mask
}

// numericStatsTree is the lowering's typed stats read of logql under the request's profile (lower.StatsRead).
func (p *Proxy) numericStatsTree(ctx context.Context, logql string) (logsql.Query, []logsql.Pipe, bool) {
	normalized := strings.TrimSpace(logql)
	canon := logqlpkg.CanonicalizeLogRanges(normalized)
	plan, err := loweringPlan(ctx, canon)
	if err != nil {
		return logsql.Query{}, nil, false
	}
	lt := p.labelsFor(ctx)
	// The plain stream labels of the translation (plainStreamLabelNames) are not read again: that would read
	// VictoriaLogs. A text they change is not the tree's print, which keeps the whole unpack.
	p.configMu.RLock()
	labelFn := translate.WithStreamLabels(lt.ToVL, nil)
	streamFields := p.streamFieldsMap
	p.configMu.RUnlock()
	caps := p.logsqlCapabilities()
	caps.NoDetectedLevelBodyScan = !p.detectedLevelBodyScan
	prof := lt.withAliases(p.loweringProfile(labelFn, streamFields, caps, false))
	prof.ServiceNameStreamLabelOnly = p.serviceNameStreamLabelOnly
	prof.StreamIdentity = true
	return lower.StatsRead(plan, prof)
}

// numericRead is the typed base of a translated counting read: its text (a prefix of the translated text), its tree,
// where its filter ends, and the fields its first stats pipe reads.
type numericRead struct {
	base                         string
	tree                         logsql.Query
	head, unpackStart, unpackEnd int
	reads                        []string
}

// admitStatsRead admits text, base followed by stats pipes whose first reads the fields reads, for the projected
// unpack: when base (or the window phase base it derives from) has a tree and the projection holds, the transport
// sends text's counting read projected. A text over a translated base is remembered for every request (base and
// reads are printed in it); one over a window phase base, which holds the request's start, only on the check.
func (c *unwrapCheck) admitStatsRead(base, text string, reads []string) {
	if !c.singleNumericProbe() || len(text) <= len(base) || text[:len(base)] != base {
		return
	}
	if _, known := numericProjectionMemo.counting(text); known {
		return
	}
	parent, shift := base, 0
	c.mu.Lock()
	d := c.phased
	c.mu.Unlock()
	if d.text != "" && d.text == base {
		parent, shift = d.parent, d.phase
	}
	t, unpack, ok := numericProjectionMemo.projectedUnpack(parent, reads)
	if !ok {
		if shift == 0 {
			numericProjectionMemo.storeCounting(text, projectedCounting{})
		}
		return
	}
	rest, grouped := unwrapGroupStatsByFlag(text[len(base):])
	if !grouped {
		return
	}
	start, end := t.unpackStart+shift, t.unpackEnd+shift
	var b strings.Builder
	b.Grow(len(base) - (end - start) + len(unpack) + 1 + len(numericErrorCountingPipes) + len(rest))
	b.WriteString(base[:start])
	b.WriteString(unpack)
	b.WriteString(base[end:])
	baseLen := b.Len()
	b.WriteByte(' ')
	b.WriteString(numericErrorCountingPipes)
	b.WriteString(rest)
	// The nan groups apply as the stats pipes say: rest holds them all.
	e := projectedCounting{text: b.String(), base: baseLen, nan: unwrapNaNFor(rest), ok: true}
	if shift == 0 {
		numericProjectionMemo.storeCounting(text, e)
		return
	}
	c.mu.Lock()
	c.phasedRead, c.phasedCounting = text, e
	c.mu.Unlock()
}

// deriveStatsTree notes derived, base with the window phase filter written after its filters (withWindowPhaseFilter),
// on the check when base has a tree: the projected base of derived is the parent's with the same filter in the same
// place. A filter written elsewhere (after the derived detected_level chain) is not noted.
func (c *unwrapCheck) deriveStatsTree(base, derived string, start time.Time, step, window time.Duration) {
	if !c.singleNumericProbe() {
		return
	}
	head, ok := numericProjectionMemo.treeHead(base)
	if !ok || len(derived) <= len(base) {
		return
	}
	var fb [windowPhaseFilterMaxLen]byte
	phase := appendWindowPhaseFilter(fb[:0], start, step, window)
	n := len(phase)
	if len(derived) != len(base)+n || derived[:head] != base[:head] || derived[head:head+n] != string(phase) || derived[head+n:] != base[head:] {
		return
	}
	c.mu.Lock()
	c.phased = phasedBase{text: derived, parent: base, head: head, phase: n}
	c.mu.Unlock()
}

// phasedBase is a window phase base the check derived: its text, the base it derives from, where the parent's filter
// ends and the length of the phase filter written there.
type phasedBase struct {
	text, parent string
	head, phase  int
}

// phasedCountingOf is the projected counting read of text when the check admitted it over its window phase base.
func (c *unwrapCheck) phasedCountingOf(text string) (projectedCounting, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.phasedCounting, c.phasedRead != "" && c.phasedRead == text && c.phasedCounting.ok
}

// projectedCountingOf is the projected counting read of text for this check: remembered for the process, or admitted
// on the check over its window phase base.
func (c *unwrapCheck) projectedCountingOf(text string) (projectedCounting, bool) {
	if !c.singleNumericProbe() {
		return projectedCounting{}, false
	}
	if e, _ := numericProjectionMemo.counting(text); e.ok {
		return e, true
	}
	return c.phasedCountingOf(text)
}

// numericProjectionMemo remembers, for the whole process, what is built from a text: the typed read of a lowered
// translation (lowerMetric), the tree of a translated read, the tree and projected bases of a base, and the projected
// counting read of an admitted stats read. Each is a function of the text alone (a tree is kept only when it prints
// that text), so every request and tenant reuses it. Each map holds at most numericProjectionMemoMax entries; a full
// map is emptied and fills again, so the texts in use now are the ones remembered.
var numericProjectionMemo = projectionMemo{lowered: map[string]lower.Read{}, reads: map[string]memoRead{}, trees: map[string]*baseTree{},
	countings: map[string]projectedCounting{}}

// numericProjectionMemoMax bounds each map of numericProjectionMemo.
const numericProjectionMemoMax = 1024

type projectionMemo struct {
	mu        sync.RWMutex
	lowered   map[string]lower.Read
	reads     map[string]memoRead
	trees     map[string]*baseTree
	countings map[string]projectedCounting
}

type memoRead struct {
	read numericRead
	ok   bool
}

// baseTree is the tree of a base text, where its filter ends and where its unpack pipe stands in the text, and the
// projected unpack pipes it took, by the reads of a stats tail.
type baseTree struct {
	tree                         logsql.Query
	head, unpackStart, unpackEnd int
	mu                           sync.Mutex
	proj                         []baseProjection
}

// baseProjection is the projected unpack pipe of a base for the fields reads, as text; ok is false when the
// projection does not hold.
type baseProjection struct {
	reads  []string
	unpack string
	ok     bool
}

// projectedCounting is the projected counting read of a stats read text: text, whose first base bytes are the
// projected base, and how its nan groups apply; ok is false for a text whose projection does not hold.
type projectedCounting struct {
	text string
	base int
	nan  *unwrapNaN
	ok   bool
}

// storeLowered keeps the typed read of a lowered translation text.
func (m *projectionMemo) storeLowered(text string, r lower.Read) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.lowered) >= numericProjectionMemoMax {
		m.lowered = make(map[string]lower.Read, numericProjectionMemoMax)
	}
	m.lowered[text] = r
}

// loweredRead is the typed read of a lowered translation text.
func (m *projectionMemo) loweredRead(text string) (lower.Read, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	r, ok := m.lowered[text]
	return r, ok && r.OK
}

// read is the tree of a translated text, built by build on a miss.
func (m *projectionMemo) read(text string, build func() (numericRead, bool)) (numericRead, bool) {
	m.mu.RLock()
	e, hit := m.reads[text]
	m.mu.RUnlock()
	if hit {
		return e.read, e.ok
	}
	r, ok := build()
	m.mu.Lock()
	if len(m.reads) >= numericProjectionMemoMax {
		m.reads = make(map[string]memoRead, numericProjectionMemoMax)
	}
	m.reads[text] = memoRead{r, ok}
	m.mu.Unlock()
	return r, ok
}

// storeTree keeps the tree of a translated read's base text.
func (m *projectionMemo) storeTree(r numericRead) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.trees[r.base]; ok {
		return
	}
	if len(m.trees) >= numericProjectionMemoMax {
		m.trees = make(map[string]*baseTree, numericProjectionMemoMax)
	}
	m.trees[r.base] = &baseTree{tree: r.tree, head: r.head, unpackStart: r.unpackStart, unpackEnd: r.unpackEnd}
}

// treeHead reports whether base has a tree, and where its filter ends.
func (m *projectionMemo) treeHead(base string) (int, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.trees[base]
	if !ok {
		return 0, false
	}
	return t.head, true
}

// projectedUnpack is the projected unpack pipe of base for the fields reads (logsql.UnpackProjection over the base
// and the flag pipes), as text, built once per base and reads.
func (m *projectionMemo) projectedUnpack(base string, reads []string) (*baseTree, string, bool) {
	m.mu.RLock()
	t, ok := m.trees[base]
	m.mu.RUnlock()
	if !ok {
		return nil, "", false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, p := range t.proj {
		if slices.Equal(p.reads, reads) {
			return t, p.unpack, p.ok
		}
	}
	p := baseProjection{reads: slices.Clone(reads)}
	if unpack, _, ok := logsql.UnpackProjection(t.tree, reads, numericCountingReads); ok {
		p.unpack, p.ok = string(logsql.AppendPipe(nil, unpack)), true
	}
	if len(t.proj) < numericProjectionsPerBase {
		t.proj = append(t.proj, p)
	}
	return t, p.unpack, p.ok
}

// numericProjectionsPerBase bounds the projected bases one base keeps (one per stats tail that reads other fields).
const numericProjectionsPerBase = 8

// counting is the projected counting read of an admitted stats read text; known reports a text already decided.
func (m *projectionMemo) counting(text string) (projectedCounting, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	e, ok := m.countings[text]
	return e, ok
}

func (m *projectionMemo) storeCounting(text string, e projectedCounting) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.countings) >= numericProjectionMemoMax {
		m.countings = make(map[string]projectedCounting, numericProjectionMemoMax)
	}
	m.countings[text] = e
}

// singleNumericProbe reports a request with exactly one numeric filter probe: the only kind whose counting read is
// projected (with several, the lookups bind each flagged base to its operand by the whole base text).
func (c *unwrapCheck) singleNumericProbe() bool {
	if c == nil {
		return false
	}
	n := 0
	for _, probe := range c.probes {
		if probe.numeric {
			n++
		}
	}
	return n == 1
}

// firstStats is the first stats pipe of pipes.
func firstStats(pipes []logsql.Pipe) (logsql.PipeStats, bool) {
	for _, p := range pipes {
		if st, ok := p.(logsql.PipeStats); ok {
			return st, true
		}
	}
	return logsql.PipeStats{}, false
}

// reset empties the memo: every map when lowered, the decisions only (not the lowering's reads) otherwise. Tests and
// benchmarks use it.
func (m *projectionMemo) reset(lowered bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if lowered {
		m.lowered = make(map[string]lower.Read, numericProjectionMemoMax)
	}
	m.reads = make(map[string]memoRead, numericProjectionMemoMax)
	m.trees = make(map[string]*baseTree, numericProjectionMemoMax)
	m.countings = make(map[string]projectedCounting, numericProjectionMemoMax)
}
