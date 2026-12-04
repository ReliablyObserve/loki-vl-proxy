package proxy

import (
	"context"
	"strconv"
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
// skip_empty_results` in place of `| unpack_json`, which writes every key of every line.
//
// The projection is built on a LogsQL tree, never on the outgoing text:
//   - at translation, the lowering's typed stats read of the query (lower.StatsRead), with the deletion of the
//     source error keys numericQuery writes, must print the base of the translated text byte for byte; the check
//     then holds that tree beside the base, which stays whole (the raw-row routes and the first-slice probe read it);
//   - the window phase filter of a step longer than the range (withWindowPhaseFilter) derives the tree of its base
//     with the filter's pipes at the head, again only when it prints the derived text byte for byte;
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

// numericCountingTyped are numericErrorCountingPipes as a tree: the pipes the counting read inserts before its stats.
var numericCountingTyped = []logsql.Pipe{
	logsql.PipeFormat{Template: "0", ResultField: unwrapBadField},
	logsql.PipeFormat{Template: "1", ResultField: unwrapBadField, If: numericErrorCondition},
}

// countRowsAgg is the stats function of a count's bucket read (collectRangeMetricHitsAux): it reads no field.
const countRowsAgg = "count() as c"

// noteNumericStatsTree holds, on the request's check, the typed base of the counting read of translated (the text of
// logql), when the lowering writes it; it admits translated itself with the reads of the lowering's stats pipes.
func (p *Proxy) noteNumericStatsTree(ctx context.Context, check *unwrapCheck, logql, translated string) {
	if check == nil || !p.queryPlanLowering {
		return
	}
	var probes []unwrapErrorProbe
	for _, probe := range check.probes {
		if probe.numeric {
			probes = append(probes, probe)
		}
	}
	if len(probes) != 1 {
		return
	}
	read, ok := numericProjectionMemo.read(translated, func() (numericRead, bool) {
		_, base, ok := numericFilterCountingQuery(translated)
		if !ok {
			return numericRead{}, false
		}
		tree, stats, ok := p.numericStatsTree(ctx, logql)
		if !ok {
			return numericRead{}, false
		}
		if deleted := numericDeleted(probes); len(deleted) > 0 {
			tree = withDeleteAfterUnpack(tree, deleted)
		}
		first, ok := firstStats(stats)
		if !ok || tree.String() != base {
			return numericRead{}, false
		}
		// The whole text, stats pipes included, is the tree's print: a grouping the lowering writes otherwise than the
		// translation (another label function) is never read from the tree's stats.
		whole := logsql.Query{Filter: tree.Filter, Pipes: append(append(make([]logsql.Pipe, 0, len(tree.Pipes)+len(stats)), tree.Pipes...), stats...)}
		if whole.String() != translated {
			return numericRead{}, false
		}
		reads, ok := logsql.StatsReads(nil, first)
		return numericRead{base: base, tree: tree, reads: reads}, ok
	})
	if !ok {
		return
	}
	numericProjectionMemo.storeTree(read.base, read.tree)
	check.admitStatsRead(read.base, translated, read.reads)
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

// numericRead is the typed base of a translated counting read and the fields its first stats pipe reads.
type numericRead struct {
	base  string
	tree  logsql.Query
	reads []string
}

// admitStatsRead admits text, a stats read over base whose first stats pipe reads the fields reads, for the
// projected unpack: when base has a tree and the tree's projection holds, the transport sends text's counting read
// projected. The decision is a function of text alone (base and reads are printed in it), so it is remembered for
// every request that sends the same text.
func (c *unwrapCheck) admitStatsRead(base, text string, reads []string) {
	if !c.singleNumericProbe() {
		return
	}
	if _, known := numericProjectionMemo.counting(text); known {
		return
	}
	tree, derived, ok := numericProjectionMemo.treeOf(base)
	if !ok {
		return
	}
	read := logsql.Query{Filter: tree.Filter, Pipes: append(append(make([]logsql.Pipe, 0, len(tree.Pipes)+len(numericCountingTyped)), tree.Pipes...), numericCountingTyped...)}
	var e projectedCounting
	if narrowed, ok := logsql.ProjectUnpack(read, reads); ok {
		if rewritten, whole, ok := numericFilterCountingQuery(text); ok && whole == base {
			projected := logsql.Query{Filter: narrowed.Filter, Pipes: narrowed.Pipes[:len(tree.Pipes)]}.String()
			e = projectedCounting{text: projected + rewritten[len(whole):], base: len(projected), ok: true}
		}
	}
	numericProjectionMemo.storeCounting(text, e, derived)
}

// deriveStatsTree holds the tree of derived, base with the window phase filter at the head of its pipes
// (withWindowPhaseFilter), when base has a tree and the derived tree prints derived byte for byte (a filter written
// after the derived detected_level chain does not).
func (c *unwrapCheck) deriveStatsTree(base, derived string, start time.Time, step, window time.Duration) {
	if !c.singleNumericProbe() {
		return
	}
	if _, _, known := numericProjectionMemo.treeOf(derived); known {
		return
	}
	tree, ok := numericProjectionMemo.tree(base)
	if !ok {
		return
	}
	anchor, lower, upper := windowPhaseBounds(start, step, window)
	phase := []logsql.Pipe{
		logsql.PipeMath{Expr: "((_time - " + strconv.FormatInt(anchor, 10) + ") % " + strconv.FormatInt(int64(step), 10) + ")", Alias: windowPhaseField},
		logsql.PipeFilter{Expr: logsql.AllOf{
			logsql.FieldFilter{Field: windowPhaseField, Op: logsql.FieldOpGT, Value: strconv.FormatInt(lower, 10)},
			logsql.FieldFilter{Field: windowPhaseField, Op: logsql.FieldOpLTE, Value: strconv.FormatInt(upper, 10)},
		}},
	}
	t := logsql.Query{Filter: tree.Filter, Pipes: append(append(make([]logsql.Pipe, 0, len(phase)+len(tree.Pipes)), phase...), tree.Pipes...)}
	if t.String() == derived {
		numericProjectionMemo.storeDerivedTree(derived, t)
	}
}

// numericProjectionMemo remembers, for the whole process, what is built from a text: the tree of a translated read,
// the tree of a base, and the projected counting read of an admitted stats read. Each is a function of the text
// alone (a tree is kept only when it prints that text), so every request and tenant reuses it. Each map holds at
// most numericProjectionMemoMax entries; a full map is emptied and fills again, so the texts in use now are the ones
// remembered.
//
// The window phase of a step longer than the range writes the request's start into the text: its trees and countings
// are kept in maps of their own, so requests whose start is not on the step's grid, each a new text, never empty the
// maps of the texts that repeat.
var numericProjectionMemo = projectionMemo{reads: map[string]memoRead{}, trees: map[string]logsql.Query{}, countings: map[string]projectedCounting{},
	derivedTrees: map[string]logsql.Query{}, derivedCountings: map[string]projectedCounting{}}

// numericProjectionMemoMax bounds each map of numericProjectionMemo.
const numericProjectionMemoMax = 1024

type projectionMemo struct {
	mu        sync.RWMutex
	reads     map[string]memoRead
	trees     map[string]logsql.Query
	countings map[string]projectedCounting
	// derivedTrees and derivedCountings are trees and countings over a window phase base (deriveStatsTree).
	derivedTrees     map[string]logsql.Query
	derivedCountings map[string]projectedCounting
}

type memoRead struct {
	read numericRead
	ok   bool
}

// projectedCounting is the projected counting read of a stats read text: text, whose first base bytes are the
// projected base; ok is false for a text whose projection does not hold.
type projectedCounting struct {
	text string
	base int
	ok   bool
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

// tree is the tree of a base text.
func (m *projectionMemo) tree(base string) (logsql.Query, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	t, ok := m.trees[base]
	return t, ok
}

func (m *projectionMemo) storeTree(base string, t logsql.Query) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.trees[base]; ok {
		return
	}
	if len(m.trees) >= numericProjectionMemoMax {
		m.trees = make(map[string]logsql.Query, numericProjectionMemoMax)
	}
	m.trees[base] = t
}

// treeOf is the tree of a base text, of a translated read or of a window phase (derived).
func (m *projectionMemo) treeOf(base string) (t logsql.Query, derived, ok bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if t, ok = m.trees[base]; ok {
		return t, false, true
	}
	t, ok = m.derivedTrees[base]
	return t, ok, ok
}

func (m *projectionMemo) storeDerivedTree(base string, t logsql.Query) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.derivedTrees) >= numericProjectionMemoMax {
		m.derivedTrees = make(map[string]logsql.Query, numericProjectionMemoMax)
	}
	m.derivedTrees[base] = t
}

// counting is the projected counting read of an admitted stats read text; known reports a text already decided.
func (m *projectionMemo) counting(text string) (projectedCounting, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if e, ok := m.countings[text]; ok {
		return e, true
	}
	e, ok := m.derivedCountings[text]
	return e, ok
}

// storeCounting remembers the counting read of text, over a window phase base when derived.
func (m *projectionMemo) storeCounting(text string, e projectedCounting, derived bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	target := &m.countings
	if derived {
		target = &m.derivedCountings
	}
	if len(*target) >= numericProjectionMemoMax {
		*target = make(map[string]projectedCounting, numericProjectionMemoMax)
	}
	(*target)[text] = e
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

// windowPhaseField is the field the window phase filter computes (appendWindowPhaseFilter).
const windowPhaseField = "__lvp_window_phase"

// firstStats is the first stats pipe of pipes.
func firstStats(pipes []logsql.Pipe) (logsql.PipeStats, bool) {
	for _, p := range pipes {
		if st, ok := p.(logsql.PipeStats); ok {
			return st, true
		}
	}
	return logsql.PipeStats{}, false
}

// withDeleteAfterUnpack is q with the deletion of names after its first json or logfmt unpack, as numericQuery
// writes it.
func withDeleteAfterUnpack(q logsql.Query, names []string) logsql.Query {
	for i, p := range q.Pipes {
		switch p.(type) {
		case logsql.PipeUnpackJSON, logsql.PipeUnpackLogfmt:
			pipes := make([]logsql.Pipe, 0, len(q.Pipes)+1)
			pipes = append(append(append(pipes, q.Pipes[:i+1]...), logsql.PipeDelete{Labels: names}), q.Pipes[i+1:]...)
			return logsql.Query{Filter: q.Filter, Pipes: pipes}
		}
	}
	return q
}
