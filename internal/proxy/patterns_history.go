package proxy

import (
	"context"
	"encoding/json"
	"net/http"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// addPatternHistory counts the lines of the scope's range (the part of a request before the pattern state's
// samples) onto entries, the patterns the state answered, so a long range's chart covers the whole range with
// Loki's patterns: VictoriaLogs counts the range's groups per step a window at a time (patternWindowInputsCached,
// settled windows cached and shared with peers), and each group's counts go to the most specific pattern of its
// level its line matches as Drilldown's pattern filter (|>) matches it. A group no pattern matches is not counted:
// the patterns are the state's. When VictoriaLogs fails, entries are returned as they are.
func (p *Proxy) addPatternHistory(r *http.Request, scope patternQueryScope, entries []patternResultEntry) []patternResultEntry {
	if len(entries) == 0 || scope.startNs >= scope.endNs {
		return entries
	}
	inputs, ok := p.patternHistoryInputs(r, scope)
	if !ok {
		p.observeInternalOperation(r.Context(), "patterns_history", "error", 0)
		return entries
	}

	// The patterns of each level, most specific first: the most literal text, then the most lines.
	type candidate struct {
		at      int
		pattern string
	}
	byLevel := map[string][]candidate{}
	for i, e := range entries {
		byLevel[e.Level] = append(byLevel[e.Level], candidate{i, e.Pattern})
	}
	for _, list := range byLevel {
		sort.SliceStable(list, func(i, j int) bool {
			return len(strings.ReplaceAll(list[i].pattern, patternVarPlaceholder, "")) > len(strings.ReplaceAll(list[j].pattern, patternVarPlaceholder, ""))
		})
	}
	matched := map[string]int{} // group key → entry, -1 when none matches
	match := func(key, level, line string) int {
		if at, ok := matched[key]; ok {
			return at
		}
		at := -1
		for _, c := range byLevel[level] {
			if patternMatchesLine(c.pattern, line) {
				at = c.at
				break
			}
		}
		matched[key] = at
		return at
	}
	added := make([]map[int64]int, len(entries))
	for _, w := range inputs {
		groupOf := make(map[string]int, len(w.Groups))
		for _, g := range w.Groups {
			groupOf[g.Key] = match(g.Key, g.Level, g.Lo)
		}
		for _, row := range w.Timeline {
			if row.Group < 0 || row.Group >= len(w.Keys) {
				continue
			}
			at, ok := groupOf[w.Keys[row.Group]]
			if !ok || at < 0 {
				continue
			}
			if added[at] == nil {
				added[at] = map[int64]int{}
			}
			added[at][row.Bucket] += row.Count
		}
	}
	for i, extra := range added {
		if len(extra) == 0 {
			continue
		}
		samples := make(map[int64]int, len(entries[i].Samples)+len(extra))
		for _, s := range entries[i].Samples {
			if len(s) < 2 {
				continue
			}
			at, okAt := numberToInt64(s[0])
			n, okN := numberToInt(s[1])
			if okAt && okN {
				samples[at] += n
			}
		}
		for at, n := range extra {
			samples[at] += n
		}
		times := make([]int64, 0, len(samples))
		for at := range samples {
			times = append(times, at)
		}
		sort.Slice(times, func(a, b int) bool { return times[a] < times[b] })
		out := make([][]interface{}, len(times))
		for j, at := range times {
			out[j] = []interface{}{at, samples[at]}
		}
		entries[i].Samples = out
	}
	p.observeInternalOperation(r.Context(), "patterns_history", "counted", 0)
	return entries
}

// patternHistoryRanges are the ranges whose history the holder of a selector's state counts ahead, Logs
// Drilldown's longer time pickers: Drilldown asks /patterns without a step, so a range's step follows from its
// length (patternCountsStep) and the windows counted ahead are the ones its request reads.
var patternHistoryRanges = []time.Duration{6 * time.Hour, 12 * time.Hour, 24 * time.Hour}

// patternHistoryPrewarmEvery is how often at most the holder counts a selector's history ahead: a settled window
// is added every hour, the others are cached.
const patternHistoryPrewarmEvery = 30 * time.Minute

// prewarmPatternHistory counts, in the background, the history of patternHistoryRanges before the state's samples
// (retainFromNs), so the first request for such a range reads only the window its start cuts. One runs at a time;
// it reads with the request's identity, outlives it and stops with the store.
func (p *Proxy) prewarmPatternHistory(r *http.Request, filter logsql.FilterExpr, now time.Time, retainFromNs int64) {
	store := p.patternState
	select {
	case store.prewarms <- struct{}{}:
	default:
		return
	}
	ctx, cancel := context.WithCancel(context.WithoutCancel(r.Context()))
	stop := context.AfterFunc(store.ctx, cancel)
	req := r.Clone(ctx)
	store.wg.Add(1)
	go func() {
		defer store.wg.Done()
		defer func() { <-store.prewarms }()
		defer stop()
		defer cancel()
		for _, span := range patternHistoryRanges {
			startNs := now.Add(-span).UnixNano()
			if startNs >= retainFromNs || ctx.Err() != nil {
				continue
			}
			step, _ := patternCountsStep(startNs, now.UnixNano(), "")
			if _, ok := p.patternHistoryInputsWith(req, patternQueryScope{filter: filter, startNs: startNs, endNs: retainFromNs, step: step}, 1); !ok {
				p.observeInternalOperation(ctx, "patterns_history", "prewarm_failed", 0)
				return
			}
		}
		p.observeInternalOperation(ctx, "patterns_history", "prewarmed", 0)
	}()
}

// patternHistoryInputs is the counted inputs of the history's windows: the settled ones from the cache (memory,
// disk, the peers), and each one missing counted from VictoriaLogs on its own (a groups and a timeline query, as the
// counts flow counts a window: countPatternWindow) and cached, so later requests, and the counts flow, reuse it. A
// window's counts hold its groups and its groups' steps, so each read stays within -patterns-max-counts-rows whatever
// the range's length; read over the whole history at once, a busy selector's timeline passed the bound and the
// history was dropped. A request reads its cached windows, then its missing ones, patternHistoryParallel at a time
// (readPatternHistoryCached, countPatternHistoryWindows).
func (p *Proxy) patternHistoryInputs(r *http.Request, scope patternQueryScope) ([]patternWindowInputs, bool) {
	return p.patternHistoryInputsWith(r, scope, patternHistoryParallel())
}

// patternHistoryParallel is how many cached history windows a request reads at once: decoding a window record is
// CPU work, so one request takes at most half the processors (and no more than the counts flow's windows), leaving
// the rest to the requests of the same page and to other clients. Measured on a 24h Drilldown page at GOMAXPROCS
// 4: two at a time cut the patterns request by a third without slowing its logs panel; four or eight cut it by half
// but made the logs panel, decoding at the same time, five times slower.
func patternHistoryParallel() int {
	return min(patternCountsParallel, max(1, runtime.GOMAXPROCS(0)/2))
}

// patternHistoryInputsWith is patternHistoryInputs reading up to parallel cached windows at a time: the background
// prewarm reads one at a time, so it never takes more of the cache and the CPU than a request's own reads.
func (p *Proxy) patternHistoryInputsWith(r *http.Request, scope patternQueryScope, parallel int) ([]patternWindowInputs, bool) {
	windows := patternHistoryWindows(scope)
	inputs := make([]patternWindowInputs, len(windows))
	keys := make([]string, len(windows))
	defer func() {
		for i := range inputs {
			inputs[i] = inputs[i].from(scope.startNs)
		}
	}()
	for i, w := range windows {
		if (w.startNs != scope.startNs || len(windows) > 1) && p.queryRangeWindowTTL(w.endNs) > 0 {
			keys[i] = p.patternWindowInputsKey(r, scope.filter, scope.step, w)
		}
	}
	cached := p.readPatternHistoryCached(r.Context(), keys, inputs, parallel)
	var missing []int
	for i := range windows {
		if !cached[i] {
			missing = append(missing, i)
		}
	}
	if len(missing) == 0 {
		return inputs, true
	}
	if r.Context().Err() != nil {
		// Cancelled: the windows not read are not read from VictoriaLogs either.
		return nil, false
	}
	if !p.countPatternHistoryWindows(r.Context(), scope, windows, missing, inputs, keys, parallel) {
		return nil, false
	}
	p.observeInternalOperation(r.Context(), "patterns_history", "read", 0)
	return inputs, true
}

// countPatternHistoryWindows counts the missing windows (indexes into windows) from VictoriaLogs, up to parallel at a
// time, each into its own inputs and cached under its key: the counts of a step that crosses a window's edge are the
// windows' counts of their own lines, which add up to the step's. A window another reader of this proxy cached since
// the lookup is read from the cache. The first failure stops the windows not started yet, and the history is not
// answered.
func (p *Proxy) countPatternHistoryWindows(ctx context.Context, scope patternQueryScope, windows []queryRangeWindow, missing []int, inputs []patternWindowInputs, keys []string, parallel int) bool {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var failed atomic.Bool
	sem := make(chan struct{}, max(1, parallel))
	var wg sync.WaitGroup
reads:
	for _, i := range missing {
		select {
		case <-ctx.Done():
			break reads
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if keys[i] != "" {
				// Counted meanwhile by another reader of this proxy (a request, or the prewarm, which reads one
				// window at a time): not counted again. Memory and disk only: the lookup just asked the peers.
				if cached, ok := p.cache.GetLocal(keys[i]); ok && json.Unmarshal(cached, &inputs[i]) == nil {
					return
				}
			}
			counted, ok := p.countPatternWindow(ctx, scope.filter, scope.step, windows[i], keys[i])
			if !ok {
				failed.Store(true)
				cancel()
				return
			}
			inputs[i] = counted
		}()
	}
	wg.Wait()
	return !failed.Load() && ctx.Err() == nil
}

// patternHistoryWindows is the windows of the history's range. The window the range's start cuts is counted whole,
// from its aligned start, and cached as the others are, so a refresh, whose start has moved, reads it from the
// cache too: its steps that start before the range are left out of the answer (as Loki answers only the steps
// inside the range).
func patternHistoryWindows(scope patternQueryScope) []queryRangeWindow {
	windows := patternCountsWindows(scope.startNs, scope.endNs)
	size := int64(0)
	for _, w := range windows {
		size = max(size, w.endNs-w.startNs+1)
	}
	for i, w := range windows {
		if w.startNs == scope.startNs && len(windows) > 1 && w.endNs+1-size < w.startNs {
			windows[i].startNs = w.endNs + 1 - size
		}
	}
	return windows
}

// readPatternHistoryCached reads the windows that have a key from the cache (memory, disk, the peers) into inputs,
// up to parallel at a time, and reports which it read: a window record is a few megabytes of JSON, so its decoding,
// not its read, is most of a long range's time when windows are read one after another. Each read writes only its
// own window. A window whose turn comes after ctx is done is not read.
func (p *Proxy) readPatternHistoryCached(ctx context.Context, keys []string, inputs []patternWindowInputs, parallel int) []bool {
	cached := make([]bool, len(keys))
	read := func(i int) {
		lookup := time.Now()
		if value, ok := p.cacheGet(ctx, p.cache, keys[i]); ok && json.Unmarshal(value, &inputs[i]) == nil {
			p.observeInternalOperation(ctx, "patterns_window_cache", "hit", time.Since(lookup))
			cached[i] = true
			return
		}
		p.observeInternalOperation(ctx, "patterns_window_cache", "miss", time.Since(lookup))
	}
	sem := make(chan struct{}, max(1, parallel))
	var wg sync.WaitGroup
reads:
	for i, key := range keys {
		if key == "" {
			continue
		}
		if ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
			break reads
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			read(i)
		}()
	}
	wg.Wait()
	return cached
}

// from is the window's inputs with the steps that start before startNs left out; the inputs are not changed.
func (w patternWindowInputs) from(startNs int64) patternWindowInputs {
	keep := w.Timeline[:0:0]
	for _, row := range w.Timeline {
		if row.Bucket*int64(time.Second) >= startNs {
			keep = append(keep, row)
		}
	}
	if len(keep) == len(w.Timeline) {
		return w
	}
	w.Timeline = keep
	return w
}

// patternMatchesLine reports whether a pattern matches a line as Loki's pattern line filter (|>) does, the filter
// Logs Drilldown adds when a pattern is included: each literal is found at its first occurrence after the text
// before it (a leading literal anywhere in the line), each variable holds at least one character, and a pattern
// that ends on a literal ends the line there.
func patternMatchesLine(pattern, line string) bool {
	pos, variable := 0, false
	for pattern != "" {
		if strings.HasPrefix(pattern, patternVarPlaceholder) {
			variable = true
			pattern = pattern[len(patternVarPlaceholder):]
			continue
		}
		next := strings.Index(pattern, patternVarPlaceholder)
		if next < 0 {
			next = len(pattern)
		}
		literal := pattern[:next]
		pattern = pattern[next:]
		i := strings.Index(line[pos:], literal)
		if i < 0 || variable && i == 0 {
			return false
		}
		pos += i + len(literal)
		variable = false
	}
	if variable {
		return pos < len(line)
	}
	return pos == len(line)
}
