package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// addPatternHistory counts the lines of the scope's range (the part of a request before the pattern state's
// samples) onto entries, the patterns the state answered, so a long range's chart covers the whole range with
// Loki's patterns: VictoriaLogs counts the range's groups per step a window at a time (patternWindowInputsCached,
// settled windows cached and shared with peers), and each group's counts go to the most specific pattern of its
// level its line matches as Drilldown's pattern filter (|>) matches it. A group no pattern matches is not counted:
// the patterns are the state's. Missing history must not turn a retention-only result into a full-range answer.
func (p *Proxy) addPatternHistory(r *http.Request, scope patternQueryScope, entries []patternResultEntry) ([]patternResultEntry, error) {
	if len(entries) == 0 || scope.startNs >= scope.endNs {
		return entries, nil
	}
	inputs, err := p.patternHistoryInputs(r, scope)
	if err != nil {
		p.observeInternalOperation(r.Context(), "patterns_history", "error", 0)
		return nil, err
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
	if step := int64(scope.step / time.Second); step > 0 {
		for i := range entries {
			entries[i].Samples = fillPatternSteps(entries[i].Samples, step)
		}
	}
	p.observeInternalOperation(r.Context(), "patterns_history", "counted", 0)
	return entries, nil
}

// patternHistoryRanges are the ranges whose history the holder of a selector's state counts ahead, Logs
// Drilldown's longer time pickers: Drilldown asks /patterns without a step, so a range's step follows from its
// length (patternCountsStep) and the windows counted ahead are the ones its request reads. The 24h range is
// counted first: it is the longest history, so the range whose first request would read the most is warm first.
var patternHistoryRanges = []time.Duration{24 * time.Hour, 12 * time.Hour, 6 * time.Hour}

// patternHistoryEndNs is where a full-range answer's counted history ends: an hour after the state's part
// begins, because Loki's pruning takes a chunk whole and the state holds none of a pruned chunk's samples that lie
// in that first hour.
func patternHistoryEndNs(stateFromNs int64, chunkSpan time.Duration) int64 {
	return stateFromNs + int64(chunkSpan)
}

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
			endNs := patternHistoryEndNs(retainFromNs, p.patternsModel.chunkSpan())
			if startNs >= endNs || ctx.Err() != nil {
				continue
			}
			step, _ := patternCountsStep(startNs, now.UnixNano(), "")
			if _, err := p.patternHistoryInputsWith(req, patternQueryScope{filter: filter, startNs: startNs, endNs: endNs, step: step}, 1); err != nil {
				p.observeInternalOperation(ctx, "patterns_history", "prewarm_failed", 0)
				return
			}
		}
		p.observeInternalOperation(ctx, "patterns_history", "prewarmed", 0)
	}()
}

// patternHistoryInputs is the counted inputs of the history's windows: the settled ones from the cache (memory,
// disk, the peers), and those missing counted together in one VictoriaLogs read (a groups and a timeline query)
// over their span, split into windows and cached, so a range's first request reads VictoriaLogs twice whatever
// its length and later ones reuse the windows. A span whose rows pass -patterns-max-counts-rows is read in chunks
// of windows that fit (readPatternHistoryChunks). The window the range's moving start cuts is not cached. A request
// reads its cached windows patternHistoryParallel at a time (readPatternHistoryCached).
func (p *Proxy) patternHistoryInputs(r *http.Request, scope patternQueryScope) ([]patternWindowInputs, error) {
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
func (p *Proxy) patternHistoryInputsWith(r *http.Request, scope patternQueryScope, parallel int) ([]patternWindowInputs, error) {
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
			keys[i] = p.patternHistoryWindowKey(r, scope.filter, scope.step, w)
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
		return inputs, nil
	}
	if r.Context().Err() != nil {
		// Cancelled: the windows not read are not read from VictoriaLogs either.
		return nil, r.Context().Err()
	}
	// Each run of adjacent missing windows is read once over its span: a step that starts before the run counts,
	// in this read, only the lines inside it, which belong to the run's first window; a run never covers a cached
	// window, whose lines its own read counted.
	sort.Slice(missing, func(a, b int) bool { return windows[missing[a]].startNs < windows[missing[b]].startNs })
	for len(missing) > 0 {
		run := 1
		// Windows are inclusive of their end (the next starts a nanosecond later) or end where the next starts.
		for run < len(missing) && windows[missing[run]].startNs-windows[missing[run-1]].endNs <= 1 {
			run++
		}
		if err := p.readPatternHistoryChunks(r, scope, windows, missing[:run], inputs, keys); err != nil {
			return nil, err
		}
		missing = missing[run:]
	}
	p.observeInternalOperation(r.Context(), "patterns_history", "read", 0)
	return inputs, nil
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

// patternHistoryWindowKey names a history window's counted inputs in the cache. They are the history's own: each
// step is counted whole in the window it starts in (readPatternHistoryRun), where the counts flow counts a window
// over its own lines (patternWindowInputsKey), and windows of the two forms must not be read together.
func (p *Proxy) patternHistoryWindowKey(r *http.Request, filter logsql.FilterExpr, step time.Duration, w queryRangeWindow) string {
	stepParam := strconv.FormatInt(int64(step/time.Second), 10) + "s"
	return p.patternWindowCacheKey(r, "history2 "+filter.String(), stepParam, maxPatternResponseLimit, p.limits().PatternsCountsRows, w.startNs, w.endNs)
}

// patternHistoryChunkKey names, per tenant, selector and step, how many windows a history read held within
// the row and memory budgets the last time a run needed splitting.
func (p *Proxy) patternHistoryChunkKey(r *http.Request, scope patternQueryScope) string {
	stepParam := strconv.FormatInt(int64(scope.step/time.Second), 10) + "s"
	return p.patternWindowCacheKey(r, "history-chunk "+scope.filter.String(), stepParam, 0, p.limits().PatternsCountsRows, 0, 0)
}

// patternHistoryChunkTTL is how long a selector's chunk size is remembered: a busy selector's groups change slowly.
const patternHistoryChunkTTL = time.Hour

// readPatternHistoryChunks reads a run of adjacent missing windows in as few reads as -patterns-max-counts-rows
// allows: the whole run in one groups and one timeline query when its rows fit, as most selectors' do, so a history
// costs one round of VictoriaLogs calls whatever its length. A read exceeding the row or VictoriaLogs memory
// budget is halved until it fits, down to one window. Remember a successful size for the selector and step so
// the prewarm and later requests can use it directly.
func (p *Proxy) readPatternHistoryChunks(r *http.Request, scope patternQueryScope, windows []queryRangeWindow, run []int, inputs []patternWindowInputs, keys []string) error {
	chunkKey := p.patternHistoryChunkKey(r, scope)
	size := len(run)
	if v, ok := p.cacheGet(r.Context(), p.cache, chunkKey); ok {
		if n, err := strconv.Atoi(string(v)); err == nil && n > 0 && n < size {
			size = n
		}
	}
	rememberSize := false
	for len(run) > 0 {
		n := min(size, len(run))
		err := p.readPatternHistoryRun(r, scope, windows, run[:n], inputs, keys)
		if err != nil && n > 1 && r.Context().Err() == nil && (errors.Is(err, errPatternCountsRows) || isVLMemoryLimit(err)) {
			size = (n + 1) / 2
			rememberSize = true
			p.observeInternalOperation(r.Context(), "patterns_history", "split", 0)
			continue
		}
		if err != nil {
			return err
		}
		if rememberSize {
			// A global budget may be exhausted even at one window. Publish
			// a smaller size only after a complete read at that size.
			p.cache.SetWithTTL(chunkKey, []byte(strconv.Itoa(size)), patternHistoryChunkTTL)
			rememberSize = false
		}
		run = run[n:]
	}
	return nil
}

// readPatternHistoryRun reads the run of adjacent windows (indexes into windows, oldest first) in one groups and
// one timeline query, splits the counts into the windows (a step into the window it starts in, or the run's first
// window when it starts before the run) and caches the windows that have a key.
func (p *Proxy) readPatternHistoryRun(r *http.Request, scope patternQueryScope, windows []queryRangeWindow, run []int, inputs []patternWindowInputs, keys []string) error {
	// A step belongs to the window it starts in, whole: the read starts at the run's first step and ends where its
	// last step does (the history's end at most), so a step that crosses into the next window is counted here in
	// full and the next window's read, starting at its own first step, does not count it again.
	step := int64(scope.step)
	// The first sample of a step starts at or after its boundary. Align
	// both ends to those samples, or a split would cut a 10 s sample in
	// two and assign part of it to the next cached window.
	from := patternSamplesEndNs(ceilToStep(windows[run[0]].startNs, step))
	to := patternSamplesEndNs(ceilToStep(windows[run[len(run)-1]].endNs+1, step))
	if to > scope.endNs {
		to = scope.endNs
	}
	if from >= to {
		return nil
	}
	all, err := p.countPatternWindowInputs(r.Context(), scope.filter, scope.step, from, to)
	if err != nil {
		return err
	}
	groupOf := make(map[string]patternGroupInput, len(all.Groups))
	for _, g := range all.Groups {
		groupOf[g.Key] = g
	}
	parts := make([]patternWindowInputs, len(run))
	index := make([]map[int]int, len(run))
	for k := range index {
		index[k] = map[int]int{}
	}
	for _, row := range all.Timeline {
		if row.Group < 0 || row.Group >= len(all.Keys) {
			continue
		}
		at := row.Bucket * int64(time.Second)
		k := 0
		for k+1 < len(run) && at >= windows[run[k+1]].startNs {
			k++
		}
		local, seen := index[k][row.Group]
		if !seen {
			local = len(parts[k].Keys)
			index[k][row.Group] = local
			key := all.Keys[row.Group]
			parts[k].Keys = append(parts[k].Keys, key)
			if g, ok := groupOf[key]; ok {
				parts[k].Groups = append(parts[k].Groups, g)
			}
		}
		parts[k].Timeline = append(parts[k].Timeline, patternTimelineInput{Group: local, Bucket: row.Bucket, Count: row.Count})
	}
	for k, i := range run {
		inputs[i] = parts[k]
		if keys[i] != "" {
			if encoded, err := json.Marshal(parts[k]); err == nil {
				p.cache.SetWithTTL(keys[i], encoded, p.queryRangeWindowTTL(windows[i].endNs))
			}
		}
	}
	return nil
}

// ceilToStep is ns rounded up to a multiple of step from the epoch.
func ceilToStep(ns, step int64) int64 {
	if step <= 0 {
		return ns
	}
	return (ns + step - 1) / step * step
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

// fillPatternSteps makes a full-range answer's samples one continuous series, as the whole range was always
// charted: the steps between two samples, where the state's chunks end and the counted history begins or where
// Loki's chunk model leaves a gap, are zero, not missing (Grafana would join the two ends with a straight line
// across them). Samples are ascending and on the step grid; the input is returned when nothing is missing.
func fillPatternSteps(samples [][]interface{}, step int64) [][]interface{} {
	var out [][]interface{}
	var prev int64
	for i, s := range samples {
		if len(s) < 2 {
			return samples
		}
		at, ok := numberToInt64(s[0])
		if !ok {
			return samples
		}
		if i > 0 && at-prev > step {
			if out == nil {
				out = append(make([][]interface{}, 0, len(samples)+int((at-prev)/step)), samples[:i]...)
			}
			for fill := prev + step; fill < at; fill += step {
				out = append(out, []interface{}{fill, 0})
			}
		}
		if out != nil {
			out = append(out, s)
		}
		prev = at
	}
	if out == nil {
		return samples
	}
	return out
}
