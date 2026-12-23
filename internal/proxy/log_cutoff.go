package proxy

import (
	"bytes"
	"cmp"
	"context"

	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"

	"github.com/cespare/xxhash/v2"
	"github.com/grafana/jsonparser"
)

// A limited log read can stop halfway through a timestamp. Probe a few
// more rows before deciding whether the last timestamp needs its own read.
const logCutoffLookahead = 8

func logReadLimit(limit, ceiling int) int {
	if limit <= 0 || ceiling <= limit {
		return limit
	}
	return limit + min(ceiling-limit, logCutoffLookahead)
}

func storedLogRank(raw string) (uint64, bool) {
	labels := parseStreamLabels(raw)
	if len(labels) == 0 {
		return 0, false
	}
	// Loki adds the service label before indexing. VL can still have
	// only its source labels. Never mutate the shared parse cache.
	if labels["service_name"] == "" {
		labels = maps.Clone(labels)
		ensureSyntheticServiceName(labels)
	}
	names := slices.Sorted(maps.Keys(labels))
	var h xxhash.Digest
	h.Reset()
	for _, name := range names {
		_, _ = h.WriteString(name)
		_, _ = h.WriteString("\xff")
		_, _ = h.WriteString(labels[name])
		_, _ = h.WriteString("\xff")
	}
	return h.Sum64(), true
}

type cutoffEntry struct {
	row  []byte
	rank uint64
}

// Keep a complete group only. A second read must contain every candidate
// from the first and no other timestamp. Same-stream ties need ingest order.
func rankCutoff(rows, observed [][]byte, stamp string) ([]cutoffEntry, bool) {
	entries := make([]cutoffEntry, 0, len(rows))
	seen := make(map[uint64]bool, len(rows))
	for _, row := range rows {
		ts, err := jsonparser.GetString(row, "_time")
		if err != nil || ts != stamp {
			return nil, false
		}
		raw, err := jsonparser.GetString(row, "_stream")
		if err != nil {
			return nil, false
		}
		rank, ok := storedLogRank(raw)
		if !ok || seen[rank] {
			return nil, false
		}
		seen[rank] = true
		entries = append(entries, cutoffEntry{row, rank})
	}
	if len(observed) > 0 {
		candidates := make(map[string]struct{}, len(rows))
		for _, row := range rows {
			candidates[string(row)] = struct{}{}
		}
		for _, row := range observed {
			if _, ok := candidates[string(row)]; !ok {
				return nil, false
			}
			delete(candidates, string(row))
		}
	}
	slices.SortFunc(entries, func(a, b cutoffEntry) int { return cmp.Compare(a.rank, b.rank) })
	return entries, true
}

// singleRepeatedLog only handles a complete result containing copies of
// the same stored event. It never removes duplicates from a truncated page
// or infers identity from the line after pipeline processing.
func singleRepeatedLog(data []byte, query string) ([]byte, bool) {
	first, rest, found := bytes.Cut(data, []byte{'\n'})
	if !found || len(first) == 0 {
		return nil, false
	}
	for {
		row, tail, more := bytes.Cut(rest, []byte{'\n'})
		if !bytes.Equal(row, first) {
			return nil, false
		}
		if !more {
			break
		}
		rest = tail
	}
	lq, err := parsedLogQuery(query)
	if err != nil || len(lq.Pipeline) != 0 {
		return nil, false
	}
	for _, key := range []string{"_stream_id", "_stream", "_time", "_msg"} {
		value, typ, _, err := jsonparser.Get(first, key)
		if err != nil || typ != jsonparser.String || len(value) == 0 {
			return nil, false
		}
	}
	return first, true
}

// readLogCutoff relinquishes the first backend permit before another read.
// An unproven group is retried at the original limit because changing the
// size of a VL top-N read may change which equal-time rows it returns.
func (p *Proxy) readLogCutoff(ctx context.Context, first *http.Response, params url.Values, limit, probe, ceiling int, query string) (*http.Response, error) {
	body, err := p.readBufferedBackendBody(first.Body)
	first.Body.Close()
	if err != nil {
		return nil, err
	}
	finish := func(data []byte) (*http.Response, error) { first.Body = newMemoryBody(data); return first, nil }
	retry := func() (*http.Response, error) {
		original := maps.Clone(params)
		original.Set("limit", strconv.Itoa(limit))
		return p.vlPost(ctx, "/select/logsql/query", original)
	}
	trimmed := bytes.TrimSpace(body)
	count := bytes.Count(trimmed, []byte{'\n'}) + 1
	if count > 1 && count < probe {
		if original, ok := singleRepeatedLog(trimmed, query); ok {
			return finish(original)
		}
	}
	if count <= limit {
		return finish(body)
	}
	if count > probe {
		return retry()
	}
	// Walk back only the lookahead. Ordinary cutoffs need no row slice or copy.
	cut := len(trimmed)
	for i := count; i > limit; i-- {
		cut = bytes.LastIndexByte(trimmed[:cut], '\n')
	}
	last := bytes.LastIndexByte(trimmed[:cut], '\n') + 1
	stamp, err := jsonparser.GetString(trimmed[last:cut], "_time")
	if err != nil {
		return retry()
	}
	nextStamp, err := jsonparser.GetString(trimmed[cut+1:], "_time")
	if err != nil {
		return retry()
	}
	if nextStamp != stamp {
		return finish(trimmed[:cut])
	}
	rows := bytes.Split(trimmed, []byte{'\n'})
	same := func(i int) bool { s, e := jsonparser.GetString(rows[i], "_time"); return e == nil && s == stamp }
	start, end := limit-1, limit+1
	for start > 0 && same(start-1) {
		start--
	}
	for end < len(rows) && same(end) {
		end++
	}
	group := rows[start:end]
	var observed [][]byte
	if end == len(rows) && len(rows) >= probe {
		at, e := time.Parse(time.RFC3339Nano, stamp)
		if e != nil {
			return retry()
		}
		next := maps.Clone(params)
		next.Set("start", at.UTC().Format(vlNanoTimeLayout))
		next.Set("end", at.Add(time.Nanosecond).UTC().Format(vlNanoTimeLayout))
		next.Set("limit", strconv.Itoa(ceiling))
		resp, e := p.vlPost(ctx, "/select/logsql/query", next)
		if e != nil {
			return nil, e
		}

		if resp.StatusCode != http.StatusOK {
			return resp, nil
		}
		data, e := p.readBufferedBackendBody(resp.Body)
		resp.Body.Close()
		if e != nil {
			return nil, e
		}
		observed = group
		group = bytes.Split(bytes.TrimSpace(data), []byte{'\n'})
		if len(group) >= ceiling {
			return retry()
		}
	}
	ranked, ok := rankCutoff(group, observed, stamp)
	if !ok || len(ranked) < limit-start {
		return retry()
	}
	for i := start; i < limit; i++ {
		rows[i] = ranked[i-start].row
	}
	return finish(bytes.Join(rows[:limit], []byte{'\n'}))
}

// A drop may merge distinct stored streams into one result. Preserve their
// selection order inside each timestamp. Never compare across timestamps.
func orderLogTies(values []any, sources []string) {
	stamp := func(i int) string { return values[i].([]any)[0].(string) }
	for start := 0; start < len(values); {
		end := start + 1
		for end < len(values) && stamp(end) == stamp(start) {
			end++
		}
		if end-start > 1 {
			group := values[start:end]
			if len(sources) != len(values) || !orderStoredGroup(group, sources[start:end]) {
				slices.SortStableFunc(group, func(a, b any) int { return cmp.Compare(a.([]any)[1].(string), b.([]any)[1].(string)) })
			}
		}
		start = end
	}
}

func orderStoredGroup(group []any, sources []string) bool {
	type item struct {
		value any
		rank  uint64
	}
	items := make([]item, len(group))
	seen := make(map[uint64]bool, len(group))
	for i, raw := range sources {
		rank, ok := storedLogRank(raw)
		if !ok || seen[rank] {
			return false
		}
		seen[rank] = true
		items[i] = item{group[i], rank}
	}
	slices.SortFunc(items, func(a, b item) int { return cmp.Compare(a.rank, b.rank) })
	for i, v := range items {
		group[i] = v.value
	}
	return true
}
