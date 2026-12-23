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
	if len(labels) == 0 || labels["service_name"] == "" {
		return 0, false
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

// readLogCutoff relinquishes the first backend permit before another read.
// An unproven group is retried at the original limit because changing the
// size of a VL top-N read may change which equal-time rows it returns.
func (p *Proxy) readLogCutoff(ctx context.Context, first *http.Response, params url.Values, limit, probe, ceiling int) (*http.Response, error) {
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
