package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"
)

// A `| json` metric whose evaluated window holds a line that does not open
// with a brace is answered by the row evaluator: Loki's parser rejects that
// line, and the evaluator answers Loki's pipeline error for it or evaluates
// the rows. The strict split looks such a line up before it trusts its stats
// buckets (jsonUnparsedLineRisk), and the row evaluator looks it up again to
// build the error (unparsedLinePipelineError). A row VictoriaLogs returned for
// that lookup stays in the window it was found in (rows are append-only), so
// it is remembered per tenant and lookup text, local to the replica, for the
// parse-risk probe TTL, with the window it was looked up in. The row
// evaluator builds Loki's error from the row of exactly its own lookup, so it
// reuses a row only when the window is the same (the risk check's lookup of
// that request) instead of asking the question again; another window may
// hold another first row, and the error names the row's series. A later
// request whose window merely holds the row's timestamp (a refresh, the next
// step) is known to hold a rejected line, so the strict split skips the
// speculative stats query and the checks it would start beside the lookup,
// and sends the same requests every time.

// unparsedLineRowMaxBytes bounds a remembered row; a longer one is read again
// when needed.
const unparsedLineRowMaxBytes = 64 << 10

// unparsedLineRow is a remembered row: its _time in Unix nanoseconds, the
// window [From, To] it was looked up in and the row as VictoriaLogs returned
// it.
type unparsedLineRow struct {
	T    int64           `json:"t"`
	From int64           `json:"f"`
	To   int64           `json:"u"`
	Row  json.RawMessage `json:"r"`
}

// unparsedLineLookup is the lookup text for a base query: the first line of
// the base that does not open with a brace.
func unparsedLineLookup(base string) string {
	return base + " | filter -" + jsonObjectStartFilter + " | limit 1"
}

// unparsedLineWindow is the part of [start-window, end] a range query
// evaluates: (start-window, last], last the final evaluation time on the
// step grid, as the bounds [from, to].
func unparsedLineWindow(start, end time.Time, step, window time.Duration) (from, to time.Time) {
	last := start.Add(end.Sub(start) / step * step)
	return start.Add(-window).Add(time.Nanosecond), last
}

func (p *Proxy) unparsedLineRowKey(ctx context.Context, lookup string) string {
	return p.windowProbeKey(ctx, "json-unparsed-row:v1:"+getOrgID(ctx)+":"+lookup)
}

// cachedUnparsedLineRow returns a remembered row of lookup whose time lies in
// [from, to]; with exact, only one looked up over exactly [from, to].
func (p *Proxy) cachedUnparsedLineRow(ctx context.Context, lookup string, from, to time.Time, exact bool) ([]byte, bool) {
	if p.cache == nil {
		return nil, false
	}
	raw, ok := p.cacheGet(ctx, p.cache, p.unparsedLineRowKey(ctx, lookup))
	if !ok {
		return nil, false
	}
	var r unparsedLineRow
	if json.Unmarshal(raw, &r) != nil || len(r.Row) == 0 || r.T < from.UnixNano() || r.T > to.UnixNano() {
		return nil, false
	}
	if exact && (r.From != from.UnixNano() || r.To != to.UnixNano()) {
		return nil, false
	}
	return r.Row, true
}

// readUnparsedLineRow asks VictoriaLogs for one row of lookup in [from, to]
// and remembers it; nil when the window holds none.
func (p *Proxy) readUnparsedLineRow(ctx context.Context, lookup string, from, to time.Time) ([]byte, error) {
	// Loki's window is left-open, right-closed; VictoriaLogs' end is exclusive.
	params := url.Values{"query": {lookup}, "start": {from.UTC().Format(time.RFC3339Nano)}, "end": {to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano)}}
	if f := p.placeholderRiskFilter(); f != "" {
		params.Set("extra_filters", f)
	}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 8<<20)
	if !scanner.Scan() {
		return nil, scanner.Err()
	}
	row := append([]byte(nil), scanner.Bytes()...)
	if len(row) == 0 {
		return nil, nil
	}
	var fields struct {
		Time string `json:"_time"`
	}
	if err := json.Unmarshal(row, &fields); err != nil {
		return nil, fmt.Errorf("invalid backend metric row: %w", err)
	}
	if ts, err := time.Parse(time.RFC3339Nano, fields.Time); err == nil && p.cache != nil && p.parseRiskProbeCacheTTL > 0 && len(row) <= unparsedLineRowMaxBytes {
		if raw, err := json.Marshal(unparsedLineRow{T: ts.UnixNano(), From: from.UnixNano(), To: to.UnixNano(), Row: row}); err == nil {
			p.cache.SetLocalOnlyWithTTL(p.unparsedLineRowKey(ctx, lookup), raw, p.parseRiskProbeCacheTTL)
		}
	}
	return row, nil
}

// unparsedLineRowFor returns the row of lookup over [from, to]: the one
// remembered from exactly this lookup, or one VictoriaLogs returns (nil when
// the window holds none).
func (p *Proxy) unparsedLineRowFor(ctx context.Context, lookup string, from, to time.Time) ([]byte, error) {
	if row, ok := p.cachedUnparsedLineRow(ctx, lookup, from, to, true); ok {
		return row, nil
	}
	return p.readUnparsedLineRow(ctx, lookup, from, to)
}

// firstStepUnparsedLineRow returns a row of lookup from the first evaluation step whose window holds one, nil when
// [from, last] holds none. Loki evaluates the steps in order and fails at the first one whose window holds a line its
// parser rejects, naming a series of that step (at random among them: quality/pipeline-error-series-chosen-at-random),
// so a line of a later step names a series Loki could not have named. The steps are start, start+step, ... last, each
// window ending at its step; from is the first window's left end, and step is not wider than the window, so a row in
// [from, start+k*step] but none in [from, start+(k-1)*step] lies in step k's window. A remembered row in the first
// window answers without a read (the risk check's row usually is one: lines a parser rejects are dense); otherwise
// [from, start+k*step] is asked for k doubling from 0, then halving between the last empty and the first found.
func (p *Proxy) firstStepUnparsedLineRow(ctx context.Context, lookup string, from, start, last time.Time, step time.Duration) ([]byte, error) {
	if row, ok := p.cachedUnparsedLineRow(ctx, lookup, from, start, false); ok {
		return row, nil
	}
	n := int64(last.Sub(start) / step)
	probe := func(k int64) ([]byte, error) {
		return p.unparsedLineRowFor(ctx, lookup, from, start.Add(time.Duration(k)*step))
	}
	row, err := probe(0)
	if err != nil || row != nil || n <= 0 {
		return row, err
	}
	lo, hi := int64(0), int64(1)
	for {
		if hi > n {
			hi = n
		}
		if row, err = probe(hi); err != nil {
			return nil, err
		}
		if row != nil {
			break
		}
		if hi == n {
			return nil, nil
		}
		lo, hi = hi, hi*2
	}
	for hi-lo > 1 {
		mid := lo + (hi-lo)/2
		found, err := probe(mid)
		if err != nil {
			return nil, err
		}
		if found != nil {
			hi, row = mid, found
		} else {
			lo = mid
		}
	}
	return row, nil
}
