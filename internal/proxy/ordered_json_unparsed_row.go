package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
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
// and sends the same requests every time. The lookup's row is any row of the
// window; when the error would name a row after the first step's window, the
// row evaluator asks for a row of that window, or else the earliest row up to
// the found one (Loki names a series of its first failing step), and
// remembers it in the found row's place.

// unparsedLineRowMaxBytes bounds a remembered row; a longer one is read again
// when needed.
const unparsedLineRowMaxBytes = 64 << 10

// unparsedLineRow is a remembered row: its _time in Unix nanoseconds, the
// window [From, To] it was looked up in, the row as VictoriaLogs returned it,
// and E, whether it is the earliest row of the lookup in that window (a row
// remembered without E is any row of it). timed (not remembered) reports
// whether T was read from the row.
type unparsedLineRow struct {
	T     int64           `json:"t"`
	From  int64           `json:"f"`
	To    int64           `json:"u"`
	Row   json.RawMessage `json:"r"`
	E     bool            `json:"e,omitempty"`
	timed bool
}

// unparsedLineQuery reads the lines of a base query that do not open with a
// brace through the pipe that ends it, in one concatenation.
func unparsedLineQuery(base, pipe string) string {
	return base + " | filter -" + jsonObjectStartFilter + " " + pipe
}

// unparsedLineLookup is the lookup text for a base query: a line of the base
// that does not open with a brace (any one: VictoriaLogs' `limit 1` returns
// the first row it reaches, not the earliest).
func unparsedLineLookup(base string) string {
	return unparsedLineQuery(base, "| limit 1")
}

// earliestUnparsedLineLookup is the lookup text for the earliest such line.
func earliestUnparsedLineLookup(base string) string {
	return unparsedLineQuery(base, logsql.PipeFirst{N: 1, By: []string{"_time"}}.String())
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
	r, ok := p.cachedUnparsedLineRowOf(ctx, lookup, from, to, exact)
	return r.Row, ok
}

func (p *Proxy) cachedUnparsedLineRowOf(ctx context.Context, lookup string, from, to time.Time, exact bool) (unparsedLineRow, bool) {
	if p.cache == nil {
		return unparsedLineRow{}, false
	}
	raw, ok := p.cacheGet(ctx, p.cache, p.unparsedLineRowKey(ctx, lookup))
	if !ok {
		return unparsedLineRow{}, false
	}
	var r unparsedLineRow
	if json.Unmarshal(raw, &r) != nil || len(r.Row) == 0 || r.T < from.UnixNano() || r.T > to.UnixNano() {
		return unparsedLineRow{}, false
	}
	if exact && (r.From != from.UnixNano() || r.To != to.UnixNano()) {
		return unparsedLineRow{}, false
	}
	r.timed = true
	return r, true
}

// readUnparsedLineRow asks VictoriaLogs for one row of lookup in [from, to]
// and remembers it; nil when the window holds none.
func (p *Proxy) readUnparsedLineRow(ctx context.Context, lookup string, from, to time.Time) ([]byte, error) {
	r, err := p.askUnparsedLineRow(ctx, lookup, lookup, from, to, to, false)
	return r.Row, err
}

// askUnparsedLineRow sends text over [from, through] and remembers the row it
// returns as lookup's row of the window [from, to], earliest or not.
func (p *Proxy) askUnparsedLineRow(ctx context.Context, lookup, text string, from, to, through time.Time, earliest bool) (unparsedLineRow, error) {
	// Loki's window is left-open, right-closed; VictoriaLogs' end is exclusive.
	params := url.Values{"query": {text}, "start": {from.UTC().Format(time.RFC3339Nano)}, "end": {through.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano)}}
	if f := p.placeholderRiskFilter(); f != "" {
		params.Set("extra_filters", f)
	}
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return unparsedLineRow{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return unparsedLineRow{}, p.redactedBackendStatusError("backend returned", resp.StatusCode, body)
	}
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64<<10), 8<<20)
	if !scanner.Scan() {
		return unparsedLineRow{}, scanner.Err()
	}
	row := append([]byte(nil), scanner.Bytes()...)
	if len(row) == 0 {
		return unparsedLineRow{}, nil
	}
	var fields struct {
		Time string `json:"_time"`
	}
	if err := json.Unmarshal(row, &fields); err != nil {
		return unparsedLineRow{}, fmt.Errorf("invalid backend metric row: %w", err)
	}
	r := unparsedLineRow{From: from.UnixNano(), To: to.UnixNano(), Row: row, E: earliest}
	ts, err := time.Parse(time.RFC3339Nano, fields.Time)
	if err != nil {
		return r, nil
	}
	r.T, r.timed = ts.UnixNano(), true
	if p.cache != nil && p.parseRiskProbeCacheTTL > 0 && len(row) <= unparsedLineRowMaxBytes {
		if raw, err := json.Marshal(r); err == nil {
			p.cache.SetLocalOnlyWithTTL(p.unparsedLineRowKey(ctx, lookup), raw, p.parseRiskProbeCacheTTL)
		}
	}
	return r, nil
}

// unparsedLineRowFor returns the row of lookup over [from, to]: the one
// remembered from exactly this lookup, or one VictoriaLogs returns (no row
// when the window holds none).
func (p *Proxy) unparsedLineRowFor(ctx context.Context, lookup string, from, to time.Time) (unparsedLineRow, error) {
	if r, ok := p.cachedUnparsedLineRowOf(ctx, lookup, from, to, true); ok {
		return r, nil
	}
	return p.askUnparsedLineRow(ctx, lookup, lookup, from, to, to, false)
}

// firstStepUnparsedLineRow returns a row of the base query's lookup in the
// window of the first step that holds one, given found, a row of it in [from,
// to] after the first step's window (from, first]: a row of that window when
// there is one (a `limit 1` lookup that stops at the first row it reaches:
// lines a parser rejects are usually dense), otherwise the earliest row up to
// found's time, the only part where it can lie (`first 1 by (_time)`, which
// reads every such row of that part). Either is remembered as the lookup's row
// of [from, to], the earliest marked E, so a repeat of the request reuses it.
func (p *Proxy) firstStepUnparsedLineRow(ctx context.Context, base string, from, first, to time.Time, found unparsedLineRow) ([]byte, error) {
	lookup := unparsedLineLookup(base)
	r, err := p.askUnparsedLineRow(ctx, lookup, lookup, from, to, first, false)
	if err != nil || r.Row != nil {
		return r.Row, err
	}
	through := to
	if found.timed && found.T < to.UnixNano() {
		through = time.Unix(0, found.T)
	}
	r, err = p.askUnparsedLineRow(ctx, lookup, earliestUnparsedLineLookup(base), from, to, through, true)
	return r.Row, err
}
