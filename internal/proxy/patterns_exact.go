package proxy

import (
	"context"
	"io"
	"net/http"
	"strings"
	"time"

	fj "github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// DefaultPatternsExactMaxLines is -patterns-exact-max-lines: the most lines of a request's range the proxy reads
// from VictoriaLogs to mine Loki's patterns exactly. 0 turns the exact tier off.
const (
	DefaultPatternsExactMaxLines = 200_000
)

// patternExactCountQuery counts the lines of a stream selector's filter over the range.
func patternExactCountQuery(filter logsql.FilterExpr) *logsql.Query {
	return logsql.NewQuery(filter, logsql.PipeStats{Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "c"}}})
}

// patternExactLinesQuery reads the lines of a stream selector's filter with what the miner needs of each, a stream
// after another and the lines of a stream oldest first, the order Loki's pattern ingester reads them in. Lines of a
// stream that share a time (a push's lines often do) come in their text's order: VictoriaLogs returns such ties in
// any order, and the order a stream's lines are mined in decides which cluster a line joins, so every read, rebuild
// and peer mines them alike.
func patternExactLinesQuery(filter logsql.FilterExpr) *logsql.Query {
	fields := []string{"_time", "_msg", patternExactStreamField}
	for _, field := range patternCountsLevelFields {
		if strings.Contains(field, ".") {
			field = logsql.QuoteValue(field)
		}
		fields = append(fields, field)
	}
	return logsql.NewQuery(filter,
		logsql.PipeFields{Labels: fields},
		logsql.PipeSort{By: []logsql.SortField{{Field: patternExactStreamField}, {Field: "_time"}, {Field: "_msg"}}},
	)
}

// patternExactStreamField names the stream of a line: the exact tier mines each stream apart, as Loki does.
const patternExactStreamField = "_stream_id"

// patternsFromLines answers /patterns by reading the lines of the range and mining them as Loki's pattern
// ingester does (exact tier): each stream at each level apart, oldest line first, the samples counted from the
// same lines as Loki counts them (10 s samples inside the range, summed into steps) with the steps between a
// cluster's first and last sample as 0. It reads them only when the range holds at most -patterns-exact-max-lines
// lines (one count query first).
//
// answered is false when the tier is off, the request is one it does not answer, the range holds more lines, or
// VictoriaLogs fails or answers something it cannot use (the sort of a very large range can exceed its memory): the
// caller then counts the lines, or samples them. A failed backend is never answered from. Once the lines were read,
// what they mined is the answer even if empty, as Loki's is; read is true then, and false for a range without lines
// (an answer that is not kept, as lines may be on their way).
//
// noState is set, with the range's lines when they were counted (-1 otherwise), when a peer forwarded the request
// to this proxy as the state's owner and the state cannot answer it: the caller replies so (writePatternsNoState)
// and the peer answers the request itself, so its lines are read once, by one peer.
func (p *Proxy) patternsFromLines(r *http.Request, query, startParam, endParam, stepParam string, patternLimit int) (entries []patternResultEntry, answered, read bool, noState patternsNoState) {
	noState.lines = -1
	maxLines := p.patternsExactMaxLines
	if maxLines <= 0 {
		return nil, false, false, noState
	}
	scope, ok := p.patternScope(p.labelsFor(r.Context()), query, startParam, endParam, stepParam)
	if !ok {
		return nil, false, false, noState
	}
	key := p.patternProbeKey(r, scope)
	if p.patternProbeHolds.held(key, time.Now()) {
		noState.timeout = context.DeadlineExceeded
		return nil, false, false, noState
	}
	lines := -1
	useState := true
	if p.patternState != nil {
		// One peer holds a selector's state, so every peer answers it with the same patterns.
		own := p.patternsFromOwner(r, scope)
		if own.probeTimeout {
			noState.timeout = context.DeadlineExceeded
			return nil, false, false, noState
		}
		if own.answered {
			// An empty answer from the owner is not kept as read: the owner may answer empty only because the
			// lines have not reached VictoriaLogs yet, and it says nothing about whether it read any.
			return own.entries, true, len(own.entries) > 0, noState
		}
		if own.noState {
			// The owner holds no state that answers the request: answered here from the range's own lines (or
			// counts), without a state of this peer's (a second holder would read the selector's retention again).
			useState, lines = false, own.lines
		}
	}
	if useState {
		entries, fromNs, stateLines, ok, timeout := p.patternsFromState(r, scope, maxLines, patternLimit)
		p.log.Debug("patterns state", "answered", ok, "patterns", len(entries), "lines", stateLines, "read_from", scope.readStart(), "timeout", timeout != nil)
		if timeout != nil && r.Context().Err() == nil {
			p.patternProbeHolds.remember(r.Context(), key)
			noState.timeout = timeout
			return nil, false, false, noState
		}
		if ok && (!p.patternsFullRange || len(entries) > 0 || scope.startNs >= fromNs) {
			// (With -patterns-full-range, a range the state has no pattern for, such as one before its samples or a
			// service quiet since, is mined from the range's own lines below, so its chart is not empty.)
			if p.patternsFullRange && scope.startNs < fromNs {
				// The patterns are Loki's, those with 30 lines in the state's part of the range; the part before it
				// is counted onto them.
				entries = dropPatternsBelowMinLines(entries, fromNs, scope.endNs)
				// Loki's pruning takes a chunk whole, so the state's part holds none of a pruned chunk's samples
				// that lie in its first hour; that hour is counted from VictoriaLogs with the part before it
				// (the series stays what the whole range always showed, not zero there).
				countedTo := patternHistoryEndNs(fromNs, p.patternsModel.chunkSpan())
				if countedTo > scope.endNs {
					countedTo = scope.endNs
				}
				entries = dropPatternSamplesBefore(entries, countedTo)
				history := scope
				history.endNs = countedTo
				var err error
				entries, err = p.addPatternHistory(r, history, entries)
				if err != nil {
					noState.historyErr = err
					return nil, false, false, noState
				}
			}
			return entries, true, true, noState
		}
		lines = stateLines
		if p.patternsNoStateAsked(r) {
			// The forwarding peer reads the range itself, with the count made here.
			return nil, false, false, patternsNoState{set: true, lines: lines}
		}
		if r.Context().Err() != nil {
			// The client went away while the state was read or waited for: nothing more is read for it.
			return nil, false, false, noState
		}
	}
	ctx := r.Context()
	if scope.readFromNs > scope.startNs {
		// The state counted the range's lines, but this read mines only the retention's: counted again below.
		lines = -1
	}
	if lines < 0 { // not counted by the state
		var err error
		if lines, err = p.countPatternLines(ctx, scope, scope.readStart(), patternSamplesEndNs(scope.endNs)); err != nil {
			if patternProbeDeadline(err) {
				p.patternProbeHolds.remember(ctx, key)
				noState.timeout = err
			}
			return nil, false, false, noState
		}
	}
	if lines > maxLines {
		return nil, false, false, noState
	}
	if lines == 0 {
		return nil, true, false, noState
	}
	miner, err := p.minePatternLines(ctx, scope, maxLines, lines)
	if err != nil {
		return nil, false, false, noState
	}
	return patternResultEntriesFromMaps(buildPatternResponse(miner, patternLimit)), true, true, noState
}

// patternsNoState is set when the state owner's reply to a forwarding peer is that its state cannot answer the
// request; lines is the count of the range's lines made on the way, -1 when none was.
type patternsNoState struct {
	historyErr error // the state answered but a required history window failed
	timeout    error
	set        bool
	lines      int
}

// minePatternLines reads the lines of the scope, sorted by stream and time, and mines them as they come, on
// workers when the range holds many (lines, as counted): no more than a few batches of lines are held at a time,
// so memory is that of the clusters.
func (p *Proxy) minePatternLines(ctx context.Context, scope patternQueryScope, maxLines, lines int) (*patternMiner, error) {
	miner := newPatternMiner()
	miner.oneStream = p.patternsSelectorScope
	miner.shortWholeLine = p.patternsSelectorScope
	miner.fillStep = int64(scope.step / time.Second)
	miner.sampleFromNs, miner.sampleToNs = scope.startNs, scope.endNs
	pm := startPatternMining(miner, lines)
	decoders := 0
	if pm != nil {
		defer pm.finish()
		decoders = len(pm.workers)
	}
	levels := p.newLogRowLevels()
	mine := patternLineConsumer(miner, patternLineSink(miner, pm))
	// The samples starting inside the range are counted whole, as Loki counts them: the last one's lines after the
	// range's end are read too.
	err := p.readPatternAnswer(ctx, patternExactLinesQuery(scope.filter), scope.readStart(), patternSamplesEndNs(scope.endNs), func(body io.Reader) error {
		return scanPatternLineRows(body, maxLines, levels, decoders, mine)
	})
	return miner, err
}

// newPatternLineReader returns the function that mines one row of the lines query into the miner.
func newPatternLineReader(miner *patternMiner, levels logRowLevels) func(*fj.Value) bool {
	d := newPatternLineRowDecoder(levels)
	mine := patternLineConsumer(miner, patternLineSink(miner, nil))
	var row patternLineRow
	return func(v *fj.Value) bool {
		d.decode(v, &row)
		return mine(&row)
	}
}

// patternLineConsumer returns the function that hands one decoded row of the lines query to mine, with the step
// and count the miner's settings give it, or returns false for a row the tier cannot use.
func patternLineConsumer(miner *patternMiner, mine func(stream, level, msg string, bucket int64, count int)) func(*patternLineRow) bool {
	step := miner.fillStep
	return func(row *patternLineRow) bool {
		if row.msg == "" {
			return true // an empty line has no tokens
		}
		if row.missing {
			// A row without a message is built from all of its fields, which the query does not keep.
			return false
		}
		if !row.timeOK {
			return false
		}
		mine(row.stream, row.level, row.msg, patternBucketStart(row.timeNs, step), miner.sampleCount(row.timeNs))
		return true
	}
}

// readPatternLines mines the rows of a lines query's answer, for callers that hold the answer as a stream.
func readPatternLines(r io.Reader, miner *patternMiner, levels logRowLevels, maxLines int) error {
	return scanPatternLineRows(r, maxLines, levels, 0, patternLineConsumer(miner, patternLineSink(miner, nil)))
}

// patternRowFields are the fields a sampled pattern read keeps of each row: what the row decoder reads of a
// VictoriaLogs row (extractLogPatternsStreamFilled): _time, _msg, the stream (_stream_id, and _stream, whose labels
// also give a stream-stored level) and the fields a level is read from (patternCountsLevelFields). VictoriaLogs
// answers every row with a _time and a non-empty _msg (its -defaultMsgValue for a row stored without one), so the
// decoder's fallback time and message fields are never read from its rows. VictoriaLogs answers the read's limit
// with its newest rows, a sort that holds every field of every row it keeps, each field costing it memory even
// when empty: a row with dozens of fields made the sort refuse a request ("requires more than N MB of memory",
// #1821). Kept to these, its memory follows the messages, not the rows.
var patternRowFields = func() []string {
	fields := []string{"_time", "_msg", "_stream", patternExactStreamField}
	for _, field := range patternCountsLevelFields {
		if strings.Contains(field, ".") {
			field = logsql.QuoteValue(field)
		}
		fields = append(fields, field)
	}
	return fields
}()

// patternRowsQuery is the LogsQL query of a sampled pattern read (the plain and the windowed reads of /patterns):
// the stream selector's filter, as the translator writes it (patternSelectorFilter), and a fields pipe of
// patternRowFields. A query that is not a bare stream selector is read as translated, with every field.
func (p *Proxy) patternRowsQuery(lt *LabelTranslator, query, logsqlQuery string) string {
	filter, ok := p.patternSelectorFilter(lt, query)
	if !ok {
		return logsqlQuery
	}
	return logsql.NewQuery(filter, logsql.PipeFields{Labels: patternRowFields}).String()
}
