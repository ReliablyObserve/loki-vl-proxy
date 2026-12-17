package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The listed logfmt projection: a listed read of one label it writes and unwraps (listedLogfmtUnwrapRoute,
// plan.projectKeys) asks VictoriaLogs for the value of the listed keys instead of every line. VictoriaLogs unpacks the
// keys (unpack_logfmt fields (...) result_prefix), keeps the line of each row whose value its parser might read
// otherwise than Loki's (listedKeepLine), and drops the line and the stream fields the row's _stream already carries.
// Every stored field that is not a stream field (the entry's structured metadata) stays, so each row's series is the
// one the whole row gives. TestListedProjectionMatchesTheWholeRows holds it to the full read, and the recorded rows of
// TestListedProjectionHazardsMatchLoki (internal/querycorpus) to Loki over real VictoriaLogs.
const (
	// listedLineField holds the line of a row the projection keeps it for.
	listedLineField = "__lvp_line"
	// listedValuePrefix names the unpacked value of a listed key.
	listedValuePrefix = "__lvp_u_"
	// listedNoLine stands for the line of a row the projection drops it from: the row's stored level decides its
	// detected_level (listedKeepLine keeps the line of a row with none), and no sample reads it.
	listedNoLine = "-"
)

// listedProjectionMinSpan is the shortest read (its range windows included) that the projection serves: below it the
// two field listings the projection waits for cost more than the narrower read saves, so the evaluator reads the
// whole rows, as a moved window's new steps or an instant query over [5m] do. Measured on the A/B stack (W10r): a
// 15-minute read answers in the same time either way and a 20-minute read is about a sixth faster projected.
const listedProjectionMinSpan = 20 * time.Minute

// listedProjectionServes reports whether the projection serves the read of [start, end] of plan's range function.
func listedProjectionServes(plan *templatePipelinePlan, start, end time.Time) bool {
	return plan.projectKeys != nil && end.Sub(start)+plan.window >= listedProjectionMinSpan
}

// errListedProjection reports a projected row the line-free sample cannot answer (a stored label or a value the keep
// filter did not foresee); the evaluator reads the window again with every line.
var errListedProjection = errors.New("listed logfmt projection needs the line")

// listedSafeByte is a byte both logfmt readers take the same way in an unquoted key or value: printable ASCII other
// than '=', a quote of either reader ('"', '\”, '`') and '\'. listedSafeQuoted is a byte of a quoted value both take
// as itself: printable ASCII and space other than '"' and '\'.
const (
	listedSafeByte   = `[\x21\x23-\x26\x28-\x3c\x3e-\x5b\x5d-\x5f\x61-\x7e]`
	listedSafeQuoted = `[\x20\x21\x23-\x5b\x5d-\x7e]`
)

// listedSafeLine is a line VictoriaLogs' unpack_logfmt and Loki's logfmt reader split into the same pairs: key=value
// pairs one space apart, each key of safe bytes, each value empty, of safe bytes, or quoted without escapes.
// VictoriaLogs also unquotes values opened by ' and `, ends a pair at a space only (Loki at any blank) and stops at a
// quoted value followed by anything but a space; Loki errors on '=' or '"' inside an unquoted value. None of these
// appear in a safe line.
var listedSafeLine = `^` + listedSafePair + `( ` + listedSafePair + `)*$`

const listedSafePair = listedSafeByte + `+=(` + listedSafeByte + `*|\x22` + listedSafeQuoted + `*\x22)`

// listedSafeKey is a listed key the projection names in VictoriaLogs' pipes.
var listedSafeKey = regexp.MustCompile(`^` + listedSafeByte + `+$`)

// listedProjectKeys are the distinct line keys plan's list reads (the source key and, for an alias, the alias itself:
// both write the label, the last pair wins), nil when one is not a safe key.
func listedProjectKeys(plan *templatePipelinePlan) []string {
	stage, ok := plan.stages[0].(*logqlpkg.ParserStage)
	if !ok {
		return nil
	}
	var keys []string
	for _, f := range stage.Fields {
		if !listedSafeKey.MatchString(f.Expression) || f.Expression == listedLineField ||
			strings.HasPrefix(f.Expression, "_") {
			return nil
		}
		if !slices.Contains(keys, f.Expression) {
			keys = append(keys, f.Expression)
		}
	}
	return keys
}

// listedKeepLine is the filter of the rows whose line the evaluator reads: a line that is not safe, a line holding a
// listed key twice (which pair is last decides the label; VictoriaLogs answers the keys apart), the line of a row with
// no stored level or detected_level (Loki derives the level from it), a row storing the output label or an error label
// (the list writes the label with _extracted, the sample reads the stored one), a value Loki's conversion might reject
// (the error's series), and VictoriaLogs' missing-message value (the line is rebuilt from the fields).
func listedKeepLine(keys []string, output, defaultMsg string) logsql.FilterExpr {
	parts := listedKeepParts(keys, output, defaultMsg)
	expr := parts[0]
	for _, part := range parts[1:] {
		expr = logsql.OrExpr{Left: expr, Right: part, Lower: true}
	}
	return expr
}

// listedKeepParts are the clauses listedKeepLine joins, each a reason to keep the line on its own
// (TestListedKeepFilterEachClauseMatters holds each to a row only it keeps).
func listedKeepParts(keys []string, output, defaultMsg string) []logsql.FilterExpr {
	parts := []logsql.FilterExpr{
		logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: listedSafeLine, Negate: true, Backquoted: true},
		listedDupFilter(keys),
		logsql.Group{Expr: logsql.AndExpr{Left: logsql.FieldFilter{Field: "level", Op: logsql.FieldOpEmpty},
			Right: logsql.FieldFilter{Field: detectedLevelLabel, Op: logsql.FieldOpEmpty}}},
		logsql.FieldFilter{Field: logsql.QuoteValue(output), Op: logsql.FieldOpAny},
		logsql.FieldFilter{Field: errorLabel, Op: logsql.FieldOpAny},
	}
	for _, k := range keys {
		v := logsql.QuoteValue(listedValuePrefix + k)
		parts = append(parts, logsql.Group{Expr: logsql.AndExpr{Left: logsql.FieldFilter{Field: v, Op: logsql.FieldOpAny},
			Right: logsql.FieldFilter{Field: v, Op: logsql.FieldOpRegexp, Value: listedPlainNumber, Negate: true, Backquoted: true}}})
	}
	// A missing-message value that is not a safe line is kept by the first clause; VictoriaLogs' own one never is.
	for _, msg := range []string{vlDefaultMsgValue, defaultMsg} {
		if msg != "" && listedSafeLineRE.MatchString(msg) {
			parts = append(parts, logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpExact, Value: msg})
		}
	}
	return parts
}

// listedSafeLineRE is listedSafeLine compiled: it has no dot, so RE2 and VictoriaLogs read it alike.
var listedSafeLineRE = regexp.MustCompile(listedSafeLine)

// listedPlainNumber is a value both conversions read alike without a doubt: an optional minus, digits, an optional
// fraction.
const listedPlainNumber = `^-?[0-9]+(\.[0-9]+)?$`

// listedDupLine matches a line in which a listed key starts two pairs (or bare keys), anywhere: VictoriaLogs' dot
// reads a newline too, so it matches no fewer lines than RE2.
func listedDupLine(keys []string) string {
	quoted := make([]string, len(keys))
	for i, k := range keys {
		quoted[i] = regexp.QuoteMeta(k)
	}
	names := "(" + strings.Join(quoted, "|") + ")"
	return `(^| )` + names + `(=|$| ).*( )` + names + `(=|$| )`
}

// listedWordKey is a key of word characters only, a whole word to VictoriaLogs' tokenizer.
var listedWordKey = regexp.MustCompile(`^[A-Za-z0-9_]+$`)

// listedDupFilter is the filter of listedDupLine. When every key is a word, a line it matches holds two listed keys
// as words in order (each pair starts at the line's start or after a space and its key ends at '=', a space or the
// end), so the regexp runs only on the lines one of VictoriaLogs' seq filters over the ordered pairs of keys selects:
// the same lines, without the regexp over every line (about 120 ms of a 24-hour read of 520,000 lines).
func listedDupFilter(keys []string) logsql.FilterExpr {
	dup := logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: listedDupLine(keys), Backquoted: true}
	for _, k := range keys {
		if !listedWordKey.MatchString(k) {
			return dup
		}
	}
	var words logsql.FilterExpr
	for _, a := range keys {
		for _, b := range keys {
			seq := logsql.Sequence{Parts: []string{a, b}}
			if words == nil {
				words = seq
			} else {
				words = logsql.OrExpr{Left: words, Right: seq}
			}
		}
	}
	return logsql.Group{Expr: logsql.AndExpr{Left: logsql.Group{Expr: words}, Right: dup}}
}

// listedProjectionPipes are the pipes that follow the translated prefix: unpack the keys, keep the lines
// listedKeepLine names, drop the line, the stream fields streamOnly lists and the row's _stream (byStreamID) or
// _stream_id.
func listedProjectionPipes(keys []string, output, defaultMsg string, streamOnly []string, byStreamID bool) string {
	quoted := make([]string, len(keys))
	for i, k := range keys {
		quoted[i] = logsql.QuoteValue(k)
	}
	// A read whose streams are listed (listedProjectionStreams) keeps the short _stream_id of each row in place of
	// its _stream, which listedProjectionRows gives back from the listing.
	drop := []string{"_msg", "_stream_id"}
	if byStreamID {
		drop[1] = "_stream"
	}
	for _, name := range streamOnly {
		drop = append(drop, logsql.QuoteValue(name))
	}
	var b strings.Builder
	for _, pipe := range []logsql.Pipe{
		logsql.PipeUnpackLogfmt{Fields: quoted, ResultPrefix: listedValuePrefix},
		logsql.PipeFormat{If: listedKeepLine(keys, output, defaultMsg), Template: "<_msg>", ResultField: listedLineField},
		logsql.PipeDelete{Labels: drop},
	} {
		b.WriteString(" ")
		b.WriteString(pipe.String())
	}
	return b.String()
}

// listedStreamOnly are the fields of the field listing whose hits equal their stream-field hits: every row holding
// them has them as stream fields, so the row's _stream carries them and the projection drops them (a field some row
// stores as structured metadata stays), other than the level fields and VictoriaLogs' own.
func listedStreamOnly(fields, streamFields []vlValueHits) []string {
	hits := make(map[string]int64, len(fields))
	for _, f := range fields {
		hits[f.Value] = f.Hits
	}
	var out []string
	for _, f := range streamFields {
		if f.Value == "level" || f.Value == detectedLevelLabel || strings.HasPrefix(f.Value, "_") {
			continue // the evaluator reads the level fields; VictoriaLogs' own fields are dropped by name
		}
		if n, ok := hits[f.Value]; ok && n == f.Hits {
			out = append(out, f.Value)
		}
	}
	slices.Sort(out)
	return out
}

// listedHeadParams are the parameters of a read of the selector and line filters of query (its text before the
// first pipe) over [from, to].
func listedHeadParams(query string, from, to time.Time) url.Values {
	head := query
	if at := translator.FirstTopLevelPipe(query); at >= 0 {
		head = query[:at]
	}
	params := url.Values{}
	params.Set("query", strings.TrimSpace(head))
	params.Set("start", from.UTC().Format(time.RFC3339Nano))
	params.Set("end", to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	return params
}

// listedProjectionStreamsMax bounds the streams a projected read lists; a window of more keeps each row's _stream.
// Asking for more than heavyQueryRowThreshold rows makes the listing a heavy read, as the projected read after it is
// (its row bound is above the threshold too): one request holds one heavy-query slot at a time. A 24h window of a
// churning workload lists tens of thousands of streams (26k streams of 20 rows each on the A/B stack).
const listedProjectionStreamsMax = 1<<16 - 1

// listedProjectionRowsPerStream is the fewest rows per stream at which a projected read by _stream_id sends fewer
// bytes than one keeping _stream: each row drops its _stream for a _stream_id (about 140 bytes less), and the listing
// names each stream once (about 280 bytes).
const listedProjectionRowsPerStream = 2

// listedProjectionStreamsMaxBytes bounds the body of the stream listing: listedProjectionStreamsMax streams of 1 KiB.
const listedProjectionStreamsMaxBytes = listedProjectionStreamsMax << 10

// listedProjectionInputs reads what a projected read of query over [from, to] needs, side by side: the window's
// streams by _stream_id with their row counts (listedProjectionStreams) and the field listing. The streams give each
// stream field's hits as VictoriaLogs' stream_field_names counts them (the rows of the streams that carry the field),
// so the stream-only fields need no stream_field_names listing. Without the streams (a failed listing, too many
// streams) the rows keep their _stream and a stream_field_names listing, read after it, decides them.
func (p *Proxy) listedProjectionInputs(ctx context.Context, query string, from, to time.Time) ([]string, map[string]string) {
	type listed struct {
		streams      map[string]string
		streamFields []vlValueHits
	}
	done := make(chan listed, 1)
	go func() {
		streams, streamFields := p.listedProjectionStreams(ctx, query, from, to)
		done <- listed{streams, streamFields}
	}()
	// Like the bucket merge's listings of its selector (rootStoredFields) the field listings read block headers only,
	// so they take no metadata-scan slot.
	listingCtx := context.WithValue(ctx, rootFieldListingKey{}, true)
	params := listedHeadParams(query, from, to)
	fields, err := p.fetchVLListingOnce(listingCtx, "/select/logsql/field_names", params)
	l := <-done
	if err != nil {
		return nil, l.streams // a failed listing drops no field
	}
	if l.streamFields == nil {
		streamFields, err := p.fetchVLListingOnce(listingCtx, "/select/logsql/stream_field_names", params)
		if err != nil {
			return nil, nil
		}
		return listedStreamOnly(fields, streamFields), nil
	}
	return listedStreamOnly(fields, l.streamFields), l.streams
}

// listedProjectionStreams lists the streams of the rows the selector and line filters of query select in [from, to]:
// each _stream_id with its _stream and its rows, and from them the hits of each stream field. A stream's _stream_id
// names one stream of one tenant (the tenant and a hash of its sorted labels), so a projected row that keeps only its
// _stream_id has the _stream listed here. Nil streams keep each row's _stream: fewer than
// listedProjectionRowsPerStream rows per stream, or no listing (nil stream fields too: more than
// listedProjectionStreamsMax streams, a failed or unreadable read, an id listed with two streams).
func (p *Proxy) listedProjectionStreams(ctx context.Context, query string, from, to time.Time) (map[string]string, []vlValueHits) {
	params := listedHeadParams(query, from, to)
	params.Set("query", params.Get("query")+" "+logsql.PipeStats{
		By:    []logsql.GroupKey{{Field: "_stream_id"}, {Field: "_stream"}},
		Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: listedStreamRowsField}},
	}.String()+" "+logsql.PipeLimit{N: listedProjectionStreamsMax + 1}.String())
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return nil, nil
	}
	defer resp.Body.Close()
	body, err := readBodyLimited(resp.Body, listedProjectionStreamsMaxBytes)
	if err != nil || resp.StatusCode != http.StatusOK {
		return nil, nil
	}
	return listedStreamsOf(body)
}

// listedStreamsOf reads the stream listing's rows: each _stream_id's _stream, and each stream field's hits, the rows
// of the streams that carry it (as VictoriaLogs' stream_field_names counts them). Both are nil for an unreadable row,
// one id with two streams or more than listedProjectionStreamsMax streams; the streams alone are nil below
// listedProjectionRowsPerStream rows per stream.
func listedStreamsOf(body []byte) (map[string]string, []vlValueHits) {
	streams := make(map[string]string)
	hits := make(map[string]int64)
	var rows int64
	for len(body) > 0 {
		var line []byte
		line, body, _ = bytes.Cut(body, []byte{'\n'})
		if len(bytes.TrimSpace(line)) == 0 {
			continue
		}
		var row struct {
			ID     string `json:"_stream_id"`
			Stream string `json:"_stream"`
			Rows   string `json:"__lvp_n"` // listedStreamRowsField
		}
		if json.Unmarshal(line, &row) != nil {
			return nil, nil
		}
		id, stream := row.ID, row.Stream
		n, nerr := strconv.ParseInt(row.Rows, 10, 64)
		if id == "" || stream == "" || nerr != nil {
			return nil, nil
		}
		if _, seen := streams[id]; seen {
			return nil, nil // one id with two streams
		}
		streams[id] = stream
		rows += n
		for name := range parseStreamLabelsUncached(stream) {
			hits[name] += n
		}
	}
	if len(streams) > listedProjectionStreamsMax {
		return nil, nil
	}
	streamFields := make([]vlValueHits, 0, len(hits))
	for name, n := range hits {
		streamFields = append(streamFields, vlValueHits{Value: name, Hits: n})
	}
	if rows < listedProjectionRowsPerStream*int64(len(streams)) {
		return nil, streamFields
	}
	return streams, streamFields
}

// listedStreamRowsField names the row count of each stream in the stream listing.
const listedStreamRowsField = "__lvp_n"

// listedProjectedBase reports a projected row whose series the line-free sample cannot answer: base stores the
// listed label (the list writes it with the _extracted suffix) or an error label.
func listedProjectedBase(plan *templatePipelinePlan, base map[string]string) error {
	if _, stored := base[plan.listedOutput]; stored {
		return errListedProjection
	}
	if _, stored := base[errorLabel]; stored {
		return errListedProjection
	}
	return nil
}

// listedProjectedValue is listedOutputSample's value of a projected row: raw is the value of the listed keys. A value
// the conversion rejects reads the window again whole (the error's series).
func listedProjectedValue(plan *templatePipelinePlan, raw string) (value float64, keep bool, err error) {
	label := lokiLabelValue(raw)
	if label == "" {
		return 0, false, nil
	}
	value, convErr := convertUnwrap(label, plan.unwrap.Converter)
	if convErr != nil {
		return 0, false, errListedProjection
	}
	return value, true, nil
}

// listedProjectionMemoMax bounds the identities one read remembers; past it a row of a new identity is read whole.
const listedProjectionMemoMax = 1 << 16

// listedProjectionRows reads the rows of a projected read for the reader (orderedJSONRowMemo), before their labels
// are built: it takes the projection's fields out of the row (so no label is made of them), gives a kept line back to
// the row, and answers a projected row whose series it has seen by the row's identity: every field but the time and
// the listed keys' values, which are all the labels of its series depend on (the stream, level, detected_level and
// structured metadata; a projected row has no line). The first row of an identity goes on to the reader's rowSample,
// which records its series (remember).
type listedProjectionRows struct {
	keys      []string
	converter string
	// streams gives a projected row that keeps its _stream_id its _stream (listedProjectionStreams); nil for a
	// read whose rows keep _stream.
	streams map[string]string
	seen    map[string]listedMemoEntry
	// projected and raw are the row lookup last read: a row without its line, and the value of its listed keys.
	projected bool
	raw       string
	// pending is the identity of the projected row lookup last missed.
	pending string
	names   []string
	id      []byte
}

type listedMemoEntry struct {
	key    string
	labels map[string]string
	// skip is a series Loki drops (a label value holding a replacement character).
	skip bool
}

func newListedProjectionRows(keys []string, converter string, streams map[string]string) *listedProjectionRows {
	return &listedProjectionRows{keys: keys, converter: converter, streams: streams, seen: map[string]listedMemoEntry{}}
}

func (m *listedProjectionRows) lookup(row map[string]string) (string, map[string]string, float64, bool, bool, error) {
	m.projected, m.raw, m.pending = false, "", ""
	if m.streams != nil {
		if _, whole := row["_stream"]; !whole {
			stream, listed := m.streams[row["_stream_id"]]
			if !listed {
				return "", nil, 0, false, false, errListedProjection // a stream the listing did not see
			}
			row["_stream"] = stream
		}
		delete(row, "_stream_id")
	}
	line, kept := row[listedLineField]
	delete(row, listedLineField)
	for _, k := range m.keys {
		name := listedValuePrefix + k
		if v := row[name]; v != "" && m.raw == "" {
			m.raw = v // a line holding two listed keys keeps its line
		}
		delete(row, name)
	}
	if kept && line != "" {
		row["_msg"] = line
		return "", nil, 0, false, false, nil
	}
	if _, whole := row["_msg"]; whole {
		return "", nil, 0, false, false, nil // a backend that answered the whole row
	}
	m.projected = true
	m.names = m.names[:0]
	for name := range row {
		if name != "_time" {
			m.names = append(m.names, name)
		}
	}
	slices.Sort(m.names)
	m.id = m.id[:0]
	for _, name := range m.names {
		m.id = appendField(appendField(m.id, name), row[name]) // length-prefixed: any bytes, no collision
	}
	row["_msg"] = listedNoLine
	e, ok := m.seen[string(m.id)]
	if !ok {
		m.pending = string(m.id)
		return "", nil, 0, false, false, nil
	}
	label := lokiLabelValue(m.raw)
	if label == "" || e.skip {
		return "", nil, 0, false, true, nil
	}
	value, err := convertUnwrap(label, m.converter)
	if err != nil {
		return "", nil, 0, false, false, errListedProjection
	}
	return e.key, e.labels, value, true, true, nil
}

// remember records the series of the projected row lookup last missed.
func (m *listedProjectionRows) remember(labels map[string]string) {
	if m.pending == "" || len(m.seen) >= listedProjectionMemoMax {
		return
	}
	m.seen[m.pending] = listedMemoEntry{key: canonicalLabelsKey(labels), labels: labels, skip: labelsHoldReplacementChar(labels)}
	m.pending = ""
}
