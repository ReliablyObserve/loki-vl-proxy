// Package vlemu is an in-memory VictoriaLogs for tests: an http.Handler that
// answers the endpoints the proxy reads (stats_query_range, stats_query, the
// raw /select/logsql/query rows, /health, /metrics) over generated rows, with
// VictoriaLogs' bucket semantics. It is imported only from _test.go files, so
// the same emulated backend can drive answer grids outside internal/proxy.
package vlemu

import (
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/capability"
)

// Row is one generated log line.
type Row struct {
	TS     int64 // ns
	Stream string
	Labels map[string]string // the labels a parser extracts
	Value  float64
	Msg    string // the line; empty: "<field>=<value>"
	Raw    string // the unwrapped text when it is not value's (a word, nan)
}

// Text is the unwrapped label's text.
func (r Row) Text() string {
	if r.Raw != "" {
		return r.Raw
	}
	return strconv.FormatFloat(r.Value, 'f', -1, 64)
}

// Line is the row's log line: Msg, or "<field>=<value>" when Msg is empty.
func (e *Emulator) Line(row Row) string {
	if row.Msg != "" {
		return row.Msg
	}
	return fmt.Sprintf("%s=%s", e.Field, row.Text())
}

// Call is one request the emulator received.
type Call struct{ Path, Query string }

// Emulator is the in-memory VictoriaLogs; build it with a struct literal and
// serve Handler from an httptest server.
type Emulator struct {
	T       testing.TB
	Rows    []Row
	Field   string // the unwrapped label
	Version string // "" answers no version
	// FloatPhase evaluates the window filter in float64 as VictoriaLogs does
	// (WindowPhaseKeeps); otherwise as the ideal integer arithmetic.
	FloatPhase bool
	// DeriveLevel is Loki's detected_level of a row (its stored level field and
	// line), applied where the translator's detected_level pipe chain is.
	DeriveLevel func(level, msg string) string
	// DeriveFields, when set, replaces DeriveLevel with the chain's result over
	// the row as VictoriaLogs holds it: stream is the row's stream fields, fields
	// every field of the row (the stream fields among them, the row's other
	// fields and _msg). VictoriaLogs runs the chain over stream fields too, so a
	// stream labelled severity or LEVEL decides it there, and the chain reads a
	// stream's level field before the same name stored on the row.
	DeriveFields func(stream, fields map[string]string) string
	// AlignStatsRange reads a stats_query_range request over its time range aligned to the step grid, as
	// VictoriaLogs does (start down, end up; app/vlselect alignStartEndToStep), its subqueries included; otherwise
	// over [start, end) as sent.
	AlignStatsRange bool
	// RowStreamFields writes the stream fields into every raw row
	// (/select/logsql/query) as top-level fields, as VictoriaLogs answers them
	// (a Loki-push row with stream {app="a",level="ERROR"} comes back with
	// app=a and level=ERROR beside _stream); otherwise a raw row holds only
	// _stream, _msg, the value field and Labels.
	RowStreamFields bool
	// ParsedFieldsOnUnpack writes a raw row's parsed fields (Labels and the unwrapped Field) only into the answer of a
	// read that unpacks the line, as VictoriaLogs does for Loki-pushed logs, which store the line alone; otherwise
	// every raw row holds them as if stored beside the line.
	ParsedFieldsOnUnpack bool

	Mu    sync.Mutex
	Calls []Call
	// Widest is the most series one stats response held for a single stats
	// function (the unwrap counter's group aside): VictoriaLogs' work and the
	// proxy's series budget scale with it, and an ungrouped sum needs one.
	Widest int
}

func (e *Emulator) LevelOf(level, msg string) string {
	if e.DeriveLevel != nil {
		return e.DeriveLevel(level, msg)
	}
	if level != "" {
		return level
	}
	return "unknown"
}

// levelOfFields is the chain's detected_level of a row whose fields are f.
func (e *Emulator) levelOfFields(f map[string]string) string {
	if e.DeriveFields != nil {
		return e.DeriveFields(StreamLabels(f["_stream"]), f)
	}
	return e.LevelOf(f["level"], f["_msg"])
}

// projectedFieldsRE is a projection's unpack pipe: its quoted keys and result prefix.
var projectedFieldsRE = regexp.MustCompile(`unpack_logfmt fields \(([^)]*)\) result_prefix "([^"]*)"`)

// projectedNameRE is one quoted key of a projection's unpack pipe.
var projectedNameRE = regexp.MustCompile(`"([^"]*)"`)

// StreamLabels returns the name="value" pairs of a stream.
func StreamLabels(stream string) map[string]string {
	out := map[string]string{}
	for _, m := range StreamLabelRE.FindAllStringSubmatch(stream, -1) {
		out[m[1]] = m[2]
	}
	return out
}

func (e *Emulator) Record(path, query string) {
	e.Mu.Lock()
	e.Calls = append(e.Calls, Call{path, query})
	e.Mu.Unlock()
}

// EndpointCalls returns the queries the emulator received on path.
func (e *Emulator) EndpointCalls(path string) []string {
	e.Mu.Lock()
	defer e.Mu.Unlock()
	var out []string
	for _, c := range e.Calls {
		if c.Path == path {
			// /query also carries a bounded stats-only field-presence probe.
			// Callers asking for raw-row reads mean the queries that return rows,
			// not this aggregate probe.
			if path == "/select/logsql/query" && strings.Contains(c.Query, "| stats ") {
				continue
			}
			out = append(out, c.Query)
		}
	}
	return out
}

func (e *Emulator) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		switch r.URL.Path {
		case "/health":
			_, _ = w.Write([]byte("ok"))
		case "/metrics":
			if e.Version != "" {
				// VictoriaLogs' build string, as its /metrics reports it.
				_, _ = fmt.Fprintf(w, "vm_app_version{short_version=%q,version=%q} 1\n", e.Version, "victoria-logs-20260101-000000-tags-"+e.Version+"-0-gabcdef0123")
			}
		case "/select/logsql/stats_query_range", "/select/logsql/stats_query":
			if e.answerCapabilityProbe(w, r) {
				return // the proxy's own feature probe: neither recorded nor counted as a query
			}
			e.Record(r.URL.Path, r.FormValue("query"))
			e.ServeStats(w, r)
		case "/select/logsql/query":
			if e.answerCapabilityProbe(w, r) {
				return
			}
			e.Record(r.URL.Path, r.FormValue("query"))
			if isSeriesFold(r.FormValue("query")) {
				e.serveSeriesFold(w, r)
				return
			}
			if strings.Contains(r.FormValue("query"), "| stats count_uniq_hash("+seriesHashField+") as u, count() as n") ||
				strings.Contains(r.FormValue("query"), "| "+seriesCountRejected) {
				e.serveSeriesCount(w, r)
				return
			}
			if e.serveBucketStats(w, r) {
				return
			}
			e.serveRaw(w, r)
		default:
			_, _ = w.Write([]byte(`{"values":[]}`))
		}
	})
}

// alignedStatsRange is the time range [lo, hi] a stats_query_range request reads with AlignStatsRange.
func (e *Emulator) alignedStatsRange(r *http.Request) ([2]int64, bool) {
	if !e.AlignStatsRange || r.URL.Path != "/select/logsql/stats_query_range" || r.FormValue("start") == "" || r.FormValue("end") == "" {
		return [2]int64{}, false
	}
	step, err := time.ParseDuration(r.FormValue("step"))
	if err != nil || step <= 0 {
		return [2]int64{}, false
	}
	offset := time.Duration(0)
	if raw := r.FormValue("offset"); raw != "" {
		if offset, err = time.ParseDuration(raw); err != nil {
			return [2]int64{}, false
		}
	}
	return AlignedStatsRange(vlTimeNs(e, r.FormValue("start")), vlTimeNs(e, r.FormValue("end")), int64(step), int64(offset)), true
}

func vlTimeNs(e *Emulator, raw string) int64 {
	if raw == "" {
		return math.MinInt64
	}
	if ts, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return ts.UnixNano()
	}
	if n, err := strconv.ParseInt(raw, 10, 64); err == nil {
		if n < 1e11 { // whole seconds
			return n * 1e9
		}
		return n
	}
	f, err := strconv.ParseFloat(raw, 64)
	if err != nil {
		e.T.Fatalf("emulator: unparsable time %q", raw)
	}
	return int64(f * 1e9)
}

func (e *Emulator) SelectRows(r *http.Request) []Row {
	start := vlTimeNs(e, r.FormValue("start"))
	end := int64(math.MaxInt64)
	if raw := r.FormValue("end"); raw != "" {
		end = vlTimeNs(e, raw)
	}
	if aligned, ok := e.alignedStatsRange(r); ok {
		start, end = aligned[0], aligned[1]+1
	}
	msg, byMsg := msgRegexpFilter(r.FormValue("query"))
	var out []Row
	for _, row := range e.Rows {
		if row.TS >= start && row.TS < end && (!byMsg || msg(e.Line(row))) {
			out = append(out, row)
		}
	}
	return out
}

// msgRegexpFilter is a query's spelling filter: `(_msg:~"\"\"" OR ...) AND _msg:~"re"`, or `NOT (...)` of it, joined to
// the leading filter or in a filter pipe. The proxy reads the rows whose line holds two spellings of a label, and
// reads stats without them. The last `_msg:~` is the spellings pattern; the ones before it are alternatives a line
// must match one of first.
func msgRegexpFilter(query string) (match func(line string) bool, ok bool) {
	at := strings.Index(query, `_msg:~"\"\""`) // the first hidden alternative opens the filter
	if at < 0 {
		return nil, false
	}
	negate := strings.HasSuffix(strings.TrimRight(query[:at], "( "), "NOT")
	var res []*regexp.Regexp
	for rest := query[at:]; ; {
		i := strings.Index(rest, "_msg:~")
		if i < 0 {
			break
		}
		rest = rest[i+len("_msg:~"):]
		quoted, err := strconv.QuotedPrefix(rest)
		if err != nil {
			return nil, false
		}
		pattern, _ := strconv.Unquote(quoted)
		re, err := regexp.Compile(pattern)
		if err != nil {
			return nil, false
		}
		res = append(res, re)
		rest = rest[len(quoted):]
	}
	if len(res) < 2 {
		return nil, false
	}
	return func(line string) bool {
		hidden := false
		for _, re := range res[:len(res)-1] {
			hidden = hidden || re.MatchString(line)
		}
		return (hidden && res[len(res)-1].MatchString(line)) != negate
	}, true
}

func (e *Emulator) serveRaw(w http.ResponseWriter, r *http.Request) {
	rows := e.SelectRows(r)
	sort.Slice(rows, func(i, j int) bool { return rows[i].TS < rows[j].TS })
	if strings.Contains(r.FormValue("query"), `| filter __lvp_bad:="1"`) {
		// The conversion check's lookup: the rows the counting gate flags 1.
		kept := rows[:0:0]
		for _, row := range rows {
			if _, err := strconv.ParseFloat(row.Raw, 64); row.Raw != "" && err != nil && !strings.EqualFold(row.Raw, "nan") {
				kept = append(kept, row)
			}
		}
		rows = kept
	}
	if id, ok := strings.CutPrefix(r.FormValue("query"), "_stream_id:"); ok {
		// The stored-row read of the conversion check: the stream's rows.
		kept := rows[:0:0]
		for _, row := range rows {
			if strings.HasPrefix(id, strconv.Quote(row.Stream)) {
				kept = append(kept, row)
			}
		}
		rows = kept
	}
	if at := strings.LastIndex(r.FormValue("query"), " | limit "); at >= 0 {
		// A trailing limit keeps N rows (VictoriaLogs any N; here the first in time order).
		if n, err := strconv.Atoi(r.FormValue("query")[at+len(" | limit "):]); err == nil && n >= 0 && len(rows) > n {
			rows = rows[:n]
		}
	}
	// The extract_regexp pipes of the query (a `| regexp` stage): their named groups are fields of the row.
	var extracts []*regexp.Regexp
	for _, m := range emuExtractRegexpRE.FindAllStringSubmatch(r.FormValue("query"), -1) {
		extracts = append(extracts, regexp.MustCompile(unquoteEmuString(e.T, m[1])))
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	for _, row := range rows {
		fields := map[string]string{
			"_time":      time.Unix(0, row.TS).UTC().Format(time.RFC3339Nano),
			"_stream":    row.Stream,
			"_stream_id": row.Stream,
			"_msg":       e.Line(row),
		}
		parsed := !e.ParsedFieldsOnUnpack || strings.Contains(r.FormValue("query"), "unpack_") &&
			!strings.Contains(r.FormValue("query"), "unpack_logfmt fields")
		if parsed {
			fields[e.Field] = row.Text()
		}
		if m := projectedFieldsRE.FindStringSubmatch(r.FormValue("query")); m != nil && e.ParsedFieldsOnUnpack {
			// A projection unpacks only the named keys, under the prefix.
			for _, name := range projectedNameRE.FindAllStringSubmatch(m[1], -1) {
				if name[1] == e.Field {
					fields[m[2]+name[1]] = row.Text()
				} else if v, ok := row.Labels[name[1]]; ok {
					fields[m[2]+name[1]] = v
				}
			}
		}
		for _, re := range extracts {
			m := re.FindStringSubmatch(fields["_msg"])
			for i, name := range re.SubexpNames() {
				if m != nil && name != "" {
					fields[name] = m[i]
				}
			}
		}
		stream := StreamLabels(row.Stream)
		if e.RowStreamFields {
			for k, v := range stream {
				fields[k] = v
			}
		}
		for k, v := range row.Labels {
			if parsed {
				fields[k] = v
			}
		}
		if strings.Contains(r.FormValue("query"), `format "<__dl>" as detected_level`) {
			if e.DeriveFields != nil {
				all := map[string]string{}
				for k, v := range stream {
					all[k] = v
				}
				for k, v := range fields {
					all[k] = v
				}
				fields["detected_level"] = e.DeriveFields(stream, all)
			} else {
				fields["detected_level"] = e.LevelOf(fields["level"], fields["_msg"])
			}
		}
		if in, ok := seriesKeysIn(r.FormValue("query")); ok {
			// The bucket merge's read of the rows of some canonical values (bare_root_alike_keys.go): the rows of the
			// listed values, with their value and their converted unwrapped value.
			key := e.seriesKey(fields)
			if !in[key] {
				continue
			}
			fields[seriesHashField] = key
			fields["__lvp_v"] = strconv.FormatFloat(row.Value, 'g', -1, 64)
		}
		line, _ := json.Marshal(fields)
		_, _ = w.Write(append(line, '\n'))
	}
}

// emuBucketStatsRE is a stats pipe grouped by a time bucket with an offset (`stats by (_time:300000000000ns offset
// 299999999999ns, id) count() as c`), the proxy's read of a window grid over the raw route (sliding_window_stats.go).
var emuBucketStatsRE = regexp.MustCompile(`^stats by \(_time:(\d+)ns offset (\d+)ns((?:, [^)]+)?)\) (.+)$`)

// serveBucketStats answers a raw read whose last pipe groups the rows by a time bucket (emuBucketStatsRE) as
// VictoriaLogs does: one JSON line per bucket and group, `_time` the start of the bucket (the bucket of a row at t
// starts at floor((t - offset) / size) * size + offset), the grouping fields and the stats results as strings. It
// reports false for any other raw read.
func (e *Emulator) serveBucketStats(w http.ResponseWriter, r *http.Request) bool {
	pipes := strings.Split(r.FormValue("query"), " | ")
	m := emuBucketStatsRE.FindStringSubmatch(pipes[len(pipes)-1])
	if m == nil {
		return false
	}
	size, _ := strconv.ParseInt(m[1], 10, 64)
	offset, _ := strconv.ParseInt(m[2], 10, 64)
	var by []string
	for _, field := range strings.Split(strings.TrimPrefix(m[3], ", "), ",") {
		if field = strings.TrimSpace(field); field != "" {
			by = append(by, field)
		}
	}
	first := firstStatsPipe(pipes)
	if first != len(pipes)-1 {
		e.T.Fatalf("emulator: a bucket stats pipe after another stats pipe in %s", r.FormValue("query"))
	}
	recs := e.statsGroups(r.FormValue("query"), by, m[4], e.statsRecs(r, pipes[:first]), func(t int64) int64 {
		return FloorDiv(t-offset, size)*size + offset
	})
	var names []string
	for _, expr := range splitStatsFuncs(m[4]) {
		fm := emuFuncRE.FindStringSubmatch(strings.TrimSpace(expr))
		if fm == nil {
			e.T.Fatalf("emulator: unknown stats function %q in %s", expr, r.FormValue("query"))
		}
		if fm[3] != "" {
			names = append(names, fm[3])
		} else {
			names = append(names, fm[1]+"("+fm[2]+")")
		}
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	for _, rec := range recs {
		fields := map[string]string{"_time": time.Unix(0, rec.t).UTC().Format(time.RFC3339Nano)}
		for _, field := range by {
			fields[field] = rec.f[field]
		}
		for _, name := range names {
			fields[name] = rec.f[name]
		}
		line, _ := json.Marshal(fields)
		_, _ = w.Write(append(line, '\n'))
	}
	return true
}

// seriesKeysIn is the canonical values a raw read keeps (`| filter __lvp_sid:in("v1","v2")`); ok is false for a read
// without the filter.
func seriesKeysIn(query string) (map[string]bool, bool) {
	_, list, ok := strings.Cut(query, "| filter "+seriesHashField+":in(")
	if !ok {
		return nil, false
	}
	in := map[string]bool{}
	for {
		quoted, err := strconv.QuotedPrefix(list)
		if err != nil {
			return in, true
		}
		v, _ := strconv.Unquote(quoted)
		in[v] = true
		list = strings.TrimPrefix(list[len(quoted):], ",")
	}
}

// unquoteEmuString reads a LogsQL string literal: double-quoted (Go escapes) or in backticks.
func unquoteEmuString(t testing.TB, literal string) string {
	if raw, ok := strings.CutPrefix(literal, "`"); ok {
		return strings.TrimSuffix(raw, "`")
	}
	s, err := strconv.Unquote(literal)
	if err != nil {
		t.Fatalf("emulator: string literal %s: %v", literal, err)
	}
	return s
}

type emuRec struct {
	t int64
	f map[string]string
}

// emuPresentRE is a presence filter on a computed field: the translator adds it
// behind a copy of the value.
var emuPresentRE = regexp.MustCompile(`^filter (\w+):\*$`)

// emuExtractRegexpPipeRE is the plain extract_regexp pipe: one double-quoted or backtick literal, with or without
// keep_original_fields (which changes nothing for the emulator's rows: no row holds a field a group names), and
// nothing else.
var emuExtractRegexpPipeRE = regexp.MustCompile("^extract_regexp (\"(?:[^\"\\\\]|\\\\.)*\"|`[^`]*`)(?: keep_original_fields)?$")

// emuExtractRegexpRE reads the plain extract_regexp pipes of a raw query (the pipe above, after its bar).
var emuExtractRegexpRE = regexp.MustCompile("\\| extract_regexp (\"(?:[^\"\\\\]|\\\\.)*\"|`[^`]*`)(?: keep_original_fields)?(?: \\||$)")

var (
	emuStatsRE = regexp.MustCompile(`^stats (?:by \(([^)]*)\) )?(.+)$`)
	emuMathRE  = regexp.MustCompile(`^math (\w+)/([0-9.]+) as (\w+)$`)
	// math <field> as <field>: the number the field holds, written to the result field.
	emuMathCopyRE = regexp.MustCompile(`^math (\w+) as (\w+)$`)
	// unpack_json from <field> fields (<name>): the named key of the JSON in the field.
	// format if (__lvp_bad:="0" (-a:<=inf or -b:<=inf)) "2" as __lvp_bad: the nan mark of a parser's series identity.
	emuNaNMarkRE    = regexp.MustCompile(`^format if \(__lvp_bad:="0" \((.+)\)\) "2" as __lvp_bad$`)
	emuUnpackJSONRE = regexp.MustCompile(`^unpack_json from (\w+) fields \((\w+(?:, \w+)*)\)$`)
	// filter <field>:*: the rows whose field is not empty.
	emuFilterAnyRE = regexp.MustCompile(`^filter (\w+):\*$`)
	emuCountNotRE  = regexp.MustCompile(`^count\(\) if \(([\w.]+):!~("(?:[^"\\]|\\.)*")\) as (\w+)$`)
	emuFuncRE      = regexp.MustCompile(`^(\w+)\(([^)]*)\)(?: as (\w+))?$`)
	// replace_regexp(`<expression>`, "<replacement>") at <field>: Go regexp, as VictoriaLogs runs it.
	emuReplaceRegexpRE = regexp.MustCompile("^replace_regexp\\(`(.*)`, \"(.*)\"\\) at (\\w+)$")

	// StreamLabelRE reads the name="value" pairs of a stream.
	StreamLabelRE = regexp.MustCompile(`(\w+)="([^"]*)"`)
	// PhaseMathRE and PhaseFilterRE read the window-phase pipes the proxy writes
	// for a window shorter than the step (see WindowPhaseKeeps).
	PhaseMathRE   = regexp.MustCompile(`^math \(\(_time - (\d+)\) % (\d+)\) as __lvp_window_phase$`)
	PhaseFilterRE = regexp.MustCompile(`^filter __lvp_window_phase:>(\d+) __lvp_window_phase:<=(\d+)$`)
)

// ServeStats runs the stats pipes of the query over the rows the request
// selects, the way VictoriaLogs does: on stats_query_range every stats pipe
// also groups by the time bucket [edge, edge+step), edges at k*step-offset.
func (e *Emulator) ServeStats(w http.ResponseWriter, r *http.Request) {
	ranged := r.URL.Path == "/select/logsql/stats_query_range"
	var step, offset int64
	if ranged {
		d, err := time.ParseDuration(r.FormValue("step"))
		if err != nil {
			secs, perr := strconv.ParseFloat(r.FormValue("step"), 64)
			if perr != nil {
				e.T.Fatalf("emulator: step %q", r.FormValue("step"))
			}
			d = time.Duration(secs * float64(time.Second))
		}
		step = int64(d)
		if raw := r.FormValue("offset"); raw != "" {
			od, err := time.ParseDuration(raw)
			if err != nil {
				e.T.Fatalf("emulator: offset %q", raw)
			}
			offset = int64(od)
		}
	}
	query, top := cutTopValueFilter(e, r.FormValue("query"))
	pipes := strings.Split(query, " | ")
	first := firstStatsPipe(pipes)
	if first < 0 {
		e.T.Fatalf("emulator: no stats pipe in %s", r.FormValue("query"))
	}
	recs := e.statsRecs(r, pipes[:first])
	if top != nil {
		if aligned, ok := e.alignedStatsRange(r); ok {
			top.aligned = &aligned
		}
		if phaseAnchor, phaseStep, phaseLower, phaseUpper := windowPhase(pipes[:first]); phaseStep > 0 {
			// The subquery repeats the read's window filter.
			top.rowKept = func(ts int64) bool {
				return WindowPhaseKeeps(ts, phaseAnchor, phaseStep, phaseLower, phaseUpper, e.FloatPhase)
			}
		}
		recs = top.keep(e, r, recs)
	}
	var by, names []string
	for _, pipe := range pipes[first:] {
		if m := emuMathRE.FindStringSubmatch(pipe); m != nil {
			div, _ := strconv.ParseFloat(m[2], 64)
			for _, rec := range recs {
				v, _ := strconv.ParseFloat(rec.f[m[1]], 64)
				rec.f[m[3]] = strconv.FormatFloat(v/div, 'f', -1, 64)
			}
			// A math pipe after the last stats pipe adds a metric to the answer
			// (VictoriaLogs' stats_query accepts it, "since it adds additional
			// metrics"): one row per numeric field, the stats results included.
			if len(names) > 0 {
				names = append(names, m[3])
			}
			continue
		}
		if m := emuMathCopyRE.FindStringSubmatch(pipe); m != nil {
			for _, rec := range recs {
				v, err := strconv.ParseFloat(rec.f[m[1]], 64)
				if err != nil {
					e.T.Fatalf("emulator: math reads %q of %s, not a number (a row_* result is JSON)", rec.f[m[1]], m[1])
				}
				rec.f[m[2]] = strconv.FormatFloat(v, 'f', -1, 64)
			}
			continue
		}
		if m := emuUnpackJSONRE.FindStringSubmatch(pipe); m != nil {
			for _, rec := range recs {
				var obj map[string]string
				if err := json.Unmarshal([]byte(rec.f[m[1]]), &obj); err != nil {
					e.T.Fatalf("emulator: unpack_json of %q: %v", rec.f[m[1]], err)
				}
				for _, name := range strings.Split(m[2], ", ") {
					rec.f[name] = obj[name]
				}
			}
			continue
		}
		if m := emuFilterAnyRE.FindStringSubmatch(pipe); m != nil {
			kept := recs[:0]
			for _, rec := range recs {
				if rec.f[m[1]] != "" {
					kept = append(kept, rec)
				}
			}
			recs = kept
			continue
		}
		if m := emuReplaceRegexpRE.FindStringSubmatch(pipe); m != nil {
			re, err := regexp.Compile(m[1])
			if err != nil {
				e.T.Fatalf("emulator: replace_regexp %q: %v", m[1], err)
			}
			for _, rec := range recs {
				rec.f[m[3]] = re.ReplaceAllString(rec.f[m[3]], m[2])
			}
			continue
		}
		if m := emuNaNMarkRE.FindStringSubmatch(pipe); m != nil {
			// The nan mark of a parser's series identity: a clean row whose summed or averaged value is NaN (or absent)
			// is flagged as a nan row (VictoriaLogs: x:<=inf is false only for NaN and an absent value).
			var fields []string
			for _, c := range strings.Split(m[1], " or ") {
				f, ok := strings.CutPrefix(c, "-")
				if f, ok2 := strings.CutSuffix(f, ":<=inf"); ok && ok2 {
					fields = append(fields, f)
				} else {
					e.T.Fatalf("emulator: nan mark condition %q", c)
				}
			}
			for _, rec := range recs {
				if rec.f["__lvp_bad"] != "0" {
					continue
				}
				for _, f := range fields {
					if v, err := strconv.ParseFloat(rec.f[f], 64); err != nil || math.IsNaN(v) {
						rec.f["__lvp_bad"] = "2"
						break
					}
				}
			}
			continue
		}
		if m := emuPresentRE.FindStringSubmatch(pipe); m != nil {
			kept := recs[:0]
			for _, rec := range recs {
				if rec.f[m[1]] != "" {
					kept = append(kept, rec)
				}
			}
			recs = kept
			continue
		}
		m := emuStatsRE.FindStringSubmatch(pipe)
		if m == nil {
			e.T.Fatalf("emulator: unknown pipe %q in %s", pipe, r.FormValue("query"))
		}
		by = by[:0]
		for _, field := range strings.Split(m[1], ",") {
			if field = strings.TrimSpace(field); field != "" {
				by = append(by, field)
			}
		}
		var fns []struct{ kind, alias string }
		for _, expr := range splitStatsFuncs(m[2]) {
			if c := emuCountNotRE.FindStringSubmatch(strings.TrimSpace(expr)); c != nil {
				fns = append(fns, struct{ kind, alias string }{"count_not", c[3]})
				continue
			}
			fm := emuFuncRE.FindStringSubmatch(strings.TrimSpace(expr))
			if fm == nil {
				e.T.Fatalf("emulator: unknown stats function %q in %s", expr, r.FormValue("query"))
			}
			alias := fm[3]
			if alias == "" {
				alias = fm[1] + "(" + fm[2] + ")"
			}
			fns = append(fns, struct{ kind, alias string }{fm[1], alias})
		}
		names = names[:0]
		onlyRows := true
		for _, f := range fns {
			names = append(names, f.alias)
			onlyRows = onlyRows && (f.kind == "row_min" || f.kind == "row_max")
		}
		if onlyRows && pipe == lastStatsPipe(pipes) {
			// VictoriaLogs reads a row_* result as a label (GetStatsLabelsAddGroupingByTime).
			http.Error(w, "missing metric fields in the results of query ["+r.FormValue("query")+"]", http.StatusBadRequest)
			return
		}
		next := e.statsGroups(r.FormValue("query"), by, m[2], recs, func(t int64) int64 {
			if ranged {
				return FloorDiv(t+offset, step)*step - offset
			}
			return 0
		})
		recs = next
	}

	type series struct {
		metric map[string]string
		values [][]any
	}
	bySeries := map[string]*series{}
	var seriesOrder []string
	for _, rec := range recs {
		for _, name := range names {
			metric := map[string]string{"__name__": name}
			id := name
			for _, field := range by {
				metric[field] = rec.f[field]
				id += "\x00" + rec.f[field]
			}
			s := bySeries[id]
			if s == nil {
				s = &series{metric: metric}
				bySeries[id] = s
				seriesOrder = append(seriesOrder, id)
			}
			if ranged {
				s.values = append(s.values, []any{float64(rec.t) / 1e9, rec.f[name]})
			} else {
				s.values = [][]any{{float64(vlTimeNs(e, r.FormValue("time"))) / 1e9, rec.f[name]}}
			}
		}
	}
	perName := map[string]map[string]bool{}
	for _, id := range seriesOrder {
		s := bySeries[id]
		labels := map[string]string{}
		for k, v := range s.metric {
			if k != "__lvp_bad" {
				labels[k] = v
			}
		}
		key, _ := json.Marshal(labels)
		if perName[s.metric["__name__"]] == nil {
			perName[s.metric["__name__"]] = map[string]bool{}
		}
		perName[s.metric["__name__"]][string(key)] = true
	}
	e.Mu.Lock()
	for _, set := range perName {
		e.Widest = max(e.Widest, len(set))
	}
	e.Mu.Unlock()
	result := make([]map[string]any, 0, len(seriesOrder))
	for _, id := range seriesOrder {
		s := bySeries[id]
		sort.Slice(s.values, func(i, j int) bool { return s.values[i][0].(float64) < s.values[j][0].(float64) })
		entry := map[string]any{"metric": s.metric}
		if ranged {
			entry["values"] = s.values
		} else {
			entry["value"] = s.values[0]
		}
		result = append(result, entry)
	}
	resultType := "vector"
	if ranged {
		resultType = "matrix"
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"status": "success", "data": map[string]any{"resultType": resultType, "result": result}})
}

// firstStatsPipe is the index of the first stats pipe of pipes, -1 when there is none.
func firstStatsPipe(pipes []string) int {
	for i, pipe := range pipes {
		if strings.HasPrefix(pipe, "stats ") {
			return i
		}
	}
	return -1
}

// windowPhase is the window phase filter of the pipes before the first stats pipe (a window shorter than the step):
// its anchor, step and bounds, or a zero step when the pipes have none.
func windowPhase(before []string) (anchor, step, lower, upper int64) {
	for _, pipe := range before {
		if m := PhaseMathRE.FindStringSubmatch(pipe); m != nil {
			anchor, _ = strconv.ParseInt(m[1], 10, 64)
			step, _ = strconv.ParseInt(m[2], 10, 64)
		}
		if m := PhaseFilterRE.FindStringSubmatch(pipe); m != nil {
			lower, _ = strconv.ParseInt(m[1], 10, 64)
			upper, _ = strconv.ParseInt(m[2], 10, 64)
		}
	}
	return anchor, step, lower, upper
}

// gateMathRE is the unwrap gate's conversion pipe (translate.UnwrapPlainConvert); the group is its addend.
var gateMathRE = regexp.MustCompile(`^math __lvp_n(?: \+ ([0-9.]+))? as __lvp_v$`)

// gateMath is the gate's math over a row's value text: the text, plus addend ("" none) in float64. A zero answers
// with the sign that gives it ("-0" or "0"); another number keeps its text when the addend is none or zero.
func gateMath(text, addend string) string {
	v, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return text
	}
	if addend == "" {
		if v == 0 {
			return strconv.FormatFloat(v, 'f', -1, 64)
		}
		return text
	}
	c, err := strconv.ParseFloat(addend, 64)
	if err != nil {
		return text
	}
	if c == 0 && v != 0 {
		return text // the same float64: only a zero's sign changes
	}
	return strconv.FormatFloat(v+c, 'f', -1, 64)
}

// statsRecs are the rows the request selects as the pipes before the first stats pipe (before) leave them.
func (e *Emulator) statsRecs(r *http.Request, before []string) []emuRec {
	// The pipes before the first stats pipe select rows: the unwrap gate and
	// parsers keep every generated row (all values are numbers), and the window
	// phase filter of a window shorter than the step keeps the lines inside one.
	phaseAnchor, phaseStep, phaseLower, phaseUpper := windowPhase(before)
	// fieldOps are the pipes before the first stats pipe that change fields, in
	// order: the translator's detected_level chain ends by writing the field (the
	// emulator applies Loki's rule to the row instead of running its pipes), and
	// a delete pipe removes the fields it names (`| drop detected_level`).
	var fieldOps []func(f map[string]string)
	packed := false
	for _, pipe := range before {
		if m := gateMathRE.FindStringSubmatch(pipe); m != nil {
			// The unwrap gate's conversion (math __lvp_n [+ <c>] as __lvp_v): VictoriaLogs' math reads the text as a
			// float64 and adds in float64, so a "-0" stays -0 without the addend and -0 + 0 is +0 (test/oracle/vl
			// store answers, v1.49.0 and v1.54.0).
			addend := m[1]
			// The gate's copy of the text (copy "<field>" as __lvp_n) is the text before the conversion.
			fieldOps = append(fieldOps, func(f map[string]string) {
				f["__lvp_n"] = f["__lvp_v"]
				f["__lvp_v"] = gateMath(f["__lvp_v"], addend)
			})
		}
		if pipe == `format "<__dl>" as detected_level` {
			fieldOps = append(fieldOps, func(f map[string]string) { f["detected_level"] = e.levelOfFields(f) })
		}
		if m := emuExtractRegexpPipeRE.FindStringSubmatch(pipe); m != nil {
			// extract_regexp "<re>" (a `| regexp` stage): the named groups of the expression matched on the line are
			// fields of the row; a line the expression does not match keeps none. The conditional form of the
			// detected_level chain (`extract_regexp if (...) ... from _msg`) is not run: the emulator applies Loki's
			// rule to the row instead (format "<__dl>" as detected_level).
			re := regexp.MustCompile(unquoteEmuString(e.T, m[1]))
			fieldOps = append(fieldOps, func(f map[string]string) {
				m := re.FindStringSubmatch(f["_msg"])
				for i, name := range re.SubexpNames() {
					if m != nil && name != "" {
						f[name] = m[i]
					}
				}
			})
		}
		if names, ok := strings.CutPrefix(pipe, "delete "); ok {
			fieldOps = append(fieldOps, func(f map[string]string) {
				for _, name := range strings.Split(names, ", ") {
					if !strings.HasSuffix(name, "*") {
						delete(f, name)
					}
				}
			})
		}
		if strings.HasPrefix(pipe, "pack_json fields (") && strings.HasSuffix(pipe, " as "+seriesHashField) {
			// pack_json writes the fields in the order of the block's columns: the line's key order.
			packed = true
		}
		if pipe == seriesKeyPipe {
			// The canonical value of a root identity (lower Profile RootIdentity): the hash pipe does not follow.
			fieldOps = append(fieldOps, func(f map[string]string) { f[seriesHashField] = e.seriesKey(f) })
		}
		if pipe == seriesHashPipe {
			// The series hash of a parser's dynamic identity: the identity pipes before it are not run.
			ordered := packed
			fieldOps = append(fieldOps, func(f map[string]string) { f[seriesHashField] = e.seriesHash(f, ordered) })
		}
	}
	var recs []emuRec
	for _, row := range e.SelectRows(r) {
		if phaseStep > 0 {
			if !WindowPhaseKeeps(row.TS, phaseAnchor, phaseStep, phaseLower, phaseUpper, e.FloatPhase) {
				continue
			}
		}
		f := map[string]string{"_stream": row.Stream, "_msg": e.Line(row), "__lvp_v": row.Text(), "__lvp_bad": "0"}
		if row.Raw != "" {
			// The counting gate (unwrapCountedGateMode): a nan is flagged 2 and a
			// value the conversion rejects 1, each with the value 0, when the
			// query counts them; the plain gate drops both.
			flag := "1"
			if _, err := strconv.ParseFloat(row.Raw, 64); err == nil {
				flag = "0"
			} else if strings.EqualFold(row.Raw, "nan") {
				flag = "2"
			}
			if flag != "0" {
				if !strings.Contains(r.FormValue("query"), `"`+flag+`" as __lvp_bad`) {
					continue
				}
				f["__lvp_bad"], f["__lvp_v"] = flag, "0"
			}
		}
		for _, m := range StreamLabelRE.FindAllStringSubmatch(row.Stream, -1) { // stream fields are fields
			f[m[1]] = m[2]
		}
		for k, v := range row.Labels {
			f[k] = v
		}
		for _, op := range fieldOps {
			op(f)
		}
		recs = append(recs, emuRec{t: row.TS, f: f})
	}
	return recs
}

// statsGroups runs one stats pipe (grouped by by, its functions funcs) over recs: a row per group of the bucket
// bucketOf gives each row's time and of the by fields, its time the bucket's.
func (e *Emulator) statsGroups(query string, by []string, funcs string, recs []emuRec, bucketOf func(int64) int64) []emuRec {
	m := []string{"", "", funcs}
	type group struct {
		t    int64
		key  map[string]string
		recs []emuRec
	}
	groups := map[string]*group{}
	var order []string
	for _, rec := range recs {
		bucket := bucketOf(rec.t)
		key := map[string]string{}
		id := strconv.FormatInt(bucket, 10)
		for _, field := range by {
			key[field] = rec.f[field]
			id += "\x00" + rec.f[field]
		}
		g := groups[id]
		if g == nil {
			g = &group{t: bucket, key: key}
			groups[id] = g
			order = append(order, id)
		}
		g.recs = append(g.recs, rec)
	}
	type fn struct {
		kind, arg, alias string
		not              *regexp.Regexp
	}
	var fns []fn
	for _, expr := range splitStatsFuncs(m[2]) {
		if c := emuCountNotRE.FindStringSubmatch(strings.TrimSpace(expr)); c != nil {
			pattern, err := strconv.Unquote(c[2])
			if err != nil {
				e.T.Fatalf("emulator: pattern %s in %s", c[2], query)
			}
			fns = append(fns, fn{kind: "count_not", arg: c[1], alias: c[3], not: regexp.MustCompile(pattern)})
			continue
		}
		fm := emuFuncRE.FindStringSubmatch(strings.TrimSpace(expr))
		if fm == nil {
			e.T.Fatalf("emulator: unknown stats function %q in %s", expr, query)
		}
		alias := fm[3]
		if alias == "" {
			alias = fm[1] + "(" + fm[2] + ")"
		}
		fns = append(fns, fn{kind: fm[1], arg: fm[2], alias: alias})
	}
	var next []emuRec
	for _, id := range order {
		g := groups[id]
		f := map[string]string{}
		for k, v := range g.key {
			f[k] = v
		}
		for _, fx := range fns {
			if fx.kind == "count_not" {
				n := 0
				for _, rec := range g.recs {
					if !fx.not.MatchString(rec.f[fx.arg]) {
						n++
					}
				}
				f[fx.alias] = strconv.Itoa(n)
				continue
			}
			if fx.kind == "json_values" {
				// json_values(_time, f) lists each row's time and f, in no promised order.
				_, field, _ := strings.Cut(fx.arg, ", ")
				rows := make([]map[string]string, 0, len(g.recs))
				for _, rec := range g.recs {
					rows = append(rows, map[string]string{"_time": time.Unix(0, rec.t).UTC().Format(time.RFC3339Nano), field: rec.f[field]})
				}
				enc, _ := json.Marshal(rows)
				f[fx.alias] = string(enc)
				continue
			}
			if fx.kind == "row_min" || fx.kind == "row_max" {
				// row_min(_time, f) is the row of the earliest sample (row_max the
				// latest; the first row met wins a tie) as a JSON object of f;
				// row_min(v, f) the row of the least value of v (row_max the greatest); row_min(v, f, g) the object of f
				// and g.
				src, only, _ := strings.Cut(fx.arg, ", ")
				if src == "" || only == "" {
					e.T.Fatalf("emulator: %s(%s)", fx.kind, fx.arg)
				}
				// less reports a before b by src (times compared as integers: a float64 loses nanoseconds).
				less := func(a, b emuRec) bool {
					if src == "_time" {
						return a.t < b.t
					}
					x, _ := strconv.ParseFloat(a.f[src], 64)
					y, _ := strconv.ParseFloat(b.f[src], 64)
					return x < y
				}
				pick := 0
				for i, rec := range g.recs {
					if (fx.kind == "row_min" && less(rec, g.recs[pick])) || (fx.kind == "row_max" && less(g.recs[pick], rec)) {
						pick = i
					}
				}
				row := map[string]string{}
				for _, name := range strings.Split(only, ", ") {
					row[name] = g.recs[pick].f[name]
				}
				enc, _ := json.Marshal(row)
				f[fx.alias] = string(enc)
				continue
			}
			if fx.kind == "stddev" {
				// The population standard deviation of the group's values.
				var mean, m2 float64
				for i, rec := range g.recs {
					v, _ := strconv.ParseFloat(rec.f[fx.arg], 64)
					d := v - mean
					mean += d / float64(i+1)
					m2 += d * (v - mean)
				}
				f[fx.alias] = strconv.FormatFloat(math.Sqrt(m2/float64(len(g.recs))), 'f', -1, 64)
				continue
			}
			var acc float64
			for i, rec := range g.recs {
				v, _ := strconv.ParseFloat(rec.f[fx.arg], 64)
				switch fx.kind {
				case "sum":
					acc += v
				case "count":
					acc++
				case "sum_len":
					acc += float64(len(rec.f[fx.arg]))
				case "avg":
					acc += (v - acc) / float64(i+1)
				case "max":
					if i == 0 || v > acc {
						acc = v
					}
				case "min":
					if i == 0 || v < acc {
						acc = v
					}
				default:
					e.T.Fatalf("emulator: stats function %s", fx.kind)
				}
			}
			f[fx.alias] = strconv.FormatFloat(acc, 'f', -1, 64)
		}
		next = append(next, emuRec{t: g.t, f: f})
	}
	return next
}

// splitStatsFuncs splits the functions of a stats pipe at the commas outside
// parentheses (row_min(_time, f) is one function).
func splitStatsFuncs(funcs string) []string {
	var out []string
	depth, from := 0, 0
	for i, c := range funcs {
		switch c {
		case '(':
			depth++
		case ')':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, strings.TrimSpace(funcs[from:i]))
				from = i + 1
			}
		}
	}
	return append(out, strings.TrimSpace(funcs[from:]))
}

// lastStatsPipe is the last stats pipe of a query, the one VictoriaLogs reads the
// labels and the metrics of.
func lastStatsPipe(pipes []string) string {
	for i := len(pipes) - 1; i >= 0; i-- {
		if strings.HasPrefix(pipes[i], "stats ") {
			return pipes[i]
		}
	}
	return ""
}

func FloorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// WindowPhaseKeeps evaluates the filter windowPhaseFilter writes for a line at
// ts. With float false it is the ideal arithmetic the filter stands for: the
// phase past the window start, exact in integers, kept when 0 < phase <= window
// (the anchor's multiple-of-256 remainder and the 128 ns of tolerance are taken
// out again). With float true it is what VictoriaLogs runs: math in float64,
// which reads a time near 1.8e18 ns as the nearest multiple of 256 and takes
// the remainder with math.Mod.
func WindowPhaseKeeps(ts, anchor, step, lower, upper int64, float bool) bool {
	if float {
		phase := math.Mod(float64(ts)-float64(anchor), float64(step))
		return phase > float64(lower) && phase <= float64(upper)
	}
	rest, window := lower-128, upper-lower
	phase := (ts - anchor - rest) % step
	if phase < 0 {
		phase += step
	}
	return phase > 0 && phase <= window
}

// The series hash a parser's dynamic identity writes (the proxy's lowering), as the stats read it.
const (
	seriesHashField = "__lvp_sid"
	seriesHashPipe  = "hash(__lvp_sid) as __lvp_sid"
	seriesKeyPipe   = "rename _stream as __lvp_sid"
)

// seriesKey is the canonical value set_stream_fields writes for a root identity (the series hash's input, unhashed):
// the stream, the stored level fields and every key of the line but the unwrapped one under the identity's prefix,
// sorted by name, each name="quoted value", the empty ones left out.
func (e *Emulator) seriesKey(f map[string]string) string {
	skip := map[string]bool{e.Field: true, strings.ReplaceAll(e.Field, "_", "."): true, strings.ReplaceAll(e.Field, "_", "-"): true}
	fields := map[string]string{"_stream": f["_stream"], "level": f["level"], "detected_level": f["detected_level"]}
	if obj, _, ok := jsonObjectInOrder(f["_msg"]); ok {
		for k, v := range obj {
			if !skip[k] {
				fields["__lvp_p_"+k] = fmt.Sprint(v)
			}
		}
	} else {
		for _, kv := range strings.Fields(f["_msg"]) {
			if k, v, ok := strings.Cut(kv, "="); ok && v != "" && !skip[k] {
				fields["__lvp_p_"+k] = v
			}
		}
	}
	names := make([]string, 0, len(fields))
	for name, v := range fields {
		if v != "" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	var b strings.Builder
	b.WriteByte('{')
	for i, name := range names {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(name + "=" + strconv.Quote(fields[name]))
	}
	b.WriteByte('}')
	return b.String()
}

// seriesHash is a stats row's series under a parser's dynamic identity: the stream, the stored level fields and every
// key of the line (json, else logfmt) but the unwrapped one. The keys are sorted (set_stream_fields), or kept in the
// line's order when ordered (pack_json, which follows the block's columns: VictoriaLogs' unpack starts a block for
// each sequence of keys, so the same keys in another order are another series).
func (e *Emulator) seriesHash(f map[string]string, ordered bool) string {
	keys := []string{"_stream=" + f["_stream"], "level=" + f["level"], "detected_level=" + f["detected_level"]}
	skip := map[string]bool{e.Field: true, strings.ReplaceAll(e.Field, "_", "."): true, strings.ReplaceAll(e.Field, "_", "-"): true}
	var parsed []string
	if obj, order, ok := jsonObjectInOrder(f["_msg"]); ok {
		for _, k := range order {
			if !skip[k] {
				parsed = append(parsed, "p."+k+"="+fmt.Sprint(obj[k]))
			}
		}
	} else {
		for _, kv := range strings.Fields(f["_msg"]) {
			if k, v, ok := strings.Cut(kv, "="); ok && v != "" && !skip[k] {
				parsed = append(parsed, "p."+k+"="+v)
			}
		}
	}
	if !ordered {
		keys = append(keys, parsed...)
		sort.Strings(keys)
		return strings.Join(keys, "\x00")
	}
	sort.Strings(keys)
	return strings.Join(append(keys, parsed...), "\x00")
}

// jsonObjectInOrder decodes a JSON object and its top-level keys in the order the text holds them.
func jsonObjectInOrder(s string) (map[string]any, []string, bool) {
	var obj map[string]any
	if json.Unmarshal([]byte(s), &obj) != nil {
		return nil, nil, false
	}
	dec := json.NewDecoder(strings.NewReader(s))
	if _, err := dec.Token(); err != nil {
		return nil, nil, false
	}
	order := make([]string, 0, len(obj))
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, nil, false
		}
		k, _ := tok.(string)
		order = append(order, k)
		var skip json.RawMessage
		if err := dec.Decode(&skip); err != nil {
			return nil, nil, false
		}
	}
	return obj, order, true
}

// answerCapabilityProbe answers the proxy's feature probes (capability.Gates) as the emulated release does: a run for a
// gate the release carries, VictoriaLogs' refusal for one it lacks. An emulator that names no release gives no
// verdict (503), as an unreachable backend does.
func (e *Emulator) answerCapabilityProbe(w http.ResponseWriter, r *http.Request) bool {
	for _, g := range capability.Gates() {
		pr := g.Probe
		if pr == nil || r.URL.Path != pr.Path || r.FormValue("query") != pr.Query {
			continue
		}
		rel := capability.ParseRelease(e.Version)
		if !rel.Known {
			w.WriteHeader(http.StatusServiceUnavailable)
			return true
		}
		verdict := capability.VerdictOff
		if g.In(rel) {
			verdict = capability.VerdictOn
		}
		if verdict == pr.Accepted {
			_, _ = w.Write([]byte(`{"status":"success","data":{"resultType":"vector","result":[]}}`))
			return true
		}
		w.WriteHeader(pr.RefusalStatus[0])
		_, _ = w.Write([]byte(pr.RefusalText[0] + " (emulated refusal)"))
		return true
	}
	return false
}

// seriesCountRejected is the count of serveSeriesCount through the counting gate: the series and rows of the rows
// with a value (flag 0), and the rows whose value the conversion rejects (flag 1) as b.
const seriesCountRejected = `stats count_uniq_hash(` + seriesHashField + `) if (__lvp_bad:="0") as u, count() if (__lvp_bad:="0") as n, count() if (__lvp_bad:="1") as b`

// serveSeriesCount answers the bare root merge's count of the canonical series and their rows
// (`<base> [| limit N] | stats count_uniq_hash(__lvp_sid) as u, count() as n`) as VictoriaLogs' one row. A limit pipe
// keeps the first N rows in time order (VictoriaLogs keeps any N; the count is a lower bound either way). Through the
// counting gate (seriesCountRejected) the limit keeps the first N rows of every flag, and the row adds b.
func (e *Emulator) serveSeriesCount(w http.ResponseWriter, r *http.Request) {
	pipes := strings.Split(r.FormValue("query"), " | ")
	first := firstStatsPipe(pipes)
	if first < 0 {
		e.T.Fatalf("emulator: no stats pipe in %s", r.FormValue("query"))
	}
	limit := -1
	before := make([]string, 0, first)
	for _, pipe := range pipes[:first] {
		if n, ok := strings.CutPrefix(pipe, "limit "); ok {
			if v, err := strconv.Atoi(n); err == nil {
				limit = v
				continue
			}
		}
		before = append(before, pipe)
	}
	recs := e.statsRecs(r, before)
	sort.SliceStable(recs, func(i, j int) bool { return recs[i].t < recs[j].t })
	if limit >= 0 && len(recs) > limit {
		recs = recs[:limit]
	}
	if pipes[first] == seriesCountRejected {
		seen, n, bad := map[string]bool{}, 0, 0
		for _, rec := range recs {
			switch rec.f["__lvp_bad"] {
			case "0":
				seen[rec.f[seriesHashField]] = true
				n++
			case "1":
				bad++
			}
		}
		_, _ = fmt.Fprintf(w, `{"u":"%d","n":"%d","b":"%d"}`+"\n", len(seen), n, bad)
		return
	}
	seen := make(map[string]bool, len(recs))
	for _, rec := range recs {
		seen[rec.f[seriesHashField]] = true
	}
	_, _ = fmt.Fprintf(w, `{"u":"%d","n":"%d"}`+"\n", len(seen), len(recs))
}
