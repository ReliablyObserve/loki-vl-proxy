package proxy

import (
	"bufio"
	"bytes"
	"context"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/grafana/jsonparser"
	fj "github.com/valyala/fastjson"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// extractDropKeepFromAST is the keep/drop post-processing of a log query: the
// conditional drop matchers and bare names of its drop stages and its keep
// stages, read from the query's typed stages (its memoised parse,
// parsedLogQuery, which the plan's LogSelect holds as its stages). A query that
// is not a log query, or one the parser rejects, has none: the request
// validation answers a query the parser rejects before any log response is
// read, and a metric query has no log pipeline of its own to post-process.
func extractDropKeepFromAST(query string) (
	dropConds []translate.DropCondition,
	bareDropFields []string,
	keeps keepRules,
) {
	lq, err := parsedLogQuery(query)
	if err != nil {
		return
	}
	return dropKeepFromPipeline(lq.Pipeline)
}

// dropKeepFromPipeline extracts the drop and keep stages of a parsed pipeline.
func dropKeepFromPipeline(pipeline []logqlpkg.Stage) (
	dropConds []translate.DropCondition,
	bareDropFields []string,
	keeps keepRules,
) {
	for _, stage := range pipeline {
		if s, ok := stage.(*logqlpkg.DropStage); ok {
			bareDropFields = append(bareDropFields, s.Labels...)
			for _, m := range s.Matchers {
				dc, e := translate.NewDropCondition(m.Name, m.Op, m.Value)
				if e == nil {
					dropConds = append(dropConds, dc)
				}
			}
		}
	}
	return dropConds, bareDropFields, keepRulesOf(pipeline)
}

// proxyLogQuery fetches log lines from VictoriaLogs.
func (p *Proxy) proxyLogQuery(w http.ResponseWriter, r *http.Request, logsqlQuery string) {
	// Loki direction param: "forward" = oldest first, "backward" (default) = newest first
	var sortPipe string
	direction := r.FormValue("direction")
	if direction == "forward" {
		sortPipe = " | sort by (_time)"
	} else {
		sortPipe = " | sort by (_time desc)"
	}

	params := url.Values{}

	if s := r.FormValue("start"); s != "" {
		params.Set("start", formatVLTimestamp(s))
	}
	if e := r.FormValue("end"); e != "" {
		params.Set("end", formatVLTimestamp(e))
	}
	limit := r.FormValue("limit")
	if limit == "" {
		limit = strconv.Itoa(p.maxLines)
	}
	params.Set("limit", sanitizeLimit(limit, p.requestQueryLimits(r.Context()).MaxEntriesLimitPerQuery))
	// Rows a Loki label filter would not match are dropped before the limit
	// is applied to the response; further pages fill the rest. A level filter
	// over rows whose stored level the answer can hide takes part of the
	// refill budget up front (refillFirstPageLimit).
	exposure := p.lineFieldExposure(r.FormValue("query"))
	limitValue, _ := strconv.Atoi(params.Get("limit"))
	var order *logOrderObservation
	if p.logOrder != nil && !p.streamResponse && !exposure.filtersLineFields() {
		order, logsqlQuery = p.prepareLogOrderRead(r, limitValue, logsqlQuery)
		if order != nil && order.combined != nil {
			params.Set("limit", strconv.Itoa(order.combined.limit))
		}
	}
	params.Set("query", logsqlQuery+sortPipe)
	if exposure.filtersHiddenStoredLevel() {
		params.Set("limit", strconv.Itoa(p.refillFirstPageLimit(limitValue)))
	}

	resp, err := p.vlPost(r.Context(), "/select/logsql/query", params)
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return
	}
	defer resp.Body.Close()

	// Propagate VL error status to the client with Loki-compatible error format.
	if resp.StatusCode >= 400 {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		p.writeBackendError(w, r.Context(), resp.StatusCode, body)
		return
	}

	// Chunked streaming: flush partial results as they arrive from VL
	categorizedLabels := requestWantsCategorizedLabels(r)
	emitStructuredMetadata := p.shouldEmitStructuredMetadata(r)
	p.metrics.RecordTupleMode(tupleModeForRequest(categorizedLabels, emitStructuredMetadata))
	if exposure.filtersLineFields() {
		body, err := p.refillLineFieldRows(r.Context(), resp.Body, params, limitValue, direction == "forward", exposure,
			!categorizedLabels || !emitStructuredMetadata, func(ctx context.Context, next url.Values) (*http.Response, error) {
				return p.vlPost(ctx, "/select/logsql/query", next)
			})
		if err != nil {
			p.writeErr(w, r.Context(), err)
			return
		}
		resp.Body = io.NopCloser(bytes.NewReader(body))
	}
	// Formatting must run through the bounded template evaluator before writing
	// a response. The streaming path otherwise skips Go template functions.
	if p.streamResponse && !lineFormatTemplateRE.MatchString(r.FormValue("query")) {
		p.streamLogQuery(r.Context(), w, resp, r.FormValue("query"), categorizedLabels, emitStructuredMetadata)
		return
	}

	collectPatterns := p.patternsEnabled && p.patternsAutodetectFromQueries
	if resp.StatusCode != http.StatusOK {
		order = nil
	}
	streams, patterns, err := p.readStreamsWithOrder(order,
		r.Context(),
		resp.Body,
		r.FormValue("query"),
		r.FormValue("step"),
		categorizedLabels,
		emitStructuredMetadata,
		collectPatterns,
	)
	if err != nil {
		p.writeErr(w, r.Context(), err)
		return
	}
	if categorizedLabels && emitStructuredMetadata {
		streams = order.orderedPage(p, r, params, streams)
	}
	order.record(p, r)
	p.storeAutodetectedPatterns(
		r.Header.Get("X-Scope-OrgID"),
		p.fingerprintFromCtx(r.Context(), r),
		r.FormValue("query"),
		r.FormValue("start"),
		r.FormValue("end"),
		r.FormValue("step"),
		patterns,
	)

	// Apply derived fields (extract trace_id etc. from log lines)
	if len(p.derivedFields) > 0 {
		p.applyDerivedFields(streams)
	}

	// Apply proxy-side post-processing for Loki features VL doesn't natively support.
	// These are applied after VL returns results, implementing Loki behavior at the proxy.
	// TODO: Remove each when VL adds native equivalents.
	logqlQuery := r.FormValue("query")
	if strings.Contains(logqlQuery, "decolorize") {
		decolorizeStreams(streams)
	}
	streams, err = applyQueryLineFormat(r.Context(), streams, logqlQuery)
	if err != nil {
		p.writeErrorCtx(r.Context(), w, http.StatusBadRequest, err.Error())
		return
	}

	writeLokiStreamQueryResponse(w, streams, categorizedLabels)
}

// streamedLogWriter writes a streamed log query answer. The status line and the
// opening envelope go out with the first row that is part of the answer (or
// with the closing envelope of an answer that has none), so a body that is
// broken before then is answered with Loki's error. Once the envelope is out the
// 200 is sent and cannot be taken back: a failure then aborts the response,
// which a client sees as a broken connection, never as a complete answer.
type streamedLogWriter struct {
	p           *Proxy
	ctx         context.Context
	w           http.ResponseWriter
	flusher     http.Flusher
	canFlush    bool
	categorized bool
	opened      bool
	first       bool
}

func (s *streamedLogWriter) flush() {
	if s.canFlush {
		s.flusher.Flush()
	}
}

func (s *streamedLogWriter) open() {
	if s.opened {
		return
	}
	s.opened = true
	s.w.Header().Set("Content-Type", "application/json")
	s.w.Header().Set("Transfer-Encoding", "chunked")
	openEnvelope := `{"status":"success","data":{"resultType":"streams"`
	if s.categorized {
		openEnvelope += `,"encodingFlags":["categorize-labels"]`
	}
	openEnvelope += `,"result":[`
	s.w.Write([]byte(openEnvelope))
	s.flush()
}

// add writes one stream of the result.
func (s *streamedLogWriter) add(chunk []byte) {
	s.open()
	if !s.first {
		s.w.Write([]byte(","))
	}
	s.w.Write(chunk)
	s.first = false
	s.flush()
}

// finish closes the envelope of a complete answer.
func (s *streamedLogWriter) finish() {
	s.open()
	s.w.Write([]byte(`],"stats":{}}}`))
	s.flush()
}

// fail ends the answer after a failed backend read or a body that is not
// VictoriaLogs rows. Before the envelope it answers Loki's error and returns;
// after it, it does not return.
func (s *streamedLogWriter) fail(err error) {
	if !s.opened {
		s.p.writeErr(s.w, s.ctx, err)
		return
	}
	// A client that went away reads nothing, so its abort is not an error.
	level := slog.LevelError
	if upstreamErrorStatus(s.ctx, err) < http.StatusInternalServerError {
		level = slog.LevelInfo
	}
	if s.p.log != nil {
		s.p.log.Log(s.ctx, level, "streamed log query aborted after the response started", "upstream_error", err.Error())
	}
	s.p.metrics.RecordInternalOperation("stream_response", "aborted", 0)
	panic(http.ErrAbortHandler)
}

// bufferedDecoderReadsRow reports whether the buffered log decoder
// (vlReaderToLokiStreams) reads line as a row, a JSON object. The streamed
// decoder fails a body only on a line neither decoder reads, so the two never
// disagree on a body VictoriaLogs could send.
func bufferedDecoderReadsRow(line []byte) bool {
	var parser fj.Parser
	v, err := parser.ParseBytes(line)
	return err == nil && v.Type() == fj.TypeObject
}

// streamLogQuery streams VL NDJSON response as chunked Loki-compatible JSON.
func (p *Proxy) streamLogQuery(ctx context.Context, w http.ResponseWriter, resp *http.Response, originalQuery string, categorizedLabels bool, emitStructuredMetadata bool) {
	flusher, canFlush := w.(http.Flusher)
	out := &streamedLogWriter{p: p, ctx: ctx, w: w, flusher: flusher, canFlush: canFlush, categorized: categorizedLabels, first: true}

	scanner := bufio.NewScanner(resp.Body)
	// The same line cap as the buffered decoder (vlReaderToLokiStreams): the
	// buffer grows past its first 1 MiB only for a row that needs it.
	scanner.Buffer(make([]byte, 1024*1024), 8*1024*1024)

	exposureCache := make(map[string][]metadataFieldExposure, 16)
	dropConditions, bareDropFields, keeps := extractDropKeepFromAST(originalQuery)
	smBuf2 := metadataMapPool.Get().(map[string]string)
	pfBuf2 := metadataMapPool.Get().(map[string]string)
	defer func() {
		for k := range smBuf2 {
			delete(smBuf2, k)
		}
		for k := range pfBuf2 {
			delete(pfBuf2, k)
		}
		metadataMapPool.Put(smBuf2)
		metadataMapPool.Put(pfBuf2)
	}()

	captureFields := regexpCaptureFields(originalQuery)
	jsonLineErrors := logQueryJSONLineErrors(originalQuery)
	lineFields := logQueryLineFields(originalQuery)
	classifyAsParsed := hasLabelParserStage(originalQuery)
	exposure := p.lineFieldExposure(originalQuery)
	rowLines := rowLineFieldsOf(exposure, lineFields)
	mergeParsed := mergesParsedStreamLabels(classifyAsParsed, categorizedLabels, emitStructuredMetadata)
	mergeParsed, captureFields, mergeMetadata := exposure.streamLabelMerge(mergeParsed, captureFields, categorizedLabels, emitStructuredMetadata)
	levelAsMetadata := categorizedLabels && emitStructuredMetadata
	levelStages := newLevelDropKeep(bareDropFields, keeps)
	lt := p.labelsFor(ctx)
	for scanner.Scan() {
		line := bytes.Trim(scanner.Bytes(), " \t\r") // the buffered decoder trims the same bytes
		if len(line) == 0 {
			continue
		}

		var entry map[string]interface{}
		if err := stdjson.Unmarshal(line, &entry); err != nil || entry == nil {
			if !bufferedDecoderReadsRow(line) {
				out.fail(errVLBodyNotJSON)
				return
			}
			// Not valid JSON, but a row the buffered decoder reads (an escape
			// the JSON grammar does not have): skipped as before, and never
			// sent by VictoriaLogs.
			continue
		}

		timeStr, ok := stringifyEntryValue(entry["_time"])
		if !ok || timeStr == "" {
			continue
		}
		msg, _ := stringifyEntryValue(entry["_msg"])
		streamLabels := parseStreamLabels(asString(entry["_stream"]))
		msg = storedLogLineFromEntry(msg, entry, streamLabels, forRowMsg(rowLines, msg), p.defaultMsgValue())

		tsNanos, ok := formatEntryTimestamp(timeStr)
		if !ok {
			continue
		}

		labels, structuredMetadata, parsedFields, drop := p.classifyEntryFieldsWithFlags(entry, streamLabels, classifyAsParsed, exposure, exposureCache, smBuf2, pfBuf2, keeps...)
		if drop {
			continue
		}
		if levelAsMetadata {
			labels, structuredMetadata, parsedFields = moveLevelsToMetadata(labels, streamLabels, structuredMetadata, parsedFields, smBuf2, pfBuf2, classifyAsParsed)
		}
		if name := detectedLevelName(streamLabels); !levelStages.keepsEntry(name, labels, structuredMetadata) {
			delete(labels, name)
			delete(structuredMetadata, name)
		}
		parsedFields = promoteRegexpCaptureFields(captureFields, structuredMetadata, parsedFields)
		if line, ok := p.jsonParserLineOfEntry(entry, msg); ok {
			parsedFields = setJSONLineErrorLabels(jsonLineErrors, line, parsedFields, pfBuf2)
		}
		if len(dropConditions) > 0 {
			applyDropConditions(dropConditions, structuredMetadata, parsedFields)
		}
		dropEntryFields(bareDropFields, structuredMetadata, parsedFields)
		keeps.entry(structuredMetadata, parsedFields, lt)
		translatedLabels := labels
		if !lt.IsPassthrough() {
			translatedLabels = lt.TranslateStreamLabelsMap(labels)
		}
		ensureSyntheticServiceName(translatedLabels)
		if named := p.storedBothNames(translatedLabels); named != nil {
			translatedLabels = named
		}
		// Apply drop conditions to stream labels: Loki | drop field=value removes the
		// field from the label set when the value matches, even for stream labels.
		if len(dropConditions) > 0 {
			if _, newLabels, changed := applyDropConditionsToStreamLabels(dropConditions, streamLabels, translatedLabels, lt); changed {
				translatedLabels = newLabels
			}
		}
		// Apply bare-field drop to stream labels, then the keep stages.
		// | drop f removes f from the stream label set unconditionally.
		if len(bareDropFields) > 0 {
			if _, newLabels, changed := applyBareDropToStreamLabels(bareDropFields, streamLabels, translatedLabels, lt); changed {
				translatedLabels = newLabels
			}
		}
		if len(keeps) > 0 {
			if newLabels, changed := keeps.streamLabels(translatedLabels, lt); changed {
				translatedLabels = newLabels
			}
		}

		if mergeMetadata {
			parsedFields = mergeMetadataIntoParsed(structuredMetadata, parsedFields, pfBuf2)
		}
		translatedLabels, _ = mergeExtractedStreamLabels(translatedLabels, parsedFields, mergeParsed, captureFields)
		stream := map[string]interface{}{
			"stream": translatedLabels,
			"values": buildStreamValues(tsNanos, msg, structuredMetadata, parsedFields, emitStructuredMetadata, categorizedLabels),
		}

		chunk, _ := stdjson.Marshal(stream)
		out.add(chunk)
	}
	if err := scanner.Err(); err != nil {
		out.fail(err)
		return
	}
	out.finish()
}

// applyDerivedFields extracts values from log lines using regex and adds them as labels.
// This enables Grafana's "Derived fields" feature for trace linking.
func (p *Proxy) applyDerivedFields(streams []map[string]interface{}) {
	// Pre-compile regexes
	type compiledDF struct {
		name string
		re   *regexp.Regexp
		url  string
	}
	compiled := make([]compiledDF, 0, len(p.derivedFields))
	for _, df := range p.derivedFields {
		re, err := regexp.Compile(df.MatcherRegex)
		if err != nil {
			p.log.Warn("invalid derived field regex", "name", df.Name, "error", err)
			continue
		}
		compiled = append(compiled, compiledDF{name: df.Name, re: re, url: df.URL})
	}

	for _, stream := range streams {
		values, ok := stream["values"].([]interface{})
		if !ok {
			continue
		}
		labels := streamStringMap(stream["stream"])
		if labels == nil {
			continue
		}

		for _, val := range values {
			pair, ok := val.([]interface{})
			if !ok || len(pair) < 2 {
				continue
			}
			line, ok := pair[1].(string)
			if !ok {
				continue
			}
			for _, cdf := range compiled {
				matches := cdf.re.FindStringSubmatch(line)
				if len(matches) > 1 {
					// Use first capture group as the value
					labels[cdf.name] = matches[1]
				} else if len(matches) == 1 {
					// Full match, no capture group
					labels[cdf.name] = matches[0]
				}
			}
		}
	}
}

func streamStringMap(value interface{}) map[string]string {
	switch labels := value.(type) {
	case map[string]string:
		return labels
	case map[string]interface{}:
		result := make(map[string]string, len(labels))
		for k, v := range labels {
			if s, ok := v.(string); ok {
				result[k] = s
			}
		}
		return result
	default:
		return nil
	}
}

// --- Response converters ---

const emptyLokiLabels = `{"status":"success"}`

// Loki omits data for an empty list. Encode non-empty lists into one
// buffer sized up front, byte for byte what json.Marshal of the response map writes:
// a large answer (hundreds of thousands of pod values) is written without
// the encoder's buffer growth.
func lokiLabelsResponse(labels []string) []byte {
	if len(labels) == 0 {
		return []byte(emptyLokiLabels + "\n")
	}
	size := len(`{"data":[],"status":"success"}`)
	for _, label := range labels {
		size += len(label) + 3
	}
	buf := make([]byte, 0, size)
	buf = append(buf, `{"data":[`...)
	for i, label := range labels {
		if i > 0 {
			buf = append(buf, ',')
		}
		buf = appendMarshaledJSONString(buf, label)
	}
	return append(buf, `],"status":"success"}`...)
}

// jsonPlainString reports whether json.Marshal writes s as s between quotes:
// printable ASCII without '"', '\\' or the HTML characters it escapes.
func jsonPlainString(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < 0x20 || c > 0x7e || c == '"' || c == '\\' || c == '<' || c == '>' || c == '&' {
			return false
		}
	}
	return true
}

// appendMarshaledJSONString appends s exactly as json.Marshal encodes it.
func appendMarshaledJSONString(buf []byte, s string) []byte {
	if jsonPlainString(s) {
		buf = append(buf, '"')
		buf = append(buf, s...)
		return append(buf, '"')
	}
	quoted, _ := stdjson.Marshal(s)
	return append(buf, quoted...)
}

// jsonStringLen is len(json.Marshal(s)), without encoding a plain string.
func jsonStringLen(s string) int {
	if jsonPlainString(s) {
		return len(s) + 2
	}
	quoted, _ := stdjson.Marshal(s)
	return len(quoted)
}

var scannerBufPool = sync.Pool{
	New: func() interface{} {
		buf := make([]byte, 0, 64*1024)
		return &buf
	},
}

// vlEntryPool pools map[string]interface{} to reduce GC pressure in NDJSON parsing.
var vlEntryPool = sync.Pool{
	New: func() interface{} {
		return make(map[string]interface{}, 8)
	},
}

// vlFJParserPool pools fastjson.Parser instances for the vlReaderToLokiStreams hot path.
// fastjson.Parser holds an internal buffer that is reused across ParseBytes calls,
// giving zero heap allocations per entry vs gojson's 33 allocs/op.
var vlFJParserPool fj.ParserPool

// metadataMapPool pools map[string]string used for per-entry structured metadata
// and parsed fields in vlReaderToLokiStreams. The maps are reused across log
// entries within a single response; metadataFieldMap copies content before the
// map is cleared, so reuse is safe.
var metadataMapPool = sync.Pool{
	New: func() interface{} {
		return make(map[string]string, 8)
	},
}

// vlLogsToLokiStreams converts VL newline-delimited JSON logs to Loki streams format.
// Optimized: byte scanning, pooled maps, pre-allocated slices.
func vlLogsToLokiStreams(body []byte) []map[string]interface{} {
	type streamEntry struct {
		Labels   map[string]string
		Values   [][]string // [[timestamp_ns, line], ...]
		lastTs   string
		hasDupTs bool
	}
	// Estimate line count from body size (~200 bytes/line average)
	estimatedLines := len(body)/200 + 1
	streamMap := make(map[string]*streamEntry, estimatedLines/10+1)
	streamOrder := make([]string, 0, estimatedLines/10+1)

	// Scan lines without copying the entire body to a string.
	start := 0
	for start < len(body) {
		end := start
		for end < len(body) && body[end] != '\n' {
			end++
		}
		line := body[start:end]
		if end < len(body) {
			start = end + 1
		} else {
			start = len(body)
		}

		// Trim whitespace (avoid bytes.TrimSpace allocation)
		for len(line) > 0 && (line[0] == ' ' || line[0] == '\t' || line[0] == '\r') {
			line = line[1:]
		}
		for len(line) > 0 && (line[len(line)-1] == ' ' || line[len(line)-1] == '\t' || line[len(line)-1] == '\r') {
			line = line[:len(line)-1]
		}
		if len(line) == 0 {
			continue
		}

		// Use pooled map to reduce allocations
		entry := vlEntryPool.Get().(map[string]interface{})
		for k := range entry {
			delete(entry, k) // clear reused map
		}
		if err := stdjson.Unmarshal(line, &entry); err != nil {
			vlEntryPool.Put(entry)
			continue
		}

		// Extract _time, _msg, _stream, and remaining fields as labels
		timeStr, _ := entry["_time"].(string)
		msg, _ := stringifyEntryValue(entry["_msg"])
		if timeStr == "" {
			vlEntryPool.Put(entry)
			continue
		}

		// Parse time to nanoseconds
		ts, err := time.Parse(time.RFC3339Nano, timeStr)
		if err != nil {
			vlEntryPool.Put(entry)
			continue
		}
		tsNanos := strconv.FormatInt(ts.UnixNano(), 10)

		tailStreamLabels := parseStreamLabels(asString(entry["_stream"]))
		msg = storedLogLineFromEntry(msg, entry, tailStreamLabels, nil, "")
		labels := buildEntryLabelsWithStream(entry, tailStreamLabels)
		streamKey := canonicalLabelsKey(labels)

		se, ok := streamMap[streamKey]
		if !ok {
			se = &streamEntry{
				Labels: labels,
				Values: make([][]string, 0),
			}
			streamMap[streamKey] = se
			streamOrder = append(streamOrder, streamKey)
		}

		// Return pooled entry after extracting all needed data
		vlEntryPool.Put(entry)

		if tsNanos == se.lastTs {
			se.hasDupTs = true
		}
		se.lastTs = tsNanos
		se.Values = append(se.Values, []string{tsNanos, msg})
	}

	// Sort streams by key for stable cross-stream ordering. VL returns entries
	// in non-deterministic stream order; without this, same-timestamp entries
	// from different streams reorder between requests.
	sort.Strings(streamOrder)
	result := make([]map[string]interface{}, 0, len(streamMap))
	for _, key := range streamOrder {
		se := streamMap[key]
		// Only tie-break entries with identical nanosecond timestamps by message
		// content. Different-timestamp entries are left in VL's returned order
		// (which already reflects the requested direction: ascending/descending).
		if se.hasDupTs {
			sort.SliceStable(se.Values, func(i, j int) bool {
				ti, tj := se.Values[i][0], se.Values[j][0]
				if ti != tj {
					return false
				}
				return se.Values[i][1] < se.Values[j][1]
			})
		}
		result = append(result, map[string]interface{}{
			"stream": se.Labels,
			"values": se.Values,
		})
	}
	return result
}

type cachedLogQueryStreamDescriptor struct {
	key              string            // canonicalLabelsKey(translatedLabels): the emitted stream identity
	streamLabels     map[string]string // labels parsed from _stream (shared, read-only)
	rawLabels        map[string]string
	translatedLabels map[string]string
	// staged holds the stream labels after the query's drop and keep stages,
	// read once per descriptor; nil for a query with no keep stage.
	staged *stagedStreamLabels
	// collisionLabels are the stream labels a parsed key collides with: the
	// translated labels, and in -field-mapping-label-mode both every name the
	// answer gives a mapped field the stream stores (bothCollisionLabels).
	collisionLabels map[string]string
	// bothNamed are the translated labels with every listed name of each
	// mapped field they carry, in -field-mapping-label-mode both
	// (storedBothNames): the stream labels a log line starts from before its
	// drop and keep stages. nil in the other modes; key is then theirs.
	bothNamed map[string]string
}

// emitLabels are the stream labels a log line of the stream starts from
// before its drop and keep stages: bothNamed when set.
func (d cachedLogQueryStreamDescriptor) emitLabels() map[string]string {
	if d.bothNamed != nil {
		return d.bothNamed
	}
	return d.translatedLabels
}

// stagedStreamLabels are a descriptor's translated labels after the drop and
// keep stages, and whether the stages changed them.
type stagedStreamLabels struct {
	read    bool
	labels  map[string]string
	changed bool
}

// finalLabels are the stream labels the entries of the stream are classified
// against (classifyEntryMetadataFields): collisionLabels when set.
func (d cachedLogQueryStreamDescriptor) finalLabels() map[string]string {
	if d.collisionLabels != nil {
		return d.collisionLabels
	}
	return d.translatedLabels
}

func (p *Proxy) vlReaderToLokiStreams(ctx context.Context, r io.Reader, originalQuery, step string, categorizedLabels bool, emitStructuredMetadata bool, collectPatterns bool) ([]map[string]interface{}, []map[string]interface{}, error) {
	return p.readStreamsWithOrder(nil, ctx, r, originalQuery, step, categorizedLabels, emitStructuredMetadata, collectPatterns)
}

//nolint:gocyclo // line-by-line VL→Loki stream conversion with categorized labels, structured metadata, dup-timestamp handling and optional pattern collection; branching is inherent to the conversion contract.
func (p *Proxy) readStreamsWithOrder(order *logOrderObservation, ctx context.Context, r io.Reader, originalQuery, step string, categorizedLabels bool, emitStructuredMetadata bool, collectPatterns bool) ([]map[string]interface{}, []map[string]interface{}, error) {
	type streamEntry struct {
		Labels   map[string]string
		Values   []interface{}
		lastTs   string
		hasDupTs bool
	}

	scanBufPtr := scannerBufPool.Get().(*[]byte)
	scanner := bufio.NewScanner(r)
	scanner.Buffer((*scanBufPtr)[:0], 8*1024*1024)
	defer func() {
		if cap(*scanBufPtr) <= 256*1024 {
			scannerBufPool.Put(scanBufPtr)
		}
	}()

	streamMap := make(map[string]*streamEntry, 32)
	streamOrder := make([]string, 0, 32)
	streamDescriptorCache := make(map[string]cachedLogQueryStreamDescriptor, 16)
	rowLevels := p.newLogRowLevels()
	lt := p.labelsFor(ctx)
	exposureCache := make(map[string][]metadataFieldExposure, 16)
	classifyAsParsed := hasLabelParserStage(originalQuery)
	exposure := p.lineFieldExposure(originalQuery)
	mergeParsed := mergesParsedStreamLabels(classifyAsParsed, categorizedLabels, emitStructuredMetadata)
	captureFields := regexpCaptureFields(originalQuery)
	jsonLineErrors := logQueryJSONLineErrors(originalQuery)
	mergeParsed, captureFields, mergeMetadata := exposure.streamLabelMerge(mergeParsed, captureFields, categorizedLabels, emitStructuredMetadata)
	lineFields := logQueryLineFields(originalQuery)
	rowLines := rowLineFieldsOf(exposure, lineFields)
	// classifyAsParsed is included so | json / | logfmt parsed fields are classified even
	// without emitStructuredMetadata or categorizedLabels (see resolveLogQueryStream).
	needsClassification := emitStructuredMetadata || categorizedLabels || classifyAsParsed || len(captureFields) > 0 || mergeMetadata || exposure.needsClassification()
	dropConditions, bareDropFields, keeps := extractDropKeepFromAST(originalQuery)
	// Loki returns detected_level with the stream labels, or as structured
	// metadata when the categorize-labels metadata is emitted.
	levelAsMetadata := categorizedLabels && emitStructuredMetadata
	levelStages := newLevelDropKeep(bareDropFields, keeps)

	var (
		miner        *patternMiner
		stepSeconds  int64
		patternCount int
	)
	if collectPatterns {
		miner = newPatternMiner()
		stepSeconds = parsePatternStepSeconds(step)
	}

	smBuf := metadataMapPool.Get().(map[string]string)
	pfBuf := metadataMapPool.Get().(map[string]string)
	defer func() {
		for k := range smBuf {
			delete(smBuf, k)
		}
		for k := range pfBuf {
			delete(pfBuf, k)
		}
		metadataMapPool.Put(smBuf)
		metadataMapPool.Put(pfBuf)
	}()

	badRows := 0
	for scanner.Scan() {
		line := scanner.Bytes()
		for len(line) > 0 && (line[0] == ' ' || line[0] == '\t' || line[0] == '\r') {
			line = line[1:]
		}
		for len(line) > 0 && (line[len(line)-1] == ' ' || line[len(line)-1] == '\t' || line[len(line)-1] == '\r') {
			line = line[:len(line)-1]
		}
		if len(line) == 0 {
			continue
		}

		if order != nil && order.combined != nil && order.combined.capture(line, order.limit) {
			continue
		}
		fjParser := vlFJParserPool.Get()
		fjVal, err := fjParser.ParseBytes(line)
		if err != nil {
			vlFJParserPool.Put(fjParser)
			badRows++
			continue
		}

		timeBytes := fjVal.GetStringBytes("_time")
		if len(timeBytes) == 0 {
			if order != nil {
				order.invalid = true
			}
			if fjVal.Type() != fj.TypeObject {
				badRows++ // a JSON value that is not a row
			}
			vlFJParserPool.Put(fjParser)
			continue
		}
		timeStr := string(timeBytes)
		tsNanos, ok := formatEntryTimestamp(timeStr)
		if !ok {
			if order != nil {
				order.invalid = true
			}
			vlFJParserPool.Put(fjParser)
			continue
		}
		fjObj, fjErr := fjVal.Object()
		if fjErr != nil {
			vlFJParserPool.Put(fjParser)
			continue
		}
		if order != nil {
			order.add(fjVal, tsNanos)
			if categorizedLabels && emitStructuredMetadata {
				order.observeRaw(line)
			}
		}
		rawStream := fjVal.GetStringBytes("_stream")
		rowStream := rowLevels.stream(rawStream)
		detected := rowLevels.fjRow(fjVal, fjObj, rowStream)
		rowFields := lineFields
		if rowLines.active {
			rowFields = forRowMsg(rowLines, fjVal.GetStringBytes("_msg"))
		}
		msg := storedLogLineFromFJ(fjVal, rowStream.labels, rowFields, p.defaultMsgValue())
		levelBytes := visibleStoredLevelFJ(fjVal, rowStream.labels, exposure, keeps)

		// Pass raw bytes to avoid string allocation on descriptor cache hits.
		// logRowStreamDescriptor uses m[string([]byte)] (zero-alloc lookup)
		// and only promotes to heap strings on cache miss (once per unique
		// stream and level pair).
		desc := p.logRowStreamDescriptor(lt, rawStream, rowStream, levelBytes, detected, levelAsMetadata, levelStages, streamDescriptorCache)

		// classifyEntryMetadataFieldsFJ returns smBuf/pfBuf directly (no copy).
		// buildStreamValue → metadataFieldMap copies them before the next iteration
		// clears the buffers. Do not move buildStreamValue below another classify call.
		// Standard Grafana requests have emitStructuredMetadata=false and categorizedLabels=false,
		// so skip the per-field visit entirely — buildStreamValue discards these maps anyway.
		var structuredMetadata, parsedFields map[string]string
		if needsClassification {
			var drop bool
			structuredMetadata, parsedFields, drop = p.classifyEntryMetadataFieldsFJ(fjObj, desc.rawLabels, desc.streamLabels, desc.finalLabels(), classifyAsParsed, exposure, exposureCache, smBuf, pfBuf)
			if drop {
				vlFJParserPool.Put(fjParser)
				continue
			}
			if levelAsMetadata {
				structuredMetadata = setDetectedLevelMetadata(structuredMetadata, smBuf, rowStream.labels, detected, levelStages)
			}
			parsedFields = promoteRegexpCaptureFields(captureFields, structuredMetadata, parsedFields)
			if line, ok := p.jsonParserLine(fjVal, msg); ok {
				parsedFields = setJSONLineErrorLabels(jsonLineErrors, line, parsedFields, pfBuf)
			}
			if len(dropConditions) > 0 {
				applyDropConditions(dropConditions, structuredMetadata, parsedFields)
			}
			if order != nil && order.drop != "" {
				v := structuredMetadata[order.drop]
				if v == "" || len(v) > order.keyBytes || (order.dropped != "" && order.dropped != v) {
					order.invalid = true
				} else {
					order.dropped = v
				}
			}
			dropEntryFields(bareDropFields, structuredMetadata, parsedFields)
			keeps.entry(structuredMetadata, parsedFields, lt)
			if mergeMetadata {
				parsedFields = mergeMetadataIntoParsed(structuredMetadata, parsedFields, pfBuf)
			}
		}
		streamKey, streamLabels := resolveLogQueryStream(
			desc, dropConditions, bareDropFields, keeps,
			parsedFields, mergeParsed, captureFields, lt,
		)
		se, ok := streamMap[streamKey]
		if !ok {
			se = &streamEntry{
				Labels: streamLabels,
				Values: make([]interface{}, 0, 8),
			}
			streamMap[streamKey] = se
			streamOrder = append(streamOrder, streamKey)
		}
		if tsNanos == se.lastTs {
			se.hasDupTs = true
		}
		se.lastTs = tsNanos
		se.Values = append(se.Values, buildStreamValue(tsNanos, msg, structuredMetadata, parsedFields, emitStructuredMetadata, categorizedLabels))

		if miner != nil {
			levelValue := patternLevel(detected)
			if unixSeconds, ok := parseFlexibleUnixSeconds(timeStr); ok {
				bucket := unixSeconds
				if stepSeconds > 0 {
					bucket = (bucket / stepSeconds) * stepSeconds
				}
				miner.Observe(levelValue, msg, bucket)
				patternCount++
			}
		}

		vlFJParserPool.Put(fjParser)
	}
	if err := scanner.Err(); err != nil {
		return nil, nil, err
	}
	if badRows > 0 {
		return nil, nil, errVLBodyNotJSON
	}

	sort.Strings(streamOrder)
	result := make([]map[string]interface{}, 0, len(streamMap))
	for _, key := range streamOrder {
		se := streamMap[key]
		if order != nil && len(streamOrder) == 1 {
			se.Values = order.uniqueRows(se.Values)
		}
		// Only tie-break entries with identical nanosecond timestamps by message
		// content. Different-timestamp entries are left in VL's returned order
		// (which already reflects the requested direction: ascending/descending).
		if se.hasDupTs && (order == nil || !order.multipleTimes) {
			sort.SliceStable(se.Values, func(i, j int) bool {
				vi, _ := se.Values[i].([]interface{})
				vj, _ := se.Values[j].([]interface{})
				if len(vi) < 2 || len(vj) < 2 {
					return false
				}
				ti, _ := vi[0].(string)
				tj, _ := vj[0].(string)
				if ti != tj {
					return false
				}
				msgi, _ := vi[1].(string)
				msgj, _ := vj[1].(string)
				return msgi < msgj
			})
		}
		result = append(result, map[string]interface{}{
			"stream": se.Labels,
			"values": se.Values,
		})
	}

	var patterns []map[string]interface{}
	if miner != nil && patternCount > 0 {
		patterns = buildPatternResponse(miner, maxPatternResponseLimit)
	}
	return result, patterns, nil
}

// visibleStoredLevelFJ is shared by the direct and windowed log converters.
// It leaves the field available for detected_level while preventing an
// unlisted line key from becoming a Loki response label.
func visibleStoredLevelFJ(row *fj.Value, streamLabels map[string]string, exposure *lineFieldExposure, keeps keepRules) []byte {
	level := row.GetStringBytes("level")
	if len(level) == 0 {
		return nil
	}
	if exposure == nil {
		return level
	}
	if _, onStream := streamLabels["level"]; onStream {
		return level
	}
	if keeps.removesLevel(level) || exposure.hidesStoredLineLevelFJ(row, streamLabels) {
		return nil
	}
	return level
}

// mergesParsedStreamLabels reports whether labels extracted by | json or
// | logfmt belong to the stream label set. Loki keys log streams by stream
// labels plus extracted labels, so Grafana's unwrap field picker
// (extractUnwrapLabelKeysFromDataFrame) sees numeric fields. With
// categorize-labels metadata, Loki keys streams by the stream labels only and
// returns extracted labels in each entry's "parsed" metadata instead.
func mergesParsedStreamLabels(classifyAsParsed, categorizedLabels, emitStructuredMetadata bool) bool {
	return classifyAsParsed && (!categorizedLabels || !emitStructuredMetadata)
}

// resolveLogQueryStream returns the stream key and labels one log entry is
// grouped under: the translated stream labels after stream-label | drop and
// | keep stages, extended with parser-extracted labels (when mergeParsed)
// and named regexp captures. The key is always canonicalLabelsKey of the
// returned labels, so entries with identical emitted labels share a stream.
// Every log-query path (single request, windowed fragments and their cache)
// derives stream identity here so they cannot drift.
func resolveLogQueryStream(
	desc cachedLogQueryStreamDescriptor,
	dropConditions []translate.DropCondition,
	bareDropFields []string,
	keeps keepRules,
	parsedFields map[string]string,
	mergeParsed bool,
	captureFields map[string]bool,
	lt *LabelTranslator,
) (string, map[string]string) {
	var streamLabels map[string]string
	var changed bool
	if staged := desc.staged; staged != nil && staged.read {
		streamLabels, changed = staged.labels, staged.changed
	} else {
		streamLabels, changed = stagedLabelsOf(desc, dropConditions, bareDropFields, keeps, lt)
		if staged != nil {
			*staged = stagedStreamLabels{read: true, labels: streamLabels, changed: changed}
		}
	}
	if merged, ok := mergeExtractedStreamLabels(streamLabels, parsedFields, mergeParsed, captureFields); ok {
		streamLabels, changed = merged, true
	}
	if !changed {
		return desc.key, streamLabels
	}
	return canonicalLabelsKey(streamLabels), streamLabels
}

// stagedLabelsOf is a descriptor's translated labels after the drop and keep
// stages, and whether they changed.
func stagedLabelsOf(
	desc cachedLogQueryStreamDescriptor,
	dropConditions []translate.DropCondition,
	bareDropFields []string,
	keeps keepRules,
	lt *LabelTranslator,
) (map[string]string, bool) {
	streamLabels := desc.emitLabels()
	changed := false
	// Loki's | drop field=value removes the field from the label set when the
	// value matches, including stream labels.
	if len(dropConditions) > 0 {
		if _, newLabels, ok := applyDropConditionsToStreamLabels(dropConditions, desc.rawLabels, streamLabels, lt); ok {
			streamLabels, changed = newLabels, true
		}
	}
	// | drop f removes f unconditionally; | keep removes any label it does not keep.
	if len(bareDropFields) > 0 {
		if _, newLabels, ok := applyBareDropToStreamLabels(bareDropFields, desc.rawLabels, streamLabels, lt); ok {
			streamLabels, changed = newLabels, true
		}
	}
	if len(keeps) > 0 {
		if newLabels, ok := keeps.streamLabels(streamLabels, lt); ok {
			streamLabels, changed = newLabels, true
		}
	}
	return streamLabels, changed
}

// mergeExtractedStreamLabels returns labels extended with parser-extracted
// fields (when mergeParsed) and named regexp captures. ok is false when labels
// are returned unchanged. The input map is never mutated: it is usually shared
// through the per-response stream descriptor cache.
func mergeExtractedStreamLabels(labels, parsedFields map[string]string, mergeParsed bool, captureFields map[string]bool) (map[string]string, bool) {
	if mergeParsed && len(parsedFields) > 0 {
		// Named captures were already promoted into parsedFields. The size hint
		// covers the stream labels only: an arithmetic hint over both maps is
		// reported as an input-derived allocation size.
		extLabels := make(map[string]string, len(labels))
		for k, v := range labels {
			extLabels[k] = v
		}
		for k, v := range parsedFields {
			extLabels[k] = v
		}
		return extLabels, true
	}
	for name := range captureFields {
		if _, ok := parsedFields[name]; ok {
			return mergeRegexpCaptureLabels(labels, parsedFields, captureFields), true
		}
	}
	return labels, false
}

// logRowLevels derives detected_level for the rows of one response and caches
// the parsed stream labels, with their level-like fields, per raw _stream.
type logRowLevels struct {
	bodyScan bool
	// defaultMsg is VictoriaLogs' customised -defaultMsgValue (see isVLMissingMsg).
	defaultMsg string
	streams    map[string]logRowStream
}

type logRowStream struct {
	labels map[string]string
	levels *levelFields
}

func (p *Proxy) newLogRowLevels() logRowLevels {
	return logRowLevels{
		bodyScan:   p == nil || p.detectedLevelBodyScan,
		defaultMsg: p.defaultMsgValue(),
		streams:    make(map[string]logRowStream, 16),
	}
}

// streamLabels returns the cached level-field view of already-parsed stream
// labels, so a per-row caller pays levelFieldsFromLabels once per distinct
// label set. The key must identify the labels, not only the stream: a row's
// stored level joins them, and two rows of one stream can carry different
// ones.
func (l *logRowLevels) streamLabels(key string, labels map[string]string) logRowStream {
	if l.streams == nil {
		l.streams = make(map[string]logRowStream, 16)
	}
	if s, ok := l.streams[key]; ok {
		return s
	}
	s := logRowStream{labels: labels, levels: levelFieldsFromLabels(labels)}
	l.streams[key] = s
	return s
}

// stream returns the parsed stream labels for a raw _stream value.
func (l *logRowLevels) stream(rawStream []byte) logRowStream {
	if s, ok := l.streams[string(rawStream)]; ok {
		return s
	}
	key := string(rawStream)
	s := logRowStream{labels: parseStreamLabels(key)}
	s.levels = levelFieldsFromLabels(s.labels)
	l.streams[key] = s
	return s
}

// levelFieldsFromLabels collects the level-like labels of a label set.
func levelFieldsFromLabels(labels map[string]string) *levelFields {
	f := &levelFields{}
	for k, v := range labels {
		if v == "" || !mayBeLevelField([]byte(k)) {
			continue
		}
		f.observe([]byte(k), []byte(v))
	}
	return f
}

// fjRow derives detected_level for one VictoriaLogs row; obj is row's object.
func (l *logRowLevels) fjRow(row *fj.Value, obj *fj.Object, s logRowStream) detectedLevel {
	var fields levelFields
	obj.Visit(func(k []byte, v *fj.Value) {
		if !mayBeLevelField(k) {
			return
		}
		if _, isStream := s.labels[string(k)]; isStream {
			return
		}
		fields.observe(k, v.GetStringBytes())
	})
	msg := row.GetStringBytes("_msg")
	if !isVLMissingMsgBytes(msg, l.defaultMsg) {
		return deriveRowLevel(s.levels, &fields, msg, false, l.bodyScan)
	}
	return l.unpackedRow(s, &fields, func() string { return storedLogLineFromFJ(row, s.labels, nil, l.defaultMsg) })
}

// mapRow is fjRow for a decoded row; msg is its stored _msg.
func (l *logRowLevels) mapRow(entry map[string]interface{}, msg string, s logRowStream) detectedLevel {
	var fields levelFields
	for k, v := range entry {
		value, ok := v.(string)
		if !ok || value == "" || !mayBeLevelField([]byte(k)) {
			continue
		}
		if _, isStream := s.labels[k]; isStream {
			continue
		}
		fields.observe([]byte(k), []byte(value))
	}
	if !isVLMissingMsg(msg, l.defaultMsg) {
		return deriveRowLevel(s.levels, &fields, []byte(msg), false, l.bodyScan)
	}
	return l.unpackedRow(s, &fields, func() string { return storedLogLineFromEntry(msg, entry, s.labels, nil, l.defaultMsg) })
}

// stringRow is mapRow for a row held as strings (the raw-row metric
// evaluator); the stream's labels are not repeated among its fields.
func (l *logRowLevels) stringRow(entry map[string]string, s logRowStream) detectedLevel {
	var fields levelFields
	for k, v := range entry {
		if v == "" || !mayBeLevelField([]byte(k)) {
			continue
		}
		if _, isStream := s.labels[k]; isStream {
			continue
		}
		fields.observe([]byte(k), []byte(v))
	}
	msg := entry["_msg"]
	if !isVLMissingMsg(msg, l.defaultMsg) {
		return deriveRowLevel(s.levels, &fields, []byte(msg), false, l.bodyScan)
	}
	return l.unpackedRow(s, &fields, func() string {
		decoded := make(map[string]interface{}, len(entry))
		for k, v := range entry {
			decoded[k] = v
		}
		return storedLogLineFromEntry(msg, decoded, s.labels, nil, l.defaultMsg)
	})
}

// unpackedRow derives detected_level for a row whose _msg is VictoriaLogs'
// missing-message value (built-in, -backend-default-msg-value, or empty): its
// fields came from a JSON body. The keyword scan reads the
// line rebuilt from those fields, as returned for the row; it is rebuilt only
// when no level field decides the value.
func (l *logRowLevels) unpackedRow(s logRowStream, fields *levelFields, line func() string) detectedLevel {
	d := deriveRowLevel(s.levels, fields, nil, true, false)
	if !l.bodyScan || d.canonical != levelUnknown {
		return d
	}
	return deriveRowLevel(s.levels, fields, []byte(line()), true, true)
}

// patternLevel is the /patterns level of an entry: Loki lowercases the
// entry's detected_level.
func patternLevel(d detectedLevel) string {
	if d.canonical != "" {
		return d.canonical
	}
	return strings.ToLower(string(d.raw))
}

// levelDropKeep records the bare | drop / | keep stages of a query for the
// derived detected_level label, which VictoriaLogs never stores.
type levelDropKeep struct {
	dropFields []string
	rules      keepRules
}

func newLevelDropKeep(bareDropFields []string, keeps keepRules) levelDropKeep {
	return levelDropKeep{dropFields: bareDropFields, rules: keeps}
}

// keeps reports whether the stages leave a label named name with value in place.
func (k levelDropKeep) keeps(name, value string) bool {
	for _, f := range k.dropFields {
		if f == name {
			return false
		}
	}
	for i := range k.rules {
		if !k.rules[i].keeps(name, value) {
			return false
		}
	}
	return true
}

// keepsEntry is keeps for the label of an entry that its stream labels or its
// structured metadata hold under name.
func (k levelDropKeep) keepsEntry(name string, labels, structuredMetadata map[string]string) bool {
	value, ok := structuredMetadata[name]
	if !ok {
		value = labels[name]
	}
	return k.keeps(name, value)
}

// setDetectedLevelMetadata adds the derived detected_level to an entry's
// structured metadata, using smBuf when the entry has none yet, unless a bare
// | drop / | keep stage removes it.
func setDetectedLevelMetadata(structuredMetadata, smBuf, streamLabels map[string]string, d detectedLevel, stages levelDropKeep) map[string]string {
	name := detectedLevelName(streamLabels)
	if !stages.keeps(name, d.String()) {
		return structuredMetadata
	}
	if structuredMetadata == nil {
		structuredMetadata = smBuf
	}
	structuredMetadata[name] = d.String()
	return structuredMetadata
}

// logRowStreamDescriptor returns the stream descriptor of a log row. With
// levelAsMetadata the stream labels are the stored stream fields only.
// Otherwise the raw level field and the derived detected_level join the
// stream labels, and entries with different values form separate streams.
func (p *Proxy) logRowStreamDescriptor(lt *LabelTranslator, rawStream []byte, s logRowStream, levelBytes []byte, d detectedLevel, levelAsMetadata bool, stages levelDropKeep, descriptorCache map[string]cachedLogQueryStreamDescriptor) cachedLogQueryStreamDescriptor {
	// Build the key "<stream>\x00<level>\x00<detected_level>" in a stack
	// buffer; m[string(key)] is a zero-alloc lookup, and append moves longer
	// keys to the heap instead of truncating them.
	var keyBuf [512]byte
	key := append(keyBuf[:0], rawStream...)
	trimmedLevel := bytes.TrimSpace(levelBytes)
	if !levelAsMetadata {
		key = append(key, 0)
		key = append(key, trimmedLevel...)
		key = append(key, 0)
		key = d.appendTo(key)
	}
	if desc, ok := descriptorCache[string(key)]; ok {
		return desc
	}

	rawLabels := cloneStringMap(s.labels)
	if !levelAsMetadata {
		if _, stored := s.labels["level"]; len(trimmedLevel) > 0 && !stored {
			rawLabels["level"] = string(trimmedLevel)
		}
		if name := detectedLevelName(s.labels); stages.keeps(name, d.String()) {
			rawLabels[name] = d.String()
		}
	}
	ensureSyntheticServiceName(rawLabels)

	translatedLabels := rawLabels
	if lt != nil && !lt.IsPassthrough() {
		translatedLabels = lt.TranslateStreamLabelsMap(rawLabels)
		ensureSyntheticServiceName(translatedLabels)
	}
	var staged *stagedStreamLabels
	if len(stages.rules) > 0 {
		staged = &stagedStreamLabels{}
	}
	desc := cachedLogQueryStreamDescriptor{
		staged:           staged,
		streamLabels:     s.labels,
		rawLabels:        rawLabels,
		translatedLabels: translatedLabels,
		collisionLabels:  p.bothCollisionLabels(rawLabels, translatedLabels),
		bothNamed:        p.storedBothNames(translatedLabels),
	}
	desc.key = canonicalLabelsKey(desc.emitLabels())
	descriptorCache[string(key)] = desc
	return desc
}

// maxPresizedStreamLabels bounds the size hint of a descriptor's label map; a
// larger stream just grows the map once.
const maxPresizedStreamLabels = 1 << 10

// logQueryStreamDescriptorMiss is the slow path of logQueryStreamDescriptor,
// used by the metric paths that group raw rows by stream and level: detected_level
// there takes the stream rule (ensureStreamDetectedLevel) until metric grouping
// derives it.
func (p *Proxy) logQueryStreamDescriptorMiss(lt *LabelTranslator, rawStream, level, cacheKey string, streamLabelCache map[string]map[string]string, descriptorCache map[string]cachedLogQueryStreamDescriptor) cachedLogQueryStreamDescriptor {
	baseLabels, ok := streamLabelCache[rawStream]
	if !ok {
		baseLabels = parseStreamLabels(rawStream)
		streamLabelCache[rawStream] = baseLabels
	}

	// Room for the labels added below (level, detected_level, service_name), so
	// the map is not grown and copied once they join.
	_, stored := baseLabels["level"]
	extra := 1
	if level != "" && !stored {
		extra++
	}
	if _, ok := baseLabels["service_name"]; !ok {
		extra++
	}
	size := len(baseLabels)
	if size < maxPresizedStreamLabels {
		size += extra
	}
	rawLabels := make(map[string]string, size)
	for k, v := range baseLabels {
		rawLabels[k] = v
	}
	if level != "" && !stored {
		rawLabels["level"] = level // a stream label level keeps its value (see logRowStreamDescriptor)
	}
	ensureStreamDetectedLevel(rawLabels, baseLabels)
	ensureSyntheticServiceName(rawLabels)

	passthrough := lt == nil || lt.IsPassthrough()
	translatedLabels := rawLabels
	if !passthrough {
		translatedLabels = lt.TranslateStreamLabelsMap(rawLabels)
		ensureStreamDetectedLevel(translatedLabels, baseLabels)
		ensureSyntheticServiceName(translatedLabels)
	}

	desc := cachedLogQueryStreamDescriptor{
		key:              canonicalLabelsKey(translatedLabels),
		streamLabels:     baseLabels,
		rawLabels:        rawLabels,
		translatedLabels: translatedLabels,
		collisionLabels:  p.bothCollisionLabels(rawLabels, translatedLabels),
	}
	descriptorCache[cacheKey] = desc
	return desc
}

func (p *Proxy) logQueryStreamDescriptor(lt *LabelTranslator, rawStream, level string, streamLabelCache map[string]map[string]string, descriptorCache map[string]cachedLogQueryStreamDescriptor) cachedLogQueryStreamDescriptor {
	cacheKey := rawStream + "\x00" + strings.TrimSpace(level)
	if desc, ok := descriptorCache[cacheKey]; ok {
		return desc
	}
	return p.logQueryStreamDescriptorMiss(lt, rawStream, strings.TrimSpace(level), cacheKey, streamLabelCache, descriptorCache)
}

// classifyEntryMetadataFields fills smBuf and pfBuf with structured metadata
// and parsed fields for the given log entry. Both buffers must be pre-allocated
// and are cleared before use; callers must copy or consume content before the
// next call (metadataFieldMap makes the required copy inside buildStreamValue).
// In the Loki-compatible profile (exposure set) a field named like a stream
// label is renamed name_extracted when it is an entry label of its own
// (lineFieldExposure.entryLabelName); streamOnly and finalLabels are the
// labels of _stream and the stream labels the entry carries.
func (p *Proxy) classifyEntryMetadataFields(entry map[string]interface{}, streamLabels, streamOnly, finalLabels map[string]string, exposure *lineFieldExposure, classifyAsParsed bool, exposureCache map[string][]metadataFieldExposure, smBuf, pfBuf map[string]string) (map[string]string, map[string]string) {
	for k := range smBuf {
		delete(smBuf, k)
	}
	for k := range pfBuf {
		delete(pfBuf, k)
	}

	// The row's line is read (and its JSON keys parsed) only when a field named
	// like a label of _stream is present, or a retained numeric error needs replay.
	var row lineRow
	lineMissing, rowReady := false, false
	if exposure != nil && len(exposure.numericPipeline) > 0 && (entry[errorLabel] != nil || entry[errorDetailsLabel] != nil) {
		msg, _ := stringifyEntryValue(entry["_msg"])
		if stored, ok := entry[translate.StoredLineField].(string); ok {
			msg = stored
		}
		if readsPlaceholderAsLine(exposure, msg) {
			msg = storedLogLineFromEntry(msg, entry, streamLabels, exposure.placeholderLineFields, exposure.defaultMsg)
		}
		row = lineRow{line: []byte(msg), keys: exposure.rowLineKeys([]byte(msg), maps.Keys(entry), streamLabels), stream: streamLabels, numericError: true}
		lineMissing, rowReady = isVLMissingMsg(msg, p.defaultMsgValue()), true
	}
	if exposure == nil {
		finalLabels = streamLabels
	}

	for key, value := range entry {
		if (key == errorLabel || key == errorDetailsLabel) && row.numericError {
			continue // reconstructed from the stored line, with Loki's error details
		}
		if isVLInternalField(key) || key == "_stream_id" || key == detectedLevelLabel {
			continue
		}
		if _, onStream := streamOnly[key]; onStream && exposure != nil && !rowReady {
			msg, _ := stringifyEntryValue(entry["_msg"])
			if readsPlaceholderAsLine(exposure, msg) {
				msg = storedLogLineFromEntry(msg, entry, streamLabels, exposure.placeholderLineFields, exposure.defaultMsg)
			}
			row = lineRow{line: []byte(msg), keys: exposure.rowLineKeys([]byte(msg), maps.Keys(entry), streamLabels), stream: streamLabels}
			lineMissing, rowReady = isVLMissingMsg(msg, p.defaultMsgValue()), true
		}
		stringValue, ok := stringifyEntryValue(value)
		if !ok || strings.TrimSpace(stringValue) == "" || exposure.repeatsLabel(key, stringValue, streamLabels, streamOnly, &row) {
			continue
		}
		for _, ex := range p.metadataFieldExposuresCached(key, exposureCache) {
			name, ok := exposure.entryLabelName(&row, key, stringValue, ex, classifyAsParsed, lineMissing, streamOnly, finalLabels)
			if !ok {
				continue
			}
			if classifyAsParsed {
				pfBuf[name] = stringValue
				continue
			}
			p.labelTranslator.setMetadata(smBuf, name, key, stringValue)
		}
	}

	if row.numericError {
		exposure.finishRow(&row, lineMissing, pfBuf, smBuf)
	}
	var sm, pf map[string]string
	if len(smBuf) > 0 {
		sm = smBuf
	}
	if len(pfBuf) > 0 {
		pf = pfBuf
	}
	return sm, pf
}

// pendingField is a stored field waiting for classification; deferredStreamField
// is one named like a stream label, whose decision waits for the row's line.
type (
	pendingField        struct{ key, value string }
	deferredStreamField struct {
		key    string
		val    *fj.Value
		stream string
	}
)

// resolveStreamKeyFields adds to pending the deferred fields that are entry
// labels of their own (skipsStreamKeyField says which are not).
func (e *lineFieldExposure) resolveStreamKeyFields(pending []pendingField, deferred []deferredStreamField, lineKeys map[string]bool, line []byte) []pendingField {
	for _, d := range deferred {
		if e.skipsStreamKeyField(d.key, d.val.GetStringBytes(), d.stream, lineKeys, line) {
			continue
		}
		if sv, ok := stringifyFJValue(d.val); ok && strings.TrimSpace(sv) != "" {
			pending = append(pending, pendingField{d.key, sv})
		}
	}
	return pending
}

// classifyEntryMetadataFieldsFJ is the fastjson variant of classifyEntryMetadataFields.
// It uses fj.Object.Visit to iterate fields without allocating a map[string]interface{}.
//
// Classification strategy:
//   - Fields present in the _msg JSON content → parsedFields (extracted by a log parser stage)
//   - Fields not in _msg but not stream labels → structuredMetadata (pushed as OTel structured metadata)
//   - Falls back to classifyAsParsed when _msg is not JSON (logfmt, nginx, etc.)
//
// This matches Loki's behavior: Loki stores structured metadata separately and only
// JSON/logfmt parser stages produce parsed fields, regardless of the query parser stage.
func (p *Proxy) classifyEntryMetadataFieldsFJ(obj *fj.Object, streamLabels, streamOnly, finalLabels map[string]string, classifyAsParsed bool, exposure *lineFieldExposure, exposureCache map[string][]metadataFieldExposure, smBuf, pfBuf map[string]string) (map[string]string, map[string]string, bool) {
	for k := range smBuf {
		delete(smBuf, k)
	}
	for k := range pfBuf {
		delete(pfBuf, k)
	}

	// Pass 1: collect non-stream fields and extract _msg raw bytes.
	var pendingFields []pendingField
	var msgRaw, storedLine []byte
	numericError := false
	// A stored field named like a stream label is an entry label of its own
	// only when it differs from the stream label or a stage reads that key from
	// the line (entryLabelName): it is decided once the line is known.
	var deferredBuf [8]deferredStreamField
	deferred := deferredBuf[:0]
	obj.Visit(func(k []byte, val *fj.Value) {
		key := string(k)
		if exposure.numericErrorField(key) {
			numericError = numericError || len(val.GetStringBytes()) > 0
			return // reconstructed from the recorded conversion, without label-name sanitization
		}
		if key == "_msg" {
			msgRaw = val.GetStringBytes()
			return
		}
		if key == translate.StoredLineField {
			storedLine = val.GetStringBytes()
			return
		}
		if isVLInternalField(key) || key == "_stream_id" || key == detectedLevelLabel {
			return
		}
		if _, exists := streamLabels[key]; exists {
			stream, onStream := streamOnly[key]
			if exposure == nil || (key == "level" && !onStream) {
				return
			}
			if onStream {
				deferred = append(deferred, deferredStreamField{key, val, stream})
				return
			}
		}
		sv, ok := stringifyFJValue(val)
		if !ok || strings.TrimSpace(sv) == "" {
			return
		}
		pendingFields = append(pendingFields, pendingField{key, sv})
	})

	// Fields holding content of a JSON _msg are "parsed" (from the log line);
	// all other fields are "structured metadata" (pushed via OTel 3-tuple
	// metadata). The Loki-compatible profile reports only the line fields the
	// pipeline's stages expose (lineFieldExposure) and leaves out the rest.
	// A line_format VictoriaLogs ran rewrote _msg; the stored line it copied
	// aside first (translate.StoredLineField) is the line Loki parsed.
	if storedLine != nil {
		msgRaw = storedLine
	}
	placeholder := readsPlaceholderAsLine(exposure, msgRaw)
	if placeholder {
		msgRaw = []byte(rebuildLogLineFJ(obj, streamLabels, exposure.placeholderLineFields))
	}
	msgKeys := exposure.rowLineKeysFJ(msgRaw, obj, streamLabels)
	pendingFields = exposure.resolveStreamKeyFields(pendingFields, deferred, msgKeys, msgRaw)
	row := lineRow{line: msgRaw, keys: msgKeys, stream: streamLabels, placeholder: placeholder, numericError: numericError}
	var lineMissing bool
	if exposure != nil {
		lineMissing = isVLMissingMsgBytes(msgRaw, p.defaultMsgValue())
		if !lineMissing && exposure.filtersLineFields() && exposure.dropsRow(&row) {
			return nil, nil, true
		}
	}

	// Pass 2: classify each field.
	for _, f := range pendingFields {
		isParsed, hidden := classifyRowField(exposure, &row, f.key, f.value, lineMissing, classifyAsParsed)
		if hidden {
			continue
		}
		for _, ex := range p.metadataFieldExposuresCached(f.key, exposureCache) {
			name, ok := exposure.entryLabelName(&row, f.key, f.value, ex, isParsed, lineMissing, streamOnly, finalLabels)
			if !ok {
				continue
			}
			if isParsed {
				pfBuf[name] = f.value
			} else {
				p.labelTranslator.setMetadata(smBuf, name, f.key, f.value)
			}
		}
	}

	exposure.finishRow(&row, lineMissing, pfBuf, smBuf)

	var sm, pf map[string]string
	if len(smBuf) > 0 {
		sm = smBuf
	}
	if len(pfBuf) > 0 {
		pf = pfBuf
	}
	return sm, pf, false
}

// dropEntryFields removes the fields a bare `| drop f` names from the entry's
// structured metadata and parsed labels: VictoriaLogs deletes the stored
// field, which is not the one a parsed label Loki renamed f (name_extracted)
// is read from.
func dropEntryFields(fields []string, sm, pf map[string]string) {
	for _, f := range fields {
		delete(sm, f)
		delete(pf, f)
	}
}

// keepEntryFields removes the stored field the translated `| keep x_extracted`
// also keeps (translator.translateKeepStage keeps x for the proxy to rename)
// when the entry has no collision and x is no label Loki keeps.
func keepEntryFields(keep []string, sm, pf map[string]string) {
	for _, f := range keep {
		// The backend retains level to derive detected_level, but Loki's keep
		// stage must not expose that source field unless it was named too.
		if f == detectedLevelLabel && !slices.Contains(keep, "level") {
			delete(sm, "level")
			delete(pf, "level")
		}
		if base, ok := strings.CutSuffix(f, extractedSuffix); ok && !slices.Contains(keep, base) {
			delete(sm, base)
			delete(pf, base)
		}
	}
}

// applyDropConditions removes fields from sm/pf when the entry value matches a
// `| drop field=value` condition. Bare-field drops are handled by VL `| delete`.
func applyDropConditions(conds []translate.DropCondition, sm, pf map[string]string) {
	for _, dc := range conds {
		if sm != nil {
			if val, ok := sm[dc.Field]; ok && dc.Matches(val) {
				delete(sm, dc.Field)
			}
		}
		if pf != nil {
			if val, ok := pf[dc.Field]; ok && dc.Matches(val) {
				delete(pf, dc.Field)
			}
		}
	}
}

// applyDropConditionsToStreamLabels checks whether any drop condition matches a stream label.
// If any match, it returns a cloned translatedLabels map with those fields removed and a new
// canonical key.
//
// Under label-style=underscores, VL stores stream labels with dots (e.g. "service.name") but
// drop conditions use Loki underscore names (e.g. "service_name"). The lt translator is used
// to map condition field names back to their VL raw field names so both forms are matched and
// deleted correctly. lt may be nil for passthrough style.
func applyDropConditionsToStreamLabels(conds []translate.DropCondition, rawLabels, translatedLabels map[string]string, lt *LabelTranslator) (newKey string, newTranslated map[string]string, changed bool) {
	for _, dc := range conds {
		if val, ok := rawLabels[dc.Field]; ok && dc.Matches(val) {
			changed = true
			break
		}
		if lt != nil {
			if vlField := lt.ToVL(dc.Field); vlField != dc.Field {
				if val, ok := rawLabels[vlField]; ok && dc.Matches(val) {
					changed = true
					break
				}
			}
		}
	}
	if !changed {
		return "", nil, false
	}
	newTranslated = cloneStringMap(translatedLabels)
	newRaw := cloneStringMap(rawLabels)
	for _, dc := range conds {
		if val, ok := rawLabels[dc.Field]; ok && dc.Matches(val) {
			delete(newRaw, dc.Field)
			delete(newTranslated, dc.Field)
		}
		if lt != nil {
			if vlField := lt.ToVL(dc.Field); vlField != dc.Field {
				if val, ok := rawLabels[vlField]; ok && dc.Matches(val) {
					delete(newRaw, vlField)
					delete(newTranslated, dc.Field)
				}
			}
		}
	}
	return canonicalLabelsKey(newRaw), newTranslated, true
}

// applyBareDropToStreamLabels removes each bare-dropped field from the stream
// label set. Returns the new stream key, translated labels map, and whether any
// change occurred.
func applyBareDropToStreamLabels(
	dropFields []string,
	rawLabels, translatedLabels map[string]string,
	lt *LabelTranslator,
) (newKey string, newTranslated map[string]string, changed bool) {
	if len(dropFields) == 0 {
		return "", nil, false
	}

	// Build set structures for O(1) lookup.
	dropSet := make(map[string]struct{}, len(dropFields))
	for _, f := range dropFields {
		dropSet[f] = struct{}{}
		if lt != nil && f != detectedLevelLabel && !lt.bothNameSurvives(f, dropFields) {
			dropSet[lt.ToVL(f)] = struct{}{}
		}
	}

	// Determine which raw (VL dotted) labels to remove.
	toRemove := make(map[string]struct{})
	for rawKey := range rawLabels {
		if _, ok := dropSet[rawKey]; ok {
			toRemove[rawKey] = struct{}{}
		}
	}

	// Build new raw/translated maps without the removed keys.
	newRaw := make(map[string]string, len(rawLabels)-len(toRemove))
	for k, v := range rawLabels {
		if _, skip := toRemove[k]; !skip {
			newRaw[k] = v
		}
	}
	newTrans := make(map[string]string, len(translatedLabels))
	for k, v := range translatedLabels {
		// Find the VL key for this translated key.
		vlKey := k
		if lt != nil && k != detectedLevelLabel {
			vlKey = lt.ToVL(k)
		}
		if _, skip := toRemove[vlKey]; skip {
			continue
		}
		if _, drop := dropSet[k]; drop {
			continue
		}
		newTrans[k] = v
	}
	if len(toRemove) == 0 && len(newTrans) == len(translatedLabels) {
		return "", nil, false
	}

	// Rebuild the stream key from newRaw.
	key := canonicalLabelsKey(newRaw)
	return key, newTrans, true
}

// streamLabels returns the translated stream labels the keep stages leave, and
// whether any was removed. The input map is never mutated.
func (rules keepRules) streamLabels(translatedLabels map[string]string, lt *LabelTranslator) (map[string]string, bool) {
	var out map[string]string
	for name, value := range translatedLabels {
		stored := name
		if lt != nil && name != detectedLevelLabel {
			stored = lt.ToVL(name)
		}
		for i := range rules {
			if rules[i].keepsSpelled(name, stored, value) {
				continue
			}
			if out == nil {
				out = cloneStringMap(translatedLabels)
			}
			delete(out, name)
			break
		}
	}
	if out == nil {
		return translatedLabels, false
	}
	return out, true
}

func isSpecialKeepLabel(name string) bool {
	switch name {
	case "__error__", "__error_details__", "__preserve_error__":
		return true
	}
	return false
}

func (p *Proxy) metadataFieldExposuresCached(vlField string, exposureCache map[string][]metadataFieldExposure) []metadataFieldExposure {
	if exposureCache == nil {
		return p.metadataFieldExposures(vlField)
	}
	if exposures, ok := exposureCache[vlField]; ok {
		return exposures
	}
	exposures := p.metadataFieldExposures(vlField)
	exposureCache[vlField] = exposures
	return exposures
}

func cloneStringMap(src map[string]string) map[string]string {
	if len(src) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(src))
	for key, value := range src {
		out[key] = value
	}
	return out
}

func stringifyEntryValue(value interface{}) (string, bool) {
	if value == nil {
		return "", false
	}
	switch v := value.(type) {
	case string:
		return v, true
	case map[string]interface{}, []interface{}:
		// VL may parse JSON-looking _msg fields into objects; re-serialize to
		// preserve valid JSON so Grafana can pretty-print the log line.
		b, err := stdjson.Marshal(v)
		if err == nil {
			return string(b), true
		}
		return fmt.Sprintf("%v", v), true
	default:
		return fmt.Sprintf("%v", v), true
	}
}

// stringifyFJValue is the fastjson equivalent of stringifyEntryValue.
// It converts a *fj.Value to a string without heap allocations for the
// common string case. Objects and arrays are re-serialised as JSON to
// preserve the same behaviour as stringifyEntryValue.
func stringifyFJValue(v *fj.Value) (string, bool) {
	if v == nil {
		return "", false
	}
	switch v.Type() {
	case fj.TypeNull:
		return "", false
	case fj.TypeString:
		return string(v.GetStringBytes()), true
	case fj.TypeObject, fj.TypeArray:
		// Re-serialize with encoding/json to get HTML-safe output (<, >, & escaped),
		// matching stringifyEntryValue's stdjson.Marshal behaviour for nested objects.
		b, err := stdjson.Marshal(stdjson.RawMessage(v.MarshalTo(nil)))
		if err == nil {
			return string(b), true
		}
		return v.String(), true
	default:
		// Numbers and bools: v.String() produces "200", "true" — identical to fmt.Sprintf("%v").
		return v.String(), true
	}
}

func formatEntryTimestamp(timeStr string) (string, bool) {
	if parsed, err := time.Parse(time.RFC3339Nano, timeStr); err == nil {
		return strconv.FormatInt(parsed.UnixNano(), 10), true
	}
	if parsed, err := time.Parse(time.RFC3339, timeStr); err == nil {
		return strconv.FormatInt(parsed.UnixNano(), 10), true
	}
	if _, err := strconv.ParseInt(timeStr, 10, 64); err == nil {
		return timeStr, true
	}
	return "", false
}

func buildStreamValues(ts, msg string, structuredMetadata map[string]string, parsedFields map[string]string, emitStructuredMetadata bool, categorizedLabels bool) []interface{} {
	return []interface{}{buildStreamValue(ts, msg, structuredMetadata, parsedFields, emitStructuredMetadata, categorizedLabels)}
}

var emptyCategorizedMetadata = map[string]interface{}{}

// Most categorize-labels entries carry only their derived detected_level.
// Their metadata objects are shared read-only values, like
// emptyCategorizedMetadata, so those entries allocate no maps.
var (
	detectedLevelOnlyFields   = map[string]map[string]string{}
	detectedLevelOnlyMetadata = map[string]map[string]interface{}{}
)

func init() {
	for _, level := range []string{levelTrace, levelDebug, levelInfo, levelWarn, levelError, levelCritical, levelFatal, levelUnknown} {
		fields := map[string]string{detectedLevelLabel: level}
		detectedLevelOnlyFields[level] = fields
		detectedLevelOnlyMetadata[level] = map[string]interface{}{"structuredMetadata": fields}
	}
}

// detectedLevelOnlyValue returns the canonical level when fields hold nothing
// but a canonical detected_level.
func detectedLevelOnlyValue(fields map[string]string) (string, bool) {
	if len(fields) != 1 {
		return "", false
	}
	v, ok := fields[detectedLevelLabel]
	if !ok {
		return "", false
	}
	_, canonical := detectedLevelOnlyFields[v]
	return v, canonical
}

func buildStreamValue(ts, msg string, structuredMetadata map[string]string, parsedFields map[string]string, emitStructuredMetadata bool, categorizedLabels bool) interface{} {
	if !categorizedLabels {
		return []interface{}{ts, msg}
	}

	if emitStructuredMetadata {
		if level, ok := detectedLevelOnlyValue(structuredMetadata); ok && len(parsedFields) == 0 {
			return []interface{}{ts, msg, detectedLevelOnlyMetadata[level]}
		}
		metadata := make(map[string]interface{}, 2)
		if len(structuredMetadata) > 0 {
			metadata["structuredMetadata"] = metadataFieldMap(structuredMetadata)
		}
		if len(parsedFields) > 0 {
			metadata["parsed"] = metadataFieldMap(parsedFields)
		}
		if len(metadata) > 0 {
			return []interface{}{ts, msg, metadata}
		}
	}
	return []interface{}{ts, msg, emptyCategorizedMetadata}
}

// metadataFieldMap copies fields. The copy of a lone canonical detected_level
// is a shared read-only map.
func metadataFieldMap(fields map[string]string) map[string]string {
	if len(fields) == 0 {
		return nil
	}
	if level, ok := detectedLevelOnlyValue(fields); ok {
		return detectedLevelOnlyFields[level]
	}
	pairs := make(map[string]string, len(fields))
	for key, value := range fields {
		pairs[key] = value
	}
	return pairs
}

// moveLevelsToMetadata moves the derived detected_level, and a level that is
// not a stored stream field, from an entry's labels into its categorize-labels
// metadata.
func moveLevelsToMetadata(labels, streamLabels, structuredMetadata, parsedFields, smBuf, pfBuf map[string]string, classifyAsParsed bool) (map[string]string, map[string]string, map[string]string) {
	name := detectedLevelName(streamLabels)
	if v, ok := labels[name]; ok {
		delete(labels, name)
		if structuredMetadata == nil {
			structuredMetadata = smBuf
		}
		structuredMetadata[name] = v
	}
	if v, ok := labels["level"]; ok {
		if _, stored := streamLabels["level"]; !stored {
			delete(labels, "level")
			if classifyAsParsed {
				if parsedFields == nil {
					parsedFields = pfBuf
				}
				parsedFields["level"] = v
			} else {
				if structuredMetadata == nil {
					structuredMetadata = smBuf
				}
				structuredMetadata["level"] = v
			}
		}
	}
	return labels, structuredMetadata, parsedFields
}

// classifyEntryFields classifies log entry fields into stream labels, structured
// metadata, and parsed fields. smBuf and pfBuf are pre-allocated reusable maps
// that are cleared and filled; callers must copy content before the next call
// (buildStreamValue → metadataFieldMap makes the required copy). exposureCache
// is a per-batch cache keyed by VL field name to avoid repeated slice allocs.
// For tight per-entry loops use classifyEntryFieldsWithFlags instead to avoid
// recomputing parser flags and stream labels on every call.
func (p *Proxy) classifyEntryFields(entry map[string]interface{}, originalQuery string, exposureCache map[string][]metadataFieldExposure, smBuf, pfBuf map[string]string) (map[string]string, map[string]string, map[string]string) {
	classifyAsParsed := hasLabelParserStage(originalQuery)
	streamLabels := parseStreamLabels(asString(entry["_stream"]))
	labels, sm, pf, _ := p.classifyEntryFieldsWithFlags(entry, streamLabels, classifyAsParsed, p.lineFieldExposure(originalQuery), exposureCache, smBuf, pfBuf)
	return labels, sm, pf
}

// classifyEntryFieldsWithFlags is the hot-path variant of classifyEntryFields
// for tight per-entry loops where originalQuery and stream labels are constant.
// classifyAsParsed and streamLabels must be pre-computed once before the loop.
// drop reports that a label filter drops the row (lineFieldExposure.dropsRow).
func (p *Proxy) classifyEntryFieldsWithFlags(entry map[string]interface{}, streamLabels map[string]string, classifyAsParsed bool, exposure *lineFieldExposure, exposureCache map[string][]metadataFieldExposure, smBuf, pfBuf map[string]string, keeps ...keepRule) (labels, structuredMetadata, parsedFields map[string]string, drop bool) {
	labels = make(map[string]string, len(streamLabels))
	for k, v := range streamLabels {
		labels[k] = v
	}
	if _, stored := streamLabels["level"]; stored {
		// A stream label level keeps its value: a parser stage overwrites the
		// stored level field with the line's own.
	} else if value, ok := stringifyEntryValue(entry["level"]); ok && strings.TrimSpace(value) != "" {
		storedLine, _ := stringifyEntryValue(entry[translate.StoredLineField])
		if storedLine == "" {
			storedLine, _ = stringifyEntryValue(entry["_msg"])
		}
		if !exposure.hidesRowLevel(keeps, value, []byte(storedLine), maps.Keys(entry), streamLabels) {
			labels["level"] = value
		}
	}
	// Loki's detected_level for the stored row joins the stream labels.
	msg, _ := stringifyEntryValue(entry["_msg"])
	rows := logRowLevels{bodyScan: p.detectedLevelBodyScan, defaultMsg: p.defaultMsgValue()}
	row := logRowStream{labels: streamLabels, levels: levelFieldsFromLabels(streamLabels)}
	labels[detectedLevelName(streamLabels)] = rows.mapRow(entry, msg, row).String()
	ensureSyntheticServiceName(labels)

	for k := range smBuf {
		delete(smBuf, k)
	}
	for k := range pfBuf {
		delete(pfBuf, k)
	}
	// As classifyEntryMetadataFieldsFJ: fields holding content of a JSON line
	// are parsed (or left out when no stage exposes them), the others
	// structured metadata.
	// lr.line is set only for the exposure checks, so the conversion is
	// paid there alone.
	lr := lineRow{stream: labels, numericError: numericErrorEntry(entry)}
	var lineMissing bool
	if exposure != nil {
		if stored, ok := entry[translate.StoredLineField].(string); ok {
			msg = stored // the line before a line_format VictoriaLogs ran
		}
		if readsPlaceholderAsLine(exposure, msg) {
			msg = storedLogLineFromEntry(msg, entry, streamLabels, exposure.placeholderLineFields, exposure.defaultMsg)
			lr.placeholder = true
		}
		lr.line = []byte(msg)
		lr.keys = exposure.rowLineKeys(lr.line, maps.Keys(entry), streamLabels)
		lr.stream = streamLabels
		lineMissing = isVLMissingMsg(msg, p.defaultMsgValue())
		if !lineMissing && exposure.filtersLineFields() && exposure.dropsRow(&lr) {
			return labels, nil, nil, true
		}
		lr.stream = labels
	} else if classifyAsParsed {
		lr.keys = jsonLineKeys([]byte(msg))
	}

	for key, value := range entry {
		if exposure.numericErrorField(key) {
			continue
		}
		if isVLInternalField(key) || key == "_stream_id" || key == detectedLevelLabel {
			continue
		}
		stringValue, ok := stringifyEntryValue(value)
		if !ok || strings.TrimSpace(stringValue) == "" || exposure.repeatsLabel(key, stringValue, labels, streamLabels, &lr) {
			continue
		}
		isParsed, hidden := classifyRowField(exposure, &lr, key, stringValue, lineMissing, classifyAsParsed)
		if hidden {
			continue
		}
		for _, ex := range p.metadataFieldExposuresCached(key, exposureCache) {
			name, ok := exposure.entryLabelName(&lr, key, stringValue, ex, isParsed, lineMissing, streamLabels, labels)
			if !ok {
				continue
			}
			if isParsed {
				pfBuf[name] = stringValue
				continue
			}
			p.labelTranslator.setMetadata(smBuf, name, key, stringValue)
		}
	}

	exposure.finishRow(&lr, lineMissing, pfBuf, smBuf)

	var sm, pf map[string]string
	if len(smBuf) > 0 {
		sm = smBuf
	}
	if len(pfBuf) > 0 {
		pf = pfBuf
	}
	return labels, sm, pf, false
}

// streamLabelsCacheMu guards streamLabelsCache to prevent concurrent map writes.
// The cache avoids re-parsing the same _stream value (identical for all log lines
// in a stream), which was the top allocation hot path in pprof (10-15% of totals).
var (
	streamLabelsCacheMu sync.RWMutex
	streamLabelsCache   = make(map[string]map[string]string, 256)
)

// parseStreamLabels parses {key="value",key2="value2"} into a map.
// Results are cached by the raw string — _stream values repeat heavily across
// a result set, so the cache eliminates redundant allocations.
// Callers must not mutate the returned map.
func parseStreamLabels(s string) map[string]string {
	streamLabelsCacheMu.RLock()
	if m, ok := streamLabelsCache[s]; ok {
		streamLabelsCacheMu.RUnlock()
		return m
	}
	streamLabelsCacheMu.RUnlock()

	m := parseStreamLabelsUncached(s)

	streamLabelsCacheMu.Lock()
	// Bound cache size to avoid unbounded growth.
	if len(streamLabelsCache) < 4096 {
		streamLabelsCache[s] = m
	}
	streamLabelsCacheMu.Unlock()
	return m
}

// parseStreamLabelsUncached parses without cache lookup. Inlines the split loop
// to avoid allocating an intermediate []string of pairs.
func parseStreamLabelsUncached(s string) map[string]string {
	s = strings.Trim(s, "{}")
	if s == "" {
		return map[string]string{}
	}
	labels := make(map[string]string, 4)
	inQuote := false
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if inQuote && c == '\\' && i+1 < len(s) {
			i++
			continue
		}
		if c == '"' {
			inQuote = !inQuote
		}
		if c == ',' && !inQuote {
			appendLabelPair(s[start:i], labels)
			start = i + 1
		}
	}
	appendLabelPair(s[start:], labels)
	return labels
}

// appendLabelPair parses a single key="value" token into dst.
func appendLabelPair(pair string, dst map[string]string) {
	pair = strings.TrimSpace(pair)
	eq := strings.IndexByte(pair, '=')
	if eq <= 0 {
		return
	}
	k := strings.TrimSpace(pair[:eq])
	v := strings.TrimSpace(pair[eq+1:])
	if decoded, err := strconv.Unquote(v); err == nil {
		v = decoded
	} else {
		v = strings.Trim(v, `"`)
	}
	dst[k] = v
}

// wrapAsLokiResponse is a stats body as Loki's answer envelope. A body that is
// not one JSON document, or that is VictoriaLogs' error under a success status,
// is not an answer: it fails as Loki fails a call it could not complete (a
// typed backend failure; the body's words are for the log line only). The two
// fast paths take a body the proxy's own passes already wrapped, and return it
// unchecked.
func wrapAsLokiResponse(vlBody []byte, resultType string) ([]byte, error) {
	// Fast path A: body is already a complete Loki success response
	// {"status":"success","data":{"resultType":"...","result":[...]}}
	// This is the common case after trimStatsQRByTimeFJ / translateStatsResponseLabels
	// which reconstruct the outer envelope. Return as-is — zero allocations.
	if hasPrefix(vlBody, `{"status":"success","data":{"resultType":`) {
		return vlBody, nil
	}

	// Fast path B: VL returns {"data":{"resultType":"...","result":[...]}} without status.
	// normalizeLokiResultDataShape is a no-op when both "result" and "resultType" are present,
	// so just prepend the status field via a byte splice.
	if hasPrefix(vlBody, `{"data":{"resultType":`) {
		return append([]byte(`{"status":"success",`), vlBody[1:]...), nil
	}

	// VL stats endpoints return Prometheus-compatible format already.
	// Try to parse and re-wrap in Loki envelope.
	var promResp map[string]interface{}
	if err := stdjson.Unmarshal(vlBody, &promResp); err != nil {
		if len(bytes.TrimSpace(vlBody)) == 0 {
			// A body with nothing in it is an empty result, as every route
			// reading a VictoriaLogs body answers it.
			return lokiEmptyResultResponse(resultType), nil
		}
		return nil, statsBodyNotJSONFailure(err)
	}
	if promResp == nil {
		return nil, statsBodyNotJSONFailure(errors.New("null"))
	}

	// A VL error body with no writer to answer it (callers that have one
	// check vlStatsErrorBody first): VL may return {"error":"message"} or
	// {"status":"error","msg":"message"}.
	if msg, isErr := vlStatsErrorBody(vlBody); isErr {
		return nil, statsErrorBodyFailure(msg)
	}

	// If VL already returned status/data format, pass through
	if rawData, ok := promResp["data"]; ok {
		if dataMap, ok := rawData.(map[string]interface{}); ok {
			normalizeLokiResultDataShape(dataMap, resultType)
			dataBytes, _ := stdjson.Marshal(dataMap)
			return appendLokiSuccessEnvelope(dataBytes), nil
		}
		return lokiEmptyResultResponse(resultType), nil
	}

	normalizeLokiResultDataShape(promResp, resultType)

	dataBytes, _ := stdjson.Marshal(promResp)
	return appendLokiSuccessEnvelope(dataBytes), nil
}

// lokiEmptyResultResponse builds {"status":"success","data":{"resultType":"<resultType>","result":[]}}
// directly as bytes, avoiding the reflection-heavy stdjson.Marshal map encoder for this hot
// fallback path. resultType is JSON-escaped via appendJSONString.
func lokiEmptyResultResponse(resultType string) []byte {
	b := make([]byte, 0, 64+len(resultType))
	b = append(b, `{"status":"success","data":{"resultType":`...)
	b = appendJSONString(b, resultType)
	b = append(b, `,"result":[]}}`...)
	return b
}

// vlStatsErrorBody reports whether a stats body that arrived with a success
// status is VictoriaLogs' own error ({"error":"..."} or {"status":"error",...}),
// and returns its message for the log line. A caller with a response writer
// answers it through the error layer (writeErr) instead of wrapping it.
//
// A success answer can hold hundreds of thousands of series: only a body whose
// top-level keys may make it an error is decoded (vlStatsBodyMayBeError), and
// that decoding decides, so the answer is the decoding's for every body.
func vlStatsErrorBody(body []byte) (string, bool) {
	if !vlStatsBodyMayBeError(body) {
		return "", false
	}
	return vlStatsErrorBodyDecoded(body)
}

// errStatsErrorScanStop ends vlStatsBodyMayBeError's walk of the top-level keys.
var errStatsErrorScanStop = errors.New("stats error body candidate")

// vlStatsBodyMayBeError walks the top-level keys of body, skipping their
// values, and reports whether one may make it an error body: an "error" key, or
// a "status" key whose value is the string "error" (or a string it cannot
// read). It reports true for a body it cannot walk, so it never answers false
// for a body vlStatsErrorBodyDecoded calls an error.
func vlStatsBodyMayBeError(body []byte) bool {
	may := false
	err := jsonparser.ObjectEach(body, func(key, value []byte, kind jsonparser.ValueType, _ int) error {
		switch string(key) {
		case "error":
			may = true
		case "status":
			if kind == jsonparser.String {
				status, err := jsonparser.ParseString(value)
				may = err != nil || status == "error"
			}
		}
		if may {
			return errStatsErrorScanStop
		}
		return nil
	})
	return may || err != nil
}

// vlStatsErrorBodyDecoded is vlStatsErrorBody's decision on the decoded body.
func vlStatsErrorBodyDecoded(body []byte) (string, bool) {
	var promResp map[string]interface{}
	if stdjson.Unmarshal(body, &promResp) != nil {
		return "", false
	}
	if errMsg, ok := promResp["error"].(string); ok {
		return errMsg, true
	}
	if promResp["status"] == "error" {
		for _, key := range []string{"msg", "message", "error"} {
			if msg, ok := promResp[key].(string); ok {
				return msg, true
			}
		}
		return "", true
	}
	return "", false
}

// statsErrorBodyFailure is the failure of a stats body that is VictoriaLogs'
// error under a success status: Loki's failed-call 500. The message is the
// cause, for the log line only: it is never part of the text the client reads.
func statsErrorBodyFailure(msg string) *lokierr.Error {
	return lokierr.BackendFailed(fmt.Errorf("%w: %s", errVLStatsErrorBody, msg))
}

// statsBodyNotJSONFailure is the failure of a stats body, answered with a
// success status, that is empty, broken off or not JSON.
func statsBodyNotJSONFailure(cause error) *lokierr.Error {
	return lokierr.BackendFailed(fmt.Errorf("%w: %w", errStatsBodyNotJSON, cause))
}

// wrapStatsOrFail wraps a stats body as a Loki response, or answers a body that
// is not an answer (VictoriaLogs' error under a success status, or a body that
// is not JSON) through the error layer.
func (p *Proxy) wrapStatsOrFail(w http.ResponseWriter, ctx context.Context, body []byte, resultType string) ([]byte, bool) {
	if msg, isErr := vlStatsErrorBody(body); isErr {
		p.writeErr(w, ctx, statsErrorBodyFailure(msg))
		return nil, false
	}
	out, err := wrapAsLokiResponse(body, resultType)
	if err != nil {
		p.writeErr(w, ctx, err)
		return nil, false
	}
	return out, true
}

var (
	errVLStatsErrorBody = errors.New("backend answered a stats error body")
	errStatsBodyNotJSON = errors.New("backend answered a stats body that is not JSON")
)

// appendJSONString appends s as a JSON-encoded string to dst and returns the
// extended slice. Matches json.Marshal for HTML-safe output (escapes for <, >, &; no U+2028 /
// U+2029 escaping) and writes directly into a []byte.
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&' {
			continue
		}
		if start < i {
			dst = append(dst, s[start:i]...)
		}
		switch c {
		case '"':
			dst = append(dst, '\\', '"')
		case '\\':
			dst = append(dst, '\\', '\\')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		case '<':
			dst = append(dst, `\u003c`...)
		case '>':
			dst = append(dst, `\u003e`...)
		case '&':
			dst = append(dst, `\u0026`...)
		default:
			dst = append(dst, `\u00`...)
			dst = append(dst, "0123456789abcdef"[c>>4], "0123456789abcdef"[c&0xf])
		}
		start = i + 1
	}
	if start < len(s) {
		dst = append(dst, s[start:]...)
	}
	dst = append(dst, '"')
	return dst
}

// appendLokiSuccessEnvelope wraps already-marshaled data bytes in
// {"status":"success","data":<dataBytes>} via direct byte append, avoiding a
// second reflection-based stdjson.Marshal pass over a wrapper map.
func appendLokiSuccessEnvelope(dataBytes []byte) []byte {
	// Pre-allocate for the fixed envelope only; dataBytes is appended below.
	// Avoids integer overflow in size arithmetic while keeping the alloc tight.
	out := make([]byte, 0, 28)
	out = append(out, `{"status":"success","data":`...)
	out = append(out, dataBytes...)
	out = append(out, '}')
	return out
}

// hasPrefix reports whether vlBody starts with the literal prefix string.
func hasPrefix(vlBody []byte, prefix string) bool {
	if len(vlBody) < len(prefix) {
		return false
	}
	for i := 0; i < len(prefix); i++ {
		if vlBody[i] != prefix[i] {
			return false
		}
	}
	return true
}

// isVLDataResultTypeResponse returns true when vlBody is the compact VL format
// {"data":{"resultType":"...","result":[...]}} — the fast path for wrapAsLokiResponse.

func normalizeLokiResultDataShape(data map[string]interface{}, defaultResultType string) {
	if data == nil {
		return
	}

	if _, hasResult := data["result"]; !hasResult {
		if rawResults, ok := data["results"]; ok {
			data["result"] = rawResults
		} else {
			data["result"] = []interface{}{}
		}
	}

	currentResultType, _ := data["resultType"].(string)
	if strings.TrimSpace(currentResultType) == "" && strings.TrimSpace(defaultResultType) != "" {
		data["resultType"] = defaultResultType
	}
}

// --- VL hits response conversion helpers ---

type vlHitsResponse struct {
	Hits []struct {
		Fields     map[string]string `json:"fields"`
		Timestamps []vlTimestamp     `json:"timestamps"`
		Values     []int             `json:"values"`
		Total      int               `json:"total"`
	} `json:"hits"`
}

type vlTimestamp string

func (t *vlTimestamp) UnmarshalJSON(data []byte) error {
	if len(data) == 0 || string(data) == "null" {
		*t = ""
		return nil
	}
	if data[0] == '"' {
		var s string
		if err := stdjson.Unmarshal(data, &s); err != nil {
			return err
		}
		*t = vlTimestamp(s)
		return nil
	}
	var n stdjson.Number
	if err := stdjson.Unmarshal(data, &n); err != nil {
		return err
	}
	*t = vlTimestamp(n.String())
	return nil
}

// parseTimestampToUnix converts a VL timestamp (RFC3339 string or numeric) to Unix seconds.
func parseTimestampToUnix(ts string) float64 {
	if parsed, ok := parseFlexibleUnixSeconds(ts); ok {
		return float64(parsed)
	}
	return float64(time.Now().Unix())
}

func parseHits(body []byte) vlHitsResponse {
	var resp vlHitsResponse
	if err := stdjson.Unmarshal(body, &resp); err != nil {
		return vlHitsResponse{}
	}
	return resp
}

type requestedBucketRange struct {
	start int64
	end   int64
	step  int64
	count int
}

type bareParserMetricCompatSpec struct {
	funcName        string
	baseQuery       string
	rangeWindow     time.Duration
	rangeWindowExpr string
	unwrapField     string
	unwrapConv      string // "duration" or "bytes" when the unwrap uses a unit-conversion func
	quantile        float64
	// guardedSelect is the log query before a final unwrap when the plan writes its numeric, duration or size label
	// filter after a parser in the guarded form (guardedSelectBeforeUnwrap); empty otherwise.
	guardedSelect string
}

// readQuery is the log query the evaluator reads: the select before the final unwrap when its label filter is written
// in the guarded form, which marks the rows Loki fails to convert (the evaluator converts the unwrapped value itself),
// and the base query otherwise.
func (s bareParserMetricCompatSpec) readQuery() string {
	if s.guardedSelect != "" {
		return s.guardedSelect
	}
	return s.baseQuery
}

type bareParserMetricSample struct {
	tsNanos int64
	value   float64
}

type bareParserMetricSeries struct {
	metric  map[string]string
	samples []bareParserMetricSample
}

func formatVLTimestamp(ts string) string {
	// Loki sends Unix timestamps (seconds, milliseconds, or nanoseconds).
	// Grafana drilldown resource endpoints send RFC3339 timestamps, while
	// query endpoints usually send numeric Unix values. Normalize all numeric
	// inputs to Unix nanoseconds — VL log-query endpoints accept nanoseconds
	// but not milliseconds (13-digit values are misinterpreted as seconds).
	if integer, err := strconv.ParseInt(ts, 10, 64); err == nil {
		normalized := normalizeUnixNanos(integer)
		if normalized == integer {
			return ts // already nanoseconds — avoid allocation
		}
		return strconv.FormatInt(normalized, 10)
	}
	if floating, err := strconv.ParseFloat(ts, 64); err == nil {
		// Float seconds (Prometheus-style: "1700000000.5") — convert to nanoseconds.
		return strconv.FormatInt(int64(floating*1e9), 10)
	}
	if parsed, err := time.Parse(time.RFC3339Nano, ts); err == nil {
		return strconv.FormatInt(parsed.UnixNano(), 10)
	}
	if parsed, err := time.Parse(time.RFC3339, ts); err == nil {
		return strconv.FormatInt(parsed.UnixNano(), 10)
	}
	// RFC3339 timezone offsets (+HH:MM) decode as spaces when sent as raw
	// query-string '+' signs: HTTP decodes '+' as space. Restore the '+'.
	if strings.Contains(ts, " ") {
		restored := strings.Replace(ts, " ", "+", 1)
		if parsed, err := time.Parse(time.RFC3339Nano, restored); err == nil {
			return strconv.FormatInt(parsed.UnixNano(), 10)
		}
		if parsed, err := time.Parse(time.RFC3339, restored); err == nil {
			return strconv.FormatInt(parsed.UnixNano(), 10)
		}
	}
	return ts
}

// formatVLStep converts Loki's step parameter to VL duration format.
// Loki/Prometheus sends step as seconds (numeric string like "60") or duration ("1m").
// VL requires duration strings (e.g., "60s", "1m", "1h").
func formatVLStep(step string) string {
	step = strings.TrimSpace(step)
	if step == "" {
		return step
	}
	// If it's already a duration string (contains letter), pass through
	for _, ch := range step {
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') {
			// A decimal in front of the unit ("1.003s") is read by VictoriaLogs as
			// float*unit truncated (1002999999 ns); write the exact count instead.
			if d, ok := parsePositiveStepDuration(step); ok && strings.Contains(step, ".") {
				return exactVLDuration(d)
			}
			return step
		}
	}
	// Numeric-only: treat as seconds, append "s"
	if seconds, err := strconv.ParseFloat(step, 64); err == nil && seconds > 0 {
		return strconv.FormatFloat(seconds, 'f', -1, 64) + "s"
	}
	return step
}

func requestWantsCategorizedLabels(r *http.Request) bool {
	if r == nil {
		return false
	}
	for _, raw := range r.Header.Values("X-Loki-Response-Encoding-Flags") {
		for _, part := range strings.Split(raw, ",") {
			if strings.EqualFold(strings.TrimSpace(part), "categorize-labels") {
				return true
			}
		}
	}
	return false
}

func tupleModeForRequest(categorizedLabels bool, emitStructuredMetadata bool) string {
	if emitStructuredMetadata && categorizedLabels {
		return "categorize_labels_3tuple"
	}
	return "default_2tuple"
}

func (p *Proxy) shouldEmitStructuredMetadata(r *http.Request) bool {
	return p.emitStructuredMetadata && requestWantsCategorizedLabels(r)
}

// writeLokiStreamQueryResponse writes the Loki stream query JSON response
// directly to w without reflection. Avoids encoding/json traversal of
// map[string]interface{} and []interface{} for the common 2-tuple path.
func writeLokiStreamQueryResponse(w http.ResponseWriter, streams []map[string]interface{}, categorizedLabels bool) {
	buf := jsonBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	defer releaseJSONBuffer(buf)

	w.Header().Set("Content-Type", "application/json")
	if categorizedLabels {
		buf.WriteString(`{"status":"success","data":{"resultType":"streams","encodingFlags":["categorize-labels"],"result":[`)
	} else {
		buf.WriteString(`{"status":"success","data":{"resultType":"streams","result":[`)
	}
	for i, s := range streams {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.WriteString(`{"stream":`)
		writeStringMapJSON(buf, s["stream"])
		buf.WriteString(`,"values":[`)
		values, _ := s["values"].([]interface{})
		for j, v := range values {
			if j > 0 {
				buf.WriteByte(',')
			}
			writeLokiTupleJSON(buf, v, categorizedLabels)
		}
		buf.WriteString(`]}`)
	}
	buf.WriteString(`],"stats":{}}}`)
	w.Write(buf.Bytes())
}

// writeStringMapJSON writes a map[string]string value (passed as interface{})
// as a JSON object directly to buf using no reflection in the hot path.
func writeStringMapJSON(buf *bytes.Buffer, v interface{}) {
	m, ok := v.(map[string]string)
	if !ok {
		b, _ := stdjson.Marshal(v)
		buf.Write(b)
		return
	}
	buf.WriteByte('{')
	first := true
	for k, val := range m {
		if !first {
			buf.WriteByte(',')
		}
		first = false
		appendJSONStringToBuffer(buf, k)
		buf.WriteByte(':')
		appendJSONStringToBuffer(buf, val)
	}
	buf.WriteByte('}')
}

// writeLokiTupleJSON writes a single log entry tuple ([ts, msg] or [ts, msg, meta])
// to buf without reflection in the 2-tuple hot path.
func writeLokiTupleJSON(buf *bytes.Buffer, v interface{}, categorizedLabels bool) {
	pair, ok := v.([]interface{})
	if !ok || len(pair) < 2 {
		b, _ := stdjson.Marshal(v)
		buf.Write(b)
		return
	}
	ts, _ := pair[0].(string)
	msg, _ := pair[1].(string)
	buf.WriteByte('[')
	// Timestamps are nanosecond integers — no JSON escaping needed.
	buf.WriteByte('"')
	buf.WriteString(ts)
	buf.WriteByte('"')
	buf.WriteByte(',')
	appendJSONStringToBuffer(buf, msg)
	if categorizedLabels && len(pair) >= 3 {
		buf.WriteByte(',')
		b, _ := stdjson.Marshal(pair[2])
		buf.Write(b)
	}
	buf.WriteByte(']')
}

// appendJSONStringToBuffer writes s as a JSON-encoded string into buf.
// Handles JSON special characters inline; multi-byte UTF-8 passes through as-is
// since valid UTF-8 bytes ≥ 0x80 require no JSON escaping.
func appendJSONStringToBuffer(buf *bytes.Buffer, s string) {
	buf.WriteByte('"')
	start := 0
	for i := 0; i < len(s); i++ {
		c := s[i]
		// Characters that need escaping: controls < 0x20, backslash, double-quote,
		// and the HTML-safe set that json.Marshal escapes by default (<, >, &).
		if c >= 0x20 && c != '"' && c != '\\' && c != '<' && c != '>' && c != '&' {
			continue
		}
		if start < i {
			buf.WriteString(s[start:i])
		}
		switch c {
		case '"':
			buf.WriteString(`\"`)
		case '\\':
			buf.WriteString(`\\`)
		case '\n':
			buf.WriteString(`\n`)
		case '\r':
			buf.WriteString(`\r`)
		case '\t':
			buf.WriteString(`\t`)
		case '<':
			buf.WriteString(`\u003c`)
		case '>':
			buf.WriteString(`\u003e`)
		case '&':
			buf.WriteString(`\u0026`)
		default:
			buf.WriteString(`\u00`)
			buf.WriteByte("0123456789abcdef"[c>>4])
			buf.WriteByte("0123456789abcdef"[c&0xf])
		}
		start = i + 1
	}
	if start < len(s) {
		buf.WriteString(s[start:])
	}
	buf.WriteByte('"')
}
