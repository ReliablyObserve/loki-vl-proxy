package proxy

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// The raw-row evaluator of an ordered metric plan (collectOrderedJSONMetric) reads every row its fetch query selects:
// the selector, the line filters and the label filters before the first parser. A label filter after a parser
// (`| logfmt | ID="v"`) stays a stage of the evaluator, so on a large selector the read passes the decoded-body cap
// and the query fails although few rows can pass the filter.
//
// parsedValueRestriction narrows that read to a superset of the rows an exact filter `L="v"` after a parser can let
// through, with no change to the answer: the evaluator still applies every stage to the rows it reads, and a row the
// restriction leaves out is one the filter would drop. A row whose label L equals v after the parsers has v:
//
//   - from a parser: the value is the text of a JSON or logfmt value in the line. Without an escape, that text is
//     the value itself, so the line holds v (`~"v"`, the translator's |= filter). An escape \c the restriction does
//     not let through (escapeHazardFilters) decodes to a character that is not in v, so a value holding one is not v.
//     A logfmt value is the value of a key written in the line before '=' (logfmt keys have no escapes), so a line
//     whose escape can decode to v also holds that key, any Unicode spaces the label name trims, and '='
//     (logfmtKeyPattern). A line with an escape and without
//     the key gives no such value: a selector whose lines hold escapes elsewhere (a \u001b colour code, a \x
//     sequence) reads only the lines that also hold the key.
//     A JSON string or a Loki logfmt value turns an invalid UTF-8 byte or U+FFFD into a space or U+FFFD
//     (orderedJSONScalar, lokiLabelValue), so v must hold neither a space nor U+FFFD;
//   - from a stored field of the row (a stream label, structured metadata, or a field the label translation exposes
//     under the name L): the restriction keeps every row holding one of the field names that can expose L
//     (parsedValueStoredNames). Where a name it does not list could expose L (the underscore style sanitizes many
//     spellings to one label), the field names of the window are listed after the read and a name not covered sends
//     the request back to the full read.
//
// With -json-line-fields-as-line-keys, the evaluator reads a row whose _msg is VictoriaLogs' placeholder
// (placeholderMsg) against a line it rebuilds from the row's fields (placeholderRowLine), so the value can be in that
// line and not in _msg. Every other row has its stored _msg as its line, and the flag changes nothing else for it, so
// the proof above holds for it. For a placeholder row:
//
//   - after `| json` only (placeholderKeyClause): the rebuilt line is a flat JSON object of the row's stored fields
//     with string values (stream labels left out), so the parser gives L the stored value of a field whose key
//     sanitizes to L (orderedJSONLabelName), and a stream label or an exposed stored field named for L keeps its own
//     value. In both cases a field named for L holds v: the restriction keeps the placeholder rows where one of the
//     names it lists equals v (`N:="v"`), and only those. A listed field name whose key sanitizes to L and that the
//     restriction does not list sends the request to the full read, as for the stored names above. A label named
//     `name_extracted` keeps every placeholder row (the key of name gives it);
//   - after `| logfmt`: the parser reads the JSON text of the rebuilt line, so v can be the text of any field. The
//     restriction keeps every placeholder row, and the outcome is placeholders_kept, not restricted.
//
// Several such filters are all applied to every row (stages are a conjunction), so their restrictions are joined
// with AND. Plans the proof does not cover keep the full read: mixed parsers (#1877's route), an unpack or a
// projected JSON key, and the labels the read path derives (detected_level, level, service_name) or Loki reserves
// (a leading underscore).

// parsedValueEscapes are the escapes JSON strings and Loki's logfmt values decode (\uXXXX aside, which may decode to
// any character): the character after the backslash and the one it decodes to.
var parsedValueEscapes = [...][2]byte{{'"', '"'}, {'\\', '\\'}, {'/', '/'}, {'b', '\b'}, {'f', '\f'}, {'n', '\n'}, {'r', '\r'}, {'t', '\t'}}

// parsedValueFilter is one exact label filter after a parser that a restriction covers.
type parsedValueFilter struct {
	label, value string
}

// valueRestriction is the restriction of a plan's raw read (parsedValueRestriction).
type valueRestriction struct {
	filters []parsedValueFilter
	// stored holds, per label, the stored field names whose rows the restriction keeps.
	stored map[string][]string
	// verify reports that a field name the restriction does not list could expose a label (a translated label
	// style), so the window's field names are checked after the read.
	verify bool
	pipe   string
	// lt is the request's label translator view (labelsFor): the learned aliases of its tenant.
	lt *LabelTranslator
	// placeholderKeys holds the labels whose restriction narrows the placeholder rows to the ones a listed name
	// gives the value (-json-line-fields-as-line-keys after `| json` only): a listed field name whose key sanitizes
	// to such a label must be one the restriction lists.
	placeholderKeys map[string]bool
	// keepsPlaceholders reports that the read keeps every placeholder row (-json-line-fields-as-line-keys and no
	// label narrows them): its outcome is placeholders_kept.
	keepsPlaceholders bool
}

// jsonOnly reports a plan whose every parser is `| json`.
func (plan *orderedJSONMetricPlan) jsonOnly() bool {
	for _, stage := range plan.stages {
		if stage.parser && stage.logfmt {
			return false
		}
	}
	return true
}

// placeholderKeyClause is the restriction of the placeholder rows for filter f after `| json` only: one of the
// listed names equals the value.
func placeholderKeyClause(names []string, value string) logsql.FilterExpr {
	var keys logsql.FilterExpr
	for _, name := range names {
		exact := logsql.FieldExact(quoteLogsQLIdent(name), value)
		if keys == nil {
			keys = exact
		} else {
			keys = logsql.OrExpr{Left: keys, Right: exact}
		}
	}
	return keys
}

// parsedValueFilters returns the exact filters after a parser the restriction covers, nil when the plan has none or
// its pipeline is one the proof does not cover.
func (plan *orderedJSONMetricPlan) parsedValueFilters() []parsedValueFilter {
	if plan.mixedParsers {
		return nil
	}
	var out []parsedValueFilter
	parsed := false
	for _, stage := range plan.stages {
		switch {
		case stage.unpack || stage.jsonField != "":
			return nil
		case stage.parser:
			parsed = true
		case stage.filter != nil && parsed:
			if f, ok := parsedValueFilterOf(*stage.filter); ok && !slices.Contains(out, f) {
				out = append(out, f)
			}
		}
	}
	return out
}

// parsedValueFilterOf reports the filter when it is an exact, non-empty match the restriction can cover.
func parsedValueFilterOf(condition translate.DropCondition) (parsedValueFilter, bool) {
	if _, ip := condition.IPFilter("x"); ip || condition.Op != "=" {
		return parsedValueFilter{}, false
	}
	label, value := condition.Field, condition.Value
	if value == "" || !utf8.ValidString(value) ||
		strings.ContainsRune(value, utf8.RuneError) || strings.ContainsRune(value, ' ') {
		return parsedValueFilter{}, false
	}
	if label == "" || label[0] == '_' || label == detectedLevelLabel || label == "level" || label == "service_name" ||
		!orderedJSONPushdownLabelRE.MatchString(label) {
		return parsedValueFilter{}, false
	}
	return parsedValueFilter{label: label, value: value}, true
}

// escapeHazardFilters returns the filters of the lines holding an escape that may decode to a character of value: a
// backslash followed by any character but the escapes of parsedValueEscapes that are safe for value. An escape \c
// with decoded character d is safe when d is not in value and value does not hold both c and a backslash. The
// evaluator's decoders either decode such an escape to d (a quoted logfmt value, lokiLogfmtUnquote; a JSON string,
// orderedJSONScalar), so the label holds d and is not value, or keep its text as written (an unquoted logfmt value,
// lokiLogfmtValue), so the label is text of the line and the line holds value if the label is value (and the label
// holds both the backslash and c); none drops the backslash and keeps c alone. A JSON log line with a stack trace
// holds \n and \t: a value with an n or a t but no backslash (a service name) no longer keeps every such line. The
// letters stay out of the wide class (two regexps, which VictoriaLogs cannot merge back into one wide class holding
// the letters; see vlNotInRun).
func escapeHazardFilters(value string) []logsql.FilterExpr {
	var others, letters strings.Builder
	safe := map[byte]bool{}
	backslash := strings.IndexByte(value, '\\') >= 0
	for _, e := range parsedValueEscapes {
		if strings.IndexByte(value, e[1]) < 0 && (strings.IndexByte(value, e[0]) < 0 || !backslash) {
			safe[e[0]] = true
		}
	}
	for _, c := range []byte{'"', '\\', '/'} {
		if safe[c] {
			if c == '\\' {
				others.WriteByte('\\')
			}
			others.WriteByte(c)
		}
	}
	for c := byte('A'); c <= 'z'; c++ {
		if (c <= 'Z' || c >= 'a') && !safe[c] {
			letters.WriteByte(c)
		}
	}
	return []logsql.FilterExpr{
		logsql.Regexp{Pattern: `\\[^` + others.String() + `A-Za-z]`},
		logsql.Regexp{Pattern: `\\[` + letters.String() + `]`},
	}
}

// logfmtOnly reports a plan with at least one parser, every one of them `| logfmt`.
func (plan *orderedJSONMetricPlan) logfmtOnly() bool {
	parsers := 0
	for _, stage := range plan.stages {
		if stage.parser && !stage.logfmt {
			return false
		}
		if stage.parser {
			parsers++
		}
	}
	return parsers > 0
}

// logfmtKeyTrimmed is the text between a logfmt key and its '=' that the key's label name drops: U+0085 and the
// Unicode space classes, as Loki trims them (recorded, parsed_value_restriction_logfmt_key_ends) and as
// orderedJSONLabelName does (strings.TrimSpace). The ASCII spaces and controls end the key in the scanner.
const logfmtKeyTrimmed = `[\x{85}\p{Z}]*=`

// logfmtKeyPattern returns the regexp of the text `key=` for every logfmt key that can give label: the label with
// any character in place of each underscore (a decoder that sanitizes a key writes an underscore for each character
// a label name cannot hold), then any trimmed spaces (logfmtKeyTrimmed), and for a name_extracted label, the key of
// name too.
func logfmtKeyPattern(label string) string {
	keys := []string{label}
	if base, ok := strings.CutSuffix(label, extractedSuffix); ok && base != "" {
		keys = append(keys, base)
	}
	for i, key := range keys {
		parts := strings.Split(key, "_")
		for j, part := range parts {
			parts[j] = regexp.QuoteMeta(part)
		}
		keys[i] = strings.Join(parts, ".")
	}
	if len(keys) == 1 {
		return keys[0] + logfmtKeyTrimmed
	}
	return "(?:" + strings.Join(keys, "|") + ")" + logfmtKeyTrimmed
}

// parsedValueStoredNames returns the stored field names that expose label on the read path: the label itself, its
// VictoriaLogs spelling (a custom mapping, a known OTel name or a learned alias) and every field a custom mapping or
// an alias names it for.
func (p *Proxy) parsedValueStoredNames(lt *LabelTranslator, label string) []string {
	names := []string{label}
	if lt == nil {
		return names
	}
	add := func(name string) {
		if name != "" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	add(lt.ToVL(label))
	for _, name := range storedSpellingNames(lt, label) {
		add(name)
	}
	for vl, loki := range lt.vlToLoki {
		if loki == label {
			add(vl)
		}
	}
	for vl, aliases := range lt.aliases {
		if slices.Contains(aliases, label) {
			add(vl)
		}
	}
	sort.Strings(names[1:])
	return names
}

// parsedValueRestriction returns the restriction of the plan's raw read, nil when none applies.
func (p *Proxy) parsedValueRestriction(lt *LabelTranslator, plan *orderedJSONMetricPlan) *valueRestriction {
	filters := plan.parsedValueFilters()
	if len(filters) == 0 {
		return nil
	}
	r := &valueRestriction{filters: filters, stored: map[string][]string{}, lt: lt}
	r.verify = lt != nil && !lt.IsPassthrough()
	lineKeys, jsonOnly := p.jsonLineKeysActive(), plan.jsonOnly()
	var all logsql.FilterExpr
	for _, f := range filters {
		line, ok := translate.LineFilter(&logqlpkg.LineFilterStage{Op: logqlpkg.LineFilterContains, Value: f.value})
		if !ok || line == nil || line == translate.MatchNoRows() {
			return nil
		}
		var escapes logsql.FilterExpr
		for _, hazard := range escapeHazardFilters(f.value) {
			if escapes == nil {
				escapes = hazard
			} else {
				escapes = logsql.OrExpr{Left: escapes, Right: hazard}
			}
		}
		if plan.logfmtOnly() {
			escapes = logsql.AndExpr{Left: logsql.Regexp{Pattern: logfmtKeyPattern(f.label)}, Right: escapes}
		}
		clause := logsql.FilterExpr(logsql.OrExpr{Left: line, Right: escapes})
		if _, seen := r.stored[f.label]; !seen {
			r.stored[f.label] = p.parsedValueStoredNames(lt, f.label)
		}
		for _, name := range r.stored[f.label] {
			clause = logsql.OrExpr{Left: clause, Right: logsql.FieldAny(quoteLogsQLIdent(name))}
		}
		if lineKeys {
			// A placeholder row's line is rebuilt from its fields: after `| json` only, read the placeholder rows a
			// listed name gives the value; otherwise read every such row.
			placeholder := p.placeholderMsg()
			if jsonOnly && !strings.HasSuffix(f.label, extractedSuffix) {
				if r.placeholderKeys == nil {
					r.placeholderKeys = map[string]bool{}
				}
				r.placeholderKeys[f.label] = true
				clause = logsql.OrExpr{
					Left:  logsql.AndExpr{Left: logsql.NotExpr{Expr: placeholder}, Right: clause},
					Right: logsql.AndExpr{Left: placeholder, Right: placeholderKeyClause(r.stored[f.label], f.value)},
				}
			} else {
				clause = logsql.OrExpr{Left: clause, Right: placeholder}
			}
		}
		if all == nil {
			all = clause
		} else {
			all = logsql.AndExpr{Left: all, Right: clause}
		}
	}
	r.keepsPlaceholders = lineKeys && len(r.placeholderKeys) == 0
	r.pipe = " " + logsql.PipeFilter{Expr: all}.String()
	return r
}

// exposesLabel reports whether a stored field named name can give a row the label on the read path: as structured
// metadata (orderedJSONBaseLabels) or as a stream label (logQueryStreamDescriptorMiss).
func (p *Proxy) exposesLabel(lt *LabelTranslator, name, label string) bool {
	if name == label {
		return true
	}
	for _, exposure := range p.metadataFieldExposures(name) {
		if exposure.name == label {
			return true
		}
	}
	if lt == nil || lt.IsPassthrough() {
		return false
	}
	raw := map[string]string{name: "x"}
	translated := lt.TranslateLabelsMap(raw)
	if _, ok := translated[label]; ok {
		return true
	}
	_, ok := p.bothCollisionLabels(raw, translated)[label]
	return ok
}

// coversFieldNames reports whether every listed field name that can expose a restricted label is one the
// restriction keeps the rows of.
func (r *valueRestriction) coversFieldNames(p *Proxy, names []string) bool {
	for label, stored := range r.stored {
		for _, name := range names {
			if slices.Contains(stored, name) || isVLInternalField(name) {
				continue
			}
			if p.exposesLabel(r.lt, name, label) || r.placeholderKeys[label] && orderedJSONLabelName(name, true) == label {
				return false
			}
		}
	}
	return true
}

// readRestrictedOrderedJSONRows reads the rows of the restricted fetch query into reader and returns their series.
// done is false when the restriction is not proven for the window: the window holds a stored field name the
// restriction does not cover, its field names cannot be listed, or VictoriaLogs refuses the restricted text (or it is
// longer than VictoriaLogs' query length limit). The caller then reads the full rows into the same reader, with the
// restricted read's series cleared. A read's bounds (the decoded body, the bytes of its rows and their count) are those of
// the read, not of the request: the reader reads in time chunks, each with its own counts (readOrderedJSONGridRows),
// so the restricted read leaves nothing charged to the full read, and no read holds the series of the other. The
// restricted rows are a subset of the full rows, so a restricted read never passes a bound the full read stays under.
// A request whose restriction was not proven for the same selector and labels within the field names cache's TTL
// reads the full rows at once (restrictionUnprovenKey). The listing follows the read, so the part of the window the
// cached listing does not hold (its unsealed edge, metadataInventorySealLag) is listed after the rows were read.
func (p *Proxy) readRestrictedOrderedJSONRows(ctx context.Context, plan *orderedJSONMetricPlan, r *valueRestriction, reader *orderedJSONRowReader, base, query string, from, start, end time.Time, step time.Duration) (map[string]manualSeriesSamples, bool, error) {
	restricted := query + r.pipe + p.orderedJSONRowProjection(r.lt, plan)
	if len(restricted) > p.vlQueryLenLimit() {
		p.noteRestriction(ctx, "too_long") // VictoriaLogs would refuse the longer text: read as without a restriction
		return nil, false, nil
	}
	unproven := p.restrictionUnprovenKey(ctx, base, r)
	if _, ok := p.cachedFieldNames(ctx, unproven); ok {
		p.noteRestriction(ctx, "unproven_cached")
		return nil, false, nil
	}
	if err := p.readOrderedJSONMetricRows(ctx, plan, reader, restricted, from, end, start, end, step); err != nil {
		if vlRefusalFailure(err, nil) && ctx.Err() == nil {
			p.noteRestriction(ctx, "refused")
			p.storeFieldNames(unproven, []string{"refused"})
			clear(reader.series)
			return nil, false, nil
		}
		// The restricted read itself failed (a limit, a transport or backend error). Loki's pipeline error answer
		// (JSONParserErr and the other __error__ answers) is an answer, not a failed read: it counts no outcome.
		if ctx.Err() == nil && !isOrderedJSONPipelineError(err) {
			p.noteRestriction(ctx, "failed")
		}
		return nil, true, err
	}
	if r.verify {
		names, ok := p.restrictionWindowFieldNames(ctx, base, from, end)
		if !ok || !r.coversFieldNames(p, names) {
			p.noteRestriction(ctx, "uncovered")
			if ctx.Err() == nil {
				p.storeFieldNames(unproven, []string{"uncovered"})
			}
			clear(reader.series)
			return nil, false, nil
		}
	}
	if r.keepsPlaceholders {
		p.noteRestriction(ctx, "placeholders_kept") // every placeholder row was read: not narrowed
	} else {
		p.noteRestriction(ctx, "restricted")
	}
	series, err := capSeriesForRequest(ctx, reader.series, p.resolvedMaxStatsQuerySeries(ctx))
	return series, true, err
}

// noteRestriction records how a request's parsed value restriction ended, in its trace and in
// loki_vl_proxy_internal_operation_total{operation="parsed_value_restriction"}: restricted (the answer came from the
// restricted read), placeholders_kept (the answer came from a restricted read that kept every placeholder row:
// -json-line-fields-as-line-keys after `| logfmt`), uncovered (the window's field names did not prove it, or could
// not be listed), refused (VictoriaLogs refused the restricted text), too_long (longer than VictoriaLogs' query
// length limit), unproven_cached (a restriction remembered as not proven) or failed (the restricted read failed, for
// example at the decoded-body limit or on a backend error, and the request answers that error; a Loki pipeline error
// answer and a cancelled request count no outcome): every outcome but restricted, placeholders_kept and failed reads
// the full rows.
func (p *Proxy) noteRestriction(ctx context.Context, outcome string) {
	traceStep(ctx, slowTraceStep{kind: "operation", route: "json_metric_evaluator", outcome: rangeMetricEvaluatorRawRows + "/restriction_" + outcome})
	p.observeInternalOperation(ctx, "parsed_value_restriction", outcome, 0)
}

// vlQueryLenLimit is VictoriaLogs' -search.maxQueryLen: the value its last refusal named (learnedMaxQueryLen), or its
// default.
func (p *Proxy) vlQueryLenLimit() int {
	if p.caps != nil {
		if learned := p.learnedMaxQueryLen(p.caps.Backend()); learned > 0 {
			return learned
		}
	}
	return vlDefaultMaxQueryLen
}

// restrictionUnprovenKey keys the memo of a restriction that was not proven: by tenant and auth scope
// (metadataFieldNamesCacheKey), the selector's backend query and the stored names of every restricted label. It holds
// no window: a window's stored field names only grow when the window widens, and a memo that outlives the field it
// found only costs the full read, which is the answer without a restriction.
func (p *Proxy) restrictionUnprovenKey(ctx context.Context, base string, r *valueRestriction) string {
	params := url.Values{}
	params.Set("query", base)
	for label, stored := range r.stored {
		params[label] = stored
	}
	return p.metadataFieldNamesCacheKey(ctx, "pvr:", params)
}

// restrictionWindowFieldNames lists the stored field names of the rows base selects in [from, to] (both inclusive,
// as the raw read): one field_names call over the window, never split into the metadata inventory's buckets (a cold
// window would cost a call per bucket). A window that ends before the inventory's seal lag (metadataInventorySealLag)
// is listed through the label routes' field names cache (fetchAllFieldNamesCached's key: tenant, auth scope, query
// and window; 30 s in the replica's memory, with no disk or peer tier) with the metadata calls' coalescing, so a
// request over the same selector and window (another value, another aggregation, a Drilldown listing of the same
// text) reuses it. A window that reaches the unsealed edge is listed by its own call after the read, neither cached
// nor coalesced: rows written after another listing was taken may have been read. A listing without the time field
// (no row, or an answer that is not a listing) proves nothing. Either listing is bounded by its caller (one selector,
// the request's window; field_names reads block headers only) and is admitted at once as a measured scan of its class
// (withBoundedListing), as the presence class's listing is: a class nobody has measured, on a replica that just
// started, otherwise held the request for the admission jitter, up to 250 ms after its rows were read.
func (p *Proxy) restrictionWindowFieldNames(ctx context.Context, base string, from, to time.Time) ([]string, bool) {
	params := url.Values{}
	params.Set("query", base)
	params.Set("start", strconv.FormatInt(from.UnixNano(), 10))
	params.Set("end", strconv.FormatInt(to.UnixNano()+1, 10))
	var names []string
	listCtx := withBoundedListing(ctx)
	if to.Before(cache.Now().Add(-metadataInventorySealLag)) {
		key := p.metadataFieldNamesCacheKey(ctx, "afn:", params)
		cached, ok := p.cachedFieldNames(ctx, key)
		if !ok {
			items, err := p.fetchVLListingOnce(listCtx, "/select/logsql/field_names", params)
			if err != nil {
				return nil, false
			}
			cached = listingValues(items)
			p.labelsFor(ctx).LearnFieldAliases(cached)
			p.storeFieldNames(key, cached)
		}
		names = cached
	} else {
		listed, ok := p.orderedJSONWindowFieldNames(listCtx, params)
		if !ok {
			return nil, false
		}
		names = listed
		p.labelsFor(ctx).LearnFieldAliases(names)
	}
	return names, slices.Contains(names, "_time")
}

// orderedJSONWindowFieldNames sends one field_names call, not cached or coalesced, and reads at most
// mixedClassFieldNamesMaxBody of its answer (the certificate listings' bound, ordered_json_mixed_stats.go): a window
// with more field names than fit is not proven, and the restriction is remembered as such (restrictionUnprovenKey).
func (p *Proxy) orderedJSONWindowFieldNames(ctx context.Context, params url.Values) ([]string, bool) {
	resp, err := p.vlGet(ctx, "/select/logsql/field_names", params)
	if err != nil {
		return nil, false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, false
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, mixedClassFieldNamesMaxBody+1))
	if err != nil || len(body) > mixedClassFieldNamesMaxBody {
		return nil, false
	}
	items, err := decodeVLValueHits(body)
	if err != nil {
		return nil, false
	}
	return listingValues(items), true
}
