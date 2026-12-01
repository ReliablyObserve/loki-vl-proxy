package proxy

import (
	"context"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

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
//     A JSON string or a Loki logfmt value turns an invalid UTF-8 byte or U+FFFD into a space or U+FFFD
//     (orderedJSONScalar, lokiLabelValue), so v must hold neither a space nor U+FFFD;
//   - from a stored field of the row (a stream label, structured metadata, or a field the label translation exposes
//     under the name L): the restriction keeps every row holding one of the field names that can expose L
//     (parsedValueStoredNames). Where a name it does not list could expose L (the underscore style sanitizes many
//     spellings to one label), the field names of the window are listed after the read and a name not covered sends
//     the request back to the full read.
//
// Several such filters are all applied to every row (stages are a conjunction), so their restrictions are joined
// with AND. Plans the proof does not cover keep the full read: mixed parsers (#1877's route), an unpack or a
// projected JSON key, a placeholder line built from fields (-json-line-fields-as-line-keys), and the labels the read
// path derives (detected_level, level, service_name) or Loki reserves (a leading underscore).

// parsedValueRestrictionMaxValue bounds the value a restriction quotes into the fetch query.
const parsedValueRestrictionMaxValue = 1024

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
	if value == "" || len(value) > parsedValueRestrictionMaxValue || !utf8.ValidString(value) ||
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
// backslash followed by any character but the escapes of parsedValueEscapes whose character and decoded character
// are both outside value. Requiring both keeps the bound whether a decoder reads such an escape or keeps its
// character. The letters stay out of the wide class (two regexps, which VictoriaLogs cannot merge back into one wide
// class holding the letters; see vlNotInRun).
func escapeHazardFilters(value string) []logsql.FilterExpr {
	var others, letters strings.Builder
	safe := map[byte]bool{}
	for _, e := range parsedValueEscapes {
		if strings.IndexByte(value, e[0]) < 0 && strings.IndexByte(value, e[1]) < 0 {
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

// parsedValueStoredNames returns the stored field names that expose label on the read path: the label itself, its
// VictoriaLogs spelling (a custom mapping, a known OTel name or a learned alias) and every field a custom mapping or
// an alias names it for.
func (p *Proxy) parsedValueStoredNames(label string) []string {
	names := []string{label}
	lt := p.labelTranslator
	if lt == nil {
		return names
	}
	add := func(name string) {
		if name != "" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	add(lt.ToVL(label))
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
func (p *Proxy) parsedValueRestriction(plan *orderedJSONMetricPlan) *valueRestriction {
	if p.jsonLineKeysActive() {
		return nil
	}
	filters := plan.parsedValueFilters()
	if len(filters) == 0 {
		return nil
	}
	r := &valueRestriction{filters: filters, stored: map[string][]string{}}
	r.verify = p.labelTranslator != nil && !p.labelTranslator.IsPassthrough()
	var all logsql.FilterExpr
	for _, f := range filters {
		line, ok := translate.LineFilter(&logqlpkg.LineFilterStage{Op: logqlpkg.LineFilterContains, Value: f.value})
		if !ok || line == nil || line == translate.MatchNoRows() {
			return nil
		}
		clause := line
		for _, hazard := range escapeHazardFilters(f.value) {
			clause = logsql.OrExpr{Left: clause, Right: hazard}
		}
		if _, seen := r.stored[f.label]; !seen {
			r.stored[f.label] = p.parsedValueStoredNames(f.label)
		}
		for _, name := range r.stored[f.label] {
			clause = logsql.OrExpr{Left: clause, Right: logsql.FieldAny(quoteLogsQLIdent(name))}
		}
		if all == nil {
			all = clause
		} else {
			all = logsql.AndExpr{Left: all, Right: clause}
		}
	}
	r.pipe = " " + logsql.PipeFilter{Expr: all}.String()
	return r
}

// exposesLabel reports whether a stored field named name can give a row the label on the read path: as structured
// metadata (orderedJSONBaseLabels) or as a stream label (logQueryStreamDescriptorMiss).
func (p *Proxy) exposesLabel(name, label string) bool {
	if name == label {
		return true
	}
	for _, exposure := range p.metadataFieldExposures(name) {
		if exposure.name == label {
			return true
		}
	}
	if p.labelTranslator == nil || p.labelTranslator.IsPassthrough() {
		return false
	}
	raw := map[string]string{name: "x"}
	translated := p.labelTranslator.TranslateLabelsMap(raw)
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
			if !slices.Contains(stored, name) && !isVLInternalField(name) && p.exposesLabel(name, label) {
				return false
			}
		}
	}
	return true
}

// readRestrictedOrderedJSONRows reads the rows of the restricted fetch query and returns their series. done is false
// when the window holds a stored field name the restriction does not cover (or its field names cannot be listed):
// the caller then reads the full rows, as without a restriction. The listing follows the read, so it sees every row
// the read saw.
func (p *Proxy) readRestrictedOrderedJSONRows(ctx context.Context, plan *orderedJSONMetricPlan, r *valueRestriction, base, query string, from, start, end time.Time, step time.Duration) (map[string]manualSeriesSamples, bool, error) {
	restricted := query + r.pipe + p.orderedJSONRowProjection(plan)
	if len(restricted) > vlDefaultMaxQueryLen {
		return nil, false, nil // VictoriaLogs would refuse the longer text: read as without a restriction
	}
	reader, err := p.newOrderedJSONRowReader()
	if err != nil {
		return nil, true, err
	}
	if err := p.readOrderedJSONMetricRows(ctx, plan, reader, restricted, from, end, start, end, step); err != nil {
		return nil, true, err
	}
	if r.verify {
		names, ok := p.orderedJSONWindowFieldNames(ctx, base, from, end)
		if !ok || !r.coversFieldNames(p, names) {
			traceStep(ctx, slowTraceStep{kind: "operation", route: "json_metric_evaluator", outcome: rangeMetricEvaluatorRawRows + "/restriction_uncovered"})
			return nil, false, nil
		}
	}
	traceStep(ctx, slowTraceStep{kind: "operation", route: "json_metric_evaluator", outcome: rangeMetricEvaluatorRawRows + "/restricted"})
	series, err := capSeriesForRequest(ctx, reader.series, p.resolvedMaxStatsQuerySeries(ctx))
	return series, true, err
}

// orderedJSONWindowFieldNames lists the stored field names of the rows base selects in [from, to] (both inclusive,
// as the raw read). The call is not cached or coalesced: it must see every row the read before it saw.
func (p *Proxy) orderedJSONWindowFieldNames(ctx context.Context, base string, from, to time.Time) ([]string, bool) {
	params := url.Values{}
	params.Set("query", base)
	params.Set("start", from.UTC().Format(time.RFC3339Nano))
	params.Set("end", to.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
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
