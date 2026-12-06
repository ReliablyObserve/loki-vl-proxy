package translate

import (
	"fmt"
	"regexp"
	"regexp/syntax"
	"strconv"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// ParseError is returned when the input is not valid LogQL syntax.
// The proxy HTTP layer maps this to errorType "parse error".
type ParseError struct {
	Msg string
	Pos int // byte offset in input; -1 if unknown
}

// UnsupportedError is returned when a valid LogQL construct has no
// equivalent in LogsQL and cannot be translated.
// The proxy HTTP layer maps this to errorType "bad_data".
type UnsupportedError struct {
	Msg  string
	Func string // the LogQL function or construct that is unsupported
}

// SelectorRegexpFilter is selectorRegexpFieldFilter as a filter node.
func SelectorRegexpFilter(label, pattern string, negate bool) logsql.FilterExpr {
	return WholeValueRegexpFilterExpr(label, pattern, negate, true)
}

// WholeValueRegexpFilterExpr is wholeValueRegexpFilter as a filter node.
func WholeValueRegexpFilterExpr(label, pattern string, negate, dotNL bool) logsql.FilterExpr {
	switch {
	case pattern == ".*" || pattern == KeepAllPattern:
		return BuildFieldFilter(label, logsql.FieldOpRegexp, ".*", negate)
	case pattern == ".+" || pattern == NonEmptyPattern:
		return BuildFieldFilter(label, logsql.FieldOpRegexp, ".+", negate)
	case pattern != "" && regexp.QuoteMeta(pattern) == pattern && exactQuotable(pattern):
		// No metacharacter: the literal itself, without parsing it.
		return BuildFieldFilter(label, logsql.FieldOpExact, pattern, negate)
	}
	flags := syntax.Perl
	if dotNL {
		flags |= syntax.DotNL
	}
	if reg, err := syntax.Parse(pattern, flags); err == nil {
		reg = reg.Simplify()
		switch {
		case isAnyCharRepeat(reg, syntax.OpStar):
			return BuildFieldFilter(label, logsql.FieldOpRegexp, ".*", negate)
		case isAnyCharRepeat(reg, syntax.OpPlus):
			return BuildFieldFilter(label, logsql.FieldOpRegexp, ".+", negate)
		}
		if literal, ok := plainLiteral(reg); ok {
			return BuildFieldFilter(label, logsql.FieldOpExact, literal, negate)
		}
		if reg.Op == syntax.OpConcat && len(reg.Sub) == 3 && isAnyCharRepeat(reg.Sub[0], syntax.OpStar) && isAnyCharRepeat(reg.Sub[2], syntax.OpStar) {
			if literal, ok := plainLiteral(reg.Sub[1]); ok {
				return BuildFieldFilter(label, logsql.FieldOpRegexp, regexp.QuoteMeta(literal), negate)
			}
		}
		if !dotNL && strings.Contains(pattern, "|") {
			// A label filter's literal alternation is Loki's OR of equality
			// checks; VictoriaLogs compares the unpacked values faster than it
			// runs the anchored regexp on each.
			if values, ok := LiteralSet(reg, MaxExactAlternatives); ok {
				return exactAlternativesFilter(label, values, negate)
			}
		}
	}
	anchored := logsql.AnchorLabelMatcherRegex(pattern)
	if !dotNL {
		anchored = AnchorLabelFilterPattern(pattern)
	}
	return BuildFieldFilter(label, logsql.FieldOpRegexp, anchored, negate)
}

// SelectorMatcher is a stream selector matcher as the LogQL parser reads it: the label, its operator ("=", "!=",
// "=~" or "!~") and its unquoted value.
type SelectorMatcher struct {
	Name, Op, Value string
}

// StreamSelectorFilter is SelectorFilter for the parsed matchers of a stream selector.
func StreamSelectorFilter(ms []logql.LabelMatcher, labelFn LabelTranslateFunc, streamFields map[string]bool) (logsql.FilterExpr, error) {
	return StreamSelectorFilterNamed(ms, labelFn, streamFields, nil)
}

// StreamSelectorFilterNamed is StreamSelectorFilter with name applied to the field name of every field filter, after
// the label function and the quoting of a dotted name (nil keeps the names as they are): the query plan quotes the
// names VictoriaLogs reads as keywords this way (logsql.QuoteKeywordField), where the string translator does not.
// With a name function, a matcher on a label that names (after the label function) a field VictoriaLogs keeps for
// itself (logsql.ReservedFieldName: _time, _stream, _stream_id, _msg), or _time, _stream or _stream_id in another
// case (logsql.ReservedFieldNameOtherCase), is the stream filter on that tag (ReservedFieldStreamFilter), which the
// string translator writes as a field filter VictoriaLogs rejects or reads as its own filter. A selector names
// stream labels only, and VictoriaLogs keeps every stream label as a tag of the stream.
func StreamSelectorFilterNamed(ms []logql.LabelMatcher, labelFn LabelTranslateFunc, streamFields map[string]bool, name func(string) string) (logsql.FilterExpr, error) {
	return StreamSelectorFilterOpts(ms, labelFn, streamFields, name, SelectorOptions{})
}

// SelectorOptions are the choices of a selector's filter that come from the deployment rather than the query.
type SelectorOptions struct {
	// ServiceNameStreamLabelOnly is the operator's statement (-service-name-stream-label-only) that VictoriaLogs
	// stores service_name only as a stream label, if at all, and service.name never as a regular field of a row
	// whose stream has a service.name label. A selector whose only stream-index matcher would be a positive
	// service_name="v" (v not empty) then also gets ServiceNameStreamFilter(v), so VictoriaLogs reads only the
	// streams that can hold rows whose derived service_name is v; the derivation's filter stays, so the rows kept
	// are the same.
	ServiceNameStreamLabelOnly bool
}

// StreamSelectorFilterOpts is StreamSelectorFilterNamed with the deployment's options.
func StreamSelectorFilterOpts(ms []logql.LabelMatcher, labelFn LabelTranslateFunc, streamFields map[string]bool, name func(string) string, opts SelectorOptions) (logsql.FilterExpr, error) {
	// The usual selector's matchers are converted on the stack.
	var buf [4]SelectorMatcher
	matchers := buf[:0]
	if len(ms) > len(buf) {
		matchers = make([]SelectorMatcher, 0, len(ms))
	}
	for _, m := range ms {
		matchers = append(matchers, SelectorMatcher{Name: m.Name, Op: m.Op.String(), Value: m.Value})
	}
	return selectorFilter(matchers, labelFn, streamFields, name, opts)
}

// SelectorFilter is the VictoriaLogs filter for a bare stream selector, built as nodes: the filter the string
// translator writes for the same selector. Matchers on declared stream fields form one stream filter, written
// first; every other matcher becomes a field filter, in the selector's order. A detected_level matcher, when
// detected_level is not a stream field, matches every row or none. A selector that keeps every row is *.
func SelectorFilter(matchers []SelectorMatcher, labelFn LabelTranslateFunc, streamFields map[string]bool) (logsql.FilterExpr, error) {
	return selectorFilter(matchers, labelFn, streamFields, nil, SelectorOptions{})
}

// selectorFilter is SelectorFilter with the field names passed through name (nil: as they are) and the deployment's
// options.
func selectorFilter(matchers []SelectorMatcher, labelFn LabelTranslateFunc, streamFields map[string]bool, name func(string) string, opts SelectorOptions) (logsql.FilterExpr, error) {
	var stream []logsql.LabelMatcher
	// service is the value of the first positive, non-empty service_name matcher, for ServiceNameStreamFilter.
	service, hasService := "", false
	// The parts are collected on the stack: a selector of one part answers it alone, and one of several a copy.
	var buf [4]logsql.FilterExpr
	parts := buf[:0]
	for _, m := range matchers {
		negate, isRe, ok := selectorMatchOp(m.Op)
		if !ok {
			return nil, &ParseError{Msg: fmt.Sprintf("unknown operator %q in stream matcher", m.Op), Pos: -1}
		}
		label := SanitizeFieldIdentifier(m.Name)
		if opts.ServiceNameStreamLabelOnly && !hasService && label == "service_name" && !negate && !isRe && m.Value != "" {
			service, hasService = m.Value, true
		}
		if !streamFields[DetectedLevelLabel] && label == DetectedLevelLabel {
			filter, err := detectedLevelMatcherFilter(m, negate, isRe)
			if err != nil {
				return nil, err
			}
			if filter != nil {
				parts = append(parts, filter)
			}
			continue
		}
		// The query plan (a name function) translates the label once: a reserved field is the stream filter on
		// its tag, any other field the filter matcherFieldFilter writes for it.
		field, translated := "", false
		if name != nil && label != "" && label != "service_name" {
			field, translated = translatedField(label, labelFn), true
			if logsql.ReservedFieldName(field) || logsql.ReservedFieldNameOtherCase(field) {
				parts = append(parts, ReservedFieldStreamFilter(field, m.Op, m.Value))
				continue
			}
		}
		if inStreamFilter(label, negate, isRe, labelFn, streamFields) {
			stream = append(stream, logsql.LabelMatcher{Name: m.Name, Op: "=", Value: m.Value})
			continue
		}
		var f logsql.FilterExpr
		if translated {
			f = translatedMatcherFieldFilter(field, negate, isRe, m.Value, name)
		} else {
			f = matcherFieldFilter(label, negate, isRe, m.Value, labelFn, name)
		}
		if f != nil {
			parts = append(parts, f)
		}
	}
	if len(stream) > 0 {
		return append(append(make(logsql.AllOf, 0, 1+len(parts)), logsql.StreamFilter{Matchers: stream}), parts...), nil
	}
	if hasService {
		// Only where no other matcher reads the stream index: a declared stream field already narrows the streams,
		// and the second stream filter then costs VictoriaLogs more on a first read than it saves.
		return append(append(make(logsql.AllOf, 0, 1+len(parts)), ServiceNameStreamFilter(service)), parts...), nil
	}
	switch len(parts) {
	case 0:
		return logsql.Wildcard{}, nil
	case 1:
		return parts[0], nil
	}
	return append(make(logsql.AllOf, 0, len(parts)), parts...), nil
}

// translatedField is the field a selector label names: the label function's name for it, sanitized.
func translatedField(label string, labelFn LabelTranslateFunc) string {
	if labelFn == nil {
		return label
	}
	return SanitizeFieldIdentifier(labelFn(label))
}

// ReservedFieldStreamFilter is the filter of a matcher `field op value` on a label called after a field VictoriaLogs
// keeps for itself (logsql.ReservedFieldName): the stream filter {field op "value"}, op a stream matcher operator
// (=, !=, =~, !~). VictoriaLogs keeps such a label only as a tag of the stream (a stream label called _time is in
// _stream, never a field of the entry), so the stream filter is the one filter that finds it, and it reads a
// missing tag as the empty value, as Loki reads a missing label: {_time!="a"} and {_time=""} keep the streams
// without one. A stream filter's regexp matches the whole value with . matching a line break, as a stream
// selector's does in Loki.
func ReservedFieldStreamFilter(field, op, value string) logsql.FilterExpr {
	return logsql.StreamFilter{Matchers: []logsql.LabelMatcher{{Name: field, Op: op, Value: value}}}
}

// inStreamFilter reports whether an exact matcher on label goes into the stream filter, where the string translator
// copies the matcher's own spelling.
func inStreamFilter(label string, negate, isRe bool, labelFn LabelTranslateFunc, streamFields map[string]bool) bool {
	return streamFields != nil && !negate && !isRe && streamFieldLabel(label, labelFn, streamFields)
}

// StreamFilterMatcher reports whether SelectorFilter writes m into the stream filter ({k="v"}), where the string
// translator copies the matcher's spelling instead of quoting its value.
func StreamFilterMatcher(m logql.LabelMatcher, labelFn LabelTranslateFunc, streamFields map[string]bool) bool {
	label := SanitizeFieldIdentifier(m.Name)
	if !streamFields[DetectedLevelLabel] && label == DetectedLevelLabel {
		return false
	}
	return inStreamFilter(label, m.Op == logql.MatchNeq || m.Op == logql.MatchNotRe, m.Op == logql.MatchRe || m.Op == logql.MatchNotRe, labelFn, streamFields)
}

func selectorMatchOp(op string) (negate, isRe, ok bool) {
	for _, o := range StreamMatcherOps {
		if o.LogQL == op {
			return o.Negate, o.IsRe, true
		}
	}
	return false, false, false
}

// streamFieldLabel reports whether an exact matcher on label can use the stream filter: the field it maps to is
// a declared stream field. service_name never does, as the proxy derives it (canUseStreamSelector).
func streamFieldLabel(label string, labelFn LabelTranslateFunc, streamFields map[string]bool) bool {
	if label == "" || label == "service_name" {
		return false
	}
	if labelFn != nil {
		label = SanitizeFieldIdentifier(labelFn(label))
		if label == "" {
			return false
		}
	}
	return streamFields[label]
}

// detectedLevelMatcherFilter is detectedLevelSelectorFilter for a parsed matcher: nil when the matcher accepts
// the empty value (every stream has no detected_level label), matchNoRows otherwise.
func detectedLevelMatcherFilter(m SelectorMatcher, negate, isRe bool) (logsql.FilterExpr, error) {
	matchesEmpty := m.Value == ""
	if isRe {
		re, err := regexp.Compile("^(?:" + m.Value + ")$")
		if err != nil {
			return nil, &ParseError{Msg: fmt.Sprintf("invalid regexp in stream matcher %s%s%q: %v", m.Name, m.Op, m.Value, err), Pos: -1}
		}
		matchesEmpty = re.MatchString("")
	}
	if matchesEmpty != negate {
		return nil, nil
	}
	return matchNoRows, nil
}

// LabelTranslateFunc translates a Loki label name to a VL field name (query direction).
// If nil, no translation is performed.
type LabelTranslateFunc func(lokiLabel string) string

// BuildFieldFilter is a field filter, excluded (-field:...) when negate.
func BuildFieldFilter(field string, op logsql.FieldOp, value string, negate bool) logsql.FilterExpr {
	ff := logsql.FieldFilter{Field: field, Op: op, Value: value}
	if negate {
		return logsql.Exclude{Expr: ff}
	}
	return ff
}

func NormalizeFieldIdentifier(label string) string {
	label = strings.TrimSpace(label)
	if label == "" {
		return ""
	}
	label = strings.ReplaceAll(label, "`", "")
	label = strings.ReplaceAll(label, `"`, "")
	// The regexp drops the white space around a dot; a name without a dot, or with no white space, has none to drop,
	// and the replacement would only copy it.
	if hasDotAndSpace(label) {
		label = fieldDotSpacingRE.ReplaceAllString(label, ".")
	}
	return strings.TrimSpace(label)
}

// hasDotAndSpace reports whether s has both a dot and a character the regexp's \s matches (an ASCII space).
func hasDotAndSpace(s string) bool {
	dot, space := false, false
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '.':
			dot = true
		case ' ', '\t', '\n', '\v', '\f', '\r':
			space = true
		}
	}
	return dot && space
}

func SanitizeFieldIdentifier(label string) string {
	label = NormalizeFieldIdentifier(label)
	if label == "" {
		return ""
	}
	label = strings.Trim(label, ".")
	for strings.Contains(label, "..") {
		label = strings.ReplaceAll(label, "..", ".")
	}
	return strings.TrimSpace(label)
}

var fieldDotSpacingRE = regexp.MustCompile(`\s*\.\s*`)

// StreamMatcherOps maps LogQL stream-selector operators to FieldOp constants.
// Only the four operators valid in stream selectors are listed here.
var StreamMatcherOps = []struct {
	LogQL  string
	VLOp   logsql.FieldOp
	Negate bool
	IsRe   bool
}{
	{"!~", logsql.FieldOpRegexp, true, true},
	{"=~", logsql.FieldOpRegexp, false, true},
	{"!=", logsql.FieldOpExact, true, false},
	{"=", logsql.FieldOpExact, false, false},
}

// MatcherFieldFilter is the field filter for a selector matcher on label, with its value as Loki reads it
// (unquoted), or nil when the label is no field name.
func MatcherFieldFilter(label string, negate, isRe bool, value string, labelFn LabelTranslateFunc) logsql.FilterExpr {
	return matcherFieldFilter(label, negate, isRe, value, labelFn, nil)
}

// ComputedFieldFilter is the filter for a matcher on a field the query computes under the label's own name (the
// derived detected_level and service_name): the value is tested as it stands, with none of the stored-field
// expansions of MatcherFieldFilter.
func ComputedFieldFilter(field string, negate, isRe bool, value string) logsql.FilterExpr {
	return translatedMatcherFieldFilter(field, negate, isRe, value, nil)
}

// matcherFieldFilter is MatcherFieldFilter with the field name passed through name (nil: as it is).
func matcherFieldFilter(label string, negate, isRe bool, value string, labelFn LabelTranslateFunc, name func(string) string) logsql.FilterExpr {
	if label == "" {
		return nil
	}
	// service_name is derived from stream fields on the read path;
	// match exactly the streams the proxy labels with that value.
	if label == "service_name" {
		return ServiceNameMatcherFilterExpr(value, negate, isRe)
	}
	return translatedMatcherFieldFilter(translatedField(label, labelFn), negate, isRe, value, name)
}

// translatedMatcherFieldFilter is matcherFieldFilter for a label already translated to its field: nil for none.
func translatedMatcherFieldFilter(label string, negate, isRe bool, value string, name func(string) string) logsql.FilterExpr {
	if label == "" {
		return nil
	}

	// VL requires quoting for dotted field names. Quote the field name
	// before building the FieldFilter so it uses it as-is.
	if strings.Contains(label, ".") {
		label = `"` + label + `"`
	} else if name != nil {
		label = name(label)
	}

	if isRe {
		// A selector matcher is anchored to the whole value.
		return SelectorRegexpFilter(label, value, negate)
	}

	if value == "" {
		// level="" matches entries where level is absent or empty.
		// -level:* covers both cases; level:="" would only match
		// explicit empty strings.
		if label == "level" && !negate {
			return logsql.Exclude{Expr: logsql.FieldFilter{Field: "level", Op: logsql.FieldOpAny}}
		}
		if negate {
			// field:!"" means "field exists and is non-empty"; keep literal form.
			return logsql.FieldFilter{Field: label, Op: logsql.FieldOpNotExact}
		}
		return BuildFieldFilter(label, logsql.FieldOpExact, "", false)
	}

	op := logsql.FieldOpExact
	return BuildFieldFilter(label, op, value, negate)
}

var SyntheticServiceNameFields = []string{
	"service_name",
	"service.name",
	"service",
	"app",
	"application",
	"app_name",
	"name",
	"app_kubernetes_io_name",
	"container",
	"container_name",
	"k8s.container.name",
	"k8s_container_name",
	"component",
	"workload",
	"job",
	"k8s.job.name",
	"k8s_job_name",
}

// ServiceNameStreamFilter is the stream filter that keeps every stream that can hold a row whose derived
// service_name (ServiceNameDerivedFilterExpr) is value, a non-empty value, where service_name is stored only as a
// stream label and service.name is no regular field of a row whose stream has a service.name label
// (SelectorOptions.ServiceNameStreamLabelOnly):
//
//	{service_name="v" or service_name="", service.name="v" or service_name="", service.name=""}
//
// A row derives v from service_name only if its stream's service_name label is v; from service.name only if it
// has no service_name, so its stream has no service_name label, and its stream's service.name label is v or
// missing (a row with service.name as a regular field, in a stream without that label); from a later field or as
// unknown_service only if it has neither, so its stream has neither label. A missing label reads as "" in a
// stream filter. VictoriaLogs selects the streams from its stream index; the derivation's filter beside it keeps
// exactly the rows it keeps without it.
func ServiceNameStreamFilter(value string) logsql.FilterExpr {
	return logsql.StreamFilterAny{Groups: [][]logsql.LabelMatcher{
		{{Name: "service_name", Op: "=", Value: value}},
		{{Name: "service_name", Op: "=", Value: ""}, {Name: "service.name", Op: "=", Value: value}},
		{{Name: "service_name", Op: "=", Value: ""}, {Name: "service.name", Op: "=", Value: ""}},
	}}
}

// ServiceNameStreamFilterProof is the filter of the rows that a read narrowed by ServiceNameStreamFilter(value)
// leaves out and the derived filter of value (ServiceNameDerivedFilterExpr) keeps, for a non-empty value: a row of a
// stream the stream filter drops whose service_name is value, or whose service_name is empty and whose service.name
// is value. A dropped stream has a service_name label other than value, or no service_name label and a
// service.name label other than value. VictoriaLogs stores a stream label as a field of each of the stream's rows
// (a regular field of the same name overrides it, never with an empty value), so a row of a dropped stream has a
// non-empty service_name or service.name and its derivation never reaches a later source. No row matches it
// exactly when the narrowed read keeps every row the derived filter keeps.
func ServiceNameStreamFilterProof(value string) logsql.FilterExpr {
	derived := logsql.AnyOf{
		logsql.FieldFilter{Field: SyntheticServiceNameFields[0], Op: logsql.FieldOpExact, Value: value, GoQuoted: true},
		logsql.Group{Expr: logsql.AllOf{
			logsql.FieldFilter{Field: SyntheticServiceNameFields[0], Op: logsql.FieldOpExact},
			logsql.FieldFilter{Field: `"` + SyntheticServiceNameFields[1] + `"`, Op: logsql.FieldOpExact, Value: value, GoQuoted: true},
		}},
	}
	return logsql.AllOf{logsql.Group{Expr: derived}, logsql.Exclude{Expr: ServiceNameStreamFilter(value)}}
}

// matchNoStreams is matchNoStreamsFilter as a filter node.
var matchNoStreams = logsql.Exclude{Expr: logsql.Wildcard{}}

// ServiceNameMatcherFilterExpr is serviceNameMatcherFilter for the matcher's value as Loki reads it.
func ServiceNameMatcherFilterExpr(value string, neg, isRegex bool) logsql.FilterExpr {
	if isRegex {
		// Loki selector regexps are fully anchored and '.' matches newlines.
		value = logsql.AnchorLabelMatcherRegex(value)
	}
	return ServiceNameDerivedFilterExpr(value, neg, isRegex)
}

// ServiceNameDerivedFilterExpr matches the rows whose derived service_name the matcher accepts: the first
// non-empty field of SyntheticServiceNameFields, or UnknownServiceNameValue when they are all empty.
func ServiceNameDerivedFilterExpr(value string, neg, isRegex bool) logsql.FilterExpr {
	var re *regexp.Regexp
	if isRegex {
		// An invalid regexp is left for VictoriaLogs to reject.
		re, _ = regexp.Compile(value)
		if re != nil && re.MatchString(UnknownServiceNameValue) && matchesEveryNonEmptyValue(value) {
			// Every row derives a non-empty service_name (a source field or
			// unknown_service), so the matcher keeps every row: no filter, rather
			// than one regexp per source field on every row.
			if neg {
				return matchNoStreams
			}
			return logsql.Wildcard{}
		}
	}
	branches := make(logsql.AnyOf, 0, len(SyntheticServiceNameFields)+1)
	emptyPrefix := make(logsql.AllOf, 0, len(SyntheticServiceNameFields))
	for _, field := range SyntheticServiceNameFields {
		name := field
		if strings.Contains(name, ".") {
			name = `"` + name + `"`
		}
		var terms logsql.AllOf
		switch {
		case isRegex:
			terms = append(terms, logsql.FieldFilter{Field: name, Op: logsql.FieldOpRegexp, Value: value})
			if re == nil || re.MatchString("") {
				// A missing field reads as empty and would satisfy an
				// empty-compatible regexp; derivation needs a non-empty value.
				terms = append(terms, logsql.Exclude{Expr: logsql.FieldFilter{Field: name, Op: logsql.FieldOpExact}})
			}
		case value != "":
			terms = append(terms, logsql.FieldFilter{Field: name, Op: logsql.FieldOpExact, Value: value, GoQuoted: true})
		}
		if len(terms) > 0 {
			terms = append(append(make(logsql.AllOf, 0, len(emptyPrefix)+len(terms)), emptyPrefix...), terms...)
			if len(terms) == 1 {
				branches = append(branches, terms[0])
			} else {
				branches = append(branches, logsql.Group{Expr: terms})
			}
		}
		emptyPrefix = append(emptyPrefix, logsql.FieldFilter{Field: name, Op: logsql.FieldOpExact})
	}
	unknownMatches := value == UnknownServiceNameValue
	if isRegex {
		unknownMatches = re != nil && re.MatchString(UnknownServiceNameValue)
	}
	if unknownMatches {
		branches = append(branches, logsql.Group{Expr: emptyPrefix})
	}
	if len(branches) == 0 {
		// Every row has a non-empty service_name, so `service_name=""`
		// matches nothing and `service_name!=""` matches everything.
		if neg {
			return logsql.Wildcard{}
		}
		return matchNoStreams
	}
	filter := logsql.FilterExpr(logsql.Group{Expr: branches})
	if neg {
		return logsql.Exclude{Expr: filter}
	}
	return filter
}

const (
	// DetectedLevelLabel is the label Loki derives the log level into.
	DetectedLevelLabel = "detected_level"
	// UnknownServiceNameValue is the service_name Loki assigns when no source label is set.
	UnknownServiceNameValue = "unknown_service"
)

// AnchorLabelFilterPattern anchors a lokiLabelFilterPattern result the way
// Loki does, ^(?:pattern)$, spelled so '.' keeps not matching a newline in
// VictoriaLogs too.
func AnchorLabelFilterPattern(pattern string) string {
	if strings.Contains(pattern, ".") {
		return "^(?-s:" + pattern + ")$"
	}
	return "^(?:" + pattern + ")$"
}

func plainLiteral(reg *syntax.Regexp) (string, bool) {
	if reg.Op != syntax.OpLiteral || reg.Flags&syntax.FoldCase != 0 || !exactQuotable(string(reg.Rune)) {
		return "", false
	}
	return string(reg.Rune), true
}

// exactQuotable reports whether an exact filter can carry the literal: its
// quoting escapes only '"' and '\', so a control character stays in the
// regexp form, which is quoted with Go's rules.
func exactQuotable(literal string) bool {
	return logsql.QuoteValue(literal) == strconv.Quote(literal)
}

// exactAlternatives is `(label:="a" OR label:="b")`, negated with '-'.
// exactAlternativesFilter is the exact filters a literal alternation becomes: (label:="a" OR label:="b"),
// excluded when negate.
func exactAlternativesFilter(label string, values []string, negate bool) logsql.FilterExpr {
	exact := make(logsql.AnyOf, len(values))
	for i, v := range values {
		exact[i] = BuildFieldFilter(label, logsql.FieldOpExact, v, false)
	}
	filter := logsql.FilterExpr(logsql.Group{Expr: exact})
	if negate {
		return logsql.Exclude{Expr: filter}
	}
	return filter
}

// MaxExactAlternatives bounds the exact filters a literal alternation becomes.
const MaxExactAlternatives = 16

// LiteralSet returns the values a regexp matching a finite set of non-empty
// literals matches, at most limit of them: literals, alternations, character
// classes and their concatenations (Go's parser factors `api|apx` into
// `ap[ix]`).
func LiteralSet(reg *syntax.Regexp, limit int) ([]string, bool) {
	var values []string
	switch reg.Op {
	case syntax.OpLiteral:
		if v, ok := plainLiteral(reg); ok {
			values = []string{v}
		}
	case syntax.OpCapture:
		return LiteralSet(reg.Sub[0], limit)
	case syntax.OpCharClass:
		if reg.Flags&syntax.FoldCase != 0 {
			return nil, false
		}
		for i := 0; i+1 < len(reg.Rune); i += 2 {
			for r := reg.Rune[i]; r <= reg.Rune[i+1]; r++ {
				if len(values) == limit {
					return nil, false
				}
				values = append(values, string(r))
			}
		}
	case syntax.OpAlternate:
		for _, sub := range reg.Sub {
			vs, ok := LiteralSet(sub, limit-len(values))
			if !ok {
				return nil, false
			}
			values = append(values, vs...)
		}
	case syntax.OpConcat:
		values = []string{""}
		for _, sub := range reg.Sub {
			vs, ok := LiteralSet(sub, limit)
			if !ok || len(values)*len(vs) > limit {
				return nil, false
			}
			product := make([]string, 0, len(values)*len(vs))
			for _, prefix := range values {
				for _, v := range vs {
					product = append(product, prefix+v)
				}
			}
			values = product
		}
	}
	for _, v := range values {
		if v == "" || !exactQuotable(v) {
			return nil, false
		}
	}
	return values, len(values) > 0 && len(values) <= limit
}

// isAnyCharRepeat reports whether reg is (?s:.)* (op OpStar) or (?s:.)+.
func isAnyCharRepeat(reg *syntax.Regexp, op syntax.Op) bool {
	return reg.Op == op && reg.Sub[0].Op == syntax.OpAnyChar
}

// matchesEveryNonEmptyValue reports whether the regexp pattern matches every non-empty value, newlines and invalid
// UTF-8 included: after simplification it is a dot-all `.+` or `.*`, inside capture groups and optionally anchored at
// both ends of the text (the anchored form of a selector or label filter regexp). Any other pattern reports false,
// so a caller keeps its exact filter.
func matchesEveryNonEmptyValue(pattern string) bool {
	reg, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return false
	}
	reg = unwrapCaptures(reg.Simplify())
	if reg.Op == syntax.OpConcat && len(reg.Sub) == 3 && reg.Sub[0].Op == syntax.OpBeginText && reg.Sub[2].Op == syntax.OpEndText {
		reg = unwrapCaptures(reg.Sub[1])
	}
	return isAnyCharRepeat(reg, syntax.OpPlus) || isAnyCharRepeat(reg, syntax.OpStar)
}

func unwrapCaptures(reg *syntax.Regexp) *syntax.Regexp {
	for reg.Op == syntax.OpCapture {
		reg = reg.Sub[0]
	}
	return reg
}

// The patterns of the simplifier's filters (see lokiLabelFilterPattern).
const (
	KeepAllPattern  = "(?s:.*)"
	NonEmptyPattern = "(?s:.+)"
)

func (e *ParseError) Error() string { return e.Msg }

func (e *UnsupportedError) Error() string { return e.Msg }
