package proxy

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// Loki's `| json` flattens a nested object into one label per path: {"error":{"name":"v"}} gives error_name=v, and
// {"meta":{"error":{"name":"v"}}} gives meta_error_name=v. A literal dotted key "error.name" gives error_name too.
// unpack_json is path-aware in the same way: error.name and meta.error.name are separate fields with the same values
// (recorded answers of Loki's engine and VictoriaLogs v1.49.0 and v1.54.0: testdata/nested_value_guard_oracle.json.gz).
//
// The key-spelling probe (orderedJSONKeySpellingQuery) flags every line where unpack_json yields the nested name of a
// label (error.name for error_name), because the stats unpack only the top-level key. One such line sends the whole
// window to the raw-row evaluator, which reads every line the value restriction keeps.
//
// A nestedValueGuard answers such lines in the stats instead. For an exact filter L="v" after `| json`, where L is
// a_b (one underscore), the stats also unpack a.b and use it for L when the line has no L of its own. That is Loki's
// value whenever the line has one source of L, or several that agree about v. Two sources of one path differ only in
// the order Loki and VictoriaLogs read them: Loki keeps the first, VictoriaLogs the last (a key repeated in one
// object, a top-level a_b beside a nested a.b, a dotted key "a.b" beside an object a). The probe then flags a line
// only when its sources can disagree about v (nestedValueGuard.risk); every other spelling stays flagged as before.
//
// A guard applies only where the value cannot depend on how the two sides print a scalar (no number, boolean, null,
// NaN or Inf spelling, no leading bracket, 1 to 64 characters of [A-Za-z0-9._:-]), the label has
// no stored spelling and is not grouped, and the plan is a plain JSON plan the value restriction covers.

// nestedValueGuardPrefix is the result prefix of the stats' unpack of the nested name: the body's value only, never
// a stored field of the same name.
const nestedValueGuardPrefix = "__vlng_"

// nestedValueGuard is one filter on label whose nested spelling parent.key the stats read: an exact filter
// label="value", or (re set) a regexp filter label=~"re", whose value pattern is pattern (nestedValueGuardRegexp).
type nestedValueGuard struct {
	label, parent, key, value string
	// re is the regexp as written, lokiPattern the whole-value pattern Loki's filter matches, pattern the string
	// contents it accepts (nestedValueGuardRegexp).
	re, lokiPattern, pattern string
}

// dotted is the field unpack_json gives the nested value (and a literal dotted key) of the label.
func (g nestedValueGuard) dotted() string { return g.parent + "." + g.key }

// String identifies the guard in a probe verdict key: a verdict found with one value is no verdict for another.
func (g nestedValueGuard) String() string {
	if g.re != "" {
		return g.label + "=~" + g.re
	}
	return g.label + "=" + g.value
}

// valuePattern matches the text of a JSON string's content the filter accepts: the value, or a regexp guard's
// pattern, which matches no quote, backslash or newline.
func (g nestedValueGuard) valuePattern() string {
	if g.re != "" {
		return "(?:" + g.pattern + ")"
	}
	return regexp.QuoteMeta(g.value)
}

// valueFilter is the filter on field: the value, or the regexp anchored as Loki anchors a label regexp.
func (g nestedValueGuard) valueFilter(field string) logsql.FilterExpr {
	if g.re != "" {
		return translate.WholeValueRegexpFilterExpr(field, g.lokiPattern, false, false)
	}
	return logsql.FieldFilter{Field: field, Op: logsql.FieldOpExact, Value: g.value}
}

var (
	nestedValueGuardPart = regexp.MustCompile(`^[A-Za-z0-9]+$`)
	// A short identifier, 1 to 64 characters: the "not v" pattern grows with the value (O(len(v)^2) bytes).
	nestedValueGuardValue = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,64}$`)
	nestedValueGuardNum   = regexp.MustCompile(`^-?(?:0|[1-9][0-9]*)(?:\.[0-9]+)?(?:[eE][+-]?[0-9]+)?$`)
)

// nestedValueGuardValueOK reports a value both sides print alike wherever it sits: a string of plain characters
// that no JSON scalar of another type (or VictoriaLogs' NaN and Inf reading) can spell.
func nestedValueGuardValueOK(v string) bool {
	if !nestedValueGuardValue.MatchString(v) || nestedValueGuardNum.MatchString(v) {
		return false
	}
	switch strings.ToLower(strings.TrimLeft(v, "+-")) {
	case "true", "false", "null", "nan", "inf", "infinity":
		return false
	}
	return true
}

// nestedValueGuards returns the guards of a plan: one per exact or regexp filter after `| json` on a label a_b that
// the plan does not group by, has no stored spelling for, and filters only once. Nil for any other plan, and with
// -json-line-fields-as-line-keys, whose placeholder lines the guard was not proven for.
func (p *Proxy) nestedValueGuards(plan *orderedJSONMetricPlan, stored map[string]string) []nestedValueGuard {
	if p.jsonLineKeysActive() || plan.parser != "json" || plan.validOnly || plan.mixedParsers || plan.projectedLabel != "" || !plan.nestedValueGuardStages() {
		return nil
	}
	var guards []nestedValueGuard
	for _, f := range plan.nestedValueGuardFilters() {
		parent, key, ok := strings.Cut(f.label, "_")
		if !ok || !nestedValueGuardPart.MatchString(parent) || !nestedValueGuardPart.MatchString(key) {
			continue
		}
		lokiPattern, pattern := "", ""
		if f.re != "" {
			if lokiPattern, pattern, ok = nestedValueGuardRegexp(f.re); !ok {
				continue
			}
		} else if !nestedValueGuardValueOK(f.value) {
			continue
		}
		if _, ok := stored[f.label]; ok || containsString(plan.unpackFields, f.label) ||
			plan.grouping != nil && (plan.grouping.Without || containsString(plan.grouping.Labels, f.label)) {
			continue
		}
		count := 0
		for _, other := range plan.pushdownFilters {
			if other.Field == f.label {
				count++
			}
		}
		if count != 1 {
			continue
		}
		guards = append(guards, nestedValueGuard{label: f.label, parent: parent, key: key, value: f.value, re: f.re, lokiPattern: lokiPattern, pattern: pattern})
	}
	return guards
}

// nestedValueGuardStages reports a pipeline of line filters, one JSON parser, label filters and drops that do not
// keep labels by name or by value: the stages whose answer depends on the label only through its filter.
func (plan *orderedJSONMetricPlan) nestedValueGuardStages() bool {
	parsers := 0
	for _, stage := range plan.stages {
		switch {
		case stage.parser:
			if stage.logfmt || stage.unpack || stage.jsonField != "" {
				return false
			}
			parsers++
		case stage.filter != nil, stage.line != nil:
		case stage.fields != nil:
			if stage.keep || len(stage.match) != 0 {
				return false
			}
		default:
			return false
		}
	}
	return parsers == 1
}

// nestedValueGuardsKey is the context key of the guards the key-spelling probe applies.
type nestedValueGuardsKey struct{}

func withNestedValueGuards(ctx context.Context, guards []nestedValueGuard) context.Context {
	if len(guards) == 0 {
		return ctx
	}
	return context.WithValue(ctx, nestedValueGuardsKey{}, guards)
}

func nestedValueGuardsFrom(ctx context.Context) []nestedValueGuard {
	guards, _ := ctx.Value(nestedValueGuardsKey{}).([]nestedValueGuard)
	return guards
}

// nestedValueGuardsVerdictKey is the part of a probe verdict key the guards add: empty without guards, so the
// verdicts of every other plan keep their keys.
func nestedValueGuardsVerdictKey(ctx context.Context) string {
	guards := nestedValueGuardsFrom(ctx)
	if len(guards) == 0 {
		return ""
	}
	parts := make([]string, len(guards))
	for i, g := range guards {
		parts[i] = g.String()
	}
	if nestedValueGuardSplitFrom(ctx) {
		return ":nvg1s:" + strings.Join(parts, ",")
	}
	return ":nvg1:" + strings.Join(parts, ",")
}

// The patterns of the guard, over the JSON text of a line. Every run outside a set is written with vlNotInRun and
// JSON whitespace as [ \t\n\r]: a wide negated class (or \s, which VictoriaLogs prints as one) costs VictoriaLogs
// several milliseconds per pattern on every query parse; written so, each pattern parses in about 2 ms.
var (
	// nestedValueGuardString is a JSON string, escapes included.
	nestedValueGuardString = `"(?:` + vlNotInRun(`"\\`) + `|\\.)*"`
	// nestedValueGuardObjectBody is the text of an object up to its first nested object or its end: members whose
	// strings may hold braces, but no brace outside a string.
	nestedValueGuardObjectBody = `(?:` + vlNotInRun(`{}"`) + `|` + nestedValueGuardString + `)*`
)

// nestedValueGuardSpace is JSON whitespace.
const nestedValueGuardSpace = `[ \t\n\r]*`

// nestedValueGuardValueStart is the first character of a JSON value other than the marker @: a string, a number,
// true, false, null, an object or an array.
const nestedValueGuardValueStart = `["\-0-9tfn{\[]`

// sourcePattern matches the start of a value of the label in the text: a key directly inside an object opened by
// the parent key (at any depth: a superset), or the key "parent_key" or "parent.key" (at any depth), then the colon.
func (g nestedValueGuard) sourcePattern() string {
	parent, key := regexp.QuoteMeta(g.parent), regexp.QuoteMeta(g.key)
	return `(?:"` + parent + `"` + nestedValueGuardSpace + `:` + nestedValueGuardSpace + `\{` + nestedValueGuardObjectBody + `"` + key + `"|"` +
		parent + `[._]` + key + `")` + nestedValueGuardSpace + `:` + nestedValueGuardSpace
}

// holdsValuePattern is the rest of a source holding the value, or a string with an escape (which may spell it).
func (g nestedValueGuard) holdsValuePattern() string {
	return `"(?:` + g.valuePattern() + `"|` + vlNotInRun(`"\\`) + `\\)`
}

// storedField holds a copy, taken before the probe's unpack, of a stored field named like the nested name (structured
// metadata or an attribute "error.name"): the probe's unpack overwrites it with the body's value.
func (g nestedValueGuard) storedField() string { return nestedValueGuardPrefix + "s_" + g.label }

// storedPipes copy the stored nested-name field, ahead of the probe's own pipes.
func (g nestedValueGuard) storedPipes() []logsql.Pipe {
	return []logsql.Pipe{logsql.PipeCopy{Pairs: [][2]string{{quoteLogsQLIdent(g.dotted()), g.storedField()}}}}
}

// markField is the copy of the line in which markPipes turn every source holding the value into a marker.
func (g nestedValueGuard) markField() string { return nestedValueGuardPrefix + "m_" + g.label }

// markPipes copy the line and replace the value of every source holding "value" by the marker @ (outside a string,
// so the object stays one object for sourcePattern). A source left holding something else is one that is not the
// value, or a second source of the value in the same object (a superset: it only flags the line). One small pattern
// replaces a "not the value" alternation whose size grew with the value and cost VictoriaLogs about 0.15 s to parse.
func (g nestedValueGuard) markPipes() []logsql.Pipe {
	return []logsql.Pipe{
		logsql.PipeCopy{Pairs: [][2]string{{"_msg", g.markField()}}},
		logsql.PipeReplaceRegexp{Field: g.markField(), Regex: `(` + g.sourcePattern() + `)"` + g.valuePattern() + `"`, Replacement: "${1}@"},
	}
}

// risk is the filter a line the stats cannot answer for this guard matches, given field, the field holding
// unpack_json's value of the nested name (VictoriaLogs keeps the last of repeated sources). Such a line holds the
// nested name and one of:
//   - VictoriaLogs reads v, and a source of the label holds another value (markPipes left it unmarked): another
//     string, or a number, boolean, null, object or array (Loki may read that one first);
//   - VictoriaLogs reads another value, and a source holds v or an escape (Loki may read v first);
//   - an object opened by the parent key holds a nested object, behind which sourcePattern cannot see, and the line
//     holds v or a backslash;
//
// or VictoriaLogs reads the nested name as empty (an empty string read last) while a nested source holds v or an empty
// string (Loki reads an empty string first, and a later top-level v is the stats' value), or the line
// carries a stored field of the nested name (storedPipes), which the stats do not read. Both sides skip a null source
// (recorded), so a null is no source.
//
// A line with sources that all agree about v is not flagged: its stats count is Loki's whatever the order.
func (g nestedValueGuard) risk(field string) logsql.FilterExpr {
	src := g.sourcePattern()
	msg := func(pattern string) logsql.FilterExpr {
		return logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: pattern}
	}
	value := g.valueFilter(field)
	present := logsql.FieldFilter{Field: field, Op: logsql.FieldOpAny}
	holdsValue := msg(regexp.QuoteMeta(g.value) + `|\\`)
	if g.re != "" {
		holdsValue = msg(`"` + g.valuePattern() + `"|\\`)
	}
	holdsV := g.holdsValuePattern()
	clauses := logsql.AnyOfLower{
		logsql.Group{Expr: logsql.AllOf{
			present,
			logsql.Group{Expr: logsql.AnyOfLower{
				logsql.Group{Expr: logsql.AllOf{value, logsql.FieldFilter{Field: g.markField(), Op: logsql.FieldOpRegexp, Value: src + nestedValueGuardValueStart}}},
				logsql.Group{Expr: logsql.AllOf{logsql.Exclude{Expr: value}, msg(src + holdsV)}},
				// An object opened by the parent key that holds a nested object: sourcePattern cannot see past it.
				logsql.Group{Expr: logsql.AllOf{msg(`"` + regexp.QuoteMeta(g.parent) + `"` + nestedValueGuardSpace + `:` + nestedValueGuardSpace + `\{` + nestedValueGuardObjectBody + `\{`), holdsValue}},
			}},
		}},
		// VictoriaLogs reads the nested name as empty while a nested source holds v (an empty string after it), or holds
		// an empty string, which Loki may read first while the stats count a later top-level v.
		logsql.Group{Expr: logsql.AllOf{logsql.Exclude{Expr: present}, msg(g.nestedSourcePattern() + `"(?:"|` + holdsV[1:] + `)`)}},
		// A stored field of the nested name: the probe's unpack overwrote it, the stats do not read it.
		logsql.FieldFilter{Field: g.storedField(), Op: logsql.FieldOpAny},
	}
	if g.re != "" {
		// A regexp may accept a number, boolean or null, which the two sides print differently: a source holding one
		// (or an object or array) is a risk wherever it sits.
		clauses = append(clauses, msg(src+`[\-0-9tfn{\[]`))
	}
	return logsql.Group{Expr: clauses}
}

// nestedSourcePattern is sourcePattern without the top-level key "parent_key": the nested and dotted sources only.
func (g nestedValueGuard) nestedSourcePattern() string {
	parent, key := regexp.QuoteMeta(g.parent), regexp.QuoteMeta(g.key)
	return `(?:"` + parent + `"` + nestedValueGuardSpace + `:` + nestedValueGuardSpace + `\{` + nestedValueGuardObjectBody + `"` + key + `"|"` +
		parent + `\.` + key + `")` + nestedValueGuardSpace + `:` + nestedValueGuardSpace
}

// prefilter is the stats' filter ahead of the unpack for a guarded label: parsedFieldPrefilter's lines (the label
// stored, its word in the line, a \u escape), and the lines holding the words of the nested name.
func (g nestedValueGuard) prefilter() logsql.Pipe {
	return logsql.PipeFilter{Expr: g.prefilterExpr()}
}

// prefilterExpr is prefilter's filter.
func (g nestedValueGuard) prefilterExpr() logsql.FilterExpr {
	return logsql.Group{Expr: logsql.AnyOfLower{
		logsql.FieldFilter{Field: quoteLogsQLIdent(g.label), Op: logsql.FieldOpAny},
		logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpPhrase, Value: g.label},
		logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `\\u`},
		logsql.Group{Expr: logsql.AllOf{
			logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpPhrase, Value: g.parent},
			logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpPhrase, Value: g.key},
		}},
	}}
}

// mapPipes give the label the body's nested value where the line holds no value of its own (stored or top-level):
// unpack_json of the dotted name under nestedValueGuardPrefix, then the copy, except an array, which Loki skips.
func (g nestedValueGuard) mapPipes() []logsql.Pipe {
	name := nestedValueGuardPrefix + g.dotted()
	field := quoteLogsQLIdent(name)
	label := quoteLogsQLIdent(g.label)
	return []logsql.Pipe{
		logsql.PipeUnpackJSON{
			If:           logsql.Exclude{Expr: logsql.FieldFilter{Field: label, Op: logsql.FieldOpAny}},
			Fields:       []string{quoteLogsQLIdent(g.dotted())},
			ResultPrefix: nestedValueGuardPrefix,
		},
		logsql.PipeFormat{
			If: logsql.AllOf{
				logsql.Exclude{Expr: logsql.FieldFilter{Field: label, Op: logsql.FieldOpAny}},
				logsql.FieldFilter{Field: field, Op: logsql.FieldOpAny},
				logsql.Exclude{Expr: logsql.FieldFilter{Field: field, Op: logsql.FieldOpRegexp, Value: `^\[`}},
			},
			Template:    "<" + name + ">",
			ResultField: label,
		},
		logsql.PipeDelete{Labels: []string{field}},
	}
}

// appendPipes writes pipes after text, each led by a space.
func appendPipes(text string, pipes ...logsql.Pipe) string {
	var sb strings.Builder
	sb.WriteString(text)
	for _, pipe := range pipes {
		sb.WriteByte(' ')
		sb.WriteString(pipe.String())
	}
	return sb.String()
}

// nestedValueGuardFor returns the guard of a dotted name among guards. It builds no string: the path without
// guards allocates nothing more than before.
func nestedValueGuardFor(guards []nestedValueGuard, dotted string) (nestedValueGuard, bool) {
	for _, g := range guards {
		if len(dotted) == len(g.parent)+1+len(g.key) && strings.HasPrefix(dotted, g.parent) &&
			dotted[len(g.parent)] == '.' && dotted[len(g.parent)+1:] == g.key {
			return g, true
		}
	}
	return nestedValueGuard{}, false
}

// nestedValueGuardOfLabel returns the guard of a label among guards.
func nestedValueGuardOfLabel(guards []nestedValueGuard, label string) (nestedValueGuard, bool) {
	for _, g := range guards {
		if g.label == label {
			return g, true
		}
	}
	return nestedValueGuard{}, false
}

// nestedValueGuardedSpellingRisk is the key-spelling probe with the guards (gatedRiskExists sends the gated text, or
// the ungated one when the gated text is over VictoriaLogs' default -search.maxQueryLen). A text VictoriaLogs still
// refuses as too long (an operator lowered the limit) is sent as before the guards: that probe flags every nested
// spelling, which only sends more requests to the raw rows.
func (p *Proxy) nestedValueGuardedSpellingRisk(ctx context.Context, base string, fields []string, stored map[string]string, start, end time.Time) (bool, error) {
	plain := withoutNestedValueGuards(ctx)
	old := func() (bool, error) {
		p.observeInternalOperation(ctx, "nested_value_guard", "too_long", 0)
		return p.gatedRiskExists(plain, func(gated bool) string { return orderedJSONKeySpellingQuery(plain, base, fields, stored, gated) }, start, end)
	}
	risky, err := p.gatedRiskExists(ctx, func(gated bool) string { return orderedJSONKeySpellingQuery(ctx, base, fields, stored, gated) }, start, end)
	var tooLong *queryTooLongError
	if errors.As(err, &tooLong) {
		return old()
	}
	if err == nil {
		outcome := "clean"
		if risky {
			outcome = "risky"
		}
		p.observeInternalOperation(ctx, "nested_value_guard", outcome, 0)
	}
	return risky, err
}

// withoutNestedValueGuards hides the guards from the probes run under ctx.
func withoutNestedValueGuards(ctx context.Context) context.Context {
	if len(nestedValueGuardsFrom(ctx)) == 0 {
		return ctx
	}
	return context.WithValue(ctx, nestedValueGuardsKey{}, []nestedValueGuard(nil))
}

// nestedValueGuardRace answers a window the key-spelling probe flagged, for a plan with guards. The flag may come
// from nested-name lines whose sources agree, which the guarded stats answer exactly, or from a line they cannot
// answer. Proving the first needs the guarded probe to read every candidate line, while the raw rows the flag leads
// to are read in time chunks past their read bounds (time_chunks_rows.go) and cost VictoriaLogs less than that proof
// (measured on VictoriaLogs v1.54.0: over 6 h of 1.1 GiB of value lines the guarded probe took 3.6 s where the raw read
// took 1.0 s; started beside a 24 h raw read of that data it slowed the read from 3.1 s to 4.4 s). So the raw rows are
// read first and alone, as without the guard; only when they end without an answer does the guarded side start, and
// then:
//   - the raw rows (collectOrderedJSONMetric, the answer without the guard) answer: the guarded side is cancelled, and
//     the body comes back not served with parseDisagreement set (the raw route's answer, which the caller records
//     and keeps as it does without the guard);
//   - the guarded probe is clean and the guarded stats answer: the raw read is cancelled;
//   - the guarded probe flags a line, or the guarded stats do not answer: the raw rows' answer or error stands.
//
// The probe round that flagged the window ran as before the guards (the same texts, verdict keys and VictoriaLogs
// calls), so a window without a nested-name line, or a plan without guards, never gets here. Each outcome is counted
// in loki_vl_proxy_internal_operation_total{operation="nested_value_guard"}.
func (p *Proxy) nestedValueGuardRace(ctx context.Context, rawAnswer func(context.Context) ([]byte, error),
	guardedRisk func(context.Context) (bool, error), guardedStats func(context.Context) ([]byte, bool, bool, error)) ([]byte, bool, bool, error) {
	type answer struct {
		body         []byte
		served, risk bool
		err          error
	}
	rawCtx, cancelRaw := context.WithCancel(ctx)
	guardCtx, cancelGuard := context.WithCancel(ctx)
	var running sync.WaitGroup
	defer func() {
		cancelRaw()
		cancelGuard()
		running.Wait()
	}()
	rawDone, guardDone := make(chan answer, 1), make(chan answer, 1)
	rawFailed := make(chan struct{}) // closed when the raw rows end without an answer
	running.Go(func() {
		var body []byte
		err, failed := ctx.Value(nestedValueGuardRawErrKey{}).(error)
		if !failed || err == nil {
			// The raw rows, unless an earlier attempt of this request read them and failed (nestedValueGuardRetry).
			body, err = rawAnswer(rawCtx)
		}
		if err != nil {
			close(rawFailed) // no answer: the guarded side starts now
		}
		rawDone <- answer{body: body, served: err == nil, err: err}
	})
	running.Go(func() {
		// The guarded side starts only once the raw rows have ended without an answer: a window they answer is answered
		// by them alone, with no other VictoriaLogs work beside them.
		select {
		case <-rawFailed:
		case <-guardCtx.Done():
			guardDone <- answer{err: guardCtx.Err()}
			return
		}
		risky, err := guardedRisk(guardCtx)
		if err != nil || risky {
			guardDone <- answer{risk: risky, err: err}
			return
		}
		body, served, _, err := guardedStats(guardCtx)
		guardDone <- answer{body: body, served: served && err == nil, err: err}
	})
	var raw, guard *answer
	for raw == nil || guard == nil {
		select {
		case a := <-rawDone:
			raw = &a
			if a.served {
				cancelGuard()
				p.observeInternalOperation(ctx, "nested_value_guard", "raw_first", 0)
				// Not served by the stats: the caller records the raw-row evaluator and keeps the raw route's steps, as
				// without the guard, and answers with this body instead of reading the rows again.
				return a.body, false, true, nil
			}
		case a := <-guardDone:
			guard = &a
			if a.served {
				cancelRaw()
				p.observeInternalOperation(ctx, "nested_value_guard", "stats_first", 0)
				return a.body, true, false, nil
			}
		}
	}
	if errors.Is(guard.err, errLevelNotStored) || errors.Is(guard.err, errStatsGroupGuard) {
		// The guarded stats need the caller's next attempt (the level chain, or the stats without the stored level):
		// that attempt races again, with the raw rows' error and without reading them again.
		p.observeInternalOperation(ctx, "nested_value_guard", "next_attempt", 0)
		return nil, false, false, &nestedValueGuardRetry{next: guard.err, raw: raw.err}
	}
	// Neither answered: the raw rows' error is the answer, as without the guard.
	outcome := "raw_error"
	if guard.risk {
		outcome = "risky"
	}
	p.observeInternalOperation(ctx, "nested_value_guard", outcome, 0)
	return nil, false, false, raw.err
}

// nestedValueGuardRetry is the race's answer when neither side answered and the guarded stats need the caller's next
// attempt (errLevelNotStored or errStatsGroupGuard, which it unwraps to). It carries the raw rows' error, which the
// next attempt's race uses instead of reading the rows again (withNestedValueGuardRawErr).
type nestedValueGuardRetry struct{ next, raw error }

func (e *nestedValueGuardRetry) Error() string { return e.next.Error() }
func (e *nestedValueGuardRetry) Unwrap() error { return e.next }

type nestedValueGuardRawErrKey struct{}

// withNestedValueGuardRawErr carries into the next attempt the raw rows' error of a race that asked for it: ctx
// unchanged for any other error, so no other request pays for it.
func withNestedValueGuardRawErr(ctx context.Context, err error) context.Context {
	retry, ok := err.(*nestedValueGuardRetry) // returned as is by orderedJSONStatsBuckets
	if !ok || retry.raw == nil {
		return ctx
	}
	return context.WithValue(ctx, nestedValueGuardRawErrKey{}, retry.raw)
}

// orderedJSONRawAnswer is the raw-row evaluator's answer to a plan, as the routes that fall back to it build it.
func (p *Proxy) orderedJSONRawAnswer(ctx context.Context, plan *orderedJSONMetricPlan, start, end time.Time, step time.Duration, isRange bool) ([]byte, error) {
	series, err := p.collectOrderedJSONMetric(ctx, plan, start, end, step)
	if err != nil {
		return nil, err
	}
	return buildOrderedJSONMetric(withMetricSampleLimit(ctx, p.maxMetricSamples()), plan, series, start, end, step, isRange, p.orderedJSONMetricMaxBytes())
}

// nestedValueGuardTexts are the LogsQL texts of one guard, rendered once from its typed nodes (the nodes are
// immutable and depend only on the label and the value): each pipe text leads with a space.
type nestedValueGuardTexts struct {
	prefilter, mapPipes, stores, marks, risk string
	// splitStats and splitRows are the per-line split's pipes (ordered_json_nested_value_split.go).
	splitStats, splitRows string
}

// nestedValueGuardTextMemo holds the texts of the guards seen, keyed by the guard (label and value), tenant-independent,
// bounded by the bytes of its texts (textMemo, two generations of 1 MiB).
var nestedValueGuardTextMemo = newTextMemo(1 << 20)

// texts are the guard's rendered texts, from the memo.
func (g nestedValueGuard) texts() *nestedValueGuardTexts {
	if t, ok := nestedValueGuardTextMemo.load(g); ok {
		return t.(*nestedValueGuardTexts)
	}
	t := &nestedValueGuardTexts{
		prefilter:  appendPipes("", g.prefilter()),
		mapPipes:   appendPipes("", g.mapPipes()...),
		stores:     appendPipes("", g.storedPipes()...),
		marks:      appendPipes("", g.markPipes()...),
		risk:       g.risk(quoteLogsQLIdent(g.dotted())).String(),
		splitStats: appendPipes("", g.splitPipes(false)...),
		splitRows:  appendPipes("", g.splitPipes(true)...),
	}
	nestedValueGuardTextMemo.store(g, int64(len(t.prefilter)+len(t.mapPipes)+len(t.stores)+len(t.marks)+len(t.risk)+len(t.splitStats)+len(t.splitRows)), t, false)
	return t
}
