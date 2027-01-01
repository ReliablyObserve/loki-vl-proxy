package proxy

import (
	"context"
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/capability"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// The presence class counts the ungrouped sum of `| json | logfmt | drop __error__, __error_details__ | K!=""` (or
// K="v") natively in VictoriaLogs: one unpack of the key per row, JSON for a line that opens with `{` and logfmt for
// every other line, read under a result prefix. A row on which VictoriaLogs' unpack and Loki's two parsers can read the
// key differently is dirty: it is marked in the same scan, counted per bucket, and read again as a raw row by the exact
// evaluator for the buckets that hold one. The answer is the native count of the clean rows plus the evaluator's count
// of the dirty ones.
//
// A row is dirty when (presenceDirtyGuards):
//   - the line opens with whitespace (Loki's JSON parser skips it, the class's JSON test does not);
//   - the key is underscored and the line holds a word its sanitized spelling starts with (`k8s` for k8s_pod_name:
//     `k8s.pod.name=`, `k8s-pod-name=` and `{"k8s":{"pod_name":...}}` write the label in Loki, not in the unpack);
//   - the line holds the key as a word and one of:
//   - the unpacked value is empty on a JSON line, or on a logfmt line that holds a control character or a quoted
//     value followed by another character than a space;
//   - the unpacked value holds a quote, an apostrophe, `=`, a backslash or a control character, or opens an object
//     or an array;
//   - the line holds an apostrophe or a backquote (VictoriaLogs' logfmt unquotes 'x' and `x`, Loki's keeps both);
//   - the key's word appears twice (a duplicate key: Loki's logfmt keeps the first non-empty value, VictoriaLogs the
//     last);
//   - the line is JSON and holds NaN or Inf in any case, or a number that opens with `+` or `.` (Loki's JSON parser
//     stops there);
//   - the line is logfmt and a quoted value after `=` is never closed (Loki's logfmt stops there, VictoriaLogs' reads
//     on from the next space).
//
// A backslash alone does not make a row dirty: escapes in keys and values read the same in both (the table's escaped
// keys, values and quotes), and an escape that leaves the value different leaves a backslash, a quote or a control
// character in it, or no value.
//
// The guards are held to Loki's recorded answers for every line of the forward-order table over VictoriaLogs v1.49
// and v1.54 (TestPresenceClassGuardsMatchRecordedLoki): every line the class calls clean has Loki's keep and value.
//
// The window's stored field names are read after the scan: a field of the key's name (a stream label or structured
// metadata Loki would read instead of the parsed key) or of a scratch name of the class sends the request back to the
// evaluator.
//
// conformance: semantics/ungrouped-mixed-parser-sum-filter
const (
	presenceValuePrefix = "__vlpc_v_"
	presenceMarkField   = "__vlpc_x"
	presenceScratch     = "__vlpc_"
	presenceDirtyValue  = "d"
)

// presenceStats is the presence class of a plan: the key and, for an equality filter, the value.
type presenceStats struct {
	key   string
	value string
	eq    bool
}

var presenceEqualValue = regexp.MustCompile(`^[!#-<>-\[\]-~]{1,256}$`)

// presenceFunction reports the range functions the class counts: lines (count_over_time, rate) or their bytes
// (bytes_over_time, bytes_rate: the sum of the stored line lengths, every line the filter keeps holds the key).
func presenceFunction(function string) bool {
	switch function {
	case "count_over_time", "rate", "bytes_over_time", "bytes_rate":
		return true
	}
	return false
}

// presenceStatsClass admits the ungrouped count, rate, bytes or bytes rate of the forward order `| json | logfmt`
// whose only stages are the drop of the error labels and one presence or equality filter on the parsed key.
func (plan *orderedJSONMetricPlan) presenceStatsClass() (presenceStats, bool) {
	if !plan.mixedParsers || !plan.aggregated || plan.grouping != nil && (plan.grouping.Without || len(plan.grouping.Labels) != 0) ||
		plan.mixedErrorsCanSurvive || plan.derivesLevel || plan.preserveError || len(plan.preLevelFilters) != 0 ||
		len(plan.earlyFilters) != 0 || plan.fetchQuery != plan.selector || !presenceFunction(plan.function) {
		return presenceStats{}, false
	}
	filter, ok := plan.presenceStages()
	if !ok {
		return presenceStats{}, false
	}
	key := filter.filter.Field
	if !presenceKeyOK(key) {
		return presenceStats{}, false
	}
	if _, ip := filter.filter.IPFilter(key); ip {
		return presenceStats{}, false
	}
	switch {
	case filter.filter.Op == "!=" && filter.filter.Value == "":
		return presenceStats{key: key}, true
	case filter.filter.Op == "=" && presenceEqualValue.MatchString(filter.filter.Value):
		// A printable value without a space, a quote, `=` or a backslash: a value Loki replaced (invalid UTF-8 turns
		// into spaces) never equals it, and the rows whose value holds the other three are dirty.
		return presenceStats{key: key, value: filter.filter.Value, eq: true}, true
	}
	return presenceStats{}, false
}

// presenceStages returns the filter stage of the class's four stages: bare `| json`, bare `| logfmt`, the drop of
// __error__ and __error_details__, and one label filter.
func (plan *orderedJSONMetricPlan) presenceStages() (orderedJSONStage, bool) {
	if len(plan.stages) != 4 {
		return orderedJSONStage{}, false
	}
	first, second, drop, filter := plan.stages[0], plan.stages[1], plan.stages[2], plan.stages[3]
	ok := first.parser && !first.logfmt && !first.unpack && first.jsonField == "" && first.line == nil &&
		second.parser && second.logfmt && !second.unpack && second.line == nil &&
		!drop.parser && !drop.keep && len(drop.match) == 0 && len(drop.fields) == 2 && drop.fields[errorLabel] && drop.fields[errorDetailsLabel] &&
		!filter.parser && filter.filter != nil && filter.line == nil && len(filter.fields) == 0
	return filter, ok
}

// presenceKeyOK admits a plain label name the class's guards cover: not a name the proxy or Loki derives
// (level, detected_level, service_name), not an internal or _extracted name.
func presenceKeyOK(key string) bool {
	if key == "" || !classKeyLengthOK(key) || !isValidLabelName(key) || !orderedJSONPushdownLabelOK(key) ||
		strings.HasPrefix(key, "_") || strings.HasSuffix(key, "_") || strings.Contains(key, "__") ||
		strings.HasSuffix(key, "_extracted") {
		return false
	}
	switch key {
	case "level", "detected_level", "service_name":
		return false
	}
	return true
}

func presenceMsg(op logsql.FieldOp, value string) logsql.FieldFilter {
	return logsql.FieldFilter{Field: "_msg", Op: op, Value: value}
}

// presenceAnyCase matches the lines that hold word in any case, as a word (VictoriaLogs' i(), v1.49 and later).
func presenceAnyCase(word string) logsql.CaseInsensitive {
	return logsql.CaseInsensitive{Field: "_msg", Value: word}
}

// presenceJSONLine is the class's test for a JSON line: the line opens with `{`.
func presenceJSONLine() logsql.FieldFilter { return presenceMsg(logsql.FieldOpExactPrefix, "{") }

// presenceUnpackPipes read the key under the class's prefix: JSON for a line that opens with `{`, logfmt otherwise.
func presenceUnpackPipes(key string) []logsql.Pipe {
	return []logsql.Pipe{
		logsql.PipeUnpackJSON{If: presenceJSONLine(), Fields: []string{key}, ResultPrefix: presenceValuePrefix},
		logsql.PipeUnpackLogfmt{If: logsql.NotExpr{Expr: presenceJSONLine()}, Fields: []string{key}, ResultPrefix: presenceValuePrefix},
	}
}

// presenceGuard is one part of the dirty-row filter, named for the guard tests.
type presenceGuard struct {
	name   string
	filter logsql.FilterExpr
	// oneWay marks a guard whose rows VictoriaLogs can only read a key Loki does not: such a row differs only when
	// the unpacked value passes the plan's filter.
	oneWay bool
}

// The regexps of the dirty-row guards, written with vlNotInRunFast and vlNotInLast: the [^set] spellings they match as
// (="(?:[^"\\]|\\.)*"[^ ], ="[^"]*$ and \\"[^"]*$, TestVLNotInMatchesTheNegatedClass) cost VictoriaLogs 8 to 15 ms
// each to parse (v1.49.0 and v1.54.0), about 36 ms of every presence stats call, which a one-hour query pays on each
// of its parts.
var (
	presenceQuotedThenText   = `="` + vlNotInRunFast(`"\\`, `\\.`) + `"` + vlNotInLast(` `)
	presenceOpenQuote        = `="` + vlNotInRunFast(`"`, "") + `$`
	presenceOpenEscapedQuote = `\\"` + vlNotInRunFast(`"`, "") + `$`
)

// presenceDirtyGuards are the parts of the dirty-row filter (see the class comment): the line guards, which make a row
// dirty alone, and the word guards, which do when the line also holds the key's word. The cheap message tests come
// first: VictoriaLogs stops an OR at the first test that holds and an AND at the first that fails, so most rows pay
// for the key's word only.
func presenceDirtyGuards(key string) (line, word []presenceGuard) {
	line = []presenceGuard{
		{name: "whitespace", filter: logsql.AnyOf{
			presenceMsg(logsql.FieldOpExactPrefix, " "),
			presenceMsg(logsql.FieldOpExactPrefix, "\t"),
			presenceMsg(logsql.FieldOpExactPrefix, "\n"),
			presenceMsg(logsql.FieldOpExactPrefix, "\r"),
		}},
	}
	// An underscored key has other spellings both parsers sanitize to it (k8s.pod.name, k8s-pod-name, a nested
	// {"k8s":{"pod_name":...}}); VictoriaLogs' unpack reads only the key itself. Each starts with a word the key's
	// sanitized spelling starts with.
	if parts := strings.Split(key, "_"); len(parts) > 1 {
		alias := logsql.AnyOf{}
		for i := 1; i < len(parts); i++ {
			alias = append(alias, presenceMsg(logsql.FieldOpPhrase, strings.Join(parts[:i], "_")))
		}
		line = append(line, presenceGuard{name: "alias word", filter: alias})
	}
	value := presenceValuePrefix + key
	// NaN and Inf in any case: VictoriaLogs' i() reads every row the eight phrases of each word read, in one pass over
	// the line instead of eight (TestPresenceAnyCaseHazardMatchesPhrases); the rows it adds hold a letter outside ASCII
	// (İnf) and are read raw, as any dirty row.
	hazards := logsql.AnyOf{presenceAnyCase("nan"), presenceAnyCase("inf"), presenceMsg(logsql.FieldOpRegexp, `:\s*[+.]`)}
	word = []presenceGuard{
		// An empty unpack differs from Loki on a JSON line (Loki's lenient JSON, then its logfmt over the text) and on
		// a logfmt line that Loki reads on where VictoriaLogs' logfmt stops or splits otherwise: a control character
		// (Loki separates keys at a tab or a line break, VictoriaLogs at a space only), or a quoted value followed by
		// another character than a space (VictoriaLogs stops there). The checks after the empty value read only the
		// rows VictoriaLogs reads no value on.
		{name: "empty value", filter: logsql.AllOf{logsql.FieldFilter{Field: value, Op: logsql.FieldOpEmpty}, logsql.AnyOf{
			presenceJSONLine(),
			presenceMsg(logsql.FieldOpRegexp, `[\x00-\x1f]`),
			presenceMsg(logsql.FieldOpRegexp, presenceQuotedThenText),
		}}},
		{name: "value text", filter: logsql.AnyOf{
			logsql.FieldFilter{Field: value, Op: logsql.FieldOpRegexp, Value: `[\x00-\x1f"'=\\]`},
			logsql.FieldFilter{Field: value, Op: logsql.FieldOpExactPrefix, Value: "["},
			logsql.FieldFilter{Field: value, Op: logsql.FieldOpExactPrefix, Value: "{"},
		}},
		{name: "single quote", filter: presenceMsg(logsql.FieldOpRegexp, "['`]")},
		{name: "duplicate word", filter: logsql.Sequence{Parts: []string{key, key}}},
		{name: "JSON hazard", filter: logsql.AllOf{presenceJSONLine(), hazards}},
		// A logfmt value whose quote never closes: Loki's logfmt stops there, VictoriaLogs' reads the value up to the
		// next space and the keys after it. After such a quote the line holds no quote, or only escaped ones, the last
		// of which no quote follows: `="` or `\"` with no quote after it (an escaped backslash before a closing quote
		// reads as an escaped quote here, which only marks more rows).
		{name: "open quote", filter: logsql.AllOf{logsql.NotExpr{Expr: presenceJSONLine()}, logsql.AnyOf{
			presenceMsg(logsql.FieldOpRegexp, presenceOpenQuote), presenceMsg(logsql.FieldOpRegexp, presenceOpenEscapedQuote),
		}}, oneWay: true},
	}
	return line, word
}

// presenceDirtyFilter selects the rows the native count may read differently from Loki. Under an equality filter a
// one-way guard reads only the rows whose unpacked value equals the filter's (the others count in neither).
func presenceDirtyFilter(c presenceStats) logsql.FilterExpr {
	line, word := presenceDirtyGuards(c.key)
	out := logsql.AnyOf{}
	for _, g := range line {
		out = append(out, g.filter)
	}
	any := logsql.AnyOf{}
	for _, g := range word {
		if g.oneWay && c.eq {
			any = append(any, logsql.AllOf{c.match(), g.filter})
			continue
		}
		any = append(any, g.filter)
	}
	return append(out, logsql.AllOf{presenceMsg(logsql.FieldOpPhrase, c.key), any})
}

// presenceMatch is the filter of the plan on the unpacked value.
func (c presenceStats) match() logsql.FilterExpr {
	if c.eq {
		return logsql.FieldFilter{Field: presenceValuePrefix + c.key, Op: logsql.FieldOpExact, Value: c.value}
	}
	return logsql.FieldFilter{Field: presenceValuePrefix + c.key, Op: logsql.FieldOpNotExact, Value: ""}
}

// presenceNativeQuery counts per bucket the clean rows that pass the filter (group g empty) and the dirty rows
// (g="d") in one scan; with bytes it sums their line lengths instead (a kept or dirty line is never empty, so a bucket
// with rows has a sum above zero).
func presenceNativeQuery(base string, c presenceStats, bytes bool) (string, string) {
	kept := []string{"_time", presenceMarkField}
	if bytes {
		kept = []string{"_time", "_msg", presenceMarkField}
	}
	pipes := presenceUnpackPipes(c.key)
	pipes = append(pipes,
		logsql.PipeFormat{Template: presenceDirtyValue, ResultField: presenceMarkField, If: presenceDirtyFilter(c)},
		logsql.PipeFilter{Expr: logsql.AnyOf{logsql.FieldFilter{Field: presenceMarkField, Op: logsql.FieldOpExact, Value: presenceDirtyValue}, c.match()}},
		logsql.PipeFields{Labels: kept},
		logsql.PipeRename{Pairs: [][2]string{{presenceMarkField, mixedStatsGroupField}}},
	)
	stats := mixedJSONCountStats()
	if bytes {
		stats.Funcs = []logsql.StatsFuncAlias{{Func: logsql.SumLen{Field: "_msg"}, Alias: "c"}}
	}
	return appendMixedClassPipes(base, pipes), string(logsql.AppendStatsFuncs(nil, stats.Funcs))
}

// presenceRawQuery reads the dirty rows as stored: the class's scratch field is deleted after the filter.
func presenceRawQuery(base string, c presenceStats) string {
	pipes := presenceUnpackPipes(c.key)
	pipes = append(pipes,
		logsql.PipeFilter{Expr: presenceDirtyFilter(c)},
		logsql.PipeDelete{Labels: []string{presenceValuePrefix + c.key}},
	)
	return appendMixedClassPipes(base, pipes)
}

// presenceFieldNamesClean reports whether no stored field of the window can stand for the key (its name, or a name
// that sanitizes to it under any label style) or collide with a scratch field of the class.
func presenceFieldNamesClean(key string, names []string) bool {
	want := presenceNameNorm(key)
	for _, name := range names {
		if strings.HasPrefix(name, presenceScratch) || name == key || presenceNameNorm(name) == want {
			return false
		}
	}
	return true
}

// presenceNameNorm folds a name to its letters and digits separated by single underscores: a superset of the spellings
// any label style reads as the same label.
func presenceNameNorm(name string) string {
	var b strings.Builder
	pending := false
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' {
			if pending && b.Len() > 0 {
				b.WriteByte('_')
			}
			pending = false
			b.WriteByte(c)
			continue
		}
		pending = true
	}
	return b.String()
}

// collectPresenceStats serves a plan of the presence class: the native count of the clean rows, the exact evaluator
// over the buckets with a dirty row, and the window's field names read after both. served is false when the class
// does not apply or the field names send the request back to the evaluator.
func (p *Proxy) collectPresenceStats(ctx context.Context, plan *orderedJSONMetricPlan, start, end time.Time, step time.Duration) (map[string]manualSeriesSamples, bool, error) {
	class, ok := plan.presenceStatsClass()
	if !ok || step <= 0 || end.Before(start) || plan.window < step || p.labelTranslator == nil || len(p.labelTranslator.vlToLoki) != 0 || p.jsonLineKeysActive() {
		return nil, false, nil
	}
	if !p.caps.For(ctx).On(capability.MixedJSONRowStats) {
		return nil, false, nil
	}
	bucket, ok := slidingStatsBucket(step, plan.window)
	if !ok {
		return nil, false, nil
	}
	base, err := p.translateQueryWithContext(ctx, plan.fetchQuery)
	if err != nil {
		return nil, true, err
	}
	query, agg := presenceNativeQuery(base, class, plan.function == "bytes_over_time" || plan.function == "bytes_rate")
	raw := presenceRawQuery(base, class)
	if !classQueriesFit(appendMixedClassPipes(query, []logsql.Pipe{mixedJSONCountStats()}), raw) {
		return nil, false, nil
	}
	fetchStart := start.Add(-plan.window)
	series, err := p.collectRangeMetricHits(withPresenceSplit(guardStatsGroups(ctx), base), query, []string{mixedStatsGroupField}, []string{mixedStatsGroupField}, false, agg, fetchStart, end, bucket)
	if err != nil {
		return nil, true, err
	}
	clean := map[string]manualSeriesSamples{}
	var edges []int64
	for _, entry := range series {
		switch entry.Metric[mixedStatsGroupField] {
		case "":
			clean[canonicalLabelsKey(map[string]string{})] = manualSeriesSamples{Metric: map[string]string{}, Samples: entry.Samples}
		case presenceDirtyValue:
			for _, sample := range entry.Samples {
				if sample.value > 0 {
					edges = append(edges, sample.ts)
				}
			}
		default:
			return nil, true, errors.New("invalid backend presence class group")
		}
	}
	dropSeriesWithoutPoints(clean, start, end, step, plan.window)
	if len(edges) != 0 {
		reader, err := p.newOrderedJSONRowReader()
		if err != nil {
			return nil, true, err
		}
		reader.staticClassTransport = true
		rows, err := p.collectOrderedJSONRowSpansUsingReader(ctx, plan, reader, raw, orderedJSONRowSpans(edges, bucket), start, end, step)
		if err != nil {
			return nil, true, err
		}
		mergeOrderedJSONRowSeries(clean, rows, false)
	}
	// The selector's field listing reads block headers only, its answer capped: it is admitted at once, and as a scan of
	// its class (withBoundedListing), so the class is measured for the Drilldown listings that follow. Waiting for a
	// slot as a class nobody measured, started as a split scan's parts ended, it waited about a second.
	names, listed := p.mixedClassWindowFieldNames(withBoundedListing(ctx), base, fetchStart, end, bucket)
	if !listed || !presenceFieldNamesClean(class.key, names) {
		p.observeInternalOperation(ctx, "presence_class", "field_names", 0)
		return nil, false, nil
	}
	p.observeInternalOperation(ctx, "presence_class", "served", 0)
	return clean, true, nil
}
