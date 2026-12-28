package proxy

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	stdjson "encoding/json"
	"io"
	"maps"
	"math"
	"net/url"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	fj "github.com/valyala/fastjson"
)

// Keys Loki names alike in the bucket merge of a range function at the root of a parser (bare_root_bucket_merge.go).
//
// Loki names a parsed key by sanitizing it (every character but an ASCII letter, digit or underscore becomes an
// underscore) and a nested JSON key by joining its parts with underscores, so the keys k.q, k_q, k-q and {"k":{"q":..}}
// all name the label k_q. VictoriaLogs keeps them apart (a nested key is joined with a dot), and so does the canonical
// value of each line's labels the stats group by (__lvp_sid). Two cases follow:
//
//   - Keys Loki names alike on different lines: two canonical values name one Loki series. Every function but first and
//     last merges the buckets of both (mergeAlikeRootSeries). first and last pick a row by its time, which a bucket does
//     not keep: where the values share a bucket, the bucket's row is picked by its time, read from VictoriaLogs for the
//     values of the series only (rootTimedRead).
//   - Two such keys on one line: Loki keeps the first of them in line order (json: the first key, even when its value
//     is empty; logfmt: the first non-empty value), which the canonical value does not hold. The rows of such a value
//     are read (rootSameLineRows, bounded like the raw evaluator's read), each named from its line, and merged into the
//     series they name as buckets of their own.
//
// Lines at one time are not told apart: VictoriaLogs does not keep the order lines were pushed in at one timestamp, so
// a bucket where two values' rows lie at the same time is picked by the canonical value's order, not Loki's push order.

// rootAlikeGroups is the parsed keys of a canonical value's fields that one Loki label names, two or more keys with a
// value each, each group sorted, the groups in order; nil when there is none. Only a value with a key the label
// translator renames can hold such a group.
func (n *rootNamer) rootAlikeGroups(fields map[string]string) [][]string {
	if !n.mayHoldAlike(fields) {
		return nil
	}
	byName := make(map[string][]string, len(fields))
	for name, value := range fields {
		if key, ok := strings.CutPrefix(name, rootIdentityPrefix); ok && value != "" {
			label := n.lokiName(key)
			byName[label] = append(byName[label], key)
		}
	}
	var groups [][]string
	for _, keys := range byName {
		if len(keys) > 1 {
			sort.Strings(keys)
			groups = append(groups, keys)
		}
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i][0] < groups[j][0] })
	return groups
}

// lokiName is the Loki label of a parsed key, read once per key of a request's naming.
func (n *rootNamer) lokiName(key string) string {
	if label, ok := n.lokiNames[key]; ok {
		return label
	}
	label := n.lt.ToLoki(key)
	n.lokiNames[key] = label
	return label
}

// mayHoldAlike reports a canonical value's fields that may hold two keys one Loki label names: a key the label
// translator renames into the name of another key, or into the label another renamed key takes. It reads each key's
// label once and allocates nothing but the labels of renamed keys, so a value with no such pair costs what naming it
// costs.
func (n *rootNamer) mayHoldAlike(fields map[string]string) bool {
	var held [4]string
	labels := held[:0]
	for name, value := range fields {
		key, ok := strings.CutPrefix(name, rootIdentityPrefix)
		if !ok || value == "" {
			continue
		}
		label := n.lokiName(key)
		if label == key {
			continue
		}
		if fields[rootIdentityPrefix+label] != "" || slices.Contains(labels, label) {
			return true
		}
		labels = append(labels, label)
	}
	return false
}

// rootLineFields is fields with each group of keys Loki names alike replaced by the value Loki's parser reads from the
// line (lokiFirstKeyValue), kept under the group's first key. A json key whose value is empty is a label with an empty
// value in Loki's series (empty holds those labels, for the caller to set: the canonical value holds no empty value);
// logfmt's first non-empty value is empty only when every one is, which leaves the label out. ok is false when a
// group's label is not found in the line (a key the proxy names otherwise than Loki).
func rootLineFields(fields map[string]string, groups [][]string, line string, logfmt bool) (out map[string]string, empty []string, ok bool) {
	out = maps.Clone(fields)
	for _, group := range groups {
		label := orderedJSONLabelName(group[0], true)
		value, found := lokiFirstKeyValue(line, logfmt, label)
		if !found {
			return nil, nil, false
		}
		for _, key := range group {
			delete(out, rootIdentityPrefix+key)
		}
		switch {
		case value != "":
			out[rootIdentityPrefix+group[0]] = value
		case !logfmt:
			empty = append(empty, label)
		}
	}
	return out, empty, true
}

// rootLineMetric is the series key of a row named from its line: the metric of fields, with the labels Loki gives an
// empty value.
func (n *rootNamer) rootLineMetric(fields map[string]string, empty []string) string {
	metric := n.metricFields(fields)
	for _, label := range empty {
		metric[label] = ""
	}
	return rawMetricJSON(metric)
}

// lokiFirstKeyValue is the value Loki's parser gives the label of a line: for json the value of the first key in line
// order that names it (a nested key named from its parts joined with underscores), an empty value included; for logfmt
// the first non-empty value of a key that names it. found is false when no key names it, or the line is past the
// bounds of the ordered evaluator's walk (orderedJSONMetricPlan.parseJSON).
func lokiFirstKeyValue(line string, logfmt bool, label string) (value string, found bool) {
	if logfmt {
		lokiLogfmtPairs(line, func(key, v string) {
			if !found && v != "" && orderedJSONLabelName(key, true) == label {
				value, found = lokiLabelValue(v), true
			}
		})
		return value, found
	}
	// The ordered evaluator's json walk, asked for the one label: its first key in line order (a nested key named from
	// its parts) and its bounds on the line's size, depth and keys.
	plan := &orderedJSONMetricPlan{required: map[string]bool{label: true}}
	labels, extracted := make(map[string]string, 2), make(map[string]bool, 1)
	if plan.parseJSON(line, nil, nil, true, labels, extracted) != nil || !extracted[label] {
		return "", false
	}
	return labels[label], true
}

// rootAlike is what rootSeriesLabels leaves for the reads of keys Loki names alike: the canonical values holding such
// keys on one line, and for first and last the series whose values share a bucket, with the bucket rows of every
// value that holds a key the label translator renames (the only values that can name one series together).
type rootAlike struct {
	sameLine []string
	// timed holds the keys of the series whose bucket rows are picked by their time.
	timed map[string]struct{}
	// first holds the first value of each series with its bucket rows; values holds every value of a series that two
	// or more values name.
	first  map[string]rootAlikeValue
	values map[string][]rootAlikeValue
	// lineRows holds the rows whose line holds two spellings of a label the canonical value keeps one of (an empty
	// first json key, a nested object next to a dotted key: rootSpellingRows), named from their lines, by series key;
	// excludedBase is the base query without those rows, for the reads of their values ("" when there are none).
	lineRows     map[string][]rootRow
	excludedBase string
}

// rootAlikeValue is one canonical value of a series and the rows the stats read picked in its buckets.
type rootAlikeValue struct {
	value   string
	samples []rangeMetricSample
}

// note keeps a value of the series key with its bucket rows: the first value of each series in first, the others
// with it in values once a second one comes.
func (a *rootAlike) note(key, value string, entry manualSeriesSamples, series int) {
	v := rootAlikeValue{value: value, samples: entry.Samples}
	if a.first == nil {
		a.first = make(map[string]rootAlikeValue, series)
	}
	held, ok := a.first[key]
	if !ok {
		a.first[key] = v
		return
	}
	if a.values == nil {
		a.values = make(map[string][]rootAlikeValue, 2)
	}
	if len(a.values[key]) == 0 {
		a.values[key] = append(a.values[key], held)
	}
	a.values[key] = append(a.values[key], v)
}

// of is every value of the series key with its bucket rows.
func (a *rootAlike) of(key string) []rootAlikeValue {
	if held := a.values[key]; len(held) > 0 {
		return held
	}
	if v, ok := a.first[key]; ok {
		return []rootAlikeValue{v}
	}
	return nil
}

// pickTimed marks a series whose bucket rows are picked by their time.
func (a *rootAlike) pickTimed(key string) {
	if a.timed == nil {
		a.timed = make(map[string]struct{}, 2)
	}
	a.timed[key] = struct{}{}
}

func (a *rootAlike) isTimed(key string) bool {
	_, ok := a.timed[key]
	return ok
}

func (a *rootAlike) empty() bool {
	return len(a.sameLine) == 0 && len(a.timed) == 0 && len(a.lineRows) == 0
}

// rootTimedBucket is the row a first or last bucket picked: its time and its value.
type rootTimedBucket struct {
	ts, at int64
	value  float64
}

// rootRow is one row the same-line read returned: its time and its unwrapped value.
type rootRow struct {
	at    int64
	value float64
}

// resolveRootAlike finishes rootSeriesLabels' series out: the rows of the canonical values holding keys Loki names
// alike on one line are read and named from their lines, and the series of first and last whose values share a bucket
// take each bucket's row by its time. false leaves the window to the raw evaluator (a read that failed or passed its
// bound).
func (p *Proxy) resolveRootAlike(ctx context.Context, c rootChunkRead, n *rootNamer, out map[string]manualSeriesSamples, a *rootAlike) bool {
	timed := c.manualFunc == "first" || c.manualFunc == "last"
	from := c.startT.Add(-c.window)
	rowsByKey := a.lineRows
	if len(a.sameLine) > 0 {
		started := time.Now()
		read, ok := p.rootSameLineRows(ctx, c, n, a)
		p.rootStage("alike_rows", map[bool]string{true: "ok", false: "failed"}[ok], started)
		if !ok {
			return false
		}
		if rowsByKey == nil {
			rowsByKey = read
		} else {
			for key, rows := range read {
				rowsByKey[key] = append(rowsByKey[key], rows...)
			}
		}
	}
	if len(rowsByKey) > 0 {
		for key, rows := range rowsByKey {
			if timed {
				if _, held := out[key]; held {
					a.pickTimed(key)
					continue
				}
				out[key] = manualSeriesSamples{MetricKey: true, Samples: rootTimedSamples(rootRowPicks(c.manualFunc, rows, from, c.bucket))}
				delete(rowsByKey, key)
				continue
			}
			entry := rootRowEntry(c, rows, from)
			if prev, held := out[key]; held {
				if prev.PresentBuckets == nil {
					entry.PresentBuckets = nil // the read kept no presence for this function
				}
				var ok bool
				if entry, ok = mergeAlikeRootSeries(c.alikeFunc(), prev, entry); !ok {
					return false
				}
			}
			out[key] = entry
		}
		// Named from their lines, one value's rows can name more series than the read counted.
		if !p.rootAlikeSeriesBound(ctx, len(out)) {
			return false
		}
	}
	if len(a.timed) == 0 {
		return true
	}
	started := time.Now()
	picks, ok := p.rootTimedRead(ctx, c, a)
	p.rootStage("alike_times", map[bool]string{true: "ok", false: "failed"}[ok], started)
	if !ok {
		return false
	}
	for key := range a.timed {
		candidates := picks[key]
		if rows := rowsByKey[key]; len(rows) > 0 {
			candidates = append(candidates, rootRowPicks(c.manualFunc, rows, from, c.bucket))
		}
		if len(candidates) == 0 {
			return false // the series' values were not met again: the labels are not proved
		}
		out[key] = manualSeriesSamples{MetricKey: true, Samples: rootTimedSamples(rootPickBuckets(c.manualFunc, candidates))}
	}
	return true
}

// rootBucketOf is the left edge of the bucket of a row at at on the grid of a read from from (setSlidingStatsRangeParams:
// each bucket is (edge, edge+bucket]).
func rootBucketOf(at, from int64, bucket time.Duration) int64 {
	size := int64(bucket)
	d := at - from - 1
	k := d / size
	if d%size < 0 {
		k--
	}
	return from + k*size
}

// rootRowPicks is the row first (the earliest) or last (the latest) picks in each bucket of rows, buckets ascending.
// Rows at one time keep the first met.
func rootRowPicks(manualFunc string, rows []rootRow, from time.Time, bucket time.Duration) []rootTimedBucket {
	byBucket := make(map[int64]rootTimedBucket, len(rows))
	for _, row := range rows {
		ts := rootBucketOf(row.at, from.UnixNano(), bucket)
		held, ok := byBucket[ts]
		if !ok || manualFunc == "first" && row.at < held.at || manualFunc == "last" && row.at > held.at {
			byBucket[ts] = rootTimedBucket{ts: ts, at: row.at, value: row.value}
		}
	}
	out := make([]rootTimedBucket, 0, len(byBucket))
	for _, b := range byBucket {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ts < out[j].ts })
	return out
}

// rootPickBuckets is the bucket rows of one series from the picks of each of its canonical values (candidates, in the
// order of their values): per bucket the earliest row for first, the latest for last. Rows at one time keep the
// candidate met first.
func rootPickBuckets(manualFunc string, candidates [][]rootTimedBucket) []rootTimedBucket {
	byBucket := make(map[int64]rootTimedBucket)
	for _, picks := range candidates {
		for _, b := range picks {
			held, ok := byBucket[b.ts]
			if !ok || manualFunc == "first" && b.at < held.at || manualFunc == "last" && b.at > held.at {
				byBucket[b.ts] = b
			}
		}
	}
	out := make([]rootTimedBucket, 0, len(byBucket))
	for _, b := range byBucket {
		out = append(out, b)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ts < out[j].ts })
	return out
}

// rootTimedSamples is the bucket samples of picked rows.
func rootTimedSamples(picks []rootTimedBucket) []rangeMetricSample {
	out := make([]rangeMetricSample, len(picks))
	for i, b := range picks {
		out[i] = rangeMetricSample{ts: b.ts, value: b.value}
	}
	return out
}

// rootRowEntry is the series entry of rows of one canonical value: each row a sample in time order for an exact read,
// the bucket partials otherwise.
func rootRowEntry(c rootChunkRead, rows []rootRow, from time.Time) manualSeriesSamples {
	if !c.exact {
		return rootRowPartials(c.manualFunc, rows, from, c.bucket)
	}
	sorted := slices.Clone(rows)
	slices.SortStableFunc(sorted, func(a, b rootRow) int { return cmp.Compare(a.at, b.at) })
	entry := manualSeriesSamples{MetricKey: true}
	for _, row := range sorted {
		ts := rootBucketOf(row.at, from.UnixNano(), c.bucket)
		entry.Samples = append(entry.Samples, rangeMetricSample{ts, row.value})
		if c.manualFunc == "avg" {
			entry.Counts = append(entry.Counts, rangeMetricSample{ts, 1})
		}
	}
	return entry
}

// rootRowPartials is the bucket partials of rows as the stats read keeps them (unwrapBucketAgg): the sum and count of
// avg, the extreme of max and min, the mean, count and population deviation of stddev and stdvar, with the buckets that
// hold rows.
func rootRowPartials(manualFunc string, rows []rootRow, from time.Time, bucket time.Duration) manualSeriesSamples {
	byBucket := make(map[int64][]float64, len(rows))
	for _, row := range rows {
		ts := rootBucketOf(row.at, from.UnixNano(), bucket)
		byBucket[ts] = append(byBucket[ts], row.value)
	}
	edges := make([]int64, 0, len(byBucket))
	for ts := range byBucket {
		edges = append(edges, ts)
	}
	slices.Sort(edges)
	entry := manualSeriesSamples{MetricKey: true}
	for _, ts := range edges {
		values := byBucket[ts]
		count := float64(len(values))
		var sum float64
		for _, v := range values {
			sum += v
		}
		switch manualFunc {
		case "avg":
			entry.Samples = append(entry.Samples, rangeMetricSample{ts, sum})
			entry.Counts = append(entry.Counts, rangeMetricSample{ts, count})
			entry.PresentBuckets = append(entry.PresentBuckets, ts)
		case "stddev", "stdvar":
			mean := sum / count
			var m2 float64
			for _, v := range values {
				m2 += (v - mean) * (v - mean)
			}
			entry.Samples = append(entry.Samples, rangeMetricSample{ts, mean})
			entry.Counts = append(entry.Counts, rangeMetricSample{ts, count})
			entry.Deviations = append(entry.Deviations, rangeMetricSample{ts, math.Sqrt(m2 / count)})
			entry.PresentBuckets = append(entry.PresentBuckets, ts)
		case "max", "min":
			v := values[0]
			for _, x := range values[1:] {
				if manualFunc == "max" && x > v || manualFunc == "min" && x < v {
					v = x
				}
			}
			entry.Samples = append(entry.Samples, rangeMetricSample{ts, v})
		}
	}
	return entry
}

// bareParserLineKind reports whether the parser of a pipeline is logfmt (false: json); ok is false for a pipeline with
// both or neither, whose lines are not read for keys Loki names alike.
func bareParserLineKind(baseQuery string) (logfmt, ok bool) {
	j, l := pipeWordFold(baseQuery, "json", false), pipeWordFold(baseQuery, "logfmt", false)
	return l, j != l
}

// rawLineOrderAlikeKeys reports whether the raw evaluator names a row holding two keys Loki names alike by the one
// Loki's parser keeps (lineOrderAlikeKeys), and whether the parser is logfmt: on the root identity of a range function
// over an unwrapped label (the bucket merge's queries, fenced by dynamicUnwrapIdentityResponseVersion) whose series
// carry the parsed labels, where the merge names such a line so too.
func (p *Proxy) rawLineOrderAlikeKeys(originalQuery string, spec bareParserMetricCompatSpec, parsedInMetric bool) (logfmt, on bool) {
	logfmt, ok := bareParserLineKind(spec.baseQuery)
	return logfmt, ok && parsedInMetric && p.rootParserIdentity(originalQuery)
}

// lineOrderAlikeKeys keeps, of the parsed keys of a raw row that one Loki label names (k.q and k_q on one line), the
// value Loki's parser reads from the row's line (lokiFirstKeyValue) under the first of the keys, and drops the others.
// A json row is also named from its line where it holds one such key and its line may hold another spelling of the
// label VictoriaLogs dropped or stored under the same name (an empty first key, a nested object next to a dotted key:
// lineMayHoldSpellings). A json label whose first key is empty is a label with an empty value in Loki's series: empty
// holds those labels, for the caller to set after the row's labels; logfmt's first non-empty value is empty only when
// every one is, which drops them all. A row with no such key is left as it is, and so is a group whose label is not
// found in the line. Stream labels and VictoriaLogs' own fields are no parsed keys.
func lineOrderAlikeKeys(lt *LabelTranslator, entry map[string]interface{}, stream map[string]string, logfmt bool) (empty []string) {
	line := asString(entry["_msg"])
	named := false
	for key, value := range entry {
		if _, isStream := stream[key]; isStream || strings.HasPrefix(key, "_") || asString(value) == "" {
			continue
		}
		if label := lt.ToLoki(key); label != key || !logfmt && lineMayHoldSpellings(line, label) {
			named = true
			break
		}
	}
	if !named {
		return nil
	}
	var byName map[string][]string
	for key, value := range entry {
		if _, isStream := stream[key]; isStream || strings.HasPrefix(key, "_") || asString(value) == "" {
			continue
		}
		if byName == nil {
			byName = make(map[string][]string, len(entry))
		}
		label := lt.ToLoki(key)
		byName[label] = append(byName[label], key)
	}
	for label, keys := range byName {
		if len(keys) < 2 && (logfmt || !lineMayHoldSpellings(line, label)) {
			continue
		}
		sort.Strings(keys)
		value, found := lokiFirstKeyValue(line, logfmt, orderedJSONLabelName(keys[0], true))
		if !found {
			continue
		}
		for _, key := range keys {
			delete(entry, key)
		}
		switch {
		case value != "":
			entry[keys[0]] = value
		case !logfmt:
			empty = append(empty, label)
		}
	}
	return empty
}

// lineMayHoldSpellings reports a json line that may hold two spellings of label (rootSpellingsPattern): the label has
// an underscore, and the part after its last one closes a key at least twice in the line. Every two spellings of the
// label end with that part (zone.code, zone_code and {"zone":{"code":..}} all end with code"), so a line it refuses
// holds one spelling at most.
func lineMayHoldSpellings(line, label string) bool {
	cut := strings.LastIndexByte(label, '_')
	if cut < 0 {
		return false
	}
	tail := label[cut+1:] + `"`
	first := strings.Index(line, tail)
	return first >= 0 && strings.Contains(line[first+len(tail):], tail)
}

// rootRowName holds the labels common to rows with one canonical value.
// A JSON row can have both a visible collision and a hidden spelling of a
// different label. In that case recover both from the same original line.
type rootRowName struct {
	fields          map[string]string
	alike, spelling [][]string
	key             string
}

func (n *rootNamer) rowName(sid string, logfmt bool, unwrap string) rootRowName {
	fields := parseStreamLabelsUncached(sid)
	name := rootRowName{fields: fields, alike: n.rootAlikeGroups(fields)}
	if !logfmt {
		name.spelling = n.rootSpellingGroups(fields, unwrap)
	}
	if len(name.alike) == 0 {
		name.key = n.rootLineMetric(fields, nil)
	}
	return name
}

func (name *rootRowName) metric(n *rootNamer, msg string, logfmt bool) (string, bool) {
	groups := name.alike
	// The same three hidden-spelling markers as rootSpellingsHidden.
	if len(name.spelling) > 0 && (strings.Contains(msg, `""`) || strings.Count(msg, "{") > 1 || strings.Contains(msg, "null")) {
		groups = name.spelling
	}
	if len(groups) == 0 {
		return name.key, true
	}
	fields, empty, ok := rootLineFields(name.fields, groups, msg, logfmt)
	if !ok {
		return "", false
	}
	return n.rootLineMetric(fields, empty), true
}

// rootSameLineRows reads the rows of the canonical values holding keys Loki names alike on one line (a.sameLine) and
// names each from its line: the rows by the key of the series they name, with their times and unwrapped values. The
// read is bounded as the raw evaluator's (manualMetricRowBudget rows, the buffered body bound); past either, or for a
// failed read, ok is false and the raw evaluator answers the window as before.
func (p *Proxy) rootSameLineRows(ctx context.Context, c rootChunkRead, n *rootNamer, a *rootAlike) (map[string][]rootRow, bool) {
	filters := rootValueFilters(c.base, a.sameLine)
	if len(filters) == 0 && len(a.sameLine) != 0 {
		return nil, false
	}
	logfmt, ok := bareParserLineKind(c.spec.baseQuery)
	if !ok {
		return nil, false
	}
	rowLimit, err := p.manualMetricRowBudget()
	if err != nil {
		return nil, false
	}
	values := make(map[string]rootRowName, len(a.sameLine))
	for _, v := range a.sameLine {
		values[v] = n.rowName(v, logfmt, c.spec.unwrapField)
	}
	out := make(map[string][]rootRow, len(a.sameLine))
	rows := 0
	for _, filter := range filters {
		ok := p.rootReadRows(ctx, c, filter, rowLimit, &rows, func(sid, msg string, at int64, value float64) bool {
			val, okV := values[sid]
			if !okV {
				return false
			}
			key, okL := val.metric(n, msg, logfmt)
			if !okL {
				return false
			}
			out[key] = append(out[key], rootRow{at: at, value: value})
			return true
		})
		if !ok {
			return nil, false
		}
	}
	return out, true
}

// rootReadRows reads the rows of c's window that filter keeps (their time, line, canonical value and unwrapped value)
// and hands each to each with its time and value. The rows are counted in rows against rowLimit (the raw evaluator's
// manualMetricRowBudget), the body bounded as the raw evaluator's read; false for a read past either bound, a failed
// read, a row each refuses or one whose time or value does not parse.
func (p *Proxy) rootReadRows(ctx context.Context, c rootChunkRead, filter string, rowLimit int, rows *int, each func(sid, msg string, at int64, value float64) bool) bool {
	query := c.base + " "
	if filter != "" {
		query += filter + " "
	}
	query += logsql.PipeFields{Labels: []string{"_time", "_msg", dynamicSeriesHashLabel, translate.UnwrapValueAlias}}.String() +
		" " + logsql.PipeLimit{N: rowLimit + 1}.String()
	params := url.Values{}
	params.Set("query", query)
	params.Set("start", c.startT.Add(-c.window).UTC().Format(time.RFC3339Nano))
	params.Set("end", c.endT.Add(time.Nanosecond).UTC().Format(time.RFC3339Nano))
	resp, err := p.vlPost(ctx, "/select/logsql/query", params)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return false
	}
	limited := &io.LimitedReader{R: resp.Body, N: int64(p.limits().BufferedBackendBodyBytes) + 1}
	scanner := bufio.NewScanner(limited)
	scanner.Buffer(make([]byte, 0, 64*1024), 8*1024*1024)
	var parser fj.Parser
	for scanner.Scan() {
		if checkManualMetricRead(ctx, limited) != nil {
			return false
		}
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		if *rows++; rawRowsOver(*rows, rowLimit) {
			return false
		}
		row, parseErr := parser.ParseBytes(line)
		if parseErr != nil {
			return false
		}
		at, okT := parseFlexibleUnixNanos(string(row.GetStringBytes("_time")))
		value, err := strconv.ParseFloat(string(row.GetStringBytes(translate.UnwrapValueAlias)), 64)
		if !okT || err != nil || !each(string(row.GetStringBytes(dynamicSeriesHashLabel)), string(row.GetStringBytes("_msg")), at, value) {
			return false
		}
	}
	return scanner.Err() == nil && checkManualMetricRead(ctx, limited) == nil
}

// rootSpellingGroups is the parsed keys of a canonical value's fields grouped by the Loki label they name, for the
// labels with an underscore (the only ones two spellings of a key can name: a sanitized character or a nested key's
// joint) other than the unwrapped field, each group sorted, the groups in order.
func (n *rootNamer) rootSpellingGroups(fields map[string]string, unwrapField string) [][]string {
	var byName map[string][]string
	for name, value := range fields {
		key, ok := strings.CutPrefix(name, rootIdentityPrefix)
		if !ok || value == "" || key == unwrapField {
			continue
		}
		if label := n.lokiName(key); strings.Contains(label, "_") {
			if byName == nil {
				byName = make(map[string][]string, 2)
			}
			byName[label] = append(byName[label], key)
		}
	}
	groups := make([][]string, 0, len(byName))
	for _, keys := range byName {
		sort.Strings(keys)
		groups = append(groups, keys)
	}
	sort.Slice(groups, func(i, j int) bool { return groups[i][0] < groups[j][0] })
	return groups
}

// rootSpellingsPattern is the regular expression of a json line holding two spellings of one of labels: two keys whose
// characters Loki sanitizes alike (zone.code and zone_code, zone_code twice), or such a key and an object under a
// prefix of the label (a nested {"zone":{"code":..}}), or two such objects. Every line where Loki's first key can differ
// from the canonical value's matches it; a line it keeps that holds one spelling only is named from its line as Loki
// names it, so a wider match costs only its row.
func rootSpellingsPattern(labels []string) string {
	alts := make([]string, 0, len(labels))
	for _, label := range labels {
		parts := strings.Split(label, "_")
		for i, part := range parts {
			parts[i] = regexp.QuoteMeta(part)
		}
		starts := []string{`"` + strings.Join(parts, `[^A-Za-z0-9]`) + `"\s*:`}
		for i := 1; i < len(parts); i++ {
			starts = append(starts, `"`+strings.Join(parts[:i], `[^A-Za-z0-9]`)+`"\s*:\s*\{`)
		}
		start := "(?:" + strings.Join(starts, "|") + ")"
		alts = append(alts, start+".*"+start)
	}
	return "(?s)" + strings.Join(alts, "|")
}

// rootSpellingsHidden is the lines where the canonical value can hide a spelling: an empty or null value, which
// VictoriaLogs drops, and a nested object, which it stores under the dotted name of a key beside it. Two spellings a
// line holds otherwise are both in the canonical value (rootAlikeGroups), which the merge names without a read. Each
// is a substring VictoriaLogs tests before the spellings pattern: over 24 underscore labels the pattern costs it about
// 90 µs a row, these about 1.5 µs.
var rootSpellingsHidden = logsql.Group{Expr: logsql.OrExpr{
	Left: logsql.OrExpr{
		Left:  logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `""`},
		Right: logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `:\s*\{`},
	},
	Right: logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: `:\s*null\b`},
}}

// rootSpellingsFilter keeps the json lines that hold two spellings of one of labels where the canonical value can hide
// one: rootSpellingsHidden, then rootSpellingsPattern.
func rootSpellingsFilter(labels []string) logsql.FilterExpr {
	return logsql.AndExpr{Left: rootSpellingsHidden, Right: logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpRegexp, Value: rootSpellingsPattern(labels)}}
}

// These select a cheaper read for repetitive lines. A miss always keeps
// the ordinary selective reads and their request bounds.
const (
	rootSpellingRepeatThreshold = 64
	rootSpellingMaxLineBytes    = 1024
	rootSpellingMaxGroups       = 8
)

// rootSpellingRows finds the json rows of read's values whose line holds two spellings of a label the value keeps
// and may hide one (rootSpellingsFilter): an empty first key, which VictoriaLogs drops, and a nested object next to a dotted key,
// which VictoriaLogs stores under one name, leave the canonical value with a value Loki's first key does not hold.
// Those rows are read (rootReadRows, bounded as the raw evaluator's read) and named from their lines; their values'
// stats are read again without them, in place in read. The values read whole by rootSameLineRows are left to it. The
// rows come back by series key with the filter that keeps them out of a read; false for a read that failed or passed a
// bound, which leaves the window to the raw evaluator.
func (p *Proxy) rootSpellingRows(ctx context.Context, c rootChunkRead, n *rootNamer, read map[string]manualSeriesSamples) (map[string][]rootRow, string, bool) {
	if logfmt, ok := bareParserLineKind(c.spec.baseQuery); !ok || logfmt {
		return nil, "", true // logfmt keeps the first non-empty value, which the canonical value holds
	}
	type valueOf struct {
		canonical string
		fields    map[string]string
		groups    [][]string
	}
	values := make(map[string]valueOf)
	labels := make(map[string]bool)
	for canonical, entry := range read {
		value := rootCanonicalValue(canonical, entry)
		fields := parseStreamLabelsUncached(value)
		if n.rootAlikeGroups(fields) != nil {
			continue
		}
		groups := n.rootSpellingGroups(fields, c.spec.unwrapField)
		if len(groups) == 0 {
			continue
		}
		values[value] = valueOf{canonical, fields, groups}
		for _, g := range groups {
			labels[n.lokiName(g[0])] = true
		}
	}
	if len(labels) == 0 {
		return nil, "", true
	}
	rowLimit, err := p.manualMetricRowBudget()
	if err != nil {
		return nil, "", false
	}
	started := time.Now()
	match := rootSpellingsFilter(slices.Sorted(maps.Keys(labels)))
	out := make(map[string][]rootRow)
	affected := make(map[string]bool)
	rows := 0
	// Learn only whether one short line repeats often enough to justify
	// grouping by it. Never reuse the previous window's label or value.
	var repeated string
	spelled := c
	spelled.base = rootFilteredBase(c.base, match)
	ok := p.rootReadRows(ctx, spelled, "", rowLimit, &rows, func(sid, msg string, at int64, value float64) bool {
		if rows == 1 && len(msg) <= rootSpellingMaxLineBytes {
			repeated = msg
		} else if msg != repeated {
			repeated = ""
		}
		val, held := values[sid]
		if !held {
			return true // a value read whole, or one that keeps no such label: its canonical value is Loki's
		}
		fields, empty, okL := rootLineFields(val.fields, val.groups, msg, false)
		if !okL {
			return false
		}
		key := n.rootLineMetric(fields, empty)
		out[key] = append(out[key], rootRow{at: at, value: value})
		affected[sid] = true
		return true
	})
	p.rootStage("alike_spellings", map[bool]string{true: "ok", false: "failed"}[ok], started)
	if !ok {
		return nil, "", false
	}
	if len(affected) == 0 {
		return nil, "", true
	}
	if repeated != "" && rows >= rootSpellingRepeatThreshold && (c.manualFunc == "min" || c.manualFunc == "max") {
		key := "spell:" + p.rootProceedKey(ctx, c)
		if _, held := p.cachePeek(ctx, p.cache, key); !held {
			p.cache.SetLocalOnlyWithTTL(key, []byte{1}, CacheTTLs["bare_root_proceed"])
		}
	}
	excluded := rootFilteredBase(c.base, logsql.NotExpr{Expr: logsql.Group{Expr: match}})
	ctx = context.WithValue(ctx, statsExtentRequestKey{}, false)
	filters := rootValueFilters(excluded, slices.Sorted(maps.Keys(affected)))
	if len(filters) == 0 {
		return nil, "", false
	}
	for v := range affected {
		delete(read, values[v].canonical)
	}
	for _, filter := range filters {
		again, err := p.rootBuckets(ctx, c, excluded+" "+filter, []string{dynamicSeriesHashLabel},
			c.startT.Add(-c.window), c.endT)
		if err != nil {
			return nil, "", false
		}
		maps.Copy(read, again)
	}
	return out, excluded, true
}

// rootFilteredBase is base with f joined to its leading filter (logsql.WithLeadingFilter), so VictoriaLogs drops the
// rows f refuses before the base's pipes run on them: the spelling read keeps few rows of a window and the exclusion
// nearly all, and either costs a regular expression per row there instead of the pipes and the expression. A base
// without a leading filter gets f as a filter pipe after its pipes.
func rootFilteredBase(base string, f logsql.FilterExpr) string {
	if out, ok := logsql.WithLeadingFilter(base, f); ok {
		return out
	}
	return base + " " + logsql.PipeFilter{Expr: f}.String()
}

// rootRowPipeRoom reserves the same space for fields and limit on both paths.
func rootRowPipeRoom(base string) int { return vlDefaultMaxQueryLen - len(base) - 256 }

// rootValueFilters is the filter pipes that keep the rows of the canonical values, each pipe as many values as keep
// the query under VictoriaLogs' default query length; nil when one value alone does not fit.
func rootValueFilters(base string, values []string) []string {
	room := rootRowPipeRoom(base)
	var out []string
	var batch []string
	size := 0
	flush := func() {
		if len(batch) > 0 {
			out = append(out, logsql.PipeFilter{Expr: logsql.FieldFilter{Field: dynamicSeriesHashLabel, Op: logsql.FieldOpIn, Value: strings.Join(batch, ",")}}.String())
		}
		batch, size = nil, 0
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	for _, v := range sorted {
		quoted := strconv.Quote(v)
		if len(quoted)+1 > room {
			return nil
		}
		if size+len(quoted)+1 > room {
			flush()
		}
		batch = append(batch, quoted)
		size += len(quoted) + 1
	}
	flush()
	return out
}

// rootTimedRead reads the time of the row first or last picked in each bucket of the values of the series picked by
// time (a.timed): the earliest (first) or the latest (last) row time of each value's buckets, read for those values
// only, as many at a time as keep the query under VictoriaLogs' default query length. The picks are by series key,
// each value's in the order of the values. The reads are kept out of the stats extent cache: they are one request's.
func (p *Proxy) rootTimedRead(ctx context.Context, c rootChunkRead, a *rootAlike) (map[string][][]rootTimedBucket, bool) {
	var values []string
	for key := range a.timed {
		for _, v := range a.of(key) {
			values = append(values, v.value)
		}
	}
	base := c.base
	if a.excludedBase != "" {
		base = a.excludedBase // the rows named from their lines are not their values' rows
	}
	filters := rootValueFilters(base, values)
	if len(filters) == 0 && len(values) > 0 {
		return nil, false
	}
	timeFunc := "min"
	if c.manualFunc == "last" {
		timeFunc = "max"
	}
	from := c.startT.Add(-c.window)
	ctx = context.WithValue(ctx, statsExtentRequestKey{}, false)
	times := make(map[string]map[int64]int64, len(values))
	for _, filter := range filters {
		if !p.rootRowTimes(ctx, base+" "+filter, timeFunc, from, c.endT, c.bucket, times) {
			return nil, false
		}
	}
	out := make(map[string][][]rootTimedBucket, len(a.timed))
	for key := range a.timed {
		held := slices.Clone(a.of(key))
		sort.Slice(held, func(i, j int) bool { return held[i].value < held[j].value })
		for _, v := range held {
			at := times[v.value]
			picks := make([]rootTimedBucket, 0, len(v.samples))
			for _, s := range v.samples {
				t, ok := at[s.ts]
				if !ok {
					return nil, false // the bucket's row is not met again: the window changed
				}
				picks = append(picks, rootTimedBucket{ts: s.ts, at: t, value: s.value})
			}
			out[key] = append(out[key], picks)
		}
	}
	return out, true
}

// rootRowTimes reads the earliest (timeFunc min) or the latest (max) row time of each canonical value's buckets of
// query into out, by value and bucket edge. VictoriaLogs answers a time as RFC 3339 text with its nanoseconds, read
// exactly.
func (p *Proxy) rootRowTimes(ctx context.Context, query, timeFunc string, from, to time.Time, bucket time.Duration, out map[string]map[int64]int64) bool {
	params := url.Values{}
	var pick logsql.StatsFunc = logsql.Min{Field: "_time"}
	if timeFunc == "max" {
		pick = logsql.Max{Field: "_time"}
	}
	stats := logsql.PipeStats{By: []logsql.GroupKey{{Field: dynamicSeriesHashLabel}}, Funcs: []logsql.StatsFuncAlias{{Func: pick, Alias: "c"}}}
	params.Set("query", query+" "+stats.String())
	setSlidingStatsRangeParams(params, from, to, bucket)
	resp, err := p.vlPost(ctx, "/select/logsql/stats_query_range", params)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		return false
	}
	limited := &io.LimitedReader{R: resp.Body, N: int64(p.limits().BufferedBackendBodyBytes) + 1}
	body, err := io.ReadAll(limited)
	if err != nil || limited.N <= 0 {
		return false
	}
	var answer struct {
		Status string `json:"status"`
		Data   struct {
			Result []struct {
				Metric map[string]string  `json:"metric"`
				Values stdjson.RawMessage `json:"values"`
			} `json:"result"`
		} `json:"data"`
	}
	if stdjson.Unmarshal(body, &answer) != nil || answer.Status != "success" {
		return false
	}
	for _, series := range answer.Data.Result {
		value := series.Metric[dynamicSeriesHashLabel]
		byBucket := out[value]
		if byBucket == nil {
			byBucket = make(map[int64]int64, 8)
			out[value] = byBucket
		}
		bad := false
		eachBucketPoint(series.Values, from, bucket, func(ts int64, text []byte) {
			at, err := time.Parse(time.RFC3339Nano, string(text))
			if err != nil {
				bad = true
				return
			}
			byBucket[ts] = at.UnixNano()
		})
		if bad {
			return false
		}
	}
	return true
}

// rootAlikeSeriesBound holds the series of the answer, once named from their lines, to the request's series bound:
// past it the raw evaluator answers (Loki's series-limit error past its bound), as on a build without the merge.
func (p *Proxy) rootAlikeSeriesBound(ctx context.Context, series int) bool {
	return p.requestBounds(ctx).Check(limitspec.QuerySeries, int64(series)) == nil
}

// rootRowAliases replaces the long, repeated canonical label sets in the VL
// response with request-local decimal indices. Only exact matches are renamed.
// A new canonical value starts with '{', so it cannot impersonate an index.
// Sorting keeps the wire query stable. Limit the number of format stages since
// each compares every row, and leave room for the fields and limit pipes.
func rootRowAliases(base string, values []string) (string, bool) {
	const maxFormats = 8
	if len(values) == 0 || len(values) > maxFormats {
		return "", false
	}
	slices.Sort(values)
	var b strings.Builder
	for i, value := range values {
		if !strings.HasPrefix(value, "{") || !strings.HasSuffix(value, "}") {
			return "", false
		}
		if i > 0 {
			b.WriteByte(' ')
		}
		b.WriteString(logsql.PipeFormat{
			If:       logsql.FieldFilter{Field: dynamicSeriesHashLabel, Op: logsql.FieldOpExact, Value: value},
			Template: strconv.Itoa(i), ResultField: dynamicSeriesHashLabel,
		}.String())
		if b.Len() > rootRowPipeRoom(base) {
			return "", false
		}
	}
	return b.String(), true
}

// rootCompactRows resolves same-line collisions, hidden spellings and first/last
// timestamps in one projected read for a small window. The field count is only
// an estimate. Enforce both budgets while reading and leave the stats untouched
// for the selective reads if a value changed or the window did not fit.
func (p *Proxy) rootCompactRows(ctx context.Context, c rootChunkRead, n *rootNamer, read map[string]manualSeriesSamples) (map[string]manualSeriesSamples, bool) {
	if c.rows <= 0 || c.rows > rootFirstTailRows || int64(len(read)) > c.rows ||
		!n.rootHasCollision(read) {
		return nil, false
	}
	logfmt, ok := bareParserLineKind(c.spec.baseQuery)
	if !ok {
		return nil, false
	}
	limit, err := p.manualMetricRowBudget()
	if err != nil {
		return nil, false
	}
	type naming struct {
		rootRowName
		seen bool
	}
	names := make(map[string]*naming, len(read))
	for canonical, entry := range read {
		sid := rootCanonicalValue(canonical, entry)
		names[sid] = &naming{rootRowName: n.rowName(sid, logfmt, c.spec.unwrapField)}
	}
	byKey := make(map[string][]rootRow)
	var projection string
	if rootChunksFirst(c.rows, int64(p.limits().BufferedBackendBodyBytes)) {
		values := slices.Collect(maps.Keys(names))
		projection, ok = rootRowAliases(c.base, values)
		if !ok {
			return nil, false
		}
		for i, sid := range values {
			names[strconv.Itoa(i)] = names[sid]
			delete(names, sid)
		}
	}
	count, seen := 0, 0
	started := time.Now()
	ok = p.rootReadRows(ctx, c, projection, min(limit, rootFirstTailRows), &count, func(sid, msg string, at int64, value float64) bool {
		name := names[sid]
		if name == nil {
			return false
		}
		if !name.seen {
			name.seen = true
			seen++
		}
		key, valid := name.metric(n, msg, logfmt)
		if !valid {
			return false
		}
		byKey[key] = append(byKey[key], rootRow{at: at, value: value})
		return true
	})
	ok = ok && seen == len(names)
	p.rootStage("alike_compact", map[bool]string{true: "ok", false: "failed"}[ok], started)
	if !ok {
		return nil, false
	}
	out := make(map[string]manualSeriesSamples, len(byKey))
	if !p.resolveRootAlike(ctx, c, n, out, &rootAlike{lineRows: byKey}) {
		return nil, false
	}
	return out, true
}

// rootHasCollision excludes ordinary windows before allocating a row index.
func (n *rootNamer) rootHasCollision(read map[string]manualSeriesSamples) bool {
	for canonical, entry := range read {
		sid := rootCanonicalValue(canonical, entry)
		if strings.Count(sid, rootIdentityPrefix) > 1 && n.mayHoldAlike(parseStreamLabelsUncached(sid)) {
			return true
		}
	}
	return false
}

// rootSpelledExtrema tries a single stats read after a selective read found
// many copies of one hidden spelling. The hint is local. The normal stats
// extent cache may reuse settled buckets of the exact projected query.
// Group the current candidates by their complete line, keeping the original
// canonical labels too. Min and max of these groups merge exactly. A changed
// distribution, ambiguous ordinary key or failed read can always fall back
// to the regular stats and selective reads.
func (p *Proxy) rootSpelledExtrema(ctx context.Context, c rootChunkRead) (map[string]manualSeriesSamples, bool) {
	// A short missing range may never reach the repetition threshold.
	// Use the original span for the hint only. All proofs read the gap.
	hint := c
	if run, _ := ctx.Value(queryStepsRunKey{}).(*queryStepsRun); run != nil && run.root && run.inner {
		hint.startT = c.endT.Add(-run.parentSpan)
	}
	key := "spell:" + p.rootProceedKey(ctx, hint)
	if v, ok := p.cachePeek(ctx, p.cache, key); !ok || len(v) != 1 || v[0] != 1 {
		return nil, false
	}
	// A hint cannot establish the stored fields for a moved window.
	from := c.startT.Add(-c.window)
	started := time.Now()
	held := p.rootStoredFieldsHeld(ctx, c.base, from, c.endT, c.spec.unwrapField)
	p.rootStage("fields_probe", map[bool]string{true: "ok", false: "failed"}[held], started)
	if !held {
		return nil, false
	}
	started = time.Now()
	pipe := logsql.PipeFormat{If: rootSpellingsHidden, Template: "!<" + dynamicSeriesHashLabel + ">\n<_msg>", ResultField: dynamicSeriesHashLabel}.String()
	labels := []string{dynamicSeriesHashLabel}
	read, err := p.rootBuckets(ctx, c, c.base+" "+pipe, labels, c.startT.Add(-c.window), c.endT)
	p.rootStage("stats_read", map[bool]string{true: "ok", false: "failed"}[err == nil], started)
	if err == nil && len(read) <= rootSpellingMaxGroups && p.rootAlikeSeriesBound(ctx, len(read)) {
		n := p.newRootNamer(ctx, c.exposure, c.spec)
		defer n.close()
		if out, ok := p.rootNameExtrema(ctx, n, c, read); ok {
			return out, true
		}
	}
	p.cache.SetLocalOnlyWithTTL(key, []byte{0}, CacheTTLs["bare_root_proceed"])
	return nil, false
}

func (p *Proxy) rootNameExtrema(ctx context.Context, n *rootNamer, c rootChunkRead, read map[string]manualSeriesSamples) (map[string]manualSeriesSamples, bool) {
	out := make(map[string]manualSeriesSamples, len(read))
	for k, entry := range read {
		sid := rootCanonicalValue(k, entry)
		var msg string
		if rest, marked := strings.CutPrefix(sid, "!"); marked {
			// A canonical label set quotes newlines in label values.
			sid, msg, _ = strings.Cut(rest, "\n")
			if msg == "" || len(msg) > rootSpellingMaxLineBytes {
				return nil, false
			}
		}
		if !strings.HasPrefix(sid, "{") || !strings.HasSuffix(sid, "}") {
			return nil, false
		}
		name := n.rowName(sid, false, c.spec.unwrapField)
		if msg == "" && len(name.alike) > 0 {
			return nil, false
		}
		key, ok := name.metric(n, msg, false)
		if !ok {
			return nil, false
		}
		entry.Metric, entry.MetricKey = nil, true
		if prev, held := out[key]; held {
			if entry, ok = mergeAlikeRootSeries(c.alikeFunc(), prev, entry); !ok {
				return nil, false
			}
		}
		out[key] = entry
	}
	return out, p.rootAlikeSeriesBound(ctx, len(out))
}

// A JSON string can be empty even when VL omitted its extracted field.
// Never infer a parsed label from an absent field alone.
type emptyJSONLabels struct {
	fields    map[string]string
	extracted map[string]bool
}

func newEmptyJSONLabels(query string, spec bareParserMetricCompatSpec, includeParsed bool) *emptyJSONLabels {
	if !includeParsed || (spec.funcName != "first_over_time" && spec.funcName != "last_over_time") {
		return nil
	}
	if pick, ok := jsonPickShape(query); !ok || pick.group != "" {
		return nil
	}
	return &emptyJSONLabels{}
}

func (e *emptyJSONLabels) restoreEntry(metric map[string]string, entry map[string]any, unwrap string) {
	if e != nil {
		e.restore(metric, asString(entry["_msg"]), unwrap)
	}
}

func (e *emptyJSONLabels) restore(metric map[string]string, line, unwrap string) {
	if len(line) > 1<<20 || !strings.Contains(line, `""`) || !stdjson.Valid([]byte(line)) {
		return
	}
	if e.fields == nil {
		e.fields = make(map[string]string)
		e.extracted = make(map[string]bool)
	} else {
		clear(e.fields)
		clear(e.extracted)
	}
	var plan orderedJSONMetricPlan
	if plan.parseJSON(line, nil, nil, true, e.fields, e.extracted) != nil {
		return
	}
	for name, v := range e.fields {
		if v != "" || name == unwrap || strings.HasPrefix(name, "__") {
			continue
		}
		if _, exists := metric[name]; !exists {
			metric[name] = ""
		}
	}
}
