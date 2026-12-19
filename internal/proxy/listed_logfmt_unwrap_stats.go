package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"sync/atomic"
	"time"
	"unicode/utf8"

	fj "github.com/valyala/fastjson"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// A listed logfmt extremum at the root, `max_over_time({...} | logfmt a="amount", msg | unwrap a [5m])` (or
// min_over_time), is read as one stats_query_range of the extreme per stream, stored-field set, listed label and
// bucket (gcd of the step and the range, the sliding grid of the bucket routes) instead of the raw rows, when every
// row reads in VictoriaLogs' unpack_logfmt exactly as Loki's list reads it. The read flags, in the same scan, every
// row where the two could differ (listedStatsWitnesses): a row with a flag, or a value the conversion gate does not
// pass as a clean number (unwrapCountedGateText), sends the request to the raw-row read (templateRawSeriesOf), which
// answers it as before. The series are the raw read's: the stream, the stored fields under their exposures
// (orderedJSONBaseLabels, read from a pack of the row's stored fields), the level Loki's ingest derives from them,
// and the listed labels the list writes; the windows merge the buckets in the raw read's evaluator
// (buildOrderedJSONMetric), so the answer is the raw read's, byte for byte, and keeps its cache fence
// (lower.ListedLogfmtRowRead). semantics/unwrap-extraction-list-grouped-and-wide holds it to Loki.

// listedStatsOff turns the stats read off (tests compare it with the raw read).
var listedStatsOff atomic.Bool

// listedStatsRead is the stats read of a listed logfmt plan: label is the unwrapped label, an alias of the key
// source; others are the other listed labels, each its own key; extreme is the stats function (max or min).
type listedStatsRead struct {
	label, source string
	others        []string
	extreme       string
}

// The fields of the stats read: the hazard flag, the copy of the line the quote witness reads, the prefix of the
// unpacked keys and the pack of the stored fields.
const (
	listedStatsHazard = "__lvp_hz"
	listedStatsQuote  = "__lvp_q"
	listedStatsPrefix = "__lvp_p_"
	listedStatsPack   = "__lvp_md"
)

// ownFields are the fields the stats read writes, its gate's and stats' included: a stored field of one of these
// names is flagged (listedStatsFlagStored), so a field the pack holds under one of them is the read's own and no
// label.
func (r *listedStatsRead) ownFields() []string {
	out := []string{listedStatsHazard, listedStatsQuote, listedStatsPack, listedStatsPrefix + r.source,
		unwrapBadField, unwrapNumberText, translate.UnwrapValueAlias, rowBucketInner}
	for _, o := range r.others {
		out = append(out, listedStatsPrefix+o)
	}
	return out
}

// listedStatsReadOf is the stats read of plan, nil when the plan is not one it answers exactly: a root max or min
// over a time range with no offset, no grouping, no label filter after the unwrap, no parser hints, a plain unwrap of
// an alias of the list, and every name a plain one the translator neither maps nor aliases, and none a level label.
func listedStatsReadOf(plan *templatePipelinePlan, lt *LabelTranslator) *listedStatsRead {
	if plan == nil || plan.listedParse == nil || plan.unwrap == nil || len(plan.aggs) > 0 || plan.offset != 0 ||
		plan.grouping != nil || len(plan.post) > 0 || plan.storedLabel != "" || plan.vlNarrow != nil ||
		plan.listedParse.required != nil || plan.unwrap.Converter != "" {
		return nil
	}
	r := &listedStatsRead{}
	switch plan.rangeOp {
	case logqlpkg.RangeMaxOverTime:
		r.extreme = "max"
	case logqlpkg.RangeMinOverTime:
		r.extreme = "min"
	default:
		return nil
	}
	fields := plan.listedParse.fields
	if len(fields) < 2 {
		return nil
	}
	seen := make(map[string]bool, 2*len(fields))
	for _, f := range fields {
		if !listedStatsName(f.Name, lt) || seen[f.Name] {
			return nil
		}
		seen[f.Name] = true
		if f.Expression == f.Name {
			r.others = append(r.others, f.Name)
			continue
		}
		if f.Name != plan.unwrap.Label || r.label != "" || !listedStatsName(f.Expression, lt) || seen[f.Expression] {
			return nil
		}
		seen[f.Expression] = true
		r.label, r.source = f.Name, f.Expression
	}
	for _, o := range r.others {
		if o == r.source {
			return nil
		}
	}
	if r.label == "" {
		return nil
	}
	return r
}

// listedStatsName is a listed name the stats read handles: a plain name VictoriaLogs stores under the same name
// (listedStoredLabelName), not a level label (Loki's ingest derives detected_level from it).
func listedStatsName(name string, lt *LabelTranslator) bool {
	return listedStoredLabelName.MatchString(name) && name != "level" &&
		(lt == nil || lt.ToVL(name) == name && !lt.isAliasLabel(name))
}

// listedStatsLineClass are the bytes of a line around which the two parsers may cut keys or values otherwise: the
// control bytes and backslash (escapes, other separators), the Unicode spaces Loki trims from a key, and U+FFFD
// (an invalid byte matches it too), whose value Loki writes empty.
const listedStatsLineClass = `[\x00-\x1f\x5c\x{85}\x{A0}\x{1680}\x{2000}-\x{200A}\x{2028}\x{2029}\x{202F}\x{205F}\x{3000}\x{FFFD}]`

// The witness flags (the value of listedStatsHazard): each names the hazard that set it.
const (
	listedStatsFlagStored   = "7" // a stored or stream field of a listed name or key, or of a field the read writes
	listedStatsFlagClass    = "4" // a byte of listedStatsLineClass
	listedStatsFlagEmptyKey = "5" // an empty key, or a value in single quotes or backquotes
	listedStatsFlagQuote    = "9" // a quote outside a well-formed key="value" pair
	listedStatsFlagEquals   = "6" // a '=' inside the unquoted value of a listed key
	listedStatsFlagAliasKey = "2" // a pair of the alias's own name
	listedStatsFlagNoLine   = "8" // VictoriaLogs' missing-message placeholder
)

// listedStatsWitnesses are the pipes that flag a row the two parsers may read differently, before the unpack.
func (p *Proxy) listedStatsWitnesses(r *listedStatsRead) []logsql.Pipe {
	flag := func(value string, cond logsql.FilterExpr) logsql.Pipe {
		return logsql.PipeFormat{Template: value, ResultField: listedStatsHazard, If: cond}
	}
	stored := logsql.Or(logsql.FieldAny(r.label), logsql.FieldAny(r.source))
	for _, o := range r.others {
		stored = logsql.Or(stored, logsql.FieldAny(o))
	}
	for _, own := range r.ownFields() {
		stored = logsql.Or(stored, logsql.FieldAny(own))
	}
	pipes := []logsql.Pipe{
		flag(listedStatsFlagStored, stored),
		flag(listedStatsFlagClass, logsql.FieldRegexp("_msg", listedStatsLineClass)),
		// Three regexps: each has a literal VictoriaLogs finds fast, which one alternation does not.
		flag(listedStatsFlagEmptyKey, logsql.Or(logsql.Or(logsql.FieldRegexp("_msg", ` =`), logsql.FieldRegexp("_msg", `^=`)),
			logsql.FieldRegexp("_msg", `=[\x27\x60]`))),
		// A line with a quote is copied with a space at its end and its well-formed `="value" ` pairs are cut out: a
		// quote left over is one the parsers read differently, and so is a `="` inside an unquoted value, where a cut
		// pair would not start at a key. The unquoted value is a run VictoriaLogs parses cheaply (vlNotInRunFast).
		logsql.PipeFormat{Template: "<_msg> ", ResultField: listedStatsQuote, If: logsql.FieldRegexp("_msg", `\x22`)},
		logsql.PipeReplaceRegexp{Field: listedStatsQuote, Regex: `=\x22[^\x22]*\x22 `, Replacement: "=Q "},
		flag(listedStatsFlagQuote, logsql.Or(logsql.FieldRegexp(listedStatsQuote, `\x22`), unquotedPairBeforeQuote())),
	}
	for _, o := range r.others {
		pipes = append(pipes, flag(listedStatsFlagEquals, logsql.FieldRegexp("_msg", regexp.QuoteMeta(o)+`=`+vlNotInRunFast(` \x22`, "")+`=`)))
	}
	pipes = append(pipes,
		flag(listedStatsFlagAliasKey, logsql.And(logsql.FieldFilter{Field: "_msg", Op: logsql.FieldOpPhrase, Value: r.label},
			logsql.FieldRegexp("_msg", `(?:^| )`+regexp.QuoteMeta(r.label)+`(?:[= ]|$)`))),
		flag(listedStatsFlagNoLine, p.placeholderMsg()),
	)
	return pipes
}

// listedStatsPackValue is the regexp of a JSON string value in the pack: a quote, then any byte but a quote or a
// backslash, or an escape, up to the closing quote. Inside a packed string every quote is escaped, so `"name":"`
// with its quotes bare starts only the pair of the field name.
const listedStatsPackValue = `"(?:[^"\\]|\\.)*"`

// listedStatsQuery is the stats read of r over the translated prefix query. The pack holds every field of the row
// but the line, the quote copy and the stream id (the stream groups), deleted before it, and the two that differ row
// by row, emptied in it: _time, which the buckets group by, and the unpacked value of the unwrapped key, which the
// stats read. VictoriaLogs packs _time first; a pack it would not begin is one group per row, which the merge of
// equal labels answers alike (listedStatsSeriesOf) or the group bound sends to the raw read.
func (p *Proxy) listedStatsQuery(query string, r *listedStatsRead) string {
	keys := append([]string{r.source}, r.others...)
	b := []byte(query)
	for _, pipe := range p.listedStatsWitnesses(r) {
		b = logsql.AppendPipe(append(b, ' '), pipe)
	}
	amount := listedStatsPrefix + r.source
	for _, pipe := range []logsql.Pipe{
		logsql.PipeUnpackLogfmt{Fields: keys, ResultPrefix: listedStatsPrefix},
		logsql.PipeDelete{Labels: []string{"_msg", listedStatsQuote, "_stream_id"}},
		logsql.PipePackJSON{ResultField: listedStatsPack},
		logsql.PipeReplaceRegexp{Field: listedStatsPack, Regex: `^\{"_time":"[^"]*"`, Replacement: `{"_time":""`},
		logsql.PipeReplaceRegexp{Field: listedStatsPack, Regex: `"` + regexp.QuoteMeta(amount) + `":` + listedStatsPackValue,
			Replacement: `"` + amount + `":""`},
		// A flagged row is kept as a value the gate rejects, so it reaches the answer whatever the parsers read.
		logsql.PipeFormat{Template: "x", ResultField: amount, If: logsql.FieldAny(listedStatsHazard)},
	} {
		b = logsql.AppendPipe(append(b, ' '), pipe)
	}
	group := []string{"_stream", listedStatsPack, unwrapBadField, listedStatsHazard}
	for _, o := range r.others {
		group = append(group, listedStatsPrefix+o)
	}
	agg := maxBucketStats
	if r.extreme == "min" {
		agg = minBucketStats
	}
	by := statsByText(group)
	return string(b) + unwrapCountedGateText(amount, "") + by + agg + rowBucketPick(agg, by)
}

// listedStatsSeries reads the series of the stats read of plan over [from, to] on the grid of step, ok false when
// the raw read must answer: no bucket grid, a flagged row or a value the gate does not pass, a level only the line
// decides, a series past the limit, or a read past its bounds or failing.
func (p *Proxy) listedStatsSeries(ctx context.Context, plan *templatePipelinePlan, from, to time.Time, step time.Duration) (map[string]manualSeriesSamples, bool) {
	r := plan.listedStats
	if r == nil || listedStatsOff.Load() {
		return nil, false
	}
	bucket, ok := slidingStatsBucket(step, plan.window)
	if !ok {
		return nil, false
	}
	query, err := p.translateQueryWithContext(ctx, plan.prefix)
	if err != nil {
		return nil, false
	}
	params := url.Values{}
	params.Set("query", p.listedStatsQuery(query, r))
	setSlidingStatsRangeParams(params, from.Add(-plan.window), to, bucket)
	body, err := p.listedStatsBody(ctx, params)
	if err != nil {
		return nil, false
	}
	return p.listedStatsSeriesOf(ctx, plan, body, from, to, step, bucket)
}

// listedStatsBody is the stats read's answer, nil past its bounds: twice the series limit in groups, or the
// buffered body bound.
func (p *Proxy) listedStatsBody(ctx context.Context, params url.Values) ([]byte, error) {
	resp, err := p.vlPost(ctx, "/select/logsql/stats_query_range", params)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusBadRequest {
		return nil, fmt.Errorf("stats_query_range: status %d", resp.StatusCode)
	}
	limit := 2 * p.resolvedMaxStatsQuerySeries(ctx)
	return readBodyLimited(&seriesCountingReader{r: resp.Body, limit: limit}, int64(p.limits().BufferedBackendBodyBytes))
}

// listedStatsSeriesOf is listedStatsSeries of the stats answer body.
func (p *Proxy) listedStatsSeriesOf(ctx context.Context, plan *templatePipelinePlan, body []byte, from, to time.Time, step, bucket time.Duration) (map[string]manualSeriesSamples, bool) {
	r := plan.listedStats
	v, err := fj.ParseBytes(body)
	if err != nil {
		return nil, false
	}
	reader, err := p.newOrderedJSONRowReader()
	if err != nil {
		return nil, false
	}
	lt := p.labelsFor(ctx)
	start := from.Add(-plan.window)
	series := make(map[string]manualSeriesSamples)
	for _, res := range v.GetArray("data", "result") {
		metric := res.GetObject("metric")
		if metric == nil || len(metric.Get(listedStatsHazard).GetStringBytes()) > 0 || string(metric.Get(unwrapBadField).GetStringBytes()) != "0" {
			return nil, false
		}
		labels, keep, ok := p.listedStatsLabels(lt, reader, r, metric)
		if !ok {
			return nil, false
		}
		if !keep {
			continue
		}
		key := canonicalLabelsKey(labels)
		entry, exists := series[key]
		for _, point := range res.GetArray("values") {
			pair := point.GetArray()
			if len(pair) != 2 {
				return nil, false
			}
			edge, ok := snapSlidingBucketTimestamp(pair[0], start, bucket)
			if !ok {
				return nil, false
			}
			// The bucket (edge, edge+bucket] is a window's when edge+1ns is.
			ts := edge + 1
			if !orderedJSONSampleVisible(ts, from.UnixNano(), to.UnixNano(), int64(step), int64(plan.window)) {
				continue
			}
			value, err := strconv.ParseFloat(string(pair[1].GetStringBytes()), 64)
			if err != nil {
				return nil, false
			}
			entry.Samples = append(entry.Samples, rangeMetricSample{ts: ts, value: value})
		}
		if len(entry.Samples) == 0 {
			continue
		}
		if !exists {
			entry.Metric = labels
		}
		series[key] = entry
	}
	if limit := p.resolvedMaxStatsQuerySeries(ctx); limit > 0 && len(series) > limit {
		return nil, false
	}
	return series, true
}

// listedStatsLabels are the labels of a stats group's series as the raw read names them (readOrderedJSONMetricSpan,
// templateUnwrapSample): keep is false for a series the raw read drops (a label holding U+FFFD), ok false when only
// the raw read can name it.
func (p *Proxy) listedStatsLabels(lt *LabelTranslator, reader *orderedJSONRowReader, r *listedStatsRead, metric *fj.Object) (labels map[string]string, keep, ok bool) {
	row := map[string]string{}
	if packed := metric.Get(listedStatsPack).GetStringBytes(); len(packed) > 0 {
		obj, err := fj.ParseBytes(packed)
		if err != nil {
			return nil, false, false
		}
		o, err := obj.Object()
		if err != nil {
			return nil, false, false
		}
		failed := false
		o.Visit(func(k []byte, v *fj.Value) {
			s, err := v.StringBytes()
			if err != nil {
				failed = true
				return
			}
			row[string(k)] = string(s)
		})
		if failed {
			return nil, false, false
		}
		for _, own := range r.ownFields() {
			delete(row, own)
		}
	}
	stream := string(metric.Get("_stream").GetStringBytes())
	row["_stream"] = stream
	desc := p.logQueryStreamDescriptor(lt, stream, row["level"], reader.streamLabels, reader.descriptors)
	base, err := p.orderedJSONBaseLabels(row, desc, reader.exposures)
	if err != nil {
		return nil, false, false
	}
	// A stored error label is the pipeline's: Loki fails the query on __error__ and hides __error_details__ without
	// it, which the raw read answers.
	if _, stored := base[errorLabel]; stored {
		return nil, false, false
	}
	if _, stored := base[errorDetailsLabel]; stored {
		return nil, false, false
	}
	if base[detectedLevelLabel] == "" {
		level, decided := reader.levels.storedRowLevel(row, reader.levels.streamLabels(stream, desc.streamLabels))
		if !decided {
			return nil, false, false
		}
		withDerivedLevel(base, level, desc.streamLabels)
	}
	// A listed label the entry already holds is written with the _extracted suffix, and the unwrapped one read
	// from it: the raw read names those.
	if _, held := base[r.label]; held {
		return nil, false, false
	}
	for _, o := range r.others {
		if _, held := base[o]; held {
			return nil, false, false
		}
		value := string(metric.Get(listedStatsPrefix + o).GetStringBytes())
		if !utf8.ValidString(value) {
			return nil, false, false
		}
		// The list writes a listed label the line does not hold, empty, and the series keeps it.
		base[o] = value
	}
	return base, !labelsHoldReplacementChar(base), true
}

// storedRowLevel is stringRow of a row read without its line: decided is false when no stored detected_level, stream
// level label or stored level field decides the level and the line would (bodyScan).
func (l *logRowLevels) storedRowLevel(entry map[string]string, s logRowStream) (level detectedLevel, decided bool) {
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
	if l.bodyScan && fields.value(levelSlotDetected) == nil {
		if _, v := s.levels.firstName(); v == nil {
			if _, ok := storedFieldLevel(&fields); !ok {
				return detectedLevel{}, false
			}
		}
	}
	return deriveRowLevel(s.levels, &fields, nil, false, false), true
}

// unquotedPairBeforeQuote is _msg:~`=[^ "]*="`, a `="` inside an unquoted value, written so that VictoriaLogs parses
// it cheaply and scans it as fast as the plain class: a line without the Kelvin sign (vlFoldBreak, which the class
// leaves out so that it is not fold-closed) is read by the class alone, a line with one by the whole run
// (vlNotInRunFast). The two match the lines the plain class does.
func unquotedPairBeforeQuote() logsql.FilterExpr {
	plain := logsql.FieldRegexp("_msg", `=[^ \x22`+vlFoldBreak+`]*=\x22`)
	run := logsql.FieldRegexp("_msg", `=`+vlNotInRunFast(` \x22`, "")+`=\x22`)
	return logsql.Or(plain, logsql.And(logsql.FieldRegexp("_msg", vlFoldBreak), run))
}
