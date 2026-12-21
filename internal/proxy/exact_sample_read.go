package proxy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// Loki adds the samples of a window one by one in time order (sum_over_time, avg_over_time's running mean) and reads
// each value's text with strconv.ParseFloat, or its unit parser for duration() and bytes(). A bucket's sum() is
// neither: it adds in another order, and VictoriaLogs' decimal parse is not correctly rounded (1.89 reads as
// 1.8900000000000001). So these reads carry the text of every sample, and the proxy parses and adds them: each
// sample is a bucket entry of its own, which the window merge then adds in order (mergeUnwrapBuckets).
//
// Whole numbers below 2^53 are read exactly by VictoriaLogs and add exactly in any order: a window that holds nothing
// else keeps the one sum() read (wholeSumStats).
//
// Samples of one series with the same timestamp are added by the order of their texts, not in Loki's ingestion order,
// which VictoriaLogs does not keep (semantics/sum-over-time-same-timestamp-order).

const (
	exactSamplesName  = "__lvp_samples"
	exactInexactName  = "__lvp_inexact"
	exactWholePattern = `^[0-9]{1,15}$`
	// firstRoundedInteger is the first integer a float64 addition can round.
	firstRoundedInteger = 1 << 53
)

// wholeSumStats sums each bucket and counts its values that are not plain whole numbers.
func wholeSumStats(textField, valueField string) string {
	return "sum(" + valueField + ") as c, count() if (" + textField + ":!~" + strconv.Quote(exactWholePattern) + ") as " + exactInexactName
}

// sampleTextStats lists each bucket's samples with their timestamps and value texts.
func sampleTextStats(textField string) string {
	return "json_values(_time, " + textField + ") as " + exactSamplesName
}

// exactRead is a bucket read whose values are Loki's to the last digit.
type exactRead struct {
	base       string
	groups     []string
	textField  string // the value's text, as Loki parses it
	valueField string // VictoriaLogs' converted value, "" when whole numbers do not take its sum
	conv       string
	counts     bool // avg: each sample counts one
}

// rootBuckets is the bucket read of a root merge of c over base grouped by groups: the exact read for the functions
// that add a window's samples (c.exact), the bucket stats otherwise.
func (p *Proxy) rootBuckets(ctx context.Context, c rootChunkRead, base string, groups []string, from, to time.Time) (map[string]manualSeriesSamples, error) {
	if !c.exact {
		return p.collectRangeMetricHits(ctx, base, groups, groups, false, c.statsAggFunc, from, to, c.bucket)
	}
	e := exactRead{base: base, groups: groups, conv: c.spec.unwrapConv, counts: c.manualFunc == "avg"}
	if unwrapConvKeepsText(e.conv) {
		e.textField = unwrapNumberText
		if !e.counts && !c.pieces && c.rows >= exactWholeProbeRows { // a running mean needs each sample
			e.valueField = translator.UnwrapValueAlias
		}
	} else {
		_, _, field, _, _, ok := unwrapCountingRewrite(base+statsByText(groups)+"sum("+translator.UnwrapValueAlias+") as c",
			func(string, string) (bool, bool) { return true, true })
		if !ok {
			return nil, &statsBucketsUnreadableError{"exact sample read: no unwrapped field"}
		}
		e.textField = logsql.QuoteFieldName(field)
	}
	return p.collectExactSamples(ctx, e, from, to, c.bucket)
}

// exactSampleRowBytes is what one row takes in a listed sample read: its time, its value's text and their names,
// escaped inside the point (about 70 bytes), rounded up.
const exactSampleRowBytes = 100

// exactReadParts is how many time parts the rows of c's window need to keep each listed read at half the body bound.
func (p *Proxy) exactReadParts(c rootChunkRead) int {
	bound := p.rootChunkBound()
	if !c.exact || bound <= 0 {
		return 0
	}
	return int(min64(1+2*c.rows*exactSampleRowBytes/bound, int64(maxExactReadParts)))
}

// exactWholeProbeRows is the window's row count (the field probe's) from which the whole-number sum is asked first:
// below it listing the samples costs no more than a second call would for a window that holds decimals.
var exactWholeProbeRows int64 = 20_000

// maxExactReadParts bounds the parts a window is planned in; a part past the bound is read again in smaller ones.
const maxExactReadParts = 64

// alikeFunc is the function mergeAlikeRootSeries merges c's series as: like first and last, two series of samples
// sharing a bucket have no order here, so the raw evaluator answers them.
func (c rootChunkRead) alikeFunc() string {
	if c.exact {
		return "last"
	}
	return c.manualFunc
}

// collectExactSamples reads the buckets of e between start and end: the whole-number sum when every value is one, the
// samples' texts otherwise.
func (p *Proxy) collectExactSamples(ctx context.Context, e exactRead, start, end time.Time, bucket time.Duration) (map[string]manualSeriesSamples, error) {
	if e.valueField != "" {
		series, whole, err := p.readExactBuckets(ctx, e, wholeSumStats(e.textField, e.valueField), start, end, bucket, false)
		if err != nil || whole {
			return series, err
		}
	}
	series, _, err := p.readExactBuckets(ctx, e, sampleTextStats(e.textField), start, end, bucket, true)
	return series, err
}

type exactResult struct {
	Metric json.RawMessage      `json:"metric"`
	Values [][2]json.RawMessage `json:"values"`
}

// readExactBuckets runs one bucket read, decoding the answer one series at a time, so it holds the samples and not the
// body. whole is false when a whole-number read cannot answer: a value that is not one, or a series whose total could
// round.
func (p *Proxy) readExactBuckets(ctx context.Context, e exactRead, stats string, start, end time.Time, bucket time.Duration, samples bool) (map[string]manualSeriesSamples, bool, error) {
	params := url.Values{}
	params.Set("query", e.base+statsByText(e.groups)+stats)
	setSlidingStatsRangeParams(params, start, end, bucket)
	params = p.levelLessFirstRead(ctx, "/select/logsql/stats_query_range", params)
	ctx = p.pruneBeforeSlot(ctx, params)
	release, err := p.statsReadSlot(ctx, nil)
	if err != nil {
		return nil, false, err
	}
	defer release()
	resp, err := p.vlPost(ctx, "/select/logsql/stats_query_range", params)
	if err != nil {
		noteStatsReadOverflow(ctx, err)
		return nil, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 400 {
		body, _ := readBodyLimited(resp.Body, maxUpstreamErrorBodyBytes)
		return nil, false, p.redactedBackendStatusError("stats_query_range backend", resp.StatusCode, body)
	}
	counted := &exactByteCounter{r: io.LimitReader(resp.Body, maxStatsBucketResponseBytes+1)}
	dec := json.NewDecoder(counted)
	// unreadable is a decode failure: past the body bound it is the bound, which chunked reads answer.
	unreadable := func(err error) error {
		if counted.err != nil {
			// The body was not read whole: the read's own error (the decoded body bound's among them).
			noteStatsReadOverflow(ctx, counted.err)
			return counted.err
		}
		if counted.n > maxStatsBucketResponseBytes {
			noteStatsReadOverflow(ctx, errBodyTooLarge)
			return errBodyTooLarge
		}
		return &statsBucketsUnreadableError{"parse stats_query_range response: " + err.Error()}
	}
	if err := seekStatsResult(dec); err != nil {
		return nil, false, unreadable(err)
	}

	limit := p.statsReadSeriesLimit(ctx)
	rootRows := rootIdentityRows(ctx, nil, e.groups)
	vlToLoki := make(map[string]string, len(e.groups))
	for _, g := range e.groups {
		vlToLoki[g] = g
	}
	parser := statsQRFJPool.Get()
	defer func() { releaseFJParser(&statsQRFJPool, parser, 0) }()
	series := make(map[string]manualSeriesSamples)
	totals := make(map[string]float64)
	var scratch []byte
	whole := true
	for dec.More() {
		var res exactResult
		if err := dec.Decode(&res); err != nil {
			return nil, false, unreadable(err)
		}
		mv, err := parser.ParseBytes(res.Metric)
		if err != nil {
			return nil, false, &statsBucketsUnreadableError{"parse stats_query_range response: " + err.Error()}
		}
		name := string(mv.GetStringBytes("__name__"))
		metric, key := p.statsGroupSeries(rootRows, mv.GetObject(), vlToLoki)
		entry, ok := series[key]
		if !ok {
			entry.Metric = metric
		}
		for _, pair := range res.Values {
			sec, err := strconv.ParseFloat(string(pair[0]), 64)
			var text string
			if err != nil {
				return nil, false, &statsBucketsUnreadableError{"parse stats_query_range response: invalid point"}
			}
			// The value is a JSON string holding the bucket's rows, itself JSON: unescaped into one reused buffer, and
			// one string of the bucket's size, not the two copies json.Unmarshal and a []byte conversion made.
			var ok bool
			if scratch, ok = unquoteJSONString(scratch[:0], pair[1]); ok {
				text = string(scratch)
			} else if json.Unmarshal(pair[1], &text) != nil {
				return nil, false, &statsBucketsUnreadableError{"parse stats_query_range response: invalid point"}
			}
			ts := snapSlidingBucketNanos(int64(math.Round(sec*1e9)), start, bucket)
			switch {
			case samples:
				if err := appendSampleTexts(&entry, ts, text, e); err != nil {
					return nil, false, err
				}
			case name == exactInexactName:
				whole = whole && text == "0"
			default:
				v, err := strconv.ParseFloat(text, 64)
				if err != nil {
					whole = false
					continue
				}
				totals[key] += v
				whole = whole && totals[key] < firstRoundedInteger
				entry.Samples = append(entry.Samples, rangeMetricSample{ts: ts, value: v})
			}
		}
		if !whole {
			return nil, false, nil
		}
		series[key] = entry
		if len(series) > limit && !requestKeepsPartialSeries(ctx) {
			break
		}
	}
	if len(series) <= limit {
		// The array's end: a body cut at the bound, or short, is no answer.
		if tok, err := dec.Token(); err != nil || tok != json.Delim(']') {
			return nil, false, unreadable(fmt.Errorf("the result array does not end: %v", err))
		}
	}
	for key, entry := range series {
		if !slices.IsSortedFunc(entry.Samples, bySampleTime) {
			// Two groups of one series: their buckets interleave.
			slices.SortStableFunc(entry.Samples, bySampleTime)
			series[key] = entry
		}
	}
	series, err = capHitSeries(ctx, series, limit, "")
	noteStatsRead(ctx, int(counted.n), len(series), err)
	return series, true, err
}

func bySampleTime(a, b rangeMetricSample) int { return cmp.Compare(a.ts, b.ts) }

type exactByteCounter struct {
	r   io.Reader
	n   int64
	err error
}

func (c *exactByteCounter) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n += int64(n)
	if err != nil && err != io.EOF {
		c.err = err
	}
	return n, err
}

// seekStatsResult moves dec inside the data.result array of a stats_query_range answer; a status before it must be
// success (the fields of an object come in no order).
func seekStatsResult(dec *json.Decoder) error {
	if err := openJSON(dec, '{'); err != nil {
		return err
	}
	for depth := 0; dec.More(); {
		key, err := dec.Token()
		if err != nil {
			return err
		}
		switch {
		case depth == 0 && key == "data":
			if err := openJSON(dec, '{'); err != nil {
				return err
			}
			depth++
		case depth == 1 && key == "result":
			return openJSON(dec, '[')
		default:
			var value any
			if err := dec.Decode(&value); err != nil {
				return err
			}
			if depth == 0 && key == "status" && value != "success" {
				return fmt.Errorf("non-success status %v", value)
			}
		}
	}
	return fmt.Errorf("no result array")
}

func openJSON(dec *json.Decoder, delim json.Delim) error {
	tok, err := dec.Token()
	if err == nil && tok != delim {
		err = fmt.Errorf("%v where %v is due", tok, delim)
	}
	return err
}

// appendSampleTexts appends the samples of one bucket, listed as a JSON array of rows, to entry at the bucket's time,
// in the order of their timestamps (equal ones by text, so that every read adds them alike). The rows are read in
// place, with no map and no string per row; a list that is not the plain shape (an escape, a value that is not a
// string, a repeated key, a bad time) is read by appendSampleTextsSlow, which answers it, errors included.
func appendSampleTexts(entry *manualSeriesSamples, bucket int64, list string, e exactRead) error {
	if !strings.HasPrefix(list, "[") {
		return appendSampleTextsSlow(entry, bucket, list, e)
	}
	held := sampleRowsPool.Get().(*[]sampleRow)
	rows, ok := scanSampleRows(list, e.textField, (*held)[:0])
	if !ok {
		*held = rows[:0]
		sampleRowsPool.Put(held)
		return appendSampleTextsSlow(entry, bucket, list, e)
	}
	slices.SortFunc(rows, func(a, b sampleRow) int { return cmp.Or(cmp.Compare(a.at, b.at), strings.Compare(a.text, b.text)) })
	for _, s := range rows {
		v, ok := convertUnwrapValue(s.text, e.conv)
		if !ok {
			continue // the gate keeps the values Loki reads; anything else is no sample
		}
		entry.Samples = append(entry.Samples, rangeMetricSample{ts: bucket, value: v})
		if e.counts {
			entry.Counts = append(entry.Counts, rangeMetricSample{ts: bucket, value: 1})
		}
	}
	if cap(rows) <= maxPooledSampleRows { // a huge bucket's rows are not kept for the next one
		clear(rows)
		*held = rows[:0]
		sampleRowsPool.Put(held)
	}
	return nil
}

// maxPooledSampleRows bounds what the row pool keeps between buckets.
const maxPooledSampleRows = 1 << 14

type sampleRow struct {
	at   int64
	text string
}

var sampleRowsPool = sync.Pool{New: func() any { rows := make([]sampleRow, 0, 256); return &rows }}

// sampleRowScanner reads the plain JSON the rows come in, by position.
type sampleRowScanner struct {
	list string
	i    int
}

func (r *sampleRowScanner) skip() {
	for r.i < len(r.list) && (r.list[r.i] == ' ' || r.list[r.i] == '\n' || r.list[r.i] == '\t' || r.list[r.i] == '\r') {
		r.i++
	}
}

// byte consumes c after any space.
func (r *sampleRowScanner) byte(c byte) bool {
	r.skip()
	if r.i < len(r.list) && r.list[r.i] == c {
		r.i++
		return true
	}
	return false
}

// str reads a string literal with no escape, no control character (JSON refuses it) and valid UTF-8.
func (r *sampleRowScanner) str() (string, bool) {
	r.skip()
	if r.i >= len(r.list) || r.list[r.i] != '"' {
		return "", false
	}
	end := strings.IndexByte(r.list[r.i+1:], '"')
	if end < 0 {
		return "", false
	}
	v := r.list[r.i+1 : r.i+1+end]
	for k := 0; k < len(v); k++ {
		if c := v[k]; c == '\\' || c < 0x20 || c >= utf8.RuneSelf && !utf8.ValidString(v) {
			return "", false
		}
	}
	r.i += end + 2
	return v, true
}

// row reads one object: its time and the text of field. A key repeated, or a value that is not a string, is not read.
func (r *sampleRowScanner) row(field string) (tm, text string, ok bool) {
	if !r.byte('{') {
		return "", "", false
	}
	var hasTime, hasText bool
	if r.byte('}') {
		return "", "", true // an empty object: both values read as empty, as a map lookup does
	}
	for {
		key, kok := r.str()
		if !kok || !r.byte(':') {
			return "", "", false
		}
		val, vok := r.str()
		if !vok {
			return "", "", false
		}
		switch key {
		case "_time":
			if hasTime {
				return "", "", false
			}
			tm, hasTime = val, true
		case field:
			if hasText {
				return "", "", false
			}
			text, hasText = val, true
		}
		if r.byte(',') {
			continue
		}
		return tm, text, r.byte('}')
	}
}

// scanSampleRows reads list, a JSON array of flat objects whose values are strings written without escapes, into rows:
// each row's time and the text of field, as substrings of list. ok is false for anything else (the caller reads it
// the general way), and for a time that does not parse.
func scanSampleRows(list, field string, rows []sampleRow) (_ []sampleRow, ok bool) {
	r := &sampleRowScanner{list: list}
	if !r.byte('[') {
		return rows, false
	}
	if r.byte(']') {
		r.skip()
		return rows, r.i == len(list)
	}
	for {
		tm, text, rok := r.row(field)
		if !rok {
			return rows, false
		}
		at, tok := parseVLTimeNanos(tm)
		if !tok {
			return rows, false
		}
		rows = append(rows, sampleRow{at: at, text: text})
		if r.byte(',') {
			continue
		}
		if !r.byte(']') {
			return rows, false
		}
		r.skip()
		return rows, r.i == len(list)
	}
}

// unquoteJSONString appends the value of the JSON string literal raw (its quotes included) to dst. ok is false for
// what it does not read the way encoding/json does (invalid UTF-8, a surrogate escape that is not a pair, an unknown
// escape): the caller then asks encoding/json.
func unquoteJSONString(dst, raw []byte) (_ []byte, ok bool) {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' || !utf8.Valid(raw) {
		return dst, false
	}
	in := raw[1 : len(raw)-1]
	for len(in) > 0 {
		at := bytes.IndexByte(in, '\\')
		if at < 0 {
			return append(dst, in...), true
		}
		dst = append(dst, in[:at]...)
		in = in[at+1:]
		if len(in) == 0 {
			return dst, false
		}
		c := in[0]
		in = in[1:]
		switch c {
		case '"', '\\', '/':
			dst = append(dst, c)
		case 'b':
			dst = append(dst, '\b')
		case 'f':
			dst = append(dst, '\f')
		case 'n':
			dst = append(dst, '\n')
		case 'r':
			dst = append(dst, '\r')
		case 't':
			dst = append(dst, '\t')
		case 'u':
			r, rest, hok := hex4(in)
			if !hok {
				return dst, false
			}
			in = rest
			if utf16.IsSurrogate(r) {
				if len(in) < 2 || in[0] != '\\' || in[1] != 'u' {
					return dst, false
				}
				r2, rest2, hok2 := hex4(in[2:])
				if !hok2 {
					return dst, false
				}
				if r = utf16.DecodeRune(r, r2); r == utf8.RuneError {
					return dst, false
				}
				in = rest2
			}
			dst = utf8.AppendRune(dst, r)
		default:
			return dst, false
		}
	}
	return dst, true
}

// hex4 reads four hex digits.
func hex4(b []byte) (rune, []byte, bool) {
	if len(b) < 4 {
		return 0, b, false
	}
	var r rune
	for _, c := range b[:4] {
		switch {
		case c >= '0' && c <= '9':
			c -= '0'
		case c >= 'a' && c <= 'f':
			c = c - 'a' + 10
		case c >= 'A' && c <= 'F':
			c = c - 'A' + 10
		default:
			return 0, b, false
		}
		r = r<<4 | rune(c)
	}
	return r, b[4:], true
}

// appendSampleTextsSlow is appendSampleTexts for any JSON the rows may come in: one map per row. The reader below
// answers the plain shape VictoriaLogs writes and hands every other to this one.
func appendSampleTextsSlow(entry *manualSeriesSamples, bucket int64, list string, e exactRead) error {
	if !strings.HasPrefix(list, "[") {
		// A bucket holding a NaN value is that value (unwrapNaN.apply).
		v, err := strconv.ParseFloat(list, 64)
		if err != nil {
			return &statsBucketsUnreadableError{"parse stats_query_range response: " + err.Error()}
		}
		entry.Samples = append(entry.Samples, rangeMetricSample{ts: bucket, value: v})
		if e.counts {
			entry.Counts = append(entry.Counts, rangeMetricSample{ts: bucket, value: 1})
		}
		return nil
	}
	var rows []map[string]string
	if err := json.Unmarshal([]byte(list), &rows); err != nil {
		return &statsBucketsUnreadableError{"parse stats_query_range response: " + err.Error()}
	}
	type sample struct {
		at   int64
		text string
	}
	read := make([]sample, 0, len(rows))
	for _, row := range rows {
		at, ok := parseVLTimeNanos(row["_time"])
		if !ok {
			return &statsBucketsUnreadableError{"parse stats_query_range response: row time " + strings.ToValidUTF8(row["_time"], "?")}
		}
		read = append(read, sample{at: at, text: row[e.textField]})
	}
	slices.SortFunc(read, func(a, b sample) int { return cmp.Or(cmp.Compare(a.at, b.at), strings.Compare(a.text, b.text)) })
	for _, s := range read {
		v, ok := convertUnwrapValue(s.text, e.conv)
		if !ok {
			continue // the gate keeps the values Loki reads; anything else is no sample
		}
		entry.Samples = append(entry.Samples, rangeMetricSample{ts: bucket, value: v})
		if e.counts {
			entry.Counts = append(entry.Counts, rangeMetricSample{ts: bucket, value: 1})
		}
	}
	return nil
}
