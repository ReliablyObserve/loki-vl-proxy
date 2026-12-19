package proxy

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"hash/maphash"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"

	"github.com/valyala/fastjson"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

// /loki/api/v1/series answers the union of every match[] selector (and every
// match selector) as one answer. The selectors become one VictoriaLogs
// /select/logsql/streams query, each translated selector in parentheses and
// joined with `or`, so VictoriaLogs finds each stream once; the request reads
// the answer from the response body as it arrives and keeps the Loki answer
// only, never the VictoriaLogs body (about 1.1x its size). The answer is
// bounded by -series-max-response-bytes, where Loki's querier fails a response
// above the gRPC message size it accepts.

// seriesMatchGroups are the selectors of a /series request: Loki reads match
// and match[] alike (loghttp.ParseSeriesQuery), each text once. The empty list
// means every series.
func seriesMatchGroups(r *http.Request) []string {
	groups := make([]string, 0, len(r.Form["match[]"])+len(r.Form["match"]))
	seen := make(map[string]struct{}, cap(groups))
	for _, g := range append(append([]string(nil), r.Form["match[]"]...), r.Form["match"]...) {
		if _, dup := seen[g]; dup {
			continue
		}
		seen[g] = struct{}{}
		groups = append(groups, g)
	}
	return groups
}

// seriesUnionQuery is the VictoriaLogs query of the union of groups: "*" for
// no group or for a group that selects every stream, the one translated
// selector for one group, and the parenthesised translations joined with `or`
// otherwise.
func (p *Proxy) seriesUnionQuery(ctx context.Context, groups []string) (string, error) {
	if len(groups) == 0 {
		return "*", nil
	}
	parts := make([]string, 0, len(groups))
	seen := make(map[string]struct{}, len(groups))
	for _, g := range groups {
		q, err := p.translateQueryWithContext(ctx, g)
		if err != nil {
			return "", err
		}
		if q == "*" {
			return "*", nil
		}
		if _, dup := seen[q]; dup {
			continue
		}
		seen[q] = struct{}{}
		parts = append(parts, q)
	}
	if len(parts) == 1 {
		return parts[0], nil
	}
	var sb strings.Builder
	for i, q := range parts {
		if i > 0 {
			sb.WriteString(" or ")
		}
		sb.WriteByte('(')
		sb.WriteString(q)
		sb.WriteByte(')')
	}
	return sb.String(), nil
}

// seriesAnswer is what one /select/logsql/streams call leaves for the request
// (and, through the coalescer, for every identical request in flight): the
// Loki JSON answer built from the streams, or a VictoriaLogs error status and
// body. It is shared read-only.
type seriesAnswer struct {
	status int
	body   []byte
	limit  int64
}

// SharedValue makes the answer the value identical requests share
// (middleware.SharedValuer).
func (a *seriesAnswer) SharedValue() any { return a }

// Read and Close let the answer stand as the shared call's body; the
// coalescer reads its value, never its bytes.
func (a *seriesAnswer) Read([]byte) (int, error) { return 0, io.EOF }
func (a *seriesAnswer) Close() error             { return nil }

// maxSeriesBackendErrorBytes bounds the VictoriaLogs error text kept from a
// failed streams call.
const maxSeriesBackendErrorBytes = 64 << 10

// seriesAnswerHeader and seriesAnswerFooter frame the Loki answer.
const (
	seriesAnswerHeader = `{"status":"success","data":[`
	seriesAnswerFooter = `]}`
)

// seriesListingPath is the VictoriaLogs call a /series listing is read with: the
// log query narrowed to its distinct streams. On VictoriaLogs it answers the
// same stream set as /select/logsql/streams (held equal by the oracle test
// TestSeriesListing_UniqMatchesStreams_VictoriaLogsOracle on v1.49.0 and
// v1.54.0, tenants, extra_stream_filters, window edges and 20,000 streams)
// in 40-60% of its time at 80,000 streams, since it does not count hits per
// stream.
const seriesListingPath = "/select/logsql/query"

// seriesListingParams is params with the query reading each stream once.
func seriesListingParams(params url.Values) url.Values {
	out := make(url.Values, len(params))
	for k, v := range params {
		out[k] = v
	}
	out.Set("query", params.Get("query")+" "+string(logsql.AppendPipe(nil, logsql.PipeUniq{By: []string{"_stream"}})))
	return out
}

// seriesAnswerFor reads the streams VictoriaLogs lists for query and params
// as a Loki /series answer of at most limit bytes (0: no bound).
func (p *Proxy) seriesAnswerFor(ctx context.Context, params url.Values, limit int64) (*seriesAnswer, error) {
	resp, err := p.vlGetInner(ctx, seriesListingPath, seriesListingParams(params))
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode >= http.StatusBadRequest {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, maxSeriesBackendErrorBytes))
		return &seriesAnswer{status: resp.StatusCode, body: msg, limit: limit}, nil
	}
	body, err := p.buildSeriesAnswer(ctx, resp.Body, limit)
	if err != nil {
		return nil, err
	}
	return &seriesAnswer{status: http.StatusOK, body: body, limit: limit}, nil
}

// buildSeriesAnswer writes the Loki /series answer for the streams in a
// VictoriaLogs /select/logsql/streams body, reading r in chunks: memory is the
// answer (at most limit bytes when limit > 0) plus one entry, never the body.
func (p *Proxy) buildSeriesAnswer(ctx context.Context, r io.Reader, limit int64) ([]byte, error) {
	lt := p.labelsFor(ctx)
	kp := seriesKeysPool.Get().(*[]string)
	keys := (*kp)[:0]
	defer func() { *kp = keys; seriesKeysPool.Put(kp) }()

	bp := seriesAnswerPool.Get().(*[]byte)
	buf := append((*bp)[:0], seriesAnswerHeader...)
	pooled := true
	defer func() {
		// A buffer that holds a large answer leaves the pool with it: the answer is its bytes, not a copy.
		if pooled {
			*bp = buf[:0]
			seriesAnswerPool.Put(bp)
		}
	}()
	// Loki lists a label set once. VictoriaLogs lists each stream once, but two streams can read as one label set
	// after the label names are translated (service.name and service_name, a stream that already holds the
	// derived service_name), so each series is remembered by a 64-bit hash of its JSON: about 8 bytes a series, and a
	// collision (about 1 in 2e8 for a million series) would leave one series out.
	seed := maphash.MakeSeed()
	seen := make(map[uint64]struct{})
	// One pair of maps serves every entry: the stream's labels as VictoriaLogs names them, and as Loki does.
	stream := make(map[string]string, 8)
	labels := make(map[string]string, 8)
	first := true

	err := eachVLStreamLine(r, func(text []byte) error {
		clear(stream)
		parseStreamLabelsInto(string(text), stream)
		if len(stream) == 0 {
			return nil
		}
		clear(labels)
		lt.TranslateStreamLabelsMapInto(stream, labels)
		ensureSyntheticServiceName(labels)
		keys = keys[:0]
		for k := range labels {
			keys = append(keys, k)
		}
		slices.Sort(keys)
		mark := len(buf)
		if !first {
			buf = append(buf, ',')
		}
		at := len(buf)
		buf = appendSeriesEntry(buf, keys, labels)
		h := maphash.Bytes(seed, buf[at:])
		if _, dup := seen[h]; dup {
			buf = buf[:mark]
			return nil
		}
		seen[h] = struct{}{}
		first = false
		if size := int64(len(buf) + len(seriesAnswerFooter)); seriesAnswerOverLimit(size, limit) {
			p.observeInternalOperation(ctx, "series_response_cap", "rejected", 0)
			p.log.Warn("series response exceeds -series-max-response-bytes",
				"backend.route", "/select/logsql/streams", "bytes_read", size, "limit", limit, "limit_flag", flagSeriesMaxResponseBytes)
			return newSeriesTooLarge(size, limit)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	buf = append(buf, seriesAnswerFooter...)
	if len(buf) > 1<<20 {
		// The buffer is not reused: its bytes are the answer, read-only from here on (no second copy of a large one).
		pooled = false
		return buf, nil
	}
	out := make([]byte, len(buf))
	copy(out, buf)
	return out, nil
}

// seriesAnswerPool recycles the buffers a small /series answer is built in.
var seriesAnswerPool = sync.Pool{New: func() any { b := make([]byte, 0, 64<<10); return &b }}

// parseStreamLabelsInto reads a VictoriaLogs stream text ({k="v",...}) into dst
// without the shared stream-labels cache: a /series listing holds each stream
// once, so the cache would only take its lock.
func parseStreamLabelsInto(s string, dst map[string]string) {
	s = strings.Trim(s, "{}")
	if s == "" {
		return
	}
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
			appendLabelPair(s[start:i], dst)
			start = i + 1
		}
	}
	appendLabelPair(s[start:], dst)
}

// seriesAnswerOverLimit is the one bound check of the series answer: size bytes
// of Loki JSON against limit (0: no bound).
func seriesAnswerOverLimit(size, limit int64) bool { return limit > 0 && size > limit }

// appendSeriesEntry appends one series: its labels as a JSON object in key
// order.
func appendSeriesEntry(dst []byte, keys []string, labels map[string]string) []byte {
	dst = append(dst, '{')
	for i, k := range keys {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendJSONString(dst, k)
		dst = append(dst, ':')
		dst = appendJSONString(dst, labels[k])
	}
	return append(dst, '}')
}

// newSeriesTooLarge is a /series answer above -series-max-response-bytes:
// Loki's answer to a response over the message size its querier accepts.
func newSeriesTooLarge(read, limit int64) error {
	return lokierr.SeriesResponseTooLarge(flagSeriesMaxResponseBytes, read, limit, &seriesResponseTooLargeError{read: read, limit: limit})
}

// seriesResponseTooLargeError is the cause kept for the log line: the answer
// reached read bytes when the build stopped, past limit.
type seriesResponseTooLargeError struct{ read, limit int64 }

func (e *seriesResponseTooLargeError) Error() string {
	return fmt.Sprintf("series response of %d bytes exceeds %s %d", e.read, flagSeriesMaxResponseBytes, e.limit)
}

// maxVLStreamLineBytes bounds one line of the listing: a stream's labels as
// VictoriaLogs spells them, JSON-quoted.
const maxVLStreamLineBytes = 4 << 20

// eachVLStreamLine calls visit with the `_stream` text of every line of a
// VictoriaLogs JSON-lines body ({"_stream":"{app=\"a\"}"}), reading r a line
// at a time: it holds one line, not the body. The text passed to visit is
// valid until visit returns. A line that is not a JSON object (or is longer
// than maxVLStreamLineBytes) is errVLBodyNotJSON; an empty body has no lines.
func eachVLStreamLine(r io.Reader, visit func(stream []byte) error) error {
	br := bufio.NewReaderSize(r, 64<<10)
	fjp := vlFJParserPool.Get()
	defer vlFJParserPool.Put(fjp)
	var long []byte
	for {
		line, err := br.ReadSlice('\n')
		if errors.Is(err, bufio.ErrBufferFull) {
			// The line is longer than the read buffer: it is gathered, up to its bound.
			long = append(long[:0], line...)
			for errors.Is(err, bufio.ErrBufferFull) {
				if len(long) > maxVLStreamLineBytes {
					return errVLBodyNotJSON
				}
				line, err = br.ReadSlice('\n')
				long = append(long, line...)
			}
			line = long
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if t := bytes.TrimSpace(line); len(t) > 0 {
			item, perr := fjp.ParseBytes(t)
			if perr != nil || item.Type() != fastjson.TypeObject {
				return errVLBodyNotJSON
			}
			if err := visit(item.GetStringBytes("_stream")); err != nil {
				return err
			}
		}
		if err != nil { // io.EOF
			return nil
		}
	}
}
