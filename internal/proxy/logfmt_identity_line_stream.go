package proxy

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	fj "github.com/valyala/fastjson"
)

// A busy service's line read (a group per distinct line, a day of a service whose every line differs) passes the
// buffered bound by far: a day of the A/B stack's busiest service is about 210 MB. The leaf of a sum without past the
// line ceiling (identityLeafFold.streams) is named one group at a time as the answer arrives, each line's series folded
// into the sum's groups at once (logfmtIdentityLineCollector.prefold): the request holds one group beside the groups,
// which the series limit bounds, and their samples, which -binary-metric-max-output-samples bounds once the answer
// passed the buffered bound (the answer's points are at least the buckets kept).

// lineReadOpenings are how a successful stats_query_range answer opens, VictoriaLogs' own key order first, then the
// same answer with its keys in sorted order; lineReadClosings close each after the result array. An answer opened
// otherwise (a failure, another key order) is read whole within the bound, as before.
var (
	lineReadOpenings = [][]byte{[]byte(`{"status":"success","data":{"resultType":"matrix","result":[`), []byte(`{"data":{"resultType":"matrix","result":[`)}
	lineReadClosings = [][]byte{[]byte(`}}`), []byte(`},"status":"success"}`)}
)

// errLineReadShape: the answer is not a stats_query_range matrix of objects.
var errLineReadShape = errors.New("parse stats_query_range: unexpected answer")

// logfmtIdentityLineSeriesRead is logfmtIdentityLineSeriesOf over the answer read from r, named group by group as its
// bytes arrive, the series limit held on level's groups: folded into them as they are named when prefold (a sum),
// otherwise kept apart. Once the answer passed maxBytes its samples are held to -binary-metric-max-output-samples
// (requestBoundsFrom).
func logfmtIdentityLineSeriesRead(ctx context.Context, namer *rootNamer, stage *logqlpkg.ParserStage, rowLevels logRowLevels, r io.Reader, grid logfmtIdentityGrid, fetchStart time.Time, bucket time.Duration, bytesFunc bool, limit, maxBytes int, level *foldLevel, prefold bool) (map[string]manualSeriesSamples, error) {
	return logfmtIdentityLineSeriesReadHeld(ctx, namer, stage, rowLevels, r, grid, fetchStart, bucket, bytesFunc, limit, maxBytes, level, prefold, nil)
}

// logfmtIdentityLineSeriesReadHeld is logfmtIdentityLineSeriesRead with a sum's stored buckets (held, prefold only)
// folded into its groups after the read; r is nil when they hold the whole window.
func logfmtIdentityLineSeriesReadHeld(ctx context.Context, namer *rootNamer, stage *logqlpkg.ParserStage, rowLevels logRowLevels, r io.Reader, grid logfmtIdentityGrid, fetchStart time.Time, bucket time.Duration, bytesFunc bool, limit, maxBytes int, level *foldLevel, prefold bool, held *identityFoldHours) (map[string]manualSeriesSamples, error) {
	c := newLogfmtIdentityLineCollector(ctx, namer, stage, rowLevels, grid, fetchStart, bucket, bytesFunc, limit)
	if fold := identityLeafFoldOf(ctx); fold != nil && level != nil {
		c.answerBy = fold.outer // the levels above level: the limit is held on the answer's series
	}
	if prefold {
		c.prefold = level
		if fold := identityLeafFoldOf(ctx); fold != nil && !requestKeepsPartialSeries(ctx) {
			c.runsTo = fold
		}
	} else {
		c.groupsBy = level
	}
	if held != nil && held.read && !held.whole() {
		c.within = &[2]int64{held.bucketTime(held.span[0]), held.bucketTime(held.span[1])}
	}
	if r != nil {
		if err := c.readAnswer(r, maxBytes); err != nil {
			return nil, err
		}
	}
	if err := held.addStored(c); err != nil {
		return nil, err
	}
	return c.finish()
}

// readAnswer names the groups of the answer read from r as its bytes arrive; an answer opened otherwise than
// lineReadOpenings is read whole within maxBytes (readWholeAnswer). Once the answer passed maxBytes its samples are
// held to -binary-metric-max-output-samples.
func (c *logfmtIdentityLineCollector) readAnswer(r io.Reader, maxBytes int) error {
	s := &lineReadScanner{r: r, buf: make([]byte, 0, 256<<10)}
	shape := slices.IndexFunc(lineReadOpenings, s.opens)
	if shape < 0 {
		return c.readWholeAnswer(io.MultiReader(bytes.NewReader(s.buf[s.pos:]), r), maxBytes)
	}
	parser := statsTranslateFJPool.Get()
	largest := 0
	defer func() { releaseFJParser(&statsTranslateFJPool, parser, largest) }()
	bounds := requestBoundsFrom(c.ctx)
	var item []byte
	for first := true; ; first = false {
		b, ok := s.nextNonSpace()
		if !ok {
			return s.failure()
		}
		if b == ']' {
			break
		}
		if !first {
			if b != ',' {
				return errLineReadShape
			}
			if b, ok = s.nextNonSpace(); !ok {
				return s.failure()
			}
		}
		if b != '{' {
			return errLineReadShape
		}
		if item, ok = s.object(item[:0]); !ok {
			return s.failure()
		}
		largest = max(largest, len(item))
		value, err := parser.ParseBytes(item)
		if err != nil {
			return fmt.Errorf("parse stats_query_range: %w", err)
		}
		if err := c.add(value); err != nil {
			return err
		}
		if s.read > int64(maxBytes) {
			if err := bounds.Check(limitspec.BinaryOutputSamples, c.samples); err != nil {
				return err
			}
		}
	}
	for _, want := range lineReadClosings[shape] {
		if b, ok := s.nextNonSpace(); !ok || b != want {
			return errLineReadShape
		}
	}
	if _, ok := s.nextNonSpace(); ok || s.err != nil && !errors.Is(s.err, io.EOF) {
		return errLineReadShape
	}
	return nil
}

// readWholeAnswer reads an answer whole within maxBytes and names its groups (a failure's status is its error).
func (c *logfmtIdentityLineCollector) readWholeAnswer(r io.Reader, maxBytes int) error {
	body, err := readBackendBody(r, int64(maxBytes))
	if err != nil {
		return err
	}
	v, err := fj.ParseBytes(body)
	if err != nil {
		return fmt.Errorf("parse stats_query_range: %w", err)
	}
	if status := string(v.GetStringBytes("status")); status != "success" {
		return fmt.Errorf("stats_query_range non-success status: %s", status)
	}
	for _, res := range v.GetArray("data", "result") {
		if err := c.add(res); err != nil {
			return err
		}
	}
	return nil
}

// lineReadScanner reads an answer's bytes through one buffer, refilled as it is consumed.
type lineReadScanner struct {
	r    io.Reader
	buf  []byte
	pos  int
	read int64
	err  error
}

// fill reads more bytes once every buffered one was consumed; false at the end of the answer or on a failed read.
func (s *lineReadScanner) fill() bool {
	if s.err != nil {
		return false
	}
	s.buf, s.pos = s.buf[:cap(s.buf)], 0
	n, err := io.ReadAtLeast(s.r, s.buf, 1)
	s.buf = s.buf[:n]
	s.read += int64(n)
	if err != nil && n == 0 {
		s.err = err
		return false
	}
	return true
}

// opens reports whether the answer starts with want, which it consumes then; otherwise the bytes read stay buffered.
func (s *lineReadScanner) opens(want []byte) bool {
	for len(s.buf) < len(want) && s.err == nil {
		if len(s.buf) == cap(s.buf) {
			return false
		}
		n, err := s.r.Read(s.buf[len(s.buf):cap(s.buf)])
		s.buf = s.buf[:len(s.buf)+n]
		s.read += int64(n)
		if err != nil {
			s.err = err
		}
	}
	if !bytes.HasPrefix(s.buf, want) {
		return false
	}
	s.pos = len(want)
	return true
}

func (s *lineReadScanner) nextNonSpace() (byte, bool) {
	for {
		for s.pos < len(s.buf) {
			b := s.buf[s.pos]
			s.pos++
			switch b {
			case ' ', '\t', '\n', '\r':
				continue
			}
			return b, true
		}
		if !s.fill() {
			return 0, false
		}
	}
}

// object appends to item the object whose opening brace was just consumed, through its closing brace, and reports
// whether the answer held all of it.
func (s *lineReadScanner) object(item []byte) ([]byte, bool) {
	item = append(item, '{')
	depth, inString, escaped := 1, false, false
	for {
		start := s.pos
		for s.pos < len(s.buf) {
			b := s.buf[s.pos]
			s.pos++
			switch {
			case escaped:
				escaped = false
			case inString:
				switch b {
				case '\\':
					escaped = true
				case '"':
					inString = false
				}
			case b == '"':
				inString = true
			case b == '{' || b == '[':
				depth++
			case b == '}' || b == ']':
				depth--
				if depth == 0 {
					return append(item, s.buf[start:s.pos]...), true
				}
			}
		}
		item = append(item, s.buf[start:s.pos]...)
		if !s.fill() {
			return item, false
		}
	}
}

// failure is the error of an answer that ended before its closing.
func (s *lineReadScanner) failure() error {
	if s.err != nil && !errors.Is(s.err, io.EOF) {
		return s.err
	}
	return errLineReadShape
}
