package proxy

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"slices"
	"time"

	"github.com/klauspost/compress/s2"
)

// A busy sum's groups (logfmtIdentityLineCollector.prefold) are held by their label-order key while the line read
// is folded into them. Past identityFoldRunBytes of them, the groups held are sorted by key, written as one run
// (s2-compressed, each group its key and its buckets in time order) and dropped: what the collector holds is one
// run's worth of groups and the compressed runs, never every group of the window. The answer, its series count and
// the kept buckets are read by merging the runs in key order (the answer's order, hitsSeriesKeysInOrder for OrderKey
// series), a group named in more than one run adding its buckets as one group: the sum of its lines, as when it is
// held whole. A window of fewer groups never writes a run and is answered from the groups held, as before.

// identityFoldRunBytes is the estimated size of the groups the collector holds before it writes them as a run (a
// variable for the tests, which write runs of a few groups).
var identityFoldRunBytes = 32 << 20

// identityFoldGroupBytes is what a held group costs besides its key and its buckets (its map slot and arrays).
const identityFoldGroupBytes = 192

// identityFoldRunBlock is the s2 block size of a run: a merge holds one decoded block per run.
const identityFoldRunBlock = 64 << 10

// identityFoldRuns is the runs a collector wrote, in the order written.
type identityFoldRuns struct {
	runs      [][]byte
	bytesFunc bool
}

// writeRun appends the groups as one run (keys in byte order, each group's buckets in time order).
func (r *identityFoldRuns) writeRun(groups map[string]manualSeriesSamples) error {
	keys := make([]string, 0, len(groups))
	for key := range groups {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	var buf bytes.Buffer
	w := s2.NewWriter(&buf, s2.WriterBlockSize(identityFoldRunBlock), s2.WriterConcurrency(1))
	var scratch []byte
	for _, key := range keys {
		samples := groups[key].Samples
		slices.SortFunc(samples, func(a, b rangeMetricSample) int { return cmp.Compare(a.ts, b.ts) })
		scratch = binary.AppendUvarint(scratch[:0], uint64(len(key)))
		scratch = append(scratch, key...)
		scratch = binary.AppendUvarint(scratch, uint64(len(samples)))
		for _, s := range samples {
			scratch = binary.BigEndian.AppendUint64(scratch, uint64(s.ts))
			scratch = binary.BigEndian.AppendUint64(scratch, math.Float64bits(s.value))
		}
		if _, err := w.Write(scratch); err != nil {
			return err
		}
	}
	if err := w.Close(); err != nil {
		return err
	}
	r.runs = append(r.runs, buf.Bytes())
	return nil
}

// identityFoldRunCursor reads one run, a group at a time.
type identityFoldRunCursor struct {
	r       *s2.Reader
	key     []byte
	samples []rangeMetricSample
	ok      bool
}

func (c *identityFoldRunCursor) next() error {
	n, err := binary.ReadUvarint(c.r)
	if errors.Is(err, io.EOF) {
		c.ok = false
		return nil
	}
	if err != nil {
		return err
	}
	c.key = slices.Grow(c.key[:0], int(n))[:n]
	if _, err := io.ReadFull(c.r, c.key); err != nil {
		return err
	}
	m, err := binary.ReadUvarint(c.r)
	if err != nil {
		return err
	}
	if m > math.MaxInt32 {
		return fmt.Errorf("identity fold run: %d buckets in a group", m)
	}
	var b [16]byte
	c.samples = c.samples[:0]
	for range m {
		if _, err := io.ReadFull(c.r, b[:]); err != nil {
			return err
		}
		c.samples = append(c.samples, rangeMetricSample{ts: int64(binary.BigEndian.Uint64(b[:8])), value: math.Float64frombits(binary.BigEndian.Uint64(b[8:]))})
	}
	c.ok = true
	return nil
}

// merge calls fn with every group of the runs in key order, the buckets of a group the runs share added into one
// (in time order; a bytes sum's present buckets are its buckets). key and entry's arrays are reused after fn returns:
// a caller that keeps the key copies it.
func (r *identityFoldRuns) merge(fn func(key []byte, entry manualSeriesSamples) error) error {
	cursors := make([]*identityFoldRunCursor, len(r.runs))
	for i, run := range r.runs {
		cursors[i] = &identityFoldRunCursor{r: s2.NewReader(bytes.NewReader(run), s2.ReaderMaxBlockSize(identityFoldRunBlock))}
		if err := cursors[i].next(); err != nil {
			return err
		}
	}
	var merged, scratch []rangeMetricSample
	var present []int64
	var key []byte
	for {
		var low *identityFoldRunCursor
		for _, c := range cursors {
			if c.ok && (low == nil || bytes.Compare(c.key, low.key) < 0) {
				low = c
			}
		}
		if low == nil {
			return nil
		}
		key = append(key[:0], low.key...)
		merged = merged[:0]
		for _, c := range cursors {
			if !c.ok || !bytes.Equal(c.key, key) {
				continue
			}
			merged, scratch = addSortedBuckets(merged, c.samples, scratch)
			if err := c.next(); err != nil {
				return err
			}
		}
		entry := manualSeriesSamples{OrderKey: true, Samples: merged}
		if r.bytesFunc {
			present = present[:0]
			for _, s := range merged {
				present = append(present, s.ts)
			}
			entry.PresentBuckets = present
		}
		if err := fn(key, entry); err != nil {
			return err
		}
	}
}

// count is how many distinct groups the runs hold.
func (r *identityFoldRuns) count() (int, error) {
	n := 0
	err := r.merge(func([]byte, manualSeriesSamples) error { n++; return nil })
	return n, err
}

// addSortedBuckets adds b's buckets into a's (both in time order, one sample per bucket), scratch the array the
// result is built in; it returns the result and the array to build the next one in.
func addSortedBuckets(a, b, scratch []rangeMetricSample) ([]rangeMetricSample, []rangeMetricSample) {
	if len(a) == 0 {
		return append(a, b...), scratch
	}
	out := scratch[:0]
	i, j := 0, 0
	for i < len(a) && j < len(b) {
		switch {
		case a[i].ts < b[j].ts:
			out = append(out, a[i])
			i++
		case b[j].ts < a[i].ts:
			out = append(out, b[j])
			j++
		default:
			out = append(out, rangeMetricSample{ts: a[i].ts, value: a[i].value + b[j].value})
			i, j = i+1, j+1
		}
	}
	out = append(append(out, a[i:]...), b[j:]...)
	return out, a
}

// writeIdentityFoldRuns is buildHitsRangeMetricMatrixStreamed over the groups of runs: the series limit held by check
// on their count first, then every group evaluated in key order as the merge reads it.
func writeIdentityFoldRuns(fn string, runs *identityFoldRuns, start, end time.Time, step, window time.Duration, maxBytes int, stream *answerStream, check func(series int) error) ([]byte, error) {
	if end.Before(start) || step <= 0 {
		return marshalManualMetricResponse("matrix", []map[string]interface{}{}), nil
	}
	groups, err := runs.count()
	if err != nil {
		return nil, err
	}
	if err := check(groups); err != nil {
		return nil, err
	}
	w, err := newHitsSeriesWriter(fn, start, end, step, window, maxBytes, nil, nil, 0, stream, context.Background(), groups)
	if err != nil {
		return nil, err
	}
	if err := runs.merge(func(key []byte, entry manualSeriesSamples) error { return w.write(string(key), entry) }); err != nil {
		return nil, err
	}
	results, err := w.done()
	if err != nil {
		return nil, err
	}
	if stream != nil && stream.started {
		return nil, nil
	}
	return marshalManualMetricResponse("matrix", results), nil
}

// writeIdentityFoldRunsFolded is writeIdentityFoldRuns with the levels of fold applied to the groups of runs as the
// merge reads them (a nested aggregation over the sum, nestedFoldLevels): the series limit is held by fold.streamCheck
// on the answer's series, and the answer streams past maxBytes as a folded answer does (matrixFoldSink.finish).
func writeIdentityFoldRunsFolded(fn string, runs *identityFoldRuns, start, end time.Time, step, window time.Duration, maxBytes int, fold *matrixFold, stream *answerStream) ([]byte, error) {
	if end.Before(start) || step <= 0 {
		return marshalManualMetricResponse("matrix", []map[string]interface{}{}), nil
	}
	groups, err := runs.count()
	if err != nil {
		return nil, err
	}
	sink := newMatrixFoldSink(fold)
	w, err := newHitsSeriesWriter(fn, start, end, step, window, maxBytes, sink, nil, 0, nil, context.Background(), groups)
	if err != nil {
		return nil, err
	}
	if err := runs.merge(func(key []byte, entry manualSeriesSamples) error { return w.write(string(key), entry) }); err != nil {
		return nil, err
	}
	if _, err := w.done(); err != nil {
		return nil, err
	}
	return sink.finish(fold, maxBytes, stream)
}
