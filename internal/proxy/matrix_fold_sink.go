package proxy

import (
	"context"
	"errors"
	"sync/atomic"

	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
)

// matrixFold asks the bucket matrix builder (buildHitsRangeMetricMatrixFolded)
// to apply the vector aggregations around a range metric while it builds the
// matrix, instead of returning one series per Loki stream for the caller to
// fold (foldVectorAggregations).
//
// Loki evaluates `count by (g) (count_over_time(...))` per step: every stream's
// window value joins its group's count and the per-stream samples are gone
// after the step.
// Encoding every stream at every step first made the answer's size the
// streams x steps of the range and not the groups x steps of the answer: a
// `count`, `min`, `max` or `avg` reads one value per stream, so nothing could be
// added up before the window (series_level folds, vector_agg_fold.go), and 48h
// at a 120s step passed -backend-max-buffered-response-bytes with a 200 from
// VictoriaLogs. The sink folds one series at a time, so the builder holds the
// groups of the answer and one series' points.
//
// The result is the one foldLevels yields on the encoded matrix: the series
// are visited in the encoder's order, the points of a series in time order, and
// the accumulator is the one typedBody.fold uses.
type matrixFold struct {
	levels []foldLevel
	// deviation, instead of levels, is a stddev or stdvar of the range metric's series by grouping
	// (applyMatrixStddevAgg's fold, Welford's update per group and time): the operand of such a request is folded in
	// the builder under Loki's structured-metadata series, where it holds a series per line.
	deviation string
	grouping  *logqlpkg.Grouping
	// streamCheck, when set, lets the folded answer stream past the buffered bound to a writer that passes folded
	// answers (answerStreamFoldLink): it is asked with the answer's series before any header is sent. nil lets the
	// answer stream, errFoldStaysBuffered keeps it buffered for the caller's own cap (Logs Drilldown's busiest series
	// and warning), any other error is the answer (Loki's series limit error).
	streamCheck func(series int) error
	// chunkRows reads the fold's buckets in time chunks of at most metadataFoldChunkRows rows each, whatever the
	// read's body (a `without` the builder folds under Loki's structured-metadata series): the request holds one
	// chunk's read beside the fold's groups, never the whole range's read.
	chunkRows bool
	// divide, when not 0, divides every value of the first level's groups, before any level above it (identityLeafFold).
	divide float64
	// drops, when set, is a level each series was already folded by (each its own group): the labels it drops are
	// dropped from a series before the first level folds it.
	drops *foldLevel
	// folded is set by a builder that applied every level: the caller must not
	// fold the body again (a second `count` of a folded count answers 1).
	folded bool
}

// errFoldStaysBuffered: the folded answer is not streamed (matrixFold.streamCheck).
var errFoldStaysBuffered = errors.New("folded answer stays buffered")

type matrixFoldKey struct{}

// matrixFoldOff switches the fold in the builder off, for the tests that compare
// it with the fold of the encoded matrix.
var matrixFoldOff atomic.Bool

// withMatrixFold returns ctx carrying the levels a builder may fold, and the
// request state it reports back on.
func withMatrixFold(ctx context.Context, levels []foldLevel) (context.Context, *matrixFold) {
	fold := &matrixFold{levels: levels}
	return context.WithValue(ctx, matrixFoldKey{}, fold), fold
}

func matrixFoldFrom(ctx context.Context) *matrixFold {
	if matrixFoldOff.Load() {
		return nil
	}
	fold, _ := ctx.Value(matrixFoldKey{}).(*matrixFold)
	return fold
}

// matrixFoldSink folds series into the first level as they come; the later
// levels fold the groups, which are small. A deviation folds them into its groups' accumulators instead.
type matrixFoldSink struct {
	acc *foldAccumulator
	dev *stddevGroups
	// partial: a row of series folded before it reached a deviation, which cannot take one (never sent: the folded
	// reads apply to the levels' merges only, streamSeriesFold and withSeriesFold).
	partial bool
	// drops is matrixFold.drops.
	drops *foldLevel
}

// kept is metric without the labels drops drops (metric itself when it drops none).
func (s *matrixFoldSink) kept(metric map[string]string) map[string]string {
	if s.drops == nil {
		return metric
	}
	for name := range metric {
		if !s.drops.keeps(name) {
			kept := make(map[string]string, len(metric))
			for name, value := range metric {
				if s.drops.keeps(name) {
					kept[name] = value
				}
			}
			return kept
		}
	}
	return metric
}

// newMatrixFoldSink returns the sink of fold, or nil when there is none.
func newMatrixFoldSink(fold *matrixFold) *matrixFoldSink {
	if fold == nil {
		return nil
	}
	if fold.deviation != "" {
		return &matrixFoldSink{dev: newStddevGroups(fold.grouping)}
	}
	return &matrixFoldSink{acc: newFoldAccumulator(fold.levels[0], false), drops: fold.drops}
}

// add folds one series; a series without a point is not in the matrix.
func (s *matrixFoldSink) add(metric map[string]string, points []typedPoint) {
	switch {
	case len(points) == 0:
	case s.dev != nil:
		s.dev.addSeries(metric, points)
	default:
		s.acc.add(s.kept(metric), points)
	}
}

// addPartial folds a row of series folded before it: each point the sum (or extreme) of the values of weights[i]
// series (foldAccumulator.addPartial).
func (s *matrixFoldSink) addPartial(metric map[string]string, points []typedPoint, weights []float64) {
	switch {
	case len(points) == 0:
	case s.dev != nil:
		s.partial = true
	default:
		s.acc.addPartial(s.kept(metric), points, weights)
	}
}

// errMatrixFoldPartial: a deviation's sink was given series folded before it.
var errMatrixFoldPartial = errors.New("a deviation fold cannot read series folded before it")

// finish applies the remaining levels and encodes the answer, which is held to
// the response bound like the matrix it replaces; fold is marked done. With stream (a writer that passes folded
// answers, and fold.streamCheck letting it), an answer past the bound streams from there on and nothing is returned:
// the caller finishes the stream (stream.started), or aborts it on an error once it started.
func (s *matrixFoldSink) finish(fold *matrixFold, maxBytes int, stream *answerStream) ([]byte, error) {
	if s.dev != nil {
		if s.partial {
			return nil, errMatrixFoldPartial
		}
		encoded, err := s.dev.encode(fold.deviation)
		if err != nil {
			return nil, err
		}
		if len(encoded) > maxBytes {
			return nil, errSlidingResponseTooLarge(maxBytes)
		}
		fold.folded = true
		return encoded, nil
	}
	body := s.acc.result()
	// The division belongs to the first level (a sum of counts divided once into a rate, countingLeaf): the levels above
	// it fold the rates, so a count over them counts series, not seconds.
	if fold.divide != 0 {
		for i := range body.series {
			for j := range body.series[i].points {
				body.series[i].points[j].v /= fold.divide
			}
		}
	}
	for _, level := range fold.levels[1:] {
		body = body.fold(level)
	}
	if stream != nil && fold.streamCheck != nil {
		switch err := fold.streamCheck(len(body.series)); {
		case errors.Is(err, errFoldStaysBuffered):
			stream = nil
		case err != nil:
			return nil, err
		}
	} else {
		stream = nil
	}
	if stream == nil {
		encoded := body.encode()
		if len(encoded) > maxBytes {
			return nil, errSlidingResponseTooLarge(maxBytes)
		}
		fold.folded = true
		return encoded, nil
	}
	encoded, err := body.encodeStreamed(stream, stream.threshold(maxBytes), maxBytes)
	if err != nil {
		return nil, err
	}
	fold.folded = true
	return encoded, nil
}

// encodeStreamed is encode for an answer that streams once its encoding passes threshold: the series encoded so far
// are written and every further one as it is encoded, so the encoded answer is never held (nil is returned then).
func (b typedBody) encodeStreamed(stream *answerStream, threshold, maxBytes int) ([]byte, error) {
	out := append(make([]byte, 0, 64<<10), typedBodyHead...)
	var item []byte
	for i, series := range b.series {
		if stream.started {
			item = b.appendSeries(item[:0], series)
			if err := stream.addEncoded(item); err != nil {
				return nil, err
			}
			continue
		}
		if i > 0 {
			out = append(out, ',')
		}
		out = b.appendSeries(out, series)
		if len(out) <= threshold {
			continue
		}
		if err := stream.beginEncoded(out[len(typedBodyHead):], i+1); err != nil {
			if errors.Is(err, errAnswerStreamUnbounded) {
				return nil, newStreamedAnswerUnbounded(int64(maxBytes))
			}
			return nil, err
		}
		out = nil
	}
	if stream.started {
		return nil, nil
	}
	if out = b.appendTail(out); len(out) > maxBytes {
		return nil, errSlidingResponseTooLarge(maxBytes)
	}
	return out, nil
}
