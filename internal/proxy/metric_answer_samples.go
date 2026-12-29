package proxy

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
)

// An explicit -binary-metric-max-output-samples is enforced on every
// route a query can take: the raw evaluator holds the points it builds (buildBoundedBareParserMetric), its time chunks
// the points they merge (rawChunks.add), and the bucket merge of the same query, whole or in time chunks, the points
// its matrix will write (writeRootMatrix). Each check is made before the answer's first byte, so an answer over the
// bound is Loki's limit text with its 400, never a 200 whose body is cut off.

// writeRootMatrix writes the bucket merge's matrix of series (bare_root_bucket_merge.go, bare_root_chunks.go), its
// samples first held to -binary-metric-max-output-samples (hitsMatrixSamplesCheck).
func (p *Proxy) writeRootMatrix(ctx context.Context, w http.ResponseWriter, c rootChunkRead, series map[string]manualSeriesSamples) int {
	sampleErr := hitsMatrixSamplesCheck(ctx, c.manualFunc, series, c.startT, c.endT, c.step, c.window)
	if sampleErr == nil {
		return p.writeHitsRangeMetricMatrixFolded(ctx, w, c.manualFunc, series, c.startT, c.endT, c.step, c.window, nil)
	}
	// Only a completed bucket read can expand to more output points without
	// retaining them. Never make this exception for a buffered reader.
	status, _ := p.writeEvaluatedAnswer(ctx, w, func(stream *answerStream) ([]byte, error) {
		if stream == nil || stream.unbounded {
			return nil, sampleErr
		}
		steps := stepCount(c.startT.UnixNano(), c.endT.UnixNano(), c.step.Nanoseconds())
		if err := p.rootStreamBounds(ctx, int64(len(series)), steps, sampleErr); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := stream.begin(nil); err != nil {
			if errors.Is(err, errAnswerStreamUnbounded) {
				return nil, sampleErr
			}
			return nil, err
		}
		_, err := hitsRangeMetricSeriesStreamed(c.manualFunc, series, c.startT, c.endT, c.step, c.window, p.limits().BufferedBackendBodyBytes, nil, ctx, 0, stream, ctx)
		return nil, err
	})
	return status
}

// hitsMatrixSamplesCheck is nil when the matrix the bucket builder writes from series (hitsRangeMetricSeriesStreamed,
// no fold) holds no more samples than the request's -binary-metric-max-output-samples, or the bound's answer. The
// samples are counted only when the most the series can hold passes the bound (a bucket is in the windows of at most
// window/step+2 steps).
func hitsMatrixSamplesCheck(ctx context.Context, manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration) error {
	if end.Before(start) || step <= 0 {
		return nil
	}
	bounds := requestBoundsFrom(ctx)
	limit := bounds.Value(limitspec.BinaryOutputSamples)
	if limit <= 0 {
		return nil
	}
	steps := stepCount(start.UnixNano(), end.UnixNano(), step.Nanoseconds())
	var most int64
	for _, entry := range series {
		holders := int64(len(entry.Samples))
		if entry.PresentBuckets != nil {
			holders = int64(len(entry.PresentBuckets))
		}
		most += min64(steps, holders*(int64(window/step)+2))
	}
	if most <= limit {
		return nil
	}
	return bounds.Check(limitspec.BinaryOutputSamples, hitsMatrixSamples(ctx, manualFunc, series, start, end, step, window, limit))
}

// hitsMatrixSamples counts the samples the bucket builder writes for series: a step whose window holds a bucket, as
// hitsRangeMetricSeriesStreamed decides it (hitsWindowHasLines, nextHitsStep). The count stops past limit.
func hitsMatrixSamples(ctx context.Context, manualFunc string, series map[string]manualSeriesSamples, start, end time.Time, step, window time.Duration, limit int64) int64 {
	manualFunc, _ = hitsWindowFunction(manualFunc)
	mergedUnwrap := unwrapBucketAgg(manualFunc) != ""
	startNS, endNS, stepNS, windowNS := start.UnixNano(), end.UnixNano(), step.Nanoseconds(), window.Nanoseconds()
	n := stepCount(startNS, endNS, stepNS)
	var total int64
	for _, entry := range series {
		if total > limit || ctx.Err() != nil {
			break
		}
		if entry.Folded {
			continue // a folded row is written only through a fold
		}
		samples := sortedHitsSamples(entry.Samples)
		prefix := hitsSamplePrefix(samples, mergedUnwrap)
		present := entry.PresentBuckets
		var cursor windowCursor
		pLo := 0
		for i := int64(0); i < n; i++ {
			tNS := startNS + i*stepNS
			windowStartNS := tNS - windowNS
			lo, hi := cursor.span(samples, windowStartNS, tNS)
			var sum float64
			if !mergedUnwrap {
				sum = prefix[hi] - prefix[lo]
			}
			hasLines, nextPresent := hitsWindowHasLines(sum, mergedUnwrap, lo, hi, present, pLo, windowStartNS, tNS)
			pLo = nextPresent
			if !hasLines {
				next, more := nextHitsStep(tNS, startNS, endNS, stepNS, samples, lo, hi, present, pLo)
				if !more {
					break
				}
				i = int64((uint64(next) - uint64(startNS)) / uint64(stepNS))
				continue
			}
			total++
		}
	}
	return total
}
