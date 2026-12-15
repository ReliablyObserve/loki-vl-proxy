package proxy

import (
	"context"
	"errors"
	"net/http"
	"net/url"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
)

var errInvalidStatsPart = errors.New("cannot assemble VictoriaLogs stats buckets after memory refusal")

// recoverStatsMemory splits VictoriaLogs buckets, not Loki evaluation windows.
// A sliding evaluation consumes the assembled buckets, including its original
// lookback. No step or range is recomputed at a cut.
func (p *Proxy) recoverStatsMemory(ctx context.Context, params url.Values, resp *http.Response) (*http.Response, error) {
	grid, ok := p.statsExtentRequestFor(ctx, params)
	if !ok || grid.first == grid.last || !fixedStatsRefusal(resp) {
		return resp, nil
	}
	// Close the parent before admitting any child, even with one backend slot.
	_ = resp.Body.Close()
	ctx = context.WithValue(ctx, statsExtentHeavyKey{}, true)
	parts := 2
	recovered := false
	defer func() {
		if p.metrics != nil {
			p.metrics.RecordStatsMemorySplit(parts, recovered)
		}
	}()
	limit := int64(p.limitsRef().BufferedBackendBodyBytes)
	remaining := limit
	gaps := splitStatsGap([2]int64{grid.first, grid.last}, 2)
	pieces := make([]*statsExtentFragment, 0, p.statsMemoryMaxParts)
	for len(gaps) > 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		gap := gaps[0]
		gaps = gaps[1:]
		ps := grid.gapParams(gap)
		child, err := p.sendScopedPost(ctx, statsQueryRangePath, statsQueryRangePath, ps, ps)
		if err != nil {
			return nil, err
		}
		if child.StatusCode != http.StatusOK {
			if child.StatusCode != http.StatusBadGateway || parts >= p.statsMemoryMaxParts || gap[0] == gap[1] || !fixedStatsRefusal(child) {
				return child, nil
			}
			_ = child.Body.Close()
			parts++
			gaps = append(splitStatsGap(gap, 2), gaps...)
			continue
		}
		body, whole, err := readStatsExtentBody(child.Body, remaining)
		_ = child.Body.Close()
		if err != nil {
			return nil, err
		}
		if !whole {
			return nil, statsBodyOverBound(limit)
		}
		remaining -= int64(len(body))
		piece, valid := parseStatsExtentFragment(body, grid, gap[0], gap[1])
		if !valid {
			return nil, lokierr.BackendFailed(errInvalidStatsPart)
		}
		pieces = append(pieces, piece)
	}
	body, ok := renderStatsExtentPieces(pieces)
	if !ok {
		return nil, lokierr.BackendFailed(errInvalidStatsPart)
	}
	recovered = true
	return statsExtentResponse(body), nil
}

func fixedStatsRefusal(resp *http.Response) bool {
	raw := extractVLErrorMsg(gatewayErrorPrefix(resp))
	return classifyVLError(resp.StatusCode, raw) == vlErrorUnclassified && classifyVLMemoryLimit(raw) == vlMemoryFixedPipe
}
