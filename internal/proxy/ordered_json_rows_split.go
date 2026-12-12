package proxy

import (
	"context"
	"net/url"
	"time"
)

// A raw-row read in parallel parts. The raw-row evaluator reads its window (time_chunks_rows.go) in one VictoriaLogs
// call while the window fits the read's bounds. VictoriaLogs spreads one query over its cores by stream, so over a
// selector of few streams one call reads a long window on few cores, and the proxy decodes its rows on one goroutine.
// A grid read (collectOrderedJSONMetric) over at least presenceSplitMinRange from a selector of fewer than
// presenceSplitFewStreams streams is therefore read from the start in up to -backend-stats-split-max-parts time parts
// side by side, each part at least orderedJSONSplitMinPart long, under the read-slot checks of a split stats scan
// (readSlotSplitParts): one split read per replica at a time (statsSplitActive), no other heavy call on the replica,
// VictoriaLogs' /metrics showing its select gauges with no select for other clients and two free select slots per
// part, and the adaptive query_range parallelism below its backoff. The parts run under one heavy-query slot, as the
// parts of a read past its bounds do, and merge in time order on the evaluation grid, so the answer is the one read's
// (TestOrderedJSONGridRowsSplitMatchOneRead). Each part has the read's bounds; a part past one is split again.

const (
	// orderedJSONSplitMinPart is the shortest part of a split raw-row read.
	orderedJSONSplitMinPart = 15 * time.Minute
	// orderedJSONRowsSplitOperation names the decisions in loki_vl_proxy_internal_operation_total.
	orderedJSONRowsSplitOperation = "raw_rows_split"
)

// orderedJSONRowsSplit decides whether reader's grid read of window is read in parts: parts at least two, with the
// heavy-query slot release beginSplitRead took (nil when the read as one call is heavy and waits for its slot), and
// ok. When ok the caller reads the parts and clears statsSplitActive.
func (p *Proxy) orderedJSONRowsSplit(ctx context.Context, reader *orderedJSONRowReader, window timeSpan, params url.Values) (int, func(), bool) {
	if reader.splitBase == "" || p.statsSplitMaxParts < 2 || statsSplitPart(ctx) {
		return 0, nil, false
	}
	parts, outcome := 1, "short"
	if length := time.Duration(window.last - window.first); length >= presenceSplitMinRange {
		parts, outcome = p.readSlotSplitParts(ctx, reader.splitBase, params, statsExtentMin(int64(p.statsSplitMaxParts), int64(length/orderedJSONSplitMinPart)))
	}
	var release func()
	if parts >= 2 {
		var ok bool
		if release, ok = p.beginSplitRead(ctx, "/select/logsql/query", params); !ok {
			parts, outcome = 1, "busy"
		}
	}
	p.observeInternalOperation(ctx, orderedJSONRowsSplitOperation, outcome, 0)
	return parts, release, parts >= 2
}
