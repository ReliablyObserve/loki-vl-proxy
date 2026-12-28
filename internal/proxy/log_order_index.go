package proxy

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	stdjson "encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	fj "github.com/valyala/fastjson"
)

// A shadow observation is never a source of truth for ordering. In
// particular, raw VL block order and timestamps do not prove write order.
type logOrderIndex struct {
	metricRanks                                [32]atomic.Pointer[metricRankMemo]
	evidence                                   *orderEvidence
	source                                     string
	proofStored, proofHit, proofInvalid        atomic.Uint64
	selected, unproven                         atomic.Uint64
	refills, completed                         atomic.Uint64
	historical                                 atomic.Uint64
	historyPages                               int
	metadata, history                          bool
	reused, sorted, unresolved, duplicates     atomic.Uint64
	slots                                      [64]sync.Mutex
	field                                      string
	stored, matched, conflict, bypass, refused atomic.Uint64
}

func (idx *logOrderIndex) writeMetrics(w io.Writer) {
	if idx == nil {
		return
	}
	if idx.metadata {
		const key = "loki_vl_proxy_log_order_groups_total"
		fmt.Fprintf(w, "# TYPE %s counter\n", key)
		if idx.source != "" || idx.evidence != nil {
			fmt.Fprintf(w, "%s{result=\"source_selected\"} %d\n%s{result=\"source_unproven\"} %d\n", key, idx.selected.Load(), key, idx.unproven.Load())
		}
		if idx.evidence != nil {
			fmt.Fprintf(w, "%s{result=\"verified_stored\"} %d\n%s{result=\"verified_reused\"} %d\n%s{result=\"verified_invalid\"} %d\n", key, idx.proofStored.Load(), key, idx.proofHit.Load(), key, idx.proofInvalid.Load())
		}
		if idx.history {
			fmt.Fprintf(w, "%s{result=\"historical\"} %d\n", key, idx.historical.Load())
		}
		for result, n := range map[string]uint64{"reused": idx.reused.Load(), "sorted": idx.sorted.Load(), "unresolved": idx.unresolved.Load(), "deduplicated": idx.duplicates.Load(), "refill": idx.refills.Load(), "completed": idx.completed.Load()} {
			fmt.Fprintf(w, "%s{result=%q} %d\n", key, result, n)
		}
	}
	if idx.field == "" {
		return
	}
	const name = "loki_vl_proxy_log_order_observations_total"
	fmt.Fprintf(w, "# HELP %s Buffered log order index observations by outcome.\n# TYPE %s counter\n", name, name)
	for _, v := range []struct {
		name  string
		count uint64
	}{
		{"stored", idx.stored.Load()}, {"matched", idx.matched.Load()}, {"conflict", idx.conflict.Load()}, {"bypass", idx.bypass.Load()}, {"refused", idx.refused.Load()},
	} {
		fmt.Fprintf(w, "%s{result=%q} %d\n", name, v.name, v.count)
	}
}

func logOrderKeyFits(field string) bool {
	return int64(len(field)) <= boundsOf(executionLimits{}).Value(limitspec.LogOrderKeyBytes)
}

type orderRecord struct {
	ordinal uint64
	msg     [sha256.Size]byte
}

type logOrderObservation struct {
	partition                    *metricReadPartition
	metricScope                  [32]byte
	sourceMissing                bool
	filtered, parsed             bool
	drop, dropped, bareSelector  string
	combined                     *combinedOrderRead
	raw                          [][sha256.Size]byte
	count                        int
	missing                      bool
	index                        *logOrderIndex
	limit, rowsAllowed, keyBytes int
	stamp, stream                string
	allowTimes, multipleTimes    bool
	rows                         []orderRecord
	invalid                      bool
}

// Only move a projection to dropEntryFields when the entire backend
// selector matches. Never discard backend constraints or a mapped field.
func (p *Proxy) prepareLogOrderRead(r *http.Request, limit int, translated string) (*logOrderObservation, string) {
	o := p.orderObservation(r.FormValue("query"), limit)
	if o == nil {
		return nil, translated
	}
	if !requestWantsCategorizedLabels(r) || !p.shouldEmitStructuredMetadata(r) {
		if o.drop != "" {
			return nil, translated
		}
		return o, translated
	}
	if o.index.history && o.index.evidence != nil && !p.patternsAutodetectFromQueries && o.index.field == "" {
		o.combined = o.combinedRead(p, r)
	}
	if o.drop == "" {
		return o, translated
	}
	src, err := p.translateQueryWithContext(r.Context(), o.bareSelector)
	projection := logsql.PipeDelete{Labels: []string{o.drop}}
	if err != nil || src == "" || translated != src+" "+projection.String() {
		return nil, translated
	}
	return o, src
}

func (o *logOrderObservation) requiresEvidence() bool {
	return o.filtered || o.parsed || o.drop != ""
}

func (p *Proxy) orderObservation(query string, limit int) *logOrderObservation {
	if p.logOrder == nil || (p.indexStore == nil && !p.logOrder.metadata) {
		return nil
	}
	q, err := parsedLogQuery(query)
	if err != nil || q == nil || (len(q.Pipeline) != 0 && p.logOrder.evidence == nil) {
		return nil
	}
	b := boundsOf(p.limits())
	o := &logOrderObservation{index: p.logOrder, limit: limit, rowsAllowed: int(b.Value(limitspec.LogOrderRows)), keyBytes: int(b.Value(limitspec.LogOrderKeyBytes))}
	for _, stage := range q.Pipeline {
		switch f := stage.(type) {
		case *logql.LineFilterStage:
			if f.IP || len(f.Or) > 0 || (f.Op != logql.LineFilterContains && f.Op != logql.LineFilterExcludes) {
				return nil
			}
			o.filtered = true
		case *logql.DropStage:
			if len(q.Pipeline) != 1 || len(f.Labels) != 1 || len(f.Matchers) != 0 || p.logOrder.evidence.groups == nil {
				return nil
			}
			name := f.Labels[0]
			if name == "" || name[0] == '_' || slices.Contains(translate.DetectedLevelFieldNames, name) || !isValidLabelName(name) || !logOrderKeyFits(name) {
				return nil
			}
			o.drop = name
			bare := *q
			bare.Pipeline = nil
			o.bareSelector = bare.String()
		case *logql.ParserStage:
			if o.parsed || f.Type != logql.ParserJSON || len(f.Fields) > 0 {
				return nil
			}
			o.parsed = true
		default:
			return nil
		}
	}
	return o
}

// Only one complete stream and timestamp per bounded response. Read the
// unmodified VL fields before label translation, metadata or line formatting.
func (o *logOrderObservation) add(row *fj.Value, stamp string) {
	if o.invalid {
		return
	}
	if o.count >= o.limit || !o.acceptMetricRow(stamp) || (!o.allowTimes && o.stamp != "" && stamp != o.stamp) {
		o.invalid = true
		return
	}
	stream := row.GetStringBytes("_stream_id")
	if len(stream) == 0 || len(stream) > o.keyBytes || (o.count != 0 && o.stream != string(stream)) {
		o.invalid = true
		return
	}
	if o.count == 0 {
		o.stamp, o.stream = stamp, string(stream)
	} else if stamp != o.stamp {
		o.multipleTimes = true
	}
	o.count++
	if o.index.source != "" && len(row.GetStringBytes(o.index.source)) == 0 {
		o.sourceMissing = true
	}
	if o.index.field == "" || o.missing {
		return
	}
	order := row.GetStringBytes(o.index.field)
	msg := row.GetStringBytes("_msg")
	if len(msg) == 0 || len(order) == 0 || len(order) > len("18446744073709551615") || len(order) > 1 && order[0] == '0' {
		o.missing = true
		return
	}
	n, err := strconv.ParseUint(string(order), 10, 64)
	if err != nil || strconv.FormatUint(n, 10) != string(order) {
		o.missing = true
		return
	}

	o.rows = append(o.rows, orderRecord{n, sha256.Sum256(msg)})
}

func (o *logOrderObservation) record(p *Proxy, r *http.Request) {
	if o == nil || o.index.field == "" || p.indexStore == nil || r.Context().Err() != nil {
		return
	}
	idx := o.index
	if o.invalid || o.count >= o.limit || o.missing || len(o.rows) < 2 {
		idx.bypass.Add(1)
		return
	}
	slices.SortFunc(o.rows, func(a, b orderRecord) int { return cmp.Compare(a.ordinal, b.ordinal) })
	data := make([]byte, 0, len(o.rows)*sha256.Size)
	for i, row := range o.rows {
		if i > 0 && row.ordinal == o.rows[i-1].ordinal {
			idx.bypass.Add(1)
			return
		}
		data = append(data, row.msg[:]...)
	}
	ctx := r.Context()
	org := getOrgID(ctx)
	identity, _ := stdjson.Marshal([]string{p.fingerprintFromCtx(ctx, r), idx.field, o.stream, o.stamp})
	digest := sha256.Sum256(identity)
	// Do not queue a log read behind concurrent index work.
	slot := &idx.slots[int(digest[0])%len(idx.slots)]
	if !slot.TryLock() {
		idx.bypass.Add(1)
		return
	}
	defer slot.Unlock()
	key := hex.EncodeToString(digest[:])
	const kind = "log-order-v1"
	if prev, ok := p.indexStore.get(kind, org, key, false); ok {
		if bytes.Equal(prev, data) {
			idx.matched.Add(1)
		} else {
			idx.conflict.Add(1)
		}
		return
	}
	if p.indexStore.put(kind, org, key, data, MetadataInventoryEntryTTL) {
		idx.stored.Add(1)
	} else {
		idx.refused.Add(1)
	}
}
