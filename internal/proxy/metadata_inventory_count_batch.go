package proxy

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
)

// Batched hour counts of a listing's plan (registry decision
// metadata-inventory-batched-hour-counts).
//
// An hour or day bucket of a countable listing is scanned after a row count
// over the bucket (scanInventoryBucket), and revalidated by a newer one
// (revalidateInventoryEntry): one VictoriaLogs call per bucket, 23 of the 63
// calls of a first 24h /labels. VictoriaLogs counts every hour of a
// contiguous run in one call (`| stats by (_time:1h) count()`, which buckets
// rows by UTC hour like the inventory), so a listing whose plan holds at
// least two such buckets that are not fresh in memory counts the whole run in
// one call the first time one of them needs its count, and every bucket of
// the run takes its count from that answer. The count is still taken before
// the scan it stands in for (the first one that needs it runs it; the others
// wait for it), so a row written between the count and a scan still makes
// the next count differ; each bucket's count is stored under the key a
// single-bucket count uses, so later listings reuse it as before. Hours the
// answer does not list hold no row. A failed or refused batch leaves every
// bucket to its own count, as before.

// inventoryCountBatchKey carries a listing's count batch (withCountBatch).
type inventoryCountBatchKey struct{}

// inventoryCountRun is one contiguous run of a plan's hour and day buckets
// counted in one call.
type inventoryCountRun struct {
	start, end int64
	// claim is taken by the first segment of the run; the others wait on
	// done, which a durably blocked waiter can (testing/synctest advances its
	// clock past the count's VictoriaLogs call; a sync.Once waiter blocks on a
	// mutex, which stalls it).
	claim sync.Once
	done  sync.WaitGroup  // one count, done when it finished
	hours map[int64]int64 // rows by UTC hour start; hours with no row are absent
	at    int64           // cache-clock ns taken before the count
	err   error
}

type inventoryCountBatch struct {
	query string
	runs  []*inventoryCountRun
}

// withCountBatch attaches to ctx the count batch of a countable plan: the
// contiguous runs of its hour and day buckets that are not fresh in memory
// and hold at least two of them (a single bucket counts as before).
func (p *Proxy) withCountBatch(ctx context.Context, path, query, base string, plan []inventorySegment) context.Context {
	var runs []*inventoryCountRun
	var cur *inventoryCountRun
	n := 0
	flush := func() {
		if cur != nil && n >= 2 {
			runs = append(runs, cur)
		}
		cur, n = nil, 0
	}
	for _, seg := range plan {
		if seg.level != 0 && seg.level != 1 {
			flush()
			continue
		}
		if e, ok := p.peekLocalInventoryEntry(ctx, inventoryBucketKey(base, seg)); ok && p.inventoryEntryFresh(path, seg, e) {
			flush()
			continue
		}
		if cur == nil || cur.end != seg.start {
			flush()
			cur = &inventoryCountRun{start: seg.start}
			cur.done.Add(1)
		}
		cur.end = seg.end
		n++
	}
	flush()
	if len(runs) == 0 {
		return ctx
	}
	return context.WithValue(ctx, inventoryCountBatchKey{}, &inventoryCountBatch{query: query, runs: runs})
}

// batchedInventoryCount returns the rows of seg from the listing's count
// batch, counting its run on first use, and when the count was taken; ok is
// false when seg is in no batched run or the batch failed.
func (p *Proxy) batchedInventoryCount(ctx context.Context, query string, seg inventorySegment) (rows, at int64, ok bool) {
	batch, _ := ctx.Value(inventoryCountBatchKey{}).(*inventoryCountBatch)
	if batch == nil || batch.query != query || (seg.level != 0 && seg.level != 1) {
		return 0, 0, false
	}
	for _, run := range batch.runs {
		if seg.start < run.start || seg.end > run.end {
			continue
		}
		first := false
		run.claim.Do(func() { first = true })
		if first {
			func() {
				defer run.done.Done()
				p.countInventoryRun(ctx, query, run)
			}()
		} else {
			run.done.Wait()
		}
		if run.err != nil {
			return 0, 0, false
		}
		for h := seg.start; h < seg.end; h += int64(time.Hour) {
			rows += run.hours[h]
		}
		return rows, run.at, true
	}
	return 0, 0, false
}

// countInventoryRun counts every hour of run in one call and stores each
// hour's count, and each day's, under the single-bucket count keys.
func (p *Proxy) countInventoryRun(ctx context.Context, query string, run *inventoryCountRun) {
	run.at = cache.Now().UnixNano()
	hours, err := p.countInventoryHoursOnce(ctx, query, run.start, run.end)
	if err != nil {
		run.err = err
		p.observeInternalOperation(ctx, "metadata_inventory_count_batch", "error", 0)
		return
	}
	run.hours = hours
	p.observeInternalOperation(ctx, "metadata_inventory_count_batch", "ok", 0)
	hour := int64(time.Hour)
	day := int64(24 * time.Hour)
	for h := run.start; h < run.end; h += hour {
		p.storeInventoryCount(ctx, query, inventorySegment{start: h, end: h + hour, level: 1}, hours[h], run.at)
		if h%day == 0 && h+day <= run.end {
			var rows int64
			for x := h; x < h+day; x += hour {
				rows += hours[x]
			}
			p.storeInventoryCount(ctx, query, inventorySegment{start: h, end: h + day, level: 0}, rows, run.at)
		}
	}
}

// inventoryHourCountsPipe counts the rows of every UTC hour:
// `| stats by (_time:1h) count() as rows`.
var inventoryHourCountsPipe = logsql.PipeStats{
	By:    []logsql.GroupKey{{Field: "_time", Bucket: "1h"}},
	Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: "rows"}},
}

// countInventoryHoursOnce asks VictoriaLogs for the rows of every UTC hour of
// [start, end) that holds one.
func (p *Proxy) countInventoryHoursOnce(ctx context.Context, query string, start, end int64) (map[int64]int64, error) {
	params := url.Values{}
	// A newline ends a trailing "# comment" in the query.
	params.Set("query", strings.TrimSpace(query)+"\n"+inventoryHourCountsPipe.String())
	params.Set("start", strconv.FormatInt(start, 10))
	params.Set("end", strconv.FormatInt(end, 10))
	if !p.breaker.Allow() {
		return nil, errors.New("circuit breaker open")
	}
	began := time.Now()
	defer func() { p.observeInventoryPiece(ctx, inventoryPieceCount, time.Since(began)) }()
	resp, err := p.vlGetInner(context.WithValue(ctx, inventoryCountKey{}, true), "/select/logsql/query", params)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	// One line per hour: a 7-day run is 168 short lines.
	body, err := readBodyLimited(resp.Body, 256<<10)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("inventory hour counts: status %d", resp.StatusCode)
	}
	hours := map[int64]int64{}
	sc := bufio.NewScanner(bytes.NewReader(body))
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var row struct {
			Time string `json:"_time"`
			Rows string `json:"rows"`
		}
		if err := json.Unmarshal(line, &row); err != nil {
			return nil, err
		}
		ts, err := time.Parse(time.RFC3339Nano, row.Time)
		if err != nil {
			return nil, err
		}
		h := ts.UnixNano()
		if h%int64(time.Hour) != 0 || h < start || h >= end {
			// Not a UTC hour of the run: the answer is not the one counted.
			return nil, fmt.Errorf("inventory hour counts: unexpected bucket %s", row.Time)
		}
		n, err := strconv.ParseInt(row.Rows, 10, 64)
		if err != nil {
			return nil, err
		}
		hours[h] += n
	}
	return hours, sc.Err()
}
