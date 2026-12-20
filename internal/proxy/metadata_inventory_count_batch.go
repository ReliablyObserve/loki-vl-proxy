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
// [start, end) that holds one, by the hour's start (the first one floored
// when start is inside an hour).
func (p *Proxy) countInventoryHoursOnce(ctx context.Context, query string, start, end int64) (map[int64]int64, error) {
	params := url.Values{}
	// A newline ends a trailing "# comment" in the query.
	params.Set("query", strings.TrimSpace(query)+"\n"+inventoryHourCountsPipe.String())
	params.Set("start", strconv.FormatInt(start, 10))
	params.Set("end", strconv.FormatInt(end, 10))
	if !p.breaker.Allow() {
		return nil, fmt.Errorf("%w: circuit breaker open", errHourCountRefused)
	}
	began := time.Now()
	defer func() { p.observeInventoryPiece(ctx, inventoryPieceCount, time.Since(began)) }()
	var body []byte
	var status int
	err := p.budgetedInventoryCount(ctx, query, func(ctx context.Context) error {
		resp, err := p.vlGetInner(context.WithValue(ctx, inventoryCountKey{}, true), "/select/logsql/query", params)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		status = resp.StatusCode
		// One line per hour: a 7-day run is 168 short lines.
		body, err = readBodyLimited(resp.Body, 256<<10)
		return err
	})
	if err != nil {
		return nil, err
	}
	// Missing hours mean zero only when VictoriaLogs returned a complete listing.
	if err := p.metadataReadError(status, body); err != nil {
		if status >= 400 {
			return nil, fmt.Errorf("%w: status %d", errHourCountRefused, status)
		}
		return nil, fmt.Errorf("%w: %w", errHourCountUnexpected, err)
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
			return nil, fmt.Errorf("%w: %v", errHourCountUnexpected, err)
		}
		ts, err := time.Parse(time.RFC3339Nano, row.Time)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errHourCountUnexpected, err)
		}
		h := ts.UnixNano()
		// The first hour may start before start: a run of live buckets can
		// begin inside an hour (confirmRunByHour).
		if h%int64(time.Hour) != 0 || h < start-start%int64(time.Hour) || h >= end {
			// Not a UTC hour of the run: the answer is not the one counted.
			return nil, fmt.Errorf("%w: bucket %s", errHourCountUnexpected, row.Time)
		}
		n, err := strconv.ParseInt(row.Rows, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errHourCountUnexpected, err)
		}
		hours[h] += n
	}
	return hours, sc.Err()
}

// One count by UTC hour for a live run that changed (registry decision
// metadata-inventory-run-counts-by-hour).
//
// revalidateLiveRuns confirms the counted buckets of the live window with one
// row count per contiguous run. Halving a run whose count differs from the
// rows its buckets held, until the changed buckets are found, costs one count
// per half, one after another: about 2k*log2(n/k) calls for k changed buckets
// of n, and 2n-1 when most changed (a replica that finds the buckets on a
// peer or on disk with older row counts). A run that spans two UTC
// hours or more is therefore counted once more by hour, `| stats by
// (_time:1h) count() as rows`, the call the cold listing's batch makes
// (metadata_inventory_count_batch.go above): each hour or day bucket takes its
// rows from the hours it spans, the 5-minute and minute buckets of one hour
// together from that hour. A part whose rows equal the rows its buckets held
// is confirmed; a single bucket that differs is rescanned; the fine buckets of
// an hour that differs are halved as before, starting from the hour's count.
// Rows are append-only, so a part with unchanged rows has no changed bucket,
// and the buckets found are those the halving finds. Each part's count is
// stored under its single-bucket count key before any scan, so the scan of a
// changed bucket reuses it (its count is still read before its scan) and the
// other listings of the same query reuse every part's count, as they reused
// the halving's. A failed or unusable answer halves the run as before.

// runUnit is a part of a live run that an hour count decides alone: an hour
// or day bucket, or the 5-minute and minute buckets of the run inside one UTC
// hour (fine).
type runUnit struct {
	seg     inventorySegment
	fine    bool
	buckets []runBucket
}

// runUnitsByHour splits a run into its units, in order.
func runUnitsByHour(run []runBucket) []runUnit {
	hour := int64(time.Hour)
	var units []runUnit
	for _, b := range run {
		fine := b.seg.level > 1
		if n := len(units); fine && n > 0 && units[n-1].fine && units[n-1].seg.start/hour == b.seg.start/hour {
			units[n-1].seg.end = b.seg.end
			units[n-1].buckets = append(units[n-1].buckets, b)
			continue
		}
		units = append(units, runUnit{seg: inventorySegment{start: b.seg.start, end: b.seg.end, level: b.seg.level}, fine: fine, buckets: []runBucket{b}})
	}
	return units
}

// confirmRunByHour finds the changed buckets of a run whose count changed
// with one count by UTC hour, see above. It reports false, and leaves the run
// to the halving, when the run lies inside one hour or the count fails.
func (p *Proxy) confirmRunByHour(ctx context.Context, path, query string, run []runBucket, notBefore int64, rescan map[string]struct{}) bool {
	hour := int64(time.Hour)
	span := inventorySegment{start: run[0].seg.start, end: run[len(run)-1].seg.end, level: -1}
	if span.end-(span.start-span.start%hour) <= hour {
		return false // one hour: its count is the run's count
	}
	units := runUnitsByHour(run)
	rows, at := make([]int64, len(units)), make([]int64, len(units))
	cached := true
	for i, u := range units {
		c, ok := p.cachedInventoryCount(ctx, p.inventoryCountCacheKey(ctx, query, u.seg))
		if !ok || c.At < notBefore {
			cached = false
			break
		}
		rows[i], at[i] = c.Rows, c.At
	}
	if !cached {
		began := time.Now()
		counts, err := p.countRunHours(ctx, query, span, notBefore)
		p.observeInternalOperation(ctx, "metadata_inventory_run_hours", runHoursOutcome(ctx, err), time.Since(began))
		if err != nil {
			return false
		}
		for i, u := range units {
			rows[i], at[i] = 0, counts.at
			for h := u.seg.start - u.seg.start%hour; h < u.seg.end; h += hour {
				rows[i] += counts.hours[h]
			}
			p.storeInventoryCount(ctx, query, u.seg, rows[i], counts.at)
		}
	}
	for i, u := range units {
		var expected int64
		for _, b := range u.buckets {
			expected += b.expected
		}
		switch {
		case rows[i] == expected:
			for _, b := range u.buckets {
				p.confirmRunBucket(ctx, path, b, at[i])
			}
		case len(u.buckets) == 1:
			rescan[u.buckets[0].key] = struct{}{}
		default:
			// The hour's fine buckets: the halving starts from the count
			// stored above.
			p.confirmRun(ctx, path, query, u.buckets, notBefore, rescan, false)
		}
	}
	return true
}

// The two ways a count by hour is unusable that are told apart in
// loki_vl_proxy_internal_operation_total{operation="metadata_inventory_run_hours"}:
// VictoriaLogs refused it (status 4xx/5xx, breaker open), or answered what is
// not the hours of the run. Every other failure is outcome "error".
var (
	errHourCountRefused    = errors.New("inventory hour counts refused")
	errHourCountUnexpected = errors.New("inventory hour counts unexpected answer")
)

// runHoursOutcome is the outcome label of a finished count by hour.
func runHoursOutcome(ctx context.Context, err error) string {
	switch {
	case err == nil:
		return "ok"
	case ctx.Err() != nil || errors.Is(err, context.Canceled):
		return "cancelled"
	case errors.Is(err, errHourCountRefused):
		return "refused"
	case errors.Is(err, errHourCountUnexpected):
		return "unexpected"
	}
	return "error"
}

// inventoryHourCounts is a run's rows by UTC hour and when they were counted.
type inventoryHourCounts struct {
	hours map[int64]int64
	at    int64
}

// countRunHours counts the rows of every UTC hour of span in one call. The
// listings that need it at the same moment share the call on the rules of a
// single count (countInventoryRows): a follower takes the leader's count only
// when it was taken at or after its notBefore.
func (p *Proxy) countRunHours(ctx context.Context, query string, span inventorySegment, notBefore int64) (inventoryHourCounts, error) {
	key := p.inventoryCountCacheKey(ctx, query, span) + ":hours"
	count := func() (interface{}, error) {
		at := cache.Now().UnixNano()
		hours, err := p.countInventoryHoursOnce(ctx, query, span.start, span.end)
		if err != nil {
			return nil, err
		}
		return inventoryHourCounts{hours: hours, at: at}, nil
	}
	for attempt := 0; attempt < 3; attempt++ {
		led := false
		v, err, _ := p.inventoryCountGroup.Do(key, func() (interface{}, error) {
			led = true
			return count()
		})
		if err == nil {
			if c := v.(inventoryHourCounts); led || c.at >= notBefore {
				return c, nil
			}
			continue // an older leader's count: join the next flight
		}
		if led || ctx.Err() != nil || !errors.Is(err, context.Canceled) {
			return inventoryHourCounts{}, err
		}
	}
	v, err := count()
	if err != nil {
		return inventoryHourCounts{}, err
	}
	return v.(inventoryHourCounts), nil
}
