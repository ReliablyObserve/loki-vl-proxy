package proxy

import (
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"
)

// pieceDelayVL answers like inner after a delay that depends on the kind of inventory piece: a row count (a
// /select/logsql/query whose pipe counts rows), an unaligned edge (a listing under a minute) or a bucket scan.
type pieceDelayVL struct {
	inner              http.Handler
	scan, edge, counts time.Duration
}

func (d *pieceDelayVL) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	start, _ := strconv.ParseInt(r.Form.Get("start"), 10, 64)
	end, _ := strconv.ParseInt(r.Form.Get("end"), 10, 64)
	switch {
	case r.URL.Path == "/select/logsql/query" && strings.Contains(r.Form.Get("query"), "count() as rows"):
		time.Sleep(d.counts)
	case strings.HasSuffix(r.URL.Path, "_names") || strings.HasSuffix(r.URL.Path, "_values"):
		if end-start < int64(time.Minute) {
			time.Sleep(d.edge)
		} else {
			time.Sleep(d.scan)
		}
	}
	d.inner.ServeHTTP(w, r)
}

// inventorySlowFields reads the slowest-piece fields of a request line; present reports whether it has them.
func inventorySlowFields(t *testing.T, line map[string]any) (ms map[string]int, present bool) {
	t.Helper()
	ms = map[string]int{}
	for _, n := range inventorySlowNames {
		name := n.(string)
		v, ok := line[name]
		if !ok {
			continue
		}
		f, isNum := v.(float64)
		if !isNum {
			t.Fatalf("%s is %T in %v", name, v, line)
		}
		ms[strings.TrimPrefix(name, "flow.inventory.")] = int(f)
	}
	if len(ms) > 0 && len(ms) != len(inventorySlowNames) {
		t.Fatalf("the request line has only some of the slowest-piece fields: %v", ms)
	}
	return ms, len(ms) > 0
}

// The request line of /labels names the slowest inventory piece of each kind the request waited for (#1821): a
// bucket scan, an unaligned edge, a row count and the wait for an inventory read slot, so a slow label picker says
// which VictoriaLogs call held it. Each piece is also observed in loki_vl_proxy_internal_operation (operation
// metadata_inventory_piece). A listing answered without a VictoriaLogs piece writes none of the fields.
//
// conformance: observability-query-flow, semantics/label-browser-cold-first-listing, loki_api_v1_labels
func TestLabelsRequestLineNamesTheSlowestInventoryPieces(t *testing.T) {
	end0 := labelBrowserEnd(12, 26)
	now := pinnedNow(end0)
	vl := &fakeVictoriaLogs{}
	seedStableLabels(vl, now)
	delays := &pieceDelayVL{inner: vl, scan: 40 * time.Millisecond, edge: 80 * time.Millisecond, counts: 20 * time.Millisecond}
	p := newInventoryTestProxy(t, delays, 4)
	p.metadataCacheFreshness = time.Since(now) + 24*time.Hour
	p.inventoryReads = newInventoryReadLimiter(1) // one scan at a time: the others wait for the slot
	h, buf := inventoryPlanLogProxy(t, p)

	inventoryPlanLabels(t, h, end0.Add(-6*time.Hour), end0)
	cold := lastRequestLine(t, buf)
	plan, _ := inventoryPlanCounts(t, cold)
	slow, ok := inventorySlowFields(t, cold)
	if !ok {
		t.Fatalf("a cold /labels listing named no slowest piece: %v", cold)
	}
	if plan["flow.inventory.buckets_scanned"] < 2 || plan["flow.inventory.edges"] == 0 {
		t.Fatalf("the cold window scanned %v: the gate cannot fail", plan)
	}
	if slow["slowest_scan_ms"] < 40 || slow["slowest_edge_ms"] < 80 {
		t.Fatalf("slowest scan %d ms (delay 40), edge %d ms (delay 80): %v", slow["slowest_scan_ms"], slow["slowest_edge_ms"], slow)
	}
	// Scans queue behind a single slot, so one of them waited at least one scan.
	if slow["slowest_slot_wait_ms"] < 40 {
		t.Fatalf("slowest slot wait %d ms with one slot and 40 ms scans: %v", slow["slowest_slot_wait_ms"], slow)
	}
	for _, outcome := range []string{"scan", "edge"} {
		if internalOperationCount(p, "metadata_inventory_piece", outcome) == 0 {
			t.Fatalf("no metadata_inventory_piece %q observation", outcome)
		}
	}
	if internalOperationCount(p, "metadata_inventory_piece", "slot_wait") != 0 {
		t.Fatal("the slot wait is observed as metadata_inventory_read_admission, not as a piece")
	}
	if counts := internalOperationCount(p, "metadata_inventory_piece", "count"); (counts > 0) != (slow["slowest_count_ms"] >= 20) {
		t.Fatalf("%v row count observations, slowest count %d ms (delay 20)", counts, slow["slowest_count_ms"])
	}

	// The same window again: every piece comes from the cache or the response cache, none from VictoriaLogs.
	settleBackground(t, p)
	_, _ = vl.reset()
	inventoryPlanLabels(t, h, end0.Add(-6*time.Hour), end0)
	if calls, _ := vl.reset(); callTotal(calls) == 0 {
		if slow, ok := inventorySlowFields(t, lastRequestLine(t, buf)); ok {
			t.Fatalf("a repeat with no VictoriaLogs call named slowest pieces: %v", slow)
		}
	}
}
