package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
)

// BenchmarkIndexStorePodListingMerge is the proxy's work for a 24h listing of a
// high-cardinality stream label answered from 24 index segments: decode each
// hour bucket, merge them in VictoriaLogs' order (mergeVLValueHits) and list
// the values. 24 hours of 16,000 values, 384,000 distinct, about 13 MB.
func BenchmarkIndexStorePodListingMerge(b *testing.B) {
	raws := make([][]byte, 24)
	for h := range raws {
		e := inventoryEntry{Rows: 1000}
		for i := 0; i < 16000; i++ {
			e.Values = append(e.Values, fmt.Sprintf("svc-%02d-deploy-7f9c%05d-x%04d", i%40, h*14600+i, i%9999))
			e.Hits = append(e.Hits, int64(i%13+1))
		}
		raws[h], _ = json.Marshal(e)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for n := 0; n < b.N; n++ {
		parts := make([][]vlValueHits, len(raws))
		for h, raw := range raws {
			e, ok := decodeInventoryEntry(raw)
			if !ok {
				b.Fatal("decode")
			}
			parts[h] = e.items()
		}
		if len(listingValues(mergeVLValueHits(parts...))) == 0 {
			b.Fatal("empty")
		}
	}
}

// BenchmarkIndexStoreSmallListing is a repeated 6h listing of a small label
// (10 values a minute, every bucket under 64 KiB) with the index store on and
// off: the store must cost such a listing nothing (no index read, no write).
func BenchmarkIndexStoreSmallListing(b *testing.B) {
	for _, store := range []string{"off", "on"} {
		b.Run("store="+store, func(b *testing.B) {
			vl := &minuteListingVL{k: 10}
			cfg := Config{BackendURL: vl.server(b).URL}
			if store == "on" {
				cfg.IndexStore = openTestIndexCache(b, filepath.Join(b.TempDir(), "i"))
			}
			p := newGuardTestProxy(b, cfg)
			ctx := context.WithValue(context.Background(), orgIDKey, "team-a")
			params := sixHourListing()
			if _, err := p.fetchVLListing(ctx, "/select/logsql/field_values", params); err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for n := 0; n < b.N; n++ {
				if _, err := p.fetchVLListing(ctx, "/select/logsql/field_values", params); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
