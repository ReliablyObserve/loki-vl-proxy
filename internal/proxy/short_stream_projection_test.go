package proxy

import (
	"context"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"
)

// conformance: semantics/label-values-index-store, semantics/label-browser-cold-first-listing, loki_api_v1_label_name_values
func TestShortStreamProjectionFreshness(t *testing.T) {
	for _, scenario := range []string{"static", "late", "replace", "wide"} {
		t.Run(scenario, func(t *testing.T) {
			end := time.Now().Truncate(time.Hour).Add(-70 * time.Minute)
			vl := &fakeVictoriaLogs{}
			add := func(pod string) {
				vl.add(fakeVLRow{ts: end.Add(-time.Minute).UnixNano(), stream: map[string]string{"app": "api", "pod": pod}})
			}
			count := 120
			if scenario == "wide" {
				count = 129
			}
			var want []string
			for i := 0; i < count; i++ {
				name := "p" + strconv.Itoa(i)
				add(name)
				want = append(want, name)
			}
			vl.add(fakeVLRow{ts: end.Add(-time.Minute).UnixNano(), stream: map[string]string{"app": "worker", "pod": "other"}, fields: map[string]string{"app": "api"}})
			srv := httptest.NewServer(vl)
			defer srv.Close()
			p := newGuardTestProxy(t, Config{BackendURL: srv.URL, IndexStore: openTestIndexCache(t, filepath.Join(t.TempDir(), "index"))})
			ctx := withNamesOnlyListing(context.WithValue(t.Context(), orgIDKey, "team"))
			read := func(field, query string, expected []string) {
				t.Helper()
				params := url.Values{"query": {query}, "start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "field": {field}}
				got, err := p.fetchVLFieldValues(ctx, "/select/logsql/stream_field_values", params)
				slices.Sort(got)
				slices.Sort(expected)
				if err != nil || !slices.Equal(got, expected) {
					t.Fatalf("%s %s: %v, got %v want %v", field, query, err, got, expected)
				}
			}
			read("app", "*", []string{"api", "worker"})
			if scenario == "late" {
				add("late")
				want = append(want, "late")
			}
			if scenario == "replace" {
				vl.mu.Lock()
				vl.rows[0].stream["pod"] = "replacement"
				vl.mu.Unlock()
				want[0] = "replacement"
			}
			read("pod", `{"app"="api"}`, want)
			read("pod", "*", append(slices.Clone(want), "other"))
			calls, _ := vl.reset()
			if calls["/select/logsql/stream_field_values"] != 3 || callTotal(calls) != 3 {
				t.Fatalf("expected one scoped listing per read, got %v", calls)
			}
		})
	}
}

// conformance: semantics/label-values-index-store, semantics/label-browser-cold-first-listing
func TestShortStreamProjectionBoundaries(t *testing.T) {
	vl := &fakeVictoriaLogs{}
	srv := httptest.NewServer(vl)
	defer srv.Close()
	p := newGuardTestProxy(t, Config{BackendURL: srv.URL, IndexStore: openTestIndexCache(t, filepath.Join(t.TempDir(), "index"))})
	ctx := withNamesOnlyListing(t.Context())
	const path = "/select/logsql/stream_field_values"
	const base = "vlinv-test:cold"
	end := time.Now().Truncate(time.Hour).Add(-70 * time.Minute).UnixNano()
	start := end - int64(time.Hour)
	params := url.Values{"query": {"*"}, "start": {strconv.FormatInt(start, 10)}, "end": {strconv.FormatInt(end, 10)}, "field": {"pod"}}
	plan, ok := p.inventoryPlan(path, params, time.Now())
	if !ok || !p.singleStreamValueRead(ctx, path, base, params, plan) {
		t.Fatal("cold hour was not eligible")
	}
	if p.singleStreamValueRead(t.Context(), path, base, params, plan) || p.singleStreamValueRead(ctx, "/select/logsql/field_values", base, params, plan) || p.singleStreamValueRead(context.WithValue(ctx, inventoryIndexedKey{}, true), path, base, params, plan) {
		t.Fatal("hit counts, generic fields and indexed buckets require normal execution")
	}
	plan[len(plan)-1].end += int64(time.Millisecond) + 1
	if p.singleStreamValueRead(ctx, path, base, params, plan) {
		t.Fatal("accepted a longer interval")
	}
	plan[len(plan)-1].end -= int64(time.Millisecond) + 1
	for _, seg := range plan {
		if seg.level >= 0 {
			p.cache.SetWithTTL(inventoryBucketKey(base, seg), []byte("existing"), time.Hour)
			if p.singleStreamValueRead(ctx, path, base, params, plan) {
				t.Fatal("ignored existing segment")
			}
			return
		}
	}
	t.Fatal("test requires a cacheable segment")
}
