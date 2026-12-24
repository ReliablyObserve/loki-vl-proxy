package proxy

import (
	"testing"
	"time"
)

// TestPatternModelFollowsLokisConfiguration holds the chunk and prune rules to the configured pattern ingester
// (retain_for, max_chunk_age): the defaults are Loki's 3h and 1h, and a longer retention or chunk moves both edges.
func TestPatternModelFollowsLokisConfiguration(t *testing.T) {
	at := []int64{0, 3590, 3600, 7190, 7200}
	def := patternModel{}
	if got := def.chunks(at); len(got) != 3 || len(got[0]) != 2 || len(got[1]) != 2 || len(got[2]) != 1 {
		t.Fatalf("default chunks %v", got)
	}
	if got := (patternModel{chunkAge: 2 * time.Hour}).chunks(at); len(got) != 3 && len(got) != 2 {
		t.Fatalf("2h chunks %v", got)
	} else if len(got) != 2 || len(got[0]) != 4 {
		t.Fatalf("2h chunks %v", got)
	}
	now := time.Unix(100000, 0)
	last := now.Add(-4 * time.Hour).Unix()
	if !def.pruned(last, now) {
		t.Fatal("a chunk last written 4h ago is pruned at Loki's 3h")
	}
	if (patternModel{retain: 48 * time.Hour}).pruned(last, now) {
		t.Fatal("a chunk last written 4h ago is kept at 48h")
	}
	if def.keyMark() != "" || (patternModel{retain: 3 * time.Hour, chunkAge: time.Hour}).keyMark() != "" {
		t.Fatal("Loki's defaults leave keys as they were")
	}
	if a, b := (patternModel{retain: 48 * time.Hour}).keyMark(), (patternModel{retain: 24 * time.Hour}).keyMark(); a == "" || a == b {
		t.Fatalf("a model is part of the key: %q %q", a, b)
	}
	if got := patternsTrainHorizon(0, patternModel{retain: 48 * time.Hour}); got != 48*time.Hour {
		t.Fatalf("the horizon is at least the retention: %v", got)
	}
	if got := (patternModel{retain: 48 * time.Hour}).snapshotTTL(); got != 49*time.Hour {
		t.Fatalf("snapshot ttl %v", got)
	}
	samples := map[int64]int{0: 1, 3590: 1, 3600: 1}
	dropPrunedPatternChunks(samples, time.Unix(3590+3*3600+1, 0), patternModel{retain: 48 * time.Hour})
	if len(samples) != 3 {
		t.Fatalf("nothing is pruned at 48h: %v", samples)
	}
}
