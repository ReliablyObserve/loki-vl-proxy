package queryplan

import "time"

// SplitInterval is Loki's default split_queries_by_interval: Loki splits a range query at it, on boundaries aligned
// to the hour. SplitCuts derives the buckets a read may be cut at.
const SplitInterval = time.Hour

// SplitCuts returns, ascending, the first bucket of each split-interval cell after the first one that the buckets
// first..last touch. Bucket k covers [k*step-offset, (k+1)*step-offset) in nanoseconds. A bucket that straddles a
// boundary starts the later cell, so every bucket belongs to exactly one cell. A boundary that would leave a single
// bucket at either end is not a cut: a call for one bucket costs more than the bucket it reads.
func SplitCuts(first, last, step, offset int64, interval time.Duration) []int64 {
	if interval <= 0 {
		interval = SplitInterval
	}
	if step <= 0 || last <= first {
		return nil
	}
	cell := int64(interval)
	var cuts []int64
	for boundary := ((first*step-offset)/cell + 1) * cell; boundary < (last+1)*step-offset; boundary += cell {
		k := (boundary + offset + step - 1) / step
		if k > first+1 && k < last && (len(cuts) == 0 || k > cuts[len(cuts)-1]) {
			cuts = append(cuts, k)
		}
	}
	return cuts
}
