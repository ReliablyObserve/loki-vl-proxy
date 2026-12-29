package report

import (
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// The rules a summary reads from the raw rows. Until the timing loop (bench/ab/perf_matrix.py, bench/ab/pr_smoke.py)
// is ported, bench/ab/report.py and bench/ab/reuse.py keep their copies of reference_skip, reference_failure,
// reference_view, sum_cache, parity and median for it; TestPythonSummarizeGivesTheSameBytes holds both to the same
// replayed rows.

// sigRe is a result signature: the series (or "ranked"), the points and the sum of the samples. Python's \d also
// reads digits of other scripts; a signature is written by perf_matrix.py in ASCII.
var (
	sigRe        = regexp.MustCompile(`^series=([0-9]+|ranked) points=([0-9]+) sum=(\S+)`)
	notNumbersRe = regexp.MustCompile(`not_numbers=([0-9]+)`)
)

// skipReasons are why a reference run is no reference for the answer.
var skipReasons = map[string]string{"cache": "run(s) its results cache answered whole",
	"ranked": "ranked run(s) with more points than k per step"}

// stitchedKind is perf_matrix.STITCHED_KIND.
const stitchedKind = "stitched-query-range"

// pct is the p-th percentile of values, linear between the two nearest ranks.
func pct(values []num, p float64) (float64, bool) {
	if len(values) == 0 {
		return 0, false
	}
	v := append([]num(nil), values...)
	sort.SliceStable(v, func(i, j int) bool { return v[i].float() < v[j].float() })
	k := float64(float64(len(v)-1) * p) // rounded here: a fused k - lo would differ
	lo := int(k)
	hi := min(lo+1, len(v)-1)
	diff := v[hi].float() - v[lo].float()
	if v[hi].isInt && v[lo].isInt {
		diff = float64(v[hi].i - v[lo].i)
	}
	// The explicit conversion keeps the product rounded before the sum: arm64 would fuse them into one multiply-add,
	// which Python (and amd64) never does.
	return v[lo].float() + float64(diff*(k-float64(lo))), true
}

// numsOf are the numbers of values (a value that is not one reads as 0, as nothing a summary reads holds one).
func numsOf(values []any) []num {
	out := make([]num, 0, len(values))
	for _, v := range values {
		n, _ := numOf(v)
		out = append(out, n)
	}
	return out
}

// notNumbers is the count of samples that were not numbers, "0" when the signature has none.
func notNumbers(signature any) string {
	s, _ := signature.(string)
	if m := notNumbersRe.FindStringSubmatch(s); m != nil {
		return m[1]
	}
	return "0"
}

// cacheServed is true when Loki's counters say a results cache answered (part of) the request; statsResult, the
// index-stats cache of query planning, never counts.
func cacheServed(stats any) bool {
	o, _ := stats.(*obj)
	if o == nil {
		return false
	}
	for _, name := range o.Keys {
		if name == "statsResult" {
			continue
		}
		sub := o.Map[name]
		if positive(orZero(get(sub, "entriesFound"))) || positive(orZero(get(sub, "bytesReceived"))) {
			return true
		}
	}
	return false
}

// orZero is `v or 0`.
func orZero(v any) any {
	if truthy(v) {
		return v
	}
	return 0
}

func positive(v any) bool {
	f, _ := numeric(v)
	return f > 0
}

// cacheAnsweredWhole is true when Loki's results cache held every entry the request asked for.
func cacheAnsweredWhole(stats any) bool {
	o, _ := stats.(*obj)
	if o == nil {
		return false
	}
	var asked []any
	for _, name := range o.Keys {
		sub := o.Map[name]
		if name != "statsResult" && positive(orZero(get(sub, "entriesRequested"))) {
			asked = append(asked, sub)
		}
	}
	if len(asked) == 0 {
		return false
	}
	for _, sub := range asked {
		found, _ := numeric(orZero(get(sub, "entriesFound")))
		requested, _ := numeric(get(sub, "entriesRequested"))
		if found < requested {
			return false
		}
	}
	return true
}

// pointsOf is the point count of a result signature.
func pointsOf(signature any) (int64, bool) {
	s, _ := signature.(string)
	m := sigRe.FindStringSubmatch(s)
	if m == nil {
		return 0, false
	}
	n, err := strconv.ParseInt(m[2], 10, 64)
	return n, err == nil
}

// referenceSkip is why a reference (Loki) run is no reference for the answer, or "".
func referenceSkip(row any) string {
	if cacheAnsweredWhole(get(row, "cache")) {
		return "cache"
	}
	limit := get(row, "ranked_max_points")
	points, ok := pointsOf(get(row, "signature"))
	if limit != nil && ok {
		l, _ := numeric(limit)
		if float64(points) > l {
			return "ranked"
		}
	}
	return ""
}

// sumCache is Loki's cache counters summed over several requests, per sub-cache, or nil.
func sumCache(rows []*obj) any {
	total := newObj()
	for _, r := range rows {
		c, _ := get(r, "cache").(*obj)
		if !truthy(get(r, "cache")) || c == nil {
			continue
		}
		for _, name := range c.Keys {
			acc := setDefault(total, name)
			sub, _ := c.Map[name].(*obj)
			if sub == nil {
				continue
			}
			for _, k := range sub.Keys {
				set(acc, k, add(getOr(acc, k, 0), orZero(sub.Map[k])))
			}
		}
	}
	if len(total.Keys) == 0 {
		return nil
	}
	return total
}

// add is a + b of two numbers: an int when both are.
func add(a, b any) any {
	x, _ := numOf(a)
	y, _ := numOf(b)
	if x.isInt && y.isInt {
		return int(x.i + y.i)
	}
	return x.float() + y.float()
}

// parity compares two result signatures of the same window.
func parity(a, b any, tolerance float64) string {
	if equalTo(a, b) {
		return "same"
	}
	as, _ := a.(string)
	bs, _ := b.(string)
	ma, mb := sigRe.FindStringSubmatch(as), sigRe.FindStringSubmatch(bs)
	// A sample that is not a number is a wrong answer whatever the sums say.
	if notNumbers(a) != notNumbers(b) {
		return "differs"
	}
	// Sum tolerance never excuses missing samples, including ranked answers.
	if ma != nil && mb != nil && ma[1] == mb[1] && ma[2] == mb[2] {
		sa, errA := pyFloat(ma[3])
		sb, errB := pyFloat(mb[3])
		if errA == nil && errB == nil {
			rel := math.Abs(sa-sb) / pyMax(math.Abs(sa), 1e-9)
			if rel <= tolerance {
				return "same series, sum ±" + strconv.FormatFloat(rel*100, 'f', 2, 64) + "%"
			}
		}
	}
	return "differs"
}

// pyFloat is Python's float() of a signature's sum.
func pyFloat(s string) (float64, error) {
	f, err := strconv.ParseFloat(strings.ReplaceAll(s, "_", ""), 64)
	if ne, ok := err.(*strconv.NumError); ok && ne.Err == strconv.ErrRange {
		return f, nil // Python reads an overflow as an infinity and an underflow as zero
	}
	return f, err
}

// pyMax is max(a, b): a unless b is greater (a NaN first stays).
func pyMax(a, b float64) float64 {
	if b > a {
		return b
	}
	return a
}

// referenceFailure is the unavailable whole-request form a stitched answer may stand for, or "".
func referenceFailure(row any) string {
	if _, ok := row.(*obj); !ok {
		return ""
	}
	if equalTo(get(row, "reference_incomplete"), "loki_timeout") && equalTo(get(row, "status"), 200) {
		return "loki_timeout"
	}
	if !equalTo(get(row, "status"), 0) {
		return ""
	}
	sig := get(row, "signature")
	signature := ""
	if truthy(sig) {
		signature = str(sig)
	}
	if strings.Contains(signature, "timed out") {
		return "loki_timeout"
	}
	if signature == "ERR Remote end closed connection without response" {
		return "loki_disconnected"
	}
	return ""
}

// referenceView is a timed-out or disconnected Loki request with a complete stitched answer, read as that answer.
func referenceView(row *obj) *obj {
	stitched, ok := get(row, "stitched").(*obj)
	if !ok || !equalTo(get(stitched, "kind"), stitchedKind) || get(stitched, "complete") != true || referenceFailure(row) == "" {
		return row
	}
	out := &obj{Keys: append([]string(nil), row.Keys...), Map: make(map[string]any, len(row.Map)+7)}
	for k, v := range row.Map {
		out.Map[k] = v
	}
	for _, k := range []string{"status", "answer_proof", "response_bytes", "signature", "cache"} {
		set(out, k, get(stitched, k))
	}
	set(out, "stitched_view", true)
	set(out, "skipped", nil)
	return out
}

// median is reuse.median: per counter the median over the runs (unchanged zeros included), RSS and CPU only where
// measured; nil when no run has a delta.
func median(deltas []any) any {
	var ds []*obj
	for _, d := range deltas {
		if o, ok := d.(*obj); ok {
			ds = append(ds, o)
		} else if d != nil {
			ds = append(ds, newObj())
		}
	}
	if len(ds) == 0 {
		return nil
	}
	var cpu []any
	keySet := map[string]bool{}
	for _, d := range ds {
		if equalTo(get(d, "cpu_samples"), 2) && finiteNonNegative(get(d, "cpu_seconds")) {
			cpu = append(cpu, get(d, "cpu_seconds"))
		}
		for _, k := range d.Keys {
			if k != "cpu_seconds" {
				keySet[k] = true
			}
		}
	}
	out := newObj()
	for _, k := range sortedStrings(keySet) {
		var values []any
		measuredOnly := strings.HasPrefix(k, "rss_") || strings.HasPrefix(k, "cpu_")
		for _, d := range ds {
			if measuredOnly {
				if has(d, k) {
					values = append(values, get(d, k))
				}
			} else {
				values = append(values, getOr(d, k, 0.0))
			}
		}
		set(out, k, round(statMedian(values), 6))
	}
	if len(cpu) > 0 {
		set(out, "cpu_seconds", round(statMedian(cpu), 6))
	}
	samples := false
	for _, d := range ds {
		samples = samples || has(d, "rss_samples") || has(d, "cpu_samples")
	}
	if samples {
		rss := 0
		for _, d := range ds {
			if equalTo(get(d, "rss_samples"), 2) {
				rss++
			}
		}
		set(out, "metric_runs_expected", len(deltas))
		set(out, "rss_runs_measured", rss)
		set(out, "cpu_runs_measured", len(cpu))
	}
	kept := newObj()
	for _, k := range out.Keys {
		v := out.Map[k]
		if !equalTo(v, 0) || strings.HasPrefix(k, "cpu_") || strings.HasPrefix(k, "rss_") {
			set(kept, k, v)
		}
	}
	return kept
}

// finiteNonNegative is type(v) in (int, float) and math.isfinite(v) and v >= 0.
func finiteNonNegative(v any) bool {
	n, ok := numOf(v)
	if !ok {
		return false
	}
	f := n.float()
	return !math.IsNaN(f) && !math.IsInf(f, 0) && f >= 0
}

// statMedian is statistics.median: the middle value, or the mean of the two middle values (a float).
func statMedian(values []any) num {
	v := numsOf(values)
	sort.SliceStable(v, func(i, j int) bool { return v[i].float() < v[j].float() })
	n := len(v)
	if n%2 == 1 {
		return v[n/2]
	}
	a, b := v[n/2-1], v[n/2]
	if a.isInt && b.isInt {
		return num{f: float64(a.i+b.i) / 2}
	}
	return num{f: (a.float() + b.float()) / 2}
}

// timingVerdict compares the candidate's time with the base's beyond the noise and the minimum delta.
func timingVerdict(base, cand any, noise, minDelta float64) string {
	if base == nil || cand == nil {
		return "n/a"
	}
	b, _ := numeric(base)
	c, _ := numeric(cand)
	if c > b*(1+noise) && c-b > minDelta {
		return "slower"
	}
	if c < b/(1+noise) && b-c > minDelta {
		return "faster"
	}
	return "same"
}
