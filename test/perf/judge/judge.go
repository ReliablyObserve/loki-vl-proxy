// Package judge decides how a proxy time compares with Loki's: above 2× Loki, within it, or not comparable; the band
// a pair falls in; the distribution of the bands and its ratchet; and the acceptance bound the registry gives a row.
// It is the Go form of the judging in bench/ab/over2x.py, for every report that is ported from Python. Until that
// file goes, a test holds the two to the same answers on the same inputs, and another holds the numbers below to
// the pull request gate's (bench/ab/gate, a separate module that cannot be imported from here).
package judge

import (
	"encoding/json"
	"fmt"
	"strconv"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry"
)

// The two Loki settings a run is measured against. A line or a list row without a profile was written before the
// profiles existed and is an aligned one.
const (
	Aligned      = "aligned"
	LokiDefaults = "loki-defaults"
)

// Profiles is every profile in the order the reports use.
var Profiles = []string{Aligned, LokiDefaults}

const (
	// Ratio is the owner's hard maximum: a row slower than this many times Loki's time is a defect.
	Ratio = registry.PerfMaxRatio
	// MinGap is the absolute noise floor in seconds: a row this close to Loki is never above its bound.
	MinGap = 0.05
	// Noise is the relative noise of a comparison.
	Noise = 0.25
	// GreenShare is the target: this percentage of the rows of a mode below Loki or within the noise of it.
	GreenShare = 95.0
	// The distribution ratchet: the share below Loki may not fall, and the count above 2× may not rise, beyond both
	// margins (percentage points of the rows compared, and rows).
	ShareNoisePP, ShareNoiseRows = 3.0, 5
	OverNoisePP, OverNoiseRows   = 2.0, 5
)

// Modes is every mode in the order the reports use.
var Modes = registry.PerfModes

// Status is an HTTP status as the harness wrote it; the zero value is none.
type Status struct {
	Text  string
	Given bool
}

// OK is the status of an answered request.
var OK = Status{"200", true}

// Seconds is a measured time that keeps the text it was read with, so a report echoes it unchanged.
type Seconds struct {
	V    float64
	Text json.Number
}

// JSON is the value to write: the number as it was read, or null for no time.
func (s *Seconds) JSON() any {
	if s == nil {
		return nil
	}
	return s.Text
}

// Pair is the two sides of one row in one mode. A side without a time has none.
type Pair struct {
	Proxy, Loki             *Seconds
	ProxyStatus, LokiStatus Status
	// Served: Loki's results cache answered its cold run, so its time is not a computed one.
	Served bool
}

// Verdict is what a pair says about the proxy.
type Verdict string

// The verdicts. LokiFailed is no defect of the proxy.
const (
	Above         Verdict = "above"
	Within        Verdict = "within"
	LokiFailed    Verdict = "loki_failed"
	NotComparable Verdict = "not_comparable"
)

// Comparable: both sides answered, with times that can be held against each other.
func (v Verdict) Comparable() bool { return v == Above || v == Within }

func above(proxy, loki, bound float64) bool {
	return proxy > float64(bound*loki) && proxy-loki > MinGap
}

// Judge holds a pair to a bound (Ratio when nothing tighter applies).
func Judge(p Pair, bound float64) Verdict {
	switch {
	case p.LokiStatus != OK:
		return LokiFailed
	case p.ProxyStatus != OK || p.Served || p.Proxy == nil || p.Loki == nil:
		return NotComparable
	case above(p.Proxy.V, p.Loki.V, bound):
		return Above
	}
	return Within
}

// Band is where a comparable pair sits.
type Band int

// The bands, from best to worst: a move to a higher one is a move for the worse.
const (
	BandBelow   Band = iota // Loki is slower, beyond the noise
	BandClose               // within the noise of Loki's time
	BandBetween             // the proxy is slower beyond the noise, but not above 2×
	BandAbove               // above 2× Loki
)

// Slower: new is slower than old, beyond the relative and the absolute noise.
func Slower(old, new float64) bool {
	return new > float64(old*(1+Noise)) && new-old > MinGap
}

// BandOf is the band of two times.
func BandOf(proxy, loki float64) Band {
	switch {
	case above(proxy, loki, Ratio):
		return BandAbove
	case Slower(loki, proxy):
		return BandBetween
	case Slower(proxy, loki):
		return BandBelow
	}
	return BandClose
}

// Round is Python's round(v, n): the decimal nearest to the exact value, a tie to the even digit.
func Round(v float64, n int) float64 {
	r, _ := strconv.ParseFloat(strconv.FormatFloat(v, 'f', n, 64), 64)
	return r
}

// RatioOf is the proxy's time over Loki's to two decimals; false without both times or with a zero Loki time.
func RatioOf(proxy, loki *Seconds) (float64, bool) {
	if proxy == nil || loki == nil || loki.V == 0 {
		return 0, false
	}
	return Round(proxy.V/loki.V, 2), true
}

// Times is a ratio as text.
func Times(v float64) string {
	if v < 10 {
		return fmt.Sprintf("%.2f×", v)
	}
	return fmt.Sprintf("%.0f×", v)
}

// TimesOf is the ratio of two times as text, a dash when there is none.
func TimesOf(proxy, loki *Seconds) string {
	if v, ok := RatioOf(proxy, loki); ok {
		return Times(v)
	}
	return "—"
}
