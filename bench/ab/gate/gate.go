// Package gate is the decision core of the perf-smoke "above 2x Loki" gate: it classifies the rows of one
// pr_smoke summary against the base build, the committed above-2x list and the registry's locked bounds.
//
// It is the port of over2x.gate (bench/ab/over2x.py) and its helpers; the Python side is a thin adapter that
// feeds it JSON (bench/cmd/gate2x). With OverBase empty, Gate returns exactly what the Python function
// returned (replayed on recorded summaries, see gate_test.go and bench/ab/tests/test_gate_go.py); OverBase
// adds the over-base rule below.
package gate

import (
	"math"
	"reflect"
	"strconv"
	"strings"
)

const (
	// Ratio is the hard defect line: PR time above this multiple of Loki's.
	Ratio = 2.0
	// MinGap is the absolute noise floor of the above-2x definition (seconds).
	MinGap = 0.05
	// LegacyProfile is the profile of summaries written before the profiles existed.
	LegacyProfile = "aligned"
)

// The over-base rule (owner decision 49A/B, 2026-12-24). A cold or warm row fails when the PR answers 200
// above Ratio x Loki (relative, no MinGap floor) and is also clearly slower than the base build of the same
// run. Two variants:
//
//	VariantA: PR > 2 x base.
//	VariantB: PR slower than base beyond the relative noise (-noise, 30%) and by at least OverBaseMinDelta.
//
// Both need the PR time to reach OverBaseMinAbs: that is the guard against 1-3 ms jitter (a 1 -> 3 ms row is
// "3x slower" and meaningless; at PR >= 10 ms the 10 ms delta of B, or PR > 2 x base of A, leaves a real
// difference). Replayed on the recorded runs, B also stops rows that show in only one of the two Loki profiles of
// the same run (1.3-1.9x base: run noise), so a finding is never failed on its first measurement: the shape is
// re-measured (pr_smoke.confirm) and the gate runs again on the re-measured row. The refresh pass has no
// re-measure, so the rule does not judge refresh rows.
const (
	VariantA = "A"
	VariantB = "B"
	// OverBaseVariant is the variant a gate run uses unless the caller names another (owner: B).
	OverBaseVariant = VariantB
	// OverBaseMinAbs is the smallest PR time (seconds) the over-base rule judges.
	OverBaseMinAbs = 0.010
	// OverBaseMinDelta is variant B's absolute slowdown against base (seconds).
	OverBaseMinDelta = 0.010
	// OverBaseFactor is variant A's multiple of the base time.
	OverBaseFactor = 2.0
)

// OverBasePending is the kind of an over-base finding on a first measurement: it asks for the re-measure and fails
// nothing.
const OverBasePending = "over_base_pending"

// OverBaseNote is the note of a finding the over-base rule raised.
const OverBaseNote = "above 2× Loki and slower than the base build beyond noise (no 50 ms floor)"

// Row is one report.py row of a pr_smoke summary (only the fields the gate reads).
type Row struct {
	Shape           string            `json:"shape"`
	Range           string            `json:"range"`
	Cold            map[string]*Num   `json:"cold"`
	P50             map[string]*Num   `json:"p50"`
	Refresh         map[string]*Num   `json:"refresh"`
	Status          map[string]string `json:"status"`
	RefreshStatus   map[string]string `json:"refresh_status"`
	ColdCacheServed []string          `json:"cold_cache_served"`
	Stale           []string          `json:"stale"`
	Confirmed       bool              `json:"confirmed"`
	ColdSamples     map[string]any    `json:"cold_samples"`
}

// Summary is a pr_smoke summary (or a daily one).
type Summary struct {
	Set            string         `json:"set"`
	Profile        string         `json:"profile"`
	Baseline       string         `json:"baseline"`
	Candidate      string         `json:"candidate"`
	Reference      string         `json:"reference"`
	Timing         string         `json:"timing"`
	NotLikeForLike []string       `json:"not_like_for_like"`
	ProxyAlign     map[string]any `json:"proxy_align"`
	Rows           []Row          `json:"rows"`
}

// Listed is one entry of the committed above-2x list (only the key and ratio are read).
type Listed struct {
	Profile string `json:"profile"`
	Set     string `json:"set"`
	Shape   string `json:"shape"`
	Range   string `json:"range"`
	Mode    string `json:"mode"`
	Ratio   Num    `json:"ratio"`
}

// Block is a registry perf: block.
type Block struct {
	Modes    []string `json:"modes"`
	Locked   bool     `json:"locked"`
	MaxRatio float64  `json:"max_ratio"`
}

// Cover is the registry ids a (set, shape) covers.
type Cover struct {
	Set   string   `json:"set"`
	Shape string   `json:"shape"`
	IDs   []string `json:"ids"`
}

// Bounds are the locked rows' bounds at the base; nil locks nothing.
type Bounds struct {
	Blocks map[string]Block `json:"blocks"`
	Covers []Cover          `json:"covers"`
}

// Input is everything one gate call reads.
type Input struct {
	Summary  Summary             `json:"summary"`
	Others   []Summary           `json:"others"`
	Baseline []Listed            `json:"baseline"`
	Bounds   *Bounds             `json:"bounds"`
	FirstAsk map[string][]string `json:"first_ask"` // shape -> ranges held to an absolute bound
	Noise    float64             `json:"noise"`
	MinDelta float64             `json:"min_delta"`
	// OverBase turns the over-base rule on: "" (off, the legacy gate), VariantA or VariantB.
	OverBase string `json:"over_base"`
	// Final marks the run's closing judgement (the merged comment and verdict, after pr_smoke's re-measure): an
	// over-base finding that is still a first measurement then fails as unconfirmed instead of passing.
	Final bool `json:"final,omitempty"`
	// NoResample lists the (set, shape) pairs whose cold the harness cannot re-sample (a historical window: the
	// spare region of fresh windows is not under it). No re-measure can ever repeat their cold finding, so the
	// over-base rule does not judge their cold mode (their warm mode is re-measured by the confirm pass).
	NoResample [][2]string `json:"no_resample,omitempty"`
}

// Pair is (target seconds, Loki seconds, target status, Loki status, Loki's cache answered the cold run).
type Pair struct {
	Proxy, Loki        *Num
	Status, LokiStatus string
	Served             bool
}

// BaseVia is the base-versus-PR evidence another profile held for a row.
type BaseVia struct {
	Profile string `json:"profile"`
	BaseS   *Num   `json:"base_s"`
	PRS     *Num   `json:"pr_s"`
	Ratio   *Num   `json:"ratio"`
}

// Finding is one row of the gate's output.
type Finding struct {
	Profile       string   `json:"profile"`
	Set           string   `json:"set"`
	Shape         string   `json:"shape"`
	Range         string   `json:"range"`
	Mode          string   `json:"mode"`
	ProxyS        *Num     `json:"proxy_s"`
	LokiS         *Num     `json:"loki_s"`
	Ratio         *Num     `json:"ratio"`
	BaseRatio     *Num     `json:"base_ratio"`
	BaselineRatio *Num     `json:"baseline_ratio"`
	BaseS         *Num     `json:"base_s"`
	Confirmed     bool     `json:"confirmed"`
	Locked        *bool    `json:"locked,omitempty"`
	Bound         *Num     `json:"bound,omitempty"`
	LockedBy      []string `json:"locked_by,omitempty"`
	Kind          string   `json:"kind"`
	Note          *string  `json:"note,omitempty"`
	BaseVia       *BaseVia `json:"base_via,omitempty"`
	// Unconfirmed: an over-base finding that fails because the closing judgement (Input.Final) found it on a
	// first measurement only: the re-measure that should have repeated it did not run for it.
	Unconfirmed bool `json:"unconfirmed,omitempty"`
}

// Num is a JSON number that keeps its text: a time the gate echoes (proxy_s) is written back as it was read, so
// 1 stays 1 and 1.0 stays 1.0, as the Python gate echoed the value it was given.
type Num struct {
	V   float64
	raw string
}

// UnmarshalJSON reads a number and keeps its text.
func (n *Num) UnmarshalJSON(b []byte) error {
	v, err := strconv.ParseFloat(string(b), 64)
	if err != nil {
		return err
	}
	n.V, n.raw = v, string(b)
	return nil
}

// MarshalJSON writes the kept text, or a computed value as a float (an integral one with ".0").
func (n Num) MarshalJSON() ([]byte, error) {
	if n.raw != "" {
		return []byte(n.raw), nil
	}
	// Python's repr: positional between 1e-4 and 1e16, shortest digits, an integral value with ".0".
	var t string
	if av := math.Abs(n.V); av != 0 && (av < 1e-4 || av >= 1e16) {
		t = strconv.FormatFloat(n.V, 'e', -1, 64)
	} else {
		t = strconv.FormatFloat(n.V, 'f', -1, 64)
		if !strings.Contains(t, ".") {
			t += ".0"
		}
	}
	return []byte(t), nil
}

func f(v float64) *Num   { return &Num{V: v} }
func s(v string) *string { return &v }

// ratio is round(proxy/loki, 2), nil without a time or with a zero Loki time.
func ratio(proxy, loki *Num) *Num {
	if proxy == nil || loki == nil || loki.V == 0 {
		return nil
	}
	// Correctly rounded to two decimals of the exact quotient, as Python's round(x, 2).
	r, _ := strconv.ParseFloat(strconv.FormatFloat(proxy.V/loki.V, 'f', 2, 64), 64)
	return f(r)
}

func profileOf(sm *Summary) string {
	if sm.Profile == "" {
		return LegacyProfile
	}
	return sm.Profile
}

func contains(l []string, v string) bool {
	for _, x := range l {
		if x == v {
			return true
		}
	}
	return false
}

func likeForLike(sm *Summary, target string) bool { return !contains(sm.NotLikeForLike, target) }

func coldServed(r *Row, ref string) bool {
	return contains(r.ColdCacheServed, ref) || contains(r.Stale, ref)
}

func (in *Input) firstAsk(shape, rng string) bool { return contains(in.FirstAsk[shape], rng) }

// above: the proxy's time is above bound x Loki's beyond the absolute noise floor.
func above(proxy, loki *Num, bound float64) bool {
	return proxy != nil && loki != nil && proxy.V > bound*loki.V && proxy.V-loki.V > MinGap
}

// judge returns "above", "within", "loki_failed" or "not_comparable".
func judge(p Pair, bound float64) string {
	if p.LokiStatus != "200" {
		return "loki_failed"
	}
	if p.Status != "200" || p.Served || p.Proxy == nil || p.Loki == nil {
		return "not_comparable"
	}
	if above(p.Proxy, p.Loki, bound) {
		return "above"
	}
	return "within"
}

func slower(old, new *Num, noise, minDelta float64) bool {
	return old != nil && new != nil && new.V > old.V*(1+noise) && new.V-old.V > minDelta
}

// band is "below", "close", "between" or "above" (over2x.band).
func band(proxy, loki *Num, noise, minDelta float64) string {
	if above(proxy, loki, Ratio) {
		return "above"
	}
	if proxy.V > loki.V*(1+noise) && proxy.V-loki.V > minDelta {
		return "between"
	}
	if loki.V > proxy.V*(1+noise) && loki.V-proxy.V > minDelta {
		return "below"
	}
	return "close"
}

// summaryPairs: mode -> pair for the target, and the modes in order (over2x.summary_pairs).
func (in *Input) summaryPairs(sm *Summary, r *Row, target string) (map[string]Pair, []string) {
	ref := sm.Reference
	served := coldServed(r, ref)
	mine := likeForLike(sm, target)
	t := func(m map[string]*Num) *Num {
		if !mine {
			return nil
		}
		return m[target]
	}
	ts := func(m map[string]string) string {
		if !mine {
			return ""
		}
		return m[target]
	}
	out := map[string]Pair{}
	modes := []string{}
	if !in.firstAsk(r.Shape, r.Range) {
		out["cold"] = Pair{t(r.Cold), r.Cold[ref], ts(r.Status), r.Status[ref], served}
		modes = append(modes, "cold")
	}
	if sm.Timing != "cold" {
		out["warm"] = Pair{t(r.P50), r.P50[ref], ts(r.Status), r.Status[ref], false}
		modes = append(modes, "warm")
	}
	if len(r.Refresh) > 0 {
		out["refresh"] = Pair{t(r.Refresh), r.Refresh[ref], ts(r.RefreshStatus), r.RefreshStatus[ref], false}
		modes = append(modes, "refresh")
	}
	return out, modes
}

type bound struct {
	locked   bool
	maxRatio float64
	lockedBy []string
}

func (in *Input) boundFor(set, shape, mode string) bound {
	out := bound{maxRatio: Ratio}
	if in.Bounds == nil {
		return out
	}
	for _, c := range in.Bounds.Covers {
		if c.Set != set || c.Shape != shape {
			continue
		}
		for _, id := range c.IDs {
			b, ok := in.Bounds.Blocks[id]
			if !ok || !contains(b.Modes, mode) {
				continue
			}
			if b.Locked {
				out.lockedBy = append(out.lockedBy, id)
				out.maxRatio = math.Min(out.maxRatio, b.MaxRatio)
			}
		}
	}
	out.locked = len(out.lockedBy) > 0
	return out
}

type viaResult struct {
	base, pr Pair
	profile  string
}

func (in *Input) baseElsewhere(sm *Summary, r *Row, mode string) *viaResult {
	b, c := sm.Baseline, sm.Candidate
	for i := range in.Others {
		o := &in.Others[i]
		if o.Set != sm.Set || profileOf(o) == profileOf(sm) {
			continue
		}
		if o.Baseline != b || o.Candidate != c || !(likeForLike(o, b) && likeForLike(o, c)) {
			continue
		}
		if !reflect.DeepEqual(o.ProxyAlign[c], sm.ProxyAlign[c]) {
			continue
		}
		var orow *Row
		for j := range o.Rows {
			if o.Rows[j].Shape == r.Shape && o.Rows[j].Range == r.Range {
				orow = &o.Rows[j]
				break
			}
		}
		if orow == nil {
			continue
		}
		bp, _ := in.summaryPairs(o, orow, b)
		cp, _ := in.summaryPairs(o, orow, sm.Candidate)
		ob, okb := bp[mode]
		op, okp := cp[mode]
		if okb && okp && ob.Proxy != nil && op.Proxy != nil && ob.Status == "200" && op.Status == "200" {
			return &viaResult{ob, op, profileOf(o)}
		}
	}
	return nil
}

type key struct{ profile, set, shape, rng, mode string }

func keyOf(l Listed) key {
	p := l.Profile
	if p == "" {
		p = LegacyProfile
	}
	return key{p, l.Set, l.Shape, l.Range, l.Mode}
}

// Gate classifies every comparable row of in.Summary (over2x.gate), in the summary's row and mode order.
func Gate(in *Input) []Finding {
	sm := &in.Summary
	listedBy := map[key]Listed{}
	for _, l := range in.Baseline {
		listedBy[keyOf(l)] = l
	}
	b, c := sm.Baseline, sm.Candidate
	out := []Finding{}
	for ri := range sm.Rows {
		r := &sm.Rows[ri]
		bases, _ := in.summaryPairs(sm, r, b)
		prs, modes := in.summaryPairs(sm, r, c)
		for _, mode := range modes {
			pr := prs[mode]
			k := key{profileOf(sm), sm.Set, r.Shape, r.Range, mode}
			bd := in.boundFor(k.set, k.shape, mode)
			limit := Ratio
			if bd.locked {
				limit = bd.maxRatio
			}
			state := judge(pr, limit)
			listed, isListed := listedBy[k]
			base := bases[mode] // zero Pair when the base has no such mode
			baseState := judge(base, limit)
			var baseRatio *Num
			if baseState == "above" || baseState == "within" {
				baseRatio = ratio(base.Proxy, base.Loki)
			}
			var listedRatio *Num
			if isListed {
				listedRatio = &Num{V: listed.Ratio.V, raw: listed.Ratio.raw}
			}
			found := Finding{Profile: k.profile, Set: k.set, Shape: k.shape, Range: k.rng, Mode: k.mode,
				ProxyS: pr.Proxy, LokiS: pr.Loki, Ratio: ratio(pr.Proxy, pr.Loki), BaseRatio: baseRatio,
				BaselineRatio: listedRatio, BaseS: base.Proxy, Confirmed: r.Confirmed}
			if bd.locked {
				t := true
				found.Locked, found.Bound, found.LockedBy = &t, f(limit), bd.lockedBy
			}
			withKind := func(fd Finding, kind, note string, hasNote bool) Finding {
				fd.Kind = kind
				if hasNote {
					fd.Note = s(note)
				}
				return fd
			}
			if baseRatio != nil && (state == "above" || state == "within") &&
				band(base.Proxy, base.Loki, in.Noise, in.MinDelta) == "below" {
				if bp := band(pr.Proxy, pr.Loki, in.Noise, in.MinDelta); bp == "between" || bp == "above" {
					out = append(out, withKind(found, "lost_below", "", false))
				}
			}
			if state == "loki_failed" && pr.Status == "200" {
				out = append(out, withKind(found, "loki_failed", "", false))
			}
			if state == "within" && isListed {
				out = append(out, withKind(found, "cleared", "", false))
			}
			if state != "above" {
				if fd, ok := in.overBase(sm, r, mode, found, pr, base); ok {
					out = append(out, fd)
				}
				continue
			}
			if !likeForLike(sm, b) {
				fd, kind, note := in.unlikeBaseKind(sm, r, mode, found, pr, listed, isListed, limit)
				out = append(out, withKind(fd, kind, note, true))
				continue
			}
			worseThanBase := baseRatio != nil && slower(base.Proxy, pr.Proxy, in.Noise, in.MinDelta)
			var kind, note string
			switch {
			case baseState == "above" && !worseThanBase:
				kind, note = "known", "as slow on base"
			case isListed:
				if worseThanBase && slower(f(listed.Ratio.V*pr.Loki.V), pr.Proxy, in.Noise, in.MinDelta) {
					kind, note = "worsened", "listed"
				} else {
					kind, note = "known", "listed"
				}
			case baseState == "above":
				kind, note = "worsened", "above 2× on base too"
			case baseRatio != nil && !worseThanBase:
				kind, note = "known", "within noise of base"
			default:
				kind, note = "new", ""
			}
			fd := withKind(found, kind, note, true)
			if kind != "new" && kind != "worsened" {
				if o, ok := in.overBase(sm, r, mode, found, pr, base); ok {
					fd = o
				}
			}
			out = append(out, fd)
		}
	}
	return out
}

func (in *Input) unlikeBaseKind(sm *Summary, r *Row, mode string, found Finding, pr Pair, listed Listed,
	isListed bool, limit float64) (Finding, string, string) {
	via := in.baseElsewhere(sm, r, mode)
	if via == nil {
		if isListed {
			return found, "known", "listed"
		}
		return found, "first_measurement", "first measurement: the base build did not run this profile's setting and " +
			"the other profile has no comparable base"
	}
	ob, op := via.base, via.pr
	baseState := judge(ob, limit)
	baseAbove := baseState == "above"
	var vr *Num
	if baseState == "above" || baseState == "within" {
		vr = ratio(ob.Proxy, ob.Loki)
	}
	found.BaseVia = &BaseVia{Profile: via.profile, BaseS: ob.Proxy, PRS: op.Proxy, Ratio: vr}
	if slower(ob.Proxy, op.Proxy, in.Noise, in.MinDelta) {
		if isListed {
			if slower(f(listed.Ratio.V*pr.Loki.V), pr.Proxy, in.Noise, in.MinDelta) {
				return found, "worsened", "slower than the base build in " + via.profile
			}
			return found, "known", "listed"
		}
		kind := "new"
		if baseAbove {
			kind = "worsened"
		}
		return found, kind, "slower than the base build in " + via.profile + " (base not like-for-like here)"
	}
	if baseAbove {
		return found, "known", "as slow on base in " + via.profile + " (base not like-for-like here)"
	}
	return found, "known", "proxy time within noise of base in " + via.profile + " (base not like-for-like here)"
}

// overBase returns the finding of the over-base rule ("worsened", or "over_base_pending" on a first measurement)
// for a cold or warm row, when it applies: Loki
// and the PR answered 200 (and Loki's cache did not answer a cold run), the base build of this profile is
// like-for-like and answered 200 in the same run, the PR is above Ratio x Loki without the MinGap floor (locked rows are judged by the rest of the gate at their
// own bound),
// reaches OverBaseMinAbs, and is slower than the base by the variant's test. A refresh row is never judged (the
// confirmation pass has no refresh run).
func (in *Input) overBase(sm *Summary, r *Row, mode string, found Finding, pr, base Pair) (Finding, bool) {
	if in.OverBase == "" || mode == "refresh" || !likeForLike(sm, sm.Baseline) {
		return found, false
	}
	if mode == "cold" {
		for _, ns := range in.NoResample {
			if ns[0] == sm.Set && ns[1] == r.Shape {
				return found, false
			}
		}
	}
	if pr.LokiStatus != "200" || pr.Status != "200" || pr.Served || pr.Proxy == nil || pr.Loki == nil ||
		base.Proxy == nil || base.Status != "200" {
		return found, false
	}
	p, l, bs := pr.Proxy.V, pr.Loki.V, base.Proxy.V
	if p <= Ratio*l || p < OverBaseMinAbs {
		return found, false
	}
	switch in.OverBase {
	case VariantA:
		if !(p > OverBaseFactor*bs) {
			return found, false
		}
	case VariantB:
		if !(p > bs*(1+in.Noise) && p-bs >= OverBaseMinDelta) {
			return found, false
		}
	default:
		return found, false
	}
	// A finding fails only on a measurement that was repeated: a warm row the confirm pass replaced, a cold row
	// whose flushed samples were taken. Before that it is "over_base_pending": it makes pr_smoke re-measure the
	// shape and fails nothing until the closing judgement (Input.Final): a finding still pending then fails as
	// unconfirmed, so a missing re-measure never lets it pass silently.
	found.Kind = OverBasePending
	if (mode == "warm" && r.Confirmed) || (mode == "cold" && len(r.ColdSamples) > 0) {
		found.Kind = "worsened"
	}
	found.Note = s(OverBaseNote)
	if found.Kind == OverBasePending && in.Final {
		found.Kind = "worsened"
		found.Unconfirmed = true
		found.Note = s(OverBaseNote + "; not re-measured, so not confirmed")
	}
	return found, true
}
