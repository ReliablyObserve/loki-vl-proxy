package gate

import (
	"encoding/json"
	"fmt"
	"sort"
)

// MergeInput is the request of the "merge" operation: the findings of the gate (all profiles of a run) and the
// run's summaries (over2x.merge_failing and the ratio table it reads).
type MergeInput struct {
	Findings  []Finding           `json:"findings"`
	Summaries []Summary           `json:"summaries"`
	FirstAsk  map[string][]string `json:"first_ask"`
}

// Merged is one record per shape × range × mode of the failing findings of all profiles.
type Merged struct {
	Set       string             `json:"set"`
	Shape     string             `json:"shape"`
	Range     string             `json:"range"`
	Mode      string             `json:"mode"`
	Kind      string             `json:"kind"`
	Profiles  map[string]Finding `json:"profiles"`
	Locked    *bool              `json:"locked,omitempty"`
	Bound     *Num               `json:"bound,omitempty"`
	LockedBy  []string           `json:"locked_by,omitempty"`
	Ratios    map[string]*Num    `json:"ratios"`
	Confirmed bool               `json:"confirmed"`
}

// ratioTable: (set, shape, range, mode) -> profile -> PR ÷ Loki, or nil where the profile ran but has no
// comparable pair (over2x.ratio_table).
func ratioTable(summaries []Summary, firstAsk map[string][]string) map[key]map[string]*Num {
	in := &Input{FirstAsk: firstAsk}
	out := map[key]map[string]*Num{}
	for i := range summaries {
		sm := &summaries[i]
		for j := range sm.Rows {
			r := &sm.Rows[j]
			pairs, modes := in.summaryPairs(sm, r, sm.Candidate)
			for _, mode := range modes {
				p := pairs[mode]
				k := key{"", sm.Set, r.Shape, r.Range, mode}
				if out[k] == nil {
					out[k] = map[string]*Num{}
				}
				if st := judge(p, Ratio); st == "above" || st == "within" {
					out[k][profileOf(sm)] = ratio(p.Proxy, p.Loki)
				} else {
					out[k][profileOf(sm)] = nil
				}
			}
		}
	}
	return out
}

// MergeFailing: the new and worsened findings of all profiles as one record per shape × range × mode, the
// record's kind the worse of the profiles' (worsened before new), in the findings' order (over2x.merge_failing).
func MergeFailing(in *MergeInput) []Merged {
	ratios := ratioTable(in.Summaries, in.FirstAsk)
	var order []key
	merged := map[key]*Merged{}
	for _, f := range in.Findings {
		if f.Kind != "new" && f.Kind != "worsened" {
			continue
		}
		k := key{"", f.Set, f.Shape, f.Range, f.Mode}
		m := merged[k]
		if m == nil {
			m = &Merged{Set: f.Set, Shape: f.Shape, Range: f.Range, Mode: f.Mode, Kind: f.Kind, Profiles: map[string]Finding{}}
			merged[k] = m
			order = append(order, k)
		}
		m.Profiles[f.Profile] = f
		if f.Kind == "worsened" {
			m.Kind = "worsened"
		}
		if f.Locked != nil && *f.Locked {
			t := true
			m.Locked = &t
			if m.Bound == nil || (f.Bound != nil && f.Bound.V < m.Bound.V) {
				m.Bound = f.Bound
			}
			seen := map[string]bool{}
			var all []string
			for _, id := range append(append([]string{}, m.LockedBy...), f.LockedBy...) {
				if !seen[id] {
					seen[id] = true
					all = append(all, id)
				}
			}
			sort.Strings(all)
			m.LockedBy = all
		}
	}
	out := make([]Merged, 0, len(order))
	for _, k := range order {
		m := merged[k]
		m.Ratios = ratios[k]
		if m.Ratios == nil {
			m.Ratios = map[string]*Num{}
		}
		for _, f := range m.Profiles {
			if f.Confirmed {
				m.Confirmed = true
			}
		}
		out = append(out, *m)
	}
	return out
}

// ColdInput is the request of the "cold_vs_base" operation.
type ColdInput struct {
	Summary  Summary     `json:"summary"`
	Noise    float64     `json:"noise"`
	MinDelta float64     `json:"min_delta"`
	Held     [][2]string `json:"held"` // (set, shape) whose cold is held to the base build's
}

// ColdFinding is a cold row slower than the base build's beyond noise.
type ColdFinding struct {
	Profile   string `json:"profile"`
	Set       string `json:"set"`
	Shape     string `json:"shape"`
	Range     string `json:"range"`
	Mode      string `json:"mode"`
	BaseS     *Num   `json:"base_s"`
	ProxyS    *Num   `json:"proxy_s"`
	Kind      string `json:"kind"`
	Resampled bool   `json:"resampled"`
}

// ColdVsBase: the rows of a summary whose shape holds its cold to the base build's and whose PR cold is slower
// than the base's beyond noise; both builds answered 200 and are like for like with the summary's profile
// (over2x.cold_vs_base).
func ColdVsBase(in *ColdInput) []ColdFinding {
	sm := &in.Summary
	b, c := sm.Baseline, sm.Candidate
	out := []ColdFinding{}
	if !(likeForLike(sm, b) && likeForLike(sm, c)) {
		return out
	}
	held := map[[2]string]bool{}
	for _, h := range in.Held {
		held[h] = true
	}
	for i := range sm.Rows {
		r := &sm.Rows[i]
		if !held[[2]string{sm.Set, r.Shape}] || r.Status[b] != "200" || r.Status[c] != "200" {
			continue
		}
		if slower(r.Cold[b], r.Cold[c], in.Noise, in.MinDelta) {
			_, resampled := r.ColdSamples[b]
			out = append(out, ColdFinding{Profile: profileOf(sm), Set: sm.Set, Shape: r.Shape, Range: r.Range,
				Mode: "cold", BaseS: r.Cold[b], ProxyS: r.Cold[c], Kind: "cold_slower_than_base", Resampled: resampled})
		}
	}
	return out
}

// Handle answers one request line of the gate2x process: {"op":"merge"|"cold_vs_base"|"reread_verdict"|"reread_replaces", ...}, or a gate.Input
// (no op) for the gate itself. The answer is one JSON value.
func Handle(line []byte) ([]byte, error) {
	var env struct {
		Op string `json:"op"`
	}
	if err := json.Unmarshal(line, &env); err != nil {
		return nil, err
	}
	switch env.Op {
	case "":
		var in Input
		if err := json.Unmarshal(line, &in); err != nil {
			return nil, err
		}
		return json.Marshal(Gate(&in))
	case "merge":
		var in MergeInput
		if err := json.Unmarshal(line, &in); err != nil {
			return nil, err
		}
		return json.Marshal(MergeFailing(&in))
	case "reread_verdict":
		var in VerdictInput
		if err := json.Unmarshal(line, &in); err != nil {
			return nil, err
		}
		return json.Marshal(RereadVerdict(&in))
	case "reread_replaces":
		var in ReplaceInput
		if err := json.Unmarshal(line, &in); err != nil {
			return nil, err
		}
		return json.Marshal(ReadAgainReplaces(in.FirstDigest, in.Evidence))
	case "cold_vs_base":
		var in ColdInput
		if err := json.Unmarshal(line, &in); err != nil {
			return nil, err
		}
		return json.Marshal(ColdVsBase(&in))
	}
	return nil, fmt.Errorf("unknown op %q", env.Op)
}
