package gate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strconv"
)

// The second Loki read of the perf smoke's original-window proof.
//
// A Loki range read of a window it has just been written to can answer from ingesters and chunks that are still
// settling: it processes fewer lines than it does a moment later, and its early buckets come out lower than every
// build's (perf-smoke run 52132281673, control / detected_level volume / 24h: 4,893,067 lines and 4,124 points on the
// first read, 6,886,505 lines and 5,764 points on the second, which equals both builds). A shape with
// "reference_reread" (the unwrap-gate set) judges its builds against the second read whenever they differ from the
// first. Any other shape keeps the first read's verdict unless Loki's own statistics prove the first read incomplete;
// ReadAgainReplaces decides that, and fails closed: the second read is used only when every condition holds, and
// the builds are then still held to it point by point (perf_matrix.apply_reference_reread), so a proxy that differs
// from Loki's settled answer stays red.

// Reread is the retained evidence of a Loki reference read a second time (perf_matrix.lower_reference_reread).
type Reread struct {
	Points      int             `json:"points"`
	FirstStats  json.RawMessage `json:"first_stats"`
	RereadStats json.RawMessage `json:"reread_stats"`
	Second      struct {
		Status     *int   `json:"status"`
		Complete   *bool  `json:"complete"`
		BodySHA256 string `json:"body_sha256"`
	} `json:"reread"`
	EqualsBuilds *bool `json:"reread_equals_builds_at_points"`
	LowerPoints  *int  `json:"reread_lower_points"`
}

// Replacement is the answer of ReadAgainReplaces.
type Replacement struct {
	Replace bool   `json:"replace"`
	Reason  string `json:"reason"`
}

// linesProcessed is the summary.totalLinesProcessed of Loki's own statistics, or false when the statistics do not
// carry it as a whole non-negative number.
func linesProcessed(stats json.RawMessage) (int64, bool) {
	if len(stats) == 0 {
		return 0, false
	}
	var s struct {
		Summary struct {
			Lines json.RawMessage `json:"totalLinesProcessed"`
		} `json:"summary"`
	}
	if err := json.Unmarshal(stats, &s); err != nil {
		return 0, false
	}
	// A whole non-negative number as written: a quoted one, a fraction or an exponent is not a line count.
	n, err := strconv.ParseInt(string(bytes.TrimSpace(s.Summary.Lines)), 10, 64)
	return n, err == nil && n >= 0
}

// ReadAgainReplaces says whether Loki's second read replaces its first as the reference of a row. It does only when
// all of these hold: the first read left points lower than every build; the second is a complete 200 with other
// bytes; Loki's statistics show the first read processed fewer lines than the second; the second equals both builds
// at every point where the first was lower, and leaves no point lower than them. Anything else (no statistics, equal
// or more lines on the first read, a second read that still differs from the builds) keeps the first read.
func ReadAgainReplaces(firstDigest string, ev *Reread) Replacement {
	no := func(why string) Replacement { return Replacement{Reason: why} }
	switch {
	case ev == nil:
		return no("no second read")
	case ev.Points <= 0:
		return no("the first read left no point lower than the builds")
	case ev.Second.Status == nil || *ev.Second.Status != 200 || ev.Second.Complete == nil || !*ev.Second.Complete:
		return no("the second read is not a complete 200")
	case ev.Second.BodySHA256 == "" || ev.Second.BodySHA256 == firstDigest:
		return no("the second read is not another answer")
	}
	first, ok := linesProcessed(ev.FirstStats)
	if !ok {
		return no("the first read carries no line count")
	}
	second, ok := linesProcessed(ev.RereadStats)
	if !ok {
		return no("the second read carries no line count")
	}
	switch {
	case first >= second:
		return no(fmt.Sprintf("the first read did not process fewer lines (%d against %d)", first, second))
	case ev.EqualsBuilds == nil || !*ev.EqualsBuilds:
		return no("the second read differs from the builds where the first was lower")
	case ev.LowerPoints == nil || *ev.LowerPoints != 0:
		return no("the second read is still lower than the builds")
	}
	return Replacement{Replace: true, Reason: fmt.Sprintf("the first read processed %d lines, the second %d, and it equals both builds", first, second)}
}

// VerdictInput is the input of the verdict of one build against two Loki reads (perf_matrix.reread_verdict).
// A digest of nil is a missing one; a facets value of null (or absent) is no comparison.
type VerdictInput struct {
	FirstDigest *string         `json:"first_digest"`
	AgainDigest *string         `json:"again_digest"`
	FirstFacets json.RawMessage `json:"first_facets"`
	AgainFacets json.RawMessage `json:"again_facets"`
}

// Verdict is its answer: the state and the facets the build is held to (raw JSON, as given).
type Verdict struct {
	State  string          `json:"state"`
	Facets json.RawMessage `json:"facets"`
}

func isNull(raw json.RawMessage) bool {
	t := bytes.TrimSpace(raw)
	return len(t) == 0 || string(t) == "null"
}

// noFacets is Python's `not facets` for what a facet list can be: null, an empty list, an empty object.
func noFacets(raw json.RawMessage) bool {
	switch string(bytes.TrimSpace(raw)) {
	case "", "null", "[]", "{}", `""`, "0", "false":
		return true
	}
	return false
}

// RereadVerdict is the port of perf_matrix.reread_verdict. state: "stable" (the two reads are the same bytes),
// "matches-first", "matches-reread", "differs" (equals neither read) or "unavailable" (no second read).
func RereadVerdict(in *VerdictInput) Verdict {
	if isNull(in.AgainFacets) || in.AgainDigest == nil {
		return Verdict{"unavailable", in.FirstFacets}
	}
	if in.FirstDigest != nil && *in.FirstDigest == *in.AgainDigest {
		return Verdict{"stable", in.FirstFacets}
	}
	if noFacets(in.FirstFacets) {
		return Verdict{"matches-first", in.FirstFacets}
	}
	if noFacets(in.AgainFacets) {
		return Verdict{"matches-reread", in.AgainFacets}
	}
	return Verdict{"differs", in.FirstFacets}
}

// ReplaceInput is the input of the op "reread_replaces".
type ReplaceInput struct {
	FirstDigest string  `json:"first_digest"`
	Evidence    *Reread `json:"evidence"`
}
