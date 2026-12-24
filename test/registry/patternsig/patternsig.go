// Package patternsig is the fingerprint the A/B harness takes of a /loki/api/v1/patterns answer, and the edge of
// Loki's pattern retention that the comparison leaves out.
//
// Loki's pattern ingester keeps each cluster's 10 s samples in chunks that start at the cluster's first sample and
// hold the samples less than max_chunk_age after it, and its flush tick drops a chunk whole once its last sample is
// older than retain_for. A chunk that starts before the end of the range minus retain_for can therefore be kept or
// dropped depending on when each tick ran against the pushes that fed it, which the lines held by the other backend
// do not record: what Loki answers there follows its own push timeline. A chunk that starts later is never dropped.
// The samples before the edge are left out of the fingerprint of both sides; from it on the answers are compared.
// Loki answers only a pattern with at least MinLines lines over what it holds, so a pattern whose lines after the
// edge are fewer than that may be in one answer and not in the other (the lines before the edge decide it, and they
// follow the push timeline): such a pattern is left out of both when the edge is cut. One with MinLines lines after
// the edge is in both answers.
package patternsig

import (
	"encoding/json"
	"fmt"
	"time"
)

// Loki's defaults of pattern_ingester: the A/B stack's Loki runs with them.
const (
	LokiRetainFor   = 3 * time.Hour
	LokiMaxChunkAge = time.Hour
	// MinLines is the fewest lines a pattern holds over the range for Loki to answer it.
	MinLines = 30
)

// EdgeCut is the first second (unix seconds) that is compared in an answer ending at endSec: the end of the range
// minus the retention, plus the chunk age a chunk that started before it can reach past it, plus one step (the
// first step holds samples of the steps before it).
func EdgeCut(endSec int64, retain, chunkAge time.Duration, stepSec int64) int64 {
	return endSec - int64(retain/time.Second) + int64(chunkAge/time.Second) + stepSec
}

type entry struct {
	Samples [][]json.RawMessage `json:"samples"`
}

// Fingerprint is "patterns lines=<lines> steps=<distinct sample times>" over the answer's samples at or after
// cutSec (0 keeps every sample), the fingerprint the harness has always taken of an answer without a cut. data is
// the body's "data" list.
func Fingerprint(data []byte, cutSec int64) (string, error) {
	var rows []entry
	if err := json.Unmarshal(data, &rows); err != nil {
		return "", err
	}
	var lines int64
	steps := map[string]struct{}{}
	for _, row := range rows {
		var rowLines int64
		rowSteps := map[string]struct{}{}
		for _, s := range row.Samples {
			if len(s) == 0 {
				continue
			}
			var at float64
			if err := json.Unmarshal(s[0], &at); err != nil {
				return "", fmt.Errorf("sample time: %w", err)
			}
			if int64(at) < cutSec {
				continue
			}
			rowSteps[string(s[0])] = struct{}{}
			if len(s) > 1 {
				var n json.Number
				if err := json.Unmarshal(s[1], &n); err != nil {
					// Loki writes a count as a number, the proxy may write it as a string.
					var str string
					if json.Unmarshal(s[1], &str) != nil {
						return "", fmt.Errorf("sample count: %w", err)
					}
					n = json.Number(str)
				}
				v, err := n.Int64()
				if err != nil {
					f, ferr := n.Float64()
					if ferr != nil {
						return "", fmt.Errorf("sample count %q", n)
					}
					v = int64(f)
				}
				rowLines += v
			}
		}
		if cutSec > 0 && rowLines < MinLines {
			continue
		}
		lines += rowLines
		for k := range rowSteps {
			steps[k] = struct{}{}
		}
	}
	return fmt.Sprintf("patterns lines=%d steps=%d", lines, len(steps)), nil
}
