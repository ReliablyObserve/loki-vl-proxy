package patternsig

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"unicode/utf16"
)

// Facet is one difference between two /patterns answers, as the harness reports it (bench/parity/differ.py).
type Facet struct {
	Kind    string `json:"kind"`
	Detail  string `json:"detail"`
	Example string `json:"example"`
}

type patternKey struct{ pattern, level string }

// Diff is the facets of the difference between Loki's and the proxy's "data" lists of a /patterns answer: the
// harness's diff_patterns ported. With cutSec above 0 the comparison leaves out Loki's retention edge as the
// fingerprint does (see the package comment): the samples before cutSec are dropped from both sides, then the
// patterns with fewer than MinLines lines are. The answers are validated whole first, as before. A "data" that is
// absent is null.
func Diff(loki, proxy []byte, cutSec int64) []Facet {
	var sides [2]map[patternKey]map[float64]float64
	for i, body := range [2][]byte{loki, proxy} {
		entries, err := parseEntries(body)
		if err != nil {
			return []Facet{{"patterns", "invalid pattern response", err.Error()}}
		}
		if cutSec > 0 {
			entries = cutEntries(entries, float64(cutSec))
		}
		sides[i] = entries
	}
	a, b := sides[0], sides[1]
	var out []Facet
	only := func(x, y map[patternKey]map[float64]float64) []patternKey {
		var keys []patternKey
		for k := range x {
			if _, ok := y[k]; !ok {
				keys = append(keys, k)
			}
		}
		sortKeys(keys)
		return keys
	}
	lokiOnly, proxyOnly := only(a, b), only(b, a)
	if len(lokiOnly) > 0 || len(proxyOnly) > 0 {
		detail := "different patterns"
		if len(a) != len(b) {
			detail = sizeClass(len(a), len(b))
		}
		if len(lokiOnly) > 2 {
			lokiOnly = lokiOnly[:2]
		}
		out = append(out, Facet{"patterns", detail, fmt.Sprintf("loki %d proxy %d; loki-only %s", len(a), len(b), short(keysJSON(lokiOnly), 160))})
	}
	var both []patternKey
	for k := range a {
		if _, ok := b[k]; ok {
			both = append(both, k)
		}
	}
	sortKeys(both)
	for _, k := range both {
		sa, sb := a[k], b[k]
		same := len(sa) == len(sb)
		if same {
			for t := range sa {
				if _, ok := sb[t]; !ok {
					same = false
					break
				}
			}
		}
		if !same {
			out = append(out, Facet{"patterns", "sample timestamps differ", short(keyJSON(k), 240)})
		}
		for t, n := range sa {
			if m, ok := sb[t]; ok && n != m {
				out = append(out, Facet{"patterns", "sample counts differ", short(keyJSON(k), 240)})
				break
			}
		}
	}
	return dedupe(out)
}

func dedupe(in []Facet) []Facet {
	seen := map[[2]string]bool{}
	var out []Facet
	for _, f := range in {
		key := [2]string{f.Kind, f.Detail}
		if !seen[key] {
			seen[key] = true
			out = append(out, f)
		}
	}
	return out
}

func sizeClass(l, p int) string {
	switch {
	case l == p:
		return "equal"
	case p == 0:
		return "proxy-empty"
	case l == 0:
		return "loki-empty"
	case p < l:
		return "proxy-fewer"
	}
	return "proxy-more"
}

func sortKeys(keys []patternKey) {
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].pattern != keys[j].pattern {
			return keys[i].pattern < keys[j].pattern
		}
		return keys[i].level < keys[j].level
	})
}

func cutEntries(in map[patternKey]map[float64]float64, cut float64) map[patternKey]map[float64]float64 {
	out := map[patternKey]map[float64]float64{}
	for k, samples := range in {
		kept := map[float64]float64{}
		var lines float64
		for t, n := range samples {
			if int64(t) >= int64(cut) {
				kept[t] = n
				lines += n
			}
		}
		if lines >= MinLines {
			out[k] = kept
		}
	}
	return out
}

// parseEntries reads a body's "data" list as the harness does, with the same errors for the same inputs.
func parseEntries(data []byte) (map[patternKey]map[float64]float64, error) {
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()
	var rows interface{}
	if len(bytes.TrimSpace(data)) == 0 {
		rows = nil
	} else if err := dec.Decode(&rows); err != nil {
		return nil, fmt.Errorf("pattern data is not a list")
	}
	list, ok := rows.([]interface{})
	if !ok {
		return nil, fmt.Errorf("pattern data is not a list")
	}
	entries := map[patternKey]map[float64]float64{}
	for _, r := range list {
		row, ok := r.(map[string]interface{})
		if !ok {
			return nil, fmt.Errorf("invalid pattern entry")
		}
		pattern, pok := row["pattern"].(string)
		level, lok := row["level"].(string)
		samples, sok := row["samples"].([]interface{})
		if !pok || !lok || !sok || len(samples) == 0 {
			return nil, fmt.Errorf("invalid pattern entry")
		}
		key := patternKey{pattern, level}
		if _, dup := entries[key]; dup {
			return nil, fmt.Errorf("duplicate pattern-level identity")
		}
		parsed := map[float64]float64{}
		for _, s := range samples {
			pair, ok := s.([]interface{})
			if !ok || len(pair) != 2 {
				return nil, fmt.Errorf("invalid pattern sample")
			}
			var v [2]float64
			for i := range pair {
				n, ok := pair[i].(json.Number)
				if !ok {
					return nil, fmt.Errorf("invalid pattern sample")
				}
				f, err := n.Float64()
				if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
					return nil, fmt.Errorf("invalid pattern sample")
				}
				v[i] = f
			}
			if v[1] < 0 || v[1] != math.Trunc(v[1]) {
				return nil, fmt.Errorf("invalid pattern sample")
			}
			if _, dup := parsed[v[0]]; dup {
				return nil, fmt.Errorf("duplicate pattern timestamp")
			}
			parsed[v[0]] = v[1]
		}
		entries[key] = parsed
	}
	return entries, nil
}

// short is differ.short: the JSON text cut to limit characters with "..." at the end.
func short(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	return text[:limit-3] + "..."
}

func keyJSON(k patternKey) string { return "[" + pyString(k.pattern) + ", " + pyString(k.level) + "]" }

func keysJSON(keys []patternKey) string {
	parts := make([]string, len(keys))
	for i, k := range keys {
		parts[i] = keyJSON(k)
	}
	return "[" + strings.Join(parts, ", ") + "]"
}

// pyString is json.dumps of a string with Python's defaults: ASCII only, non-ASCII as \uXXXX (a pair for a
// character beyond the basic plane).
func pyString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch {
		case r == '"':
			b.WriteString(`\"`)
		case r == '\\':
			b.WriteString(`\\`)
		case r == '\n':
			b.WriteString(`\n`)
		case r == '\r':
			b.WriteString(`\r`)
		case r == '\t':
			b.WriteString(`\t`)
		case r == '\b':
			b.WriteString(`\b`)
		case r == '\f':
			b.WriteString(`\f`)
		case r < 0x20:
			fmt.Fprintf(&b, `\u%04x`, r)
		case r < 0x7f:
			b.WriteRune(r)
		case r < 0x10000:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			hi, lo := utf16.EncodeRune(r)
			fmt.Fprintf(&b, `\u%04x\u%04x`, hi, lo)
		}
	}
	b.WriteByte('"')
	return b.String()
}
