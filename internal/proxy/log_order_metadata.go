package proxy

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	stdjson "encoding/json"
	"maps"
	"net/http"
	"net/url"
	"slices"
	"strconv"
)

const metadataOrderKind = "log-metadata-order-v1"

// Reconstruct the identity before the response separated the metadata.
// Repeated identities need a source order that an index cannot infer.
func fullOrderKeys(base map[string]string, values []any, stamp string, budget int) ([]string, bool) {
	if base == nil {
		return nil, false
	}
	for name, v := range base {
		budget -= len(name) + len(v)
		if budget < 0 || name == "" || !isValidLabelName(name) {
			return nil, false
		}
	}
	all := maps.Clone(base)
	keys := make([]string, len(values))
	repeated := false
	seen := make(map[string]struct{})
	// Keep two validated metadata sets from this page. Adjacent messages
	// often alternate between the same sets, even when the lines differ.
	var recent [2]map[string]string
	for i, value := range values {
		tuple, _ := value.([]any)
		if len(tuple) != 3 || tuple[0] != stamp {
			return nil, false
		}
		extra, _ := tuple[2].(map[string]any)
		fields, _ := extra["structuredMetadata"].(map[string]string)
		if len(extra) != 1 || len(fields) == 0 {
			return nil, false
		}
		switch {
		case i > 0 && maps.Equal(fields, recent[0]):
			keys[i] = keys[i-1]
			repeated = true
		case i > 1 && maps.Equal(fields, recent[1]):
			keys[i] = keys[i-2]
			repeated = true
		default:
			remaining := budget
			for name, v := range fields {
				remaining -= len(name) + len(v)
				if _, exists := base[name]; exists || remaining < 0 || name == "" || !isValidLabelName(name) {
					return nil, false
				}
				all[name] = v
			}
			keys[i] = templateStreamOrderKey(all)
			for name := range fields {
				delete(all, name)
			}
			if !repeated {
				_, repeated = seen[keys[i]]
				seen[keys[i]] = struct{}{}
			}
		}
		recent[1], recent[0] = recent[0], fields
	}
	return keys, repeated
}

// A strict increase over n in-range positions proves both uniqueness and
// coverage. Always check against this read, even on a trusted local hit.
func validMetadataOrder(keys []string, positions []byte) bool {
	if len(positions) != len(keys) {
		return false
	}
	for i, pos := range positions {
		if int(pos) >= len(keys) || i > 0 && keys[positions[i-1]] >= keys[pos] {
			return false
		}
	}
	return true
}

func (o *logOrderObservation) applyMetadata(p *Proxy, r *http.Request, streams []map[string]any) bool {
	if o == nil || !o.index.metadata || o.invalid || o.count > o.limit || o.count < 2 || len(streams) != 1 || r.Context().Err() != nil {
		return false
	}
	values, _ := streams[0]["values"].([]any)
	base, _ := streams[0]["stream"].(map[string]string)
	if len(values) != o.count {
		return false
	}
	keys, repeated := fullOrderKeys(base, values, o.stamp, o.keyBytes)
	if keys == nil {
		o.index.unresolved.Add(1)
		return false
	}
	if repeated {
		// Equal keys lack an ingestion ordinal. Preserve their relative order
		// locally and never publish an ambiguous permutation to another reader.
		o.index.unresolved.Add(1)
		if !slices.IsSorted(keys) {
			streams[0]["values"] = permutedValues(values, localOrder(keys))
		}
		return true
	}
	if o.count == o.limit && slices.IsSorted(keys) {
		return true
	}
	pos := o.positions(p, r, keys)
	if pos == nil {
		o.index.unresolved.Add(1)
		return false
	}
	streams[0]["values"] = permutedValues(values, pos)
	return true
}

func permutedValues(values []any, pos []byte) []any {
	ordered := make([]any, len(pos))
	for i, j := range pos {
		ordered[i] = values[j]
	}
	return ordered
}

func (o *logOrderObservation) positions(p *Proxy, r *http.Request, keys []string) []byte {
	org := getOrgID(r.Context())
	var key string
	if o.count < o.limit && p.indexStore != nil {
		key = o.metadataKey(p, r)
		if saved, ok := p.indexStore.get(metadataOrderKind, org, key, true); ok && validMetadataOrder(keys, saved) {
			o.index.reused.Add(1)
			return saved
		}
	}
	pos := localOrder(keys)
	if !validMetadataOrder(keys, pos) {
		return nil
	}
	if o.count < o.limit && p.indexStore != nil && r.Context().Err() == nil {
		p.indexStore.put(metadataOrderKind, org, key, pos, MetadataInventoryEntryTTL)
	}
	o.index.sorted.Add(1)
	return pos
}

// Fingerprint the complete VL row before translation. Two rows can look
// identical to a client after metadata filtering and still be distinct.
// These fingerprints never leave the request.
func (o *logOrderObservation) observeRaw(line []byte) {
	if !o.invalid && o.index.metadata {
		o.raw = append(o.raw, sha256.Sum256(line))
	}
}

// The call precedes sorting, while positions still correspond to VL rows.
// An incomplete group cannot be compacted without refilling the client limit.
func (o *logOrderObservation) uniqueRows(values []any) []any {
	if o.invalid || o.count >= o.limit || o.count < 2 || len(o.raw) != o.count || len(values) != o.count {
		return values
	}
	n := 0
	for i, digest := range o.raw {
		if slices.Contains(o.raw[:n], digest) {
			continue
		}
		o.raw[n] = digest
		values[n] = values[i]
		n++
	}
	if n != o.count {
		o.index.duplicates.Add(1)
		clear(values[n:])
		o.count = n
	}
	return values[:n]
}

func (o *logOrderObservation) metadataKey(p *Proxy, r *http.Request) string {
	identity, _ := stdjson.Marshal([]string{p.fingerprintFromCtx(r.Context(), r), o.stream, o.stamp})
	digest := sha256.Sum256(identity)
	return hex.EncodeToString(digest[:])
}

// A limit inside a single timestamp can cut the group before its metadata
// determines the page. A second read may replace the first only if it
// independently proves a complete group with a unique result.
func (o *logOrderObservation) orderedPage(p *Proxy, r *http.Request, params url.Values, streams []map[string]any) []map[string]any {
	if o == nil || !o.index.metadata || o.invalid || len(streams) != 1 || o.count < 1 || (o.count == 1 && !o.index.history) {
		return streams
	}
	if o.count < o.limit {
		if o.evidencePage(p, r, streams, o.limit) || o.requiresEvidence() {
			return streams
		}
		o.applyMetadata(p, r, streams)
		return streams
	}
	pages := p.labelFilterRefillMaxPages
	if o.index.history {
		pages = o.index.historyPages
	}
	if pages <= 1 || o.limit > o.rowsAllowed {
		return streams
	}
	// Bound the extra read by both the remaining page budget and tenant cap.
	pageCap := o.rowsAllowed
	if o.index.evidence != nil {
		pageCap++
	} // Allow the completeness sentinel for a one-row page.
	n := min(o.rowsAllowed+1, o.limit*min(pages, pageCap))
	if capRows := p.requestQueryLimits(r.Context()).MaxEntriesLimitPerQuery; capRows > 0 {
		n = min(n, capRows)
	}
	if n <= o.limit || len(o.raw) != o.limit {
		return streams
	}
	if !o.index.history && !o.hasRepeatedRow() {
		// Sorting the selected entries never adds a row from beyond the page.
		// A reread can only shorten the page if a stored row is repeated.
		o.applyMetadata(p, r, streams)
		return streams
	}
	o.index.refills.Add(1)
	next := cloneURLValues(params)
	next.Set("limit", strconv.Itoa(n))
	resp, err := p.vlPost(r.Context(), "/select/logsql/query", next)
	if err != nil {
		return streams
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return streams
	}
	candidate := &logOrderObservation{filtered: o.filtered, parsed: o.parsed, drop: o.drop, index: o.index, limit: n, keyBytes: o.keyBytes, rowsAllowed: o.rowsAllowed}
	full, _, err := p.readStreamsWithOrder(candidate, r.Context(), resp.Body, r.FormValue("query"), r.FormValue("step"), true, true, false)
	if err != nil || !candidate.coversPage(o) || len(full) != 1 || r.Context().Err() != nil {
		return streams
	}
	// Repeated identities retain the buffered decoder's message order. This
	// defines a reproducible prefix, not a reconstruction of insertion order.
	if candidate.count > o.limit && !o.index.history {
		return streams
	}
	if answer := o.verifiedPage(p, r, candidate, full); answer != nil {
		o.index.completed.Add(1)
		return answer
	}
	return streams
}

func (o *logOrderObservation) verifiedPage(p *Proxy, r *http.Request, candidate *logOrderObservation, full []map[string]any) []map[string]any {
	if candidate.evidencePage(p, r, full, o.limit) {
		if candidate.count > o.limit {
			o.index.historical.Add(1)
		}
		return full
	}
	if o.requiresEvidence() {
		return nil
	}
	ordered := candidate.applyMetadata(p, r, full)
	values, _ := full[0]["values"].([]any)
	if len(values) != candidate.count || r.Context().Err() != nil {
		return nil
	}
	if len(values) > o.limit {
		if !ordered {
			return nil
		}
		full[0]["values"] = candidate.historicalPage(values, o.limit, r.FormValue("direction") != "forward")
		o.index.historical.Add(1)
	}

	return full
}

// A complete group can replace the page only if it preserves every observed
// identity. Only historical mode can select a prefix of a larger group.
func (o *logOrderObservation) coversPage(page *logOrderObservation) bool {
	if o.invalid || o.stamp != page.stamp || o.stream != page.stream || o.count < 1 || o.count >= o.limit || o.count > len(o.raw) || len(o.raw) < page.limit || len(page.raw) != page.limit {
		return false
	}
	for _, digest := range page.raw {
		if !slices.Contains(o.raw[:o.count], digest) {
			return false
		}
	}
	return true
}

func (o *logOrderObservation) hasRepeatedRow() bool {
	for i, digest := range o.raw {
		if slices.Contains(o.raw[:i], digest) {
			return true
		}
	}
	return false
}

// The resolver caps each group at 64 positions.
func localOrder(keys []string) []byte {
	pos := make([]byte, len(keys))
	for i := range pos {
		pos[i] = byte(i)
	}
	slices.SortFunc(pos, func(a, b byte) int { return cmp.Or(cmp.Compare(keys[a], keys[b]), cmp.Compare(a, b)) })
	return pos
}

func (o *logOrderObservation) historicalPage(values []any, limit int, backward bool) []any {
	if o.index.source != "" {
		if selected := o.sourcePage(values, limit, backward); selected != nil {
			o.index.selected.Add(1)
			return selected
		}
		o.index.unproven.Add(1)
	}
	return values[:limit]
}

// sourcePage selects membership in trusted writer order. The complete group
// is already in display order. Preserve that order for the selected subset.
func (o *logOrderObservation) sourcePage(values []any, limit int, backward bool) []any {
	if o.sourceMissing {
		return nil
	}
	ordinals := make([]uint64, len(values))
	for i, value := range values {
		tuple, _ := value.([]any)
		if len(tuple) != 3 {
			return nil
		}
		extra, _ := tuple[2].(map[string]any)
		fields, _ := extra["structuredMetadata"].(map[string]string)
		raw := fields[o.index.source]
		n, err := strconv.ParseUint(raw, 10, 64)
		if err != nil || strconv.FormatUint(n, 10) != raw || slices.Contains(ordinals[:i], n) {
			return nil
		}
		ordinals[i] = n
	}
	ranks := slices.Clone(ordinals)
	slices.Sort(ranks)
	out := make([]any, 0, limit)
	for i, n := range ordinals {
		if (!backward && n <= ranks[limit-1]) || (backward && n >= ranks[len(ranks)-limit]) {
			out = append(out, values[i])
		}
	}
	return out
}
