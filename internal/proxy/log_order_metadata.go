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
func fullOrderKeys(base map[string]string, values []any, stamp string, budget int) []string {
	keys := make([]string, len(values))
	seen := make(map[string]struct{}, len(values))
	for i, value := range values {
		tuple, _ := value.([]any)
		if len(tuple) != 3 || tuple[0] != stamp {
			return nil
		}
		extra, _ := tuple[2].(map[string]any)
		fields, _ := extra["structuredMetadata"].(map[string]string)
		if len(extra) != 1 || len(fields) == 0 {
			return nil
		}
		remaining := budget
		for _, set := range []map[string]string{base, fields} {
			for name, v := range set {
				remaining -= len(name) + len(v)
				if remaining < 0 || name == "" || !isValidLabelName(name) {
					return nil
				}
			}
		}
		all := maps.Clone(base)
		if all == nil {
			return nil
		}
		for k, v := range fields {
			if _, exists := all[k]; exists {
				return nil
			}
			all[k] = v
		}
		keys[i] = templateStreamOrderKey(all)
		if _, ok := seen[keys[i]]; ok {
			return nil
		}
		seen[keys[i]] = struct{}{}
	}
	return keys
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
	if o == nil || !o.index.metadata || o.invalid || o.count >= o.limit || o.count < 2 || len(streams) != 1 || r.Context().Err() != nil {
		return false
	}
	values, _ := streams[0]["values"].([]any)
	base, _ := streams[0]["stream"].(map[string]string)
	if len(values) != o.count {
		return false
	}
	keys := fullOrderKeys(base, values, o.stamp, o.keyBytes)
	if keys == nil {
		o.index.unresolved.Add(1)
		return false
	}
	pos := o.positions(p, r, keys)
	if pos == nil {
		o.index.unresolved.Add(1)
		return false
	}
	ordered := make([]any, len(values))
	for i, j := range pos {
		ordered[i] = values[j]
	}
	streams[0]["values"] = ordered
	return true
}

func (o *logOrderObservation) positions(p *Proxy, r *http.Request, keys []string) []byte {
	org := getOrgID(r.Context())
	var key string
	if p.indexStore != nil {
		key = o.metadataKey(p, r)
		if saved, ok := p.indexStore.get(metadataOrderKind, org, key, true); ok && validMetadataOrder(keys, saved) {
			o.index.reused.Add(1)
			return saved
		}
	}
	// The resolver caps a group at 64 positions.
	pos := make([]byte, len(keys))
	for i := range pos {
		pos[i] = byte(i)
	}
	slices.SortFunc(pos, func(a, b byte) int { return cmp.Compare(keys[a], keys[b]) })
	if !validMetadataOrder(keys, pos) {
		return nil
	}
	if p.indexStore != nil && r.Context().Err() == nil {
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
	if o == nil || !o.index.metadata || o.invalid || len(streams) != 1 || o.count < 2 {
		return streams
	}
	if o.count < o.limit {
		o.applyMetadata(p, r, streams)
		return streams
	}
	if p.labelFilterRefillMaxPages <= 0 || o.limit > o.rowsAllowed {
		return streams
	}
	// Bound the extra read by both the remaining page budget and tenant cap.
	n := min(o.rowsAllowed+1, o.limit*min(p.labelFilterRefillMaxPages, o.rowsAllowed))
	if capRows := p.requestQueryLimits(r.Context()).MaxEntriesLimitPerQuery; capRows > 0 {
		n = min(n, capRows)
	}
	if n <= o.limit || !o.canComplete(streams[0]) {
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
	candidate := &logOrderObservation{index: o.index, limit: n, keyBytes: o.keyBytes, rowsAllowed: o.rowsAllowed}
	full, _, err := p.readStreamsWithOrder(candidate, r.Context(), resp.Body, r.FormValue("query"), r.FormValue("step"), true, true, false)
	if err != nil || !candidate.coversPage(o) || len(full) != 1 || r.Context().Err() != nil {
		return streams
	}
	// A complete group can prove that the page contains excess copies even
	// when its remaining messages must retain the existing fallback order.
	if candidate.count > 1 && !candidate.applyMetadata(p, r, full) && candidate.count >= o.limit {
		return streams
	}
	values, _ := full[0]["values"].([]any)
	if len(values) != candidate.count {
		return streams
	}
	o.index.completed.Add(1)
	return full
}

// A complete group can replace the page only if it preserves every observed
// identity and fits without truncation. Publication can change between reads.
func (o *logOrderObservation) coversPage(page *logOrderObservation) bool {
	if o.invalid || o.stamp != page.stamp || o.stream != page.stream || o.count < 1 || o.count >= o.limit || o.count > page.limit || o.count > len(o.raw) || len(o.raw) < page.limit || len(page.raw) != page.limit {
		return false
	}
	for _, digest := range page.raw {
		if !slices.Contains(o.raw[:o.count], digest) {
			return false
		}
	}
	return true
}

// Different messages without distinct label identities cannot be ordered
// even by a complete read. Avoid asking VL for a larger page in that case.
func (o *logOrderObservation) canComplete(stream map[string]any) bool {
	values, _ := stream["values"].([]any)
	if len(values) != o.limit || len(o.raw) != o.limit {
		return false
	}
	for i, digest := range o.raw {
		if slices.Contains(o.raw[:i], digest) {
			return true
		}
	}
	base, _ := stream["stream"].(map[string]string)
	return fullOrderKeys(base, values, o.stamp, o.keyBytes) != nil
}
