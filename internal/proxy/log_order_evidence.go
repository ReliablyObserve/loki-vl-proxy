package proxy

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"slices"
	"strconv"
	"time"
	"unicode/utf8"

	"github.com/grafana/jsonparser"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
)

// LogOrderVerificationPages reserves one completeness check even for a
// single-entry client page. The runtime resolver still applies tenant limits.
func LogOrderVerificationPages() int {
	return int(boundsOf(executionLimits{}).Value(limitspec.LogOrderRows)) + 1
}

// The archive is an immutable export for one backend. Keep only group and
// row fingerprints, never lines. File order across groups has no meaning.
type orderEvidence struct {
	primaryStreamField string
	field, profile     string
	metricSince        time.Time
	groups             map[[32]byte][][32]byte
	hints              map[[32]byte]orderReadHint
}

type archivedLog struct {
	Line     string            `json:"line"`
	Metadata map[string]string `json:"metadata"`
}

// Length framing keeps arbitrary metadata unambiguous. Reuse stack space for
// small rows and sort only names, independent of JSON escaping and map order.
func (row archivedLog) fingerprint() [32]byte {
	var scratch [512]byte
	var names [8]string
	keys := names[:0]
	for key := range row.Metadata {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	buf := scratch[:0]
	add := func(v string) { buf = binary.AppendUvarint(buf, uint64(len(v))); buf = append(buf, v...) }
	add(row.Line)
	for _, key := range keys {
		add(key)
		add(row.Metadata[key])
	}
	return sha256.Sum256(buf)
}

func orderDigest(value any) [32]byte {
	data, _ := stdjson.Marshal(value)
	return sha256.Sum256(data)
}

func orderGroup(tenant, stamp string, stream map[string]string) [32]byte {
	return orderDigest([]any{tenant, stamp, stream})
}

func loadOrderEvidence(cfg Config) (*orderEvidence, error) {
	field := cfg.LogOrderJSONField
	if !cfg.LogOrderHistory || cfg.LogOrderSourceField != "" || (field != "" && (!logOrderKeyFits(field) || !isValidLabelName(field))) {
		return nil, errors.New("log-order evidence requires history mode, a valid optional JSON key and no log-order-source-field")
	}
	e := &orderEvidence{field: field, profile: "/evidence-v10-" + field}
	if cfg.LogOrderArchive != "" && field == "" && len(cfg.StreamFields) > 0 {
		e.primaryStreamField = cfg.StreamFields[0]
	}
	if raw := cfg.LogOrderMetricSince; raw != "" {
		since, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil || since.IsZero() || field == "" || cfg.LogOrderArchive != "" {
			return nil, errors.New("log-order-metric-since requires an RFC3339 timestamp, log-order-json-field and no archive")
		}
		e.metricSince = since
		e.profile += "/metric-since-" + since.UTC().Format(time.RFC3339Nano)
	}
	if cfg.LogOrderArchive == "" {
		if cfg.LogOrderArchiveSHA256 != "" {
			return nil, errors.New("log-order-archive-sha256 requires log-order-archive")
		}
		return e, nil
	}
	var expected [sha256.Size]byte
	if len(cfg.LogOrderArchiveSHA256) != hex.EncodedLen(len(expected)) {
		return nil, errors.New("log-order-archive requires a 64-digit log-order-archive-sha256")
	}
	if _, err := hex.Decode(expected[:], []byte(cfg.LogOrderArchiveSHA256)); err != nil {
		return nil, errors.New("invalid hexadecimal log-order-archive-sha256")
	}
	f, err := os.Open(cfg.LogOrderArchive)
	if err != nil {
		return nil, fmt.Errorf("open log-order-archive: %w", err)
	}
	defer f.Close()
	maxBytes := DefaultIndexStoreTenantMaxBytes
	if n := cfg.IndexStoreTenantMaxBytes; n > 0 && n < maxBytes {
		maxBytes = n
	}
	reader := &io.LimitedReader{R: f, N: maxBytes + 1}
	digest := sha256.New()
	scanner := bufio.NewScanner(io.TeeReader(reader, digest))
	e.groups = make(map[[32]byte][][32]byte)
	for line := 1; scanner.Scan(); line++ {
		if !e.addGroup(scanner.Bytes()) {
			return nil, fmt.Errorf("invalid or duplicate log-order-archive group at line %d", line)
		}
	}
	if scanner.Err() != nil || reader.N == 0 || len(e.groups) == 0 {
		return nil, errors.New("empty, unreadable or oversized log-order-archive")
	}
	// Compare the very bytes parsed above. Never reopen the path for verification.
	actual := digest.Sum(nil)
	if !bytes.Equal(actual, expected[:]) {
		return nil, errors.New("log-order-archive does not match log-order-archive-sha256")
	}
	e.profile += "/" + hex.EncodeToString(actual)
	return e, nil
}

func (e *orderEvidence) addGroup(raw []byte) bool {
	var group struct {
		Tenant    *string           `json:"tenant"`
		Timestamp string            `json:"timestamp"`
		Stream    map[string]string `json:"stream"`
		Entries   []archivedLog     `json:"entries"`
	}
	dec := stdjson.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if !utf8.Valid(raw) || dec.Decode(&group) != nil || dec.Decode(new(any)) != io.EOF || group.Tenant == nil || group.Timestamp == "" || len(group.Stream) == 0 || len(group.Entries) == 0 || int64(len(group.Entries)) > boundsOf(executionLimits{}).Value(limitspec.LogOrderRows) {
		return false
	}
	key := orderGroup(*group.Tenant, group.Timestamp, group.Stream)
	if _, found := e.groups[key]; found {
		return false
	}
	rows := make([][32]byte, 0, len(group.Entries))
	for _, entry := range group.Entries {
		digest := entry.fingerprint()
		if entry.Line == "" || len(entry.Metadata) == 0 || slices.Contains(rows, digest) {
			return false
		}
		rows = append(rows, digest)
	}
	e.groups[key] = rows
	e.rememberReadSize(*group.Tenant, group.Timestamp, group.Stream, len(rows))
	return true
}

// Only a unique top-level unsigned decimal or its canonical string qualifies.
func messagePosition(msg, field string) (uint64, bool) {
	n, valid, _ := inspectMessagePosition(msg, field)
	return n, valid
}

// A malformed value is not proof that the key was absent.
func inspectMessagePosition(msg, field string) (uint64, bool, bool) {
	v, _ := inspectOrderFields(msg, field, "")
	return v.number, v.valid(), !v.invalid && !v.found
}

type orderNumber struct {
	number         uint64
	found, invalid bool
}

func (v orderNumber) valid() bool { return v.found && !v.invalid }

func (v *orderNumber) take(value []byte, kind jsonparser.ValueType) {
	if v.found || (kind != jsonparser.Number && kind != jsonparser.String) || len(value) == 0 || len(value) > 20 || (len(value) > 1 && value[0] == '0') {
		v.invalid = true
		return
	}
	v.found = true
	var err error
	v.number, err = strconv.ParseUint(string(value), 10, 64)
	v.invalid = v.invalid || err != nil
}

// Check both top-level fields on the same validated message. A missing
// or invalid position does not invalidate a separate numeric sample.
func inspectOrderFields(msg, field, position string) (value, rank orderNumber) {
	data := []byte(msg)
	if !stdjson.Valid(data) || !utf8.Valid(data) {
		return orderNumber{invalid: true}, orderNumber{invalid: true}
	}
	err := jsonparser.ObjectEach(data, func(key, val []byte, kind jsonparser.ValueType, _ int) error {
		if string(key) == field {
			value.take(val, kind)
		}
		if position != "" && string(key) == position {
			rank.take(val, kind)
		}
		return nil
	})
	if err != nil {
		value.invalid = true
		rank.invalid = true
	}
	return value, rank
}

func (o *logOrderObservation) evidencePage(p *Proxy, r *http.Request, streams []map[string]any, limit int) bool {
	e := o.index.evidence
	if e == nil || o.count < 2 || o.count >= o.limit || len(streams) != 1 || r.Context().Err() != nil {
		return false
	}
	base, _ := streams[0]["stream"].(map[string]string)
	values, _ := streams[0]["values"].([]any)
	if len(values) != o.count {
		return false
	}
	display := values
	if o.parsed {
		display = parsedOrderRows(values)
	}
	keys, _ := fullOrderKeys(base, display, o.stamp, o.keyBytes)
	if keys == nil || len(keys) != len(values) {
		return false
	}
	var archive [][32]byte
	if e.groups != nil {
		archive = e.groups[orderGroup(getOrgID(r.Context()), o.stamp, base)]
	}
	if o.filtered && archive != nil && len(archive) > len(values) {
		archive = filteredArchive(values, archive)
		if len(archive) != len(values) {
			return false
		}
	}
	source := values
	if o.drop != "" {
		if archive == nil || o.dropped == "" || len(archive) != len(values) {
			return false
		}
		source = make([]any, len(values))
		for i, v := range values {
			tuple := v.([]any)
			fields := maps.Clone(tuple[2].(map[string]any)["structuredMetadata"].(map[string]string))
			fields[o.drop] = o.dropped
			source[i] = []any{tuple[0], tuple[1], map[string]any{"structuredMetadata": fields}}
		}
	}
	pos := o.verifiedPositions(p, r, source, archive, nil)
	if pos == nil || r.Context().Err() != nil {
		o.index.unproven.Add(1)
		return false
	}
	if r.FormValue("direction") != "forward" {
		slices.Reverse(pos)
	}
	pos = pos[:min(len(pos), limit)]
	slices.SortStableFunc(pos, func(a, b byte) int { return cmp.Compare(keys[a], keys[b]) })
	// The reference finalizes tied entries after cutting the page.
	// Only apply a measured profile to a complete, verified group.
	if len(pos) >= len(tiedPageRanks) {
		return false
	}
	var page [len(tiedPageRanks) - 1]byte
	for i, rank := range tiedPageRanks[len(pos)] {
		page[i] = pos[rank]
	}
	streams[0]["values"] = permutedValues(values, page[:len(pos)])
	o.index.selected.Add(1)
	return true
}

func (e *orderEvidence) positions(values []any, archive [][32]byte) []byte {
	if archive != nil && len(archive) != len(values) || archive == nil && e.field == "" {
		return nil
	}
	var storage [len(tiedPageRanks) - 1]uint64
	ranks := storage[:0]
	var archiveOrder []byte
	if archive != nil && e.field != "" {
		archiveOrder = make([]byte, len(values))
	}
	for i, v := range values {
		tuple := v.([]any)
		msg, ok := tuple[1].(string)
		if !ok || !utf8.ValidString(msg) {
			return nil
		}
		idx := i
		if archive != nil {
			extra := tuple[2].(map[string]any)
			fields := extra["structuredMetadata"].(map[string]string)
			idx = slices.Index(archive, archivedLog{msg, fields}.fingerprint())
			if idx < 0 {
				return nil
			}
		}
		rank := uint64(idx)
		if e.field != "" {
			n, valid := messagePosition(msg, e.field)
			if !valid {
				return nil
			}
			rank = n
			if archiveOrder != nil {
				archiveOrder[i] = byte(idx)
			}
		}
		ranks = append(ranks, rank)
	}
	pos := orderRanks(ranks)
	if pos == nil {
		return nil
	}
	if archiveOrder != nil {
		for j, i := range pos {
			if archiveOrder[i] != byte(j) {
				return nil
			}
		}
	}
	return pos
}

const verifiedOrderKind = "verified-log-order-v1"

// Only the permutation is shared. Its scope includes the evidence profile
// and the ordered raw rows, so replacing a row or changing its slot misses.
func (o *logOrderObservation) proofKey(p *Proxy, r *http.Request) string {
	h := sha256.New()
	h.Write([]byte(o.metadataKey(p, r)))
	h.Write([]byte(o.index.evidence.profile))
	h.Write([]byte{0})
	for _, digest := range o.raw {
		h.Write(digest[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (o *logOrderObservation) verifiedPositions(p *Proxy, r *http.Request, values []any, archive [][32]byte, ranks []uint64) []byte {
	e := o.index.evidence
	current := func() []byte {
		if archive == nil && e.field != "" && ranks != nil && len(ranks) == len(values) {
			return orderRanks(ranks)
		}
		return e.positions(values, archive)
	}
	if p.indexStore == nil || len(o.raw) != len(values) || len(values) >= len(tiedPageRanks) || (archive == nil && e.field == "") {
		return current()
	}
	org := getOrgID(r.Context())
	key := o.proofKey(p, r)
	if saved, ok := p.indexStore.get(verifiedOrderKind, org, key, true); ok {
		if e.confirms(saved, values, archive) {
			o.index.proofHit.Add(1)
			// Direction reversal and label ordering mutate the request's slice.
			return slices.Clone(saved)
		}
		o.index.proofInvalid.Add(1)
	}
	pos := current()
	if pos != nil && r.Context().Err() == nil && p.indexStore.put(verifiedOrderKind, org, key, slices.Clone(pos), MetadataInventoryEntryTTL) {
		o.index.proofStored.Add(1)
	}
	return pos
}

// A cached order is only a hint. Prove a bijection against the current
// archive and/or strictly increasing JSON positions in a single pass.
func (e *orderEvidence) confirms(saved []byte, values []any, archive [][32]byte) bool {
	if len(saved) != len(values) || archive != nil && len(archive) != len(values) || archive == nil && e.field == "" {
		return false
	}
	var prev uint64
	for i, j := range saved {
		if int(j) >= len(values) {
			return false
		}
		tuple := values[j].([]any)
		line, ok := tuple[1].(string)
		if !ok || !utf8.ValidString(line) {
			return false
		}
		if archive != nil {
			fields := tuple[2].(map[string]any)["structuredMetadata"].(map[string]string)
			if (archivedLog{line, fields}).fingerprint() != archive[i] {
				return false
			}
		}
		if e.field != "" {
			n, ok := messagePosition(line, e.field)
			if !ok || i > 0 && n <= prev {
				return false
			}
			prev = n
		}
	}
	return true
}

// Filters remove entries without changing their relative source order.
// Only rows present in the complete filtered read may participate.
func filteredArchive(values []any, archive [][32]byte) [][32]byte {
	var present [len(tiedPageRanks) - 1]bool
	for _, v := range values {
		tuple := v.([]any)
		line, ok := tuple[1].(string)
		if !ok {
			return nil
		}
		fields := tuple[2].(map[string]any)["structuredMetadata"].(map[string]string)
		i := slices.Index(archive, archivedLog{line, fields}.fingerprint())
		if i < 0 || present[i] {
			return nil
		}
		present[i] = true
	}
	subset := make([][32]byte, 0, len(values))
	for i, key := range archive {
		if present[i] {
			subset = append(subset, key)
		}
	}
	return subset
}

// Use parsed fields for display only. Keep the original tuple for checking
// the sender fingerprint and for returning the categorized response.
func parsedOrderRows(values []any) []any {
	out := make([]any, len(values))
	for i, v := range values {
		tuple, _ := v.([]any)
		if len(tuple) != 3 {
			return nil
		}
		extra, _ := tuple[2].(map[string]any)
		fields, _ := extra["structuredMetadata"].(map[string]string)
		parsed, _ := extra["parsed"].(map[string]string)
		if len(extra) != 2 || len(fields) == 0 || len(parsed) == 0 {
			return nil
		}
		merged := make(map[string]string, len(fields)+len(parsed))
		for k, v := range fields {
			merged[k] = v
		}
		for k, v := range parsed {
			if _, ok := merged[k]; ok || k == "__error__" || k == "__error_details__" {
				return nil
			}
			merged[k] = v
		}
		out[i] = []any{tuple[0], tuple[1], map[string]any{"structuredMetadata": merged}}
	}
	return out
}

func orderRanks(ranks []uint64) []byte {
	if len(ranks) >= len(tiedPageRanks) {
		return nil
	}
	pos := make([]byte, len(ranks))
	for i := range ranks {
		pos[i] = byte(i)
	}
	slices.SortFunc(pos, func(a, b byte) int { return cmp.Compare(ranks[a], ranks[b]) })
	for i := 1; i < len(pos); i++ {
		if ranks[pos[i]] == ranks[pos[i-1]] {
			return nil
		}
	}
	return pos
}
