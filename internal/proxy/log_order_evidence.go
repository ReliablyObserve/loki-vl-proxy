package proxy

import (
	"bufio"
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	stdjson "encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/limitspec"
)

// The archive is an immutable export for one backend. Keep only group and
// row fingerprints, never lines. File order across groups has no meaning.
type orderEvidence struct {
	field, profile string
	groups         map[[32]byte][][32]byte
}

type archivedLog struct {
	Line     string            `json:"line"`
	Metadata map[string]string `json:"metadata"`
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
	e := &orderEvidence{field: field, profile: "/evidence-v1-" + field}
	if cfg.LogOrderArchive == "" {
		return e, nil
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
	e.profile += "/" + hex.EncodeToString(digest.Sum(nil))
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
		digest := orderDigest(entry)
		if entry.Line == "" || len(entry.Metadata) == 0 || slices.Contains(rows, digest) {
			return false
		}
		rows = append(rows, digest)
	}
	e.groups[key] = rows
	return true
}

// Only a unique top-level unsigned decimal or its canonical string qualifies.
func messagePosition(msg, field string) (uint64, bool) {
	dec := stdjson.NewDecoder(strings.NewReader(msg))
	token, err := dec.Token()
	if err != nil || token != stdjson.Delim('{') {
		return 0, false
	}
	var pos uint64
	found := false
	for dec.More() {
		key, err := dec.Token()
		var value stdjson.RawMessage
		if err != nil || dec.Decode(&value) != nil {
			return 0, false
		}
		if key != field {
			continue
		}
		if found {
			return 0, false
		}
		raw := string(value)
		if len(raw) >= 2 && raw[0] == '"' {
			raw = raw[1 : len(raw)-1]
		}
		pos, err = strconv.ParseUint(raw, 10, 64)
		if err != nil || strconv.FormatUint(pos, 10) != raw {
			return 0, false
		}
		found = true
	}
	_, err = dec.Token()
	return pos, found && err == nil && dec.Decode(new(any)) == io.EOF
}

func (o *logOrderObservation) evidencePage(r *http.Request, streams []map[string]any, limit int) bool {
	e := o.index.evidence
	if e == nil || o.count < 2 || o.count >= o.limit || len(streams) != 1 || r.Context().Err() != nil {
		return false
	}
	base, _ := streams[0]["stream"].(map[string]string)
	values, _ := streams[0]["values"].([]any)
	if len(values) != o.count {
		return false
	}
	keys, _ := fullOrderKeys(base, values, o.stamp, o.keyBytes)
	if keys == nil {
		return false
	}
	var archive [][32]byte
	if e.groups != nil {
		archive = e.groups[orderGroup(getOrgID(r.Context()), o.stamp, base)]
	}
	pos := e.positions(values, archive)
	if pos == nil || r.Context().Err() != nil {
		o.index.unproven.Add(1)
		return false
	}
	if r.FormValue("direction") != "forward" {
		slices.Reverse(pos)
	}
	pos = pos[:min(len(pos), limit)]
	slices.SortStableFunc(pos, func(a, b byte) int { return cmp.Compare(keys[a], keys[b]) })
	streams[0]["values"] = permutedValues(values, pos)
	o.index.selected.Add(1)
	return true
}

func (e *orderEvidence) positions(values []any, archive [][32]byte) []byte {
	if archive != nil && len(archive) != len(values) || archive == nil && e.field == "" {
		return nil
	}
	pos := make([]byte, len(values))
	ranks := make([]uint64, 0, len(values))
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
			idx = slices.Index(archive, orderDigest(archivedLog{msg, fields}))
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
		if slices.Contains(ranks, rank) {
			return nil
		}
		ranks = append(ranks, rank)
		pos[i] = byte(i)
	}
	slices.SortFunc(pos, func(a, b byte) int { return cmp.Compare(ranks[a], ranks[b]) })
	if archiveOrder != nil {
		for j, i := range pos {
			if archiveOrder[i] != byte(j) {
				return nil
			}
		}
	}
	return pos
}
