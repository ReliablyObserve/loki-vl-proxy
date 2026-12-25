package proxy

import (
	"crypto/sha256"
	"fmt"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

// conformance: log-order-observation
func TestLogOrderEvidencePages(t *testing.T) {
	a, b, c := `{"seq":2}`, `{"seq":1}`, `{"seq":10}`
	base := map[string]string{"app": "api"}
	row := func(msg string) any {
		return []any{"123", msg, map[string]any{"structuredMetadata": map[string]string{"key": "v"}}}
	}
	dig := func(msg string) [32]byte { return archivedLog{msg, map[string]string{"key": "v"}}.fingerprint() }
	for _, tc := range []struct {
		name, tenant, field, direction string
		archive                        [][32]byte
		limit                          int
		want                           []any
	}{
		{"archive", "x", "", "forward", [][32]byte{dig(b), dig(a), dig(c)}, 2, []any{row(b), row(a)}},
		{"backward", "x", "", "backward", [][32]byte{dig(b), dig(a), dig(c)}, 1, []any{row(c)}},
		{"full", "x", "", "forward", [][32]byte{dig(b), dig(a), dig(c)}, 20, []any{row(b), row(a), row(c)}},
		{"wrong tenant", "y", "", "forward", [][32]byte{dig(b), dig(a), dig(c)}, 2, nil},
		{"partial", "x", "", "forward", [][32]byte{dig(b), dig(a)}, 2, nil},
		{"changed", "x", "", "forward", [][32]byte{dig(b), dig(a), dig("new")}, 2, nil},
		{"json", "x", "seq", "forward", nil, 2, []any{row(b), row(a)}},
		{"agree", "x", "seq", "backward", [][32]byte{dig(b), dig(a), dig(c)}, 2, []any{row(c), row(a)}},
		{"conflict", "x", "seq", "forward", [][32]byte{dig(a), dig(b), dig(c)}, 2, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest("GET", "/?direction="+tc.direction, nil)
			r.Header.Set("X-Scope-OrgID", tc.tenant)
			e := &orderEvidence{field: tc.field, groups: map[[32]byte][][32]byte{orderGroup("x", "123", base): tc.archive}}
			o := logOrderObservation{index: &logOrderIndex{evidence: e}, count: 3, limit: 4, stamp: "123", keyBytes: 512}
			streams := []map[string]any{{"stream": base, "values": []any{row(a), row(c), row(b)}}}
			if used := o.evidencePage(withOrgID(r), streams, tc.limit); used != (tc.want != nil) {
				t.Fatalf("used=%t", used)
			}
			want := tc.want
			if want == nil {
				want = []any{row(a), row(c), row(b)}
			}
			if !reflect.DeepEqual(streams[0]["values"], want) {
				t.Fatalf("got %v want %v", streams, want)
			}
		})
	}
}

// conformance: log-order-observation
func TestLogOrderEvidenceArchive(t *testing.T) {
	path := filepath.Join(t.TempDir(), "history.jsonl")
	cfg := Config{LogOrderHistory: true, LogOrderArchive: path}
	profiles := map[string]bool{}
	for _, tc := range []struct {
		tenant string
		copies int
		ok     bool
	}{
		{`"tenant":"",`, 1, true}, {`"tenant":"x",`, 1, true}, {"", 1, false}, {`"tenant":"x",`, 2, false}, {`"tenant":"x",`, 0, false},
	} {
		data := ""
		for range tc.copies {
			data += fmt.Sprintf(`{%s"timestamp":"1","stream":{"a":"b"},"entries":[{"line":"a","metadata":{"k":"v"}}]}`, tc.tenant) + "\n"
		}
		if err := os.WriteFile(path, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
		cfg.LogOrderArchiveSHA256 = fmt.Sprintf("%x", sha256.Sum256([]byte(data)))
		e, err := loadOrderEvidence(cfg)
		if (err == nil) != tc.ok {
			t.Fatalf("unexpected error %v for %+v", err, tc)
		}
		if err == nil {
			if profiles[e.profile] {
				t.Fatal("shared archive profile")
			}
			profiles[e.profile] = true
		}
	}
}

// conformance: log-order-observation
func TestLogOrderMessagePosition(t *testing.T) {
	for _, msg := range []string{`{"s\u0065q":"0"}`, `{"seq":0}`, `{"seq":"0"}`, `{"obj":{"seq":1},"seq":0}`} {
		if pos, ok := messagePosition(msg, "seq"); !ok || pos != 0 {
			t.Fatal(msg)
		}
	}
	for _, msg := range []string{`{"seq":0,"s\u0065q":2}`, `{"seq":"\u0031"}`, `{"seq":1e0}`, `{}`, `{"seq":null}`, `{"seq":0,"seq":1}`, `{"seq":0}{}`, `{"seq":0.1}`, `{"seq":-1}`, `{"seq":18446744073709551616}`, `{"seq":"01"}`, `{"seq":0`} {
		if _, ok := messagePosition(msg, "seq"); ok {
			t.Fatal(msg)
		}
	}
}

func BenchmarkLogOrderEvidence(b *testing.B) {
	for _, size := range []int{12, 64} {
		rows := make([]any, size)
		hashes := make([][32]byte, size)
		fields := map[string]string{"detected_level": "unknown"}
		for i := range rows {
			line := fmt.Sprintf(`{"seq":%d,"msg":"line"}`, size-i)
			rows[i] = []any{"1", line, map[string]any{"structuredMetadata": fields}}
			hashes[size-1-i] = archivedLog{line, fields}.fingerprint()
		}
		for _, mode := range []string{"archive", "json", "both"} {
			b.Run(fmt.Sprintf("%s/%d", mode, size), func(b *testing.B) {
				e := orderEvidence{}
				if mode != "archive" {
					e.field = "seq"
				}
				var archive [][32]byte
				if mode != "json" {
					archive = hashes
				}
				b.ReportAllocs()
				for b.Loop() {
					if positions := e.positions(rows, archive); len(positions) != size || int(positions[0]) != size-1 {
						b.Fatal("bad order")
					}
				}
			})
		}
	}
}

// conformance: log-order-observation
func TestLogOrderVerifiedPageRanks(t *testing.T) {
	if len(tiedPageRanks) != 65 {
		t.Fatal("missing verified page sizes")
	}
	for n, ranks := range tiedPageRanks {
		var seen [64]bool
		if len(ranks) != n {
			t.Fatalf("size %d has %d ranks", n, len(ranks))
		}
		for i, r := range ranks {
			if int(r) >= n || seen[r] || (n <= 12 && i != int(r)) {
				t.Fatalf("invalid rank %d at %d/%d", r, i, n)
			}
			seen[r] = true
		}
	}
	// The 13th row changes the ordering of the whole page. Verify the
	// selection boundary in both directions, including one excluded row.
	for _, direction := range []string{"forward", "backward"} {
		r := httptest.NewRequest("GET", "/?direction="+direction, nil)
		rows := make([]any, 14)
		for i := range rows {
			rows[i] = []any{"123", fmt.Sprintf(`{"seq":%d}`, (i*5)%14), map[string]any{"structuredMetadata": map[string]string{"key": "v"}}}
		}
		streams := []map[string]any{{"stream": map[string]string{"app": "api"}, "values": rows}}
		o := logOrderObservation{index: &logOrderIndex{evidence: &orderEvidence{field: "seq"}}, count: 14, limit: 15, stamp: "123", keyBytes: 512}
		if !o.evidencePage(r, streams, 13) {
			t.Fatal("verified page rejected")
		}
		got := streams[0]["values"].([]any)
		if len(got) != 13 {
			t.Fatalf("page size %d", len(got))
		}
		for i, want := range []int{12, 1, 2, 3, 4, 11, 0, 7, 8, 9, 10, 6, 5} {
			if direction == "backward" {
				want = 13 - want
			}
			if got[i].([]any)[1] != fmt.Sprintf(`{"seq":%d}`, want) {
				t.Fatalf("%s at %d: %v", direction, i, got[i])
			}
		}
	}
}

// conformance: log-order-observation
func TestLogOrderArchiveFingerprint(t *testing.T) {
	a := archivedLog{"a", map[string]string{"b": "cd", "e": "f"}}
	b := archivedLog{"a", map[string]string{"e": "f", "b": "cd"}}
	c := archivedLog{"a", map[string]string{"bc": "d", "e": "f"}}
	if a.fingerprint() != b.fingerprint() || a.fingerprint() == c.fingerprint() {
		t.Fatal("unordered or ambiguous metadata")
	}
}

// conformance: log-order-observation
func TestLogOrderArchivePin(t *testing.T) {
	const group = `{"tenant":"","timestamp":"1","stream":{"a":"b"},"entries":[{"line":"%s","metadata":{"k":"v"}},{"line":"%s","metadata":{"k":"v"}}]}`
	original := []byte(fmt.Sprintf(group, "first", "last"))
	swapped := []byte(fmt.Sprintf(group, "last", "first"))
	path := filepath.Join(t.TempDir(), "history.jsonl")
	pin := fmt.Sprintf("%X", sha256.Sum256(original))
	for _, tc := range []struct {
		name, file, pin string
		data            []byte
		ok              bool
	}{
		{"match", path, pin, original, true},
		{"reordered", path, pin, swapped, false},
		{"extra newline", path, pin, append(original, '\n'), false},
		{"no pin", path, "", original, false},
		{"no file", "", pin, original, false},
		{"short", path, pin[:63], original, false},
		{"invalid", path, "X" + pin[1:], original, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.WriteFile(path, tc.data, 0600); err != nil {
				t.Fatal(err)
			}
			e, err := loadOrderEvidence(Config{LogOrderHistory: true, LogOrderArchive: tc.file, LogOrderArchiveSHA256: tc.pin, LogOrderJSONField: "seq"})
			if (err == nil) != tc.ok || (e != nil) != tc.ok {
				t.Fatalf("evidence returned=%t err=%v", e != nil, err)
			}
		})
	}
}
