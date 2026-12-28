package proxy

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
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
			if used := o.evidencePage(&Proxy{}, withOrgID(r), streams, tc.limit); used != (tc.want != nil) {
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

// conformance: log-order-observation, semantics/verified-log-order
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

// conformance: log-order-observation, semantics/verified-log-order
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
		if !o.evidencePage(&Proxy{}, r, streams, 13) {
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

// conformance: log-order-observation, semantics/verified-log-order
func TestLogOrderVerifiedIndex(t *testing.T) {
	path := filepath.Join(t.TempDir(), "proof")
	c, closeDisk := openTestIndexCacheClosable(t, path)
	cfg := Config{BackendURL: "http://localhost:9428", IndexStore: c, LogOrderHistory: true, LogOrderJSONField: "seq"}
	p := newGuardTestProxy(t, cfg)
	r := httptest.NewRequest("GET", "/?direction=backward", nil)
	r.Header.Set("X-Scope-OrgID", "one")
	r = withOrgID(r)
	o := &logOrderObservation{stream: "stored", stamp: "1", count: 2, limit: 3, keyBytes: 512, raw: [][32]byte{{1}, {2}}}
	run := func(p *Proxy, r *http.Request) {
		t.Helper()
		o.index = p.logOrder
		rows := []any{buildStreamValue("1", `{"seq":1}`, map[string]string{"a": "x"}, nil, true, true), buildStreamValue("1", `{"seq":2}`, map[string]string{"a": "x"}, nil, true, true)}
		streams := []map[string]any{{"stream": map[string]string{"app": "api"}, "values": rows}}
		if !o.evidencePage(p, r, streams, 1) || streams[0]["values"].([]any)[0].([]any)[1] != `{"seq":2}` {
			t.Fatal("wrong verified page")
		}
	}
	run(p, r)
	run(p, r)
	if p.logOrder.proofStored.Load() != 1 || p.logOrder.proofHit.Load() != 1 {
		t.Fatal("memory reuse")
	}
	closeDisk()
	cfg.IndexStore = openTestIndexCache(t, path)
	p = newGuardTestProxy(t, cfg)
	run(p, r)
	if p.logOrder.proofHit.Load() != 1 {
		t.Fatal("disk reuse")
	}
	key := o.proofKey(p, r)
	for _, bad := range [][]byte{{1, 0}, {0, 0}, {0, 3}, {1}} {
		if !p.indexStore.put(verifiedOrderKind, "one", key, bad, MetadataInventoryEntryTTL) {
			t.Fatal("seed invalid")
		}
		run(p, r)
	}
	if p.logOrder.proofInvalid.Load() != 4 {
		t.Fatal("invalid index not rejected")
	}
	o.raw[0][0]++
	run(p, r)
	p.indexStore.dropTenantScopes("one")
	run(p, r)
	other := httptest.NewRequest("GET", "/?direction=backward", nil)
	other.Header.Set("X-Scope-OrgID", "two")
	run(p, withOrgID(other))
	if p.logOrder.proofHit.Load() != 1 {
		t.Fatal("unexpected reuse after replacement, purge or tenant change")
	}
}

// conformance: log-order-observation, semantics/verified-log-order
func TestLogOrderVerifiedPeer(t *testing.T) {
	pair := indexPeerPair(t, "http://localhost:9428", true)
	r := httptest.NewRequest("GET", "/", nil)
	r.Header.Set("X-Scope-OrgID", "team")
	r = withOrgID(r)
	o := &logOrderObservation{stream: "stored", stamp: "1", count: 2, limit: 3, raw: [][32]byte{{1}, {2}}}
	a := archivedLog{"a", map[string]string{"k": "1"}}
	b := archivedLog{"b", map[string]string{"k": "1"}}
	archive := [][32]byte{a.fingerprint(), b.fingerprint()}
	rows := []any{buildStreamValue("1", b.Line, b.Metadata, nil, true, true), buildStreamValue("1", a.Line, a.Metadata, nil, true, true)}
	for _, p := range pair {
		p.logOrder.evidence = &orderEvidence{profile: "sender-A"}
	}
	o.index = pair[0].logOrder
	key := pair[0].indexStore.key(verifiedOrderKind, "team", o.proofKey(pair[0], r))
	if !pair[0].peerCache.IsOwner(key) {
		pair[0], pair[1] = pair[1], pair[0]
	}
	for i, p := range pair {
		o.index = p.logOrder
		if got := o.verifiedPositions(p, r, rows, archive, nil); !reflect.DeepEqual(got, []byte{1, 0}) || o.index.proofHit.Load() != uint64(i) {
			t.Fatalf("replica %d got %v", i, got)
		}
	}
	o.index.evidence.profile = "sender-B"
	if got := o.verifiedPositions(pair[1], r, rows, archive, nil); got == nil || o.index.proofHit.Load() != 1 {
		t.Fatal("profile isolation")
	}
	rows[0] = buildStreamValue("1", "changed", b.Metadata, nil, true, true)
	if o.verifiedPositions(pair[1], r, rows, archive, nil) != nil {
		t.Fatal("changed entry accepted")
	}
}

// conformance: log-order-observation, semantics/verified-log-order
func TestLogOrderPipelineScope(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://localhost:9428", LogOrderHistory: true, LogOrderJSONField: "seq"})
	for _, tc := range []struct {
		stage string
		ok    bool
	}{
		{` |= "a"`, true}, {` != "a"`, true}, {` | json`, true}, {` |= "ok" | json`, true},
		{` | drop key`, false}, {` | label_format app="new"`, false}, {` | json | json`, false},
		{` | json foo="x"`, false}, {` | line_format "changed"`, false}, {` |~ "foo"`, false},
	} {
		if (p.orderObservation(orderSelector+tc.stage, 4) != nil) != tc.ok {
			t.Fatal(tc.stage)
		}
	}
}

// conformance: log-order-observation, semantics/verified-log-order
func TestLogOrderFilteredArchive(t *testing.T) {
	fields := map[string]string{"key": "fixed"}
	entries := []archivedLog{{"a", fields}, {"b", fields}, {"c", fields}}
	stream := map[string]string{"app": "api"}
	group := orderGroup("", "123", stream)
	archive := [][32]byte{entries[0].fingerprint(), entries[1].fingerprint(), entries[2].fingerprint()}
	e := &orderEvidence{groups: map[[32]byte][][32]byte{group: archive}}
	o := logOrderObservation{index: &logOrderIndex{evidence: e}, count: 2, limit: 3, stamp: "123", keyBytes: 512, filtered: true}
	row := func(line string) any { return buildStreamValue("123", line, fields, nil, true, true) }
	r := httptest.NewRequest("GET", "/?direction=forward", nil)
	for _, tc := range []struct {
		line string
		ok   bool
	}{{"a", true}, {"c", false}, {"new", false}} {
		rows := []any{row("c"), row(tc.line)}
		streams := []map[string]any{{"stream": stream, "values": rows}}
		if o.evidencePage(&Proxy{}, r, streams, 1) != tc.ok {
			t.Fatal(tc.line)
		}
		if tc.ok && !reflect.DeepEqual(streams[0]["values"], []any{row("a")}) {
			t.Fatal("wrong subset order")
		}
		if !tc.ok && !reflect.DeepEqual(streams[0]["values"], rows) {
			t.Fatal("modified rejected group")
		}
	}
	if len(archive) != 3 || archive[1] != entries[1].fingerprint() {
		t.Fatal("mutated archive")
	}
}

// conformance: log-order-observation, semantics/verified-log-order
func TestLogOrderDropConstraints(t *testing.T) {
	p := newGuardTestProxy(t, Config{BackendURL: "http://localhost:9428", LogOrderHistory: true, EmitStructuredMetadata: true})
	p.logOrder.evidence = &orderEvidence{groups: map[[32]byte][][32]byte{}}
	for _, stage := range []string{" | drop key,extra", ` | drop key="fixed"`, " | drop detected_level", " | json | drop key", " | drop key | json"} {
		if p.orderObservation(orderSelector+stage, 5) != nil {
			t.Errorf("accepted %q", stage)
		}
	}
	query := orderSelector + " | drop key"
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query="+url.QueryEscape(query), nil)
	vl, err := p.translateQueryWithContext(r.Context(), query)
	if err != nil {
		t.Fatal(err)
	}
	if o, got := p.prepareLogOrderRead(r, 5, vl); o != nil || got != vl {
		t.Fatal("changed flat response")
	}
	r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
	constrained := vl + " | limit 3"
	if o, got := p.prepareLogOrderRead(r, 5, constrained); o != nil || got != constrained {
		t.Fatal("removed backend constraint")
	}
}

// conformance: log-order-observation, semantics/verified-log-order
func TestLogOrderDropArchive(t *testing.T) {
	for _, tc := range []struct{ a, b, direction, want string }{
		{"fixed", "fixed", "forward", "za"}, {"fixed", "fixed", "backward", "az"},
		{"wrong", "wrong", "forward", "az"}, {"fixed", "other", "forward", "az"},
	} {
		t.Run(tc.a+tc.b+tc.direction, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.FormValue("query"), "| delete") {
					t.Error("original field unavailable")
				}
				_, _ = fmt.Fprint(w, strings.ReplaceAll(orderFixture(tc.a, "a")+orderFixture(tc.b, "z"), "offset", "key"))
			}))
			defer srv.Close()
			p := newGuardTestProxy(t, Config{BackendURL: srv.URL, LogOrderHistory: true, LogOrderHistoryMaxPages: 16, EmitStructuredMetadata: true})
			base := map[string]string{"app": "api", "service_name": "api"}
			k := orderGroup("", "1798090200000000001", base)
			digest := func(line string) [32]byte {
				return archivedLog{line, map[string]string{"detected_level": "unknown", "key": "fixed"}}.fingerprint()
			}
			p.logOrder.evidence = &orderEvidence{groups: map[[32]byte][][32]byte{k: {digest("z"), digest("a")}}}
			query := orderSelector + " | drop key"
			r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?limit=5&direction="+tc.direction+"&query="+url.QueryEscape(query), nil)
			r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
			vl, err := p.translateQueryWithContext(r.Context(), query)
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			p.proxyLogQuery(w, r, vl)
			if got := pageMessages(t, w); got != tc.want || strings.Contains(w.Body.String(), `"key"`) {
				t.Fatalf("got %q want %q: %.450s", got, tc.want, w.Body.String())
			}
		})
	}
}

// conformance: log-order-observation, semantics/verified-log-order
func TestLogOrderCombinedRead(t *testing.T) {
	for _, tc := range []struct{ name, extra, want string }{
		{"complete", "", "z"},
		{"late", orderFixture("fixed", "b"), "a"},
		{"oversize", orderFixture("fixed", strings.Repeat("x", 70000)), "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if got := r.FormValue("limit"); got != "3" {
					t.Errorf("verification limit %q", got)
				}
				_, _ = fmt.Fprint(w, strings.ReplaceAll(orderFixture("fixed", "a")+orderFixture("fixed", "z")+tc.extra, "offset", "key"))
			}))
			defer srv.Close()
			p := newGuardTestProxy(t, Config{BackendURL: srv.URL, LogOrderHistory: true, LogOrderHistoryMaxPages: 3, EmitStructuredMetadata: true})
			e := &orderEvidence{groups: map[[32]byte][][32]byte{}}
			if !e.addGroup([]byte(`{"tenant":"","timestamp":"1798090200000000001","stream":{"app":"api","service_name":"api"},"entries":[{"line":"z","metadata":{"key":"fixed","detected_level":"unknown"}},{"line":"a","metadata":{"key":"fixed","detected_level":"unknown"}}]}`)) {
				t.Fatal("bad group")
			}
			p.logOrder.evidence = e
			query := orderSelector + " | drop key"
			r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?start=1798090200000000000&end=1798090200000000010&limit=1&direction=forward&query="+url.QueryEscape(query), nil)
			r.Header.Set("X-Loki-Response-Encoding-Flags", "categorize-labels")
			vl, err := p.translateQueryWithContext(r.Context(), query)
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			p.proxyLogQuery(w, r, vl)
			if got := pageMessages(t, w); got != tc.want || calls.Load() != 1 || strings.Contains(w.Body.String(), `"key"`) {
				t.Fatalf("got %q want %q calls %d", got, tc.want, calls.Load())
			}
			for _, budget := range []int{0, 1, 2} {
				p.logOrder.historyPages = budget
				if o, _ := p.prepareLogOrderRead(r, 1, vl); o == nil || o.combined != nil {
					t.Fatalf("exceeded %d pages", budget)
				}
			}
			p.logOrder.historyPages = 3
			e.rememberReadSize("", "1798090200000000002", map[string]string{"app": "api"}, 2)
			if o, _ := p.prepareLogOrderRead(r, 1, vl); o == nil || o.combined != nil {
				t.Fatal("ambiguous timestamp")
			}
		})
	}
}

// conformance: semantics/verified-first-last, log-order-observation
func TestLogOrderMetricOrderFields(t *testing.T) {
	for _, tc := range []struct {
		line             string
		sample, position bool
	}{
		{`{"ms":12,"seq":"18446744073709551615"}`, true, true},
		{`{"ms":"0","s\u0065q":"9007199254740993"}`, true, true},
		{`{"ms":1,"seq":1,"s\u0065q":2}`, true, false},
		{`{"ms":1,"ms":2,"seq":1}`, false, true},
		{`{"ms":1,"seq":"01"}`, true, false},
		{`{"ms":1,"seq":18446744073709551616}`, true, false},
		{`{"ms":1,"a":{"seq":1}}`, true, false},
		{`{"ms":1,"seq":1}{}`, false, false},
		{"{\"ms\":1,\"seq\":1,\"str\":\"\xff\"}", false, false},
	} {
		v, r := inspectOrderFields(tc.line, "ms", "seq")
		if v.valid() != tc.sample || r.valid() != tc.position {
			t.Fatalf("%q: %+v %+v", tc.line, v, r)
		}
	}
	v, r := inspectOrderFields(`{"seq":"9007199254740993"}`, "seq", "seq")
	if !v.valid() || v.number != 9007199254740993 || v != r {
		t.Fatal(v, r)
	}
	if orderRanks([]uint64{3, 1, 3}) != nil {
		t.Fatal("duplicate ranks accepted")
	}
	if got := orderRanks([]uint64{1<<53 + 1, 1 << 53, 0}); !reflect.DeepEqual(got, []byte{2, 1, 0}) {
		t.Fatal(got)
	}
}

func BenchmarkLogOrderMetricFields(b *testing.B) {
	line := `{"caller":"loop/step.go:100","msg":"example","job":"worker","lane":"0","seq":"9007199254740993","zone":"東京","ms":46}`
	b.Run("separate", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			messagePosition(line, "ms")
			messagePosition(line, "seq")
		}
	})
	b.Run("together", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			inspectOrderFields(line, "ms", "seq")
		}
	})
}

// conformance: log-order-observation, semantics/verified-log-order
func TestLogOrderArchiveRestart(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "archive")
	disk := filepath.Join(dir, "index")
	raw := []byte(`{"tenant":"one","timestamp":"1","stream":{"app":"api"},"entries":[{"line":"a","metadata":{"k":"v"}},{"line":"b","metadata":{"k":"v"}}]}`)
	write := func(data []byte) {
		t.Helper()
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(raw)
	store, closeDisk := openTestIndexCacheClosable(t, disk)
	cfg := Config{BackendURL: "http://localhost:9428", LogOrderHistory: true, IndexStore: store,
		LogOrderArchive: path, LogOrderArchiveSHA256: fmt.Sprintf("%x", sha256.Sum256(raw))}
	p := newGuardTestProxy(t, cfg)
	check := func(tenant, first string, want bool) {
		t.Helper()
		r := httptest.NewRequest("GET", "/?direction=forward", nil)
		r.Header.Set("X-Scope-OrgID", tenant)
		o := &logOrderObservation{index: p.logOrder, stream: "stored", stamp: "1", count: 2, limit: 3, keyBytes: 512, raw: [][32]byte{{1}, {2}}}
		row := func(line string) any {
			return buildStreamValue("1", line, map[string]string{"k": "v"}, nil, true, true)
		}
		streams := []map[string]any{{"stream": map[string]string{"app": "api"}, "values": []any{row(first), row("a")}}}
		if ok := o.evidencePage(p, withOrgID(r), streams, 1); ok != want || ok && streams[0]["values"].([]any)[0].([]any)[1] != "a" {
			t.Fatalf("tenant=%s row=%s accepted=%v", tenant, first, ok)
		}
	}
	check("one", "b", true)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	check("one", "b", true)
	closeDisk()
	cfg.IndexStore = openTestIndexCache(t, disk)
	if _, err := loadOrderEvidence(cfg); err == nil {
		t.Fatal("missing archive accepted")
	}
	write(append(raw, '\n'))
	if _, err := loadOrderEvidence(cfg); err == nil {
		t.Fatal("changed publication accepted")
	}
	write(raw)
	p = newGuardTestProxy(t, cfg)
	check("one", "b", true)
	check("two", "b", false)
	check("one", "replaced", false)
	if p.logOrder.proofHit.Load() != 1 {
		t.Fatal("expected only the restored group to reuse the disk index")
	}
}
