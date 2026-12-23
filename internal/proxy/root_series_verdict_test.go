package proxy

import (
	"context"
	"math/rand"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// rootPlainKey is the proof's first test of a key: a key Loki names as it is. Every other spelling (a dot, a dash, a
// space, a byte past ASCII, an empty key, a leading digit or underscore) is left to the chunks' own naming.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootPlainKey(t *testing.T) {
	for key, want := range map[string]bool{
		"req": true, "Req2": true, "a_b": true, "route": true,
		"": false, "a.b": false, "a-b": false, "a b": false, "_a": false, "1a": false, "é": false, "aé": false,
		"a\x00": false, "a/b": false, strings.Repeat("a", 256): false, strings.Repeat("a", 255): true,
	} {
		if got := rootPlainKey(key); got != want {
			t.Errorf("rootPlainKey(%q) = %v, want %v", key, got, want)
		}
	}
}

// FuzzRootPlainKey holds the key test to the sanitizing it stands for: a key it accepts is a label Loki's sanitizing
// leaves as it is, so two accepted keys are two labels.
func FuzzRootPlainKey(f *testing.F) {
	for _, seed := range []string{"req", "a.b", "a_b", "", "é", "_x", "1x", "a-b", "k\xff"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, key string) {
		if !rootPlainKey(key) {
			return
		}
		sanitized := []byte(key)
		for i, b := range sanitized {
			if (b < 'a' || b > 'z') && (b < 'A' || b > 'Z') && (b < '0' || b > '9') && b != '_' {
				sanitized[i] = '_'
			}
		}
		if string(sanitized) != key {
			t.Fatalf("%q is accepted but sanitizes to %q", key, sanitized)
		}
		if key[0] == '_' || key[0] >= '0' && key[0] <= '9' {
			t.Fatalf("%q is accepted with a leading %q", key, key[0])
		}
	})
}

// A window whose rows pass the series limit answers Loki's series-limit error from the verdict probe, beside its
// reads and without waiting for them, when its parsed keys are alike-free; every other window (a key Loki names
// alike, a key that is not plain, a listing that fails, rows within the limit) is read by the chunks and answers as
// the raw evaluator does, the same error among them.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootSeriesVerdict(t *testing.T) {
	rnd := rand.New(rand.NewSource(31))
	s := generateDynWindowScenario(rnd, "", "", "avg_over_time", "json")
	s.bare = true
	s.step, s.window = 20*time.Second, 40*time.Second
	s.start -= s.start % int64(s.step)
	s.end = s.start + int64(time.Hour)
	spread := func(n int) []vlemu.Row {
		var rows []vlemu.Row
		from, span := s.start-int64(s.window), s.end-s.start+int64(s.window)
		for i := 0; i < n; i++ {
			rows = append(rows, dynWindowRow(from+int64(i)*span/int64(n)+1, "a", "json", map[string]string{"req": "r" + strconv.Itoa(i)}, float64(i%7)))
		}
		return rows
	}
	target := "/loki/api/v1/query_range?" + url.Values{"query": {s.query()}, "start": {strconv.FormatInt(s.start/1e9, 10)},
		"end": {strconv.FormatInt(s.end/1e9, 10)}, "step": {"20"}}.Encode()
	old := maxStatsBucketResponseBytes
	maxStatsBucketResponseBytes = 256 << 10
	t.Cleanup(func() { maxStatsBucketResponseBytes = old })
	rows := spread(10_200)
	const limit = 10_000
	// keysAs answers the key listing of the verdict probe: the parsed keys it names, or a failure.
	keysAs := func(names []string, fail bool, calls *atomic.Int64, statsReads *atomic.Int64) func(http.Handler) http.Handler {
		return func(h http.Handler) http.Handler {
			inner := listing(len(rows))(h)
			return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				q := r.Form.Get("query")
				switch {
				case r.URL.Path == "/select/logsql/query" && strings.HasSuffix(q, "| field_names"):
					calls.Add(1)
					if fail {
						http.Error(w, "unsupported", http.StatusBadRequest)
						return
					}
					for _, n := range names {
						_, _ = w.Write([]byte(`{"name":"` + n + `","hits":"10200"}` + "\n"))
					}
				case r.URL.Path == "/select/logsql/stats_query_range" && strings.Contains(q, dynamicSeriesHashLabel):
					// The first reads are slow: a request that waits for them is slower than one the probe decides.
					if statsReads.Add(1) <= rootChunkReaders {
						select {
						case <-time.After(1500 * time.Millisecond):
						case <-r.Context().Done():
							return
						}
					}
					inner.ServeHTTP(w, r)
				default:
					inner.ServeHTTP(w, r)
				}
			})
		}
	}
	wantCode, want, _ := rootRunWith(t, rows, false, limit, func(h http.Handler) http.Handler { return h }, target, nil)
	if wantCode != http.StatusBadRequest {
		t.Fatalf("the raw evaluator answered %d, want its series-limit error", wantCode)
	}
	for _, tc := range []struct {
		name    string
		keys    []string
		fail    bool
		decides bool
	}{
		{"plain keys: the probe decides", []string{"__lvp_p_req", "_stream", "level"}, false, true},
		{"a key Loki names alike", []string{"__lvp_p_req", "__lvp_p_zone.code"}, false, false},
		{"a key named like a stream label", []string{"__lvp_p_req", "__lvp_p_app"}, false, false},
		{"the level key", []string{"__lvp_p_level"}, false, false},
		{"no key", nil, false, false},
		{"a listing that fails", nil, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, reads atomic.Int64
			began := time.Now()
			code, got, _ := rootRunWith(t, rows, true, limit, keysAs(tc.keys, tc.fail, &calls, &reads), target, nil)
			elapsed := time.Since(began)
			if diff := raceAnswerDiff(got, want, "$"); code != wantCode || diff != "" {
				t.Fatalf("answer %d, want %d: %s", code, wantCode, diff)
			}
			if calls.Load() == 0 {
				t.Fatalf("the probe did not list the keys")
			}
			if fast := elapsed < 1200*time.Millisecond; fast != tc.decides {
				t.Fatalf("answered in %v (reads started: %d), probe decides = %v", elapsed, reads.Load(), tc.decides)
			}
		})
	}
	t.Run("rows within the limit: no probe", func(t *testing.T) {
		var calls, reads atomic.Int64
		few := spread(1_200)
		_, _, _ = rootRunWith(t, few, true, 1_000_000, keysAs([]string{"__lvp_p_req"}, false, &calls, &reads), target, nil)
		if calls.Load() != 0 {
			t.Fatalf("the probe listed keys for %d rows within a limit of 1,000,000", len(few))
		}
	})
}

// A canonical value whose key the namer writes as the key (a plain key beside the window's stream labels) is proved;
// a key a stream label takes, a key Loki names like another label and a value the namer cannot name are not.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge, semantics/unwrap-bare-root-alike-keys-merge
func TestRootKeysAlikeFree(t *testing.T) {
	p, err := New(Config{BackendURL: "http://unused", LogLevel: "error", LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	spec := bareParserMetricCompatSpec{baseQuery: `{app="dw"} | json`, unwrapField: "amount"}
	c := rootChunkRead{spec: spec, exposure: &lineFieldExposure{jsonAll: true}}
	streams := []string{"app", "pod"}
	for _, tc := range []struct {
		name string
		keys []string
		want bool
	}{
		{"plain keys", []string{"req", "route", "status"}, true},
		{"a key a stream label takes", []string{"req", "app"}, false},
		{"the level key", []string{"level"}, false},
		{"the detected level key", []string{"detected_level"}, false},
		{"the unwrapped key", []string{"amount"}, false},
		{"a dotted key", []string{"zone.code"}, false},
		{"a dashed key", []string{"zone-code"}, false},
		{"two spellings of one label", []string{"zone_code", "zone.code"}, false},
		{"a key past ASCII", []string{"é"}, false},
		{"an empty key", []string{""}, false},
		{"no keys", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.rootKeysAlikeFree(context.Background(), c, tc.keys, streams); got != tc.want {
				t.Fatalf("alike-free = %v, want %v", got, tc.want)
			}
		})
	}
}
