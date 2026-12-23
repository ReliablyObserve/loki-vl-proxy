package proxy

import (
	"context"
	stdjson "encoding/json"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// rootSafeKey is the proof's first test of a key: printable ASCII with none of the characters the canonical value's own
// syntax uses. Any other key is left to the chunks' own naming.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootSafeKey(t *testing.T) {
	for key, want := range map[string]bool{
		"req": true, "Req2": true, "a_b": true, "a.b": true, "a-b": true, "_a": true, "1a": true, "service.name": true,
		"": false, "a b": false, "é": false, "aé": false, "a\x00": false, "a,b": false, "a=b": false, "a\"b": false,
		"a}": false, "a{": false, "a\\b": false, "a\tb": false,
	} {
		if got := rootSafeKey(key); got != want {
			t.Errorf("rootSafeKey(%q) = %v, want %v", key, got, want)
		}
	}
}

// FuzzRootKeysAlikeFree holds the proof to what it stands for: for any key set it accepts, two canonical values that
// differ in the keys they hold (each key absent, or one of two values) are named as two different Loki label sets.
func FuzzRootKeysAlikeFree(f *testing.F) {
	for _, seed := range []string{"req,route", "a.b,a_b", "level,level_extracted", "app,app_extracted", "service.name", "a-b,a_b,a.b", "x,,y", "é"} {
		f.Add(seed)
	}
	p, err := New(Config{BackendURL: "http://unused", LogLevel: "error", LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
	if err != nil {
		f.Fatal(err)
	}
	defer closeTestProxy(p)
	spec := bareParserMetricCompatSpec{baseQuery: `{app="dw"} | json`, unwrapField: "amount"}
	c := rootChunkRead{spec: spec, exposure: &lineFieldExposure{jsonAll: true}}
	streams := []string{"app", "level", "pod", "service_name"}
	f.Fuzz(func(t *testing.T, raw string) {
		keys := strings.Split(raw, ",")
		if len(keys) > 4 {
			keys = keys[:4]
		}
		ctx := context.Background()
		if !p.rootKeysAlikeFree(ctx, c, keys, streams) {
			return
		}
		n := p.newRootNamer(ctx, c.exposure, c.spec)
		defer n.close()
		stream := rootVerdictStream(streams)
		seen := map[string]string{}
		total := 1
		for range keys {
			total *= 3
		}
		for code := 0; code < total; code++ {
			fields := []string{`level="info"`, `detected_level="info"`, `_stream=` + strconv.Quote(stream)}
			rest := code
			for _, key := range keys {
				if key == spec.unwrapField {
					rest /= 3
					continue
				}
				switch rest % 3 {
				case 1:
					fields = append(fields, rootVerdictKeyPrefix+key+`="a"`)
				case 2:
					fields = append(fields, rootVerdictKeyPrefix+key+`="b"`)
				}
				rest /= 3
			}
			sort.Strings(fields)
			value := "{" + strings.Join(fields, ",") + "}"
			metric, ok := n.metric(value)
			if !ok {
				t.Fatalf("keys %q accepted, but %s cannot be named", keys, value)
			}
			names := make([]string, 0, len(metric))
			for name, v := range metric {
				names = append(names, strconv.Quote(name)+"="+strconv.Quote(v))
			}
			sort.Strings(names)
			text := strings.Join(names, ",")
			if other, dup := seen[text]; dup && other != value {
				t.Fatalf("keys %q accepted, but %s and %s are both %s", keys, other, value, text)
			}
			seen[text] = value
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
	enableRootSeriesVerdict(t)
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
	keysAs := func(names []string, fail, cut bool, calls, statsReads, served *atomic.Int64) func(http.Handler) http.Handler {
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
					if cut {
						// A listing cut inside a row: the rows before it prove nothing about the keys after it.
						_, _ = w.Write([]byte(`{"name":"__lvp_p_re`))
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
					served.Add(1)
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
	manyKeys := make([]string, 0, 20_000)
	for i := 0; i < 20_000; i++ {
		manyKeys = append(manyKeys, "__lvp_p_key_"+strconv.Itoa(100000+i)+"_padding")
	}
	for _, tc := range []struct {
		name    string
		keys    []string
		fail    bool
		cut     bool
		outcome string
	}{
		{"plain keys: the probe decides", []string{"__lvp_p_req", "_stream", "level"}, false, false, "over"},
		{"a dotted key beside a plain one", []string{"__lvp_p_req", "__lvp_p_zone.code"}, false, false, "over"},
		{"two keys Loki names alike", []string{"__lvp_p_req", "__lvp_p_zone.code", "__lvp_p_zone_code"}, false, false, "unproved"},
		{"a key a stream label takes (renamed)", []string{"__lvp_p_req", "__lvp_p_app"}, false, false, "over"},
		{"a key and its renamed spelling", []string{"__lvp_p_app", "__lvp_p_app_extracted"}, false, false, "unproved"},
		{"the level key (the stored level takes level_extracted)", []string{"__lvp_p_level"}, false, false, "unproved"},
		{"the level key and its renamed spelling", []string{"__lvp_p_level", "__lvp_p_level_extracted"}, false, false, "unproved"},
		{"no key", nil, false, false, "unproved"},
		{"a listing that fails", nil, true, false, "failed"},
		{"a listing cut inside a row proves nothing", []string{"__lvp_p_req"}, false, true, "failed"},
		{"a listing past the bytes read proves nothing", manyKeys, false, false, "failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls, reads, served atomic.Int64
			code, got, _, outcomes, _ := rootRunOutcomes(t, rows, limit, keysAs(tc.keys, tc.fail, tc.cut, &calls, &reads, &served), target)
			if diff := raceAnswerDiff(got, want, "$"); code != wantCode || diff != "" {
				t.Fatalf("answer %d, want %d: %s", code, wantCode, diff)
			}
			if calls.Load() == 0 {
				t.Fatalf("the probe did not list the keys")
			}
			if outcomes["eligible"] != 1 || outcomes[tc.outcome] != 1 || len(outcomes) != 2 {
				t.Fatalf("verdict stage outcomes %v, want eligible and one %q", outcomes, tc.outcome)
			}
			// A verdict from the probe cancels the slow first reads: none of them is served.
			if tc.outcome == "over" && served.Load() != 0 {
				t.Fatalf("%d chunk reads were served after the probe decided", served.Load())
			}
		})
	}
	t.Run("rows within the limit: no probe", func(t *testing.T) {
		var calls, reads, served atomic.Int64
		few := spread(1_200)
		_, _, _, outcomes, _ := rootRunOutcomes(t, few, 1_000_000, keysAs([]string{"__lvp_p_req"}, false, false, &calls, &reads, &served), target)
		if calls.Load() != 0 || len(outcomes) != 0 {
			t.Fatalf("the probe listed keys for %d rows within a limit of 1,000,000", len(few))
		}
	})
}

// A key set whose keys the namer writes as one new label each, all different, is proved (a renamed key included: a
// stream label's name takes the _extracted suffix); two keys Loki names alike, a key beside its own renamed spelling and
// a value the namer cannot name are not.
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
	streams := []string{"app", "pod", "service_name"}
	for _, tc := range []struct {
		name string
		keys []string
		want bool
	}{
		{"plain keys", []string{"req", "route", "status"}, true},
		{"a key a stream label takes", []string{"req", "app"}, true},
		{"a key and its renamed spelling", []string{"app", "app_extracted"}, false},
		{"the level key", []string{"level"}, false},
		{"the level key and its renamed spelling", []string{"level", "level_extracted"}, false},
		{"the detected level key", []string{"detected_level"}, false},
		{"the unwrapped key alone", []string{"amount"}, false},
		{"the unwrapped key beside another", []string{"amount", "req"}, true},
		{"a dotted key", []string{"zone.code"}, true},
		{"a dotted key naming a stream label", []string{"service.name"}, true},
		{"a dashed key", []string{"zone-code"}, true},
		{"two spellings of one label", []string{"zone_code", "zone.code"}, false},
		{"three spellings of one label", []string{"zone-code", "zone_code", "zone.code"}, false},
		{"the same key twice", []string{"req", "req"}, false},
		{"a key past ASCII", []string{"é"}, false},
		{"a key with a comma", []string{"a,b"}, false},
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

// rootRunOutcomes runs one request through the bucket merge and returns its answer with the outcomes the verdict
// probe recorded (the internal operation bare_root_series_verdict, by outcome).
func rootRunOutcomes(t *testing.T, rows []vlemu.Row, seriesLimit int, wrap func(http.Handler) http.Handler, target string) (int, any, map[string]int, map[string]int, []byte) {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}
	backend := httptest.NewServer(wrap(emu.Handler()))
	defer backend.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, MaxStatsQuerySeries: seriesLimit}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	res := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "0"})
	var decoded any
	_ = stdjson.Unmarshal(res.Body.Bytes(), &decoded)
	sortMatrix(decoded)
	w := httptest.NewRecorder()
	p.metrics.Handler(w, httptest.NewRequest("GET", "/metrics", nil))
	outcomes := map[string]int{}
	for _, m := range verdictStageRE.FindAllStringSubmatch(w.Body.String(), -1) {
		n, _ := strconv.Atoi(m[2])
		outcomes[m[1]] = n
	}
	return res.Code, decoded, shadowCounts(t, p), outcomes, res.Body.Bytes()
}

var verdictStageRE = regexp.MustCompile(`loki_vl_proxy_internal_operation_total\{operation="bare_root_series_verdict",outcome="([a-z_]+)"\} (\d+)`)

// enableRootSeriesVerdict turns the verdict probe on for a test: it ships off (rootSeriesVerdictOn).
func enableRootSeriesVerdict(t *testing.T) {
	t.Helper()
	old := rootSeriesVerdictOn
	rootSeriesVerdictOn = true
	t.Cleanup(func() { rootSeriesVerdictOn = old })
}

// The probe ships off: a window over the series limit is read by the chunks alone, with no count and no key listing,
// and the verdict stage records nothing.
//
// conformance: semantics/unwrap-bare-root-series-bucket-merge
func TestRootSeriesVerdictShipsOff(t *testing.T) {
	if rootSeriesVerdictOn {
		t.Fatal("the verdict probe is on by default")
	}
}
