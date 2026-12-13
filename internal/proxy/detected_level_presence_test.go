package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translator"
)

// The presence probe is one stats query with a count per stored level field,
// per body key and for the escape flag, in mask order; the body counts look
// only at rows no definite stored level decides.
func TestLevelPresenceQuery(t *testing.T) {
	query := levelPresenceQuery(`env:="production"`)
	if n := strings.Count(query, "count() if ("); n != levelPresenceMaskLen() || n != 31 {
		t.Fatalf("%d counts, want 31 (16 stored fields, 14 body keys, 1 escape flag)", n)
	}
	for _, want := range []string{
		`env:="production" | format if (detected_level:* OR level:* OR LEVEL:* OR Level:* OR ` + "`log.level`" + `:* OR SEVERITY:* OR Severity:* OR SeverityText:* OR lvl:* OR LVL:* OR Lvl:* OR Severity_Text:* OR SEVERITY_TEXT:*) "1" as __p_h | stats `,
		`count() if (detected_level:*) as p0, count() if (level:*) as p1,`,
		`count() if (severity_number:*) as p15, count() if (-__p_h:* _msg:"level") as p16,`,
		`count() if (-__p_h:* _msg:"log" _msg:"level") as p19,`,
		`count() if (-__p_h:* _msg:"severity_text") as p27,`,
		`count() if (-__p_h:* _msg:*"\\u"*) as p30`,
	} {
		if !strings.Contains(query, want) {
			t.Errorf("probe lacks %s:\n%s", want, query)
		}
	}
	// severity, severity_text and severity_number do not decide a row by
	// themselves (a synthesised value does not), so they stay out of the filter
	// that restricts the body counts.
	for _, name := range []string{"severity:*", "severity_text:*", "severity_number:*"} {
		if strings.Contains(query[:strings.Index(query, " | stats ")], " "+name) || strings.Contains(query[:strings.Index(query, " | stats ")], "("+name) {
			t.Errorf("the deciding filter holds %s", name)
		}
	}
	if len(query) > 1500 {
		t.Errorf("probe is %d bytes", len(query))
	}
}

func TestLevelPresenceFromMask(t *testing.T) {
	mask := func(stored, body []string, escaped bool) string {
		m := []byte(strings.Repeat("0", levelPresenceMaskLen()))
		for _, name := range stored {
			m[indexOf(levelPresenceStored, name)] = '1'
		}
		for _, key := range body {
			m[len(levelPresenceStored)+indexOf(levelPresenceBody, key)] = '1'
		}
		if escaped {
			m[len(m)-1] = '1'
		}
		return string(m)
	}
	for _, tc := range []struct {
		name         string
		mask         string
		stored, body []string
	}{
		{"nothing", mask(nil, nil, false), nil, nil},
		{"level field and key", mask([]string{"level"}, []string{"level"}, false), []string{"level"}, []string{"level"}},
		{"priority order", mask([]string{"severity_number", "level", "detected_level"}, []string{"lvl", "severity"}, false),
			[]string{"detected_level", "level", "severity_number"}, []string{"severity", "lvl"}},
		// unpack_json decodes an escaped key, which no word test sees.
		{"escape makes every key present", mask([]string{"level"}, nil, true), []string{"level"}, translator.DetectedLevelBodyKeys()},
	} {
		got := levelPresenceFromMask(tc.mask)
		if !reflect.DeepEqual(got.Stored, tc.stored) || !reflect.DeepEqual(got.BodyKeys, tc.body) {
			t.Errorf("%s: got %v / %v, want %v / %v", tc.name, got.Stored, got.BodyKeys, tc.stored, tc.body)
		}
	}
	if got := orMasks("0101", "0011"); got != "0111" {
		t.Errorf("orMasks = %s", got)
	}
	if got := orMasks("", "0011"); got != "0011" {
		t.Errorf("orMasks with the empty mask = %s", got)
	}
}

func indexOf(list []string, name string) int {
	for i, item := range list {
		if item == name {
			return i
		}
	}
	panic(name)
}

// A key that occurs on a single late line of the window is still read: the
// pruned chain lists every key the window holds, so the answer is Loki's.
// conformance: semantics/json-metric-detected-level-derivation
func TestDetectedLevelPresenceKeepsAKeyOfOneLateLine(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	var rows []pushdownRow
	for i := 0; i < 40; i++ {
		rows = append(rows, pushdownRow{ts: s0.Add(6*time.Minute + time.Duration(i)*time.Second), stream: map[string]string{"app": "api", "env": "prod"}, msg: `{"level":"info","n":` + strconv.Itoa(i) + `}`})
	}
	rows = append(rows, pushdownRow{ts: s0.Add(9*time.Minute + 30*time.Second), stream: map[string]string{"app": "api", "env": "prod"}, msg: `{"severity":"ERROR","n":41}`})
	srv, fake := newPushdownFakeVL(t, rows, nil)
	fake.presence = true
	p := newFilterPushdownProxy(t, srv.URL)
	fake.stored = p.labelTranslator.ToVL
	end := s0.Add(10 * time.Minute)
	code, got, body := detectedLevelQuery(t, p, `sum by (detected_level) (count_over_time({env="prod"} | json | drop __error__ [5m]))`, end, end, time.Minute)
	want := map[string]map[int64]string{
		canonicalLabelsKey(map[string]string{"detected_level": "info"}):  {end.Unix(): "40"},
		canonicalLabelsKey(map[string]string{"detected_level": "error"}): {end.Unix(): "1"},
	}
	if code != http.StatusOK || !reflect.DeepEqual(got, want) {
		t.Fatalf("status %d %.200s, got %v, want %v", code, body, got, want)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	// the stored-level attempt first (no row has a stored level), then the chain
	if chain := chainStatsCalls(fake.stats); len(chain) != 1 || !strings.Contains(chain[0], `fields (level, severity) result_prefix "__j_"`) {
		t.Fatalf("expected the chain to unpack exactly level and severity: %v", fake.stats)
	}
	if fake.raw != 0 {
		t.Fatalf("the raw-row evaluator answered (%d)", fake.raw)
	}
}

// A probe that fails, or answers with something other than its counts, leaves
// the full chain (correct, slower), and nothing is remembered.
// conformance: semantics/json-metric-detected-level-derivation
func TestDetectedLevelPresenceProbeFailureKeepsFullChain(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	end := s0.Add(2 * time.Minute)
	row := pushdownRow{ts: s0.Add(100 * time.Second), stream: map[string]string{"app": "api", "env": "prod"}, msg: `{"msg":"x","severity":"error"}`}
	want := map[string]map[int64]string{canonicalLabelsKey(map[string]string{"detected_level": "error"}): {end.Unix(): "1"}}
	for _, tc := range []struct {
		name string
		set  func(f *pushdownFakeVL)
	}{
		{"backend error", func(f *pushdownFakeVL) { f.presence, f.presenceFail = true, true }},
		{"no counts", func(f *pushdownFakeVL) {}},
		{"short row", func(f *pushdownFakeVL) {
			f.presence, f.presenceLine = true, func(string) string { return `{"p0":"1"}` + "\n" }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, fake := newPushdownFakeVL(t, []pushdownRow{row}, nil)
			tc.set(fake)
			p := newFilterPushdownProxy(t, srv.URL)
			fake.stored = p.labelTranslator.ToVL
			if code, got, body := detectedLevelQuery(t, p, `sum by (detected_level) (count_over_time({env="prod"} | json | drop __error__ [5m]))`, end, end, time.Minute); code != http.StatusOK || !reflect.DeepEqual(got, want) {
				t.Fatalf("status %d %.200s, got %v, want %v", code, body, got, want)
			}
			calls := func() (probes int, statsQueries []string) {
				fake.mu.Lock()
				defer fake.mu.Unlock()
				return len(fake.presenceCalls), append([]string(nil), fake.stats...)
			}
			probes, stats := calls()
			for _, q := range chainStatsCalls(stats) {
				if !strings.Contains(q, levelChain) {
					t.Fatalf("a stats query without the full chain:\n%s", q)
				}
			}
			if probes != 1 {
				t.Fatalf("%d presence probes, want 1", probes)
			}
			// Nothing was remembered: asking again probes again.
			fake.presenceFail = false
			p.detectedLevelPresence(context.Background(), presenceBase(levelPresenceQuery(`app:="api"`)), s0, end)
			if probes, _ = calls(); probes != 2 {
				t.Fatalf("%d presence probes after the second request, want 2", probes)
			}
		})
	}
}

// A mask that says a key is absent is only as good as the part of the window
// it was measured over: lines for recent timestamps may still arrive, so the
// part of a window younger than -parse-risk-probe-settle is probed on every
// request and never remembered. A line that appears there after an earlier
// request is seen by the next.
// conformance: semantics/json-metric-detected-level-derivation
func TestDetectedLevelPresenceNeverTrustsRecentAbsence(t *testing.T) {
	now := time.Now()
	var lines []jsonVolumeLine
	for i := 0; i < 10; i++ {
		lines = append(lines, jsonVolumeLine{ts: now.Add(-9*time.Minute + time.Duration(i)*time.Second), msg: `{"level":"info","n":` + strconv.Itoa(i) + `}`})
	}
	srv, fake := newJSONVolumeFakeVL(t, lines)
	fake.presence = true
	p := newSlidingTestProxy(t, srv.URL)
	start, end := now.Add(-10*time.Minute), now.Add(-time.Minute)
	ask := func() *translator.DetectedLevelPresence {
		t.Helper()
		got := p.detectedLevelPresence(context.Background(), `app:="api"`, start, end)
		if got == nil {
			t.Fatal("no presence")
		}
		return got
	}
	if got := ask(); !reflect.DeepEqual(got.BodyKeys, []string{"level"}) || len(got.Stored) != 0 {
		t.Fatalf("first request: %v / %v", got.Stored, got.BodyKeys)
	}
	// A line for a recent timestamp inside the window, with a key none had.
	fake.mu.Lock()
	fake.lines = append(fake.lines, jsonVolumeLine{ts: now.Add(-3 * time.Minute), msg: `{"severity":"error"}`})
	fake.mu.Unlock()
	if got := ask(); !reflect.DeepEqual(got.BodyKeys, []string{"level", "severity"}) {
		t.Fatalf("a key that first appeared in recent lines was missed: %v", got.BodyKeys)
	}
}

// The part of a window that was checked long ago must not look checked now:
// extending a remembered window leaves the entry's expiry where the first
// check set it, so a window kept alive by a refreshing dashboard is still
// checked again in full once the entry ages out.
func TestCoveredWindowProbeKeepsTheAgeOfTheCheck(t *testing.T) {
	srv, _ := newJSONVolumeFakeVL(t, nil)
	p := newSlidingTestProxy(t, srv.URL)
	s0 := time.Unix(1700000400, 0).UTC()
	var checked []time.Duration // the length of each window a check ran over
	probe := func(to time.Duration) {
		t.Helper()
		if _, _, err := p.coveredWindowProbe(context.Background(), "age-test", s0, s0.Add(to), func(from, end time.Time, acc string) (string, bool, error) {
			checked = append(checked, end.Sub(from))
			return acc, false, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	age := func(d time.Duration) { t.Cleanup(cache.AdvanceClockForTesting(d)) }
	p.parseRiskProbeCacheTTL = 5 * time.Minute
	probe(30 * time.Minute)
	age(2 * time.Minute)
	probe(40 * time.Minute) // extends: only the new ten minutes are checked
	age(4 * time.Minute)
	probe(40 * time.Minute) // the entry is six minutes old, past its five: checked again in full
	want := []time.Duration{30 * time.Minute, 10 * time.Minute, 40 * time.Minute}
	if !reflect.DeepEqual(checked, want) {
		t.Fatalf("checked windows %v, want %v", checked, want)
	}
}

// The native route (a plain selector grouped by detected_level, what Logs
// Drilldown sends) gets its chain from the translator in full; the request
// that carries it is narrowed to the window's fields and keys on its way to
// VictoriaLogs, and the answer does not change.
// conformance: semantics/detected-level-pipes-known-differences
func TestDetectedLevelPresenceNativeRoute(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	query := `sum by (detected_level) (count_over_time({app="api"}[1m]))`
	run := func(presence bool) (map[string]map[int64]string, []string, int) {
		srv, fake := newJSONVolumeFakeVL(t, jsonVolumeFixture(s0))
		fake.presence = presence
		p := newSlidingTestProxy(t, srv.URL)
		got := runJSONVolumeQueryRange(t, p, query, s0.Add(time.Minute), s0.Add(5*time.Minute), time.Minute)
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return got, append([]string(nil), fake.statsCalls...), len(fake.presenceCalls)
	}
	full, fullStats, _ := run(false)
	pruned, prunedStats, probes := run(true)
	if !reflect.DeepEqual(pruned, full) {
		t.Fatalf("pruned chain changed the answer\n got: %v\nwant: %v", pruned, full)
	}
	if probes != 1 || len(prunedStats) != 1 || len(fullStats) != 1 {
		t.Fatalf("presence probes %d, stats queries %d (full %d)", probes, len(prunedStats), len(fullStats))
	}
	if len(prunedStats[0])*2 > len(fullStats[0]) || !strings.Contains(prunedStats[0], `fields (level) result_prefix "__j_"`) {
		t.Fatalf("the chain was not pruned (%d bytes against %d):\n%s", len(prunedStats[0]), len(fullStats[0]), prunedStats[0])
	}
}

// A dashboard refreshing a relative range moves its window forward every few
// seconds: a refresh checks only the part younger than the settle horizon
// (plus what the clock moved), not the hour behind it.
func TestCoveredWindowProbeRefreshChecksOnlyTheRecentTail(t *testing.T) {
	srv, _ := newJSONVolumeFakeVL(t, nil)
	p := newSlidingTestProxy(t, srv.URL)
	now := time.Now()
	var checked []time.Duration
	probe := func(shift time.Duration) {
		t.Helper()
		if _, _, err := p.coveredWindowProbe(context.Background(), "refresh-test", now.Add(-time.Hour+shift), now.Add(shift), func(from, end time.Time, acc string) (string, bool, error) {
			checked = append(checked, end.Sub(from))
			return acc, false, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	probe(0)
	probe(5 * time.Second)
	probe(10 * time.Second)
	probe(15 * time.Second)
	if len(checked) != 4 || checked[0] != time.Hour {
		t.Fatalf("checked windows %v", checked)
	}
	for i, got := range checked[1:] {
		// the settle horizon, the seconds the window moved, and the step's slack
		if limit := p.parseRiskProbeSettle + time.Duration(i+1)*5*time.Second + time.Second; got > limit {
			t.Errorf("refresh %d checked %v, more than the %v the horizon allows", i+1, got, limit)
		}
	}
}

// Two callers of one tenant who may see different data (forwarded
// credentials, routing) never share a remembered window: a mask or verdict
// measured for the narrower scope says nothing about the wider.
func TestCoveredWindowProbeKeepsScopesApart(t *testing.T) {
	srv, _ := newJSONVolumeFakeVL(t, nil)
	p := newSlidingTestProxy(t, srv.URL)
	p.forwardHeaders = []string{"Authorization"}
	scoped := func(token string) context.Context {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		r.Header.Set("X-Scope-OrgID", "0")
		r.Header.Set("Authorization", token)
		return withOrgID(r).Context()
	}
	s0 := time.Unix(1700000400, 0).UTC()
	checks := 0
	probe := func(ctx context.Context) {
		t.Helper()
		if _, _, err := p.coveredWindowProbe(ctx, "scope-test", s0, s0.Add(30*time.Minute), func(_, _ time.Time, acc string) (string, bool, error) {
			checks++
			return acc, false, nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	probe(scoped("Bearer narrow"))
	probe(scoped("Bearer wide"))
	probe(scoped("Bearer narrow"))
	if checks != 2 {
		t.Fatalf("%d checks, want 2: the second scope must not reuse the first's window, the third must reuse its own", checks)
	}
}

// A request holding the chain twice (two segments, perhaps on different
// bases) keeps both full: the mask of the first base says nothing about the
// second.
func TestPruneLevelChainLeavesTwoChainsAlone(t *testing.T) {
	srv, fake := newJSONVolumeFakeVL(t, nil)
	fake.presence = true
	p := newSlidingTestProxy(t, srv.URL)
	chain := fullLevelChain()
	for _, tc := range []struct {
		name, query string
		pruned      bool
	}{
		{"one chain", `app:="a" ` + chain + ` | stats by (detected_level) count()`, true},
		{"two chains", `app:="a" ` + chain + ` | stats by (detected_level) count() ||| app:="b" ` + chain + ` | stats by (detected_level) count()`, false},
	} {
		params := url.Values{"query": {tc.query}, "start": {"2023-11-14T22:00:00Z"}, "end": {"2023-11-14T22:30:00Z"}}
		out, _ := p.pruneLevelChain(context.Background(), "/select/logsql/stats_query_range", params)
		got := out.Get("query")
		if (got != tc.query) != tc.pruned {
			t.Errorf("%s: pruned=%v, want %v", tc.name, got != tc.query, tc.pruned)
		}
	}
	// an instant query has no window to probe
	params := url.Values{"query": {`app:="a" ` + chain + ` | stats by (detected_level) count()`}, "time": {"2023-11-14T22:30:00Z"}}
	if got, _ := p.pruneLevelChain(context.Background(), "/select/logsql/stats_query", params); got.Get("query") != params.Get("query") {
		t.Errorf("an instant query was changed")
	}
}

// conformance: severity-detected-level-derivation, semantics/regexp-line-filter-exact-below-vl-1-56, semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-cold-tier-inexact-below-vl-1-56
func TestLevelChainLocatorUsesTypedPipes(t *testing.T) {
	chain := fullLevelChain()
	query := `app:="a" ~"(?s)x." ` + chain + ` | stats by (detected_level) count() as c`
	for _, text := range []string{query, logsql.GuardRegexpExact(query), logsql.GuardRegexpNewlines(query),
		logsql.GuardRegexpExact(`padding:="` + strings.Repeat("x", 8193) + `" ` + query)} {
		loc, ok := locateLevelChain(context.Background(), text)
		if !ok || loc.shared != nil || !strings.Contains(loc.rest, "| stats ") {
			t.Fatalf("a complete generated chain was not located: found=%t", ok)
		}
		before := text
		if _, ok := loc.splice("", strings.TrimSuffix(chain, levelChainDelete), loc.rest); !ok || text != before {
			t.Fatal("splicing failed or mutated its input")
		}
	}
	canonical, err := logsql.Parse(`* ` + chain)
	if err != nil {
		t.Fatal(err)
	}
	canonicalChain := strings.TrimPrefix(canonical.String(), "* ")
	if _, ok := locateLevelChain(t.Context(), `app:="a" `+canonicalChain+` | stats count()`); !ok {
		t.Fatal("the complete printed chain was not recognized")
	}
	for name, text := range map[string]string{
		"literal only":     `app:="a" | format ` + strconv.Quote(chain) + ` as copied | stats count()`,
		"unknown pipe":     `app:="a" | future_unknown_pipe ` + chain + ` | stats count()`,
		"two raw chains":   `app:="a" ` + chain + " " + chain + ` | stats count()`,
		"mixed spellings":  `app:="a" ` + chain + " " + canonicalChain + ` | stats count()`,
		"printed then raw": `app:="a" ` + canonicalChain + " " + chain + ` | stats count()`,
		"incomplete chain": `app:="a" ` + strings.Replace(chain, "as __dl_s", "as another_s", 1) + ` | stats count()`,
	} {
		if _, ok := locateLevelChain(context.Background(), text); ok {
			t.Errorf("%s was mistaken for one complete generated chain", name)
		}
	}
}

// conformance: severity-detected-level-derivation, semantics/regexp-line-filter-exact-below-vl-1-56, semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-cold-tier-inexact-below-vl-1-56
func TestPruneGuardedLevelChainProfiles(t *testing.T) {
	for _, version := range []string{"v1.49.0", "v1.56.0"} {
		for _, cold := range []bool{false, true} {
			for _, shared := range []*translate.SharedUnpack{nil, {Keys: []string{"latency", "amount"}}} {
				srv, fake := newJSONVolumeFakeVL(t, nil)
				fake.presence = true
				p := newSlidingTestProxy(t, srv.URL)
				t.Cleanup(func() { _ = p.Shutdown(context.Background()); p.cache.Close() })
				p.setReleaseForTest(version)
				if cold {
					p.coldRouter = &ColdRouter{}
					t.Cleanup(func() { p.coldRouter = nil })
				}
				ctx := context.Background()
				chain := fullLevelChain()
				if shared != nil {
					ctx = withLevelSharedUnpack(ctx, shared)
					chain = translate.BuildDetectedLevelChainShared(translate.DetectedLevelFieldNames, translate.DetectedLevelChainGrouping, nil, shared)
				}
				guard := logsql.GuardRegexpNewlines
				if p.exactRegexps() {
					guard = logsql.GuardRegexpExact
				}
				query := guard(`app:="a" ~"(?s)x." ` + chain + ` | stats by (detected_level) count() as c`)
				loc, ok := locateLevelChain(ctx, query)
				if !ok {
					t.Fatal("guarded chain not found before phasing")
				}
				phased := withWindowPhaseFilter(ctx, query, time.Unix(1700000017, 0), 10*time.Minute, 5*time.Minute)
				phaseLoc, ok := locateLevelChain(ctx, phased)
				if !ok || phaseLoc.base != loc.base {
					t.Fatal("phase placement changed the presence probe's base")
				}
				parsed, err := logsql.Parse(phased)
				if err != nil {
					t.Fatal(err)
				}
				boundaryText, boundary := phaseLoc.phaseBoundary(phased)
				prefix, err := logsql.Parse(strings.TrimSpace(boundaryText[:boundary]))
				if err != nil {
					t.Fatal(err)
				}
				end := len(prefix.Pipes)
				if end >= len(parsed.Pipes) {
					t.Fatal("phase did not follow one complete chain")
				}
				if phase, ok := parsed.Pipes[end].(logsql.PipeMath); !ok || phase.Alias != "__lvp_window_phase" {
					t.Fatal("phase did not follow the chain's scratch-field delete")
				}
				params := url.Values{"query": {query}, "start": {"2023-11-14T22:00:00Z"}, "end": {"2023-11-14T22:30:00Z"}}
				out, witness := p.pruneLevelChain(ctx, statsQueryRangePath, params)
				if out.Get("query") == query || witness == nil {
					t.Fatalf("%s cold=%t shared=%t: guarded chain was not pruned", version, cold, shared != nil)
				}
				if _, err := logsql.Parse(out.Get("query")); err != nil {
					t.Fatal(err)
				}
				if shared != nil && !strings.Contains(out.Get("query"), "__j_latency") {
					t.Fatal("pruning dropped the plan's shared unpack labels")
				}
				if again, _ := p.pruneLevelChain(ctx, "/select/logsql/stats_query", params); again.Get("query") != query {
					t.Fatal("an instant request was changed")
				}
			}
		}
	}
}

func BenchmarkLocateLevelChain(b *testing.B) {
	_ = plainLevelChainPattern()
	raw := `app:="a" ~"(?s)x." ` + fullLevelChain() + ` | stats by (detected_level) count() as c`
	for _, tc := range []struct{ name, query string }{
		{"no_chain", `app:="a" | stats count()`},
		{"literal", raw},
		{"canonical", logsql.GuardRegexpExact(raw)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			memo := new(levelChainLocationMemo)
			_, _ = memo.locate(context.Background(), tc.query)
			b.ReportAllocs()
			for b.Loop() {
				_, _ = memo.locate(context.Background(), tc.query)
			}
		})
	}
	b.Run("canonical_cold", func(b *testing.B) {
		query := logsql.GuardRegexpExact(raw)
		b.ReportAllocs()
		for b.Loop() {
			_, _ = computeLevelChainLocation(context.Background(), query)
		}
	})
	b.Run("shared_warm", func(b *testing.B) {
		shared := &translate.SharedUnpack{Keys: []string{"latency", "amount"}}
		ctx := withLevelSharedUnpack(context.Background(), shared)
		chain := translate.BuildDetectedLevelChainShared(translate.DetectedLevelFieldNames, translate.DetectedLevelChainGrouping, nil, shared)
		query := logsql.GuardRegexpExact(`app:="a" ~"(?s)x." ` + chain + ` | stats count()`)
		memo := new(levelChainLocationMemo)
		_, _ = memo.locate(ctx, query)
		b.ReportAllocs()
		for b.Loop() {
			_, _ = memo.locate(ctx, query)
		}
	})
	b.Run("previous_literal_search", func(b *testing.B) {
		chain := strings.TrimSuffix(fullLevelChain(), levelChainDelete)
		b.ReportAllocs()
		for b.Loop() {
			if !strings.Contains(raw, chain) || strings.Count(raw, chain) != 1 {
				b.Fatal("missing literal chain")
			}
		}
	})
}

func BenchmarkPruneLevelChain(b *testing.B) {
	benchmarkPruneLevelChain(b, func(p *Proxy, ctx context.Context, params url.Values) (url.Values, *levelWitness) {
		return p.pruneLevelChain(ctx, statsQueryRangePath, params)
	})
}

func BenchmarkPruneLevelChainCold(b *testing.B) {
	benchmarkPruneLevelChainMode(b, func(p *Proxy, ctx context.Context, params url.Values) (url.Values, *levelWitness) {
		return p.pruneLevelChain(ctx, statsQueryRangePath, params)
	}, true)
}

func benchmarkPruneLevelChain(b *testing.B, prune func(*Proxy, context.Context, url.Values) (url.Values, *levelWitness)) {
	benchmarkPruneLevelChainMode(b, prune, false)
}

func benchmarkPruneLevelChainMode(b *testing.B, prune func(*Proxy, context.Context, url.Values) (url.Values, *levelWitness), cold bool) {
	shared := &translate.SharedUnpack{Keys: []string{"latency", "amount"}}
	for _, tc := range []struct {
		name   string
		shared *translate.SharedUnpack
		guard  bool
	}{
		{"literal_warm", nil, false},
		{"canonical_warm", nil, true},
		{"shared_literal", shared, false},
		{"shared_canonical", shared, true},
	} {
		b.Run(tc.name, func(b *testing.B) {
			srv, fake := newJSONVolumeFakeVL(b, nil)
			fake.presence = true
			c := cache.New(time.Minute, 100)
			p, err := New(Config{BackendURL: srv.URL, Cache: c, LogLevel: "error"})
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = p.Shutdown(context.Background()); c.Close() })
			p.setReleaseForTest("v1.54.0")
			ctx := context.Background()
			chain := fullLevelChain()
			if tc.shared != nil {
				ctx = withLevelSharedUnpack(ctx, tc.shared)
				chain = translate.BuildDetectedLevelChainShared(translate.DetectedLevelFieldNames, translate.DetectedLevelChainGrouping, nil, tc.shared)
			}
			query := `app:="bench" ~"(?s)x." ` + chain + ` | stats by (detected_level) count() as c`
			if tc.guard {
				query = logsql.GuardRegexpExact(query)
			}
			params := url.Values{"query": {query}, "start": {"2023-11-14T22:00:00Z"}, "end": {"2023-11-14T22:30:00Z"}}
			_, _ = prune(p, ctx, params) // settle the backend-data cache before measuring CPU
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if cold {
					// Change only a post-stats pipe: the pure location is cold,
					// while the presence probe's unchanged base remains settled.
					params.Set("query", query+" | limit "+strconv.Itoa(i+1))
				}
				_, _ = prune(p, ctx, params)
			}
		})
	}
}

// conformance: semantics/regexp-line-filter-exact-below-vl-1-56, architecture-syntax-package-layering
func TestLevelChainLocationMemoIsPureBoundedAndWarmAllocationFree(t *testing.T) {
	memo := new(levelChainLocationMemo)
	query := logsql.GuardRegexpExact(`app:="a" ~"(?s)x." ` + fullLevelChain() + ` | stats count()`)
	first, ok := memo.locate(context.Background(), query)
	if !ok || first.shared != nil {
		t.Fatal("plain location retained a shared request context")
	}
	second, ok := memo.locate(context.Background(), query)
	if !ok {
		t.Fatal("memo lost the location")
	}
	for _, loc := range []levelChainLocation{first, second} {
		text, ok := loc.splice("", strings.TrimSuffix(fullLevelChain(), levelChainDelete), loc.rest)
		if !ok || text == "" {
			t.Fatal("memo lost the splice")
		}
		if expected, _ := first.splice("", strings.TrimSuffix(fullLevelChain(), levelChainDelete), first.rest); text != expected {
			t.Fatal("cold and warm locations write different text")
		}
	}
	if got := testing.AllocsPerRun(100, func() { _, _ = memo.locate(context.Background(), query) }); got != 0 {
		t.Fatalf("warm location allocates %g times", got)
	}
	var wg sync.WaitGroup
	for worker := 0; worker < 4; worker++ {
		wg.Go(func() {
			for i := 0; i < maxLevelChainLocations; i++ {
				_, _ = memo.locate(context.Background(), `worker:="`+strconv.Itoa(worker)+`" entry:="`+strconv.Itoa(i)+`" `+fullLevelChain())
			}
		})
	}
	wg.Wait()
	entries := 0
	memo.entries.Range(func(rawKey, value any) bool {
		entries++
		e, ok := value.(levelChainMemoEntry)
		if !ok {
			t.Fatal("memo holds something other than immutable location strings")
		}
		key := rawKey.(levelChainMemoKey)
		bytes := len(key.query) + len(key.sharedChain) + len(e.base) + len(e.prefix) + len(e.rest) + len(e.phaseText)
		if bytes > maxLevelChainEntryBytes || len(key.query) > maxLevelChainLocationBytes || len(key.sharedChain) > maxLevelChainLocationBytes {
			t.Fatal("memo exceeded its retained string-payload bound")
		}
		return true
	})
	if entries > maxLevelChainLocations || int(memo.count.Load()) != entries {
		t.Fatalf("memo has %d entries/count %d, bound %d", entries, memo.count.Load(), maxLevelChainLocations)
	}
	uncached := new(levelChainLocationMemo)
	_, _ = uncached.locate(context.Background(), `padding:="`+strings.Repeat("x", maxLevelChainLocationBytes)+`" `+query)
	if uncached.count.Load() != 0 {
		t.Fatal("an oversized query entered the memo")
	}
}

// conformance: semantics/regexp-line-filter-exact-below-vl-1-56, architecture-syntax-package-layering
func TestLevelChainLocationMemoScopesSharedInputs(t *testing.T) {
	memo := new(levelChainLocationMemo)
	a := &translate.SharedUnpack{Keys: []string{"latency"}, Cond: `kind:="a"`}
	render := func(s *translate.SharedUnpack) string {
		return translate.BuildDetectedLevelChainShared(translate.DetectedLevelFieldNames, translate.DetectedLevelChainGrouping, nil, s)
	}
	query := logsql.GuardRegexpExact(`app:="a" ~"(?s)x." ` + render(a) + ` | stats count()`)
	ctx := withLevelSharedUnpack(context.Background(), a)
	if loc, ok := memo.locate(ctx, query); !ok || loc.shared != a {
		t.Fatal("shared chain was not recognized")
	}
	copyA := &translate.SharedUnpack{Keys: []string{"latency"}, Cond: a.Cond}
	if loc, ok := memo.locate(withLevelSharedUnpack(context.Background(), copyA), query); !ok || loc.shared != copyA {
		t.Fatal("memo retained a pointer from an earlier request")
	}
	baseline := testing.AllocsPerRun(100, func() { _ = render(a) })
	warm := testing.AllocsPerRun(100, func() { _, _ = memo.locate(ctx, query) })
	if warm > baseline {
		t.Fatalf("shared lookup adds allocations: %g, existing rendered-chain lookup %g", warm, baseline)
	}
	for _, other := range []*translate.SharedUnpack{
		{Keys: []string{"amount"}, Cond: a.Cond},
		{Keys: []string{"latency"}, Cond: `kind:="b"`},
	} {
		if render(a) == render(other) {
			t.Fatal("the negative fixture must have a different complete shared chain")
		}
		if _, ok := memo.locate(withLevelSharedUnpack(context.Background(), other), query); ok {
			t.Fatal("a different shared label/condition reused another chain's location")
		}
	}
	plain := logsql.GuardRegexpExact(`app:="a" ~"(?s)x." ` + fullLevelChain() + ` | stats count()`)
	for i := 0; i < 2; i++ {
		if loc, ok := memo.locate(ctx, plain); !ok || loc.shared != nil {
			t.Fatal("a plain chain inherited the context's unrelated shared labels")
		}
	}
}

// conformance: severity-detected-level-derivation, semantics/regexp-line-filter-exact-below-vl-1-56, semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-cold-tier-inexact-below-vl-1-56
func TestPruneBeforeSlotReusesWitnessAfterWholeQueryCompaction(t *testing.T) {
	for _, version := range []string{"v1.49.0", "v1.56.0"} {
		for _, cold := range []bool{false, true} {
			srv, fake := newJSONVolumeFakeVL(t, nil)
			fake.presence = true
			p := newSlidingTestProxy(t, srv.URL)
			t.Cleanup(func() { _ = p.Shutdown(context.Background()); p.cache.Close() })
			p.setReleaseForTest(version)
			if cold {
				p.coldRouter = &ColdRouter{}
				t.Cleanup(func() { p.coldRouter = nil })
			}
			p.statsQueryRangeSem = makeStatsQueryRangeSem(1)
			guard := logsql.GuardRegexpNewlines
			if p.exactRegexps() {
				guard = logsql.GuardRegexpExact
			}
			base := guard(`app:="a" ~"` + strings.Repeat(".", 600) + `"`)
			query := base + " " + fullLevelChain() + " | stats by (detected_level, " + strings.Repeat("p", 1000) + ") count() as c"
			params := url.Values{"query": {query}, "start": {"2023-11-14T22:00:00Z"}, "end": {"2023-11-14T22:30:00Z"}}
			before := params.Encode()
			normalized := guardOutboundQuery(params, p.exactRegexps())
			if normalized.Get("query") == query {
				t.Fatal("the fixture must cross the whole-query compaction budget after stats are appended")
			}
			ctx := p.pruneBeforeSlot(context.Background(), params)
			saved, _ := ctx.Value(levelPrunedKey{}).(*levelPruned)
			if saved == nil || saved.witness == nil || !sameStatsParams(saved.sent, normalized) {
				t.Fatalf("%s cold=%t: pre-slot witness is keyed by a different query than vlPostHTTP sends", version, cold)
			}
			<-p.statsQueryRangeSem // simulate the caller holding its sole stats slot
			out, witness := p.pruneLevelChain(ctx, statsQueryRangePath, normalized)
			p.statsQueryRangeSem <- struct{}{}
			if witness != saved.witness || out.Get("query") != saved.out.Get("query") || params.Encode() != before {
				t.Fatal("the sender lost its precomputed witness or changed caller parameters")
			}
			fake.mu.Lock()
			probes := len(fake.presenceCalls)
			fake.mu.Unlock()
			if probes != 1 {
				t.Fatalf("the presence probe ran %d times, want one before the slot", probes)
			}
		}
	}
}

// A window whose rows all carry a stored level (a stream label, as Loki
// pipelines send it) is answered from stats grouped by the stored fields alone:
// one stats query, no chain, no level guard and no presence probe, with the
// level normalised as Loki's ingest does (a known spelling in any case becomes
// its level, any other word stays) and a filter on detected_level compared on
// that value. The stored level wins over a different body level.
// conformance: semantics/json-metric-detected-level-derivation
func TestStoredLevelDecidesDetectedLevel(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	// The detected_level Loki v3.7.7 gives a stream level (normalizeLogLevel:
	// a case-insensitive match of its spellings, any other word as it is),
	// written out by hand.
	loki := map[string]string{"INFO": "info", "warn": "warn", "Warning": "warn", "ERR": "error", "notice": "notice", "dbg": "debug", "info": "info", "Information": "info", "unknown": "unknown"}
	levels := []string{"INFO", "warn", "Warning", "ERR", "notice", "dbg", "info", "Information", "unknown"}
	var lines []jsonVolumeLine
	for i := 0; i < 108; i++ {
		msg := `{"level":"error","n":` + strconv.Itoa(i) + `}`
		lines = append(lines, jsonVolumeLine{ts: s0.Add(time.Duration(i) * 5 * time.Second), level: levels[i%len(levels)], msg: msg})
	}
	start, end := s0.Add(time.Minute), s0.Add(8*time.Minute)
	// reference counts the lines of (t-1m, t] that keep(detected_level) holds
	// for, by the labels of groupBy, from the table above.
	reference := func(groupBy []string, keep func(detected string) bool) map[string]map[int64]string {
		out := map[string]map[int64]string{}
		for at := start; !at.After(end); at = at.Add(time.Minute) {
			counts := map[string]int{}
			for _, line := range lines {
				if !line.ts.After(at.Add(-time.Minute)) || line.ts.After(at) {
					continue
				}
				detected := loki[line.level]
				if !keep(detected) {
					continue
				}
				labels := map[string]string{}
				for _, name := range groupBy {
					labels[name] = map[string]string{"level": line.level, "detected_level": detected}[name]
				}
				counts[canonicalLabelsKey(labels)]++
			}
			for key, n := range counts {
				if out[key] == nil {
					out[key] = map[int64]string{}
				}
				out[key][at.Unix()] = strconv.Itoa(n)
			}
		}
		return out
	}
	all := func(string) bool { return true }
	for _, tc := range []struct {
		name, query string
		groupBy     []string
		keep        func(string) bool
	}{
		{"json", `sum by (level, detected_level) (count_over_time({app="api"} | json | drop __error__ [1m]))`, []string{"level", "detected_level"}, all},
		{"logfmt", `sum by (level, detected_level) (count_over_time({app="api"} | logfmt | drop __error__ [1m]))`, []string{"level", "detected_level"}, all},
		{"plain", `sum by (level, detected_level) (count_over_time({app="api"} | drop __error__ [1m]))`, []string{"level", "detected_level"}, all},
		{"json, detected_level filter", `sum by (level, detected_level) (count_over_time({app="api"} | json | drop __error__ | detected_level="info" [1m]))`, []string{"level", "detected_level"}, func(d string) bool { return d == "info" }},
		{"json, detected_level regexp", `sum by (detected_level) (count_over_time({app="api"} | json | drop __error__ | detected_level=~"warn|error|notice" [1m]))`, []string{"detected_level"}, func(d string) bool { return d == "warn" || d == "error" || d == "notice" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, fake := newJSONVolumeFakeVL(t, lines)
			fake.presence = true
			p := newSlidingTestProxy(t, srv.URL)
			got := runJSONVolumeQueryRange(t, p, tc.query, start, end, time.Minute)
			want := reference(tc.groupBy, tc.keep)
			if len(want) == 0 || !reflect.DeepEqual(got, want) {
				t.Fatalf("result differs from Loki's answers\n got: %v\nwant: %v", got, want)
			}
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if fake.rawCalls != 0 || len(fake.statsCalls) != 1 || len(fake.presenceCalls) != 0 || strings.Contains(fake.statsCalls[0], "__dl_s") ||
				!strings.Contains(fake.statsCalls[0], " | copy detected_level as __dl_d, level as __dl_l") {
				t.Fatalf("expected one stored-level stats query: raw=%d stats=%q presence probes=%d", fake.rawCalls, fake.statsCalls, len(fake.presenceCalls))
			}
			for _, guard := range fake.guardCalls {
				if strings.Contains(guard, `_msg:"LEVEL"`) || strings.Contains(guard, "_stream:{detected_level") {
					t.Fatalf("a level guard probe ran: %.120s", guard)
				}
			}
		})
	}
}

// One row without a stored level in the window sends the whole query to the
// chain (the line decides that row), and the verdict is remembered, so the next
// ask of the base goes there at once instead of repeating the attempt.
// conformance: semantics/json-metric-detected-level-derivation
func TestStoredLevelAttemptFallsBackToChain(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	var lines []jsonVolumeLine
	for i := 0; i < 60; i++ {
		lines = append(lines, jsonVolumeLine{ts: s0.Add(time.Duration(i) * 5 * time.Second), level: "info", msg: `{"n":` + strconv.Itoa(i) + `}`})
	}
	lines[40].level, lines[40].msg = "", `{"severity":"ERROR"}` // the one row a stored level does not decide
	srv, fake := newJSONVolumeFakeVL(t, lines)
	fake.presence = true
	p := newSlidingTestProxy(t, srv.URL)
	query := `sum by (detected_level) (count_over_time({app="api"} | json | drop __error__ [5m]))`
	end := s0.Add(5 * time.Minute)
	for ask := 0; ask < 2; ask++ {
		at := end.Add(time.Duration(ask) * time.Second) // a window the response cache has not seen
		want := map[string]map[int64]string{canonicalLabelsKey(map[string]string{"detected_level": "info"}): {at.Unix(): "58"}, canonicalLabelsKey(map[string]string{"detected_level": "error"}): {at.Unix(): "1"}}
		if got := runJSONVolumeQueryRange(t, p, query, at, at, time.Minute); !reflect.DeepEqual(got, want) {
			t.Fatalf("ask %d: got %v, want %v", ask, got, want)
		}
		fake.mu.Lock()
		stored, chain := len(fake.statsCalls)-len(chainStatsCalls(fake.statsCalls)), len(chainStatsCalls(fake.statsCalls))
		fake.mu.Unlock()
		// the first ask tries the stored fields and then the chain; the second only the chain
		if stored != 1 || chain != ask+1 {
			t.Fatalf("ask %d: %d stored-level and %d chain stats queries so far", ask, stored, chain)
		}
	}
}

// A mask is remembered for the part of its window older than the settle
// horizon, so a line that arrives late for a timestamp inside it can hold a
// key the pruned chain no longer reads (here severity, in a window whose
// remembered mask lists level only). The pruned query flags such a row
// (levelWitnessPipes); the request is then sent again with the full chain, so
// the answer is Loki's (the severity key, warn), not the keyword scan's
// (error), and the mask is probed again.
// conformance: semantics/json-metric-detected-level-derivation
func TestDetectedLevelWitnessCatchesALateLine(t *testing.T) {
	for _, query := range []string{
		`sum by (detected_level) (count_over_time({env="prod"} | json | drop __error__ [5m]))`, // the pushdown
		`sum by (detected_level) (count_over_time({env="prod"}[5m]))`,                          // the native route
	} {
		t.Run(query, func(t *testing.T) { detectedLevelWitnessLateLine(t, query) })
	}
}

func detectedLevelWitnessLateLine(t *testing.T, query string) {
	t.Helper()
	s0 := time.Unix(1700000400, 0).UTC()
	stream := map[string]string{"app": "api", "env": "prod"}
	var rows []pushdownRow
	for i := 0; i < 40; i++ {
		rows = append(rows, pushdownRow{ts: s0.Add(6*time.Minute + time.Duration(i)*time.Second), stream: stream, msg: `{"level":"info","n":` + strconv.Itoa(i) + `}`})
	}
	srv, fake := newPushdownFakeVL(t, rows, nil)
	fake.presence = true
	p := newFilterPushdownProxy(t, srv.URL)
	fake.stored = p.labelTranslator.ToVL
	key := func(level string) string { return canonicalLabelsKey(map[string]string{"detected_level": level}) }
	ask := func(end time.Time) map[string]map[int64]string {
		t.Helper()
		code, got, body := detectedLevelQuery(t, p, query, end, end, time.Minute)
		if code != http.StatusOK {
			t.Fatalf("status %d %.200s", code, body)
		}
		return got
	}
	end := s0.Add(10 * time.Minute)
	if got, want := ask(end), map[string]map[int64]string{key("info"): {end.Unix(): "40"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("first request: got %v, want %v", got, want)
	}
	// the late line, stamped inside the window the mask covers
	fake.mu.Lock()
	fake.rows = append(fake.rows, pushdownRow{ts: s0.Add(8 * time.Minute), stream: stream, msg: `{"msg":"error retry","severity":"warn"}`})
	fake.mu.Unlock()
	end = end.Add(time.Second)
	if got, want := ask(end), map[string]map[int64]string{key("info"): {end.Unix(): "40"}, key("warn"): {end.Unix(): "1"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("late line: got %v, want %v", got, want)
	}
	fake.mu.Lock()
	chain := chainStatsCalls(fake.stats)
	probes := len(fake.presenceCalls)
	fake.mu.Unlock()
	// request 1: pruned; request 2: pruned, flagged, then the full chain
	if len(chain) != 3 || !strings.Contains(chain[0], `fields (level) result_prefix "__j_"`) || !strings.Contains(chain[1], "__lw") || !strings.Contains(chain[2], levelChain) {
		t.Fatalf("expected a pruned query, the same flagged, and the full chain: %d queries", len(chain))
	}
	// the mask was dropped: the next request probes again and keeps severity
	end = end.Add(time.Second)
	ask(end)
	fake.mu.Lock()
	chain, again := chainStatsCalls(fake.stats), len(fake.presenceCalls)
	fake.mu.Unlock()
	if again != probes+1 || len(chain) != 4 || !strings.Contains(chain[3], `fields (level, severity) result_prefix "__j_"`) {
		t.Fatalf("expected a new probe (%d, had %d) and a chain unpacking level and severity: %d queries", again, probes, len(chain))
	}
}

// The witness field is empty in every group of a clean answer and is taken out
// of the labels wherever it sits; a group with it set sends the request again.
func TestLevelWitnessResponse(t *testing.T) {
	p := &Proxy{}
	for _, tc := range []struct {
		name, body, want string
		flagged          bool
	}{
		{"last", `{"metric":{"__name__":"c","detected_level":"info","__lw":""},"values":[]}`, `{"metric":{"__name__":"c","detected_level":"info"},"values":[]}`, false},
		{"first", `{"metric":{"__lw":"","__name__":"c"},"values":[]}`, `{"metric":{"__name__":"c"},"values":[]}`, false},
		{"alone", `{"metric":{"__lw":""},"values":[]}`, `{"metric":{},"values":[]}`, false},
		{"flagged", `{"metric":{"__name__":"c","__lw":"1"},"values":[]}`, "", true},
		{"a value that mentions it", `{"metric":{"x":"\"__lw\":\"1\""},"values":[]}`, `{"metric":{"x":"\"__lw\":\"1\""},"values":[]}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(tc.body))}
			flagged, err := p.levelWitnessResponse(context.Background(), resp)
			if err != nil || flagged != tc.flagged {
				t.Fatalf("flagged %v, err %v", flagged, err)
			}
			if !tc.flagged {
				got, _ := io.ReadAll(resp.Body)
				if string(got) != tc.want {
					t.Fatalf("got %s, want %s", got, tc.want)
				}
			}
		})
	}
	// an answer too large to check is sent again with the full chain
	old := maxStatsBucketResponseBytes
	maxStatsBucketResponseBytes = 16
	t.Cleanup(func() { maxStatsBucketResponseBytes = old })
	resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", 100)))}
	if flagged, err := p.levelWitnessResponse(context.Background(), resp); err != nil || !flagged {
		t.Fatalf("a body past the limit: flagged %v, err %v", flagged, err)
	}
	// a caller that reads the steps again in time chunks gets the overflow: the full chain's answer, the same groups
	// without the witness, would pass the bound too
	ctx, meter := withStatsReadMeter(context.Background())
	meter.chunks = true
	resp = &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", 100)))}
	if flagged, err := p.levelWitnessResponse(ctx, resp); !errors.Is(err, errBodyTooLarge) || flagged {
		t.Fatalf("a chunked caller's body past the limit: flagged %v, err %v", flagged, err)
	}
	// within the bound the chunked caller's answer is checked as any other
	resp = &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"__lw":"1"}`))}
	if flagged, err := p.levelWitnessResponse(ctx, resp); err != nil || !flagged {
		t.Fatalf("a chunked caller's flagged body: flagged %v, err %v", flagged, err)
	}
}

// The presence probe is a backend request of its own (it may queue for
// admission), so it runs before the stats request takes a
// stats_query_range slot: a slot is never held while waiting for it.
// conformance: semantics/json-metric-detected-level-derivation
func TestLevelPresenceProbeRunsBeforeTheStatsSlot(t *testing.T) {
	s0 := time.Unix(1700000400, 0).UTC()
	end := s0.Add(5 * time.Minute)
	row := pushdownRow{ts: s0.Add(100 * time.Second), stream: map[string]string{"app": "api", "env": "prod"}, msg: `{"msg":"x","severity":"error"}`}
	srv, fake := newPushdownFakeVL(t, []pushdownRow{row}, nil)
	fake.presence = true
	fake.presenceGate = make(chan struct{})
	p := newFilterPushdownProxy(t, srv.URL)
	fake.stored = p.labelTranslator.ToVL
	p.statsQueryRangeSem = makeStatsQueryRangeSem(1)
	done := make(chan int, 1)
	go func() {
		code, _, _ := detectedLevelQuery(t, p, `sum by (detected_level) (count_over_time({env="prod"} | json | drop __error__ [5m]))`, end, end, time.Minute)
		done <- code
	}()
	deadline := time.Now().Add(10 * time.Second)
	for {
		fake.mu.Lock()
		probing := len(fake.presenceCalls) > 0
		fake.mu.Unlock()
		if probing {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the presence probe never ran")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if free := len(p.statsQueryRangeSem); free != cap(p.statsQueryRangeSem) {
		t.Errorf("a stats_query_range slot is held while the probe runs: %d of %d free", free, cap(p.statsQueryRangeSem))
	}
	close(fake.presenceGate)
	if code := <-done; code != http.StatusOK {
		t.Fatalf("status %d", code)
	}
}

// VictoriaLogs refuses a query longer than 16 KiB (-search.maxQueryLen). The
// witness is the largest thing a pruned chain adds: with nothing in the window
// every position is left out, and a long selector (about 6.7 KB, seven long
// regexp names) still has to fit with the pruned chain after it.
func TestPrunedChainWithWitnessFitsTheQueryLimit(t *testing.T) {
	srv, fake := newJSONVolumeFakeVL(t, nil)
	fake.presence = true
	p := newSlidingTestProxy(t, srv.URL)
	var names []string
	for i := 0; i < 7; i++ {
		names = append(names, strings.Repeat("n", 120)+strconv.Itoa(i))
	}
	base := `app:~"` + strings.Repeat(strings.Join(names, "|")+"|", 8) + `x"`
	query := base + " " + fullLevelChain() + " | stats by (detected_level) count() as c"
	params := url.Values{"query": {query}, "start": {"2023-11-14T22:00:00Z"}, "end": {"2023-11-14T22:30:00Z"}}
	out, witness := p.pruneLevelChain(context.Background(), "/select/logsql/stats_query_range", params)
	if witness == nil {
		t.Fatal("nothing was pruned")
	}
	got := out.Get("query")
	if len(base) < 6000 || len(got) > 16*1024 || len(got) >= len(query) {
		t.Fatalf("base %d bytes; unpruned request %d, pruned with the witness %d (limit 16384)", len(base), len(query), len(got))
	}
}

// The read that picks min's or max's text (minBucketStats, extremeBucketUnpack, extremeBucketValue) has two stats
// pipes: its witness rides both (extremePickRead), so it keeps the pruned chain the min() and max() read it replaced
// had, and a flagged row in the outer stats sends it again with the full chain (levelWitnessResponse). Another read
// with two stats pipes (first and last over time) keeps the full chain, as before.
// conformance: semantics/min-max-over-time-loki-digits
func TestExtremePickKeepsThePrunedChain(t *testing.T) {
	srv, fake := newJSONVolumeFakeVL(t, nil)
	fake.presence = true
	p := newSlidingTestProxy(t, srv.URL)
	by := " | stats by (_stream, detected_level) "
	read := func(ctx context.Context, stats string) (string, *levelWitness) {
		query := `app:="x" ` + fullLevelChain() + by + stats + rowBucketPick(stats, by)
		params := url.Values{"query": {query}, "start": {"2023-11-14T22:00:00Z"}, "end": {"2023-11-14T22:30:00Z"}}
		out, witness := p.pruneLevelChain(ctx, "/select/logsql/stats_query_range", params)
		return out.Get("query"), witness
	}
	for _, stats := range []string{minBucketStats, maxBucketStats} {
		got, witness := read(withExtremePickRead(context.Background(), stats), stats)
		if witness == nil || strings.Count(got, "detected_level, "+levelWitnessField+")") != 2 || strings.Contains(got, levelChain) {
			t.Fatalf("%s: the pick was not pruned with the witness in both stats pipes: %.300s", stats, got)
		}
	}
	if _, witness := read(withExtremePickRead(context.Background(), lastBucketStats), lastBucketStats); witness != nil {
		t.Fatal("last over time took the pruned chain")
	}
	flagged := []byte(`{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","detected_level":"info","__lw":"1"},"values":[[1700000000,"1.5"]]}]}}`)
	resp := &http.Response{StatusCode: http.StatusOK, Body: newMemoryBody(flagged)}
	if again, err := p.levelWitnessResponse(context.Background(), resp); err != nil || !again {
		t.Fatalf("a flagged row of the pick's outer stats did not send the read again: %v %v", again, err)
	}
}

// -parse-risk-probe-cache-ttl and -parse-risk-probe-settle default to 1h and
// 5m (the flags' defaults reach New through the zero value), a negative Config
// value is an explicit zero, and any other value is taken as given.
// conformance: semantics/json-metric-detected-level-derivation
func TestParseRiskProbeConfig(t *testing.T) {
	srv, _ := newJSONVolumeFakeVL(t, nil)
	for _, tc := range []struct {
		name        string
		ttl, settle time.Duration
		wantTTL     time.Duration
		wantSettle  time.Duration
	}{
		{"defaults", 0, 0, time.Hour, 5 * time.Minute},
		{"explicit zero", -1, -1, 0, 0},
		{"given", 2 * time.Hour, time.Minute, 2 * time.Hour, time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, err := New(Config{BackendURL: srv.URL, LogLevel: "error", ParseRiskProbeCacheTTL: tc.ttl, ParseRiskProbeSettle: tc.settle})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
			if p.parseRiskProbeCacheTTL != tc.wantTTL || p.parseRiskProbeSettle != tc.wantSettle {
				t.Fatalf("ttl %v settle %v, want %v / %v", p.parseRiskProbeCacheTTL, p.parseRiskProbeSettle, tc.wantTTL, tc.wantSettle)
			}
		})
	}
}

// A remembered window is reused for -parse-risk-probe-cache-ttl: with 1h a
// request 30 minutes later checks only the part newer than the settle horizon,
// one after the hour checks the whole window again; with 0 every request
// checks the whole window; the part newer than the settle horizon is checked on
// every request whatever the TTL, and the settle value moves that horizon.
// conformance: semantics/json-metric-detected-level-derivation
func TestCoveredWindowProbeHonoursTTLAndSettle(t *testing.T) {
	srv, _ := newJSONVolumeFakeVL(t, nil)
	run := func(t *testing.T, ttl, settle time.Duration, ask func(probe func())) []time.Duration {
		t.Helper()
		p := newSlidingTestProxy(t, srv.URL)
		p.parseRiskProbeCacheTTL, p.parseRiskProbeSettle = ttl, settle
		now := cache.Now()
		var checked []time.Duration
		ask(func() {
			t.Helper()
			if _, _, err := p.coveredWindowProbe(context.Background(), "ttl-test", now.Add(-2*time.Hour), now, func(from, end time.Time, acc string) (string, bool, error) {
				checked = append(checked, end.Sub(from))
				return acc, false, nil
			}); err != nil {
				t.Fatal(err)
			}
		})
		return checked
	}
	age := func(t *testing.T, d time.Duration) { t.Helper(); t.Cleanup(cache.AdvanceClockForTesting(d)) }
	near := func(got, want time.Duration) bool { return got >= want-time.Second && got <= want+time.Second }

	t.Run("1h keeps the settled part", func(t *testing.T) {
		got := run(t, time.Hour, 5*time.Minute, func(probe func()) {
			probe()
			age(t, 30*time.Minute)
			probe() // 30m later: only the part inside the settle horizon
			age(t, 31*time.Minute)
			probe() // 61m after the first check: expired, the whole window again
		})
		if len(got) != 3 || !near(got[0], 2*time.Hour) || !near(got[1], 5*time.Minute) || !near(got[2], 2*time.Hour) {
			t.Fatalf("checked windows %v, want 2h, 5m, 2h", got)
		}
	})
	t.Run("0 remembers nothing", func(t *testing.T) {
		got := run(t, 0, 5*time.Minute, func(probe func()) { probe(); probe(); probe() })
		if len(got) != 3 {
			t.Fatalf("checked windows %v, want 3 full checks", got)
		}
		for _, w := range got {
			if !near(w, 2*time.Hour) {
				t.Fatalf("checked windows %v, want 2h each", got)
			}
		}
	})
	t.Run("the settle horizon moves with the flag", func(t *testing.T) {
		got := run(t, time.Hour, 20*time.Minute, func(probe func()) { probe(); probe() })
		if len(got) != 2 || !near(got[1], 20*time.Minute) {
			t.Fatalf("checked windows %v, want 2h then 20m", got)
		}
		got = run(t, time.Hour, 0, func(probe func()) { probe(); probe() })
		if len(got) != 1 {
			t.Fatalf("checked windows %v, want only the first request to check with no settle horizon", got)
		}
	})
}

// The level-needs-chain marker follows the same TTL: kept for it, and not
// stored at all when the TTL is 0.
// conformance: semantics/json-metric-detected-level-derivation
func TestLevelNeedsChainMarkerHonoursTTL(t *testing.T) {
	srv, _ := newJSONVolumeFakeVL(t, nil)
	ctx := context.Background()
	p := newSlidingTestProxy(t, srv.URL)
	p.markLevelNeedsChain(ctx, `app:="api"`)
	if !p.levelNeedsChain(ctx, `app:="api"`) {
		t.Fatal("marker not kept")
	}
	t.Cleanup(cache.AdvanceClockForTesting(30 * time.Minute))
	if !p.levelNeedsChain(ctx, `app:="api"`) {
		t.Fatal("marker gone before the 1h TTL")
	}
	t.Cleanup(cache.AdvanceClockForTesting(31 * time.Minute))
	if p.levelNeedsChain(ctx, `app:="api"`) {
		t.Fatal("marker kept past the 1h TTL")
	}
	p.parseRiskProbeCacheTTL = 0
	p.markLevelNeedsChain(ctx, `app:="other"`)
	if p.levelNeedsChain(ctx, `app:="other"`) {
		t.Fatal("marker stored with a 0 TTL")
	}
}

// withoutEmptyWitness is the three replacements it stands for, in their order, over random arrangements of the
// witness label, commas and other text.
func TestWithoutEmptyWitnessMatchesReplacements(t *testing.T) {
	empty := `"` + levelWitnessField + `":""`
	want := func(b []byte) []byte {
		e := []byte(empty)
		b = bytes.ReplaceAll(b, append([]byte(","), e...), nil)
		b = bytes.ReplaceAll(b, append(append([]byte(nil), e...), ','), nil)
		return bytes.ReplaceAll(b, e, nil)
	}
	parts := []string{empty, ",", `"a":"1"`, "{", "}", `"`, `"__lw":"1"`}
	rng := rand.New(rand.NewSource(1))
	for i := 0; i < 20000; i++ {
		var b []byte
		for n := rng.Intn(8); n >= 0; n-- {
			b = append(b, parts[rng.Intn(len(parts))]...)
		}
		if got, w := withoutEmptyWitness(bytes.Clone(b)), want(bytes.Clone(b)); !bytes.Equal(got, w) {
			t.Fatalf("%s: got %s, want %s", b, got, w)
		}
	}
}

func BenchmarkWithoutEmptyWitness(b *testing.B) {
	var body []byte
	for i := 0; i < 100000; i++ {
		body = append(body, `{"metric":{"__name__":"c","service_name":"api","_stream":"{app=\"api\",pod=\"p`+strconv.Itoa(i)+`\"}","level":"info","detected_level":"info","__lw":""},"values":[[1795744240,"2"]]},`...)
	}
	e := []byte(`"` + levelWitnessField + `":""`)
	for _, c := range []struct {
		name  string
		strip func([]byte) []byte
	}{
		{"replacements", func(b []byte) []byte { // the three passes it replaced
			b = bytes.ReplaceAll(b, append([]byte(","), e...), nil)
			b = bytes.ReplaceAll(b, append(append([]byte(nil), e...), ','), nil)
			return bytes.ReplaceAll(b, e, nil)
		}},
		{"one-pass", withoutEmptyWitness},
	} {
		b.Run(c.name, func(b *testing.B) {
			b.SetBytes(int64(len(body)))
			b.ReportAllocs()
			// The one pass rewrites its body in place: each round strips a fresh copy (copied for both, so they compare).
			buf := make([]byte, len(body))
			for b.Loop() {
				copy(buf, body)
				_ = c.strip(buf)
			}
		})
	}
}

// A level chart refreshed as its window moves reads once: the mask cached for
// the window's start answers the window's newer part at once, and the probe of
// that part runs behind the read (Logs Drilldown on a slow backend waited for
// the probe's round and then the read's on every refresh). The read is held to
// the answer the full chain gives, and the entry is extended once the probe ran.
// conformance: semantics/json-metric-detected-level-derivation
func TestDetectedLevelRefreshReadsWithoutWaitingForTheProbe(t *testing.T) {
	for _, query := range []string{
		`sum by (detected_level) (count_over_time({env="prod"} | json | drop __error__ [5m]))`, // the pushdown
		`sum by (detected_level) (count_over_time({env="prod"}[5m]))`,                          // the native route
	} {
		t.Run(query, func(t *testing.T) { detectedLevelRefreshAhead(t, query) })
	}
}

func detectedLevelRefreshAhead(t *testing.T, query string) {
	t.Helper()
	s0 := time.Unix(1700000400, 0).UTC()
	stream := map[string]string{"app": "api", "env": "prod"}
	var rows []pushdownRow
	for i := 0; i < 40; i++ {
		rows = append(rows, pushdownRow{ts: s0.Add(6*time.Minute + time.Duration(i)*time.Second), stream: stream, msg: `{"level":"info","n":` + strconv.Itoa(i) + `}`})
	}
	srv, fake := newPushdownFakeVL(t, rows, nil)
	fake.presence = true
	p := newFilterPushdownProxy(t, srv.URL)
	fake.stored = p.labelTranslator.ToVL
	key := func(level string) string { return canonicalLabelsKey(map[string]string{"detected_level": level}) }
	ask := func(end time.Time) map[string]map[int64]string {
		t.Helper()
		code, got, body := detectedLevelQuery(t, p, query, end, end, time.Minute)
		if code != http.StatusOK {
			t.Fatalf("status %d %.200s", code, body)
		}
		return got
	}
	end := s0.Add(10 * time.Minute)
	if got, want := ask(end), map[string]map[int64]string{key("info"): {end.Unix(): "40"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("first request: got %v, want %v", got, want)
	}
	fake.mu.Lock()
	probes := len(fake.presenceCalls)
	gate := make(chan struct{})
	fake.presenceGate = gate
	fake.mu.Unlock()
	if probes != 1 {
		t.Fatalf("the first request probed %d times, want 1", probes)
	}
	// The window moved by a second: the read answers while the probe is held.
	end = end.Add(time.Second)
	done := make(chan map[string]map[int64]string, 1)
	go func() { done <- ask(end) }()
	select {
	case got := <-done:
		if want := (map[string]map[int64]string{key("info"): {end.Unix(): "40"}}); !reflect.DeepEqual(got, want) {
			t.Fatalf("refresh: got %v, want %v", got, want)
		}
	case <-time.After(10 * time.Second):
		close(gate)
		t.Fatal("the refresh waited for the presence probe")
	}
	close(gate)
	p.levelPresenceAhead.wg.Wait()
	fake.mu.Lock()
	chain := chainStatsCalls(fake.stats)
	probes = len(fake.presenceCalls)
	fake.mu.Unlock()
	if probes != 2 {
		t.Fatalf("the refresh's probe ran %d times in all, want 2 (one per request, none added)", probes)
	}
	if len(chain) != 2 || !strings.Contains(chain[1], "__lw") || strings.Contains(chain[1], levelChain) {
		t.Fatalf("expected two pruned reads carrying the witness: %q", chain)
	}
	entry, ok := p.levelPresenceEntry(context.Background(), p.windowProbeKey(context.Background(), levelPresenceKey(context.Background(), detectedLevelTestBase(t, fake))))
	if !ok || !entry.to.Equal(end.Add(time.Nanosecond)) {
		t.Fatalf("the background probe did not extend the entry to the refresh's end: %+v (ok %v), end %v", entry, ok, end)
	}
}

// A key that first appears in the part of the window the cached mask does not
// cover is caught by the witness: the refresh answers it exactly (the full
// chain), the background probe does not bring the dropped mask back, and the
// next request probes again and unpacks the new key.
// conformance: semantics/json-metric-detected-level-derivation
func TestDetectedLevelRefreshAheadCatchesANewKey(t *testing.T) {
	query := `sum by (detected_level) (count_over_time({env="prod"} | json | drop __error__ [5m]))`
	s0 := time.Unix(1700000400, 0).UTC()
	stream := map[string]string{"app": "api", "env": "prod"}
	var rows []pushdownRow
	for i := 0; i < 40; i++ {
		rows = append(rows, pushdownRow{ts: s0.Add(6*time.Minute + time.Duration(i)*time.Second), stream: stream, msg: `{"level":"info","n":` + strconv.Itoa(i) + `}`})
	}
	srv, fake := newPushdownFakeVL(t, rows, nil)
	fake.presence = true
	p := newFilterPushdownProxy(t, srv.URL)
	fake.stored = p.labelTranslator.ToVL
	key := func(level string) string { return canonicalLabelsKey(map[string]string{"detected_level": level}) }
	ask := func(end time.Time) map[string]map[int64]string {
		t.Helper()
		code, got, body := detectedLevelQuery(t, p, query, end, end, time.Minute)
		if code != http.StatusOK {
			t.Fatalf("status %d %.200s", code, body)
		}
		return got
	}
	end := s0.Add(10 * time.Minute)
	ask(end)
	// A line in the newer part, with a key the mask leaves out.
	fake.mu.Lock()
	fake.rows = append(fake.rows, pushdownRow{ts: end.Add(500 * time.Millisecond), stream: stream, msg: `{"msg":"retry","severity":"warn"}`})
	fake.mu.Unlock()
	end = end.Add(time.Second)
	if got, want := ask(end), map[string]map[int64]string{key("info"): {end.Unix(): "40"}, key("warn"): {end.Unix(): "1"}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("new key in the newer part: got %v, want %v", got, want)
	}
	p.levelPresenceAhead.wg.Wait()
	fake.mu.Lock()
	chain := chainStatsCalls(fake.stats)
	fake.mu.Unlock()
	if len(chain) != 3 || !strings.Contains(chain[1], "__lw") || !strings.Contains(chain[2], levelChain) {
		t.Fatalf("expected a pruned read, the refresh flagged, and the full chain: %q", chain)
	}
	if _, ok := p.levelPresenceEntry(context.Background(), p.windowProbeKey(context.Background(), levelPresenceKey(context.Background(), detectedLevelTestBase(t, fake)))); ok {
		t.Fatal("the dropped mask came back")
	}
}

// detectedLevelTestBase is the probe base of the only presence probe the fake
// answered.
func detectedLevelTestBase(t *testing.T, fake *pushdownFakeVL) string {
	t.Helper()
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.presenceCalls) == 0 {
		t.Fatal("no presence probe")
	}
	return presenceBase(fake.presenceCalls[0])
}

// A presence probe moved behind a read stops with the proxy, and none starts
// after: the shutdown does not wait for a probe VictoriaLogs holds.
// conformance: semantics/json-metric-detected-level-derivation
func TestLevelPresenceRefreshStopsWithTheProxy(t *testing.T) {
	query := `sum by (detected_level) (count_over_time({env="prod"} | json | drop __error__ [5m]))`
	s0 := time.Unix(1700000400, 0).UTC()
	rows := []pushdownRow{{ts: s0.Add(6 * time.Minute), stream: map[string]string{"app": "api", "env": "prod"}, msg: `{"level":"info"}`}}
	srv, fake := newPushdownFakeVL(t, rows, nil)
	fake.presence = true
	p := newFilterPushdownProxy(t, srv.URL)
	fake.stored = p.labelTranslator.ToVL
	end := s0.Add(10 * time.Minute)
	if code, _, body := detectedLevelQuery(t, p, query, end, end, time.Minute); code != http.StatusOK {
		t.Fatalf("status %d %.200s", code, body)
	}
	gate := make(chan struct{})
	t.Cleanup(func() { close(gate) })
	fake.mu.Lock()
	fake.presenceGate = gate
	fake.mu.Unlock()
	if code, _, body := detectedLevelQuery(t, p, query, end.Add(time.Second), end.Add(time.Second), time.Minute); code != http.StatusOK {
		t.Fatalf("status %d %.200s", code, body)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	stopped := time.Now()
	p.stopLevelPresenceRefreshes(ctx)
	if ctx.Err() != nil {
		t.Fatalf("the shutdown waited %v for a held probe", time.Since(stopped))
	}
	fake.mu.Lock()
	probes := len(fake.presenceCalls)
	fake.mu.Unlock()
	base := detectedLevelTestBase(t, fake)
	p.refreshLevelPresence(context.Background(), p.windowProbeKey(context.Background(), levelPresenceKey(context.Background(), base)), base, end.Add(2*time.Second))
	p.levelPresenceAhead.wg.Wait()
	fake.mu.Lock()
	after := len(fake.presenceCalls)
	fake.mu.Unlock()
	if after != probes {
		t.Fatalf("a probe started after the shutdown: %d calls, had %d", after, probes)
	}
}
