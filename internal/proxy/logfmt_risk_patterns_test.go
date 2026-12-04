package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"regexp/syntax"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// negatedClassLogfmtRiskPatterns is the spelling of newLogfmtRiskPatterns before its runs were written with
// vlNotInRun (shortLogfmtRiskPatterns, the probe's fallback for a text too long for VictoriaLogs): every run a [^set]
// class. It is the reference the vlNotInRun spelling is held to.
var negatedClassLogfmtRiskPatterns = shortLogfmtRiskPatterns

// logfmtRiskKeys are the keys the equivalence checks build the patterns for: Grafana's level, the issue's filter
// keys, the restriction grid's key and a key holding an underscore.
var logfmtRiskKeys = []string{"level", "provider", "currency", "ID", "host_id"}

// logfmtRiskLines are lines that tell a logfmt pattern's spellings apart if anything does: the risky shapes the probe
// exists for (a tab, a repeated key, an escaped quote, a broken quote, non-ASCII text, a quote or a backtick opening a
// value, an equals sign inside a value, leading or double spaces) and the well-formed shapes beside them, with a key
// in front, in the middle and at the end.
var logfmtRiskLines = []string{
	``, ` `, `=`, `level`, `level=`, `level=""`, `level="a b"`, `level=info`, `level=info `, ` level=info`, `  level=info`,
	`level=info  msg=x`, "ts=1\tlevel=error", "level=error\tts=1", `level=info level=error`, `level level=error`,
	`msg="x"level=error`, `msg="a \"b\"" level=error`, `level="error"`, `a=b=c level=error`, `level=错误`,
	`level='error' msg=x`, "level=\x60warn\x60 msg=x", `msg='a b' level=warn`, `level="a b" x=1 level=warn`,
	`level=level msg=ok`, `loglevel=debug msg=ok`, `msg="a level=warn b" user=x`, `{"level":"error"}`,
	`level="unclosed provider=stripe`, `level=info provider=stripe currency=EUR`, `provider=str"ipe`, `provider=stripé`,
	`currency=€UR`, `provider="stripe"`, `provider=stripe provider=paypal`, `provider=paypal provider=stripe`,
	`ID="ab\"cd" caller=handler1.go:1`, "host_id=h-1\x7f", "host_id=h\x00", "level=info\nprovider=stripe",
	"level=\xff", `level=info msg="payment processed" tx_id=tx_ab12cd34 amount=12.50 currency=EUR provider=stripe latency_ms=640 user_id=user_12`,
	`level=warn msg="payment retry" tx_id=tx_ab12cd34 attempt=2 max_retries=5 provider=adyen reason=timeout latency_ms=300`,
	`ts=2026-09-14T21:14:23+02:00 level=warn op=UPDATE duration_ms=3194`, `Level=INFO PROVIDER=X`, `a=` + strings.Repeat("Ab", 60),
}

// equivalenceLines are logfmtRiskLines and the restriction grid's lines for every value (escapes, \u escapes,
// duplicates, tabs, broken quotes, invalid UTF-8), raw and with invalid UTF-8 replaced as VictoriaLogs stores it.
func equivalenceLines() []string {
	lines := append([]string(nil), logfmtRiskLines...)
	for _, v := range restrictionTargets {
		for _, line := range restrictionGridLines("logfmt", v) {
			lines = append(lines, line, strings.ToValidUTF8(line, "�"))
		}
	}
	return lines
}

// The probe's patterns written with vlNotInRun match exactly the lines the [^set] spelling matches, pattern by
// pattern, so the probe's verdict on every line is the same; and the verdict is the one the edge table expects
// (TestLogfmtParseRiskPatterns holds the level key, this table the issue's filter keys).
//
// conformance: quality/probe-regexp-parse-cost, quality/logfmt-parse-risk-candidates
func TestLogfmtRiskPatternsMatchTheNegatedClassSpelling(t *testing.T) {
	lines := equivalenceLines()
	for _, field := range logfmtRiskKeys {
		got, want := newLogfmtRiskPatterns(field), negatedClassLogfmtRiskPatterns(field)
		for _, pair := range [][3]string{
			{"key", got.key, want.key}, {"wellFormed", got.wellFormed, want.wellFormed}, {"repeated", got.repeated, want.repeated},
			{"keyAssignment", got.keyAssignment, want.keyAssignment}, {"safeValue", got.safeValue, want.safeValue},
		} {
			after, before := regexp.MustCompile(pair[1]), regexp.MustCompile(pair[2])
			for _, line := range lines {
				if a, b := after.MatchString(line), before.MatchString(line); a != b {
					t.Errorf("%s %s: %q: vlNotInRun matches %v, [^set] %v", field, pair[0], line, a, b)
				}
			}
		}
	}
	for _, tc := range []struct {
		line, field string
		risky       bool
	}{
		{`level=info msg="payment processed" amount=12.50 currency=EUR provider=stripe`, "provider", false},
		{`level=info msg="payment processed" amount=12.50 currency=EUR provider=stripe`, "currency", false},
		{"amount=1\tprovider=stripe", "provider", true},                  // Loki splits on tabs
		{`provider=stripe provider=paypal`, "provider", true},            // repeated key
		{`msg="a \"b\"" provider=stripe`, "provider", true},              // escaped quote before the key
		{`msg="unclosed provider=stripe`, "provider", true},              // broken quote
		{`currency=€UR`, "currency", true},                               // non-ASCII value
		{`currency='EUR' msg=x`, "currency", true},                       // unpack_logfmt unquotes single quotes
		{`a=b=c currency=EUR`, "currency", true},                         // an equals sign inside a value
		{`currency="EUR" provider=stripe`, "currency", false},            // a quoted plain value
		{`currency= provider=stripe`, "currency", false},                 // an empty value
		{`no key here at all`, "provider", false},                        // no key
		{`providers=stripe`, "provider", false},                          // a longer key holding the name
		{`level=info provider=stripe  currency=EUR`, "provider", true},   // two spaces
		{`host_id=h-1 msg="x"`, "host_id", false},                        // a key holding an underscore
		{"host_id=h-1\x00", "host_id", true},                             // a control byte
		{`ID="ab\"cd" caller=handler1.go:1`, "ID", true},                 // semantics/ordered-logfmt-escaped-quote
		{`ID=ab"cd caller=handler1.go:1`, "ID", true},                    // a quote inside an unquoted value
		{`level=info ID=` + strings.Repeat("ab", 200), "ID", false},      // a long plain value
		{`level=info ID=` + strings.Repeat("ab", 200) + `"`, "ID", true}, // a long value ending in a quote
	} {
		if got := logfmtLineIsRisk(tc.line, tc.field); got != tc.risky {
			t.Errorf("%s %q: risky=%v, want %v", tc.field, tc.line, got, tc.risky)
		}
		want := negatedClassLogfmtRiskPatterns(tc.field)
		match := func(pattern string) bool { return regexp.MustCompile(pattern).MatchString(tc.line) }
		if before := match(want.key) && (!match(want.wellFormed) || match(want.repeated) || (match(want.keyAssignment) && !match(want.safeValue))); before != tc.risky {
			t.Errorf("%s %q: the [^set] spelling says risky=%v, want %v", tc.field, tc.line, before, tc.risky)
		}
	}
}

// VictoriaLogs itself (test/oracle/vl store, v1.49.0 and v1.54.0) accepts every probe pattern written with
// vlNotInRun and selects with it the same lines as with the [^set] spelling, over the risky-line grid.
//
// conformance: quality/probe-regexp-parse-cost, quality/logfmt-parse-risk-candidates
func TestLogfmtRiskPatternsVictoriaLogsSelectTheSameLines(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs VictoriaLogs' own storage and query code: LVP_RUN_ORACLES=1")
	}
	lines := equivalenceLines()
	rows := make([]oraclerun.StoreRow, len(lines))
	for i, line := range lines {
		rows[i] = oraclerun.StoreRow{Stream: [][2]string{{"app", "logfmt-risk"}, {"row", strconv.Itoa(i)}}, Fields: [][2]string{{"_msg", line}}}
	}
	type pair struct{ name, after, before string }
	var pairs []pair
	var queries []string
	for _, field := range logfmtRiskKeys {
		got, want := newLogfmtRiskPatterns(field), negatedClassLogfmtRiskPatterns(field)
		for _, p := range []pair{{field + " wellFormed", got.wellFormed, want.wellFormed}, {field + " repeated", got.repeated, want.repeated}, {field + " safeValue", got.safeValue, want.safeValue}} {
			pairs = append(pairs, p)
			for _, re := range []string{p.after, p.before} {
				queries = append(queries, `{app="logfmt-risk"} | filter _msg:~`+strconv.Quote(re)+` | fields row`)
			}
		}
	}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		got, err := oraclerun.VLStore(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, rows, queries)
		if err != nil {
			t.Fatal(err)
		}
		selected := 0
		for i, p := range pairs {
			after, before := got[2*i], got[2*i+1]
			if after.Error != "" || before.Error != "" {
				t.Fatalf("%s %s: VictoriaLogs rejects a spelling: %q / %q", v.version, p.name, after.Error, before.Error)
			}
			a, b := selectedRows(after), selectedRows(before)
			if !slices.Equal(a, b) {
				t.Errorf("%s %s: vlNotInRun selects %d rows, [^set] %d", v.version, p.name, len(a), len(b))
			}
			selected += len(a)
		}
		if selected == 0 {
			t.Fatalf("%s: no pattern selected a row", v.version)
		}
	}
}

// The probe written with vlNotInRun is longer than the [^set] spelling. A text too long for VictoriaLogs' default
// -search.maxQueryLen (many keys), or one VictoriaLogs refuses as too long (an operator lowered the flag), is sent in
// the [^set] spelling, which selects the same lines: such a query keeps the base's one call and verdict. Both too
// long is VictoriaLogs' refusal, as on the base.
//
// conformance: quality/probe-regexp-parse-cost
func TestLogfmtParseRiskShortSpellingWhenTooLong(t *testing.T) {
	keys := func(n int) []string {
		out := make([]string, n)
		for i := range out {
			out[i] = fmt.Sprintf("key%02d", i)
		}
		return out
	}
	// A run written with vlNotInRun, as the probe text spells it (quoted, so without its backslashes).
	const vlNotInMark = `A-Za-z]*[A-Za-z]*)*`
	for _, tc := range []struct {
		name       string
		keys       int
		refuseOver int // VictoriaLogs' -search.maxQueryLen
		sent       []bool
		err        bool
	}{
		{"two keys", 2, vlDefaultMaxQueryLen, []bool{true}, false},
		{"25 keys: over the default limit", 25, vlDefaultMaxQueryLen, []bool{false}, false},
		{"two keys, a lowered limit", 2, 1200, []bool{true, false}, false},
		{"40 keys: both spellings too long", 40, vlDefaultMaxQueryLen, []bool{false}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var sent []bool
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_ = r.ParseForm()
				query := r.Form.Get("query")
				mu.Lock()
				sent = append(sent, strings.Contains(query, vlNotInMark))
				mu.Unlock()
				if len(query) > tc.refuseOver {
					http.Error(w, fmt.Sprintf("the `query` arg length cannot exceed -search.maxQueryLen=%d bytes", tc.refuseOver), http.StatusBadRequest)
					return
				}
				w.Header().Set("Content-Type", "application/x-ndjson")
			}))
			t.Cleanup(srv.Close)
			p := newSlidingTestProxy(t, srv.URL)
			s0 := time.Unix(1700000400, 0).UTC()
			risky, _, err := p.logfmtParseRisk(context.Background(), `app:="a"`, keys(tc.keys), nil, s0, s0.Add(time.Hour), logfmtCandidatesSeen)
			if (err != nil) != tc.err || risky {
				t.Fatalf("risky=%v err=%v, want err=%v", risky, err, tc.err)
			}
			mu.Lock()
			defer mu.Unlock()
			if !slices.Equal(sent, tc.sent) {
				t.Fatalf("probes sent (true: the vlNotInRun spelling) %v, want %v", sent, tc.sent)
			}
		})
	}
	// The two spellings' probes give the same verdict on risky and clean windows (the candidate edge table's rows).
	for _, fields := range [][]string{{"level"}, {"level", "provider"}, {"service_version"}} {
		full, _ := logfmtParseRiskQueriesSpelled(`app:="a"`, fields, nil, false)
		short, _ := logfmtParseRiskQueriesSpelled(`app:="a"`, fields, nil, true)
		if len(short) >= len(full) || strings.Contains(short, vlNotInMark) || !strings.Contains(full, vlNotInMark) {
			t.Fatalf("%v: spellings %d and %d bytes", fields, len(full), len(short))
		}
	}
}

// The probe's patterns hold no class that is wide and holds the ASCII letters, which VictoriaLogs takes about a
// millisecond to print each time it simplifies the regexp; the [^set] spelling held several.
//
// conformance: quality/probe-regexp-parse-cost
func TestLogfmtRiskPatternsHoldNoWideLetterClass(t *testing.T) {
	for _, field := range logfmtRiskKeys {
		got, want := newLogfmtRiskPatterns(field), negatedClassLogfmtRiskPatterns(field)
		for _, pair := range [][3]string{{"wellFormed", got.wellFormed, want.wellFormed}, {"repeated", got.repeated, want.repeated}, {"safeValue", got.safeValue, want.safeValue}} {
			re, err := syntax.Parse(pair[1], syntax.Perl)
			if err != nil {
				t.Fatalf("%s %s: %v", field, pair[0], err)
			}
			if wideLetterClass(re) {
				t.Errorf("%s %s: %s holds a wide class with the ASCII letters", field, pair[0], pair[1])
			}
		}
		for _, pattern := range []string{want.wellFormed, want.repeated} {
			if before, _ := syntax.Parse(pattern, syntax.Perl); !wideLetterClass(before) {
				t.Errorf("%s: the [^set] spelling %s was expected to hold one", field, pattern)
			}
		}
	}
}

// Printing the probe's patterns, which VictoriaLogs repeats while it simplifies a regexp on every query parse, takes
// microseconds.
//
// conformance: quality/probe-regexp-parse-cost
func TestLogfmtRiskPatternsPrintCheaply(t *testing.T) {
	if raceDetectorEnabled {
		t.Skip("timing under the race detector")
	}
	got := newLogfmtRiskPatterns("provider")
	for _, pattern := range []string{got.wellFormed, got.repeated} {
		re, err := syntax.Parse(pattern, syntax.Perl)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		for i := 0; i < 20; i++ {
			_ = re.String()
		}
		// The [^set] spelling of wellFormed prints in several milliseconds; the bound leaves room for a slow runner.
		if d := time.Since(start) / 20; d > 300*time.Microsecond {
			t.Errorf("%s: printing takes %v", pattern, d)
		}
	}
}

// conformance: quality/probe-regexp-parse-cost
func FuzzLogfmtRiskPatternsMatchTheNegatedClass(f *testing.F) {
	for _, line := range logfmtRiskLines {
		f.Add(line, uint8(0))
	}
	type compiled struct{ after, before []*regexp.Regexp }
	sets := make([]compiled, len(logfmtRiskKeys))
	for i, field := range logfmtRiskKeys {
		got, want := newLogfmtRiskPatterns(field), negatedClassLogfmtRiskPatterns(field)
		for _, p := range [][2]string{{got.wellFormed, want.wellFormed}, {got.repeated, want.repeated}, {got.safeValue, want.safeValue}} {
			sets[i].after = append(sets[i].after, regexp.MustCompile(p[0]))
			sets[i].before = append(sets[i].before, regexp.MustCompile(p[1]))
		}
	}
	f.Fuzz(func(t *testing.T, line string, key uint8) {
		i := int(key) % len(logfmtRiskKeys)
		for j := range sets[i].after {
			if a, b := sets[i].after[j].MatchString(line), sets[i].before[j].MatchString(line); a != b {
				t.Fatalf("%s pattern %d: %q: vlNotInRun matches %v, [^set] %v", logfmtRiskKeys[i], j, line, a, b)
			}
		}
	})
}

// BenchmarkLogfmtParseRiskQueries builds the texts of the logfmt parse-risk probe and its candidate probe for the two
// keys of Grafana's logs volume over `| logfmt | provider="stripe"`.
func BenchmarkLogfmtParseRiskQueries(b *testing.B) {
	base := `app:="payment-service" env:="production"`
	fields := []string{"level", "provider"}
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		_, _ = logfmtParseRiskQueries(base, fields, nil)
	}
}

// BenchmarkLogfmtRiskPatternsPrint is the work VictoriaLogs repeats on every query parse for each probe regexp:
// parse and print it (lib/regexutil prints a regexp several times while it simplifies it).
func BenchmarkLogfmtRiskPatternsPrint(b *testing.B) {
	got := newLogfmtRiskPatterns("provider")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for _, pattern := range []string{got.wellFormed, got.repeated, got.safeValue} {
			re, err := syntax.Parse(pattern, syntax.Perl)
			if err != nil {
				b.Fatal(err)
			}
			_ = re.Simplify().String()
		}
	}
}

// BenchmarkLogfmtRiskPatternsMatch is the per-line cost of the probe's line-shape regexps in Go's regexp package,
// which VictoriaLogs' matcher runs, over the A/B generator's payment-service lines.
func BenchmarkLogfmtRiskPatternsMatch(b *testing.B) {
	got := newLogfmtRiskPatterns("provider")
	wellFormed, repeated := regexp.MustCompile(got.wellFormed), regexp.MustCompile(got.repeated)
	lines := logfmtRiskLines[len(logfmtRiskLines)-5 : len(logfmtRiskLines)-2]
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		for _, line := range lines {
			_ = wellFormed.MatchString(line) || repeated.MatchString(line)
		}
	}
}
