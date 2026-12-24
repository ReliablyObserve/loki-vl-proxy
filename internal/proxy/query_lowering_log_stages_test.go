package proxy

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus/plancorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/blankspace"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
)

// logStageFlipCandidates are the stage families of log queries the tests serve from the lowering on a proxy of their
// own (withFlippedLogStages), to prove a flip of them ready.
var logStageFlipCandidates = []string{"LevelFilter", "UnspacedParser", "JSON", "Logfmt", "DropKeep", "LabelFormat", "LineFormat", "RegexpPattern", "Decolorize"}

// unspacedParserRE finds a regexp or pattern parser written with no blank before its quoted expression.
var unspacedParserRE = regexp.MustCompile("(\\|\\s*(?:regexp|pattern))([\"`])")

// respaced is q with a blank between each regexp or pattern parser and its expression: the spelling the string
// translator writes as the plan writes both (semantics/translator-copies-unspaced-parser), where it copies the
// unspaced one into a pipe VictoriaLogs rejects. The tests hold a query with an unspaced parser to the translator's
// text of its spaced spelling.
func respaced(q string) string { return unspacedParserRE.ReplaceAllString(q, "$1 $2") }

// withFlippedLogStages makes p serve the stage families it serves today and the given ones from the lowering.
func withFlippedLogStages(p *Proxy, names ...string) {
	p.flippedLogStages = lower.LogStagesOf(append(append([]string(nil), QueryPlanFlippedLogStages...), names...))
}

// newLoweringProfileProxy is a proxy of one of loweringParityProfiles, without a translation cache.
func newLoweringProfileProxy(t testing.TB, name string, config func(*Config), version string) *Proxy {
	t.Helper()
	cfg := Config{BackendURL: "http://unused", Cache: cache.New(time.Minute, 100), LogLevel: "error"}
	config(&cfg)
	p, err := New(cfg)
	if err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	if version != "" {
		p.setReleaseForTest(version)
	}
	p.translationCache = nil
	return p
}

// logLoweringProfile is the lowering profile the proxy's translation gives a log query (after backendLogQuery).
func logLoweringProfile(ctx context.Context, p *Proxy, normalized string, keepLine bool) lower.Profile {
	caps := p.logsqlCapabilities()
	caps.NoDetectedLevelBodyScan = !p.detectedLevelBodyScan
	return p.loweringProfile(translate.WithStreamLabels(p.labelTranslator.ToVL, p.plainStreamLabelNames(ctx, normalized)), p.streamFieldsMap, caps, keepLine)
}

// Every log query of the plan corpus is translated to the same text, through the request's own translation
// (translateLogResponseQuery, which keeps the line aside for a line_format the Loki-compatible profile evaluates), with
// the candidate stage families served from the lowering and with none: the plan writes the string translator's text,
// byte for byte, so the flip moves neither the translation cache, nor the requests VictoriaLogs sees, nor the keys of
// its answers. Each candidate family is served on the corpus under every profile.
//
// conformance: architecture-syntax-package-layering
func TestQueryPlanLowering_LogCorpusTextParity(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	corpus, err := plancorpus.Queries(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	candidates := lower.LogStagesOf(logStageFlipCandidates)
	total := map[string]int{}
	for _, prof := range loweringParityProfiles {
		t.Run(prof.name, func(t *testing.T) {
			on := newLoweringProfileProxy(t, prof.name, prof.config, prof.version)
			off := newLoweringProfileProxy(t, prof.name, prof.config, prof.version)
			withFlippedLogStages(on, logStageFlipCandidates...)
			off.flippedLogStages = 0
			ctx := context.Background()
			differs := 0
			served := map[lower.LogStages]int{}
			for _, q := range corpus {
				if !strings.HasPrefix(strings.TrimSpace(q), "{") {
					continue
				}
				if plan := resolvedPlan(q); plan != nil && misreadFilterValue(plan.Root, misreadMarker) {
					// A label filter value with the translator's marker bytes: the plan keeps the value, the
					// translator cuts it (semantics/translator-reads-marker-bytes-in-quoted-value, held to Loki by
					// TestMarkerBytesInLabelValueMeanWhatLokiMeans), so the texts differ by design.
					continue
				}
				if plan := resolvedPlan(q); plan != nil && lower.WritesNumericEquality(plan) {
					// A numeric equality after a parser: the plan compares the value as a number, the translator the
					// literal's text (semantics/label-filter-numeric-equality, held to Loki by
					// TestNumericEqualityAfterParserMatchesLoki), so the texts differ by design.
					continue
				}
				if plan := resolvedPlan(q); plan != nil && lower.WritesKeepBlank(plan) {
					// A matcher keep before a stage that reads its name: the plan blanks the values Loki's keep removes
					// (semantics/keep-names-and-matchers, held to Loki by TestPlanMatchesLokiOnLogQueries).
					continue
				}
				if plan := resolvedPlan(q); plan != nil && writesStoredDottedLabel(on, plan) {
					// A filter after a parser on a label read from a stored field spelled with dots: the plan reads the
					// stored field or the parsed key (semantics/otel-name-label-filter-after-parser, held to Loki by
					// TestOTelParsedLabelFilterMatchesLoki), the translator the stored field alone.
					continue
				}
				if plan := resolvedPlan(q); plan != nil && writesStoredSpellings(on, plan) {
					// A filter on an underscore name reads its other stored spellings
					// (semantics/underscore-label-filter-on-stored-dotted-field, held to Loki by
					// TestStoredSpellingFilterMatchesLoki).
					continue
				}
				got, gotErr := on.translateLogResponseQuery(ctx, q)
				want, wantErr := off.translateLogResponseQuery(ctx, respaced(q))
				// A filter on detected_level after a stage is written ahead of it
				// (semantics/level-filter-after-stage, held to Loki by TestLevelFilterAfterStageMatchesLoki).
				plan0 := resolvedPlan(q)
				ahead := plan0 != nil && lower.WritesLevelAfterStage(plan0)
				// A regexp whose named group can be empty, or a pattern with a named placeholder: the plan sends the
				// stage with its capture markers, the translator as written (semantics/regexp-empty-group-label,
				// semantics/pattern-empty-capture-label, held to Loki by TestRegexpEmptyGroupLabelsMatchLoki and
				// TestPatternEmptyCaptureLabelsMatchLoki); the row still counts for the families that serve it.
				markers := plansParsedEmptyLabels(plan0)
				if !ahead && !markers && (got != want || (gotErr == nil) != (wantErr == nil)) {
					if differs++; differs <= 10 {
						t.Errorf("%q:\n flip on  %q %v\n flip off %q %v", q, got, gotErr, want, wantErr)
					}
				}
				query, keepLine := on.backendLogQuery(q)
				normalized := strings.TrimSpace(query)
				canon := logqlpkg.CanonicalizeLogRanges(normalized)
				if !logqlpkg.MayHaveNonFilterStage(canon) {
					continue
				}
				if _, ok := on.lowerLogSelect(ctx, canon, logLoweringProfile(ctx, on, normalized, keepLine)); !ok {
					continue
				}
				plan, err := loweringPlan(ctx, canon)
				if err != nil {
					t.Fatalf("%q: served, but does not plan: %v", q, err)
				}
				// A query with an unspaced parser is served with its regexp and pattern parsers (UnspacedParser).
				stages, _ := lower.PlanLogStages(plan)
				allowed := candidates
				if respaced(q) != q {
					allowed |= lower.LogRegexpPattern
					stages |= lower.LogUnspacedParser
				}
				if stages == 0 || stages&^allowed != 0 {
					t.Errorf("%q: served with stage families %b, the candidates are %b", q, stages, allowed)
				}
				served[stages]++
			}
			for _, name := range logStageFlipCandidates {
				st := lower.LogStagesOf([]string{name})
				n := 0
				for set, c := range served {
					if set&st != 0 {
						n += c
					}
				}
				total[name] += n
				if n == 0 {
					t.Errorf("%s is flipped, but no corpus row is served from the lowering", name)
				}
			}
		})
	}
	names := make([]string, 0, len(total))
	for n := range total {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		t.Logf("served from the lowering: %-14s %d translations", n, total[n])
	}
}

// The log screen (lower.ScreenLogStages) holds to the typed gate on every log query of the corpus with more than line
// and label filters, under every translator profile, with the candidate families flipped: it names the plan's
// families for every query the plan serves; the queries it passes that the plan then leaves to the translator (a
// parse, build and resolve on top of the translation) stay under 0.5% of those it passes; and the served queries it
// turns away (translated by the string translator at its own cost) under 2% of the served ones.
//
// conformance: architecture-syntax-package-layering
func TestQueryPlanLowering_LogScreenCorpus(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	corpus, err := plancorpus.Queries(filepath.Join("..", ".."))
	if err != nil {
		t.Fatal(err)
	}
	var served, passed, wasted, lost int
	for _, prof := range loweringParityProfiles {
		p := newLoweringProfileProxy(t, prof.name, prof.config, prof.version)
		withFlippedLogStages(p, logStageFlipCandidates...)
		ctx := context.Background()
		for _, q := range corpus {
			if !strings.HasPrefix(strings.TrimSpace(q), "{") {
				continue
			}
			query, keepLine := p.backendLogQuery(q)
			normalized := strings.TrimSpace(query)
			canon := logqlpkg.CanonicalizeLogRanges(normalized)
			if !logqlpkg.MayHaveNonFilterStage(canon) {
				continue
			}
			plan, err := loweringPlan(ctx, canon)
			if err != nil {
				continue
			}
			lp := logLoweringProfile(ctx, p, normalized, keepLine)
			// What the typed gate serves, without the screen; and what the proxy serves, with it.
			allowed := p.flippedLogStages
			screen := lower.ScreenLogStagesIn(canon, allowed)
			if screen&allowed&lower.LogUnspacedParser != 0 {
				allowed |= lower.LogRegexpPattern
			}
			ok := servesLogStages(plan, lp, allowed)
			if ok {
				_, err := lower.Plan(plan, lp)
				ok = err == nil
			}
			planned, _ := lower.PlanLogStages(plan)
			screenOK := screen != 0 && screen&^allowed == 0
			if _, servedNow := p.lowerLogSelect(ctx, canon, lp); servedNow != (ok && screenOK) {
				t.Errorf("%q: the proxy serves it: %v; the gate %v, the screen %b", canon, servedNow, ok, screen)
			}
			if ok {
				served++
			}
			if screenOK {
				passed++
			}
			switch {
			case ok && screenOK && screen&^lower.LogUnspacedParser != planned:
				t.Errorf("%q: the screen names families %b, the plan holds %b", canon, screen, planned)
			case ok && !screenOK:
				if lost++; lost <= 5 {
					t.Logf("served by the gate, turned away by the screen: %q", canon)
				}
			case !ok && screenOK:
				if wasted++; wasted <= 5 {
					t.Logf("passed by the screen, left to the translator: %q", canon)
				}
			}
		}
	}
	t.Logf("log rows served %d, passed by the screen %d, passed and left to the translator %d, served and turned away %d", served, passed, wasted, lost)
	if served == 0 || wasted*200 > passed || lost*50 > served {
		t.Fatalf("the screen passes %d rows the plan leaves to the translator (of %d passed) and turns away %d served rows (of %d)", wasted, passed, lost, served)
	}
}

// FuzzLogFlipGate holds the log stage flip to the string translator on any log query: with the candidate stage
// families flipped, a query is translated to the same text as with none flipped (the translator's, or the plan's for a
// filter-only query, which the filter flip already serves), or to the translator's text with its keyword label names
// quoted (lower.QuoteKeywordFieldText: VictoriaLogs rejects them bare, semantics/translator-writes-keyword-field-names-bare);
// the screen, the gate and the lowering never panic out of lowerLogSelect. The translator is held to the spelling it
// reads as Loki does (spelledAsTranslatorReads), as in FuzzMetricFlipGate: a tab, a line feed or a carriage return
// after a parser keyword is Loki's blank, which the translator copies into a pipe VictoriaLogs rejects
// (semantics/translator-reads-only-space-between-tokens).
//
// conformance: architecture-syntax-package-layering, semantics/translator-reads-only-space-between-tokens, semantics/translator-reads-detected-level-in-a-longer-name
func FuzzLogFlipGate(f *testing.F) {
	for _, q := range []string{
		`{app="a"} | detected_level="error"`, `{service_name="a"} |= "x" | detected_level=~"error|warn" | status >= 500`,
		`{app="a"} | detected_level="error" | s="a detected_level b"`, `{app="a"} | detected_level="error" | n > -5`,
		`{app="a"} | detected_level="error" | _time="x"`, `{app="a"} | detected_level="error" | o="\x01"`,
		`{app="a"} | (detected_level="error" or detected_level="warn") and not="x"`, `{app="a"} | json | detected_level="x"`,
		`{app="a"} | detected_level="x" | json | status == 500`, `{app="a"} | service_name="x" | detected_level="y"`,
		`{app="a"} | detected_level`, `{app="a"} | json | status="500"`, `{app="a"} |pattern"<_> <m>"`,
		`{app="a"} |= "x" | json m="a.b", n="c" | m="x"`, `{app="a"} | logfmt --strict | status >= 500 | path = "/a"`,
		`{app="a"} | json | drop a, b | keep c, d`, `{app="a"} | keep a="x", b="y"`, `{app="a"} | drop detected_level`,
		`{app="a"} | json | label_format x="{{.a}}", y=z`, `{app="a"} | json | line_format "{{.a}} {{.b}}"`,
		`{app="a"} | pattern "<_> <m> <_>" | m="GET"`, "{app=\"a\"} | regexp `(?P<m>[A-Z]+) ` | m=\"GET\"",
		`{app="a"} | logfmt | line_format "{{.msg}}" | json | level="error"`, `{app="a"} | json | _time="x"`,
		// A blank Loki skips where the translator reads only a space (found by this target on main).
		"{A=\"0\"}|keep\rA", "{A=\"0\"}|drop\tA", "{A=\"0\"} |\tjson\nA", "{A=\"0\"}|logfmt\r\na", "{A=\"0\"} | json |\tline_format\t\"x\"",
		"{A=\"0\"}  |  label_format  a=b", "{A=\"0\"}|regexp\t`(?P<a>x)`", "{A=\"0\"}|pattern\r\"<a> x\"", "{A=\"0\"}|\ta=\"b\"",
		"({A=\"0\"} |A0> + 00)", "({A=\"0\"} | json |\tkeep\ta)",
		// A blank Loki skips other than a space before a parser's expression (the translator copies the parser as written,
		// semantics/translator-reads-only-space-between-tokens), capture names with a leading digit, and the characters
		// Loki rejects there.
		"{A=\"0\"}|regexp\t`(?<0>0)`", "{A=\"0\"} |regexp\n`(?P<0a>x)`", "{A=\"0\"}|pattern\r\n\"<a> x\"",
		"{A=\"0\"} | regexp \t\"(?P<9>x)(?P<b>y)\"", "{A=\"0\"} |= \"x\" |regexp\r`(?<a>0)`", "{A=\"0\"}|regexp\v`(?<a>0)`",
		"{A=\"0\"}|regexp\f`(?<a>0)`", "{A=\"0\"}|pattern\u0085\"<a> x\"", "{A=\"0\"}|regexp\u00a0`(?<a>0)`",
		// A level filter behind a drop or keep matcher on the label, or a parser after a removal: the plan holds the value.
		`{app="a"} | drop detected_level="x" | json | detected_level="y"`, `{app="a"} | keep a | logfmt | detected_level!="z"`,
		`{app="a"} | keep detected_level!="info" | detected_level=~"error|warn"`,
	} {
		f.Add(q)
	}
	newProxy := func() *Proxy {
		p := newLoweringProfileProxy(f, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores }, "")
		return p
	}
	on, off := newProxy(), newProxy()
	withFlippedLogStages(on, logStageFlipCandidates...)
	off.flippedLogStages = 0
	f.Fuzz(func(t *testing.T, q string) {
		// A log query, written in parentheses too (`({A="0"} |A0> + 00)`, which the metric gate leaves here).
		if len(q) > 512 || !strings.HasPrefix(logqlpkg.CanonicalizeLogRanges(strings.TrimSpace(q)), "{") {
			return
		}
		// The query as the handlers and the translation read it (lowercaseQueryKeywords), and only one the request's
		// validation accepts.
		q = logqlpkg.LowercaseKeywords(logqlpkg.StripParserFlags(logqlpkg.StripComments(q)))
		if logqlpkg.ParseAndValidate(q) != nil {
			return
		}
		if err := logFlipGateHolds(on, off, q); err != "" {
			t.Fatal(err)
		}
	})
}

// logFlipGateHolds is FuzzLogFlipGate's check of one valid log query on the flipped (on) and unflipped (off) proxies:
// empty when the flipped text is the translator's of the spelling it reads as Loki does, else the difference.
func logFlipGateHolds(on, off *Proxy, q string) string {
	ctx := context.Background()
	// A numeric equality after a parser is served from the plan, which compares the value as a number where the
	// translator writes the literal's text (semantics/label-filter-numeric-equality): held to Loki by its differential.
	// So is a keep whose rejected matcher values the plan blanks (semantics/keep-names-and-matchers).
	// So is a filter after a parser on a label read from a stored field spelled with dots
	// (semantics/otel-name-label-filter-after-parser).
	if plan := resolvedPlan(q); plan != nil && (lower.WritesNumericEquality(plan) || lower.WritesKeepBlank(plan) || lower.WritesLevelAfterStage(plan) ||
		writesStoredDottedLabel(on, plan) || writesStoredSpellings(on, plan)) {
		return ""
	}
	// So is a regexp group that can match nothing or a pattern with a named placeholder, whose plan writes the capture
	// markers (semantics/regexp-empty-group-label, semantics/pattern-empty-capture-label).
	if plansParsedEmptyLabels(resolvedPlan(q)) {
		return ""
	}
	reads := spelledAsTranslatorReads(q)
	got, gotErr := on.translateLogResponseQuery(ctx, q)
	want, wantErr := off.translateLogResponseQuery(ctx, reads)
	// A respelled parser's expression is quoted by the plan, where the translator copies the spaced spelling's as it
	// is written: a control byte is escaped in one and raw in the other, the same string to LogsQL.
	respelled := reads != q && sameLogsQL(got, want)
	// A query with an unspaced parser the screen leaves to the translator gets the translator's own text, as with
	// nothing flipped.
	if !respelled && reads != q {
		unflipped, _ := off.translateLogResponseQuery(ctx, q)
		respelled = got == unflipped
	}
	// The string translator reads a label filter before a parser whose name holds detected_level (`Adetected_level`)
	// as Loki's detected_level and unpacks the line as logfmt first; the plan filters the label the query names, as
	// Loki does (semantics/translator-reads-detected-level-in-a-longer-name). The translator's text differs from the
	// plan's by that unpack and by the filter pipes the plan folds into the stream filter or writes as a pipe of its
	// own, so the two are compared without the unpack and with every filter pipe folded.
	if got != want && sameLongerLevelFilter(got, want) && levelBeforeParser(q) {
		want = got
	}
	if (got != want && got != lower.QuoteKeywordFieldText(want) && !respelled) || (gotErr == nil) != (wantErr == nil) {
		return fmt.Sprintf("%q:\n flip on  %q %v\n flip off %q %v", q, got, gotErr, want, wantErr)
	}
	return ""
}

// A parser the user requested must never be treated as an extra unpack.
func levelBeforeParser(q string) bool {
	plan := resolvedPlan(q)
	if plan == nil {
		return false
	}
	sel, ok := plan.Root.(*queryplan.LogSelect)
	if !ok {
		return false
	}
	for _, stage := range sel.Stages {
		switch s := stage.(type) {
		case *queryplan.Parse:
			return false
		case *queryplan.LabelFilter:
			if s.Expr != nil && strings.Contains(s.Expr.String(), "detected_level") {
				return true
			}
		}
	}
	return false
}

// sameLongerLevelFilter allows only the extra unpack before the longer name.
// Keep explicit parsers and quoted values intact on both sides.
func sameLongerLevelFilter(got, want string) bool {
	if !strings.Contains(want, " | unpack_logfmt | filter ") {
		return false
	}
	pipes := splitLogsQLPipes(want)
	for i, pipe := range pipes {
		if pipe != "unpack_logfmt" {
			continue
		}
		if i+1 == len(pipes) || !strings.HasPrefix(pipes[i+1], "filter ") {
			return false
		}
		filter, err := logsql.ParseFilter(strings.TrimPrefix(pipes[i+1], "filter "))
		if err != nil || flipLevelFields(filter) != longerLevel {
			return false
		}
		pipes = append(pipes[:i], pipes[i+1:]...)
		return foldLevelFilterPipes(splitLogsQLPipes(got)) == foldLevelFilterPipes(pipes)
	}
	return false
}

func foldLevelFilterPipes(pipes []string) string {
	var b strings.Builder
	b.WriteString(pipes[0])
	for _, pipe := range pipes[1:] {
		if filter, ok := strings.CutPrefix(pipe, "filter "); ok {
			b.WriteByte(' ')
			b.WriteString(filter)
		} else {
			b.WriteString(" | ")
			b.WriteString(pipe)
		}
	}
	return b.String()
}

// Both flags together disqualify a filter that also uses the actual level.
const (
	longerLevel = 1 << iota
	actualLevel
)

func flipLevelFields(e logsql.FilterExpr) int {
	switch f := e.(type) {
	case logsql.FieldFilter:
		if f.Field == "detected_level" {
			return actualLevel
		}
		if strings.Contains(f.Field, "detected_level") {
			return longerLevel
		}
	case logsql.Group:
		return flipLevelFields(f.Expr)
	case logsql.Exclude:
		return flipLevelFields(f.Expr)
	case logsql.NotExpr:
		return flipLevelFields(f.Expr)
	case logsql.AllOf:
		// Regexp rewrites can join field tests with whitespace instead of AND.
		var fields int
		for _, child := range f {
			fields |= flipLevelFields(child)
		}
		return fields
	case logsql.AndExpr:
		return flipLevelFields(f.Left) | flipLevelFields(f.Right)
	case logsql.OrExpr:
		return flipLevelFields(f.Left) | flipLevelFields(f.Right)
	}
	return 0
}

// conformance: semantics/translator-reads-detected-level-in-a-longer-name
func TestLogFlipGateLongerLevelField(t *testing.T) {
	if levelBeforeParser(`{A="0"} | logfmt | Adetected_level=""`) {
		t.Fatal("explicit parser counted as a translator insertion")
	}
	const prefix = `A:="0" | fields _time, _msg, _stream, A00000`
	const unpack = " | unpack_logfmt"
	const filter = ` | filter (A:="" and -Adetected_level:="0000000000")`
	if !sameLongerLevelFilter(prefix+filter, prefix+unpack+filter) {
		t.Fatal("missed a negated second field")
	}
	for _, other := range []string{
		` | filter detected_level:="x"`,
		` | filter (Adetected_level:="x" or detected_level:="y")`,
		` | filter Adetected_level:="x" A:="" detected_level:="y"`,
		` | filter (Adetected_level:="x" OR A:="" detected_level:="y")`,
		` | filter A:="Adetected_level"`,
		` | filter A:=" | unpack_logfmt | filter Adetected_level:="`,
	} {
		if sameLongerLevelFilter(prefix+other, prefix+unpack+other) {
			t.Errorf("ignored unpack before %q", other)
		}
	}
	for _, got := range []string{
		prefix + strings.Replace(filter, "0000000000", "1", 1),
		prefix + strings.Replace(filter, "-Adetected", "Adetected", 1),
		prefix + filter + unpack,
	} {
		if sameLongerLevelFilter(got, prefix+unpack+filter) {
			t.Errorf("ignored different plan %q", got)
		}
	}
}

// The log flip gate's edge table: a regexp or pattern parser with each spelling of the blank before its expression,
// each quote and capture names Loki reads (a leading digit included: Loki accepts `(?<0>0)`, Loki oracle, pipeline
// command). A blank Loki skips (none, a space, a tab, a line feed, a carriage return, a run of them) is the spaced
// query: the proxy serves the plan's extract pipe, the gate holds it to the translator's text of the spaced spelling,
// and the translator's own text of a spelling other than a space is the parser copied as written (the recorded
// divergence semantics/translator-reads-only-space-between-tokens, or translator-copies-unspaced-parser with no
// blank). A character Loki does not skip (a vertical tab, a form feed, U+0085, U+00A0, a control byte) is rejected by
// the request's validation (Loki's text: internal/logql TestBlankAfterKeywordMatchesLoki), so nothing is translated.
//
// conformance: semantics/translator-reads-only-space-between-tokens, semantics/translator-copies-unspaced-parser, architecture-syntax-package-layering
func TestLogFlipGate_BlankBeforeParserExpression(t *testing.T) {
	newProxy := func() *Proxy {
		return newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores }, "")
	}
	on, off, shipped := newProxy(), newProxy(), newProxy()
	withFlippedLogStages(on, logStageFlipCandidates...)
	off.flippedLogStages = 0
	ctx := context.Background()
	parsers := []string{
		"regexp`(?<0>0)`", "regexp`(?<a>0)`", "regexp\"(?P<0a>x)(?P<b>y)\"", "regexp`(?P<9>x)(?P<_0>y)`", "regexp`(?<1_>x)`",
		"pattern\"<a> <_>\"", "pattern`<_> <m> <_>`",
	}
	var served, rejected int
	for _, lead := range []string{`{A="0"}|`, `{A="0"} | `, `{A="0"} |= "x" |`} {
		for _, parser := range parsers {
			cut := strings.IndexAny(parser, "\"`")
			for _, blank := range append([]string{"", " "}, blankspace.Skipped...) {
				q := lead + parser[:cut] + blank + parser[cut:]
				if err := logqlpkg.ParseAndValidate(q); err != nil {
					t.Errorf("%q: Loki reads a blank here, the validation rejects it: %v", q, err)
					continue
				}
				if err := logFlipGateHolds(on, off, q); err != "" {
					t.Error(err)
				}
				got, err := shipped.translateLogResponseQuery(ctx, q)
				spaced, _ := shipped.translateLogResponseQuery(ctx, lead+parser[:cut]+" "+parser[cut:])
				if err != nil || got != spaced || !strings.Contains(got, "| extract") {
					t.Errorf("%q: served %q (%v), the spaced spelling %q", q, got, err, spaced)
				}
				if own, _ := off.translateLogResponseQuery(ctx, q); !strings.HasPrefix(blank, " ") && own == got {
					t.Errorf("%q: the string translator writes the plan's text %q: the recorded divergence is gone", q, own)
				}
				served++
			}
			for _, blank := range blankspace.Rejected {
				q := lead + parser[:cut] + blank + parser[cut:]
				if logqlpkg.ParseAndValidate(q) == nil {
					t.Errorf("%q: Loki rejects the character, the validation accepts it", q)
				}
				rejected++
			}
		}
	}
	t.Logf("%d spellings served from the plan, %d rejected", served, rejected)
}

// sameLogsQL reports two LogsQL texts the LogsQL parser reads as the same query.
func sameLogsQL(a, b string) bool {
	qa, err := logsql.Parse(a)
	if err != nil {
		return false
	}
	qb, err := logsql.Parse(b)
	return err == nil && qa.String() == qb.String()
}

// A regexp or pattern parser written with no blank before its quoted expression is served from the plan with the
// text the string translator writes for the spelling with the blank (semantics/translator-copies-unspaced-parser): a
// log query, with its other regexp and pattern parsers, and a metric construct served from the plan over one, also as
// the operand of a ranking or stddev the proxy evaluates itself. The translator copies the unspaced parser into a pipe
// VictoriaLogs rejects. A query with another stage the plan does not serve, and a stddev nested under an aggregation
// (translated whole by the string translator), keep the translator's text.
//
// conformance: semantics/translator-copies-unspaced-parser, architecture-syntax-package-layering
func TestQueryPlanLowering_ServesUnspacedParsers(t *testing.T) {
	p := newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores }, "")
	off := newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores; c.DisableQueryPlanLowering = true }, "")
	ctx := context.Background()
	for _, q := range []string{
		`{app="a"} |pattern"<_> <m> <_>"`, `{app="a"} |pattern"<_> <m> <_>" | m="GET"`, "{app=\"a\"} |regexp`(?P<m>[A-Z]+) ` | m!=\"x\"",
		`{app="a"} |= "x" |pattern"<_> <m> <_>" | pattern "<n> <_>" | n="1"`, `{app="a"} | detected_level="error" |pattern"<_> <m>"`,
		`count_over_time({app="a"} |pattern"<_> <m> <_>" [5m])`, `sum by (m) (rate({app="a"} |regexp"(?P<m>[A-Z]+) " [5m]))`,
	} {
		got, err := p.translateLogResponseQuery(ctx, q)
		if err != nil {
			t.Fatal(err)
		}
		want, err := off.translateLogResponseQuery(ctx, respaced(q))
		if plansParsedEmptyLabels(resolvedPlan(respaced(q))) {
			// A pattern with a named placeholder is served with the plan's own text, which carries the capture
			// markers (semantics/pattern-empty-capture-label): the spaced spelling's.
			want, err = p.translateLogResponseQuery(ctx, respaced(q))
		}
		if err != nil {
			t.Fatal(err)
		}
		if got != want || strings.Contains(got, "pattern\"") || strings.Contains(got, "regexp") && !strings.Contains(got, "extract_regexp") {
			t.Errorf("%q: served %q, want the spaced spelling's %q", q, got, want)
		}
		legacy, err := off.translateLogResponseQuery(ctx, q)
		if err != nil || legacy == got {
			t.Errorf("%q: the string translator writes %q (%v): the divergence is gone", q, legacy, err)
		}
	}
	// Left to the string translator: a stage the plan does not serve.
	if q := `{app="a"} |pattern"<_> <m>" | unpack`; true {
		got, _ := p.translateLogResponseQuery(ctx, q)
		want, _ := off.translateLogResponseQuery(ctx, q)
		if got != want {
			t.Errorf("%q: served %q, the translator writes %q", q, got, want)
		}
	}
	// Through a request: a ranking and a stddev the proxy evaluates send their operand's extract text; a stddev nested
	// under an aggregation is translated whole by the string translator and still sends the parser as written.
	up := &upstreamRecorder{}
	vl := httptest.NewServer(http.HandlerFunc(up.handler))
	t.Cleanup(vl.Close)
	rp := newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle, c.BackendURL = LabelStyleUnderscores, vl.URL }, "")
	for _, tc := range []struct {
		query   string
		extract bool
	}{
		{`topk(2, sum by (m) (count_over_time({app="a"} |pattern"<_> <m> <_>" [5m])))`, true},
		{`stddev by (m) (count_over_time({app="a"} |pattern"<_> <m> <_>" [5m]))`, true},
		{`{app="a"} |pattern"<_> <m> <_>" | m="GET"`, true},
		{`sum(stddev by (m) (count_over_time({app="a"} |pattern"<_> <m> <_>" [5m])))`, false},
	} {
		up.take()
		target := "/loki/api/v1/query_range?start=1609459200&end=1609462800&step=60&limit=100&query=" + url.QueryEscape(tc.query)
		if rec := doCompatProxyRequest(rp, target, map[string]string{"X-Scope-OrgID": "0"}); rec.Code != http.StatusOK {
			t.Fatalf("%q: %d %s", tc.query, rec.Code, rec.Body)
		}
		reqs := strings.Join(up.take(), "\n")
		if got := strings.Contains(reqs, "extract") && !strings.Contains(reqs, "pattern%22") && !strings.Contains(reqs, `pattern"`); got != tc.extract {
			t.Errorf("%q: VictoriaLogs gets the extract text: %v, want %v\n%s", tc.query, got, tc.extract, reqs)
		}
	}
	// With the flag off, and with the family not flipped, the translator answers.
	none := newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores }, "")
	none.flippedLogStages = lower.LogStagesOf([]string{"LevelFilter"})
	q := `{app="a"} |pattern"<_> <m> <_>" | m="GET"`
	if got, _ := none.translateLogResponseQuery(ctx, q); !strings.Contains(got, `pattern"`) {
		t.Errorf("not flipped: %q served %q", q, got)
	}
}

// parserFormatFamilies are the parser and formatting stage families, each with log queries the plan serves once the
// family is flipped and ones it leaves to the string translator whatever is flipped.
var parserFormatFamilies = []struct {
	family     string
	served     []string
	turnedAway []string
}{
	{"JSON", []string{
		`{app="a"} | json`, `{app="a"} |= "x" | json | status="500"`, `{app="a"} | json | latency_ms=~"5.." | path=~"/api.*"`,
		`{app="a"} | json m="a.b", n="c" | m="x"`, `{app="a"} | json | (status="500" or level!="info")`,
		`{app="a"} | json | k8s.pod.name="p"`,
	}, []string{
		`{app="a"} | drop detected_level | json | logfmt | detected_level="error"`, `{app="a"} | json | service_name="x"`,
		`{app="a"} | json | unpack`,
	}},
	{"Logfmt", []string{
		`{app="a"} | logfmt`, `{app="a"} | logfmt | latency_ms=~"5.." | path = "/api"`, `{app="a"} | logfmt --strict | level="error"`,
		`{app="a"} | logfmt a="b" | a!="x"`,
	}, []string{`{app="a"} | drop detected_level | logfmt | json | detected_level="x"`}},
	{"DropKeep", []string{
		`{app="a"} | drop a, b`, `{app="a"} | keep c, d`, `{app="a"} | drop a="x", b`, `{app="a"} | keep a="x", b="y"`,
		`{app="a"} |= "x" | drop detected_level`, `{app="a"} | keep a="x", b`,
	}, []string{`{app="a"} | drop service_name`}},
	{"LabelFormat", []string{
		`{app="a"} | label_format x="{{.a}}"`, `{app="a"} | label_format x="{{ .a }} {{.b}}", y=z`,
	}, []string{`{app="a"} | label_format x="{{.a | upper}}"`, `{app="a"} | label_format x="<a>"`}},
	{"LineFormat", []string{
		`{app="a"} | line_format "{{.a}} {{.b}}"`, `{app="a"} |= "x" | line_format "plain"`,
	}, []string{`{app="a"} | line_format "{{.a.b}}"`, `{app="a"} | line_format "{{ printf \"%s\" .a }}"`, `{app="a"} | line_format"{{.a}}"`}},
	{"RegexpPattern", []string{
		`{app="a"} | pattern "<_> <m> <_>" | m="GET"`, "{app=\"a\"} | regexp `(?P<m>[A-Z]+) ` | m=\"GET\"",
		`{app="a"} | regexp "(?P<n>\\d+)" | n > 5`,
	}, []string{`{app="a"} | pattern "\x1a<m>"`, `{app="a"} | regexp "(?P<n>\x41)"`}},
}

// A log query of a flipped parser or formatting stage family is served from the plan with the string translator's
// text, and one of a family not flipped, or one the family leaves to the translator (a numeric equality after a
// parser, a level filter after a stage, a template that is more than fields), is
// (a numeric comparison on a plain name after a parser is the guarded exact form, TestNumericEqualityServedFromPlan)
// translated by the string translator. With -query-plan-lowering=false nothing is served.
//
// conformance: architecture-syntax-package-layering
func TestQueryPlanLowering_ServesParserAndFormatStages(t *testing.T) {
	ctx := context.Background()
	p := newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores }, "")
	off := newLoweringProfileProxy(t, "underscores", func(c *Config) { c.LabelStyle = LabelStyleUnderscores; c.DisableQueryPlanLowering = true }, "")
	flipped := lower.LogStagesOf(QueryPlanFlippedLogStages)
	for _, fam := range parserFormatFamilies {
		on := flipped&lower.LogStagesOf([]string{fam.family}) != 0
		for _, q := range fam.served {
			want, err := off.translateLogResponseQuery(ctx, q)
			if err != nil {
				t.Fatalf("%s %q: %v", fam.family, q, err)
			}
			got, err := p.translateLogResponseQuery(ctx, q)
			if err == nil && got != want && plansParsedEmptyLabels(resolvedPlan(q)) {
				// A pattern with a named placeholder: the plan's text carries the capture markers the translator's
				// does not (semantics/pattern-empty-capture-label).
				want = got
			}
			if err != nil || got != want {
				t.Errorf("%s %q: %q %v, want the translator's text %q", fam.family, q, got, err, want)
			}
			if _, served := p.lowerLogSelect(ctx, q, logLoweringProfile(ctx, p, q, false)); served != on {
				t.Errorf("%s %q: served from the plan %v, the family is flipped %v", fam.family, q, served, on)
			}
		}
		for _, q := range fam.turnedAway {
			if text, served := p.lowerLogSelect(ctx, q, logLoweringProfile(ctx, p, q, false)); served {
				t.Errorf("%s %q: served %q, want the translator to answer", fam.family, q, text)
			}
		}
	}
	// With the flag off, no translation is served from the plan, every family flipped.
	withFlippedLogStages(off, logStageFlipCandidates...)
	for _, fam := range parserFormatFamilies {
		for _, q := range fam.served {
			if _, err := off.translateLogResponseQuery(ctx, q); err != nil {
				t.Fatal(err)
			}
		}
	}
	if n := shadowCounts(t, off)["flipped LogSelect"]; n != 0 {
		t.Errorf("flag off: %d translations served from the plan", n)
	}
}

// writesStoredDottedLabel is lower.WritesStoredDottedLabel with the proxy's label translation.
func writesStoredDottedLabel(p *Proxy, plan *queryplan.Plan) bool {
	if p.labelTranslator == nil {
		return false
	}
	return lower.WritesStoredDottedLabel(plan, lower.Profile{Label: p.labelTranslator.ToVL})
}

// writesStoredSpellings is lower.WritesStoredSpellings under the label style that reads them.
func writesStoredSpellings(p *Proxy, plan *queryplan.Plan) bool {
	lt := p.labelTranslator
	return lt != nil && lt.style == LabelStyleUnderscores &&
		lower.WritesStoredSpellings(plan, lower.Profile{Label: lt.ToVL, StoredSpellings: true})
}
