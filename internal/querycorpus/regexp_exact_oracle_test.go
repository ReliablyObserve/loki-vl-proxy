package querycorpus_test

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/capability"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The regexp line filters VictoriaLogs before v1.56.0 matches unlike RE2 (logsql.ExactRegexp), recorded against
// Loki's pipeline and VictoriaLogs' store on the oldest release the proxy supports and the oracle's pin: Loki's answer
// for every line of a fixture built to reach each wrong fast path, and VictoriaLogs' rows for the text the plan
// writes and for the text the handler sends (the outbound guard's exact form). LVP_RUN_ORACLES=1 records them.
const regexpExactRecording = "testdata/regexp-exact-oracle.json"

// regexpExactShapes include line filters and selector/label-filter controls. inexact names the older releases
// whose matcher still needs the legacy correction after newline normalization. Every served form is compared
// without excluding multiline rows; the label controls also preserve the unguarded lowering's recorded intent.
var regexpExactShapes = []struct {
	q       string
	inexact string // releases, space separated
	compact bool   // also read the predicate after an assembled stats pipeline forces compaction
}{
	{q: `{app="a"} |~ "error\\b"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} != "zzz" !~ "a\\b"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ "x^"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ "id\\B"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ ".+timeout.+"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ "GET.+api.+"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ "(GET|POST).+api.+"`, inexact: "v1.49.0"},
	{q: `{app="a"} |~ "(?s).+timeout.+"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ "(?s)x."`},
	{q: `{app="a"} |> "a <_>a <_>"`},
	{q: `{app="a"} |~ "error\\b" or "zzz"`},
	{q: `{app="a"} |~ "err.r"`},
	{q: `{app="a"} |~ "(?i)error\\b"`},
	{q: `{app="a"} |~ ".*timeout.*"`},
	{q: `{app="a"} |~ "foo.+"`},
	{q: `{app="a"} |~ "x(?s:.)y."`},
	{q: `{app="a"} |~ "(?s)x(?-s:.)y."`},
	{q: `{app="a", tag=~".+"}`},
	{q: `{app="a", tag!~".+"}`},
	{q: `{app="a", tag=~"(?s).+"}`},
	{q: `{app="a", tag!~"(?s).+"}`},
	{q: `{app="a", tag=~"x."}`},
	{q: `{app="a", tag=~"(?s)x."}`},
	{q: `{app="a", tag=~"(?-s:x.)"}`},
	{q: `{app="a"} | tag=~".+"`},
	{q: `{app="a"} | tag!~".+"`},
	{q: `{app="a"} | tag=~"(?s).+"`},
	{q: `{app="a"} | tag!~"(?s).+"`},
	{q: `{app="a"} | tag=~"x."`},
	{q: `{app="a"} | tag=~"(?s)x."`},
	{q: `{app="a"} | tag=~"(?-s:x.)"`},
	// Large predicates previously fit the backend's query limit before the newline branch duplicated them.
	{q: `{app="a"} |~ "(?s)` + strings.Repeat(".", 900) + `"`},
	{q: `{app="a"} |~ "` + strings.Repeat(".", 9000) + `"`},
	{q: `{app="a"} !~ "` + strings.Repeat(".", 9000) + `"`},
	{q: `{app="a"} |~ "(?s)` + strings.Repeat(".", 9000) + `"`},
	{q: `{app="a"} !~ "(?s)` + strings.Repeat(".", 9000) + `"`},
	{q: `{app="a", tag=~"` + strings.Repeat(".", 9000) + `"}`},
	{q: `{app="a"} | tag=~"` + strings.Repeat(".", 9000) + `"`},
	{q: `{app="a"}` + strings.Repeat(` |~ "`+strings.Repeat(".", 900)+`"`, 10)},
	{q: `{app="a"} |> "<_>x<_>"`, compact: true},
	{q: `{app="a"} !> "<_>x<_>"`, compact: true},
}

// Keep the predicate of a long assembled read, as the presence probe does
// for A5. The extra stage is only there to cross the split budget.
func compactPatternPredicate(t *testing.T, text string) string {
	t.Helper()
	stage := " | math 1 as " + strings.Repeat("p", 8192)
	got := logsql.GuardRegexpExact(text + stage)
	if !strings.HasSuffix(got, stage) || got == text+stage || got != logsql.GuardRegexpNewlines(text+stage) {
		t.Fatal("expected the same compact predicate under both recipient profiles")
	}
	return strings.TrimSuffix(got, stage)
}

// regexpExactLines reach each wrong fast path: a literal with a word boundary after it, a second occurrence of the
// middle literal of .+L.+ right after the first, values in front of it, and plain lines.
var regexpExactLines = []string{
	"error", "errors", "error!", "an error", "an errors x", "xerror", "error_x", "errorerror", "errorerror x", "errors error",
	"a", "a b", "ba", "aa", "aa b", "b a", "a\nb", "x", "xy", "x^", "yx", "x\n", "id", "idx", "id x", "xid", "ididx", "id id",
	"timeout", "timeoutx", "xtimeout", "xtimeoutx", "timeouttimeoutx", "xtimeouttimeoutx", "x timeout timeout x", "xtimeout\nx", "timeouttimeout\nx",
	"GETapi", "GETxapix", "GETapiapix", "GETapixapix", "POSTapiapix", "PUTapiapix", "xapiapix", "GET api api x",
	"a a a x", "a a x", "a xa y", "a a a", "a b a c", "ERROR", "err0r", "zzz",
	"", "\n", "x\ny", "x\nz", "err\nr", "foo\n", "foo\nx", "x\ny\n",
	strings.Repeat("x", 8999), strings.Repeat("x", 9000),
	strings.Repeat("x", 4500) + "\n" + strings.Repeat("x", 4499),
}

type regexpExactRecord struct {
	Lines  string                                  `json:"lines"`
	Loki   map[string]string                       `json:"loki"`
	VL     map[string]map[string]map[string]string `json:"vl"` // version -> query -> sent text -> kept lines
	Errors map[string]string                       `json:"errors,omitempty"`
}

func regexpExactLinesHash() string {
	rows := make([]diffStoreRow, len(regexpExactLines))
	for i, line := range regexpExactLines {
		rows[i] = regexpExactRow(line)
	}
	data, _ := json.Marshal(rows)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:8])
}

func regexpExactRow(line string) diffStoreRow {
	return diffStoreRow{Stream: [][2]string{{"app", "a"}, {"tag", line}}, Fields: [][2]string{{"_msg", line}}}
}

// A reserved field or its mapped name is read through the stream index rather than the ordinary field filter.
// Reuse the same label values and Loki answer to check that recipient too.
func regexpExactNativeStreamText(q string) string {
	var pattern string
	switch q {
	case `{app="a", tag=~"x."}`:
		pattern = "x."
	case `{app="a", tag=~"(?s)x."}`:
		pattern = "(?s)x."
	default:
		return ""
	}
	return (logsql.AndExpr{Left: logsql.FieldExact("app", "a"), Right: logsql.StreamFilter{Matchers: []logsql.LabelMatcher{{Name: "tag", Op: "=~", Value: pattern}}}}).String()
}

// regexpExactTexts are the plan's text of q and the text the handler of the profile sends.
func regexpExactTexts(t *testing.T, prof diffProfile, q string) (plan, sent string) {
	t.Helper()
	plan, err := diffLower(q, prof, false)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	// Supply the pin through the production observed-header path, so the v1.56 capture exercises newline-only mode.
	sent = diffSentText(runDiffHandler(t, prof, q, nil, false).sent)
	if sent == "" {
		t.Fatalf("%s: the handler of %s sent nothing", q, prof.name)
	}
	return plan, sent
}

// conformance: vl-regexp-re2-exact, semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path
func TestRegexpGuardObservedAndUnknownReceipts(t *testing.T) {
	profiles := diffProfiles()
	var known diffProfile
	for _, profile := range profiles {
		if profile.version == "v1.56.0" {
			known = profile
		}
	}
	if known.version == "" {
		t.Fatal("this receipt control needs the v1.56 profile")
	}
	const q = `{app="a"} |~ ".+timeout.+"`
	plan, sent := regexpExactTexts(t, known, q)
	if want := logsql.GuardRegexpNewlines(plan); sent != want {
		t.Fatalf("observed v1.56 must select newline-only guard: %s; want %s", sent, want)
	}
	unknown := known
	unknown.name, unknown.version = "unknown version receipt", ""
	guarded := diffSentText(runDiffHandler(t, unknown, q, nil, false).sent)
	if want := logsql.GuardRegexpExact(plan); guarded != want {
		t.Fatalf("unknown receipt must retain legacy correction: %s; want %s", guarded, want)
	}
	if guarded == sent {
		t.Fatal("the fixture did not discriminate known and unknown receipt modes")
	}
}

// TestRegexpExactMatchesLoki holds each served shape to Loki on the supported floor and the newest oracle pin.
// Both guard modes are recorded; legacy correction is required on older versions and newline-only on v1.56.
//
// conformance: vl-regexp-re2-exact, semantics/regexp-line-filter-exact-below-vl-1-56, semantics/regexp-dot-matches-newline-on-fast-paths, semantics/regexp-explicit-dotall-flag-dropped-on-slow-path, semantics/pattern-line-filter-anchoring
func TestRegexpExactMatchesLoki(t *testing.T) {
	t.Cleanup(querycorpus.PauseRecording())
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordRegexpExact(t)
	}
	raw, err := os.ReadFile(regexpExactRecording)
	if err != nil {
		t.Fatalf("%v: record with LVP_RUN_ORACLES=1 go test ./internal/querycorpus -run '^TestRegexpExactMatchesLoki$'", err)
	}
	var rec regexpExactRecord
	if err := json.Unmarshal(raw, &rec); err != nil {
		t.Fatal(err)
	}
	if rec.Lines != regexpExactLinesHash() {
		t.Fatal("the fixture changed: record again with LVP_RUN_ORACLES=1")
	}
	for _, prof := range diffProfiles() {
		inexact := 0
		for _, s := range regexpExactShapes {
			loki, ok := rec.Loki[s.q]
			if !ok {
				t.Errorf("%s: no Loki answer recorded: record again with LVP_RUN_ORACLES=1", s.q)
				continue
			}
			plan, sent := regexpExactTexts(t, prof, s.q)
			if sent != prof.sentForm(plan) {
				t.Errorf("%s on %s: the handler sent %s, the plan's text through the guard is %s", s.q, prof.name, sent, prof.sentForm(plan))
			}
			answers := rec.VL[prof.version][s.q]
			if s.compact {
				text := compactPatternPredicate(t, sent)
				if kept, ok := answers[text]; !ok || kept != loki {
					t.Errorf("%s on %s: compact filter %s keeps %s, Loki %s (recorded %v)", s.q, prof.name, text, regexpExactDescribe(kept), regexpExactDescribe(loki), ok)
				}
			}
			if native := regexpExactNativeStreamText(s.q); native != "" {
				if raw, ok := answers[native]; !ok {
					t.Errorf("%s on %s: native stream control needs recording", s.q, prof.name)
				} else {
					t.Logf("%s on %s: native stream before correction equals Loki: %v", s.q, prof.name, raw == loki)
				}
				for _, text := range []string{logsql.GuardRegexpExact(native), logsql.GuardRegexpNewlines(native)} {
					if kept, ok := answers[text]; !ok || kept != loki {
						t.Errorf("%s on %s: corrected native stream keeps %s, Loki %s (recorded %v)", s.q, prof.name, regexpExactDescribe(kept), regexpExactDescribe(loki), ok)
					}
				}
			}
			if strings.Contains(s.q, "tag") {
				raw, err := diffTranslate(s.q, prof, false)
				if err != nil {
					t.Fatal(err)
				}
				bits, ok := answers[raw]
				if !ok || bits != loki {
					t.Errorf("%s on %s: the unguarded lowered field intent differs: %s keeps %s, Loki %s (recorded %v)", s.q, prof.name, raw, regexpExactDescribe(bits), regexpExactDescribe(loki), ok)
				}
			}
			// The legacy correction must also be exact on a newer backend. The newline-only mode is the served
			// form once the backend has fixed the legacy defects; on older backends it remains a raw control.
			for _, legacy := range []bool{false, true} {
				text := logsql.GuardRegexpNewlines(plan)
				if legacy {
					text = logsql.GuardRegexpExact(plan)
				}
				bits, ok := answers[text]
				if !ok {
					t.Errorf("%s on %s legacy %v: no recorded answer for %s", s.q, prof.name, legacy, text)
				} else if (legacy || capability.ForRelease(capability.ParseRelease(prof.version)).On(capability.RegexpRE2Exact)) && bits != loki {
					t.Errorf("%s on %s legacy %v: sent %s keeps %s, Loki %s", s.q, prof.name, legacy, text, regexpExactDescribe(bits), regexpExactDescribe(loki))
				}
			}
			planKept, ok1 := answers[plan]
			sentKept, ok2 := answers[sent]
			if !ok1 || !ok2 {
				t.Errorf("%s on %s: VictoriaLogs' answers are stale for %s / %s: record again with LVP_RUN_ORACLES=1", s.q, prof.name, plan, sent)
				continue
			}

			if sentKept != loki {
				t.Errorf("%s on %s: VictoriaLogs keeps %s for the sent %s, Loki %s", s.q, prof.name, regexpExactDescribe(sentKept), sent, regexpExactDescribe(loki))
			}
			want := strings.Contains(" "+s.inexact+" ", " "+prof.version+" ")
			if (planKept != loki) != want {
				t.Errorf("%s on %s: the plan's text %s sent as it is keeps %s, Loki %s (inexact before the guard on this release: %v)", s.q, prof.name, plan, regexpExactDescribe(planKept), regexpExactDescribe(loki), want)
			}
			if planKept != loki {
				inexact++
			}
		}
		t.Logf("%s: %d of %d shapes need legacy correction after newline normalization; every required guard mode equals Loki", prof.name, inexact, len(regexpExactShapes))
	}
}

// regexpExactDescribe lists the kept lines of a bit string.
func regexpExactDescribe(bits string) string {
	var kept []string
	for i, b := range bits {
		if b == '1' && i < len(regexpExactLines) {
			kept = append(kept, fmt.Sprintf("%q", regexpExactLines[i]))
		}
	}
	return "[" + strings.Join(kept, " ") + "]"
}

func recordRegexpExact(t *testing.T) {
	t.Helper()
	root := filepath.Join("..", "..")
	rec := regexpExactRecord{Lines: regexpExactLinesHash(), Loki: map[string]string{}, VL: map[string]map[string]map[string]string{}}
	var cases []oraclerun.ProcessCase
	for _, s := range regexpExactShapes {
		for _, line := range regexpExactLines {
			labels := map[string]string{}
			for _, pair := range regexpExactRow(line).Stream {
				labels[pair[0]] = pair[1]
			}
			cases = append(cases, oraclerun.ProcessCase{Query: s.q, Labels: labels, Line: line})
		}
	}
	answers, err := oraclerun.LokiProcess(filepath.Join(root, "test", "oracle", "loki"), cases)
	if err != nil {
		t.Fatal(err)
	}
	for i, s := range regexpExactShapes {
		var b strings.Builder
		for j := range regexpExactLines {
			a := answers[i*len(regexpExactLines)+j]
			if a.Error != "" {
				t.Fatalf("%s: Loki: %s", s.q, a.Error)
			}
			if a.Selected && a.Keep {
				b.WriteByte('1')
			} else {
				b.WriteByte('0')
			}
		}
		rec.Loki[s.q] = b.String()
	}
	byVersion := map[string][]diffProfile{}
	for _, prof := range diffProfiles() {
		byVersion[prof.version] = append(byVersion[prof.version], prof)
	}
	versions := make([]string, 0, len(byVersion))
	for v := range byVersion {
		versions = append(versions, v)
	}
	sort.Strings(versions)
	for _, version := range versions {
		profs := byVersion[version]
		rows := make([]diffStoreRow, len(regexpExactLines))
		for i, line := range regexpExactLines {
			rows[i] = regexpExactRow(line)
		}
		const tenant = 7
		inputs := []diffStoreInput{{ID: "rows", Rows: rows, Tenant: tenant, Time: true}}
		type ref struct{ q, text string }
		refs := map[string]ref{}
		for si, s := range regexpExactShapes {
			for _, prof := range profs {
				plan, sent := regexpExactTexts(t, prof, s.q)
				raw, err := diffTranslate(s.q, prof, false)
				if err != nil {
					t.Fatal(err)
				}
				texts := []string{raw, plan, sent, logsql.GuardRegexpExact(plan), logsql.GuardRegexpNewlines(plan)}
				if s.compact {
					texts = append(texts, compactPatternPredicate(t, sent))
				}
				if native := regexpExactNativeStreamText(s.q); native != "" {
					texts = append(texts, native, logsql.GuardRegexpExact(native), logsql.GuardRegexpNewlines(native))
				}
				for _, text := range texts {
					id := fmt.Sprintf("q/%d/%s", si, shortHash(text))
					if _, dup := refs[id]; dup {
						continue
					}
					refs[id] = ref{s.q, text}
					inputs = append(inputs, diffStoreInput{ID: id, Query: text, Tenant: tenant, Time: true})
				}
			}
		}
		rec.VL[version] = map[string]map[string]string{}
		for _, v := range runDiffStore(t, filepath.Join(root, "test", "oracle", "vl"), profs[0].modfile, inputs) {
			r, ok := refs[v.ID]
			if !ok {
				continue
			}
			if v.Error != "" {
				t.Fatalf("%s: VictoriaLogs %s rejects %s: %s", r.q, version, r.text, v.Error)
			}
			bits := []byte(strings.Repeat("0", len(regexpExactLines)))
			for _, row := range v.Rows {
				if i := diffRowIndex(row); i >= 0 && i < len(bits) {
					bits[i] = '1'
				}
			}
			if rec.VL[version][r.q] == nil {
				rec.VL[version][r.q] = map[string]string{}
			}
			rec.VL[version][r.q][r.text] = string(bits)
		}
	}
	out, err := json.MarshalIndent(rec, "", " ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(regexpExactRecording, append(out, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
}
