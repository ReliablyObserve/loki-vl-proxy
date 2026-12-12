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

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The regexp line filters VictoriaLogs before v1.56.0 matches unlike RE2 (logsql.ExactRegexp), recorded against
// Loki's engine and VictoriaLogs' store on the oldest release the proxy supports and the oracle's pin: Loki's answer
// for every line of a fixture built to reach each wrong fast path, and VictoriaLogs' rows for the text the plan
// writes and for the text the handler sends (the outbound guard's exact form). LVP_RUN_ORACLES=1 records them.
const regexpExactRecording = "testdata/regexp-exact-oracle.json"

// regexpExactShapes are the line filters, each with the releases whose VictoriaLogs answers the plan's text unlike
// Loki on the fixture (inexact: the wrong fast paths the guard replaces) and, for a difference the guard does not
// remove, the open registry case that names it. The others are controls the guard leaves alone or rewrites into a form
// that keeps the same lines.
var regexpExactShapes = []struct {
	q       string
	inexact string // releases, space separated
	open    string // a case whose lines (with a newline) still differ after the guard
}{
	{q: `{app="a"} |~ "error\\b"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} != "zzz" !~ "a\\b"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ "x^"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ "id\\B"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ ".+timeout.+"`, inexact: "v1.49.0 v1.54.0", open: "semantics/regexp-dot-matches-newline-on-fast-paths"},
	{q: `{app="a"} |~ "GET.+api.+"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ "(GET|POST).+api.+"`, inexact: "v1.49.0"},
	{q: `{app="a"} |~ "(?s).+timeout.+"`, inexact: "v1.49.0 v1.54.0"},
	{q: `{app="a"} |~ "(?s)x."`, open: "semantics/regexp-explicit-dotall-flag-dropped-on-slow-path"},
	{q: `{app="a"} |> "a <_>a <_>"`},
	{q: `{app="a"} |~ "error\\b" or "zzz"`},
	{q: `{app="a"} |~ "err.r"`},
	{q: `{app="a"} |~ "(?i)error\\b"`},
	{q: `{app="a"} |~ ".*timeout.*"`},
}

// regexpExactLines reach each wrong fast path: a literal with a word boundary after it, a second occurrence of the
// middle literal of .+L.+ right after the first, values in front of it, and plain lines.
var regexpExactLines = []string{
	"error", "errors", "error!", "an error", "an errors x", "xerror", "error_x", "errorerror", "errorerror x", "errors error",
	"a", "a b", "ba", "aa", "aa b", "b a", "a\nb", "x", "xy", "x^", "yx", "x\n", "id", "idx", "id x", "xid", "ididx", "id id",
	"timeout", "timeoutx", "xtimeout", "xtimeoutx", "timeouttimeoutx", "xtimeouttimeoutx", "x timeout timeout x", "xtimeout\nx", "timeouttimeout\nx",
	"GETapi", "GETxapix", "GETapiapix", "GETapixapix", "POSTapiapix", "PUTapiapix", "xapiapix", "GET api api x",
	"a a a x", "a a x", "a xa y", "a a a", "a b a c", "ERROR", "err0r", "zzz",
}

type regexpExactRecord struct {
	Lines  string                                  `json:"lines"`
	Loki   map[string]string                       `json:"loki"`
	VL     map[string]map[string]map[string]string `json:"vl"` // version -> query -> sent text -> kept lines
	Errors map[string]string                       `json:"errors,omitempty"`
}

func regexpExactLinesHash() string {
	sum := sha256.Sum256([]byte(strings.Join(regexpExactLines, "\x00")))
	return hex.EncodeToString(sum[:8])
}

// regexpExactTexts are the plan's text of q and the text the handler of the profile sends.
func regexpExactTexts(t *testing.T, prof diffProfile, q string) (plan, sent string) {
	t.Helper()
	plan, err := diffLower(q, prof, false)
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	sent = diffSentText(runDiffHandler(t, prof, q, nil, false).sent)
	if sent == "" {
		t.Fatalf("%s: the handler of %s sent nothing", q, prof.name)
	}
	return plan, sent
}

// TestRegexpExactMatchesLoki holds the handler's text of each shape to Loki's answer on VictoriaLogs v1.49.0 and
// v1.54.0, and pins that the plan's text, sent as it is, is answered unlike Loki for the shapes the guard exists for.
//
// conformance: vl-regexp-re2-exact, semantics/regexp-line-filter-exact-below-vl-1-56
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
			planKept, ok1 := answers[plan]
			sentKept, ok2 := answers[sent]
			if !ok1 || !ok2 {
				t.Errorf("%s on %s: VictoriaLogs' answers are stale for %s / %s: record again with LVP_RUN_ORACLES=1", s.q, prof.name, plan, sent)
				continue
			}
			if s.open != "" {
				// The open difference: only lines with a newline differ, and they do (the case stays open until
				// VictoriaLogs reads them as Loki does).
				if !regexpExactOnlyNewlines(sentKept, loki) {
					t.Errorf("%s on %s: VictoriaLogs keeps %s for the sent %s, Loki %s: more than the open case %s", s.q, prof.name, regexpExactDescribe(sentKept), sent, regexpExactDescribe(loki), s.open)
				}
				if sentKept == loki {
					t.Errorf("%s on %s: VictoriaLogs now keeps Loki's lines: close the case %s", s.q, prof.name, s.open)
				}
				sentKept, planKept, loki = regexpExactWithoutNewlines(sentKept), regexpExactWithoutNewlines(planKept), regexpExactWithoutNewlines(loki)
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
		t.Logf("%s: %d of %d shapes answered unlike Loki without the guard, none with it (past the lines with a newline of the open cases)", prof.name, inexact, len(regexpExactShapes))
	}
}

// regexpExactOnlyNewlines is whether the kept lines a and b differ only in lines that hold a newline.
func regexpExactOnlyNewlines(a, b string) bool {
	return regexpExactWithoutNewlines(a) == regexpExactWithoutNewlines(b)
}

// regexpExactWithoutNewlines is bits with the lines that hold a newline marked dropped.
func regexpExactWithoutNewlines(bits string) string {
	out := []byte(bits)
	for i := range out {
		if i < len(regexpExactLines) && strings.Contains(regexpExactLines[i], "\n") {
			out[i] = '0'
		}
	}
	return string(out)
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
			cases = append(cases, oraclerun.ProcessCase{Query: s.q, Labels: map[string]string{"app": "a"}, Line: line})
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
			if a.Keep {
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
			rows[i] = diffStoreRow{Stream: [][2]string{{"app", "a"}}, Fields: [][2]string{{"_msg", line}}}
		}
		const tenant = 7
		inputs := []diffStoreInput{{ID: "rows", Rows: rows, Tenant: tenant, Time: true}}
		type ref struct{ q, text string }
		refs := map[string]ref{}
		for si, s := range regexpExactShapes {
			for _, prof := range profs {
				plan, sent := regexpExactTexts(t, prof, s.q)
				for _, text := range []string{plan, sent} {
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
