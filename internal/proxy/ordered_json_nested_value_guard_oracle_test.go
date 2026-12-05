package proxy

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"math/rand"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// nestedValueGuardOraclePath holds what Loki's engine (test/oracle/loki) and VictoriaLogs (test/oracle/vl store,
// v1.49.0 and v1.54.0) answered for nestedValueGuardOracleLines: per line, Loki's error_name after
// `| json | drop __error__, __error_details__`; per VictoriaLogs release, the lines the guarded probes flag, the lines
// the probes flagged before the guard, and the lines the guarded stats pipes count.
const nestedValueGuardOraclePath = "testdata/nested_value_guard_oracle.json.gz"

// nestedValueGuardOracleValue is the filtered value of the oracle lines.
const nestedValueGuardOracleValue = "ErrX"

// nestedValueGuardQuery is the volume query of the oracle lines: Grafana Explore's logs volume of a `| json` query
// with an exact filter on a label with one underscore.
const nestedValueGuardQuery = `sum by (level, detected_level) (count_over_time({app="ngv"} | json | error_name="` + nestedValueGuardOracleValue + `" | drop __error__, __error_details__ [1m]))`

// nestedValueGuardEdgeLines are the shapes of a value of error_name: top level, nested, at two depths, dotted,
// spelled with a dash or a space, both sources in both orders and values, a key repeated at one path, an array, a
// non-object parent, an object inside the parent, a deeper nesting, another case, an escape, escaped quotes, empty
// and null sources, and lines Loki parses only in part.
var nestedValueGuardEdgeLines = []string{
	`{"msg":"x","error_name":"ErrX"}`,
	`{"msg":"x","error":{"name":"ErrX"}}`,
	`{"msg":"x","error":{"message":"m","name":"ErrX","stack":"at a (b.js:1:2)"},"meta":{"error":{"message":"m","metricsLabel":"l","name":"ErrX","status":502}}}`,
	`{"msg":"x","error":{"name":"ErrX"},"meta":{"error":{"name":"Other"}}}`,
	`{"msg":"x","meta":{"error":{"name":"ErrX"}},"error":{"name":"Other"}}`,
	`{"msg":"x","error.name":"ErrX"}`,
	`{"msg":"x","error-name":"ErrX"}`,
	`{"msg":"x","error name":"ErrX"}`,
	`{"msg":"x","error_name":"ErrX","error":{"name":"ErrX"}}`,
	`{"msg":"x","error_name":"ErrX","error":{"name":"Other"}}`,
	`{"msg":"x","error":{"name":"Other"},"error_name":"ErrX"}`,
	`{"msg":"x","error":{"name":"ErrX"},"error_name":"Other"}`,
	`{"msg":"x","error_name":"Other","error":{"name":"ErrX"}}`,
	`{"msg":"x","error":{"name":"ErrX"},"error":{"name":"Other"}}`,
	`{"msg":"x","error":{"name":"Other"},"error":{"name":"ErrX"}}`,
	`{"msg":"x","error":{"name":"ErrX","name":"Other"}}`,
	`{"msg":"x","error_name":"Other","error_name":"ErrX"}`,
	`{"msg":"x","error.name":"ErrX","error":{"name":"Other"}}`,
	`{"msg":"x","error":{"name":["ErrX"]}}`,
	`{"msg":"x","error":"ErrX"}`,
	`{"msg":"x","error":{"cause":{"code":1},"name":"ErrX"}}`,
	`{"msg":"x","error":{"details":{"name":"ErrX"}}}`,
	`{"msg":"x","Error":{"Name":"ErrX"}}`,
	`{"msg":"x","error":{"name":"ErrX"}}`,
	`{"msg":"say \"ErrX\" twice","error":{"name":"ErrX","msg":"a \"quoted\" word"}}`,
	`{"msg":"x","error_name":"","error":{"name":"ErrX"}}`,
	`{"msg":"x","error_name":null,"error":{"name":"ErrX"}}`,
	`{"msg":"x","error":{"name":null},"error_name":"ErrX"}`,
	`{"msg":"x","error":{"name":5},"error_name":"ErrX"}`,
	`{"msg":"x","error":{"name":"ErrX"}`,
	`  {"msg":"x","error":{"name":"ErrX"}}`,
	`{"msg":"x","error":{"name":"ErrX"}} trailing`,
	`{"msg":"x","error":{"name":"ErrXY"}}`,
	`{"msg":"ErrX","error":{"name":"Other"}}`,
	`{"msg":"x","error":{"name":"ErrX","name":""}}`,
	`{"msg":"x","error":{"name":"","name":"ErrX"}}`,
	`{"msg":"x","error.name":"ErrX","error":{"name":""}}`,
	`{"msg":"x","error":{"name":""},"error_name":"ErrX"}`,
	`{"msg":"x","error_name":"ErrX","error":{"name":""}}`,
}

// nestedValueGuardRandomLine builds a JSON line from r: members whose keys spell error_name in every way the edge
// lines do, at one and two depths, repeated or not, with string, empty, escaped, array, object, number and null
// values, sometimes cut short.
// nestedValueGuardOracleRegexp is the regexp filter of the regexp guard's oracle: it accepts the value, a longer one
// and the number 7, which the two sides may print differently (a risk wherever it sits).
const nestedValueGuardOracleRegexp = `Err.*|7`

// nestedValueGuardRegexpQuery is nestedValueGuardQuery with the regexp filter.
const nestedValueGuardRegexpQuery = `sum by (level, detected_level) (count_over_time({app="ngv"} | json | error_name=~"` + nestedValueGuardOracleRegexp + `" | drop __error__, __error_details__ [1m]))`

// nestedValueGuardSplitTexts are the texts of a guard's per-line split over base: the key-spelling probe of a split
// (the lines it flags), the raw rows (row and _msg of the lines read raw) and the stats (the lines they count), on the
// stored level and on the level chain.
func nestedValueGuardSplitTexts(t testing.TB, query string) (probe, rows, stats, chain string) {
	t.Helper()
	plan, ok := compileOrderedJSONMetric(query)
	if !ok || !plan.pushdown {
		t.Fatalf("no stats plan for %s", query)
	}
	stored := map[string]string{}
	guards := (&Proxy{}).nestedValueGuards(plan, stored)
	if len(guards) != 1 || !nestedValueGuardSplits(plan, guards, false) {
		t.Fatalf("guards %v, want one that splits", guards)
	}
	plain, allKeys, _, _ := splitPushdownKeys(plan.unpackKeys())
	base := `{app="ngv"}`
	probe, ok = strings.CutSuffix(orderedJSONKeySpellingQuery(withNestedValueGuardSplit(withNestedValueGuards(context.Background(), guards)), base, plain, stored, true), " | limit 1")
	if !ok {
		t.Fatal("not a probe")
	}
	split := base + guards[0].texts().splitStats
	return probe + " | fields row", base + guards[0].texts().splitRows + " | fields row, _msg",
		(&Proxy{}).orderedJSONStatsPipeline(plan, split, true, allKeys, nil, stored, guards).query + " | fields row",
		(&Proxy{}).orderedJSONStatsPipeline(plan, split, false, allKeys, nil, stored, guards).query + " | fields row"
}

// nestedValueGuardRegexpTexts are the regexp guard's probe (the lines it flags) and stats on the stored level (the
// lines they count), as a window that is not split reads them.
func nestedValueGuardRegexpTexts(t testing.TB) (probe, stats string) {
	t.Helper()
	plan, _ := compileOrderedJSONMetric(nestedValueGuardRegexpQuery)
	stored := map[string]string{}
	guards := (&Proxy{}).nestedValueGuards(plan, stored)
	if len(guards) != 1 || guards[0].re == "" {
		t.Fatalf("guards %v, want the regexp guard", guards)
	}
	plain, allKeys, _, _ := splitPushdownKeys(plan.unpackKeys())
	probe, _ = strings.CutSuffix(orderedJSONKeySpellingQuery(withNestedValueGuards(context.Background(), guards), `{app="ngv"}`, plain, stored, true), " | limit 1")
	return probe + " | fields row", (&Proxy{}).orderedJSONStatsPipeline(plan, `{app="ngv"}`, true, allKeys, nil, stored, guards).query + " | fields row"
}

// nestedValueGuardAllTexts are every text the oracle runs, in the order of nestedValueGuardOracleVL's fields.
func nestedValueGuardAllTexts(t testing.TB) []string {
	guarded, old, partial, stats, chain := nestedValueGuardOracleTexts(t)
	sp, sr, ss, sc := nestedValueGuardSplitTexts(t, nestedValueGuardQuery)
	rp, rs := nestedValueGuardRegexpTexts(t)
	xp, xr, xs, _ := nestedValueGuardSplitTexts(t, nestedValueGuardRegexpQuery)
	return []string{guarded, old, partial, stats, chain, sp, sr, ss, sc, rp, rs, xp, xr, xs}
}

func nestedValueGuardRandomLine(r *rand.Rand) string {
	values := []string{`"ErrX"`, `"Other"`, `""`, `"ErrX"`, `"ErrXY"`, `["ErrX"]`, `null`, `7`, `{"x":"ErrX"}`, `"a \"ErrX\""`}
	value := func() string { return values[r.Intn(len(values))] }
	object := func(depth int) string {
		var members []string
		for i := 0; i < 1+r.Intn(3); i++ {
			switch r.Intn(5) {
			case 0:
				members = append(members, `"name":`+value())
			case 1:
				members = append(members, `"code":502`)
			case 2:
				members = append(members, `"message":"m \"q\""`)
			case 3:
				if depth < 2 {
					members = append(members, `"cause":{"name":`+value()+`}`)
				}
			default:
				members = append(members, `"name":`+value())
			}
		}
		return "{" + strings.Join(members, ",") + "}"
	}
	var members []string
	for i := 0; i < 1+r.Intn(4); i++ {
		switch r.Intn(9) {
		case 0, 1:
			members = append(members, `"error":`+object(0))
		case 2:
			members = append(members, `"meta":{"error":`+object(1)+`}`)
		case 3:
			members = append(members, `"error_name":`+value())
		case 4:
			members = append(members, `"error.name":`+value())
		case 5:
			members = append(members, `"msg":"x ErrX y"`)
		case 6:
			members = append(members, `"error":`+value())
		case 7:
			members = append(members, `"error-name":`+value())
		default:
			members = append(members, `"msg":"plain"`)
		}
	}
	line := "{" + strings.Join(members, ",") + "}"
	if r.Intn(20) == 0 {
		line = line[:len(line)-1]
	}
	return line
}

// nestedValueGuardStoredRows are lines whose VictoriaLogs row also carries a stored field "error.name" (structured
// metadata or an attribute) that the body disagrees with: the guard must flag them (Loki gets the line alone).
var nestedValueGuardStoredRows = []struct{ line, stored string }{
	{`{"msg":"x","error":{"name":"ErrX"}}`, "Other"},
	{`{"msg":"x","error":{"name":"Other"}}`, "ErrX"},
}

// nestedValueGuardOracleLines are the edge lines and 300 generated ones.
func nestedValueGuardOracleLines() []string {
	lines := append([]string(nil), nestedValueGuardEdgeLines...)
	r := rand.New(rand.NewSource(20261204))
	for len(lines) < len(nestedValueGuardEdgeLines)+300 {
		lines = append(lines, nestedValueGuardRandomLine(r))
	}
	for _, row := range nestedValueGuardStoredRows {
		lines = append(lines, row.line)
	}
	return lines
}

// nestedValueGuardStoredFrom is the index of the first stored row among the oracle lines.
func nestedValueGuardStoredFrom(lines []string) int {
	return len(lines) - len(nestedValueGuardStoredRows)
}

// nestedValueGuardOracleTexts are the LogsQL texts of the oracle: the guarded key-spelling probe, the same probe
// before the guard, the partial-parse probe (each selecting the lines it flags) and the guarded stats pipes up to
// their label filter, on the stored level and on the level chain (selecting the lines the stats count).
func nestedValueGuardOracleTexts(t testing.TB) (guarded, old, partial, stats, chain string) {
	t.Helper()
	plan, ok := compileOrderedJSONMetric(nestedValueGuardQuery)
	if !ok || !plan.pushdown {
		t.Fatalf("no stats plan for %s", nestedValueGuardQuery)
	}
	stored := map[string]string{}
	guards := (&Proxy{}).nestedValueGuards(plan, stored)
	if len(guards) != 1 {
		t.Fatalf("guards %v, want one", guards)
	}
	plain, allKeys, _, _ := splitPushdownKeys(plan.unpackKeys())
	base := `{app="ngv"}`
	rows := func(probe string) string {
		head, ok := strings.CutSuffix(probe, " | limit 1")
		if !ok {
			t.Fatalf("not a probe: %s", probe)
		}
		return head + " | fields row"
	}
	ctx := withNestedValueGuards(context.Background(), guards)
	guarded = rows(orderedJSONKeySpellingQuery(ctx, base, plain, stored, true))
	old = rows(orderedJSONKeySpellingQuery(context.Background(), base, plain, stored, true))
	partial = rows(orderedJSONPartialParseQuery(context.Background(), base, plain, stored, true))
	stats = (&Proxy{}).orderedJSONStatsPipeline(plan, base, true, allKeys, nil, stored, guards).query + " | fields row"
	chain = (&Proxy{}).orderedJSONStatsPipeline(plan, base, false, allKeys, nil, stored, guards).query + " | fields row"
	return guarded, old, partial, stats, chain
}

type nestedValueGuardOracleVL struct {
	Guarded []int `json:"guarded"`
	Old     []int `json:"old"`
	Partial []int `json:"partial"`
	Counted []int `json:"counted"`
	Chain   []int `json:"chain"`
	// The exact guard's per-line split: the lines its probe flags, the raw rows and the lines its stats count.
	SplitProbe   []int `json:"split_probe"`
	SplitRows    []int `json:"split_rows"`
	SplitCounted []int `json:"split_counted"`
	SplitChain   []int `json:"split_chain"`
	// SplitMsgSame: every raw row of a split carries its line byte for byte.
	SplitMsgSame bool `json:"split_msg_same"`
	// The regexp guard without a split, and with one.
	RegexpProbe        []int `json:"regexp_probe"`
	RegexpCounted      []int `json:"regexp_counted"`
	RegexpSplitProbe   []int `json:"regexp_split_probe"`
	RegexpSplitRows    []int `json:"regexp_split_rows"`
	RegexpSplitCounted []int `json:"regexp_split_counted"`
}

type nestedValueGuardOracleRecord struct {
	Inputs string `json:"inputs"`
	// Loki is error_name per line ("" for none, "!status" when Loki fails the request).
	Loki []string `json:"loki"`
	// LokiRegexp is, per line, whether Loki's filter error_name=~nestedValueGuardOracleRegexp keeps it.
	LokiRegexp []bool                              `json:"loki_regexp"`
	VL         map[string]nestedValueGuardOracleVL `json:"vl"`
}

// nestedValueGuardOracleInputs hashes the lines and the texts, so a recording made for other texts is stale.
func nestedValueGuardOracleInputs(t testing.TB, lines []string) string {
	parts := append(append([]string(nil), lines...), nestedValueGuardAllTexts(t)...)
	for _, row := range nestedValueGuardStoredRows {
		parts = append(parts, row.stored)
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\x00")))
	return hex.EncodeToString(sum[:8])
}

func recordNestedValueGuardOracle(t *testing.T, lines []string) {
	t.Helper()
	root := filepath.Join("..", "..")
	const end = int64(1_800_000_000)
	set := oraclerun.EngineDataSet{}
	rows := make([]oraclerun.StoreRow, len(lines))
	for i, line := range lines {
		row := strconv.Itoa(i)
		set.Streams = append(set.Streams, oraclerun.EngineStream{
			Labels:  map[string]string{"app": "ngv", "row": row, "level": "error"},
			Entries: []oraclerun.EngineEntry{{TS: (end - 60) * 1e9, Line: line, Metadata: map[string]string{"detected_level": "error"}}},
		})
		q := `sum by (error_name) (count_over_time({app="ngv", row="` + row + `"} | json | drop __error__, __error_details__ [1h]))`
		set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: row, Instant: true, Form: url.Values{"query": {q}, "time": {strconv.FormatInt(end, 10)}}.Encode()})
		// Whether Loki's own regexp label filter keeps the line (Loki simplifies a label filter's regexp before it
		// anchors it: translate.LokiLabelFilterPattern).
		rq := `sum(count_over_time({app="ngv", row="` + row + `"} | json | error_name=~"` + nestedValueGuardOracleRegexp + `" | drop __error__, __error_details__ [1h]))`
		set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: "re" + row, Instant: true, Form: url.Values{"query": {rq}, "time": {strconv.FormatInt(end, 10)}}.Encode()})
		rows[i] = oraclerun.StoreRow{Stream: [][2]string{{"app", "ngv"}, {"row", row}, {"level", "error"}}, Fields: [][2]string{{"detected_level", "error"}, {"_msg", line}}}
		if k := i - nestedValueGuardStoredFrom(lines); k >= 0 {
			rows[i].Fields = append(rows[i].Fields, [2]string{"error.name", nestedValueGuardStoredRows[k].stored})
		}
	}
	loki, err := oraclerun.LokiEngine(filepath.Join(root, "test", "oracle", "loki"), []oraclerun.EngineDataSet{set})
	if err != nil {
		t.Fatal(err)
	}
	rec := nestedValueGuardOracleRecord{Inputs: nestedValueGuardOracleInputs(t, lines), VL: map[string]nestedValueGuardOracleVL{}}
	for i := range lines {
		a := loki[strconv.Itoa(i)]
		if a.Status != 200 {
			rec.Loki = append(rec.Loki, "!"+strconv.Itoa(a.Status))
			continue
		}
		var body struct {
			Data struct {
				Result []struct {
					Metric map[string]string `json:"metric"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal(a.Body, &body); err != nil || len(body.Data.Result) > 1 {
			t.Fatalf("line %d: Loki's answer %s (%v)", i, a.Body, err)
		}
		name := ""
		if len(body.Data.Result) == 1 {
			name = body.Data.Result[0].Metric["error_name"]
		}
		rec.Loki = append(rec.Loki, name)
		r := loki["re"+strconv.Itoa(i)]
		rec.LokiRegexp = append(rec.LokiRegexp, r.Status == 200 && strings.Contains(string(r.Body), `"value":[`))
	}
	texts := nestedValueGuardAllTexts(t)
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		got, err := oraclerun.VLStore(filepath.Join(root, "test", "oracle", "vl"), v.modfile, rows, texts)
		if err != nil {
			t.Fatal(err)
		}
		for i, a := range got {
			if a.Error != "" {
				t.Fatalf("%s: VictoriaLogs rejects text %d: %s", v.version, i, a.Error)
			}
		}
		ints := func(a oraclerun.StoreAnswer) []int {
			var out []int
			for _, s := range selectedRows(a) {
				n, _ := strconv.Atoi(s)
				out = append(out, n)
			}
			sort.Ints(out)
			return out
		}
		msgSame := true
		for _, r := range got[6].Rows {
			row, msg := -1, ""
			for _, f := range r {
				if v, ok := strings.CutPrefix(f, "row="); ok {
					row, _ = strconv.Atoi(v)
				}
				if v, ok := strings.CutPrefix(f, "_msg="); ok {
					msg = v
				}
			}
			msgSame = msgSame && row >= 0 && row < len(lines) && msg == lines[row]
		}
		rec.VL[v.version] = nestedValueGuardOracleVL{Guarded: ints(got[0]), Old: ints(got[1]), Partial: ints(got[2]), Counted: ints(got[3]), Chain: ints(got[4]),
			SplitProbe: ints(got[5]), SplitRows: ints(got[6]), SplitCounted: ints(got[7]), SplitChain: ints(got[8]), SplitMsgSame: msgSame,
			RegexpProbe: ints(got[9]), RegexpCounted: ints(got[10]), RegexpSplitProbe: ints(got[11]), RegexpSplitRows: ints(got[12]), RegexpSplitCounted: ints(got[13])}
	}
	f, err := os.Create(nestedValueGuardOraclePath)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	enc := json.NewEncoder(gz)
	enc.SetIndent("", " ")
	if err := enc.Encode(rec); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func readNestedValueGuardOracle(t *testing.T) nestedValueGuardOracleRecord {
	t.Helper()
	f, err := os.Open(nestedValueGuardOraclePath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var rec nestedValueGuardOracleRecord
	if err := json.NewDecoder(gz).Decode(&rec); err != nil {
		t.Fatal(err)
	}
	return rec
}

// TestNestedValueGuardMatchesLokiOnVictoriaLogs holds the guard to Loki's engine and to VictoriaLogs' own storage
// and query code (v1.49.0 and v1.54.0), recorded with LVP_RUN_ORACLES=1 (one process per recording):
//   - every line no probe flags is counted by the guarded stats exactly when Loki's error_name is the value;
//   - the guarded probe flags a subset of what the probe flagged before (it only clears lines);
//   - VictoriaLogs parses and runs every text the guard builds, on both releases.
//
// It also reports how many of the lines the old probe flagged the guard clears.
//
// conformance: semantics/nested-value-guard
func TestNestedValueGuardMatchesLokiOnVictoriaLogs(t *testing.T) {
	lines := nestedValueGuardOracleLines()
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordNestedValueGuardOracle(t, lines)
	}
	rec := readNestedValueGuardOracle(t)
	if rec.Inputs != nestedValueGuardOracleInputs(t, lines) || len(rec.Loki) != len(lines) {
		t.Fatalf("%s is stale: record it again with LVP_RUN_ORACLES=1", nestedValueGuardOraclePath)
	}
	for _, version := range []string{"v1.49.0", "v1.54.0"} {
		vl, ok := rec.VL[version]
		if !ok {
			t.Fatalf("no VictoriaLogs %s answers: record them again", version)
		}
		cleared, still := 0, 0
		for i, line := range lines {
			if strings.HasPrefix(rec.Loki[i], "!") {
				t.Errorf("Loki fails the request of line %d (%s): %s", i, rec.Loki[i], line)
				continue
			}
			flagged := slices.Contains(vl.Guarded, i) || slices.Contains(vl.Partial, i)
			if slices.Contains(vl.Guarded, i) && !slices.Contains(vl.Old, i) && nestedValueGuardVLValue(line, "error.name") != "" {
				// Only the empty-name clause flags a line the probe let through before.
				t.Errorf("%s: the guard flags line %d, which the probe did not flag before: %s", version, i, line)
			}
			if slices.Contains(vl.Old, i) {
				if slices.Contains(vl.Guarded, i) {
					still++
				} else {
					cleared++
				}
			}
			if i >= nestedValueGuardStoredFrom(lines) {
				if !slices.Contains(vl.Guarded, i) {
					t.Errorf("%s: line %d carries a stored error.name and the guard does not flag it: %s", version, i, line)
				}
				continue
			}
			if flagged {
				continue
			}
			want := rec.Loki[i] == nestedValueGuardOracleValue
			if counted := slices.Contains(vl.Counted, i); counted != want {
				t.Errorf("%s: line %d is not flagged and the stats count it %v where Loki's error_name is %q: %s", version, i, counted, rec.Loki[i], line)
			}
			if counted := slices.Contains(vl.Chain, i); counted != want {
				t.Errorf("%s: line %d is not flagged and the level chain's stats count it %v where Loki's error_name is %q: %s", version, i, counted, rec.Loki[i], line)
			}
		}
		t.Logf("%s: the old probe flags %d of %d lines, the guard clears %d of them and keeps %d", version, len(vl.Old), len(lines), cleared, still)
		checkNestedValueGuardSplit(t, version, lines, rec.Loki, rec.LokiRegexp, vl)
	}
}

// checkNestedValueGuardSplit holds the per-line splits and the regexp guard to the recorded answers: for every line
// no split probe flags (and the partial-parse probe lets through), the line is a raw row of the split, or the split's
// stats count it exactly when Loki's error_name passes the filter, never both; a stored error.name is always a raw row;
// a raw row carries its line byte for byte. The regexp guard without a split counts every line its probe and the
// partial-parse probe let through exactly when Loki's error_name matches the regexp, anchored as Loki anchors it.
func checkNestedValueGuardSplit(t *testing.T, version string, lines, loki []string, lokiRegexp []bool, vl nestedValueGuardOracleVL) {
	t.Helper()
	if !vl.SplitMsgSame {
		t.Errorf("%s: a raw row of the split does not carry its line byte for byte", version)
	}
	if len(lokiRegexp) != len(lines) {
		t.Fatalf("no recorded Loki answers of the regexp filter: record again")
	}
	exact := func(i int) bool { return loki[i] == nestedValueGuardOracleValue }
	byRegexp := func(i int) bool { return lokiRegexp[i] }
	for _, c := range []struct {
		name                 string
		probe, rows, counted []int
		want                 func(int) bool
	}{
		{"exact split", vl.SplitProbe, vl.SplitRows, vl.SplitCounted, exact},
		{"exact split, level chain", vl.SplitProbe, vl.SplitRows, vl.SplitChain, exact},
		{"regexp split", vl.RegexpSplitProbe, vl.RegexpSplitRows, vl.RegexpSplitCounted, byRegexp},
		{"regexp, no split", vl.RegexpProbe, nil, vl.RegexpCounted, byRegexp},
	} {
		raw := 0
		for i, line := range lines {
			if slices.Contains(c.probe, i) || slices.Contains(vl.Partial, i) || strings.HasPrefix(loki[i], "!") {
				continue
			}
			isRaw, counted := slices.Contains(c.rows, i), slices.Contains(c.counted, i)
			if i >= nestedValueGuardStoredFrom(lines) && c.rows != nil && !isRaw {
				t.Errorf("%s %s: line %d carries a stored error.name and is not a raw row: %s", version, c.name, i, line)
			}
			if isRaw {
				raw++
				if counted {
					t.Errorf("%s %s: line %d is a raw row and counted by the stats: %s", version, c.name, i, line)
				}
				continue
			}
			if i >= nestedValueGuardStoredFrom(lines) {
				continue
			}
			if want := c.want(i); counted != want {
				t.Errorf("%s %s: line %d is counted %v where Loki's error_name is %q: %s", version, c.name, i, counted, loki[i], line)
			}
		}
		t.Logf("%s %s: %d raw rows of %d lines", version, c.name, raw, len(lines))
	}
}
