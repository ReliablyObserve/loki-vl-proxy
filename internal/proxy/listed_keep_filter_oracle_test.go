package proxy

import (
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// listedKeepOraclePath holds VictoriaLogs' own answers (test/oracle/vl store, v1.49.0 and v1.56.0) for the keep
// filter of the listed projection and for the stream listing of a projection by _stream_id; LVP_RUN_ORACLES=1
// records them again.
const listedKeepOraclePath = "testdata/listed_keep_filter_oracle.json.gz"

// listedKeepOracleKeys and listedKeepOracleOutput are the projection of `| logfmt a="amount" | unwrap a`.
var (
	listedKeepOracleKeys   = []string{"amount", "a"}
	listedKeepOracleOutput = "a"
	// listedKeepOracleDefaultMsg is an operator's missing-message value that is a safe line: only its own clause
	// keeps it. VictoriaLogs' own value is not a safe line, and no clause of its own is sent (row 8).
	listedKeepOracleDefaultMsg = "amount=3"
)

// listedKeepWitness is a row only one clause of listedKeepParts keeps (clause, by index; -1 for a row none keeps):
// its line, and its stored fields besides the stream.
type listedKeepWitness struct {
	clause int
	line   string
	fields [][2]string
}

var listedKeepWitnesses = []listedKeepWitness{
	{0, `foo amount=10 msg=bare`, [][2]string{{"level", "info"}}},
	{1, `amount=5 amount=7 msg=dup`, [][2]string{{"level", "info"}}},
	{2, `amount=4 msg=nolevel`, nil},
	{3, `amount=4 msg=stored`, [][2]string{{"level", "info"}, {"a", "78"}}},
	{4, `amount=4 msg=error`, [][2]string{{"level", "info"}, {"__error__", "SampleExtractionErr"}}},
	{5, `amount=1e2 msg=exp`, [][2]string{{"level", "info"}}},
	{6, `a=1e2 msg=alias`, [][2]string{{"level", "info"}}},
	{7, `amount=3`, [][2]string{{"level", "info"}}},
	{0, ``, [][2]string{{"level", "info"}}}, // no _msg: not a safe line, as VictoriaLogs' missing-message value is not
	{0, vlDefaultMsgValue, [][2]string{{"level", "info"}}},
	{-1, `amount=4 msg=plain`, [][2]string{{"level", "info"}}},
	{-1, `amount=-3.25 msg=neg`, [][2]string{{"level", "error"}}},
	{-1, `a=4 msg=aliasonly`, [][2]string{{"level", "warn"}}},
}

// listedKeepOracleTexts are the queries the recording answers: the keep filter over the unpacked keys whole, then
// with each clause left out, then the stream listing and the rows' own streams.
func listedKeepOracleTexts() []string {
	unpack := `{app="lk"} ` + logsql.PipeUnpackLogfmt{Fields: []string{`"amount"`, `"a"`}, ResultPrefix: listedValuePrefix}.String()
	parts := listedKeepParts(listedKeepOracleKeys, listedKeepOracleOutput, listedKeepOracleDefaultMsg)
	join := func(skip int) string {
		var expr logsql.FilterExpr
		for i, part := range parts {
			if i == skip {
				continue
			}
			if expr == nil {
				expr = part
			} else {
				expr = logsql.OrExpr{Left: expr, Right: part, Lower: true}
			}
		}
		return unpack + " " + logsql.PipeFilter{Expr: expr}.String()
	}
	texts := []string{join(-1)}
	for i := range parts {
		texts = append(texts, join(i))
	}
	listing := " " + logsql.PipeStats{By: []logsql.GroupKey{{Field: "_stream_id"}, {Field: "_stream"}},
		Funcs: []logsql.StatsFuncAlias{{Func: logsql.Count{}, Alias: listedStreamRowsField}}}.String()
	return append(texts,
		`{app="lk"}`+listing,
		`{app="lk"} `+logsql.PipeFields{Labels: []string{"row", "_stream_id", "_stream"}}.String(),
		`{app="sf"}`+listing,
		`stream_field_names {app="sf"}`,
		`field_names {app="sf"}`)
}

// listedStreamFieldRows are streams of several rows sharing labels, where team is a stream label of some streams and
// a stored field of another's rows: the stream listing's hits must equal stream_field_names' for each of them.
var listedStreamFieldRows = []struct {
	stream [][2]string
	fields [][2]string
	rows   int
}{
	{[][2]string{{"app", "sf"}, {"team", "pay"}, {"zone", "a"}}, nil, 3},
	{[][2]string{{"app", "sf"}, {"team", "pay"}}, nil, 2},
	{[][2]string{{"app", "sf"}, {"zone", "b"}}, [][2]string{{"team", "ops"}}, 1},
	{[][2]string{{"app", "sf"}}, [][2]string{{"region", "x"}}, 2},
}

func listedKeepOracleRows() []oraclerun.StoreRow {
	rows := make([]oraclerun.StoreRow, len(listedKeepWitnesses))
	for i, w := range listedKeepWitnesses {
		fields := slices.Clone(w.fields)
		if w.line != "" {
			fields = append(fields, [2]string{"_msg", w.line})
		}
		rows[i] = oraclerun.StoreRow{Stream: [][2]string{{"app", "lk"}, {"row", strconv.Itoa(i)}}, Fields: fields}
	}
	for _, sf := range listedStreamFieldRows {
		for n := range sf.rows {
			fields := append(slices.Clone(sf.fields), [2]string{"_msg", "amount=" + strconv.Itoa(n)})
			rows = append(rows, oraclerun.StoreRow{Stream: sf.stream, Fields: fields})
		}
	}
	return rows
}

// listedKeepOracleInputs fingerprints the rows and texts a recording answered.
func listedKeepOracleInputs(t *testing.T) string {
	t.Helper()
	b, err := json.Marshal([]any{listedKeepOracleRows(), listedKeepOracleTexts()})
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

type listedKeepOracleRecord struct {
	Inputs string `json:"inputs"`
	// VL holds per version the rows (by index) each keep text selects, the whole filter first, and the streams.
	VL map[string]listedKeepOracleVL `json:"vl"`
}

type listedKeepOracleVL struct {
	Keep [][]int `json:"keep"`
	// Listed maps each listed _stream_id to its _stream; Rows maps each row's index to its own _stream_id and _stream.
	Listed map[string]string    `json:"listed"`
	Rows   map[string][2]string `json:"rows"`
	// Counts are the listed streams' row counts.
	Counts []string `json:"counts"`
	// StreamListing, StreamFieldNames and FieldNames are the rows VictoriaLogs answers for the stream listing,
	// stream_field_names and field_names of listedStreamFieldRows, each row its fields as name=value.
	StreamListing    [][]string `json:"stream_listing"`
	StreamFieldNames [][]string `json:"stream_field_names"`
	FieldNames       [][]string `json:"field_names"`
}

func recordListedKeepOracle(t *testing.T) {
	t.Helper()
	root := filepath.Join("..", "..")
	texts := listedKeepOracleTexts()
	rec := listedKeepOracleRecord{Inputs: listedKeepOracleInputs(t), VL: map[string]listedKeepOracleVL{}}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		got, err := oraclerun.VLStore(filepath.Join(root, "test", "oracle", "vl"), v.modfile, listedKeepOracleRows(), texts)
		if err != nil {
			t.Fatal(err)
		}
		var out listedKeepOracleVL
		for i, a := range got {
			if a.Error != "" {
				t.Fatalf("%s: VictoriaLogs rejects %s: %s", v.version, texts[i], a.Error)
			}
		}
		keepTexts := len(texts) - 5
		for _, a := range got[:keepTexts] {
			var rows []int
			for _, s := range selectedRows(a) {
				n, _ := strconv.Atoi(s)
				rows = append(rows, n)
			}
			slices.Sort(rows)
			out.Keep = append(out.Keep, rows)
		}
		field := func(r []string, name string) string {
			for _, f := range r {
				if v, ok := strings.CutPrefix(f, name+"="); ok {
					return v
				}
			}
			return ""
		}
		out.Listed, out.Rows = map[string]string{}, map[string][2]string{}
		for _, r := range got[keepTexts].Rows {
			out.Listed[field(r, "_stream_id")] = field(r, "_stream")
			out.Counts = append(out.Counts, field(r, listedStreamRowsField))
		}
		for _, r := range got[keepTexts+1].Rows {
			out.Rows[field(r, "row")] = [2]string{field(r, "_stream_id"), field(r, "_stream")}
		}
		out.StreamListing, out.StreamFieldNames, out.FieldNames = got[keepTexts+2].Rows, got[keepTexts+3].Rows, got[keepTexts+4].Rows
		rec.VL[v.version] = out
	}
	f, err := os.Create(listedKeepOraclePath)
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

// TestListedKeepFilterEachClauseMatters holds the listed projection's keep filter (listedKeepParts) to VictoriaLogs'
// own storage and query code (v1.49.0 and v1.56.0), recorded with LVP_RUN_ORACLES=1:
//   - the whole filter keeps every witness row and no row none of its clauses names;
//   - left out one at a time, each clause loses the row only it keeps: no clause can go without a hazard row
//     answering otherwise (a mutation test of the filter);
//   - the stream listing of a projection by _stream_id (listedProjectionStreams) gives each row's own _stream for
//     its _stream_id, one _stream per _stream_id, with the stream's row count;
//   - the stream-field hits the proxy sums from that listing (listedStreamsOf) equal stream_field_names' name for
//     name, so the stream-only fields (listedStreamOnly) are the ones both field listings give.
//
// conformance: semantics/unwrap-extraction-list-route-open
func TestListedKeepFilterEachClauseMatters(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") == "1" {
		recordListedKeepOracle(t)
	}
	f, err := os.Open(listedKeepOraclePath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var rec listedKeepOracleRecord
	if err := json.NewDecoder(gz).Decode(&rec); err != nil {
		t.Fatal(err)
	}
	if rec.Inputs != listedKeepOracleInputs(t) {
		t.Fatalf("%s is stale: record it again with LVP_RUN_ORACLES=1", listedKeepOraclePath)
	}
	parts := listedKeepParts(listedKeepOracleKeys, listedKeepOracleOutput, listedKeepOracleDefaultMsg)
	if len(parts) != 8 || listedSafeLineRE.MatchString(vlDefaultMsgValue) {
		t.Fatalf("%d clauses, VictoriaLogs' missing-message value safe %t: the witnesses name 8 clauses", len(parts), listedSafeLineRE.MatchString(vlDefaultMsgValue))
	}
	for clause := range parts {
		if !slices.ContainsFunc(listedKeepWitnesses, func(w listedKeepWitness) bool { return w.clause == clause }) {
			t.Fatalf("clause %d (%s) has no witness row", clause, parts[clause])
		}
	}
	for _, version := range []string{"v1.49.0", "v1.56.0"} {
		vl, ok := rec.VL[version]
		if !ok || len(vl.Keep) != len(parts)+1 {
			t.Fatalf("%s: no answers for every keep text: record them again", version)
		}
		var witnesses []int
		for i, w := range listedKeepWitnesses {
			if w.clause >= 0 {
				witnesses = append(witnesses, i)
			}
		}
		if !slices.Equal(vl.Keep[0], witnesses) {
			t.Errorf("%s: the keep filter keeps rows %v, want the witnesses %v", version, vl.Keep[0], witnesses)
		}
		for clause := range parts {
			kept := vl.Keep[clause+1]
			for i, w := range listedKeepWitnesses {
				if w.clause == clause && slices.Contains(kept, i) {
					t.Errorf("%s: without clause %d (%s) the filter still keeps its witness row %d", version, clause, parts[clause], i)
				}
				if w.clause >= 0 && w.clause != clause && !slices.Contains(kept, i) {
					t.Errorf("%s: without clause %d the filter loses row %d, which clause %d keeps alone", version, clause, i, w.clause)
				}
			}
		}
		if len(vl.Rows) != len(listedKeepWitnesses) || len(vl.Listed) != len(listedKeepWitnesses) {
			t.Fatalf("%s: %d rows and %d listed streams, want %d each", version, len(vl.Rows), len(vl.Listed), len(listedKeepWitnesses))
		}
		for _, n := range vl.Counts {
			if n != "1" {
				t.Errorf("%s: a stream of one row is listed with %s rows", version, n)
			}
		}
		for row, idStream := range vl.Rows {
			if idStream[0] == "" || vl.Listed[idStream[0]] != idStream[1] {
				t.Errorf("%s: row %s has _stream_id %q and _stream %q; the listing gives %q", version, row, idStream[0], idStream[1], vl.Listed[idStream[0]])
			}
		}
		checkListedStreamFieldHits(t, version, vl)
	}
}

// checkListedStreamFieldHits holds the stream-field hits listedStreamsOf sums from VictoriaLogs' stream listing to
// VictoriaLogs' own stream_field_names, and the stream-only fields of both to app and zone (team is also stored).
func checkListedStreamFieldHits(t *testing.T, version string, vl listedKeepOracleVL) {
	t.Helper()
	var body []byte
	for _, r := range vl.StreamListing {
		row := map[string]string{}
		for _, f := range r {
			name, value, _ := strings.Cut(f, "=")
			row[name] = value
		}
		b, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		body = append(append(body, b...), '\n')
	}
	_, summed := listedStreamsOf(body)
	if len(vl.StreamListing) != len(listedStreamFieldRows) || summed == nil {
		t.Fatalf("%s: %d streams listed, want %d, read %t", version, len(vl.StreamListing), len(listedStreamFieldRows), summed != nil)
	}
	hits := func(rows [][]string) []vlValueHits {
		var out []vlValueHits
		for _, r := range rows {
			n, err := strconv.ParseInt(strings.TrimPrefix(r[0], "hits="), 10, 64)
			if err != nil || !strings.HasPrefix(r[1], "value=") {
				t.Fatalf("%s: listing row %v", version, r)
			}
			out = append(out, vlValueHits{Value: strings.TrimPrefix(r[1], "value="), Hits: n})
		}
		return out
	}
	byName := func(items []vlValueHits) []vlValueHits {
		items = slices.Clone(items)
		slices.SortFunc(items, func(a, b vlValueHits) int { return strings.Compare(a.Value, b.Value) })
		return items
	}
	want := hits(vl.StreamFieldNames)
	if !slices.Equal(byName(summed), byName(want)) {
		t.Errorf("%s: stream-field hits summed from the listing %v, stream_field_names %v", version, byName(summed), byName(want))
	}
	fields := hits(vl.FieldNames)
	got, own := listedStreamOnly(fields, summed), listedStreamOnly(fields, want)
	if !slices.Equal(got, own) || !slices.Equal(own, []string{"app", "zone"}) {
		t.Errorf("%s: stream-only fields %v from the listing, %v from stream_field_names, want [app zone]", version, got, own)
	}
}
