package proxy

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// Real VictoriaLogs (the storage oracle, the oldest and the newest supported release) runs every restricted fetch
// query of the differential grid (restrictionGridRows: lines that spell the value with every ASCII escape, \u escapes,
// non-ASCII text, duplicate keys, broken JSON and unclosed quotes, which give __error__ rows, and stored ID fields in
// the stream and in structured metadata) over the grid's rows: every row the evaluator keeps (the full read's answer)
// is a row VictoriaLogs returns for the restricted query, and VictoriaLogs returns exactly the rows the unit tests'
// model of the filter keeps. A stored spelling the restriction does not name (I..D, which the underscore style names
// I_D as Loki renames it at ingest) is listed by VictoriaLogs' field names and fails the coverage check of a
// restriction on I_D, which sends the request to the full read.
// conformance: semantics/parsed-value-restriction
func TestParsedValueRestrictionVictoriaLogsSuperset(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("requires the VictoriaLogs storage oracle (LVP_RUN_ORACLES=1)")
	}
	s0 := time.Unix(1700000400, 0).UTC()
	p := newRestrictionProxy(t, "http://127.0.0.1:1", 0)
	fake := &pushdownFakeVL{}
	type check struct {
		query, app string
		plan       *orderedJSONMetricPlan
		filter     string
		rows       []pushdownRow
	}
	var rows []oraclerun.StoreRow
	var queries []string
	var checks []check
	rid := 0
	for _, parser := range []string{"logfmt", "json"} {
		for k, v := range restrictionTargets {
			app := fmt.Sprintf("r-%s-%d", parser, k)
			grid := restrictionGridRows(s0, parser, v)
			for i := range grid {
				// The oracle's input is JSON: an invalid UTF-8 byte reaches VictoriaLogs as U+FFFD, so the evaluator
				// reads the line VictoriaLogs stores.
				grid[i].msg = strings.ToValidUTF8(grid[i].msg, "\uFFFD")
				grid[i].stream["app"] = app
				vl := cloneStringMap(grid[i].vl)
				if vl == nil {
					vl = map[string]string{}
				}
				vl["rid"] = strconv.Itoa(rid)
				grid[i].vl = vl
				rows = append(rows, storeRow(grid[i]))
				rid++
			}
			for _, query := range restrictionGridQueries(parser, v) {
				plan, ok := compileOrderedJSONMetric(query)
				if !ok {
					continue
				}
				r := p.parsedValueRestriction(p.labelTranslator, plan)
				if r == nil {
					continue
				}
				filter := strings.TrimPrefix(r.pipe, " | filter ")
				queries = append(queries, `app:=`+strconv.Quote(app)+r.pipe+` | fields rid`)
				checks = append(checks, check{query: query, app: app, plan: plan, filter: filter, rows: grid})
			}
		}
	}
	// A stored spelling of I_D the restriction does not name.
	collision := pushdownRow{stream: map[string]string{"app": "coll"}, msg: `level=info msg=x`, vl: map[string]string{"I..D": "vvv", "rid": strconv.Itoa(rid)}}
	rows = append(rows, storeRow(collision))
	queries = append(queries, `app:="coll" | field_names`)
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.56.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			answers, err := oraclerun.VLStore(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, rows, queries)
			if err != nil {
				t.Fatal(err)
			}
			if len(answers) != len(queries) {
				t.Fatalf("answers %d, queries %d", len(answers), len(queries))
			}
			kept, passing := 0, 0
			for i, c := range checks {
				if answers[i].Error != "" {
					t.Fatalf("%s: VictoriaLogs refused %s: %s", c.query, queries[i], answers[i].Error)
				}
				got := map[string]bool{}
				for _, row := range answers[i].Rows {
					for _, field := range row {
						if strings.HasPrefix(field, "rid=") {
							got[strings.TrimPrefix(field, "rid=")] = true
						}
					}
				}
				kept += len(got)
				for _, row := range c.rows {
					id := row.vl["rid"]
					values := fake.values(row)
					if model := fakeLogsQLMatch(t, c.filter, values); model != got[id] {
						t.Fatalf("%s: row %q (stream %v, metadata %v): VictoriaLogs keeps %v, the model %v, filter %s", c.query, row.msg, row.stream, row.vl, got[id], model, c.filter)
					}
					base := cloneStringMap(row.stream)
					for k, val := range row.loki {
						base[k] = val
					}
					if c.plan.derivesLevel {
						referenceDerivedLevel(base, row)
					}
					if _, keep, err := c.plan.processWithStreamLabels(row.msg, base, row.stream); err != nil || !keep {
						continue
					}
					passing++
					if !got[id] {
						t.Fatalf("%s: row %q (stream %v, metadata %v) passes the plan, VictoriaLogs leaves it out of %s", c.query, row.msg, row.stream, row.vl, queries[i])
					}
				}
			}
			names := []string{}
			for _, row := range answers[len(queries)-1].Rows {
				for _, field := range row {
					if strings.HasPrefix(field, "name=") {
						names = append(names, strings.TrimPrefix(field, "name="))
					}
				}
			}
			sort.Strings(names)
			plan, _ := compileOrderedJSONMetric(`sum by (detected_level) (count_over_time({app="coll"} | logfmt | I_D="vvv" [1m]))`)
			if r := p.parsedValueRestriction(p.labelTranslator, plan); r == nil || !strings.Contains(strings.Join(names, ","), "I..D") || r.coversFieldNames(p, names) {
				t.Fatalf("VictoriaLogs' field names %v must list I..D and fail the coverage check", names)
			}
			if passing == 0 || len(checks) < 100 {
				t.Fatalf("too little checked: %d queries, %d passing rows", len(checks), passing)
			}
			t.Logf("%d restricted queries over %d rows: %d rows kept by VictoriaLogs, %d rows the plan keeps all among them", len(checks), len(rows), kept, passing)
		})
	}
}

// storeRow is a grid row as the storage oracle stores it: stream labels, the line and the stored fields.
func storeRow(row pushdownRow) oraclerun.StoreRow {
	var stream, fields [][2]string
	for k, v := range row.stream {
		stream = append(stream, [2]string{k, v})
	}
	sort.Slice(stream, func(i, j int) bool { return stream[i][0] < stream[j][0] })
	fields = append(fields, [2]string{"_msg", row.msg})
	for k, v := range row.vl {
		fields = append(fields, [2]string{k, v})
	}
	sort.Slice(fields[1:], func(i, j int) bool { return fields[1+i][0] < fields[1+j][0] })
	return oraclerun.StoreRow{Stream: stream, Fields: fields}
}
