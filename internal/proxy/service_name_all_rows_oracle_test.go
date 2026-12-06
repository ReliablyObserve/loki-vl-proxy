package proxy

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/translate"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// VictoriaLogs itself (test/oracle/vl store, v1.49.0 and v1.54.0) selects every row with the per-source filter that
// {service_name=~".+"} was written as before (one anchored regexp per source field, each behind the empty earlier
// sources, plus the all-empty branch), exactly the rows `*` selects: rows with no source, an empty source, a
// newline-only value, a stream label or a regular field. VictoriaLogs parses and answers the forms the selector is
// written in now (`*` alone, beside a field filter, and its negation `-*`).
//
// conformance: semantics/service-name-matches-every-row
func TestServiceNameAllRowsFilterMatchesVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs VictoriaLogs' own storage and query code: LVP_RUN_ORACLES=1")
	}
	layouts := [][][2]string{
		nil,
		{{"service_name", "api"}},
		{{"service_name", ""}},
		{{"service.name", "\n"}},
		{{"app", "web"}, {"service_name", ""}},
		{{"container", ""}, {"job", "j"}},
		{{"k8s_job_name", "last"}},
		{{"service_name", ""}, {"service.name", ""}, {"app", "x\ny"}},
	}
	var rows []oraclerun.StoreRow
	for i, layout := range layouts {
		for _, asStream := range []bool{true, false} {
			row := oraclerun.StoreRow{
				Stream: [][2]string{{"env", "a"}, {"row", strconv.Itoa(2*i) + map[bool]string{true: "s", false: "f"}[asStream]}},
				Fields: [][2]string{{"_msg", "line"}},
			}
			if asStream {
				row.Stream = append(row.Stream, layout...)
			} else {
				row.Fields = append(row.Fields, layout...)
			}
			rows = append(rows, row)
		}
	}
	// The per-source form as it was written for `.+`: built from an equivalent regexp the shortcut does not read,
	// then spelled with the anchored `.+` the selector had.
	perSource := strings.ReplaceAll(translate.ServiceNameDerivedFilterExpr(`^(?s:.(?:.*))$`, false, true).String(), `^(?s:.(?:.*))$`, `^(?s:.+)$`)
	if !strings.Contains(perSource, `"service.name":~"^(?s:.+)$"`) {
		t.Fatalf("unexpected per-source form %s", perSource)
	}
	queries := []string{
		perSource + ` | fields row`,
		`* | fields row`,
		`env:="a" * | fields row`,
		`env:="a" | fields row`,
		`-* env:="a" | fields row`,
	}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		got, err := oraclerun.VLStore(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, rows, queries)
		if err != nil {
			t.Fatal(err)
		}
		for i, a := range got {
			if a.Error != "" {
				t.Fatalf("%s: VictoriaLogs rejects %q: %s", v.version, queries[i], a.Error)
			}
		}
		all := selectedRows(got[1])
		if len(all) != len(rows) {
			t.Fatalf("%s: * selects %d of %d rows", v.version, len(all), len(rows))
		}
		for _, i := range []int{0, 2, 3} {
			if sel := selectedRows(got[i]); !slices.Equal(sel, all) {
				t.Errorf("%s: %q selects %v, * selects %v", v.version, queries[i], sel, all)
			}
		}
		if sel := selectedRows(got[4]); len(sel) != 0 {
			t.Errorf("%s: -* selects %v", v.version, sel)
		}
	}
}
