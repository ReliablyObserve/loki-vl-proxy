package proxy

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// VictoriaLogs v1.49.0 and v1.54.0 accept the one read that fetches the looked-up rows of a numeric filter's
// conversion error again as they are stored, and answer each row by its stream, line and time: JSON lines with
// quotes and backslashes, two streams, and one line stored twice in a stream at two times.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericStoredRowsOnVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("LVP_RUN_ORACLES=1 runs VictoriaLogs")
	}
	t.Cleanup(querycorpus.PauseRecording())
	base := time.Now().Truncate(time.Minute).Add(-time.Hour)
	var rows oraclerun.ServeDataSet
	lines := []string{`{"latency": "1000ms", "status": 200}`, `{"latency": "2s", "msg": "a \"quoted\" \\ line"}`, `{"latency": "1000ms", "status": 200}`}
	for i, line := range lines {
		for _, app := range []string{"api", "web"} {
			rows.Rows = append(rows.Rows, oraclerun.ServeRow{TS: base.Add(time.Duration(i) * time.Minute).UnixNano(), Stream: [][2]string{{"app", app}}, Fields: [][2]string{{"_msg", line}}})
		}
	}
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(v.version, func(t *testing.T) {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{rows})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Stop()
			p := newInventoryTestProxyAt(t, srv.URL, 4)
			ctx := context.Background()
			read, err := p.unwrapLookupRows(ctx, "*", base.Add(-time.Minute), base.Add(5*time.Minute))
			if err != nil || len(read) != len(rows.Rows) {
				t.Fatalf("read %d rows, err %v; want %d", len(read), err, len(rows.Rows))
			}
			stored, err := p.unwrapStoredRows(ctx, read)
			if err != nil {
				t.Fatal(err)
			}
			for i, row := range read {
				got := stored[i]
				if got == nil || got["_stream_id"] != row["_stream_id"] || got["_time"] != row["_time"] || got["_msg"] != row["_msg"] || got[unwrapFormattedField] != row["_msg"] {
					t.Errorf("row %v: stored %v", row, got)
				}
			}
		})
	}
}
