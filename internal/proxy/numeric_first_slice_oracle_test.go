package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/querycorpus"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// On VictoriaLogs v1.49.0 and v1.54.0, a number filter's metric answers Loki's 400 from the first-slice probe when
// the newest slice holds a line Loki fails to convert (the counting read is cancelled), still answers it from the
// counting read when the only such line is outside the slice, and answers the counts when no line fails: the probe
// never changes an answer, it only answers the 400 sooner.
//
// conformance: semantics/label-filter-numeric-error-label
func TestNumericFirstSliceOnVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("LVP_RUN_ORACLES=1 runs VictoriaLogs")
	}
	t.Cleanup(querycorpus.PauseRecording())
	end := time.Now().Truncate(time.Minute).Add(-time.Hour)
	start := end.Add(-3 * time.Hour)
	var rows oraclerun.ServeDataSet
	add := func(app string, ts time.Time, n string) {
		rows.Rows = append(rows.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: [][2]string{{"app", app}}, Fields: [][2]string{{"_msg", `{"n": ` + n + `}`}}})
	}
	clean := 0
	for ts := start.Add(7 * time.Second); ts.Before(end); ts = ts.Add(20 * time.Second) {
		add("allbad", ts, `"1000ms"`)
		add("oldbad", ts, strconv.Itoa(int(ts.Unix()%1000)))
		add("clean", ts, strconv.Itoa(int(ts.Unix()%1000)))
		if ts.Unix()%1000 > 500 {
			clean++
		}
	}
	add("oldbad", start.Add(2*time.Minute+3*time.Second), `"abc"`) // far outside the newest slice
	for _, v := range []struct{ version, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(v.version, func(t *testing.T) {
			srv, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), v.modfile, []oraclerun.ServeDataSet{rows})
			if err != nil {
				t.Fatal(err)
			}
			defer srv.Stop()
			target, _ := url.Parse(srv.URL)
			var calls atomic.Int64
			front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasPrefix(r.URL.Path, "/select/logsql/query") || strings.HasPrefix(r.URL.Path, "/select/logsql/stats") {
					calls.Add(1)
				}
				httputil.NewSingleHostReverseProxy(target).ServeHTTP(w, r)
			}))
			defer front.Close()
			p := newInventoryTestProxyAt(t, front.URL, 4)
			ask := func(app string) (int, string) {
				q := url.Values{
					"query": {`sum(count_over_time({app="` + app + `"} | json | n > 500 [1m]))`},
					"start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}, "step": {"30"},
				}
				rec := httptest.NewRecorder()
				p.handleQueryRange(rec, httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?"+q.Encode(), nil))
				return rec.Code, rec.Body.String()
			}
			for _, tc := range []struct {
				app     string
				code    int
				outcome string
			}{
				{"allbad", http.StatusBadRequest, numericSliceError},
				{"oldbad", http.StatusBadRequest, numericSliceClean},
				{"clean", http.StatusOK, numericSliceClean},
			} {
				calls.Store(0)
				before := internalOperationCount(p, numericCheckOperation, tc.outcome)
				code, body := ask(tc.app)
				if code != tc.code {
					t.Fatalf("%s: %d %s, want %d", tc.app, code, body, tc.code)
				}
				if code == http.StatusBadRequest && !strings.Contains(body, "LabelFilterErr") {
					t.Fatalf("%s: not Loki's conversion error: %s", tc.app, body)
				}
				if code == http.StatusOK && !strings.Contains(body, `"result"`) {
					t.Fatalf("%s: %s", tc.app, body)
				}
				// The probe's outcome is counted when it ends; a probe the answer did not wait for may still run.
				deadline := time.Now().Add(5 * time.Second)
				for internalOperationCount(p, numericCheckOperation, tc.outcome) == before && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
				if internalOperationCount(p, numericCheckOperation, tc.outcome) == before && tc.outcome == numericSliceError {
					t.Fatalf("%s: the probe did not answer the error", tc.app)
				}
				t.Logf("%s: %d, %d VictoriaLogs reads", tc.app, code, calls.Load())
			}
		})
	}
	_ = clean
}
