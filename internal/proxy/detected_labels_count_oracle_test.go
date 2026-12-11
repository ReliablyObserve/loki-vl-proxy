package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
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

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// TestDetectedLabelsCountReadMatchesTheListingOnVictoriaLogs runs the count read against VictoriaLogs itself
// (test/oracle/vl serve, v1.54.0): over random windows and selectors of a fixture whose streams carry or lack each
// label, the service name sources in different combinations, and a level label or a level only in the lines, the
// count read's labels and cardinalities equal the listing path's (the stream listing and its line scan supplement,
// the path every release before the count read took), and the count read is one stats call. VictoriaLogs v1.49.0 has no coalesce pipe, so the proxy keeps the listing there.
//
// conformance: drilldown/detected-labels-sampled-cardinality
func TestDetectedLabelsCountReadMatchesTheListingOnVictoriaLogs(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("runs VictoriaLogs' own storage and query code: LVP_RUN_ORACLES=1")
	}
	now := time.Now().Truncate(time.Minute)
	rng := rand.New(rand.NewSource(20261206))
	var rows []oraclerun.ServeRow
	for s := 0; s < 400; s++ {
		stream := [][2]string{
			{"env", []string{"prod", "staging", "dev"}[s%3]},
			{"cluster", fmt.Sprintf("c%d", s%5)},
			{"namespace", fmt.Sprintf("ns%d", s%13)},
		}
		if s%3 != 2 {
			// dev streams have no level label: the line scan supplies level from the line.
			stream = append(stream, [2]string{"level", []string{"info", "warn", "error"}[s%3]})
		}
		if s%4 != 0 {
			stream = append(stream, [2]string{"pod", fmt.Sprintf("pod-%03d", s)})
		}
		switch s % 5 { // service name sources: service_name, app, container, none
		case 0:
			stream = append(stream, [2]string{"service_name", fmt.Sprintf("svc-%d", s%37)})
		case 1, 2:
			stream = append(stream, [2]string{"app", fmt.Sprintf("app-%d", s%41)})
		case 3:
			stream = append(stream, [2]string{"container", fmt.Sprintf("ctr-%d", s%23)})
		}
		// Each stream writes lines in a few random hours of the last 8 h.
		for i := 0; i < 6; i++ {
			ts := now.Add(-time.Duration(rng.Int63n(int64(8 * time.Hour))))
			msg := `{"level":"` + []string{"info", "warn", "error"}[i%3] + `","msg":"line ` + strconv.Itoa(i) + `"}`
			rows = append(rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: stream, Fields: [][2]string{{"_msg", msg}}})
		}
	}
	vl, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), "", []oraclerun.ServeDataSet{{Rows: rows}})
	if err != nil {
		t.Fatal(err)
	}
	defer vl.Stop()
	target, _ := url.Parse(vl.URL)
	var stats atomic.Int64
	fwd := httputil.NewSingleHostReverseProxy(target)
	counted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/stats_query") {
			stats.Add(1)
		}
		fwd.ServeHTTP(w, r)
	}))
	defer counted.Close()
	p, err := New(Config{BackendURL: counted.URL, Cache: cache.New(time.Minute, 10000), LogLevel: "error", MetadataMaxStaleness: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	p.storeBackendVersion("test", "v1.54.0")
	selectors := []string{`{env="prod"}`, `{env="prod", cluster="c1"}`, `{env=~".+"}`, `{namespace="ns3"}`, `{service_name="app-7"}`, `{env="dev"}`, `{env="dev", container=~".+"}`}
	compared := 0
	for it := 0; it < 30; it++ {
		end := now.Add(-time.Duration(rng.Intn(120)) * time.Minute)
		start := end.Add(-time.Duration(30+rng.Intn(6*60)) * time.Minute)
		query := selectors[rng.Intn(len(selectors))]
		s, e := strconv.FormatInt(start.UnixNano(), 10), strconv.FormatInt(end.UnixNano(), 10)
		warmStreamNames(t, p, query, s, e)
		before := stats.Load()
		got, ok, err := p.detectLabelCardinalities(context.Background(), query, s, e, detectedFieldsSampleLimit)
		if err != nil {
			t.Fatalf("%s [%s, %s]: count read: %v", query, start, end, err)
		}
		if !ok {
			t.Fatalf("%s: the count read did not answer", query)
		}
		if n := stats.Load() - before; n != 1 && len(got) > 0 {
			t.Fatalf("%s: %d stats calls, want 1", query, n)
		}
		want, _, err := p.detectLabelsFor(context.Background(), query, s, e, detectedFieldsSampleLimit, false)
		if err != nil {
			t.Fatal(err)
		}
		gb, _ := json.Marshal(got)
		wb, _ := json.Marshal(want)
		if string(gb) != string(wb) {
			t.Fatalf("%s [%s, %s]:\n count read %s\n listing    %s", query, start.Format(time.RFC3339), end.Format(time.RFC3339), gb, wb)
		}
		compared++
	}
	if compared == 0 {
		t.Fatal("nothing compared")
	}
}
