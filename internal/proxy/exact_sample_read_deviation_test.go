package proxy

import (
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"testing"
	"time"
)

// stddev_over_time and stdvar_over_time over an extraction list are not served by the root merge
// (lower.RootDynamicUnwrapIdentity): their answers are the ones the main branch gave, recorded by running this test
// there (testdata/list_deviation_main.json) over the VictoriaLogs answers recorded beside them. Their digits are not
// Loki's yet (semantics/unwrap-exact-digits-other-shapes).
//
// conformance: semantics/unwrap-exact-digits-other-shapes
func TestListDeviationAnswersAsMain(t *testing.T) {
	_, store := exactData()
	golden := filepath.Join("testdata", "list_deviation_main.json")
	record := os.Getenv("LVP_RECORD_AS_MAIN") == "1"
	// The answers are float math, and arm64 fuses a multiply and an add where amd64 does not: the last digits differ
	// between the two, so main's answers are recorded for each architecture it runs on and held bit for bit.
	byArch := map[string]map[string]map[string]map[string]map[int64]string{}
	raw, err := os.ReadFile(golden)
	if err != nil && !record {
		t.Fatal(err)
	}
	if err == nil {
		if err := json.Unmarshal(raw, &byArch); err != nil {
			t.Fatal(err)
		}
	}
	want := byArch[runtime.GOARCH]
	if record {
		want = map[string]map[string]map[string]map[int64]string{}
		byArch[runtime.GOARCH] = want
	} else if want == nil {
		t.Fatalf("no answers of main recorded for %s: LVP_RECORD_AS_MAIN=1 on the main branch records them", runtime.GOARCH)
	}
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			vl, done := openRecordedVL(t, "deviation_"+version.name, version.modfile, store)
			defer done()
			backend := httptest.NewServer(vl)
			defer backend.Close()
			got := map[string]map[string]map[int64]string{}
			for _, set := range []string{"decimal", "whole", "duration", "bytes"} {
				for _, fn := range []string{"stddev_over_time", "stdvar_over_time"} {
					unwrap := "amount"
					if set == "duration" || set == "bytes" {
						unwrap = set + "(amount)"
					}
					query := fn + `({app="` + set + `"} | logfmt route,amount | unwrap ` + unwrap + ` [1m])`
					cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
					cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
					p, err := New(cfg)
					if err != nil {
						t.Fatal(err)
					}
					req := lokiMetricRequest("x", query, exactStart, exactStart+exactSpan, 10*time.Second)
					res := doCompatProxyRequest(p, "/loki/api/v1/query_range?"+req.Form, map[string]string{"X-Scope-OrgID": "0"})
					closeTestProxy(p)
					if res.Code != http.StatusOK {
						t.Fatalf("%s: %d %.300s (not recorded: %v)", query, res.Code, res.Body.String(), vl.missing)
					}
					series, err := decodeLokiSeries(res.Body.Bytes())
					if err != nil {
						t.Fatal(err)
					}
					if len(series.Points) == 0 {
						t.Fatalf("%s: no series", query)
					}
					got[query] = series.Points
				}
			}
			if record {
				want[version.name] = got
				return
			}
			for _, query := range slices.Sorted(maps.Keys(want[version.name])) {
				if !reflect.DeepEqual(got[query], want[version.name][query]) {
					t.Errorf("%s: %v, main answered %v", query, got[query], want[version.name][query])
				}
			}
			if len(got) != len(want[version.name]) {
				t.Fatalf("%d answers, main recorded %d", len(got), len(want[version.name]))
			}
		})
	}
	if record {
		raw, err := json.MarshalIndent(byArch, "", " ")
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(golden, raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
