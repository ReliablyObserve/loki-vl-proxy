package proxy

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// unwrapNegativeZeroStack is what Loki 3.7.10 answered over its HTTP API on a stack to the unwrapped zeros of
// negativeZeroRows: every function and route shape, range (60 s step over 2 h) and instant. Recorded from a real Loki
// (ingest, querier and frontend): it reads an unwrapped "-0" as +0, so first, last, min and max answer "0" and
// "<that> * -1" answers "-0".
type unwrapNegativeZeroStack struct {
	End     int64 `json:"end"`
	Answers []struct {
		Name    string            `json:"name"`
		Instant bool              `json:"instant"`
		Params  map[string]string `json:"params"`
		Status  int               `json:"status"`
		Data    json.RawMessage   `json:"data"`
	} `json:"answers"`
}

// negativeZeroRows is the stack's seed: one stream per spelling of a zero (app=negzero, env=bench, spelling=<s>),
// a line "kind=z<s> v=<s>" every 30 s over the 2 h before end, every seventh line v=2.5.
func negativeZeroRows(end int64) []vlemu.Row {
	var rows []vlemu.Row
	for _, spelling := range []string{"-0", "-0.0", "-0e5", "0"} {
		for i, ts := 0, end-7200; ts < end; i, ts = i+1, ts+30 {
			v, value := spelling, 0.0
			if i%7 == 0 {
				v, value = "2.5", 2.5
			}
			rows = append(rows, vlemu.Row{
				TS:     ts * int64(time.Second),
				Stream: fmt.Sprintf(`{app="negzero",env="bench",spelling=%q}`, spelling),
				Labels: map[string]string{"kind": "z" + strings.ReplaceAll(spelling, ".", "p")},
				Value:  value, Raw: v,
				Msg: fmt.Sprintf("kind=z%s v=%s", strings.ReplaceAll(spelling, ".", "p"), v),
			})
		}
	}
	return rows
}

// negativeZeroOtherDifferences are the answers of the recorded set that differ from Loki for a reason other than a
// zero's sign, the same on main (a ratchet: a new difference fails, and so does one that no longer differs):
//   - sum_over_time without by on a range names its series without the parsed label kind that Loki keeps (seen on
//     the stack too);
//   - with lowering off (emulator only, not checked on a stack): min_over_time, max_over_time and sum_over_time
//     without by on a range drop kind the same way, and max by (spelling) (first_over_time(...)) takes a window's
//     first sample from its start where Loki's window leaves it out (semantics/unwrap-range-last-point).
var negativeZeroOtherDifferences = map[string]bool{
	"lowering=true sum_over_time range series":   true,
	"lowering=false min_over_time range series":  true,
	"lowering=false max_over_time range series":  true,
	"lowering=false sum_over_time range series":  true,
	"lowering=false max of first range values":   true,
	"lowering=false max of first instant values": true,
}

// TestUnwrapNegativeZeroMatchesRecordedLoki: an unwrapped zero in any spelling answers as Loki's stack answered it,
// on every route (VictoriaLogs-answered and proxy-evaluated, lowering on and off), range and instant; the other
// differences of the set are negativeZeroOtherDifferences.
//
// conformance: semantics/unwrap-sample-validity
func TestUnwrapNegativeZeroMatchesRecordedLoki(t *testing.T) {
	f, err := os.Open("testdata/loki_recorded/unwrap_negative_zero_stack.json.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	zr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var rec unwrapNegativeZeroStack
	if err := json.NewDecoder(zr).Decode(&rec); err != nil {
		t.Fatal(err)
	}
	if len(rec.Answers) == 0 {
		t.Fatal("no recorded answers")
	}
	rows := negativeZeroRows(rec.End)
	seen := map[string]string{}
	for _, lowering := range []bool{true, false} {
		t.Run(fmt.Sprintf("lowering=%v", lowering), func(t *testing.T) {
			emu := &vlemu.Emulator{T: t, Rows: rows, Field: "v", Version: "v1.54.0"}
			backend := httptest.NewServer(emu.Handler())
			defer backend.Close()
			cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, DisableQueryPlanLowering: !lowering}
			cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
			p, err := New(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer closeTestProxy(p)
			if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
				t.Fatal(err)
			}
			for _, a := range rec.Answers {
				form := url.Values{}
				for k, v := range a.Params {
					form.Set(k, v)
				}
				path := "/loki/api/v1/query_range?"
				if a.Instant {
					path = "/loki/api/v1/query?"
				}
				res := doCompatProxyRequest(p, path+form.Encode(), map[string]string{"X-Scope-OrgID": "0"})
				name := fmt.Sprintf("%s instant=%v", a.Name, a.Instant)
				route := "range"
				if a.Instant {
					route = "instant"
				}
				differ := func(kind, detail string) {
					key := fmt.Sprintf("lowering=%v %s %s %s", lowering, a.Name, route, kind)
					if _, ok := seen[key]; !ok {
						seen[key] = detail
					}
				}
				if res.Code != a.Status {
					t.Errorf("%s: status %d (%.200s), Loki %d", name, res.Code, res.Body.String(), a.Status)
					continue
				}
				if a.Status != http.StatusOK {
					continue
				}
				want, err := decodeLokiSeries([]byte(`{"data":` + string(a.Data) + `}`))
				if err != nil {
					t.Fatal(err)
				}
				got, err := decodeLokiSeries(res.Body.Bytes())
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
				if !reflect.DeepEqual(got.Labels, want.Labels) {
					differ("series", fmt.Sprintf("%s: series %v, Loki %v", name, got.Labels, want.Labels))
					continue
				}
				for key, points := range want.Points {
					for ts, v := range points {
						if g := got.Points[key][ts]; g != v {
							differ("values", fmt.Sprintf("%s %s @%d: %q, Loki %q", name, key, ts, g, v))
							break
						}
					}
					if len(got.Points[key]) != len(points) {
						differ("values", fmt.Sprintf("%s %s: %d points, Loki %d", name, key, len(got.Points[key]), len(points)))
					}
				}
			}
		})
	}
	for key, detail := range seen {
		if !negativeZeroOtherDifferences[key] {
			t.Errorf("%s differs from Loki: %s", key, detail)
		}
	}
	for key := range negativeZeroOtherDifferences {
		if _, ok := seen[key]; !ok {
			t.Errorf("%s now equals Loki: remove it from negativeZeroOtherDifferences", key)
		}
	}
}
