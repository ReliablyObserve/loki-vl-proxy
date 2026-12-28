package proxy

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
)

// rootConversionRun is one request through a proxy over the emulator, with every VictoriaLogs request it sent but the
// proxy's background listing of the tenant's stream fields (path and query).
func rootConversionRun(t *testing.T, rows []vlemu.Row, lowering bool, target string, tune ...func(*Config)) (int, string, [][2]string) {
	t.Helper()
	emu := &vlemu.Emulator{T: t, Rows: rows, Field: "amount", Version: "v1.54.0"}
	inner := emu.Handler()
	var (
		mu   sync.Mutex
		sent [][2]string
	)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		if q := r.Form.Get("query"); r.URL.Path != "/health" && r.URL.Path != "/metrics" &&
			(r.URL.Path != "/select/logsql/stream_field_names" || q != "*") {
			mu.Lock()
			sent = append(sent, [2]string{r.URL.Path, q})
			mu.Unlock()
		}
		inner.ServeHTTP(w, r)
	}))
	defer backend.Close()
	cfg := Config{LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated}
	cfg.BackendURL, cfg.LogLevel, cfg.BackendMinVersion, cfg.BackendVersionCheckTimeout = backend.URL, "error", "v1.49.0", time.Second
	cfg.DisableQueryPlanLowering = !lowering
	for _, f := range tune {
		f(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestProxy(p)
	if err := p.ValidateBackendVersionCompatibility(t.Context()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	sent = nil
	mu.Unlock()
	res := doCompatProxyRequest(p, target, map[string]string{"X-Scope-OrgID": "0"})
	mu.Lock()
	defer mu.Unlock()
	return res.Code, res.Body.String(), append([][2]string(nil), sent...)
}

// A root unwrap whose values the conversion rejects is decided at the bucket merge's first read: the series-limit
// count reads its rows through the counting gate, and a rejected value among them sends the request to the lookup of
// the first evaluation window before the merge's probes and stats parts. The answer is Loki's pipeline error, as the
// stats fast path (the sum's route before the merge) and the raw evaluator answer it, with no more VictoriaLogs requests
// than the stats fast path sends. A window whose first evaluation holds no rejected value goes on through the merge,
// whose reads' hits decide the same error. The lookup runs beside the count on every request the count serves, so a
// window without a rejected value sends exactly one lookup, and its answer is the merge's 200.
//
// conformance: semantics/unwrap-conversion-error, semantics/unwrap-bare-root-sum-series
func TestRootConversionErrorDecidedAtTheFirstRead(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	end := start.Add(time.Hour)
	rowsWhere := func(rejected func(ts time.Time, i int) bool) []vlemu.Row {
		var out []vlemu.Row
		i := 0
		for ts := start.Add(-5 * time.Minute); !ts.After(end); ts = ts.Add(10 * time.Second) {
			row := dynWindowRow(ts.UnixNano(), "p"+strconv.Itoa(i%3), "json", map[string]string{"route": "/r" + strconv.Itoa(i%2)}, float64(i%50))
			if rejected(ts, i) {
				row.Raw = "abc"
				row.Msg = strings.Replace(row.Msg, `"amount":`+strconv.Itoa(i%50), `"amount":"abc"`, 1)
			}
			out = append(out, row)
			i++
		}
		return out
	}
	rows := func(rejectedFrom time.Time) []vlemu.Row {
		return rowsWhere(func(ts time.Time, _ int) bool { return !ts.Before(rejectedFrom) })
	}
	target := func(fn string) string {
		q := fn + `({app="dw"} | json | unwrap amount [5m])`
		return "/loki/api/v1/query_range?" + url.Values{"query": {q}, "start": {strconv.FormatInt(start.Unix(), 10)},
			"end": {strconv.FormatInt(end.Unix(), 10)}, "step": {"60"}}.Encode()
	}
	const errText = `pipeline error: 'SampleExtractionErr' for series`
	lookups := func(sent [][2]string) (n int) {
		for _, c := range sent {
			if c[0] == "/select/logsql/query" && strings.Contains(c[1], `| filter __lvp_bad:="1"`) {
				n++
			}
		}
		return n
	}
	// The sum's route before the bucket merge (the stats fast path, which the lowering off keeps).
	baseCode, baseBody, baseSent := rootConversionRun(t, rows(start.Add(-5*time.Minute)), false, target("sum_over_time"))
	if baseCode != http.StatusBadRequest || !strings.Contains(baseBody, errText) {
		t.Fatalf("stats fast path: %d %s", baseCode, baseBody)
	}
	for _, fn := range []string{"sum_over_time", "avg_over_time", "max_over_time"} {
		t.Run(fn+"/every value rejected", func(t *testing.T) {
			code, body, sent := rootConversionRun(t, rows(start.Add(-5*time.Minute)), true, target(fn))
			if code != http.StatusBadRequest || !strings.Contains(body, errText) {
				t.Fatalf("answer %d %s, want Loki's 400 SampleExtractionErr", code, body)
			}
			for _, c := range sent {
				if c[0] != "/select/logsql/query" {
					t.Fatalf("the merge read %s before deciding the error: %v", c[0], sent)
				}
			}
			if len(sent) > len(baseSent) {
				t.Fatalf("%d VictoriaLogs requests, the stats fast path sends %d: %v", len(sent), len(baseSent), sent)
			}
		})
		t.Run(fn+"/rejected values after the first window", func(t *testing.T) {
			data := rows(start.Add(30 * time.Minute))
			wantCode, wantBody, _ := rootConversionRun(t, data, false, target(fn))
			code, body, _ := rootConversionRun(t, data, true, target(fn))
			if code != wantCode || code != http.StatusBadRequest || !strings.Contains(body, errText) || !strings.Contains(wantBody, errText) {
				t.Fatalf("answer %d %s, want %d %s", code, body, wantCode, wantBody)
			}
		})
		t.Run(fn+"/rejected values in the first window over the series limit", func(t *testing.T) {
			// Loki checks its first step's error before the series limit: a window over the limit whose first
			// evaluation window fails the conversion answers the conversion error, whichever of the count and the
			// lookup beside it ends first.
			limit := func(c *Config) { c.MaxStatsQuerySeries = 2 }
			if code, body, _ := rootConversionRun(t, rows(end.Add(time.Hour)), true, target(fn), limit); code != http.StatusBadRequest || !strings.Contains(body, "maximum number of series (2) reached") {
				t.Fatalf("without a rejected value: %d %s, want Loki's series-limit error", code, body)
			}
			// The first evaluation window rejects the values of one pod and accepts the others: the count's first
			// rows hold more accepted series than the limit and a rejected value.
			firstOnly := rowsWhere(func(ts time.Time, i int) bool { return !ts.After(start) && i%3 == 0 })
			code, body, _ := rootConversionRun(t, firstOnly, true, target(fn), limit)
			if code != http.StatusBadRequest || !strings.Contains(body, errText) {
				t.Fatalf("answer %d %s, want Loki's 400 SampleExtractionErr", code, body)
			}
		})
		t.Run(fn+"/no rejected value", func(t *testing.T) {
			code, body, sent := rootConversionRun(t, rows(end.Add(time.Hour)), true, target(fn))
			if code != http.StatusOK {
				t.Fatalf("answer %d %s", code, body)
			}
			if n := lookups(sent); n != 1 {
				t.Fatalf("%d conversion lookups for a window without a rejected value, want the one beside the count: %v", n, sent)
			}
		})
	}
}
