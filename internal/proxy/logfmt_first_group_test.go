package proxy

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
	logqlpkg "github.com/ReliablyObserve/Loki-VL-proxy/internal/logql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/logsql"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// conformance: semantics/logfmt-duplicate-key-first-wins
func TestFirstGroupCountGuard(t *testing.T) {
	pipes := lower.LogfmtFirstGroupPipes("zone_code")
	re := regexp.MustCompile(pipes[len(pipes)-1].(logsql.PipeExtractRegexp).Pattern)
	for _, line := range []string{"zone.code=east zone_code=west", "zone_code=west zone.code=east", "zone_code=test duration_ms=0"} {
		m := re.FindStringSubmatch(line)
		val, ok := lokiFirstKeyValue(line, true, "zone_code")
		if !ok || len(m) != 2 || m[1] != val {
			t.Errorf("%q %v vs %s", line, m, val)
		}
	}
	for _, line := range []string{`zone_code="west"`, "zone_code= zone_code=b", "x=1 zone_code=b", "zone_code=a bad", "zone_code=a __error__=error", "zone.code=a x=y=z"} {
		if re.MatchString(line) {
			t.Errorf("accepted %q", line)
		}
	}
	for _, label := range []string{"_stream", "level", "service_name", "detected_level", "a.*", "a-b", ""} {
		if lower.LogfmtFirstGroupPipes(label) != nil {
			t.Errorf("accepted %q", label)
		}
	}
}

// conformance: semantics/logfmt-duplicate-key-first-wins
func TestFirstGroupCountDropsWholeAnswerOnCollision(t *testing.T) {
	for _, tc := range []struct {
		name, stream, value string
		ok                  bool
	}{
		{"ordinary", `{app=\"a\"}`, "east", true},
		{"collision", `{zone_code=\"west\"}`, "east", false},
		{"empty", `{app=\"a\"}`, "", false},
		{"missing stream", "", "east", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/select/logsql/stats_query_range" {
					http.Error(w, "unexpected path", 400)
					return
				}
				_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","lvpFirstStream":"%s","lvpFirstGroup":"%s"},"values":[[1700000000,"3"]]}]}}`, tc.stream, tc.value)
			}))
			defer srv.Close()
			p := flagScreenProxy(t, srv.URL, time.Hour)
			req := httptest.NewRequest("GET", "/loki/api/v1/query_range", nil)
			start := time.Unix(1700000060, 0)
			x := p.readFirstGroupCount(req, &logqlpkg.Grouping{Labels: []string{"zone_code"}}, "*", start, start.Add(time.Minute), time.Minute, time.Minute)
			if (x != nil) != tc.ok {
				t.Fatalf("answer=%v", x)
			}
			if x != nil && (!strings.Contains(string(x.body), `"zone_code":"east"`) || !strings.Contains(string(x.body), `"3"`)) {
				t.Fatal(string(x.body))
			}
		})
	}
}

// conformance: semantics/logfmt-duplicate-key-first-wins
func TestFirstGroupCacheScope(t *testing.T) {
	var calls atomic.Int32
	end := time.Now().Truncate(time.Minute)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/stats_query_range" {
			http.Error(w, "unrecorded", 400)
			return
		}
		n := calls.Add(1)
		_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","lvpFirstStream":"{app=\"a\"}","lvpFirstGroup":"east"},"values":[[%d,"%d"]]}]}}`, end.Unix()-60, n)
	}))
	defer srv.Close()
	p := flagScreenProxy(t, srv.URL, time.Hour)
	p.recentTailRefreshEnabled = true
	p.recentTailRefreshWindow = 5 * time.Minute
	p.recentTailRefreshMaxStaleness = 2 * time.Second
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	const q = `sum by (zone_code) (count_over_time({app="a"} | logfmt --strict [5m]))`
	get := func(org, query string, want int32) {
		t.Helper()
		v := url.Values{"query": {query}, "step": {"60"}, "start": {fmt.Sprint(end.Unix() - 300)}, "end": {fmt.Sprint(end.Unix())}}
		req := httptest.NewRequest("GET", "/loki/api/v1/query_range?"+v.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", org)
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, req)
		if w.Code != 200 || calls.Load() != want || !strings.Contains(w.Body.String(), fmt.Sprintf(`,"%d"]`, want)) {
			t.Fatalf("tenant=%s calls=%d want=%d status=%d body=%s", org, calls.Load(), want, w.Code, w.Body)
		}
	}
	get("1", q, 1)
	get("1", q, 1)
	get("2", q, 2)
	get("1", strings.Replace(q, " --strict", "", 1), 3)
	restore := cache.AdvanceClockForTesting(3 * time.Second)
	defer restore()
	get("1", q, 4)
	get("1", q, 4)
}

func BenchmarkFirstGroupRepeat(b *testing.B) {
	const q = `sum by (zone_code) (count_over_time({app="a"} | logfmt --strict [5m]))`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/select/logsql/stats_query_range" {
			http.Error(w, "unrecorded", 400)
			return
		}
		_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","lvpFirstStream":"{app=\"a\"}","lvpFirstGroup":"east"},"values":[[1700000000,"3"]]}]}}`)
	}))
	defer srv.Close()
	c := cache.New(time.Minute, 1000)
	defer c.Close()
	p, err := New(Config{BackendURL: srv.URL, Cache: c, LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated, LogLevel: "error"})
	if err != nil {
		b.Fatal(err)
	}
	defer closeTestProxy(p)
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	path := "/loki/api/v1/query_range?start=1700000000&end=1700003600&step=60&query=" + url.QueryEscape(q)
	run := func() {
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, httptest.NewRequest("GET", path, nil))
		if w.Code != 200 || !strings.Contains(w.Body.String(), "east") {
			b.Fatal(w.Body.String())
		}
	}
	run()
	b.ReportAllocs()
	for b.Loop() {
		run()
	}
}

// conformance: semantics/logfmt-duplicate-key-first-wins
func TestFirstGroupMovedWindow(t *testing.T) {
	for _, parser := range []string{"logfmt --strict", "logfmt"} {
		t.Run(parser, func(t *testing.T) {
			end := time.Now().UTC().Truncate(time.Hour).Add(-3 * time.Hour)
			var calls atomic.Int32
			var span atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/select/logsql/stats_query_range" {
					http.Error(w, "unrecorded", 400)
					return
				}
				lo, _ := parseVLStatsTime(r.FormValue("start"))
				hi, _ := parseVLStatsTime(r.FormValue("end"))
				calls.Add(1)
				span.Store(hi - lo)
				start := time.Unix(0, lo).Truncate(time.Minute).Add(time.Nanosecond)
				_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"c","lvpFirstStream":"{app=\"a\"}","lvpFirstGroup":"east"},"values":[[%d.%09d,"3"]]}]}}`, start.Unix(), start.Nanosecond())
			}))
			defer srv.Close()
			p := flagScreenProxy(t, srv.URL, time.Hour)
			p.queryRangeExtentCache = true
			p.queryRangeExtentCacheTTL = time.Hour
			mux := http.NewServeMux()
			p.RegisterRoutes(mux)
			for i := range 3 {
				stop := end.Add(-time.Duration(i) * time.Minute)
				q := `sum by (zone_code) (count_over_time({app="a"} | ` + parser + ` [5m]))`
				v := url.Values{"query": {q}, "step": {"60"}, "start": {fmt.Sprint(stop.Add(-24 * time.Hour).Unix())}, "end": {fmt.Sprint(stop.Unix())}}
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, httptest.NewRequest("GET", "/loki/api/v1/query_range?"+v.Encode(), nil))
				wantSpan := time.Minute
				if i == 0 {
					wantSpan = 24*time.Hour + 5*time.Minute
				}
				wantFirst := fmt.Sprintf(`[%d,"%d"]`, stop.Add(-24*time.Hour).Unix(), 3*(i+1))
				if w.Code != 200 || !strings.Contains(w.Body.String(), `"zone_code":"east"`) || !strings.Contains(w.Body.String(), wantFirst) || calls.Load() != int32(i+1) || time.Duration(span.Load()) != wantSpan {
					t.Fatalf("shift %d: calls %d, span %s, expected %s, response %.220s", i, calls.Load(), time.Duration(span.Load()), wantFirst, w.Body.String())
				}
			}
		})
	}
}
