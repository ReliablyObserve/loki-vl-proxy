package proxy

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The stream listing the /series answer is built from can come from either
// VictoriaLogs call: /select/logsql/streams, or the log query with
// `| uniq by (_stream)`. Both must name the same streams, spelled the same,
// for every window, tenant and filter: this test holds them equal on real
// VictoriaLogs (v1.49.0 and v1.54.0 through the serve oracle).
// LVP_RUN_ORACLES=1 runs it.
// conformance: loki_api_v1_series
func TestSeriesListing_UniqMatchesStreams_VictoriaLogsOracle(t *testing.T) {
	if os.Getenv("LVP_RUN_ORACLES") != "1" {
		t.Skip("builds the VictoriaLogs serve oracles: LVP_RUN_ORACLES=1 runs it")
	}
	end := time.Now().UTC().Truncate(time.Second)
	rng := rand.New(rand.NewSource(23))
	pods := []string{"p1", "p2", "café", `q"x`, `back\slash`, "a{b}", "x,y", "é世"}
	apps := []string{"a", "b", "c"}
	// Two tenants with overlapping label sets, one stream without labels, rows at and around the window edges.
	edges := []time.Duration{-time.Hour, -time.Hour - time.Nanosecond, -time.Hour + time.Nanosecond, 0, time.Nanosecond, -time.Nanosecond}
	var sets []oraclerun.ServeDataSet
	for tenant := uint32(0); tenant < 2; tenant++ {
		set := oraclerun.ServeDataSet{Tenant: tenant}
		for i := 0; i < 400; i++ {
			var lbl [][2]string
			{ // (a stream with no stream fields cannot be stored by the serve harness: it skips those when it counts rows)
				lbl = append(lbl, [2]string{"app", apps[rng.Intn(len(apps))]})
				if rng.Intn(3) != 0 {
					lbl = append(lbl, [2]string{"pod", pods[rng.Intn(len(pods))]})
				}
				if rng.Intn(4) == 0 {
					lbl = append(lbl, [2]string{"high", strconv.Itoa(rng.Intn(150))}) // cardinality
				}
			}
			var ts time.Time
			if rng.Intn(4) == 0 {
				ts = end.Add(edges[rng.Intn(len(edges))])
			} else {
				ts = end.Add(-time.Duration(rng.Intn(3*3600)) * time.Second)
			}
			set.Rows = append(set.Rows, oraclerun.ServeRow{TS: ts.UnixNano(), Stream: lbl, Fields: [][2]string{{"_msg", fmt.Sprintf("row %d/%d", tenant, i)}}})
		}
		sets = append(sets, set)
	}
	// Tenant 2 holds 20,000 one-row streams: a listing that truncates (a default limit) would show here.
	big := oraclerun.ServeDataSet{Tenant: 2}
	for i := 0; i < 20000; i++ {
		big.Rows = append(big.Rows, oraclerun.ServeRow{TS: end.Add(-time.Duration(i%3000) * time.Second).UnixNano(),
			Stream: [][2]string{{"app", "big"}, {"pod", fmt.Sprintf("pod-%05d", i)}}, Fields: [][2]string{{"_msg", fmt.Sprintf("big %d", i)}}})
	}
	sets = append(sets, big)
	for _, version := range []struct{ name, modfile string }{{"v1.49.0", "go.v1.49.0.mod"}, {"v1.54.0", ""}} {
		t.Run(version.name, func(t *testing.T) {
			backend, err := oraclerun.StartVLServe(filepath.Join("..", "..", "test", "oracle", "vl"), version.modfile, sets)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(backend.Stop)
			call := func(path string, q url.Values, tenant uint32) ([]byte, int) {
				req, _ := http.NewRequest(http.MethodGet, backend.URL+path+"?"+q.Encode(), nil)
				req.Header.Set("AccountID", strconv.FormatUint(uint64(tenant), 10))
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				var out []byte
				sc := bufio.NewScanner(resp.Body)
				sc.Buffer(make([]byte, 0, 1<<20), 1<<26)
				for sc.Scan() {
					out = append(out, sc.Bytes()...)
					out = append(out, '\n')
				}
				return out, resp.StatusCode
			}
			streamsOf := func(body []byte) []string {
				var v struct {
					Values []struct {
						Value string `json:"value"`
					} `json:"values"`
				}
				if err := json.Unmarshal(body, &v); err != nil {
					t.Fatalf("%v: %s", err, body)
				}
				var out []string
				for _, x := range v.Values {
					out = append(out, x.Value)
				}
				sort.Strings(out)
				return out
			}
			uniqOf := func(body []byte) []string {
				var out []string
				dec := json.NewDecoder(bytesReader(body))
				for dec.More() {
					var l struct {
						Stream string `json:"_stream"`
					}
					if err := dec.Decode(&l); err != nil {
						t.Fatalf("%v: %s", err, body)
					}
					out = append(out, l.Stream)
				}
				sort.Strings(out)
				return out
			}
			selectors := []string{`*`, `{app="a"}`, `{app=~"a|b"}`, `{pod="café"}`, `{app="a"} or {app="b"}`, `({app="a"}) or ({pod="p1"})`,
				`{app!="a"}`, `{high=~".+"}`, `{app="nope"}`, `{pod=~".*"}`, `{app="c",pod!="p1"}`}
			compared := 0
			{ // the high-cardinality tenant, whole
				w := url.Values{"start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)}, "end": {strconv.FormatInt(end.Add(time.Second).UnixNano(), 10)}}
				qs, qu := url.Values{"query": {`{app="big"}`}}, url.Values{"query": {`{app="big"} | uniq by (_stream)`}}
				for k, v := range w {
					qs[k], qu[k] = v, v
				}
				sb, _ := call("/select/logsql/streams", qs, 2)
				ub, _ := call("/select/logsql/query", qu, 2)
				if g, w := uniqOf(ub), streamsOf(sb); len(g) != 20000 || fmt.Sprint(g) != fmt.Sprint(w) {
					t.Fatalf("high-cardinality tenant: uniq lists %d streams, /streams %d, want 20000", len(g), len(w))
				}
			}
			for round := 0; round < 60; round++ {
				sel := selectors[rng.Intn(len(selectors))]
				tenant := uint32(rng.Intn(2))
				var from, to time.Time
				switch rng.Intn(4) {
				case 0: // exactly the edges the rows sit on
					from, to = end.Add(-time.Hour), end
				case 1: // empty window
					from, to = end.Add(-time.Duration(4+rng.Intn(3))*time.Hour), end.Add(-time.Duration(3*3600+1)*time.Second)
				case 2:
					from, to = end.Add(-time.Duration(1+rng.Intn(3*3600))*time.Second), end.Add(time.Duration(rng.Intn(3))*time.Second)
				default:
					from, to = end.Add(-4*time.Hour), end.Add(time.Second)
				}
				w := url.Values{"start": {strconv.FormatInt(from.UnixNano(), 10)}, "end": {strconv.FormatInt(to.UnixNano(), 10)}}
				if rng.Intn(3) == 0 { // the tenant constraint the proxy adds
					w.Set("extra_stream_filters", `{app=~"a|b"}`)
				}
				qs, qu := url.Values{"query": {sel}}, url.Values{"query": {sel + " | uniq by (_stream)"}}
				for k, v := range w {
					qs[k], qu[k] = v, v
				}
				sb, sc := call("/select/logsql/streams", qs, tenant)
				ub, uc := call("/select/logsql/query", qu, tenant)
				if sc != 200 || uc != 200 {
					t.Fatalf("round %d %s: streams %d uniq %d: %s | %s", round, sel, sc, uc, sb, ub)
				}
				got, want := uniqOf(ub), streamsOf(sb)
				compared += len(want)
				if fmt.Sprint(got) != fmt.Sprint(want) {
					t.Fatalf("round %d tenant %d %s %v: uniq lists %d streams, /streams %d\n uniq=%q\n streams=%q", round, tenant, sel, w, len(got), len(want), got, want)
				}
			}
			if compared < 200 {
				t.Fatalf("only %d streams compared: the rounds prove little", compared)
			}
		})
	}
}

func bytesReader(b []byte) *bytes.Reader { return bytes.NewReader(b) }
