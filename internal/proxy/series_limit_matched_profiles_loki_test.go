package proxy

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/lokierr"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/testutil/vlemu"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/oraclerun"
)

// The series limit at the same value on both sides (Loki's max_query_series and -max-stats-query-series), over the
// shapes of registry limits/series-limit-error, against the two answers Loki gives depending on its query frontend:
//
//   - the unsharded profile (parallelise_shardable_queries false, or a query the frontend does not shard): the engine
//     counts max_query_series on the answer of the whole query (JoinSampleVector), so an inner vector over the limit
//     that an outer layer reduces is not counted. The Loki engine oracle (test/oracle/loki engine, no frontend)
//     records this profile; LVP_RUN_ORACLES=1 records it again.
//   - the sharded profile (the default, query_range.parallelise_shardable_queries true): the frontend wraps every
//     shard of a shardable query in its series limiter, which counts the union of the shards' series before the outer
//     layer runs, so every row whose inner vector is over the limit answers the error (the live mode below records
//     it from a Loki with sharding on).
//
// The proxy answers as the unsharded profile (seriesLimitProxyProfile): every row is checked against that profile's
// answer on query and query_range, the sharded profile's answer is held beside it as the recorded difference, and
// the rows where the two profiles differ are the documented ones. A series limit error of the proxy is Loki's, byte
// for byte, text/plain, and never carries X-Loki-VL-Own-Limit.
//
// Live mode: LVP_LIVE_LOKI_UNSHARDED_URL and LVP_LIVE_LOKI_SHARDED_URL name Lokis with max_query_series equal to the
// limit (read back from /config, with parallelise_shardable_queries); the fixture is pushed with its times moved
// into the ingestion window and each Loki's answers are checked against its profile's expectation.

const (
	matchedLimit          = 3
	matchedLimitRecording = "series_limit_matched_profiles"
)

// seriesLimitProfile is how Loki counts the series limit: by the engine alone or by the query frontend's limiter.
type seriesLimitProfile string

const (
	profileUnsharded seriesLimitProfile = "unsharded"
	profileSharded   seriesLimitProfile = "sharded"
)

// seriesLimitProxyProfile is the Loki profile the proxy's series limit answers as (registry
// limits/series-limit-error). A proxy that follows the sharded default would set profileSharded here: every
// expectation below flips with it.
const seriesLimitProxyProfile = profileUnsharded

type matchedLimitCase struct {
	id, query string
	// shardedPasses is a row the sharded profile answers as the unsharded one: none today, every row's inner
	// vector is over the limit and shardable.
	shardedPasses bool
}

// matchedLimitCases are the reviewer's rows and the controls, X the grouped inner vector over the limit (six ids,
// limit three).
var matchedLimitCases = []matchedLimitCase{
	{id: "comparison-under-count", query: `count(` + reducedOperandInner + ` >= 3)`},
	{id: "ranking-root", query: `topk(2, ` + reducedOperandInner + `)`},
	{id: "ranking-over-fold", query: `topk(2, sum by (id) (` + reducedOperandInner + ` >= 1))`},
	{id: "inner", query: reducedOperandInner},
	{id: "count-fold", query: `count(` + reducedOperandInner + `)`},
	{id: "aggregation-over-ranking", query: `sum(topk(2, ` + reducedOperandInner + `))`},
	{id: "comparison-root", query: reducedOperandInner + ` >= 3`},
}

// matchedLimitAnswer is an answer reduced to what the profiles decide: the status, the error text of an error, and
// the value of every series (one point per series in the fixture) of a success.
type matchedLimitAnswer struct {
	status int
	text   string
	series map[string]string
}

func (a matchedLimitAnswer) String() string {
	if a.status != http.StatusOK {
		return fmt.Sprintf("%d %q", a.status, a.text)
	}
	keys := make([]string, 0, len(a.series))
	for k := range a.series {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	fmt.Fprintf(&b, "200 %d series", len(keys))
	for _, k := range keys {
		fmt.Fprintf(&b, " %s=%s", k, a.series[k])
	}
	return b.String()
}

func (a matchedLimitAnswer) equal(b matchedLimitAnswer) bool { return a.String() == b.String() }

// matchedLimitAnswerOf reduces a Loki or proxy answer.
func matchedLimitAnswerOf(t *testing.T, status int, body []byte) matchedLimitAnswer {
	t.Helper()
	if status != http.StatusOK {
		return matchedLimitAnswer{status: status, text: string(body)}
	}
	s, err := decodeLokiSeries(body)
	if err != nil {
		t.Fatalf("%v: %s", err, body)
	}
	a := matchedLimitAnswer{status: status, series: map[string]string{}}
	for key, points := range s.Points {
		if len(points) != 1 {
			t.Fatalf("series %s has %d points, the fixture gives one: %s", key, len(points), body)
		}
		for _, v := range points {
			a.series[key] = v
		}
	}
	return a
}

// matchedLimitLokiError is Loki's series limit error at the limit, the body Loki writes.
func matchedLimitLokiError() matchedLimitAnswer {
	return matchedLimitAnswer{status: http.StatusBadRequest, text: lokierr.SeriesLimit(matchedLimit).Error()}
}

// matchedLimitForm is the request of a row: the instant of the fixture, or its one range step, at base.
func matchedLimitForm(query string, instant bool, base int64) url.Values {
	params := url.Values{"query": {query}}
	if instant {
		params.Set("time", strconv.FormatInt(base+120, 10))
	} else {
		params.Set("start", strconv.FormatInt(base+300, 10))
		params.Set("end", strconv.FormatInt(base+300, 10))
		params.Set("step", "300")
	}
	return params
}

func matchedLimitKinds() []struct {
	name    string
	instant bool
} {
	return []struct {
		name    string
		instant bool
	}{{"instant", true}, {"range", false}}
}

// conformance: limits/series-limit-error, loki_api_v1_query, loki_api_v1_query_range
func TestSeriesLimit_MatchedLimitProfilesMatchLoki(t *testing.T) {
	set := oraclerun.EngineDataSet{MaxSeries: matchedLimit,
		Streams: engineStreams(reducedOperandRows(6), func(r vlemu.Row) (string, map[string]string) { return r.Msg, nil })}
	for _, c := range matchedLimitCases {
		for _, kind := range matchedLimitKinds() {
			set.Requests = append(set.Requests, oraclerun.EngineRequest{ID: c.id + "-" + kind.name, Instant: kind.instant, Unaligned: true,
				Form: matchedLimitForm(c.query, kind.instant, reducedOperandBase/1e9).Encode()})
		}
	}
	engine := lokiEngineAnswers(t, matchedLimitRecording, []oraclerun.EngineDataSet{set})

	// The expected answer of every row under each profile.
	expected := map[seriesLimitProfile]map[string]matchedLimitAnswer{profileUnsharded: {}, profileSharded: {}}
	for _, c := range matchedLimitCases {
		for _, kind := range matchedLimitKinds() {
			id := c.id + "-" + kind.name
			la := engine[id]
			body := []byte(la.Error)
			if la.Status == http.StatusOK {
				body = la.Body
			}
			unsharded := matchedLimitAnswerOf(t, la.Status, body)
			if unsharded.status != http.StatusOK && !unsharded.equal(matchedLimitLokiError()) {
				t.Fatalf("%s: the engine answered %s, not Loki's series limit error", id, unsharded)
			}
			expected[profileUnsharded][id] = unsharded
			if c.shardedPasses {
				expected[profileSharded][id] = unsharded
			} else {
				expected[profileSharded][id] = matchedLimitLokiError()
			}
		}
	}

	differ := map[string]bool{}
	for _, c := range matchedLimitCases {
		for _, kind := range matchedLimitKinds() {
			id := c.id + "-" + kind.name
			t.Run(id, func(t *testing.T) {
				want := expected[seriesLimitProxyProfile][id]
				rec := serveReducedOperandQuery(t, c.query, kind.instant, matchedLimit, nil)
				got := matchedLimitAnswerOf(t, rec.Code, rec.Body.Bytes())
				if !got.equal(want) {
					t.Fatalf("proxy answered %s, the %s profile %s", got, seriesLimitProxyProfile, want)
				}
				if got.status != http.StatusOK {
					assertMatchedLimitErrorWire(t, rec)
				}
				u, s := expected[profileUnsharded][id], expected[profileSharded][id]
				if !u.equal(s) {
					differ[c.id] = true
					t.Logf("known difference: unsharded %s, sharded %s", u, s)
				}
			})
		}
	}
	// The documented differences: every row but the two whose answer is the inner vector itself.
	same := map[string]bool{"inner": true, "comparison-root": true}
	for _, c := range matchedLimitCases {
		if differ[c.id] == same[c.id] {
			t.Errorf("%s: the profiles differ = %v, want %v", c.id, differ[c.id], !same[c.id])
		}
	}

	for _, live := range []struct {
		env     string
		profile seriesLimitProfile
	}{{"LVP_LIVE_LOKI_UNSHARDED_URL", profileUnsharded}, {"LVP_LIVE_LOKI_SHARDED_URL", profileSharded}} {
		if lokiURL := os.Getenv(live.env); lokiURL != "" {
			t.Run("live/"+string(live.profile), func(t *testing.T) { checkMatchedLimitLive(t, lokiURL, live.profile, expected[live.profile]) })
		}
	}
}

// assertMatchedLimitErrorWire checks the wire of a series limit error of the proxy: Loki's status, its text/plain
// body byte for byte, and no header of the proxy's own limits.
func assertMatchedLimitErrorWire(t *testing.T, rec *httptest.ResponseRecorder) {
	t.Helper()
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d, want 400: %s", rec.Code, rec.Body.String())
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Fatalf("Content-Type %q, want text/plain", ct)
	}
	if got := rec.Header().Get(OwnLimitHeader); got != "" {
		t.Fatalf("%s: %q on Loki's series limit error", OwnLimitHeader, got)
	}
	if rec.Body.String() != lokierr.SeriesLimit(matchedLimit).Error() {
		t.Fatalf("body %q, want Loki's %q", rec.Body.String(), lokierr.SeriesLimit(matchedLimit).Error())
	}
}

var (
	liveMaxSeriesRE = regexp.MustCompile(`(?m)^\s*max_query_series: (\d+)$`)
	liveShardingRE  = regexp.MustCompile(`(?m)^\s*parallelise_shardable_queries: (true|false)$`)
)

// checkMatchedLimitLive pushes the fixture to a live Loki, with its times moved into the ingestion window, and
// checks every row's answer against the profile's expectation (the values and labels; the times differ).
func checkMatchedLimitLive(t *testing.T, lokiURL string, profile seriesLimitProfile, want map[string]matchedLimitAnswer) {
	client := &http.Client{Timeout: 60 * time.Second}
	do := func(method, path string, body []byte) (int, http.Header, []byte) {
		t.Helper()
		req, err := http.NewRequest(method, lokiURL+path, bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Scope-OrgID", "0")
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		out, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, resp.Header, out
	}
	// The effective settings.
	_, _, config := do(http.MethodGet, "/config", nil)
	limit, sharding := liveMaxSeriesRE.FindSubmatch(config), liveShardingRE.FindSubmatch(config)
	if limit == nil || string(limit[1]) != strconv.Itoa(matchedLimit) {
		t.Fatalf("%s: max_query_series %s, want %d", lokiURL, limit, matchedLimit)
	}
	if sharding == nil || (string(sharding[1]) == "true") != (profile == profileSharded) {
		t.Fatalf("%s: parallelise_shardable_queries %s for the %s profile", lokiURL, sharding, profile)
	}
	t.Logf("%s: max_query_series %s, parallelise_shardable_queries %s", lokiURL, limit[1], sharding[1])

	// The fixture, moved: base on the 5 minute grid, 15 minutes ago.
	base := time.Now().Unix()/300*300 - 900
	type stream struct {
		Stream map[string]string `json:"stream"`
		Values [][2]string       `json:"values"`
	}
	byStream := map[string]*stream{}
	var order []string
	for _, r := range reducedOperandRows(6) {
		s := byStream[r.Stream]
		if s == nil {
			s = &stream{Stream: vlemu.StreamLabels(r.Stream)}
			byStream[r.Stream] = s
			order = append(order, r.Stream)
		}
		ts := r.TS - reducedOperandBase + base*1e9
		s.Values = append(s.Values, [2]string{strconv.FormatInt(ts, 10), r.Msg})
	}
	var push struct {
		Streams []stream `json:"streams"`
	}
	for _, k := range order {
		push.Streams = append(push.Streams, *byStream[k])
	}
	body, _ := json.Marshal(push)
	if status, _, out := do(http.MethodPost, "/loki/api/v1/push", body); status != http.StatusNoContent {
		t.Fatalf("push: %d %s", status, out)
	}
	// Every line is readable: the count of the fixture (one series, under the limit) before the rows are asked.
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(500 * time.Millisecond) {
		form := matchedLimitForm(`sum(count_over_time({app="a"}[5m]))`, true, base)
		status, _, out := do(http.MethodGet, "/loki/api/v1/query?"+form.Encode(), nil)
		if status == http.StatusOK && bytes.Contains(out, []byte(`"21"`)) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the fixture is not readable: %d %s", status, out)
		}
	}
	for _, c := range matchedLimitCases {
		for _, kind := range matchedLimitKinds() {
			id := c.id + "-" + kind.name
			path := "/loki/api/v1/query_range?"
			if kind.instant {
				path = "/loki/api/v1/query?"
			}
			status, header, out := do(http.MethodGet, path+matchedLimitForm(c.query, kind.instant, base).Encode(), nil)
			got := matchedLimitAnswerOf(t, status, out)
			if !got.equal(want[id]) {
				t.Errorf("%s: Loki answered %s, the %s profile's expectation is %s", id, got, profile, want[id])
			}
			if status != http.StatusOK && !strings.HasPrefix(header.Get("Content-Type"), "text/plain") {
				t.Errorf("%s: Loki's error is %q, not text/plain", id, header.Get("Content-Type"))
			}
		}
	}
}
