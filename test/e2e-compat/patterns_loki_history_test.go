//go:build e2e

package e2e_compat

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// lokiPatternHistoryPath holds the fixture lines of the pattern history and Loki's answer to a 6h /patterns
// request over them, replayed by internal/proxy TestPatternStateMatchesLokisRecordedHistory.
// LVP_RECORD_LOKI_PATTERN_HISTORY=1 records it again (the proxy under test runs with -patterns-full-range=false).
const lokiPatternHistoryPath = "../../internal/proxy/testdata/loki_pattern_history.json.gz"

type patternHistoryEntry struct {
	Pattern string     `json:"pattern"`
	Level   string     `json:"level"`
	Samples [][2]int64 `json:"samples"`
}

type patternHistoryAnswers struct {
	// EndMs is the end of the lines and of the request, NowMs when Loki answered, RangeMs the request's length.
	EndMs, NowMs, RangeMs int64
	Streams               []patternOracleStream
	Loki                  []patternHistoryEntry
}

// patternHistoryStreams is eight pods of one service born between 5h50m and 50m before the end, each writing a
// line every 20 s until the end, with values that vary, so that Loki's clusters of the pods start at different
// times and its 1h chunks and 3h prune cut each at its own place.
func patternHistoryStreams() []patternOracleStream {
	r := rand.New(rand.NewSource(20261222))
	births := []time.Duration{350 * time.Minute, 320 * time.Minute, 280 * time.Minute, 250 * time.Minute, 210 * time.Minute, 160 * time.Minute, 110 * time.Minute, 50 * time.Minute}
	levels := []string{"info", "warn", "debug", "info", "info", "warn", "debug", "info"}
	var streams []patternOracleStream
	for i, born := range births {
		s := patternOracleStream{Kind: "history", Pod: fmt.Sprintf("pod-%d", i), Level: levels[i]}
		for at := -born; at < 0; at += 20 * time.Second {
			var line string
			switch r.Intn(4) {
			case 0:
				line = fmt.Sprintf(`level=%s msg="order shipped" order=%d city=%s carrier=%s`, levels[i], r.Intn(90000), []string{"berlin", "oslo", "lisbon"}[r.Intn(3)], []string{"dhl", "ups"}[r.Intn(2)])
			case 1:
				line = fmt.Sprintf(`level=%s msg="payment processed" tx=%d amount=%d currency=eur`, levels[i], r.Intn(900000), r.Intn(9000))
			case 2:
				line = fmt.Sprintf(`level=%s msg="cache hit" key=user:%d ttl=%ds`, levels[i], r.Intn(90000), r.Intn(600))
			default:
				line = fmt.Sprintf(`level=%s msg="job done" queue=%s took=%dms`, levels[i], []string{"email", "export"}[r.Intn(2)], r.Intn(5000))
			}
			s.Lines = append(s.Lines, line)
			s.OffsetsMs = append(s.OffsetsMs, int64(at/time.Millisecond))
		}
		streams = append(streams, s)
	}
	return streams
}

func fetchPatternHistory(t *testing.T, base, query string, start, end time.Time) []patternHistoryEntry {
	t.Helper()
	params := url.Values{"query": {query}, "start": {strconv.FormatInt(start.UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
	req, _ := http.NewRequest(http.MethodGet, base+"/loki/api/v1/patterns?"+params.Encode(), nil)
	req.Header.Set("X-Scope-OrgID", "0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("patterns from %s: status %d: %s", base, resp.StatusCode, body)
	}
	var payload struct {
		Data []patternHistoryEntry `json:"data"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		t.Fatal(err)
	}
	sort.Slice(payload.Data, func(i, j int) bool {
		if payload.Data[i].Level != payload.Data[j].Level {
			return payload.Data[i].Level < payload.Data[j].Level
		}
		return payload.Data[i].Pattern < payload.Data[j].Pattern
	})
	return payload.Data
}

// Loki's pattern ingester keeps each cluster's samples in chunks and prunes them by age, so a 6h request over
// pods born at different times is answered with the samples of the chunks it kept. This records Loki's answer
// over the history fixture for the replay in internal/proxy, which holds the proxy's state to every sample of
// it after Loki's first step (where Loki's retention edge, set by when its ingester pruned during the push, is
// not derivable from the lines).
//
// conformance: drilldown/patterns-retention-edge, drilldown/patterns-dp-service-plain, loki_api_v1_patterns, patterns-loki-mining
func TestDrilldown_Patterns_HistoryMatchesLoki(t *testing.T) {
	if os.Getenv("LVP_RECORD_LOKI_PATTERN_HISTORY") != "1" {
		t.Skip("records Loki's answer over 6h of fixture lines; set LVP_RECORD_LOKI_PATTERN_HISTORY=1 with a proxy running -patterns-full-range=false")
	}
	waitForReady(t, lokiURL+"/ready", time.Minute)
	waitForReady(t, proxyURL+"/ready", time.Minute)
	streams := patternHistoryStreams()
	service := fmt.Sprintf("pattern-history-%d", time.Now().UnixNano())
	end := time.Now().UTC().Truncate(time.Second)
	seedPatternOracle(t, service, streams, end)
	query := fmt.Sprintf(`{service_name=%q}`, service)
	start := end.Add(-6 * time.Hour)
	var loki []patternHistoryEntry
	var now time.Time
	for deadline := time.Now().Add(120 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Second) {
		now = time.Now()
		next := fetchPatternHistory(t, lokiURL, query, start, end)
		settled := fmt.Sprint(next) == fmt.Sprint(loki) && len(next) > 0
		loki = next
		if settled {
			break
		}
	}
	proxy := fetchPatternHistory(t, proxyURL, query, start, end)
	t.Logf("Loki %d patterns, proxy %d", len(loki), len(proxy))
	if strings.TrimSpace(fmt.Sprint(loki)) == "[]" {
		t.Fatal("Loki answered no pattern")
	}
	f, err := os.Create(lokiPatternHistoryPath)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	zw := gzip.NewWriter(f)
	enc := json.NewEncoder(zw)
	if err := enc.Encode(patternHistoryAnswers{EndMs: end.UnixMilli(), NowMs: now.UnixMilli(), RangeMs: (6 * time.Hour).Milliseconds(), Streams: streams, Loki: loki}); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("recorded %s", lokiPatternHistoryPath)
}
