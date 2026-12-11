//go:build e2e

package e2e_compat

import (
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The two other nodes of the main proxy's peer ring (docker-compose.yml: loki-vl-proxy-peer-a, -peer-b).
var (
	peerAProxyURL  = envOr("PEER_A_PROXY_URL", "http://localhost:13150")
	peerBProxyURL  = envOr("PEER_B_PROXY_URL", "http://localhost:13151")
	deleteAPIToken = envOr("DELETE_API_TOKEN", "e2e-delete-token")
)

// TestCompat_DeleteHidesRowsAtOnceLikeLoki deletes the same lines through the proxy and through Loki on the same
// data (the delete group: its own stack, as Loki's hide is waited for) and holds the proxy to Loki:
//
//   - the proxy hides the rows of the delete request at once, on every node of its peer ring (the delete was
//     sent to one node; the two others carry the tombstone from the push), from query_range and from the
//     instant metric query;
//   - Loki hides them between at once and its querier's next delete-request cache refresh (five minutes,
//     pkg/compactor/deletion/delete_requests_client.go); once it has, both answers are equal: the same lines at
//     the same times, the same count, and detected_fields no longer lists the field only the deleted lines had;
//   - index stats, index volume and detected labels keep counting the rows on both sides, as Loki answers those
//     routes without its delete requests (the querier loads them for SelectLogs and SelectSamples only).
//
// conformance: semantics/delete-hides-rows-at-once, semantics/delete-api-via-victorialogs, loki_api_v1_query_range, loki_api_v1_query, loki_api_v1_index_stats, loki_api_v1_index_volume
func TestCompat_DeleteHidesRowsAtOnceLikeLoki(t *testing.T) {
	nodes := []struct{ name, url string }{{"proxy", proxyURL}, {"peer-a", peerAProxyURL}, {"peer-b", peerBProxyURL}}
	for _, n := range nodes {
		waitForReady(t, n.url+"/ready", 60*time.Second)
	}
	now := time.Now().UTC().Truncate(time.Second)
	app := fmt.Sprintf("delete-e2e-%d", now.UnixNano())
	// Two of the six lines carry the word the delete selects and the only occurrences of the field "marker".
	lines := []string{
		`level=error msg="payment failed" marker=drop`,
		`level=info msg="request served"`,
		`level=warn msg="retry scheduled" marker=drop`,
		`level=info msg="request served"`,
		`level=error msg="upstream timeout"`,
		`level=info msg="request served"`,
	}
	first := now.Add(-10 * time.Minute)
	pushStream(t, first, streamDef{Labels: map[string]string{"app": app}, Lines: lines, Interval: time.Second})
	forceVLFlush(t)

	headers := map[string]string{"X-Scope-OrgID": "0"}
	sel := fmt.Sprintf(`{app=%q}`, app)
	ns := func(ts time.Time) string { return strconv.FormatInt(ts.UnixNano(), 10) }
	windowStart, windowEnd := now.Add(-15*time.Minute), now
	rangeQuery := url.Values{"query": {sel}, "start": {ns(windowStart)}, "end": {ns(windowEnd)}, "limit": {"100"}, "direction": {"forward"}}
	// readLines is the "<unix ns> <line>" rows of a query_range, in time order.
	readLines := func(base string) []string {
		status, body, payload := doJSONGET(t, base+"/loki/api/v1/query_range?"+rangeQuery.Encode(), headers)
		if status != http.StatusOK {
			t.Fatalf("%s query_range: HTTP %d %.300s", base, status, body)
		}
		var out []string
		for _, item := range extractArray(extractMap(payload, "data"), "result") {
			stream, _ := item.(map[string]interface{})
			for _, v := range extractArray(stream, "values") {
				pair, _ := v.([]interface{})
				if len(pair) == 2 {
					out = append(out, fmt.Sprint(pair[0])+" "+fmt.Sprint(pair[1]))
				}
			}
		}
		sort.Strings(out)
		return out
	}
	countQuery := url.Values{"query": {fmt.Sprintf(`sum(count_over_time(%s[15m]))`, sel)}, "time": {ns(now)}}
	instantCount := func(base string) float64 {
		status, body, payload := doJSONGET(t, base+"/loki/api/v1/query?"+countQuery.Encode(), headers)
		if status != http.StatusOK {
			t.Fatalf("%s query: HTTP %d %.300s", base, status, body)
		}
		samples := unpackSamples(payload)
		if len(samples) != 1 {
			t.Fatalf("%s query: %d samples, want 1: %.300s", base, len(samples), body)
		}
		for _, v := range samples {
			return v
		}
		return 0
	}
	unfiltered := url.Values{"query": {sel}, "start": {ns(windowStart)}, "end": {ns(windowEnd)}}
	indexStatsEntries := func(base string) float64 {
		status, body, payload := doJSONGET(t, base+"/loki/api/v1/index/stats?"+unfiltered.Encode(), headers)
		if status != http.StatusOK {
			t.Fatalf("%s index/stats: HTTP %d %.300s", base, status, body)
		}
		entries, _ := strconv.ParseFloat(fmt.Sprint(payload["entries"]), 64)
		return entries
	}
	volume := func(base string) string {
		status, body, payload := doJSONGET(t, base+"/loki/api/v1/index/volume?"+unfiltered.Encode(), headers)
		if status != http.StatusOK {
			t.Fatalf("%s index/volume: HTTP %d %.300s", base, status, body)
		}
		var out []string
		for k, v := range unpackSamples(payload) {
			out = append(out, strings.SplitN(k, " @", 2)[0]+"="+strconv.FormatFloat(v, 'f', -1, 64))
		}
		sort.Strings(out)
		return strings.Join(out, ",")
	}
	detectedLabels := func(base string) string {
		status, body, payload := doJSONGET(t, base+"/loki/api/v1/detected_labels?"+unfiltered.Encode(), headers)
		if status != http.StatusOK {
			t.Fatalf("%s detected_labels: HTTP %d %.300s", base, status, body)
		}
		var out []string
		for _, item := range extractArray(payload, "detectedLabels") {
			l, _ := item.(map[string]interface{})
			out = append(out, fmt.Sprint(l["label"])+"="+fmt.Sprint(l["cardinality"]))
		}
		sort.Strings(out)
		return strings.Join(out, ",")
	}
	detectedFieldNames := func(base string) map[string]bool {
		status, body, payload := doJSONGET(t, base+"/loki/api/v1/detected_fields?"+unfiltered.Encode(), headers)
		if status != http.StatusOK {
			t.Fatalf("%s detected_fields: HTTP %d %.300s", base, status, body)
		}
		out := map[string]bool{}
		for _, item := range extractArray(payload, "fields") {
			f, _ := item.(map[string]interface{})
			out[fmt.Sprint(f["label"])] = true
		}
		return out
	}

	// vlLiveRows is how many lines of the stream VictoriaLogs itself holds, read without any extra filter: what the
	// routes the proxy answers without the tombstones count. A delete task on a stream this small ends within
	// seconds, after which the storage no longer has the lines (Loki's compactor rewrites its chunks a day later).
	// Counted by non-empty _msg: when the deleted row is the first of its block, VictoriaLogs keeps an empty row
	// with its timestamp so the stream's blocks stay sorted by first timestamp (lib/logstorage/rows.go,
	// skipRowsByDropFilter, VictoriaLogs issue 825; v1.49.0 and v1.54.0 alike); line reads skip it, stats count() does not.
	vlLiveRows := func() float64 {
		params := url.Values{"query": {sel + " | stats count(_msg) n"}, "start": {ns(windowStart)}, "end": {ns(windowEnd)}}
		status, body, payload := doJSONGET(t, vlURL+"/select/logsql/stats_query?"+params.Encode(), nil)
		if status != http.StatusOK {
			t.Fatalf("VictoriaLogs stats_query: HTTP %d %.300s", status, body)
		}
		for _, v := range unpackSamples(payload) {
			return v
		}
		return 0
	}

	// Both sides hold the six lines.
	deadline := time.Now().Add(180 * time.Second)
	for _, base := range []string{lokiURL, proxyURL} {
		for len(readLines(base)) != len(lines) {
			if time.Now().After(deadline) {
				t.Fatalf("%s never answered the %d lines of %s: %v", base, len(lines), sel, readLines(base))
			}
			time.Sleep(2 * time.Second)
		}
	}
	// What the unfiltered routes and detected_fields say before the delete.
	type side struct {
		entries float64
		volume  string
		labels  string
		fields  map[string]bool
	}
	before := map[string]side{}
	for _, base := range []string{lokiURL, proxyURL} {
		before[base] = side{indexStatsEntries(base), volume(base), detectedLabels(base), detectedFieldNames(base)}
		if !before[base].fields["marker"] {
			t.Fatalf("%s detected_fields before the delete lists no marker field: %v", base, before[base].fields)
		}
	}
	// The proxy counts the rows; Loki's index stats and volume count flushed chunks, so a stream pushed a moment
	// ago may still count 0 there (its values are held to not shrink with the delete below).
	if before[proxyURL].entries != float64(len(lines)) {
		t.Fatalf("proxy index/stats entries before the delete %v, want %d", before[proxyURL].entries, len(lines))
	}

	// The delete: the lines with "drop", through the proxy's first node and through Loki, over the same range.
	deleteParams := url.Values{"query": {sel + ` |= "drop"`},
		"start": {strconv.FormatInt(windowStart.Unix(), 10)}, "end": {strconv.FormatInt(now.Add(-time.Minute).Unix(), 10)}}
	deleteThrough := func(base string, extra map[string]string) {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, base+"/loki/api/v1/delete?"+deleteParams.Encode(), nil)
		if err != nil {
			t.Fatal(err)
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		for k, v := range extra {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("POST %s/loki/api/v1/delete: %v", base, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusNoContent {
			t.Fatalf("POST %s/loki/api/v1/delete: HTTP %d, want 204", base, resp.StatusCode)
		}
	}
	deleteThrough(proxyURL, map[string]string{"X-Delete-Token": deleteAPIToken})
	deleted := time.Now()
	deleteThrough(lokiURL, nil)

	// At once: every node of the ring answers without the two lines.
	kept := func(rows []string) (remaining int, dropped int) {
		for _, r := range rows {
			if strings.Contains(r, "marker=drop") {
				dropped++
			}
		}
		return len(rows), dropped
	}
	for _, n := range nodes {
		rows := readLines(n.url)
		if remaining, dropped := kept(rows); remaining != len(lines)-2 || dropped != 0 {
			t.Errorf("%s %s after the delete: %d lines, %d of them deleted ones, want %d and 0\n%s", n.name, time.Since(deleted).Round(time.Millisecond), remaining, dropped, len(lines)-2, strings.Join(rows, "\n"))
		}
		if c := instantCount(n.url); c != float64(len(lines)-2) {
			t.Errorf("%s instant count after the delete %v, want %d", n.name, c, len(lines)-2)
		}
	}
	lokiAtOnce, _ := kept(readLines(lokiURL))
	t.Logf("proxy ring hid the rows within %s of the delete; Loki answered %d lines at once", time.Since(deleted).Round(time.Millisecond), lokiAtOnce)
	// The routes without the tombstones count what VictoriaLogs holds at that moment: the six rows while the task
	// runs, fewer once it has removed them; never the tombstone's four while the storage still has six.
	if live, entries := vlLiveRows(), indexStatsEntries(proxyURL); entries != live {
		t.Errorf("proxy index/stats entries at once %v, VictoriaLogs holds %v rows (the route carries no tombstone)", entries, live)
	} else {
		t.Logf("at once: VictoriaLogs holds %v rows, proxy index/stats counts %v", live, entries)
	}

	// Loki: at its querier's next refresh of the delete requests, within five minutes.
	lokiDeadline := deleted.Add(6 * time.Minute)
	var lokiRows []string
	for {
		lokiRows = readLines(lokiURL)
		if remaining, dropped := kept(lokiRows); remaining == len(lines)-2 && dropped == 0 {
			break
		}
		if time.Now().After(lokiDeadline) {
			t.Fatalf("Loki still answers the deleted lines %s after the delete:\n%s", time.Since(deleted).Round(time.Second), strings.Join(lokiRows, "\n"))
		}
		time.Sleep(5 * time.Second)
	}
	t.Logf("Loki hid the rows %s after the delete", time.Since(deleted).Round(time.Second))

	// Equal answers once Loki hides them.
	lokiCount := instantCount(lokiURL)
	for _, n := range nodes {
		if rows := readLines(n.url); strings.Join(rows, "\n") != strings.Join(lokiRows, "\n") {
			t.Errorf("%s query_range differs from Loki's after the delete\nproxy:\n%s\nloki:\n%s", n.name, strings.Join(rows, "\n"), strings.Join(lokiRows, "\n"))
		}
		if c := instantCount(n.url); c != lokiCount {
			t.Errorf("%s instant count %v, Loki %v", n.name, c, lokiCount)
		}
	}
	lokiFields, proxyFields := detectedFieldNames(lokiURL), detectedFieldNames(proxyURL)
	if lokiFields["marker"] || proxyFields["marker"] {
		t.Errorf("detected_fields after the delete still lists the deleted lines' field: loki %v, proxy %v", lokiFields["marker"], proxyFields["marker"])
	}

	// The routes Loki answers without its delete requests: on the proxy they count what VictoriaLogs holds (its
	// task has removed the rows by now), on Loki they are not smaller than before the delete (its compactor
	// rewrites the chunks after the cancellation period; a flush in between can only raise its chunk-based counts).
	after := side{indexStatsEntries(proxyURL), volume(proxyURL), detectedLabels(proxyURL), nil}
	if live := vlLiveRows(); after.entries != live {
		t.Errorf("proxy index/stats entries after the delete %v, VictoriaLogs holds %v rows", after.entries, live)
	}
	if after.labels != before[proxyURL].labels {
		t.Errorf("proxy detected_labels moved with the delete: %s, before %s", after.labels, before[proxyURL].labels)
	}
	lokiAfter := side{indexStatsEntries(lokiURL), volume(lokiURL), detectedLabels(lokiURL), nil}
	if lokiAfter.entries < before[lokiURL].entries {
		t.Errorf("Loki index/stats entries shrank with the delete: %v, before %v", lokiAfter.entries, before[lokiURL].entries)
	}
	if lokiAfter.labels != before[lokiURL].labels {
		t.Errorf("Loki detected_labels moved with the delete: %s, before %s", lokiAfter.labels, before[lokiURL].labels)
	}
	t.Logf("unfiltered routes after the delete: proxy entries %v (before %v) volume %s (before %s) labels %s; Loki entries %v (before %v) volume %s (before %s) labels %s",
		after.entries, before[proxyURL].entries, after.volume, before[proxyURL].volume, after.labels, lokiAfter.entries, before[lokiURL].entries, lokiAfter.volume, before[lokiURL].volume, lokiAfter.labels)
}
