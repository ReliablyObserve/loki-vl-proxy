//go:build e2e

package e2e_fleet

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The delete API's token of the fleet stack (docker-compose.yml) and the tenant this test keeps its deletes on:
// a numeric tenant of its own, so the default tenant the other tests read keeps its cache identity.
const (
	fleetDeleteToken  = "e2e-delete-token"
	fleetDeleteTenant = "7"
	// The replicas' -delete-tombstone-sync-interval.
	fleetDeleteSyncInterval = 15 * time.Second
)

// TestFleet_DeleteTombstonesReachEveryReplica proves the delete tombstones across the ring (RF 1 and 2: the CI
// job runs it for both):
//
//   - the push: a delete through proxy-a is hidden from the tenant's reads on proxy-b and proxy-c at once, well
//     within the sync interval, and both log the tombstone as received from a peer;
//   - a task no replica was told of: started on VictoriaLogs directly, its rows are hidden on the three within a
//     sync interval;
//   - a replica down during the delete: proxy-c, stopped before a delete through proxy-a and started after it,
//     hides the rows as soon as it is ready (readiness waits for the startup read of the task list).
//
// VictoriaLogs processes a delete task within seconds of its start (one task at a time, polled every second;
// lib/logstorage/storage.go), so on this stack a task is gone from the list before the next sync round, and a
// read after that hides the rows because the storage no longer has them. The two last cases are therefore held
// on the read, and each replica's log says whether it held the task as a tombstone before the task ended
// (logged, not required); the tombstone paths of the sync and of the startup read against a task still running
// are held by the unit tests with a VictoriaLogs double (TestDeleteTombstoneSyncFollowsVictoriaLogs).
//
// conformance: semantics/delete-hides-rows-at-once
func TestFleet_DeleteTombstonesReachEveryReplica(t *testing.T) {
	for _, r := range fleetReplicas() {
		waitProxyReady(t, r.addr)
	}
	now := time.Now().UTC().Truncate(time.Second)
	app := fmt.Sprintf("delete-fleet-%d", now.UnixNano())
	lines := []string{
		`level=error msg="payment failed" marker=drop`,
		`level=info msg="request served"`,
		`level=warn msg="retry scheduled" marker=drop`,
		`level=info msg="request served"`,
		`level=error msg="upstream timeout" marker=late`,
		`level=info msg="request served" marker=restart`,
	}
	first := now.Add(-10 * time.Minute)
	var rows []string
	for i, l := range lines {
		rows = append(rows, fmt.Sprintf(`{"_time":%q,"_msg":%q,"app":%q}`, first.Add(time.Duration(i)*time.Second).Format(time.RFC3339Nano), l, app))
	}
	vlHeaders := map[string]string{"AccountID": fleetDeleteTenant, "ProjectID": "0"}
	fleetRequest(t, http.MethodPost, fleetVLURL+"/insert/jsonline?_stream_fields=app", strings.Join(rows, "\n"), vlHeaders, http.StatusOK)
	fleetRequest(t, http.MethodPost, fleetVLURL+"/internal/force_flush", "", nil, http.StatusOK)

	headers := map[string]string{"X-Scope-OrgID": fleetDeleteTenant}
	sel := fmt.Sprintf(`{app=%q}`, app)
	ns := func(ts time.Time) string { return strconv.FormatInt(ts.UnixNano(), 10) }
	windowStart := now.Add(-15 * time.Minute)
	readQuery := url.Values{"query": {sel}, "start": {ns(windowStart)}, "end": {ns(now)}, "limit": {"100"}}
	// readLines is the lines of the tenant's query_range on a replica, in time order.
	readLines := func(addr string) []string {
		body := fleetRequest(t, http.MethodGet, addr+"/loki/api/v1/query_range?"+readQuery.Encode(), "", headers, http.StatusOK)
		var out []string
		var payload struct {
			Data struct {
				Result []struct {
					Values [][]string `json:"values"`
				} `json:"result"`
			} `json:"data"`
		}
		if err := json.Unmarshal([]byte(body), &payload); err != nil {
			t.Fatalf("%s query_range: %v\n%.300s", addr, err, body)
		}
		for _, s := range payload.Data.Result {
			for _, v := range s.Values {
				if len(v) == 2 {
					out = append(out, v[0]+" "+v[1])
				}
			}
		}
		sort.Strings(out)
		return out
	}
	has := func(rows []string, marker string) bool {
		for _, r := range rows {
			if strings.Contains(r, "marker="+marker) {
				return true
			}
		}
		return false
	}
	// waitHidden polls a replica until no line carries marker, or fails after timeout.
	waitHidden := func(r replica, marker string, timeout time.Duration) time.Duration {
		began := time.Now()
		for {
			if rows := readLines(r.addr); !has(rows, marker) {
				return time.Since(began)
			}
			if time.Since(began) > timeout {
				t.Fatalf("%s still answers the %s lines %s after the delete:\n%s", r.name, marker, time.Since(began).Round(time.Second), strings.Join(readLines(r.addr), "\n"))
			}
			time.Sleep(300 * time.Millisecond)
		}
	}
	// Every replica holds the six lines.
	deadline := time.Now().Add(90 * time.Second)
	for _, r := range fleetReplicas() {
		for len(readLines(r.addr)) != len(lines) {
			if time.Now().After(deadline) {
				t.Fatalf("%s never answered the %d lines of %s: %v", r.name, len(lines), sel, readLines(r.addr))
			}
			time.Sleep(time.Second)
		}
	}
	deleteThrough := func(r replica, query string) {
		params := url.Values{"query": {query}, "start": {strconv.FormatInt(windowStart.Unix(), 10)}, "end": {strconv.FormatInt(now.Add(-time.Minute).Unix(), 10)}}
		h := map[string]string{"X-Scope-OrgID": fleetDeleteTenant, "X-Delete-Token": fleetDeleteToken}
		fleetRequest(t, http.MethodPost, r.addr+"/loki/api/v1/delete?"+params.Encode(), "", h, http.StatusNoContent)
	}
	logsSince := func(r replica, since time.Time, text string) int {
		out := fleetComposeOutput(t, "logs", "--no-color", "--since", since.UTC().Format(time.RFC3339), r.name)
		return strings.Count(out, text)
	}

	// 1. The push: a delete through proxy-a, read on proxy-b and proxy-c at once.
	t.Run("push_reaches_every_replica", func(t *testing.T) {
		began := time.Now()
		deleteThrough(fleetReplica(0), sel+` |= "drop"`)
		for _, r := range fleetReplicas() {
			took := waitHidden(r, "drop", 10*time.Second)
			if took > fleetDeleteSyncInterval/2 {
				t.Errorf("%s hid the rows only %s after the delete: not the push", r.name, took.Round(time.Millisecond))
			}
			t.Logf("%s hid the deleted rows %s after the delete", r.name, time.Since(began).Round(time.Millisecond))
		}
		for _, r := range fleetReplicas()[1:] {
			if n := logsSince(r, began.Add(-2*time.Second), "DELETE tombstone from peer"); n == 0 {
				t.Errorf("%s logged no tombstone received from a peer", r.name)
			}
		}
	})

	// 2. A task started on VictoriaLogs directly, which no replica was told of.
	t.Run("direct_task_hidden_on_every_replica", func(t *testing.T) {
		began := time.Now()
		filter := fmt.Sprintf(`_time:[%s, %s] %s "timeout"`, windowStart.Format(time.RFC3339), now.Format(time.RFC3339), sel)
		body := fleetRequest(t, http.MethodPost, fleetVLURL+"/delete/run_task?"+url.Values{"filter": {filter}}.Encode(), "", vlHeaders, http.StatusOK)
		t.Logf("VictoriaLogs task: %s", strings.TrimSpace(body))
		for _, r := range fleetReplicas() {
			took := waitHidden(r, "late", fleetDeleteSyncInterval+20*time.Second)
			t.Logf("%s hid the rows of the direct task %s after it started", r.name, took.Round(time.Millisecond))
		}
		synced := 0
		for _, r := range fleetReplicas() {
			if logsSince(r, began.Add(-2*time.Second), "DELETE tombstone from VictoriaLogs' task list") > 0 {
				synced++
			}
		}
		t.Logf("%d of 3 replicas held the direct task as a tombstone before it ended (the rest read the rows after the storage had removed them)", synced)
	})

	// 3. A replica down during the delete: proxy-c stopped, a delete through proxy-a, proxy-c started.
	t.Run("replica_down_during_the_delete_hides_the_rows_when_back", func(t *testing.T) {
		began := time.Now()
		fleetCompose(t, "stop", fleetServices[2])
		waitContainerStatus(t, fleetServices[2], "exited")
		deleteThrough(fleetReplica(0), sel+` |= "restart"`)
		for _, r := range fleetReplicas()[:2] {
			waitHidden(r, "restart", 10*time.Second)
		}
		fleetCompose(t, "start", fleetServices[2])
		waitProxyReady(t, proxyAddrs[2])
		took := waitHidden(fleetReplica(2), "restart", 10*time.Second)
		t.Logf("proxy-c, back after the delete, hid the rows %s after ready; task-list tombstones it logged since: %d", took.Round(time.Millisecond),
			logsSince(fleetReplica(2), began, "DELETE tombstone from VictoriaLogs' task list"))
	})
}

// fleetRequest sends one request and returns the body, failing the test on another status than want.
func fleetRequest(t *testing.T, method, rawURL, body string, headers map[string]string, want int) string {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, rawURL, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/stream+json")
	}
	resp, err := (&http.Client{Timeout: 30 * time.Second}).Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, rawURL, err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != want {
		t.Fatalf("%s %s: HTTP %d, want %d\n%.500s", method, rawURL, resp.StatusCode, want, b)
	}
	return string(b)
}
