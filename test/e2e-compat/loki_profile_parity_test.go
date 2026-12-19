//go:build e2e

package e2e_compat

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Proxies in the Loki-compatible profile the suites compare with Loki: the
// parity proxy and the two Grafana-facing ones (Explore and the Logs
// Drilldown default datasource).
func lokiProfileProxies() map[string]string {
	return map[string]string{
		"parity":            proxyURL,
		"grafana-explore":   proxyUnderscoreURL,
		"grafana-drilldown": patternsAutodetectProxyURL,
	}
}

// A dotted name anywhere in LogQL is Loki's 400 parse error, with the dot's
// column and the expected-token list of that parser state. Every
// Loki-compatible proxy must answer the same bytes, on every endpoint that
// parses LogQL; the OTel hybrid proxy keeps its documented extension and
// runs the query.
//
// conformance: profiles/dotted-name-parse-error, profiles/dotted-names-accepted-outside-loki-profile
func TestCompat_DottedNameParseErrorsMatchLoki(t *testing.T) {
	ensureDataIngested(t)
	end := time.Now()
	start := end.Add(-time.Hour)
	window := func(params url.Values) url.Values {
		out := cloneQueryValues(params)
		out.Set("start", strconv.FormatInt(start.UnixNano(), 10))
		out.Set("end", strconv.FormatInt(end.UnixNano(), 10))
		return out
	}
	for name, base := range map[string]string{"loki": lokiURL, "proxy": proxyURL} {
		status, body := rejectedQueryGet(t, base, "/loki/api/v1/labels", window(url.Values{"query": {`{app=~".+"}`}}), "0", nil)
		var labels struct {
			Data []string `json:"data"`
		}
		if status != http.StatusOK || json.Unmarshal(body, &labels) != nil || len(labels.Data) == 0 {
			t.Fatalf("%s is not serving data for a valid labels query: %d %s", name, status, body)
		}
	}

	owner := "{env=\"production\"} | json | pipeline=`metrics/prometheus` | k8s.namespace.name=`monitoring`"
	cases := []struct {
		name   string
		path   string
		params url.Values
	}{
		{"owner_label_filter", "/loki/api/v1/query_range", url.Values{"query": {owner}, "limit": {"10"}}},
		{"owner_log_volume", "/loki/api/v1/query_range", url.Values{"query": {`sum by (level) (count_over_time(` + owner + ` [1m]))`}, "step": {"60"}}},
		{"label_filter_after_selector", "/loki/api/v1/query_range", url.Values{"query": {`{app=~".+"} | k8s.pod.name="x"`}, "limit": {"10"}}},
		{"stream_matcher", "/loki/api/v1/query_range", url.Values{"query": {`{service.name="api"}`}, "limit": {"10"}}},
		{"by_list", "/loki/api/v1/query", url.Values{"query": {`sum by (k8s.namespace.name) (count_over_time({app=~".+"}[5m]))`}}},
		{"without_list", "/loki/api/v1/query", url.Values{"query": {`sum without (k8s.namespace.name) (count_over_time({app=~".+"}[5m]))`}}},
		{"on_list", "/loki/api/v1/query", url.Values{"query": {`sum by (app) (count_over_time({app=~".+"}[5m])) / on (a.b) sum by (app) (count_over_time({app=~".+"}[5m]))`}}},
		{"keep", "/loki/api/v1/query_range", url.Values{"query": {`{app=~".+"} | keep k8s.pod.name`}, "limit": {"10"}}},
		{"drop_matcher", "/loki/api/v1/query_range", url.Values{"query": {`{app=~".+"} | drop k8s.pod.name="x"`}, "limit": {"10"}}},
		{"label_format_destination", "/loki/api/v1/query_range", url.Values{"query": {`{app=~".+"} | label_format k8s.x=app`}, "limit": {"10"}}},
		{"json_parameter", "/loki/api/v1/query_range", url.Values{"query": {`{app=~".+"} | json k8s.pod.name`}, "limit": {"10"}}},
		{"unwrap", "/loki/api/v1/query", url.Values{"query": {`sum(sum_over_time({app=~".+"} | json | unwrap http.latency [5m]))`}}},
		{"unwrap_conversion", "/loki/api/v1/query", url.Values{"query": {`sum(sum_over_time({app=~".+"} | json | unwrap duration(http.latency) [5m]))`}}},
		{"name_then_number", "/loki/api/v1/query_range", url.Values{"query": {`{app=~".+"} | http.2xx="1"`}, "limit": {"10"}}},
		{"multiline", "/loki/api/v1/query_range", url.Values{"query": {"{app=~\".+\"}\n| json\n|   k8s.pod.name=\"x\""}, "limit": {"10"}}},
		{"labels_selector", "/loki/api/v1/labels", url.Values{"query": {`{k8s.namespace.name="monitoring"}`}}},
		{"label_values_selector", "/loki/api/v1/label/app/values", url.Values{"query": {`{k8s.namespace.name="monitoring"}`}}},
		{"series_match", "/loki/api/v1/series", url.Values{"match[]": {`{k8s.namespace.name="monitoring"}`}}},
		{"index_volume", "/loki/api/v1/index/volume", url.Values{"query": {`{k8s.namespace.name="monitoring"}`}}},
		{"detected_fields", "/loki/api/v1/detected_fields", url.Values{"query": {`{app=~".+"} | k8s.pod.name="x"`}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lokiStatus, lokiBody := rejectedQueryGet(t, lokiURL, tc.path, window(tc.params), "0", nil)
			lokiMsg := strings.TrimSpace(string(lokiBody))
			if lokiStatus != http.StatusBadRequest || !strings.HasPrefix(lokiMsg, "parse error at line ") {
				t.Fatalf("Loki fixture drifted: want a 400 parse error, got %d %s", lokiStatus, lokiBody)
			}
			for name, base := range lokiProfileProxies() {
				status, body := rejectedQueryGet(t, base, tc.path, window(tc.params), "0", nil)
				if status != http.StatusBadRequest || string(body) != lokiMsg {
					t.Errorf("%s proxy: %d %s, want 400 with Loki's text %q", name, status, body, lokiMsg)
				}
			}
		})
	}

	// The OTel hybrid profile exposes dotted field names, so it runs the
	// dotted spelling of a filter (a documented, profile-scoped extension).
	status, body := rejectedQueryGet(t, proxyOTelHybridURL, "/loki/api/v1/query_range",
		window(url.Values{"query": {`{app=~".+"} | k8s.pod.name="x"`}, "limit": {"10"}}), "0", nil)
	if status != http.StatusOK {
		t.Fatalf("OTel hybrid proxy rejected a dotted label filter: %d %s", status, body)
	}
}

// nearNowListingMaxStaleness is the stack proxies' -recent-tail-refresh-max-staleness (the flag's default; the
// compose file does not set it): the longest a cached label listing ending near now is served before a request
// reads it again.
const nearNowListingMaxStaleness = 2 * time.Second

// Loki reads only start, end and query on the label endpoints, so limit,
// offset and search change nothing there. The Grafana-facing
// Loki-compatible proxies (no -label-values-indexed-cache opt-in) must
// ignore them the same way.
//
// conformance: profiles/label-browse-params-ignored
func TestCompat_LabelBrowseParamsIgnoredLikeLoki(t *testing.T) {
	ensureDataIngested(t)
	end := time.Now()
	window := url.Values{
		"start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)},
		"end":   {strconv.FormatInt(end.UnixNano(), 10)},
	}
	get := func(base, path string, extra url.Values) []string {
		params := cloneQueryValues(window)
		for k, v := range extra {
			params[k] = v
		}
		status, body := rejectedQueryGet(t, base, path, params, "0", nil)
		var resp struct {
			Data []string `json:"data"`
		}
		if status != http.StatusOK || json.Unmarshal(body, &resp) != nil {
			t.Fatalf("GET %s%s?%s: %d %s", base, path, params.Encode(), status, body)
		}
		sort.Strings(resp.Data)
		return resp.Data
	}
	browse := url.Values{"limit": {"1"}, "offset": {"1"}, "search": {"zzz-no-match"}}
	for _, target := range []struct{ name, base string }{
		{"loki", lokiURL},
		{"grafana-explore", proxyUnderscoreURL},
		{"grafana-drilldown", patternsAutodetectProxyURL},
	} {
		for _, path := range []string{"/loki/api/v1/labels", "/loki/api/v1/label/app/values"} {
			// The window ends now, so a row an earlier test wrote can become visible between two reads: the browse
			// answer is held to the plain answer read before and after it, and only when those two agree (the data
			// did not move in between); a window whose data keeps moving is retried, never passed.
			//
			// The proxies key their response cache on the whole query string, so the browse read and the plain
			// reads use two entries: the plain reads can both be served a listing stored a moment ago while the
			// browse read goes to VictoriaLogs and already holds a newer row's label (41 entries vs 39 in CI). A
			// near-now listing is reused for at most -recent-tail-refresh-max-staleness, so a difference is read
			// again once both entries are older than that. Parameters the handler honoured would give the same
			// difference on every read: the test fails unless one stable read agrees.
			stable, agreed := false, false
			var differences []string
			for attempt := 0; attempt < 5 && !agreed; attempt++ {
				plain := get(target.base, path, nil)
				if len(plain) < 2 {
					t.Fatalf("%s %s: need at least two entries to prove limit/offset are ignored, got %v", target.name, path, plain)
				}
				withBrowse := get(target.base, path, browse)
				if after := get(target.base, path, nil); fmt.Sprint(after) != fmt.Sprint(plain) {
					time.Sleep(time.Second)
					continue
				}
				stable = true
				if fmt.Sprint(withBrowse) == fmt.Sprint(plain) {
					agreed = true
					continue
				}
				differences = append(differences, fmt.Sprintf("%d entries vs %d without", len(withBrowse), len(plain)))
				time.Sleep(nearNowListingMaxStaleness + time.Second)
			}
			if !stable {
				t.Fatalf("%s %s: the plain answer changed between every pair of reads over 5 tries", target.name, path)
			}
			if !agreed {
				t.Errorf("%s %s: limit/offset/search changed the answer on every stable read: %s", target.name, path, strings.Join(differences, "; "))
			}
		}
	}
}

// conformance: semantics/error-request-validation-parity
func TestCompat_ReversedLabelBoundsLikeLoki(t *testing.T) {
	end := time.Now().Add(-time.Minute).UnixNano()
	for _, path := range []string{"/loki/api/v1/labels", "/loki/api/v1/label", "/loki/api/v1/label/app/values"} {
		for _, selector := range []string{`{app="test"}`, "{"} {
			params := url.Values{
				"query": {selector},
				"start": {strconv.FormatInt(end+1, 10)},
				"end":   {strconv.FormatInt(end, 10)},
			}
			for _, method := range []string{http.MethodGet, http.MethodPost} {
				fetch := func(base string) (int, []byte) {
					if method == http.MethodGet {
						return rejectedQueryGet(t, base, path, params, "0", nil)
					}
					return hardeningRequest(t, method, base+path, params.Encode(), map[string]string{
						"Content-Type":  "application/x-www-form-urlencoded",
						"X-Scope-OrgID": "0",
					})
				}
				code, body := fetch(lokiURL)
				if code != http.StatusBadRequest || !bytes.Contains(body, []byte("max_query_lookback")) {
					t.Fatalf("Loki %s %s selector %q: expected lookback rejection, got %d %q", method, path, selector, code, body)
				}
				for profile, base := range lokiProfileProxies() {
					got, reply := fetch(base)
					if got != code || !bytes.Equal(reply, body) {
						t.Errorf("%s %s %s selector %q: got %d %q, Loki %d %q", profile, method, path, selector, got, reply, code, body)
					}
				}
			}
		}
	}
}
