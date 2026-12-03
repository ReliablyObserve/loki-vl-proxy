//go:build e2e

package e2e_compat

import (
	"encoding/json"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"testing"
	"time"
)

// seriesSet is the label sets of a /series answer as a sorted list of canonical
// JSON texts: Loki lists them in no fixed order.
func seriesSet(t *testing.T, base string, params url.Values) []string {
	t.Helper()
	status, body := rejectedQueryGet(t, base, "/loki/api/v1/series", params, "0", nil)
	if status != http.StatusOK {
		t.Fatalf("%s /series %v: %d %s", base, params, status, body)
	}
	var got struct {
		Data []map[string]string `json:"data"`
	}
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatalf("%s: %v: %s", base, err, body)
	}
	out := make([]string, 0, len(got.Data))
	for _, labels := range got.Data {
		b, _ := json.Marshal(labels) // map keys are sorted
		out = append(out, string(b))
	}
	sort.Strings(out)
	return out
}

// TestCompat_SeriesUnionOfMatchSelectors pins that /series answers the union
// of every match[] (and match) selector, each label set once, as Loki does: the
// proxy read the first selector only.
// `{}` and no selector are not compared here: Loki lists the series its ingesters hold (a window wider than the
// request), the proxy those with a line in it, so the two differ on a stack that holds older data.
// conformance: semantics/series-union-of-match-selectors, loki_api_v1_series
func TestCompat_SeriesUnionOfMatchSelectors(t *testing.T) {
	end := time.Now()
	window := url.Values{
		"start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)},
		"end":   {strconv.FormatInt(end.UnixNano(), 10)},
	}
	with := func(key string, values ...string) url.Values {
		out := cloneQueryValues(window)
		out[key] = values
		return out
	}
	// Two apps the stack holds, read from Loki's own answer.
	apps := map[string]bool{}
	for _, s := range seriesSet(t, lokiURL, with("match[]", `{app=~".+"}`)) {
		var labels map[string]string
		_ = json.Unmarshal([]byte(s), &labels)
		apps[labels["app"]] = true
	}
	var names []string
	for a := range apps {
		names = append(names, a)
	}
	sort.Strings(names)
	if len(names) < 2 {
		t.Fatalf("the stack holds %d apps, want at least 2 for a union", len(names))
	}
	a, b := `{app="`+names[0]+`"}`, `{app="`+names[1]+`"}`

	cases := []struct {
		name   string
		params url.Values
		grows  bool // the union must hold more series than the first selector alone
	}{
		{"one selector", with("match[]", a), false},
		{"two disjoint", with("match[]", a, b), true},
		{"two disjoint reversed", with("match[]", b, a), true},
		{"repeated selector", with("match[]", a, a), false},
		{"overlapping selectors", with("match[]", a, `{app=~"`+names[0]+`|`+names[1]+`"}`), true},
		{"match and match[]", func() url.Values { v := with("match[]", a); v.Set("match", b); return v }(), true},
		{"regexp and equality", with("match[]", `{app=~"`+names[0]+`|`+names[1]+`"}`, a), true},
		{"selector no stream matches", with("match[]", `{app="no-such-app"}`), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			loki, proxy := seriesSet(t, lokiURL, tc.params), seriesSet(t, proxyURL, tc.params)
			if len(loki) != len(proxy) {
				t.Fatalf("Loki lists %d series, the proxy %d\nloki=%v\nproxy=%v", len(loki), len(proxy), loki, proxy)
			}
			for i := range loki {
				if loki[i] != proxy[i] {
					t.Fatalf("series differ at %d: Loki %s, proxy %s", i, loki[i], proxy[i])
				}
			}
			if tc.grows {
				if single := seriesSet(t, lokiURL, with("match[]", a)); len(loki) <= len(single) {
					t.Fatalf("the union (%d) is not larger than one selector (%d): the case proves nothing", len(loki), len(single))
				}
			}
		})
	}
}
