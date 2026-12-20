//go:build e2e

package e2e_compat

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"testing"
	"time"
)

// conformance: semantics/label-browser-cold-first-listing, loki_api_v1_label_name_values
func TestCompat_ExactLabelValuesLikeLoki(t *testing.T) {
	id := strconv.FormatInt(time.Now().UnixNano(), 36)
	app := "exact-app-" + id
	env := "exact-env-" + id
	pushLabelFixture(t, app, []map[string]string{{"env": env}, {"env": env + "-other"}}, []string{"first", "second"})
	end := time.Now().Truncate(time.Second)
	for _, tc := range []struct {
		name, selector string
		values         []string
	}{
		{"env", fmt.Sprintf(`{env=%q}`, env), []string{env}},
		{"app", fmt.Sprintf(`{app=%q}`, app), []string{app}},
		{"env", fmt.Sprintf(`{env=%q}`, env+"-absent"), nil},
		{"env", fmt.Sprintf(`{app=%q}`, app), []string{env, env + "-other"}},
	} {
		path := "/loki/api/v1/label/" + tc.name + "/values"
		for _, window := range []time.Duration{time.Hour, 6 * time.Hour} {
			for _, shift := range []time.Duration{0, 0, time.Minute} {
				at := end.Add(-shift)
				params := url.Values{"query": {tc.selector}, "start": {strconv.FormatInt(at.Add(-window).UnixNano(), 10)}, "end": {strconv.FormatInt(at.UnixNano(), 10)}}
				fetch := func(base string) map[string]any {
					t.Helper()
					code, body := rejectedQueryGet(t, base, path, params, "0", nil)
					var result map[string]any
					if code != http.StatusOK || json.Unmarshal(body, &result) != nil || result["status"] != "success" {
						t.Fatalf("%s%s %s: %d %s", base, path, tc.selector, code, body)
					}
					return result
				}
				want := fetch(lokiURL)
				data, _ := json.Marshal(want["data"])
				expected, _ := json.Marshal(tc.values)
				if string(data) != string(expected) {
					t.Fatalf("Loki %s %s: got %s, expected %s", path, tc.selector, data, expected)
				}
				for profile, base := range lokiProfileProxies() {
					if got := fetch(base); !reflect.DeepEqual(got, want) {
						t.Errorf("%s %s %s window %s shift %s: got %v, Loki %v", profile, path, tc.selector, window, shift, got, want)
					}
				}
			}
		}
	}
}
