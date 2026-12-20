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

// conformance: semantics/label-browser-cold-first-listing, loki_api_v1_label_name_values
func TestCompat_ExactLabelValuesIgnoreShadowingMetadata(t *testing.T) {
	id := strconv.FormatInt(time.Now().UnixNano(), 36)
	app := "svc0" + id
	end := time.Now().Truncate(time.Hour).Add(-10 * time.Minute)
	var streams []any
	var pods []string
	for i := 0; i < 120; i++ {
		name := "svc" + strconv.Itoa(i%4) + id
		pod := fmt.Sprintf("p%03d", i)
		if name == app {
			pods = append(pods, pod)
		}
		labels := map[string]string{"app": name, "pod": pod, "env": []string{"prod", "dev", "test"}[i%3], "service_name": name}
		var rows [][]any
		for _, offset := range []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute} {
			row := []any{strconv.FormatInt(end.Add(-offset).UnixNano(), 10), "probe"}
			if i%4 == 1 {
				row = append(row, map[string]string{"app": app})
			}
			rows = append(rows, row)
		}
		streams = append(streams, map[string]any{"stream": labels, "values": rows})
	}
	body := dlJSON(map[string]any{"streams": streams})
	for _, target := range []string{lokiURL + "/loki/api/v1/push", vlURL + "/insert/loki/api/v1/push?disable_message_parsing=1"} {
		code, reply := hardeningRequest(t, http.MethodPost, target, string(body), map[string]string{"Content-Type": "application/json"})
		if code/100 != 2 {
			t.Fatalf("push %s: %d %s", target, code, reply)
		}
	}
	forceVLFlush(t)
	for _, window := range []time.Duration{time.Hour, 6 * time.Hour} {
		for _, tc := range []struct {
			field string
			want  []string
		}{{"app", []string{app}}, {"pod", pods}, {"env", []string{"dev", "prod", "test"}}, {"service_name", []string{app}}} {
			path := "/loki/api/v1/label/" + tc.field + "/values"
			params := url.Values{"query": {fmt.Sprintf(`{app=%q}`, app)}, "start": {strconv.FormatInt(end.Add(-window).UnixNano(), 10)}, "end": {strconv.FormatInt(end.UnixNano(), 10)}}
			fetch := func(base string) map[string]any {
				t.Helper()
				code, raw := rejectedQueryGet(t, base, path, params, "0", nil)
				var result map[string]any
				if code != http.StatusOK || json.Unmarshal(raw, &result) != nil {
					t.Fatalf("%s%s: %d %s", base, path, code, raw)
				}
				return result
			}
			want := fetch(lokiURL)
			gotData, _ := json.Marshal(want["data"])
			wantData, _ := json.Marshal(tc.want)
			if want["status"] != "success" || string(gotData) != string(wantData) {
				t.Fatalf("Loki %s: %v", path, want)
			}
			for profile, base := range lokiProfileProxies() {
				if got := fetch(base); !reflect.DeepEqual(got, want) {
					t.Errorf("%s %s: got %v, Loki %v", profile, path, got, want)
				}
			}
		}
	}
}
