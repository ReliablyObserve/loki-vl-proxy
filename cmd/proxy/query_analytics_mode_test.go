package main

import (
	"strings"
	"testing"
)

// conformance: observability-slow-query-log, observability-query-flow
func TestQueryAnalyticsModeFlags(t *testing.T) {
	const mode = "-server.query-analytics-mode="
	const old = "-server.enable-query-analytics="
	for _, tc := range []struct {
		flags []string
		want  string
	}{
		{nil, "off"}, {[]string{old + "false"}, "off"}, {[]string{old + "true"}, "detailed"},
		{[]string{mode + "off"}, "off"}, {[]string{mode + "basic"}, "basic"}, {[]string{mode + "detailed"}, "detailed"},
		{[]string{mode + "off", old + "false"}, "off"}, {[]string{old + "true", mode + "detailed"}, "detailed"},
		{[]string{mode + "basic", old + "true"}, "conflicting"}, {[]string{old + "false", mode + "basic"}, "conflicting"},
		{[]string{mode + "detailed", old + "false"}, "conflicting"}, {[]string{old + "true", mode + "off"}, "conflicting"},
		{[]string{mode + "unknown"}, "invalid"}, {[]string{mode}, "invalid"},
	} {
		t.Run(strings.Join(tc.flags, " "), func(t *testing.T) {
			opts, err := captureRunConfig(t, append([]string{"-backend=http://backend.test"}, tc.flags...), nil)
			if tc.want == "invalid" || tc.want == "conflicting" {
				if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "query-analytics-mode") {
					t.Fatalf("expected %s, got %v", tc.want, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			cfg, err := buildProxyConfig(opts)
			if err != nil {
				t.Fatal(err)
			}
			if cfg.EnableQueryAnalytics != (tc.want == "detailed") || cfg.BasicQueryAnalytics != (tc.want == "basic") {
				t.Fatalf("wanted %s, got detailed=%v basic=%v", tc.want, cfg.EnableQueryAnalytics, cfg.BasicQueryAnalytics)
			}
		})
	}
}

// conformance: observability-slow-query-log
func TestQueryAnalyticsModeAdminExposure(t *testing.T) {
	for _, mode := range []string{"off", "basic", "detailed"} {
		_, err := captureRunConfig(t, []string{"-backend=http://backend.test", "-server.register-instrumentation=false", "-admin-listen=0.0.0.0:3101", "-server.query-analytics-mode=" + mode}, nil)
		if mode == "detailed" {
			if err == nil || !strings.Contains(err.Error(), "server.admin-auth-token is required") {
				t.Fatalf("unprotected detailed mode: %v", err)
			}
		} else if err != nil {
			t.Fatalf("%s: %v", mode, err)
		}
	}
}
