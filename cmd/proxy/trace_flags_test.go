package main

import "testing"

// conformance: observability-query-flow
func TestOTLPTraceFlags(t *testing.T) {
	cfg, err := captureRunConfig(t, nil, nil)
	if err != nil || cfg.tracing.Endpoint != "" || cfg.tracing.Rate != 10 {
		t.Fatalf("defaults: %+v, %v", cfg.tracing, err)
	}
	const url = "http://127.0.0.1:4318/v1/traces"
	cfg, err = captureRunConfig(t, []string{"-otlp-traces-endpoint=" + url, "-otlp-traces-rate=25", "-otel-service-name=trace-test"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err := buildProxyConfig(cfg)
	if err != nil || got.Tracing.Endpoint != url || got.Tracing.Rate != 25 || got.Tracing.ServiceName != "trace-test" || got.EnableQueryAnalytics {
		t.Fatalf("config: %+v, %v", got.Tracing, err)
	}
	for _, arg := range []string{"-otlp-traces-rate=-1", "-otlp-traces-rate=1001", "-otlp-traces-endpoint=unix:///tmp/socket", "-otlp-traces-endpoint=https://user:pass@example.org/path", "-otlp-traces-endpoint=" + url + "?key=secret"} {
		if _, err := captureRunConfig(t, []string{arg}, nil); err == nil {
			t.Errorf("accepted %q", arg)
		}
	}
}
