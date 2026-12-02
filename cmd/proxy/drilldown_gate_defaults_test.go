package main

import (
	"bytes"
	"encoding/json"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/metrics"
	"github.com/ReliablyObserve/Loki-VL-proxy/internal/proxy"
)

// drilldownGateDefaultsFile is what the Drilldown request budget gates
// (internal/proxy/drilldown_budget_gates_test.go) build their proxy from: the
// settings of proxy.Config with every flag at its default (built objects such
// as caches and hooks left out), and the
// read cache sizes the flags give. The gates count VictoriaLogs calls and
// serial rounds of a shipped replica, so a changed flag default changes their
// numbers; this test keeps the file equal to the flags.
const drilldownGateDefaultsFile = "../../internal/proxy/testdata/drilldown_gate_defaults.json"

// conformance: drilldown/page-request-budgets
func TestDrilldownGateDefaultsMatchFlags(t *testing.T) {
	reloadCh := make(chan os.Signal)
	close(reloadCh)
	shutdownCh := make(chan os.Signal, 1)
	shutdownCh <- syscall.SIGTERM
	var captured runtimeOptions
	err := run(
		[]string{"-server.admin-auth-token=test-token"},
		func(string) string { return "" },
		io.Discard,
		func(chan<- os.Signal, ...os.Signal) {},
		func(metrics.OTLPConfig, *metrics.Metrics) otlpMetricsPusher { return &fakeOTLPPusher{} },
		func(opts runtimeOptions, _ *slog.Logger, _ signalNotifier, _ otlpPusherFactory) (*runtimeState, error) {
			captured = opts
			return &runtimeState{
				proxy: &proxy.Proxy{}, server: &fakeHTTPServer{}, cacheCleanup: func() {}, stopOTLP: func() {},
				reloadCh: reloadCh, shutdownCh: shutdownCh,
			}, nil
		},
		func(httpServer, serverLoopOptions, *slog.Logger, func(string, ...any)) {},
		func(ch <-chan os.Signal, _ httpServer, _ time.Duration, _ *slog.Logger) { <-ch },
	)
	if err != nil {
		t.Fatalf("run: %v", err)
	}
	cfg, err := buildProxyConfig(captured.proxyCfg)
	if err != nil {
		t.Fatalf("buildProxyConfig: %v", err)
	}
	settings := map[string]any{}
	v := reflect.ValueOf(cfg)
	for i := 0; i < v.NumField(); i++ {
		f := v.Type().Field(i)
		if !f.IsExported() || f.Name == "BackendURL" || strings.Contains(f.Name, "Token") || strings.Contains(f.Name, "BasicAuth") || strings.Contains(f.Name, "Password") || strings.Contains(f.Name, "Secret") {
			continue // the backend is the gate's own; credentials are not settings
		}
		switch k := f.Type.Kind(); {
		case k == reflect.Func, k == reflect.Chan, k == reflect.Interface, k == reflect.UnsafePointer:
			continue // hooks, not settings
		case k == reflect.Pointer && f.Type.Elem().Kind() != reflect.Bool:
			continue // caches, clients and other built objects; the gate builds its own
		}
		if _, err := json.Marshal(v.Field(i).Interface()); err == nil {
			settings[f.Name] = v.Field(i).Interface()
		}
	}
	compatEntries, compatBytes := 0, 0
	if captured.compatCacheEnabled && captured.compatCacheMaxPercent > 0 {
		compatBytes = captured.cacheMaxBytes * captured.compatCacheMaxPercent / 100
		compatEntries = max(captured.cacheMax*captured.compatCacheMaxPercent/100, 1)
	}
	doc := map[string]any{
		"config": settings,
		"cache": map[string]any{
			"ttl":                captured.cacheTTL,
			"max_entries":        captured.cacheMax,
			"max_bytes":          captured.cacheMaxBytes,
			"compat_max_entries": compatEntries,
			"compat_max_bytes":   compatBytes,
		},
	}
	want, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	want = append(want, '\n')
	path := filepath.FromSlash(drilldownGateDefaultsFile)
	if os.Getenv("LVP_DRILLDOWN_GATE_DEFAULTS_UPDATE") == "1" {
		if err := os.WriteFile(path, want, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("%s differs from the flag defaults: a default changed, so the Drilldown request budgets may have too; rewrite it with LVP_DRILLDOWN_GATE_DEFAULTS_UPDATE=1 and run TestDrilldownRequestBudgets", drilldownGateDefaultsFile)
	}
}
