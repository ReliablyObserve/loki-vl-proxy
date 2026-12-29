package main

import "testing"

// conformance: semantics/short-label-inventory-history, loki_api_v1_labels
func TestLabelNamesActiveIndexFlag(t *testing.T) {
	for _, tc := range []struct {
		args          []string
		names, values bool
	}{
		{nil, false, false},
		{[]string{"-label-names-active-index=true"}, true, false},
		{[]string{"-label-names-active-index=false", "-label-values-indexed-cache=true"}, false, true},
	} {
		cfg, err := buildProxyConfig(runCapturingProxyCfg(t, tc.args...).proxyCfg)
		if err != nil {
			t.Fatalf("%v: %v", tc.args, err)
		}
		if cfg.LabelNamesActiveIndex != tc.names || cfg.LabelValuesIndexedCache != tc.values {
			t.Errorf("%v: active names = %t, indexed values = %t, want %t and %t", tc.args, cfg.LabelNamesActiveIndex, cfg.LabelValuesIndexedCache, tc.names, tc.values)
		}
	}
}
