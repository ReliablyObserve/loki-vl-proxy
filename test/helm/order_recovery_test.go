//go:build helm

package helm

import (
	"strings"
	"testing"
)

// conformance: semantics/verified-log-order, log-order-observation
func TestOrderRecoveryExample(t *testing.T) {
	if strings.Contains(renderChart(t), "restore-order") {
		t.Fatal("archive recovery must be opt-in")
	}
	pod, err := renderProxyPod(t, "-f", "../../examples/helm/order-recovery.yaml")
	if err != nil {
		t.Fatal(err)
	}
	inits := asList(pod["initContainers"])
	if len(inits) != 1 {
		t.Fatalf("got %d init containers", len(inits))
	}
	init := inits[0].(map[string]any)
	if init["name"] != "restore-order" {
		t.Fatal("missing order init")
	}
	mounts := func(c map[string]any) map[string]map[string]any {
		result := map[string]map[string]any{}
		for _, v := range asList(c["volumeMounts"]) {
			m := v.(map[string]any)
			result[m["name"].(string)] = m
		}
		return result
	}
	input, app := mounts(init), mounts(container(pod))
	for _, name := range []string{"order-proof", "order-input"} {
		if input[name]["readOnly"] != true || app[name] != nil {
			t.Fatalf("unsafe input mount %s", name)
		}
	}
	if input["order-output"]["mountPath"] != "/order" || input["order-output"]["readOnly"] == true || app["order-output"]["mountPath"] != "/order" || app["order-output"]["readOnly"] != true {
		t.Fatal("only the init container should write the archive")
	}
}
