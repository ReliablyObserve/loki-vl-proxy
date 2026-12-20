package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"testing"
)

// Exercise the same scraper and shard merger that produce the PR comment.
func TestInventoryCostReport(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/metrics" {
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		fmt.Fprint(w, `loki_vl_proxy_requests_total{system="vl",direction="upstream",route="/health"} 100
loki_vl_proxy_requests_total{system="vl",direction="upstream",route="/select/logsql/query",status="200"} 1
loki_vl_proxy_backend_read_bytes_total{kind="metadata"} 10
`)
	}))
	defer srv.Close()
	cmd := exec.Command("python3", "-c", `
import sys, types, reuse, pr_smoke as smoke
proxy = types.SimpleNamespace(url=sys.argv[1])
start = reuse.inventory_snapshot(dict(base=proxy, pr=proxy))
def finish(outcome, calls):
    text = f'''loki_vl_proxy_requests_total{{system="vl",direction="upstream",route="/health"}} 102
loki_vl_proxy_requests_total{{system="vl",direction="upstream",route="/select/logsql/query",status="200"}} 1
loki_vl_proxy_requests_total{{system="vl",direction="upstream",route="/select/logsql/field_names",status="500"}} {calls}
loki_vl_proxy_backend_read_bytes_total{{kind="metadata"}} 20
loki_vl_proxy_internal_operation_total{{operation="metadata_inventory_warm",outcome="{outcome}"}} 1
'''
    return reuse.parse(text, reuse.inventory_keys)
end = dict(base=finish("warmed", 2), pr=finish("deferred", 45))
def shard(a,b):
    delta = reuse.inventory_change(a,b)
    return dict(inventory_cost=[dict(profile="aligned", total=delta, quiet=True, sets={"labels":dict(prior=delta)})])
good = shard(start,end)
print(smoke.inventory_summary(smoke.merge_meta([good,good,shard(end,start),shard(start,dict(end,pr=None))])["inventory_cost"]))
`, srv.URL)
	cmd.Dir = "../../bench/ab"
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%v: %s", err, out)
	}
	for _, want := range []string{"| aligned | base | 2/4 | 4 | 20 | 2 | 0 | 0 | 0 |", "| aligned | pr | 2/4 | 90 | 20 | 0 | 2 | 0 | 0 |", "different prior warm outcomes: **2**. Unknown: 2."} {
		if !strings.Contains(string(out), want) {
			t.Errorf("missing %q in %s", want, out)
		}
	}
}
