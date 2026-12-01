package proxy

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// Known issue, not fixed yet: the aliases that the proxy learns from field listings are kept for the whole process,
// without the tenant. A field that tenant A stores changes how the proxy rewrites the query of tenant B.
//
// Tenant A stores the field `x.y.z`. Tenant B stores its own field `x_y_z`. After tenant A lists its labels, the query
// {x_y_z="v"} of tenant B reaches VictoriaLogs as "x.y.z":="v", so tenant B no longer reads its own field. The test asks
// for the correct behaviour, so it fails until the aliases are scoped to the tenant. It needs -label-style=underscores,
// the label style that makes the proxy learn aliases.
func TestLearnedAliasesAreScopedToTheTenant(t *testing.T) {
	var mu sync.Mutex
	var tenantBQueries []string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = r.ParseForm()
		tenant := r.Header.Get("AccountID")
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "field_names") {
			if tenant == "1" { // tenant A stores a dotted field
				_, _ = io.WriteString(w, `{"values":[{"value":"x.y.z","hits":1}]}`)
			} else { // tenant B stores its field with underscores
				_, _ = io.WriteString(w, `{"values":[{"value":"x_y_z","hits":1}]}`)
			}
			return
		}
		query := r.Form.Get("query")
		if query == "" {
			query = string(body)
		}
		if tenant == "2" {
			mu.Lock()
			tenantBQueries = append(tenantBQueries, query)
			mu.Unlock()
		}
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	}))
	defer backend.Close()

	p, err := New(Config{
		BackendURL: backend.URL,
		LogLevel:   "error",
		LabelStyle: LabelStyleUnderscores,
		TenantMap: map[string]TenantMapping{
			"a": {AccountID: "1", ProjectID: "0"},
			"b": {AccountID: "2", ProjectID: "0"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)

	end := time.Now().Truncate(time.Minute)
	window := url.Values{
		"start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)},
		"end":   {strconv.FormatInt(end.UnixNano(), 10)},
	}
	get := func(tenant, path string, extra url.Values) {
		v := url.Values{}
		for k, vals := range window {
			v[k] = vals
		}
		for k, vals := range extra {
			v[k] = vals
		}
		req := httptest.NewRequest(http.MethodGet, path+"?"+v.Encode(), nil)
		req.Header.Set("X-Scope-OrgID", tenant)
		mux.ServeHTTP(httptest.NewRecorder(), req)
	}

	get("a", "/loki/api/v1/labels", nil) // tenant A lists its labels, and the proxy learns x_y_z -> x.y.z
	get("b", "/loki/api/v1/query_range", url.Values{"query": {`{x_y_z="v"}`}, "step": {"60"}})

	mu.Lock()
	defer mu.Unlock()
	if len(tenantBQueries) == 0 {
		t.Fatal("tenant B's query did not reach VictoriaLogs")
	}
	for _, q := range tenantBQueries {
		if strings.Contains(q, "x.y.z") {
			t.Errorf("tenant B stores x_y_z and asked {x_y_z=\"v\"}, but VictoriaLogs received %q: the alias that tenant A taught the proxy was used for tenant B", q)
		}
		if !strings.Contains(q, "x_y_z") {
			t.Errorf("VictoriaLogs received %q for tenant B, want a query on the field x_y_z", q)
		}
	}
}
