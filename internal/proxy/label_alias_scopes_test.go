package proxy

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// aliasBackend is a fake VictoriaLogs that lists field names per AccountID (and, when set, per Authorization
// header) and records the query text of every other call per AccountID.
type aliasBackend struct {
	mu      sync.Mutex
	fields  map[string][]string // AccountID, or AccountID + " " + Authorization
	queries map[string][]string // AccountID -> query texts
}

func newAliasBackend(t testing.TB, fields map[string][]string) (*aliasBackend, *httptest.Server) {
	t.Helper()
	b := &aliasBackend{fields: fields, queries: map[string][]string{}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		_ = r.ParseForm()
		if form, err := url.ParseQuery(string(body)); err == nil {
			for k, v := range form {
				if r.Form.Get(k) == "" {
					r.Form[k] = v
				}
			}
		}
		account := r.Header.Get("AccountID")
		if f := r.Form.Get("extra_stream_filters"); f != "" {
			account = f // tenant-label mode: one VictoriaLogs tenant, each org confined by its stream filter
		}
		w.Header().Set("Content-Type", "application/json")
		if strings.HasSuffix(r.URL.Path, "field_names") {
			names, ok := b.fields[account+" "+r.Header.Get("Authorization")]
			if !ok {
				names = b.fields[account]
			}
			var out strings.Builder
			out.WriteString(`{"values":[`)
			for i, n := range names {
				if i > 0 {
					out.WriteByte(',')
				}
				fmt.Fprintf(&out, `{"value":%q,"hits":1}`, n)
			}
			out.WriteString(`]}`)
			_, _ = io.WriteString(w, out.String())
			return
		}
		query := r.Form.Get("query")
		if query == "" {
			form, _ := url.ParseQuery(string(body))
			query = form.Get("query")
		}
		b.mu.Lock()
		b.queries[account] = append(b.queries[account], query)
		b.mu.Unlock()
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	}))
	t.Cleanup(srv.Close)
	return b, srv
}

// take returns and forgets the queries an account received.
func (b *aliasBackend) take(account string) []string {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.queries[account]
	delete(b.queries, account)
	return q
}

func newAliasProxy(t *testing.T, backend string, edit func(*Config)) (*Proxy, *http.ServeMux) {
	t.Helper()
	cfg := Config{
		BackendURL: backend,
		LogLevel:   "error",
		LabelStyle: LabelStyleUnderscores,
		TenantMap: map[string]TenantMapping{
			"a": {AccountID: "1", ProjectID: "0"},
			"b": {AccountID: "2", ProjectID: "0"},
			"c": {AccountID: "3", ProjectID: "0"},
		},
	}
	if edit != nil {
		edit(&cfg)
	}
	p, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Shutdown(context.Background()) })
	mux := http.NewServeMux()
	p.RegisterRoutes(mux)
	return p, mux
}

// aliasCall sends one request as tenant (no header when empty) with an optional Authorization header.
func aliasCall(t *testing.T, mux *http.ServeMux, tenant, auth, path string, extra url.Values, headers ...string) int {
	t.Helper()
	end := time.Now().Truncate(time.Minute)
	v := url.Values{
		"start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)},
		"end":   {strconv.FormatInt(end.UnixNano(), 10)},
	}
	for k, vals := range extra {
		v[k] = vals
	}
	req := httptest.NewRequest(http.MethodGet, path+"?"+v.Encode(), nil)
	if tenant != "" {
		req.Header.Set("X-Scope-OrgID", tenant)
	}
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, req)
	return rec.Code
}

func aliasQuery(t *testing.T, mux *http.ServeMux, tenant, auth string) {
	t.Helper()
	if code := aliasCall(t, mux, tenant, auth, "/loki/api/v1/query_range", url.Values{"query": {`{x_y_z="v"}`}, "step": {"60"}}); code != http.StatusOK {
		t.Fatalf("query_range as %q answered %d", tenant, code)
	}
}

func aliasList(t *testing.T, mux *http.ServeMux, tenant, auth string) {
	t.Helper()
	if code := aliasCall(t, mux, tenant, auth, "/loki/api/v1/labels", nil); code != http.StatusOK {
		t.Fatalf("labels as %q answered %d", tenant, code)
	}
}

// wantField asserts that every query an account received reads the label as field, and that there was one.
func wantField(t *testing.T, b *aliasBackend, account, field string) {
	t.Helper()
	queries := b.take(account)
	if len(queries) == 0 {
		t.Fatalf("account %q received no query", account)
	}
	quoted := `"` + field + `":`
	for _, q := range queries {
		reads := strings.Contains(q, quoted) || strings.Contains(q, field+":")
		if !reads || (field == "x_y_z" && strings.Contains(q, "x.y.z")) || (field == "x.y.z" && strings.Contains(q, "x_y_z")) {
			t.Fatalf("account %q received %q, want a query on the field %s", account, q, field)
		}
	}
}

// Learned aliases are kept per tenant: a tenant reads the field its own listings taught, whatever other tenants
// store, and in the order the tenants come (a positive control on every row: the tenant that stores x.y.z keeps
// reading it).
//
// conformance: label-aliases-per-tenant, semantics/learned-aliases-per-tenant, loki_api_v1_query_range, loki_api_v1_labels
func TestLearnedAliasesPerTenantEdges(t *testing.T) {
	fields := map[string][]string{
		"1": {"x.y.z"},          // tenant a stores a dotted field
		"2": {"x_y_z"},          // tenant b stores its own underscore field
		"3": {"x.y.z", "x_y_z"}, // tenant c stores both spellings
		"":  {"x_y_z"},          // the default tenant (no header) stores the underscore field
	}
	type step struct{ op, tenant, want string }
	for _, tc := range []struct {
		name  string
		steps []step
	}{
		{"dotted tenant lists first", []step{
			{"list", "a", ""}, {"query", "a", "x.y.z"}, {"query", "b", "x_y_z"}, {"query", "a", "x.y.z"},
		}},
		{"underscore tenant lists first", []step{
			{"list", "b", ""}, {"list", "a", ""}, {"query", "b", "x_y_z"}, {"query", "a", "x.y.z"},
		}},
		{"a translation cached for one tenant is not read by another", []step{
			{"list", "a", ""}, {"query", "a", "x.y.z"}, {"query", "b", "x_y_z"}, {"list", "b", ""}, {"query", "b", "x_y_z"}, {"query", "a", "x.y.z"},
		}},
		{"a tenant that never listed reads the name as written", []step{
			{"list", "b", ""}, {"query", "a", "x_y_z"},
		}},
		// Today's answer, kept: a tenant storing both spellings learns x_y_z -> x.y.z, because a field named like its
		// own alias is no second candidate (a follow-up, not changed here).
		{"one tenant stores both spellings", []step{
			{"list", "c", ""}, {"query", "c", "x.y.z"}, {"query", "b", "x_y_z"},
		}},
		{"the default tenant is a scope of its own", []step{
			{"list", "a", ""}, {"query", "", "x_y_z"}, {"query", "a", "x.y.z"},
		}},
		{"a tenant learns nothing from the default tenant", []step{
			{"list", "", ""}, {"query", "b", "x_y_z"}, {"query", "", "x_y_z"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, srv := newAliasBackend(t, fields)
			_, mux := newAliasProxy(t, srv.URL, nil)
			accounts := map[string]string{"a": "1", "b": "2", "c": "3", "": ""}
			for _, s := range tc.steps {
				switch s.op {
				case "list":
					aliasList(t, mux, s.tenant, "")
				case "query":
					aliasQuery(t, mux, s.tenant, "")
					wantField(t, b, accounts[s.tenant], s.want)
				}
			}
		})
	}
}

// Each part of a multi-tenant request reads the aliases of its own tenant.
//
// conformance: label-aliases-per-tenant, semantics/learned-aliases-per-tenant, loki_api_v1_query_range
func TestLearnedAliasesPerTenantMultiTenantHeader(t *testing.T) {
	b, srv := newAliasBackend(t, map[string][]string{"1": {"x.y.z"}, "2": {"x_y_z"}})
	_, mux := newAliasProxy(t, srv.URL, nil)
	aliasList(t, mux, "a", "")
	aliasList(t, mux, "b", "")
	aliasQuery(t, mux, "a|b", "")
	wantField(t, b, "1", "x.y.z")
	wantField(t, b, "2", "x_y_z")
	aliasQuery(t, mux, "b|a", "")
	wantField(t, b, "1", "x.y.z")
	wantField(t, b, "2", "x_y_z")
}

// With forwarded credentials the aliases are kept per auth scope too, as the field-name listings they come from
// are, and the scope holds the credentials only as a keyed digest.
//
// conformance: label-aliases-per-tenant, semantics/learned-aliases-per-tenant, loki_api_v1_query_range
func TestLearnedAliasesPerAuthScope(t *testing.T) {
	const secret = "Bearer u1-secret-token"
	b, srv := newAliasBackend(t, map[string][]string{"1 " + secret: {"x.y.z"}, "1": {"x_y_z"}})
	p, mux := newAliasProxy(t, srv.URL, func(c *Config) { c.ForwardHeaders = []string{"Authorization"} })
	aliasList(t, mux, "a", secret)
	aliasQuery(t, mux, "a", "Bearer u2")
	wantField(t, b, "1", "x_y_z")
	aliasQuery(t, mux, "a", secret)
	wantField(t, b, "1", "x.y.z")

	store := p.labelTranslator.learnedScopes
	store.mu.RLock()
	defer store.mu.RUnlock()
	if len(store.scopes) < 2 {
		t.Fatalf("want a scope per user, got %d", len(store.scopes))
	}
	for k := range store.scopes {
		if strings.Contains(k.org+k.auth, "u1-secret") || strings.Contains(k.org+k.auth, "Bearer") {
			t.Fatalf("a scope key holds credential text: %q", k.org+k.auth)
		}
	}
}

// In tenant-label mode every org reads one VictoriaLogs tenant through its own stream filter: the aliases are kept
// per org all the same.
//
// conformance: label-aliases-per-tenant, semantics/learned-aliases-per-tenant, loki_api_v1_query_range
func TestLearnedAliasesPerTenantLabelMode(t *testing.T) {
	a, b := `{"tenant":"a"}`, `{"tenant":"b"}`
	backend, srv := newAliasBackend(t, map[string][]string{a: {"x.y.z"}, b: {"x_y_z"}})
	_, mux := newAliasProxy(t, srv.URL, func(c *Config) { c.TenantMap, c.TenantLabel = nil, "tenant" })
	aliasList(t, mux, "a", "")
	aliasQuery(t, mux, "b", "")
	wantField(t, backend, b, "x_y_z")
	aliasQuery(t, mux, "a", "")
	wantField(t, backend, a, "x.y.z")
}

// With -metrics.trust-proxy-headers the trusted user identity is part of the auth scope, as it is of the field-name
// listings the aliases come from: on a single-tenant proxy each user keeps the aliases its own listings taught. This
// pins that trade-off (another user's first query reads the name as written until a listing of its own).
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasesTrustedIdentityKeepsAScopePerUser(t *testing.T) {
	backend, srv := newAliasBackend(t, map[string][]string{"": {"x.y.z"}})
	_, mux := newAliasProxy(t, srv.URL, func(c *Config) { c.TenantMap, c.MetricsTrustProxyHeaders = nil, true })
	query := url.Values{"query": {`{x_y_z="v"}`}, "step": {"60"}}
	if code := aliasCall(t, mux, "", "", "/loki/api/v1/labels", nil, "X-Grafana-User", "u1"); code != http.StatusOK {
		t.Fatalf("labels answered %d", code)
	}
	if code := aliasCall(t, mux, "", "", "/loki/api/v1/query_range", query, "X-Grafana-User", "u2"); code != http.StatusOK {
		t.Fatalf("query_range answered %d", code)
	}
	wantField(t, backend, "", "x_y_z")
	if code := aliasCall(t, mux, "", "", "/loki/api/v1/query_range", query, "X-Grafana-User", "u1"); code != http.StatusOK {
		t.Fatalf("query_range answered %d", code)
	}
	wantField(t, backend, "", "x.y.z")
}

func aliasScopeContext(t *testing.T, p *Proxy, tenant string) context.Context {
	t.Helper()
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/labels", nil)
	if tenant != "" {
		r.Header.Set("X-Scope-OrgID", tenant)
	}
	return p.withRequestScope(r).Context()
}

// The aliases are learned only from what a tenant's own reads return: a field-name listing a replica restored
// from its disk or a peer filled is stored under the tenant and auth scope of its key, and teaches only that
// scope. The aliases themselves are never written to disk or sent to a peer.
//
// conformance: label-aliases-per-tenant, semantics/learned-aliases-per-tenant
func TestLearnedAliasesFromRestoredListingsStayInTheirScope(t *testing.T) {
	_, srv := newAliasBackend(t, nil)
	p, _ := newAliasProxy(t, srv.URL, nil)
	ctxA, ctxB := aliasScopeContext(t, p, "a"), aliasScopeContext(t, p, "b")
	end := time.Now().Truncate(time.Minute)
	params := url.Values{
		"query": {"*"},
		"start": {strconv.FormatInt(end.Add(-time.Hour).UnixNano(), 10)},
		"end":   {strconv.FormatInt(end.UnixNano(), 10)},
	}
	namesParams := params
	if unscoped, ok := p.unscopedResolutionParams(ctxA, params); ok {
		namesParams = unscoped
	}
	// The listing as a peer or the disk tier hands it back: an entry under tenant a's key.
	p.storeFieldNames(p.metadataFieldNamesCacheKey(ctxA, "afn:", namesParams), []string{"x.y.z"})

	p.learnFromCachedFieldNames(ctxB, params)
	if got := p.labelsFor(ctxB).ToVL("x_y_z"); got != "x_y_z" {
		t.Fatalf("tenant b learned %q from tenant a's listing", got)
	}
	p.learnFromCachedFieldNames(ctxA, params)
	if got := p.labelsFor(ctxA).ToVL("x_y_z"); got != "x.y.z" {
		t.Fatalf("tenant a did not learn from its own listing: %q", got)
	}
	if got := p.labelsFor(ctxB).ToVL("x_y_z"); got != "x_y_z" {
		t.Fatalf("tenant b reads %q after tenant a learned", got)
	}
}

// The store is bounded: the least recently used scope goes first past maxLearnedAliasScopes, a scope learns no
// more than maxLearnedAliasesPerScope names, all scopes hold at most maxLearnedAliases names, and a dropped scope
// comes back empty under a new identity.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasStoreBounds(t *testing.T) {
	t.Run("scopes", func(t *testing.T) {
		base := NewLabelTranslator(LabelStyleUnderscores, nil)
		first := base.forAliasScope(aliasScopeKey{org: "first"})
		first.LearnFieldAliases([]string{"x.y.z"})
		firstID := first.aliasScopeID()
		for i := 0; i < maxLearnedAliasScopes; i++ {
			base.forAliasScope(aliasScopeKey{org: strconv.Itoa(i)})
		}
		store := base.learnedScopes
		if n := len(store.scopes); n != maxLearnedAliasScopes {
			t.Fatalf("scopes = %d, want %d", n, maxLearnedAliasScopes)
		}
		if _, ok := store.scopes[aliasScopeKey{org: "first"}]; ok {
			t.Fatal("the least recently used scope was kept")
		}
		if store.entries.Load() != 0 {
			t.Fatalf("entries = %d after the only learning scope was dropped", store.entries.Load())
		}
		first.LearnFieldAliases([]string{"a.b"}) // a dropped view learns nothing
		if store.entries.Load() != 0 {
			t.Fatal("a dropped scope learned")
		}
		again := base.forAliasScope(aliasScopeKey{org: "first"})
		if again.aliasScopeID() == firstID || again.ToVL("x_y_z") != "x_y_z" {
			t.Fatal("a dropped scope came back with its identity or its aliases")
		}
	})
	t.Run("per scope", func(t *testing.T) {
		base := NewLabelTranslator(LabelStyleUnderscores, nil)
		lt := base.forAliasScope(aliasScopeKey{org: "a"})
		names := make([]string, maxLearnedAliasesPerScope+10)
		for i := range names {
			names[i] = "f.n" + strconv.Itoa(i)
		}
		lt.LearnFieldAliases(names)
		if n := base.learnedScopes.entries.Load(); n != maxLearnedAliasesPerScope {
			t.Fatalf("entries = %d, want %d", n, maxLearnedAliasesPerScope)
		}
		lt.LearnFieldAliases([]string{"f.n0", "f-n0"}) // a collision on a learned name is still marked
		if got := lt.ToVL("f_n0"); got != "f_n0" {
			t.Fatalf("an alias made ambiguous at the bound still reads %q", got)
		}
	})
	t.Run("all scopes", func(t *testing.T) {
		base := NewLabelTranslator(LabelStyleUnderscores, nil)
		scopes := maxLearnedAliases/maxLearnedAliasesPerScope + 3
		var last *LabelTranslator
		for s := 0; s < scopes; s++ {
			last = base.forAliasScope(aliasScopeKey{org: strconv.Itoa(s)})
			names := make([]string, maxLearnedAliasesPerScope)
			for i := range names {
				names[i] = "s" + strconv.Itoa(s) + ".n" + strconv.Itoa(i)
			}
			last.LearnFieldAliases(names)
			if n := base.learnedScopes.entries.Load(); n > maxLearnedAliases {
				t.Fatalf("entries = %d past the bound %d", n, maxLearnedAliases)
			}
		}
		if got := last.ToVL("s" + strconv.Itoa(scopes-1) + "_n0"); got == "s"+strconv.Itoa(scopes-1)+"_n0" {
			t.Fatal("the scope that learned last lost its aliases")
		}
		if _, ok := base.learnedScopes.scopes[aliasScopeKey{org: "0"}]; ok {
			t.Fatal("the least recently used scope was kept past the bound")
		}
	})
}

// A setting changed after a view was made reaches the views, and a field-mapping reload starts every scope empty.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasViewsFollowTheTranslator(t *testing.T) {
	base := NewLabelTranslator(LabelStyleUnderscores, nil)
	lt := base.forAliasScope(aliasScopeKey{org: "a"})
	if lt.ToVL("k8s_container_name") != "k8s.container.name" {
		t.Fatal("the OTel rewrite is on by default")
	}
	base.SetTranslateOTel(false)
	if got := base.forAliasScope(aliasScopeKey{org: "a"}).ToVL("k8s_container_name"); got != "k8s_container_name" {
		t.Fatalf("a view kept the earlier OTel setting: %q", got)
	}

	_, srv := newAliasBackend(t, nil)
	p, _ := newAliasProxy(t, srv.URL, nil)
	ctx := aliasScopeContext(t, p, "a")
	p.labelsFor(ctx).LearnFieldAliases([]string{"x.y.z"})
	p.ReloadFieldMappings(nil)
	if got := p.labelsFor(ctx).ToVL("x_y_z"); got != "x_y_z" {
		t.Fatalf("an alias survived a field-mapping reload: %q", got)
	}
	if NewLabelTranslator(LabelStylePassthrough, nil).forAliasScope(aliasScopeKey{org: "a"}).learned != nil {
		t.Fatal("the passthrough style learns no alias")
	}
}

// aliasRefOp is one step of the differential: a tenant learns names, or every tenant's answers are compared.
type aliasRefOp struct {
	tenant int
	fields []string
}

var aliasRefPool = []string{
	"x.y.z", "x_y_z", "x-y-z", "a.b", "a_b", "k8s.container.name", "k8s_container_name", "my.custom.field",
	"other.custom", "other-custom", "svc.name", "x.y_z",
}

var aliasRefLabels = []string{"x_y_z", "a_b", "k8s_container_name", "my_custom_field", "other_custom", "svc_name", "plain"}

// runAliasDifferential applies ops to one store shared by every tenant and to a reference translator per tenant,
// which only that tenant's names reach, and fails when a tenant reads a label otherwise than its reference does.
func runAliasDifferential(t *testing.T, tenants int, ops []aliasRefOp) {
	t.Helper()
	mappings := []FieldMapping{{VLField: "my.custom.field", LokiLabel: "my_custom_field"}}
	shared := NewLabelTranslator(LabelStyleUnderscores, mappings)
	refs := make([]*LabelTranslator, tenants)
	for i := range refs {
		refs[i] = NewLabelTranslator(LabelStyleUnderscores, mappings).forAliasScope(aliasScopeKey{})
	}
	key := func(i int) aliasScopeKey { return aliasScopeKey{org: []string{"", "a", "b", "c", "a|b"}[i%5]} }
	for n, op := range ops {
		shared.forAliasScope(key(op.tenant)).LearnFieldAliases(op.fields)
		refs[op.tenant].LearnFieldAliases(op.fields)
		for i := range refs {
			view := shared.forAliasScope(key(i))
			for _, label := range aliasRefLabels {
				if got, want := view.ToVL(label), refs[i].ToVL(label); got != want {
					t.Fatalf("step %d: tenant %q reads %s as %q, its own reference as %q", n, key(i).org, label, got, want)
				}
			}
		}
	}
	var held int64
	store := shared.learnedScopes
	store.mu.RLock()
	for _, sc := range store.scopes {
		sc.mu.RLock()
		held += int64(len(sc.lokiToVL) + len(sc.ambiguous))
		sc.mu.RUnlock()
	}
	store.mu.RUnlock()
	if held != store.entries.Load() {
		t.Fatalf("the store counts %d names and holds %d", store.entries.Load(), held)
	}
}

// Differential against a reference per tenant: whatever the tenants learn and in whatever order, each reads every
// label exactly as a translator that only its own listings reached.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasScopesMatchPerTenantReference(t *testing.T) {
	for seed := int64(1); seed <= 200; seed++ {
		rng := rand.New(rand.NewSource(seed))
		tenants := 2 + rng.Intn(4)
		ops := make([]aliasRefOp, 1+rng.Intn(12))
		for i := range ops {
			ops[i].tenant = rng.Intn(tenants)
			for _, f := range aliasRefPool {
				if rng.Intn(3) == 0 {
					ops[i].fields = append(ops[i].fields, f)
				}
			}
		}
		runAliasDifferential(t, tenants, ops)
	}
}

// FuzzLearnedAliasScopes runs the differential on ops read from the input: each two bytes are a tenant and a mask
// over the name pool.
func FuzzLearnedAliasScopes(f *testing.F) {
	f.Add([]byte{0, 1, 1, 2})
	f.Add([]byte{1, 0x0f, 2, 0xf0, 1, 0xff, 0, 0x03})
	f.Add([]byte{3, 0x81, 4, 0x42, 3, 0x24, 2, 0x18})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64 {
			data = data[:64]
		}
		var ops []aliasRefOp
		for i := 0; i+1 < len(data); i += 2 {
			op := aliasRefOp{tenant: int(data[i]) % 5}
			mask := uint16(data[i+1]) | uint16(data[i])<<8
			for j, name := range aliasRefPool {
				if mask&(1<<j) != 0 {
					op.fields = append(op.fields, name)
				}
			}
			ops = append(ops, op)
		}
		runAliasDifferential(t, 5, ops)
	})
}

// Tenants learning and reading at once (run with -race): a tenant never reads another tenant's alias, while scopes
// are created and dropped past the scope bound.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasScopesConcurrent(t *testing.T) {
	base := NewLabelTranslator(LabelStyleUnderscores, nil)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			key := aliasScopeKey{org: "t" + strconv.Itoa(g)}
			own := "x.y.z"
			if g%2 == 1 {
				own = "x_y_z"
			}
			for i := 0; i < 300; i++ {
				lt := base.forAliasScope(key)
				lt.LearnFieldAliases([]string{own})
				if got := lt.ToVL("x_y_z"); got != own && got != "x_y_z" {
					t.Errorf("tenant %s read %q", key.org, got)
					return
				}
				if g%2 == 1 && lt.ToVL("x_y_z") != "x_y_z" {
					t.Errorf("tenant %s, which stores x_y_z, read another tenant's alias", key.org)
					return
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() { // churn past the scope bound
		defer wg.Done()
		for i := 0; i < maxLearnedAliasScopes+200; i++ {
			base.forAliasScope(aliasScopeKey{org: "churn" + strconv.Itoa(i)}).LearnFieldAliases([]string{"c.d"})
		}
	}()
	wg.Wait()
	if n := len(base.learnedScopes.scopes); n > maxLearnedAliasScopes {
		t.Fatalf("scopes = %d past the bound", n)
	}
}

// BenchmarkLabelsFor measures the per-request lookup of the scoped translator and a learned-alias read through it.
func BenchmarkLabelsFor(b *testing.B) {
	_, srv := newAliasBackend(b, nil)
	p, err := New(Config{BackendURL: srv.URL, LogLevel: "error", LabelStyle: LabelStyleUnderscores})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = p.Shutdown(context.Background()) }()
	r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
	ctx := p.withRequestScope(r).Context()
	p.labelsFor(ctx).LearnFieldAliases([]string{"x.y.z"})
	b.ReportAllocs()
	for b.Loop() {
		if p.labelsFor(ctx).ToVL("x_y_z") != "x.y.z" {
			b.Fatal("alias")
		}
	}
}

// The configured translator reads and learns no alias: a request path reads aliases through labelsFor, the view of
// its tenant and auth scope. This scan fails on a new site that calls an alias-reading or alias-learning method on
// p.labelTranslator, which would read no alias at all (or, if the configured translator learned again, every
// tenant's). The allowed sites are verdicts shared by every tenant, whose answer does not depend on the names a
// label is read under.
//
// conformance: label-aliases-per-tenant
func TestNoRequestPathReadsAliasesUnscoped(t *testing.T) {
	allowed := map[string]int{
		"query_translation.go":       2, // keepUnwrapIdentity: the lowering's verdict
		"unwrap_dynamic_identity.go": 2, // lowersDynamicIdentity: the lowering's verdict, remembered per query
	}
	re := regexp.MustCompile(`p\.labelTranslator\.(ToVL|LearnFieldAliases|TranslateLabelsMap|TranslateLabelsMapInto|TranslateLabelsList|ResolveLabelCandidates|withAliases|learnFieldAliasesFromMap)\b`)
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if n := len(re.FindAll(src, -1)); n != allowed[f] {
			t.Errorf("%s: %d unscoped alias reads, want %d: read aliases through p.labelsFor(ctx)", f, n, allowed[f])
		}
	}
}
