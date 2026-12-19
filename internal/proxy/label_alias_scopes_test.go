package proxy

import (
	"context"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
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
	// rows, when set, is the NDJSON body of every log query read (/select/logsql/query).
	rows string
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
		rows := b.rows
		b.mu.Unlock()
		if rows != "" && strings.HasSuffix(r.URL.Path, "/select/logsql/query") {
			w.Header().Set("Content-Type", "application/stream+json")
			_, _ = io.WriteString(w, rows)
			return
		}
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
			"d": {AccountID: "4", ProjectID: "0"},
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
		"4": {"x.y_z"},          // tenant d stores another field of the same alias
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
		// x.y.z and x.y_z both read as x_y_z: within one process-wide map the second listing made the alias ambiguous
		// for every tenant, and it was never learned again until a restart.
		{"another tenant stores another field of the same alias", []step{
			{"list", "a", ""}, {"list", "d", ""}, {"query", "a", "x.y.z"}, {"query", "d", "x.y_z"}, {"list", "a", ""}, {"query", "a", "x.y.z"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b, srv := newAliasBackend(t, fields)
			_, mux := newAliasProxy(t, srv.URL, nil)
			accounts := map[string]string{"a": "1", "b": "2", "c": "3", "d": "4", "": ""}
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
	t.Run("differential: another field of the same alias", func(t *testing.T) {
		ops := []aliasRefOp{{0, []string{"x.y.z"}}, {1, []string{"x.y_z"}}, {0, []string{"x.y.z"}}}
		runAliasDifferential(t, 2, ops)
		// Main's single map, fed both tenants' listings, read x_y_z as written for both: the reference per tenant does not.
		shared := newMainAliasMap(NewLabelTranslator(LabelStyleUnderscores, nil))
		for _, op := range ops {
			shared.learn(op.fields)
		}
		if got := shared.toVL("x_y_z"); got != "x_y_z" {
			t.Fatalf("the shared reference reads %q, want the ambiguous alias read as written", got)
		}
		lt := NewLabelTranslator(LabelStyleUnderscores, nil)
		for _, op := range ops {
			lt.forAliasScope(aliasKeyOf(op.tenant)).LearnFieldAliases(op.fields)
		}
		if a, d := lt.forAliasScope(aliasKeyOf(0)).ToVL("x_y_z"), lt.forAliasScope(aliasKeyOf(1)).ToVL("x_y_z"); a != "x.y.z" || d != "x.y_z" {
			t.Fatalf("the tenants read x_y_z as %q and %q, want x.y.z and x.y_z", a, d)
		}
	})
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

// With forwarded credentials the aliases are kept per credential too, as the field-name listings they come from
// are, and the scope holds the credentials only as a keyed digest.
//
// conformance: label-aliases-per-tenant, semantics/learned-aliases-per-tenant, loki_api_v1_query_range
func TestLearnedAliasesPerForwardedCredential(t *testing.T) {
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
	if len(store.scopes) != 1 {
		t.Fatalf("want one scope (the user that listed), got %d", len(store.scopes))
	}
	for k := range store.scopes {
		text := k.account + k.project + k.filter + k.auth
		if strings.Contains(text, "u1-secret") || strings.Contains(text, "Bearer") {
			t.Fatalf("a scope key holds credential text: %q", text)
		}
	}
}

// In tenant-label mode every org reads one VictoriaLogs tenant through its own stream filter: the aliases are kept
// per filter.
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

// Org IDs that read the same VictoriaLogs tenant share its aliases, as the one process-wide map served them: a missing
// header and the default aliases all read the default tenant, and a trusted identity (-metrics.trust-proxy-headers)
// that only labels metrics and logs makes no scope of its own.
//
// conformance: label-aliases-per-tenant, semantics/learned-aliases-per-tenant, loki_api_v1_query_range
func TestLearnedAliasesShareTheVictoriaLogsTenant(t *testing.T) {
	t.Run("default tenant spellings", func(t *testing.T) {
		b, srv := newAliasBackend(t, map[string][]string{"": {"x.y.z"}, "1": {"x_y_z"}})
		_, mux := newAliasProxy(t, srv.URL, nil)
		aliasList(t, mux, "", "") // no header: the default tenant
		for _, org := range []string{"", "fake", "0", "default"} {
			aliasQuery(t, mux, org, "")
			wantField(t, b, "", "x.y.z")
		}
		aliasQuery(t, mux, "a", "")
		wantField(t, b, "1", "x_y_z")
	})
	t.Run("trusted identity", func(t *testing.T) {
		b, srv := newAliasBackend(t, map[string][]string{"": {"x.y.z"}})
		_, mux := newAliasProxy(t, srv.URL, func(c *Config) { c.TenantMap, c.MetricsTrustProxyHeaders = nil, true })
		query := url.Values{"query": {`{x_y_z="v"}`}, "step": {"60"}}
		if code := aliasCall(t, mux, "", "", "/loki/api/v1/labels", nil, "X-Grafana-User", "u1"); code != http.StatusOK {
			t.Fatalf("labels answered %d", code)
		}
		for _, user := range []string{"u1", "u2"} {
			if code := aliasCall(t, mux, "", "", "/loki/api/v1/query_range", query, "X-Grafana-User", user); code != http.StatusOK {
				t.Fatalf("query_range answered %d", code)
			}
			wantField(t, b, "", "x.y.z")
		}
	})
}

// A request that learns no name creates no scope, so however many credentials, numeric tenants or identities send
// queries whose answers teach nothing, a tenant that learned keeps its aliases (a query-only client, such as a ruler,
// never lists again). Answers that do teach names create scopes up to the bounds: credentials of one tenant churn
// within that tenant's own credential scopes and budget, so an idle tenant keeps its aliases. Numeric tenants are
// VictoriaLogs tenants of their own: past the bound of tenants the least recently used goes, so there the tenant that
// learned keeps querying.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasesSurviveChurn(t *testing.T) {
	const churn = maxLearnedAliasTenants + 100
	teaching := `{"_time":"` + time.Now().Add(-time.Minute).UTC().Format(time.RFC3339Nano) + `","_msg":"m","_stream":"{k.l.m=\"v\"}","k.l.m":"v"}` + "\n"
	cases := []struct {
		name   string
		edit   func(*Config)
		read   func(t *testing.T, mux *http.ServeMux, i int)
		active bool // the tenant that learned keeps querying while the others churn
	}{
		{"forwarded credentials", func(c *Config) { c.ForwardHeaders = []string{"Authorization"} }, func(t *testing.T, mux *http.ServeMux, i int) {
			aliasQuery(t, mux, "b", "Bearer churn-"+strconv.Itoa(i))
		}, false},
		{"trusted identities", func(c *Config) { c.MetricsTrustProxyHeaders = true }, func(t *testing.T, mux *http.ServeMux, i int) {
			aliasCall(t, mux, "b", "", "/loki/api/v1/query_range", url.Values{"query": {`{x_y_z="v"}`}, "step": {"60"}}, "X-Grafana-User", "user-"+strconv.Itoa(i))
		}, false},
		{"numeric tenants", nil, func(t *testing.T, mux *http.ServeMux, i int) {
			aliasQuery(t, mux, strconv.Itoa(1000+i), "")
		}, true},
	}
	for _, tc := range cases {
		for _, answers := range []string{"teach nothing", "teach a name"} {
			t.Run(tc.name+", answers "+answers, func(t *testing.T) {
				b, srv := newAliasBackend(t, map[string][]string{"1": {"x.y.z"}, "2": {"x_y_z"}})
				p, mux := newAliasProxy(t, srv.URL, tc.edit)
				aliasList(t, mux, "a", "")
				if answers == "teach a name" {
					b.mu.Lock()
					b.rows = teaching
					b.mu.Unlock()
				}
				for i := 0; i < churn; i++ {
					tc.read(t, mux, i)
					if answers == "teach a name" && tc.active && i%10 == 0 {
						aliasQuery(t, mux, "a", "")
					}
				}
				b.mu.Lock()
				b.queries = map[string][]string{}
				b.mu.Unlock()
				aliasQuery(t, mux, "a", "")
				wantField(t, b, "1", "x.y.z")
				store := p.labelTranslator.learnedScopes
				store.mu.RLock()
				n := len(store.scopes)
				store.mu.RUnlock()
				if answers == "teach nothing" && n != 1 {
					t.Fatalf("requests that learned nothing created scopes: %d, want 1", n)
				}
				checkAliasStoreInvariants(t, store)
			})
		}
	}
}

// A tenant that lists the most names it may hold, under one credential after another (or one credential and a
// forwarded cookie that changes), takes room from its own credential scopes only: an idle tenant that learned one
// alias keeps it.
//
// conformance: label-aliases-per-tenant, semantics/learned-aliases-per-tenant, loki_api_v1_query_range
func TestLearnedAliasesOneTenantCannotEvictAnother(t *testing.T) {
	many := aliasNames("f", maxLearnedAliasesPerTenant)
	for _, mode := range []string{"tokens", "cookies"} {
		t.Run(mode, func(t *testing.T) {
			b, srv := newAliasBackend(t, map[string][]string{"1": many, "2": {"x.y.z"}})
			p, mux := newAliasProxy(t, srv.URL, func(c *Config) {
				c.ForwardHeaders = []string{"Authorization"}
				c.ForwardCookies = []string{"session"}
			})
			aliasList(t, mux, "b", "") // the victim learns x_y_z -> x.y.z once, then stays idle
			for i := 0; i < 2*maxLearnedAliases/maxLearnedAliasesPerTenant; i++ {
				if mode == "tokens" {
					aliasList(t, mux, "a", "Bearer token-"+strconv.Itoa(i))
				} else if code := aliasCall(t, mux, "a", "Bearer one", "/loki/api/v1/labels", nil, "Cookie", "session=s"+strconv.Itoa(i)); code != http.StatusOK {
					t.Fatalf("labels answered %d", code)
				}
			}
			aliasQuery(t, mux, "b", "")
			wantField(t, b, "2", "x.y.z")
			checkAliasStoreInvariants(t, p.labelTranslator.learnedScopes)
		})
	}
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
	ctxA := aliasScopeContext(t, p, "a")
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

	p.learnFromCachedFieldNames(aliasScopeContext(t, p, "b"), params)
	if got := p.labelsFor(aliasScopeContext(t, p, "b")).ToVL("x_y_z"); got != "x_y_z" {
		t.Fatalf("tenant b learned %q from tenant a's listing", got)
	}
	p.learnFromCachedFieldNames(ctxA, params)
	if got := p.labelsFor(aliasScopeContext(t, p, "a")).ToVL("x_y_z"); got != "x.y.z" {
		t.Fatalf("tenant a did not learn from its own listing: %q", got)
	}
	if got := p.labelsFor(aliasScopeContext(t, p, "b")).ToVL("x_y_z"); got != "x_y_z" {
		t.Fatalf("tenant b reads %q after tenant a learned", got)
	}
}

// A request reads one view from its first step to its last: aliases its own listing teaches reach the next request,
// so every step of one request (its translation, its unwrap field, its memo keys) reads the same names.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasesOneViewPerRequest(t *testing.T) {
	_, srv := newAliasBackend(t, nil)
	p, _ := newAliasProxy(t, srv.URL, nil)
	ctx := aliasScopeContext(t, p, "a")
	first := p.labelsFor(ctx)
	first.LearnFieldAliases([]string{"x.y.z"})
	if p.labelsFor(ctx) != first || p.labelsFor(ctx).ToVL("x_y_z") != "x_y_z" {
		t.Fatal("a request read another view after its listing taught an alias")
	}
	if got := p.labelsFor(aliasScopeContext(t, p, "a")).ToVL("x_y_z"); got != "x.y.z" {
		t.Fatalf("the next request reads %q", got)
	}
}

func newBoundedAliasTranslator(tenants, scopesPerTenant int, perTenant, entries int64) *LabelTranslator {
	lt := NewLabelTranslator(LabelStyleUnderscores, nil)
	st := lt.learnedScopes
	st.maxTenants, st.maxScopesPerTenant, st.maxPerTenant, st.maxEntries = tenants, scopesPerTenant, perTenant, entries
	return lt
}

func aliasEntries(s *learnedAliasStore) int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.entries
}

func aliasNames(prefix string, n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = prefix + ".n" + strconv.Itoa(i)
	}
	return names
}

// The store is bounded, and only its own bounds take room from another tenant: a tenant's credential scopes share its
// budget and its bound of scopes, and give up their own least recently used one; past the store's budget the tenant
// holding the most names gives up a scope; past the bound of tenants the least recently used tenant goes. Reads create
// no scope, a name with no room is read as written, and a dropped scope comes back empty under a new memo key.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasStoreBounds(t *testing.T) {
	key := func(org, auth string) aliasScopeKey { return aliasScopeKey{account: org, project: "0", auth: auth} }
	notes := func(lt *LabelTranslator) map[string]int {
		n := map[string]int{}
		lt.learnedScopes.observe = func(outcome string) { n[outcome]++ }
		return n
	}
	t.Run("reads create no scope", func(t *testing.T) {
		lt := newBoundedAliasTranslator(2, 2, 100, 100)
		lt.forAliasScope(key("a", "")).LearnFieldAliases([]string{"x.y.z"})
		for i := 0; i < 50; i++ {
			if got := lt.forAliasScope(key(strconv.Itoa(i), "")).ToVL("x_y_z"); got != "x_y_z" {
				t.Fatalf("an unknown scope reads %q", got)
			}
		}
		if n := len(lt.learnedScopes.scopes); n != 1 {
			t.Fatalf("scopes = %d, want 1", n)
		}
	})
	t.Run("a tenant's credentials share its budget", func(t *testing.T) {
		lt := newBoundedAliasTranslator(8, 4, 6, 100)
		n := notes(lt)
		lt.forAliasScope(key("victim", "")).LearnFieldAliases([]string{"x.y.z"})
		for i := 0; i < 20; i++ {
			lt.forAliasScope(key("a", "token-"+strconv.Itoa(i))).LearnFieldAliases(aliasNames("a"+strconv.Itoa(i), 6))
		}
		if got := lt.forAliasScope(key("victim", "")).ToVL("x_y_z"); got != "x.y.z" {
			t.Fatalf("a tenant's credentials pushed out another tenant's aliases: %q", got)
		}
		if got := aliasEntries(lt.learnedScopes); got != 7 {
			t.Fatalf("entries = %d, want the victim's 1 + tenant a's budget 6", got)
		}
		if n["evicted"] != 19 {
			t.Fatalf("notes = %v, want 19 of tenant a's own scopes dropped", n)
		}
		checkAliasStoreInvariants(t, lt.learnedScopes)
	})
	t.Run("credential scopes per tenant", func(t *testing.T) {
		lt := newBoundedAliasTranslator(8, 3, 100, 100)
		for i := 0; i < 10; i++ {
			lt.forAliasScope(key("a", "token-"+strconv.Itoa(i))).LearnFieldAliases([]string{"x.y.z"})
		}
		if got := len(lt.learnedScopes.tenants[aliasTenantKey{"a", "0", ""}].scopes); got != 3 {
			t.Fatalf("tenant a keeps %d credential scopes, want 3", got)
		}
		if got := lt.forAliasScope(key("a", "token-9")).ToVL("x_y_z"); got != "x.y.z" {
			t.Fatalf("the newest credential scope reads %q", got)
		}
		checkAliasStoreInvariants(t, lt.learnedScopes)
	})
	t.Run("a tenant past its budget reads further names as written", func(t *testing.T) {
		lt := newBoundedAliasTranslator(8, 4, 6, 100)
		n := notes(lt)
		view := lt.forAliasScope(key("a", ""))
		view.LearnFieldAliases(aliasNames("a", 15))
		view = lt.forAliasScope(key("a", ""))
		learned := 0
		for i := 0; i < 15; i++ {
			if view.ToVL("a_n"+strconv.Itoa(i)) != "a_n"+strconv.Itoa(i) {
				learned++
			}
		}
		if learned != 6 || n["saturated"] != 1 || n["evicted"] != 0 {
			t.Fatalf("resolves %d names with notes %v, want 6 (the rest read as written) and one saturated learning", learned, n)
		}
		view.LearnFieldAliases([]string{"a.n0", "a-n0"}) // a collision on a learned name is still marked
		if got := lt.forAliasScope(key("a", "")).ToVL("a_n0"); got != "a_n0" {
			t.Fatalf("an alias made ambiguous at the budget still reads %q", got)
		}
	})
	t.Run("the store's budget is taken from the largest tenant", func(t *testing.T) {
		lt := newBoundedAliasTranslator(8, 4, 6, 10)
		lt.forAliasScope(key("small", "")).LearnFieldAliases([]string{"x.y.z"})
		lt.forAliasScope(key("big", "t1")).LearnFieldAliases(aliasNames("b1", 3))
		lt.forAliasScope(key("big", "t2")).LearnFieldAliases(aliasNames("b2", 3))
		lt.forAliasScope(key("mid", "")).LearnFieldAliases(aliasNames("m", 5)) // needs 5, the store has 3 left
		if got := lt.forAliasScope(key("small", "")).ToVL("x_y_z"); got != "x.y.z" {
			t.Fatalf("the smallest tenant gave up its aliases: %q", got)
		}
		if got := lt.forAliasScope(key("mid", "")).ToVL("m_n4"); got != "m.n4" {
			t.Fatalf("the tenant that needed room did not get it: %q", got)
		}
		if _, ok := lt.learnedScopes.scopes[key("big", "t1")]; ok {
			t.Fatal("the largest tenant kept its least recently used scope")
		}
		checkAliasStoreInvariants(t, lt.learnedScopes)
	})
	t.Run("tenants", func(t *testing.T) {
		lt := newBoundedAliasTranslator(4, 4, 100, 100)
		lt.forAliasScope(key("first", "")).LearnFieldAliases([]string{"x.y.z"})
		firstKey := lt.forAliasScope(key("first", "")).aliasMemoKey()
		for i := 0; i < 4; i++ {
			lt.forAliasScope(key(strconv.Itoa(i), "")).LearnFieldAliases([]string{"a.b"})
		}
		if n := len(lt.learnedScopes.tenants); n != 4 {
			t.Fatalf("tenants = %d, want 4", n)
		}
		if _, ok := lt.learnedScopes.scopes[key("first", "")]; ok {
			t.Fatal("the least recently used tenant was kept")
		}
		again := lt.forAliasScope(key("first", ""))
		if again.aliasMemoKey() == firstKey || again.ToVL("x_y_z") != "x_y_z" {
			t.Fatal("a dropped scope came back with its memo key or its aliases")
		}
		checkAliasStoreInvariants(t, lt.learnedScopes)
	})
}

// Concurrent learners of one scope never pass its tenant's budget (run with -race): the names are reserved under the
// store's lock before they are installed.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasBudgetHoldsUnderConcurrency(t *testing.T) {
	for round := 0; round < 200; round++ {
		lt := newBoundedAliasTranslator(8, 4, 10, 100)
		key := aliasScopeKey{account: "a", project: "0"}
		lt.forAliasScope(key).LearnFieldAliases(aliasNames("seed", 5))
		var wg sync.WaitGroup
		for g := 0; g < 8; g++ {
			wg.Add(1)
			go func(g int) {
				defer wg.Done()
				lt.forAliasScope(key).LearnFieldAliases(aliasNames("g"+strconv.Itoa(g), 5))
			}(g)
		}
		wg.Wait()
		checkAliasStoreInvariants(t, lt.learnedScopes)
		if got := aliasEntries(lt.learnedScopes); got != 10 {
			t.Fatalf("round %d: entries = %d, want the budget 10", round, got)
		}
	}
}

// No memo key is given twice, not even by the translator a field-mapping reload builds: a scope id that started over
// would let a memo keyed before the reload serve another tenant after it.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasMemoKeysAreNeverReused(t *testing.T) {
	seen := map[string]bool{}
	note := func(k string) {
		if k == "" {
			t.Fatal("an underscores translator gave no memo key")
		}
		if seen[k] {
			t.Fatalf("memo key %q given twice", k)
		}
		seen[k] = true
	}
	for round := 0; round < 3; round++ {
		lt := NewLabelTranslator(LabelStyleUnderscores, nil)
		note(lt.aliasMemoKey())
		for _, org := range []string{"a", "b"} {
			v := lt.forAliasScope(aliasScopeKey{account: org})
			v.LearnFieldAliases([]string{"x.y.z"})
			note(lt.forAliasScope(aliasScopeKey{account: org}).aliasMemoKey())
		}
	}
	if NewLabelTranslator(LabelStylePassthrough, nil).aliasMemoKey() != "" {
		t.Fatal("the passthrough style learns nothing and keys nothing")
	}
}

// After a field-mapping reload no memo of text computed through one tenant's aliases serves another tenant: tenant
// b's queries after tenant a learned, asked the same query and the translator was rebuilt are exactly the queries a
// fresh proxy sends for tenant b. The grouping a parser-free metric query restores from _stream is memoised per query
// text under the Loki-compatible profile, so the case runs with it. A translation that finishes after the reload is
// not cached.
//
// conformance: label-aliases-per-tenant, semantics/learned-aliases-per-tenant, loki_api_v1_query_range
func TestLearnedAliasesAcrossAFieldMappingReload(t *testing.T) {
	fields := map[string][]string{"1": {"x.y.z"}, "2": {"x_y_z"}}
	loki := func(c *Config) { c.MetadataFieldMode = MetadataFieldModeTranslated }
	grouped := url.Values{"query": {`sum by (x_y_z) (count_over_time({app="a"}[5m]))`}, "step": {"60"}}

	refBackend, refSrv := newAliasBackend(t, fields)
	_, refMux := newAliasProxy(t, refSrv.URL, loki)
	aliasCall(t, refMux, "b", "", "/loki/api/v1/query_range", grouped)
	want := refBackend.take("2")
	if len(want) == 0 {
		t.Fatal("tenant b's query reached no VictoriaLogs call")
	}

	b, srv := newAliasBackend(t, fields)
	p, mux := newAliasProxy(t, srv.URL, loki)
	aliasList(t, mux, "a", "")
	aliasCall(t, mux, "a", "", "/loki/api/v1/query_range", grouped)
	if got := b.take("1"); strings.Join(got, "\n") == strings.Join(want, "\n") {
		t.Fatalf("tenant a's grouping reads as tenant b's: the case does not tell the tenants apart: %q", got)
	}
	p.ReloadFieldMappings(nil)
	aliasCall(t, mux, "b", "", "/loki/api/v1/query_range", grouped)
	if got := b.take("2"); strings.Join(got, "\n") != strings.Join(want, "\n") {
		t.Fatalf("after the reload tenant b's queries differ from a fresh proxy's:\n got %q\nwant %q", got, want)
	}

	// A translation made with the replaced translator finishes after the reload: it is not cached.
	before := p.labelTranslator
	p.ReloadFieldMappings(nil)
	key := "late-write" + before.aliasMemoKey()
	_ = p.cacheTranslation(before, key, `"x.y.z":="v"`)
	if _, ok := p.translationCache.Get(key); ok {
		t.Fatal("a translation made before the reload was cached after it")
	}
	_ = p.cacheTranslation(p.labelTranslator, key, `x_y_z:="v"`)
	if _, ok := p.translationCache.Get(key); !ok {
		t.Fatal("a translation of the current translator was not cached")
	}
}

// mainAliasMap is the process-wide learned-alias map of the proxy before the aliases were kept per scope
// (labels.go LearnFieldAliases and ToVL of that release), copied here as the reference: one instance per tenant is
// what each tenant must read.
type mainAliasMap struct {
	lt        *LabelTranslator // its settings only (ToLoki, explicit mappings, the OTel rewrite)
	learned   map[string]string
	ambiguous map[string]struct{}
}

func newMainAliasMap(lt *LabelTranslator) *mainAliasMap {
	return &mainAliasMap{lt: lt, learned: map[string]string{}, ambiguous: map[string]struct{}{}}
}

func (m *mainAliasMap) learn(fields []string) {
	buckets := make(map[string]map[string]struct{}, len(fields))
	for _, field := range fields {
		field = strings.TrimSpace(field)
		if field == "" {
			continue
		}
		alias := strings.TrimSpace(m.lt.ToLoki(field))
		if alias == "" || alias == field {
			continue
		}
		if buckets[alias] == nil {
			buckets[alias] = map[string]struct{}{}
		}
		buckets[alias][field] = struct{}{}
	}
	for alias, bucket := range buckets {
		if _, ok := m.lt.lokiToVL[alias]; ok {
			continue
		}
		if _, ok := knownUnderscoreToDot[alias]; ok {
			continue
		}
		if len(bucket) != 1 {
			m.ambiguous[alias] = struct{}{}
			delete(m.learned, alias)
			continue
		}
		if _, ambiguous := m.ambiguous[alias]; ambiguous {
			continue
		}
		var candidate string
		for field := range bucket {
			candidate = field
		}
		if existing, ok := m.learned[alias]; ok && existing != candidate {
			m.ambiguous[alias] = struct{}{}
			delete(m.learned, alias)
			continue
		}
		m.learned[alias] = candidate
	}
}

func (m *mainAliasMap) toVL(label string) string {
	if mapped, ok := m.lt.lokiToVL[label]; ok {
		return mapped
	}
	if label == "detected_level" {
		return "level"
	}
	if m.lt.translateOTel {
		if dotted, ok := knownUnderscoreToDot[label]; ok {
			return dotted
		}
	}
	if _, ambiguous := m.ambiguous[label]; !ambiguous {
		if mapped, ok := m.learned[label]; ok {
			return mapped
		}
	}
	return label
}

// aliasRefOp is one step of the differential: a tenant learns names, then every tenant's answers are compared.
type aliasRefOp struct {
	tenant int
	fields []string
}

var aliasRefPool = []string{
	"x.y.z", "x_y_z", "x-y-z", "a.b", "a_b", "k8s.container.name", "k8s_container_name", "my.custom.field",
	"other.custom", "other-custom", "svc.name", "x.y_z", "a/b", "a.b.c", "a_b_c", "detected.level",
}

var aliasRefLabels = []string{"x_y_z", "a_b", "a_b_c", "k8s_container_name", "my_custom_field", "other_custom", "svc_name", "detected_level", "plain"}

func aliasKeyOf(i int) aliasScopeKey {
	return aliasScopeKey{account: strconv.Itoa(i), project: "0"}
}

// runAliasDifferential applies ops to one store shared by every tenant, with room for all, and to main's process-wide
// map once per tenant, which only that tenant's names reach: each tenant must read every label as its own map does.
func runAliasDifferential(t *testing.T, tenants int, ops []aliasRefOp) {
	t.Helper()
	mappings := []FieldMapping{{VLField: "my.custom.field", LokiLabel: "my_custom_field"}}
	shared := NewLabelTranslator(LabelStyleUnderscores, mappings)
	refs := make([]*mainAliasMap, tenants)
	for i := range refs {
		refs[i] = newMainAliasMap(NewLabelTranslator(LabelStyleUnderscores, mappings))
	}
	for n, op := range ops {
		shared.forAliasScope(aliasKeyOf(op.tenant)).LearnFieldAliases(op.fields)
		refs[op.tenant].learn(op.fields)
		for i := range refs {
			view := shared.forAliasScope(aliasKeyOf(i))
			for _, label := range aliasRefLabels {
				if got, want := view.ToVL(label), refs[i].toVL(label); got != want {
					t.Fatalf("step %d: tenant %d reads %s as %q, main's map of its own names as %q", n, i, label, got, want)
				}
			}
		}
	}
	checkAliasStoreInvariants(t, shared.learnedScopes)
}

func checkAliasStoreInvariants(t *testing.T, s *learnedAliasStore) {
	t.Helper()
	s.mu.RLock()
	defer s.mu.RUnlock()
	var held, counted int64
	for _, sc := range s.scopes {
		sc.mu.RLock()
		held += int64(len(sc.lokiToVL) + len(sc.ambiguous) + len(sc.streamKept))
		sc.mu.RUnlock()
		counted += sc.held
	}
	if held != s.entries || counted != s.entries {
		t.Fatalf("the store counts %d names, its scopes count %d and hold %d", s.entries, counted, held)
	}
	scopes := 0
	for tk, tenant := range s.tenants {
		var sum int64
		for _, sc := range tenant.scopes {
			sum += sc.held
		}
		if sum != tenant.entries || tenant.entries > s.maxPerTenant || len(tenant.scopes) > s.maxScopesPerTenant || len(tenant.scopes) == 0 {
			t.Fatalf("tenant %v counts %d names, holds %d in %d scopes (bounds %d, %d)", tk, tenant.entries, sum, len(tenant.scopes), s.maxPerTenant, s.maxScopesPerTenant)
		}
		scopes += len(tenant.scopes)
	}
	if scopes != len(s.scopes) || len(s.tenants) > s.maxTenants || s.entries > s.maxEntries {
		t.Fatalf("the store holds %d names in %d scopes of %d tenants (%d scopes indexed) past its bounds", s.entries, scopes, len(s.tenants), len(s.scopes))
	}
}

// Differential against main's process-wide map, once per tenant: whatever the tenants learn and in whatever order,
// each reads every label exactly as main read it when only that tenant's listings reached it.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasScopesMatchMainPerTenant(t *testing.T) {
	for seed := int64(1); seed <= 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		tenants := 1 + rng.Intn(5)
		ops := make([]aliasRefOp, 1+rng.Intn(14))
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

// FuzzLearnedAliasScopes drives a store with small bounds (3 scopes, 12 names) from the input: each three bytes are a
// tenant, a mask over the name pool and a count of generated names. Evictions happen, so a tenant may have forgotten
// names; it must still never read a field it did not list itself, and the store must keep its bounds and its count. With
// room for everything, the run is the differential against main's map per tenant.
func FuzzLearnedAliasScopes(f *testing.F) {
	f.Add([]byte{0, 1, 0, 1, 2, 3})
	f.Add([]byte{1, 0x0f, 9, 2, 0xf0, 9, 3, 0xff, 9, 0, 0x03, 4})
	f.Add([]byte{3, 0x81, 1, 4, 0x42, 7, 3, 0x24, 2, 2, 0x18, 11, 5, 0x77, 13})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 96 {
			data = data[:96]
		}
		var ops []aliasRefOp
		for i := 0; i+2 < len(data); i += 3 {
			op := aliasRefOp{tenant: int(data[i]) % 6}
			for j, name := range aliasRefPool {
				if (uint16(data[i+1])|uint16(data[i])<<8)&(1<<j) != 0 {
					op.fields = append(op.fields, name)
				}
			}
			for k := 0; k < int(data[i+2])%16; k++ {
				op.fields = append(op.fields, "t"+strconv.Itoa(op.tenant)+".g"+strconv.Itoa(k))
			}
			ops = append(ops, op)
		}
		bounded := newBoundedAliasTranslator(3, 2, 8, 12)
		listed := make([]map[string]bool, 6)
		for n, op := range ops {
			if listed[op.tenant] == nil {
				listed[op.tenant] = map[string]bool{}
			}
			for _, f := range op.fields {
				listed[op.tenant][f] = true
			}
			bounded.forAliasScope(aliasKeyOf(op.tenant)).LearnFieldAliases(op.fields)
			checkAliasStoreInvariants(t, bounded.learnedScopes)
			for i := 0; i < 6; i++ {
				view := bounded.forAliasScope(aliasKeyOf(i))
				for _, label := range append(aliasRefLabels, "t0_g1", "t1_g1", "t2_g3", "t5_g0") {
					got := view.ToVL(label)
					if got == label || got == NewLabelTranslator(LabelStyleUnderscores, nil).ToVL(label) {
						continue
					}
					if !listed[i][got] || bounded.ToLoki(got) != label {
						t.Fatalf("step %d: tenant %d reads %s as %q, a field it never listed", n, i, label, got)
					}
				}
			}
		}
		runAliasDifferential(t, 6, ops)
	})
}

// Tenants learning and reading at once (run with -race): a tenant never reads another tenant's alias, while scopes
// are created and dropped past small bounds.
//
// conformance: label-aliases-per-tenant
func TestLearnedAliasScopesConcurrent(t *testing.T) {
	base := newBoundedAliasTranslator(16, 4, 8, 64)
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			key := aliasKeyOf(g)
			own := "x.y.z"
			if g%2 == 1 {
				own = "x_y_z"
			}
			for i := 0; i < 300; i++ {
				lt := base.forAliasScope(key)
				lt.LearnFieldAliases([]string{own})
				if got := lt.ToVL("x_y_z"); got != own && got != "x_y_z" {
					t.Errorf("tenant %s read %q", key.account, got)
					return
				}
				if g%2 == 1 && lt.ToVL("x_y_z") != "x_y_z" {
					t.Errorf("tenant %s, which stores x_y_z, read another tenant's alias", key.account)
					return
				}
			}
		}(g)
	}
	wg.Add(1)
	go func() { // churn past the bounds
		defer wg.Done()
		for i := 0; i < 400; i++ {
			base.forAliasScope(aliasKeyOf(100 + i)).LearnFieldAliases(aliasNames("c"+strconv.Itoa(i), 5))
		}
	}()
	wg.Wait()
	checkAliasStoreInvariants(t, base.learnedScopes)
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
	p.labelsFor(p.withRequestScope(r).Context()).LearnFieldAliases([]string{"x.y.z"})
	b.Run("first call of a request", func(b *testing.B) {
		b.ReportAllocs()
		ctx := context.WithValue(context.Background(), origRequestKey, r)
		for b.Loop() {
			if p.labelsFor(ctx).ToVL("x_y_z") != "x.y.z" {
				b.Fatal("alias")
			}
		}
	})
	b.Run("later calls", func(b *testing.B) {
		b.ReportAllocs()
		ctx := p.withRequestScope(r).Context()
		for b.Loop() {
			if p.labelsFor(ctx).ToVL("x_y_z") != "x.y.z" {
				b.Fatal("alias")
			}
		}
	})
}

// A request that started before a field-mapping reload translates with the translator of its start (its view), and
// that text is not cached: a request after the reload must not read it. Under the passthrough style no memo key tells
// the two translators apart, so only the check against the request's own translator keeps the text out.
//
// conformance: label-aliases-per-tenant
func TestTranslationStraddlingAReloadIsNotCached(t *testing.T) {
	_, srv := newAliasBackend(t, nil)
	p, _ := newAliasProxy(t, srv.URL, func(c *Config) { c.LabelStyle = LabelStylePassthrough })
	scoped := func() context.Context {
		r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range", nil)
		r.Header.Set("X-Scope-OrgID", "a")
		return p.withRequestScope(r).Context()
	}
	const q = `{app="a"}`
	before := scoped() // the request starts
	p.ReloadFieldMappings([]FieldMapping{{VLField: "service.app", LokiLabel: "app"}})
	stale, err := p.translateQueryOpts(before, q, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := p.translationCache.Get(q); ok {
		t.Fatalf("the text %q made with the replaced translator was cached", stale)
	}
	fresh, err := p.translateQueryOpts(scoped(), q, false)
	if err != nil {
		t.Fatal(err)
	}
	if fresh == stale || !strings.Contains(fresh, "service.app") {
		t.Fatalf("a request after the reload translates %q, want the new mapping (the request before it: %q)", fresh, stale)
	}
	if cached, ok := p.translationCache.Get(q); !ok || string(cached) != fresh {
		t.Fatalf("the current translator's text was not cached: %q", cached)
	}
}
