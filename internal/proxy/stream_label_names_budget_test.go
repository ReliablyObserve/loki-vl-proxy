package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/cache"
)

// budgetNames are n names Loki keeps as written, each different: nNNNNN__x.
func budgetNames(prefix string, from, n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("%s%05d__x", prefix, from+i)
	}
	return names
}

// A tenant that pushes more distinct stream label names than the learned-name budget (maxLearnedAliasesPerTenant,
// 16384) keeps the store at the budget: names past it are not remembered (and are read as written, the documented
// limit), nothing is evicted from another tenant, a repeat of the same names changes nothing, and what the
// learning holds (the maps of the scope) stays at the budget however many names are pushed. Loki has no such budget: it keeps every name it is sent,
// so the answer of the listing below is checked against all of them.
//
// conformance: semantics/stream-label-names-renamed, label-aliases-per-tenant
func TestStreamLabelNamesAliasBudgetExhaustion(t *testing.T) {
	if maxLearnedAliasesPerTenant != 1<<14 {
		t.Fatalf("the per-tenant budget is %d, this test is written for %d", maxLearnedAliasesPerTenant, 1<<14)
	}
	key := func(org string) aliasScopeKey { return aliasScopeKey{account: org, project: "0"} }
	t.Run("store at and past the budget", func(t *testing.T) {
		lt := NewLabelTranslator(LabelStyleUnderscores, nil)
		var mu sync.Mutex
		notes := map[string]int{}
		lt.learnedScopes.observe = func(outcome string) { mu.Lock(); notes[outcome]++; mu.Unlock() }
		other := key("other")
		lt.forAliasScope(other).LearnStreamFieldAliases([]string{"keep__me"})

		view := lt.forAliasScope(key("big"))
		// One listing exactly at the budget, then one name past it, then many more.
		view.LearnStreamFieldAliases(budgetNames("a", 0, maxLearnedAliasesPerTenant))
		if got := aliasEntries(lt.learnedScopes); got != maxLearnedAliasesPerTenant+1 {
			t.Fatalf("entries after a listing at the budget = %d, want %d (the budget and the other tenant's one)", got, maxLearnedAliasesPerTenant+1)
		}
		if notes["saturated"] != 0 {
			t.Fatalf("a listing exactly at the budget saturated: %v", notes)
		}
		view = lt.forAliasScope(key("big"))
		view.LearnStreamFieldAliases([]string{"past__budget_x"})
		if notes["saturated"] != 1 {
			t.Fatalf("the first name past the budget made notes %v, want one saturated learning", notes)
		}
		for round := 0; round < 3; round++ { // 3 x 4096 more distinct names, 12288 past the budget in all
			view = lt.forAliasScope(key("big"))
			view.LearnStreamFieldAliases(budgetNames("p", round*4096, 4096))
		}
		if got := aliasEntries(lt.learnedScopes); got != maxLearnedAliasesPerTenant+1 {
			t.Fatalf("entries past the budget = %d, want the budget %d and the other tenant's one", got, maxLearnedAliasesPerTenant+1)
		}
		// What the learning holds is what the maps of the scope hold: bounded by the budget, however many names came.
		big := lt.learnedScopes.lookup(key("big"))
		big.mu.RLock()
		held := len(big.lokiToVL) + len(big.ambiguous) + len(big.streamKept)
		big.mu.RUnlock()
		if held != maxLearnedAliasesPerTenant {
			t.Fatalf("the scope holds %d names after 12288 past the budget, want exactly the budget %d", held, maxLearnedAliasesPerTenant)
		}
		if notes["evicted"] != 0 {
			t.Fatalf("a tenant past its budget evicted scopes: %v", notes)
		}
		// The names at the budget are remembered as stream names that keep their spelling, those past it are not; the
		// other tenant's name is untouched.
		view = lt.forAliasScope(key("big"))
		sc := lt.learnedScopes.lookup(key("big"))
		if !sc.isStreamKept(budgetNames("a", 0, 1)[0]) || !sc.isStreamKept(budgetNames("a", maxLearnedAliasesPerTenant-1, 1)[0]) {
			t.Fatalf("a name within the budget is not remembered")
		}
		if sc.isStreamKept("past__budget_x") || sc.isStreamKept(budgetNames("p", 0, 1)[0]) {
			t.Fatalf("a name past the budget is remembered")
		}
		if !lt.learnedScopes.lookup(other).isStreamKept("keep__me") {
			t.Fatalf("another tenant's name was taken by the tenant past its budget")
		}
		// Past the budget a name is read as written, which is the name Loki keeps.
		if got := view.ToVL("past__budget_x"); got != "past__budget_x" {
			t.Fatalf("a name past the budget reads %q, want it as written", got)
		}
		// The same names again change nothing.
		entries := aliasEntries(lt.learnedScopes)
		view.LearnStreamFieldAliases(budgetNames("a", 0, 2048))
		if got := aliasEntries(lt.learnedScopes); got != entries {
			t.Fatalf("learning known names changed the entries from %d to %d", entries, got)
		}
		checkAliasStoreInvariants(t, lt.learnedScopes)
	})

	t.Run("answers at and past the budget", func(t *testing.T) {
		// The listing holds the budget and 500 names more; the answer lists every one as pushed, as Loki does, and the
		// queries on a name within the budget and one past it are sent to VictoriaLogs as written.
		all := budgetNames("n", 0, maxLearnedAliasesPerTenant+500)
		var items []string
		for _, n := range all {
			items = append(items, fmt.Sprintf(`{"value":%q,"hits":3}`, n))
		}
		names := `{"values":[` + strings.Join(items, ",") + `]}`
		var mu sync.Mutex
		var queries []string
		backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_ = r.ParseForm()
			switch r.URL.Path {
			case "/select/logsql/stream_field_names", "/select/logsql/field_names":
				_, _ = w.Write([]byte(names))
			case "/select/logsql/query":
				mu.Lock()
				queries = append(queries, r.Form.Get("query"))
				mu.Unlock()
				_, _ = w.Write([]byte(""))
			default:
				_, _ = w.Write([]byte(`{"values":[]}`))
			}
		}))
		defer backend.Close()
		p, err := New(Config{BackendURL: backend.URL, Cache: cache.New(60*time.Second, 1000), LogLevel: "error",
			LabelStyle: LabelStyleUnderscores, MetadataFieldMode: MetadataFieldModeTranslated})
		if err != nil {
			t.Fatalf("new proxy: %v", err)
		}
		defer func() { _ = p.Shutdown(context.Background()) }()
		mux := http.NewServeMux()
		p.RegisterRoutes(mux)
		end := time.Now().Truncate(time.Minute)
		q := url.Values{"start": {fmt.Sprint(end.Add(-time.Hour).UnixNano())}, "end": {fmt.Sprint(end.UnixNano())}}
		get := func(path string, extra url.Values) (int, string) {
			v := url.Values{}
			for k, x := range q {
				v[k] = x
			}
			for k, x := range extra {
				v[k] = x
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path+"?"+v.Encode(), nil))
			return rec.Code, rec.Body.String()
		}
		code, body := get("/loki/api/v1/labels", nil)
		if code != http.StatusOK {
			t.Fatalf("labels status %d: %.200s", code, body)
		}
		var labels struct{ Data []string }
		if err := json.Unmarshal([]byte(body), &labels); err != nil {
			t.Fatalf("labels body: %v", err)
		}
		have := make(map[string]bool, len(labels.Data))
		for _, l := range labels.Data {
			have[l] = true
		}
		missing := 0
		for _, n := range all {
			if !have[n] {
				if missing++; missing <= 3 {
					t.Errorf("name %q is not listed as pushed", n)
				}
			}
		}
		if missing > 0 {
			t.Fatalf("%d of %d names are not listed as pushed", missing, len(all))
		}
		// The listing taught the tenant its budget and no more: the store holds the budget, the rest was not learned.
		if got := aliasEntries(p.labelTranslator.learnedScopes); got != maxLearnedAliasesPerTenant {
			t.Fatalf("the store holds %d names after a listing of %d, want the budget %d", got, len(all), maxLearnedAliasesPerTenant)
		}
		_, again := get("/loki/api/v1/labels", nil)
		if again != body {
			t.Fatalf("the exact repeat answers other bytes")
		}
		for _, name := range []string{all[10], all[len(all)-1]} {
			get("/loki/api/v1/query_range", url.Values{"query": {fmt.Sprintf(`{%s="v"}`, name)}, "limit": {"10"}})
		}
		mu.Lock()
		defer mu.Unlock()
		for _, name := range []string{all[10], all[len(all)-1]} {
			found := false
			for _, qq := range queries {
				if strings.Contains(qq, name) {
					found = true
				}
			}
			if !found {
				t.Errorf("no VictoriaLogs query names %q as written; queries: %.300v", name, queries)
			}
		}
	})
}
