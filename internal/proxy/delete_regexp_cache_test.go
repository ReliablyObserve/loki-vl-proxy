package proxy

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// Persisted or peer-delivered tasks retain their IDs across a build upgrade. A plain read must not find
// an answer computed using the old meaning of an affected task's regexp; ordinary tasks retain their keys.
// conformance: semantics/regexp-explicit-dotall-flag-dropped-on-slow-path, semantics/delete-hides-rows-at-once
func TestDeleteRegexpScopeFencesOldReplies(t *testing.T) {
	for _, filter := range []string{`app:="a" ~"(?s)x."`, `app:="a" ~".+timeout.+"`, `app:="a" ~"error\\b"`, `app:="a" "plain"`} {
		t.Run(filter, func(t *testing.T) {
			p, _ := newTombstoneProxy(t, &tombstoneVL{})
			if !p.deleteTombstones.add(&deleteTombstone{Tenant: teamA, TaskID: tombstoneTaskID, Filter: filter}) {
				t.Fatal("task not installed")
			}
			request := func() *http.Request {
				r := httptest.NewRequest(http.MethodGet, "/loki/api/v1/query_range?query=%7Bapp%3D%22a%22%7D&start=1700000000&end=1700003600&step=60", nil)
				r.Header.Set("X-Scope-OrgID", "team-a")
				return r
			}
			current := credentialScopedKeys(t, p, request())
			scope := p.deleteTombstones.scope(teamA)
			legacy := strings.TrimSuffix(scope, ":regexp-re2-exact-v2")
			p.deleteTombstones.mu.Lock()
			p.deleteTombstones.scopes[teamA] = legacy
			p.deleteTombstones.mu.Unlock()
			old := credentialScopedKeys(t, p, request())
			for _, name := range []string{"response", "stats extent", "window probe"} {
				p.cache.Set(old[name], []byte("old task semantics"))
				_, found := p.cache.Get(current[name])
				if want := strings.Contains(filter, "~"); found == want {
					t.Errorf("%s: old reply reachable=%v under %s", name, found, filter)
				}
			}
		})
	}
}
