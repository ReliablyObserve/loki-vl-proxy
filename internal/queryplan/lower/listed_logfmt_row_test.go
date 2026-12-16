package lower

import "testing"

// ListedLogfmtRowRead holds the plans the listed logfmt row read answers anew: a logfmt list without flags before an
// unwrap of a label it does not name as a plain key, under a vector aggregation, a ranking or label_replace, with an
// offset or with two keys, at any depth of a binary operation; a single key at the root without an offset, plain keys,
// repeated or crossed names and keys, flags, json and stages between the list and the unwrap are not; a range grouping
// (Loki's parser hints) is, and a plain key at the root only when its hints require it alone.
//
// conformance: semantics/unwrap-extraction-list-grouped-and-wide
func TestListedLogfmtRowRead(t *testing.T) {
	alias := `avg_over_time({app="a"} |= "x" | logfmt d="duration_ms" | unwrap d [5m])`
	for q, want := range map[string]bool{
		`sum by (app) (` + alias + `)`:                                                true,
		`sort(sum by (app) (` + alias + `))`:                                          true,
		`topk(1, max_over_time({app="a"} | logfmt msg | unwrap duration_ms [5m]))`:    true,
		`label_replace(` + alias + `, "x", "$1", "app", "(.*)")`:                      true,
		`2 * sum(` + alias + `)`:                                                      true,
		`max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m])`:      true,
		`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m] offset 1m)`: true,
		alias:          false,
		alias + ` * 2`: false,
		`sum by (app) (avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]))`:                false,
		`sum by (app) (max_over_time({app="a"} | logfmt duration_ms, msg | unwrap duration_ms [5m]))`: false,
		`sum by (app) (max_over_time({app="a"} | logfmt --strict d="duration_ms" | unwrap d [5m]))`:   false,
		`sum by (app) (max_over_time({app="a"} | json d="duration_ms" | unwrap d [5m]))`:              false,
		`sum by (app) (max_over_time({app="a"} | logfmt d="duration_ms" | d > 1 | unwrap d [5m]))`:    false,
		`sum by (app) (max_over_time({app="a"} | logfmt | unwrap d [5m]))`:                            false,
		`sum by (app) (rate({app="a"} | logfmt d="duration_ms" [5m]))`:                                false,
		`max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m]) by (msg)`:             true,
		`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]) by (app)`:                  true,
		`max_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]) without (app)`:             false,
		`avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]) by ()`:                         true,
		`avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]) by (app)`:                      false,
		`max_over_time({app="a"} | logfmt amount | unwrap amount [5m]) by ()`:                         false,
		`sum(avg_over_time({app="a"} | logfmt amount | unwrap amount [5m]) by ())`:                    false,
		`sum by (app) (sum_over_time({app="a"} | logfmt d="duration_ms" | unwrap d [5m]))`:            true,
		`sum(max_over_time({app="a"} | logfmt d="duration_ms", msg | unwrap d [5m]) by (app))`:        true,
		`sum(max_over_time({app="a"} | logfmt d="duration_ms", duration_ms | unwrap d [5m]))`:         false,
		`sum(max_over_time({app="a"} | logfmt a="b", b="a" | unwrap a [5m]))`:                         false,
	} {
		if got := ListedLogfmtRowRead(rangeAggPlan(q)); got != want {
			t.Errorf("%s: %t, want %t", q, got, want)
		}
	}
	if ListedLogfmtRowRead(nil) {
		t.Fatal("a nil plan")
	}
}
