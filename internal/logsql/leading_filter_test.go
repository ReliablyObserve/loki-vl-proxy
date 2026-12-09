package logsql

import "testing"

// The filter joins the leading filter; the pipes are kept byte for byte; a query without a leading filter, or one the
// scanner cannot read, is left as it is.
func TestWithLeadingFilter(t *testing.T) {
	f := FieldFilter{Field: "_msg", Op: FieldOpRegexp, Value: `"a"`}
	for _, tc := range []struct {
		query, want string
		ok          bool
	}{
		{`job:="bc" | format if (x:*) "<x>" as y | stats count() c`, `(job:="bc") AND _msg:~"\"a\"" | format if (x:*) "<x>" as y | stats count() c`, true},
		{`job:="bc" OR job:="bd" | unpack_json`, `(job:="bc" OR job:="bd") AND _msg:~"\"a\"" | unpack_json`, true},
		{`(a:x | b) | unpack_json`, `((a:x | b)) AND _msg:~"\"a\"" | unpack_json`, true},
		{`job:="bc"`, `(job:="bc") AND _msg:~"\"a\""`, true},
		{`* | unpack_json`, `* | unpack_json`, false},
		{`| unpack_json`, `| unpack_json`, false},
	} {
		got, ok := WithLeadingFilter(tc.query, f)
		if got != tc.want || ok != tc.ok {
			t.Errorf("%s: got %s %v, want %s %v", tc.query, got, ok, tc.want, tc.ok)
		}
	}
}
