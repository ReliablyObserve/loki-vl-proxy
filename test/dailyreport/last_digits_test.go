package main

import (
	"strings"
	"testing"
)

func TestANewLastDigitDifferenceIsRed(t *testing.T) {
	file := func(flags map[string]map[string][]string) *CasesFile {
		f := &CasesFile{Flags: flags}
		for v := range flags {
			f.Versions = append(f.Versions, v)
		}
		return f
	}
	list := func(ids ...string) map[string][]string { return map[string][]string{lastDigitsFlag: ids} }
	today := map[string]map[string][]string{"v1": list("a/known", "a/new")}
	for _, c := range []struct {
		name string
		prev *Previous
		red  string
	}{
		{"new against the day before", &Previous{Cases: file(map[string]map[string][]string{"v1": list("a/known")})}, "a/new"},
		{"both known", &Previous{Cases: file(map[string]map[string][]string{"v1": list("a/known", "a/new")})}, ""},
		{"known on another version only", &Previous{Cases: file(map[string]map[string][]string{"v1": list("a/known"), "v2": list("a/new")})}, "a/new"},
		{"a version the day before did not run", &Previous{Cases: file(map[string]map[string][]string{"v2": list("a/known", "a/new")})}, ""},
		{"the first report with the list", &Previous{Cases: file(map[string]map[string][]string{"v1": {"regression": {}}})}, ""},
		{"an empty list is a list", &Previous{Cases: file(map[string]map[string][]string{"v1": list()})}, "a/known a/new"},
		{"no previous report", nil, ""},
	} {
		s := Summary{detail: file(today)}
		s.newLastDigits(c.prev)
		if s.Red != (c.red != "") || len(s.Reasons) != len(strings.Fields(c.red)) {
			t.Errorf("%s: red %v, %v", c.name, s.Red, s.Reasons)
			continue
		}
		for i, id := range strings.Fields(c.red) {
			if !strings.Contains(s.Reasons[i], id) {
				t.Errorf("%s: %v does not name %s", c.name, s.Reasons[i], id)
			}
		}
	}
}
