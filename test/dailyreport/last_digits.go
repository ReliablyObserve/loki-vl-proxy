package main

import "slices"

// lastDigitsFlag is test/caseverify's list of fixed cases that differ from Loki in the last digits of sample values
// only, each held by an open registry case. They are never matches.
const lastDigitsFlag = "differs_last_digits"

// newLastDigits makes the day red for every case on that list that was not on it in the previous report, as for a
// regression. A previous report without the list is the first one with it: it has nothing to be new against. A
// VictoriaLogs version the previous report did not run is held to the versions it did.
func (s *Summary) newLastDigits(prev *Previous) {
	if prev == nil || prev.Cases == nil || s.detail == nil {
		return
	}
	var anywhere []string
	listed := false
	for _, flags := range prev.Cases.Flags {
		ids, ok := flags[lastDigitsFlag]
		listed = listed || ok
		anywhere = append(anywhere, ids...)
	}
	if !listed {
		return
	}
	for _, version := range s.detail.Versions {
		before, ran := prev.Cases.Flags[version][lastDigitsFlag]
		if !ran {
			before = anywhere
		}
		for _, id := range s.detail.Flags[version][lastDigitsFlag] {
			if !slices.Contains(before, id) {
				s.red("%s differs from Loki on VictoriaLogs %s in the last digits, and did not the day before", id, version)
			}
		}
	}
}
