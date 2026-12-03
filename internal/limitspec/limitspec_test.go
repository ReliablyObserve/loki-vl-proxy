package limitspec

import "testing"

// TestEveryIDIsNamed: every bound has a distinct name (the metric label and the -tenant-limits key) and a unit, and
// an ID out of range reads as unknown.
func TestEveryIDIsNamed(t *testing.T) {
	seen := map[string]ID{}
	for id := None + 1; id < Count; id++ {
		name := id.Name()
		if name == "" || name == "unknown" || id.Unit() == UnitNone {
			t.Errorf("ID %d: name %q unit %d", id, name, id.Unit())
		}
		if other, dup := seen[name]; dup {
			t.Errorf("IDs %d and %d share the name %q", other, id, name)
		}
		seen[name] = id
	}
	if Count.Name() != "unknown" || Count.Unit() != UnitNone || None.Name() != "none" {
		t.Errorf("out of range: %q %d, none %q", Count.Name(), Count.Unit(), None.Name())
	}
	if Answered.String() != "answered" || Fallback.String() != "fallback" {
		t.Errorf("outcomes %q %q", Answered, Fallback)
	}
}
