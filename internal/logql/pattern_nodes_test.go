package logql

import (
	"reflect"
	"testing"
)

// A pattern expression splits into its captures and literals: adjacent literal text joined, <_> a capture named _,
// a malformed capture literal text.
//
// conformance: semantics/template-function-parsers-and-unwrap
func TestPatternNodes(t *testing.T) {
	for p, want := range map[string][]PatternNode{
		`<verb> <path> <_>`: {{true, "verb"}, {false, " "}, {true, "path"}, {false, " "}, {true, "_"}},
		`get <p>ms`:         {{false, "get "}, {true, "p"}, {false, "ms"}},
		`<1x> é<a>`:         {{false, "<1x> é"}, {true, "a"}},
		``:                  nil,
	} {
		if got := PatternNodes(p); !reflect.DeepEqual(got, want) {
			t.Errorf("%q: %v, want %v", p, got, want)
		}
	}
}
