package logql

import (
	"slices"
	"testing"
)

// A template's line chain: the functions a single action applies to __line__, each with its number literals; nil for
// any other template.
func TestLineChain(t *testing.T) {
	for text, want := range map[string][]string{
		`{{ __line__ | upper }}`:                   {"upper"},
		`{{ __line__ }}`:                           {},
		`{{ trunc 3 __line__ | lower }}`:           {"trunc", "lower"},
		`{{ __line__ | trunc 3 | upper }}`:         {"trunc", "upper"},
		`{{ .a | upper }}`:                         nil,
		`{{ __line__ | replace "a" "b" }}`:         nil,
		`{{ $x := __line__ }}{{ $x }}`:             nil,
		`a {{ __line__ }}`:                         nil,
		`{{ __line__ | __line__ }}`:                nil,
		`{{ upper __line__ | trunc .n }}`:          nil,
		`{{ define "x" }}a{{ end }}{{ __line__ }}`: nil,
	} {
		lt := ParseLineTemplate(text)
		if lt == nil {
			t.Fatalf("%s: not parsed", text)
		}
		if !slices.Equal(lt.LineChain, want) || (lt.LineChain == nil) != (want == nil) {
			t.Errorf("%s: chain %q, want %q", text, lt.LineChain, want)
		}
	}
	if args := ParseLineTemplate(`{{ __line__ | trunc 3 | upper }}`).LineChainArgs; !slices.Equal(args[0], []string{"3"}) || len(args[1]) != 0 {
		t.Errorf("args %q", args)
	}
}

// The names the request validation accepts, sorted, each a function a template may call.
func TestTemplateFunctionNames(t *testing.T) {
	names := TemplateFunctionNames()
	if !slices.IsSorted(names) || !slices.Contains(names, "upper") || !slices.Contains(names, "trunc") || len(names) != len(lokiTemplateFunctions) {
		t.Errorf("names %q", names)
	}
}
