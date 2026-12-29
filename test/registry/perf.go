package registry

import (
	"bytes"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"
)

// Perf is an item's perf: block: the acceptance of the A/B rows of the shapes that cover the item.
type Perf struct {
	MaxRatio    float64
	TargetRatio float64
	Modes       []string
	Locked      bool
	LockedSince string // "" on an item that is not locked
	// Exception: the block carries an effort_exception (a reason and a follow-up).
	Exception bool
}

// The values a block may leave out, and the limits on what it may say (conformance/scripts/registry_io.py holds
// the same for its readers until they are ported).
const (
	PerfMaxRatio    = 2.0
	PerfTargetRatio = 1.0
)

// PerfModes is every mode a block may name, in the order the reports use.
var PerfModes = []string{"cold", "warm", "refresh"}

// LoadPerf reads the perf: block of every registry item that has one, by item id: the cases, the behaviours, the
// Loki surfaces and the translations (generated, state and schema files are not items). The first file it cannot
// read, or whose block says something it may not, is an error: a bound is never guessed.
func LoadPerf(root string) (map[string]Perf, error) {
	reg, err := os.OpenRoot(root)
	if err != nil {
		return nil, err
	}
	defer func() { _ = reg.Close() }()
	out := map[string]Perf{}
	err = fs.WalkDir(reg.FS(), ".", func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if base := path.Base(p); base == "generated" || base == "state" || base == "schema" {
				return fs.SkipDir
			}
			return nil
		}
		if path.Ext(p) != ".yaml" {
			return nil
		}
		data, err := fs.ReadFile(reg.FS(), p)
		if err != nil {
			return err
		}
		text := itemPerf(data)
		if text == nil {
			return nil
		}
		doc, err := Parse(text)
		if err != nil {
			return fmt.Errorf("%s: %w", p, err)
		}
		id, _ := doc["id"].(string)
		if id == "" {
			return fmt.Errorf("%s: a perf: block on a file without an id", p)
		}
		if _, dup := out[id]; dup {
			return fmt.Errorf("%s: a second perf: block for %s", p, id)
		}
		block, err := parsePerf(doc["perf"])
		if err != nil {
			return fmt.Errorf("%s: perf: %w", p, err)
		}
		out[id] = block
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// itemPerf is the id line and the perf: block of an item file, nil without a block. Only these lines are parsed: the
// prose of some behaviour files is no valid YAML, and parsing a thousand files would take most of the time of a run.
func itemPerf(data []byte) []byte {
	var out []byte
	inside, found := false, false
	for _, line := range bytes.SplitAfter(data, []byte("\n")) {
		if c := line; len(bytes.TrimSpace(c)) > 0 && c[0] != ' ' && c[0] != '#' {
			inside = bytes.HasPrefix(c, []byte("perf:"))
			found = found || inside
		}
		if inside || bytes.HasPrefix(line, []byte("id:")) {
			out = append(out, line...)
		}
	}
	if !found {
		return nil
	}
	return out
}

func parsePerf(v any) (Perf, error) {
	b := Perf{MaxRatio: PerfMaxRatio, TargetRatio: PerfTargetRatio, Modes: PerfModes}
	doc, ok := v.(map[string]any)
	if !ok {
		return b, fmt.Errorf("not a block")
	}
	for k, v := range doc {
		var ok bool
		switch k {
		case "max_ratio":
			b.MaxRatio, ok = number(v)
			ok = ok && b.MaxRatio >= 1 && b.MaxRatio <= PerfMaxRatio
		case "target_ratio":
			b.TargetRatio, ok = number(v)
			ok = ok && b.TargetRatio > 0
		case "modes":
			b.Modes, ok = modes(v)
		case "locked":
			b.Locked, ok = v.(bool)
		case "locked_since":
			b.LockedSince, ok = v.(string)
			ok = ok || v == nil
		case "effort_exception":
			_, b.Exception = v.(map[string]any)
			ok = b.Exception || v == nil
		default:
			return b, fmt.Errorf("unknown key %q", k)
		}
		if !ok {
			return b, fmt.Errorf("%s cannot be %v", k, v)
		}
	}
	if b.TargetRatio > b.MaxRatio {
		return b, fmt.Errorf("target_ratio %v is above max_ratio %v", b.TargetRatio, b.MaxRatio)
	}
	if b.Locked != (b.LockedSince != "") {
		return b, fmt.Errorf("locked and locked_since do not go together")
	}
	return b, nil
}

func number(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case int:
		return float64(x), true
	}
	return 0, false
}

func modes(v any) ([]string, bool) {
	list, ok := v.([]any)
	if !ok || len(list) == 0 {
		return nil, false
	}
	var out []string
	for _, e := range list {
		m, _ := e.(string)
		if !strings.Contains(" "+strings.Join(PerfModes, " ")+" ", " "+m+" ") || m == "" {
			return nil, false
		}
		out = append(out, m)
	}
	return out, true
}
