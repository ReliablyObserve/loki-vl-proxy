package judge

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry"
)

// Spec is what the reports read of bench/ab/shapes.json: the ranges and the sets of query shapes.
type Spec struct {
	Ranges map[string][]float64 `json:"ranges"` // name -> seconds, step
	Sets   map[string]Set       `json:"sets"`
}

// Set is one set of shapes.
type Set struct {
	Ranges []string `json:"ranges"`
	Shapes []Shape  `json:"shapes"`
}

// Shape is one query shape.
type Shape struct {
	Name   string   `json:"name"`
	Covers []string `json:"covers"`
	// FirstAsk: the ranges whose cold run is the first request for a selector on a proxy without state for it. It
	// is held to its own number of seconds, never to Loki's time (which comes from what its ingester built).
	FirstAsk map[string]float64 `json:"first_ask_max_s"`
}

// ReadSpec reads shapes.json.
func ReadSpec(path string) (*Spec, error) {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	var s Spec
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	seen := map[string]bool{}
	for name, set := range s.Sets {
		for _, r := range set.Ranges {
			if len(s.Ranges[r]) == 0 {
				return nil, fmt.Errorf("%s: set %s names the range %q, which is not defined", path, name, r)
			}
		}
		for _, sh := range set.Shapes {
			if len(sh.FirstAsk) == 0 {
				continue
			}
			if seen[sh.Name] {
				return nil, fmt.Errorf("%s: two shapes named %q carry first_ask_max_s", path, sh.Name)
			}
			seen[sh.Name] = true
		}
	}
	return &s, nil
}

// FirstAsk is every (shape, range) whose cold run is a first ask.
func (s *Spec) FirstAsk() map[[2]string]bool {
	out := map[[2]string]bool{}
	for _, set := range s.Sets {
		for _, sh := range set.Shapes {
			for r := range sh.FirstAsk {
				out[[2]string{sh.Name, r}] = true
			}
		}
	}
	return out
}

// Bounds is the registry's perf: blocks and which of them each shape falls under.
type Bounds struct {
	Blocks map[string]registry.Perf
	Covers map[[2]string][]string // (set, shape) -> registry ids
}

// ReadBounds takes the blocks from the registry and the covers from the spec.
func ReadBounds(registryRoot string, s *Spec) (*Bounds, error) {
	blocks, err := registry.LoadPerf(registryRoot)
	if err != nil {
		return nil, err
	}
	b := &Bounds{Blocks: blocks, Covers: map[[2]string][]string{}}
	for name, set := range s.Sets {
		for _, sh := range set.Shapes {
			b.Covers[[2]string{name, sh.Name}] = sh.Covers
		}
	}
	return b, nil
}

// Active: at least one item a shape covers has a block.
func (b *Bounds) Active() bool {
	if b == nil {
		return false
	}
	for _, ids := range b.Covers {
		for _, id := range ids {
			if _, ok := b.Blocks[id]; ok {
				return true
			}
		}
	}
	return false
}

// Bound is the acceptance of one row.
type Bound struct {
	Ratio     float64  // the smallest max_ratio of the locked items, else 2×
	LockedBy  []string // the locked items that cover the row in this mode
	Exception []string // the items that cover it and carry an effort exception
}

// Locked: a locked item covers the row.
func (b Bound) Locked() bool { return len(b.LockedBy) > 0 }

// Covering is the blocks that apply to a shape in a mode, in the order the shape names them.
func (b *Bounds) Covering(set, shape, mode string, each func(id string, block registry.Perf)) {
	if b == nil {
		return
	}
	for _, id := range b.Covers[[2]string{set, shape}] {
		block, ok := b.Blocks[id]
		if !ok {
			continue
		}
		for _, m := range block.Modes {
			if m == mode {
				each(id, block)
				break
			}
		}
	}
}

// For is the acceptance of a row.
func (b *Bounds) For(set, shape, mode string) Bound {
	out := Bound{Ratio: Ratio}
	b.Covering(set, shape, mode, func(id string, block registry.Perf) {
		if block.Locked {
			out.LockedBy = append(out.LockedBy, id)
			out.Ratio = min(out.Ratio, block.MaxRatio)
		}
		if block.Exception {
			out.Exception = append(out.Exception, id)
		}
	})
	return out
}
