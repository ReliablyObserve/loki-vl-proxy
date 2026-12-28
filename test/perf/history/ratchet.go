package history

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/perf/judge"
	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/pyjson"
)

// RatchetName is the file of the rows that were as good as Loki: the same result, answered, and a cold run no slower
// than the one Loki computed. The report only adds to it; an owner removes a row by hand. Cold, never the warm p50:
// Loki's warm time is its results cache.
const RatchetName = "ratchet.json"

type rowKey struct{ Set, Shape, Range string }

func (k rowKey) less(o rowKey) bool {
	if k.Set != o.Set {
		return k.Set < o.Set
	}
	if k.Shape != o.Shape {
		return k.Shape < o.Shape
	}
	return k.Range < o.Range
}

func rowKeyOf(i judge.Item) rowKey {
	return rowKey{judge.Text(i, "set"), judge.Text(i, "shape"), judge.Text(i, "range")}
}

func sortByRow(items []judge.Item) {
	sort.SliceStable(items, func(i, j int) bool { return rowKeyOf(items[i]).less(rowKeyOf(items[j])) })
}

// readRatchet is the rows held and what is wrong with the file, if anything: one that cannot be read holds no rows
// and is left alone. An entry without its set, shape and range is dropped with a warning.
func readRatchet(dir string, warn io.Writer) ([]judge.Item, string, error) {
	data, err := os.ReadFile(filepath.Join(filepath.Clean(dir), RatchetName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, "", nil
	}
	if err != nil {
		return nil, "", err
	}
	v, err := pyjson.Decode(data)
	rows, ok := v.([]any)
	if err == nil && !ok {
		err = errors.New("not a list")
	}
	if err != nil {
		return nil, fmt.Sprintf("%s cannot be read (%v); the ratchet is left alone this run", RatchetName, err), nil
	}
	var good []judge.Item
	for _, r := range rows {
		i, _ := r.(map[string]any)
		complete := i != nil
		for _, k := range []string{"set", "shape", "range"} {
			_, isText := i[k].(string)
			complete = complete && isText
		}
		if complete {
			good = append(good, i)
		}
	}
	if n := len(rows) - len(good); n > 0 {
		_, _ = fmt.Fprintf(warn, "warning: %d entries of %s lack set, shape or range; skipped "+
			"(and dropped when the file is next written)\n", n, RatchetName)
	}
	return good, "", nil
}

// same: "same" and the tolerance pass "same series, sum ±0.24%"; "differs" and "n/a" are not.
func same(parity string) bool { return strings.HasPrefix(parity, "same") }

// failsLikeLoki: an error Loki gives too, with the same result. That is a fix towards Loki, not a new error.
func (r *Row) failsLikeLoki() bool { return r.Status == r.LokiStatus && same(r.Parity) }

// coldSlower: the cold run is slower than one Loki computed, beyond the noise.
func (r *Row) coldSlower() bool {
	return r.Status == judge.OK && r.LokiStatus == judge.OK && r.coldComputed() && slower(r.LokiCold, r.Cold)
}

// lostAtOnce is why a held row is no longer as good as Loki on this line alone. Results are compared only when Loki
// answered: its failure says nothing about the proxy.
func (r *Row) lostAtOnce() string {
	if r.Parity == "differs" && r.LokiStatus == judge.OK {
		return "result differs from Loki"
	}
	if r.Status != judge.OK && !r.failsLikeLoki() {
		return "status " + orNone(r.Status)
	}
	return ""
}

// lost is why a held row is lost. A cold run slower than Loki's counts only when the line before had one too: one
// cold run is one sample.
func (r *Row) lost(old *Row) string {
	if why := r.lostAtOnce(); why != "" {
		return why
	}
	if r.coldSlower() && old != nil && old.coldSlower() {
		return fmt.Sprintf("cold %s → %s against Loki's computed %s → %s, held for two runs", secs(old.Cold), secs(r.Cold),
			secs(old.LokiCold), secs(r.LokiCold))
	}
	return ""
}

// asGoodAsLoki: the row enters the ratchet.
func (r *Row) asGoodAsLoki() bool {
	return same(r.Parity) && r.Status == judge.OK && r.LokiStatus == judge.OK && r.coldComputed() &&
		r.Cold != nil && r.LokiCold != nil && r.Cold.V <= r.LokiCold.V
}

func orNone(s judge.Status) string {
	if s.Text == "" {
		return "none"
	}
	return s.Text
}
