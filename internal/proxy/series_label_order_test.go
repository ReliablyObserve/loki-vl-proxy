package proxy

import (
	"fmt"
	"math"
	"math/rand"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// referenceSeriesOrder is the order of series by label set, ties by key text, sorted in one go.
func referenceSeriesOrder(sets map[string]map[string]string) []string {
	type entry struct {
		key    string
		labels map[string]string
	}
	order := make([]entry, 0, len(sets))
	for key, labels := range sets {
		order = append(order, entry{key, labels})
	}
	slices.SortFunc(order, func(a, b entry) int {
		if c := compareLabelSets(a.labels, b.labels); c != 0 {
			return c
		}
		return strings.Compare(a.key, b.key)
	})
	keys := make([]string, len(order))
	for i, e := range order {
		keys[i] = e.key
	}
	return keys
}

// A label name that is the prefix of another, a value that is the prefix of another and series of one label set
// kept apart give the same order as sorting by label set with the key text as the tie.
func TestSeriesKeysInLabelOrderMatchesTheReferenceOrder(t *testing.T) {
	names := []string{"a", "ab", "b", "level", "level_", "msg", "z", "é", "日"}
	values := []string{"", "x", "xy", "x y", "x!", "y", "10", "9", "x\x02", "x\x01y", "é", "éa", "日本", "日", "\xff", "\xffa"}
	rng := rand.New(rand.NewSource(7))
	for round := 0; round < 200; round++ {
		sets := map[string]map[string]string{}
		for i := 0; i < 1+rng.Intn(60); i++ {
			labels := map[string]string{}
			for _, name := range names {
				if rng.Intn(3) == 0 {
					labels[name] = values[rng.Intn(len(values))]
				}
			}
			// Several series of one label set differ in a key part that is not a label.
			sets[fmt.Sprintf("%v#%d", labels, rng.Intn(4))] = labels
		}
		got := keysInLabelOrder(sets)
		want := referenceSeriesOrder(sets)
		if !slices.Equal(got, want) {
			t.Fatalf("round %d: order differs\n got  %q\n want %q", round, got, want)
		}
		// The order by comparing label sets (the order written before the text of a label set) is the same order.
		if compared := seriesKeysInLabelOrderCompared(sets, func(m map[string]string) map[string]string { return m }); !slices.Equal(got, compared) {
			t.Fatalf("round %d: the text order differs from the compared order\n got  %q\n want %q", round, got, compared)
		}
	}
}

// A label value that holds the byte the text of a label set is separated by is ordered by comparing label sets.
func TestSeriesKeysInLabelOrderWithControlBytes(t *testing.T) {
	sets := map[string]map[string]string{
		`{a="x\u0001"}`: {"a": "x\x01"},
		`{a="x"}`:       {"a": "x"},
		`{a="x\u0002"}`: {"a": "x\x02"},
		`{a="x y"}`:     {"a": "x y"},
	}
	if got, want := keysInLabelOrder(sets), referenceSeriesOrder(sets); !slices.Equal(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func benchmarkSeriesSets(n int) map[string]map[string]string {
	sets := make(map[string]map[string]string, n)
	for i := 0; i < n; i++ {
		labels := map[string]string{"level": "info", "detected_level": "info", "service_name": "svc", "msg": fmt.Sprintf("message %06d", i)}
		sets[fmt.Sprintf("{detected_level=\"info\",level=\"info\",msg=\"message %06d\",service_name=\"svc\"}", i)] = labels
	}
	return sets
}

// benchmarkPrefixSets are series of which a few have a label set that is the prefix of the others' and a value that
// continues another with a byte below the closing quote: the text of the keys is not the label order.
func benchmarkPrefixSets(n int) map[string]map[string]string {
	sets := benchmarkSeriesSets(n)
	for i := 0; i < n; i += 50 {
		sets[fmt.Sprintf("{detected_level=\"info\",level=\"info\",msg=\"message %06d x\"}", i)] = map[string]string{"level": "info", "detected_level": "info", "msg": fmt.Sprintf("message %06d x", i)}
	}
	return sets
}

func BenchmarkSeriesKeysInLabelOrder(b *testing.B) {
	for _, tc := range []struct {
		name string
		sets map[string]map[string]string
	}{{"text-ordered", benchmarkSeriesSets(100000)}, {"prefix-sets", benchmarkPrefixSets(100000)}} {
		b.Run(tc.name, func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				keysInLabelOrder(tc.sets)
			}
		})
	}
}

// BenchmarkSeriesKeysTextOrder is the plain sort of the keys' text (the order before the label order was asked).
func BenchmarkSeriesKeysTextOrder(b *testing.B) {
	sets := benchmarkSeriesSets(100000)
	for i := 0; i < b.N; i++ {
		keys := make([]string, 0, len(sets))
		for key := range sets {
			keys = append(keys, key)
		}
		sort.Strings(keys)
	}
}

// A whole number is written by its integer text and anything else by the shortest digits, the same bytes as
// strconv.AppendFloat's 'f' format for every value.
func TestAppendFloatPlainMatchesStrconv(t *testing.T) {
	rng := rand.New(rand.NewSource(11))
	values := []float64{0, 1, -1, 2, 10, 100, 1e6, 1e15, 1 << 52, 1<<53 - 1, 1 << 53, 1<<53 + 2, 1e21, 1e22, 0.5, -0.5, 1.5, 0.1, 1e-7, 123456789.125, math.Copysign(0, -1), math.MaxFloat64}
	for i := 0; i < 20000; i++ {
		switch i % 4 {
		case 0:
			values = append(values, float64(rng.Int63n(1<<53)))
		case 1:
			values = append(values, float64(rng.Int63n(1<<62))*float64(1-2*rng.Intn(2)))
		case 2:
			values = append(values, rng.NormFloat64()*math.Pow(10, float64(rng.Intn(30)-10)))
		default:
			values = append(values, float64(rng.Intn(100000))/float64(1+rng.Intn(8)))
		}
	}
	for _, f := range values {
		if got, want := string(appendFloatPlain(nil, f)), string(strconv.AppendFloat(nil, f, 'f', -1, 64)); got != want {
			t.Fatalf("appendFloatPlain(%v) = %q, want %q", f, got, want)
		}
	}
}

func BenchmarkAppendFloatWholeNumbers(b *testing.B) {
	values := make([]float64, 1024)
	for i := range values {
		values[i] = float64(1 + i*37%5000)
	}
	b.Run("plain", func(b *testing.B) {
		buf := make([]byte, 0, 32)
		for i := 0; i < b.N; i++ {
			buf = appendFloatPlain(buf[:0], values[i&1023])
		}
	})
	b.Run("strconv", func(b *testing.B) {
		buf := make([]byte, 0, 32)
		for i := 0; i < b.N; i++ {
			buf = strconv.AppendFloat(buf[:0], values[i&1023], 'f', -1, 64)
		}
	})
}
