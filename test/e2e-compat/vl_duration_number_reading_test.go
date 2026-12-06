//go:build e2e

package e2e_compat

import (
	"fmt"
	"net/http"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/internal/queryplan/lower"
)

// The duration form of a numeric label filter (lower.DurationConversionFailureFilter) marks the values Loki fails to
// convert with one number parse and substring tests instead of a regexp of Loki's syntax on every row. That holds
// only while VictoriaLogs reads a number with a lower case s, m or h as a duration of digits, one dot and its units
// (ns, µs, ms, s, m, h, d, w, y), with digit separators and an optional minus and nothing else: a release that reads
// more (a plus sign, us) or other units would make the two filters select other rows. The live VictoriaLogs of the
// stack must select the same rows with both over spellings around each of those readings.
//
// conformance: vl-duration-number-reading, semantics/label-filter-numeric-error-label
func TestVLCapability_DurationNumberReading(t *testing.T) {
	spellings := []string{
		"5s", "1.5h", "1h30m", "250ms", "5µs", "5μs", "5us", "5ns", "-5s", "+5s", "05s", "1.s", ".5s", "0", "+0", "-0", "00",
		"0.0", "400", "1e3", "1e3s", "1_0s", "1d", "1d2h", "1w", "1y", "inf", "Inf", "NaN", "1KB", "5MB", "1KiB",
		"2024-01-01T00:00:00Z", "10.0.0.1", "5 ms", " 5s", "5S", "5mss", "1hh", "h", "ms", "1.5.5s", "1h-1m", "--1h",
		"99999999999999999999h", "2562048h", "abc", "٥s", "",
	}
	unique := fmt.Sprintf("durread%d", time.Now().UnixNano())
	stamp := time.Now().Add(-2 * time.Minute).UTC()
	for i, v := range spellings {
		line := fmt.Sprintf(`{"d":%q,"i":%d}`, v, i)
		tenantLabelIngest(t, map[string]string{"_time": stamp.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano), "_msg": line, "app": unique}, "app", "0")
	}
	forceVLFlush(t)
	selector := `app:="` + unique + `"`
	deadline := time.Now().Add(30 * time.Second)
	for {
		if _, msgs := vlLogsqlQuery(t, selector, ""); len(msgs) == len(spellings) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("ingested rows did not become searchable")
		}
		time.Sleep(500 * time.Millisecond)
	}
	read := func(filter string) []string {
		status, msgs := vlLogsqlQuery(t, selector+" | unpack_json fields (d) | filter "+filter, "")
		if status != http.StatusOK {
			t.Fatalf("%s: status %d", filter, status)
		}
		slices.Sort(msgs)
		return msgs
	}
	cheap := read(lower.DurationConversionFailureFilter("d"))
	plain := read(`-d:="" -d:~` + fmt.Sprintf("%q", lower.DurationSyntax))
	if !slices.Equal(cheap, plain) {
		t.Fatalf("the duration form selects %v, Loki's syntax %v", cheap, plain)
	}
	// Loki's syntax itself: every present value outside it, as Go's duration parser refuses it.
	syntax := regexp.MustCompile(lower.DurationSyntax)
	want := 0
	for _, v := range spellings {
		if v != "" && !syntax.MatchString(v) {
			want++
		}
	}
	if len(plain) != want {
		t.Fatalf("VictoriaLogs selects %d values outside Loki's duration syntax, want %d: %v", len(plain), want, plain)
	}
}
