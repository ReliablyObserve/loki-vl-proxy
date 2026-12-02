//go:build e2e

package e2e_compat

import (
	"fmt"
	"strconv"
	"testing"
	"time"
)

// A metric grouped by detected_level over `| logfmt` goes to the raw-row evaluator of the ordered metric plan when the
// selector holds a line Loki and VictoriaLogs read differently, such as a quoted value with an escaped quote. The
// evaluator kept the escaped text (`ab\"cd`) and lost every key after it, so the filter on ID and the filter on a
// later key (caller) kept no line or too few, where Loki decodes the value with JSON's escapes and reads the rest of
// the line (semantics/ordered-logfmt-escaped-quote). Over a stream of such lines and plain logfmt lines, each shape
// answers Loki's series and values at an instant and over a range.
//
// conformance: semantics/ordered-logfmt-escaped-quote, loki_api_v1_query_range, loki_api_v1_query
func TestCompat_OrderedLogfmtEscapedQuoteLikeLoki(t *testing.T) {
	shapes := []string{
		`level=info msg="handled \"q\" path=/x" ID="ab\"cd" host_id=h-1 caller=handler1.go:1`,
		`level=warn msg=request ID="ab\"cd" host_id=h-2 caller=handler1.go:1`,
		`level=error msg=request ID=0xV host_id=h-1 caller=handler0.go:1`,
		`level=debug msg="a \"b\" c" ID="0xab cd" host_id=h-0 caller=handler1.go:1`,
		`level=info msg=plain ID=x%d host_id=h-3 caller=handler2.go:1`,
	}
	now := time.Now().UTC().Truncate(time.Second)
	app := fmt.Sprintf("logfmtescape%d", time.Now().UnixNano())
	var lines []string
	for i := 0; i < 240; i++ {
		line := shapes[i%len(shapes)]
		if i%len(shapes) == len(shapes)-1 {
			line = fmt.Sprintf(line, i)
		}
		lines = append(lines, line)
	}
	stream := streamDef{Labels: map[string]string{"app": app}, Lines: lines, Interval: 5 * time.Second}
	start := now.Add(-20 * time.Minute)
	pushStream(t, start, stream)
	forceVLFlush(t)
	selector := fmt.Sprintf(`{app=%q}`, app)
	waitForFixtureOnBothBackends(t, fmt.Sprintf("app:=%q", app), selector, start.Add(-time.Second), stream.lineTime(start, len(lines)-1), len(lines))

	for i, query := range []string{
		`sum by (detected_level) (count_over_time(` + selector + ` | logfmt | ID="ab\"cd" [1m]))`,
		`sum by (level, detected_level) (count_over_time(` + selector + ` | logfmt | ID="ab\"cd" | drop __error__, __error_details__ [1m]))`,
		`sum by (detected_level) (count_over_time(` + selector + ` | logfmt | caller="handler1.go:1" [1m]))`,
		`sum by (detected_level, host_id) (count_over_time(` + selector + ` | logfmt | host_id!="" [1m]))`,
		`sum by (detected_level) (count_over_time(` + selector + ` | logfmt | ID="0xV" [1m]))`,
		`sum by (detected_level) (rate(` + selector + ` | logfmt | ID="ab\"cd" [1m]))`,
		`sum by (detected_level) (bytes_over_time(` + selector + ` | logfmt | ID="ab\"cd" [1m]))`,
		`sum by (detected_level) (count_over_time(` + selector + ` | logfmt | ID=~"ab\".*" [1m]))`,
		`sum by (detected_level) (count_over_time(` + selector + ` | logfmt | msg="handled \"q\" path=/x" [1m]))`,
	} {
		for _, endpoint := range []string{"query", "query_range"} {
			t.Run(endpoint+"/"+strconv.Itoa(i), func(t *testing.T) {
				unpackAgainstLoki(t, query, endpoint, now)
			})
		}
	}
}
