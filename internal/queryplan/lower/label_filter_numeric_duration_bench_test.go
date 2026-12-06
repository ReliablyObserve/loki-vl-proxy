package lower

import "testing"

// benchDurationQueries are duration comparisons after a json or logfmt parser, ordering and equality, on a plain and
// an inner-underscore name, a log query and the metric of the A/B shape NG5.
var benchDurationQueries = []string{
	`{app="a"} | json | latency > 5s`,
	`{app="a"} | logfmt | ttl <= 1h`,
	`{app="a"} | json | resp_latency >= 250ms`,
	`{app="a"} | json | latency == 5s`,
	`sum(count_over_time({app="a"} | json | status >= 1s [1m]))`,
	`sum by (method) (rate({app="a"} | logfmt | latency < 100ms [5m]))`,
}

// The plan on duration comparisons: text to LogsQL text through Parse, Build, Resolve and Plan.
func BenchmarkDurationQueriesLowered(b *testing.B) {
	benchLoweredQueries(b, benchDurationQueries)
}
