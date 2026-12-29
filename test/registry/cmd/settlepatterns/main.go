// Command settlepatterns waits for the pattern state and history work a selector's short window started in each
// proxy (bench/ab/perf_matrix.py --settle-pattern-history). It reads one JSON request on standard input and writes
// one JSON answer, as test/registry/settlepatterns describes. It is the Go form of settle_pattern_history.
package main

import (
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/settlepatterns"
)

func main() {
	os.Exit(settlepatterns.Run(os.Stdin, os.Stdout, settlepatterns.RealEnv()))
}
