// Command refvalid decides whether a Loki read of the A/B harness is an unavailable reference
// (bench/ab/perf_matrix.py). It reads one JSON request on standard input and writes one JSON answer, as
// test/registry/refvalid describes.
package main

import (
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/refvalid"
)

func main() {
	os.Exit(refvalid.Run(os.Stdin, os.Stdout))
}
