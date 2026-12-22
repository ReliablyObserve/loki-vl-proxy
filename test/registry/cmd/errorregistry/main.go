// Command errorregistry writes the error compatibility registry (one item per Loki error message, the route x error
// kind matrix, the scores and the published page), run from the repository root. It is the Go form of
// conformance/scripts/error_registry.py.
//
//	errorregistry [--check [--base-text FILE]]
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/errorregistry"
)

func main() {
	check := flag.Bool("check", false, "fail when a generated file is stale, a message has no item, or a cell lost a check")
	base := flag.String("base-text", "", "the base branch's error-coverage.json, to fail on a cell that lost a check")
	dump := flag.Bool("dump", false, "write the typed messages and the recorded answers as JSON")
	flag.Parse()
	if *dump {
		if err := errorregistry.Dump(".", os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, "errorregistry:", err)
			os.Exit(1)
		}
		return
	}
	os.Exit(errorregistry.Run(".", *check, *base, os.Stdout, os.Stderr))
}
