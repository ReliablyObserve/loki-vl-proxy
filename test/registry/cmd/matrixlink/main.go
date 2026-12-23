// Command matrixlink writes the compatibility matrix report and its JSON from the registry, run from the
// repository root. It is the Go form of conformance/scripts/matrix_link.py.
//
//	matrixlink [--check]
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/matrixlink"
)

func main() {
	check := flag.Bool("check", false, "fail on a missing score test or a pinned version the matrix does not run")
	flag.Parse()
	cfg := matrixlink.Default(".")
	cfg.Check = *check
	code, err := cfg.Run(os.Stdout)
	if err != nil {
		fmt.Fprintln(os.Stderr, "matrixlink:", err)
		os.Exit(1)
	}
	os.Exit(code)
}
