// Command census writes the census of what the proof pipeline claims (conformance/reports/census.md and
// conformance/registry/generated/census.json), or compares two censuses with --diff OLD NEW. Run it from the
// repository root. It is the Go form of conformance/scripts/census.py.
package main

import (
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/census"
)

func main() { os.Exit(census.Run(".", os.Args[1:], os.Stdout, os.Stderr)) }
