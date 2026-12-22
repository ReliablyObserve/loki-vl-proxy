// Command syncerrors lists the places the proxy writes a client-facing error and writes the generated errors file and
// a registry item per status without one, run from the repository root. It is the Go form of
// conformance/scripts/sync_errors.py.
package main

import (
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/syncerrors"
)

func main() { os.Exit(syncerrors.Run(".", os.Stdout, os.Stderr)) }
