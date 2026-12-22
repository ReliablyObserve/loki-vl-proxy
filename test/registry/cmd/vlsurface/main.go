// Command vlsurface recomputes which VictoriaLogs constructs the proxy emits in an existing
// LogsQL-surface inventory, without the network:
//
//	vlsurface --offline conformance/registry/generated/vl/logsql-surface.json
//
// It is the Go form of `sync_vl_surface.py --offline` and prints the same line. The source tree is the
// working directory, as for the script.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/vlsurface"
)

func main() {
	path := flag.String("offline", "", "the inventory to refresh from the source tree in the working directory")
	flag.Parse()
	if *path == "" {
		fmt.Fprintln(os.Stderr, "usage: vlsurface --offline <logsql-surface.json>")
		os.Exit(2)
	}
	total, used, err := vlsurface.Refresh(".", *path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "vlsurface:", err)
		os.Exit(1)
	}
	fmt.Println(vlsurface.Summary(*path, used, total))
}
