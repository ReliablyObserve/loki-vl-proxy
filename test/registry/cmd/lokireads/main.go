// Command lokireads waits for the A/B's seed to leave Loki's memory and refuses a Loki that reads a line twice, as
// test/registry/lokireads describes (bench/ab/stack.py).
package main

import (
	"fmt"
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/lokireads"
)

func main() {
	if err := lokireads.Run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
