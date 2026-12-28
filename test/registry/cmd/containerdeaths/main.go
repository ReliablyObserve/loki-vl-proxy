// Command containerdeaths reads Docker's events of one container on standard input and writes how its processes ended
// as JSON (bench/ab/stack.py), as test/registry/containerdeaths describes.
package main

import (
	"os"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/registry/containerdeaths"
)

func main() {
	os.Exit(containerdeaths.Run(os.Stdin, os.Stdout))
}
