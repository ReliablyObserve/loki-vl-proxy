// Command recordfixtures writes the record-shape fixtures of package
// recordshapes.
//
//	go run ./test/recordshapes/cmd/recordfixtures # rewrite testdata/shape_*.ndjson
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/recordshapes"
)

func main() {
	dir := flag.String("dir", "test/recordshapes/testdata", "fixture directory")
	flag.Parse()
	if err := run(*dir); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, shape := range []string{recordshapes.ShapeText, recordshapes.ShapeJSON, recordshapes.ShapePodJSON} {
		data := recordshapes.JSONLines(recordshapes.Rows(shape, "records-"+shape, base, 6))
		if err := os.WriteFile(filepath.Join(dir, "shape_"+shape+".ndjson"), data, 0o644); err != nil {
			return err
		}
	}
	return nil
}
