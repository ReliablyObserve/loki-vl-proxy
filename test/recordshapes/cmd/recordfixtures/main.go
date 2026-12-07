// Command recordfixtures writes the record-shape fixtures of package
// recordshapes, and imports other jsonline fixtures after an anonymization
// check.
//
//	go run ./test/recordshapes/cmd/recordfixtures                 # rewrite testdata/shape_*.ndjson
//	go run ./test/recordshapes/cmd/recordfixtures -import a.ndjson # check a.ndjson, copy it to testdata/
//
// An imported file is copied only when recordshapes.Check accepts every byte
// of it; -anonymize first replaces every value of the fields it names (comma
// separated) with recordshapes.Anonymize.
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/ReliablyObserve/Loki-VL-proxy/test/recordshapes"
)

func main() {
	dir := flag.String("dir", "test/recordshapes/testdata", "fixture directory")
	imports := flag.String("import", "", "comma-separated jsonline files to check and copy into -dir")
	anonymize := flag.String("anonymize", "", "comma-separated field names whose values are replaced before the check")
	salt := flag.String("salt", "record-shapes", "salt of the anonymization")
	flag.Parse()
	if err := run(*dir, *imports, *anonymize, *salt); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(dir, imports, anonymize, salt string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	if imports == "" {
		base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		for _, shape := range []string{recordshapes.ShapeText, recordshapes.ShapeJSON, recordshapes.ShapePodJSON} {
			data := recordshapes.JSONLines(recordshapes.Rows(shape, "records-"+shape, base, 6))
			if err := recordshapes.Check(data); err != nil {
				return fmt.Errorf("shape %s: %w", shape, err)
			}
			if err := os.WriteFile(filepath.Join(dir, "shape_"+shape+".ndjson"), data, 0o644); err != nil {
				return err
			}
		}
		return nil
	}
	fields := map[string]bool{}
	for _, f := range strings.Split(anonymize, ",") {
		if f = strings.TrimSpace(f); f != "" {
			fields[f] = true
		}
	}
	for _, path := range strings.Split(imports, ",") {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		rows, err := recordshapes.ParseJSONLines(data)
		if err != nil {
			return fmt.Errorf("%s: %w", path, err)
		}
		for _, row := range rows {
			for k, v := range row {
				if fields[k] {
					row[k] = recordshapes.Anonymize(v, salt)
				}
			}
		}
		out := recordshapes.JSONLines(rows)
		if err := recordshapes.Check(out); err != nil {
			return fmt.Errorf("%s not copied: %w", path, err)
		}
		if err := os.WriteFile(filepath.Join(dir, "imported_"+filepath.Base(path)), out, 0o644); err != nil { // #nosec G703 -- recording tool run by hand: the operator names the directory, the file name is the base of the import
			return err
		}
	}
	return nil
}
