// Package rootio reads and writes files that a command's caller names.
//
// Each helper opens the directory of the file as an os.Root and names the file relative to it, so a link there can
// not lead to a file outside that directory.
package rootio

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// ReadFile is os.ReadFile for p.
func ReadFile(p string) ([]byte, error) {
	r, err := os.OpenRoot(filepath.Dir(p))
	if err != nil {
		return nil, err
	}
	defer func() { _ = r.Close() }()
	return r.ReadFile(filepath.Base(p))
}

// WriteFile writes p, and creates it when it is missing.
func WriteFile(p string, data []byte, perm fs.FileMode) error {
	return write(p, data, os.O_TRUNC, perm)
}

// AppendFile adds data at the end of p, which it creates when it is missing.
func AppendFile(p string, data []byte, perm fs.FileMode) error {
	return write(p, data, os.O_APPEND, perm)
}

func write(p string, data []byte, flag int, perm fs.FileMode) error {
	r, err := os.OpenRoot(filepath.Dir(p))
	if err != nil {
		return err
	}
	defer func() { _ = r.Close() }()
	f, err := r.OpenFile(filepath.Base(p), flag|os.O_CREATE|os.O_WRONLY, perm)
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	return errors.Join(err, f.Close())
}
