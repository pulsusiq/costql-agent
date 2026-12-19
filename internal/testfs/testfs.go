// Package testfs writes a test's files inside the directory meant for them: every
// write goes through an os.Root, so a name cannot leave that directory.
package testfs

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/closing"
)

// WriteFile writes b to path's base name inside path's directory.
func WriteFile(path string, b []byte) (err error) {
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer func() { err = closing.With(err, root) }()
	return root.WriteFile(filepath.Base(path), b, 0o600)
}

// Write writes b to name inside dir and returns its path; a failure fails t.
func Write(t testing.TB, dir, name string, b []byte) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := WriteFile(p, b); err != nil {
		t.Fatal(err)
	}
	return p
}

// RemoveAll removes name and everything under it inside dir.
func RemoveAll(dir, name string) (err error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return err
	}
	defer func() { err = closing.With(err, root) }()
	return root.RemoveAll(name)
}
