package parquet

import (
	"io"
	"os"
	"path/filepath"
)

// File is an open spool file.
type File interface {
	io.Reader
	io.Writer
	io.Closer
	Sync() error
	Stat() (os.FileInfo, error)
}

// FS is every file operation of the spool, so a test can fail any one of them.
type FS interface {
	MkdirAll(path string, perm os.FileMode) error
	MkdirTemp(dir, pattern string) (string, error)
	Create(name string) (File, error)
	Open(name string) (File, error)
	Rename(oldpath, newpath string) error
	Remove(name string) error
	RemoveAll(path string) error
}

// OS is the operating system's file system.
var OS FS = osFS{}

type osFS struct{}

func (osFS) MkdirAll(p string, m os.FileMode) error { return os.MkdirAll(p, m) }
func (osFS) MkdirTemp(d, p string) (string, error)  { return os.MkdirTemp(d, p) }
func (osFS) Open(n string) (File, error)            { return os.Open(filepath.Clean(n)) }
func (osFS) Rename(o, n string) error               { return os.Rename(o, n) }
func (osFS) Remove(n string) error                  { return os.Remove(n) }
func (osFS) RemoveAll(p string) error               { return os.RemoveAll(p) }

// Create makes a file that its owner alone can read: parts are bills, and the state names accounts.
func (osFS) Create(n string) (File, error) {
	return os.OpenFile(filepath.Clean(n), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o600)
}
