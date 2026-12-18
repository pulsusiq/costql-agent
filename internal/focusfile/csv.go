// Package focusfile reads a FOCUS file into focus rows, one row at a time.
package focusfile

import (
	"errors"

	"github.com/pulsusiq/costql-agent/internal/focus"
)

// Reader yields a FOCUS file's rows over its columns in byte order of name.
type Reader interface {
	Columns() []focus.Column
	// Next returns the next row, valid until the next call, or io.EOF.
	Next() (focus.Row, error)
	Close() error
}

// Open opens a FOCUS file by its extension: .csv.
func Open(path string) (Reader, error) { return nil, errors.New("not built") }
