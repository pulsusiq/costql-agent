// Package parquet writes deterministic Parquet parts of focus rows.
package parquet

import (
	"context"
	"errors"

	"github.com/pulsusiq/costql-agent/internal/focus"
)

// Version is the agent version written into each part's created_by.
const Version = "dev"

// Part describes one spooled part.
type Part struct {
	N      int
	Path   string
	SHA256 string
	Rows   uint64
	Size   int64
}

// Spooled is a directory of parts.
type Spooled struct {
	FS          FS
	Dir         string
	Count       int
	RowsPerPart uint64
}

// Spool reads the rows once, feeding each to summary and to the open part.
func Spool(ctx context.Context, fs FS, dir string, cols []focus.Column, rowsPerPart uint64, next func() (focus.Row, error), summary *focus.Summary) (*Spooled, error) {
	return nil, errors.New("not built")
}

// Part reads part n's descriptor.
func (s *Spooled) Part(n int) (Part, error) { return Part{}, errors.New("not built") }

// Open opens part n's file.
func (s *Spooled) Open(n int) (File, error) { return nil, errors.New("not built") }

// Remove deletes every part and its descriptor.
func (s *Spooled) Remove() error { return errors.New("not built") }
