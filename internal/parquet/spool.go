package parquet

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"path/filepath"

	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/focus"
)

// Part describes one spooled part.
type Part struct {
	N      int
	Path   string
	SHA256 string
	Rows   uint64
	Size   int64
}

// Spooled is a directory of parts: part-<n>.parquet, each with part-<n>.sha256
// holding its SHA-256 and row count.
type Spooled struct {
	FS          FS
	Dir         string
	Count       int
	RowsPerPart uint64
}

func (s *Spooled) path(n int, ext string) string {
	return filepath.Join(s.Dir, fmt.Sprintf("part-%d.%s", n, ext))
}

// open is the part being written.
type open struct {
	n    int
	f    File
	sum  hash.Hash
	buf  *bufio.Writer
	w    *Writer
	rows uint64
}

// Spool reads the rows once, checking ctx at every row: each goes to summary
// and to the open part, which closes at rowsPerPart rows.
func Spool(ctx context.Context, fs FS, dir string, cols []focus.Column, rowsPerPart uint64, next func() (focus.Row, error), summary *focus.Summary) (*Spooled, error) {
	if rowsPerPart == 0 {
		return nil, errors.New("rows per part is 0")
	}
	s := &Spooled{FS: fs, Dir: dir, RowsPerPart: rowsPerPart}
	var cur *open
	fail := func(err error) (*Spooled, error) {
		if cur != nil {
			err = closing.With(err, cur.f)
		}
		return nil, err
	}
	for {
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		row, err := next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fail(err)
		}
		if err := summary.Add(row); err != nil {
			return fail(err)
		}
		if cur == nil {
			n := s.Count + 1
			f, err := fs.Create(s.path(n, "tmp"))
			if err != nil {
				return fail(err)
			}
			cur = &open{n: n, f: f, sum: sha256.New()}
			cur.buf = bufio.NewWriterSize(io.MultiWriter(f, cur.sum), 1<<16)
			cur.w = NewWriter(cur.buf, cols)
		}
		if err := cur.w.Write(row); err != nil {
			return fail(err)
		}
		if cur.rows++; cur.rows == rowsPerPart {
			if err := s.close(cur); err != nil {
				return fail(err)
			}
			cur = nil
		}
	}
	if cur != nil {
		if err := s.close(cur); err != nil {
			return fail(err)
		}
	}
	return s, nil
}

// close ends a part: written, synced, renamed, and its descriptor written.
func (s *Spooled) close(p *open) error {
	if err := p.w.Close(); err != nil {
		return err
	}
	if err := p.buf.Flush(); err != nil {
		return err
	}
	if err := p.f.Sync(); err != nil {
		return err
	}
	if err := p.f.Close(); err != nil {
		return err
	}
	if err := s.FS.Rename(s.path(p.n, "tmp"), s.path(p.n, "parquet")); err != nil {
		return err
	}
	d, err := s.FS.Create(s.path(p.n, "sha256"))
	if err != nil {
		return err
	}
	if _, err := fmt.Fprintf(d, "%s %d\n", hex.EncodeToString(p.sum.Sum(nil)), p.rows); err != nil {
		return closing.With(err, d)
	}
	if err := d.Close(); err != nil {
		return err
	}
	s.Count = p.n
	return nil
}

// Part reads part n's descriptor and size.
func (s *Spooled) Part(n int) (_ Part, err error) {
	p := Part{N: n, Path: s.path(n, "parquet")}
	d, err := s.FS.Open(s.path(n, "sha256"))
	if err != nil {
		return Part{}, err
	}
	defer closing.Into(&err, d)
	if _, err := fmt.Fscanf(d, "%64s %d\n", &p.SHA256, &p.Rows); err != nil {
		return Part{}, fmt.Errorf("part %d descriptor: %w", n, err)
	}
	f, err := s.FS.Open(p.Path)
	if err != nil {
		return Part{}, err
	}
	defer closing.Into(&err, f)
	fi, err := f.Stat()
	if err != nil {
		return Part{}, err
	}
	p.Size = fi.Size()
	return p, nil
}

// Total is Count as the wire numbers parts: 1…Total.
func (s *Spooled) Total() uint64 {
	if s.Count < 0 {
		return 0
	}
	return uint64(s.Count)
}

// Index is wire part number n as a part of this spool; an error outside 1…Total.
func (s *Spooled) Index(n uint64) (int, error) {
	if n == 0 || n > s.Total() || n > math.MaxInt {
		return 0, fmt.Errorf("part %d: the spool holds parts 1 to %d", n, s.Count)
	}
	return int(n), nil
}

// Open opens part n's file.
func (s *Spooled) Open(n int) (File, error) { return s.FS.Open(s.path(n, "parquet")) }

// Remove deletes every part and its descriptor.
func (s *Spooled) Remove() error {
	for n := 1; n <= s.Count; n++ {
		for _, ext := range []string{"parquet", "sha256"} {
			if err := s.FS.Remove(s.path(n, ext)); err != nil {
				return err
			}
		}
	}
	s.Count = 0
	return nil
}
