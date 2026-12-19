// Package focusfile reads a FOCUS file into focus rows, one row at a time.
package focusfile

import (
	"bufio"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/pulsusiq/costql-agent/internal/closing"
	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/focus"
)

// Reader yields a FOCUS file's rows over its columns in byte order of name.
type Reader interface {
	Columns() []focus.Column
	// Next returns the next row, valid until the next call, or io.EOF.
	Next() (focus.Row, error)
	Close() error
}

// Input errors, each inside a focus.CellError naming the row (0: the header) and column.
var (
	ErrEmpty      = errors.New("an empty file")
	ErrUnknown    = errors.New("neither a FOCUS 1.5 Cost and Usage column nor x_")
	ErrRepeated   = errors.New("a column named twice")
	ErrFieldCount = errors.New("another number of fields than the header")
	ErrTimestamp  = errors.New("not an RFC 3339 time in UTC (Z) to microseconds")
)

// Open opens a FOCUS file by its extension: .csv.
func Open(path string) (Reader, error) {
	if !strings.HasSuffix(path, ".csv") {
		return nil, fmt.Errorf("%s: only .csv files are read", path)
	}
	f, err := os.Open(filepath.Clean(path))
	if err != nil {
		return nil, err
	}
	r, err := NewCSV(f)
	if err != nil {
		return nil, closing.With(err, f)
	}
	return r, nil
}

// NewCSV reads CSV from f, which Close closes.
func NewCSV(f io.ReadCloser) (Reader, error) { return newCSV(f) }

type csvReader struct {
	f    io.Closer
	r    *csv.Reader
	cols []focus.Column
	perm []int // column i of cols is field perm[i] of a record
	row  focus.Row
	ord  uint64
}

// bom is UTF-8's byte-order mark, dropped before the header is parsed.
const bom = "\xef\xbb\xbf"

func newCSV(f io.ReadCloser) (*csvReader, error) {
	br := bufio.NewReader(f)
	if b, err := br.Peek(len(bom)); err == nil && string(b) == bom {
		if _, err := br.Discard(len(bom)); err != nil {
			return nil, &focus.CellError{Err: err}
		}
	}
	r := csv.NewReader(br)
	r.ReuseRecord = true
	hdr, err := r.Read()
	if err == io.EOF {
		return nil, &focus.CellError{Err: ErrEmpty}
	}
	if err != nil {
		return nil, &focus.CellError{Err: err}
	}
	names := append([]string(nil), hdr...)
	idx := make(map[string]int, len(names))
	for i, n := range names {
		if _, dup := idx[n]; dup {
			return nil, &focus.CellError{Column: n, Err: ErrRepeated}
		}
		idx[n] = i
	}
	sorted := append([]string(nil), names...)
	sort.Strings(sorted)
	c := &csvReader{f: f, r: r, row: make(focus.Row, len(sorted))}
	for _, n := range sorted {
		col, ok := focus.Lookup(n)
		if !ok {
			return nil, &focus.CellError{Column: n, Err: ErrUnknown}
		}
		c.cols = append(c.cols, col)
		c.perm = append(c.perm, idx[n])
	}
	return c, nil
}

func (c *csvReader) Columns() []focus.Column { return c.cols }

func (c *csvReader) Close() error { return c.f.Close() }

func (c *csvReader) Next() (focus.Row, error) {
	rec, err := c.r.Read()
	if err == io.EOF {
		return nil, io.EOF
	}
	c.ord++
	if errors.Is(err, csv.ErrFieldCount) {
		return nil, &focus.CellError{Row: c.ord, Err: ErrFieldCount}
	}
	if err != nil {
		return nil, &focus.CellError{Row: c.ord, Err: err}
	}
	for i, col := range c.cols {
		s, v := rec[c.perm[i]], &c.row[i]
		*v = focus.Value{Null: s == ""}
		if v.Null {
			continue
		}
		switch col.Kind {
		case focus.Decimal:
			d, err := dec.Parse(s)
			if err != nil {
				return nil, &focus.CellError{Row: c.ord, Column: col.Name, Err: err}
			}
			v.Dec, v.Text = d, d.String()
		case focus.DateTime:
			us, err := parseTime(s)
			if err != nil {
				return nil, &focus.CellError{Row: c.ord, Column: col.Name, Err: err}
			}
			v.Micros, v.Text = us, focus.FormatMicros(us)
		default:
			v.Text = s
		}
	}
	return c.row, nil
}

// parseTime reads RFC 3339 ending Z, with at most six fractional digits.
func parseTime(s string) (int64, error) {
	if !strings.HasSuffix(s, "Z") || len(s) > 20 && s[19] == '.' && len(s)-21 > 6 {
		return 0, ErrTimestamp
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return 0, ErrTimestamp
	}
	return t.UnixMicro(), nil
}
