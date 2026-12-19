// Package parquet writes deterministic Parquet parts of focus rows.
package parquet

import (
	"io"

	pq "github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/snappy"

	"github.com/pulsusiq/costql-agent/internal/focus"
)

// Version is the agent version written into each part's created_by.
const Version = "dev"

// A row group ends at RowGroupRows rows or RowGroupBytes of values, whichever comes first.
const (
	RowGroupRows  = 16384
	RowGroupBytes = 8 << 20
)

// PageBytes is each column's page buffer. The writer holds one per column, so
// a full-width file of 69 columns holds 69 of them; at the library's default
// of 256 KiB those alone pass 17 MiB.
const PageBytes = 32 << 10

// Schema is a part's schema: the columns in byte order of name, every one OPTIONAL.
func Schema(cols []focus.Column) *pq.Schema {
	g := pq.Group{}
	for _, c := range cols {
		var n pq.Node
		switch c.Kind {
		case focus.Decimal:
			n = pq.Decimal(12, 38, pq.FixedLenByteArrayType(16))
		case focus.DateTime:
			n = pq.TimestampAdjusted(pq.Microsecond, true)
		default:
			n = pq.String()
		}
		g[c.Name] = pq.Optional(n)
	}
	return pq.NewSchema(string(focus.CostAndUsage), g)
}

type createdBy struct{}

func (createdBy) ConfigureWriter(c *pq.WriterConfig) { c.CreatedBy = "costql-agent " + Version }

// Writer writes one part.
type Writer struct {
	w     *pq.GenericWriter[any]
	cols  []focus.Column
	row   pq.Row
	b16   [][16]byte
	rows  int
	bytes int
}

// NewWriter starts a part over cols, which are in byte order of name.
func NewWriter(out io.Writer, cols []focus.Column) *Writer {
	return &Writer{
		w:    pq.NewGenericWriter[any](out, Schema(cols), pq.Compression(&snappy.Codec{}), pq.PageBufferSize(PageBytes), createdBy{}),
		cols: cols,
		b16:  make([][16]byte, len(cols)),
	}
}

// valueBytes is what a value adds to its row group: its text, or its fixed width.
func valueBytes(c focus.Column, v *focus.Value) int {
	switch {
	case v.Null:
		return 0
	case c.Kind == focus.Decimal:
		return 16
	case c.Kind == focus.DateTime:
		return 8
	}
	return len(v.Text)
}

// Write adds a row, first ending the row group if the row would take it past either limit.
func (w *Writer) Write(row focus.Row) error {
	size := 0
	for i := range w.cols {
		size += valueBytes(w.cols[i], &row[i])
	}
	if w.rows > 0 && (w.rows == RowGroupRows || w.bytes+size > RowGroupBytes) {
		if err := w.w.Flush(); err != nil {
			return err
		}
		w.rows, w.bytes = 0, 0
	}
	w.row = w.row[:0]
	for i, c := range w.cols {
		v := &row[i]
		if v.Null {
			w.row = append(w.row, pq.NullValue().Level(0, 0, i))
			continue
		}
		var pv pq.Value
		switch c.Kind {
		case focus.Decimal:
			w.b16[i] = v.Dec.Bytes()
			pv = pq.FixedLenByteArrayValue(w.b16[i][:])
		case focus.DateTime:
			pv = pq.Int64Value(v.Micros)
		default:
			pv = pq.ByteArrayValue([]byte(v.Text))
		}
		w.row = append(w.row, pv.Level(0, 1, i))
	}
	if _, err := w.w.WriteRows([]pq.Row{w.row}); err != nil {
		return err
	}
	w.rows++
	w.bytes += size
	return nil
}

// Close ends the part.
func (w *Writer) Close() error { return w.w.Close() }
