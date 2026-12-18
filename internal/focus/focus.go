// Package focus holds the FOCUS 1.5 columns, the canonical line of a row,
// the content hash and the control totals.
package focus

import (
	"fmt"

	"github.com/pulsusiq/costql-agent/internal/dec"
)

// Dataset names a FOCUS dataset.
type Dataset string

// CostAndUsage is the FOCUS Cost and Usage dataset.
const CostAndUsage Dataset = "CostAndUsage"

// Kind is a column's FOCUS data type.
type Kind uint8

// The four FOCUS data types of Cost and Usage.
const (
	String Kind = iota
	Decimal
	DateTime
	JSON
)

func (k Kind) String() string { return "" }

// Column is one FOCUS column as the specification declares it.
type Column struct {
	Name     string
	Kind     Kind
	Level    string
	Nullable bool
}

// Columns15 is the FOCUS 1.5 Cost and Usage column table, in byte order of name.
func Columns15() []Column { return nil }

// Lookup gives a FOCUS 1.5 Cost and Usage column, or an x_ column of kind String.
func Lookup(name string) (Column, bool) { return Column{}, false }

// Value is one cell.
type Value struct {
	Null   bool
	Text   string // canonical text: a decimal at 12 places, a timestamp to microseconds, a string as delivered
	Dec    dec.D  // a Decimal column's number
	Micros int64  // a DateTime column's microseconds since 1970 UTC
}

// Row is one row's values, in the order of its column list.
type Row []Value

// CellError names the row and column an input error was found at; Row counts data rows from 1.
type CellError struct {
	Row    uint64
	Column string
	Err    error
}

func (e *CellError) Error() string {
	return fmt.Sprintf("row %d column %s: %v", e.Row, e.Column, e.Err)
}

func (e *CellError) Unwrap() error { return e.Err }

// FormatMicros is a timestamp's canonical text.
func FormatMicros(us int64) string { return "" }
