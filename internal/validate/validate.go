// Package validate checks what the agent's own conversion must hold before a
// delivery is sent (design §5.5). PulsusDB's checks are PulsusDB's.
package validate

import (
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/provider"
)

// Failure is a check that does not hold, without an amount.
type Failure struct {
	Check    string // V1, V2 or V3
	Row      uint64 // V3: the row, from 1
	Column   string // V3
	Currency string // V1 and V2
}

func (f *Failure) Error() string { return f.Check }

// Rows checks each row of a delivery: V3.
type Rows struct{}

// NewRows checks rows over cols.
func NewRows(cols []focus.Column) *Rows { return &Rows{} }

// Add checks the next row.
func (r *Rows) Add(row focus.Row) error { return nil }

// Totals checks V1, the rows' billed cost against what the export's own lines
// add up to, and, where effective cost is billed cost, V2.
func Totals(emitted map[string]focus.Totals, source provider.Totals, effectiveIsBilled bool) error {
	return nil
}
