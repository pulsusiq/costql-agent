package focus

import "github.com/pulsusiq/costql-agent/internal/dec"

// MaxCurrencies is the number of distinct billing currencies a delivery may carry.
const MaxCurrencies = 64

// Totals are one currency's control totals.
type Totals struct{ Billed, Effective dec.D }

// Summary is what a create declares about the rows: count, content hash and control totals.
type Summary struct{}

// NewSummary starts a summary of rows over cols.
func NewSummary(cols []Column) *Summary { return &Summary{} }

// Add feeds one row.
func (s *Summary) Add(row Row) error { return nil }

// Rows is the number of rows fed.
func (s *Summary) Rows() uint64 { return 0 }

// ContentHash is the SHA-256 of the row digests in order, as hex.
func (s *Summary) ContentHash() string { return "" }

// Totals are the control totals per billing currency.
func (s *Summary) Totals() map[string]Totals { return nil }
