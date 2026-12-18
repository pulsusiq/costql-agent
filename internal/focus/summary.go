package focus

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"hash"
	"strings"

	"github.com/pulsusiq/costql-agent/internal/dec"
)

// MaxCurrencies is the number of distinct billing currencies a delivery may carry.
const MaxCurrencies = 64

// ErrCurrencies is a 65th distinct billing currency.
var ErrCurrencies = errors.New("more than 64 billing currencies")

// Totals are one currency's control totals.
type Totals struct{ Billed, Effective dec.D }

// Summary is what a create declares about the rows: count, content hash and control totals.
type Summary struct {
	outer       hash.Hash
	line        []byte
	rows        uint64
	bc, ec, cur int
	totals      map[string]*Totals
}

// NewSummary starts a summary of rows over cols.
func NewSummary(cols []Column) *Summary {
	s := &Summary{outer: sha256.New(), bc: -1, ec: -1, cur: -1, totals: map[string]*Totals{}}
	for i, c := range cols {
		switch c.Name {
		case "BilledCost":
			s.bc = i
		case "EffectiveCost":
			s.ec = i
		case "BillingCurrency":
			s.cur = i
		}
	}
	return s
}

// Add feeds one row: its digest to the content hash, its money to its currency's totals.
func (s *Summary) Add(row Row) error {
	s.rows++
	s.line = AppendLine(s.line[:0], row)
	d := sha256.Sum256(s.line)
	s.outer.Write(d[:])
	if s.cur < 0 {
		return nil
	}
	t := s.totals[row[s.cur].Text]
	if t == nil {
		if len(s.totals) == MaxCurrencies {
			return &CellError{Row: s.rows, Column: "BillingCurrency", Err: ErrCurrencies}
		}
		t = &Totals{}
		s.totals[strings.Clone(row[s.cur].Text)] = t
	}
	var err error
	if s.bc >= 0 && !row[s.bc].Null {
		if t.Billed, err = t.Billed.Add(row[s.bc].Dec); err != nil {
			return &CellError{Row: s.rows, Column: "BilledCost", Err: err}
		}
	}
	if s.ec >= 0 && !row[s.ec].Null {
		if t.Effective, err = t.Effective.Add(row[s.ec].Dec); err != nil {
			return &CellError{Row: s.rows, Column: "EffectiveCost", Err: err}
		}
	}
	return nil
}

// Rows is the number of rows fed.
func (s *Summary) Rows() uint64 { return s.rows }

// ContentHash is the SHA-256 of the row digests in order, as hex.
func (s *Summary) ContentHash() string { return hex.EncodeToString(s.outer.Sum(nil)) }

// Totals are the control totals per billing currency.
func (s *Summary) Totals() map[string]Totals {
	out := make(map[string]Totals, len(s.totals))
	for k, v := range s.totals {
		out[k] = *v
	}
	return out
}
