// Package validate checks what the agent's own conversion must hold before a
// delivery is sent (design §5.5). PulsusDB's checks are PulsusDB's.
package validate

import (
	"maps"
	"slices"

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

func (f *Failure) Error() string { return "check " + f.Check + " does not hold" }

// Rows checks each row of a delivery: V3, a usage or a purchase has its list and its contracted cost.
type Rows struct {
	category int
	costs    []cost
	row      uint64
}

type cost struct {
	name string
	at   int
}

// NewRows checks rows over cols.
func NewRows(cols []focus.Column) *Rows {
	at := func(name string) int {
		return slices.IndexFunc(cols, func(c focus.Column) bool { return c.Name == name })
	}
	return &Rows{category: at("ChargeCategory"), costs: []cost{{"ContractedCost", at("ContractedCost")}, {"ListCost", at("ListCost")}}}
}

// Add checks the next row.
func (r *Rows) Add(row focus.Row) error {
	r.row++
	if category := row[r.category].Text; category != "Usage" && category != "Purchase" {
		return nil
	}
	for _, cost := range r.costs {
		if row[cost.at].Null {
			return &Failure{Check: "V3", Row: r.row, Column: cost.name}
		}
	}
	return nil
}

// Totals checks V1, the rows' billed cost against what the export's own lines
// add up to, and, where effective cost is billed cost, V2.
func Totals(emitted map[string]focus.Totals, source provider.Totals, effectiveIsBilled bool) error {
	currencies := slices.Collect(maps.Keys(emitted))
	currencies = slices.AppendSeq(currencies, maps.Keys(source))
	slices.Sort(currencies)
	for _, currency := range currencies {
		sums, has := emitted[currency]
		lines, known := source[currency]
		if !has || !known || sums.Billed.Cmp(lines) != 0 {
			return &Failure{Check: "V1", Currency: currency}
		}
		if effectiveIsBilled && sums.Effective.Cmp(sums.Billed) != 0 {
			return &Failure{Check: "V2", Currency: currency}
		}
	}
	return nil
}
