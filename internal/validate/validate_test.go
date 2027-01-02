package validate

import (
	"errors"
	"testing"

	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/focus"
	"github.com/pulsusiq/costql-agent/internal/provider"
)

func amount(t *testing.T, text string) dec.D {
	t.Helper()
	d, err := dec.Parse(text)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func want(t *testing.T, what string, err error, failure *Failure) {
	t.Helper()
	var got *Failure
	switch {
	case failure == nil && err != nil:
		t.Errorf("%s: %v", what, err)
	case failure != nil && (!errors.As(err, &got) || *got != *failure):
		t.Errorf("%s: %+v, want %+v", what, err, failure)
	}
}

func TestTotals(t *testing.T) {
	source := provider.Totals{"USD": amount(t, "10"), "EUR": amount(t, "1")}
	emitted := func(billed, effective string) map[string]focus.Totals {
		return map[string]focus.Totals{"USD": {Billed: amount(t, billed), Effective: amount(t, effective)}, "EUR": {Billed: amount(t, "1"), Effective: amount(t, "1")}}
	}
	want(t, "as the lines", Totals(emitted("10", "10"), source, true), nil)
	want(t, "billed off by the last place", Totals(emitted("10.000000000001", "10.000000000001"), source, true), &Failure{Check: "V1", Currency: "USD"})
	want(t, "a currency without rows", Totals(map[string]focus.Totals{"USD": {Billed: amount(t, "10"), Effective: amount(t, "10")}}, source, true), &Failure{Check: "V1", Currency: "EUR"})
	want(t, "effective off", Totals(emitted("10", "9"), source, true), &Failure{Check: "V2", Currency: "USD"})
	want(t, "effective off, where purchases are spread", Totals(emitted("10", "9"), source, false), nil)
}

func TestRows(t *testing.T) {
	var cols []focus.Column
	for _, name := range []string{"ChargeCategory", "ContractedCost", "ListCost"} {
		column, _ := focus.Lookup(name)
		cols = append(cols, column)
	}
	row := func(category string, contracted, list bool) focus.Row {
		return focus.Row{{Text: category}, {Null: !contracted}, {Null: !list}}
	}
	rows := NewRows(cols)
	want(t, "both known", rows.Add(row("Usage", true, true)), nil) // a declared class has ListCost 0
	want(t, "a tax", rows.Add(row("Tax", false, false)), nil)
	want(t, "no list cost", rows.Add(row("Usage", true, false)), &Failure{Check: "V3", Row: 3, Column: "ListCost"})
	want(t, "no contracted cost", rows.Add(row("Purchase", false, true)), &Failure{Check: "V3", Row: 4, Column: "ContractedCost"})
}
