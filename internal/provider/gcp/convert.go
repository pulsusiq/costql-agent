package gcp

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/focus"
)

// The rules of mapping version 1 (design §6.4), as x_AgentRule names them.
const (
	rulePriced   = "R1"  // usage, and a commitment's fee
	ruleRevised  = "R1c" // a correction that says only what is charged now: its list cost is not in the export
	ruleUnpriced = "R2"  // tax, rounding, an adjustment
)

// amount is a number that a line can lack.
type amount struct {
	value dec.D
	known bool
}

func some(value dec.D) amount { return amount{value, true} }

// reader reads and computes a line's numbers; the first that is none ends the day.
type reader struct {
	record
	err error
}

func (r *reader) fail(column string, err error) {
	if err != nil && r.err == nil {
		r.err = &focus.CellError{Column: column, Err: err}
	}
}

// money is a column that the statement gives as a decimal text.
func (r *reader) money(column string) amount {
	cell := r.at(column)
	if cell == nil {
		return amount{}
	}
	value, err := dec.Parse(*cell)
	r.fail(column, err)
	return some(value)
}

// quantity is a column that the statement gives as a float's 17 digits.
func (r *reader) quantity(column string) amount {
	cell := r.at(column)
	if cell == nil {
		return amount{}
	}
	number, err := strconv.ParseFloat(*cell, 64)
	if err != nil {
		r.fail(column, dec.ErrSyntax) // ParseFloat's own error repeats the text
		return amount{}
	}
	value, err := dec.FromFloat(number)
	r.fail(column, err)
	return some(value)
}

func (r *reader) instant(column string) int64 {
	number, err := r.integer(column)
	if err != nil && r.err == nil {
		r.err = err
	}
	return number
}

// list is a column that the statement gives as a JSON array.
func list[T any](r *reader, column string) []T {
	var entries []T
	if cell := r.at(column); cell != nil && json.Unmarshal([]byte(*cell), &entries) != nil {
		r.fail(column, dec.ErrSyntax)
	}
	return entries
}

// ratio is number × by ÷ per, where all three are known. column is named if it cannot be held.
func (r *reader) ratio(column string, number, by, per amount) amount {
	if !number.known || !by.known || !per.known {
		return amount{}
	}
	value, err := dec.MulDivRound(number.value, by.value, per.value)
	r.fail(column, err)
	return some(value)
}

var (
	zero = some(dec.D{})
	one  = func() amount {
		value, err := dec.FromFloat(1)
		if err != nil {
			panic(err)
		}
		return some(value)
	}()
)

// each is a cost by the unit: 0 for no units, unknown for an unknown number of them.
func (r *reader) each(column string, cost, units amount) amount {
	if units.known && units.value.IsZero() {
		return zero
	}
	return r.ratio(column, cost, one, units)
}

// first is the first of some numbers that is known.
func first(numbers ...amount) amount {
	for _, number := range numbers {
		if number.known {
			return number
		}
	}
	return amount{}
}

func (a amount) negated() amount { return amount{a.value.Neg(), a.known} }

func (a amount) negative() bool { return a.known && a.value.Cmp(dec.D{}) < 0 }

// price is what P finds for a line: list and contracted cost, the quantity they are for and the unit prices.
type price struct {
	rule                     string
	list, contracted         amount
	quantity                 amount
	listUnit, contractedUnit amount
}

type label struct{ Key, Value string }

type googleTag struct{ Namespace, Key, Value string }

type credit struct {
	Type   string
	Amount *string
}

// charge is a line with what the columns are made from.
type charge struct {
	record
	number     uint64 // equal lines before it in the delivery
	priced     bool   // P applies; else it is an R2 line
	fee        bool
	price      price
	cash       amount
	dollars    dollars
	tier       amount // where the price's tier starts
	consumed   amount
	category   string // ChargeCategory
	service    string // ServiceCategory
	seller     sellerRow
	correction bool // of a bill that is closed
	tags       map[string]string
	starts     int64
	ends       int64
	exported   int64
	unknown    []string // the columns whose value no table has
}

// dollars are the amounts in the pricing currency, which is the dollar on every line.
type dollars struct{ effective, listUnit, contractedUnit amount }

const defaultModel = "Default"

// ownModel says whether the line is charged under a consumption model of its own.
func (r record) ownModel() bool {
	model := r.text("consumption_model_description")
	return model != "" && model != defaultModel
}

// convert reads a line. An error is a *focus.CellError with the export's column and without the value.
func convert(line record) (*charge, error) {
	r := &reader{record: line}
	c := &charge{record: line, starts: r.instant("usage_start_us"), ends: r.instant("usage_end_us"), exported: r.instant("export_us")}
	cost := r.money("cost")
	if !cost.known {
		r.fail("cost", errMissing)
	}
	c.cash = c.charged(r, cost)
	c.tier = r.money("tier_start_amount")
	adjustment := c.adjustment()
	c.classify(adjustment)
	if consumed := r.quantity("usage_amount"); c.priced && !c.fee {
		c.consumed = consumed
	}
	if c.priced {
		c.price = r.price(cost, adjustment.correction)
	} else {
		c.price = price{rule: ruleUnpriced, list: c.cash, contracted: c.cash}
	}
	c.dollars = r.dollars(c)
	c.correction = adjustment.correction && line.text("invoice_month") > billOf(time.UnixMicro(c.starts))
	c.tags = r.tags()
	c.names()
	for _, column := range []string{"cost_type", "usage_unit", "pricing_unit"} {
		c.note(column, isKnown(column, line.text(column)))
	}
	return c, r.err
}

// note marks a column whose value no table has.
func (c *charge) note(column string, known bool) {
	if !known {
		c.unknown = append(c.unknown, column)
	}
}

// charged is what Google charges for the line: its cost and every credit.
func (c *charge) charged(r *reader, cost amount) amount {
	sum := cost.value
	for _, entry := range list[credit](r, "credits") {
		value, err := entry.value()
		if err == nil {
			sum, err = sum.Add(value)
		}
		r.fail("credits", err)
		c.note("credits", isKnown("credits", entry.Type))
	}
	return some(sum)
}

func (c credit) value() (dec.D, error) {
	if c.Amount == nil {
		return dec.D{}, errMissing
	}
	return dec.Parse(*c.Amount)
}

// dollars divides by the rate at which Google made the billing currency of a dollar.
func (r *reader) dollars(c *charge) dollars {
	rate := r.money("conversion_rate")
	if !rate.known && r.text("currency") == pricingCurrency {
		rate = one
	}
	if !rate.known {
		r.fail("conversion_rate", errMissing)
	}
	in := func(number amount) amount { return r.ratio("conversion_rate", number, one, rate) }
	return dollars{effective: in(c.cash), listUnit: in(c.price.listUnit), contractedUnit: in(c.price.contractedUnit)}
}

func (c *charge) adjustment() adjustmentRow {
	kind := c.text("adjustment_type")
	row, known := lookup(adjustments, func(row adjustmentRow) bool { return row.kind == kind })
	c.note("adjustment_type", known || kind == "")
	return row
}

// classify is the kind of the line, in the order of design §6.4.
func (c *charge) classify(adjustment adjustmentRow) {
	switch kind := c.text("cost_type"); {
	case kind == "tax":
		c.category = "Tax"
	case kind == "rounding_error", c.text("service_description") == "Invoice":
		c.category = "Adjustment"
	case kind == "adjustment" && !adjustment.correction:
		c.category = adjustment.category
	default:
		c.category, c.priced = "Usage", true
		c.fee = c.text("subscription_instance_id") != "" && !c.ownModel()
	}
}

// price is design §6.4's P.
func (r *reader) price(cost amount, correction bool) price {
	units, per := r.quantity("pricing_amount"), r.money("pricing_unit_quantity")
	listPrice, contractedPrice := r.money("list_price"), r.money("effective_price_default")
	fromCost := amount{}
	if !r.ownModel() {
		fromCost = cost // it is the default model's then
	}
	listed := first(r.money("cost_at_list"), r.ratio("list_price", listPrice, units, per))
	atDefault := r.money("cost_at_effective_price_default")
	atPrice := r.ratio("effective_price_default", contractedPrice, units, per)

	p := price{rule: rulePriced, list: listed, contracted: first(atDefault, fromCost, atPrice), quantity: units}
	mode := r.text("adjustment_mode")
	switch {
	case !correction:
	case (mode == "COMPLETE_NEGATION" || mode == "COMPLETE_NEGATION_WITH_REMONETIZATION") && cost.negative():
		// The line takes back the whole of another, whose prices it repeats.
		p.list, p.quantity = listed.negated(), units.negated()
		p.contracted = first(atDefault.negated(), fromCost, atPrice.negated())
	default:
		return r.revised(cost, units)
	}
	p.listUnit = first(r.ratio("list_price", listPrice, one, per), r.each("cost_at_list", p.list, p.quantity))
	p.contractedUnit = first(r.ratio("effective_price_default", contractedPrice, one, per), r.each("cost_at_effective_price_default", p.contracted, p.quantity))
	return p
}

// revised is a correction that is not the taking back of a whole line: of the
// prices that it repeats none is its own.
func (r *reader) revised(cost, units amount) price {
	p := price{rule: ruleRevised, list: zero, contracted: cost}
	if r.text("adjustment_type") != "USAGE_CORRECTION" {
		p.quantity = units
		if units.negative() != r.quantity("usage_amount").negative() {
			p.quantity = units.negated()
		}
	}
	p.contractedUnit = r.each("cost", cost, p.quantity)
	return p
}

// names are the lookups that say who and what stands behind the line.
func (c *charge) names() {
	service, sku := c.text("service_description"), c.text("sku_description")
	serviceRow, known := lookup(services, func(row serviceRow) bool {
		return strings.HasPrefix(service, row.start) && strings.Contains(sku, row.text)
	})
	c.service = serviceRow.category
	c.note("service_description", known || service == "")
	transaction, publisher := c.text("transaction_type"), c.text("publisher_type")
	c.seller, known = lookup(sellers, func(row sellerRow) bool { return fits(row.transaction, transaction) && fits(row.publisher, publisher) })
	c.note("transaction_type", known)
}

// tags are the finalized ones: a resource's label stands over its project's.
func (r *reader) tags() map[string]string {
	tags := map[string]string{}
	for _, column := range []string{"project_labels", "labels", "system_labels"} {
		for _, entry := range list[label](r, column) {
			tags[entry.Key] = entry.Value
		}
	}
	for _, entry := range list[googleTag](r, "tags") {
		tags[fmt.Sprintf("%s/%s", entry.Namespace, entry.Key)] = entry.Value
	}
	return tags
}
