package gcp

import (
	"bytes"
	"encoding/json"
	"slices"
	"strconv"
	"strings"

	"github.com/pulsusiq/costql-agent/internal/focus"
)

const pricingCurrency = "USD"

// columnRule is a column and where its value comes from.
type columnRule struct {
	name  string
	value func(*charge) focus.Value
}

// The forms a value takes.

func textOf(text string) focus.Value {
	if text == "" {
		return focus.Value{Null: true}
	}
	return focus.Value{Text: text}
}

func timeOf(micros int64) focus.Value {
	return focus.Value{Text: focus.FormatMicros(micros), Micros: micros}
}

func numberOf(number amount) focus.Value {
	if !number.known {
		return focus.Value{Null: true}
	}
	return focus.Value{Text: number.value.String(), Dec: number.value}
}

// jsonOf is compact, with an object's keys in byte order and no character escaped for HTML.
func jsonOf(value any) focus.Value {
	var text bytes.Buffer
	encoder := json.NewEncoder(&text)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		panic(err) // texts always encode
	}
	return focus.Value{Text: strings.TrimSuffix(text.String(), "\n")}
}

// Where a value comes from.

// from is a column of the export as it is.
func from(column string) func(*charge) focus.Value {
	return func(c *charge) focus.Value { return textOf(c.text(column)) }
}

func always(text string) func(*charge) focus.Value {
	return func(*charge) focus.Value { return textOf(text) }
}

// priced is null on a line that has no price: tax, rounding and adjustments.
func priced(value func(*charge) focus.Value) func(*charge) focus.Value {
	return func(c *charge) focus.Value {
		if !c.priced {
			return focus.Value{Null: true}
		}
		return value(c)
	}
}

func number(of func(*charge) amount) func(*charge) focus.Value {
	return func(c *charge) focus.Value { return numberOf(of(c)) }
}

// columns are design §6.4's, in byte order of name.
var columns = sorted([]columnRule{
	{"BilledCost", number(cash)},
	{"EffectiveCost", number(cash)},
	{"ListCost", number(func(c *charge) amount { return c.price.list })},
	{"ContractedCost", number(func(c *charge) amount { return c.price.contracted })},
	{"ListUnitPrice", number(func(c *charge) amount { return c.price.listUnit })},
	{"ContractedUnitPrice", number(func(c *charge) amount { return c.price.contractedUnit })},
	{"BillingAccountId", from("billing_account_id")},
	{"BillingAccountType", always("Billing Account")},
	{"BillingAccountName", always("")},
	{"BillingCurrency", from("currency")},
	{"BillingPeriodStart", func(c *charge) focus.Value {
		begins, _ := bounds(c.text("invoice_month"))
		return timeOf(begins.UnixMicro())
	}},
	{"BillingPeriodEnd", func(c *charge) focus.Value {
		_, ends := bounds(c.text("invoice_month"))
		return timeOf(ends.UnixMicro())
	}},
	{"ChargeCategory", func(c *charge) focus.Value { return textOf(c.category) }},
	{"ChargeClass", func(c *charge) focus.Value {
		if !c.correction {
			return focus.Value{Null: true}
		}
		return textOf("Correction")
	}},
	{"ChargeDescription", from("sku_description")},
	{"SkuId", priced(from("sku_id"))},
	{"ChargeFrequency", func(c *charge) focus.Value {
		if c.category == "Credit" || c.category == "Adjustment" {
			return textOf("One-Time")
		}
		return textOf("Usage-Based")
	}},
	{"ChargePeriodStart", func(c *charge) focus.Value { return timeOf(c.starts) }},
	{"ChargePeriodEnd", func(c *charge) focus.Value { return timeOf(c.ends) }},
	{"ConsumedQuantity", number(func(c *charge) amount { return c.consumed })},
	{"ConsumedUnit", func(c *charge) focus.Value {
		if !c.consumed.known {
			return focus.Value{Null: true}
		}
		return textOf(c.text("usage_unit"))
	}},
	{"PricingQuantity", number(func(c *charge) amount { return c.price.quantity })},
	{"PricingUnit", priced(from("pricing_unit"))},
	{"PricingCategory", priced(func(c *charge) focus.Value {
		if slices.ContainsFunc(dynamic, func(word string) bool { return strings.Contains(c.text("sku_description"), word) }) {
			return textOf("Dynamic")
		}
		return textOf("Standard")
	})},
	{"SkuPriceId", priced(skuPriceID)},
	{"PricingCurrency", always(pricingCurrency)},
	{"PricingCurrencyEffectiveCost", number(func(c *charge) amount { return c.dollars.effective })},
	{"PricingCurrencyListUnitPrice", number(func(c *charge) amount { return c.dollars.listUnit })},
	{"PricingCurrencyContractedUnitPrice", number(func(c *charge) amount { return c.dollars.contractedUnit })},
	{"ServiceName", from("service_description")},
	{"ServiceCategory", func(c *charge) focus.Value { return textOf(c.service) }},
	{"ServiceProviderName", func(c *charge) focus.Value {
		if c.seller.sold {
			return textOf(c.text("seller_name"))
		}
		return textOf(googleCloud)
	}},
	{"HostProviderName", func(c *charge) focus.Value { return textOf(c.seller.host) }},
	{"InvoiceIssuerName", func(c *charge) focus.Value { return textOf(c.seller.issuer) }},
	{"SubAccountId", from("project_id")},
	{"SubAccountName", from("project_name")},
	{"SubAccountType", func(c *charge) focus.Value {
		if c.text("project_id") == "" {
			return focus.Value{Null: true}
		}
		return textOf("Project")
	}},
	{"RegionId", from("region")},
	{"RegionName", from("region")},
	{"AvailabilityZone", from("zone")},
	{"ResourceId", from("resource_global_name")},
	{"ResourceName", from("resource_name")},
	{"CapacityReservationId", func(c *charge) focus.Value { return textOf(c.reservation()) }},
	{"CapacityReservationStatus", func(c *charge) focus.Value {
		switch {
		case c.reservation() == "":
			return focus.Value{Null: true}
		case c.tags[reservationLabel+"is_unused_reservation"] == "true":
			return textOf("Unused")
		}
		return textOf("Used")
	}},
	{"Tags", func(c *charge) focus.Value { return jsonOf(c.tags) }},

	// FOCUS asks for them under the manifest's conditions; version 1 has no value.
	{"CommitmentDiscountCategory", always("")},
	{"CommitmentDiscountId", always("")},
	{"CommitmentDiscountName", always("")},
	{"CommitmentDiscountQuantity", always("")},
	{"CommitmentDiscountStatus", always("")},
	{"CommitmentDiscountType", always("")},
	{"CommitmentDiscountUnit", always("")},
	{"SkuMeter", always("")},
	{"SkuPriceDetails", always("")},

	{"x_AgentRule", func(c *charge) focus.Value { return textOf(c.price.rule) }},
	{"x_SourceRowId", func(c *charge) focus.Value {
		return textOf(c.text("row_key") + ":" + strconv.FormatUint(c.number, 10))
	}},
	{"x_CostType", from("cost_type")},
	{"x_Credits", from("credits")},
	{"x_ExportTime", func(c *charge) focus.Value { return textOf(focus.FormatMicros(c.exported)) }},
	{"x_AdjustmentInfo", adjustmentInfo},
	{"x_Project", from("project")},
	{"x_ProjectLabels", from("project_labels")},
	{"x_Labels", from("labels")},
	{"x_SystemLabels", from("system_labels")},
	{"x_Tags", from("tags")},
	{"x_Location", from("location")},
	{"x_ServiceId", from("service_id")},
	{"x_PublisherType", from("publisher_type")},
	{"x_TransactionType", from("transaction_type")},
	{"x_SellerName", from("seller_name")},
	{"x_CurrencyConversionRate", from("conversion_rate")},
	{"x_ConsumptionModelId", from("consumption_model_id")},
	{"x_ConsumptionModelDescription", from("consumption_model_description")},
	{"x_SubscriptionInstanceId", from("subscription_instance_id")},
})

func sorted(rules []columnRule) []columnRule {
	slices.SortFunc(rules, func(one, other columnRule) int { return strings.Compare(one.name, other.name) })
	return rules
}

// Columns are the columns of every row.
func (g *google) Columns() []focus.Column {
	out := make([]focus.Column, 0, len(columns))
	for _, rule := range columns {
		column, ok := focus.Lookup(rule.name)
		if !ok {
			panic("no column " + rule.name)
		}
		out = append(out, column)
	}
	return out
}

func cash(c *charge) amount { return c.cash }

// skuPriceID names Google's price by what stays the same over time: the SKU, the
// start of its tier and, under a consumption model of its own, that model.
func skuPriceID(c *charge) focus.Value {
	if c.text("sku_id") == "" || !c.tier.known {
		return focus.Value{Null: true}
	}
	id := c.text("sku_id") + ":" + c.tier.value.Short()
	if c.ownModel() {
		id += ":" + c.text("consumption_model_id")
	}
	return textOf(id)
}

const reservationLabel = "compute.googleapis.com/"

// reservation is project/name of the capacity reservation that the line is for.
func (c *charge) reservation() string {
	project, name := c.tags[reservationLabel+"reservation_project_id"], c.tags[reservationLabel+"reservation_name"]
	if project == "" || name == "" {
		return ""
	}
	return project + "/" + name
}

func adjustmentInfo(c *charge) focus.Value {
	info := struct {
		Type        *string `json:"type"`
		Mode        *string `json:"mode"`
		ID          *string `json:"id"`
		Description *string `json:"description"`
	}{c.at("adjustment_type"), c.at("adjustment_mode"), c.at("adjustment_id"), c.at("adjustment_description")}
	if info.Type == nil && info.Mode == nil && info.ID == nil && info.Description == nil {
		return focus.Value{Null: true}
	}
	return jsonOf(info)
}
