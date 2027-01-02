package gcp

import (
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/pulsusiq/costql-agent/internal/dec"
	"github.com/pulsusiq/costql-agent/internal/focus"
)

// The columns of the statements' answers, each found by its name.
var (
	firstColumns   = strings.Fields("first_day new_lines latest_export_us other_accounts")
	changedColumns = strings.Fields("billing_account_id invoice_month usage_day latest_export_us new_lines")
	// lineColumns are the columns of read.sql, in its order.
	lineColumns = strings.Fields(`billing_account_id usage_day invoice_month publisher_type cost_type
		usage_start_us usage_end_us export_us service_id service_description sku_id sku_description
		project_id project_name project project_labels labels system_labels tags location region zone
		resource_global_name resource_name currency conversion_rate cost cost_at_list cost_at_effective_price_default credits
		usage_amount usage_unit pricing_amount pricing_unit list_price effective_price_default pricing_unit_quantity tier_start_amount
		adjustment_type adjustment_mode adjustment_id adjustment_description transaction_type seller_name
		consumption_model_id consumption_model_description applied_subscription_instance_id subscription_instance_id row_key`)
)

// integerColumns are those of the three that hold a whole number; the others are texts.
var integerColumns = strings.Fields("new_lines latest_export_us other_accounts usage_start_us usage_end_us export_us")

// typeOf is the BigQuery type that a column has to have.
func typeOf(column string) string {
	if slices.Contains(integerColumns, column) {
		return "INTEGER"
	}
	return "STRING"
}

// places says where each column stands in a row.
type places map[string]int

func placesOf(columns []string) places {
	at := places{}
	for i, name := range columns {
		at[name] = i
	}
	return at
}

// record is a row of an answer.
type record struct {
	places places
	cells  []*string
}

// at is a column's text, or nil for null.
func (r record) at(name string) *string { return r.cells[r.places[name]] }

// text is a column's text, empty for null.
func (r record) text(name string) string {
	if cell := r.at(name); cell != nil {
		return *cell
	}
	return ""
}

var errMissing = errors.New("the value is missing")

// integer is a column's whole number.
func (r record) integer(name string) (int64, error) {
	cell := r.at(name)
	if cell == nil {
		return 0, &focus.CellError{Column: name, Err: errMissing}
	}
	number, err := strconv.ParseInt(*cell, 10, 64)
	if err != nil {
		return 0, &focus.CellError{Column: name, Err: dec.ErrSyntax}
	}
	return number, nil
}
